"""How many images one request to the model carries.

Every image a job or session has seen stays in its conversation, and every
request sends the conversation again. A server refuses a request body over its
size limit, or simply closes the connection, long before the images count for
much in tokens. So a request has a budget for its images: their bytes as sent
(base64), and optionally their number (``llm.max_request_image_bytes`` /
``llm.max_request_images``).

The budget is applied to a copy of the request; the history keeps its images.
Over budget the oldest images are replaced by a text marker, down to about half
the budget, so the provider's prompt cache is lost once and not on every call.
The cut is computed from the messages alone and from the front, so the next
request cuts at the same place until the budget is full again.
"""

import logging
from collections import deque
from dataclasses import dataclass, replace
from typing import Any, Deque, Dict, List, Optional, Sequence, Tuple

from langchain_core.messages import AIMessage, BaseMessage

from shared.runtime.core.image_tokens import (
    DEFAULT_MAX_REQUEST_IMAGE_BYTES,
    image_block_bytes,
    is_image_block,
)
from shared.runtime.core.llm_retry import (
    is_dropped_connection,
    refused_over_images,
    stated_image_limit,
)
from shared.runtime.core.message_markers import is_protected_message

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ImageBudget:
    """What the images of one request may add up to; ``0`` / ``None`` = no limit."""

    max_bytes: int = 0
    max_images: Optional[int] = None


def request_image_limits(llm: Any) -> Dict[str, Any]:
    """The two ``ContextConfig`` fields of the budget, from an ``LLMConfig``."""
    size = getattr(llm, "max_request_image_bytes", None)
    count = getattr(llm, "max_request_images", None)
    return {
        "max_request_image_bytes": size
        if isinstance(size, int)
        else DEFAULT_MAX_REQUEST_IMAGE_BYTES,
        "max_request_images": count if isinstance(count, int) else None,
    }


def image_marker(count: int, why: str) -> str:
    """The text that stands where images were."""
    return (
        f"[image content elided: {count} image(s), {why}. "
        "Re-read the source if the visual is needed again.]"
    )


def image_totals(messages: Sequence[BaseMessage]) -> Tuple[int, int]:
    """``(bytes as sent, number)`` of the images in ``messages``."""
    sizes = [
        image_block_bytes(block)
        for message in messages
        if isinstance(message.content, list)
        for block in message.content
        if is_image_block(block)
    ]
    return sum(sizes), len(sizes)


def fit_images(
    messages: Sequence[BaseMessage], budget: ImageBudget
) -> Tuple[List[BaseMessage], int]:
    """``messages`` within ``budget``, and how many images were left out.

    The oldest images go first; the newest one always stays. Images the model
    has not answered yet only go as far as the budget itself requires, not down
    to half of it. Protected messages count but are never changed. Unchanged
    messages stay the same objects, and nothing is copied while everything fits.
    """
    max_bytes = budget.max_bytes or float("inf")
    max_images = budget.max_images or float("inf")

    held: Deque[Tuple[int, int, int, int]] = deque()  # message, block, bytes, turn
    size = count = turn = 0
    dropped: Dict[int, set] = {}
    for index, message in enumerate(messages):
        if isinstance(message, AIMessage):
            turn += 1
            continue
        if not isinstance(message.content, list):
            continue
        fixed = is_protected_message(message)
        for position, block in enumerate(message.content):
            if not is_image_block(block):
                continue
            block_bytes = image_block_bytes(block)
            size += block_bytes
            count += 1
            if not fixed:
                held.append((index, position, block_bytes, turn))
            if size <= max_bytes and count <= max_images:
                continue
            # Only what is over its limit is halved, and never below one image.
            low_bytes = max_bytes / 2 if size > max_bytes else max_bytes
            low_images = max(1, max_images // 2) if count > max_images else max_images
            while held and held[0][:2] != (index, position):
                unanswered = held[0][3] == turn
                to_bytes = max_bytes if unanswered else low_bytes
                to_images = max_images if unanswered else low_images
                if size <= to_bytes and count <= to_images:
                    break
                at, block_at, freed, _ = held.popleft()
                dropped.setdefault(at, set()).add(block_at)
                size -= freed
                count -= 1

    result = list(messages)
    for index, positions in dropped.items():
        result[index] = _without_images(messages[index], positions)
    return result, sum(len(positions) for positions in dropped.values())


def _without_images(message: BaseMessage, positions: set) -> BaseMessage:
    """``message`` with the image blocks at ``positions`` replaced by a marker."""
    parts: List[Any] = []
    marker_at: Optional[int] = None
    for position, block in enumerate(message.content):
        if position not in positions:
            parts.append(block)
            continue
        if marker_at is None:
            marker_at = len(parts)
            parts.append(None)
    parts[marker_at] = {
        "type": "text",
        "text": image_marker(
            len(positions), "over what the images of one request may add up to"
        ),
    }
    if not any(is_image_block(part) for part in parts):
        # Text alone goes out as plain text, as every model takes it.
        parts = "\n".join(
            part if isinstance(part, str) else str(part.get("text", ""))
            for part in parts
        )
    return message.model_copy(update={"content": parts})


def request_within_budget(context_manager: Any, messages: list) -> list:
    """The request as it goes out. A context manager without a budget (a test
    double, an older shape) sends the messages as they are."""
    budget = getattr(context_manager, "image_budget", None)
    if not isinstance(budget, ImageBudget):
        return messages
    fitted, left_out = fit_images(messages, budget)
    if left_out:
        size, count = image_totals(fitted)
        logger.info(
            "Image budget: %d older image(s) left out of the request, %d sent (%.1f MB)",
            left_out,
            count,
            size / 1_000_000,
        )
    return fitted


class ImageRetry:
    """Lets one model call go out again with fewer images.

    It belongs to the caller's own retry loop and starts none: the loop asks
    after each failed try. Once per call, and only where fewer images can help:
    the provider said the request or its images are too large or too many, or
    it dropped the connection twice on the same request. What it learns stays
    on the context manager, so later requests do not run into the same wall.
    """

    REFUSED = "refused"
    DROPPED = "dropped"

    def __init__(self, context_manager: Any):
        self._context_manager = context_manager
        self._drops = 0
        self._before: Any = None
        self._reason: Optional[str] = None

    def after(self, error: BaseException, sent: Any) -> Optional[str]:
        """Why the next try carries fewer images, or ``None`` when it does not.

        ``sent`` is the request that failed, as it went out. ``REFUSED``: send
        again at once. ``DROPPED``: the caller's own wait applies.
        """
        budget = getattr(self._context_manager, "image_budget", None)
        if not isinstance(budget, ImageBudget) or not isinstance(sent, list):
            return None
        about = refused_over_images(error)
        dropped = about is None and is_dropped_connection(error)
        if self._reason is not None:
            if self._reason == self.DROPPED and dropped:
                # Fewer images did not help: an outage, not the size.
                self._context_manager.lowered_image_budget = self._before
            return None
        # The request just refused is over the limit, so its size is the new one:
        # the next try carries about half of it.
        size, count = image_totals(sent)
        if dropped:
            self._drops += 1
        if count < 2 or not (about or (dropped and self._drops >= 2)):
            return None
        if about == "count":
            stated = stated_image_limit(error)
            fewer = stated if stated and stated < count else count - 1
            lower = replace(budget, max_images=fewer)
        else:
            lower = replace(budget, max_bytes=size - 1)
        if not fit_images(sent, lower)[1]:
            return None
        self._before = self._context_manager.lowered_image_budget
        self._context_manager.lowered_image_budget = lower
        self._reason = self.REFUSED if about else self.DROPPED
        logger.warning(
            "The provider %s a request with %d images (%.1f MB); the next try and "
            "later requests carry fewer",
            "refused" if about else "dropped the connection twice on",
            count,
            size / 1_000_000,
        )
        return self._reason
