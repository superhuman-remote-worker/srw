"""How a stage failed; knowledge-base/knowledge/features/browser_live_talk.md §4.11.

A service turns whatever went wrong at its server into one ``StageFailure``:
which stage, what kind of failure, the HTTP status if there was one, and
whether a second try could help. The engine decides what follows, in one place
(``engine.CascadeEngine._failed``).

A provider's error text may repeat the key it was sent. It is read here only
for the machine-readable codes below; no text of it goes into a failure.
"""

from __future__ import annotations

import json

#: What the stages are called in a message.
STAGES = {"stt": "recognition", "llm": "talking model", "tts": "speech"}

NO_ANSWER = "no answer"
NOT_REACHED = "not reachable"
CUT_OFF = "cut off"
NOT_AUDIO = "not audio"
EMPTY = "empty answer"
UNREADABLE = "unreadable answer"
ERROR = "error"
SAME_HANDOVER = "same handover again"

#: Wrong key, no money, not allowed, no such model, voice or address.
_PERMANENT_STATUS = frozenset({401, 402, 403, 404})
#: The same, said with another status (OpenAI answers an empty balance with
#: 429, some servers an unknown model with 400).
_PERMANENT_CODES = frozenset(
    {
        "account_deactivated",
        "billing_hard_limit_reached",
        "insufficient_credits",
        "insufficient_quota",
        "invalid_api_key",
        "model_not_found",
        "quota_exceeded",
        "unsupported_model",
        "voice_not_found",
    }
)
#: As much of an error's body as is read for its code.
ERROR_BYTES = 4096


class StageFailure(Exception):
    """One failed request of a stage. ``str`` names the stage and the status
    or the kind ("speech: 401", "recognition: no answer") and is safe to log,
    emit and journal."""

    def __init__(
        self,
        stage: str,
        kind: str = "",
        *,
        status: int | None = None,
        permanent: bool = False,
        cause: BaseException | None = None,
    ):
        self.stage = stage
        self.kind = kind or "status"
        self.status = status
        #: A second try cannot help.
        self.permanent = permanent
        #: The exception's type, for the log.
        self.cause = type(cause).__name__ if cause is not None else None
        super().__init__(f"{STAGES[stage]}: {status or self.kind}")


def refused(stage: str, status: int, body: object = b"") -> StageFailure:
    """The failure of an answer with an error status. ``body`` is what it held:
    bytes, or JSON already read."""
    return StageFailure(
        stage,
        status=status,
        permanent=status in _PERMANENT_STATUS or bool(codes(body) & _PERMANENT_CODES),
    )


def codes(body: object) -> set[str]:
    """The machine-readable codes of an error body: ``code``, ``type`` and
    ``status``, at the top or under OpenAI's ``error`` or ElevenLabs'
    ``detail``."""
    if isinstance(body, bytes | str):
        try:
            body = json.loads(body)
        except ValueError:
            return set()
    if not isinstance(body, dict):
        return set()
    return {
        value
        for part in (body, body.get("error"), body.get("detail"))
        if isinstance(part, dict)
        for name in ("code", "type", "status")
        if isinstance(value := part.get(name), str)
    }


def is_permanent(body: object) -> bool:
    """Whether an error without a status of its own names a permanent cause."""
    return bool(codes(body) & _PERMANENT_CODES)


def is_text(content_type: str, start: bytes) -> bool:
    """Whether an answer that should be sound is something else: another
    content type than audio, or an unnamed one that begins like text."""
    if content_type.startswith("audio/"):
        return False
    if content_type not in {"application/octet-stream", "binary/octet-stream"}:
        return True
    head = start[:64]
    return bool(head) and all(32 <= c < 127 or c in b"\t\r\n" for c in head)
