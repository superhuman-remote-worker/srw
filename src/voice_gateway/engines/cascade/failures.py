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

#: The kinds of failure a person can do something about, for a page that says
#: them in its own language (``StageFailure.code``), and the same in words.
WORDS = {
    "key_refused": "the server refused the key",
    "no_balance": "the account has no balance left",
    "not_found": "the server does not know this model, voice or address",
    "too_many": "the server has too many requests",
    "server_error": "the server failed",
    "refused": "the server refused the request",
    "no_answer": "no answer in time",
    "not_reached": "the server was not reached",
    "cut_off": "the answer broke off",
    "not_audio": "the answer was no sound",
    "empty": "the answer was empty",
    "unreadable": "the answer could not be read",
    "error": "the server reported an error",
}
_CODES = {
    NO_ANSWER: "no_answer",
    NOT_REACHED: "not_reached",
    CUT_OFF: "cut_off",
    NOT_AUDIO: "not_audio",
    EMPTY: "empty",
    UNREADABLE: "unreadable",
}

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
#: Said with several statuses: ElevenLabs answers an empty balance with 401.
_NO_BALANCE = frozenset(
    {
        "billing_hard_limit_reached",
        "insufficient_credits",
        "insufficient_quota",
        "quota_exceeded",
    }
)
_NOT_FOUND = frozenset({"model_not_found", "unsupported_model", "voice_not_found"})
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
        codes: set[str] | frozenset[str] = frozenset(),
    ):
        self.stage = stage
        self.kind = kind or "status"
        self.status = status
        #: A second try cannot help.
        self.permanent = permanent
        #: The exception's type, for the log.
        self.cause = type(cause).__name__ if cause is not None else None
        self.code = _code(self.kind, status, codes)
        super().__init__(f"{STAGES[stage]}: {status or self.kind}")

    @property
    def words(self) -> str:
        """What happened, for a person who set the voice up."""
        return WORDS[self.code] + (f" ({self.status})" if self.status else "")


def _code(kind: str, status: int | None, codes: set[str] | frozenset[str]) -> str:
    if codes & _NO_BALANCE or status == 402:
        return "no_balance"
    if codes & _NOT_FOUND or status == 404:
        return "not_found"
    if status is None:
        return _CODES.get(kind, "error")
    if status in (401, 403):
        return "key_refused"
    if status == 429:
        return "too_many"
    return "server_error" if status >= 500 else "refused"


def refused(stage: str, status: int, body: object = b"") -> StageFailure:
    """The failure of an answer with an error status. ``body`` is what it held:
    bytes, or JSON already read."""
    found = codes(body)
    return StageFailure(
        stage,
        status=status,
        permanent=status in _PERMANENT_STATUS or bool(found & _PERMANENT_CODES),
        codes=found,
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
