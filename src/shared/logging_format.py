"""Standard-library logging formatting shared by application adapters.

Applications supply their own correlation-context reader and retain ownership of
logging setup. Importing this module does not configure handlers or capture warnings.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from typing import Any

REDACTED = "***REDACTED***"

# The VM controller's signed HTTP URL includes this one secret query value.
# Stop at the next query parameter so generation and request diagnostics remain.
_LIFECYCLE_AUTH = re.compile(
    r"(?i)\blifecycle_auth(\s{0,16}=\s{0,16})[^&\s\"',}{)#;]{1,4096}"
)

# key: <value> / key=<value> for secret-ish key names. The value takes the word
# of an auth scheme with it: `Authorization: Bearer <token>` would lose only
# "Bearer" and keep the token.
_KV_SECRET = re.compile(
    r"(?i)\b(authorization|api[_-]?key|secret|client[_-]?secret|password|passwd|"
    r"token|access[_-]?key|private[_-]?key|refresh[_-]?token)"
    r"(\"?\s{0,16}[:=]\s{0,16}\"?)"
    r"((?:(?:bearer|basic|token)[ \t]{1,16})?[^\s\"',}{)]{1,4096})"
)
# A key in a URL's query under a name the pattern above does not know:
# ``?key=``, ``&sig=``. A model endpoint's URL may carry one, and the agent
# logs the URL it calls. ``X-Amz-…`` are the secrets of a presigned S3 link:
# whoever has it can read or write the object until the link expires.
_URL_QUERY_KEY = re.compile(
    r"(?i)([?&](?:key|sig|signature|auth"
    r"|x-amz-(?:signature|credential))=)[^\s&#\"',}{)]{1,4096}"
)
# Standalone secret-shaped tokens. Every quantifier is bounded and the JWT is
# anchored by a lookbehind outside its own alphabet: `\b` treats `-` as a
# boundary, so `eyJ-eyJ-…` started a match at every repetition and each one
# rescanned the rest of the record.
_STANDALONE = [
    re.compile(r"(?i)\bbearer\s{1,16}[A-Za-z0-9._\-]{1,4096}"),  # bearer <opaque/jwt>
    re.compile(
        r"(?<![A-Za-z0-9_\-])eyJ[A-Za-z0-9_\-]{1,4096}\.[A-Za-z0-9_\-]{1,4096}"
        r"\.[A-Za-z0-9_\-]{1,4096}"
    ),  # JWT
    re.compile(r"\bsk-[A-Za-z0-9_\-]{16,512}"),  # OpenAI / Anthropic style
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{8,512}"),  # Slack
    re.compile(r"\bgh[pousr]_[A-Za-z0-9]{16,255}"),  # GitHub
    # SRW credential lease / driver identity (shared.connectors.leases)
    re.compile(r"\bs(?:cl|di)_[0-9A-Za-z]{49}\b"),
    # scheme://user:password@host — the userinfo only, so the line still names
    # the host. A failed fetch or push logs its credential-bearing remote, and
    # archived agent logs are served back through get_job_log. Anchored after
    # `://` and stopping at `/`, `@` and whitespace, so it is linear.
    re.compile(r"(?<=://)[^\s/@:]{0,256}+:[^\s/@]{0,2048}+(?=@)"),
]


def redact(text: str) -> str:
    """Mask secret-shaped substrings without introducing quotes or newlines."""
    if not text:
        return text
    text = _LIFECYCLE_AUTH.sub(lambda m: f"lifecycle_auth{m.group(1)}{REDACTED}", text)
    text = _KV_SECRET.sub(lambda m: f"{m.group(1)}{m.group(2)}{REDACTED}", text)
    text = _URL_QUERY_KEY.sub(lambda m: f"{m.group(1)}{REDACTED}", text)
    for pattern in _STANDALONE:
        text = pattern.sub(REDACTED, text)
    return text


class RedactingTextLogFormatter(logging.Formatter):
    """Format a text record, then mask secrets in its message and traceback."""

    def format(self, record: logging.LogRecord) -> str:
        return redact(super().format(record))


# Promoted to stable top-level keys, in this order, when present.
_CORRELATION_KEYS = ("request_id", "job_id", "thread_id", "agent_id", "phase")

# Intrinsic LogRecord attributes; anything else on the record is treated as
# structured ``extra=`` and included in the JSON output.
_RESERVED = set(logging.makeLogRecord({}).__dict__.keys()) | {
    "message",
    "asctime",
    "taskName",
    "color_message",  # uvicorn passes an ANSI-laden duplicate of the message
}


class JsonLogFormatter(logging.Formatter):
    """One JSON object per line, using the owning application's current context."""

    def __init__(
        self, *, component: str, context_getter: Callable[[], Mapping[str, Any]]
    ) -> None:
        super().__init__()
        self.component = component
        self._context_getter = context_getter

    def format(self, record: logging.LogRecord) -> str:
        rec: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, timezone.utc)
            .isoformat()
            .replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "component": self.component,
            "message": redact(record.getMessage()),
            "file": f"{record.filename}:{record.lineno}",
        }
        ctx = self._context_getter()
        for key in _CORRELATION_KEYS:
            if key in ctx:
                rec[key] = ctx[key]
        for key, value in ctx.items():
            rec.setdefault(key, value)
        for key, value in record.__dict__.items():
            if key not in _RESERVED and key not in rec:
                rec[key] = value
        if record.exc_info:
            rec["exc"] = redact(self.formatException(record.exc_info))
        if record.stack_info:
            rec["stack"] = redact(self.formatStack(record.stack_info))
        return json.dumps(rec, default=str, ensure_ascii=False)
