"""What a Session's container workspace is doing, as the public Session shows it.

:func:`session_container_lifecycle` reads the thread row as the store returns
it, before the projection strips private state, and answers the public field
``container_lifecycle``: the shape of a job's ``workspace_lifecycle``
(``{"state", "since", "reason_code", "idle_expires_at", "next_retry_at"}``),
or None. It holds nothing from the row but the state, a time and a fixed
reason code. Pure: no I/O, no other service; it never raises.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

#: The release's record of its failures past its point of no return
#: (``PostgresDB.count_stateless_thread_idle_release_failure``).
_IDLE_RELEASE_KEY = "idle_release"


def session_container_lifecycle(thread: Mapping[str, Any]) -> dict[str, Any] | None:
    """The state of the Session's own container workspace, or None.

    A held idle release (``metadata.idle_release.attention_at``, set once the
    release had failed its bound of passes after its point of no return):
    ``release_held`` since ``attention_at``, with the reason code
    ``store_unreachable`` when its last failure was the snapshot store's,
    else ``release_failed``. The finish of the release and the End or Delete
    that takes it over remove the record, and the view with it.

    None for every other Session, and when ``metadata.idle_release`` is
    missing, is not an object or has no text ``attention_at``. ``metadata``
    may be an object or JSON text, as the store returns it.
    """
    if not isinstance(thread, Mapping):
        return None
    metadata = thread.get("metadata")
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except ValueError:
            return None
    if not isinstance(metadata, Mapping):
        return None
    record = metadata.get(_IDLE_RELEASE_KEY)
    if not isinstance(record, Mapping):
        return None
    attention_at = record.get("attention_at")
    if not isinstance(attention_at, str) or not attention_at:
        return None
    return {
        "state": "release_held",
        "since": attention_at,
        "reason_code": (
            "store_unreachable"
            if record.get("last_failure_reason") == "store_unreachable"
            else "release_failed"
        ),
        "idle_expires_at": None,
        "next_retry_at": None,
    }


__all__ = ["session_container_lifecycle"]
