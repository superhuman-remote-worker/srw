"""The approval of one phase boundary, on its way to the pinned agent.

A job that stops for a review after a phase keeps the stop in its checkpoint.
The next dispatch clears it only when a person approved exactly this stop: a
dispatch after a crash carries no feedback either, and must not skip the
review. The orchestrator therefore writes the approval into ``jobs.context``
in the statement that queues the job again, and delivers it with every resume;
the agent compares it with the stop in the checkpoint. The time of the stop
makes the approval good for one stop only, so it may stay in the context: a
crash before the agent used it brings it again, and a later stop, also one of
the same phase, needs its own. Feedback given after the approval takes it back
(``phase_approval_drop_sql``).

The stateless lane has its own mark, ``worker_resume_id``. Pure: no I/O.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

#: The key in ``jobs.context``, in the resume request and in the job metadata
#: the agent's routes build from it.
PHASE_APPROVAL_KEY = "approved_phase_boundary"
#: What an agent that understands the key declares on ``/ready``. An older
#: one gets no key: it would hash the resume of a VM job without it and refuse.
PHASE_APPROVAL_CAPABILITY = "phase_boundary_approval"

_NAMED_BY = ("phase_type", "phase_number", "timestamp")


def phase_boundary_approval(freeze_data: Any) -> dict[str, Any] | None:
    """The approval that names this stop, or None if it is no phase boundary.

    ``freeze_data`` is the freeze from the checkpoint or from ``jobs``, where
    it may still be JSON text.
    """
    if isinstance(freeze_data, str):
        try:
            freeze_data = json.loads(freeze_data)
        except ValueError:
            return None
    if (
        not isinstance(freeze_data, dict)
        or freeze_data.get("freeze_type") != "phase_boundary"
        or any(freeze_data.get(key) is None for key in _NAMED_BY)
    ):
        return None
    return {key: freeze_data[key] for key in _NAMED_BY}


def phase_approval_context(freeze_data: Any) -> dict[str, Any] | None:
    """The ``jobs.context`` merge that approves this stop, or None."""
    approval = phase_boundary_approval(freeze_data)
    return {PHASE_APPROVAL_KEY: approval} if approval else None


def phase_approval_drop_sql(context_merge: Mapping[str, Any] | None) -> str:
    """SQL after a ``jobs.context`` value that this merge is written to.

    Every statement that queues feedback takes an older approval back: the
    feedback is gone from the context once an agent accepted the resume, and
    the approval must not be all that the next dispatch finds. A fixed literal,
    empty for a merge without feedback.
    """
    if (context_merge or {}).get("queued_feedback"):
        return f" - '{PHASE_APPROVAL_KEY}'"
    return ""
