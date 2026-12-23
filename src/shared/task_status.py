"""Whether a job's agent did the task or says it could not.

``job_complete`` takes an optional ``task_status``: ``done``, the default, or
``could_not_do``. Only the second value is ever stored, under
:data:`TASK_STATUS_KEY` in the completion decision and in the freeze data, so
the records of a job that did its task are what they always were.

The orchestrator decides from this value alone what a job that could not do
its task becomes. It never reads that from the confidence number or from the
words of the summary: those are the agent's account of its work, this is its
explicit answer.

This is not the ``outcome`` an expert may declare (``shared.declared_outcomes``),
which names what the work came to.
"""

from __future__ import annotations

import json
from typing import Any, Mapping

#: The argument's name, and the key the value travels under.
TASK_STATUS_KEY = "task_status"
TASK_DONE = "done"
TASK_COULD_NOT_DO = "could_not_do"


def _mapping(data: Any) -> Mapping[str, Any]:
    """``data`` as a mapping; freeze data may arrive as JSON text."""
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except ValueError:
            return {}
    return data if isinstance(data, Mapping) else {}


def could_not_do(data: Any) -> bool:
    """True when a decision or freeze says the agent could not do the task."""
    return _mapping(data).get(TASK_STATUS_KEY) == TASK_COULD_NOT_DO


def could_not_do_reason(data: Any) -> str | None:
    """The agent's reason in one sentence for a person, or None.

    None when the agent did not say that it could not do the task.
    """
    if not could_not_do(data):
        return None
    summary = str(_mapping(data).get("summary") or "").strip()
    if not summary:
        return "The agent could not do the task and gave no reason."
    return f"The agent could not do the task: {summary}"
