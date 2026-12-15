"""The outcomes an expert lets its jobs end with.

An expert may declare a closed set of outcomes in its config::

    completion:
      outcomes: [wake, no_wake]

A job of such an expert ends with ``job_complete(..., outcome=<one of them>)``.
The value travels with the completion decision into the job's freeze data,
where the orchestrator reads it (``jobs.freeze_data->>'outcome'``). An expert
that declares nothing keeps ``job_complete`` exactly as it is.

This is not ``jobs.completion_outcome_kind`` (``shared.job_outcome``): that
one is the server's own classification of how a job ended; this one is what
the agent says its work came to.

Framework-free: the agent's tool factory and the orchestrator's decision
journal both read the declaration through this module, so they agree on which
values exist.
"""

from __future__ import annotations

import re
from typing import Any, Mapping

#: The config key path: ``completion.outcomes``.
CONFIG_SECTION = "completion"
CONFIG_KEY = "outcomes"
#: The key the value travels under in the decision record and the freeze data.
OUTCOME_KEY = "outcome"

#: A short lower-case name. It becomes an enum value in a tool schema and a
#: value code compares, so it is kept plain.
_OUTCOME_NAME = re.compile(r"[a-z][a-z0-9_]{0,31}")
#: More than a handful is not a closed decision any more.
MAX_OUTCOMES = 8


def declared_outcomes(config: Any) -> tuple[str, ...]:
    """The outcomes ``config`` declares, in their written order, or ``()``.

    Anything that is not a list of valid names counts as "none declared":
    a missing section, a mock, a string, an empty list. Invalid and repeated
    names are dropped, and the list is cut at :data:`MAX_OUTCOMES`.
    """
    if not isinstance(config, Mapping):
        return ()
    section = config.get(CONFIG_SECTION)
    if not isinstance(section, Mapping):
        return ()
    raw = section.get(CONFIG_KEY)
    if not isinstance(raw, (list, tuple)):
        return ()
    names: list[str] = []
    for value in raw:
        if not isinstance(value, str) or not _OUTCOME_NAME.fullmatch(value):
            continue
        if value not in names:
            names.append(value)
    return tuple(names[:MAX_OUTCOMES])


def accepted_outcome(config: Any, value: Any) -> str | None:
    """``value`` when ``config`` declares it, else ``None``.

    The reader of a job's outcome treats ``None`` as "no outcome given", so a
    value the expert never declared is never stored.
    """
    if not isinstance(value, str):
        return None
    return value if value in declared_outcomes(config) else None


__all__ = [
    "CONFIG_KEY",
    "CONFIG_SECTION",
    "MAX_OUTCOMES",
    "OUTCOME_KEY",
    "accepted_outcome",
    "declared_outcomes",
]
