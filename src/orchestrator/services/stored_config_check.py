"""When a job's stored configuration can neither be resolved nor checked.

A job is resolved and its capability grants are checked at three points: at
its start (``job_start_bundle``), at the dispatcher's resume
(``job_control_delivery``) and at the resume endpoint (``job_controls``). All
three wrap that work in :func:`stored_config_check`, so they agree on what a
failure means:

* a denied grant or an unavailable model passes through as it is;
* a database or network outage passes through as it is. It says nothing about
  the job: the caller leaves the job to a later attempt;
* anything else is :class:`StoredConfigUnusable`. The same row fails the same
  way every time, so the job must not run unchecked and must not be tried
  forever. The caller refuses it with the cause.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from fastapi import HTTPException

from orchestrator.services.grant_enforcement import GrantDenied
from orchestrator.services.model_availability import ModelUnavailable
from orchestrator.services.transient_errors import is_outage

#: The refusal's reason, as ``JobStartRefusal.reason`` carries it.
REFUSAL_REASON = "stored_config_unusable"

_MAX_CAUSE_CHARS = 500


class StoredConfigUnusable(Exception):
    """The stored configuration cannot be resolved or checked. ``str()`` is
    the text for the job's error message or the answer to the caller."""


@contextmanager
def stored_config_check() -> Iterator[None]:
    """Around resolving a job's stored configuration and checking its grants.

    Keep credential injection and writes outside: what fails there is not the
    stored configuration.
    """
    try:
        yield
    except (GrantDenied, ModelUnavailable):
        raise
    except Exception as exc:
        if is_outage(exc):
            raise
        raise StoredConfigUnusable(
            "This job's stored configuration cannot be resolved or checked "
            f"against its capability grants, so the job cannot run: {_cause(exc)}"
        ) from exc


def _cause(exc: Exception) -> str:
    text = str(exc.detail if isinstance(exc, HTTPException) else exc).strip()
    name = type(exc).__name__
    return f"{name}: {text[:_MAX_CAUSE_CHARS]}" if text else name


__all__ = ["REFUSAL_REASON", "StoredConfigUnusable", "stored_config_check"]
