"""Whether a container job waits for a person, and on which Pod.

Pure functions over a job row's fields; no I/O. They say only what the idle
episode would time. They grant no release, cleanup or execution authority.
"""

from __future__ import annotations

from uuid import UUID

from shared.operator_pause_hold import (
    OPERATOR_PAUSE_HOLD_CONTEXT_KEY,
    OPERATOR_PAUSE_HOLD_VERSION,
)
from shared.worker_execution_hold import WORKER_EXECUTION_HOLD_KEY
from shared.workspace_idle_policy import RuntimeIdentity

_WAIT_KIND_BY_STATUS = {
    "pending_review": "human_review",
    "waiting_for_reply": "human_message",
}


def _public_pause_held(context: dict) -> bool:
    """A hold the public Pause wrote, and no worker execution hold.

    The same rule as the idle-owner check of
    ``PostgresDB.prepare_managed_repository_workspace_cleanup_intent``: only
    a person's explicit Resume lifts this hold. A recovery hold (another
    ``source``) or an unknown command outcome is not a wait for a person.
    """
    if not isinstance(context, dict) or WORKER_EXECUTION_HOLD_KEY in context:
        return False
    pause = context.get(OPERATOR_PAUSE_HOLD_CONTEXT_KEY)
    return (
        isinstance(pause, dict)
        and type(pause.get("version")) is int
        and pause["version"] == OPERATOR_PAUSE_HOLD_VERSION
        and pause.get("source") == "public_pause"
        and isinstance(pause.get("hold_id"), str)
        and bool(pause["hold_id"])
    )


def container_job_wait_kind(
    *, status: str, assigned_agent_id: object, context: dict
) -> str | None:
    """The idle wait kind of a job that waits for a person; None otherwise.

    A job with an assigned agent is never waiting, whatever its status.
    """
    if assigned_agent_id is not None:
        return None
    if status == "paused":
        return "human_pause" if _public_pause_held(context) else None
    return _WAIT_KIND_BY_STATUS.get(status)


def _uuid_text(value: object) -> str | None:
    """``value`` when it is a UUID in its canonical text form, else None.

    The episode store accepts identity fields only in this form.
    """
    if not isinstance(value, str):
        return None
    try:
        return value if str(UUID(value)) == value else None
    except ValueError:
        return None


def container_job_runtime_identity(
    job_id: str | UUID, context: dict
) -> RuntimeIdentity | None:
    """The ready Kubernetes Pod a job's workspace runs on; None without one.

    ``runtime_generation`` is ``_workspace_binding.generation`` and
    ``runtime_uid`` is ``workspace_container._runtime_incarnation`` (the
    Pod's UID). ``job_id`` may be a string or the ``UUID`` a database driver
    hands out for the id column; the identity carries it as a string.
    """
    job_id = str(job_id)
    if not isinstance(context, dict):
        return None
    workspace = context.get("workspace_container")
    binding = context.get("_workspace_binding")
    if not isinstance(workspace, dict) or not isinstance(binding, dict):
        return None
    if (
        workspace.get("provisioner") != "k8s"
        or workspace.get("status") != "ready"
        or binding.get("kind") != "remote"
    ):
        return None
    owner_id = _uuid_text(job_id)
    generation = _uuid_text(binding.get("generation"))
    pod_uid = _uuid_text(workspace.get("_runtime_incarnation"))
    if owner_id is None or generation is None or pod_uid is None:
        return None
    return RuntimeIdentity("job", owner_id, "kubernetes", generation, pod_uid)


__all__ = ["container_job_runtime_identity", "container_job_wait_kind"]
