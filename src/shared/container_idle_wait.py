"""Whether a container job waits for a person, and on which Pod.

Pure functions over a job row's fields; no I/O. They say only what the idle
episode would time. They grant no release, cleanup or execution authority.
"""

from __future__ import annotations

from uuid import UUID

from shared.operator_pause_hold import public_pause_hold_current
from shared.workspace_idle_policy import RuntimeIdentity

_WAIT_KIND_BY_STATUS = {
    "pending_review": "human_review",
    "waiting_for_reply": "human_message",
}


def container_job_wait_kind(
    *, status: str, assigned_agent_id: object, context: dict
) -> str | None:
    """The idle wait kind of a job that waits for a person; None otherwise.

    A job with an assigned agent is never waiting, whatever its status. A
    ``paused`` job waits only under :func:`public_pause_hold_current`.
    """
    if assigned_agent_id is not None:
        return None
    if status == "paused":
        return "human_pause" if public_pause_hold_current(context) else None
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
