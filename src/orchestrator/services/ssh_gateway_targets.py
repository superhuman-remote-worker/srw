"""Resolve a session's workspace liveness for the SSH gateway.

Liveness here is THREE independent axes, and conflating them produces a
resolver that is wrong in the most common case:

  session   threads.status
  lane      threads.execution_lane plus its retirement marker
  workspace workspace_container.status / vm.status

An *ended* session routinely still has a *ready* workspace until the idle
sweeper fires — that sweeper's own query keys on exactly that combination.
Refusing SSH there is correct, but the reason we report must come from the
session axis while the workspace fields are derived independently, or the
negative controls become untestable.
"""

from __future__ import annotations

from typing import Any

STATE_LIVE = "live"
STATE_ENDING = "ending"
STATE_SUSPENDED = "suspended"
STATE_RECLAIMED = "reclaimed"
STATE_RESTORING = "restoring"
STATE_ENDED = "ended"
STATE_NEVER_PROVISIONED = "never_provisioned"
STATE_VM_UNSUPPORTED = "vm_unsupported"
# Both are real, currently-written workspace_container statuses
# (container_provisioner.py writes "failed" on PVC/provision failure and
# "deleted" on teardown) and both are in the spec's §7.1 status set. They used
# to fall through to STATE_NEVER_PROVISIONED, which the gateway prints as the
# user-facing reason — telling someone their workspace was never provisioned
# when it in fact failed, or was deleted, sends them after the wrong problem.
# Exactly the defect STATE_STALE_BINDING was added for, eleven lines down.
STATE_FAILED = "failed"
STATE_DELETED = "deleted"
# Not returned by resolve_workspace_state() itself — the endpoint reports
# this when workspace_container.status IS "ready" (genuinely provisioned)
# but resolve_remote_workspace_target() raises CanvasSSHError: a missing/
# unattested _workspace_binding, a stale generation, or a malformed SSH
# identity. Collapsing that into STATE_NEVER_PROVISIONED would send an
# operator after the wrong problem — the workspace exists, its SSH
# attestation doesn't. Defined here (not inline in main.py) so it shares
# the same import/reuse path as the other STATE_* constants.
STATE_STALE_BINDING = "stale_binding"
# Not returned by resolve_workspace_state() either: the container access
# admit (routers/ssh_access.internal_container_ssh_access) answers it for a
# stateless Session whose workspace is being brought back -- an idle release
# past its point of no return, or an asleep workspace the connection woke.
# The resolver keeps answering "ending" for a pending idle release and
# "suspended" for an asleep workspace; the gateway asks the admit then.
STATE_WAKING = "waking"
# The admit's answers too, for a Session on a volume whose last wake did not
# find it: the volume is gone, or another claim has its name. Reconnecting
# does not help. The public Session view gives the same codes as its reasons.
STATE_VOLUME_MISSING = "volume_missing"
STATE_VOLUME_REPLACED = "volume_replaced"


def workspace_restore_on_its_way(workspace: Any) -> bool:
    """A stateless Session's workspace record at a stage of a restore into a
    new Pod: its files are on their way back.

    A ``restore`` creation armed on the asleep record (a wake) or on the
    deleted one (a Resume, or a wake once the released Pod's runtime is
    cleared), the new Pod ``created``, all with the restore marker; then
    ``restoring`` until the extract publishes the record ready. The asleep
    record without an armed creation is not one: nothing brings it back yet.
    Decided from the workspace record alone; the caller checks that the
    Session is not ended. The one reader of this shape for SSH
    (:func:`resolve_workspace_state`) and for the IDE status
    (``routers/thread_files``).
    """
    if not isinstance(workspace, dict):
        return False
    status = workspace.get("status")
    if status == "restoring":
        return True
    creation = workspace.get("_runtime_creation")
    return (
        status in {"suspended", "deleted", "created"}
        and workspace.get("_snapshot_restore_required") is True
        and isinstance(creation, dict)
        and creation.get("mode") == "restore"
    )


def resolve_workspace_state(thread: dict[str, Any], metadata: dict[str, Any]) -> str:
    """Collapse the three axes into the single state the gateway reports.

    ``metadata`` MUST already be parsed — asyncpg returns JSONB as ``str``.
    """
    if (thread.get("status") or "") == "ended":
        return STATE_ENDED

    lane = thread.get("execution_lane") or "pinned"
    if lane == "pinned":
        if thread.get("runtime_retirement_token"):
            return STATE_ENDING
    elif metadata.get("_stateless_workspace_retirement_pending") or metadata.get(
        "_stateless_claim_retirement"
    ):
        return STATE_ENDING

    container = metadata.get("workspace_container") or {}
    # Not "is the key absent": _setup_gitea writes git_remote_url/repo_name onto
    # every thread regardless of tier, so the key is always there. Absence of a
    # *status* is what means never provisioned.
    status = container.get("status")
    if not status:
        return STATE_NEVER_PROVISIONED

    if status == "suspended":
        return STATE_RECLAIMED if container.get("volume_reclaimed") else STATE_SUSPENDED
    if status in {"restoring", "creating", "created", "pending", "suspending"}:
        return STATE_RESTORING
    if status == "ready":
        return STATE_LIVE
    if status == "failed":
        return STATE_FAILED
    if status == "deleted":
        # During every wake, and after End followed by Resume, the released
        # Pod's record is ``deleted`` for some seconds with a restore armed:
        # the files are on their way into a new Pod, not gone. The thread is
        # not ended here (checked above).
        if workspace_restore_on_its_way(container):
            return STATE_RESTORING
        if lane == "pinned" and thread.get("status") == "suspended":
            return STATE_SUSPENDED
        if lane == "pinned" and thread.get("status") == "created":
            # Resumed, and its next Pod is planned after some seconds.
            return STATE_RESTORING
        return STATE_DELETED
    # Everything in the spec's §7.1 status set is now matched above, so this
    # is reached only by a status this module has never heard of. Reporting
    # "never provisioned" for an unknown value is the conservative choice —
    # it refuses — but it is a guess, not a fact, unlike the branches above.
    return STATE_NEVER_PROVISIONED
