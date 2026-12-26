"""A person's connection to a stateless Session's workspace Pod.

An SSH (or SFTP) connection through the gateway and the browser IDE each hold
an access lease (``orchestrator.services.workspace_access_leases``) on the
Session while they are open. The idle release's Begin refuses a Session with a
live lease, and one whose last lease ended less than the wait ago, under the
thread's row lock; taking a lease takes the same lock.

A caller reads the Session before it takes its lease, so a release can Begin
in between. :func:`confirm_session_access_lease`, called once the lease is
taken, closes that gap: the acquire's row lock orders it against Begin and
against the release's mark, so reading the thread again sees every release
the lease did not stop. A release that has not reached its mark is cancelled
(the person connected); anything else that no longer serves the same live Pod
gives the lease back.

An SSH connection to a Session whose workspace an idle release put to sleep
wakes it (:func:`admit_session_ssh_access`): no message, no input and no
agent turn; the scheduled ensure brings its files back into a new Pod and the
person is told to reconnect. A connection to an awake Session whose restore is
on its way schedules that ensure again, so a restore that failed once is tried
again. When the last wake did not find the volume the files are on, the person
is told that instead (``volume_missing``, ``volume_replaced``); the ensure runs
all the same, for a volume that is there again. The IDE never wakes a Session.

Every decision about a pending release goes by its marker
(``shared.session_retirement.classify_pending_retirement``), never by the
workspace's status; once a protocol acknowledgement is recorded, that
parser's drift check also reads the workspace record.
"""

from __future__ import annotations

import hashlib
import hmac
from collections.abc import Callable, Mapping
from typing import Any
from uuid import UUID

from orchestrator.services.session_workspace_view import wake_volume_reason
from orchestrator.services.ssh_gateway_targets import (
    STATE_ENDED,
    STATE_ENDING,
    STATE_LIVE,
    STATE_STALE_BINDING,
    STATE_WAKING,
    resolve_workspace_state,
    workspace_restore_on_its_way,
)
from orchestrator.services.stateless_workspace_gate import thread_metadata_object
from orchestrator.services.workspace_access_leases import (
    acquire_access_lease,
    close_access_lease,
    renew_access_lease,
)
from shared.session_retirement import (
    PENDING_IDLE_RELEASE,
    PENDING_RETIREMENT_NONE,
    PENDING_RETIREMENT_OTHER,
    classify_pending_retirement,
)

STATE_READY = "ready"
# The idle release's record for people names why a connection cancelled it.
PERSON_CONNECTED = "person_connected"
# A Session in one of these was woken already; the ensure brings its
# workspace back (it is single-flight, so scheduling it again costs nothing).
_AWAKE_STATUSES = frozenset({"created", "active", "awaiting_user"})


def container_access_binding(runtime_incarnation: str) -> str:
    """The binding an SSH lease carries: the live Pod, named by its UID only.

    ``_workspace_binding`` is not proof of the live Pod's host key (a restore
    need not refresh it), so it is not part of the binding.
    """
    return hashlib.sha256(runtime_incarnation.encode()).hexdigest()


def _is_ended(thread: Mapping[str, Any] | None) -> bool:
    return thread is None or (thread.get("status") or "") == "ended"


def _session_refusal_state(
    thread: Mapping[str, Any] | None, metadata: Mapping[str, Any]
) -> str:
    """What a connection to a Session that does not serve it is told."""
    if _is_ended(thread):
        return STATE_ENDED
    kind, _marker = classify_pending_retirement(metadata)
    if kind == PENDING_IDLE_RELEASE:
        return STATE_WAKING
    if kind == PENDING_RETIREMENT_OTHER:
        return STATE_ENDING
    state = resolve_workspace_state(dict(thread), dict(metadata))
    # Ready, but no longer the Pod the connection was given.
    return STATE_STALE_BINDING if state == STATE_LIVE else state


def _serves(
    thread: Mapping[str, Any] | None,
    metadata: Mapping[str, Any],
    runtime_incarnation: str | None,
) -> bool:
    """The Session still serves the same live Pod: not ended, no pending
    retirement, the workspace ``ready`` with that Pod's UID."""
    if (
        _is_ended(thread)
        or classify_pending_retirement(metadata)[0] != PENDING_RETIREMENT_NONE
    ):
        return False
    workspace = metadata.get("workspace_container")
    return (
        isinstance(workspace, Mapping)
        and workspace.get("status") == "ready"
        and isinstance(runtime_incarnation, str)
        and bool(runtime_incarnation)
        and workspace.get("_runtime_incarnation") == runtime_incarnation
    )


async def confirm_session_access_lease(
    store: Any,
    thread_id: str,
    lease_id: str,
    *,
    runtime_incarnation: str | None,
) -> str:
    """Keep or give back a lease just taken on a Session's workspace Pod.

    Reads the thread again. A pending idle release that has not reached its
    mark is cancelled (the person connected) and the lease is kept; a cancel
    that loses (the release was marked, or End took it over) is judged by the
    thread read after it. Answers ``"ready"`` while the Session still serves
    the same live Pod; otherwise closes the lease and answers the state the
    person is told. A thread that is not on the stateless lane has no idle
    release: its lease stands.
    """
    thread = await store.get_thread(thread_id)
    if thread is not None and thread.get("execution_lane") != "stateless":
        return STATE_READY
    metadata = thread_metadata_object(thread)
    kind, marker = classify_pending_retirement(metadata)
    if (
        not _is_ended(thread)
        and kind == PENDING_IDLE_RELEASE
        and not marker["process_stage_started"]
    ):
        await store.cancel_stateless_thread_idle_release(
            thread_id,
            terminal_token=marker["terminal_token"],
            reason=PERSON_CONNECTED,
        )
        thread = await store.get_thread(thread_id)
        metadata = thread_metadata_object(thread)
    if _serves(thread, metadata, runtime_incarnation):
        return STATE_READY
    await close_access_lease(store, lease_id)
    return _session_refusal_state(thread, metadata)


def _is_container_session(
    thread: Mapping[str, Any],
    metadata: Mapping[str, Any],
    thread_is_vm_tier: Callable[[dict, dict, dict], bool],
) -> bool:
    """A stateless Session whose workspace is a Kubernetes Pod."""
    if thread.get("execution_lane") != "stateless":
        return False
    workspace = metadata.get("workspace_container")
    vm = metadata.get("vm")
    if thread_is_vm_tier(
        dict(metadata),
        dict(workspace) if isinstance(workspace, Mapping) else {},
        dict(vm) if isinstance(vm, Mapping) else {},
    ):
        return False
    binding = metadata.get("_workspace_binding")
    return isinstance(binding, Mapping) and str(
        binding.get("backing_id") or ""
    ).startswith(("k8s-pod:", "k8s-pvc:"))


async def _wake(
    store: Any,
    thread_id: str,
    workspace: Mapping[str, Any],
    schedule_stateless_workspace_ensure: Callable[[str], Any] | None,
) -> str:
    """Wake an asleep Session for a connection and have its workspace brought
    back; schedule the ensure also when it was awake already. Answers
    ``waking`` then, or why the last wake of ``workspace`` found no volume;
    when the wake lost (End took the Session meanwhile), nothing is scheduled
    and the answer comes from the thread read again."""
    if not await store.wake_suspended_stateless_thread_for_access(thread_id):
        current = await store.get_thread(thread_id)
        if current is None or (current.get("status") or "") not in _AWAKE_STATUSES:
            return _session_refusal_state(current, thread_metadata_object(current))
    if schedule_stateless_workspace_ensure is not None:
        schedule_stateless_workspace_ensure(thread_id)
    return wake_volume_reason(workspace) or STATE_WAKING


async def admit_session_ssh_access(
    store: Any,
    thread_id: str,
    thread: Mapping[str, Any],
    *,
    holder: str,
    thread_is_vm_tier: Callable[[dict, dict, dict], bool],
    container_provisioner: Any,
    schedule_stateless_workspace_ensure: Callable[[str], Any] | None,
) -> dict[str, Any]:
    """What one SSH connection to a Session's workspace is given.

    ``{"state": "ready", "lease_id", "binding"}`` with a lease on the live
    Pod (``ready``, with or without an old restore marker); otherwise
    ``{"state": ...}``: ``waking`` for a release past its mark, a release cut
    off between its settle and its finish, and an asleep Session (which this
    wakes); ``ending`` for End's pending marker; and the target read's own
    state for anything else, including a thread that is not such a Session.
    An awake Session whose restore is on its way has its ensure scheduled
    again (single-flight) and is answered ``restoring`` as before. A wake or a
    restore whose last pass did not find the volume is answered
    ``volume_missing`` or ``volume_replaced`` instead.
    """
    from orchestrator.services.thread_retirement import stateless_workspace_asleep_for

    metadata = thread_metadata_object(thread)
    if not _is_container_session(thread, metadata, thread_is_vm_tier):
        return {"state": resolve_workspace_state(dict(thread), metadata)}

    may_cancel = True
    while True:
        if _is_ended(thread):
            return {"state": STATE_ENDED}
        kind, marker = classify_pending_retirement(metadata)
        if kind == PENDING_RETIREMENT_OTHER:
            return {"state": STATE_ENDING}
        if kind == PENDING_RETIREMENT_NONE:
            break
        if marker["process_stage_started"] or not may_cancel:
            return {"state": STATE_WAKING}
        # Before its mark the release touched nothing: the Pod serves on.
        await store.cancel_stateless_thread_idle_release(
            thread_id,
            terminal_token=marker["terminal_token"],
            reason=PERSON_CONNECTED,
        )
        may_cancel = False
        thread = await store.get_thread(thread_id)
        metadata = thread_metadata_object(thread)

    workspace = metadata.get("workspace_container")
    workspace = workspace if isinstance(workspace, Mapping) else {}
    runtime_incarnation = workspace.get("_runtime_incarnation")
    if await stateless_workspace_asleep_for(
        thread_id,
        workspace,
        runtime_incarnation,
        container_provisioner=container_provisioner,
    ):
        return {
            "state": await _wake(
                store, thread_id, workspace, schedule_stateless_workspace_ensure
            )
        }
    if (
        workspace.get("status") == "ready"
        and isinstance(runtime_incarnation, str)
        and runtime_incarnation
    ):
        lease_id = await acquire_access_lease(
            store,
            owner_kind="thread",
            owner_id=thread_id,
            access_kind="ssh",
            holder=holder,
            runtime_incarnation=runtime_incarnation,
        )
        state = await confirm_session_access_lease(
            store, thread_id, lease_id, runtime_incarnation=runtime_incarnation
        )
        if state != STATE_READY:
            return {"state": state}
        return {
            "state": STATE_READY,
            "lease_id": lease_id,
            "binding": container_access_binding(runtime_incarnation),
        }
    if (thread.get("status") or "") in _AWAKE_STATUSES and workspace_restore_on_its_way(
        workspace
    ):
        # The ensure that should bring the files back may have failed, and
        # nothing runs it again until something asks; this connection does.
        if schedule_stateless_workspace_ensure is not None:
            schedule_stateless_workspace_ensure(thread_id)
        volume_reason = wake_volume_reason(workspace)
        if volume_reason is not None:
            return {"state": volume_reason}
    return {"state": resolve_workspace_state(dict(thread), metadata)}


async def _session_lease_is_held_by(
    pool: Any, lease_id: str, *, thread_id: str, holder: str
) -> bool:
    try:
        lease_uuid = UUID(str(lease_id))
    except ValueError:
        return False
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT owner_kind, owner_id, holder FROM workspace_access_leases "
            "WHERE id = $1",
            lease_uuid,
        )
    return (
        row is not None
        and row["owner_kind"] == "thread"
        and str(row["owner_id"]) == str(thread_id)
        and row["holder"] == holder
    )


async def renew_session_ssh_access(
    store: Any,
    thread_id: str,
    thread: Mapping[str, Any],
    *,
    lease_id: str,
    holder: str,
    binding: str,
) -> bool:
    """Extend one connection's lease while it still names the live Pod.

    False for a lease of another thread or holder, and when the workspace's
    current Pod is not the one the binding names (a replaced Pod ends the
    lease), as when the lease is closed or expired.
    """
    if not await _session_lease_is_held_by(
        store, lease_id, thread_id=thread_id, holder=holder
    ):
        return False
    workspace = thread_metadata_object(thread).get("workspace_container")
    runtime_incarnation = (
        workspace.get("_runtime_incarnation")
        if isinstance(workspace, Mapping)
        else None
    )
    if not isinstance(runtime_incarnation, str) or not runtime_incarnation:
        return False
    if not hmac.compare_digest(
        container_access_binding(runtime_incarnation), str(binding)
    ):
        return False
    return await renew_access_lease(store, lease_id)


async def close_session_ssh_access(
    store: Any, thread_id: str, *, lease_id: str, holder: str
) -> bool:
    """Close one connection's lease; False for a lease that is not its own."""
    if not await _session_lease_is_held_by(
        store, lease_id, thread_id=thread_id, holder=holder
    ):
        return False
    await close_access_lease(store, lease_id)
    return True
