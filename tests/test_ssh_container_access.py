"""The SSH gateway's access route for a stateless Session's workspace Pod.

``POST /api/internal/ssh-container-access/{action}``: the gateway's signed
proof, the owner lookup, and what the Session's state gives a connection: a
lease on a live Pod, a cancelled idle release, a woken Session, or the state
the person is told. Fakes only, built as ``test_ssh_gateway_vm_access_route.py``
builds them; the lease store's functions are replaced by a recorder. The real
database is exercised in ``tests/test_stateless_idle_release_real_postgres.py``.
"""

from __future__ import annotations

import hashlib
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncssh
import pytest
from fastapi import HTTPException

from orchestrator.routers.ssh_access import (
    SshAccessDependencies,
    internal_container_ssh_access,
)
from orchestrator.schemas.ssh_access import VMGatewayAccessRequest
from orchestrator.services import session_workspace_access as access_module
from orchestrator.services.ssh_gateway_vm_access_proof import mint_vm_access_proof
from orchestrator.services.workspace_suspension import _thread_is_vm_tier

OWNER = "11111111-1111-4111-8111-111111111111"
THREAD = "22222222-2222-4222-8222-222222222222"
OTHER_THREAD = "33333333-3333-4333-8333-333333333333"
POD_UID = "0b7f8c1e-2d3a-4c5b-9e6f-7a8b9c0d1e2f"
NEW_POD_UID = "9a8b7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d"
CONNECTION = "a" * 32
HOLDER = f"{OWNER}:{CONNECTION}"
HANDLE = "s-7f3a91c2"


def binding_of(uid: str) -> str:
    return hashlib.sha256(uid.encode()).hexdigest()


def session(status="awaiting_user", lane="stateless", **workspace):
    """A Session row as ``get_thread`` returns it."""
    container = {
        "status": "ready",
        "provisioner": "k8s",
        "_runtime_incarnation": POD_UID,
    }
    container.update(workspace)
    return {
        "id": THREAD,
        "status": status,
        "execution_lane": lane,
        "metadata": {
            "workspace_container": container,
            "_workspace_binding": {"backing_id": f"k8s-pod:agent-workspaces:{POD_UID}"},
        },
    }


def asleep(status):
    """What a finished idle release leaves (with the Session's own status)."""
    thread = session(status=status)
    thread["metadata"]["workspace_container"].update(
        {"status": "suspended", "_snapshot_restore_required": True}
    )
    return thread


def releasing(*, marked: bool, token: int = 3, disposition: str = "suspended"):
    """A Session whose idle release (or End) is pending."""
    thread = session(status="suspended" if disposition == "suspended" else "ended")
    thread["metadata"]["_stateless_workspace_retirement_pending"] = True
    thread["metadata"]["_stateless_claim_retirement"] = {
        "terminal_token": token,
        "disposition": disposition,
        "process_stage_started": marked,
        "claimant_quiesced": True,
        "shell_retirement_required": True,
        "resident_cleanup_required": True,
        "residents_retired": False,
        "remote_retired": False,
        "permanent": False,
        "runtime_incarnation": POD_UID,
    }
    return thread


class Leases:
    """The lease store's functions, recording every call, with a lease table."""

    def __init__(self):
        self.calls: list[tuple[str, dict]] = []
        self.rows: dict[str, dict] = {}
        self.renew_answer = True

    async def acquire_access_lease(self, pool, **kwargs):
        self.calls.append(("acquire", kwargs))
        lease_id = str(uuid4())
        self.rows[lease_id] = {
            "owner_kind": kwargs["owner_kind"],
            "owner_id": kwargs["owner_id"],
            "holder": kwargs["holder"],
        }
        return lease_id

    async def renew_access_lease(self, pool, lease_id):
        self.calls.append(("renew", {"lease_id": lease_id}))
        return self.renew_answer

    async def close_access_lease(self, pool, lease_id):
        self.calls.append(("close", {"lease_id": lease_id}))

    def named(self, name):
        return [kwargs for call, kwargs in self.calls if call == name]


class Store:
    """The route's store: the owner lookups, the thread reads in order, the
    release's cancel, the wake, and the lease table's owner read."""

    def __init__(self, leases: Leases, *threads):
        self.leases = leases
        self.threads = list(threads)
        self.reads = 0
        self.get_thread_id_by_ssh_handle = AsyncMock(return_value=THREAD)
        self.resolve_user_by_ssh_fingerprint = AsyncMock(return_value={"id": OWNER})
        self.cancel_stateless_thread_idle_release = AsyncMock(return_value=True)
        self.wake_suspended_stateless_thread_for_access = AsyncMock(return_value=True)

    async def get_thread(self, thread_id):
        assert thread_id == THREAD
        thread = self.threads[min(self.reads, len(self.threads) - 1)]
        self.reads += 1
        return thread

    @asynccontextmanager
    async def acquire(self):
        yield self

    async def fetchrow(self, sql, lease_id):
        assert "FROM workspace_access_leases" in sql
        return self.leases.rows.get(str(lease_id))


class Provisioner:
    """Answers the settled suspension the asleep shape needs."""

    def __init__(self, settled=True):
        self.settled = settled
        self.reads: list[tuple] = []

    async def get_settled_workspace_suspension(
        self, owner, *, expected_runtime_incarnation
    ):
        self.reads.append((owner.id, expected_runtime_incarnation))
        return {"target_disposition": "suspended"} if self.settled else None


@pytest.fixture
def gateway(monkeypatch):
    monkeypatch.setenv("SSH_GATEWAY_PUBLIC_HOST_KEYS", "/public/gateway.pub")
    return asyncssh.generate_private_key("ssh-ed25519")


@pytest.fixture
def leases(monkeypatch):
    recorder = Leases()
    for name in ("acquire_access_lease", "renew_access_lease", "close_access_lease"):
        monkeypatch.setattr(access_module, name, getattr(recorder, name))
    return recorder


def route(gateway, store, *, provisioner=None, scheduled=None):
    return SshAccessDependencies(
        store=store,
        operations=SimpleNamespace(
            host_keys=SimpleNamespace(
                load=lambda _paths: [
                    {"public_key": gateway.export_public_key().decode()}
                ]
            ),
            thread_is_vm_tier=_thread_is_vm_tier,
        ),
        require_internal=AsyncMock(),
        user_can_access_ide_entity=AsyncMock(return_value=True),
        container_provisioner=provisioner or Provisioner(),
        schedule_stateless_workspace_ensure=(
            scheduled.append if scheduled is not None else None
        ),
    )


def signed(gateway, action="admit", **lease):
    return VMGatewayAccessRequest(
        proof=mint_vm_access_proof(
            gateway,
            connection_id=CONNECTION,
            handle=HANDLE,
            fingerprint="SHA256:person",
            action=action,
            **lease,
        )
    )


async def call(gateway, dependencies, action="admit", **lease):
    return await internal_container_ssh_access(
        action, object(), signed(gateway, action, **lease), dependencies=dependencies
    )


@pytest.mark.asyncio
async def test_admit_on_a_ready_session_acquires_a_lease(gateway, leases):
    store = Store(leases, session())
    scheduled = []

    answer = await call(gateway, route(gateway, store, scheduled=scheduled))

    [acquired] = leases.named("acquire")
    assert answer == {
        "state": "ready",
        "lease_id": next(iter(leases.rows)),
        "binding": binding_of(POD_UID),
    }
    assert acquired == {
        "owner_kind": "thread",
        "owner_id": THREAD,
        "access_kind": "ssh",
        "holder": HOLDER,
        "runtime_incarnation": POD_UID,
    }
    # The lease stands: the thread read again after it is still the same Pod.
    assert store.reads == 2
    assert leases.named("close") == []
    store.cancel_stateless_thread_idle_release.assert_not_awaited()
    store.wake_suspended_stateless_thread_for_access.assert_not_awaited()
    assert scheduled == []


@pytest.mark.asyncio
async def test_admit_on_a_ready_session_with_an_old_restore_marker_acquires_a_lease(
    gateway, leases
):
    """A ``ready`` record with the restore marker comes from older code; its
    Pod serves today and nothing clears the marker (ruling V51)."""
    old = session(_snapshot_restore_required=True)
    store = Store(leases, old)

    answer = await call(gateway, route(gateway, store))

    assert answer["state"] == "ready"
    assert answer["binding"] == binding_of(POD_UID)
    assert len(leases.named("acquire")) == 1
    assert leases.named("close") == []


@pytest.mark.asyncio
async def test_admit_on_a_sleeping_session_wakes_it_and_answers_waking(gateway, leases):
    store = Store(leases, asleep("suspended"))
    provisioner = Provisioner()
    scheduled = []

    answer = await call(
        gateway, route(gateway, store, provisioner=provisioner, scheduled=scheduled)
    )

    assert answer == {"state": "waking"}
    store.wake_suspended_stateless_thread_for_access.assert_awaited_once_with(THREAD)
    assert scheduled == [THREAD]
    assert provisioner.reads == [(THREAD, POD_UID)]
    assert leases.calls == []
    store.cancel_stateless_thread_idle_release.assert_not_awaited()


@pytest.mark.asyncio
async def test_admit_on_an_asleep_workspace_of_a_session_already_awake_schedules_the_ensure(
    gateway, leases
):
    """A Session woken earlier (by a message or a connection) whose workspace
    is still asleep: the wake changes nothing, and the ensure is scheduled
    again so that something brings the workspace back (ruling V52.4)."""
    store = Store(leases, asleep("awaiting_user"))
    store.wake_suspended_stateless_thread_for_access.return_value = False
    scheduled = []

    answer = await call(gateway, route(gateway, store, scheduled=scheduled))

    assert answer == {"state": "waking"}
    store.wake_suspended_stateless_thread_for_access.assert_awaited_once_with(THREAD)
    assert scheduled == [THREAD]
    assert leases.calls == []


@pytest.mark.asyncio
async def test_an_asleep_workspace_without_a_settled_suspension_is_not_woken(
    gateway, leases
):
    store = Store(leases, asleep("suspended"))
    scheduled = []

    answer = await call(
        gateway,
        route(
            gateway, store, provisioner=Provisioner(settled=False), scheduled=scheduled
        ),
    )

    assert answer == {"state": "suspended"}
    store.wake_suspended_stateless_thread_for_access.assert_not_awaited()
    assert scheduled == []
    assert leases.calls == []


@pytest.mark.asyncio
async def test_admit_before_the_process_stage_cancels_the_release(gateway, leases):
    store = Store(leases, releasing(marked=False, token=3), session())

    answer = await call(gateway, route(gateway, store))

    store.cancel_stateless_thread_idle_release.assert_awaited_once_with(
        THREAD, terminal_token=3, reason="person_connected"
    )
    assert answer["state"] == "ready"
    assert answer["binding"] == binding_of(POD_UID)
    assert len(leases.named("acquire")) == 1
    assert leases.named("close") == []


@pytest.mark.asyncio
async def test_admit_after_the_process_stage_answers_waking(gateway, leases):
    marked = releasing(marked=True)
    store = Store(leases, marked)
    scheduled = []

    answer = await call(gateway, route(gateway, store, scheduled=scheduled))

    assert answer == {"state": "waking"}
    store.cancel_stateless_thread_idle_release.assert_not_awaited()
    store.wake_suspended_stateless_thread_for_access.assert_not_awaited()
    assert scheduled == []
    assert leases.calls == []
    # Read once: nothing was cancelled, woken or leased.
    assert store.reads == 1


@pytest.mark.asyncio
async def test_a_cancel_that_loses_answers_from_the_thread_read_again(gateway, leases):
    """The release was marked (or End took it over) between the read and the
    cancel: answer from what is there then, never a 500."""
    marked_meanwhile = Store(leases, releasing(marked=False), releasing(marked=True))
    marked_meanwhile.cancel_stateless_thread_idle_release.return_value = False
    assert await call(gateway, route(gateway, marked_meanwhile)) == {"state": "waking"}

    ended_meanwhile = Store(
        leases, releasing(marked=False), releasing(marked=False, disposition="ended")
    )
    ended_meanwhile.cancel_stateless_thread_idle_release.return_value = False
    assert await call(gateway, route(gateway, ended_meanwhile)) == {"state": "ended"}
    assert leases.calls == []


@pytest.mark.asyncio
async def test_an_end_in_progress_is_not_told_waking(gateway, leases):
    # End sets the status first.
    assert await call(
        gateway,
        route(gateway, Store(leases, releasing(marked=False, disposition="ended"))),
    ) == {"state": "ended"}
    # A pending marker that is not an idle release's, on a Session not ended.
    foreign = releasing(marked=False)
    foreign["metadata"]["_stateless_claim_retirement"]["disposition"] = "ended"
    store = Store(leases, foreign)
    assert await call(gateway, route(gateway, store)) == {"state": "ending"}
    store.cancel_stateless_thread_idle_release.assert_not_awaited()
    assert leases.calls == []


@pytest.mark.asyncio
async def test_admit_on_a_session_being_restored_answers_its_state_and_takes_no_lease(
    gateway, leases
):
    restoring = session(status="created", _snapshot_restore_required=True)
    restoring["metadata"]["workspace_container"]["status"] = "restoring"
    store = Store(leases, restoring)

    assert await call(gateway, route(gateway, store)) == {"state": "restoring"}
    assert leases.calls == []
    store.wake_suspended_stateless_thread_for_access.assert_not_awaited()


def awake_with_workspace(**workspace):
    """An awake Session whose workspace record is ``workspace`` (no Pod
    serving)."""
    thread = session(status="awaiting_user")
    thread["metadata"]["workspace_container"].update(workspace)
    return thread


RESTORE_ARMED_ON_THE_DELETED_RECORD = {
    "status": "deleted",
    "_snapshot_restore_required": True,
    "_runtime_creation": {"mode": "restore"},
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "workspace",
    [
        RESTORE_ARMED_ON_THE_DELETED_RECORD,
        {**RESTORE_ARMED_ON_THE_DELETED_RECORD, "status": "created"},
        {"status": "restoring"},
    ],
    ids=["deleted-with-restore-armed", "restore-pod-created", "restoring"],
)
async def test_an_awake_session_whose_restore_is_on_its_way_has_it_asked_for_again(
    gateway, leases, workspace
):
    """The one ensure that should bring the files back failed, and nothing
    runs any more while the record still reads as a restore on its way: the
    connection schedules it again (single-flight) and is told ``restoring``."""
    store = Store(leases, awake_with_workspace(**workspace))
    scheduled = []

    answer = await call(gateway, route(gateway, store, scheduled=scheduled))

    assert answer == {"state": "restoring"}
    assert scheduled == [THREAD]
    assert leases.calls == []
    store.wake_suspended_stateless_thread_for_access.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_first_creation_is_not_scheduled_by_ssh(gateway, leases):
    store = Store(leases, awake_with_workspace(status="creating"))
    scheduled = []

    answer = await call(gateway, route(gateway, store, scheduled=scheduled))

    assert answer == {"state": "restoring"}
    assert scheduled == []
    assert leases.calls == []


@pytest.mark.asyncio
async def test_a_deleted_workspace_without_a_restore_is_not_scheduled(gateway, leases):
    store = Store(leases, awake_with_workspace(status="deleted"))
    scheduled = []

    answer = await call(gateway, route(gateway, store, scheduled=scheduled))

    assert answer == {"state": "deleted"}
    assert scheduled == []
    assert leases.calls == []


@pytest.mark.asyncio
async def test_no_schedule_callable_is_tolerated(gateway, leases):
    store = Store(leases, awake_with_workspace(**RESTORE_ARMED_ON_THE_DELETED_RECORD))

    answer = await call(gateway, route(gateway, store, scheduled=None))

    assert answer == {"state": "restoring"}
    assert leases.calls == []


@pytest.mark.asyncio
async def test_admit_on_a_pinned_session_answers_its_state_not_404(gateway, leases):
    suspended = session(lane="pinned", status="active")
    suspended["metadata"]["workspace_container"]["status"] = "suspended"
    scheduled = []

    answer = await call(
        gateway, route(gateway, Store(leases, suspended), scheduled=scheduled)
    )

    assert answer == {"state": "suspended"}
    assert leases.calls == []
    assert scheduled == []


@pytest.mark.asyncio
async def test_renew_and_close(gateway, leases):
    store = Store(leases, session())
    dependencies = route(gateway, store)
    admitted = await call(gateway, dependencies)
    mine = dict(lease_id=admitted["lease_id"], binding=admitted["binding"])
    theirs_id = await leases.acquire_access_lease(
        None,
        owner_kind="thread",
        owner_id=OTHER_THREAD,
        access_kind="ssh",
        holder=HOLDER,
        runtime_incarnation=POD_UID,
    )
    theirs = dict(lease_id=theirs_id, binding=admitted["binding"])

    assert await call(gateway, dependencies, "renew", **mine) == {"renewed": True}
    assert leases.named("renew") == [{"lease_id": admitted["lease_id"]}]
    assert await call(gateway, dependencies, "renew", **theirs) == {"renewed": False}
    assert await call(gateway, dependencies, "close", **theirs) == {"closed": False}
    assert len(leases.named("renew")) == 1
    assert leases.named("close") == []

    # Another holder of this thread's lease (another connection) is refused.
    leases.rows[admitted["lease_id"]]["holder"] = f"{OWNER}:{'b' * 32}"
    assert await call(gateway, dependencies, "renew", **mine) == {"renewed": False}
    leases.rows[admitted["lease_id"]]["holder"] = HOLDER

    # The Pod was replaced: the binding no longer names the live Pod.
    store.threads = [session(_runtime_incarnation=NEW_POD_UID)]
    assert await call(gateway, dependencies, "renew", **mine) == {"renewed": False}
    assert len(leases.named("renew")) == 1

    assert await call(gateway, dependencies, "close", **mine) == {"closed": True}
    assert leases.named("close") == [{"lease_id": admitted["lease_id"]}]


@pytest.mark.asyncio
async def test_an_unsigned_request_is_refused(gateway, leases):
    store = Store(leases, asleep("suspended"))
    dependencies = route(gateway, store, scheduled=[])

    forged = signed(gateway)
    forged.proof["fingerprint"] = "SHA256:other"
    with pytest.raises(HTTPException) as error:
        await internal_container_ssh_access(
            "admit", object(), forged, dependencies=dependencies
        )
    assert (error.value.status_code, error.value.detail) == (404, "No such workspace")

    other_key = asyncssh.generate_private_key("ssh-ed25519")
    with pytest.raises(HTTPException) as error:
        await internal_container_ssh_access(
            "admit", object(), signed(other_key), dependencies=dependencies
        )
    assert error.value.status_code == 404

    dependencies.user_can_access_ide_entity.return_value = False
    with pytest.raises(HTTPException) as error:
        await call(gateway, dependencies)
    assert error.value.status_code == 404

    with pytest.raises(HTTPException) as error:
        await internal_container_ssh_access(
            "wake", object(), signed(gateway), dependencies=dependencies
        )
    assert error.value.status_code == 404

    store.wake_suspended_stateless_thread_for_access.assert_not_awaited()
    assert leases.calls == []


@pytest.mark.asyncio
async def test_a_wake_that_loses_to_an_end_answers_from_the_thread_read_again(
    gateway, leases
):
    """End took the asleep Session between the read and the wake: nothing is
    woken or scheduled, and the person is told what is there then."""
    ended = asleep("ended")
    store = Store(leases, asleep("suspended"), ended)
    store.wake_suspended_stateless_thread_for_access.return_value = False
    scheduled = []

    answer = await call(gateway, route(gateway, store, scheduled=scheduled))

    assert answer == {"state": "ended"}
    assert scheduled == []
    assert leases.calls == []


@pytest.mark.asyncio
async def test_the_internal_key_is_checked_first_and_the_access_check_gets_the_proofs_owner(
    gateway, leases
):
    order = []
    user = {"id": OWNER}
    store = Store(leases, session())

    async def thread_of(handle):
        order.append(("handle", handle))
        return THREAD

    async def owner_of(fingerprint):
        order.append(("fingerprint", fingerprint))
        return user

    store.get_thread_id_by_ssh_handle = AsyncMock(side_effect=thread_of)
    store.resolve_user_by_ssh_fingerprint = AsyncMock(side_effect=owner_of)

    def host_keys(_paths):
        order.append("host_keys")
        return [{"public_key": gateway.export_public_key().decode()}]

    async def internal(request):
        order.append(("internal", request))

    dependencies = SshAccessDependencies(
        store=store,
        operations=SimpleNamespace(
            host_keys=SimpleNamespace(load=host_keys),
            thread_is_vm_tier=_thread_is_vm_tier,
        ),
        require_internal=AsyncMock(side_effect=internal),
        user_can_access_ide_entity=AsyncMock(return_value=True),
        container_provisioner=Provisioner(),
    )
    request = object()

    answer = await internal_container_ssh_access(
        "admit", request, signed(gateway), dependencies=dependencies
    )

    assert answer["state"] == "ready"
    assert order == [
        ("internal", request),
        "host_keys",
        ("handle", HANDLE),
        ("fingerprint", "SHA256:person"),
    ]
    dependencies.require_internal.assert_awaited_once_with(request)
    dependencies.user_can_access_ide_entity.assert_awaited_once_with(
        user, store, THREAD
    )

    # Without the internal key nothing is read at all.
    order.clear()
    dependencies.require_internal.side_effect = HTTPException(status_code=401)
    with pytest.raises(HTTPException) as refused:
        await internal_container_ssh_access(
            "admit", request, signed(gateway), dependencies=dependencies
        )
    assert refused.value.status_code == 401
    assert order == []
    assert len(leases.named("acquire")) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["awaiting_user", "active"])
async def test_admit_on_a_stateless_session_with_a_volume_acquires_a_lease(
    gateway, leases, status
):
    """A Session on a volume falls asleep like one without: the connection
    holds a lease on its Pod, so that it stays awake while a person works."""
    thread = session(status=status)
    thread["metadata"]["_workspace_binding"] = {
        "backing_id": "k8s-pvc:agent-workspaces:workspace-22222222"
    }
    store = Store(leases, thread)
    scheduled = []

    answer = await call(gateway, route(gateway, store, scheduled=scheduled))

    assert answer == {
        "state": "ready",
        "lease_id": next(iter(leases.rows)),
        "binding": binding_of(POD_UID),
    }
    [acquired] = leases.named("acquire")
    assert acquired["runtime_incarnation"] == POD_UID
    assert leases.named("close") == []
    assert scheduled == []


@pytest.mark.asyncio
async def test_admit_on_a_sleeping_session_with_a_volume_wakes_it(gateway, leases):
    thread = asleep("suspended")
    thread["metadata"]["_workspace_binding"] = {
        "backing_id": "k8s-pvc:agent-workspaces:workspace-22222222"
    }
    store = Store(leases, thread)
    scheduled = []

    assert await call(gateway, route(gateway, store, scheduled=scheduled)) == {
        "state": "waking"
    }
    store.wake_suspended_stateless_thread_for_access.assert_awaited_once_with(THREAD)
    assert scheduled == [THREAD]
    assert leases.calls == []


def without_its_volume(status, *, armed, released=POD_UID, **other):
    """Asleep on a volume, or its restore armed; a wake of the Pod
    ``released`` found that the volume is not there."""
    thread = asleep(status)
    thread["metadata"]["_workspace_binding"] = {
        "backing_id": "k8s-pvc:agent-workspaces:workspace-22222222"
    }
    workspace = thread["metadata"]["workspace_container"]
    workspace["restore_volume_missing"] = {
        "replaces_uid": released,
        "at": "2026-12-24T03:00:00+00:00",
        **other,
    }
    if armed:
        workspace.update(
            {
                "status": "deleted",
                "_runtime_incarnation": None,
                "_runtime_creation": {
                    "mode": "restore",
                    "attempted": False,
                    "replaces_uid": POD_UID,
                },
            }
        )
    return thread


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "armed"),
    [("suspended", False), ("awaiting_user", False), ("awaiting_user", True)],
    ids=["asleep", "woken", "restore-armed"],
)
@pytest.mark.parametrize(
    ("other", "state"),
    [
        ({}, "volume_missing"),
        ({"other_claim_uid": NEW_POD_UID}, "volume_replaced"),
    ],
)
async def test_a_session_whose_volume_is_gone_is_not_told_to_reconnect(
    gateway, leases, status, armed, other, state
):
    """No reconnect helps. The ensure still runs, for a claim that is there
    again: its pass clears the record and the next connection waits."""
    store = Store(leases, without_its_volume(status, armed=armed, **other))
    store.wake_suspended_stateless_thread_for_access.return_value = (
        status == "suspended"
    )
    scheduled = []

    answer = await call(gateway, route(gateway, store, scheduled=scheduled))

    assert answer == {"state": state}
    assert scheduled == [THREAD]
    assert leases.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(("armed", "state"), [(False, "waking"), (True, "restoring")])
async def test_a_missing_volume_of_an_earlier_pod_does_not_stop_a_connection(
    gateway, leases, armed, state
):
    thread = without_its_volume("awaiting_user", armed=armed, released=NEW_POD_UID)
    store = Store(leases, thread)

    assert await call(gateway, route(gateway, store, scheduled=[])) == {"state": state}


@pytest.mark.asyncio
async def test_a_wake_that_loses_to_an_end_says_ended_also_without_the_volume(
    gateway, leases
):
    thread = without_its_volume("suspended", armed=False)
    ended = {**thread, "status": "ended"}
    store = Store(leases, thread, ended)
    store.wake_suspended_stateless_thread_for_access.return_value = False
    scheduled = []

    answer = await call(gateway, route(gateway, store, scheduled=scheduled))

    assert answer == {"state": "ended"}
    assert scheduled == []


@pytest.mark.asyncio
@pytest.mark.parametrize("backing_id", ["docker:22222222", "", None])
async def test_admit_on_a_session_bound_to_no_pod_answers_live_and_takes_no_lease(
    gateway, leases, backing_id
):
    """No idle release puts such a Session to sleep: the admit answers the
    target read's ``live`` (the gateway serves it without a lease) and touches
    nothing."""
    thread = session()
    thread["metadata"]["_workspace_binding"] = {"backing_id": backing_id}
    store = Store(leases, thread)
    provisioner = Provisioner()
    scheduled = []

    answer = await call(
        gateway, route(gateway, store, provisioner=provisioner, scheduled=scheduled)
    )

    assert answer == {"state": "live"}
    assert leases.calls == []
    assert store.reads == 1
    assert provisioner.reads == []
    assert scheduled == []
    store.cancel_stateless_thread_idle_release.assert_not_awaited()
    store.wake_suspended_stateless_thread_for_access.assert_not_awaited()
