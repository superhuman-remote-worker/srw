"""The access lease an open IDE WebSocket holds on its job's workspace.

No database: the lease store's functions are replaced by recorders. The real
store is exercised in ``tests/test_workspace_access_leases_real_postgres.py``
and against the release in ``tests/test_container_idle_release_real_postgres.py``.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from orchestrator.routers import ide as ide_routes
from orchestrator.routers.ide import IdeDependencies
from orchestrator.services import ide_access_lease as lease_module
from orchestrator.services.ide_access_lease import (
    IdeAccessLease,
    ide_target_runtime_incarnation,
    ide_target_takes_lease,
)

JOB = "55555555-5555-4555-8555-555555555555"
SESSION = "66666666-6666-4666-8666-666666666666"
POD_UID = "0b7f8c1e-2d3a-4c5b-9e6f-7a8b9c0d1e2f"
POOL = object()


class StoreRecorder:
    """The four store functions the lease uses, recording every call."""

    def __init__(self):
        self.calls: list[tuple[str, dict]] = []
        self.lease_id = str(uuid4())
        self.renew_answer = True
        self.failure: Exception | None = None

    def _record(self, name, **kwargs):
        self.calls.append((name, kwargs))
        if self.failure is not None:
            raise self.failure

    async def acquire_access_lease(self, pool, **kwargs):
        self._record("acquire", pool=pool, **kwargs)
        return self.lease_id

    async def renew_access_lease(self, pool, lease_id):
        self._record("renew", pool=pool, lease_id=lease_id)
        return self.renew_answer

    async def close_access_lease(self, pool, lease_id):
        self._record("close", pool=pool, lease_id=lease_id)

    async def prune_access_leases(self, pool, **kwargs):
        self._record("prune", pool=pool, **kwargs)
        return 0

    def named(self, name):
        return [kwargs for call, kwargs in self.calls if call == name]


@pytest.fixture
def store(monkeypatch):
    recorder = StoreRecorder()
    for name in (
        "acquire_access_lease",
        "renew_access_lease",
        "close_access_lease",
        "prune_access_leases",
    ):
        monkeypatch.setattr(lease_module, name, getattr(recorder, name))
    return recorder


@pytest.fixture(autouse=True)
def no_prune_yet(monkeypatch):
    """Each test starts as if this process had never pruned."""
    monkeypatch.setattr(lease_module, "_last_prune_at", None)


def workspace_target(**overrides):
    base = dict(
        entity_id=JOB,
        owner_kind="job",
        backend="k8s",
        scope="workspace_container",
        host="10.42.0.7",
        port=38080,
        authority="10.42.0.7:38080",
        credential="c0ffee",
        identity=("ns", "workspace-x", POD_UID, "10.42.0.7", "pending_review", "job"),
    )
    base.update(overrides)
    return SimpleNamespace(**base)


def test_only_a_workspace_target_takes_a_lease():
    assert ide_target_takes_lease(workspace_target()) is True
    assert ide_target_takes_lease(workspace_target(owner_kind="thread")) is True

    assert ide_target_takes_lease(workspace_target(scope="ide")) is False
    assert ide_target_takes_lease(workspace_target(backend="vm", scope="vm")) is False
    assert ide_target_takes_lease(workspace_target(backend="docker")) is False
    assert ide_target_takes_lease(workspace_target(owner_kind="other")) is False
    # The router tests pass targets that carry no scope at all.
    assert ide_target_takes_lease(SimpleNamespace(backend="k8s")) is False


def test_a_session_workspace_target_takes_a_lease():
    session = workspace_target(entity_id=SESSION, owner_kind="thread")

    assert ide_target_takes_lease(session) is True
    assert ide_target_runtime_incarnation(session) == POD_UID


@pytest.mark.asyncio
async def test_lease_owner_kind_is_passed_through(store):
    lease = IdeAccessLease(
        POOL, owner_id=SESSION, owner_kind="thread", runtime_incarnation=POD_UID
    )

    await lease.open()

    [acquired] = store.named("acquire")
    assert acquired["owner_kind"] == "thread"
    assert acquired["owner_id"] == SESSION
    assert acquired["access_kind"] == "ide"
    assert lease.lease_id == store.lease_id
    # A job's lease is still a job's by default.
    await IdeAccessLease(POOL, owner_id=JOB, runtime_incarnation=POD_UID).open()
    assert store.named("acquire")[-1]["owner_kind"] == "job"


def test_the_runtime_incarnation_is_the_pods_uid():
    assert ide_target_runtime_incarnation(workspace_target()) == POD_UID

    not_a_uid = workspace_target(
        identity=("ns", "workspace-x", "not-a-uid", "10.42.0.7", "job")
    )
    assert ide_target_runtime_incarnation(not_a_uid) is None
    # A target that takes no lease names no incarnation either.
    assert ide_target_runtime_incarnation(workspace_target(scope="ide")) is None


@pytest.mark.asyncio
async def test_open_beat_close(store):
    lease = IdeAccessLease(POOL, owner_id=JOB, runtime_incarnation=POD_UID)

    await lease.open()
    [acquired] = store.named("acquire")
    assert acquired["pool"] is POOL
    assert acquired["owner_kind"] == "job"
    assert acquired["owner_id"] == JOB
    assert acquired["access_kind"] == "ide"
    assert acquired["holder"].startswith("ws:")
    assert acquired["runtime_incarnation"] == POD_UID

    await lease.beat()
    assert store.named("renew") == [{"pool": POOL, "lease_id": store.lease_id}]

    await lease.close()
    assert store.named("close") == [{"pool": POOL, "lease_id": store.lease_id}]
    await lease.close()
    assert len(store.named("close")) == 1

    # A late beat must not revive the closed lease through its re-acquire.
    store.renew_answer = False
    await lease.beat()
    assert len(store.named("renew")) == 1
    assert len(store.named("acquire")) == 1

    # An instance whose open() failed has nothing to close.
    store.failure = RuntimeError("database down")
    failed = IdeAccessLease(POOL, owner_id=JOB, runtime_incarnation=POD_UID)
    await failed.open()
    store.failure = None
    closes_before = len(store.named("close"))
    await failed.close()
    assert len(store.named("close")) == closes_before


@pytest.mark.asyncio
async def test_a_beat_that_overlaps_the_close_does_not_revive_the_lease(
    store, monkeypatch
):
    """close() runs while a beat's renew is in flight; the renew then says
    False (the lease was just closed) and the beat must stop there."""
    lease = IdeAccessLease(POOL, owner_id=JOB, runtime_incarnation=POD_UID)
    await lease.open()

    async def renew_while_closing(pool, lease_id):
        store.calls.append(("renew", {"pool": pool, "lease_id": lease_id}))
        await lease.close()
        return False

    monkeypatch.setattr(lease_module, "renew_access_lease", renew_while_closing)

    await lease.beat()

    assert len(store.named("acquire")) == 1
    assert len(store.named("close")) == 1


@pytest.mark.asyncio
async def test_beat_reacquires_after_an_expiry(store):
    lease = IdeAccessLease(POOL, owner_id=JOB, runtime_incarnation=POD_UID)
    await lease.open()
    store.renew_answer = False

    await lease.beat()

    first, second = store.named("acquire")
    assert second == first
    assert second["holder"].startswith("ws:")


@pytest.mark.asyncio
async def test_a_failing_store_does_not_raise(store, caplog):
    store.failure = RuntimeError("database down")
    lease = IdeAccessLease(POOL, owner_id=JOB, runtime_incarnation=POD_UID)

    with caplog.at_level(logging.DEBUG, logger=lease_module.__name__):
        await lease.open()
        await lease.beat()
        await lease.close()

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert JOB in warnings[0].getMessage()


@pytest.mark.asyncio
async def test_open_prunes_at_most_once_an_hour(store, monkeypatch):
    await IdeAccessLease(POOL, owner_id=JOB, runtime_incarnation=POD_UID).open()
    await IdeAccessLease(POOL, owner_id=JOB, runtime_incarnation=POD_UID).open()
    assert store.named("prune") == [{"pool": POOL}]

    monkeypatch.setattr(
        lease_module, "_last_prune_at", lease_module._last_prune_at - 3601
    )
    await IdeAccessLease(POOL, owner_id=JOB, runtime_incarnation=POD_UID).open()
    assert len(store.named("prune")) == 2


@pytest.mark.asyncio
async def test_a_failing_prune_is_not_raised_and_the_lease_still_opens(
    store, monkeypatch
):
    async def prune_fails(pool, **kwargs):
        store.calls.append(("prune", {"pool": pool}))
        raise RuntimeError("database down")

    monkeypatch.setattr(lease_module, "prune_access_leases", prune_fails)
    lease = IdeAccessLease(POOL, owner_id=JOB, runtime_incarnation=POD_UID)

    await lease.open()

    assert len(store.named("prune")) == 1
    assert len(store.named("acquire")) == 1


# =============================================================================
# The IDE proxy's WebSocket holds the lease
# =============================================================================


class _Upstream:
    async def send(self, _message):
        return None

    def __aiter__(self):
        async def stream():
            await asyncio.Event().wait()
            yield "unreachable"

        return stream()


def _ws(receive=None):
    ws = MagicMock()
    ws.url.query = ""
    ws.accept = AsyncMock()
    ws.close = AsyncMock()
    ws.receive = receive or AsyncMock(return_value={"type": "websocket.disconnect"})
    ws.send_text = AsyncMock()
    ws.send_bytes = AsyncMock()
    return ws


def _dependencies(target, store=POOL):
    return IdeDependencies(
        store=store,
        ide_sessions=SimpleNamespace(),
        ide_proxy=SimpleNamespace(
            resolve_target=AsyncMock(return_value=target), evict=MagicMock()
        ),
        resolve_ws_user=AsyncMock(return_value={"id": "u", "is_approved": True}),
        user_can_access_ide_entity=AsyncMock(return_value=True),
        log_security_event=AsyncMock(),
    )


@pytest.fixture
def reachable(monkeypatch):
    monkeypatch.setattr(ide_routes, "_require_stateless_ide_lifecycle", AsyncMock())
    monkeypatch.setattr(
        "orchestrator.services.ssh_helpers.orchestrator_can_reach",
        lambda _host: True,
    )


@pytest.fixture
def upstream(monkeypatch, reachable):
    import websockets

    @asynccontextmanager
    async def connect(_url, **_kwargs):
        yield _Upstream()

    monkeypatch.setattr(websockets, "connect", connect)


class TestTheIdeProxyHoldsTheLease:
    @pytest.mark.asyncio
    async def test_an_open_socket_holds_the_lease_and_its_end_closes_it(
        self, store, upstream
    ):
        ws = _ws()

        await ide_routes.ide_proxy_ws(
            ws, JOB, "", dependencies=_dependencies(workspace_target())
        )

        [acquired] = store.named("acquire")
        assert acquired["pool"] is POOL
        assert acquired["owner_id"] == JOB
        assert acquired["runtime_incarnation"] == POD_UID
        assert store.named("close") == [{"pool": POOL, "lease_id": store.lease_id}]
        ws.close.assert_awaited()

    @pytest.mark.asyncio
    async def test_the_supervisor_renews_the_lease_on_each_pass(
        self, store, upstream, monkeypatch
    ):
        monkeypatch.setattr(ide_routes, "_IDE_WS_LIFECYCLE_RECHECK_S", 0.01)
        monkeypatch.setattr(
            ide_routes,
            "_ide_ws_runtime_is_current",
            AsyncMock(side_effect=[True, False]),
        )

        async def never_receives():
            await asyncio.Event().wait()

        await asyncio.wait_for(
            ide_routes.ide_proxy_ws(
                _ws(receive=never_receives),
                JOB,
                "",
                dependencies=_dependencies(workspace_target()),
            ),
            timeout=5,
        )

        assert len(store.named("renew")) == 2
        assert len(store.named("close")) == 1

    @pytest.mark.asyncio
    async def test_a_refused_upstream_still_closes_the_lease(
        self, store, reachable, monkeypatch
    ):
        import websockets

        def connect(_url, **_kwargs):
            raise OSError("refused")

        monkeypatch.setattr(websockets, "connect", connect)
        ws = _ws()

        await ide_routes.ide_proxy_ws(
            ws, JOB, "", dependencies=_dependencies(workspace_target())
        )

        assert len(store.named("acquire")) == 1
        assert store.named("close") == [{"pool": POOL, "lease_id": store.lease_id}]
        assert ws.close.await_args_list[0].kwargs == {
            "code": 4502,
            "reason": "code-server unreachable",
        }

    @pytest.mark.asyncio
    async def test_an_ide_pod_target_takes_no_lease(self, store, upstream):
        await ide_routes.ide_proxy_ws(
            _ws(), JOB, "", dependencies=_dependencies(workspace_target(scope="ide"))
        )

        assert store.calls == []


class _SessionStore:
    """A Session's thread as the IDE's lease check reads it again."""

    def __init__(self, thread):
        self.thread = thread
        self.reads = 0

    async def get_thread(self, thread_id):
        assert thread_id == SESSION
        self.reads += 1
        return self.thread


def _session_thread(**marker):
    metadata = {
        "workspace_container": {
            "status": "ready",
            "provisioner": "k8s",
            "_runtime_incarnation": POD_UID,
        },
        "_workspace_binding": {"backing_id": f"k8s-pod:ns:{POD_UID}"},
    }
    if marker:
        metadata["_stateless_workspace_retirement_pending"] = True
        metadata["_stateless_claim_retirement"] = {
            "terminal_token": 3,
            "disposition": "suspended",
            "claimant_quiesced": True,
            "shell_retirement_required": True,
            "resident_cleanup_required": True,
            "residents_retired": False,
            "remote_retired": False,
            "permanent": False,
            "runtime_incarnation": POD_UID,
            **marker,
        }
    return {
        "id": SESSION,
        "status": "suspended" if marker else "awaiting_user",
        "execution_lane": "stateless",
        "metadata": metadata,
    }


class TestTheIdeOfASessionHoldsALease:
    @pytest.mark.asyncio
    async def test_a_session_socket_holds_a_thread_lease(self, store, upstream):
        session_store = _SessionStore(_session_thread())
        ws = _ws()

        await ide_routes.ide_proxy_ws(
            ws,
            SESSION,
            "",
            dependencies=_dependencies(
                workspace_target(entity_id=SESSION, owner_kind="thread"),
                store=session_store,
            ),
        )

        [acquired] = store.named("acquire")
        assert acquired["pool"] is session_store
        assert (acquired["owner_kind"], acquired["owner_id"]) == ("thread", SESSION)
        assert acquired["runtime_incarnation"] == POD_UID
        # The thread was read again after the lease: still the same live Pod.
        assert session_store.reads == 1
        assert store.named("close") == [
            {"pool": session_store, "lease_id": store.lease_id}
        ]
        assert all(call.kwargs.get("code") != 4409 for call in ws.close.await_args_list)

    @pytest.mark.asyncio
    async def test_a_session_whose_release_passed_its_mark_closes_the_socket(
        self, store, upstream, monkeypatch
    ):
        from orchestrator.services import session_workspace_access

        monkeypatch.setattr(
            session_workspace_access, "close_access_lease", store.close_access_lease
        )
        session_store = _SessionStore(_session_thread(process_stage_started=True))
        ws = _ws()

        await ide_routes.ide_proxy_ws(
            ws,
            SESSION,
            "",
            dependencies=_dependencies(
                workspace_target(entity_id=SESSION, owner_kind="thread"),
                store=session_store,
            ),
        )

        assert ws.close.await_args_list[0].kwargs == {
            "code": 4409,
            "reason": "Workspace lifecycle fenced",
        }
        assert store.named("close")[0] == {
            "pool": session_store,
            "lease_id": store.lease_id,
        }
