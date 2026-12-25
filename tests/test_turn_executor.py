"""Mock-based tests for the M3 stateless turn executor (turn_executor.py).

The run_queue substrate itself is covered by the real-Postgres suite
(tests/test_run_queue.py); everything here fakes the queue functions and the
persistent_app machinery and asserts the DRIVER's behavior: the claim →
bundle → attach → inject → complete flow, skip-if-answered, the error/release
paths, the lease-lost polite abort, the strip-restored-pending helper, the
scrub-on-claim acceptance (§5.6), soft affinity, and the fenced persist in
postgres_db.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple
from unittest.mock import AsyncMock, MagicMock, call, patch
from uuid import uuid4

import pytest

from agent.api import session_attach
import agent.api.persistent_app as pa
import agent.api.turn_executor as te
from agent.api.lease_context import (
    LeaseHandle,
    LeaseLostError,
    current_lease,
    get_current_lease,
)
from agent.api.orchestrator_client import ClaimBundleError
from shared.run_queue import ClaimedUnit
from shared.session_permission_retirement import (
    _LOCK_STALE_PENDING_SQL as _LOCK_STALE_PERMISSIONS_SQL,
)


@pytest.mark.asyncio
async def test_recovery_receipt_for_another_attempt_cannot_handoff_current_claim(
    monkeypatch,
):
    from shared.worker_queue import WorkerClaim
    from shared.workspace_recovery import (
        WorkspaceRecoveryCode,
        WorkspaceRecoveryDisposition,
    )

    monkeypatch.delenv("VM_WORKSPACE_RECOVERY_ENABLED", raising=False)
    claim = WorkerClaim(
        unit=make_claim(token=7), prior_job_status="processing", resume=True
    )
    executor = te.StatelessTurnExecutor(pod_name="worker", audit_writer=None)
    other = WorkspaceRecoveryDisposition.hold_committed(
        code=WorkspaceRecoveryCode.RUNTIME_NOT_READY,
        operation_id=uuid4(),
        accepted_lease_token=6,
        hold_lease_token=7,
    )
    assert not await executor._resolve_workspace_recovery(
        claim, error=ClaimBundleError(409, recovery=other)
    )
    assert executor._worker_workspace_recovery is None


@pytest.mark.asyncio
async def test_cancelled_local_join_quarantines_instead_of_reusing_slot():
    executor = te.StatelessTurnExecutor(pod_name="worker", audit_writer=None)
    finished = asyncio.Event()
    local_task = asyncio.create_task(finished.wait())
    join_task = asyncio.create_task(executor._join_worker_local_task(local_task))
    await asyncio.sleep(0)
    join_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await join_task
    try:
        assert executor._worker_quarantined and executor._stop.is_set()
        assert not local_task.done()
        with pytest.raises(te._ClaimQuiescenceError):
            executor.start()
    finally:
        finished.set()
        await local_task


@pytest.mark.asyncio
async def test_singleton_start_cannot_replace_a_quarantined_executor(monkeypatch):
    executor = te.StatelessTurnExecutor(pod_name="worker", audit_writer=None)
    executor._worker_quarantined = True
    monkeypatch.setattr(te, "_executor", executor)
    with pytest.raises(te._ClaimQuiescenceError, match="quarantined"):
        await te.start_stateless_executor()


@pytest.fixture
def exit_recorder(monkeypatch):
    calls: List[int] = []
    monkeypatch.setattr(te, "_executor", None)
    monkeypatch.setattr(te, "_lifespan_stopping", False)
    monkeypatch.setattr(te, "_hard_exit", calls.append)
    monkeypatch.setattr(
        te.StatelessTurnExecutor, "_db", property(lambda self: object())
    )
    monkeypatch.setattr(
        "agent.core.fenced_checkpointer.close_fenced_checkpointer_pool",
        AsyncMock(),
    )
    return calls


@pytest.mark.asyncio
async def test_loop_end_outside_shutdown_exits_the_process(monkeypatch, exit_recorder):
    async def run(self):
        return None

    monkeypatch.setattr(te.StatelessTurnExecutor, "run", run)
    await te.start_stateless_executor()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert exit_recorder == [1]
    assert te.executor_stopped_unexpectedly() is True


@pytest.mark.asyncio
async def test_loop_exception_exits_the_process_and_logs_it(
    monkeypatch, exit_recorder, caplog
):
    async def run(self):
        raise RuntimeError("boom")

    monkeypatch.setattr(te.StatelessTurnExecutor, "run", run)
    with caplog.at_level("CRITICAL"):
        await te.start_stateless_executor()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
    assert exit_recorder == [1]
    assert any(
        r.levelname == "CRITICAL" and "boom" in r.getMessage() for r in caplog.records
    )


@pytest.mark.asyncio
async def test_lifespan_stop_does_not_exit_the_process(monkeypatch, exit_recorder):
    async def run(self):
        await self._stop.wait()

    monkeypatch.setattr(te.StatelessTurnExecutor, "run", run)
    await te.start_stateless_executor()
    await te.stop_stateless_executor(timeout=1)
    await asyncio.sleep(0)
    assert exit_recorder == []
    assert te.executor_stopped_unexpectedly() is False


@pytest.mark.asyncio
async def test_loop_end_after_the_lifespan_marked_its_stop_does_not_exit(
    monkeypatch, exit_recorder
):
    """The lifespan marks the stop before its drain steps; a loop that ends in
    that window (before stop_stateless_executor runs) is part of the drain."""
    end_loop = asyncio.Event()

    async def run(self):
        await end_loop.wait()

    monkeypatch.setattr(te.StatelessTurnExecutor, "run", run)
    await te.start_stateless_executor()
    te.mark_lifespan_stopping()
    end_loop.set()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert exit_recorder == []
    assert te.executor_stopped_unexpectedly() is False


@pytest.mark.asyncio
@pytest.mark.parametrize("known", [True, False])
async def test_client_claim_bundle_parses_only_known_exact_recovery(known):
    import httpx
    from agent.api.orchestrator_client import OrchestratorClient
    from shared.workspace_recovery import WorkspaceRecoveryCode

    payload = {
        "detail": "unavailable",
        "code": "workspace_runtime_not_ready" if known else "future_error",
        "recovery": {
            "version": 1,
            "action": "hold_committed",
            "operation_id": "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
            "accepted_lease_token": 7,
            "hold_lease_token": 8,
        },
    }
    client = OrchestratorClient("http://test", "127.0.0.1", 8000, "worker", "default")
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda req: httpx.Response(409, json=payload))
    ) as transport:
        client._client = transport
        with pytest.raises(ClaimBundleError) as caught:
            await client.get_claim_bundle("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", 7)
        assert caught.value.code == (
            WorkspaceRecoveryCode.RUNTIME_NOT_READY if known else None
        )
        if known:
            assert caught.value.recovery.accepted_lease_token == 7
            assert caught.value.recovery.hold_lease_token == 8
        else:
            assert caught.value.recovery is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,detail,expected",
    [
        (409, {"code": "workspace_unavailable", "message": "not now"}, True),
        (409, {"code": "model.unavailable", "message": "no route"}, False),
        # An orchestrator that predates the code.
        (409, "Stateless worker workspace authority unavailable", False),
        (503, {"code": "workspace_unavailable", "message": "not now"}, False),
    ],
)
async def test_client_claim_bundle_knows_that_the_workspace_was_refused(
    status, detail, expected
):
    import httpx
    from agent.api.orchestrator_client import OrchestratorClient

    client = OrchestratorClient("http://test", "127.0.0.1", 8000, "worker", "default")
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(status, json={"detail": detail})
        )
    ) as transport:
        client._client = transport
        with pytest.raises(ClaimBundleError) as caught:
            await client.get_claim_bundle("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", 7)
    assert caught.value.workspace_unavailable is expected
    # A code would start the recovery of a VM.
    assert caught.value.code is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,header,expected",
    [
        (425, "1", 1.0),
        (425, "2.5", 2.5),
        (425, None, None),
        (425, "soon", None),
        (425, "-3", None),
        (425, "Wed, 21 Oct 2026 07:28:00 GMT", None),
        # Only "not yet" names a wait the executor honours: a rate limit or an
        # unwell orchestrator keeps the executor's own backoff.
        (429, "1", None),
        (503, "1", None),
    ],
)
async def test_client_claim_bundle_reads_retry_after_only_from_a_425(
    status, header, expected
):
    import httpx
    from agent.api.orchestrator_client import OrchestratorClient

    headers = {} if header is None else {"Retry-After": header}
    client = OrchestratorClient("http://test", "127.0.0.1", 8000, "worker", "default")
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(status, json={"detail": "x"}, headers=headers)
        )
    ) as transport:
        client._client = transport
        with pytest.raises(ClaimBundleError) as caught:
            await client.get_claim_bundle("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", 7)
    assert caught.value.status_code == status
    assert caught.value.retry_after == expected


@pytest.mark.asyncio
async def test_client_recovery_methods_preserve_identity_and_bounded_timeout(
    monkeypatch,
):
    import httpx
    import json
    from agent.api.orchestrator_client import OrchestratorClient
    from shared.workspace_recovery import WorkspaceRecoveryCode

    monkeypatch.setenv("POD_NAME", "worker-a")
    monkeypatch.setenv("POD_UID", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    request_id = uuid4()
    requests = []
    payload = {
        "detail": "unavailable",
        "code": "workspace_transport_unavailable",
        "recovery": {
            "version": 1,
            "action": "hold_committed",
            "operation_id": "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
            "accepted_lease_token": 7,
            "hold_lease_token": 8,
        },
    }

    def respond(request):
        requests.append(request)
        return httpx.Response(200, json=payload)

    client = OrchestratorClient("http://test", "127.0.0.1", 8000, "worker", "default")
    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as transport:
        client._client = transport
        result = await client.report_workspace_recovery(
            "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
            7,
            code=WorkspaceRecoveryCode.TRANSPORT_UNAVAILABLE,
            request_id=request_id,
        )
        replay = await client.get_workspace_recovery_disposition(
            "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", 7
        )
    assert result == replay
    assert result.accepted_lease_token == 7
    body = json.loads(requests[0].content)
    assert body == {
        "lease_token": 7,
        "code": "workspace_transport_unavailable",
        "request_id": str(request_id),
        "pod_name": "worker-a",
        "pod_uid": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
    }
    assert requests[1].url.params["lease_token"] == "7"
    assert all(0 < r.extensions["timeout"]["read"] <= 30 for r in requests)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def make_claim(
    unit_id=None,
    token: int = 3,
    input_seq: Optional[int] = 10,
    consumed_seq: Optional[int] = None,
    control_input_seq: int = 0,
    control_consumed_seq: int = 0,
    attempts: int = 1,
    last_wait_seconds: float = 0.0,
) -> ClaimedUnit:
    return ClaimedUnit(
        unit_id=unit_id or uuid4(),
        unit_kind="session_turn",
        fair_key=None,
        lease_token=token,
        input_seq=input_seq,
        consumed_seq=consumed_seq,
        attempts_since_completion=attempts,
        leased_until=datetime.now(timezone.utc),
        control_input_seq=control_input_seq,
        control_consumed_seq=control_consumed_seq,
        last_wait_seconds=last_wait_seconds,
    )


class FakeDB:
    """Stands in for the agent's PostgresDB pool wrapper."""

    def __init__(self, pending_rows: Optional[List[Dict[str, Any]]] = None):
        self.pending_rows = list(pending_rows or [])
        self.fetch_calls: List[tuple] = []
        self.refreshed_consumed_seq: Optional[int] = None
        # Transcript leg of skip-if-answered: the seq the transcript proves
        # answered, or None (the ordinary claim path).
        self.transcript_answered_seq: Optional[int] = None
        # Step 4a shutdown classification: do all persisted tool calls of the
        # pending turn have their ToolMessage? (None = query fails → park)
        self.tool_effects_durable: Optional[bool] = None
        # The delegation branch of that classification (parallel_subagents
        # §8): may a successor settle the in-flight batch? (None = query
        # fails → park)
        self.delegation_batch_recoverable: Optional[bool] = False
        # Error releases lock the stateless thread before their queue CAS.
        self.thread_row: Optional[Dict[str, Any]] = {
            "execution_lane": "stateless",
            "agent_id": None,
            "metadata": {},
        }
        self.transactions = 0

    @contextlib.asynccontextmanager
    async def _transaction(self):
        self.transactions += 1
        yield

    def transaction(self):
        return self._transaction()

    async def fetchrow(self, sql: str, *args):
        self.fetch_calls.append((sql, args))
        if sql == te._SESSION_TOOL_DEBT_AUTHORITY_SQL:
            # These driver fixtures have no predecessor tool-call rows. The
            # real-Postgres admission suite exercises debt/current-claim SQL.
            if self.thread_row is None:
                return None
            return {
                "metadata": self.thread_row["metadata"],
                "leased_until": datetime.now(timezone.utc) + timedelta(seconds=60),
                "unresolved": False,
            }
        if sql == te._LOCK_RELEASE_THREAD_SQL:
            return self.thread_row
        if "SET events_epoch = events_epoch + 1" in sql:
            return {"events_epoch": 2}
        return None

    async def fetch(self, sql: str, *args):
        self.fetch_calls.append((sql, args))
        if sql == _LOCK_STALE_PERMISSIONS_SQL:
            return []  # no prompt pending under a parked release
        next_turn = int(getattr(pa._session, "turn_count", 0) or 0) + 1
        return [
            {**row, "turn_number": row.get("turn_number", next_turn)}
            for row in self.pending_rows
        ]

    async def fetchval(self, sql: str, *args):
        self.fetch_calls.append((sql, args))
        if sql == te._EXACT_CONSUMED_SEQ_AFTER_ATTACH_SQL:
            return (
                self.refreshed_consumed_seq
                if self.refreshed_consumed_seq is not None
                else int(args[3])
            )
        if sql == te._PENDING_EVENT_EXISTS_SQL:
            return any(row.get("delivery_id") for row in self.pending_rows)
        if sql == te._ANSWERED_BY_TRANSCRIPT_SQL:
            return self.transcript_answered_seq
        if sql == te._TOOL_EFFECTS_DURABLE_SQL:
            if self.tool_effects_durable is None:
                raise RuntimeError("durability probe unavailable")
            return self.tool_effects_durable
        if sql == te._DELEGATION_BATCH_RECOVERABLE_SQL:
            if self.delegation_batch_recoverable is None:
                raise RuntimeError("delegation probe unavailable")
            return self.delegation_batch_recoverable
        return None


class FakeSession:
    def __init__(
        self,
        shell_owner_tokens: Optional[List[int]] = None,
        *,
        stateless_warm_reuse_safe: bool = True,
    ):
        self.messages: List[Any] = []
        self.postgres_conn = None
        self._shell_owner_tokens = shell_owner_tokens
        self.shell_owner_tokens: List[int] = []
        self.stateless_warm_reuse_safe = stateless_warm_reuse_safe
        self.turn_count = 0
        self.tool_context = SimpleNamespace(_stateless_subagent_recovery_active=False)
        # (batch_settle_contract, fanout) as each claim applied them.
        self.advertisements: List[Tuple[bool, bool]] = []
        # The durable pending memory sets each claim handed over (WP4).
        self.pending_sets: List[Any] = []

    def apply_pending_memory(self, stored: Any) -> bool:
        self.pending_sets.append(stored)
        return True

    def set_shell_owner_token(self, token: int) -> None:
        self.shell_owner_tokens.append(token)
        if self._shell_owner_tokens is not None:
            self._shell_owner_tokens.append(token)

    def apply_subagent_fanout_advertisement(
        self, *, batch_settle_contract: bool, fanout: bool
    ) -> bool:
        before = self.advertisements[-1] if self.advertisements else (False, False)
        self.advertisements.append((batch_settle_contract, fanout))
        return before != (batch_settle_contract, fanout)


class Harness:
    """Wires fake run_queue functions + fake persistent_app machinery."""

    def __init__(self, monkeypatch, pending_rows=None):
        self.calls: Dict[str, List[Dict[str, Any]]] = {
            "claim": [],
            "complete": [],
            "heartbeat": [],
            "park": [],
            "release": [],
            "attach_failure": [],
            "journal": [],
            "bundle": [],
            "attach": [],
            "terminate": [],
            "control_start": [],
            "control_stop": [],
            "interrupt_start": [],
            "interrupt_open": [],
            "interrupt_close": [],
            "interrupt_stop": [],
            "interrupt_drain": [],
            "interrupt_stale": [],
            "shell_owner_token": [],
        }
        self.consumed: List[Dict[str, Any]] = []
        self.interrupt_order: List[str] = []
        self.db = FakeDB(pending_rows)
        self.loop_behavior = "complete"  # complete | hang | die | cleanup
        self.interrupt_observations: List[Dict[str, Any]] = []
        self.stale_result = (0, None)
        self.restored_turn_count = 0
        self.heartbeat_result: Any = datetime.now(timezone.utc)
        self.bundle_error: Optional[Exception] = None
        self.bundle_extra: Dict[str, Any] = {}
        self.attach_error: Optional[Exception] = None
        self.stateless_warm_reuse_safe = True
        self.session_postgres_conn = None
        self.sessions: List[FakeSession] = []
        self._fake_loop_tasks: List[asyncio.Task] = []
        self.disposition_order: List[str] = []
        self.park_reasons: List[Any] = []
        self.release_budget: List[Dict[str, Any]] = []
        self.park_errors: List[Optional[str]] = []
        self.attach_failure_state = "queued"

        pa._agent = SimpleNamespace(postgres_conn=self.db)
        pa._session = None
        pa._session_identity._thread_id = None
        pa._session_input._queue = None
        pa._loop_task = None
        pa._turn_start_external_hook = None
        pa._turn_complete_external_hook = None
        pa._turn_tool_execution_external_hook = None
        pa._turn_idle_input_external_probe = None
        pa._interrupt_watcher_task = None
        pa._interrupt_watcher_stop = None
        pa._interrupt_owner_lease_token = None
        pa._interrupt_owner_turn_id = None
        pa._tool_inflight = False
        pa._turn_tool_execution_identity = None
        pa._session_input._interrupt_mode = None
        pa._session_input._interrupt_target_turn_id = None
        pa._session_input._interrupt_cause = None
        pa._session_input._hard_interrupt_event = asyncio.Event()
        pa._turn_event_open = False
        pa._pending_cloud_push_task = None
        pa._pending_cloud_push_staged = None
        pa._pending_cloud_push_claim = None
        pa._pending_cloud_push_sync = None
        pa._background_cloud_pushes = {}

        harness = self

        async def fake_complete(db, *, unit_id, lease_token, consumed_seq):
            harness.calls["complete"].append(
                {
                    "unit_id": unit_id,
                    "lease_token": lease_token,
                    "consumed_seq": consumed_seq,
                }
            )
            return "done"

        async def fake_release(
            db, *, unit_id, lease_token, backoff_seconds=0.0, error=False, **bounded
        ):
            harness.disposition_order.append("release")
            harness.release_budget.append(bounded)
            harness.calls["release"].append(
                {
                    "unit_id": unit_id,
                    "lease_token": lease_token,
                    "backoff_seconds": backoff_seconds,
                    "error": error,
                }
            )
            return "queued"

        async def fake_park(db, *, unit_id, lease_token, reason=None, last_error=None):
            harness.disposition_order.append("park")
            harness.calls["park"].append(
                {
                    "unit_id": unit_id,
                    "lease_token": lease_token,
                }
            )
            harness.park_reasons.append(reason)
            harness.park_errors.append(last_error)
            return "parked"

        async def fake_record_attach_failure(
            db, *, unit_id, lease_token, error, signature, backoff_seconds, **_kw
        ):
            # The attach path's release (stateless_turn_resilience.md step 2):
            # counted + backed off in one CAS instead of a plain error release.
            harness.disposition_order.append("release")
            harness.calls["attach_failure"].append(
                {
                    "unit_id": unit_id,
                    "lease_token": lease_token,
                    "error": error,
                    "signature": signature,
                    "backoff_seconds": backoff_seconds,
                }
            )
            return {
                "state": harness.attach_failure_state,
                "attempts_since_completion": 1,
                "attach_failures": 1,
                "park_reason": (
                    "attach_failed"
                    if harness.attach_failure_state == "parked"
                    else None
                ),
                "run_after": None,
            }

        async def fake_journal(db, *, thread_id, kind, payload, **_kw):
            harness.calls["journal"].append(
                {"thread_id": thread_id, "kind": kind, "payload": payload}
            )
            return (0, len(harness.calls["journal"]))

        async def fake_heartbeat(db, *, unit_id, lease_token, lease_ttl_seconds=60.0):
            harness.calls["heartbeat"].append(
                {"unit_id": unit_id, "lease_token": lease_token}
            )
            return harness.heartbeat_result

        monkeypatch.setattr(te, "complete_unit", fake_complete)
        monkeypatch.setattr(te, "park_unit", fake_park)
        monkeypatch.setattr(te, "release_unit", fake_release)
        monkeypatch.setattr(te, "record_attach_failure", fake_record_attach_failure)
        monkeypatch.setattr(te, "append_system_frame", fake_journal)
        monkeypatch.setattr(te, "heartbeat_unit", fake_heartbeat)

        async def fake_open_interrupt(db, *, unit_id, lease_token, turn_id):
            harness.interrupt_order.append("open")
            harness.calls["interrupt_open"].append(
                {
                    "unit_id": unit_id,
                    "lease_token": lease_token,
                    "turn_id": turn_id,
                }
            )
            return True

        async def fake_close_interrupt(
            db, *, unit_id, lease_token, turn_id, completed_input_seq=None
        ):
            harness.interrupt_order.append("close")
            harness.calls["interrupt_close"].append(
                {
                    "unit_id": unit_id,
                    "lease_token": lease_token,
                    "turn_id": turn_id,
                    "completed_input_seq": completed_input_seq,
                }
            )
            return True

        monkeypatch.setattr(te, "open_interrupt_admission", fake_open_interrupt)
        monkeypatch.setattr(te, "close_interrupt_admission", fake_close_interrupt)

        # --- fake orchestrator client -------------------------------------
        class FakeClient:
            async def get_claim_bundle(self, unit_id, lease_token):
                harness.calls["bundle"].append(
                    {"unit_id": unit_id, "lease_token": lease_token}
                )
                if harness.bundle_error is not None:
                    raise harness.bundle_error
                return {
                    "unit_id": unit_id,
                    "thread_id": unit_id,
                    "unit_kind": "session_turn",
                    "execution_lane": "stateless",
                    "watermarks": {"input_seq": None, "consumed_seq": None},
                    "attach": harness.attach_for(unit_id),
                    **harness.bundle_extra,
                }

        pa._orchestrator_client = FakeClient()
        self._attach_overrides: Dict[str, Dict[str, Any]] = {}

        # --- fake persistent_app machinery --------------------------------
        async def fake_attach(**kwargs):
            harness.calls["attach"].append(kwargs)
            if harness.attach_error is not None:
                raise harness.attach_error
            pa._session = FakeSession(
                harness.calls["shell_owner_token"],
                stateless_warm_reuse_safe=harness.stateless_warm_reuse_safe,
            )
            pa._session.postgres_conn = harness.session_postgres_conn
            pa._session.turn_count = harness.restored_turn_count
            pa._turn_tool_execution_identity = None
            pa._turn_tool_execution_external_hook = None
            harness.sessions.append(pa._session)
            pa._session_identity._thread_id = kwargs.get("thread_id")
            pa._session_input._queue = asyncio.Queue()

        async def fake_terminate(
            reason,
            *,
            mark_thread=True,
            preserve_shell=None,
            preserve_workspace_daemons=False,
        ):
            harness.disposition_order.append("terminate")
            harness.calls["terminate"].append(
                {
                    "reason": reason,
                    "mark_thread": mark_thread,
                    "preserve_shell": preserve_shell,
                    "preserve_workspace_daemons": preserve_workspace_daemons,
                }
            )
            task = pa._loop_task
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
            pa._loop_task = None
            pa._session = None
            pa._session_identity._thread_id = None
            pa._session_input._queue = None
            pa._turn_tool_execution_identity = None
            pa._turn_tool_execution_external_hook = None

        def fake_ensure(source, client_id=None):
            if pa._session_input.queue is None:
                return False
            if pa._loop_task is None or pa._loop_task.done():
                pa._loop_task = asyncio.create_task(harness._fake_loop())
                harness._fake_loop_tasks.append(pa._loop_task)
            return True

        async def fake_start_control_watcher(*, lease_token=None, agent_id=None):
            harness.calls["control_start"].append(
                {"lease_token": lease_token, "agent_id": agent_id}
            )
            return 0

        async def fake_stop_control_watcher():
            harness.calls["control_stop"].append({})

        async def fake_start_interrupt_watcher(*, lease_token, target_turn_id):
            harness.interrupt_order.append("start")
            harness.calls["interrupt_start"].append(
                {"lease_token": lease_token, "target_turn_id": target_turn_id}
            )
            pa._interrupt_owner_lease_token = lease_token
            pa._interrupt_owner_turn_id = target_turn_id
            return 0

        async def fake_stop_interrupt_watcher():
            harness.interrupt_order.append("stop")
            harness.calls["interrupt_stop"].append({})
            pa._interrupt_owner_lease_token = None
            pa._interrupt_owner_turn_id = None

        async def fake_drain_interrupts(*, lease_token, target_turn_id):
            harness.interrupt_order.append("drain")
            harness.calls["interrupt_drain"].append(
                {"lease_token": lease_token, "target_turn_id": target_turn_id}
            )
            return 0

        async def fake_reconcile_stale_interrupts(*, lease_token):
            harness.interrupt_order.append("stale")
            harness.calls["interrupt_stale"].append({"lease_token": lease_token})
            return harness.stale_result

        monkeypatch.setattr(pa._session_attach, "attach", fake_attach)
        monkeypatch.setattr(pa._session_termination, "terminate", fake_terminate)
        monkeypatch.setattr(pa, "_ensure_persistent_loop_started", fake_ensure)
        monkeypatch.setattr(
            pa, "_start_thread_control_watcher", fake_start_control_watcher
        )
        monkeypatch.setattr(
            pa, "_stop_thread_control_watcher", fake_stop_control_watcher
        )
        monkeypatch.setattr(
            pa, "_start_thread_interrupt_watcher", fake_start_interrupt_watcher
        )
        monkeypatch.setattr(
            pa, "_stop_thread_interrupt_watcher", fake_stop_interrupt_watcher
        )
        monkeypatch.setattr(pa, "_drain_thread_interrupts", fake_drain_interrupts)
        monkeypatch.setattr(
            pa,
            "_reconcile_stale_thread_interrupts",
            fake_reconcile_stale_interrupts,
        )

        self.executor = te.StatelessTurnExecutor(
            pod_name="test-pod", abort_grace_seconds=0.05
        )

    def attach_for(self, unit_id: str) -> Dict[str, Any]:
        return self._attach_overrides.get(
            unit_id,
            {
                "thread_id": unit_id,
                "config_override": None,
                "resolved_config": {"agent": {"llm": {"model": "m"}}},
                "project_ids": [],
                "datasources": None,
                "config_name": "session_base",
                # Production claim bundles always carry this explicit pair.
                # Keep the executor fake honest even for no-workspace tests.
                "workspace_generation": None,
                "workspace_runtime_incarnation": None,
            },
        )

    def set_attach(self, unit_id: str, attach: Dict[str, Any]) -> None:
        self._attach_overrides[str(unit_id)] = attach

    def mark_tool_effect(self, turn_id: int) -> None:
        identity = (
            str(pa._session_identity.thread_id),
            int(self.executor._lease.lease_token),
            int(turn_id),
        )
        pa._turn_tool_execution_identity = identity
        hook = pa._turn_tool_execution_external_hook
        if hook is not None:
            hook(identity)

    @staticmethod
    def has_tool_effect(claim: ClaimedUnit, turn_id: int = 1) -> bool:
        return pa._turn_tool_execution_started_for_claim(
            thread_id=str(claim.unit_id),
            lease_token=int(claim.lease_token),
            turn_id=turn_id,
        )

    async def _fake_loop(self):
        while True:
            item = await pa._session_input.queue.get()
            self.consumed.append(item)
            turn_id = int(pa._session.turn_count) + 1
            pa._session.turn_count = turn_id
            pa._turn_tool_execution_identity = None
            pa._turn_event_open = True
            start_hook = pa._turn_start_external_hook
            if start_hook is not None:
                await start_hook(turn_id)
            if self.loop_behavior == "interrupt_checkpoint":
                while pa._session_input.interrupt_mode is None:
                    await asyncio.sleep(0)
                self.interrupt_order.append("signal")
                self.interrupt_observations.append(
                    {
                        "turn_id": turn_id,
                        "mode": pa._session_input.interrupt_mode,
                        "target_turn_id": pa._session_input.interrupt_target_turn_id,
                        "hard_event_set": pa._session_input.hard_interrupt_event.is_set(),
                    }
                )
                self.interrupt_observations[-1]["consumed_mode"] = (
                    pa._session_input.check_interrupt()
                )
                pa._turn_event_open = False
                hook = pa._turn_complete_external_hook
                if hook is not None:
                    hook(turn_id)
            elif self.loop_behavior == "turn_complete_cleanup":
                # Model a real tool having crossed its external-effect seam,
                # then use the production transcript/settlement callbacks.
                self.mark_tool_effect(turn_id)
                await pa._loop_on_turn_complete(turn_id)
                await pa._loop_on_turn_settled(turn_id)
            elif self.loop_behavior == "turn_error_cleanup":
                # A tool-bearing turn may fail in a later provider step. The
                # durable error path is still turn-owned cleanup and must keep
                # the effect latch until physical settlement.
                self.mark_tool_effect(turn_id)
                await pa._loop_on_error("provider failed after tool", turn_id)
                await pa._loop_on_turn_settled(turn_id)
            elif self.loop_behavior == "settled_effect":
                # Minimal post-tool turn that has fired the physical settled
                # hook but whose run_queue completion CAS still belongs to the
                # executor.
                self.mark_tool_effect(turn_id)
                pa._turn_event_open = False
                await pa._loop_on_turn_settled(turn_id)
            elif self.loop_behavior == "hang":
                await asyncio.sleep(3600)
            elif self.loop_behavior == "die":
                pa._turn_event_open = False
                raise RuntimeError("scripted turn failure")
            elif self.loop_behavior == "die_after_effect":
                self.mark_tool_effect(turn_id)
                pa._turn_event_open = False
                raise RuntimeError("scripted post-effect turn failure")
            else:
                pa._turn_event_open = False
                hook = pa._turn_complete_external_hook
                if hook is not None:
                    hook(turn_id)

    async def cleanup(self):
        for task in self._fake_loop_tasks:
            if not task.done():
                task.cancel()
            # Await even already-done tasks so a scripted failure's exception
            # is retrieved (no "Task exception was never retrieved" noise).
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task


_PA_SAVED_ATTRS = (
    "_session",
    "_loop_task",
    "_turn_start_external_hook",
    "_turn_complete_external_hook",
    "_turn_tool_execution_external_hook",
    "_turn_idle_input_external_probe",
    "_interrupt_watcher_task",
    "_interrupt_watcher_stop",
    "_interrupt_owner_lease_token",
    "_interrupt_owner_turn_id",
    "_agent",
    "_orchestrator_client",
    "_tool_inflight",
    "_turn_tool_execution_identity",
    "_turn_event_open",
    "_pending_cloud_push_task",
    "_pending_cloud_push_staged",
    "_pending_cloud_push_claim",
    "_pending_cloud_push_sync",
    "_background_cloud_pushes",
)

# The identity owner's state the harness rebinds per test.
_IDENTITY_SAVED_ATTRS = ("_thread_id",)

# The input owner's state the harness rebinds per test.
_INPUT_SAVED_ATTRS = (
    "_queue",
    "_interrupt_mode",
    "_interrupt_target_turn_id",
    "_interrupt_cause",
    "_hard_interrupt_event",
)


@pytest.fixture
def harness(monkeypatch):
    saved = {name: getattr(pa, name) for name in _PA_SAVED_ATTRS}
    saved_input = {
        name: getattr(pa._session_input, name) for name in _INPUT_SAVED_ATTRS
    }
    saved_identity = {
        name: getattr(pa._session_identity, name) for name in _IDENTITY_SAVED_ATTRS
    }
    h = Harness(monkeypatch)
    try:
        yield h
    finally:
        for name, value in saved.items():
            setattr(pa, name, value)
        for name, value in saved_input.items():
            setattr(pa._session_input, name, value)
        for name, value in saved_identity.items():
            setattr(pa._session_identity, name, value)


async def _finish(h: Harness):
    await h.cleanup()


# ---------------------------------------------------------------------------
# 1. Happy path
# ---------------------------------------------------------------------------


class TestHappyPath:
    @pytest.mark.asyncio
    async def test_claim_bundle_attach_inject_complete(self, harness):
        unit = uuid4()
        row_id = str(uuid4())
        harness.db.pending_rows = [{"id": row_id, "seq": 5, "content": "hello"}]
        claim = make_claim(unit_id=unit, token=7, input_seq=5, consumed_seq=None)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        # Bundle fetched with the claim's identity.
        assert harness.calls["bundle"] == [{"unit_id": str(unit), "lease_token": 7}]
        # Attach fed the bundle's attach object unchanged.
        assert len(harness.calls["attach"]) == 1
        assert harness.calls["attach"][0]["thread_id"] == str(unit)
        assert harness.calls["attach"][0]["config_name"] == "session_base"
        # The injected item carried the DB row id + content (no re-persist).
        assert harness.consumed == [{"content": "hello", "id": row_id}]
        # Completion carried the injected message's seq.
        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 7, "consumed_seq": 5}
        ]
        assert not harness.calls["release"]
        assert pa._turn_tool_execution_external_hook is None
        # Affinity hint updated for the next poll.
        assert harness.executor._prefer_unit_id == unit
        # Lease handle points at this claim (fenced writers read it live).
        assert get_current_lease() is None  # var only set inside run()
        assert harness.executor._lease.unit_id == str(unit)
        assert harness.executor._lease.lease_token == 7
        assert harness.calls["shell_owner_token"] == [7]
        assert harness.interrupt_order == [
            "stale",
            "start",
            "open",
            "drain",
            "close",
            "stop",
            "drain",
            "stop",  # idempotent claim-finally belt
        ]

    @pytest.mark.asyncio
    async def test_event_input_keeps_role_and_stable_delivery_identity(self, harness):
        unit = uuid4()
        row_id = str(uuid4())
        delivery_id = str(uuid4())
        harness.db.pending_rows = [
            {
                "id": row_id,
                "seq": 5,
                "content": "[wake] inspect the job",
                "turn_number": 1,
                "role": "event",
                "delivery_id": delivery_id,
            }
        ]
        claim_delivery = AsyncMock(
            return_value={
                "message_id": row_id,
                "seq": 5,
                "claim_generation": 9,
            }
        )
        harness.db.claim_stateless_input_delivery = claim_delivery

        await harness.executor._serve_claim(
            # A pre-0185 wake can sit below the old human-only watermark. The
            # ledger identity, not seq>consumed alone, keeps it executable.
            make_claim(unit_id=unit, token=7, input_seq=5, consumed_seq=5)
        )
        await _finish(harness)

        claim_delivery.assert_awaited_once_with(
            thread_id=str(unit),
            delivery_id=delivery_id,
            lease_token=7,
            executor_id="test-pod",
            pod_uid=harness.executor._pod_uid,
        )
        assert harness.consumed == [
            {
                "content": "[wake] inspect the job",
                "id": row_id,
                "role": "event",
                "delivery_id": delivery_id,
                "claim_generation": 9,
            }
        ]
        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 7, "consumed_seq": 5}
        ]

    @pytest.mark.asyncio
    async def test_subagent_recovery_reuses_abandoned_turn_and_watermark(self, harness):
        unit = uuid4()
        row_id = str(uuid4())
        delivery_id = str(uuid4())
        harness.db.pending_rows = [
            {
                "id": row_id,
                "seq": 9,
                "content": "[subagent recovery] use durable evidence",
                "turn_number": 3,
                "role": "event",
                "delivery_id": delivery_id,
                "supersedes_input_seq": 5,
            }
        ]
        harness.restored_turn_count = 4
        harness.db.claim_stateless_input_delivery = AsyncMock(
            return_value={
                "message_id": row_id,
                "seq": 9,
                "claim_generation": 4,
            }
        )

        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=12, input_seq=9, consumed_seq=5)
        )
        await _finish(harness)

        assert harness.sessions[0].turn_count == 3
        assert (
            harness.sessions[0].tool_context._stateless_subagent_recovery_active
            is False
        )
        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 12, "consumed_seq": 5}
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("superseded_role", "checkpoint"), [("human", 5), ("event", None)]
    )
    async def test_recovery_turn_checkpoints_only_a_superseded_human_input(
        self, harness, superseded_role, checkpoint
    ):
        """parallel_subagents WP2: a recovery turn whose superseded input was an
        event (a wake, a job completion, or an earlier continuation whose turn
        delegated again) closes without a checkpoint. At the event's seq the
        close requires a delivery the dead executor owned, and would skip
        human input typed below it. Completion keeps the observed watermark."""

        unit = uuid4()
        row_id = str(uuid4())
        harness.db.pending_rows = [
            {
                "id": row_id,
                "seq": 9,
                "content": "[subagent recovery] continue",
                "turn_number": 3,
                "role": "event",
                "delivery_id": str(uuid4()),
                "supersedes_input_seq": 5,
                "supersedes_input_role": superseded_role,
            }
        ]
        harness.restored_turn_count = 4
        harness.db.claim_stateless_input_delivery = AsyncMock(
            return_value={"message_id": row_id, "seq": 9, "claim_generation": 4}
        )

        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=12, input_seq=11, consumed_seq=3)
        )
        await _finish(harness)

        (close,) = harness.calls["interrupt_close"]
        assert close["completed_input_seq"] == checkpoint
        # The human case consumes the superseded row; the event case keeps
        # the watermark the claim observed (3), so input 4..11 stays owed.
        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 12, "consumed_seq": checkpoint or 3}
        ]
        assert not harness.calls["park"]

    @pytest.mark.asyncio
    async def test_a_settled_close_without_checkpoint_is_retried(
        self, harness, monkeypatch
    ):
        """The close of a settled recovery turn whose superseded input was an
        event carries no checkpoint. It is as idempotent as one that does, so
        a transient DB error is retried, not turned into a park."""

        unit = uuid4()
        row_id = str(uuid4())
        harness.db.pending_rows = [
            {
                "id": row_id,
                "seq": 9,
                "content": "[subagent recovery] continue",
                "turn_number": 3,
                "role": "event",
                "delivery_id": str(uuid4()),
                "supersedes_input_seq": 5,
                "supersedes_input_role": "event",
            }
        ]
        harness.restored_turn_count = 4
        harness.loop_behavior = "settled_effect"  # a tool ran in this turn
        harness.db.claim_stateless_input_delivery = AsyncMock(
            return_value={"message_id": row_id, "seq": 9, "claim_generation": 4}
        )
        close = te.close_interrupt_admission
        failures = [ConnectionResetError("transient")]

        async def flaky_close(db, **kwargs):
            if kwargs.get("completed_input_seq") is None and failures:
                harness.calls["interrupt_close"].append({"failed": True, **kwargs})
                raise failures.pop()
            return await close(db, **kwargs)

        monkeypatch.setattr(te, "close_interrupt_admission", flaky_close)

        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=12, input_seq=11, consumed_seq=3)
        )
        await _finish(harness)

        closes = harness.calls["interrupt_close"]
        assert [c.get("failed", False) for c in closes] == [True, False]
        assert all(c["completed_input_seq"] is None for c in closes)
        assert not harness.calls["park"]
        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 12, "consumed_seq": 3}
        ]

    @staticmethod
    def _stale_admission(row_id: str, delivery_id: str, *, answered: bool):
        """An older lease's unsettled admission of a batch continuation, as
        the pending query returns it (parallel_subagents §8, K4)."""

        return {
            "id": row_id,
            "seq": 9,
            "content": "[subagent recovery] continue",
            "turn_number": 3,
            "role": "event",
            "delivery_id": delivery_id,
            "supersedes_input_seq": 5,
            "supersedes_input_role": "human",
            "delivery_state": "admitted",
            "admission_answered": answered,
        }

    @pytest.mark.asyncio
    async def test_an_owed_stale_admission_is_claimed_and_served(self, harness):
        unit = uuid4()
        row_id, delivery_id = str(uuid4()), str(uuid4())
        harness.db.pending_rows = [
            self._stale_admission(row_id, delivery_id, answered=False)
        ]
        harness.restored_turn_count = 3
        harness.db.settle_answered_stateless_admission = AsyncMock()
        harness.db.claim_stateless_input_delivery = AsyncMock(
            return_value={"message_id": row_id, "seq": 9, "claim_generation": 5}
        )

        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=12, input_seq=9, consumed_seq=5)
        )
        await _finish(harness)

        harness.db.settle_answered_stateless_admission.assert_not_awaited()
        harness.db.claim_stateless_input_delivery.assert_awaited_once()
        assert harness.consumed == [
            {
                "content": "[subagent recovery] continue",
                "id": row_id,
                "role": "event",
                "delivery_id": delivery_id,
                "claim_generation": 5,
                "supersedes_input_seq": 5,
            }
        ]
        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 12, "consumed_seq": 5}
        ]

    @pytest.mark.asyncio
    async def test_an_answered_stale_admission_is_settled_not_served(self, harness):
        unit = uuid4()
        row_id, delivery_id = str(uuid4()), str(uuid4())
        harness.db.pending_rows = [
            self._stale_admission(row_id, delivery_id, answered=True)
        ]
        fetches_before_settle: List[int] = []

        async def settle(**kwargs):
            fetches_before_settle.append(len(harness.db.fetch_calls))
            harness.db.pending_rows = []
            return "settled"

        harness.db.settle_answered_stateless_admission = AsyncMock(side_effect=settle)
        harness.db.claim_stateless_input_delivery = AsyncMock()

        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=12, input_seq=9, consumed_seq=5)
        )
        await _finish(harness)

        harness.db.settle_answered_stateless_admission.assert_awaited_once_with(
            thread_id=str(unit),
            delivery_id=delivery_id,
            lease_token=12,
            executor_id="test-pod",
            pod_uid=harness.executor._pod_uid,
        )
        harness.db.claim_stateless_input_delivery.assert_not_awaited()
        assert harness.consumed == []
        # The pending rows are read again after the settle, and nothing is
        # left: the unit completes at its input watermark.
        pending_reads = [
            index
            for index, (sql, _args) in enumerate(harness.db.fetch_calls)
            if sql == te._PENDING_INPUT_SQL
        ]
        assert len(pending_reads) == 2
        assert pending_reads[0] < fetches_before_settle[0] <= pending_reads[1]
        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 12, "consumed_seq": 9}
        ]

    @pytest.mark.asyncio
    async def test_a_failed_stale_admission_settle_releases_without_serving(
        self, harness
    ):
        unit = uuid4()
        harness.db.pending_rows = [
            self._stale_admission(str(uuid4()), str(uuid4()), answered=True)
        ]
        harness.db.settle_answered_stateless_admission = AsyncMock(
            side_effect=RuntimeError("stateless queue lease was lost")
        )
        harness.db.claim_stateless_input_delivery = AsyncMock()

        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=12, input_seq=9, consumed_seq=5)
        )
        await _finish(harness)

        harness.db.claim_stateless_input_delivery.assert_not_awaited()
        assert harness.consumed == []
        assert not harness.calls["complete"]
        assert [call["lease_token"] for call in harness.calls["release"]] == [12]
        assert not te._release_is_deterministic("stale_admission_settle_failed")

    def test_completed_input_checkpoint(self):
        checkpoint = te.completed_input_checkpoint
        assert checkpoint({"seq": 9}, claim_consumed_seq=None) == 9
        assert checkpoint({"seq": 9}, claim_consumed_seq=12) == 12
        recovery = {"seq": 9, "supersedes_input_seq": 5}
        assert (
            checkpoint(
                {**recovery, "supersedes_input_role": "human"}, claim_consumed_seq=5
            )
            == 5
        )
        for role in ("event", None):
            assert (
                checkpoint(
                    {**recovery, "supersedes_input_role": role}, claim_consumed_seq=5
                )
                is None
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("where", ["beside_attach", "inside_attach", "absent"])
    async def test_batch_settle_capability_reaches_attach_as_one_keyword(
        self, harness, where
    ):
        """The claim bundle advertises the batch settle beside ``attach``
        (never inside it: ``attach`` is splatted into ``_attach_session``).
        The executor passes it as one keyword, which the session publishes on
        its tool context for the fan-out gate and subagent recovery. A bundle
        from an orchestrator that still nested it is read the same way."""

        key = "session_subagent_batch_settle_contract"
        unit = uuid4()
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 5, "content": "hi"}]
        fetch = pa._orchestrator_client.get_claim_bundle

        async def bundle(unit_id, lease_token):
            data = await fetch(unit_id, lease_token)
            data["attach"] = dict(data["attach"])
            if where == "beside_attach":
                data[key] = 1
            elif where == "inside_attach":
                data["attach"][key] = 1
            return data

        pa._orchestrator_client.get_claim_bundle = bundle

        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=7, input_seq=5, consumed_seq=None)
        )
        await _finish(harness)

        (attached,) = harness.calls["attach"]
        if where == "absent":
            assert key not in attached
        else:
            assert attached[key] == 1

    def test_claim_bundle_attach_folds_the_capability_in(self):
        key = "session_subagent_batch_settle_contract"
        switch = "session_subagent_fanout"
        base = {"thread_id": "t", "config_name": "session_base"}
        plain = te.claim_bundle_attach({"attach": base})
        assert plain == base and plain is not base
        beside = te.claim_bundle_attach({"attach": base, key: 1, switch: True})
        assert beside == {**base, key: 1, switch: True}
        assert te.claim_bundle_advertisement(beside) == (1, True)
        assert te.claim_bundle_advertisement(plain) == (None, None)
        # The top-level advertisement wins over a nested one.
        both = te.claim_bundle_attach({"attach": {**base, key: 0}, key: 1})
        assert both == {**base, key: 1}
        # WP3c: neither value is part of the fingerprint. A warm session gets
        # them in place at every claim, so a flip of the operator's switch
        # never sends every warm session through a fresh attach.
        assert te.attach_fingerprint(plain) == te.attach_fingerprint(beside)
        off = te.claim_bundle_attach({"attach": base, key: 1, switch: False})
        assert te.attach_fingerprint(off) == te.attach_fingerprint(beside)
        assert te.claim_bundle_attach({}) == {}
        # The real attach accepts both keywords (it has no ``**kwargs``).
        import inspect

        parameters = inspect.signature(pa._session_attach.attach).parameters
        assert key in parameters and switch in parameters

    @pytest.mark.asyncio
    async def test_a_warm_session_follows_the_fanout_switch_without_reattach(
        self, harness
    ):
        """parallel_subagents.md §12 (WP3c): rollback is "flip the setting".
        The orchestrator's switch reaches a warm session at its next claim,
        in place: one attach for three claims, the advertisement applied at
        each (the session rebuilds its delegate_agent description when a
        value changed), before any input is injected."""

        unit = uuid4()
        fetch = pa._orchestrator_client.get_claim_bundle
        switches = iter([True, False, None])

        async def bundle(unit_id, lease_token):
            data = await fetch(unit_id, lease_token)
            data["session_subagent_batch_settle_contract"] = 1
            switch = next(switches)
            if switch is not None:  # an orchestrator that no longer sends it
                data["session_subagent_fanout"] = switch
            return data

        pa._orchestrator_client.get_claim_bundle = bundle
        for token, seq in ((1, 1), (2, 2), (3, 3)):
            harness.db.pending_rows = [
                {"id": str(uuid4()), "seq": seq, "content": f"turn {seq}"}
            ]
            await harness.executor._serve_claim(
                make_claim(unit_id=unit, token=token, input_seq=seq)
            )
        await _finish(harness)

        (attached,) = harness.calls["attach"]
        assert attached["session_subagent_fanout"] is True
        assert not harness.calls["terminate"]
        (session,) = harness.sessions
        assert session.advertisements == [(True, True), (True, False), (True, False)]
        assert len(harness.calls["complete"]) == 3

    @pytest.mark.asyncio
    async def test_the_advertisement_is_applied_before_input_is_injected(
        self, harness, monkeypatch
    ):
        order: List[str] = []
        real_apply = pa._session_attach.apply_subagent_advertisement

        def apply(*args):
            order.append("advertisement")
            return real_apply(*args)

        monkeypatch.setattr(pa._session_attach, "apply_subagent_advertisement", apply)
        real_reconcile = pa._reconcile_stale_thread_interrupts

        async def reconcile(**kwargs):
            order.append("interrupt_recovery")
            return await real_reconcile(**kwargs)

        monkeypatch.setattr(pa, "_reconcile_stale_thread_interrupts", reconcile)
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 1, "content": "hi"}]
        await harness.executor._serve_claim(
            make_claim(unit_id=uuid4(), token=1, input_seq=1)
        )
        await _finish(harness)

        assert order[:2] == ["advertisement", "interrupt_recovery"]
        assert len(harness.consumed) == 1

    @pytest.mark.asyncio
    async def test_recovered_interrupted_input_is_never_injected(self, harness):
        unit = uuid4()
        stopped_id = str(uuid4())
        newer_id = str(uuid4())
        claim = make_claim(unit_id=unit, token=10, input_seq=9, consumed_seq=1)
        harness.stale_result = (1, 5)
        fetch_pending = AsyncMock(
            return_value=[
                {
                    "id": newer_id,
                    "seq": 9,
                    "content": "newer",
                    "turn_number": 1,
                }
            ]
        )

        with patch.object(harness.executor, "_fetch_pending_rows", fetch_pending):
            await harness.executor._serve_claim(claim)
        await _finish(harness)

        fetch_pending.assert_awaited_once_with(str(unit), 5)
        assert harness.consumed == [{"content": "newer", "id": newer_id}]
        assert all(item["id"] != stopped_id for item in harness.consumed)
        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 10, "consumed_seq": 9}
        ]

    @pytest.mark.asyncio
    async def test_attach_recovery_refreshes_consumed_watermark_before_selection(
        self, harness
    ):
        unit = uuid4()
        later_id = str(uuid4())
        # Foreground recovery during fresh attach proves input 5 already has a
        # final response and advances the DB watermark without an event.
        harness.db.refreshed_consumed_seq = 5
        fetch_pending = AsyncMock(
            return_value=[
                {
                    "id": later_id,
                    "seq": 9,
                    "content": "later input",
                    "turn_number": 2,
                }
            ]
        )

        with patch.object(harness.executor, "_fetch_pending_rows", fetch_pending):
            await harness.executor._serve_claim(
                make_claim(unit_id=unit, token=11, input_seq=9, consumed_seq=4)
            )
        await _finish(harness)

        fetch_pending.assert_awaited_once_with(str(unit), 5)
        assert harness.consumed == [{"content": "later input", "id": later_id}]
        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 11, "consumed_seq": 9}
        ]

    @pytest.mark.asyncio
    async def test_fresh_restore_rewinds_pending_turn_before_admission(self, harness):
        """Admission targets the durable row even if persist never runs."""

        unit = uuid4()
        row_id = str(uuid4())
        harness.restored_turn_count = 5
        harness.db.pending_rows = [
            {
                "id": row_id,
                "seq": 17,
                "content": "stop-safe",
                "turn_number": 5,
            }
        ]

        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=7, input_seq=17, consumed_seq=16)
        )
        await _finish(harness)

        assert harness.calls["interrupt_open"] == [
            {"unit_id": unit, "lease_token": 7, "turn_id": 5}
        ]
        assert harness.calls["interrupt_start"] == [
            {"lease_token": 7, "target_turn_id": 5}
        ]
        # The harness loop deliberately never calls persist_message: this is
        # the admission-before-persist crash window itself.
        assert harness.sessions[0].turn_count == 5

    @pytest.mark.asyncio
    async def test_failed_post_open_drain_closes_stops_and_final_drains(self, harness):
        unit = uuid4()
        claim = make_claim(unit_id=unit, token=12, input_seq=1)
        harness.executor._lease.update(unit, 12)
        drain = AsyncMock(side_effect=[RuntimeError("first drain failed"), 0])

        with patch.object(pa, "_drain_thread_interrupts", drain):
            with pytest.raises(RuntimeError, match="first drain failed"):
                await harness.executor._arm_interrupt_window(
                    pa,
                    claim,
                    target_turn_id=3,
                )

        assert harness.interrupt_order == [
            "start",
            "open",
            "close",
            "stop",
        ]
        assert drain.await_args_list == [
            call(lease_token=12, target_turn_id=3),
            call(lease_token=12, target_turn_id=3),
        ]
        assert not harness.executor._lease.lost.is_set()

    @pytest.mark.asyncio
    async def test_failed_final_drain_forces_no_release(self, harness):
        unit = uuid4()
        claim = make_claim(unit_id=unit, token=12, input_seq=1)
        harness.executor._lease.update(unit, 12)
        drain = AsyncMock(side_effect=RuntimeError("database unavailable"))

        with patch.object(pa, "_drain_thread_interrupts", drain):
            with pytest.raises(RuntimeError, match="database unavailable"):
                await harness.executor._arm_interrupt_window(
                    pa,
                    claim,
                    target_turn_id=3,
                )

        assert harness.executor._lease.lost.is_set()
        await harness.executor._release(claim, reason="arm_failed")
        assert not harness.calls["release"]

    @pytest.mark.asyncio
    async def test_no_pending_input_completes_with_fallback(self, harness):
        unit = uuid4()
        harness.db.pending_rows = []
        claim = make_claim(unit_id=unit, token=2, input_seq=9, consumed_seq=4)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        # COALESCE(input_seq, consumed_seq, 0) → input_seq.
        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 2, "consumed_seq": 9}
        ]
        assert not harness.calls["release"]


# ---------------------------------------------------------------------------
# 2. Skip-if-answered
# ---------------------------------------------------------------------------


class TestSkipIfAnswered:
    @pytest.mark.asyncio
    async def test_consumed_at_or_past_input_completes_immediately(self, harness):
        unit = uuid4()
        claim = make_claim(unit_id=unit, token=4, input_seq=7, consumed_seq=7)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 4, "consumed_seq": 7}
        ]
        # No LLM path: no bundle fetch, no attach, no injection.
        assert not harness.calls["bundle"]
        assert not harness.calls["attach"]
        assert not harness.consumed
        # There is no attached session to keep warm on this no-LLM path.
        assert harness.executor._prefer_unit_id is None

    @pytest.mark.asyncio
    async def test_transcript_final_answer_completes_without_reanswering(self, harness):
        """consumed_seq < input_seq, but the transcript already holds the
        final answer for the pending input (a predecessor died in its
        turn-complete hook — the compaction crash): advance the watermark to
        that input and complete. No bundle, no attach, no LLM."""
        unit = uuid4()
        harness.db.transcript_answered_seq = 72204
        claim = make_claim(unit_id=unit, token=4, input_seq=72204, consumed_seq=72200)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 4, "consumed_seq": 72204}
        ]
        assert not harness.calls["bundle"]
        assert not harness.calls["attach"]
        assert not harness.consumed

    @pytest.mark.asyncio
    async def test_transcript_unanswered_keeps_the_ordinary_claim_path(self, harness):
        unit = uuid4()
        harness.db.transcript_answered_seq = None
        claim = make_claim(unit_id=unit, token=4, input_seq=72204, consumed_seq=72200)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert harness.calls["bundle"]
        assert harness.calls["attach"]

    @pytest.mark.asyncio
    async def test_transcript_answer_with_pending_event_keeps_the_claim(self, harness):
        """A pending event delivery must still run: the transcript leg never
        completes a unit that has one waiting."""
        unit = uuid4()
        harness.db.transcript_answered_seq = 72204
        harness.db.pending_rows = [
            {
                "id": "evt-1",
                "seq": 72205,
                "content": "notice",
                "role": "event",
                "delivery_id": "d-1",
            }
        ]
        claim = make_claim(unit_id=unit, token=4, input_seq=72205, consumed_seq=72200)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert harness.calls["bundle"]
        assert harness.calls["attach"]

    @pytest.mark.asyncio
    async def test_pending_control_bypasses_skip_and_claims_without_human_input(
        self, harness
    ):
        unit = uuid4()
        harness.db.pending_rows = []
        claim = make_claim(
            unit_id=unit,
            token=5,
            input_seq=7,
            consumed_seq=7,
            control_input_seq=2,
            control_consumed_seq=1,
        )

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert harness.calls["bundle"]
        assert harness.calls["attach"]
        assert harness.calls["control_start"] == [{"lease_token": 5, "agent_id": None}]
        assert harness.calls["complete"] == [
            {"unit_id": unit, "lease_token": 5, "consumed_seq": 7}
        ]


# ---------------------------------------------------------------------------
# 3. Bundle failures
# ---------------------------------------------------------------------------


class TestBundleFailures:
    @pytest.mark.asyncio
    async def test_bundle_403_releases_with_error_and_continues(self, harness):
        harness.bundle_error = ClaimBundleError(403, "token mismatch")
        claim = make_claim(token=3)

        await harness.executor._serve_claim(claim)  # must not raise
        await _finish(harness)

        assert len(harness.calls["release"]) == 1
        assert harness.calls["release"][0]["error"] is True
        assert not harness.calls["attach"]
        assert not harness.calls["complete"]

    @pytest.mark.asyncio
    async def test_bundle_404_drops_without_release(self, harness):
        harness.bundle_error = ClaimBundleError(404, "gone")
        claim = make_claim()

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert not harness.calls["release"]
        assert not harness.calls["attach"]
        assert not harness.calls["complete"]

    @pytest.mark.asyncio
    async def test_bundle_network_error_releases(self, harness):
        harness.bundle_error = ConnectionError("orchestrator down")
        claim = make_claim()

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert len(harness.calls["release"]) == 1
        assert harness.calls["release"][0]["error"] is True

    @pytest.mark.asyncio
    async def test_bundle_error_retires_warm_loop_before_release(self, harness):
        harness.bundle_error = ConnectionError("orchestrator down")
        pa._session = FakeSession(stateless_warm_reuse_safe=True)
        pa._session_identity._thread_id = "previous-warm-thread"
        pa._session_input._queue = asyncio.Queue()
        pa._loop_task = asyncio.create_task(asyncio.sleep(3600))
        harness._fake_loop_tasks.append(pa._loop_task)
        claim = make_claim()

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert pa._loop_task is None
        assert harness.disposition_order[-2:] == ["terminate", "release"]
        assert harness.calls["terminate"][-1]["reason"] == "release_bundle_error"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error,expected_backoff",
        [
            # A workspace upgrade still creating its container: come back when
            # the orchestrator said, not on the outage schedule.
            (ClaimBundleError(425, "still creating", retry_after=1.0), 1.0),
            (ClaimBundleError(425, "claimant cannot seed"), 5.0),
            (ClaimBundleError(503, "unavailable"), 5.0),
            (ClaimBundleError(429, "slow down"), 5.0),
        ],
    )
    async def test_a_too_early_bundle_is_retried_when_the_orchestrator_said(
        self, harness, error, expected_backoff
    ):
        harness.bundle_error = error
        claim = make_claim()

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert len(harness.calls["release"]) == 1
        release = harness.calls["release"][0]
        assert release["error"] is True
        assert release["backoff_seconds"] == expected_backoff
        assert harness.release_budget == [{}]  # transient: never budgeted
        assert not harness.calls["attach"]


# ---------------------------------------------------------------------------
# 4. Turn error → release + loop continues
# ---------------------------------------------------------------------------


class TestTurnError:
    @pytest.mark.asyncio
    async def test_warm_session_detaches_before_queue_release(self, harness):
        unit = uuid4()
        claim = make_claim(unit_id=unit, token=31, input_seq=1)
        pa._session = FakeSession(stateless_warm_reuse_safe=True)
        order = []
        detach_entered = asyncio.Event()
        detach_release = asyncio.Event()

        async def detach(reason):
            order.append(("detach-start", reason))
            detach_entered.set()
            await detach_release.wait()
            pa._session = None
            order.append(("detach-done", reason))

        async def release(*_args, **_kwargs):
            order.append(("release", None))
            return "queued"

        with (
            patch.object(
                harness.executor, "_detach_cached_session", side_effect=detach
            ),
            patch.object(te, "release_unit", side_effect=release),
        ):
            releasing = asyncio.create_task(
                harness.executor._release(claim, reason="turn_error")
            )
            await asyncio.wait_for(detach_entered.wait(), timeout=2)
            assert order == [("detach-start", "release_turn_error")]
            detach_release.set()
            await asyncio.wait_for(releasing, timeout=2)

        assert order == [
            ("detach-start", "release_turn_error"),
            ("detach-done", "release_turn_error"),
            ("release", None),
        ]

    @pytest.mark.asyncio
    async def test_failed_terminate_keeps_claimant_attached_and_blocks_transition(
        self, harness
    ):
        backend = MagicMock()
        session = SimpleNamespace(
            stateless_warm_reuse_safe=False,
            cleanup=AsyncMock(),
            retire_shell_owner=MagicMock(),
            _unwrapped_backend=MagicMock(return_value=backend),
        )
        pa._session = session
        pa._session_identity._thread_id = "physical-thread"

        with patch.object(
            pa._session_termination,
            "terminate",
            new=AsyncMock(side_effect=RuntimeError("journal drain failed")),
        ):
            with pytest.raises(RuntimeError, match="journal drain failed"):
                await harness.executor._detach_cached_session("turn_error")

        session.cleanup.assert_not_awaited()
        session.retire_shell_owner.assert_not_called()
        backend.retire.assert_not_called()
        assert pa._session is session
        assert pa._session_identity.thread_id == "physical-thread"

    @pytest.mark.asyncio
    async def test_loop_death_releases_with_error(self, harness):
        harness.loop_behavior = "die"
        unit = uuid4()
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 3, "content": "x"}]
        claim = make_claim(unit_id=unit, token=6, input_seq=3)

        await harness.executor._serve_claim(claim)  # must not raise
        await _finish(harness)

        assert len(harness.calls["release"]) == 1
        assert harness.calls["release"][0] == {
            "unit_id": unit,
            "lease_token": 6,
            "backoff_seconds": 0.0,
            "error": True,
        }
        assert not harness.calls["park"]
        assert not harness.calls["complete"]
        # Broken session was detached, never marking the thread.
        assert harness.calls["terminate"]
        assert all(t["mark_thread"] is False for t in harness.calls["terminate"])
        assert all(t["preserve_shell"] is True for t in harness.calls["terminate"])

    @pytest.mark.asyncio
    async def test_loop_death_after_tool_effect_quiesces_and_parks(self, harness):
        harness.loop_behavior = "die_after_effect"
        unit = uuid4()
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 3, "content": "tool already ran"}
        ]
        claim = make_claim(unit_id=unit, token=7, input_seq=3)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert harness.calls["park"] == [
            {
                "unit_id": unit,
                "lease_token": 7,
            }
        ]
        assert not harness.calls["release"]
        assert not harness.calls["complete"]
        assert harness.calls["terminate"]
        assert harness.calls["terminate"][-1]["reason"] == (
            "park_loop_died_after_tool_effect"
        )
        assert not harness.has_tool_effect(claim)

    @pytest.mark.asyncio
    async def test_post_effect_loop_death_close_failure_still_parks(self, harness):
        harness.loop_behavior = "die_after_effect"
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 3, "content": "tool then close failure"}
        ]
        claim = make_claim(token=8, input_seq=3)
        original_close = harness.executor._close_interrupt_window
        close_attempts = 0

        async def _fail_first_close(*args, **kwargs):
            nonlocal close_attempts
            close_attempts += 1
            if close_attempts == 1:
                raise RuntimeError("interrupt close unavailable")
            return await original_close(*args, **kwargs)

        with patch.object(
            harness.executor,
            "_close_interrupt_window",
            side_effect=_fail_first_close,
        ):
            await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert close_attempts == 2  # inner failure + claim-finally cleanup belt
        assert harness.calls["park"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 8,
            }
        ]
        assert not harness.calls["release"]
        assert not harness.calls["complete"]


class TestShutdownCancellation:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("behavior", ["interrupt_checkpoint", "hang"])
    async def test_timeout_before_tool_effect_abandons_owned_input_for_retry(
        self, harness, behavior
    ):
        harness.loop_behavior = behavior
        row = {"id": str(uuid4()), "seq": 4, "content": "unanswered"}
        harness.db.pending_rows = [row]
        claim = make_claim(token=40, input_seq=4)
        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        harness.executor._task = serving

        deadline = asyncio.get_running_loop().time() + 2
        while not harness.calls["interrupt_open"]:
            assert asyncio.get_running_loop().time() < deadline
            await asyncio.sleep(0.005)

        await harness.executor.stop(timeout=0)
        await _finish(harness)

        assert harness.interrupt_observations == (
            [
                {
                    "turn_id": 1,
                    "mode": "hard",
                    "target_turn_id": 1,
                    "hard_event_set": True,
                    "consumed_mode": "hard",
                }
            ]
            if behavior == "interrupt_checkpoint"
            else []
        )
        if behavior == "interrupt_checkpoint":
            assert harness.interrupt_order.index(
                "signal"
            ) < harness.interrupt_order.index("close")
        assert harness.executor._lease.lost.is_set()
        assert not harness.calls["complete"]
        assert harness.calls["release"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 40,
                "backoff_seconds": 0.0,
                "error": True,
            }
        ]
        assert not harness.calls["park"]
        assert harness.executor._shutdown_retry_claim is None
        assert harness.disposition_order[-2:] == ["terminate", "release"]
        assert harness.db.pending_rows == [row]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("tool_inflight", "boundary"),
        [(True, "mid_tool"), (False, "post_tool")],
    )
    async def test_timeout_after_tool_effect_settles_partial_turn_once(
        self,
        harness,
        tool_inflight,
        boundary,
    ):
        harness.loop_behavior = "interrupt_checkpoint"
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 4, "content": boundary}]
        claim = make_claim(token=41, input_seq=4)
        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        harness.executor._task = serving

        deadline = asyncio.get_running_loop().time() + 2
        while not harness.calls["interrupt_open"]:
            assert asyncio.get_running_loop().time() < deadline
            await asyncio.sleep(0.005)
        harness.mark_tool_effect(1)
        pa._tool_inflight = tool_inflight

        await harness.executor.stop(timeout=0)
        await _finish(harness)

        assert harness.interrupt_observations == [
            {
                "turn_id": 1,
                "mode": "graceful",
                "target_turn_id": 1,
                "hard_event_set": False,
                "consumed_mode": "graceful",
            }
        ]
        assert not harness.executor._lease.lost.is_set()
        assert harness.calls["complete"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 41,
                "consumed_seq": 4,
            }
        ]
        assert not harness.calls["release"]

    @pytest.mark.asyncio
    async def test_turn_closing_during_timeout_abort_cannot_complete_unanswered_input(
        self, harness
    ):
        harness.loop_behavior = "hang"
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 4, "content": "closing"}]
        claim = make_claim(token=42, input_seq=4)
        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        harness.executor._task = serving

        deadline = asyncio.get_running_loop().time() + 2
        while not harness.calls["interrupt_open"]:
            assert asyncio.get_running_loop().time() < deadline
            await asyncio.sleep(0.005)

        original_signal = pa._session_input.signal_interrupt_for_turn

        def _close_then_signal(turn_id, **kwargs):
            pa._turn_event_open = False
            return original_signal(turn_id, **kwargs)

        with patch.object(
            pa._session_input, "signal_interrupt_for_turn", _close_then_signal
        ):
            await harness.executor.stop(timeout=0)
        await _finish(harness)

        assert harness.executor._lease.lost.is_set()
        assert pa._session_input.interrupt_mode is None
        assert not harness.calls["complete"]
        # A forced task cancellation may exact-release only after fake
        # termination has quiesced the physical owner; either disposition is
        # retryable and neither advances consumed_seq.
        assert len(harness.calls["release"]) <= 1

    @pytest.mark.asyncio
    async def test_tool_latch_survives_turn_complete_cleanup_until_settlement(
        self, harness
    ):
        harness.loop_behavior = "turn_complete_cleanup"
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "tool already ran"}
        ]
        claim = make_claim(token=43, input_seq=4)
        cleanup_entered = asyncio.Event()
        cleanup_release = asyncio.Event()
        abort_called = asyncio.Event()

        async def _blocked_turn_complete_body(*_args, **_kwargs):
            cleanup_entered.set()
            await cleanup_release.wait()

        original_abort = harness.executor._abort_turn_politely

        def _observe_abort(*args, **kwargs):
            result = original_abort(*args, **kwargs)
            abort_called.set()
            return result

        with (
            patch.object(
                pa,
                "_loop_on_turn_complete_body",
                side_effect=_blocked_turn_complete_body,
            ),
            patch.object(
                harness.executor,
                "_abort_turn_politely",
                side_effect=_observe_abort,
            ),
        ):
            serving = asyncio.create_task(harness.executor._serve_claim(claim))
            harness.executor._task = serving
            await asyncio.wait_for(cleanup_entered.wait(), timeout=2)
            assert pa._turn_event_open is False
            assert harness.has_tool_effect(claim)

            stopping = asyncio.create_task(harness.executor.stop(timeout=0))
            await asyncio.wait_for(abort_called.wait(), timeout=2)
            assert not harness.executor._lease.lost.is_set()
            assert harness.has_tool_effect(claim)
            cleanup_release.set()
            await asyncio.wait_for(stopping, timeout=2)

        await _finish(harness)
        assert not harness.has_tool_effect(claim)
        assert harness.calls["complete"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 43,
                "consumed_seq": 4,
            }
        ]
        assert not harness.calls["release"]

    @pytest.mark.asyncio
    async def test_tool_latch_survives_error_cleanup_until_settlement(self, harness):
        harness.loop_behavior = "turn_error_cleanup"
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "tool then error"}
        ]
        claim = make_claim(token=44, input_seq=4)
        error_entered = asyncio.Event()
        error_release = asyncio.Event()
        abort_called = asyncio.Event()

        async def _save_error(**_kwargs):
            error_entered.set()
            await error_release.wait()

        harness.session_postgres_conn = SimpleNamespace(save_thread_message=_save_error)

        original_abort = harness.executor._abort_turn_politely

        def _observe_abort(*args, **kwargs):
            result = original_abort(*args, **kwargs)
            abort_called.set()
            return result

        with (
            patch.object(pa, "_broadcast"),
            patch.object(
                harness.executor,
                "_abort_turn_politely",
                side_effect=_observe_abort,
            ),
        ):
            serving = asyncio.create_task(harness.executor._serve_claim(claim))
            harness.executor._task = serving
            await asyncio.wait_for(error_entered.wait(), timeout=2)
            assert pa._turn_event_open is False
            assert harness.has_tool_effect(claim)

            stopping = asyncio.create_task(harness.executor.stop(timeout=0))
            await asyncio.wait_for(abort_called.wait(), timeout=2)
            assert not harness.executor._lease.lost.is_set()
            assert harness.has_tool_effect(claim)
            error_release.set()
            await asyncio.wait_for(stopping, timeout=2)

        await _finish(harness)
        assert not harness.has_tool_effect(claim)
        assert harness.calls["complete"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 44,
                "consumed_seq": 4,
            }
        ]
        assert not harness.calls["release"]

    @pytest.mark.asyncio
    async def test_tool_identity_survives_settled_hook_until_completion_cas(
        self, harness
    ):
        harness.loop_behavior = "settled_effect"
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "settled but not complete"}
        ]
        claim = make_claim(token=45, input_seq=4)
        complete_entered = asyncio.Event()
        complete_release = asyncio.Event()
        abort_called = asyncio.Event()

        async def _blocked_complete(db, *, unit_id, lease_token, consumed_seq):
            complete_entered.set()
            await complete_release.wait()
            harness.calls["complete"].append(
                {
                    "unit_id": unit_id,
                    "lease_token": lease_token,
                    "consumed_seq": consumed_seq,
                }
            )
            return "done"

        original_abort = harness.executor._abort_turn_politely

        def _observe_abort(*args, **kwargs):
            result = original_abort(*args, **kwargs)
            abort_called.set()
            return result

        with (
            patch.object(te, "complete_unit", _blocked_complete),
            patch.object(
                harness.executor,
                "_abort_turn_politely",
                side_effect=_observe_abort,
            ),
        ):
            serving = asyncio.create_task(harness.executor._serve_claim(claim))
            harness.executor._task = serving
            await asyncio.wait_for(complete_entered.wait(), timeout=2)
            # The settled hook has fired and its interrupt watcher is gone,
            # but Postgres has not accepted the consumed watermark yet.
            assert pa._interrupt_owner_turn_id is None
            assert harness.has_tool_effect(claim)

            stopping = asyncio.create_task(harness.executor.stop(timeout=0))
            await asyncio.wait_for(abort_called.wait(), timeout=2)
            assert not harness.executor._lease.lost.is_set()
            assert harness.has_tool_effect(claim)
            complete_release.set()
            await asyncio.wait_for(stopping, timeout=2)

        await _finish(harness)
        assert not harness.has_tool_effect(claim)
        assert harness.calls["complete"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 45,
                "consumed_seq": 4,
            }
        ]
        assert not harness.calls["park"]
        assert not harness.calls["release"]

    @pytest.mark.asyncio
    async def test_executor_identity_survives_non_warm_detach_until_completion_cas(
        self, harness
    ):
        harness.loop_behavior = "settled_effect"
        harness.stateless_warm_reuse_safe = False
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "physical tool settled"}
        ]
        claim = make_claim(token=451, input_seq=4)
        complete_entered = asyncio.Event()
        complete_release = asyncio.Event()
        abort_called = asyncio.Event()

        async def _blocked_complete(db, *, unit_id, lease_token, consumed_seq):
            complete_entered.set()
            await complete_release.wait()
            harness.calls["complete"].append(
                {
                    "unit_id": unit_id,
                    "lease_token": lease_token,
                    "consumed_seq": consumed_seq,
                }
            )
            return "done"

        original_abort = harness.executor._abort_turn_politely

        def _observe_abort(*args, **kwargs):
            result = original_abort(*args, **kwargs)
            abort_called.set()
            return result

        with (
            patch.object(te, "complete_unit", _blocked_complete),
            patch.object(
                harness.executor,
                "_abort_turn_politely",
                side_effect=_observe_abort,
            ),
        ):
            serving = asyncio.create_task(harness.executor._serve_claim(claim))
            harness.executor._task = serving
            await asyncio.wait_for(complete_entered.wait(), timeout=2)

            # Physical teardown deliberately erased every PA session global,
            # but the executor's exact claimant identity remains monotonic
            # until Postgres accepts the queue disposition.
            assert pa._session is None
            assert not harness.has_tool_effect(claim)
            assert harness.executor._claim_crossed_tool_effect(pa, claim=claim)

            stopping = asyncio.create_task(harness.executor.stop(timeout=0))
            await asyncio.wait_for(abort_called.wait(), timeout=2)
            assert not harness.executor._lease.lost.is_set()
            assert harness.executor._claim_crossed_tool_effect(pa, claim=claim)
            complete_release.set()
            await asyncio.wait_for(stopping, timeout=2)

        await _finish(harness)
        assert harness.executor._tool_effect_identity is None
        assert harness.calls["complete"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 451,
                "consumed_seq": 4,
            }
        ]
        assert not harness.calls["park"]
        assert not harness.calls["release"]

    @pytest.mark.asyncio
    async def test_non_warm_post_effect_cancel_releases_when_completion_hangs(
        self, harness, monkeypatch
    ):
        """Step 4a branch (1): the turn settled (answer durable, consumed_seq
        checkpointed by the interrupt close), so a forced shutdown re-attempts
        the completion CAS — bounded — and, when the DB hangs, releases under
        the checkpoint instead of parking an already-answered turn. The
        successor finds nothing left to consume (skip-if-answered)."""
        harness.loop_behavior = "settled_effect"
        harness.stateless_warm_reuse_safe = False
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "physical tool ambiguous"}
        ]
        claim = make_claim(token=452, input_seq=4)
        complete_entered = asyncio.Event()
        complete_calls = 0

        async def _uncooperative_complete(db, *, unit_id, lease_token, consumed_seq):
            nonlocal complete_calls
            del db, unit_id, lease_token, consumed_seq
            complete_calls += 1
            complete_entered.set()
            await asyncio.sleep(3600)

        monkeypatch.setattr(te, "SHUTDOWN_COMPLETE_TIMEOUT_SECONDS", 0.2)
        with patch.object(te, "complete_unit", _uncooperative_complete):
            serving = asyncio.create_task(harness.executor._serve_claim(claim))
            harness.executor._task = serving
            await asyncio.wait_for(complete_entered.wait(), timeout=2)

            assert pa._session is None
            assert not harness.has_tool_effect(claim)
            assert harness.executor._claim_crossed_tool_effect(pa, claim=claim)

            # Completion stays blocked beyond abort grace. Forced cancellation
            # re-attempts it once, bounded, then releases: the checkpoint
            # already protects the answer, so a replay is impossible.
            await harness.executor.stop(timeout=0)

        await _finish(harness)
        assert complete_calls == 2  # serve-path attempt + one bounded shutdown retry
        assert harness.calls["release"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 452,
                "backoff_seconds": 0.0,
                "error": True,
            }
        ]
        assert not harness.calls["park"]
        assert not harness.calls["complete"]
        assert harness.executor._tool_effect_identity is None
        assert harness.disposition_order[-2:] == ["terminate", "release"]

    @pytest.mark.asyncio
    async def test_uncooperative_post_effect_shutdown_parks_without_retry(
        self, harness
    ):
        harness.loop_behavior = "hang"
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "tool may have written"}
        ]
        claim = make_claim(token=46, input_seq=4)
        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        harness.executor._task = serving

        deadline = asyncio.get_running_loop().time() + 2
        while not harness.calls["interrupt_open"]:
            assert asyncio.get_running_loop().time() < deadline
            await asyncio.sleep(0.005)
        harness.mark_tool_effect(1)

        await harness.executor.stop(timeout=0)
        await _finish(harness)

        assert harness.calls["park"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 46,
            }
        ]
        assert not harness.calls["complete"]
        assert not harness.calls["release"]
        assert not harness.has_tool_effect(claim)
        assert harness.disposition_order[-2:] == ["terminate", "park"]

    @pytest.mark.asyncio
    async def test_settled_post_effect_completion_failure_releases_under_checkpoint(
        self, harness, monkeypatch
    ):
        harness.loop_behavior = "settled_effect"
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "tool completed"}
        ]
        claim = make_claim(token=47, input_seq=4)
        completion = AsyncMock(side_effect=RuntimeError("database unavailable"))
        monkeypatch.setattr(te, "COMPLETE_RETRY_ATTEMPTS", 1)
        monkeypatch.setattr(te, "complete_unit", completion)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        completion.assert_awaited_once_with(
            harness.db,
            unit_id=claim.unit_id,
            lease_token=47,
            consumed_seq=4,
        )
        assert not harness.calls["park"]
        # completion_cas_failed is transient: first-attempt exponential backoff.
        assert harness.calls["release"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 47,
                "backoff_seconds": 5.0,
                "error": True,
            }
        ]
        assert harness.release_budget == [{}]
        assert not harness.has_tool_effect(claim)
        assert harness.disposition_order[-2:] == ["terminate", "release"]

    @pytest.mark.asyncio
    async def test_pre_effect_completion_failure_quiesces_and_stops_claiming(
        self, harness, monkeypatch
    ):
        harness.loop_behavior = "complete"
        harness.stateless_warm_reuse_safe = True
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "answer once"}
        ]
        claim = make_claim(token=471, input_seq=4)
        completion = AsyncMock(side_effect=RuntimeError("database unavailable"))
        claim_calls = 0

        async def _claim_once(*_args, **_kwargs):
            nonlocal claim_calls
            claim_calls += 1
            if claim_calls > 1:
                raise AssertionError("executor claimed a successor")
            return claim

        push_task = asyncio.create_task(asyncio.sleep(0))
        await push_task
        pa._pending_cloud_push_task = push_task
        harness.executor._worker_enabled = False
        monkeypatch.setattr(te, "COMPLETE_RETRY_ATTEMPTS", 1)
        monkeypatch.setattr(te, "complete_unit", completion)
        monkeypatch.setattr(te, "claim_unit", _claim_once)

        await asyncio.wait_for(harness.executor.run(), timeout=2)

        completion.assert_awaited_once_with(
            harness.db,
            unit_id=claim.unit_id,
            lease_token=471,
            consumed_seq=4,
        )
        assert harness.calls["interrupt_close"][-1]["completed_input_seq"] == 4
        assert claim_calls == 1
        assert harness.executor._stop.is_set()
        # The fake close records the successful consumed checkpoint above;
        # this list stays empty because no complete queue transition landed.
        assert not harness.calls["complete"]
        assert harness.calls["release"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 471,
                "backoff_seconds": 5.0,  # transient: never budgeted
                "error": True,
            }
        ]
        assert harness.release_budget == [{}]
        assert not harness.calls["park"]
        assert harness.calls["terminate"][-1]["reason"] == (
            "release_completion_cas_failed"
        )
        assert all(task.done() for task in harness._fake_loop_tasks)
        assert pa._pending_cloud_push_task is None
        assert pa._session is None
        assert harness.executor._prefer_unit_id is None
        assert harness.executor._warm_since is None
        assert harness.executor._tool_effect_identity is None
        assert not harness.has_tool_effect(claim)
        await _finish(harness)

    @pytest.mark.asyncio
    async def test_post_effect_turn_close_failure_parks_before_completion(
        self, harness
    ):
        harness.loop_behavior = "settled_effect"
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "tool then close failure"}
        ]
        claim = make_claim(token=48, input_seq=4)
        original_close = harness.executor._close_interrupt_window
        close_attempts = 0

        async def _fail_first_close(*args, **kwargs):
            nonlocal close_attempts
            close_attempts += 1
            if close_attempts == 1:
                raise RuntimeError("interrupt close unavailable")
            return await original_close(*args, **kwargs)

        with patch.object(
            harness.executor,
            "_close_interrupt_window",
            side_effect=_fail_first_close,
        ):
            await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert close_attempts == 2
        assert harness.calls["park"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 48,
            }
        ]
        assert not harness.calls["complete"]
        assert not harness.calls["release"]

    @pytest.mark.asyncio
    async def test_run_stops_without_serve_crash_release_when_post_effect_park_fails(
        self, harness, monkeypatch
    ):
        claim = make_claim(token=48, input_seq=4)
        park = AsyncMock(side_effect=RuntimeError("database unavailable"))
        release_belt = AsyncMock()
        claims = 0

        async def _claim_once(*_args, **_kwargs):
            nonlocal claims
            claims += 1
            assert claims == 1
            return claim

        async def _serve_with_failed_park(served_claim):
            assert served_claim is claim
            await harness.executor._park_post_effect_claim(
                pa,
                served_claim,
                reason="test_exhaustion",
            )

        harness.executor._worker_enabled = False
        monkeypatch.setattr(te, "COMPLETE_RETRY_ATTEMPTS", 1)
        monkeypatch.setattr(te, "claim_unit", _claim_once)
        monkeypatch.setattr(te, "park_unit", park)
        monkeypatch.setattr(harness.executor, "_serve_claim", _serve_with_failed_park)
        monkeypatch.setattr(harness.executor, "_release", release_belt)

        run_task = asyncio.create_task(harness.executor.run())
        await asyncio.wait_for(run_task, timeout=2)

        park.assert_awaited_once_with(
            harness.db,
            unit_id=claim.unit_id,
            lease_token=48,
            reason="test_exhaustion",
        )
        release_belt.assert_not_awaited()
        assert harness.executor._stop.is_set()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("tool_effect", [False, True])
    async def test_run_generic_crash_releases_only_before_tool_effect(
        self, harness, monkeypatch, tool_effect
    ):
        claim = make_claim(token=49, input_seq=4)
        release_belt = AsyncMock()
        claims = 0

        async def _claim_once(*_args, **_kwargs):
            nonlocal claims
            claims += 1
            assert claims == 1
            return claim

        async def _unexpected_crash(served_claim):
            assert served_claim is claim
            harness.executor._lease.update(claim.unit_id, claim.lease_token)
            pa._session_identity._thread_id = str(claim.unit_id)
            pa._session = FakeSession()
            pa._session_input._queue = asyncio.Queue()
            if tool_effect:
                pa._turn_tool_execution_identity = (
                    str(claim.unit_id),
                    claim.lease_token,
                    1,
                )
            harness.executor.request_stop()
            raise RuntimeError("unexpected serve failure")

        harness.executor._worker_enabled = False
        monkeypatch.setattr(te, "claim_unit", _claim_once)
        monkeypatch.setattr(harness.executor, "_serve_claim", _unexpected_crash)
        monkeypatch.setattr(harness.executor, "_release", release_belt)

        await asyncio.wait_for(
            asyncio.create_task(harness.executor.run()),
            timeout=2,
        )

        if tool_effect:
            release_belt.assert_not_awaited()
            assert harness.calls["park"] == [
                {
                    "unit_id": claim.unit_id,
                    "lease_token": 49,
                }
            ]
            assert harness.calls["terminate"][-1]["reason"] == (
                "park_serve_crash_after_tool_effect"
            )
        else:
            release_belt.assert_awaited_once_with(claim, reason="serve_crash")
            assert not harness.calls["park"]

    def test_shutdown_abort_target_requires_thread_and_lease_owner(self, harness):
        unit = uuid4()
        harness.executor._lease.update(unit, 9)
        pa._session_identity._thread_id = str(unit)
        pa._interrupt_owner_lease_token = 9
        pa._interrupt_owner_turn_id = 3

        assert harness.executor._owned_abort_target(pa) == 3
        pa._interrupt_owner_lease_token = 10
        assert harness.executor._owned_abort_target(pa) is None
        pa._interrupt_owner_lease_token = 9
        pa._session_identity._thread_id = str(uuid4())
        assert harness.executor._owned_abort_target(pa) is None

    def test_stale_tool_effect_handoff_fails_closed_and_new_claim_resets(self, harness):
        first = make_claim(token=20)
        second = make_claim(token=21)
        harness.executor._activate_lease(second.unit_id, second.lease_token)

        with pytest.raises(RuntimeError, match="does not match"):
            harness.executor._record_claim_tool_effect(
                first,
                (str(first.unit_id), first.lease_token, 1),
            )

        assert harness.executor._lease.lost.is_set()
        assert harness.executor._tool_effect_identity is None

        harness.executor._activate_lease(first.unit_id, first.lease_token)
        assert not harness.executor._lease.lost.is_set()
        harness.executor._record_claim_tool_effect(
            first,
            (str(first.unit_id), first.lease_token, 1),
        )
        assert harness.executor._tool_effect_identity == (
            str(first.unit_id),
            first.lease_token,
            1,
        )

        harness.executor._activate_lease(second.unit_id, second.lease_token)
        assert harness.executor._tool_effect_identity is None

    @pytest.mark.asyncio
    async def test_cancelled_stalled_bundle_quiesces_then_exact_releases(self, harness):
        entered = asyncio.Event()

        async def _blocked_bundle(_unit_id, _token):
            entered.set()
            await asyncio.sleep(3600)

        claim = make_claim(token=41)
        pa._session = FakeSession(stateless_warm_reuse_safe=True)
        pa._session_identity._thread_id = "prior-warm-thread"
        pa._session_input._queue = asyncio.Queue()
        pa._loop_task = asyncio.create_task(asyncio.sleep(3600))
        harness._fake_loop_tasks.append(pa._loop_task)

        with patch.object(harness.executor, "_fetch_bundle", _blocked_bundle):
            serving = asyncio.create_task(harness.executor._serve_claim(claim))
            await asyncio.wait_for(entered.wait(), timeout=2)
            serving.cancel()
            with pytest.raises(asyncio.CancelledError):
                await serving

        assert harness.disposition_order[-2:] == ["terminate", "release"]
        assert harness.calls["terminate"][-1]["reason"] == ("shutdown_cancelled_claim")
        assert harness.calls["release"][-1]["lease_token"] == 41

    @pytest.mark.asyncio
    async def test_cancelled_stalled_turn_detaches_before_queue_release(self, harness):
        harness.loop_behavior = "hang"
        harness.stateless_warm_reuse_safe = False
        row_id = str(uuid4())
        claim = make_claim(token=42, input_seq=4)
        harness.db.pending_rows = [{"id": row_id, "seq": 4, "content": "blocked"}]

        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        deadline = asyncio.get_running_loop().time() + 2
        while not harness.calls["interrupt_open"]:
            assert asyncio.get_running_loop().time() < deadline
            await asyncio.sleep(0.01)
        serving.cancel()
        with pytest.raises(asyncio.CancelledError):
            await serving
        await _finish(harness)

        assert harness.calls["terminate"]
        assert harness.calls["terminate"][-1]["mark_thread"] is False
        assert harness.calls["release"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 42,
                "backoff_seconds": 0.0,
                "error": True,
            }
        ]
        assert not harness.calls["complete"]

    @pytest.mark.asyncio
    async def test_cancelled_claim_acks_exact_loss_when_end_won_release(self, harness):
        entered = asyncio.Event()

        async def _blocked_bundle(_unit_id, _token):
            entered.set()
            await asyncio.sleep(3600)

        claim = make_claim(token=43)
        ack = AsyncMock(return_value=True)
        with (
            patch.object(harness.executor, "_fetch_bundle", _blocked_bundle),
            patch.object(te, "release_unit", new=AsyncMock(return_value=None)),
            patch.object(harness.executor, "_ack_terminal_claim_loss", ack),
        ):
            serving = asyncio.create_task(harness.executor._serve_claim(claim))
            await asyncio.wait_for(entered.wait(), timeout=2)
            serving.cancel()
            with pytest.raises(asyncio.CancelledError):
                await serving

        ack.assert_awaited_once_with(claim)

    @pytest.mark.asyncio
    async def test_attach_failure_releases_and_clears(self, harness):
        harness.attach_error = RuntimeError("workspace exploded")
        unit = uuid4()
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 1, "content": "x"}]
        claim = make_claim(unit_id=unit, input_seq=1)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        # Step 2: the attach path releases through record_attach_failure
        # (counted, signed, backed off), never the plain error release.
        assert not harness.calls["release"]
        assert len(harness.calls["attach_failure"]) == 1
        failure = harness.calls["attach_failure"][0]
        assert (
            failure["unit_id"] == unit and failure["lease_token"] == claim.lease_token
        )
        assert failure["signature"].startswith("RuntimeError:workspace exploded")
        assert failure["error"] == "workspace exploded"
        assert failure["backoff_seconds"] == te.attach_failure_backoff_seconds(
            claim.attempts_since_completion
        )
        assert not harness.calls["journal"]  # re-queued: nothing to tell the user
        assert pa._session_identity.thread_id is None
        assert not harness.calls["complete"]

    @pytest.mark.asyncio
    async def test_attach_failure_park_journals_turn_parked(self, harness):
        harness.attach_error = RuntimeError(
            "subagent session-terminalize failed (HTTP 400)"
        )
        harness.attach_failure_state = "parked"
        unit = uuid4()
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 1, "content": "x"}]
        claim = make_claim(unit_id=unit, input_seq=1)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert len(harness.calls["attach_failure"]) == 1
        assert harness.calls["journal"] == [
            {
                "thread_id": str(unit),
                "kind": "turn.parked",
                "payload": {
                    "reason": "attach_failed",
                    "release_reason": "attach_failed",
                    "attempts": 1,
                    "retryable": True,
                    "parked_by": "test-pod",
                    "lease_token": 3,
                    "error": "subagent session-terminalize failed (HTTP 400)",
                },
            }
        ]
        # The park and its frame share the thread-locked release transaction.
        assert harness.db.transactions == 1
        assert pa._session_identity.thread_id is None

    @pytest.mark.asyncio
    async def test_bundle_refusal_release_carries_the_retry_budget(self, harness):
        # The 2026-08-30 / 09-02 incidents: bundle_409 re-queued forever. The
        # generic pre-effect release now asks the CAS to park at the budget.
        harness.bundle_error = ClaimBundleError(409, "Attach assembly refused")
        claim = make_claim(token=4)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert harness.calls["release"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 4,
                "backoff_seconds": 0.0,
                "error": True,
            }
        ]
        assert harness.release_budget == [
            {"park_reason": "retry_exhausted", "last_error": "bundle_409"}
        ]
        assert harness.db.transactions == 1
        assert not harness.calls["journal"]  # re-queued: nothing to tell yet

    @pytest.mark.asyncio
    async def test_bundle_model_refusal_parks_at_once_with_the_message(self, harness):
        # unavailable_model_handling.md §5: a refusal naming an unavailable
        # model parks on its first claim with the message the cockpit shows,
        # instead of spending five backed-off attempts on "kept failing".
        message = "The model `MiniMax-M3` (main model) is no longer available."
        harness.bundle_error = ClaimBundleError(
            409, "refused", model_unavailable_message=message
        )
        claim = make_claim(token=5)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert not harness.calls["release"]
        assert harness.calls["park"] == [{"unit_id": claim.unit_id, "lease_token": 5}]
        assert harness.park_reasons == ["model_unavailable"]
        assert harness.park_errors == [message]

    @pytest.mark.asyncio
    async def test_bundle_5xx_release_is_transient_with_exponential_backoff(
        self, harness
    ):
        # An orchestrator restarting mid-deploy answers 503: never budgeted,
        # re-queued after twice the last wait, from 5 s up to 60 s.
        harness.bundle_error = ClaimBundleError(503, "starting")
        claim = make_claim(token=4, last_wait_seconds=20.0)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert harness.calls["release"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 4,
                "backoff_seconds": 40.0,
                "error": True,
            }
        ]
        assert harness.release_budget == [{}]
        assert not harness.calls["journal"]


# ---------------------------------------------------------------------------
# 5. Heartbeat lease-lost → polite abort, NO release
# ---------------------------------------------------------------------------


class TestLeaseLost:
    @pytest.mark.asyncio
    async def test_loss_during_bundle_cannot_be_erased_by_handle_update(
        self, harness, monkeypatch
    ):
        monkeypatch.setattr(te, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
        harness.heartbeat_result = None
        prior_unit = uuid4()
        harness.executor._lease.update(prior_unit, 4)
        prior_lost_event = harness.executor._lease.lost
        entered = asyncio.Event()
        release = asyncio.Event()

        async def _blocked_bundle(_unit_id, _token):
            entered.set()
            await release.wait()
            return {
                "attach": harness.attach_for(str(_unit_id)),
                "watermarks": {},
            }

        claim = make_claim(unit_id=uuid4(), token=9, input_seq=2)
        with patch.object(
            harness.executor, "_fetch_bundle", side_effect=_blocked_bundle
        ):
            serve = asyncio.create_task(harness.executor._serve_claim(claim))
            await asyncio.wait_for(entered.wait(), timeout=2)
            deadline = asyncio.get_running_loop().time() + 2
            while not harness.calls["heartbeat"]:
                assert asyncio.get_running_loop().time() < deadline
                await asyncio.sleep(0.01)
            release.set()
            await asyncio.wait_for(serve, timeout=2)

        assert harness.executor._lease.unit_id == str(prior_unit)
        assert harness.executor._lease.lease_token == 4
        assert harness.executor._lease.lost is prior_lost_event
        assert not prior_lost_event.is_set()
        assert not harness.calls["attach"]
        assert not harness.calls["release"]
        assert not harness.calls["complete"]

    @pytest.mark.asyncio
    async def test_heartbeat_loss_aborts_without_release(self, harness, monkeypatch):
        monkeypatch.setattr(te, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
        harness.heartbeat_result = None  # renewal finds no leased row
        harness.loop_behavior = "hang"  # the turn never completes on its own
        unit = uuid4()
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 2, "content": "hi"}]
        claim = make_claim(unit_id=unit, token=9, input_seq=2)

        await asyncio.wait_for(harness.executor._serve_claim(claim), timeout=5.0)
        await _finish(harness)

        # Polite abort: interrupt signalled, session discarded, and neither
        # complete_unit nor release_unit was called — the lease is gone.
        assert not harness.calls["release"]
        assert not harness.calls["complete"]
        assert pa._session_input.interrupt_mode in ("hard", "graceful")
        assert harness.calls["terminate"]
        assert harness.calls["terminate"][-1]["mark_thread"] is False
        assert harness.calls["terminate"][-1]["preserve_shell"] is True
        # Affinity dropped: the discarded session must not be preferred.
        assert harness.executor._prefer_unit_id is None
        assert harness.executor._attached_fingerprint is None

    @pytest.mark.asyncio
    async def test_heartbeat_loss_abort_is_tagged_lease_lost(
        self, harness, monkeypatch
    ):
        """The abort is the platform's, never a person's Stop, so a running
        delegation batch leaves it pending (parallel_subagents.md §8); its
        children stop at their own lost-authority check."""

        monkeypatch.setattr(te, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
        harness.heartbeat_result = None
        harness.loop_behavior = "hang"
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 2, "content": "hi"}]
        claim = make_claim(unit_id=uuid4(), token=11, input_seq=2)

        await asyncio.wait_for(harness.executor._serve_claim(claim), timeout=5.0)
        await _finish(harness)

        assert pa._session_input.interrupt_mode in ("hard", "graceful")
        assert pa._session_input.interrupt_cause == "lease_lost"
        assert not harness.calls["release"] and not harness.calls["complete"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("tool_inflight", "expected_mode", "hard_event_set"),
        [
            (True, "graceful", False),
            (False, "hard", True),
        ],
    )
    async def test_heartbeat_loss_scopes_abort_to_exact_active_turn(
        self,
        harness,
        monkeypatch,
        tool_inflight,
        expected_mode,
        hard_event_set,
    ):
        """Lease loss reaches the real turn checkpoint with scoped semantics.

        The graceful case models a tool completing and polling the interrupt;
        the hard case models the pre-provider/blocked-await edge and proves the
        hard wake is armed as well as the cooperative checkpoint.
        """

        monkeypatch.setattr(te, "HEARTBEAT_INTERVAL_SECONDS", 0.01)
        harness.heartbeat_result = None
        harness.loop_behavior = "interrupt_checkpoint"
        pa._tool_inflight = tool_inflight
        unit = uuid4()
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 2, "content": "hi"}]
        claim = make_claim(unit_id=unit, token=10, input_seq=2)

        await asyncio.wait_for(harness.executor._serve_claim(claim), timeout=5.0)
        await _finish(harness)

        assert harness.interrupt_observations == [
            {
                "turn_id": 1,
                "mode": expected_mode,
                "target_turn_id": 1,
                "hard_event_set": hard_event_set,
                "consumed_mode": expected_mode,
            }
        ]
        assert not harness.calls["release"]
        assert not harness.calls["complete"]
        assert harness.calls["terminate"][-1]["mark_thread"] is False

    def test_abort_refuses_missing_or_stale_turn_identity(self, harness):
        pa._session = FakeSession()
        pa._session.turn_count = 3
        pa._turn_event_open = True

        assert harness.executor._abort_turn_politely(pa, target_turn_id=None) is False
        assert harness.executor._abort_turn_politely(pa, target_turn_id=2) is False
        assert pa._session_input.interrupt_mode is None
        assert pa._session_input.interrupt_target_turn_id is None
        assert not pa._session_input.hard_interrupt_event.is_set()


# ---------------------------------------------------------------------------
# 6. strip_restored_pending_humans
# ---------------------------------------------------------------------------


class TestStripRestoredPending:
    def _msgs(self):
        from langchain_core.messages import AIMessage, HumanMessage

        return [
            HumanMessage(content="q1", id="a"),
            AIMessage(content="a1", id="b"),
            HumanMessage(content="pending-1", id="fresh-uuid-1"),
            HumanMessage(content="pending-2", id="fresh-uuid-2"),
        ]

    def test_removes_trailing_pending_by_content(self):
        msgs = self._msgs()
        pending = [
            {"id": "row-1", "seq": 10, "content": "pending-1"},
            {"id": "row-2", "seq": 11, "content": "pending-2"},
        ]
        removed = te.strip_restored_pending_humans(msgs, pending)
        assert removed == 2
        assert [m.content for m in msgs] == ["q1", "a1"]

    def test_removes_by_id_when_restore_preserves_ids(self):
        from langchain_core.messages import HumanMessage

        msgs = [HumanMessage(content="anything", id="row-9")]
        pending = [{"id": "row-9", "seq": 4, "content": "different text"}]
        removed = te.strip_restored_pending_humans(msgs, pending)
        assert removed == 1
        assert msgs == []

    def test_removes_a_pending_copy_by_id_wherever_it_sits(self):
        from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

        # A row restored behind the pending input (one without a turn number)
        # must not hide it from the strip.
        msgs = [
            HumanMessage(content="q1", id="a"),
            AIMessage(
                content="",
                id="b",
                tool_calls=[{"id": "c1", "name": "t", "args": {}}],
            ),
            ToolMessage(content="r1", tool_call_id="c1", id="c"),
            HumanMessage(content="typed", id="row-1"),
            HumanMessage(content="[notice]", id="event-row"),
        ]
        pending = [{"id": "row-1", "seq": 10, "content": "typed"}]
        removed = te.strip_restored_pending_humans(msgs, pending)
        assert removed == 1
        assert [m.id for m in msgs] == ["a", "b", "c", "event-row"]

    def test_an_id_match_on_a_non_human_message_is_kept(self):
        from langchain_core.messages import AIMessage

        msgs = [AIMessage(content="answer", id="row-1")]
        pending = [{"id": "row-1", "seq": 10, "content": "answer"}]
        assert te.strip_restored_pending_humans(msgs, pending) == 0
        assert len(msgs) == 1

    def test_non_trailing_human_untouched(self):
        from langchain_core.messages import AIMessage, HumanMessage

        msgs = [
            HumanMessage(content="pending-1", id="x"),
            AIMessage(content="answer", id="y"),
        ]
        pending = [{"id": "row-1", "seq": 10, "content": "pending-1"}]
        removed = te.strip_restored_pending_humans(msgs, pending)
        assert removed == 0
        assert len(msgs) == 2

    def test_pending_event_excluded_from_restore_does_not_block_human_strip(self):
        from langchain_core.messages import HumanMessage

        # Unadmitted ledger rows are excluded from passive restore. The event
        # still appears in the executor's merged pending query after the human;
        # it must not become an unmatched tail sentinel that leaves the human
        # duplicated in memory when the executor injects it.
        msgs = [HumanMessage(content="pending-1", id="p1")]
        pending = [
            {"id": "row-1", "seq": 10, "content": "pending-1", "role": "human"},
            {
                "id": "event-row",
                "seq": 11,
                "content": "[wake] job finished",
                "role": "event",
                "delivery_id": "delivery",
            },
        ]
        removed = te.strip_restored_pending_humans(msgs, pending)
        assert removed == 1
        assert msgs == []

    def test_a_restored_stale_admission_is_stripped_before_it_is_served(self):
        from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

        # An older lease's admission that never settled is restored (restore
        # loads admitted rows) and served again: strip its copy by id, keep a
        # queued event (never restored) out of the tail matcher.
        msgs = [
            HumanMessage(content="compare four countries", id="h"),
            AIMessage(
                content="", id="ai", tool_calls=[{"id": "c1", "name": "t", "args": {}}]
            ),
            ToolMessage(content="report", tool_call_id="c1", id="r"),
            HumanMessage(content="[recovered] continue", id="continuation"),
        ]
        pending = [
            {
                "id": "continuation",
                "seq": 9,
                "content": "[recovered] continue",
                "role": "event",
                "delivery_id": "d-1",
                "delivery_state": "admitted",
            },
            {
                "id": "wake",
                "seq": 10,
                "content": "[wake]",
                "role": "event",
                "delivery_id": "d-2",
                "delivery_state": "queued",
            },
        ]
        assert te.strip_restored_pending_humans(msgs, pending) == 1
        assert [m.id for m in msgs] == ["h", "ai", "r"]

    def test_empty_inputs_are_noops(self):
        assert te.strip_restored_pending_humans([], [{"id": "a"}]) == 0
        from langchain_core.messages import HumanMessage

        msgs = [HumanMessage(content="x", id="a")]
        assert te.strip_restored_pending_humans(msgs, []) == 0
        assert len(msgs) == 1


# ---------------------------------------------------------------------------
# 7. Scrub-on-claim acceptance (§5.6 — deliverable D)
# ---------------------------------------------------------------------------


class TestScrubOnClaim:
    def test_tenant_a_then_no_env_keys_leaves_no_residue(self, monkeypatch):
        from shared.runtime.services import embedding_service as emb

        # Tenant A attach: env keys land, singleton would be rebuilt lazily.
        session_attach.apply_session_embedding_env(
            {
                "EMBEDDING_PROVIDER": "openai",
                "EMBEDDING_MODEL": "tenant-a-model",
                "EMBEDDING_BASE_URL": "https://a.example",
                "EMBEDDING_API_KEY": "sk-tenant-a",
                "RERANK_MODEL": "tenant-a-rerank",
                "RERANK_BASE_URL": "https://a-rerank.example",
                "RERANK_API_KEY": "sk-tenant-a-rerank",
                "KB_EMBEDDING_MODEL": "kb-a",
                "KB_EMBEDDING_API_KEY": "sk-kb-a",
            }
        )
        assert os.environ.get("EMBEDDING_API_KEY") == "sk-tenant-a"
        assert os.environ.get("RERANK_API_KEY") == "sk-tenant-a-rerank"
        assert os.environ.get("KB_EMBEDDING_MODEL") == "kb-a"
        emb._embedding_service = object()  # simulate a built singleton

        # Tenant B attach with env_keys ABSENT: no A values anywhere,
        # singleton None.
        session_attach.apply_session_embedding_env(None)
        for key in session_attach.MEMORY_EMBEDDING_ENV_KEYS:
            assert key not in os.environ, key
        for key in emb.KB_EMBEDDING_ENV_KEYS:
            assert key not in os.environ, key
        assert emb._embedding_service is None
        assert emb._kb_embedding_service is None

        # Cleanup safety: nothing to restore — the helper popped everything.

    def test_partial_override_replaces_not_merges(self, monkeypatch):
        from shared.runtime.services import embedding_service as emb

        session_attach.apply_session_embedding_env(
            {"EMBEDDING_MODEL": "a-model", "EMBEDDING_API_KEY": "sk-a"}
        )
        # Tenant B supplies only a model: A's key must NOT survive.
        session_attach.apply_session_embedding_env({"EMBEDDING_MODEL": "b-model"})
        assert os.environ.get("EMBEDDING_MODEL") == "b-model"
        assert "EMBEDDING_API_KEY" not in os.environ
        assert emb._embedding_service is None
        session_attach.apply_session_embedding_env(None)  # cleanup

    def test_whisper_transport_is_replaced_per_attach(self):
        session_attach.apply_session_whisper_env(
            {
                "WHISPER_MODEL": "a-whisper",
                "WHISPER_BASE_URL": "https://a.example/v1",
                "WHISPER_API_KEY": "sk-a",
                "WHISPER_LANGUAGE": "de",
                "SOME_SDK_VARIABLE": "never exported",
            }
        )
        assert os.environ.get("WHISPER_API_KEY") == "sk-a"
        assert os.environ.get("WHISPER_LANGUAGE") == "de"
        assert "SOME_SDK_VARIABLE" not in os.environ

        # Tenant B delivers only a model: none of A's transport survives.
        session_attach.apply_session_whisper_env({"WHISPER_MODEL": "b-whisper"})
        assert os.environ.get("WHISPER_MODEL") == "b-whisper"
        for key in ("WHISPER_BASE_URL", "WHISPER_API_KEY", "WHISPER_LANGUAGE"):
            assert key not in os.environ, key

        session_attach.apply_session_whisper_env(None)
        assert "WHISPER_MODEL" not in os.environ

    def test_vision_transport_is_replaced_per_attach(self):
        from agent.services.vision_helper import get_vision_helper

        session_attach.apply_session_vision_env(
            {
                "VISION_MODEL": "a-vision",
                "VISION_SERVED_MODEL": "upstream/a-vision",
                "VISION_BASE_URL": "https://a.example/v1",
                "VISION_API_KEY": "sk-a",
                "WHISPER_MODEL": "another helper's",
            }
        )
        assert "WHISPER_MODEL" not in os.environ
        helper = get_vision_helper()
        assert helper.model == "upstream/a-vision"
        assert (helper.api_base, helper.api_key) == ("https://a.example/v1", "sk-a")

        # Tenant B delivers only a model: none of A's transport survives.
        session_attach.apply_session_vision_env({"VISION_MODEL": "b-vision"})
        assert get_vision_helper().model == "b-vision"
        for key in ("VISION_SERVED_MODEL", "VISION_BASE_URL", "VISION_API_KEY"):
            assert key not in os.environ, key

        session_attach.apply_session_vision_env(None)
        assert get_vision_helper().model == ""

    def test_executor_scrub_clears_dual_inboxes(self, harness):
        import agent.api.dual_app as dual_app

        dual_app._guidance_inbox["job-1"] = [{"id": "g1"}]
        dual_app._reply_inbox["job-1"] = [{"id": "r1"}]
        harness.executor._scrub_process_residue()
        assert dual_app._guidance_inbox == {}
        assert dual_app._reply_inbox == {}


# ---------------------------------------------------------------------------
# 8. Affinity
# ---------------------------------------------------------------------------


class TestAffinity:
    @pytest.mark.parametrize(
        ("supports_shell", "expected"),
        ((False, True), (True, False)),
    )
    def test_persistent_session_reuse_capability_follows_backend(
        self, supports_shell, expected
    ):
        from agent.api.persistent_session import PersistentSession

        session = object.__new__(PersistentSession)
        session.workspace_manager = SimpleNamespace(
            backend=SimpleNamespace(supports_shell=supports_shell)
        )

        assert session.stateless_warm_reuse_safe is expected

    def test_fingerprint_ignores_only_inbox_owned_interactive_scalars(self):
        base = {
            "thread_id": "t1",
            "resolved_config": {
                "resolved_at": "first",
                "agent": {
                    "interactive": {
                        "permission_mode": "read_only",
                        "narration_mode": "auto",
                        "idle_timeout_minutes": 30,
                    },
                    "llm": {"model": "m"},
                },
            },
        }
        changed_controls = {
            "thread_id": "t1",
            "resolved_config": {
                "resolved_at": "second",
                "agent": {
                    "interactive": {
                        "permission_mode": "autonomous",
                        "narration_mode": "verbose",
                        "idle_timeout_minutes": 30,
                    },
                    "llm": {"model": "m"},
                },
            },
        }
        changed_runtime_config = {
            **changed_controls,
            "resolved_config": {
                **changed_controls["resolved_config"],
                "agent": {
                    **changed_controls["resolved_config"]["agent"],
                    "interactive": {
                        **changed_controls["resolved_config"]["agent"]["interactive"],
                        "idle_timeout_minutes": 60,
                    },
                },
            },
        }

        assert te.attach_fingerprint(base) == te.attach_fingerprint(changed_controls)
        assert te.attach_fingerprint(base) != te.attach_fingerprint(
            changed_runtime_config
        )

    def test_fingerprint_ignores_fallback_control_scalars(self):
        first = {
            "thread_id": "t1",
            "config_override": {
                "interactive": {
                    "permission_mode": "read_only",
                    "narration_mode": "auto",
                }
            },
        }
        second = {
            "thread_id": "t1",
            "config_override": {
                "interactive": {
                    "permission_mode": "auto_accept",
                    "narration_mode": "silent",
                }
            },
        }
        assert te.attach_fingerprint(first) == te.attach_fingerprint(second)

    def test_fingerprint_changes_with_conversation_revision_and_event_epoch(self):
        base = {
            "thread_id": "t1",
            "conversation_revision": 0,
            "events_epoch": 7,
            "resolved_config": {"agent": {"llm": {"model": "m"}}},
        }
        rewound = {**base, "conversation_revision": 1, "events_epoch": 8}
        epoch_only = {**base, "events_epoch": 8}

        assert te.attach_fingerprint(base) != te.attach_fingerprint(rewound)
        assert te.attach_fingerprint(base) != te.attach_fingerprint(epoch_only)

    def test_fingerprint_ignores_rotating_runtime_actor_credentials_only(self):
        first = {
            "thread_id": "t1",
            "runtime_actor": {
                "caller_kind": "human",
                "user_id": "u1",
                "project_id": "p1",
                "project_role": "member",
                "thread_id": "t1",
                "officer_incarnation": None,
                "access_credential": "access-a",
                "refresh_credential": "refresh-a",
                "access_expires_at": "2026-09-02T18:00:00Z",
                "refresh_expires_at": "2026-09-03T18:00:00Z",
            },
        }
        rotated = {
            "thread_id": "t1",
            "runtime_actor": {
                **first["runtime_actor"],
                "access_credential": "access-b",
                "refresh_credential": "refresh-b",
                "access_expires_at": "2026-09-02T18:05:00Z",
                "refresh_expires_at": "2026-09-03T18:05:00Z",
            },
        }
        changed_identity = {
            "thread_id": "t1",
            "runtime_actor": {
                **rotated["runtime_actor"],
                "project_role": "admin",
            },
        }

        assert te.attach_fingerprint(first) == te.attach_fingerprint(rotated)
        assert te.attach_fingerprint(first) != te.attach_fingerprint(changed_identity)

    @pytest.mark.asyncio
    async def test_lite_same_thread_same_fingerprint_skips_reattach(self, harness):
        unit = uuid4()
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 1, "content": "one"}]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=1, input_seq=1)
        )
        assert len(harness.calls["attach"]) == 1

        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 2, "content": "two"}]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=2, input_seq=2)
        )
        await _finish(harness)

        # Reused: no second attach, no detach in between.
        assert len(harness.calls["attach"]) == 1
        assert not harness.calls["terminate"]
        # The lease handle was repointed at the NEW claim's token.
        assert harness.executor._lease.lease_token == 2
        assert len(harness.calls["complete"]) == 2
        assert harness.calls["shell_owner_token"] == [1, 2]
        assert harness.sessions[0].shell_owner_tokens == [1, 2]
        assert [call["turn_id"] for call in harness.calls["interrupt_open"]] == [
            1,
            2,
        ]

    @pytest.mark.asyncio
    async def test_warm_attach_consumes_event_once_under_new_lease(self, harness):
        unit = uuid4()
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 1, "content": "human", "turn_number": 1}
        ]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=1, input_seq=1)
        )

        row_id = str(uuid4())
        delivery_id = str(uuid4())
        harness.db.pending_rows = [
            {
                "id": row_id,
                "seq": 2,
                "content": "event",
                "turn_number": 2,
                "role": "event",
                "delivery_id": delivery_id,
            }
        ]
        claim_delivery = AsyncMock(
            return_value={
                "message_id": row_id,
                "seq": 2,
                "claim_generation": 4,
            }
        )
        harness.db.claim_stateless_input_delivery = claim_delivery
        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=2, input_seq=2, consumed_seq=1)
        )
        await _finish(harness)

        assert len(harness.calls["attach"]) == 1
        assert [item.get("role", "human") for item in harness.consumed] == [
            "human",
            "event",
        ]
        claim_delivery.assert_awaited_once()
        assert harness.calls["complete"][-1]["consumed_seq"] == 2

    @pytest.mark.asyncio
    async def test_warm_reuse_refuses_divergent_durable_turn_identity(self, harness):
        unit = uuid4()
        harness.db.pending_rows = [
            {
                "id": str(uuid4()),
                "seq": 1,
                "content": "one",
                "turn_number": 1,
            }
        ]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=1, input_seq=1)
        )
        assert pa._session is not None
        pa._session.turn_count = 7
        harness.db.pending_rows = [
            {
                "id": str(uuid4()),
                "seq": 2,
                "content": "must-not-run",
                "turn_number": 2,
            }
        ]

        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=2, input_seq=2, consumed_seq=1)
        )
        await _finish(harness)

        assert len(harness.consumed) == 1
        assert len(harness.calls["interrupt_open"]) == 1
        assert harness.calls["release"][-1]["lease_token"] == 2

    @pytest.mark.asyncio
    async def test_shell_backend_reattaches_before_next_lease_token(self, harness):
        unit = uuid4()
        harness.stateless_warm_reuse_safe = False
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 1, "content": "one"}]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=1, input_seq=1)
        )
        first_session = harness.sessions[0]
        # Physical ownership is retired while claim 1 is still exclusive,
        # before the queue completion transition.
        assert pa._session is None

        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 2, "content": "two"}]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=2, input_seq=2)
        )
        await _finish(harness)

        assert len(harness.calls["attach"]) == 2
        assert harness.calls["terminate"] == [
            {
                "reason": "turn_complete",
                "mark_thread": False,
                "preserve_shell": True,
                "preserve_workspace_daemons": True,
            },
            {
                "reason": "turn_complete",
                "mark_thread": False,
                "preserve_shell": True,
                "preserve_workspace_daemons": True,
            },
        ]
        assert first_session is harness.sessions[0]
        assert pa._session is None
        assert first_session is not harness.sessions[1]
        assert harness.sessions[0].shell_owner_tokens == [1]
        assert harness.sessions[1].shell_owner_tokens == [2]

    @pytest.mark.asyncio
    async def test_control_scalar_bundle_change_reuses_warm_session(self, harness):
        unit = uuid4()
        base = harness.attach_for(str(unit))
        first = {
            **base,
            "resolved_config": {
                **base["resolved_config"],
                "agent": {
                    **base["resolved_config"]["agent"],
                    "interactive": {
                        "permission_mode": "read_only",
                        "narration_mode": "auto",
                    },
                },
            },
        }
        harness.set_attach(str(unit), first)
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 1, "content": "one"}]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=1, input_seq=1)
        )

        second = {
            **first,
            "resolved_config": {
                **first["resolved_config"],
                "agent": {
                    **first["resolved_config"]["agent"],
                    "interactive": {
                        "permission_mode": "autonomous",
                        "narration_mode": "verbose",
                    },
                },
            },
        }
        harness.set_attach(str(unit), second)
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 2, "content": "two"}]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=2, input_seq=2)
        )
        await _finish(harness)

        assert len(harness.calls["attach"]) == 1
        assert not harness.calls["terminate"]

    @pytest.mark.asyncio
    async def test_different_thread_detaches_then_attaches(self, harness):
        unit_a, unit_b = uuid4(), uuid4()
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 1, "content": "a"}]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit_a, token=1, input_seq=1)
        )
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 1, "content": "b"}]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit_b, token=1, input_seq=1)
        )
        await _finish(harness)

        assert len(harness.calls["attach"]) == 2
        assert harness.calls["attach"][1]["thread_id"] == str(unit_b)
        # Old session detached first, thread never marked.
        assert len(harness.calls["terminate"]) == 1
        assert harness.calls["terminate"][0]["mark_thread"] is False
        assert harness.calls["terminate"][0]["preserve_shell"] is True

    @pytest.mark.asyncio
    async def test_same_thread_changed_config_reattaches(self, harness):
        unit = uuid4()
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 1, "content": "a"}]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=1, input_seq=1)
        )
        harness.set_attach(
            str(unit),
            {
                "thread_id": str(unit),
                "config_override": {"llm": {"model": "different"}},
                "resolved_config": None,
                "project_ids": [],
                "datasources": None,
                "config_name": "session_base",
            },
        )
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 2, "content": "b"}]
        await harness.executor._serve_claim(
            make_claim(unit_id=unit, token=2, input_seq=2)
        )
        await _finish(harness)

        assert len(harness.calls["attach"]) == 2
        assert len(harness.calls["terminate"]) == 1


# ---------------------------------------------------------------------------
# 9. Fenced persistence (postgres_db + lease context)
# ---------------------------------------------------------------------------


class _FenceConn:
    """Fake asyncpg connection: fence query returns None (rejected)."""

    def __init__(self, fence_row=None):
        self.fence_row = fence_row
        self.sql_log: List[str] = []

    def transaction(self):
        @contextlib.asynccontextmanager
        async def _tx():
            yield

        return _tx()

    async def fetchrow(self, sql, *args):
        self.sql_log.append(sql)
        if "FROM run_queue" in sql:
            return self.fence_row
        return {"id": args[0] if args else "x", "seq": 42}

    async def fetchval(self, sql, *args):
        self.sql_log.append(sql)
        return args[0] if args else 1

    async def execute(self, sql, *args):
        self.sql_log.append(sql)
        return "UPDATE 1"

    async def executemany(self, sql, args):
        self.sql_log.append(sql)


def _db_with_conn(conn):
    from agent.database.postgres_db import PostgresDB

    db = PostgresDB(connection_string="postgresql://t:t@localhost:1/t")

    @contextlib.asynccontextmanager
    async def _acquire():
        yield conn

    db.acquire = _acquire  # type: ignore[method-assign]
    return db


class TestFencedPersistence:
    @pytest.mark.asyncio
    async def test_provider_delivery_callback_uses_exact_stateless_owner(
        self, monkeypatch
    ):
        transition = AsyncMock(return_value=True)
        db = SimpleNamespace(transition_stateless_input_delivery=transition)
        thread_id = str(uuid4())
        monkeypatch.setattr(pa, "_session", SimpleNamespace(postgres_conn=db))
        monkeypatch.setattr(pa._session_identity, "_thread_id", thread_id)
        handle = LeaseHandle()
        handle.update(
            thread_id,
            17,
            executor_id="executor-a",
            pod_uid="pod-a",
        )
        token = current_lease.set(handle)
        try:
            assert await pa._session_input.transition_claimed(
                "0d8a40c3-8f0f-4f2b-acab-8a07660ecf5d",
                3,
                "admitted",
                turn_number=8,
            )
        finally:
            current_lease.reset(token)

        transition.assert_awaited_once_with(
            thread_id=thread_id,
            delivery_id="0d8a40c3-8f0f-4f2b-acab-8a07660ecf5d",
            lease_token=17,
            executor_id="executor-a",
            pod_uid="pod-a",
            claim_generation=3,
            transition="admitted",
            turn_number=8,
            reason=None,
        )

    @pytest.mark.asyncio
    async def test_fence_rejection_raises_and_marks_lost(self):
        conn = _FenceConn(fence_row=None)
        db = _db_with_conn(conn)
        handle = LeaseHandle()
        thread_id = str(uuid4())
        handle.update(thread_id, 5)
        token = current_lease.set(handle)
        try:
            with pytest.raises(LeaseLostError):
                await db.save_thread_message(
                    thread_id=thread_id, role="human", content="x"
                )
            assert handle.lost.is_set()
            # The fence ran and nothing else did inside the transaction.
            assert any("FROM run_queue" in s for s in conn.sql_log)
            assert not any("INSERT INTO thread_messages" in s for s in conn.sql_log)
        finally:
            current_lease.reset(token)

    @pytest.mark.asyncio
    async def test_fence_pass_writes_row(self):
        conn = _FenceConn(fence_row={"?column?": 1})
        db = _db_with_conn(conn)
        handle = LeaseHandle()
        thread_id = str(uuid4())
        handle.update(thread_id, 5)
        token = current_lease.set(handle)
        try:
            result = await db.save_thread_message(
                thread_id=thread_id, role="human", content="x"
            )
            assert result["seq"] == 42
            assert any("FROM run_queue" in s for s in conn.sql_log)
            assert any("INSERT INTO thread_messages" in s for s in conn.sql_log)
        finally:
            current_lease.reset(token)

    @pytest.mark.asyncio
    async def test_no_lease_context_keeps_pinned_behavior(self):
        conn = _FenceConn(fence_row=None)  # would reject IF consulted
        db = _db_with_conn(conn)
        assert get_current_lease() is None
        result = await db.save_thread_message(
            thread_id=str(uuid4()), role="human", content="x"
        )
        assert result["seq"] == 42
        assert not any("FROM run_queue" in s for s in conn.sql_log)

    @pytest.mark.asyncio
    async def test_batch_reconcile_fenced(self):
        conn = _FenceConn(fence_row=None)
        db = _db_with_conn(conn)
        handle = LeaseHandle()
        handle.update(str(uuid4()), 8)
        token = current_lease.set(handle)
        try:
            with pytest.raises(LeaseLostError):
                await db.save_thread_messages(
                    str(uuid4()),
                    [{"id": None, "role": "ai", "content": "x", "turn_number": 1}],
                )
        finally:
            current_lease.reset(token)


# ---------------------------------------------------------------------------
# 10. Journal writer lease fence (persistent_app._OrderedPersistentEventWriter)
# ---------------------------------------------------------------------------


class TestWriterLeaseFence:
    def _writer(self, lease):
        recorded = []

        class _Txn:
            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return None

        class _Conn:
            def transaction(self):
                return _Txn()

            async def fetchval(self, sql, *args):
                recorded.append((sql, args))
                return 1

        class _Acquire:
            async def __aenter__(self):
                return _Conn()

            async def __aexit__(self, exc_type, exc, tb):
                return None

        pool = SimpleNamespace(acquire=lambda: _Acquire())
        writer = pa._OrderedPersistentEventWriter(
            postgres_conn=pool,
            thread_id=lease.unit_id if lease is not None else "thread-1",
            epoch=0,
            on_terminal_failure=lambda events, reason: None,
            lease=lease,
        )
        return writer, recorded

    @pytest.mark.asyncio
    async def test_lease_flush_carries_fence_params_read_at_flush_time(self):
        handle = LeaseHandle()
        unit = str(uuid4())
        handle.update(unit, 3)
        writer, recorded = self._writer(handle)
        event = pa._QueuedPersistentEvent(epoch=0, seq=1, kind="token", payload={})

        await writer._write_batch([event])
        assert "FROM threads" in recorded[0][0]
        assert "FROM run_queue" in recorded[1][0]
        sql, args = recorded[2]
        assert "run_queue" in sql and "FOR SHARE" in sql
        assert args[3] == unit and args[4] == 3

        # Affinity re-claim: same writer, handle repointed → new token flows.
        handle.update(unit, 4)
        await writer._write_batch([event])
        assert recorded[5][1][4] == 4

    @pytest.mark.asyncio
    async def test_pinned_writer_keeps_four_arg_shape(self):
        writer, recorded = self._writer(None)
        event = pa._QueuedPersistentEvent(epoch=0, seq=1, kind="token", payload={})
        await writer._write_batch([event])
        sql, args = recorded[0]
        assert "run_queue" not in sql
        assert len(args) == 3  # thread_id, rows_json, epoch


# ---------------------------------------------------------------------------
# Commit-then-effects (stateless_turn_resilience.md step 4a)
# ---------------------------------------------------------------------------


class TestCommitThenEffects:
    def test_answered_by_transcript_is_bound_to_the_inputs_own_turn(self):
        # Only the oldest pending input's own turn answers it: the turn
        # execution identity its settled reconcile mints (a final message
        # that carried a tool call included; the stateless turn.completed
        # frame follows that commit), or a final answer row of that exact
        # turn. Behaviour on real PostgreSQL:
        # tests/test_stateless_queued_input_real_postgres.py.
        sql = te._ANSWERED_BY_TRANSCRIPT_SQL
        assert "oldest.turn_execution_id IS NOT NULL" in sql
        assert "answer.turn_number = oldest.turn_number" in sql
        assert "later_input" not in sql

    @pytest.mark.asyncio
    async def test_hand_off_precedes_complete_and_the_push_is_not_awaited(
        self, harness, monkeypatch
    ):
        harness.loop_behavior = "complete"
        harness.stateless_warm_reuse_safe = True
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 4, "content": "hi"}]
        claim = make_claim(token=91, input_seq=4)
        push_task = asyncio.create_task(asyncio.sleep(3600))
        staged = asyncio.Event()
        staged.set()
        pa._pending_cloud_push_task = push_task
        pa._pending_cloud_push_staged = staged
        order: List[str] = []

        async def fake_hand_off(db, *, thread_id, lease_token, pod_name, pod_uid):
            # The consumed watermark is already checkpointed when the push is
            # handed its own fence — the answer is durable before any
            # off-slot writer exists.
            assert harness.calls["interrupt_close"][-1]["completed_input_seq"] == 4
            assert thread_id == str(claim.unit_id) and lease_token == 91
            order.append("handoff")
            # what persistent_app does: the task leaves the pending slot
            pa._pending_cloud_push_task = None
            pa._pending_cloud_push_staged = None
            return True

        original_complete = te.complete_unit

        async def ordered_complete(db, **kwargs):
            order.append("complete")
            return await original_complete(db, **kwargs)

        monkeypatch.setattr(pa, "_hand_off_cloud_push", fake_hand_off, raising=False)
        monkeypatch.setattr(te, "complete_unit", ordered_complete)
        try:
            await asyncio.wait_for(harness.executor._serve_claim(claim), timeout=2)
            assert order == ["handoff", "complete"]
            # the slot is released while the transmit is still running
            assert not push_task.done()
            assert harness.calls["complete"][-1]["consumed_seq"] == 4
            assert not harness.calls["park"] and not harness.calls["release"]
        finally:
            push_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await push_task
        await _finish(harness)

    @pytest.mark.asyncio
    async def test_failed_hand_off_falls_back_to_waiting_the_push_out(
        self, harness, monkeypatch
    ):
        harness.loop_behavior = "complete"
        harness.stateless_warm_reuse_safe = True
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 4, "content": "hi"}]
        claim = make_claim(token=92, input_seq=4)
        push_done = asyncio.Event()

        async def _push():
            await push_done.wait()

        push_task = asyncio.create_task(_push())
        staged = asyncio.Event()
        staged.set()
        pa._pending_cloud_push_task = push_task
        pa._pending_cloud_push_staged = staged

        async def broken_hand_off(db, **kwargs):
            raise RuntimeError("database unavailable")

        monkeypatch.setattr(pa, "_hand_off_cloud_push", broken_hand_off, raising=False)
        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        await asyncio.sleep(0.1)
        # completion must NOT have happened: the push is still under the lease
        assert not harness.calls["complete"]
        assert not serving.done()
        push_done.set()
        await asyncio.wait_for(serving, timeout=2)
        assert harness.calls["complete"][-1]["consumed_seq"] == 4
        await _finish(harness)

    @pytest.mark.asyncio
    async def test_cancel_after_settle_completes_instead_of_parking(
        self, harness, monkeypatch
    ):
        harness.loop_behavior = "settled_effect"
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "settled, then killed"}
        ]
        claim = make_claim(token=93, input_seq=4)
        entered = asyncio.Event()
        calls = 0

        async def complete_blocks_once(db, *, unit_id, lease_token, consumed_seq):
            nonlocal calls
            calls += 1
            if calls == 1:
                entered.set()
                await asyncio.sleep(3600)  # cancelled by shutdown
            harness.calls["complete"].append(
                {
                    "unit_id": unit_id,
                    "lease_token": lease_token,
                    "consumed_seq": consumed_seq,
                }
            )
            return "done"

        monkeypatch.setattr(te, "complete_unit", complete_blocks_once)
        harness.executor._abort_grace_seconds = 0.05
        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        harness.executor._task = serving
        await asyncio.wait_for(entered.wait(), timeout=2)
        assert harness.has_tool_effect(claim)
        await asyncio.wait_for(harness.executor.stop(timeout=0), timeout=5)
        await _finish(harness)
        # Branch (1): settled → the idempotent completion CAS, never a park.
        assert harness.calls["complete"] == [
            {"unit_id": claim.unit_id, "lease_token": 93, "consumed_seq": None}
        ]
        assert not harness.calls["park"]
        assert not harness.calls["release"]
        assert not harness.has_tool_effect(claim)

    @pytest.mark.asyncio
    async def test_normal_turn_end_parks_instead_of_completing_when_debt_remains(
        self, harness, monkeypatch
    ):
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "left a call unanswered"}
        ]
        claim = make_claim(token=97, input_seq=4)
        guard = AsyncMock(return_value=True)
        complete = AsyncMock(wraps=harness.executor._complete_with_retry)
        monkeypatch.setattr(harness.executor, "_park_if_turn_left_tool_debt", guard)
        monkeypatch.setattr(harness.executor, "_complete_with_retry", complete)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        guard.assert_awaited_once_with(pa, claim)
        complete.assert_not_awaited()
        assert not harness.calls["complete"]

    @pytest.mark.asyncio
    async def test_settled_shutdown_parks_instead_of_completing_when_debt_remains(
        self, harness, monkeypatch
    ):
        harness.loop_behavior = "settled_effect"
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "settled, debt, then killed"}
        ]
        claim = make_claim(token=98, input_seq=4)
        guard = AsyncMock(return_value=True)
        complete = AsyncMock(wraps=harness.executor._complete_with_retry)
        monkeypatch.setattr(harness.executor, "_park_if_turn_left_tool_debt", guard)
        monkeypatch.setattr(harness.executor, "_complete_with_retry", complete)
        # Shutdown lands after the turn settled but before the normal turn
        # end reaches its own guard, so only the settled-shutdown branch runs.
        entered = asyncio.Event()
        original_detach = harness.executor._detach_physical_before_transition

        async def detach_blocks_at_turn_end(reason):
            if reason == "turn_complete":
                entered.set()
                await asyncio.sleep(3600)  # cancelled by shutdown
            await original_detach(reason)

        monkeypatch.setattr(
            harness.executor,
            "_detach_physical_before_transition",
            detach_blocks_at_turn_end,
        )
        harness.executor._abort_grace_seconds = 0.05
        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        harness.executor._task = serving
        await asyncio.wait_for(entered.wait(), timeout=2)
        await asyncio.wait_for(harness.executor.stop(timeout=0), timeout=5)
        await _finish(harness)

        guard.assert_awaited_once_with(pa, claim)
        complete.assert_not_awaited()
        assert not harness.calls["complete"]
        assert not harness.calls["release"]

    @staticmethod
    def _fail_turn_end_debt_reads(harness, monkeypatch, *, failures: int):
        """Make the turn-end debt read raise ``failures`` times.

        The admission read before the turn stays healthy; only reads after
        the turn's final detach (where the turn-end guard runs) fail.
        """
        at_turn_end = False
        reads: List[str] = []
        original_detach = harness.executor._detach_physical_before_transition
        original_read = harness.executor._session_tool_debt

        async def detach(reason):
            nonlocal at_turn_end
            if reason == "turn_complete":
                at_turn_end = True
            await original_detach(reason)

        async def read(conn, claim):
            if at_turn_end:
                if len(reads) < failures:
                    reads.append("failed")
                    raise ConnectionResetError("transient blip")
                reads.append("ok")
            return await original_read(conn, claim)

        monkeypatch.setattr(
            harness.executor, "_detach_physical_before_transition", detach
        )
        monkeypatch.setattr(harness.executor, "_session_tool_debt", read)
        return reads

    @pytest.mark.asyncio
    async def test_turn_end_debt_read_blip_is_retried_then_completes(
        self, harness, monkeypatch
    ):
        harness.loop_behavior = "settled_effect"  # a tool ran; no debt left
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "answered after a tool"}
        ]
        claim = make_claim(token=101, input_seq=4)
        reads = self._fail_turn_end_debt_reads(harness, monkeypatch, failures=1)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert reads == ["failed", "ok"]
        assert harness.calls["complete"] == [
            {"unit_id": claim.unit_id, "lease_token": 101, "consumed_seq": 4}
        ]
        assert not harness.calls["park"]
        assert not harness.calls["release"]
        assert not harness.has_tool_effect(claim)

    @pytest.mark.asyncio
    async def test_turn_end_debt_read_that_keeps_failing_completes_as_before(
        self, harness, monkeypatch
    ):
        harness.loop_behavior = "settled_effect"  # a tool ran; no debt left
        harness.db.pending_rows = [
            {"id": str(uuid4()), "seq": 4, "content": "answered after a tool"}
        ]
        claim = make_claim(token=102, input_seq=4)
        reads = self._fail_turn_end_debt_reads(
            harness, monkeypatch, failures=te.COMPLETE_RETRY_ATTEMPTS
        )
        complete = AsyncMock(wraps=harness.executor._complete_with_retry)
        monkeypatch.setattr(harness.executor, "_complete_with_retry", complete)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        # Every attempt failed: the read never decides a park on its own, and
        # completion runs exactly as it did before the turn-end guard existed.
        assert reads == ["failed"] * te.COMPLETE_RETRY_ATTEMPTS
        complete.assert_awaited_once()
        assert harness.calls["complete"] == [
            {"unit_id": claim.unit_id, "lease_token": 102, "consumed_seq": 4}
        ]
        assert not harness.calls["park"]
        assert not harness.calls["release"]
        assert not harness.has_tool_effect(claim)

    @pytest.mark.asyncio
    async def test_cancel_mid_turn_with_durable_tool_results_releases(
        self, harness, monkeypatch
    ):
        harness.loop_behavior = "hang"
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 4, "content": "mid"}]
        harness.db.tool_effects_durable = True
        claim = make_claim(token=94, input_seq=4)
        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        harness.executor._task = serving
        await asyncio.sleep(0.1)
        harness.executor._tool_effect_identity = (str(claim.unit_id), 94, 1)
        harness.executor._abort_grace_seconds = 0.05
        await asyncio.wait_for(harness.executor.stop(timeout=0), timeout=5)
        await _finish(harness)
        # Branch (3): every persisted tool call has its ToolMessage → release.
        assert harness.calls["release"]
        assert not harness.calls["park"]

    @pytest.mark.asyncio
    async def test_cancel_mid_turn_with_an_inflight_tool_still_parks(
        self, harness, monkeypatch
    ):
        harness.loop_behavior = "hang"
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 4, "content": "mid"}]
        harness.db.tool_effects_durable = False
        claim = make_claim(token=95, input_seq=4)
        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        harness.executor._task = serving
        await asyncio.sleep(0.1)
        harness.executor._tool_effect_identity = (str(claim.unit_id), 95, 1)
        harness.executor._abort_grace_seconds = 0.05
        await asyncio.wait_for(harness.executor.stop(timeout=0), timeout=5)
        await _finish(harness)
        # Branch (4): a persisted call with no result row is the only park left.
        assert harness.calls["park"]
        assert harness.park_reasons[-1] == "shutdown_cancelled"
        assert not harness.calls["release"]

    # parallel_subagents.md §8: a graceful shutdown during a session's
    # delegation batch releases the claim for a successor to settle.

    @pytest.mark.asyncio
    async def test_cancel_mid_turn_during_a_delegation_batch_releases(self, harness):
        harness.loop_behavior = "hang"
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 4, "content": "mid"}]
        harness.db.tool_effects_durable = False  # the batch's calls are open
        harness.db.delegation_batch_recoverable = True
        claim = make_claim(token=96, input_seq=4, consumed_seq=3)
        signals: List[Dict[str, Any]] = []
        original_signal = pa._session_input.signal_interrupt_for_turn

        def _spy_signal(turn_id, **kwargs):
            signals.append({"turn_id": turn_id, **kwargs})
            return original_signal(turn_id, **kwargs)

        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        harness.executor._task = serving
        deadline = asyncio.get_running_loop().time() + 2
        while not harness.calls["interrupt_open"]:
            assert asyncio.get_running_loop().time() < deadline
            await asyncio.sleep(0.005)
        batch = _BatchRuntime(opened=[("call-a", "child-a"), ("call-b", "child-b")])
        pa._session.tool_context.subagent_runtime = batch
        harness.mark_tool_effect(1)
        with patch.object(pa._session_input, "signal_interrupt_for_turn", _spy_signal):
            await asyncio.wait_for(harness.executor.stop(timeout=0), timeout=5)
        await _finish(harness)

        # The platform's own abort, never a person's Stop: the batch leaves it
        # pending, and the turn is then cancelled with its children marked.
        assert signals == [{"turn_id": 1, "force_graceful": True, "cause": "shutdown"}]
        assert pa._session_input.interrupt_cause == "shutdown"
        assert batch.left_for_successor == 1
        # Branch (3b): released for the successor, input not consumed.
        assert harness.calls["release"] == [
            {
                "unit_id": claim.unit_id,
                "lease_token": 96,
                "backoff_seconds": 0.0,
                "error": True,
            }
        ]
        assert not harness.calls["park"] and not harness.calls["complete"]
        assert harness.disposition_order[-2:] == ["terminate", "release"]
        # Asked with the children this process opened, before the detach.
        (probe,) = [
            args
            for sql, args in harness.db.fetch_calls
            if sql == te._DELEGATION_BATCH_RECOVERABLE_SQL
        ]
        assert probe == (claim.unit_id, 3, ["child-a", "child-b"], ["call-a", "call-b"])

    @pytest.mark.asyncio
    @pytest.mark.parametrize("recoverable", [False, None])
    async def test_cancel_mid_turn_with_another_open_call_still_parks(
        self, harness, recoverable
    ):
        harness.loop_behavior = "hang"
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 4, "content": "mid"}]
        harness.db.tool_effects_durable = False
        # False: a call outside a delegation-only batch has no result, or an
        # opened child has no row. None: the probe failed.
        harness.db.delegation_batch_recoverable = recoverable
        claim = make_claim(token=97, input_seq=4)
        serving = asyncio.create_task(harness.executor._serve_claim(claim))
        harness.executor._task = serving
        await asyncio.sleep(0.1)
        harness.executor._tool_effect_identity = (str(claim.unit_id), 97, 1)
        harness.executor._abort_grace_seconds = 0.05
        await asyncio.wait_for(harness.executor.stop(timeout=0), timeout=5)
        await _finish(harness)
        assert harness.calls["park"]
        assert harness.park_reasons[-1] == "shutdown_cancelled"
        assert not harness.calls["release"]

    @pytest.mark.asyncio
    async def test_a_detached_session_is_never_released_as_a_delegation_batch(
        self, harness
    ):
        """No attached session means no process-local list of opened
        children: the delegation branch cannot be proven and parks."""

        claim = make_claim(token=98, input_seq=4)
        harness.db.delegation_batch_recoverable = True
        pa._session = None
        assert await harness.executor._delegation_batch_recoverable(pa, claim) is False
        pa._session = FakeSession()
        pa._session_identity._thread_id = str(uuid4())  # another thread's session
        assert await harness.executor._delegation_batch_recoverable(pa, claim) is False
        pa._session_identity._thread_id = str(claim.unit_id)
        assert await harness.executor._delegation_batch_recoverable(pa, claim) is True
        assert not any(
            sql == te._DELEGATION_BATCH_RECOVERABLE_SQL and args[2]
            for sql, args in harness.db.fetch_calls
        )


class _BatchRuntime:
    """The two members of ``SubagentRuntime`` the executor's shutdown reads."""

    def __init__(self, opened):
        self.foreground_opened = list(opened)
        self.left_for_successor = 0

    def leave_foreground_for_successor(self) -> None:
        self.left_for_successor += 1


# ---------------------------------------------------------------------------
# The durable pending memory set and the idle-time input check (WP4)
# ---------------------------------------------------------------------------


def _pending_set(set_id: str) -> Dict[str, Any]:
    return {
        "v": 1,
        "id": set_id,
        "turn": 1,
        "memory": [{"id": str(uuid4()), "content": "A remembered fact."}],
        "knowledge": [],
    }


class TestPendingMemorySet:
    """B9: the bundle carries the thread's pending memory set beside
    ``attach``; a fresh attach and a warm reuse both hand it to the session
    before any input is injected. B8: the claim installs the new-input check
    the loop's end-of-turn prefetch polls."""

    @pytest.mark.asyncio
    async def test_fresh_and_warm_claims_take_the_set_beside_attach(self, harness):
        unit = uuid4()
        fetch = pa._orchestrator_client.get_claim_bundle
        sets = iter([_pending_set("set-1"), _pending_set("set-2"), None])
        order: List[str] = []

        async def bundle(unit_id, lease_token):
            data = await fetch(unit_id, lease_token)
            stored = next(sets)
            if stored is not None:
                data["aoci_pending_memory"] = stored
            return data

        pa._orchestrator_client.get_claim_bundle = bundle
        real_fake_loop = harness._fake_loop

        async def loop():
            order.append(f"inject after {len(pa._session.pending_sets)} sets")
            await real_fake_loop()

        harness._fake_loop = loop
        for token, seq in ((1, 1), (2, 2), (3, 3)):
            harness.db.pending_rows = [
                {"id": str(uuid4()), "seq": seq, "content": f"turn {seq}"}
            ]
            await harness.executor._serve_claim(
                make_claim(unit_id=unit, token=token, input_seq=seq)
            )
        await _finish(harness)

        # One attach for three claims: the set changes at every turn end and
        # never reaches the attach keywords or their fingerprint.
        (attached,) = harness.calls["attach"]
        assert "aoci_pending_memory" not in attached
        (session,) = harness.sessions
        assert [s["id"] for s in session.pending_sets] == ["set-1", "set-2"]
        assert order == ["inject after 1 sets"]
        assert len(harness.calls["complete"]) == 3

    def test_the_bundle_parser_ignores_an_unreadable_set(self):
        assert te.claim_bundle_pending_memory({"attach": {}}) is None
        assert te.claim_bundle_pending_memory({"aoci_pending_memory": {"v": 9}}) is None
        stored = _pending_set("set-1")
        assert te.claim_bundle_pending_memory({"aoci_pending_memory": stored}) == stored
        # Beside attach, never part of the fingerprint.
        attach = te.claim_bundle_attach(
            {"attach": {"thread_id": "t"}, "aoci_pending_memory": stored}
        )
        assert attach == {"thread_id": "t"}

    @pytest.mark.asyncio
    async def test_the_claim_installs_and_removes_the_new_input_check(self, harness):
        unit = uuid4()
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 5, "content": "hi"}]
        claim = make_claim(unit_id=unit, token=7, input_seq=5, consumed_seq=3)
        answers: List[bool] = []
        input_seqs = iter([5, 6, None])
        real_fetchval = harness.db.fetchval

        async def fetchval(sql, *args):
            if sql == te._LEASED_INPUT_SEQ_SQL:
                harness.db.fetch_calls.append((sql, args))
                return next(input_seqs)
            return await real_fetchval(sql, *args)

        harness.db.fetchval = fetchval
        real_fake_loop = harness._fake_loop

        async def loop():
            probe = pa._turn_idle_input_external_probe
            for _ in range(3):
                answers.append(await probe())
            await real_fake_loop()

        harness._fake_loop = loop
        await harness.executor._serve_claim(claim)
        await _finish(harness)

        # Same seq as the served input: no new input. Higher: new input. No
        # leased row: the lease is gone, which stops the prefetch too.
        assert answers == [False, True, True]
        probes = [
            a for sql, a in harness.db.fetch_calls if sql == te._LEASED_INPUT_SEQ_SQL
        ]
        assert probes == [(unit, 7)] * 3
        assert pa._turn_idle_input_external_probe is None
        assert harness.calls["complete"]

    @pytest.mark.asyncio
    async def test_a_lost_lease_answers_without_a_query(self, harness):
        claim = make_claim(token=4, input_seq=2)
        harness.executor._lease.update(claim.unit_id, 4)
        harness.executor._lease.mark_lost()

        assert await harness.executor._idle_input_arrived(claim, 2) is True
        assert not any(
            sql == te._LEASED_INPUT_SEQ_SQL for sql, _ in harness.db.fetch_calls
        )


class TestWorkspaceUpgradeSeed:
    @pytest.mark.asyncio
    async def test_seed_runs_after_attach_and_before_controls_and_input(
        self, harness, monkeypatch
    ):
        """Review Focus 1: whatever is queued, the copy comes first."""
        order: List[str] = []
        spec = {"version": 1}

        async def fake_seed(session, seed_spec, *, thread_id, lease_token):
            order.append(f"seed:{lease_token}")
            assert seed_spec == spec
            assert harness.calls["attach"], "seed must follow attach"
            assert not harness.calls["control_start"], "seed must precede controls"
            return 2

        monkeypatch.setattr(te, "seed_upgraded_workspace", fake_seed)
        harness.bundle_extra = {"workspace_upgrade_seed": spec}
        unit = uuid4()
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 5, "content": "hi"}]
        claim = make_claim(unit_id=unit, token=7, input_seq=5, consumed_seq=None)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert order == ["seed:7"]
        assert harness.calls["control_start"]
        assert harness.consumed

    @pytest.mark.asyncio
    async def test_a_failed_seed_releases_before_controls_or_input(
        self, harness, monkeypatch
    ):
        async def failing_seed(*_args, **_kwargs):
            raise RuntimeError("object store unavailable")

        monkeypatch.setattr(te, "seed_upgraded_workspace", failing_seed)
        harness.bundle_extra = {"workspace_upgrade_seed": {"version": 1}}
        harness.db.pending_rows = [{"id": str(uuid4()), "seq": 5, "content": "hi"}]
        claim = make_claim(token=3, input_seq=5, consumed_seq=None)

        await harness.executor._serve_claim(claim)
        await _finish(harness)

        assert len(harness.calls["release"]) == 1
        assert harness.calls["release"][0]["error"] is True
        assert not harness.calls["control_start"]
        assert not harness.consumed
        assert not harness.calls["complete"]

    def test_seed_failure_counts_toward_the_park_budget(self):
        assert te._release_is_deterministic("workspace_upgrade_seed_failed")
