"""Tests for Phase 5 of headless persistent sessions: attention-sleep watchdog,
awaiting_user state transitions in the agent, magic-link wake on suspended
thread, and the /magic/extend endpoint.

Live DB round-trips (UPDATE → trigger → NOTIFY → wake) are covered by the
smoke runbook at knowledge-base/knowledge/tests/headless_sessions_smoke.md. Here we mock the
postgres pool and exact retirement owner to exercise the contract surface of
each new code path.
"""

import asyncio
import logging
from unittest.mock import AsyncMock, MagicMock
from unittest.mock import call as mock_call

import pytest

from agent.persistent_graph import PermissionOutcome
from orchestrator.routers import thread_permissions
from orchestrator.routers.thread_permissions import ThreadPermissionDependencies
from orchestrator.services import magic_link_pages, session_attention
from orchestrator.services.session_attention import SessionAttentionDependencies
from orchestrator.services.workspace_lifecycle import EnsureOutcome
from orchestrator.application import transport as transport_composition


# ---------------------------------------------------------------------------
# Helpers: fake postgres pool + acquire() context manager
# ---------------------------------------------------------------------------


def _make_db(*, fetchval=None, fetchrow=None, fetch=None, execute=None):
    """Build a MagicMock db with .acquire() yielding a connection whose
    fetchval/fetchrow/fetch/execute can be stubbed independently.
    """
    fake_conn = MagicMock()

    def _wrap(val):
        if val is None:
            return AsyncMock(return_value=None)
        if isinstance(val, AsyncMock):
            return val
        if callable(val):
            return AsyncMock(side_effect=val)
        return AsyncMock(return_value=val)

    fake_conn.fetchval = _wrap(fetchval)
    fake_conn.fetchrow = _wrap(fetchrow)
    fake_conn.fetch = _wrap(fetch)
    fake_conn.execute = _wrap(execute)
    fake_conn.add_listener = AsyncMock()
    fake_conn.remove_listener = AsyncMock()

    class _Transaction:
        async def __aenter__(self):
            return fake_conn

        async def __aexit__(self, exc_type, exc, tb):
            return None

    fake_conn.transaction = lambda: _Transaction()

    class _Acquire:
        async def __aenter__(self):
            return fake_conn

        async def __aexit__(self, exc_type, exc, tb):
            return None

    db = MagicMock()
    db.acquire = lambda: _Acquire()
    db._fake_conn = fake_conn
    return db


# ===========================================================================
# Section 1 — Agent: awaiting_user transitions in persistent_app
# ===========================================================================
#
# _loop_get_user_input flips to awaiting_user when about to block AND no
# subscribers AND turn_count > 0. _subscribe reverts to active on the
# 0→1 subscriber transition.


def _reset_agent_globals():
    import agent.api.persistent_app as mod

    mod._session = None
    mod._session_identity._thread_id = None
    mod._session_identity._status_contract = False
    mod._session_identity._runtime_contract = False
    mod._session_identity._session_generation = None
    mod._session_identity._attach_token = None
    mod._orchestrator_client = None
    mod._subscribers.clear()
    mod._session_input._queue = None


def _install_agent_session(*, turn_count: int = 0):
    """Minimal session + orchestrator_client wiring for transition tests."""
    import agent.api.persistent_app as mod

    session = MagicMock()
    session.turn_count = turn_count
    session.permission_mode = "read_only"
    session.tool_decisions = {}
    session.postgres_conn = None
    session.config = MagicMock()
    session.config.interactive.idle_timeout_minutes = 0
    mod._session = session
    mod._session_identity._thread_id = "thread-test-uuid"
    client = AsyncMock()
    client.update_thread_status = AsyncMock(return_value=True)
    mod._orchestrator_client = client
    mod._session_input._queue = asyncio.Queue()
    return session, client


class TestSubscribeRevertsAwaitingUser:
    def setup_method(self):
        _reset_agent_globals()

    def teardown_method(self):
        _reset_agent_globals()

    @pytest.mark.asyncio
    async def test_first_subscriber_schedules_revert(self):
        import agent.api.persistent_app as mod

        _install_agent_session(turn_count=2)

        _ = mod._subscribe("client-1")

        # _safe_set_thread_status runs as a task — give it a tick.
        await asyncio.sleep(0)
        mod._orchestrator_client.update_thread_status.assert_awaited_with(
            "thread-test-uuid", "active"
        )

    @pytest.mark.asyncio
    async def test_second_subscriber_does_not_schedule_revert(self):
        import agent.api.persistent_app as mod

        _install_agent_session(turn_count=2)
        _ = mod._subscribe("client-1")
        await asyncio.sleep(0)
        mod._orchestrator_client.update_thread_status.reset_mock()

        _ = mod._subscribe("client-2")
        await asyncio.sleep(0)
        mod._orchestrator_client.update_thread_status.assert_not_called()


class TestLoopGetUserInputAwaitingUserFlip:
    def setup_method(self):
        _reset_agent_globals()

    def teardown_method(self):
        _reset_agent_globals()

    @pytest.mark.asyncio
    async def test_flips_when_untethered_after_turn(self):
        import agent.api.persistent_app as mod

        _, client = _install_agent_session(turn_count=3)
        mod._session_input.queue.put_nowait("hi")  # unblock the get()

        await mod._session_input.get_user_input()

        # Task is fire-and-forget — yield to event loop.
        await asyncio.sleep(0)
        client.update_thread_status.assert_awaited_with(
            "thread-test-uuid", "awaiting_user"
        )

    @pytest.mark.asyncio
    async def test_skips_flip_on_first_call_before_any_turn(self):
        import agent.api.persistent_app as mod

        _, client = _install_agent_session(turn_count=0)
        mod._session_input.queue.put_nowait("hi")

        await mod._session_input.get_user_input()
        await asyncio.sleep(0)

        client.update_thread_status.assert_not_called()

    @pytest.mark.asyncio
    async def test_skips_flip_when_subscriber_present(self):
        import agent.api.persistent_app as mod

        _, client = _install_agent_session(turn_count=3)
        mod._subscribers["ws-client"] = asyncio.Queue()
        await asyncio.sleep(0)
        client.update_thread_status.reset_mock()

        mod._session_input.queue.put_nowait("hi")
        await mod._session_input.get_user_input()
        await asyncio.sleep(0)

        # Only "active" from the subscribe wasn't called this time either;
        # critically no awaiting_user was scheduled.
        for call in client.update_thread_status.await_args_list:
            assert call.args[1] != "awaiting_user"

    @pytest.mark.asyncio
    async def test_stateless_eager_uses_durable_presence_oracle(self, monkeypatch):
        import agent.api.persistent_app as mod
        from agent.api.lease_context import LeaseHandle

        session, client = _install_agent_session(turn_count=3)
        session.postgres_conn = MagicMock()
        mod._session_input.queue.put_nowait("hi")
        monkeypatch.setenv("STATELESS_EXECUTOR", "1")
        durable_pause = AsyncMock(return_value=True)
        monkeypatch.setattr(mod, "mark_stateless_natural_pause", durable_pause)

        handle = LeaseHandle()
        handle.update("thread-test-uuid", 17)
        context_token = mod._current_lease_var.set(handle)
        try:
            await mod._session_input.get_user_input()
        finally:
            mod._current_lease_var.reset(context_token)

        durable_pause.assert_awaited_once_with(
            session.postgres_conn,
            thread_id="thread-test-uuid",
            lease_token=17,
            require_untethered=True,
        )
        client.update_thread_status.assert_not_called()


# ===========================================================================
# Section 2 — Agent: permission_check wake-path select-first guard
# ===========================================================================
#
# After a magic-link click while the agent is suspended, the workspace and
# agent pod are restored from snapshot. The agent's LangGraph checkpoint
# replays the same tool_call_id. permission_check must SELECT for an
# existing terminal decision before INSERTing a fresh request — otherwise
# the user would have to click approve a second time.


class TestPermissionCheckWakePathGuard:
    def setup_method(self):
        _reset_agent_globals()

    def teardown_method(self):
        _reset_agent_globals()

    @pytest.mark.asyncio
    async def test_reuses_prior_approved_decision(self):
        import agent.api.persistent_app as mod

        session, _ = _install_agent_session(turn_count=1)
        db = _make_db(fetchrow={"status": "approved"})
        session.postgres_conn = db
        mod._session = session

        result = await mod._loop_permission_check("run_command", {}, "tc-1")
        assert result is PermissionOutcome.APPROVED
        assert session.tool_decisions.get("tc-1") == "approved"
        # We never reached the INSERT step.
        db._fake_conn.fetchval.assert_not_called()

    @pytest.mark.asyncio
    async def test_reuses_prior_denied_decision(self):
        import agent.api.persistent_app as mod

        session, _ = _install_agent_session(turn_count=1)
        db = _make_db(fetchrow={"status": "denied"})
        session.postgres_conn = db
        mod._session = session

        result = await mod._loop_permission_check("run_command", {}, "tc-2")
        # A prior *explicit* deny replays as DECLINED, not as an unanswered gate.
        assert result is PermissionOutcome.DECLINED
        assert session.tool_decisions.get("tc-2") == "denied"

    @pytest.mark.asyncio
    async def test_no_prior_decision_falls_through_to_insert(self):
        import agent.api.persistent_app as mod

        session, _ = _install_agent_session(turn_count=1)
        # fetchrow=None means no prior decision; fetchval drives INSERT/SELECT.
        db = _make_db(
            fetchrow=None,
            fetchval=lambda sql, *a: (
                "11111111-1111-1111-1111-111111111111"
                if "INSERT" in sql
                else "approved"
                if "SELECT status" in sql
                else 0
            ),
        )
        session.postgres_conn = db
        mod._session = session

        result = await mod._loop_permission_check("run_command", {}, "tc-3")
        # Fell through to insert + wait, picked up the (mocked) "approved"
        # status on the race-check select.
        assert result is PermissionOutcome.APPROVED
        assert db._fake_conn.fetchval.await_count >= 1


# ===========================================================================
# Section 3 — Attention-sleep watchdog
# ===========================================================================
#
# session_attention.attention_sleep_sweeper runs every 60s, selects stale
# awaiting_user threads, and hands their exact live runtime identity to the
# durable retirement flow, which settles the lifecycle to suspended after
# cleanup. Its collaborators arrive as SessionAttentionDependencies;
# promote_expired_stateless_pauses is a module-level name looked up in
# session_attention at call time.


def _attention_dependencies(**overrides) -> SessionAttentionDependencies:
    """The application's attention collaborators, each replaceable per test."""
    fields = {
        "store": _make_db(),
        "container_provisioner": MagicMock(),
        "workspace_suspension": MagicMock(),
        "persistent_provisioner": None,
        "persistent_thread_recycler": lambda: None,
        "emit_session_provisioning_failure": AsyncMock(),
        "thread_retirement_operations": MagicMock(),
        "notification_service": MagicMock(),
        "cockpit_url": lambda: "http://localhost:4200",
    }
    fields.update(overrides)
    return SessionAttentionDependencies(**fields)


def _stale_pinned_runtime_row() -> dict:
    return {
        "id": "11111111-1111-4111-8111-111111111111",
        "status": "awaiting_user",
        "execution_lane": "pinned",
        "runtime_generation": "22222222-2222-4222-8222-222222222222",
        "agent_id": "33333333-3333-4333-8333-333333333333",
        "runtime_attach_token": "44444444-4444-4444-8444-444444444444",
    }


async def _run_one_sweep(dependencies: SessionAttentionDependencies) -> None:
    shutdown = asyncio.Event()
    # Run one tick: schedule the sweeper, give it a moment, signal shutdown.
    task = asyncio.create_task(
        session_attention.attention_sleep_sweeper(shutdown, dependencies=dependencies)
    )
    await asyncio.sleep(0.05)
    shutdown.set()
    await task


class TestAttentionSleepSweeper:
    @pytest.fixture(autouse=True)
    def _presence(self, monkeypatch):
        self.promote = AsyncMock(return_value=[])
        monkeypatch.setattr(
            session_attention, "promote_expired_stateless_pauses", self.promote
        )

    @pytest.mark.asyncio
    async def test_suspends_stale_awaiting_user(self):
        row = _stale_pinned_runtime_row()
        db = _make_db(fetch=[row])
        svc = MagicMock()
        svc.is_enabled = True
        end_thread_flow = AsyncMock(return_value={"status": "suspended"})

        await _run_one_sweep(
            _attention_dependencies(
                store=db,
                workspace_suspension=svc,
                thread_retirement_operations=lambda: MagicMock(
                    end_thread_flow=end_thread_flow
                ),
            )
        )

        end_thread_flow.assert_awaited_once_with(
            str(row["id"]),
            row,
            permanent=False,
            force=False,
            expected_runtime_generation=str(row["runtime_generation"]),
            expected_agent_id=str(row["agent_id"]),
            expected_attach_token=str(row["runtime_attach_token"]),
            settle_status="suspended",
        )

    @pytest.mark.asyncio
    async def test_skips_when_service_disabled(self):
        db = _make_db(fetch=[{"id": "thread-abc"}])
        svc = MagicMock()
        svc.is_enabled = False
        end_thread_flow = AsyncMock(return_value={"status": "suspended"})

        await _run_one_sweep(
            _attention_dependencies(
                store=db,
                workspace_suspension=svc,
                thread_retirement_operations=lambda: MagicMock(
                    end_thread_flow=end_thread_flow
                ),
            )
        )

        end_thread_flow.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_handles_suspend_failure_without_crashing(self):
        row = _stale_pinned_runtime_row()
        db = _make_db(fetch=[row])
        svc = MagicMock()
        svc.is_enabled = True
        end_thread_flow = AsyncMock(side_effect=RuntimeError("retirement unavailable"))

        await _run_one_sweep(
            _attention_dependencies(
                store=db,
                workspace_suspension=svc,
                thread_retirement_operations=lambda: MagicMock(
                    end_thread_flow=end_thread_flow
                ),
            )
        )

        end_thread_flow.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_presence_failure_does_not_skip_legacy_suspension(self, monkeypatch):
        row = _stale_pinned_runtime_row()
        db = _make_db(fetch=[row])
        svc = MagicMock()
        svc.is_enabled = True
        end_thread_flow = AsyncMock(return_value={"status": "suspended"})
        monkeypatch.setattr(
            session_attention,
            "promote_expired_stateless_pauses",
            AsyncMock(side_effect=RuntimeError("presence table unavailable")),
        )

        await _run_one_sweep(
            _attention_dependencies(
                store=db,
                workspace_suspension=svc,
                thread_retirement_operations=lambda: MagicMock(
                    end_thread_flow=end_thread_flow
                ),
            )
        )

        end_thread_flow.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_presence_expiry_is_promoted_even_with_suspension_disabled(self):
        """Stateless presence convergence runs on every tick against the
        application's store, independent of workspace suspension."""
        db = _make_db(fetch=[_stale_pinned_runtime_row()])
        svc = MagicMock()
        svc.is_enabled = False
        self.promote.return_value = ["thread-promoted"]
        end_thread_flow = AsyncMock()

        await _run_one_sweep(
            _attention_dependencies(
                store=db,
                workspace_suspension=svc,
                thread_retirement_operations=lambda: MagicMock(
                    end_thread_flow=end_thread_flow
                ),
            )
        )

        self.promote.assert_awaited_once_with(db, limit=50)
        end_thread_flow.assert_not_awaited()

    # -- idle stateless Sessions (the container idle release) ------------------

    @pytest.fixture
    def due_sessions(self, monkeypatch):
        # (id, whether it is a pending release, whether that release is held
        # within its wait period): two candidates for a new one.
        due = AsyncMock(
            return_value=[("thread-1", False, False), ("thread-2", False, False)]
        )
        monkeypatch.setattr(session_attention, "_due_idle_release_rows", due)
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", raising=False)
        return due

    @pytest.mark.asyncio
    @pytest.mark.parametrize("suspension_enabled", [True, False])
    async def test_sweeper_submits_idle_stateless_sessions_when_the_switch_is_on(
        self, monkeypatch, due_sessions, suspension_enabled
    ):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        db = _make_db(fetch=[])
        svc = MagicMock()
        svc.is_enabled = suspension_enabled
        release = MagicMock()
        release.submit_session = MagicMock(return_value=True)

        await _run_one_sweep(
            _attention_dependencies(
                store=db,
                workspace_suspension=svc,
                idle_release_service=lambda: release,
            )
        )

        due_sessions.assert_awaited_once_with(
            db._fake_conn,
            wait_seconds=900,
            default_attention_minutes=session_attention.ATTENTION_SLEEP_MINUTES,
            limit=3,
            offered=[],
            begin_new=True,
        )
        assert release.submit_session.call_args_list == [
            mock_call("thread-1"),
            mock_call("thread-2"),
        ]

    @pytest.mark.asyncio
    async def test_the_sweeper_offers_only_pending_releases_with_the_switch_off(
        self, monkeypatch, due_sessions
    ):
        """The switch means "begin no new release": the due list then lists
        only the Sessions with a pending idle release, and the sweeper still
        hands them to the release, which finishes or gives each back."""
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED", raising=False)
        db = _make_db(fetch=[])
        release = MagicMock()
        svc = MagicMock()
        svc.is_enabled = True

        await _run_one_sweep(
            _attention_dependencies(
                store=db,
                workspace_suspension=svc,
                idle_release_service=lambda: release,
            )
        )

        due_sessions.assert_awaited_once_with(
            db._fake_conn,
            wait_seconds=900,
            default_attention_minutes=session_attention.ATTENTION_SLEEP_MINUTES,
            limit=3,
            offered=[],
            begin_new=False,
        )
        assert release.submit_session.call_args_list == [
            mock_call("thread-1"),
            mock_call("thread-2"),
        ]

    @pytest.mark.asyncio
    async def test_sweeper_keeps_its_pinned_branch(self, monkeypatch, due_sessions):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        row = _stale_pinned_runtime_row()
        db = _make_db(fetch=[row])
        svc = MagicMock()
        svc.is_enabled = True
        end_thread_flow = AsyncMock(return_value={"status": "suspended"})
        release = MagicMock()

        await _run_one_sweep(
            _attention_dependencies(
                store=db,
                workspace_suspension=svc,
                thread_retirement_operations=lambda: MagicMock(
                    end_thread_flow=end_thread_flow
                ),
                idle_release_service=lambda: release,
            )
        )

        # The pinned query and the pinned retirement are as before.
        (query, ttl), _ = db._fake_conn.fetch.await_args
        assert "t.execution_lane <> 'stateless'" in query
        assert ttl == session_attention.ATTENTION_SLEEP_MINUTES
        end_thread_flow.assert_awaited_once_with(
            str(row["id"]),
            row,
            permanent=False,
            force=False,
            expected_runtime_generation=str(row["runtime_generation"]),
            expected_agent_id=str(row["agent_id"]),
            expected_attach_token=str(row["runtime_attach_token"]),
            settle_status="suspended",
        )
        # The Session branch ran on the same pass.
        due_sessions.assert_awaited_once()
        assert release.submit_session.call_count == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize("provider", ["absent", "returns_none"])
    async def test_sweeper_without_a_release_service_does_nothing_for_sessions(
        self, monkeypatch, due_sessions, provider
    ):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        svc = MagicMock()
        svc.is_enabled = False
        overrides = {"store": _make_db(fetch=[]), "workspace_suspension": svc}
        if provider == "returns_none":
            overrides["idle_release_service"] = lambda: None
        # "absent": dependencies built without the new field.

        await _run_one_sweep(_attention_dependencies(**overrides))

        due_sessions.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_failing_due_query_does_not_stop_the_sweeper(
        self, monkeypatch, due_sessions, caplog
    ):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        due_sessions.side_effect = RuntimeError("database unavailable")
        release = MagicMock()
        svc = MagicMock()
        svc.is_enabled = False

        await _run_one_sweep(
            _attention_dependencies(
                store=_make_db(fetch=[]),
                workspace_suspension=svc,
                idle_release_service=lambda: release,
            )
        )

        release.submit_session.assert_not_called()
        assert [
            record.message
            for record in caplog.records
            if "idle release" in record.message
        ] == [
            "idle release: the waiting Sessions could not be read: database unavailable"
        ]

    def test_the_attention_provider_reads_the_built_release_service(self, monkeypatch):
        """The attention sleeper starts before the release service is built:
        its provider reads the application's service on every call."""
        import orchestrator.main as om

        resources = om.app.state.resources
        attention = transport_composition.session_attention_dependencies(resources)
        monkeypatch.setattr(resources, "container_idle_release", None)
        assert attention.idle_release_service() is None
        built = object()
        monkeypatch.setattr(resources, "container_idle_release", built)
        assert attention.idle_release_service() is built

    @pytest.mark.asyncio
    async def test_due_list_offers_sessions_not_offered_before_first(self, monkeypatch):
        """Five Sessions stay due (the release refuses them all), two are
        offered per pass: every one is offered once before any is offered
        twice. The real ORDER BY is tested against PostgreSQL in
        ``tests/test_stateless_idle_release_real_postgres.py``; here a stand-in
        of it (offered-before last, least recently offered first, then the
        oldest wait) shows that the sweeper hands it what it offered."""
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "2")
        monkeypatch.setattr(session_attention, "ATTENTION_SLEEP_INTERVAL_S", 0)
        oldest_first = ["s1", "s2", "s3", "s4", "s5"]
        shutdown = asyncio.Event()
        given: list[list[str]] = []
        passes: list[list[str]] = []

        async def due(
            conn, *, wait_seconds, default_attention_minutes, limit, offered, begin_new
        ):
            assert begin_new is True
            given.append(list(offered))
            ranked = sorted(
                oldest_first,
                key=lambda thread_id: (
                    thread_id in offered,
                    offered.index(thread_id) if thread_id in offered else 0,
                    oldest_first.index(thread_id),
                ),
            )
            passes.append(ranked[:limit])
            if len(passes) == 3:
                shutdown.set()
            return [(thread_id, False, False) for thread_id in ranked[:limit]]

        monkeypatch.setattr(session_attention, "_due_idle_release_rows", due)
        release = MagicMock()
        # Accepted or not, an id handed to the release has had its turn.
        release.submit_session = MagicMock(
            side_effect=[True, False, True, True, False, True]
        )
        svc = MagicMock()
        svc.is_enabled = False

        await asyncio.wait_for(
            session_attention.attention_sleep_sweeper(
                shutdown,
                dependencies=_attention_dependencies(
                    store=_make_db(fetch=[]),
                    workspace_suspension=svc,
                    idle_release_service=lambda: release,
                ),
            ),
            timeout=5,
        )

        assert passes == [["s1", "s2"], ["s3", "s4"], ["s5", "s1"]]
        assert given == [[], ["s1", "s2"], ["s1", "s2", "s3", "s4"]]
        offered = [entry.args[0] for entry in release.submit_session.call_args_list]
        assert sorted(offered[:5]) == oldest_first

    @pytest.mark.asyncio
    async def test_the_sweeper_warns_once_when_releases_in_flight_fill_the_limit(
        self, monkeypatch, caplog
    ):
        """The same releases in flight that fill every slot of two passes in
        a row block every new release: one WARNING at the second pass, one
        INFO when it ends, nothing on the passes between."""
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "2")
        monkeypatch.setattr(session_attention, "ATTENTION_SLEEP_INTERVAL_S", 0)
        shutdown = asyncio.Event()
        answers = [
            [("p1", True, False), ("p2", True, False)],
            [("p2", True, False), ("p1", True, False)],
            [("p1", True, False), ("p2", True, False)],
            [("p1", True, False), ("n1", False, False)],
            [("n2", False, False)],
        ]
        passes = []

        async def due(conn, **_kwargs):
            passes.append(answers[len(passes)])
            if len(passes) == len(answers):
                shutdown.set()
            return passes[-1]

        monkeypatch.setattr(session_attention, "_due_idle_release_rows", due)
        release = MagicMock()
        svc = MagicMock()
        svc.is_enabled = False

        with caplog.at_level(logging.INFO, logger=session_attention.logger.name):
            await asyncio.wait_for(
                session_attention.attention_sleep_sweeper(
                    shutdown,
                    dependencies=_attention_dependencies(
                        store=_make_db(fetch=[]),
                        workspace_suspension=svc,
                        idle_release_service=lambda: release,
                    ),
                ),
                timeout=5,
            )

        lines = [
            (record.levelname, record.getMessage())
            for record in caplog.records
            if "in flight" in record.getMessage()
        ]
        assert lines == [
            (
                "WARNING",
                "idle release: the same 2 idle releases in flight have filled the "
                "limit for two passes and are not finishing; no new release is "
                "begun until one does: p2, p1",
            ),
            (
                "INFO",
                "idle release: the idle releases in flight no longer fill the limit; "
                "new releases are begun again",
            ),
        ]
        # Every id is still handed to the release.
        assert [entry.args[0] for entry in release.submit_session.call_args_list] == [
            "p1",
            "p2",
            "p2",
            "p1",
            "p1",
            "p2",
            "p1",
            "n1",
            "n2",
        ]

    def test_a_release_still_running_at_the_next_pass_is_not_reported(self, caplog):
        """With a limit of 1 a release in flight fills the pass; a different
        release at each pass is not one that is not finishing."""
        watch = session_attention._ReleasesInFlightWatch()

        with caplog.at_level(logging.INFO, logger=session_attention.logger.name):
            for pending in (["a"], ["b"], ["c"], []):
                watch.observe(pending, 1, begin_new=True)

        assert [r for r in caplog.records if "in flight" in r.getMessage()] == []

    def test_with_the_switch_off_no_line_says_new_releases_are_begun(self, caplog):
        watch = session_attention._ReleasesInFlightWatch()

        with caplog.at_level(logging.INFO, logger=session_attention.logger.name):
            for pending in (["a"], ["a"], ["a"], []):
                watch.observe(pending, 1, begin_new=False)

        assert [
            (record.levelname, record.getMessage())
            for record in caplog.records
            if "in flight" in record.getMessage()
        ] == [
            (
                "WARNING",
                "idle release: the same 1 idle releases in flight have filled the "
                "limit for two passes and are not finishing: a",
            ),
            (
                "INFO",
                "idle release: the idle releases in flight no longer fill the limit",
            ),
        ]

    def test_due_list_rotation_is_bounded(self):
        offers = session_attention.IdleReleaseOffers()
        assert session_attention.IDLE_RELEASE_OFFERS_CAPACITY == 1024
        for index in range(1100):
            offers.offered(f"thread-{index}")
            assert len(offers) <= 1024
        ordered = offers.ordered()
        assert len(ordered) == 1024
        # The least recently offered were dropped first.
        assert ordered[0] == "thread-76" and ordered[-1] == "thread-1099"
        # Offering one again moves it to the end without growing the list.
        offers.offered("thread-76")
        assert len(offers) == 1024
        assert offers.ordered()[0] == "thread-77"
        assert offers.ordered()[-1] == "thread-76"


# ===========================================================================
# Section 4 — Magic-link extend window
# ===========================================================================
#
# thread_permissions.magic_link_extend validates the token (without
# consuming), bumps awaiting_user_since, increments extend_count, respects the
# cap. The router reads ``headless_notifications`` as a module-level name and
# ``magic_link_pages.MAGIC_EXTEND_CAP`` at call time.


def _permission_dependencies(store, *, wake=None) -> ThreadPermissionDependencies:
    return ThreadPermissionDependencies(
        store=store,
        require_thread_owner=AsyncMock(),
        notification_service=MagicMock(),
        cockpit_url=lambda: "http://localhost:4200",
        wake_after_permission_decision=wake if wake is not None else AsyncMock(),
    )


def _patch_token(monkeypatch, *, validated, consumed=None) -> MagicMock:
    notifications = MagicMock()
    notifications.validate_magic_link = AsyncMock(return_value=validated)
    notifications.consume_magic_link = AsyncMock(return_value=consumed)
    monkeypatch.setattr(thread_permissions, "headless_notifications", notifications)
    return notifications


_VALID_EXTEND_TOKEN = {
    "id": "tok-1",
    "approval_id": "appr-1",
    "thread_id": "thread-abc",
    "intended_decision": "approved",
}


class TestMagicLinkExtendCap:
    """The cap-enforcement logic lives inside the UPDATE WHERE clause:
    `extend_count < $cap`. We exercise the three observable banner states:
    'extended', 'cap_reached', 'not_awaiting'.
    """

    @pytest.mark.asyncio
    async def test_extended_banner_when_under_cap(self, monkeypatch):
        # Token valid; UPDATE returns a new extend_count of 1; the second
        # fetchrow loads the permission row for re-render.
        rows = iter(
            [
                {"extend_count": 1},  # UPDATE returns
                {  # permission_row load
                    "tool_name": "run_command",
                    "tool_args": '{"command":"ls"}',
                    "status": "pending",
                },
            ]
        )
        db = _make_db(fetchrow=lambda *a, **kw: next(rows))
        _patch_token(monkeypatch, validated=dict(_VALID_EXTEND_TOKEN))

        resp = await thread_permissions.magic_link_extend(
            "raw-token", dependencies=_permission_dependencies(db)
        )
        body = resp.body.decode()
        assert "extended by 60 minutes" in body.lower() or "Window extended" in body
        assert resp.status_code == 200

    @pytest.mark.asyncio
    async def test_cap_reached_banner_when_update_misses(self, monkeypatch):
        # UPDATE returns None (cap blocked the WHERE clause). Then SELECT
        # reveals extend_count >= cap.
        rows = iter(
            [
                None,  # UPDATE failed (cap)
                {  # SELECT status, extend_count
                    "status": "awaiting_user",
                    "extend_count": 4,
                },
                {  # permission_row load
                    "tool_name": "run_command",
                    "tool_args": "{}",
                    "status": "pending",
                },
            ]
        )
        db = _make_db(fetchrow=lambda *a, **kw: next(rows))
        _patch_token(monkeypatch, validated=dict(_VALID_EXTEND_TOKEN))

        resp = await thread_permissions.magic_link_extend(
            "raw-token", dependencies=_permission_dependencies(db)
        )
        body = resp.body.decode()
        assert "Extend limit reached" in body
        assert "disabled" in body  # extend button disabled

    @pytest.mark.asyncio
    async def test_not_awaiting_banner_when_thread_already_active(self, monkeypatch):
        rows = iter(
            [
                None,  # UPDATE failed (not in awaiting_user)
                {  # SELECT shows thread is now 'active'
                    "status": "active",
                    "extend_count": 0,
                },
                {  # permission_row load
                    "tool_name": "run_command",
                    "tool_args": "{}",
                    "status": "pending",
                },
            ]
        )
        db = _make_db(fetchrow=lambda *a, **kw: next(rows))
        _patch_token(monkeypatch, validated=dict(_VALID_EXTEND_TOKEN))

        resp = await thread_permissions.magic_link_extend(
            "raw-token", dependencies=_permission_dependencies(db)
        )
        body = resp.body.decode()
        assert "No extend needed" in body or "already active" in body

    @pytest.mark.asyncio
    async def test_invalid_token_returns_404(self, monkeypatch):
        _patch_token(monkeypatch, validated=None)

        resp = await thread_permissions.magic_link_extend(
            "bad-token", dependencies=_permission_dependencies(_make_db())
        )
        assert resp.status_code == 404

    @pytest.mark.asyncio
    async def test_update_is_fenced_by_the_cap_read_at_call_time(self, monkeypatch):
        """The bump is one CAS UPDATE whose WHERE clause carries the cap, bound
        from ``magic_link_pages.MAGIC_EXTEND_CAP`` as read per request."""
        monkeypatch.setattr(magic_link_pages, "MAGIC_EXTEND_CAP", 3)
        rows = iter(
            [
                {"extend_count": 1},
                {
                    "tool_name": "run_command",
                    "tool_args": "{}",
                    "status": "pending",
                },
            ]
        )
        db = _make_db(fetchrow=lambda *a, **kw: next(rows))
        _patch_token(monkeypatch, validated=dict(_VALID_EXTEND_TOKEN))

        resp = await thread_permissions.magic_link_extend(
            "raw-token", dependencies=_permission_dependencies(db)
        )

        update = db._fake_conn.fetchrow.await_args_list[0]
        update_sql = " ".join(update.args[0].split())
        assert update_sql.startswith("UPDATE threads")
        assert "status = 'awaiting_user'" in update_sql
        assert "extend_count < $2" in update_sql
        assert update.args[1:] == ("thread-abc", 3)
        assert "2 extends remaining" in resp.body.decode()


class TestMagicLinkNeverConsumesOutsidePost:
    """Only POST /magic/approve consumes the single-use token. GET is what
    email link previewers prefetch; extend is "still reviewing". Either one
    consuming would burn the approval before the human can click it."""

    @pytest.mark.asyncio
    async def test_get_renders_the_confirmation_without_consuming(self, monkeypatch):
        db = _make_db(
            fetchrow={
                "id": "appr-1",
                "tool_name": "run_command",
                "tool_args": "{}",
                "status": "pending",
            }
        )
        notifications = _patch_token(
            monkeypatch,
            validated={"id": "tok-1", "approval_id": "appr-1"},
            consumed={"approval_id": "appr-1"},
        )

        resp = await thread_permissions.magic_link_get(
            "raw-token", dependencies=_permission_dependencies(db)
        )

        assert resp.status_code == 200
        assert 'action="/magic/approve/raw-token"' in resp.body.decode()
        notifications.consume_magic_link.assert_not_awaited()
        for call in db._fake_conn.fetchrow.await_args_list:
            assert call.args[0].lstrip().startswith("SELECT")

    @pytest.mark.asyncio
    async def test_extend_bumps_the_window_without_consuming(self, monkeypatch):
        rows = iter(
            [
                {"extend_count": 1},
                {
                    "tool_name": "run_command",
                    "tool_args": "{}",
                    "status": "pending",
                },
            ]
        )
        db = _make_db(fetchrow=lambda *a, **kw: next(rows))
        notifications = _patch_token(
            monkeypatch,
            validated=dict(_VALID_EXTEND_TOKEN),
            consumed={"approval_id": "appr-1"},
        )

        resp = await thread_permissions.magic_link_extend(
            "raw-token", dependencies=_permission_dependencies(db)
        )

        assert resp.status_code == 200
        notifications.consume_magic_link.assert_not_awaited()


# ===========================================================================
# Section 5 — Magic-link approve: suspended-thread wake task
# ===========================================================================
#
# magic_link_post fires a fire-and-forget task that restores the
# workspace if it's suspended. We test the wake body
# (session_attention.wake_after_permission_decision) directly because the
# full POST handler depends on the consume CAS path already covered by
# Phase 4 tests. ensure_session_workspace is a module-level name looked up in
# session_attention at call time.


class TestPhase5WakeIfSuspended:
    @pytest.fixture(autouse=True)
    def _ensure(self, monkeypatch):
        self.ensure_workspace = AsyncMock(return_value=None)
        monkeypatch.setattr(
            session_attention, "ensure_session_workspace", self.ensure_workspace
        )

    @staticmethod
    def _stateless_thread(
        backend: str,
        *,
        status: str = "suspended",
        lane: str = "stateless",
        agent_id=None,
    ):
        metadata = {
            "config_override": {
                "workspace": {"backend": backend},
                "officer": {"enabled": False, "conference": False},
            }
        }
        if backend == "sandbox":
            metadata["workspace_container"] = {
                "status": "suspended",
                "provisioner": "k8s",
            }
        return {
            "id": "thread-abc",
            "execution_lane": lane,
            "agent_id": agent_id,
            "status": status,
            "metadata": metadata,
        }

    @staticmethod
    def _stateless_db(thread, queue, *, decision="approved", update="thread-abc"):
        def fetchrow(sql, *_args):
            if "FROM threads" in sql:
                return thread
            if "FROM run_queue" in sql:
                return queue
            raise AssertionError(f"unexpected fetchrow SQL: {sql}")

        def fetchval(sql, *_args):
            if "FROM thread_permission_requests" in sql:
                return decision
            if "UPDATE threads" in sql:
                return update
            raise AssertionError(f"unexpected fetchval SQL: {sql}")

        inner = _make_db(fetchrow=fetchrow, fetchval=fetchval)
        db = MagicMock()
        db.get_thread = AsyncMock(return_value=thread)
        db.acquire = inner.acquire
        return db, inner

    @pytest.mark.asyncio
    async def test_magic_post_carries_exact_permission_fence(self, monkeypatch):
        permission_row = {
            "id": "permission-1",
            "status": "approved",
            "tool_call_id": "tool-call-1",
            "tool_name": "run_command",
            "thread_id": "thread-abc",
        }
        db = _make_db(fetchrow=permission_row)
        _patch_token(
            monkeypatch,
            validated={
                "id": "token-row-1",
                "approval_id": "permission-1",
                "intended_decision": "approved",
            },
            consumed={
                "approval_id": "permission-1",
                "user_id": "user-1",
            },
        )
        wake = AsyncMock()

        response = await thread_permissions.magic_link_post(
            "raw-token", dependencies=_permission_dependencies(db, wake=wake)
        )
        await asyncio.sleep(0)

        assert response.status_code == 200
        wake.assert_awaited_once_with(
            "thread-abc", permission_request_id="permission-1"
        )

    def test_application_wake_is_the_attention_owner_on_its_own_store(
        self, monkeypatch
    ):
        """The POST's wake is the application's composition of
        ``session_attention.wake_after_permission_decision`` over its own
        attention collaborators, rebuilt from current state per request."""
        import orchestrator.main as om

        store = MagicMock()
        monkeypatch.setattr(om.app.state.resources, "postgres_db", store)

        wake = transport_composition.thread_permission_dependencies(
            om.app.state.resources
        ).wake_after_permission_decision

        assert wake.func is session_attention.wake_after_permission_decision
        attention = wake.keywords["dependencies"]
        assert isinstance(attention, SessionAttentionDependencies)
        assert attention.store is store

    @pytest.mark.asyncio
    @pytest.mark.parametrize("backend", ["sandbox", "virtual", "none"])
    @pytest.mark.parametrize("decision", ["approved", "denied"])
    async def test_stateless_wake_is_queue_owned_and_topology_neutral(
        self, backend, decision
    ):
        thread = self._stateless_thread(backend)
        queue = {"state": "leased", "input_seq": 12, "consumed_seq": 11}
        db, inner = self._stateless_db(thread, queue, decision=decision)
        prov = MagicMock()
        prov.create_agent_pod = AsyncMock(return_value=True)
        dependencies = _attention_dependencies(
            store=db,
            workspace_suspension=MagicMock(),
            container_provisioner=MagicMock(),
            persistent_provisioner=prov,
        )

        await session_attention.wake_after_permission_decision(
            "thread-abc",
            permission_request_id="permission-1",
            dependencies=dependencies,
        )

        self.ensure_workspace.assert_awaited_once_with(
            "thread-abc",
            db=db,
            provisioner=dependencies.container_provisioner,
            suspension=dependencies.workspace_suspension,
        )
        prov.create_agent_pod.assert_not_awaited()
        calls = inner._fake_conn.fetchrow.await_args_list
        assert "FROM threads" in calls[0].args[0]
        assert "FOR UPDATE" in calls[0].args[0]
        assert "FROM run_queue" in calls[1].args[0]
        assert "FOR UPDATE" in calls[1].args[0]
        assert not any(
            "UPDATE run_queue" in call.args[0]
            for call in inner._fake_conn.fetchval.await_args_list
        )
        update_sql = next(
            call.args[0]
            for call in inner._fake_conn.fetchval.await_args_list
            if "UPDATE threads" in call.args[0]
        )
        assert "execution_lane = $2" in update_sql
        assert "agent_id IS NULL" in update_sql
        assert "control_admission_agent_id = NULL" in update_sql

    @pytest.mark.asyncio
    async def test_stateless_wake_permission_fence_is_the_exact_decided_row(self):
        thread = self._stateless_thread("virtual")
        queue = {"state": "queued", "input_seq": 12, "consumed_seq": 11}
        db, inner = self._stateless_db(thread, queue)

        await session_attention.wake_after_permission_decision(
            "thread-abc",
            permission_request_id="permission-1",
            dependencies=_attention_dependencies(store=db),
        )

        fence = next(
            call
            for call in inner._fake_conn.fetchval.await_args_list
            if "FROM thread_permission_requests" in call.args[0]
        )
        fence_sql = " ".join(fence.args[0].split())
        assert "id = $2::uuid" in fence_sql
        assert "thread_id = $1::uuid" in fence_sql
        assert "status IN ('approved', 'denied')" in fence_sql
        assert fence.args[1:] == ("thread-abc", "permission-1")
        self.ensure_workspace.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("queue", "decision"),
        [
            ({"state": "done", "input_seq": 12, "consumed_seq": 12}, "approved"),
            ({"state": "parked", "input_seq": 12, "consumed_seq": 11}, "approved"),
            (None, "approved"),
            ({"state": "queued", "input_seq": 12, "consumed_seq": 11}, None),
        ],
    )
    async def test_stateless_wake_fences_stale_queue_or_permission(
        self, queue, decision
    ):
        thread = self._stateless_thread("virtual")
        db, inner = self._stateless_db(thread, queue, decision=decision)
        prov = MagicMock()
        prov.create_agent_pod = AsyncMock()

        await session_attention.wake_after_permission_decision(
            "thread-abc",
            permission_request_id="permission-1",
            dependencies=_attention_dependencies(store=db, persistent_provisioner=prov),
        )

        self.ensure_workspace.assert_not_awaited()
        prov.create_agent_pod.assert_not_awaited()
        assert not any(
            "UPDATE threads" in call.args[0]
            for call in inner._fake_conn.fetchval.await_args_list
        )

    @pytest.mark.asyncio
    async def test_stateless_wake_refuses_lane_flip_under_thread_lock(self):
        initial = self._stateless_thread("virtual")
        locked = self._stateless_thread("virtual", lane="pinned")
        db, inner = self._stateless_db(
            locked,
            {"state": "queued", "input_seq": 12, "consumed_seq": 11},
        )
        db.get_thread = AsyncMock(return_value=initial)
        prov = MagicMock()
        prov.create_agent_pod = AsyncMock()

        await session_attention.wake_after_permission_decision(
            "thread-abc",
            permission_request_id="permission-1",
            dependencies=_attention_dependencies(store=db, persistent_provisioner=prov),
        )

        self.ensure_workspace.assert_not_awaited()
        prov.create_agent_pod.assert_not_awaited()
        assert len(inner._fake_conn.fetchrow.await_args_list) == 1

    @pytest.mark.asyncio
    async def test_stateless_wake_refuses_unfenced_direct_call(self):
        thread = self._stateless_thread("none")
        db, inner = self._stateless_db(
            thread,
            {"state": "queued", "input_seq": 12, "consumed_seq": 11},
        )

        await session_attention.wake_after_permission_decision(
            "thread-abc", dependencies=_attention_dependencies(store=db)
        )

        self.ensure_workspace.assert_not_awaited()
        inner._fake_conn.fetchrow.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_stateless_officer_drift_stays_on_pinned_wake_plane(self):
        thread = self._stateless_thread("none")
        thread["metadata"]["config_override"]["officer"]["enabled"] = True
        db, inner = self._stateless_db(
            thread,
            {"state": "queued", "input_seq": 12, "consumed_seq": 11},
        )
        prov = MagicMock()
        prov.create_agent_pod = AsyncMock()

        await session_attention.wake_after_permission_decision(
            "thread-abc",
            permission_request_id="permission-1",
            dependencies=_attention_dependencies(store=db, persistent_provisioner=prov),
        )

        self.ensure_workspace.assert_not_awaited()
        prov.create_agent_pod.assert_not_awaited()
        assert len(inner._fake_conn.fetchrow.await_args_list) == 1

    @pytest.mark.asyncio
    async def test_restores_when_workspace_suspended(self):
        thread = _stale_pinned_runtime_row()
        thread.update(
            {
                "status": "suspended",
                "agent_id": None,
                "runtime_attach_token": None,
                "config_name": "persistent_defaults",
                "metadata": {"workspace_container": {"status": "suspended"}},
            }
        )
        thread_id = str(thread["id"])
        db = MagicMock()
        db.get_thread = AsyncMock(return_value=thread)
        db_inner = _make_db(fetchval=thread_id)
        db.acquire = db_inner.acquire

        svc = MagicMock()
        svc.is_enabled = True
        self.ensure_workspace.return_value = MagicMock(outcome=EnsureOutcome.READY)

        prov = MagicMock()
        prov.create_agent_pod = AsyncMock(return_value=MagicMock(usable=True))
        dependencies = _attention_dependencies(
            store=db, workspace_suspension=svc, persistent_provisioner=prov
        )

        await session_attention.wake_after_permission_decision(
            thread_id, dependencies=dependencies
        )
        # Give the inner create_task room.
        await asyncio.sleep(0)

        self.ensure_workspace.assert_awaited_once_with(
            thread_id,
            db=db,
            provisioner=dependencies.container_provisioner,
            suspension=svc,
            expected_runtime_generation=str(thread["runtime_generation"]),
        )
        prov.create_agent_pod.assert_awaited_once_with(
            thread_id,
            config_name="session_base",
            expected_runtime_generation=str(thread["runtime_generation"]),
        )
        wake_sql = " ".join(db_inner._fake_conn.fetchval.await_args.args[0].split())
        assert "WHEN 'suspended' THEN 'created' ELSE 'active' END" in wake_sql
        assert "runtime_generation=$2::uuid" in wake_sql
        assert "runtime_retirement_token IS NULL" in wake_sql
        assert "control_admission_agent_id = NULL" in wake_sql

    @pytest.mark.asyncio
    async def test_skips_when_workspace_not_suspended(self):
        thread = _stale_pinned_runtime_row()
        thread.update(
            {
                "status": "active",
                "metadata": {"workspace_container": {"status": "ready"}},
            }
        )
        thread_id = str(thread["id"])
        db = MagicMock()
        db.get_thread = AsyncMock(return_value=thread)
        db_inner = _make_db()
        db.acquire = db_inner.acquire

        svc = MagicMock()
        svc.is_enabled = True

        prov = MagicMock()
        prov.create_agent_pod = AsyncMock()

        await session_attention.wake_after_permission_decision(
            thread_id,
            dependencies=_attention_dependencies(
                store=db, workspace_suspension=svc, persistent_provisioner=prov
            ),
        )
        await asyncio.sleep(0)

        self.ensure_workspace.assert_not_awaited()
        # agent_id is already bound; no need to re-create.
        prov.create_agent_pod.assert_not_called()

    @pytest.mark.asyncio
    async def test_handles_missing_thread_gracefully(self):
        db = MagicMock()
        db.get_thread = AsyncMock(return_value=None)
        db.acquire = _make_db().acquire

        # Should not raise.
        await session_attention.wake_after_permission_decision(
            "missing-thread",
            dependencies=_attention_dependencies(
                store=db,
                workspace_suspension=MagicMock(),
                persistent_provisioner=MagicMock(),
            ),
        )
