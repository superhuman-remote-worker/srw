"""Tests for the pod workspace-recovery arm (probe / counter reset / no-leak).

knowledge-base/knowledge/issues/maxsessions_parallel_tools_false_workspace_death.md (slice D):

1. Proof before punch — on a ``workspace_unavailable`` report the orchestrator
   TCP-probes the workspace sshd. Neither a listening pod nor a silent one is
   deleted (the report still leaves command effects unknown), only held for
   explicit Resume; a silent one is cleaned up when the cluster proves that it
   is over. The attempts counter still increments either way so a report-loop
   stays bounded.
2. Counter reset — a handled completion that is not ``workspace_unavailable``
   resets ``recovery_attempts`` (one recovered blip must not poison the job).
3. Exhaustion preserves work under an explicit Resume hold. Retry count alone
   does not authorize deleting the Pod, PVC, or checkpoints.
"""

import asyncio
import socket
from unittest.mock import AsyncMock, MagicMock

import pytest

from orchestrator.services.completion import (  # noqa: E402
    handle_pod_workspace_recovery,
    probe_workspace_ssh,
    should_persist_completion_freeze,
    should_reset_recovery_counter,
)


# =============================================================================
# probe_workspace_ssh
# =============================================================================


class TestProbeWorkspaceSsh:
    @pytest.mark.asyncio
    async def test_listening_port_probes_true(self):
        server = await asyncio.start_server(
            lambda r, w: w.close(), host="127.0.0.1", port=0
        )
        port = server.sockets[0].getsockname()[1]
        try:
            assert await probe_workspace_ssh("127.0.0.1", port) is True
        finally:
            server.close()
            await server.wait_closed()

    @pytest.mark.asyncio
    async def test_closed_port_probes_false(self):
        # Bind-then-close to find a port that is definitely not listening.
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        assert await probe_workspace_ssh("127.0.0.1", port) is False

    @pytest.mark.asyncio
    async def test_unroutable_host_times_out_false(self):
        assert await probe_workspace_ssh("10.255.255.1", 30022, timeout=0.2) is False


# =============================================================================
# should_reset_recovery_counter
# =============================================================================


class TestShouldResetRecoveryCounter:
    def test_resets_after_clean_completion(self):
        assert should_reset_recovery_counter({"recovery_attempts": 2}, None) is True

    def test_resets_after_ordinary_job_error(self):
        assert (
            should_reset_recovery_counter(
                {"recovery_attempts": 1}, {"type": "job_error", "message": "boom"}
            )
            is True
        )

    def test_does_not_reset_on_workspace_unavailable(self):
        assert (
            should_reset_recovery_counter(
                {"recovery_attempts": 1},
                {"type": "workspace_unavailable", "message": "ssh"},
            )
            is False
        )

    def test_no_reset_needed_at_zero(self):
        assert should_reset_recovery_counter({}, None) is False
        assert should_reset_recovery_counter({"recovery_attempts": 0}, None) is False


# =============================================================================
# handle_pod_workspace_recovery
# Dead-probe contracts are exercised through real SQL and cleanup authority in
# test_container_dead_probe_recovery_real_postgres and
# test_container_recovery_cleanup_real_postgres.
# =============================================================================


def _make_deps(*, pod_alive: bool, pause_ok: bool = True):
    db = AsyncMock()
    db.pause_job_shed_freeze.return_value = pause_ok
    delete_workspace = AsyncMock()
    delete_workspace.return_value = True
    trigger_dispatch = MagicMock()

    async def probe(_host, _port, timeout=3.0):
        return pod_alive

    return db, delete_workspace, trigger_dispatch, probe


def _job(attempts: int = 0) -> dict:
    ctx = {
        "host": "workspace-aaaa.svc.cluster.local",
        "port": 30022,
        "status": "ready",
        "pod_ip": "10.42.0.1",
        "_runtime_incarnation": "55555555-5555-4555-8555-555555555555",
    }
    if attempts:
        ctx["recovery_attempts"] = attempts
    return {
        "id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        "context": {"workspace_container": ctx},
    }


_ERROR = {"type": "workspace_unavailable", "message": "SSH command failed"}


class TestHandlePodWorkspaceRecovery:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            _ERROR,
            # A disk-full report on a retired runtime has no volume to grow.
            {
                "type": "workspace_unavailable",
                "reason": "workspace_disk_full",
                "disk": {"size_bytes": 1, "used_bytes": 1, "available_bytes": 0},
            },
        ],
    )
    async def test_retired_runtime_holds_without_probe_or_cleanup(self, error):
        """T8: the reconciler retired the Pod first; the report only holds."""

        db, delete_workspace, trigger_dispatch, _ = _make_deps(pod_alive=False)
        probe = AsyncMock(side_effect=AssertionError("a retired runtime is not probed"))
        grow = AsyncMock(side_effect=AssertionError("a retired runtime is not grown"))
        job = _job(attempts=1)
        job["context"]["workspace_container"]["status"] = "deleted"
        held = {"new_status": "paused", "held_for_resume": True, "paused": True}
        db.hold_retired_workspace_recovery.return_value = held

        result = await handle_pod_workspace_recovery(
            job,
            job["id"],
            error,
            db=db,
            delete_workspace=delete_workspace,
            trigger_dispatch=trigger_dispatch,
            probe=probe,
            grow_workspace_volume=grow,
            completion_command_id="44444444-4444-4444-8444-444444444444",
            completion_finalizing_by="owner-a",
        )

        assert result == held
        db.hold_retired_workspace_recovery.assert_awaited_once()
        kwargs = db.hold_retired_workspace_recovery.await_args.kwargs
        assert kwargs["expected_workspace"] is job["context"]["workspace_container"]
        assert kwargs["completion_command_id"] == "44444444-4444-4444-8444-444444444444"
        probe.assert_not_awaited()
        grow.assert_not_awaited()
        delete_workspace.assert_not_awaited()
        trigger_dispatch.assert_not_called()
        db.prepare_dead_workspace_recovery.assert_not_awaited()
        db.hold_unavailable_workspace_recovery.assert_not_awaited()
        db.hold_exhausted_workspace_recovery.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_retired_runtime_past_the_cap_takes_the_exhausted_hold(self):
        db, delete_workspace, trigger_dispatch, _ = _make_deps(pod_alive=False)
        probe = AsyncMock(side_effect=AssertionError("a retired runtime is not probed"))
        job = _job(attempts=3)
        job["context"]["workspace_container"]["status"] = "deleted"
        held = {"new_status": "paused", "held_for_resume": True, "paused": True}
        db.hold_exhausted_workspace_recovery.return_value = held

        result = await handle_pod_workspace_recovery(
            job,
            job["id"],
            _ERROR,
            db=db,
            delete_workspace=delete_workspace,
            trigger_dispatch=trigger_dispatch,
            probe=probe,
        )

        assert result == held
        db.hold_retired_workspace_recovery.assert_not_awaited()
        probe.assert_not_awaited()
        delete_workspace.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "lane,command_id,raises",
        [
            ("stateless", "44444444-4444-4444-8444-444444444444", True),
            ("pinned", "44444444-4444-4444-8444-444444444444", True),
            ("pinned", None, False),
        ],
    )
    async def test_refused_retired_hold_raises_for_owned_reports(
        self, lane, command_id, raises
    ):
        db, delete_workspace, trigger_dispatch, probe = _make_deps(pod_alive=False)
        job = _job()
        job["execution_lane"] = lane
        job["context"]["workspace_container"]["status"] = "deleted"
        db.hold_retired_workspace_recovery.return_value = None

        call = handle_pod_workspace_recovery(
            job,
            job["id"],
            _ERROR,
            db=db,
            delete_workspace=delete_workspace,
            trigger_dispatch=trigger_dispatch,
            probe=probe,
            completion_command_id=command_id,
            completion_finalizing_by="owner-a" if command_id else None,
        )
        if raises:
            with pytest.raises(RuntimeError, match="retired-runtime disposition"):
                await call
        else:
            result = await call
            assert result["paused"] is False
        delete_workspace.assert_not_awaited()
        trigger_dispatch.assert_not_called()

    @pytest.mark.asyncio
    async def test_live_pod_is_not_deleted(self):
        db, delete_workspace, trigger_dispatch, probe = _make_deps(pod_alive=True)
        job = _job()
        held = {
            "new_status": "paused",
            "held_for_resume": True,
            "cleanup_pending": False,
        }
        db.hold_unavailable_workspace_recovery.return_value = held

        result = await handle_pod_workspace_recovery(
            job,
            job["id"],
            _ERROR,
            db=db,
            delete_workspace=delete_workspace,
            trigger_dispatch=trigger_dispatch,
            probe=probe,
        )

        delete_workspace.assert_not_awaited()
        assert result == held
        assert (
            db.hold_unavailable_workspace_recovery.await_args.kwargs["answers"] is True
        )
        db.merge_workspace_container_context.assert_not_awaited()
        db.pause_job_shed_freeze.assert_not_awaited()
        trigger_dispatch.assert_not_called()

    @staticmethod
    async def _silent_port(monkeypatch, looks):
        """The port does not answer; ``looks``: what the cluster says each time."""
        slept = AsyncMock()
        monkeypatch.setattr("orchestrator.services.completion.asyncio.sleep", slept)
        db, delete_workspace, trigger_dispatch, probe = _make_deps(pod_alive=False)
        db.hold_unavailable_workspace_recovery.return_value = {"held": "not known"}
        db.prepare_dead_workspace_recovery.return_value = {"held": "over"}
        has_ended = None if looks is None else AsyncMock(side_effect=looks)
        job = _job()
        result = await handle_pod_workspace_recovery(
            job,
            job["id"],
            _ERROR,
            db=db,
            delete_workspace=delete_workspace,
            trigger_dispatch=trigger_dispatch,
            probe=probe,
            workspace_has_ended=has_ended,
        )
        delete_workspace.assert_not_awaited()
        trigger_dispatch.assert_not_called()
        return result, db, has_ended, [call.args[0] for call in slept.await_args_list]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "looks,asked",
        [
            # The Pod runs at every look: nothing proves that it is over.
            ([False, False, False], 3),
            # The cluster gave no answer: the looking ends there.
            ([None], 1),
            ([False, None], 2),
            (None, 0),
        ],
    )
    async def test_a_silent_port_alone_admits_no_cleanup(
        self, monkeypatch, looks, asked
    ):
        result, db, has_ended, slept = await self._silent_port(monkeypatch, looks)

        assert result == {"held": "not known"}
        assert (has_ended.await_count if has_ended else 0) == asked
        assert slept == [0, 2, 3][:asked]
        assert (
            db.hold_unavailable_workspace_recovery.await_args.kwargs["answers"] is False
        )
        db.prepare_dead_workspace_recovery.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("looks", [[True], [False, True], [False, False, True]])
    async def test_a_silent_port_and_a_proven_end_take_the_dead_arm(
        self, monkeypatch, looks
    ):
        result, db, has_ended, _ = await self._silent_port(monkeypatch, looks)

        assert result == {"held": "over"}
        assert has_ended.await_count == len(looks)
        db.prepare_dead_workspace_recovery.assert_awaited_once()
        db.hold_unavailable_workspace_recovery.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_durable_reconciled_cleanup_failure_remains_retryable(self):
        db, delete_workspace, trigger_dispatch, probe = _make_deps(pod_alive=False)
        delete_workspace.side_effect = RuntimeError("kubernetes unavailable")
        command_id = "44444444-4444-4444-8444-444444444444"
        job = _job(attempts=4)
        job["context"]["workspace_container"].update(
            {
                "recovery_completion_command_id": command_id,
                "recovery_completion_outcome": {
                    "status": "handled",
                    "job_id": job["id"],
                    "new_status": "failed",
                    "actions": ["failed loud"],
                },
            }
        )

        with pytest.raises(RuntimeError, match="kubernetes unavailable"):
            await handle_pod_workspace_recovery(
                job,
                job["id"],
                _ERROR,
                db=db,
                delete_workspace=delete_workspace,
                trigger_dispatch=trigger_dispatch,
                probe=probe,
                completion_command_id=command_id,
                completion_finalizing_by="owner-b",
            )

        db.merge_workspace_container_context.assert_not_awaited()
        db.pause_job_shed_freeze.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_exhausted_cap_retains_workspace_under_explicit_resume_hold(self):
        db, delete_workspace, trigger_dispatch, probe = _make_deps(pod_alive=True)
        job = _job(attempts=3)
        held = {"new_status": "paused", "held_for_resume": True, "paused": True}
        db.hold_exhausted_workspace_recovery.return_value = held
        result = await handle_pod_workspace_recovery(
            job,
            job["id"],
            _ERROR,
            db=db,
            delete_workspace=delete_workspace,
            trigger_dispatch=trigger_dispatch,
            probe=probe,
        )
        assert result == held
        delete_workspace.assert_not_awaited()
        trigger_dispatch.assert_not_called()
        db.update_job_status.assert_not_awaited()
        db.pause_job_shed_freeze.assert_not_awaited()
        db.hold_exhausted_workspace_recovery.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_durable_recovery_reconciles_atomic_disposition_without_reprobe(self):
        db, delete_workspace, trigger_dispatch, probe = _make_deps(pod_alive=False)
        command_id = "44444444-4444-4444-8444-444444444444"
        outcome = {
            "status": "handled",
            "job_id": _job()["id"],
            "new_status": "paused",
            "paused": True,
            "actions": ["workspace recovery: reconciled"],
        }
        job = _job(attempts=2)
        job["context"]["workspace_container"].update(
            {
                "recovery_completion_command_id": command_id,
                "recovery_completion_outcome": outcome,
            }
        )

        assert (
            await handle_pod_workspace_recovery(
                job,
                job["id"],
                _ERROR,
                db=db,
                delete_workspace=delete_workspace,
                trigger_dispatch=trigger_dispatch,
                probe=probe,
                completion_command_id=command_id,
                completion_finalizing_by="owner-b",
            )
            == outcome
        )
        db.merge_workspace_container_context.assert_not_awaited()
        db.pause_job_shed_freeze.assert_not_awaited()
        delete_workspace.assert_not_awaited()
        trigger_dispatch.assert_called_once()

    @pytest.mark.asyncio
    async def test_durable_recovery_reconciles_pending_exact_uid_delete(self):
        db, delete_workspace, trigger_dispatch, probe = _make_deps(pod_alive=False)
        command_id = "44444444-4444-4444-8444-444444444444"
        outcome = {
            "status": "handled",
            "job_id": _job()["id"],
            "new_status": "paused",
            "paused": True,
            "actions": ["workspace recovery: reconciled"],
        }
        job = _job(attempts=2)
        job["context"]["workspace_container"].update(
            {
                "recovery_completion_command_id": command_id,
                "recovery_completion_outcome": outcome,
                "recovery_delete_pending": True,
            }
        )

        assert (
            await handle_pod_workspace_recovery(
                job,
                job["id"],
                _ERROR,
                db=db,
                delete_workspace=delete_workspace,
                trigger_dispatch=trigger_dispatch,
                probe=probe,
                completion_command_id=command_id,
                completion_finalizing_by="owner-b",
            )
            == outcome
        )
        delete_workspace.assert_awaited_once_with(job["id"])
        db.merge_workspace_container_context.assert_awaited_once_with(
            job["id"],
            {"recovery_delete_pending": False},
            completion_command_id=command_id,
            completion_finalizing_by="owner-b",
        )
        db.pause_job_shed_freeze.assert_not_awaited()
        trigger_dispatch.assert_called_once()


# =============================================================================
# should_persist_completion_freeze
# =============================================================================


class TestShouldPersistCompletionFreeze:
    """A workspace_unavailable completion can only ECHO a stale freeze."""

    def test_workspace_unavailable_blocks_persist(self):
        result = {
            "error": {"type": "workspace_unavailable", "message": "gone"},
            "freeze_data": {"freeze_type": "job_complete"},
        }
        assert should_persist_completion_freeze(result) is False

    def test_no_error_persists(self):
        assert (
            should_persist_completion_freeze(
                {"freeze_data": {"freeze_type": "phase_boundary"}}
            )
            is True
        )

    def test_other_error_type_still_persists(self):
        """An llm_outage-style freeze on an errored completion is genuine."""
        result = {
            "error": {"type": "llm_outage", "message": "provider down"},
            "freeze_data": {"freeze_type": "llm_outage"},
        }
        assert should_persist_completion_freeze(result) is True

    def test_non_dict_error_persists(self):
        assert should_persist_completion_freeze({"error": "boom"}) is True
