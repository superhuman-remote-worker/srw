"""Agent-state reconciliation sweep and durable pinned-retirement retries.

R1.B11 home of the stale-agent detector that used to live in
``orchestrator.main``. The application owns task creation, leader gating
(``run_when_leader``), cadence ownership and shutdown; the bodies here receive
every stateful collaborator explicitly through
:class:`StaleAgentDetectorDependencies` and never reach back into application
globals.

Two bodies travelled with the detector because only its step 3/3b/3d call
them: :func:`retire_orphaned_pinned_runtime` (an offline incarnation through
the normal pinned End funnel) and :func:`retry_pending_pinned_retirement` (an
exact durable retirement whose local actor disappeared).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from fastapi import HTTPException

from orchestrator.services.session_vm_final_save import (
    SessionVMSaveDue,
    files_were_given_up,
    accepted_deletes,
)
from orchestrator.services.session_wake import (
    kick_event_drain as _kick_officer_event_drain,
    notify_all_officers,
    notify_owning_officers,
)
from orchestrator.services.snapshot_service import SNAPSHOT_LIMIT_FACTOR
from orchestrator.services.thread_retirement import SessionFilesLost

logger = logging.getLogger(__name__)

__all__ = [
    "PINNED_RETIREMENT_PREFLIGHT_GRACE_SECONDS",
    "PINNED_RETIREMENT_PROVEN_RETRY_GRACE_SECONDS",
    "PINNED_RETIREMENT_RETRY_GRACE_SECONDS",
    "PINNED_RETIREMENT_TERMINAL_PROBE_GRACE_SECONDS",
    "StaleAgentDetectorDependencies",
    "retire_orphaned_pinned_runtime",
    "retry_pending_pinned_retirement",
    "stale_agent_detector",
]

# Unmarked pinned retirement is retried after the exact local agent is
# absent/offline and this grace has elapsed. Exact VM local-drain handoffs
# permit immediate actuation. This grace is deliberately longer than
# ordinary local teardown: a live runtime owns memory/git/event-writer drain
# after Begin and before its final settlement request.
PINNED_RETIREMENT_RETRY_GRACE_SECONDS = max(
    0, int(os.environ.get("PINNED_RETIREMENT_RETRY_GRACE_SECONDS", "900"))
)
PINNED_RETIREMENT_PREFLIGHT_GRACE_SECONDS = max(
    1, int(os.environ.get("PINNED_RETIREMENT_PREFLIGHT_GRACE_SECONDS", "300"))
)
# Once the exact agent's local-quiescence receipt exists, or a permanent
# delete follows a same-generation soft settlement, no live drain remains for
# the grace above to wait out. Such a row is only the orchestrator-side
# "owner/reconciler retry" of the exit handoff; this short grace keeps the
# sweep from racing the request that is still finishing it.
PINNED_RETIREMENT_PROVEN_RETRY_GRACE_SECONDS = max(
    0, int(os.environ.get("PINNED_RETIREMENT_PROVEN_RETRY_GRACE_SECONDS", "60"))
)
# This nominates an API read, never a destructive effect. A dead protected
# actor cannot write its own ACK; an offline hint alone proves nothing.
PINNED_RETIREMENT_TERMINAL_PROBE_GRACE_SECONDS = max(
    0, int(os.environ.get("PINNED_RETIREMENT_TERMINAL_PROBE_GRACE_SECONDS", "60"))
)

# This additional sweep may finish several acknowledged Ends, but never
# monopolizes the detector while an external business effect remains held.
# An End that still has to stop the shell or read the home folder runs beside
# it, without this limit (``_StatelessEndSnapshots``).
STATELESS_END_SETTLEMENT_SWEEP_SECONDS = 5.0
# Exact retirement handoffs need prompt remote-cleanup observation and final
# settlement. The same tracked detector owns these retries between full scans;
# this cadence is not a deadline or permission to cancel an external actuator.
PINNED_RETIREMENT_POLL_SECONDS = 5.0
# The End of a Session may read the whole home folder of its VM, or of its Pod. A
# pass waits this long for one, and then it goes on beside the sweeps (``_VMEnds``,
# ``_PodEnds``).
VM_END_WAIT_SECONDS = 10.0
VM_ENDS_AT_ONCE = 4
# An End that waits for its VM can wait for days, and each look asks the cluster.
HELD_VM_END_PAUSE_SECONDS = 60.0


@dataclass(frozen=True, slots=True)
class StaleAgentDetectorDependencies:
    """Collaborators the application hands the detector for one task tenure."""

    #: The application's Postgres store (``main.postgres_db``).
    store: Any
    agent_provisioner: Any
    docker_provisioner: Any
    #: Read backend for the strict audit fingerprint used by lease recovery.
    audit_reader: Any
    completion_commands_enabled: bool
    #: Fire-and-forget dispatcher kick (leader-gated by the application).
    trigger_dispatch: Callable[[], None]
    #: Request-independent attach-abort successor scheduler.
    schedule_attach_abort_successor: Callable[..., Any]
    #: Provider of the composed thread retirement operations
    #: (``end_thread_flow``); called at each use, as main's composer was.
    thread_retirement_operations: Callable[[], Any]
    #: Provider of the composed ``PinnedRetirementOperations``
    #: (``retirement_context_runtime_exposed``,
    #: ``retirement_has_exact_local_quiescence``,
    #: ``recover_captured_process_zero``); called at each use.
    pinned_retirement_operations: Callable[[], Any]


async def retire_orphaned_pinned_runtime(
    candidate: Mapping[str, Any], *, dependencies: StaleAgentDetectorDependencies
) -> bool:
    """Retire one offline incarnation through the normal pinned End funnel.

    The candidate is a read-only hint. ``begin_pinned_thread_retirement``
    rechecks the exact generation, agent, attach attempt and offline state in
    its row transaction before closing admission. A recovered/rebound agent is
    therefore preserved even when it changes immediately after the sweep.
    """

    thread_id = str(candidate.get("id") or "")
    generation = str(candidate.get("runtime_generation") or "")
    agent_id = str(candidate.get("agent_id") or "")
    attach_token = (
        str(candidate.get("runtime_attach_token"))
        if candidate.get("runtime_attach_token") is not None
        else None
    )
    if not thread_id or not generation or not agent_id:
        return False
    if _offline_retirement_backed_off(thread_id, generation):
        return False
    # One that sleeps already cannot be put to sleep again (its agent was started by a
    # version that did not wake it): it ends, with its files saved.
    settle_status: Literal["ended", "suspended"] = (
        "suspended" if candidate.get("status") == "awaiting_user" else "ended"
    )

    thread = await dependencies.store.get_thread(thread_id)
    if not isinstance(thread, Mapping):
        return False
    try:
        await dependencies.thread_retirement_operations().end_thread_flow(
            thread_id,
            dict(thread),
            permanent=False,
            force=True,
            expected_runtime_generation=generation,
            expected_agent_id=agent_id,
            expected_attach_token=attach_token,
            require_expected_agent_offline=True,
            # The runtime was lost, not ended: its interrupted foreground
            # delegations stay recoverable by the successor (parallel
            # subagents P0b; a person's End keeps cancelling them).
            retirement_cause="runtime_lost",
            settle_status=settle_status,
        )
    except HTTPException as exc:
        if exc.status_code == 409:
            _note_offline_retirement_refusal(thread_id, generation, exc.detail)
            return False
        raise
    _offline_retirement_backoff.pop((thread_id, generation), None)
    return True


# A 409 from these reasons means the runtime moved on or is about to: the
# sweep correctly leaves it alone and tries the next life on its own.
_OFFLINE_RETIREMENT_AUTHORITY_REASONS = frozenset(
    {
        "conflict",
        "authority_changed",
        "generation_changed",
        "agent_changed",
        "agent_recovered",
        "pinned_runtime_identity_mismatch",
        "active_workspace_access",
    }
)
# Retried every sweep without growing the backoff: End is mid-proof.
_OFFLINE_RETIREMENT_TRANSIENT_REASONS = frozenset({"legacy_vm_absence_pending"})
OFFLINE_RETIREMENT_REFUSAL_BACKOFF_SECONDS = (300.0, 3600.0)
# (thread, runtime generation) -> (monotonic retry time, current backoff).
# Also of Ends that could not save their home folder beside the sweep.
_offline_retirement_backoff: dict[tuple[str, str], tuple[float, float]] = {}
# (thread, runtime generation) of ended Sessions that were named as lost.
_stateless_ends_without_files: set[tuple[str, str]] = set()


def _offline_retirement_refusal_reason(detail: Any) -> tuple[str, str]:
    if isinstance(detail, Mapping):
        code = str(detail.get("code") or "conflict")
        return code, str(detail.get("reason") or code)
    return "conflict", "conflict"


def _offline_retirement_backed_off(thread_id: str, generation: str) -> bool:
    entry = _offline_retirement_backoff.get((thread_id, generation))
    return entry is not None and time.monotonic() < entry[0]


def _next_backoff(key: tuple[str, str]) -> float:
    """The seconds to wait if the attempt that is due now fails."""
    first, ceiling = OFFLINE_RETIREMENT_REFUSAL_BACKOFF_SECONDS
    previous = _offline_retirement_backoff.get(key)
    return first if previous is None else min(previous[1] * 2, ceiling)


def _back_off(key: tuple[str, str]) -> float:
    """Put the next attempt off, twice as long each time; the seconds until it."""
    delay = _next_backoff(key)
    _offline_retirement_backoff[key] = (time.monotonic() + delay, delay)
    return delay


def _may_save_for_longer(key: tuple[str, str]) -> None:
    """In the task that asks: as much longer as the wait after it would be."""
    SNAPSHOT_LIMIT_FACTOR.set(
        _next_backoff(key) / OFFLINE_RETIREMENT_REFUSAL_BACKOFF_SECONDS[0]
    )


def _put_off_without_a_snapshot(key: tuple[str, str]) -> None:
    logger.warning(
        "The End of thread %s still has no snapshot of its home folder; its "
        "workspace, if it still runs, is kept until it has one or the Session is "
        "deleted. Next attempt in %ds",
        key[0],
        int(_back_off(key)),
    )


def _note_offline_retirement_refusal(
    thread_id: str, generation: str, detail: Any
) -> None:
    code, reason = _offline_retirement_refusal_reason(detail)
    key = (thread_id, generation)
    if reason in _OFFLINE_RETIREMENT_AUTHORITY_REASONS or code in (
        _OFFLINE_RETIREMENT_AUTHORITY_REASONS
    ):
        _offline_retirement_backoff.pop(key, None)
        logger.info(
            "Offline-runtime retirement lost authority for thread %s (%s); "
            "preserving the current runtime",
            thread_id,
            reason,
        )
        return
    if reason in _OFFLINE_RETIREMENT_TRANSIENT_REASONS:
        logger.info(
            "Offline-runtime retirement for thread %s is waiting (%s)",
            thread_id,
            reason,
        )
        return
    # Begin refused this exact runtime for a reason no later sweep can lift
    # alone (a malformed or incompatible shape). Say so, then back off.
    delay = _back_off(key)
    logger.warning(
        "Offline-runtime retirement refused for thread %s (%s: %s); its agent "
        "Pod and workspace stay held until an operator resolves it. Next "
        "attempt in %ds",
        thread_id,
        code,
        reason,
        int(delay),
    )


async def retry_pending_pinned_retirement(
    candidate: Mapping[str, Any], *, dependencies: StaleAgentDetectorDependencies
) -> bool:
    """Retry exact durable retirement after actor loss or an accepted VM drain.

    Raises :class:`SessionVMSaveDue` for an End that waits for the save of its VM, or
    of its Pod."""

    context = candidate.get("runtime_retirement_context") or {}
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (TypeError, ValueError):
            return False
    if not isinstance(context, Mapping):
        return False
    thread_id = str(candidate.get("id") or "")
    generation = str(candidate.get("runtime_generation") or "")
    token = str(candidate.get("runtime_retirement_token") or "")
    settle_status = str(context.get("settle_status") or "")
    if (
        not thread_id
        or not generation
        or not token
        or settle_status
        not in {
            "ended",
            "suspended",
        }
    ):
        return False
    if str(context.get("generation") or "") != generation:
        return False
    permanent = bool(candidate.get("runtime_retirement_permanent"))
    if permanent and settle_status != "ended":
        return False
    expected_agent_id = (
        str(context.get("agent_id")) if context.get("agent_id") is not None else None
    )
    expected_attach_token = (
        str(context.get("runtime_attach_token"))
        if context.get("runtime_attach_token") is not None
        else None
    )
    thread = await dependencies.store.get_thread(thread_id)
    if not isinstance(thread, Mapping):
        return False
    marker = candidate.get("runtime_retirement_actuator_request")
    if isinstance(marker, str):
        try:
            marker = json.loads(marker)
        except (TypeError, ValueError):
            return False
    if marker is not None and not isinstance(marker, Mapping):
        return False
    runtime_exposed = (
        dependencies.pinned_retirement_operations().retirement_context_runtime_exposed(
            {
                "generation": generation,
                "token": token,
                "permanent": permanent,
                "context": context,
            }
        )
    )
    if (
        runtime_exposed
        and not dependencies.pinned_retirement_operations().retirement_has_exact_local_quiescence(
            {
                "generation": generation,
                "token": token,
                "permanent": permanent,
                "context": context,
            },
            thread,
        )
        # A same-generation soft settlement already proved this life reached
        # process zero, and admission has stayed closed since. The End funnel
        # accepts that proof for a permanent delete (it rechecks it under the
        # lifecycle lock), so the retry must not demand a second, fresh one:
        # a soft-Ended session has no captured actor left to stop and would
        # otherwise stay pending until an owner retried by hand.
        and not (
            permanent
            and await dependencies.store.pinned_thread_has_prior_soft_settlement(
                thread_id,
                runtime_generation=generation,
                retirement_token=token,
            )
        )
    ):
        actuator_requested = False
        if marker is not None:
            # Recovery's first physical effect is Pod deletion, before its
            # later lifecycle-lock reread. Revalidate the complete durable
            # tuple immediately before entering that existing actuator.
            actuator_requested = (
                await dependencies.store.current_pinned_vm_actuator_request(
                    thread_id,
                    runtime_generation=generation,
                    retirement_token=token,
                    context=context,
                    marker=marker,
                )
            )
            if not actuator_requested:
                return False
        if candidate.get("nominated_before_grace") and not actuator_requested:
            # The worklist's offline hint is not proof. Only a read-only
            # observation of this immutable captured actor can shorten the
            # live-drain grace. Recovery independently fences remote writers.
            if not await dependencies.pinned_retirement_operations().captured_agent_is_terminal(
                {
                    "generation": generation,
                    "token": token,
                    "permanent": permanent,
                    "context": context,
                }
            ):
                return False
        recovered = await dependencies.pinned_retirement_operations().recover_captured_process_zero(
            {
                "generation": generation,
                "token": token,
                "permanent": permanent,
                "context": context,
            }
        )
        if not recovered:
            logger.warning(
                "Pinned retirement crash recovery could not prove process zero "
                "for thread %s (backend %r); the durable marker stays pending",
                thread_id,
                context.get("workspace_backend"),
            )
            return False
        thread = await dependencies.store.get_thread(thread_id)
        if thread is None:
            return True
        if str(thread.get("runtime_retirement_token") or "") != token:
            return str(thread.get("status") or "") in {"ended", "suspended"}
    try:
        result = await dependencies.thread_retirement_operations().end_thread_flow(
            thread_id,
            dict(thread),
            permanent=permanent,
            force=True,
            expected_runtime_generation=generation,
            expected_agent_id=expected_agent_id,
            expected_attach_token=expected_attach_token,
            # Exact physical process zero above supersedes the lossy `offline`
            # status hint.  A token itself rejects heartbeats, so offline can
            # never be used as a quiescence proof.
            require_expected_agent_offline=False,
            settle_status=settle_status,
            local_runtime_quiesced=runtime_exposed,
        )
    except HTTPException as exc:
        if isinstance(exc.__cause__, SessionVMSaveDue):
            raise exc.__cause__
        # Exact authority loss is a successful refusal; a retryable cleanup
        # failure remains represented by the durable marker for a later pass.
        # Either way it is worth a line — an all-refusing sweep used to be
        # indistinguishable from an idle one.
        if exc.status_code in {409, 503}:
            logger.warning(
                "Durable pinned retirement retry refused for thread %s (HTTP %s): %s",
                thread_id,
                exc.status_code,
                exc.detail,
            )
            return False
        raise
    return str(result.get("status") or "") in {
        "deleted" if permanent else settle_status
    }


async def retry_initial_creation_retirement(
    candidate: Mapping[str, Any],
    *,
    dependencies: StaleAgentDetectorDependencies,
) -> bool:
    """Replay admitted initial or retained-attention End through all effects."""
    from shared.session_retirement import (
        stateless_retirement_authority,
        stateless_settled_retirement_authority,
    )

    try:
        marker = stateless_retirement_authority(candidate.get("metadata"))
        if marker is None:
            marker = stateless_settled_retirement_authority(candidate.get("metadata"))
            if marker is None or marker["permanent"] is not True:
                return False
    except RuntimeError:
        return False
    initial = marker.get("initial_creation")
    retained = marker.get("retained_startup_attention")
    if (initial is None) == (retained is None):
        return False
    generation = str(candidate.get("runtime_generation") or "")
    provenance = initial if initial is not None else retained
    if provenance["generation"] != generation:
        return False
    thread_id = str(candidate.get("id") or "")
    thread = await dependencies.store.get_thread(thread_id)
    if thread is None:
        return True
    try:
        result = await dependencies.thread_retirement_operations().end_thread_flow(
            thread_id,
            dict(thread),
            permanent=marker["permanent"],
            # A Delete that has begun: a refusal would have no reader here.
            leave_another_claim=True,
            # And nobody could give up what does not upload.
            abandon_uploads=marker["permanent"] is True,
            force=retained is None,
            expected_runtime_generation=generation,
            expected_stateless_retirement_token=marker["terminal_token"],
            **(
                {
                    "expected_stateless_retirement_runtime": retained[
                        "runtime_incarnation"
                    ]
                }
                if retained is not None
                else {}
            ),
        )
    except HTTPException as exc:
        if exc.status_code not in {409, 503}:
            raise
        logger.info(
            "Initial workspace End retry held for thread %s: %s", thread_id, exc.detail
        )
        return False
    return result.get("status") == ("deleted" if marker["permanent"] else "ended")


async def retry_stateless_end_settlement(
    candidate: Mapping[str, Any],
    *,
    dependencies: StaleAgentDetectorDependencies,
) -> bool:
    """:func:`_finish_stateless_end`; a refusal it can expect is not done."""
    try:
        return await _finish_stateless_end(candidate, dependencies=dependencies)
    except HTTPException as exc:
        if exc.status_code not in {409, 503}:
            raise
        logger.info(
            "Stateless End settlement held for thread %s: %s",
            candidate.get("id"),
            exc.detail,
        )
        return False


async def _finish_stateless_end(
    candidate: Mapping[str, Any],
    *,
    dependencies: StaleAgentDetectorDependencies,
) -> bool:
    """Finish an End past its residents through its normal exact-authority
    funnel, which raises its refusals."""
    from shared.session_retirement import (
        stateless_retirement_authority,
        stateless_retirement_past_residents,
        stateless_settled_retirement_authority,
    )

    try:
        marker = stateless_retirement_authority(candidate.get("metadata"))
        if marker is not None:
            marker = stateless_retirement_past_residents(candidate.get("metadata"))
        else:
            marker = stateless_settled_retirement_authority(candidate.get("metadata"))
            if marker is None or marker["permanent"] is not True:
                return False
    except RuntimeError:
        return False
    if (
        "initial_creation" in marker
        or not marker.get("runtime_incarnation")
        or marker["terminal_token"] <= 0
        or candidate.get("status") != "ended"
        or candidate.get("execution_lane") != "stateless"
    ):
        return False
    generation = str(candidate.get("runtime_generation") or "")
    if not generation:
        return False
    thread_id = str(candidate.get("id") or "")
    thread = await dependencies.store.get_thread(thread_id)
    if thread is None:
        return True
    result = await dependencies.thread_retirement_operations().end_thread_flow(
        thread_id,
        dict(thread),
        permanent=marker["permanent"],
        # A Delete that has begun: a refusal would have no reader here.
        leave_another_claim=True,
        force=True,
        expected_runtime_generation=generation,
        expected_stateless_retirement_token=marker["terminal_token"],
        expected_stateless_retirement_runtime=marker["runtime_incarnation"],
    )
    # A Delete can finish a soft End while this one waits for its turn.
    return result.get("status") in (
        ("deleted",) if marker["permanent"] else ("ended", "deleted")
    )


class _StatelessEndSnapshots:
    """Finishes Ends that still need their Pod, one at a time.

    Until its shell is stopped and its snapshot is recorded, the Pod is kept
    (``session_end_snapshot_hold``), so an End that failed there, or died, is
    finished here or by the next End. That takes as long as in End itself: it
    runs beside the detector's sweeps, which start it and never wait for it.
    One that fails is put off, so that it does not keep the others waiting,
    and is never given up; each new attempt may read for longer, up to an
    hour. Only an End whose files are lost is named once and left alone.
    """

    def __init__(self, dependencies: StaleAgentDetectorDependencies) -> None:
        self._dependencies = dependencies
        self._task: asyncio.Task[None] | None = None
        self._somebody_works_on: tuple[str, str] | None = None

    def offer(self, candidate: Mapping[str, Any]) -> None:
        key = (str(candidate["id"]), str(candidate.get("runtime_generation") or ""))
        if (
            (self._task is not None and not self._task.done())
            or _offline_retirement_backed_off(*key)
            or key in _stateless_ends_without_files
        ):
            return
        if (
            candidate.get("needs_snapshot") is True
            and candidate.get("workspace_gone") is True
        ):
            self._files_are_lost(key)
            return
        if key == self._somebody_works_on:
            # It had its turn: the others first, once.
            self._somebody_works_on = None
            return
        self._task = asyncio.create_task(self._finish(candidate, key))

    async def _finish(self, candidate: Mapping[str, Any], key: tuple[str, str]) -> None:
        _may_save_for_longer(key)
        try:
            if await _finish_stateless_end(candidate, dependencies=self._dependencies):
                _offline_retirement_backoff.pop(key, None)
                return
        except SessionFilesLost:
            self._files_are_lost(key)
            return
        except HTTPException as exc:
            logger.info(
                "Stateless End settlement held for thread %s: %s", key[0], exc.detail
            )
            code, _ = _offline_retirement_refusal_reason(exc.detail)
            if code == "session_workspace_lifecycle_busy":
                self._somebody_works_on = key
                return
        except Exception:
            logger.exception("Stateless End of thread %s failed", key[0])
        if candidate.get("needs_snapshot") is True:
            _put_off_without_a_snapshot(key)
            return
        logger.warning(
            "The End of thread %s is not finished; its workspace, if it still runs, "
            "is kept until it is. Next attempt in %ds",
            key[0],
            int(_back_off(key)),
        )

    def _files_are_lost(self, key: tuple[str, str]) -> None:
        _stateless_ends_without_files.add(key)
        _offline_retirement_backoff.pop(key, None)
        # Not "lost": a clean-up before this one may have settled the workspace
        # of an End whose archive was complete.
        logger.warning(
            "The workspace of thread %s is gone and no snapshot of its home folder "
            "is recorded. An archive that was stored and not recorded may be in "
            "the snapshot store under threads/%s/history/; deleting the Session "
            "removes it",
            key[0],
            key[0],
        )

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)


class _VMEnds:
    """Goes on with the open Ends and sleeps of Sessions whose VM goes.

    One that saves the files runs beside the sweeps, so that they go on. One that is
    held is no failure of this pass: its own WARNING has said what is wrong."""

    def __init__(self, dependencies: StaleAgentDetectorDependencies) -> None:
        self._dependencies = dependencies
        self._tasks: dict[str, asyncio.Task[bool | None]] = {}
        # Session -> monotonic time of the next look.
        self._held: dict[str, float] = {}

    @staticmethod
    def _saves(context: Mapping[str, Any]) -> bool:
        return bool(context.get("vm"))

    @classmethod
    def takes(cls, candidate: Mapping[str, Any]) -> bool:
        context = candidate.get("runtime_retirement_context") or {}
        if isinstance(context, str):
            try:
                context = json.loads(context)
            except ValueError:
                return False
        return (
            isinstance(context, Mapping)
            and context.get("settle_status") in {"ended", "suspended"}
            and cls._saves(context)
            and not candidate.get("runtime_retirement_permanent")
        )

    async def _is_put_off(self, candidate: Mapping[str, Any]) -> bool:
        return self._held.get(str(candidate["id"]), 0) > time.monotonic()

    async def _put_off(self, candidate: Mapping[str, Any]) -> None:
        now = time.monotonic()
        self._held = {key: at for key, at in self._held.items() if at > now}
        self._held[str(candidate["id"])] = now + HELD_VM_END_PAUSE_SECONDS

    async def retry(self, candidate: Mapping[str, Any]) -> bool | None:
        """Whether it is done now. None while it goes on, or is held."""
        thread_id = str(candidate["id"])
        if (
            thread_id in self._tasks
            or len(self._tasks) >= VM_ENDS_AT_ONCE
            or await self._is_put_off(candidate)
        ):
            return None
        task = asyncio.create_task(self._go_on(candidate, thread_id))
        self._tasks[thread_id] = task
        await asyncio.wait({task}, timeout=VM_END_WAIT_SECONDS)
        return task.result() if task.done() else None

    async def _finish(self, candidate: Mapping[str, Any]) -> bool:
        return await retry_pending_pinned_retirement(
            candidate, dependencies=self._dependencies
        )

    async def _go_on(self, candidate: Mapping[str, Any], thread_id: str) -> bool | None:
        # Nobody may be waiting any more, so the task keeps no answer to itself.
        try:
            return await self._finish(candidate)
        except SessionVMSaveDue:
            await self._put_off(candidate)
            return None
        except Exception:
            logger.exception("End of session %s failed", thread_id)
            return False
        finally:
            self._tasks.pop(thread_id, None)

    async def stop(self) -> None:
        running = list(self._tasks.values())
        for task in running:
            task.cancel()
        await asyncio.gather(*running, return_exceptions=True)


class _PodEnds(_VMEnds):
    """The same for Sessions whose Pod has the only copy of the files.

    One that cannot save them pauses for longer each time, and its next save may take
    longer, as at an End of the shared pool (:class:`_StatelessEndSnapshots`)."""

    def __init__(self, dependencies: StaleAgentDetectorDependencies) -> None:
        super().__init__(dependencies)
        #: The running ones that began while the files were still wanted.
        self._may_save: set[str] = set()

    @staticmethod
    def _saves(context: Mapping[str, Any]) -> bool:
        binding = context.get("workspace_binding")
        return isinstance(binding, Mapping) and str(
            binding.get("backing_id")
        ).startswith("k8s-pod:")

    @staticmethod
    def _key(candidate: Mapping[str, Any]) -> tuple[str, str]:
        return str(candidate["id"]), str(candidate.get("runtime_generation") or "")

    async def _needs_no_save(self, candidate: Mapping[str, Any]) -> bool:
        """A person has deleted the Session meanwhile."""
        return files_were_given_up(
            await self._dependencies.store.get_thread(str(candidate["id"])),
            candidate.get("runtime_retirement_token"),
        )

    async def _is_put_off(self, candidate: Mapping[str, Any]) -> bool:
        return _offline_retirement_backed_off(
            *self._key(candidate)
        ) and not await self._needs_no_save(candidate)

    async def _put_off(self, candidate: Mapping[str, Any]) -> None:
        if not await self._needs_no_save(candidate):
            _put_off_without_a_snapshot(self._key(candidate))

    async def retry(self, candidate: Mapping[str, Any]) -> bool | None:
        thread_id = str(candidate["id"])
        if thread_id in self._may_save and await self._needs_no_save(candidate):
            # That save could go on for an hour. An upload that has begun runs to its
            # end all the same: then the Delete begins in the first sweep after it.
            self._may_save.discard(thread_id)
            saves = self._tasks[thread_id]
            saves.cancel()
            await asyncio.wait({saves}, timeout=VM_END_WAIT_SECONDS)
        return await super().retry(candidate)

    async def _finish(self, candidate: Mapping[str, Any]) -> bool:
        thread_id, _ = key = self._key(candidate)
        _may_save_for_longer(key)
        if not await self._needs_no_save(candidate):
            self._may_save.add(thread_id)
        try:
            done = await super()._finish(candidate)
        finally:
            self._may_save.discard(thread_id)
        if done:
            _offline_retirement_backoff.pop(key, None)
        return done


async def _finish_accepted_deletes(
    *, dependencies: StaleAgentDetectorDependencies
) -> None:
    """A person deleted a Session over its open End, and that End is done now."""
    for accepted in await accepted_deletes(dependencies.store):
        thread_id = accepted.pop("id")
        thread = await dependencies.store.get_thread(thread_id)
        if thread is None:
            continue
        try:
            await dependencies.thread_retirement_operations().end_thread_flow(
                thread_id,
                dict(thread),
                permanent=True,
                force=True,
                # The person has had the answer: a refusal would have no reader.
                leave_another_claim=True,
                # A Resume since then has made a Session that nobody deleted.
                **accepted,
            )
        except HTTPException as exc:
            logger.info("Delete of session %s goes on later: %s", thread_id, exc.detail)
        except Exception:
            logger.exception("Delete of session %s failed", thread_id)


async def _retry_pinned_retirement_batch(
    *,
    vm_ends: _VMEnds,
    pod_ends: _PodEnds,
    dependencies: StaleAgentDetectorDependencies,
    retirement_cursor: tuple[datetime, str] | None,
    resource_cursor: tuple[datetime, str] | None,
    run_step: Callable[[str, Awaitable[Any]], Awaitable[Any]],
) -> tuple[tuple[datetime, str] | None, tuple[datetime, str] | None]:
    """Reuse one bounded, exact retirement sweep under the detector's task."""
    batch_size = 25
    # Authorized Begin is durable and keeps Resume closed until this exact
    # disposition settles. SQL nominates authenticated actuator handoffs
    # immediately; unmarked lives retain their offline/proof grace. The shared
    # advisory lock and captured remote proofs still guard every effect.
    resource_cleanup = await run_step(
        "settled_vm_cleanup_resources",
        dependencies.pinned_retirement_operations().reconcile_settled_vm_resources(
            limit=batch_size,
            after=resource_cursor,
        ),
    )
    if isinstance(resource_cleanup, dict):
        resource_cursor = resource_cleanup.get("after")

    pending_retirements = await run_step(
        "pending_pinned_retirements",
        dependencies.store.list_retryable_pinned_retirements(
            grace_seconds=PINNED_RETIREMENT_RETRY_GRACE_SECONDS,
            limit=batch_size,
            proven_grace_seconds=PINNED_RETIREMENT_PROVEN_RETRY_GRACE_SECONDS,
            terminal_probe_grace_seconds=PINNED_RETIREMENT_TERMINAL_PROBE_GRACE_SECONDS,
            after=retirement_cursor,
        ),
    )
    if pending_retirements:
        retired = quiet = 0
        for candidate in pending_retirements:
            if (
                isinstance(candidate, Mapping)
                and isinstance(candidate.get("runtime_retirement_started_at"), datetime)
                and candidate.get("id")
            ):
                retirement_cursor = (
                    candidate["runtime_retirement_started_at"],
                    str(candidate["id"]),
                )
            if not isinstance(candidate, Mapping):
                continue
            beside = next(
                (ends for ends in (vm_ends, pod_ends) if ends.takes(candidate)), None
            )
            if beside is not None:

                async def end_that_saves(beside=beside, candidate=candidate) -> str:
                    done = await beside.retry(candidate)
                    return "goes on" if done is None else "done" if done else "refused"

                answer = await run_step("retry_end_that_saves", end_that_saves())
                retired += answer == "done"
                quiet += answer == "goes on"
            elif await run_step(
                "retry_pending_pinned_retirement",
                retry_pending_pinned_retirement(candidate, dependencies=dependencies),
            ):
                retired += 1
        if retired:
            logger.info("Completed %d durable pinned retirement retry(s)", retired)
        unresolved = len(pending_retirements) - retired - quiet
        if unresolved:
            logger.warning(
                "%d durable pinned retirement(s) remain unresolved after "
                "this pass; each refusal is logged above",
                unresolved,
            )
    if pending_retirements is not None and len(pending_retirements) < batch_size:
        retirement_cursor = None
    return retirement_cursor, resource_cursor


async def stale_agent_detector(
    shutdown_event: asyncio.Event, *, dependencies: StaleAgentDetectorDependencies
) -> None:
    """Run the detector, and stop with it what it started beside itself."""
    end_snapshots = _StatelessEndSnapshots(dependencies)
    vm_ends, pod_ends = _VMEnds(dependencies), _PodEnds(dependencies)
    try:
        await _run_stale_agent_detector(
            shutdown_event,
            dependencies=dependencies,
            end_snapshots=end_snapshots,
            vm_ends=vm_ends,
            pod_ends=pod_ends,
        )
    finally:
        await vm_ends.stop()
        await pod_ends.stop()
        await end_snapshots.stop()


async def _run_stale_agent_detector(
    shutdown_event: asyncio.Event,
    *,
    dependencies: StaleAgentDetectorDependencies,
    end_snapshots: _StatelessEndSnapshots,
    vm_ends: _VMEnds,
    pod_ends: _PodEnds,
) -> None:
    """Background task that reconciles agent state every 60 seconds.

    Two dimensions of reconciliation:

    1. Heartbeat freshness — agents that stopped reporting get marked offline,
       which in turn flips their threads to 'ended' and pauses their jobs.
    2. Self-reported consistency — agents that *are* heartbeating but report
       internally inconsistent state (working with no job, session bound to
       an ended thread) get flipped back to 'ready' so the dispatcher can
       reuse the slot. These zombies pass the heartbeat check and would
       otherwise hold pool slots indefinitely.

    Finally, offline agents older than 24h are GC'd to keep the table small.
    """
    logger.info("Stale agent detector started")

    async def _step(name: str, coro) -> Any:
        """Run one reconciliation step isolated from its siblings.

        Every step here repairs an INDEPENDENT inconsistency; a bug in one
        must degrade only that dimension. The 2026-07-11 incident proved the
        alternative: a bind-type bug in the graph-progress sweep silently
        disabled orphan-job recovery (and everything else after it) for ~36h
        because all steps shared one try block. See
        knowledge-history/done/stale_agent_detector_sql_crash_disables_recovery_sweeps.md.
        Returns None on failure — callers treat that as "no rows".
        """
        try:
            return await coro
        except Exception as e:
            logger.error(f"Stale agent detector step '{name}' failed: {e}")
            return None

    # A held End must not monopolize the oldest bounded batch. This cursor
    # survives sweeps, advances even on refusal/failure, and wraps at the end.
    # Restarting the detector safely resets this scheduling hint.
    initial_retirement_cursor: tuple[datetime, str] | None = None
    initial_retirement_batch_size = 25
    stateless_settlement_cursor: tuple[datetime, str] | None = None
    stateless_settlement_batch_size = 25
    pinned_retirement_cursor: tuple[datetime, str] | None = None
    vm_cleanup_resource_cursor: tuple[datetime, str] | None = None

    while not shutdown_event.is_set():
        try:
            # 1. Heartbeat-based: mark non-responsive agents offline
            offline_agents = await _step(
                "offline_marking",
                dependencies.store.mark_stale_agents_offline(),
            )
            if offline_agents:
                logger.info(
                    f"Marked {len(offline_agents)} agent(s) as offline due to "
                    "missed heartbeats"
                )
                # Officer wake (centurion S4), scoped to the project each dead
                # agent was serving (derived from its assigned/last job): a
                # failing agent in one project is that officer's news, not the
                # whole roster's (owner ruling, 2026-08). Agents with no
                # derivable project keep the historical fleet-wide fan-out —
                # a warm-pool agent dying genuinely is capacity news for every
                # officer. 10-min debounce on 'fleet' keeps a flapping node
                # from spamming.
                #
                # An agent bound to a session thread is that session's runtime,
                # not worker capacity. An Officer's own replaced pod goes
                # offline here after every recycle (he exits without
                # deregistering so the recycler can reconcile him), and as an
                # unattributed row it woke every officer about it.
                offline_by_project: dict[str, int] = {}
                unattributed_offline = 0
                for agent_row in offline_agents:
                    if agent_row.get("thread_id"):
                        continue
                    agent_project = agent_row.get("project_id")
                    if agent_project:
                        offline_by_project[str(agent_project)] = (
                            offline_by_project.get(str(agent_project), 0) + 1
                        )
                    else:
                        unattributed_offline += 1
                if offline_by_project:
                    await _step(
                        "officer_fleet_offline",
                        notify_owning_officers(
                            dependencies.store,
                            {
                                project_id: {
                                    "summary": (
                                        f"{n} agent(s) marked offline "
                                        "(missed heartbeats)"
                                    )
                                }
                                for project_id, n in offline_by_project.items()
                            },
                            source="fleet",
                            dedup_key="fleet:agents_offline",
                        ),
                    )
                if unattributed_offline:
                    await _step(
                        "officer_fleet_offline",
                        notify_all_officers(
                            dependencies.store,
                            source="fleet",
                            dedup_key="fleet:agents_offline",
                            payload={
                                "summary": (
                                    f"{unattributed_offline} agent(s) marked "
                                    "offline (missed heartbeats)"
                                )
                            },
                        ),
                    )
                _kick_officer_event_drain(dependencies.store)

            # 2. Consistency-based: release slots held by zombie agents
            stuck_working = await _step(
                "stuck_working", dependencies.store.mark_stuck_working_agents_ready()
            )
            if stuck_working:
                logger.info(
                    f"Released {stuck_working} agent(s) stuck in 'working' with no job"
                )
                dependencies.trigger_dispatch()
            stalled_working = await _step(
                "graph_progress_stall",
                dependencies.store.mark_stalled_working_agents_by_graph_progress(
                    stall_minutes=10
                ),
            )
            if stalled_working:
                logger.info(
                    "Released %d working agent(s) with no graph-progress "
                    "for the stall interval",
                    stalled_working,
                )
                dependencies.trigger_dispatch()
            stuck_session = await _step(
                "stuck_session", dependencies.store.mark_stuck_session_agents_ready()
            )
            if stuck_session:
                logger.info(
                    f"Released {stuck_session} agent(s) stuck in 'session' "
                    f"on ended thread"
                )

            # 2b. STOPGAP — reap session agents wedged with NO bound thread/job.
            # mark_stuck_session_agents_ready (above) can't reach these: its
            # predicate needs thread_id IS NOT NULL, and a *live* agent
            # re-asserts 'session' on every 5s heartbeat so a flip-to-ready
            # never sticks — deleting the pod is the only actuation that does.
            # Scoped to thread_id + current_job_id both NULL (holds nothing
            # user-visible), so it never touches a thread-bound live session
            # (the 2026-06-10 incident). Proper fix = the intent/observed split
            # in knowledge-base/knowledge/features/unified_instance_lifecycle.md. Tracking:
            # knowledge-base/knowledge/issues/lifecycle_session_agents_without_thread_never_drain.md
            orphaned_sessions = await _step(
                "orphaned_session_reap",
                dependencies.store.reap_orphaned_session_agents(grace_minutes=5),
            )
            for orphan in orphaned_sessions or []:
                deleted = await _step(
                    "orphaned_session_pod_delete",
                    dependencies.agent_provisioner.delete_agent_pod(
                        orphan["hostname"],
                        expected_pod_uid=str(orphan.get("pod_uid") or ""),
                    ),
                )
                logger.warning(
                    "Reaped orphaned session agent %s (pod=%s, deleted=%s): "
                    "'session' with no thread/job past grace",
                    orphan["id"],
                    orphan["hostname"],
                    deleted,
                )

            # 2c. A failed warm attach rotates G1 -> unbound G2 and records an
            # append-only outcome. The request-local scheduler is only the
            # latency fast path; this durable scan is the restart/transient-
            # failure owner for headless sessions. Every task remains keyed to
            # the exact retired tuple and may provision only the named G2.
            attach_abort_successors = await _step(
                "attach_abort_successors",
                dependencies.store.list_retryable_thread_attach_abort_successors(
                    limit=25
                ),
            )
            for successor in attach_abort_successors or []:
                if not isinstance(successor, Mapping):
                    continue
                dependencies.schedule_attach_abort_successor(
                    str(successor.get("thread_id") or ""),
                    retired_runtime_generation=str(
                        successor.get("retired_runtime_generation") or ""
                    ),
                    retired_attach_token=str(
                        successor.get("retired_attach_token") or ""
                    ),
                    retired_agent_id=str(successor.get("retired_agent_id") or ""),
                )

            # 3. Propagate: exact pinned runtimes bound to offline agents go
            # through begin -> exact cleanup -> settle. The old set-based
            # status write made Resume visible before cleanup and let stale
            # name deletes destroy its successor.
            ended_candidates = await _step(
                "orphaned_threads_ended",
                dependencies.store.mark_orphaned_threads_ended(),
            )
            if ended_candidates:
                retired = 0
                for candidate in ended_candidates:
                    if isinstance(candidate, Mapping) and await _step(
                        "retire_orphaned_pinned_runtime",
                        retire_orphaned_pinned_runtime(
                            candidate, dependencies=dependencies
                        ),
                    ):
                        retired += 1
                if retired:
                    logger.info(
                        "Retired %d offline pinned runtime(s) through exact End",
                        retired,
                    )

            # 3b. Paused offline runtimes use the same safe funnel. They settle
            # as resumable ended sessions rather than exposing an automatic
            # suspended wake before exact cleanup has completed.
            suspended_candidates = await _step(
                "orphaned_threads_suspended",
                dependencies.store.mark_orphaned_threads_suspended(),
            )
            if suspended_candidates:
                retired = 0
                for candidate in suspended_candidates:
                    if isinstance(candidate, Mapping) and await _step(
                        "retire_orphaned_paused_runtime",
                        retire_orphaned_pinned_runtime(
                            candidate, dependencies=dependencies
                        ),
                    ):
                        retired += 1
                if retired:
                    logger.info(
                        "Retired %d paused offline pinned runtime(s) through exact End",
                        retired,
                    )

            # 3c. A hidden Begin is a short-lived admission preflight, not an
            # End instruction. If its owner dies before the append-only
            # authorization edge, exact expiry reopens the same runtime. The
            # row lock makes authorize-vs-expire choose exactly one outcome.
            expired_preflights = await _step(
                "stale_pinned_retirement_preflights",
                dependencies.store.abort_stale_pinned_retirement_preflights(
                    grace_seconds=PINNED_RETIREMENT_PREFLIGHT_GRACE_SECONDS,
                    limit=25,
                ),
            )
            if expired_preflights:
                logger.warning(
                    "Reopened %d abandoned pinned retirement preflight(s)",
                    len(expired_preflights),
                )

            (
                pinned_retirement_cursor,
                vm_cleanup_resource_cursor,
            ) = await _retry_pinned_retirement_batch(
                vm_ends=vm_ends,
                pod_ends=pod_ends,
                dependencies=dependencies,
                retirement_cursor=pinned_retirement_cursor,
                resource_cursor=vm_cleanup_resource_cursor,
                run_step=_step,
            )
            await _step(
                "accepted_session_deletes",
                _finish_accepted_deletes(dependencies=dependencies),
            )

            # An admitted initial stateless End needs no claimant drain or
            # SSH endpoint. Retry its full End funnel, including business
            # settlement after the independent physical cleanup sweep.
            initial_retirements = await _step(
                "pending_initial_creation_retirements",
                dependencies.store.list_retryable_initial_creation_retirements(
                    limit=initial_retirement_batch_size,
                    after=initial_retirement_cursor,
                ),
            )
            for candidate in initial_retirements or []:
                if isinstance(candidate, Mapping):
                    initial_retirement_cursor = (
                        candidate["ended_at"],
                        str(candidate["id"]),
                    )
                    await _step(
                        "retry_initial_creation_retirement",
                        retry_initial_creation_retirement(
                            candidate, dependencies=dependencies
                        ),
                    )
            if (
                initial_retirements is not None
                and len(initial_retirements) < initial_retirement_batch_size
            ):
                initial_retirement_cursor = None

            # A previously running stateless End may lose its request after
            # its residents are acknowledged or after physical cleanup. The
            # cleanup sweeper cannot perform its remaining business effects.
            # Advance before replay, including on timeout, so a held oldest
            # batch cannot starve later owners or unrelated detector steps.
            try:
                async with asyncio.timeout(STATELESS_END_SETTLEMENT_SWEEP_SECONDS):
                    settlements = await _step(
                        "pending_stateless_end_settlements",
                        dependencies.store.list_retryable_stateless_end_settlements(
                            limit=stateless_settlement_batch_size,
                            after=stateless_settlement_cursor,
                        ),
                    )
                    for candidate in settlements or []:
                        if isinstance(candidate, Mapping):
                            stateless_settlement_cursor = (
                                candidate["ended_at"],
                                str(candidate["id"]),
                            )
                            if (
                                candidate.get("needs_shell") is True
                                or candidate.get("needs_snapshot") is True
                            ):
                                end_snapshots.offer(candidate)
                                continue
                            await _step(
                                "retry_stateless_end_settlement",
                                retry_stateless_end_settlement(
                                    candidate, dependencies=dependencies
                                ),
                            )
                    if (
                        settlements is not None
                        and len(settlements) < stateless_settlement_batch_size
                    ):
                        stateless_settlement_cursor = None
            except TimeoutError:
                logger.info("Stateless End settlement sweep deferred remaining work")

            # Static Docker containers survive owner termination.  Their
            # exact inventory lease plus the terminal job/thread row is the
            # durable retry owner for managed-repository ssh-agent process
            # retirement.  This sweep closes crashes between a terminal DB
            # transition and cleanup, retries typed retirement failures, and
            # reclaims an external operation whose bounded deadline elapsed.
            docker_retirement_claims = await _step(
                "terminal_docker_workspace_retirement_claim",
                dependencies.store.claim_terminal_docker_workspace_retirements(),
            )
            for claim in docker_retirement_claims or []:
                await _step(
                    "terminal_docker_workspace_retirement_settle",
                    dependencies.docker_provisioner.settle_claimed_terminal_workspace_retirement(
                        claim
                    ),
                )

            # 4. Legacy compatibility: pre-lease pinned jobs assigned to
            # offline/non-working agents -> paused. The database predicate
            # excludes every non-NULL lease; ordering cannot steal a leased
            # row from the authoritative expiry circuit below.
            recovered = await _step(
                "orphaned_job_recovery",
                dependencies.store.recover_orphaned_jobs(
                    completion_commands_enabled=dependencies.completion_commands_enabled
                ),
            )
            if recovered:
                logger.info(
                    f"Recovered {recovered.count} orphaned job(s) from offline agents"
                )
                # Scoped to each job's owning project officer (owner ruling,
                # 2026-08): a recovered job is not fleet news. Jobs with no
                # project — or projects with no commissioned officer — notify
                # nobody.
                orphans_by_project: dict[str, list[str]] = {}
                for job in recovered.recovered_jobs:
                    if job.project_id:
                        orphans_by_project.setdefault(job.project_id, []).append(
                            job.job_id
                        )
                if orphans_by_project:
                    await _step(
                        "officer_fleet_orphans",
                        notify_owning_officers(
                            dependencies.store,
                            {
                                project_id: {
                                    "summary": (
                                        f"{len(job_ids)} orphaned job(s) "
                                        "auto-paused for re-dispatch "
                                        "(agent offline): "
                                        + ", ".join(
                                            str(job_id)[:8] for job_id in job_ids[:5]
                                        )
                                    )
                                }
                                for project_id, job_ids in orphans_by_project.items()
                            },
                            source="fleet",
                            dedup_key="fleet:orphans_recovered",
                        ),
                    )
                    _kick_officer_event_drain(dependencies.store)
                dependencies.trigger_dispatch()

            # 4b. Job execution lease: expired lease == orphaned, decided
            # purely by the DB clock — no agents-table join, no dependency on
            # step 1 having run. This is the sole automatic
            # infrastructure-loss authority for leased pinned rows; step 4 is
            # constrained to genuine pre-lease NULL-lease compatibility rows.
            lease_recovery_kwargs: dict[str, Any] = {
                "completion_commands_enabled": dependencies.completion_commands_enabled,
            }
            if getattr(dependencies.audit_reader, "is_available", False):
                lease_recovery_kwargs["audit_fingerprint_provider"] = (
                    dependencies.audit_reader.get_audit_counts_strict
                )
            lease_recovery = await _step(
                "lease_expiry_recovery",
                dependencies.store.recover_expired_lease_jobs(**lease_recovery_kwargs),
            )
            recovered_lease_ids = (
                lease_recovery.recovered_job_ids if lease_recovery is not None else ()
            )
            circuit_trips = (
                lease_recovery.circuit_trips if lease_recovery is not None else ()
            )
            for _job_id in recovered_lease_ids:
                logger.warning(
                    "Job %s recovered by lease expiry — its agent stopped "
                    "renewing (pod died, wedged, or a failed dispatch handoff); "
                    "re-queued for dispatch",
                    _job_id,
                )
            if recovered_lease_ids:
                # Recoveries below the containment threshold notify only each
                # job's owning project officer (owner ruling, 2026-08: one
                # livelocked job must not wake every officer each sweep —
                # ~10-min all night, in one observed case). Jobs with no
                # project, or projects with no commissioned officer, notify
                # nobody. The circuit-trip event below is unchanged: it is
                # inserted transactionally at the owning project's post.
                leases_by_project: dict[str, list[str]] = {}
                for job in lease_recovery.recovered_jobs:
                    if job.project_id:
                        leases_by_project.setdefault(job.project_id, []).append(
                            job.job_id
                        )
                if leases_by_project:
                    await _step(
                        "officer_fleet_leases",
                        notify_owning_officers(
                            dependencies.store,
                            {
                                project_id: {
                                    "summary": (
                                        f"{len(job_ids)} job(s) recovered by "
                                        "lease expiry: "
                                        + ", ".join(
                                            str(job_id)[:8] for job_id in job_ids[:5]
                                        )
                                    )
                                }
                                for project_id, job_ids in leases_by_project.items()
                            },
                            source="fleet",
                            dedup_key="fleet:lease_recovered",
                        ),
                    )
                    _kick_officer_event_drain(dependencies.store)
            for trip in circuit_trips:
                logger.error(
                    "Job %s parked by redispatch circuit after %s unchanged "
                    "lease recoveries (project=%s, officer_route=%s, queued=%s)",
                    trip.job_id,
                    trip.unchanged_recoveries,
                    trip.project_id,
                    trip.officer_destination,
                    trip.notification_queued,
                )
            if circuit_trips:
                # The recovery transaction already inserted the owning
                # project's durable outbox row. This is only a fast drain kick;
                # vacant posts retain the same incident in their durable ledger.
                _kick_officer_event_drain(dependencies.store)
            if recovered_lease_ids:
                dependencies.trigger_dispatch()

            # 5. GC: drop offline agent rows older than 24h
            gc_count = await _step(
                "offline_gc", dependencies.store.gc_offline_agents(retention_hours=24)
            )
            if gc_count:
                logger.info(f"GC'd {gc_count} offline agent record(s) > 24h old")

            # 6. A project-folder copy whose seed was lost (a restart, a pod
            # killed mid-seed) would hold its job in created forever: fail
            # it past the bound, and the job dispatches without it.
            from orchestrator.services.job_cloud_baseline import (
                SEED_STALE_AFTER_SECONDS,
                SEED_STALE_REASON,
            )

            released_seeds = await _step(
                "stale_cloud_baseline_seeds",
                dependencies.store.release_stale_cloud_baseline_seeds(
                    stale_after_seconds=SEED_STALE_AFTER_SECONDS,
                    reason=SEED_STALE_REASON,
                ),
            )
            if released_seeds:
                logger.warning(
                    "Released %d project folder copy seed(s) stuck in seeding "
                    "past %ds; those jobs dispatch without the copy: %s",
                    len(released_seeds),
                    SEED_STALE_AFTER_SECONDS,
                    ", ".join(released_seeds),
                )
                dependencies.trigger_dispatch()
        except Exception as e:
            # Last resort — individual steps are isolated above, so anything
            # landing here is a bug in the loop scaffolding itself.
            logger.error(f"Error in stale agent detector: {e}")

        # Keep unrelated full scans at their existing cadence. Reconcile only
        # exact pinned retirements during this wait, using the same cursors,
        # authority checks, task ownership and remote cleanup as the full scan.
        # Shutdown interrupts the wait; it never cancels a remote proof attempt.
        remaining = 60.0
        deadline = asyncio.get_running_loop().time() + remaining
        while remaining > 0 and not shutdown_event.is_set():
            delay = min(PINNED_RETIREMENT_POLL_SECONDS, remaining)
            try:
                await asyncio.wait_for(shutdown_event.wait(), timeout=delay)
                break
            except asyncio.TimeoutError:
                remaining -= delay
            if remaining > 0 and not shutdown_event.is_set():
                retried = await _step(
                    "pinned_retirement_poll",
                    _retry_pinned_retirement_batch(
                        vm_ends=vm_ends,
                        pod_ends=pod_ends,
                        dependencies=dependencies,
                        retirement_cursor=pinned_retirement_cursor,
                        resource_cursor=vm_cleanup_resource_cursor,
                        run_step=_step,
                    ),
                )
                if retried is not None:
                    pinned_retirement_cursor, vm_cleanup_resource_cursor = retried
            # Remote actuation time counts toward the full-scan interval. The
            # wait budget also bounds immediate/spurious timeout retries.
            remaining = min(remaining, deadline - asyncio.get_running_loop().time())

    logger.info("Stale agent detector stopped")
