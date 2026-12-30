"""Session attention: permission reminders, attention sleep and decision wake.

R1.B10 moved these bodies out of the application module. The application still
owns task creation, leader gating, cadence and shutdown (B11); it hands each
body a :class:`SessionAttentionDependencies` whose late-bound collaborators are
providers read per call.

State machine (headless_persistent_sessions.md Phase 5):

    active ─→ awaiting_user (agent: natural pause + no WS subscriber)
    awaiting_user ─→ suspended (attention sleep after TTL)
    awaiting_user ─→ active (agent: subscriber reattach, clears timer)
    suspended ─→ active (magic-link wake or REST reattach restores workspace)

Magic-link "extend window" POSTs bump ``awaiting_user_since`` forward so the
watchdog re-arms; ``threads.extend_count`` caps the bumps at 4 (4h total).

Today's "tethered" signal for pinned sessions is WS-only. SSE-only consumers
(MCP, curl) do not block pinned suspension; they rely on magic-link wake to
bring the session back. Stateless sessions use durable client presence.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from fastapi import HTTPException

from orchestrator.database.postgres import (
    given_back_restore_pod_deletion_sql,
    restore_refusal_pause_seconds,
    restore_start_clock_sql,
)
from orchestrator.services import headless_notifications
from orchestrator.services.container_idle_settings import (
    container_idle_release_enabled,
    container_idle_release_max_per_tick,
    container_idle_wait_seconds,
    container_restore_start_deadline_seconds,
)
from orchestrator.services.env_int import env_int
from orchestrator.services.persistent_recycler import read_recycle_record
from orchestrator.services.pinned_saved_files import files_come_before_the_agent
from orchestrator.services.session_class_policy import require_stateless_workspace
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.session_runtime_admission import (
    same_thread_runtime_authority,
    thread_runtime_authority,
)
from orchestrator.services.session_runtime_identity import (
    thread_uses_pinned_execution,
)
from shared.runtime.core.loader import canonical_config_name
from shared.session_submission_guard import PENDING_STATES
from shared.thread_presence import promote_expired_stateless_pauses

logger = logging.getLogger(__name__)


ATTENTION_SLEEP_INTERVAL_S: int = int(
    os.environ.get("HEADLESS_ATTENTION_SLEEP_INTERVAL_S", "60")
)
ATTENTION_SLEEP_MINUTES: int = int(
    os.environ.get("HEADLESS_ATTENTION_SLEEP_MINUTES", "60")
)


@dataclass(frozen=True, slots=True)
class SessionAttentionDependencies:
    """Application-owned collaborators for attention sleep, reminders and wake.

    ``persistent_thread_recycler`` and ``thread_retirement_operations`` are
    providers: startup binds the recycler after the provisioners, and the
    retirement operations are recomposed per call from current application
    state. ``idle_release_service`` is a provider too (read with ``getattr``,
    so dependencies built without it still work), and so is
    ``schedule_stateless_workspace_ensure``: the application's single-flight
    scheduler of a Session's workspace ensure.
    """

    store: Any
    container_provisioner: Any
    workspace_suspension: Any
    persistent_provisioner: Any
    persistent_thread_recycler: Callable[[], Any]
    emit_session_provisioning_failure: Callable[..., Awaitable[None]]
    thread_retirement_operations: Callable[[], Any]
    notification_service: Any
    cockpit_url: Callable[[], str]
    # A provider of the container idle release service, or None before it is
    # built: the attention sleeper starts first.
    idle_release_service: Callable[[], Any] | None = None
    # Schedules one Session's workspace ensure in the background (single
    # flight; returns at once). Without it no refused restore is driven.
    schedule_stateless_workspace_ensure: Callable[[str], Any] | None = None


# ---------------------------------------------------------------------------
# Permission-decision wake (magic link)
# ---------------------------------------------------------------------------


async def wake_stateless_after_permission_decision(
    thread_id: str,
    *,
    permission_request_id: str | None,
    dependencies: SessionAttentionDependencies,
) -> None:
    """Wake one queue-served permission continuation without binding a pod.

    A magic-link task can run well after its originating request was resolved.
    Revalidate every authority under the global ``threads -> run_queue`` lock
    order: exact stateless lane/class/tier, no pinned-agent binding, the exact
    terminal permission row, and a queued/leased session turn whose human input
    is still unconsumed.  ``done`` is deliberately not revived: no durable
    permission-continuation watermark exists yet, so a done row would hit the
    executor's skip-if-answered edge and falsely claim the tool resumed.

    The queue row itself is left untouched.  A live lease keeps ownership; a
    queued retry keeps its token/fairness/affinity.  Workspace convergence uses
    the owner-keyed session provisioner, which restores a Kubernetes sandbox,
    refreshes a virtual binding, and is a no-op for ``none``.  It never creates
    a persistent agent pod.
    """
    from shared.run_queue import (
        LANE_STATELESS,
        STATE_LEASED,
        STATE_QUEUED,
        UNIT_KIND_SESSION_TURN,
    )

    if permission_request_id is None:
        logger.warning(
            "magic-link wake: refusing unfenced stateless wake for thread %s",
            thread_id,
        )
        return

    store = dependencies.store
    should_ensure_workspace = False
    async with store.acquire() as conn:
        async with conn.transaction():
            locked_thread = await conn.fetchrow(
                "SELECT id, execution_lane, agent_id, status, metadata "
                "FROM threads WHERE id = $1::uuid FOR UPDATE",
                thread_id,
            )
            if locked_thread is None:
                return
            thread = dict(locked_thread)
            if (
                thread.get("execution_lane") != LANE_STATELESS
                or thread.get("agent_id") is not None
            ):
                logger.warning(
                    "magic-link wake: stateless authority moved for thread %s "
                    "(lane=%r agent_id=%r)",
                    thread_id,
                    thread.get("execution_lane"),
                    thread.get("agent_id"),
                )
                return
            try:
                require_stateless_workspace(thread)
            except HTTPException as exc:
                logger.warning(
                    "magic-link wake: refusing stateless workspace/class for "
                    "thread %s: %s",
                    thread_id,
                    exc.detail,
                )
                return

            # Keep the repository-wide threads -> run_queue lock order.  The
            # lock makes the pending-input test atomic with a concurrent claim,
            # completion, release or reaper steal.
            queue = await conn.fetchrow(
                "SELECT state, input_seq, consumed_seq "
                "FROM run_queue "
                "WHERE unit_id = $1::uuid AND unit_kind = $2 "
                "FOR UPDATE",
                thread_id,
                UNIT_KIND_SESSION_TURN,
            )
            if queue is None:
                logger.warning(
                    "magic-link wake: no session queue authority for thread %s",
                    thread_id,
                )
                return
            queue_state = str(queue["state"] or "")
            input_seq = queue["input_seq"]
            consumed_seq = queue["consumed_seq"]
            has_unconsumed_input = input_seq is not None and (
                consumed_seq is None or int(input_seq) > int(consumed_seq)
            )
            if (
                queue_state not in {STATE_QUEUED, STATE_LEASED}
                or not has_unconsumed_input
            ):
                logger.warning(
                    "magic-link wake: refusing stale stateless continuation for "
                    "thread %s (queue_state=%s input_seq=%r consumed_seq=%r)",
                    thread_id,
                    queue_state,
                    input_seq,
                    consumed_seq,
                )
                return

            decision = await conn.fetchval(
                "SELECT status FROM thread_permission_requests "
                "WHERE id = $2::uuid AND thread_id = $1::uuid "
                "  AND status IN ('approved', 'denied')",
                thread_id,
                permission_request_id,
            )
            if decision not in {"approved", "denied"}:
                logger.warning(
                    "magic-link wake: exact permission fence rejected thread %s "
                    "request %s",
                    thread_id,
                    permission_request_id,
                )
                return

            thread_status = str(thread.get("status") or "")
            if thread_status not in {"active", "awaiting_user", "suspended"}:
                logger.warning(
                    "magic-link wake: thread %s is not resumable (status=%r)",
                    thread_id,
                    thread_status,
                )
                return

            if thread_status in {"awaiting_user", "suspended"}:
                updated = await conn.fetchval(
                    "UPDATE threads "
                    "SET status = 'active', "
                    "    awaiting_user_since = NULL, "
                    "    extend_count = 0, "
                    "    control_admission_agent_id = NULL "
                    "WHERE id = $1::uuid "
                    "  AND execution_lane = $2 "
                    "  AND agent_id IS NULL "
                    "  AND status IN ('suspended', 'awaiting_user') "
                    "RETURNING id",
                    thread_id,
                    LANE_STATELESS,
                )
                if updated is None:
                    return
            should_ensure_workspace = True

    if not should_ensure_workspace:
        return
    # Queue/lifecycle admission commits before this potentially slow side
    # effect.  A claimant may arrive first, but its attach path polls the same
    # durable workspace lifecycle until it is ready.
    await ensure_session_workspace(
        thread_id,
        db=store,
        provisioner=dependencies.container_provisioner,
        suspension=dependencies.workspace_suspension,
    )
    logger.info(
        "magic-link wake: stateless permission continuation admitted for "
        "thread %s request %s",
        thread_id,
        permission_request_id,
    )


async def wake_pinned_session(store: Any, thread_id: str, *, generation: str) -> None:
    """Open a sleeping Session with its own agent for the agent that comes next.

    An agent takes no message in a ``suspended`` one. It is ``created`` then, as after a
    Resume: only from there can a start that fails be taken back and followed by the
    next (:func:`release_session_attach_binding`). One that waits for its person has
    its agent still. Its workspace comes before this
    (:func:`files_come_before_the_agent`). Only the exact life after the sleep is woken:
    a restore that is late, across another End and Resume, cannot wake the next one."""
    async with store.acquire() as conn:
        await conn.fetchval(
            "UPDATE threads "
            "SET status = CASE status "
            "        WHEN 'suspended' THEN 'created' ELSE 'active' "
            "    END, "
            "    awaiting_user_since = NULL, "
            "    extend_count = 0, "
            "    control_admission_agent_id = NULL "
            "WHERE id = $1::uuid "
            "  AND execution_lane='pinned' "
            "  AND runtime_generation=$2::uuid "
            "  AND runtime_retirement_token IS NULL "
            "  AND status IN ('suspended', 'awaiting_user') "
            "RETURNING id",
            thread_id,
            generation,
        )


async def wake_after_permission_decision(
    thread_id: str,
    *,
    permission_request_id: str | None = None,
    dependencies: SessionAttentionDependencies,
) -> None:
    """Wake a suspended thread after a magic-link decision.

    Fire-and-forget — the HTTP response has already returned. Stateless
    sessions delegate to the queue-fenced, topology-neutral helper above.
    Pinned sessions preserve the historical resume pattern: restore from S3,
    then spawn the agent pod if the persistent provisioner is wired.
    """
    store = dependencies.store
    try:
        thread = await store.get_thread(thread_id)
        if not thread:
            return
        if thread.get("execution_lane") == "stateless":
            await wake_stateless_after_permission_decision(
                thread_id,
                permission_request_id=permission_request_id,
                dependencies=dependencies,
            )
            return
        if not thread_uses_pinned_execution(thread):
            logger.warning(
                "magic-link wake: refusing pinned wake for thread %s on "
                "execution lane %r",
                thread_id,
                thread.get("execution_lane"),
            )
            return
        wake_authority = thread_runtime_authority(thread)
        if wake_authority is None:
            return
        metadata = thread.get("metadata") or {}
        if isinstance(metadata, str):
            try:
                metadata = json.loads(metadata)
            except (json.JSONDecodeError, TypeError):
                metadata = {}
        persistent_provisioner = dependencies.persistent_provisioner
        recycle = read_recycle_record(metadata)
        if isinstance(recycle, dict) and recycle.get("phase") not in {
            None,
            "",
            "complete",
            "cancelled",
        }:
            recycler = dependencies.persistent_thread_recycler()
            if recycler is not None:
                await recycler.request_and_reconcile(
                    thread_id=thread_id,
                    reason="resume_during_recycle",
                    expected_build_sha=persistent_provisioner.expected_build_sha,
                    expected_project_id=(
                        str(thread.get("project_id"))
                        if thread.get("project_id")
                        else None
                    ),
                )
            return
        why = await files_come_before_the_agent(
            store,
            dependencies.container_provisioner,
            thread,
            lambda: ensure_session_workspace(
                thread_id,
                db=store,
                provisioner=dependencies.container_provisioner,
                suspension=dependencies.workspace_suspension,
                expected_runtime_generation=wake_authority.generation,
            ),
        )
        if why is not None:
            logger.warning(
                "magic-link wake: thread %s sleeps on without its workspace: %s",
                thread_id,
                why,
            )
            return
        await wake_pinned_session(
            store, thread_id, generation=wake_authority.generation
        )

        # Agent pod may also have been deleted on suspension
        # (workspace_suspension.py:502-504). Re-provision if a persistent
        # provisioner is configured. fire-and-forget — the agent's boot
        # will restore the LangGraph checkpoint and re-enter permission_check
        # for the same tool_call_id, where the select-first guard picks up
        # the decision we just UPDATEd.
        current = await store.get_thread(thread_id)
        if not same_thread_runtime_authority(current, wake_authority):
            return
        if persistent_provisioner is not None and not current.get("agent_id"):
            config_name = canonical_config_name(
                thread.get("config_name", "session_base")
            )
            emit_failure = dependencies.emit_session_provisioning_failure

            async def _create_after_magic_link() -> None:
                # This closure sits lexically inside the wake handler's
                # try/except, but it is scheduled as its own task — so that
                # handler NEVER sees anything raised here. Its own guard is the
                # only thing between a raise and a silently vanished wake.
                try:
                    result = await persistent_provisioner.create_agent_pod(
                        thread_id,
                        config_name=config_name,
                        expected_runtime_generation=wake_authority.generation,
                    )
                    if not result.usable:
                        logger.warning(
                            "magic-link persistent provisioning for thread %s "
                            "is %s (%s)",
                            thread_id,
                            result.status.value,
                            result.failure_class or "no-detail",
                        )
                        await emit_failure(
                            thread_id,
                            str(thread.get("user_id") or "") or None,
                            wake_authority,
                            f"magic-link wake provisioning {result.status.value}"
                            f" ({result.failure_class or 'no-detail'})",
                        )
                except Exception as exc:
                    logger.exception(
                        "magic-link persistent provisioning for thread %s raised: %s",
                        thread_id,
                        exc,
                    )
                    await emit_failure(
                        thread_id,
                        str(thread.get("user_id") or "") or None,
                        wake_authority,
                        str(exc),
                    )

            asyncio.create_task(
                _create_after_magic_link(),
                name=f"phase5-create-agent-{thread_id[:8]}",
            )
    except Exception as e:
        logger.warning(
            "magic-link wake task failed for thread %s: %s",
            thread_id,
            e,
        )


# ---------------------------------------------------------------------------
# Sweep bodies (the application owns their tasks, leader gates and shutdown)
# ---------------------------------------------------------------------------


async def thread_permission_notify_sweeper(
    shutdown_event: asyncio.Event,
    *,
    dependencies: SessionAttentionDependencies,
) -> None:
    """Background task: a permission request that has waited longer than
    HEADLESS_NOTIFY_AGE_S without a decision becomes a ``session_permission``
    feed row for the thread owner — ``high``, so the mail (with the two magic
    links) goes out now, and the row resolves when the gate is decided by any
    path. In-session gates are answered within seconds through the agent's
    LISTEN, so only abandoned ones ever get here.

    Runs every HEADLESS_NOTIFY_INTERVAL_S (default 30s). Idempotent: the
    feed row is keyed on the request id, and rows already recorded are
    filtered out so the magic-link tokens are minted once.

    Best-effort. Survives transient errors by logging and continuing.
    """
    interval_s = env_int("HEADLESS_NOTIFY_INTERVAL_S", 30)
    age_threshold_s = env_int("HEADLESS_NOTIFY_AGE_S", 30)
    logger.info(
        "Headless permission-notify sweeper started (interval=%ds, age_threshold=%ds)",
        interval_s,
        age_threshold_s,
    )
    store = dependencies.store
    cockpit_external_url = dependencies.cockpit_url()

    while not shutdown_event.is_set():
        try:
            async with store.acquire() as conn:
                rows = await conn.fetch(
                    "SELECT r.id, r.thread_id, r.tool_name, r.tool_args, "
                    "       r.requested_at, t.user_id, t.title "
                    "FROM thread_permission_requests r "
                    "JOIN threads t ON t.id = r.thread_id "
                    "WHERE r.status = 'pending' "
                    # The emailed approve/deny links name a tool and its
                    # arguments: an MCP server's question is answered in the
                    # Cockpit (knowledge-base/knowledge/features/
                    # mcp_client_2026_07_28_elicitation.md, follow-up E).
                    "  AND r.kind = 'tool' "
                    "  AND r.requested_at < now() - ($1::int * interval '1 second') "
                    "  AND NOT EXISTS ("
                    "    SELECT 1 FROM notifications n "
                    "    WHERE n.source_kind = 'permission_request' "
                    "      AND n.source_id = r.id::text"
                    "  ) "
                    "ORDER BY r.requested_at ASC "
                    "LIMIT 50",
                    age_threshold_s,
                )
            for row in rows:
                try:
                    result = await headless_notifications.record_permission_pending(
                        store,
                        dependencies.notification_service,
                        row=dict(row),
                        cockpit_external_url=cockpit_external_url,
                    )
                    if result.get("status") == "recorded":
                        logger.info(
                            "Recorded permission-pending notification "
                            "(thread=%s req=%s)",
                            str(row["thread_id"])[:8],
                            str(row["id"])[:8],
                        )
                except Exception as e:
                    logger.warning(
                        "Permission-pending notification failed (req=%s): %s",
                        str(row["id"])[:8],
                        e,
                    )
        except Exception as e:
            logger.warning("headless permission-notify sweep error: %s", e)
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=float(interval_s))
            break
        except asyncio.TimeoutError:
            pass
    logger.info("Headless permission-notify sweeper stopped")


# The stateless Sessions whose Pod the container idle release may save and
# retire: waiting longer than the wait period, with a ready Pod (its home
# folder on a volume or not) and no pending release, or with a pending idle
# release to retry. Officer and conference Sessions and Sessions set to "Never
# auto-suspend" are never listed as candidates for a new release, nor are
# Sessions with a pending follow-up ($6): asleep, they would refuse the message
# that wakes them and the follow-ups' own Resume. A release that has begun is
# listed whatever the Session's settings, class, backing or follow-ups say
# now: it must be finished or given back. With the feature switched off
# ($5 false) only the pending releases are listed: the switch means "begin no
# new release". Pending releases come first on every pass (a release that has
# begun is retried every time, and new releases are begun only in the slots
# they leave); within each group, candidates not offered before ($4) come
# first (then the oldest wait), and after them the ones offered before, the
# least recently offered first. A held release (its record has
# `attention_at`: it failed its bound of passes past its point of no return)
# is offered only once the wait period ($1) has passed since its last failure;
# until then its row says `held`, comes after the other pending releases and
# still fills its slot of the limit ($2), so no new release begins in it.
_DUE_IDLE_RELEASE_SESSIONS_SQL = """
SELECT t.id::text,
       (t.status = 'suspended') AS pending,
       (t.status = 'suspended'
        AND COALESCE(t.metadata->'idle_release' ? 'attention_at', false)
        AND COALESCE((t.metadata->'idle_release'->>'last_failure_at')::timestamptz
                       >= now() - make_interval(secs => $1::int), true)) AS held
  FROM threads t
  LEFT JOIN users u ON u.id = t.user_id
 WHERE t.execution_lane = 'stateless'
   AND (
         ($5::boolean
          AND COALESCE(t.metadata->'config_override'->'officer'->>'enabled', 'false') <> 'true'
          AND COALESCE(t.metadata->'config_override'->'officer'->>'conference', 'false') <> 'true'
          AND t.metadata->'workspace_container'->>'provisioner' = 'k8s'
          AND t.metadata->'_workspace_binding'->>'backing_id'
                LIKE ANY (ARRAY['k8s-pod:%', 'k8s-pvc:%'])
          AND COALESCE(
                NULLIF(t.metadata->'config_override'->'headless'->>'attention_sleep_minutes', '')::int,
                NULLIF(u.settings->'persistent_agent'->>'headless_attention_sleep_minutes', '')::int,
                $3::int) > 0
          AND t.status = 'awaiting_user'
          AND t.awaiting_user_since IS NOT NULL
          AND t.awaiting_user_since < now() - make_interval(secs => $1::int)
          AND t.metadata->'workspace_container'->>'status' = 'ready'
          AND COALESCE(t.metadata->'workspace_container'->'_snapshot_restore_required', 'false'::jsonb) <> 'true'::jsonb
          AND NOT (t.metadata ? '_stateless_workspace_retirement_pending')
          AND NOT EXISTS (SELECT FROM thread_submissions s
                           WHERE s.thread_id = t.id AND s.state = ANY($6::text[])))
      OR (t.status = 'suspended'
          AND t.metadata->'_stateless_workspace_retirement_pending' = 'true'::jsonb
          AND t.metadata->'_stateless_claim_retirement'->>'disposition' = 'suspended')
       )
 ORDER BY pending DESC,
          held,
          array_position($4::text[], t.id::text) NULLS FIRST,
          t.awaiting_user_since ASC NULLS LAST,
          t.id
 LIMIT $2
"""

#: The most Sessions the sweeper remembers having offered to the release.
IDLE_RELEASE_OFFERS_CAPACITY = 1024


class IdleReleaseOffers:
    """The Sessions this sweeper offered to the idle release, least recently
    offered first.

    The due list puts them after every candidate of their group (pending
    releases, then candidates for a new one) not offered before, so a
    Session the release keeps refusing (a held connection, a pending
    permission request) cannot hold a slot on every pass: the Sessions take
    turns. In memory only, for the life of the process (a restart resets the
    order and nothing else); nothing else reads it. At most
    :data:`IDLE_RELEASE_OFFERS_CAPACITY` ids, the least recently offered
    dropped first.
    """

    def __init__(self, capacity: int = IDLE_RELEASE_OFFERS_CAPACITY) -> None:
        self._capacity = capacity
        self._ids: OrderedDict[str, None] = OrderedDict()

    def offered(self, thread_id: str) -> None:
        """``thread_id`` was handed to the release: it goes last."""
        thread_id = str(thread_id)
        self._ids.pop(thread_id, None)
        self._ids[thread_id] = None
        while len(self._ids) > self._capacity:
            self._ids.popitem(last=False)

    def ordered(self) -> list[str]:
        return list(self._ids)

    def __len__(self) -> int:
        return len(self._ids)


async def _due_idle_release_rows(
    conn,
    *,
    wait_seconds: int,
    default_attention_minutes: int,
    limit: int,
    offered: Sequence[str] = (),
    begin_new: bool = True,
) -> list[tuple[str, bool, bool]]:
    """The due list's rows, at most ``limit``: each Session's id, whether
    its release is pending (has begun), and whether that release is held
    and its wait period has not passed (it fills its slot but is not to be
    offered). The arguments are :func:`due_idle_release_sessions`'s."""
    rows = await conn.fetch(
        _DUE_IDLE_RELEASE_SESSIONS_SQL,
        int(wait_seconds),
        int(limit),
        int(default_attention_minutes),
        [str(thread_id) for thread_id in offered],
        bool(begin_new),
        list(PENDING_STATES),
    )
    return [(str(row[0]), bool(row[1]), bool(row[2])) for row in rows]


async def due_idle_release_sessions(
    conn,
    *,
    wait_seconds: int,
    default_attention_minutes: int,
    limit: int,
    offered: Sequence[str] = (),
    begin_new: bool = True,
) -> list[tuple[str, bool]]:
    """The stateless Sessions due for an idle release, each with whether it
    is a pending release (one that has begun).

    ``offered`` lists the ids offered before, least recently offered first
    (:meth:`IdleReleaseOffers.ordered`). ``begin_new`` False (the feature
    switched off) lists only the Sessions with a pending idle release. Every
    pending release counts against ``limit``, a held one within its wait
    period too, though it is not listed. A candidate only: the release's
    Begin decides under the row lock.
    """
    rows = await _due_idle_release_rows(
        conn,
        wait_seconds=wait_seconds,
        default_attention_minutes=default_attention_minutes,
        limit=limit,
        offered=offered,
        begin_new=begin_new,
    )
    return [(thread_id, pending) for thread_id, pending, held in rows if not held]


async def due_idle_release_session_ids(
    conn,
    *,
    wait_seconds: int,
    default_attention_minutes: int,
    limit: int,
    offered: Sequence[str] = (),
    begin_new: bool = True,
) -> list[str]:
    """The ids of :func:`due_idle_release_sessions`, in its order."""
    due = await due_idle_release_sessions(
        conn,
        wait_seconds=wait_seconds,
        default_attention_minutes=default_attention_minutes,
        limit=limit,
        offered=offered,
        begin_new=begin_new,
    )
    return [thread_id for thread_id, _pending in due]


class _ReleasesInFlightWatch:
    """Says once when the same releases in flight take every slot of two
    passes in a row (they are not finishing, and no new release is begun
    until one does), and once when that ends.

    One full pass is not reported: a release that is simply still running at
    the next pass fills a limit of 1. The end does not say that new releases
    are begun again while the switch is off (none is begun then).
    """

    def __init__(self) -> None:
        self._previous: frozenset[str] | None = None
        self._reported = False

    def observe(self, pending: list[str], limit: int, *, begin_new: bool) -> None:
        full = limit > 0 and len(pending) >= limit
        current = frozenset(pending) if full else None
        if self._reported:
            if not full:
                logger.info(
                    "idle release: the idle releases in flight no longer fill "
                    "the limit%s",
                    "; new releases are begun again" if begin_new else "",
                )
                self._reported = False
        elif current is not None and current == self._previous:
            logger.warning(
                "idle release: the same %d idle releases in flight have filled "
                "the limit for two passes and are not finishing%s: %s",
                len(pending),
                "; no new release is begun until one does" if begin_new else "",
                ", ".join(pending),
            )
            self._reported = True
        self._previous = current


async def _submit_idle_stateless_sessions(
    dependencies: SessionAttentionDependencies,
    *,
    default_attention_minutes: int,
    offers: IdleReleaseOffers,
    in_flight: _ReleasesInFlightWatch,
) -> None:
    """Queue the idle stateless Sessions for the container idle release.

    Runs once the release service is built. With the feature switched off it
    hands over only the Sessions with a pending idle release, which the
    release finishes or gives back. A held release within its wait period is
    not handed over, but it is a release in flight: it fills its slot and
    ``in_flight`` sees it. Every id handed to the release goes last in
    ``offers``, whether or not it was queued and whatever the release
    answers. Never raises: a failure is logged once for the pass.
    """
    try:
        begin_new = container_idle_release_enabled()
        provider = getattr(dependencies, "idle_release_service", None)
        service = provider() if provider is not None else None
        if service is None:
            return
        limit = container_idle_release_max_per_tick()
        async with dependencies.store.acquire() as conn:
            due = await _due_idle_release_rows(
                conn,
                wait_seconds=container_idle_wait_seconds(),
                default_attention_minutes=default_attention_minutes,
                limit=limit,
                offered=offers.ordered(),
                begin_new=begin_new,
            )
        in_flight.observe(
            [thread_id for thread_id, pending, _held in due if pending],
            limit,
            begin_new=begin_new,
        )
        for thread_id, _pending, held in due:
            if held:
                continue
            offers.offered(thread_id)
            service.submit_session(thread_id)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning("idle release: the waiting Sessions could not be read: %s", exc)


# The awake stateless Sessions whose latest workspace creation is a restore
# whose Pod the cluster definitely refused: the candidates for the give-back
# (ContainerProvisioner.give_back_refused_stateless_restore), which decides
# under its own locks. Every condition mirrors the give-back's read,
# PostgresDB._refused_stateless_restore_on_conn in postgres.py, with the
# thread checks it takes from _stateless_runtime_creation_context and
# _stateless_runtime_creation_marker there, so that no Session is named where
# that read answers None:
# - the awake statuses are session_workspace_access._AWAKE_STATUSES, which
#   are also the statuses _stateless_runtime_creation_context lets a creation
#   go on in; no retirement or claim-loss key, no protected cloud;
# - the workspace record is Kubernetes, `deleted`, without a Pod
#   (`_runtime_incarnation` absent or null), with the restore marker true and
#   the four-key creation marker of the thread's generation, a `restore`,
#   attempted, replacing a released Pod named by its canonical UID;
# - the owner's latest reservation (highest reservation_generation) is a
#   restore of that generation without a runtime or Pod UID, carrying
#   `pod.refused`: still open (`mutating`, no unobserved effect whose window
#   for a late answer is still open: the same test as the give-back's read),
#   or cancelled (`aborted`, target `deleted`, storage preserved) with no
#   reservation of the owner open (the give-back itself requires that).
# The refusal itself (strictly parsed), the count of earlier give-backs and
# the pause are decided in Python with the give-back's own rules: see
# refused_stateless_restore_session_ids. Read only.
_REFUSED_STATELESS_RESTORE_SESSIONS_SQL = """
SELECT t.id::text AS thread_id,
       (r.external_effects -> 'pod' -> 'refused')::text AS refused,
       (t.metadata -> 'workspace_container' -> 'restore_refusals')::text AS refusals,
       t.metadata #>> '{workspace_container,_runtime_creation,replaces_uid}'
         AS replaces_uid,
       now() AS database_now
  FROM threads t
  CROSS JOIN LATERAL (
        SELECT o.*
          FROM managed_repository_workspace_creation_reservations o
         WHERE o.owner_kind = 'thread'
           AND o.owner_id = t.id
           AND o.scope = 'workspace_container'
         ORDER BY o.reservation_generation DESC
         LIMIT 1
       ) r
 WHERE t.execution_lane = 'stateless'
   AND t.status IN ('created', 'active', 'awaiting_user')
   AND jsonb_typeof(t.metadata) = 'object'
   AND NOT (t.metadata ?| ARRAY['_stateless_workspace_retirement_pending',
                                '_stateless_claim_retirement',
                                '_stateless_claim_loss_hold',
                                '_stateless_claim_losses'])
   AND COALESCE(t.metadata -> 'protected_cloud', 'false'::jsonb) = 'false'::jsonb
   AND (t.metadata #> '{workspace_container,provisioner}') = '"k8s"'::jsonb
   AND (t.metadata #> '{workspace_container,status}') = '"deleted"'::jsonb
   AND (t.metadata #> '{workspace_container,_snapshot_restore_required}')
         = 'true'::jsonb
   AND COALESCE(t.metadata #> '{workspace_container,_runtime_incarnation}',
                'null'::jsonb) = 'null'::jsonb
   AND NOT ((t.metadata -> 'workspace_container') ? '_stateless_runtime_creation')
   AND CASE WHEN jsonb_typeof(t.metadata #> '{workspace_container,_runtime_creation}')
                 = 'object'
            THEN (t.metadata #> '{workspace_container,_runtime_creation}')
                   ?& ARRAY['generation', 'mode', 'attempted', 'replaces_uid']
                 AND ((t.metadata #> '{workspace_container,_runtime_creation}')
                      - ARRAY['generation', 'mode', 'attempted', 'replaces_uid'])
                     = '{}'::jsonb
            ELSE false
       END
   AND (t.metadata #> '{workspace_container,_runtime_creation,generation}')
         = to_jsonb(t.runtime_generation::text)
   AND (t.metadata #> '{workspace_container,_runtime_creation,mode}')
         = '"restore"'::jsonb
   AND (t.metadata #> '{workspace_container,_runtime_creation,attempted}')
         = 'true'::jsonb
   AND jsonb_typeof(t.metadata #> '{workspace_container,_runtime_creation,replaces_uid}')
         = 'string'
   AND (t.metadata #>> '{workspace_container,_runtime_creation,replaces_uid}')
         ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
   AND r.operation_kind = 'restore'
   AND r.thread_runtime_generation = t.runtime_generation
   AND r.runtime_incarnation IS NULL
   AND r.pod_uid IS NULL
   AND jsonb_typeof(r.external_effects -> 'pod' -> 'refused') = 'object'
   AND CASE WHEN r.settled_at IS NULL
            THEN r.phase = 'mutating'
                 AND NOT EXISTS (
                       SELECT 1 FROM jsonb_each(r.external_effects) effect
                        WHERE effect.value ->> 'observed_uid' IS NULL
                          AND (effect.value ->> 'ambiguity_until')::timestamptz
                              > now())
            ELSE r.phase = 'aborted'
                 AND r.result_kind = 'aborted'
                 AND r.cancel_target_disposition = 'deleted'
                 AND r.cancel_resource_policy = 'preserve'
                 AND NOT EXISTS (
                       SELECT 1
                         FROM managed_repository_workspace_creation_reservations u
                        WHERE u.owner_kind = 'thread'
                          AND u.owner_id = t.id
                          AND u.scope = 'workspace_container'
                          AND u.settled_at IS NULL)
       END
"""


def _json_value(text: str | None) -> Any:
    return None if text is None else json.loads(text)


def _recorded_refusal_time(text: str | None) -> datetime | None:
    """When the cluster refused the Pod, read as the give-back reads it.

    Mirrors ``_recorded_pod_refusal`` in postgres.py: exactly ``status``,
    ``reason`` and ``at``; the status a whole 403 or 422; the time an ISO
    text with its time zone. Anything else answers None.
    """
    refused = _json_value(text)
    if not isinstance(refused, dict) or set(refused) != {"status", "reason", "at"}:
        return None
    status, reason, at = refused["status"], refused["reason"], refused["at"]
    if (
        type(status) is not int
        or status not in {403, 422}
        or not isinstance(reason, str)
        or not isinstance(at, str)
    ):
        return None
    try:
        refused_at = datetime.fromisoformat(at)
    except ValueError:
        return None
    return None if refused_at.tzinfo is None else refused_at


def _restore_refusals_given_back(text: str | None, *, replaces_uid: str) -> int | None:
    """How often the creation was given back for the same released Pod, read
    as the give-back reads ``restore_refusals``; None where it reads nothing."""
    record = _json_value(text)
    if record is None:
        return 0
    if not isinstance(record, dict):
        return None
    if record.get("replaces_uid") != replaces_uid:
        return 0
    count = record.get("count")
    if type(count) is not int or count < 0:
        return None
    return count


async def refused_stateless_restore_session_ids(conn, *, limit: int) -> list[str]:
    """The awake stateless Sessions whose restore Pod the cluster definitely
    refused and whose pause has passed, the oldest refusal first, at most
    ``limit``.

    One read-only query (:data:`_REFUSED_STATELESS_RESTORE_SESSIONS_SQL`).
    The refusal, the count of earlier give-backs and the pause
    (``restore_refusal_pause_seconds``) are then read as the give-back reads
    them, in database time. A candidate list only: the give-back decides
    under its own locks.
    """
    due: list[tuple[datetime, str]] = []
    for row in await conn.fetch(_REFUSED_STATELESS_RESTORE_SESSIONS_SQL):
        refused_at = _recorded_refusal_time(row["refused"])
        given_back = _restore_refusals_given_back(
            row["refusals"], replaces_uid=row["replaces_uid"]
        )
        if refused_at is None or given_back is None:
            continue
        pause = timedelta(seconds=restore_refusal_pause_seconds(given_back))
        if row["database_now"] >= refused_at + pause:
            due.append((refused_at, str(row["thread_id"])))
    due.sort()
    return [thread_id for _refused_at, thread_id in due[: max(int(limit), 0)]]


async def _drive_refused_stateless_restores(
    dependencies: SessionAttentionDependencies,
    *,
    limit: int | None = None,
) -> int:
    """Schedule the workspace ensure of every woken Session whose restore Pod
    the cluster refused, once the refusal's pause has passed.

    Nothing else runs that ensure until the person writes or connects again;
    its give-back asks for the Pod again. At most ``limit``, by default the
    idle release's per-pass limit, whatever the idle release's switch says.
    The scheduler is single flight and returns at once: this never waits for
    an ensure. Returns how many were scheduled. Never raises: a failure is
    logged once for the pass.
    """
    schedule = getattr(dependencies, "schedule_stateless_workspace_ensure", None)
    if schedule is None:
        return 0
    if limit is None:
        limit = container_idle_release_max_per_tick()
    scheduled = 0
    try:
        async with dependencies.store.acquire() as conn:
            thread_ids = await refused_stateless_restore_session_ids(conn, limit=limit)
        for thread_id in thread_ids:
            schedule(thread_id)
            scheduled += 1
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning(
            "Sessions whose restore Pod the cluster refused could not be read: %s",
            exc,
        )
    return scheduled


# The awake stateless Sessions whose restore Pod's give-back is due, the one
# that became due most recently first, at most $2. Two kinds:
#
# Overdue. The restore published its new Pod and its open restore
# reservation, bound to that Pod, is past the restore start deadline ($1
# seconds) in database time, by the clock ``restore_start_overdue`` reads
# (``restore_start_clock_sql``). Due since that clock plus the deadline, so
# among these the newest clock comes first (ruling P2-R22): a Session still
# overdue after its drive is one the give-back declined or could not finish
# (a Pod Kubernetes shows Ready that the ensure then refuses keeps its
# reservation open with the same clock), and a given-back one gets a new
# reservation and leaves the list until it is overdue again, then it is the
# newest. Oldest first, a few such Sessions would take every slot of every
# pass.
# - the thread is a stateless Session in a status a creation goes on in, its
#   metadata an object without a retirement or claim-loss key, not protected
#   cloud;
# - the workspace record is Kubernetes with the restore marker true and the
#   restore creation of the thread's generation, and names a Pod
#   (`_runtime_incarnation`);
# - the owner's latest reservation (highest reservation_generation) is a
#   restore of that generation, open and bound to that Pod.
#
# Retired (ruling P2-R23). A give-back's retirement of that Pod settled (in
# the give-back's own pass, or later in the clean-up sweep when it outlasted
# that pass or its hand-off answered "retryable"), and nothing completed the
# give-back: no count written for the Pod, no new Pod asked for. Due since
# the Pod's deletion settled (the time this Session became a candidate;
# its aborted reservation's clock is when the retirement began).
# - the thread as above;
# - the workspace record is Kubernetes, `deleted`, without a Pod, with the
#   restore marker true and the restore creation of the thread's generation,
#   still the Pod's (attempted, or naming the Pod as the one it replaces: a
#   row an older version re-armed), and names the reservation below
#   (`_creation_reservation_id`);
# - the owner's latest reservation is a restore of that generation bound to
#   a Pod, cancelled as a deletion that keeps the restore source
#   (`aborted`, deleted, storage kept, the restore still required); nothing
#   of the owner is open (no reservation, no cleanup record);
# - the Pod's newest cleanup record is the given-back deletion
#   (`given_back_restore_pod_deletion_sql`) of the thread's generation.
# The `retiring` stage (the Pod's deletion not settled, the record still
# naming the Pod) is not listed: an ensure there is refused before it
# reaches the give-back.
#
# A candidate list only: the give-back decides under its own locks.
_AWAKE_STATELESS_RESTORE_FROM_SQL = """
  FROM threads t
  CROSS JOIN LATERAL (
        SELECT o.*
          FROM managed_repository_workspace_creation_reservations o
         WHERE o.owner_kind = 'thread'
           AND o.owner_id = t.id
           AND o.scope = 'workspace_container'
         ORDER BY o.reservation_generation DESC
         LIMIT 1
       ) r"""

_AWAKE_STATELESS_RESTORE_WHERE_SQL = """
 WHERE t.execution_lane = 'stateless'
   AND t.status IN ('created', 'active', 'awaiting_user')
   AND jsonb_typeof(t.metadata) = 'object'
   AND NOT (t.metadata ?| ARRAY['_stateless_workspace_retirement_pending',
                                '_stateless_claim_retirement',
                                '_stateless_claim_loss_hold',
                                '_stateless_claim_losses'])
   AND COALESCE(t.metadata -> 'protected_cloud', 'false'::jsonb) = 'false'::jsonb
   AND (t.metadata #> '{workspace_container,provisioner}') = '"k8s"'::jsonb
   AND (t.metadata #> '{workspace_container,_snapshot_restore_required}')
         = 'true'::jsonb
   AND (t.metadata #> '{workspace_container,_runtime_creation,generation}')
         = to_jsonb(t.runtime_generation::text)
   AND (t.metadata #> '{workspace_container,_runtime_creation,mode}')
         = '"restore"'::jsonb
   AND r.operation_kind = 'restore'
   AND r.thread_runtime_generation = t.runtime_generation"""

# The newest cleanup record of the latest reservation's Pod, and whether it
# is that Pod's given-back deletion of the thread's generation. (The shape's
# own subqueries name their tables r and z; inside them those are theirs.)
_RESTORE_POD_NEWEST_CLEANUP_SQL = (
    """
  CROSS JOIN LATERAL (
        SELECT i.settled_at,
               ("""
    + given_back_restore_pod_deletion_sql("t.id")
    + """
                AND i.thread_runtime_generation = t.runtime_generation)
                 AS given_back
          FROM managed_repository_workspace_cleanup_intents i
         WHERE i.owner_kind = 'thread'
           AND i.owner_id = t.id
           AND i.scope = 'workspace_container'
           AND i.runtime_incarnation = r.runtime_incarnation
         ORDER BY i.intent_generation DESC
         LIMIT 1
       ) b"""
)

_OVERDUE_STATELESS_RESTORE_SESSIONS_SQL = (
    """
SELECT due.thread_id::text AS thread_id
  FROM (
SELECT t.id AS thread_id,
       """
    + restore_start_clock_sql("r")
    + """ + make_interval(secs => $1) AS due_at"""
    + _AWAKE_STATELESS_RESTORE_FROM_SQL
    + _AWAKE_STATELESS_RESTORE_WHERE_SQL
    + """
   AND jsonb_typeof(t.metadata #> '{workspace_container,_runtime_incarnation}')
         = 'string'
   AND r.settled_at IS NULL
   AND r.phase = 'runtime_bound'
   AND r.runtime_incarnation::text
         = (t.metadata #>> '{workspace_container,_runtime_incarnation}')
   AND r.external_mutation_started_at IS NOT NULL
   AND now() >= """
    + restore_start_clock_sql("r")
    + """ + make_interval(secs => $1)
 UNION ALL
SELECT t.id AS thread_id, b.settled_at AS due_at"""
    + _AWAKE_STATELESS_RESTORE_FROM_SQL
    + _RESTORE_POD_NEWEST_CLEANUP_SQL
    + _AWAKE_STATELESS_RESTORE_WHERE_SQL
    + """
   AND (t.metadata #> '{workspace_container,status}') = '"deleted"'::jsonb
   AND COALESCE(t.metadata #> '{workspace_container,_runtime_incarnation}',
                'null'::jsonb) = 'null'::jsonb
   AND ((t.metadata #> '{workspace_container,_runtime_creation,attempted}')
          = 'true'::jsonb
        OR (t.metadata #>> '{workspace_container,_runtime_creation,replaces_uid}')
          = r.runtime_incarnation::text)
   AND (t.metadata #>> '{workspace_container,_creation_reservation_id}')
         = r.id::text
   AND r.runtime_incarnation IS NOT NULL
   AND r.settled_at IS NOT NULL
   AND r.phase = 'aborted'
   AND r.result_kind = 'aborted'
   AND r.cancel_target_disposition = 'deleted'
   AND r.cancel_resource_policy = 'preserve'
   AND r.cancel_snapshot_restore_required IS TRUE
   AND b.given_back IS TRUE
   AND NOT EXISTS (
         SELECT 1
           FROM managed_repository_workspace_creation_reservations u
          WHERE u.owner_kind = 'thread'
            AND u.owner_id = t.id
            AND u.scope = 'workspace_container'
            AND u.settled_at IS NULL)
   AND NOT EXISTS (
         SELECT 1
           FROM managed_repository_workspace_cleanup_intents u
          WHERE u.owner_kind = 'thread'
            AND u.owner_id = t.id
            AND u.scope = 'workspace_container'
            AND u.settled_at IS NULL)
       ) due
 ORDER BY due.due_at DESC, due.thread_id
 LIMIT $2
"""
)


async def overdue_stateless_restore_session_ids(
    conn, *, limit: int, deadline_seconds: int
) -> list[str]:
    """The awake stateless Sessions whose restore Pod did not become ready
    within ``deadline_seconds``, or whose give-back's retirement of that Pod
    settled and nothing completed the give-back, the one due most recently
    first, at most ``limit``.

    One read-only query (:data:`_OVERDUE_STATELESS_RESTORE_SESSIONS_SQL`),
    which reads the deadline's clock as ``restore_start_overdue`` does. A
    candidate list only: the give-back decides under its own locks.
    """
    if limit <= 0:
        return []
    return [
        str(row["thread_id"])
        for row in await conn.fetch(
            _OVERDUE_STATELESS_RESTORE_SESSIONS_SQL, int(deadline_seconds), int(limit)
        )
    ]


async def _drive_overdue_stateless_restores(
    dependencies: SessionAttentionDependencies,
    *,
    limit: int,
) -> int:
    """Schedule the workspace ensure of every woken Session whose restore Pod
    did not become ready within the restore start deadline, or whose
    give-back's retirement of that Pod settled outside the give-back's pass.

    Nothing else runs that ensure once the person stopped writing; its
    give-back deletes the Pod (or finds it deleted) and asks for a new one.
    At most ``limit``, the one due most recently first. The
    scheduler is single flight and returns at once: this never waits for an
    ensure. Returns how many were scheduled. Never raises: a failure is logged
    once for the pass.
    """
    schedule = getattr(dependencies, "schedule_stateless_workspace_ensure", None)
    if schedule is None or limit <= 0:
        return 0
    scheduled = 0
    try:
        async with dependencies.store.acquire() as conn:
            thread_ids = await overdue_stateless_restore_session_ids(
                conn,
                limit=limit,
                deadline_seconds=container_restore_start_deadline_seconds(),
            )
        for thread_id in thread_ids:
            schedule(thread_id)
            scheduled += 1
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logger.warning(
            "Sessions whose restore Pod did not start in time could not be read: %s",
            exc,
        )
    return scheduled


async def attention_sleep_sweeper(
    shutdown_event: asyncio.Event,
    *,
    dependencies: SessionAttentionDependencies,
) -> None:
    """Background task: suspend threads stuck in awaiting_user past their TTL.

    Runs every HEADLESS_ATTENTION_SLEEP_INTERVAL_S (default 60s). Each
    qualifying pinned generation enters the same durable retirement funnel as
    owner End, settling to ``suspended`` only after generation-fenced staging
    and exact resource cleanup. Resume stays closed for the entire operation.

    Best-effort: a transient failure (DB unavailable, suspend service
    error) is logged and retried on the next tick.
    """
    interval_s = ATTENTION_SLEEP_INTERVAL_S
    ttl_minutes = ATTENTION_SLEEP_MINUTES
    logger.info(
        "Attention-sleep sweeper started (interval=%ds, ttl=%dmin)",
        interval_s,
        ttl_minutes,
    )
    store = dependencies.store
    idle_release_offers = IdleReleaseOffers()
    idle_releases_in_flight = _ReleasesInFlightWatch()

    while not shutdown_event.is_set():
        try:
            # A disconnect intentionally leaves a short TTL grace so reloads
            # and multi-tab handoffs never flicker. If a turn reached its
            # natural pause inside that grace, converge it once the queue is
            # durably done and the final client TTL has expired. This is
            # independent of workspace suspension being enabled.
            try:
                promoted = await promote_expired_stateless_pauses(store, limit=50)
                if promoted:
                    logger.info(
                        "presence expiry promoted %d stateless thread(s) "
                        "to awaiting_user",
                        len(promoted),
                    )
            except Exception as exc:
                # Presence convergence is additive. It must never suppress the
                # pre-existing awaiting_user suspension sweep on the same tick.
                logger.warning("presence expiry promotion failed: %s", exc)
            if dependencies.workspace_suspension.is_enabled:
                async with store.acquire() as conn:
                    # Phase 6: per-thread TTL resolution. Priority order is
                    # (1) thread.metadata.config_override.headless overrides,
                    # (2) users.settings.persistent_agent overrides,
                    # (3) the global HEADLESS_ATTENTION_SLEEP_MINUTES default.
                    # ttl <= 0 disables the watchdog for that thread, matching
                    # the cockpit UX of "Never auto-suspend".
                    rows = await conn.fetch(
                        "SELECT t.id, t.status, t.execution_lane, "
                        "       t.runtime_generation, t.agent_id, "
                        "       t.runtime_attach_token "
                        "FROM threads t "
                        "LEFT JOIN users u ON u.id = t.user_id "
                        "WHERE t.status = 'awaiting_user' "
                        "  AND t.execution_lane <> 'stateless' "
                        "  AND t.awaiting_user_since IS NOT NULL "
                        # Officer sessions never sleep via attention-sleep —
                        # their lifecycle belongs to the officer watchdog
                        # (centurion.md §4). Belt-and-suspenders: the agent
                        # side already skips the awaiting_user flip for them.
                        "  AND COALESCE(t.metadata->'config_override'->'officer'"
                        "->>'enabled','false') <> 'true' "
                        "  AND COALESCE("
                        "    NULLIF(t.metadata->'config_override'->'headless'->>'attention_sleep_minutes', '')::int, "
                        "    NULLIF(u.settings->'persistent_agent'->>'headless_attention_sleep_minutes', '')::int, "
                        "    $1::int"
                        "  ) > 0 "
                        "  AND t.awaiting_user_since < now() - make_interval(mins => COALESCE("
                        "    NULLIF(t.metadata->'config_override'->'headless'->>'attention_sleep_minutes', '')::int, "
                        "    NULLIF(u.settings->'persistent_agent'->>'headless_attention_sleep_minutes', '')::int, "
                        "    $1::int"
                        "  )) "
                        "ORDER BY t.awaiting_user_since ASC "
                        "LIMIT 50",
                        int(ttl_minutes),
                    )

                for row in rows:
                    thread_id = str(row["id"])
                    try:
                        result = await dependencies.thread_retirement_operations().end_thread_flow(
                            thread_id,
                            dict(row),
                            permanent=False,
                            force=False,
                            expected_runtime_generation=str(row["runtime_generation"]),
                            expected_agent_id=(
                                str(row["agent_id"])
                                if row["agent_id"] is not None
                                else None
                            ),
                            expected_attach_token=(
                                str(row["runtime_attach_token"])
                                if row["runtime_attach_token"] is not None
                                else None
                            ),
                            settle_status="suspended",
                        )
                        if result.get("status") == "suspended":
                            logger.info(
                                "attention-sleep: thread %s suspended (was "
                                "awaiting_user >%dm)",
                                thread_id,
                                ttl_minutes,
                            )
                        else:
                            logger.info(
                                "attention-sleep: exact retirement declined "
                                "for thread %s (%s)",
                                thread_id,
                                result.get("status"),
                            )
                    except Exception as e:
                        logger.warning(
                            "attention-sleep: suspend failed for thread %s: %s",
                            thread_id,
                            e,
                        )
        except Exception as e:
            logger.warning("attention-sleep sweep error: %s", e)

        # Idle stateless Sessions: their Pods are saved and released by the
        # container idle release (its own switch, not workspace suspension's;
        # off, pending releases are still finished or given back).
        await _submit_idle_stateless_sessions(
            dependencies,
            default_attention_minutes=int(ttl_minutes),
            offers=idle_release_offers,
            in_flight=idle_releases_in_flight,
        )
        # Woken Sessions whose restore Pod the cluster refused: their ensure is
        # scheduled again once the refusal's pause has passed, whatever the
        # idle release's switch says. Then, sharing that per-pass limit, woken
        # Sessions whose restore Pod did not start in time, or whose
        # give-back's retirement of that Pod settled outside its pass, the
        # one due most recently first. No step raises, so none skips another.
        restore_limit = container_idle_release_max_per_tick()
        refused_restores = await _drive_refused_stateless_restores(
            dependencies, limit=restore_limit
        )
        await _drive_overdue_stateless_restores(
            dependencies, limit=restore_limit - refused_restores
        )

        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=float(interval_s))
            break
        except asyncio.TimeoutError:
            pass

    logger.info("Attention-sleep sweeper stopped")


__all__ = [
    "ATTENTION_SLEEP_INTERVAL_S",
    "ATTENTION_SLEEP_MINUTES",
    "IDLE_RELEASE_OFFERS_CAPACITY",
    "IdleReleaseOffers",
    "SessionAttentionDependencies",
    "attention_sleep_sweeper",
    "due_idle_release_session_ids",
    "due_idle_release_sessions",
    "overdue_stateless_restore_session_ids",
    "refused_stateless_restore_session_ids",
    "thread_permission_notify_sweeper",
    "wake_after_permission_decision",
    "wake_stateless_after_permission_decision",
]
