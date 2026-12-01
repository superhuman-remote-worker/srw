"""The idle episode of a container job that waits for a person.

This is develop's own opener for container jobs. The M4 branch has a module
of the same name that opens episodes at the source transactions (the writes
that park a job for a person) and needs tables that exist only there. At the
merge M4's version replaces this body, and
:func:`reconcile_container_job_wait_on_conn` stays as the catch-up that the
lifecycle tick runs for each bound job workspace.

The episode is written only through
:func:`shared.workspace_idle_store.apply_idle_transition_on_conn`; this module
never writes ``workspace_idle_revision`` or ``workspace_idle_episode`` itself.
Nothing here releases a workspace. An episode whose runtime backend is ``vm``
belongs to the VM idle path and is never touched. With the switch off a
``kubernetes`` episode is ended, so turning the switch off is a rollback and
a wait that ends unseen does not keep its old clock.
"""

from __future__ import annotations

import json
import logging
from uuid import UUID, uuid4

from orchestrator.services.container_idle_settings import (
    container_idle_release_enabled,
)
from shared.container_idle_wait import (
    container_job_runtime_identity,
    container_job_wait_kind,
)
from shared.workspace_idle_policy import IdlePolicyError, read_episode
from shared.workspace_idle_store import apply_idle_transition_on_conn

logger = logging.getLogger(__name__)


def _decoded(value):
    return json.loads(value) if isinstance(value, str) else value


async def _holds_container_episode(conn, job_id: UUID) -> bool:
    """Whether the job holds an open ``kubernetes`` episode; takes no lock."""
    return (
        await conn.fetchval(
            "SELECT 1 FROM jobs WHERE id=$1 AND workspace_idle_episode IS NOT NULL "
            "AND workspace_idle_episode#>>'{runtime_identity,backend}'='kubernetes'",
            job_id,
        )
        is not None
    )


async def reconcile_container_job_wait_on_conn(conn, *, job_id: UUID) -> str:
    """Open, keep, rebind or close the job's idle episode under its row lock.

    Returns one of:

    - ``"entered"``: the job waits on a Pod and either has no episode, or its
      episode times another kind of wait. A changed kind means the earlier
      wait ended between two ticks, so the clock restarts: a new episode
      (new id, new wait key, fresh ``entered_at``) replaces the open one in
      the same transition, on the current Pod even if the Pod changed too.
    - ``"kept"``: the episode times this kind of wait on the current Pod.
    - ``"rebound"``: the episode times this kind of wait on another Pod; it
      moves to the current Pod and keeps its ``entered_at``.
    - ``"exited"``: the job no longer waits, or no longer has a ready Pod, or
      the switch is off. With the switch off this is the only transition:
      the open ``kubernetes`` episode ends on its own runtime identity.
    - ``"none"``: row gone, nothing to time, a ``vm`` episode, switch off
      without a ``kubernetes`` episode, or the store refused the transition
      (for example ``episode_changed``).

    The caller owns the transaction; a refused transition writes nothing.
    With the switch off a job without a ``kubernetes`` episode is neither
    locked nor written.
    """
    if not conn.is_in_transaction():
        raise RuntimeError(
            "reconcile_container_job_wait_on_conn needs an open transaction"
        )
    switch_on = container_idle_release_enabled()
    if not switch_on and not await _holds_container_episode(conn, job_id):
        return "none"
    row = await conn.fetchrow(
        "SELECT id,status,assigned_agent_id,context,"
        "workspace_idle_revision,workspace_idle_episode "
        "FROM jobs WHERE id=$1 FOR UPDATE",
        job_id,
    )
    if row is None:
        return "none"
    context = _decoded(row["context"])
    if not isinstance(context, dict):
        context = {}
    revision = row["workspace_idle_revision"]
    try:
        episode = read_episode(
            _decoded(row["workspace_idle_episode"]), revision=revision
        )
        if episode is not None and episode.runtime_identity.backend != "kubernetes":
            return "none"
        if not switch_on:
            if episode is None:
                return "none"
            await apply_idle_transition_on_conn(
                conn,
                runtime=episode.runtime_identity,
                event="exit",
                expected_revision=revision,
                expected_episode_id=episode.episode_id,
            )
            return "exited"
        wait_kind = container_job_wait_kind(
            status=row["status"],
            assigned_agent_id=row["assigned_agent_id"],
            context=context,
        )
        identity = container_job_runtime_identity(str(row["id"]), context)
        waiting = wait_kind is not None and identity is not None
        if episode is None and not waiting:
            return "none"
        if episode is None or (waiting and episode.wait_kind != wait_kind):
            # With an open episode, the store's `enter` under a new wait key
            # replaces it in one transition.
            await apply_idle_transition_on_conn(
                conn,
                runtime=identity,
                event="enter",
                expected_revision=revision,
                expected_episode_id=episode.episode_id if episode else None,
                wait_kind=wait_kind,
                wait_key=str(uuid4()),
            )
            return "entered"
        if not waiting:
            await apply_idle_transition_on_conn(
                conn,
                runtime=episode.runtime_identity,
                event="exit",
                expected_revision=revision,
                expected_episode_id=episode.episode_id,
            )
            return "exited"
        if episode.runtime_identity == identity:
            return "kept"
        await apply_idle_transition_on_conn(
            conn,
            runtime=identity,
            event="rebind",
            expected_revision=revision,
            expected_episode_id=episode.episode_id,
        )
        return "rebound"
    except IdlePolicyError as exc:
        logger.info("Idle episode of job %s left as it is: %s", job_id, exc)
        return "none"


__all__ = ["reconcile_container_job_wait_on_conn"]
