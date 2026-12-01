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
belongs to the VM idle path and is never touched.
"""

from __future__ import annotations

import json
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


def _decoded(value):
    return json.loads(value) if isinstance(value, str) else value


async def reconcile_container_job_wait_on_conn(conn, *, job_id: UUID) -> str:
    """Open, keep, rebind or close the job's idle episode under its row lock.

    Returns ``"entered"``, ``"kept"``, ``"rebound"``, ``"exited"`` or
    ``"none"`` (switch off, row gone, nothing to time, a ``vm`` episode, or
    the store refused the transition, for example ``episode_changed``).
    The caller owns the transaction; a refused transition writes nothing.
    """
    if not conn.is_in_transaction():
        raise RuntimeError(
            "reconcile_container_job_wait_on_conn needs an open transaction"
        )
    if not container_idle_release_enabled():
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
        wait_kind = container_job_wait_kind(
            status=row["status"],
            assigned_agent_id=row["assigned_agent_id"],
            context=context,
        )
        identity = container_job_runtime_identity(str(row["id"]), context)
        waiting = wait_kind is not None and identity is not None
        if episode is None:
            if not waiting:
                return "none"
            await apply_idle_transition_on_conn(
                conn,
                runtime=identity,
                event="enter",
                expected_revision=revision,
                expected_episode_id=None,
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
    except IdlePolicyError:
        return "none"


__all__ = ["reconcile_container_job_wait_on_conn"]
