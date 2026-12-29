"""Who cancelled a job: written with the cancel, shown with the job.

``cancelled`` alone does not say whether somebody stopped the work on purpose.
An officer that finds one of its jobs cancelled has to know: it asks before it
starts the work again. So the write that cancels the job also keeps who asked
for it, in ``jobs.context``.

A person is the one behind the call: a Cockpit user, a client with their token,
or their own session. An officer and a job act by themselves, so they are an
``agent``. A cancel of the platform itself (a time limit, an account that is
deleted) has no canceller, and takes an earlier one away.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any
from uuid import UUID

CANCELLER_CONTEXT_KEY = "_cancelled_by"

PERSON = "person"
AGENT = "agent"

#: Runtime actors that speak for the person in front of them.
_PERSONS_SESSION = frozenset({"human", "conference"})


async def canceller_of_request(
    db: Any, request: Any, user: Mapping[str, Any] | None
) -> dict[str, Any]:
    """Who sends this cancel. The route has authorized it already.

    ``user`` is the caller the gate returned: ``None`` for an internal call,
    also for one that names the user it is made for. A credential that is no
    longer valid still says who holds it; this decides nothing but the record.
    """
    if user is not None:
        return {"kind": PERSON, "user_id": str(user["id"])}

    from orchestrator.security.access import DELEGATED_USER_HEADER
    from orchestrator.services.runtime_actor import identify_runtime_actor

    actor = await identify_runtime_actor(db, request)
    user_id = request.headers.get(DELEGATED_USER_HEADER, "").strip() or None
    if actor is None:
        # A person's MCP client names its user, the agent's runtime nobody.
        return {"kind": PERSON, "user_id": user_id} if user_id else {"kind": AGENT}
    if actor.caller_kind in _PERSONS_SESSION:
        found = {"kind": PERSON, "user_id": actor.user_id or user_id}
    else:
        found = {"kind": AGENT, "job_id": await _job_of(db, actor.grant_id)}
    found["thread_id"] = actor.thread_id
    return {key: value for key, value in found.items() if value}


async def _job_of(db: Any, grant_id: str | None) -> str | None:
    if not grant_id:
        return None
    async with db.acquire() as conn:
        job_id = await conn.fetchval(
            "SELECT job_id FROM officer_job_grants WHERE grant_id=$1", UUID(grant_id)
        )
    return str(job_id) if job_id else None


async def record_canceller_on_conn(
    conn: Any, job_id: UUID, canceller: Mapping[str, Any] | None
) -> None:
    """In the transaction that has just cancelled the job, in a write of its own:
    the one that ends a job may not change other parts of its context."""
    await conn.execute(
        "UPDATE jobs SET context = (COALESCE(context, '{}'::jsonb) - $2::text) "
        "|| CASE WHEN $3::jsonb IS NULL THEN '{}'::jsonb ELSE jsonb_build_object("
        "$2::text, $3::jsonb || jsonb_build_object('at', to_jsonb(now()))) END "
        "WHERE id=$1 AND ($3::jsonb IS NOT NULL OR context ? $2::text)",
        job_id,
        CANCELLER_CONTEXT_KEY,
        json.dumps(dict(canceller)) if canceller else None,
    )


async def cancelled_by(db: Any, job: Mapping[str, Any]) -> dict[str, Any] | None:
    """The job's ``cancelled_by``, as people and agents read it.

    ``None`` for a job that is not cancelled now, for one the platform
    cancelled and for one from before this was kept. ``name`` is the person's
    name today, so a deleted account leaves none.
    """
    if job.get("status") != "cancelled":
        return None
    context = job.get("context")
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except ValueError:
            return None
    record = (
        context.get(CANCELLER_CONTEXT_KEY) if isinstance(context, Mapping) else None
    )
    if not isinstance(record, Mapping) or record.get("kind") not in (PERSON, AGENT):
        return None
    shown = {
        key: record.get(key) for key in ("kind", "user_id", "job_id", "thread_id", "at")
    }
    person = await db.get_user(str(shown["user_id"])) if shown["user_id"] else None
    shown["name"] = (person or {}).get("display_name")
    return shown
