"""A live-session job's dispatch injection; live_session_jobs.md §4.2.

``config.live_session`` tells the job which session it is in and where the
connector's pod is: ``{session_id, connector_id, provider_session_id,
endpoint_url}``. No secret: the voice subagent authenticates to the pod with
the job's lease for the connector, which normal lease delivery puts on the
connector's entry.

A job that already ended as ``failed`` and was resumed also gets
``resumed_after_failure``: a pinned one starts without its checkpoint and
reads its session's journal from the beginning, where the failure of the voice
still stands, and must not fail on it a second time (browser_live_talk.md
§4.11). ``jobs.failed_at`` keeps the first failure across every resume.
"""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID

from orchestrator.services.live.pods import pod_endpoint
from orchestrator.services.live.store import LiveSessionStore


async def live_session_config(db: Any, job: dict[str, Any]) -> dict[str, Any] | None:
    context = job.get("context") or {}
    if isinstance(context, str):
        context = json.loads(context)
    block = context.get("live_session") if isinstance(context, dict) else None
    session_id = block.get("session_id") if isinstance(block, dict) else None
    if not session_id:
        return None
    session = await LiveSessionStore(db).get(session_id, job_id=job["id"])
    if session is None:
        raise ValueError("The live session is not bound to this job")
    connector_id = str(session["connector_id"]) if session.get("connector_id") else ""
    endpoint = await pod_endpoint(db, connector_id) if connector_id else None
    config = {
        "session_id": str(session["id"]),
        "connector_id": connector_id,
        "provider_session_id": session["provider_session_id"],
        # Which engine speaks: it decides how a text to say at once is worded.
        "model": session.get("model") or "",
        "endpoint_url": endpoint or "",
    }
    async with db.acquire() as conn:
        failed_before = await conn.fetchval(
            "SELECT failed_at IS NOT NULL FROM jobs WHERE id = $1",
            UUID(str(job["id"])),
        )
    if failed_before:
        config["resumed_after_failure"] = True
    return config
