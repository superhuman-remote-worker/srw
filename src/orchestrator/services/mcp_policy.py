"""Issue a refresh handle for an attested delivery. Recheck assignment and attachment on every use."""

import json
from uuid import UUID

from fastapi import HTTPException

from orchestrator.security.crypto import decrypt, encrypt
from shared.mcp_selection import checked_selection

CAPABILITY = "mcp_tool_selection_v1"


def needs_selection(entries):
    return any(
        isinstance(entry, dict) and "tool_selection" in entry for entry in entries or ()
    )


def bind_selection(
    entries, *, kind, execution, agent=None, generation=None, attach=None, claim=None
):
    """The opaque handle grants only a policy read, never a credential."""
    for entry in entries or ():
        if not isinstance(entry, dict) or "tool_selection" not in entry:
            continue
        entry["selection_handle"] = encrypt(
            json.dumps(
                {
                    "purpose": CAPABILITY,
                    "connector": str(entry["datasource_id"]),
                    "kind": kind,
                    "execution": str(execution),
                    "agent": str(agent or ""),
                    "generation": str(generation or ""),
                    "attach": str(attach or ""),
                    "claim": claim,
                }
            )
        )


async def current_selection(store, handle):
    from orchestrator.security.crypto import DecryptionError

    try:
        proof = json.loads(decrypt(handle))
        if proof["purpose"] != CAPABILITY or proof["kind"] not in ("job", "thread"):
            raise ValueError()
        execution, connector = UUID(proof["execution"]), UUID(proof["connector"])
    except (ValueError, KeyError, TypeError, DecryptionError):
        raise HTTPException(403, "Invalid selection binding") from None
    if proof["kind"] == "job":
        assignment = """FROM jobs x JOIN job_datasources j ON j.job_id=x.id
            WHERE x.id=$1 AND j.datasource_id=$2 AND x.status IN ('created','processing')"""
        pinned = "x.assigned_agent_id::text=$3"
    else:
        assignment = """FROM threads x WHERE x.id=$1 AND x.metadata->'datasource_ids' ? $2::uuid::text
            AND x.status IN ('created','active','idle','awaiting_user') AND x.runtime_retirement_authorized_at IS NULL"""
        pinned = """x.agent_id::text=$3 AND x.runtime_generation::text=$4 AND x.runtime_attach_token::text=$5"""
    if proof["claim"] is not None:
        fence = """x.execution_lane='stateless' AND EXISTS (
            SELECT 1 FROM run_queue q WHERE q.unit_id=x.id AND q.state='leased'
            AND q.lease_token=$3 AND q.leased_by=$4 AND q.leased_until>clock_timestamp() AND q.unit_kind=$5)"""
        params = [
            proof["claim"],
            proof["agent"],
            "session_turn" if proof["kind"] == "thread" else "worker_batch",
        ]
    else:
        fence = "x.execution_lane='pinned' AND " + pinned
        params = [proof["agent"]]
        if proof["kind"] == "thread":
            params.extend([proof["generation"], proof["attach"]])
    async with store.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT mcp_tool_selection($2::uuid) AS selection, "
            "extract(epoch FROM statement_timestamp())::float8 + 30 AS expiry "
            + assignment
            + " AND "
            + fence,
            execution,
            connector,
            *params,
        )
    if not row or not row["selection"]:
        raise HTTPException(403, "Inactive selection binding")
    raw = row["selection"]
    try:
        selection = checked_selection(json.loads(raw) if isinstance(raw, str) else raw)
    except ValueError:
        raise HTTPException(403, "Unreadable tool selection") from None
    return {"tool_selection": selection, "selection_expires_at": row["expiry"]}
