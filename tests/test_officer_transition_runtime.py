"""The transition must survive the gap between post vacancy and soft End."""

from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest
from fastapi import HTTPException

from orchestrator import main
from orchestrator.application import controls
from orchestrator.database.repositories import officer_transition as transition
from orchestrator.routers import thread_lifecycle
from orchestrator.services import thread_retirement
from orchestrator.services import agent_provisioner as agents
from orchestrator.services import persistent_provisioner as persistent
from tests import test_persistent_recycler_real_postgres as fixtures

pg_dsn = fixtures.pg_dsn
_schema_applied = fixtures._schema_applied
db = fixtures.db


@pytest.mark.asyncio
@pytest.mark.parametrize("public_end", [False, True], ids=["transition", "soft-end"])
async def test_retirement_retries_after_ack_and_preserves_history(
    db, monkeypatch, public_end
):
    ids = await fixtures._seed(db, protected_agent_pod=True, workspace_claim=True)
    thread_id = ids["thread"]
    project_id = ids["project"]
    await db.execute(
        """INSERT INTO thread_messages(thread_id,role,content,seq)
           VALUES ($1,'human','prior conversation',1)""",
        UUID(thread_id),
    )
    await db.execute(
        """INSERT INTO jobs(project_id, user_id, created_by_thread_id, description, status)
           SELECT $1,$2,$3,'completed officer work','completed' FROM generate_series(1,5)""",
        UUID(project_id),
        UUID(ids["user"]),
        UUID(thread_id),
    )
    await db.enqueue_session_wake_event(
        thread_id,
        source="legate",
        dedup_key="note",
        payload={"text": "test"},
        project_id=project_id,
    )
    await db.execute(
        "INSERT INTO project_loops (project_id, scheduling) VALUES ($1,'officer')",
        UUID(project_id),
    )

    # Only the external runtime is simulated. The durable retirement token,
    # acknowledgement, post transaction and final settlement use PostgreSQL.
    provisioner = MagicMock(is_available=False)
    provisioner.ensure_agent_workspace_claim = AsyncMock(
        return_value=f"pvc-{thread_id}"
    )
    provisioner.delete_agent_pod_exact = AsyncMock()
    provisioner.delete_agent_workspace_claim_exact = AsyncMock()
    resources = main.app.state.resources
    monkeypatch.setattr(persistent, "persistent_provisioner", provisioner)
    monkeypatch.setattr(agents, "agent_provisioner", provisioner)
    monkeypatch.setattr(resources, "postgres_db", db)
    monkeypatch.setattr(
        resources.session_router, "teardown_route", AsyncMock(return_value=True)
    )

    if public_end:
        # Simulate the external agent's idle attestation. Use the same
        # non-permanent, non-forced route the operator's MCP client uses.
        monkeypatch.setattr(
            thread_retirement, "thread_turn_in_flight", AsyncMock(return_value=False)
        )

    async def end():
        thread = await db.get_thread(thread_id)
        if public_end:
            deps = thread_lifecycle.ThreadLifecycleRouteDependencies(
                store=db,
                retirement=controls.thread_retirement_operations(resources),
                resume=MagicMock(),
                require_thread_owner=AsyncMock(return_value=({}, thread)),
            )
            return await thread_lifecycle.end_thread(
                thread_id, MagicMock(), dependencies=deps
            )
        return await controls.thread_retirement_operations(resources).end_thread_flow(
            thread_id,
            dict(thread),
            permanent=False,
            force=True,
            officer_retire_reason=transition.REASON,
            officer_post_required=True,
            include_officer_handoff=True,
        )

    async def history():
        row = await db.fetchrow(
            "SELECT thread_id,incarnations FROM project_officers WHERE project_id=$1",
            UUID(project_id),
        )
        assert row["thread_id"] is None
        return fixtures._json(row["incarnations"])

    assert (await end())["status"] == "ending"
    entries = await history()
    assert len(entries) == 1
    if public_end:
        assert entries[0]["reason"] == "retired"
    else:
        assert entries[0]["pending_notes"] == 1
        assert entries[0]["reason"] == transition.REASON
    async with db.acquire() as conn:
        assert await transition.finish_project(conn, project_id) is None
    provisioner.delete_agent_pod_exact.assert_not_awaited()
    provisioner.delete_agent_workspace_claim_exact.assert_not_awaited()

    pending = await db.get_thread(thread_id)
    authority = {
        "token": str(pending["runtime_retirement_token"]),
        "generation": str(pending["runtime_generation"]),
        "context": fixtures._json(pending["runtime_retirement_context"]),
    }
    await fixtures._authorize_and_ack(db, ids, authority)
    with pytest.raises(HTTPException) as outage:
        await end()
    assert outage.value.status_code == 503
    assert outage.value.detail["code"] == "pinned_retirement_retry_pending"
    async with db.acquire() as conn:
        assert await transition.finish_project(conn, project_id) is None

    provisioner.is_available = True
    assert (await end())["status"] == "ended"
    # Soft End retains the claim. A release must arrange separate exact cleanup.
    provisioner.ensure_agent_workspace_claim.assert_awaited_once()
    assert (
        provisioner.ensure_agent_workspace_claim.await_args.kwargs["expected_pvc_uid"]
        == f"pvc-{thread_id}"
    )
    provisioner.delete_agent_workspace_claim_exact.assert_not_awaited()
    assert await history() == entries
    async with db.acquire() as conn:
        assert await transition.finish_project(conn, project_id) == (1, 1)
        assert await transition.finish_project(conn, project_id) == (0, 0)
    ended = await db.get_thread(thread_id)
    assert ended["status"] == "ended"
    assert ended["runtime_retirement_token"] is None
    assert str(ended["user_id"]) == ids["user"]
    assert (
        await db.fetchval(
            "SELECT content FROM thread_messages WHERE thread_id=$1 AND role='human'",
            UUID(thread_id),
        )
        == "prior conversation"
    )
    assert (
        await db.fetchval(
            "SELECT count(*) FROM jobs WHERE created_by_thread_id=$1 AND status='completed' AND project_id=$2",
            UUID(thread_id),
            UUID(project_id),
        )
        == 5
    )
    assert (
        await db.fetchval(
            "SELECT count(*) FROM automations WHERE project_id=$1", UUID(project_id)
        )
        == 0
    )
