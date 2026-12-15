"""Authenticated jobs launch independent work in their current project."""

from uuid import UUID

import pytest
from fastapi import HTTPException
from orchestrator.services import runtime_actor
from orchestrator.services.datasource_policy_errors import (
    DatasourceMaterializationAuthorizationError,
)
from tests import test_officer_loop_real_postgres as loop
from tests.test_runtime_actor_authorization import _request
from shared.network_tiers import NetworkTierRefused

pg, db, home = loop.pg, loop.db, loop.home


@pytest.mark.asyncio
@pytest.mark.parametrize("officer", [True, False])
async def test_authenticated_job_origin_is_current_and_independent(
    db, home, officer, monkeypatch
):
    from tests.test_network_tier_admission import THREE

    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", THREE)
    if officer:
        pair = await loop._officer(db, home)
        creator = await loop.TestRunNow()._run(db, pair.worker)
    else:
        creator = await db.create_job(
            description="Manager",
            project_id=home.project,
            user_id=home.owner,
            origin="user",
        )
    creator_id = str(creator["id"])
    await loop._end(db, creator_id, "processing")
    await db.execute(
        "UPDATE projects SET network_tier='home-allowed' WHERE id=$1",
        UUID(home.project),
    )
    await db.execute(
        "UPDATE jobs SET network_tier='no-internet' WHERE id=$1", UUID(creator_id)
    )

    async def issue():
        actor = await runtime_actor.mint_worker_runtime_actor(
            db, project_id=home.project, user_id=home.owner, job_id=creator_id
        )
        assert actor.officer_memory == ("write" if officer else None)
        req = _request(actor.access_credential)
        req.headers = req.headers.mutablecopy()
        req.headers["X-MCP-User-Id"] = home.owner
        req.headers["X-MCP-Scope"] = "project:" + home.project
        grant = await runtime_actor.job_creator_grant(db, req)
        req.headers["X-MCP-Scope"] = "project:" + creator_id
        with pytest.raises(HTTPException):
            await runtime_actor.job_creator_grant(db, req)
        return grant

    stale = await issue()
    grant = await issue()

    async def launch(g=grant, **overrides):
        return await db.create_job(
            description="Independent",
            project_id=home.project,
            user_id=home.owner,
            origin="job",
            creator_grant_id=g,
            **overrides,
        )

    with pytest.raises(DatasourceMaterializationAuthorizationError):
        await launch(stale)
    with pytest.raises(NetworkTierRefused):
        await launch(requested_network_tier="home-allowed", caller_is_admin=True)
    job = await launch()
    row = await db.get_job(str(job["id"]))
    assert row["origin"] == ("officer" if officer else "job")
    assert str(row["creator_job_id"]) == creator_id
    assert row["parent_job_id"] is None and not row["wake_on_complete"]
    assert row["network_tier"] == "no-internet"
    assert not await db.get_job_descendant_ids(creator_id)
    await loop._end(db, creator_id, "cancelled")
    with pytest.raises(DatasourceMaterializationAuthorizationError):
        await launch()
    await db.execute("DELETE FROM jobs WHERE id=$1", UUID(creator_id))
    assert str((await db.get_job(str(job["id"])))["creator_job_id"]) == creator_id
