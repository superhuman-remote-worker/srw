"""Every job and session gets its network in the INSERT that creates it.

``PostgresDB.create_job`` and ``create_thread`` decide it in their transaction
against real PostgreSQL: the caller's choice, the lineage cap, the project's
default, the installation's default, and the refusals. The paths that never
pass job admission (manifests, automations, sub-jobs) get it without being
told.
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from orchestrator.services.workspace_defaults_resolution import (
    check_network_choice,
    network_source,
)
from shared.network_tiers import InvalidNetworkSettings, NetworkTierRefused
from tests import test_manifest_native_full_schema as full_schema
from tests.test_job_admission import admit as admit_flow
from tests.test_job_admission import flow  # noqa: F401  (a fixture)

postgres_url = full_schema.postgres_url
database = full_schema.database
actor = full_schema.actor

THREE = json.dumps(
    {
        "internet-only": {"public": True},
        "home-allowed": {"public": True},
        "no-internet": {"public": False, "caller_extra_body": False},
    }
)
CEILING = (
    "This {work} may run on `no-internet` or `internet-only`: the project's "
    "default is `internet-only`, and only an administrator can choose a wider "
    "network."
)


@pytest.fixture(autouse=True)
def three_tiers(monkeypatch):
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", THREE)
    monkeypatch.delenv("WORKSPACE_NETWORK_DEFAULT", raising=False)
    monkeypatch.delenv("WORKSPACE_DEFAULTS", raising=False)
    monkeypatch.delenv("WORKSPACE_BUILTIN_TEMPLATES", raising=False)


async def _project(db, tier: str | None = None) -> str:
    return str(
        await db.fetchval(
            "INSERT INTO projects(name, network_tier) VALUES('Net', $1) RETURNING id",
            tier,
        )
    )


async def _job(db, user, **kwargs) -> dict:
    job = await db.create_job("work", user_id=str(user["id"]), **kwargs)
    return dict(
        await db.fetchrow(
            "SELECT id, network_tier, context FROM jobs WHERE id=$1", job["id"]
        )
    )


async def _session(db, user, **kwargs) -> dict:
    thread_id = await db.create_thread(
        user_id=str(user["id"]), datasource_ids=[], **kwargs
    )
    return dict(
        await db.fetchrow(
            "SELECT id, network_tier, metadata FROM threads WHERE id=$1",
            UUID(thread_id),
        )
    )


async def _create(db, user, work, **kwargs) -> dict:
    return await (_job if work == "job" else _session)(db, user, **kwargs)


def _source(row) -> str | None:
    return network_source(row.get("context") or row.get("metadata"))


# ---------------------------------------------------------------------------
# A person or an API caller: the rule table
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("work", ["job", "session"])
@pytest.mark.parametrize(
    ("project_tier", "requested", "admin", "tier", "source"),
    [
        (None, None, False, "internet-only", "installation"),
        ("no-internet", None, False, "no-internet", "project"),
        ("home-allowed", None, False, "home-allowed", "project"),
        (None, "no-internet", False, "no-internet", "own"),
        ("home-allowed", "internet-only", False, "internet-only", "own"),
        (None, "internet-only", False, "internet-only", "own"),
        (None, "home-allowed", True, "home-allowed", "own"),
        ("no-internet", "home-allowed", True, "home-allowed", "own"),
    ],
)
async def test_the_rule_table(
    database, actor, work, project_tier, requested, admin, tier, source
):
    project_id = await _project(database, project_tier)
    row = await _create(
        database,
        actor,
        work,
        project_id=project_id,
        requested_network_tier=requested,
        caller_is_admin=admin,
    )
    assert row["network_tier"] == tier
    assert _source(row) == (work if source == "own" else source)


@pytest.mark.asyncio
@pytest.mark.parametrize("work", ["job", "session"])
async def test_only_an_admin_may_widen(database, actor, work):
    project_id = await _project(database)
    with pytest.raises(NetworkTierRefused) as refused:
        await _create(
            database,
            actor,
            work,
            project_id=project_id,
            requested_network_tier="home-allowed",
        )
    assert str(refused.value) == CEILING.format(work=work)
    table = "jobs" if work == "job" else "threads"
    assert await database.fetchval(f"SELECT count(*) FROM {table}") == 0


@pytest.mark.asyncio
async def test_the_project_default_caps_a_person(database, actor):
    project_id = await _project(database, "no-internet")
    with pytest.raises(NetworkTierRefused) as refused:
        await _job(
            database,
            actor,
            project_id=project_id,
            requested_network_tier="internet-only",
        )
    assert str(refused.value).startswith("This job may run on `no-internet`: ")


@pytest.mark.asyncio
async def test_a_session_without_a_project_gets_the_installation_default(
    database, actor, monkeypatch
):
    monkeypatch.setenv("WORKSPACE_NETWORK_DEFAULT", "no-internet")
    row = await _session(database, actor)
    assert (row["network_tier"], _source(row)) == ("no-internet", "installation")


# ---------------------------------------------------------------------------
# Lineage
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_an_admins_agent_is_capped_by_its_job(database, actor):
    online = await _project(database, "home-allowed")
    parent = await _job(
        database, actor, project_id=online, requested_network_tier="no-internet"
    )
    with pytest.raises(NetworkTierRefused) as refused:
        await _job(
            database,
            actor,
            project_id=online,
            parent_job_id=str(parent["id"]),
            requested_network_tier="internet-only",
            caller_is_admin=True,
        )
    assert refused.value.reason == "ceiling"
    assert "the job that started it runs on `no-internet`" in str(refused.value)
    child = await _job(
        database, actor, project_id=online, parent_job_id=str(parent["id"])
    )
    assert (child["network_tier"], _source(child)) == ("no-internet", "lineage")


@pytest.mark.asyncio
async def test_an_online_session_starts_offline_jobs_in_an_offline_project(
    database, actor
):
    session = await _session(database, actor, project_id=await _project(database))
    assert session["network_tier"] == "internet-only"
    offline = await _project(database, "no-internet")
    job = await _job(
        database, actor, project_id=offline, created_by_thread_id=str(session["id"])
    )
    assert (job["network_tier"], _source(job)) == ("no-internet", "project")
    with pytest.raises(NetworkTierRefused) as refused:
        await _job(
            database,
            actor,
            project_id=offline,
            created_by_thread_id=str(session["id"]),
            requested_network_tier="internet-only",
            caller_is_admin=True,
        )
    assert "the project's default is `no-internet`" in str(refused.value)


@pytest.mark.asyncio
async def test_an_officers_jobs_follow_a_later_narrowing_of_its_project(
    database, actor
):
    project_id = await _project(database)
    officer = await _session(database, actor, project_id=project_id)
    await database.execute(
        "UPDATE projects SET network_tier='no-internet' WHERE id=$1", UUID(project_id)
    )
    job = await _job(
        database,
        actor,
        project_id=project_id,
        created_by_thread_id=str(officer["id"]),
        origin="officer",
    )
    assert job["network_tier"] == "no-internet"
    # The session itself keeps the network it was admitted with.
    assert (
        await database.fetchval(
            "SELECT network_tier FROM threads WHERE id=$1", officer["id"]
        )
        == "internet-only"
    )


@pytest.mark.asyncio
async def test_a_creator_from_before_the_column_counts_with_its_effective_network(
    database, actor
):
    offline = await _project(database, "no-internet")
    parent = await _job(database, actor, project_id=offline)
    # Work admitted before jobs had a network of their own.
    await database.execute(
        "UPDATE jobs SET network_tier=NULL WHERE id=$1", parent["id"]
    )
    online = await _project(database, "home-allowed")
    child = await _job(
        database, actor, project_id=online, parent_job_id=str(parent["id"])
    )
    assert (child["network_tier"], _source(child)) == ("no-internet", "lineage")


@pytest.mark.asyncio
async def test_a_lifecycle_sub_job_gets_exactly_its_parents_network(database, actor):
    project_id = await _project(database)
    parent = await _job(
        database,
        actor,
        project_id=project_id,
        requested_network_tier="home-allowed",
        caller_is_admin=True,
    )
    scholar = await _job(
        database,
        actor,
        project_id=project_id,
        parent_job_id=str(parent["id"]),
        runner_kind="lifecycle",
        origin="subjob",
    )
    assert (scholar["network_tier"], _source(scholar)) == ("home-allowed", "lineage")
    # An agent's own child job is capped by its project instead.
    child = await _job(
        database, actor, project_id=project_id, parent_job_id=str(parent["id"])
    )
    assert (child["network_tier"], _source(child)) == ("internet-only", "installation")


# ---------------------------------------------------------------------------
# What the installation renders, and workspaces that can't be held to it
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("work", ["job", "session"])
async def test_an_unrendered_tier_is_refused(database, actor, monkeypatch, work):
    monkeypatch.delenv("WORKSPACE_NETWORK_TIERS")
    with pytest.raises(NetworkTierRefused) as refused:
        await _create(
            database,
            actor,
            work,
            requested_network_tier="no-internet",
            caller_is_admin=True,
        )
    assert (
        str(refused.value) == "This installation has no `no-internet` network policy."
    )
    project_id = await _project(database, "no-internet")
    with pytest.raises(NetworkTierRefused) as refused:
        await _create(database, actor, work, project_id=project_id)
    assert refused.value.reason == "unrendered"


@pytest.mark.asyncio
async def test_broken_chart_values_refuse_all_work(database, actor, monkeypatch):
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", "{not json")
    with pytest.raises(InvalidNetworkSettings):
        await _job(database, actor)
    with pytest.raises(InvalidNetworkSettings):
        await _session(database, actor)


@pytest.mark.asyncio
@pytest.mark.parametrize("work", ["job", "session"])
async def test_a_vm_workspace_cannot_run_offline(database, actor, work):
    vm = {"workspace": {"backend": "vm"}}
    kwargs = (
        {"config_override": vm}
        if work == "job"
        else {"initial_metadata": {"config_override": vm}}
    )
    with pytest.raises(NetworkTierRefused) as refused:
        await _create(
            database, actor, work, requested_network_tier="no-internet", **kwargs
        )
    assert refused.value.reason == "vm"
    offline = await _project(database, "no-internet")
    with pytest.raises(NetworkTierRefused):
        await _create(database, actor, work, project_id=offline, **kwargs)
    row = await _create(database, actor, work, **kwargs)
    assert row["network_tier"] == "internet-only"


@pytest.mark.asyncio
async def test_a_manifest_hosted_workspace_cannot_run_offline(database, actor):
    with pytest.raises(NetworkTierRefused) as refused:
        await _job(
            database,
            actor,
            config_override={"workspace": {"backend": "sandbox"}},
            execution_manifest={"harness_adapter": "generic"},
            requested_network_tier="no-internet",
        )
    assert refused.value.reason == "manifest_hosted"


@pytest.mark.asyncio
async def test_a_container_workspace_runs_offline(database, actor):
    row = await _job(
        database,
        actor,
        config_override={"workspace": {"backend": "sandbox"}},
        requested_network_tier="no-internet",
    )
    assert row["network_tier"] == "no-internet"


# ---------------------------------------------------------------------------
# Paths that never pass job admission
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_manifest_job_gets_the_project_default(database, actor, monkeypatch):
    monkeypatch.delenv("WORKSPACE_BUILTIN_TEMPLATES", raising=False)
    project_id = await full_schema.workspace_defaults_project(database, actor)
    await database.execute(
        "UPDATE projects SET network_tier='no-internet' WHERE id=$1", UUID(project_id)
    )
    *_, work_id, _ = await full_schema.admit(
        database, actor, full_schema.project_assignment(project_id)
    )
    row = await database.fetchrow(
        "SELECT network_tier, context FROM jobs WHERE id=$1", UUID(work_id)
    )
    assert row["network_tier"] == "no-internet"
    assert network_source(row["context"]) == "project"


@pytest.mark.asyncio
async def test_a_manifest_vm_job_in_an_offline_project_is_a_422(database, actor):
    project_id = await full_schema.workspace_defaults_project(
        database, actor, {"jobs": "vm", "vm": "box"}
    )
    await database.execute(
        "UPDATE projects SET network_tier='no-internet' WHERE id=$1", UUID(project_id)
    )
    with pytest.raises(HTTPException) as refused:
        await full_schema.admit(
            database, actor, full_schema.project_assignment(project_id)
        )
    assert refused.value.status_code == 422
    assert "`no-internet`" in refused.value.detail


async def _automation(db, owner, project_id, *, network_tier=None) -> dict:
    shape = {"network_tier": network_tier} if network_tier else {}
    automation_id = await db.fetchval(
        """
        INSERT INTO automations
            (owner_id, project_id, name, trigger_type, cron_expr, expert, prompt,
             job_shape)
        VALUES ($1, $2, 'net', 'cron', '*/5 * * * *', 'worker_base', 'Do it',
                $3::jsonb)
        RETURNING id
        """,
        owner["id"],
        UUID(project_id),
        json.dumps(shape),
    )
    return await db.get_automation(str(automation_id))


async def _member(db, *, admin: bool) -> dict:
    return dict(
        await db.fetchrow(
            "INSERT INTO users(display_name,is_approved,is_admin) "
            "VALUES('Network member',TRUE,$1) RETURNING *",
            admin,
        )
    )


@pytest.mark.asyncio
async def test_an_automation_fire_gets_the_project_default(
    database, actor, monkeypatch
):
    from orchestrator.services.automations import create_job_from_automation

    monkeypatch.setenv("EXPERTS_DB_ENABLED", "false")
    project_id = await _project(database, "no-internet")
    job = await create_job_from_automation(
        database, await _automation(database, actor, project_id)
    )
    row = await database.fetchrow(
        "SELECT network_tier, context FROM jobs WHERE id=$1", job["id"]
    )
    assert row["network_tier"] == "no-internet"
    assert network_source(row["context"]) == "project"


@pytest.mark.asyncio
async def test_an_automations_own_network_is_checked_again_at_each_fire(
    database, monkeypatch
):
    from orchestrator.services.automations import (
        classify_fire_error,
        create_job_from_automation,
    )

    monkeypatch.setenv("EXPERTS_DB_ENABLED", "false")
    project_id = await _project(database)
    owner = await _member(database, admin=False)
    await database.execute(
        "INSERT INTO project_members(project_id,user_id,role) VALUES($1,$2,'owner')",
        UUID(project_id),
        owner["id"],
    )
    narrow = await _automation(database, owner, project_id, network_tier="no-internet")
    job = await create_job_from_automation(database, narrow)
    assert (
        await database.fetchval("SELECT network_tier FROM jobs WHERE id=$1", job["id"])
        == "no-internet"
    )
    wide = await _automation(database, owner, project_id, network_tier="home-allowed")
    with pytest.raises(NetworkTierRefused) as refused:
        await create_job_from_automation(database, wide)
    kind, text = classify_fire_error(refused.value)
    assert kind == "refused" and text.startswith("Not run: This job may run on")
    admin = await _member(database, admin=True)
    job = await create_job_from_automation(
        database,
        await _automation(database, admin, project_id, network_tier="home-allowed"),
    )
    assert (
        await database.fetchval("SELECT network_tier FROM jobs WHERE id=$1", job["id"])
        == "home-allowed"
    )


@pytest.mark.asyncio
async def test_an_automations_choice_is_checked_when_it_is_saved(database):
    project_id = await _project(database, "no-internet")
    await check_network_choice(
        database, project_id=project_id, requested=None, caller_is_admin=False
    )
    await check_network_choice(
        database, project_id=project_id, requested="no-internet", caller_is_admin=False
    )
    with pytest.raises(HTTPException) as refused:
        await check_network_choice(
            database,
            project_id=project_id,
            requested="internet-only",
            caller_is_admin=False,
        )
    assert refused.value.status_code == 422
    await check_network_choice(
        database, project_id=project_id, requested="home-allowed", caller_is_admin=True
    )


# ---------------------------------------------------------------------------
# The source record, the resolver and the project default
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_source_joins_the_workspace_sources_record(database, actor):
    from orchestrator.services.manifest_workspace_selection import (
        select_execution_workspace,
    )

    config, receipt = await select_execution_workspace(
        database, actor, project_id=None, role="worker"
    )
    job = await _job(
        database,
        actor,
        config_override={"workspace": config},
        workspace_selection=receipt,
    )
    assert json.loads(job["context"])["workspace_sources"] == {
        "tier": "installation",
        "template": "builtin",
        "template_name": None,
        "network": "installation",
    }
    forged = {"network": "job", "tier": "project"}
    job = await _job(database, actor, context={"workspace_sources": forged})
    assert json.loads(job["context"])["workspace_sources"] == {
        "network": "installation"
    }


@pytest.mark.asyncio
async def test_the_resolver_reads_the_row_then_the_project_then_the_installation(
    database, actor, monkeypatch
):
    project_id = await _project(database, "home-allowed")
    job = await _job(
        database, actor, project_id=project_id, requested_network_tier="no-internet"
    )
    session = await _session(database, actor, project_id=project_id)
    assert (
        await database.get_workspace_network_tier(str(job["id"]), "job")
        == "no-internet"
    )
    assert (
        await database.get_workspace_network_tier(str(session["id"]), "thread")
        == "home-allowed"
    )
    # Rows admitted before the column follow the live chain.
    await database.execute("UPDATE jobs SET network_tier=NULL WHERE id=$1", job["id"])
    assert (
        await database.get_workspace_network_tier(str(job["id"]), "job")
        == "home-allowed"
    )
    await database.execute(
        "UPDATE projects SET network_tier=NULL WHERE id=$1", UUID(project_id)
    )
    monkeypatch.setenv("WORKSPACE_NETWORK_DEFAULT", "no-internet")
    assert (
        await database.get_workspace_network_tier(str(job["id"]), "job")
        == "no-internet"
    )
    projectless = await _job(database, actor)
    await database.execute(
        "UPDATE jobs SET network_tier=NULL WHERE id=$1", projectless["id"]
    )
    assert (
        await database.get_workspace_network_tier(str(projectless["id"]), "job")
        == "no-internet"
    )
    assert await database.get_workspace_network_tier(str(job["id"]), "pod") is None
    assert await database.get_workspace_network_tier("not-a-uuid", "job") is None


@pytest.mark.asyncio
async def test_a_project_default_is_cleared_with_null(database):
    project_id = await _project(database, "no-internet")
    assert await database.update_project(project_id, network_tier="home-allowed")
    assert (
        await database.fetchval(
            "SELECT network_tier FROM projects WHERE id=$1", UUID(project_id)
        )
        == "home-allowed"
    )
    assert await database.update_project(project_id, network_tier=None)
    assert (
        await database.fetchval(
            "SELECT network_tier FROM projects WHERE id=$1", UUID(project_id)
        )
        is None
    )


# ---------------------------------------------------------------------------
# How a refusal reaches the caller
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_job_admission_passes_the_choice_and_answers_a_refusal_with_422(
    flow,  # noqa: F811
):
    from dataclasses import replace

    flow.command.network_tier = "no-internet"
    flow.stages["scope"].return_value = replace(
        flow.scope, principal={"id": "owner", "is_admin": True}
    )
    await admit_flow(flow)
    inputs = flow.stages["creation"].await_args.kwargs["inputs"]
    assert inputs.requested_network_tier == "no-internet"
    assert inputs.caller_is_admin is True

    flow.stages["creation"].side_effect = NetworkTierRefused(
        "This installation has no `no-internet` network policy.", reason="unrendered"
    )
    with pytest.raises(HTTPException) as refused:
        await admit_flow(flow)
    assert refused.value.status_code == 422
    assert refused.value.detail == (
        "This installation has no `no-internet` network policy."
    )
    flow.stages["creation"].side_effect = InvalidNetworkSettings("broken")
    with pytest.raises(HTTPException) as broken:
        await admit_flow(flow)
    assert broken.value.status_code == 503
    assert "workspace.networkPolicy.tiers" in broken.value.detail


@pytest.mark.asyncio
async def test_the_creation_inputs_reach_create_job_only_when_chosen():
    from types import SimpleNamespace

    from orchestrator.schemas.job_create import JobCreate
    from orchestrator.services import job_admission_creation as creation

    store = SimpleNamespace(
        create_job=AsyncMock(return_value={"id": "job"}),
        get_job=AsyncMock(return_value=None),
    )
    dependencies = SimpleNamespace(
        store=store,
        stamp_cloud_connectors=None,
        resolve_origin=lambda **_: "user",
        provision_repo=AsyncMock(),
        spawn_scholar=AsyncMock(return_value=None),
        trigger_dispatch=lambda: None,
        name_job=None,
        planned=None,
    )

    def inputs(**extra):
        return creation.JobAdmissionCreationInputs(
            context={},
            config_name="worker_base",
            expert_id=None,
            config_override=None,
            requested_workspace_backend=None,
            root_creation=True,
            effective_user_id=None,
            project_id=None,
            datasource_ids=[],
            policy_revisions={},
            provenance={},
            target_project_ids=[],
            execution_lane=None,
            delivery_contract=None,
            officer_preparation=None,
            ticket_ready_at=None,
            **extra,
        )

    command = JobCreate(description="x")
    await creation.create_admitted_job(
        command=command, inputs=inputs(), dependencies=dependencies
    )
    assert "requested_network_tier" not in store.create_job.await_args.kwargs
    await creation.create_admitted_job(
        command=command,
        inputs=inputs(requested_network_tier="no-internet", caller_is_admin=True),
        dependencies=dependencies,
    )
    kwargs = store.create_job.await_args.kwargs
    assert (kwargs["requested_network_tier"], kwargs["caller_is_admin"]) == (
        "no-internet",
        True,
    )


def test_any_route_that_meets_a_refusal_answers_422():
    from orchestrator.application.http import (
        network_tier_error_handler,
    )

    app = FastAPI()
    app.add_exception_handler(NetworkTierRefused, network_tier_error_handler)
    app.add_exception_handler(InvalidNetworkSettings, network_tier_error_handler)

    @app.get("/refused")
    async def refused():
        raise NetworkTierRefused(
            "This installation has no `x` network policy.", reason="unrendered"
        )

    @app.get("/broken")
    async def broken():
        raise InvalidNetworkSettings("WORKSPACE_NETWORK_TIERS is not JSON")

    client = TestClient(app)
    response = client.get("/refused")
    assert response.status_code == 422
    assert response.json() == {"detail": "This installation has no `x` network policy."}
    assert client.get("/broken").status_code == 503


def test_the_http_stack_installs_the_handler():
    from orchestrator.application import http

    app = FastAPI()
    http.install(app)
    assert app.exception_handlers[NetworkTierRefused] is http.network_tier_error_handler
    assert (
        app.exception_handlers[InvalidNetworkSettings]
        is http.network_tier_error_handler
    )


@pytest.mark.asyncio
async def test_an_automation_keeps_its_network_in_its_job_shape(
    database, actor, monkeypatch
):
    from unittest.mock import MagicMock

    from orchestrator.routers import automations as router

    monkeypatch.setenv("EXPERTS_DB_ENABLED", "false")
    caller = {**actor, "is_admin": False}
    monkeypatch.setattr(router, "require_approved_user", AsyncMock(return_value=caller))
    monkeypatch.setattr(router, "require_project_member", AsyncMock())
    deps = router.AutomationsDependencies(
        store=database,
        gitea_client=None,
        main_cloud_router=None,
        trigger_dispatch=lambda: None,
        project_job=None,
    )
    project_id = await _project(database)
    await database.execute(
        "INSERT INTO project_members(project_id,user_id,role) VALUES($1,$2,'owner')",
        UUID(project_id),
        actor["id"],
    )

    def body(**fields):
        return router.AutomationCreate(
            name="nightly",
            cron_expr="0 9 * * *",
            expert="worker_base",
            prompt="Do it",
            project_id=project_id,
            **fields,
        )

    with pytest.raises(HTTPException) as refused:
        await router.create_automation(
            MagicMock(), body(network_tier="home-allowed"), dependencies=deps
        )
    assert refused.value.status_code == 422
    created = await router.create_automation(
        MagicMock(), body(network_tier="no-internet"), dependencies=deps
    )
    automation_id = str(created["id"])
    assert created["job_shape"] == {"network_tier": "no-internet"}

    async def patch(**fields):
        return await router.update_automation(
            MagicMock(),
            automation_id,
            router.AutomationUpdate(**fields),
            dependencies=deps,
        )

    assert (await patch(name="renamed"))["job_shape"] == {"network_tier": "no-internet"}
    with pytest.raises(HTTPException):
        await patch(network_tier="home-allowed")
    assert (await patch(network_tier="internet-only"))["job_shape"] == {
        "network_tier": "internet-only"
    }
    assert (await patch(network_tier=None))["job_shape"] == {}
