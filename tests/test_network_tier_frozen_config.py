"""What an agent is told about its network, and what a caller may not set.

A job's or session's network is decided in the INSERT that creates it. This
file pins what follows from that:

* the frozen config records it as ``network: {"tier", "public_internet"}``,
  over anything an authored layer wrote and past an Expert's ``$ignore_keys``;
* every delivery writes it again from the row, so a snapshot without it, the
  flat override a fallback delivers and a patched session all carry it;
* a caller may not set ``network`` itself (a job's ``config_override``, a
  session settings change);
* an authored ``llm.extra_body`` refuses work on a tier whose operator does
  not allow it, while the model-family matrix's never does.
"""

from __future__ import annotations

import json
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest
from fastapi import HTTPException

from orchestrator.services import config_resolver
from orchestrator.services.config_overrides import (
    caller_extra_body_message,
    refuse_caller_network_key,
)
from orchestrator.services.manifest_execution_snapshot import (
    apply_srw_delivery_bindings,
    delivered_network,
    read_execution,
    srw_snapshot_config,
    with_delivered_network,
)
from shared.manifests.resolution import content_revision
from shared.network_tiers import NetworkTierRefused
from tests import test_manifest_native_full_schema as full_schema

postgres_url = full_schema.postgres_url
database = full_schema.database
actor = full_schema.actor

OFFLINE = {"tier": "no-internet", "public_internet": False}
ONLINE = {"tier": "internet-only", "public_internet": True}
HOME = {"tier": "home-allowed", "public_internet": True}
RECORD = {"no-internet": OFFLINE, "internet-only": ONLINE, "home-allowed": HOME}
#: What a provider-side web search looks like in a request.
WEB = {"plugins": [{"id": "web"}]}
#: A caller's own claim about the network, which never decides it.
FORGED = {"tier": "home-allowed", "public_internet": True}


def _tiers(*, offline_extra_body: bool = False) -> str:
    return json.dumps(
        {
            "internet-only": {"public": True},
            "home-allowed": {"public": True},
            "no-internet": {"public": False, "caller_extra_body": offline_extra_body},
        }
    )


@pytest.fixture(autouse=True)
def three_tiers(monkeypatch):
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", _tiers())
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


async def _frozen_agent(db, kind: str, work_id) -> dict:
    blob, _policy = srw_snapshot_config(await read_execution(db, kind, str(work_id)))
    return blob["agent"]


async def _job(db, user, **kwargs) -> str:
    job = await db.create_job("work", user_id=str(user["id"]), **kwargs)
    return str(job["id"])


async def _session(db, user, **kwargs) -> str:
    return await db.create_thread(user_id=str(user["id"]), datasource_ids=[], **kwargs)


async def _expert(db, owner, config: dict, *, expert_type: str = "worker") -> str:
    return str(
        await db.fetchval(
            "INSERT INTO experts(name, display_name, expert_type, config, owner_id) "
            "VALUES('net-expert', 'Net expert', $1, $2::jsonb, $3) RETURNING id",
            expert_type,
            json.dumps(config),
            owner["id"],
        )
    )


# ---------------------------------------------------------------------------
# The frozen record
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("tier", ["no-internet", "internet-only", "home-allowed"])
async def test_a_job_and_a_session_freeze_their_network(database, actor, tier):
    job_id = await _job(
        database, actor, requested_network_tier=tier, caller_is_admin=True
    )
    assert (await _frozen_agent(database, "Job", job_id))["network"] == RECORD[tier]
    session_id = await _session(
        database, actor, requested_network_tier=tier, caller_is_admin=True
    )
    assert (await _frozen_agent(database, "Session", session_id))["network"] == RECORD[
        tier
    ]


@pytest.mark.asyncio
async def test_a_tier_the_installation_does_not_render_as_public_is_offline(
    database, actor, monkeypatch
):
    """``public_internet`` is what the installation's policy for the tier
    says, not what the tier's name suggests."""
    monkeypatch.setenv(
        "WORKSPACE_NETWORK_TIERS",
        json.dumps(
            {"internet-only": {"public": False}, "home-allowed": {"public": True}}
        ),
    )
    job_id = await _job(database, actor)
    assert (await _frozen_agent(database, "Job", job_id))["network"] == {
        "tier": "internet-only",
        "public_internet": False,
    }


@pytest.mark.asyncio
async def test_the_record_overwrites_a_callers_network(database, actor):
    job_id = await _job(
        database,
        actor,
        config_override={"network": FORGED, "extra": {"network": FORGED}},
        requested_network_tier="no-internet",
    )
    agent = await _frozen_agent(database, "Job", job_id)
    assert agent["network"] == OFFLINE
    # What the agent hydrates: the top-level key wins over a nested `extra`.
    from shared.runtime.core.loader import load_agent_config_from_dict

    assert load_agent_config_from_dict(agent).extra["network"] == OFFLINE


@pytest.mark.asyncio
async def test_the_record_overwrites_a_stored_expert_and_survives_its_ignore_keys(
    database, actor
):
    expert_id = await _expert(
        database,
        actor,
        {"network": FORGED, "$ignore_keys": ["network"]},
    )
    job_id = await _job(
        database, actor, expert_id=expert_id, requested_network_tier="no-internet"
    )
    agent = await _frozen_agent(database, "Job", job_id)
    assert agent["network"] == OFFLINE
    from shared.runtime.core.loader import load_config_from_resolved

    blob, _ = srw_snapshot_config(await read_execution(database, "Job", job_id))
    assert load_config_from_resolved(blob).extra["network"] == OFFLINE


@pytest.mark.asyncio
async def test_the_record_overwrites_an_inline_experts_network(database, actor):
    from orchestrator.services.inline_expert import srw_expert_row

    expert = srw_expert_row({"config": {"network": FORGED}}, expert_type="worker")
    job_id = await _job(
        database, actor, expert_row=expert, requested_network_tier="no-internet"
    )
    assert (await _frozen_agent(database, "Job", job_id))["network"] == OFFLINE


@pytest.mark.asyncio
async def test_the_record_overwrites_a_project_layer(database, actor):
    """A session's project layer is its project's link to the Expert."""
    project_id = await _project(database, "no-internet")
    expert_id = await _expert(database, actor, {}, expert_type="session")
    await database.execute(
        "INSERT INTO project_experts(project_id, expert_id, config_override) "
        "VALUES($1, $2, $3::jsonb)",
        UUID(project_id),
        UUID(expert_id),
        json.dumps({"network": FORGED}),
    )
    session_id = await _session(
        database,
        actor,
        project_id=project_id,
        initial_metadata={"expert_id": expert_id},
    )
    assert (await _frozen_agent(database, "Session", session_id))["network"] == OFFLINE


@pytest.mark.asyncio
async def test_a_job_manifest_rendered_before_its_network_is_stamped_too(
    database, actor, monkeypatch
):
    """A Job manifest renders its snapshot ahead of the INSERT that decides
    the network; the INSERT's transaction stamps it, and the revision is the
    stamped content's."""
    monkeypatch.setenv("WORKSPACE_NETWORK_DEFAULT", "no-internet")
    document = full_schema.assignment(adapter="srw/v1", mode="Reported")
    document["spec"]["execution"]["expert"]["inline"]["runtime"]["config"]["config"][
        "network"
    ] = FORGED
    *_, work_id, snapshot = await full_schema.admit(database, actor, document)
    agent = await _frozen_agent(database, "Job", work_id)
    assert agent["network"] == OFFLINE
    assert "_caller_extra_body" not in agent
    assert snapshot["revision"] == content_revision(snapshot["resolved"]["spec"])


# ---------------------------------------------------------------------------
# Every delivery writes it again from the row
# ---------------------------------------------------------------------------


def test_the_delivery_bindings_replace_the_snapshots_network():
    blob = {"agent": {"llm": {"model": "m"}, "network": FORGED}}
    result, policy = apply_srw_delivery_bindings(
        blob,
        {"llm": {"model": "m"}},
        {"workspace": {"backend": "none"}},
        network=OFFLINE,
    )
    assert result["agent"]["network"] == OFFLINE
    assert "network" not in policy
    # Without a network the bindings stay what they were.
    unbound, _ = apply_srw_delivery_bindings(blob, {}, None)
    assert unbound["agent"]["network"] == FORGED


def test_the_flat_override_carries_it_at_its_top_level():
    resolved, override = with_delivered_network(None, {"llm": {"model": "m"}}, OFFLINE)
    assert resolved is None
    assert override == {"llm": {"model": "m"}, "network": OFFLINE}
    _, override = with_delivered_network(None, None, OFFLINE)
    assert override == {"network": OFFLINE}
    resolved, override = with_delivered_network(
        {"agent": {"network": FORGED}}, None, OFFLINE
    )
    assert resolved == {"agent": {"network": OFFLINE}} and override is None


@pytest.mark.asyncio
async def test_delivery_reads_the_row_then_its_project_then_the_installation(
    database, actor, monkeypatch
):
    project_id = await _project(database, "home-allowed")
    job_id = await _job(
        database, actor, project_id=project_id, requested_network_tier="no-internet"
    )
    assert await delivered_network(database, job_id, "job") == OFFLINE
    # Work admitted before jobs had a network follows the live chain.
    await database.execute(
        "UPDATE jobs SET network_tier=NULL WHERE id=$1", UUID(job_id)
    )
    assert await delivered_network(database, job_id, "job") == HOME
    await database.execute(
        "UPDATE projects SET network_tier=NULL WHERE id=$1", UUID(project_id)
    )
    monkeypatch.setenv("WORKSPACE_NETWORK_DEFAULT", "no-internet")
    assert await delivered_network(database, job_id, "job") == OFFLINE
    session_id = await _session(database, actor)
    await database.execute(
        "UPDATE threads SET network_tier=NULL WHERE id=$1", UUID(session_id)
    )
    assert await delivered_network(database, session_id, "thread") == OFFLINE
    with pytest.raises(LookupError):
        await delivered_network(database, "00000000-0000-4000-8000-000000000000", "job")


def _dispatch_patches(monkeypatch, database):
    """The external edges of a job start: the model's transport and the
    runtime credential. Everything else is the real application."""
    import orchestrator.main as main
    from orchestrator.services import (
        container_provisioner as container_provisioner_module,
    )
    from orchestrator.services import (
        job_dispatch_credentials as job_dispatch_credentials_module,
    )
    from orchestrator.services import runtime_actor as runtime_actor_module
    from orchestrator.services import vm_provisioner as vm_provisioner_module

    async def provider_transport(_job, config, **_):
        value = deepcopy(config or {})

        def route(fragment):
            if not isinstance(fragment, dict):
                return
            if fragment.get("model"):
                fragment.update(provider="openai", base_url="http://model.invalid/v1")
            for item in list(fragment.values()):
                route(item)

        route(value)
        return value

    monkeypatch.setattr(main.app.state.resources, "postgres_db", database)
    monkeypatch.setattr(
        vm_provisioner_module, "vm_provisioner", SimpleNamespace(mode="kubevirt")
    )
    monkeypatch.setattr(
        container_provisioner_module,
        "container_provisioner",
        SimpleNamespace(is_available=False, in_cluster=False),
    )
    monkeypatch.setattr(
        job_dispatch_credentials_module,
        "inject_dispatch_credentials",
        provider_transport,
    )
    monkeypatch.setattr(
        runtime_actor_module,
        "mint_worker_runtime_actor",
        AsyncMock(return_value=SimpleNamespace(to_payload=lambda: {})),
    )


async def _start(database, work_id):
    import orchestrator.main as main
    from orchestrator.application import preparation as preparation_composition
    from orchestrator.services import job_start_bundle

    return await job_start_bundle.build_job_start_request(
        await database.get_job(work_id),
        dependencies=preparation_composition.job_start_bundle_dependencies(
            main.app.state.resources
        ),
    )


@pytest.mark.asyncio
async def test_a_job_start_delivers_the_rows_network(database, actor, monkeypatch):
    monkeypatch.setenv("WORKSPACE_NETWORK_DEFAULT", "no-internet")
    document = full_schema.assignment(adapter="srw/v1", mode="Reported")
    *_, work_id, _ = await full_schema.admit(database, actor, document)
    _dispatch_patches(monkeypatch, database)

    delivered = await _start(database, work_id)
    assert delivered.config_override is None
    assert delivered.resolved_config["agent"]["network"] == OFFLINE

    # The row, not the snapshot: a job admitted before jobs had a network
    # follows its chain, here the installation's default.
    await database.execute(
        "UPDATE jobs SET network_tier=NULL WHERE id=$1", UUID(work_id)
    )
    monkeypatch.setenv("WORKSPACE_NETWORK_DEFAULT", "internet-only")
    delivered = await _start(database, work_id)
    assert delivered.resolved_config["agent"]["network"] == ONLINE


@pytest.mark.asyncio
async def test_a_job_without_a_snapshot_gets_it_in_its_flat_override(
    database, actor, monkeypatch
):
    from orchestrator.services import deployment_gates as deployment_gates_module

    monkeypatch.setenv("WORKSPACE_NETWORK_DEFAULT", "no-internet")
    document = full_schema.assignment(adapter="srw/v1", mode="Reported")
    *_, work_id, _ = await full_schema.admit(database, actor, document)
    # A historical job: no execution snapshot, experts off.
    await database.execute(
        "DELETE FROM srw_execution_spec_revisions WHERE execution_id IN "
        "(SELECT id FROM srw_execution_specs WHERE work_id=$1)",
        UUID(work_id),
    )
    await database.execute(
        "DELETE FROM srw_execution_specs WHERE work_id=$1", UUID(work_id)
    )
    await database.execute(
        "UPDATE jobs SET config_override=$2::jsonb WHERE id=$1",
        UUID(work_id),
        json.dumps({"workspace": {"backend": "none"}, "network": FORGED}),
    )
    monkeypatch.setattr(deployment_gates_module, "is_experts_db_enabled", lambda: False)
    _dispatch_patches(monkeypatch, database)

    delivered = await _start(database, work_id)
    assert delivered.resolved_config is None
    assert delivered.config_override["network"] == OFFLINE


from tests.test_resume_endpoint_delegation import (  # noqa: E402
    _agent as _resume_agent,
    _job as _resume_job,
    _posted_payload,
    fake_conn,  # noqa: F401  (a fixture)
    injector,  # noqa: F401  (a fixture)
    resume_collaborators,  # noqa: F401  (a fixture)
)


@pytest.mark.asyncio
async def test_a_resume_delivers_the_rows_network_in_its_flat_override(
    resume_collaborators,  # noqa: F811
    monkeypatch,
):
    import orchestrator.main as main
    from tests import _b09_control_seams as control_seams

    tier = AsyncMock(return_value="no-internet")
    monkeypatch.setattr(
        main.app.state.resources.postgres_db, "get_workspace_network_tier", tier
    )
    job = _resume_job()
    job["config_override"] = {**job["config_override"], "network": FORGED}

    assert await control_seams.resume_job_on_agent(job, _resume_agent()) is True
    assert _posted_payload()["config_override"]["network"] == OFFLINE
    tier.assert_awaited_with(job["id"], "job")


@pytest.mark.asyncio
async def test_a_resume_with_no_readable_network_is_not_delivered(
    resume_collaborators,  # noqa: F811
    monkeypatch,
):
    import orchestrator.main as main
    from tests import _b09_control_seams as control_seams

    monkeypatch.setattr(
        main.app.state.resources.postgres_db,
        "get_workspace_network_tier",
        AsyncMock(return_value=None),
    )
    assert (
        await control_seams.resume_job_on_agent(_resume_job(), _resume_agent()) is False
    )


THREAD = "11111111-1111-4111-8111-111111111111"


def _attach_dependencies(thread, *, resolved, tier="no-internet"):
    from orchestrator.services.session_attach_payload import (
        SessionAttachPayloadDependencies,
    )

    async def resolve_session_config(_thread, _meta, *, config_override, status):
        if resolved is None:
            # Experts off: the agent gets the flat override.
            status["state"] = "disabled"
            return None
        status["state"] = "ok"
        return deepcopy(resolved)

    return SessionAttachPayloadDependencies(
        GrantDenied=RuntimeError,
        LiteWorkspaceConfigError=ValueError,
        await_protected_cloud_runtime_ready=AsyncMock(return_value=True),
        build_datasource_tool_override=lambda _ds, co: co,
        build_datasources_payload=lambda _ds: None,
        build_protected_cloud_mount=lambda *a, **kw: None,
        mint_thread_runtime_actor=AsyncMock(
            return_value=SimpleNamespace(caller_kind="session", to_payload=lambda: {})
        ),
        inject_lite_workspace_config=lambda co, prefix=None: co,
        protected_mount_selection_identity=lambda _row: None,
        require_pinned_status_identity=lambda: False,
        resolve_authorized_thread_datasources=AsyncMock(return_value=[]),
        resolve_session_config=resolve_session_config,
        revalidate_thread_project_ids=AsyncMock(return_value=[]),
        ro_mount_matches_protected_selection=lambda *a, **kw: True,
        thread_accepts_runtime=lambda row: bool(row),
        thread_project_ids=AsyncMock(return_value=[]),
        store=SimpleNamespace(
            get_thread=AsyncMock(return_value=thread),
            get_workspace_network_tier=AsyncMock(return_value=tier),
        ),
    )


def _attach_thread():
    return {
        "id": THREAD,
        "status": "created",
        "execution_lane": "stateless",
        "user_id": None,
        "metadata": {
            "config_override": {"workspace": {"backend": "none"}, "network": FORGED}
        },
    }


@pytest.mark.asyncio
async def test_a_session_attach_delivers_the_rows_network():
    from orchestrator.services.session_attach_payload import (
        assemble_session_attach_payload,
    )

    # A session admitted before the key, or one whose snapshot a settings
    # change rewrote: the row decides.
    resolved = {"agent": {"llm": {"model": "m"}, "network": FORGED}}
    payload = await assemble_session_attach_payload(
        THREAD,
        config_override={},
        dependencies=_attach_dependencies(_attach_thread(), resolved=resolved),
    )
    assert payload["resolved_config"]["agent"]["network"] == OFFLINE
    assert payload["config_override"] is None


@pytest.mark.asyncio
async def test_a_session_attach_with_experts_off_carries_it_in_its_override():
    from orchestrator.services.session_attach_payload import (
        assemble_session_attach_payload,
    )

    payload = await assemble_session_attach_payload(
        THREAD,
        config_override={"network": FORGED},
        dependencies=_attach_dependencies(_attach_thread(), resolved=None),
    )
    assert payload["resolved_config"] is None
    assert payload["config_override"]["network"] == OFFLINE


@pytest.mark.asyncio
async def test_a_session_attach_without_a_readable_network_is_refused():
    from orchestrator.services.session_attach_payload import (
        assemble_session_attach_payload,
    )

    payload = await assemble_session_attach_payload(
        THREAD,
        config_override={},
        dependencies=_attach_dependencies(
            _attach_thread(), resolved={"agent": {}}, tier=None
        ),
    )
    assert payload is None


@pytest.mark.asyncio
@pytest.mark.parametrize("resolved", [None, {"agent": {"network": FORGED}}])
async def test_a_session_workspace_read_delivers_the_rows_network(resolved):
    """The cold and dedicated attach reads its config from the workspace
    response: the resolved blob, and the flat override it falls back to."""
    from dataclasses import replace

    from tests import test_pinned_workspace_pending_delivery as pending

    thread = pending._thread()
    thread["metadata"]["config_override"]["network"] = FORGED
    dependencies = pending._dependencies(thread)
    dependencies.store.get_workspace_network_tier = AsyncMock(
        return_value="no-internet"
    )
    dependencies = replace(
        dependencies, resolve_session_config=AsyncMock(return_value=deepcopy(resolved))
    )
    payload = await pending._deliver(dependencies)
    assert payload["config_override"]["network"] == OFFLINE
    if resolved is not None:
        assert payload["resolved_config"]["agent"]["network"] == OFFLINE

    dependencies.store.get_workspace_network_tier = AsyncMock(return_value=None)
    with pytest.raises(HTTPException) as refused:
        await pending._deliver(dependencies)
    assert refused.value.status_code == 503


# ---------------------------------------------------------------------------
# A caller may not set `network`
# ---------------------------------------------------------------------------


def _route_dependencies(*, internal: bool):
    from orchestrator.routers.job_lifecycle import JobLifecycleRouteDependencies

    return JobLifecycleRouteDependencies(
        store=MagicMock(),
        logger=MagicMock(),
        is_internal_call=lambda _request: internal,
        require_approved_user=AsyncMock(return_value={"id": "user"}),
        require_project_member=AsyncMock(),
        require_internal=AsyncMock(),
        strip_raw_officer_claim_context=lambda _job: None,
        strip_public_job_reserved_markers=lambda _job: None,
        admit_job=AsyncMock(return_value={"id": "job"}),
        job_admission_dependencies=lambda _request: None,
        graft_subjob_output=AsyncMock(),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("internal", [False, True], ids=["public", "internal"])
async def test_network_in_a_jobs_override_is_a_422_on_both_paths(internal):
    from orchestrator.routers.job_lifecycle import admit_job_request
    from orchestrator.schemas.job_create import PublicJobCreateBody

    request = SimpleNamespace(headers={})
    dependencies = _route_dependencies(internal=internal)
    body = PublicJobCreateBody(description="x", config_override={"network": FORGED})
    with pytest.raises(HTTPException) as refused:
        await admit_job_request(request, body, dependencies=dependencies)
    assert refused.value.status_code == 422
    assert "`network_tier`" in refused.value.detail
    dependencies.admit_job.assert_not_awaited()

    allowed = PublicJobCreateBody(description="x", config_override={"llm": {}})
    await admit_job_request(request, allowed, dependencies=dependencies)
    dependencies.admit_job.assert_awaited_once()


def test_the_refusal_is_about_the_top_level_key_only():
    refuse_caller_network_key(None)
    refuse_caller_network_key({"tools": {"network": ["x"]}})
    with pytest.raises(HTTPException):
        refuse_caller_network_key({"network": None})


def test_a_bench_task_or_arm_may_not_set_network():
    from orchestrator.services.bench import freeze_spec

    task = {"id": "t", "description": "d", "config_override": {"network": FORGED}}
    arm = {"name": "a", "model": "m", "config_override": {"network": FORGED}}
    for spec in ({"tasks": [task], "arms": []}, {"tasks": [], "arms": [arm]}):
        with pytest.raises(HTTPException) as refused:
            freeze_spec(spec)
        assert refused.value.status_code == 422


@pytest.mark.asyncio
async def test_an_automation_may_not_store_network(monkeypatch):
    from orchestrator.routers import automations as router

    caller = {"id": "00000000-0000-4000-8000-0000000000aa", "is_admin": False}
    monkeypatch.setattr(router, "require_approved_user", AsyncMock(return_value=caller))
    store = MagicMock()
    deps = router.AutomationsDependencies(
        store=store,
        gitea_client=None,
        main_cloud_router=None,
        trigger_dispatch=None,
        project_job=None,
    )
    body = router.AutomationCreate(
        name="nightly",
        cron_expr="0 9 * * *",
        expert="worker_base",
        prompt="Do it",
        config_override={"network": FORGED},
    )
    with pytest.raises(HTTPException) as refused:
        await router.create_automation(MagicMock(), body, dependencies=deps)
    assert refused.value.status_code == 422
    # The job shape holds a network only as `network_tier`.
    with pytest.raises(ValueError):
        router.AutomationJobShape(network=FORGED)


@pytest.mark.asyncio
async def test_a_session_create_request_never_carries_network(database, actor):
    """The session create rebuilds its override from named fields, so a sent
    `network` is reported as ignored; one that reached the row anyway is
    overwritten by the frozen record."""
    from orchestrator.services.session_create_overrides import (
        ignored_override_paths,
    )

    assert ignored_override_paths({"network": FORGED}, {}) == [
        "network.public_internet",
        "network.tier",
    ]
    session_id = await _session(
        database,
        actor,
        requested_network_tier="no-internet",
        initial_metadata={"config_override": {"network": FORGED}},
    )
    assert (await _frozen_agent(database, "Session", session_id))["network"] == OFFLINE


# ---------------------------------------------------------------------------
# A session settings change may not set `network`
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "override", [{"network": FORGED}, {"extra": {"network": FORGED}}]
)
def test_the_session_patch_check_refuses_network(override):
    from shared.runtime.core.session_config_patch import (
        patch_frozen_session,
        validate_session_settings_patch,
    )

    with pytest.raises(ValueError, match="network"):
        validate_session_settings_patch(override)
    with pytest.raises(ValueError, match="network"):
        patch_frozen_session({"agent": {"network": OFFLINE}}, {}, override)
    validate_session_settings_patch({"llm": {"model": "m"}})


def test_the_agents_live_update_sanitizer_refuses_network():
    from agent.api.persistent_app import _sanitize_live_session_config_override

    with pytest.raises(ValueError, match="network"):
        _sanitize_live_session_config_override({"network": FORGED})


def _thread_config_dependencies(thread):
    from orchestrator.services.thread_config_update import (
        ThreadConfigUpdateDependencies,
    )

    fields = {
        name: AsyncMock()
        for name in ThreadConfigUpdateDependencies.__dataclass_fields__
    }
    fields["store"] = SimpleNamespace(get_thread=AsyncMock(return_value=thread))
    return ThreadConfigUpdateDependencies(**fields)


@pytest.mark.asyncio
async def test_the_owners_patch_refuses_network():
    from orchestrator.schemas.thread_config import ThreadConfigPatchRequest
    from orchestrator.services.thread_config_update import update_thread_config

    thread = {"id": THREAD, "status": "idle", "agent_id": None}
    with pytest.raises(HTTPException) as refused:
        await update_thread_config(
            THREAD,
            ThreadConfigPatchRequest(config_override={"network": FORGED}),
            MagicMock(),
            dependencies=_thread_config_dependencies(thread),
            owner=({"id": "owner"}, thread),
        )
    assert refused.value.status_code == 409
    assert "network" in refused.value.detail


@pytest.mark.asyncio
async def test_the_internal_patch_refuses_network():
    from orchestrator.schemas.thread_config import AgentThreadConfigUpdateRequest
    from orchestrator.services.thread_config_update import agent_update_thread_config

    with pytest.raises(HTTPException) as refused:
        await agent_update_thread_config(
            MagicMock(),
            THREAD,
            AgentThreadConfigUpdateRequest(config_override={"network": FORGED}),
            dependencies=_thread_config_dependencies(None),
        )
    assert refused.value.status_code == 409
    assert "network" in refused.value.detail


@pytest.mark.asyncio
async def test_a_patch_response_carries_no_network(database, actor):
    """What a settings change hands back to a running agent is the delta it
    asked for: never a `network`, so the frozen one stays."""
    session_id = await _session(database, actor, requested_network_tier="no-internet")
    async with database.acquire() as conn, conn.transaction():
        saved = await database.refresh_session_execution(
            session_id, conn=conn, config_override={"llm": {"temperature": 0.5}}
        )
    assert "network" not in saved["delivery_override"]
    assert (await _frozen_agent(database, "Session", session_id))["network"] == OFFLINE


# ---------------------------------------------------------------------------
# `llm.extra_body` on a tier without the operator's allowance
# ---------------------------------------------------------------------------


SLOTS = {
    "llm": {"llm": {"extra_body": WEB}},
    "summarization": {"llm": {"summarization": {"model": "s", "extra_body": WEB}}},
    "legacy tier": {"llm": {"strategic": {"model": "s", "extra_body": WEB}}},
    "roster-wide": {"subagents": {"llm": {"extra_body": WEB}}},
    "roster entry": {
        "subagents": {
            "roster": {"helper": {"description": "Reads.", "llm": {"extra_body": WEB}}}
        }
    },
}


@pytest.mark.parametrize("slot", list(SLOTS))
def test_each_model_slot_of_a_layer_is_read(slot):
    assert config_resolver.extra_body_paths(SLOTS[slot])
    assert config_resolver.extra_body_paths(json.dumps(SLOTS[slot]))


def test_a_clearing_or_empty_extra_body_sets_nothing():
    assert config_resolver.extra_body_paths({"llm": {"extra_body": None}}) == []
    assert config_resolver.extra_body_paths({"llm": {"extra_body": {}}}) == []
    assert config_resolver.extra_body_paths({"llm": {"model": "m"}}) == []


@pytest.mark.parametrize(
    "layer", ["project_overrides", "db_overrides", "user_settings", "request_override"]
)
def test_resolve_config_names_each_authored_layer(layer):
    capture: dict = {}
    config_resolver.resolve_config(
        base_config_name="worker_base",
        expert_type="worker",
        capture=capture,
        **{layer: {"llm": {"extra_body": WEB}}},
    )
    name = {
        "project_overrides": "project",
        "db_overrides": "db",
        "user_settings": "user",
        "request_override": "request",
    }[layer]
    assert capture["caller_extra_body"] == [f"{name}: llm.extra_body"]


def test_resolve_config_names_the_expert_and_a_stored_expert_a_roster_names():
    ref = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    capture: dict = {}
    config_resolver.resolve_config(
        base_config_name="worker_base",
        expert_type="worker",
        expert_row={
            "config": {
                "llm": {"summarization": {"model": "s", "extra_body": WEB}},
                "subagents": {"roster": {"reviewer": {"$ref": ref}}},
            },
            "prompts": {},
            "harness_config_layers": [{"llm": {"extra_body": WEB}}],
        },
        capture=capture,
        db_refs={ref: {"config": {"llm": {"extra_body": WEB}}, "prompts": {}}},
    )
    assert capture["caller_extra_body"] == [
        "expert: llm.summarization.extra_body",
        "expert: llm.extra_body",
        "subagents.roster.reviewer: llm.extra_body",
    ]


def test_the_model_family_matrix_is_never_a_callers():
    capture: dict = {}
    blob = config_resolver.resolve_config(
        base_config_name="worker_base",
        expert_type="worker",
        request_override={"llm": {"model": "MiniMax-M3"}},
        capture=capture,
    )
    assert blob["agent"]["llm"]["extra_body"] == {"reasoning_split": True}
    assert capture["caller_extra_body"] == []


EXTRA_BODY_REFUSED = caller_extra_body_message("no-internet")


def test_the_refusal_names_the_way_out():
    assert EXTRA_BODY_REFUSED == (
        "`llm.extra_body` is not allowed on the `no-internet` network tier of this "
        "installation. An operator can allow it with "
        "`workspace.networkPolicy.tiers[].allowCallerExtraBody`."
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("slot", list(SLOTS))
async def test_a_job_on_no_internet_is_refused_for_each_slot(database, actor, slot):
    with pytest.raises(NetworkTierRefused) as refused:
        await _job(
            database,
            actor,
            config_override=deepcopy(SLOTS[slot]),
            requested_network_tier="no-internet",
        )
    assert str(refused.value) == EXTRA_BODY_REFUSED
    assert refused.value.reason == "extra_body"
    assert await database.fetchval("SELECT count(*) FROM jobs") == 0
    assert await database.fetchval("SELECT count(*) FROM srw_execution_specs") == 0


@pytest.mark.asyncio
async def test_a_stored_and_an_inline_expert_are_refused(database, actor):
    from orchestrator.services.inline_expert import srw_expert_row

    stored = await _expert(database, actor, {"llm": {"extra_body": WEB}})
    with pytest.raises(NetworkTierRefused):
        await _job(
            database, actor, expert_id=stored, requested_network_tier="no-internet"
        )
    inline = srw_expert_row(
        {"config": {"llm": {"extra_body": WEB}}}, expert_type="worker"
    )
    with pytest.raises(NetworkTierRefused):
        await _job(
            database, actor, expert_row=inline, requested_network_tier="no-internet"
        )
    assert await database.fetchval("SELECT count(*) FROM jobs") == 0


@pytest.mark.asyncio
async def test_a_session_is_refused_for_its_project_layer(database, actor):
    project_id = await _project(database, "no-internet")
    expert_id = await _expert(database, actor, {}, expert_type="session")
    await database.execute(
        "INSERT INTO project_experts(project_id, expert_id, config_override) "
        "VALUES($1, $2, $3::jsonb)",
        UUID(project_id),
        UUID(expert_id),
        json.dumps({"llm": {"extra_body": WEB}}),
    )
    with pytest.raises(NetworkTierRefused) as refused:
        await _session(
            database,
            actor,
            project_id=project_id,
            initial_metadata={"expert_id": expert_id},
        )
    assert str(refused.value) == EXTRA_BODY_REFUSED
    assert await database.fetchval("SELECT count(*) FROM threads") == 0


@pytest.mark.asyncio
async def test_a_job_manifest_is_refused_in_the_inserts_transaction(
    database, actor, monkeypatch
):
    monkeypatch.setenv("WORKSPACE_NETWORK_DEFAULT", "no-internet")
    document = full_schema.assignment(adapter="srw/v1", mode="Reported")
    document["spec"]["execution"]["expert"]["inline"]["runtime"]["config"]["config"][
        "llm"
    ]["extra_body"] = WEB
    with pytest.raises(HTTPException) as refused:
        await full_schema.admit(database, actor, document)
    assert refused.value.status_code == 422
    assert refused.value.detail == EXTRA_BODY_REFUSED
    assert await database.fetchval("SELECT count(*) FROM jobs") == 0
    assert await database.fetchval("SELECT count(*) FROM srw_execution_specs") == 0


@pytest.mark.asyncio
async def test_the_operators_switch_allows_it(database, actor, monkeypatch):
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", _tiers(offline_extra_body=True))
    job_id = await _job(
        database,
        actor,
        config_override={"llm": {"extra_body": WEB}},
        requested_network_tier="no-internet",
    )
    agent = await _frozen_agent(database, "Job", job_id)
    assert agent["llm"]["extra_body"] == WEB
    assert agent["network"] == OFFLINE


@pytest.mark.asyncio
@pytest.mark.parametrize("tier", ["internet-only", "home-allowed"])
async def test_nothing_is_checked_on_a_tier_with_the_switch_on(database, actor, tier):
    job_id = await _job(
        database,
        actor,
        config_override=deepcopy(SLOTS["roster entry"]),
        requested_network_tier=tier,
        caller_is_admin=True,
    )
    assert (await _frozen_agent(database, "Job", job_id))["network"] == RECORD[tier]


@pytest.mark.asyncio
@pytest.mark.parametrize("allowed", [False, True])
async def test_the_matrix_passes_either_way(database, actor, monkeypatch, allowed):
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", _tiers(offline_extra_body=allowed))
    job_id = await _job(
        database,
        actor,
        config_override={"llm": {"model": "MiniMax-M3"}},
        requested_network_tier="no-internet",
    )
    agent = await _frozen_agent(database, "Job", job_id)
    assert agent["llm"]["extra_body"] == {"reasoning_split": True}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("tier", "allowed", "refused"),
    [
        ("no-internet", False, True),
        ("no-internet", True, False),
        ("internet-only", False, False),
    ],
)
async def test_a_session_patch_on_its_network(
    database, actor, monkeypatch, tier, allowed, refused
):
    from orchestrator.services import thread_config_update

    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", _tiers(offline_extra_body=allowed))
    session_id = await _session(database, actor, requested_network_tier=tier)
    change = {"llm": {"summarization": {"extra_body": WEB}}}
    async with database.acquire() as conn:
        if refused:
            with pytest.raises(HTTPException) as refusal:
                await thread_config_update._refuse_extra_body_on_network(
                    conn, session_id, change
                )
            assert refusal.value.status_code == 422
            assert refusal.value.detail == EXTRA_BODY_REFUSED
        else:
            await thread_config_update._refuse_extra_body_on_network(
                conn, session_id, change
            )


@pytest.mark.asyncio
async def test_a_session_patch_is_refused_before_anything_is_saved(database, actor):
    from orchestrator.services.thread_config_update import apply_thread_config_update

    from dataclasses import replace

    session_id = await _session(database, actor, requested_network_tier="no-internet")
    dependencies = replace(_thread_config_dependencies(None), store=database)
    with pytest.raises(HTTPException) as refused:
        await apply_thread_config_update(
            session_id,
            None,
            {"llm": {"extra_body": WEB}},
            None,
            request=MagicMock(),
            actor={"id": str(actor["id"])},
            dependencies=dependencies,
        )
    assert refused.value.status_code == 422
    assert refused.value.detail == EXTRA_BODY_REFUSED
    for name in ("enforce_session_create_grants", "inject_model_credentials"):
        getattr(dependencies, name).assert_not_awaited()
