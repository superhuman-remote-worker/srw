"""Real PostgreSQL: a VM Job created without a lane asks the lane resolver once,
in ``PostgresDB.create_job``, whichever route creates it."""

import json
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from orchestrator.services.automations import create_job_from_automation
from orchestrator.services.connector_drivers import builtin_connector_drivers
from orchestrator.services.live import admission as live_admission
from orchestrator.services.manifest_execution import ManifestExecutionService
from orchestrator.services.manifest_experts import seed_bundled_expert_manifests
from orchestrator.services.manifest_resources import ManifestResourceService
from orchestrator.services.project_loops import create_loop_job
from tests import test_manifest_native_full_schema as full_schema
from tests import test_officer_loop_real_postgres as officer_loop
from tests import test_project_loop_atomic_real_postgres as project_loop

actor = full_schema.actor
database = full_schema.database
postgres_url = full_schema.postgres_url

VM_IMAGE = "registry.example/dev-vm@sha256:" + "a" * 64
CUSTOM_SRW_IMAGE = "test.invalid/custom-srw@sha256:" + "c" * 64
VM_WORKSPACE = {
    "template": {
        "inline": {
            "backend": "vm",
            "resources": {"cpu": 2, "memory": "4Gi", "storage": "20Gi"},
            "environment": {"image": VM_IMAGE},
        }
    }
}


@pytest.fixture
def resolver(database):
    """An installation whose shared pool serves VMs and containers."""

    resolver = Mock(
        side_effect=lambda backend: (
            "stateless" if backend in {"vm", "sandbox"} else None
        )
    )
    database.default_job_lane = resolver
    return resolver


async def _create(database, backend, **fields):
    return await database.create_job(
        description="a Job",
        config_override={"workspace": {"backend": backend}},
        requested_workspace_backend=backend,
        **fields,
    )


async def _lane(database, job):
    return await database.fetchval(
        "SELECT execution_lane FROM jobs WHERE id=$1::uuid", str(job["id"])
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("backend", "lane", "asked"),
    [("vm", "stateless", ["vm"]), ("sandbox", "pinned", []), ("virtual", "pinned", [])],
)
async def test_a_vm_root_job_without_a_lane_asks_the_resolver(
    database, resolver, backend, lane, asked
):
    job = await _create(database, backend)

    assert job["execution_lane"] == lane
    assert await _lane(database, job) == lane
    assert [call.args[0] for call in resolver.call_args_list] == asked


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("backend", "lane"), [("vm", "stateless"), ("sandbox", "pinned")]
)
async def test_automation_and_loop_jobs_ask_the_resolver(
    database, resolver, backend, lane
):
    await seed_bundled_expert_manifests(
        database, Path(__file__).resolve().parents[1] / "config"
    )
    owner = await officer_loop._owner(database)
    automation = await database.create_automation(
        owner_id=owner,
        project_id=await officer_loop._project(database, owner),
        name="nightly",
        trigger_type="manual",
        expert="developer",
        prompt="Do what is due.",
        autonomy="full",
        config_override={"workspace": {"backend": backend}},
    )
    fired = await create_job_from_automation(
        database,
        await database.get_automation(str(automation["id"])),
        trigger_kind="manual",
    )
    loop, *_ = await project_loop._seed_turn(database)
    looped = await create_loop_job(
        database,
        {**loop, "workspace_backend": backend},
        role="developer",
        iteration=2,
    )

    assert await _lane(database, fired) == lane
    assert await _lane(database, looped) == lane


async def _explicit(database, actor, monkeypatch):
    return await _create(database, "vm", execution_lane="pinned")


async def _child(database, actor, monkeypatch):
    parent = await _create(database, "vm", execution_lane="pinned")
    return await _create(database, "vm", parent_job_id=str(parent["id"]))


async def _custom_image(database, actor, monkeypatch):
    document = full_schema.assignment(adapter="srw/v1", mode="Reported")
    execution = document["spec"]["execution"]
    execution["expert"]["inline"]["runtime"]["image"] = CUSTOM_SRW_IMAGE
    execution["workspace"] = VM_WORKSPACE
    *_, job_id, _ = await full_schema.admit(
        database,
        actor,
        document,
        approved_images=[{"name": "custom", "image": CUSTOM_SRW_IMAGE}],
    )
    assert (await database.get_job(job_id))["harness_image"] == CUSTOM_SRW_IMAGE
    return {"id": job_id}


async def _generic_manifest(database, actor, monkeypatch):
    *_, snapshot = await full_schema.admit(database, actor, full_schema.assignment())
    assert snapshot["harness_adapter"] == "generic"
    return await _create(
        database,
        "vm",
        execution_manifest={
            key: snapshot[key]
            for key in (
                "document",
                "resolved",
                "revision",
                "dependencies",
                "harness_adapter",
            )
        },
    )


async def _live_session(database, actor, monkeypatch):
    """A phone call: the end of a stateless batch would detach its voice."""

    monkeypatch.setattr(live_admission, "hand_off", AsyncMock())  # the line's pod
    line = await database.create_datasource(
        "line",
        "gpt_live_sip",
        config={"model": "gpt-live-1"},
        credentials={},
        created_by=str(actor["id"]),
    )
    document = full_schema.assignment(adapter="srw/v1", mode="Reported")
    document["spec"]["liveSession"] = True
    execution = document["spec"]["execution"]
    execution["expert"]["inline"]["runtime"]["config"] = {"config_name": "receptionist"}
    execution["workspace"] = VM_WORKSPACE
    execution["connectors"] = {
        "phone": {
            "inline": {
                "driver": "srw.datasource/v1",
                "config": {"datasourceId": str(line["id"])},
            }
        }
    }
    execution["session"] = {"connector": "phone", "id": "rtc_123"}
    service = ManifestExecutionService(
        database,
        runtime=full_schema.ProcessRuntime(),
        namespace="test",
        srw_image=database.manifest_runtime_image,
        authorize_datasources=AsyncMock(
            return_value=([str(line["id"])], {str(line["id"]): line["policy_revision"]})
        ),
        connector_drivers=builtin_connector_drivers(),
    )
    applied = await ManifestResourceService(database, admit_job=service.admit).apply(
        json.dumps(document), actor, format="json"
    )
    (job_id,) = applied["executions"].values()
    assert await database.fetchval(
        "SELECT job_id::text FROM live_sessions WHERE provider_session_id='rtc_123'"
    ) == str(job_id)
    return {"id": job_id}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "create", [_explicit, _child, _custom_image, _generic_manifest, _live_session]
)
async def test_who_never_asks(database, actor, resolver, monkeypatch, create):
    job = await create(database, actor, monkeypatch)

    row = await database.get_job(str(job["id"]))
    assert row["execution_lane"] == "pinned"
    assert '"assigned_backend": "vm"' in row["context"]
    resolver.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["no resolver", None])
async def test_without_a_resolver_the_lane_is_pinned(database, answer):
    if answer is None:
        database.default_job_lane = Mock(return_value=None)

    assert (await _create(database, "vm"))["execution_lane"] == "pinned"


@pytest.mark.parametrize(
    ("vm_mode", "lane_enabled", "default_enabled", "expected"),
    [
        ("same-cluster", True, True, "stateless"),
        ("same-cluster", True, False, None),  # create_job reads None as pinned
        ("same-cluster", False, True, None),
        ("external", True, True, "pinned"),
    ],
)
def test_the_application_binds_the_installs_resolver(
    monkeypatch, vm_mode, lane_enabled, default_enabled, expected
):
    import orchestrator.main as main
    from orchestrator.application import lifecycle

    resources = main.app.state.resources
    monkeypatch.setenv("VM_MODE", vm_mode)
    monkeypatch.setattr(resources.settings, "stateless_worker_enabled", lane_enabled)
    monkeypatch.setattr(
        resources.settings, "stateless_worker_default_enabled", default_enabled
    )
    monkeypatch.setattr(resources.postgres_db, "default_job_lane", None, raising=False)

    lifecycle.bind_default_job_lane(resources)

    assert resources.postgres_db.default_job_lane("vm") == expected
