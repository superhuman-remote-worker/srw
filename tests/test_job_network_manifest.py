"""A ``kind: Job`` manifest that chooses its network (``spec.execution.network``).

The schema takes one of the three network names; resolution keeps the value as
authored and adds none when it is omitted. The application's manifest
dependencies hand it to ``ManifestExecutionService.admit``, which passes it to
the job funnel as the Job's own choice, checked there as the executing
account: the project's (or installation's) default when omitted, and wider
than that only for an administrator.
"""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.application import catalogue
from orchestrator.services.connector_drivers import builtin_connector_drivers
from orchestrator.services.manifest_execution import (
    ManifestExecutionService,
    job_network,
)
from orchestrator.services.workspace_defaults_resolution import network_source
from shared.manifests import (
    API_VERSION,
    ManifestError,
    load_schema,
    parse_documents,
    preview_documents,
    validate_documents,
)
from shared.network_tiers import NETWORK_TIERS
from tests import test_manifest_native_full_schema as full_schema

postgres_url = full_schema.postgres_url
database = full_schema.database
actor = full_schema.actor

ACCOUNT = {"kind": "Account", "name": "personal"}
EXAMPLE = (
    Path(__file__).resolve().parents[1]
    / "examples/manifests/srw-workspace-selection.yaml"
)
THREE = json.dumps(
    {
        "internet-only": {"public": True},
        "home-allowed": {"public": True},
        "no-internet": {"public": False, "caller_extra_body": False},
    }
)


def job(network: Any = ..., **spec: Any) -> dict:
    execution: dict[str, Any] = {
        "expert": {
            "inline": {
                "runtime": {
                    "adapter": "srw/v1",
                    "config": {"config_name": "general-worker"},
                }
            }
        },
        "connectors": {},
    }
    if network is not ...:
        execution["network"] = network
    return {
        "apiVersion": API_VERSION,
        "kind": "Job",
        "metadata": {"name": "offline-task", "scope": deepcopy(ACCOUNT)},
        "spec": {"task": {"text": "Read the files"}, "execution": execution, **spec},
    }


class TestSchema:
    @pytest.mark.parametrize("value", NETWORK_TIERS)
    def test_each_network_validates(self, value):
        document = job(value)
        assert validate_documents([document]) == [document]

    def test_the_schema_names_the_three_networks_without_a_default(self):
        prop = load_schema()["$defs"]["ExecutionSpec"]["properties"]["network"]
        assert prop["enum"] == list(NETWORK_TIERS)
        # Omitted means the Project's default, decided at admission.
        assert "default" not in prop

    @pytest.mark.parametrize(
        "value", ["offline", "", "No internet", "NO-INTERNET", None, 1, ["no-internet"]]
    )
    def test_anything_else_is_refused(self, value):
        with pytest.raises(ManifestError):
            validate_documents([job(value)])

    def test_the_network_belongs_to_the_execution_not_the_job(self):
        document = job()
        document["spec"]["network"] = "no-internet"
        with pytest.raises(ManifestError):
            validate_documents([document])


class TestResolution:
    @pytest.mark.parametrize("value", NETWORK_TIERS)
    def test_a_job_keeps_its_network(self, value):
        result = preview_documents([job(value)])
        assert result["resolved"][0]["spec"]["execution"]["network"] == value

    def test_an_omitted_network_stays_omitted(self):
        # Resolution writes no default: the Project's, then the
        # installation's, apply at admission.
        result = preview_documents([job()])
        assert "network" not in result["resolved"][0]["spec"]["execution"]

    def test_the_published_example_runs_a_job_without_internet(self):
        documents = parse_documents(EXAMPLE.read_text(encoding="utf-8"))
        result = preview_documents(documents, default_scope=ACCOUNT)
        networks = {
            doc["metadata"]["name"]: doc["spec"]["execution"].get("network")
            for doc in result["resolved"]
            if doc["kind"] == "Job"
        }
        assert networks["sandbox-assignment"] == "no-internet"
        # The other Jobs follow the default.
        assert networks["virtual-assignment"] is None


# =============================================================================
# Admission: the manifest dependencies and ManifestExecutionService.admit
# =============================================================================


def _prepared(network: Any = ...) -> dict:
    user_id = str(uuid4())
    spec = deepcopy(job(network)["spec"])
    spec["execution"]["workspace"] = None
    spec.update(completion={"mode": "Reported"}, retry={"maxAttempts": 1})
    return {
        "document": {},
        "revision": "r",
        "dependencies": [],
        "resolved": {
            "metadata": {"scope": {"kind": "Account", "name": user_id}},
            "spec": spec,
        },
    }


@pytest.mark.parametrize("value", [*NETWORK_TIERS, ...])
def test_job_network_reads_the_resolved_execution(value):
    assert job_network(_prepared(value)) == (None if value is ... else value)


@pytest.mark.asyncio
@pytest.mark.parametrize("value", ["no-internet", None])
async def test_the_manifest_dependencies_hand_the_network_to_admission(
    monkeypatch, value
):
    seen: dict[str, Any] = {}

    class Execution:
        async def admit(self, prepared, resource, user, *, request=None, **kwargs):
            seen.update(kwargs, prepared=prepared, request=request)
            return "job-1"

    monkeypatch.setattr(
        catalogue, "manifest_execution_service", lambda resources: Execution()
    )
    dependencies = catalogue.manifest_dependencies(
        SimpleNamespace(postgres_db=MagicMock())
    )
    prepared = _prepared(... if value is None else value)
    request = object()

    admitted = await dependencies.resources.admit_job(
        prepared, {}, {"id": "u"}, request=request
    )

    assert admitted == "job-1"
    assert seen["network_tier"] == value
    assert seen["prepared"] is prepared and seen["request"] is request


@pytest.fixture
def snapshot(monkeypatch):
    prepare = AsyncMock(
        return_value={
            "resolved": {
                "spec": {
                    "execution": {
                        "expert": {"inline": {"runtime": {"config": {"x": 1}}}}
                    }
                }
            }
        }
    )
    monkeypatch.setattr(
        "orchestrator.services.manifest_execution_snapshot.prepare_srw_snapshot",
        prepare,
    )
    return prepare


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("network", "is_admin"),
    [("no-internet", False), (None, False), ("home-allowed", True)],
)
async def test_admission_asks_the_funnel_for_the_jobs_network(
    snapshot, network, is_admin
):
    db = MagicMock()
    db.create_job = AsyncMock(return_value={"id": uuid4()})
    service = ManifestExecutionService(
        db,
        runtime=MagicMock(),
        namespace="srw",
        srw_image="example/srw@sha256:" + "e" * 64,
        native_hosting_enabled=True,
        connector_drivers=MagicMock(),
    )
    prepared = _prepared()
    user = {
        "id": prepared["resolved"]["metadata"]["scope"]["name"],
        "is_admin": is_admin,
    }

    await service.admit(prepared, {}, user, network_tier=network)

    kwargs = db.create_job.call_args.kwargs
    # The choice is the funnel's to check, in the INSERT's transaction, as
    # the executing account; it is never written into config_override.
    assert kwargs["requested_network_tier"] == network
    assert kwargs["caller_is_admin"] is is_admin
    assert "network" not in kwargs["config_override"]


# =============================================================================
# Real PostgreSQL: a Job manifest applied through the application's wiring
# =============================================================================


@pytest.fixture
def three_tiers(monkeypatch):
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", THREE)
    monkeypatch.delenv("WORKSPACE_NETWORK_DEFAULT", raising=False)
    monkeypatch.delenv("WORKSPACE_DEFAULTS", raising=False)
    monkeypatch.delenv("WORKSPACE_BUILTIN_TEMPLATES", raising=False)


def _apply_service(monkeypatch, db):
    """``ManifestResourceService`` as the application composes it, with the
    real execution service; only its Kubernetes runtime is a stand-in."""
    execution = ManifestExecutionService(
        db,
        runtime=full_schema.ProcessRuntime(),
        namespace="test",
        srw_image=db.manifest_runtime_image,
        native_hosting_enabled=True,
        connector_drivers=builtin_connector_drivers(),
    )
    monkeypatch.setattr(
        catalogue, "manifest_execution_service", lambda resources: execution
    )
    return catalogue.manifest_dependencies(SimpleNamespace(postgres_db=db)).resources


def _srw_job(network: Any = ...) -> dict:
    document = full_schema.assignment(adapter="srw/v1", mode="Reported")
    if network is not ...:
        document["spec"]["execution"]["network"] = network
    return document


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("network", "tier", "source"),
    [("no-internet", "no-internet", "job"), (..., "internet-only", "installation")],
)
async def test_an_applied_job_runs_on_its_own_network(
    database, actor, three_tiers, monkeypatch, network, tier, source
):
    resources = _apply_service(monkeypatch, database)

    result = await resources.apply(json.dumps(_srw_job(network)), actor, format="json")

    work_id = next(iter(result["executions"].values()))
    row = await database.fetchrow(
        "SELECT network_tier, context FROM jobs WHERE id = $1::uuid", work_id
    )
    assert row["network_tier"] == tier
    assert network_source(row["context"]) == source


@pytest.mark.asyncio
async def test_a_person_who_is_not_an_administrator_cannot_widen_it(
    database, three_tiers, monkeypatch
):
    person = dict(
        await database.fetchrow(
            "INSERT INTO users(display_name, is_approved, is_admin) "
            "VALUES('Network member', TRUE, FALSE) RETURNING *"
        )
    )
    resources = _apply_service(monkeypatch, database)

    with pytest.raises(HTTPException) as refused:
        await resources.apply(
            json.dumps(_srw_job("home-allowed")), person, format="json"
        )

    assert refused.value.status_code == 422
    assert refused.value.detail == (
        "This job may run on `no-internet` or `internet-only`: the "
        "installation's default is `internet-only`, and only an administrator "
        "can choose a wider network."
    )
    assert (
        await database.fetchval(
            "SELECT count(*) FROM jobs WHERE user_id = $1", person["id"]
        )
        == 0
    )
