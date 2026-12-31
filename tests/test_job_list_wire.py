"""The mounted list route's query/JSON contract, shared with Cockpit.

Identity, storage and audit availability are controlled; the real query parsing,
visibility checks, response serializer and redactors run without app startup.
Real SQL pagination is exercised in test_job_subjob_roster_real_postgres.py.
"""

import copy
import dataclasses
import json
import re
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import httpx
import pytest
from fastapi import FastAPI, HTTPException

from orchestrator import main
from orchestrator.routers.job_reads import router as job_reads_router
from orchestrator.application import http as http_composition
from orchestrator.application import jobs as jobs_composition
from orchestrator.database import postgres as postgres_module
from orchestrator.security import access as access_module
from orchestrator.security import auth as auth_module
from orchestrator.services import job_queries as job_queries_module
from orchestrator.services.job_workspace_restore_record import (
    RESTORE_WAITS_FOR_LAST_POD,
    RESTORE_WAITS_FOR_LAST_VOLUME,
)
import functools


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "cockpit/src/app/core/models/fixtures/job-list-page.json"
USER = "11111111-1111-4111-8111-111111111111"
PROJECT = "22222222-2222-4222-8222-222222222222"
OTHER_PROJECT = "22222222-2222-4222-8222-222222222223"
JOB = "33333333-3333-4333-8333-333333333333"
CHILD = "33333333-3333-4333-8333-333333333334"
STAMP = datetime(2026, 9, 6, 8, 0, tzinfo=timezone.utc)
WATERMARK = "2026-09-06T09:00:00Z"


def row(**fields):
    """Representative query_jobs row, including nullable PostgreSQL columns."""
    return {
        "id": UUID(JOB),
        "description": "Job-list contract fixture",
        "title": None,
        "status": "completed",
        "completion_outcome_kind": None,
        "origin": "user",
        "config_name": None,
        "expert_id": None,
        "expert_display_name": None,
        "assigned_agent_id": None,
        "user_id": UUID(USER),
        "project_id": UUID(PROJECT),
        "parent_job_id": None,
        "priority": 5,
        "repo_name": None,
        "branch_name": None,
        "merge_status": None,
        "diff_status": None,
        "cloud_diff_baseline_commit": None,
        "exported_at": None,
        "exported_folder_handle": None,
        "error_message": None,
        "created_at": STAMP,
        "created_by_thread_id": None,
        "cloud_checkout": None,
        "snapshot_status": None,
        "project_name": "Contract project",
        "project_has_cloud_folder": False,
        "pending_approval": False,
        "pending_approval_request_id": None,
        "held_by": None,
        "held_by_job_id": None,
        "freeze_type": None,
        "display_root_id": UUID(JOB),
        "is_display_root": True,
        "subjob_count": 1,
        "workspace_contract": {"state": "waiting"},
        # NULL in the list SQL when the job states no ``phases`` (shared.job_phases).
        "phases": None,
        **fields,
    }


@pytest.fixture
def wire(monkeypatch):
    user = {"id": USER, "is_admin": False, "is_approved": True}

    async def approved(request, _db):
        if request.headers.get("x-test-user") != USER:
            raise HTTPException(401, "Authentication required")
        if not user["is_approved"]:
            raise HTTPException(403, "Account pending approval")
        return user

    result = SimpleNamespace(
        jobs=[row()], total=1, total_is_capped=False, has_more=False
    )
    db = SimpleNamespace(
        query_jobs=AsyncMock(side_effect=lambda **kw: copy.deepcopy(result)),
        container_workspace_creation_views=AsyncMock(return_value={}),
    )
    visible = AsyncMock(return_value=[UUID(PROJECT), UUID(OTHER_PROJECT)])
    audit = SimpleNamespace(
        is_available=False, get_audit_counts=AsyncMock(return_value={})
    )
    monkeypatch.setattr(main.app.state.resources, "postgres_db", db)
    monkeypatch.setattr(auth_module, "require_approved_user", approved)
    monkeypatch.setattr(access_module, "user_visible_project_ids", visible)
    monkeypatch.setattr(main.app.state.resources, "audit_reader", audit)
    # Mount the production read router, retaining decorator response metadata.
    app = FastAPI(default_response_class=http_composition.CustomJSONResponse)
    app.state.job_reads_dependencies_factory = functools.partial(
        jobs_composition.job_reads_dependencies, main.app.state.resources
    )
    app.include_router(job_reads_router)
    return SimpleNamespace(
        app=app, user=user, db=db, visible=visible, audit=audit, result=result
    )


async def get(wire, params=(), *, authenticated=True):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=wire.app), base_url="http://list.test"
    ) as client:
        return await client.get(
            "/api/jobs",
            params=params,
            headers={"x-test-user": USER} if authenticated else {},
        )


@pytest.mark.asyncio
async def test_shared_cockpit_fixture_is_actual_serialized_list_json(wire):
    wire.result.jobs.append(
        row(
            id=UUID(CHILD),
            parent_job_id=UUID(JOB),
            origin="subjob",
            description="Matching child",
            config_name="scholar",
            is_display_root=False,
            subjob_count=0,
        )
    )
    wire.result.total = 10_000
    wire.result.total_is_capped = True
    wire.result.has_more = True
    response = await get(
        wire,
        [
            ("status", "completed"),
            ("status", "completed"),
            ("origin", "user"),
            ("origin", "subjob"),
            ("origin", "user"),
            ("project_id", PROJECT),
            ("project_id", OTHER_PROJECT),
            ("project_id", PROJECT),
            ("as_of", WATERMARK),
            ("limit", "1"),
            ("offset", "2"),
        ],
    )
    assert response.status_code == 200, response.text
    assert response.json() == json.loads(FIXTURE.read_text())
    kw = wire.db.query_jobs.call_args.kwargs
    assert kw == {
        "owner_user_id": USER,
        "visible_project_ids": [PROJECT, OTHER_PROJECT],
        "scope_project_id": None,
        "statuses": ["completed"],
        "origins": ["user", "subjob"],
        "project_ids": [PROJECT, OTHER_PROJECT],
        "has_project": None,
        "include_archived_projects": False,
        "search": None,
        "as_of": datetime(2026, 9, 6, 9, tzinfo=timezone.utc),
        "user_id": None,
        "limit": 1,
        "offset": 2,
        "include_total": True,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [True, False])
async def test_a_paused_row_says_who_holds_it(wire, monkeypatch, enabled):
    """A parked report is only asked for where completion commands are on."""
    resources = main.app.state.resources
    monkeypatch.setattr(
        resources,
        "settings",
        dataclasses.replace(resources.settings, completion_commands_enabled=enabled),
    )
    wire.db.parked_completion_commands_for_jobs = AsyncMock(
        return_value={CHILD: {"command_id": OTHER_PROJECT}}
    )
    wire.result.jobs = [
        row(status="paused", held_by="public_pause", freeze_type="project_archived"),
        row(
            id=UUID(CHILD),
            status="paused",
            held_by=None,
            held_by_job_id=UUID(JOB),
        ),
    ]

    first, second = (await get(wire)).json()["jobs"]

    assert (first["held_by"], first["freeze_type"]) == (
        "public_pause",
        "project_archived",
    )
    assert (second["held_by"], second["held_by_job_id"]) == (
        ("completion_report_parked", None) if enabled else (None, JOB)
    )
    assert wire.db.parked_completion_commands_for_jobs.await_count == int(enabled)


@pytest.mark.asyncio
@pytest.mark.parametrize("phases", [True, False, None])
async def test_list_item_carries_the_phases_column_as_json(wire, phases):
    wire.result.jobs[0] = row(phases=phases)
    response = await get(wire)
    assert response.status_code == 200, response.text
    assert response.json()["jobs"][0]["phases"] is phases


@pytest.mark.asyncio
async def test_the_error_of_a_listed_job_carries_no_credential(wire):
    """Only the credential is gone: the rest of the page is byte-identical."""
    raw = "clone of https://oauth2:9f86d081884c7d659a2feaa0c55ad015@git.local/r failed"
    shown = "clone of https://[REDACTED]@git.local/r failed"
    params = {"as_of": WATERMARK}
    wire.result.jobs = [row(status="failed", error_message=shown)]
    expected = await get(wire, params)
    wire.result.jobs = [row(status="failed", error_message=raw)]

    response = await get(wire, params)

    assert response.status_code == 200, response.text
    assert response.json()["jobs"][0]["error_message"] == shown
    assert response.json() == expected.json()


@pytest.mark.asyncio
async def test_job_list_reads_one_authorized_startup_batch(wire):
    view = {
        "stage": "scheduling",
        "state": "waiting_capacity",
        "reason_code": "scheduler_unschedulable",
        "readiness_deadline_at": None,
        "exit_code": None,
    }
    wire.result.jobs[0]["status"] = "processing"
    wire.result.jobs.append(row(id=UUID(CHILD), is_display_root=False))
    wire.db.container_workspace_creation_views.return_value = {UUID(JOB): view}
    response = await get(wire)
    assert response.status_code == 200
    body = response.json()
    assert body["jobs"][0]["workspace_creation"] == view
    assert body["jobs"][1]["workspace_creation"] is None
    wire.db.container_workspace_creation_views.assert_awaited_once_with(
        "job", [JOB, CHILD]
    )
    wire.db.container_workspace_creation_views.reset_mock()
    denied = await get(wire, authenticated=False)
    assert denied.status_code == 401
    wire.db.container_workspace_creation_views.assert_not_awaited()


@pytest.mark.asyncio
async def test_terminal_job_cannot_render_a_stale_startup_view(wire):
    wire.db.container_workspace_creation_views.return_value = {
        UUID(JOB): {
            "stage": "readiness",
            "state": "starting",
            "reason_code": "scheduled",
            "readiness_deadline_at": STAMP,
            "exit_code": None,
        }
    }
    assert (await get(wire)).json()["jobs"][0]["workspace_creation"] is None


@pytest.mark.asyncio
async def test_list_retry_action_is_only_projected_for_canonical_recovery_owner(wire):
    recovery = {
        "operation_id": "44444444-4444-4444-8444-444444444444",
        "state": "paused_attention",
        "reason_code": "prior_runtime_unfenced",
        "started_at": "2026-09-16T08:00:00Z",
        "deadline_at": "2026-09-16T08:15:00Z",
        "next_check_at": None,
    }
    wire.result.jobs = [
        row(_workspace_recovery={**recovery, "canonical_owner": True}),
        row(
            id=UUID(CHILD),
            parent_job_id=UUID(JOB),
            is_display_root=False,
            _workspace_recovery={**recovery, "canonical_owner": False},
        ),
    ]

    response = await get(wire)

    assert response.status_code == 200
    owner, child = response.json()["jobs"]
    assert owner["workspace_recovery"]["retryable"] is True
    assert child["workspace_recovery"]["retryable"] is False
    assert "canonical_owner" not in json.dumps(response.json())


@pytest.mark.asyncio
async def test_default_query_echo_and_watermark_round_trip_without_count(wire):
    before = datetime.now(timezone.utc)
    first = await get(wire)
    assert first.status_code == 200
    page = first.json()
    assert before <= datetime.fromisoformat(page["as_of"]) <= datetime.now(timezone.utc)
    assert page["as_of"].endswith("Z")
    assert page["limit"] == 100 and page["offset"] == 0
    assert page["filters"] == {
        "status": [],
        "origin": [],
        "project_id": [],
        "has_project": None,
        "include_archived_projects": False,
        "search": None,
        "user_id": None,
    }
    wire.result.total = None
    second = await get(
        wire, {"as_of": page["as_of"], "offset": 100, "include_total": "false"}
    )
    assert second.status_code == 200
    assert second.json()["as_of"] == page["as_of"]
    assert second.json()["total"] is None
    assert second.json()["total_is_capped"] is False
    assert wire.db.query_jobs.call_args.kwargs["include_total"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stamp", [WATERMARK, "2026-09-06T11:00:00+02:00", "2026-09-06T09:00:00"]
)
async def test_accepted_watermark_formats_are_not_newly_normalized(wire, stamp):
    response = await get(wire, {"as_of": stamp})
    assert response.status_code == 200
    assert response.json()["as_of"] == stamp
    assert wire.db.query_jobs.call_args.kwargs["as_of"] == datetime.fromisoformat(stamp)


@pytest.mark.asyncio
async def test_the_search_with_the_text_in_the_body_is_the_same_list(wire):
    """POST /api/jobs/search: the Cockpit's dialog, whose text no address may hold."""
    params = {
        "search": "secret words",
        "origin": ["user", "session"],
        "limit": 5,
        "include_total": False,
        "as_of": WATERMARK,
    }
    listed = await get(wire, params)
    wanted = wire.db.query_jobs.call_args.kwargs
    body = {"query": "secret words", "origin": ["user", "session"], "limit": 5}

    async def search(json, headers={"x-test-user": USER}):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=wire.app), base_url="http://list.test"
        ) as client:
            return await client.post("/api/jobs/search", json=json, headers=headers)

    found = await search(body)
    assert found.status_code == 200, found.text
    assert found.headers["cache-control"] == "private, no-store"
    asked = wire.db.query_jobs.call_args.kwargs
    assert {**asked, "as_of": None} == {**wanted, "as_of": None}
    assert asked["visible_project_ids"] == [PROJECT, OTHER_PROJECT]
    assert {**found.json(), "as_of": None} == {**listed.json(), "as_of": None}

    assert (await search(body, {})).status_code == 401
    for wrong in ({}, {"query": ""}, {"query": "x" * 201}, {**body, "limit": 101}):
        assert (await search(wrong)).status_code == 422
    assert (await search({**body, "user_id": USER})).status_code == 422


@pytest.mark.asyncio
@pytest.mark.parametrize("search", [None, "", "literal + & # résumé"])
async def test_search_omission_and_empty_echo_stay_distinct(wire, search):
    params = {} if search is None else {"search": search}
    response = await get(wire, params)
    assert response.status_code == 200
    assert response.json()["filters"]["search"] == search
    assert wire.db.query_jobs.call_args.kwargs["search"] == (search or None)


@pytest.mark.asyncio
async def test_projectless_and_archived_flags_are_applied_and_echoed(wire):
    response = await get(
        wire, {"project_id": "none", "include_archived_projects": "true"}
    )
    assert response.status_code == 200
    assert response.json()["filters"]["project_id"] == []
    assert response.json()["filters"]["has_project"] is False
    assert response.json()["filters"]["include_archived_projects"] is True
    assert wire.db.query_jobs.call_args.kwargs["project_ids"] is None
    assert wire.db.query_jobs.call_args.kwargs["has_project"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize("available,count", [(False, None), (True, 0), (True, 7)])
async def test_optional_audit_service_uses_null_for_unavailable_and_zero_for_missing(
    wire, available, count
):
    wire.audit.is_available = available
    wire.audit.get_audit_counts.return_value = {JOB: count} if count else {}
    response = await get(wire)
    assert response.status_code == 200
    assert response.json()["jobs"][0]["audit_count"] == count
    if available:
        wire.audit.get_audit_counts.assert_awaited_once_with([JOB])
    else:
        wire.audit.get_audit_counts.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("as_text", [False, True])
async def test_redaction_preserves_jsonb_shape_and_unmodeled_public_extensions(
    wire, as_text
):
    context = {
        "safe": "context",
        "vm": {"ssh_host": "synthetic-private"},
        "workspace_container": {"pod_name": "synthetic-private"},
    }
    config = {
        "llm": {"model": "synthetic-model", "api_key": "synthetic-private"},
        "workspace": {"remote": {"host": "synthetic-private"}, "backend": "remote"},
    }
    wire.result.jobs[0].update(
        context=json.dumps(context) if as_text else context,
        config_override=json.dumps(config) if as_text else config,
        existing_extension={"nullable": None, "id": UUID(CHILD), "at": STAMP},
    )
    response = await get(wire)
    assert response.status_code == 200
    item = response.json()["jobs"][0]
    assert "synthetic-private" not in response.text
    assert "project_has_cloud_folder" not in item
    assert isinstance(item["context"], str if as_text else dict)
    assert isinstance(item["config_override"], str if as_text else dict)
    public_context = json.loads(item["context"]) if as_text else item["context"]
    public_config = (
        json.loads(item["config_override"]) if as_text else item["config_override"]
    )
    assert public_context == {"safe": "context"}
    assert public_config["llm"]["model"] == "synthetic-model"
    assert (
        "api_key" not in public_config["llm"]
        and "remote" not in public_config["workspace"]
    )
    assert item["existing_extension"] == {
        "nullable": None,
        "id": CHILD,
        "at": "2026-09-06T08:00:00Z",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        ({"cloud_checkout": {"access": "reviewed_write_back"}}, "diff"),
        ({"cloud_checkout": json.dumps({"access": "reviewed_write_back"})}, "diff"),
        (
            {
                "cloud_checkout": {"access": "read_only"},
                "cloud_diff_baseline_commit": "b",
            },
            "open_folder",
        ),
        # An older job whose copy was implicit: a baseline, no checkout key.
        ({"cloud_diff_baseline_commit": "b"}, "diff"),
        (
            {"cloud_diff_baseline_commit": "b", "project_has_cloud_folder": False},
            "open_folder",
        ),
    ],
)
async def test_global_list_decides_review_mode_like_the_project_list(
    wire, fields, expected
):
    wire.result.jobs[0].update({"project_has_cloud_folder": True, **fields})
    response = await get(wire)
    assert response.status_code == 200, response.text
    item = response.json()["jobs"][0]
    assert item["cloud_review_mode"] == expected
    assert "cloud_checkout" not in item


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "authenticated,approved,code", [(False, True, 401), (True, False, 403)]
)
async def test_refused_identity_never_queries_storage(
    wire, authenticated, approved, code
):
    wire.user["is_approved"] = approved
    response = await get(wire, authenticated=authenticated)
    assert response.status_code == code and isinstance(response.json()["detail"], str)
    wire.db.query_jobs.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("admin", [False, True])
async def test_self_owner_filter_keeps_nonadmin_project_visibility(wire, admin):
    wire.user["is_admin"] = admin
    response = await get(wire, {"user_id": USER})
    assert response.status_code == 200
    kw = wire.db.query_jobs.call_args.kwargs
    assert kw["user_id"] == (USER if admin else None)
    assert kw["owner_user_id"] == (None if admin else USER)
    assert kw["visible_project_ids"] == (None if admin else [PROJECT, OTHER_PROJECT])
    assert response.json()["filters"]["user_id"] == (USER if admin else None)


@pytest.mark.asyncio
async def test_mcp_project_scope_remains_an_additional_narrowing_filter(wire):
    wire.user.update(auth_method="mcp", scopes=[f"project:{PROJECT}"])
    ok = await get(wire, {"project_id": PROJECT})
    assert ok.status_code == 200
    assert wire.db.query_jobs.call_args.kwargs["scope_project_id"] == PROJECT
    wire.db.query_jobs.reset_mock()
    refused = await get(wire, {"project_id": OTHER_PROJECT})
    assert refused.status_code == 403
    assert refused.json() == {"detail": "Access denied by MCP token scope"}
    wire.db.query_jobs.assert_not_awaited()


def test_known_statuses_are_the_ones_the_database_allows():
    schema = Path(postgres_module.__file__).with_name("schema_current.sql").read_text()
    table = schema.split("CREATE TABLE public.jobs (", 1)[1].split("\n);", 1)[0]
    check = re.search(r"CONSTRAINT valid_status CHECK (.+)", table).group(1)
    assert set(postgres_module.KNOWN_JOB_STATUSES) == set(
        re.findall(r"'(\w+)'::character varying", check)
    )


@pytest.mark.asyncio
async def test_jobs_that_wait_for_a_reply_can_be_listed(wire):
    response = await get(wire, {"status": "waiting_for_reply"})
    assert response.status_code == 200, response.text
    assert wire.db.query_jobs.call_args.kwargs["statuses"] == ["waiting_for_reply"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "params,code,fragment",
    [
        ({"user_id": JOB}, 403, "other users"),
        ({"project_id": JOB}, 403, "Not authorized"),
        ({"status": "typo"}, 422, "Unknown job status"),
        ({"origin": "all"}, 422, "Unknown job origin"),
        ({"project_id": "typo"}, 422, "not a uuid"),
        ([("project_id", "none"), ("project_id", PROJECT)], 422, "cannot be combined"),
        (
            {"offset": job_queries_module.JOBS_MAX_OFFSET + 1},
            400,
            "exceeds the maximum",
        ),
    ],
)
async def test_handler_error_details_survive_http_and_never_query_storage(
    wire, params, code, fragment
):
    response = await get(wire, params)
    assert response.status_code == code
    assert fragment in response.json()["detail"]
    wire.db.query_jobs.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "params,field",
    [
        ({"limit": 0}, "limit"),
        ({"limit": 501}, "limit"),
        ({"offset": -1}, "offset"),
        ({"as_of": "not-a-time"}, "as_of"),
        ({"include_total": "maybe"}, "include_total"),
        ({"has_project": "maybe"}, "has_project"),
        ({"search": "x" * 201}, "search"),
    ],
)
async def test_query_validation_errors_keep_fastapi_detail_array(wire, params, field):
    response = await get(wire, params)
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["query", field]
    wire.db.query_jobs.assert_not_awaited()


@pytest.mark.asyncio
async def test_storage_failure_keeps_existing_string_detail(wire):
    wire.db.query_jobs.side_effect = RuntimeError("synthetic storage failure")
    response = await get(wire)
    assert response.status_code == 500
    assert response.json() == {"detail": "synthetic storage failure"}


# --- the workspace state of a container job ----------------------------------------

ASLEEP_JOB = "33333333-3333-4333-8333-333333333341"
HELD_JOB = "33333333-3333-4333-8333-333333333342"
VM_JOB = "33333333-3333-4333-8333-333333333343"
RUNNING_JOB = "33333333-3333-4333-8333-333333333344"
POD_UID = "5c4b3a29-1807-4f6e-9d5c-4b3a29180716"
HOST_KEY = "SHA256:list-release-record-host-key"
RELEASE_ID = "0f1e2d3c-4b5a-4968-8778-695a4b3c2d1e"
NOTICE_ID = "7a6b5c4d-3e2f-4108-9a7b-6c5d4e3f2a10"
SUSPENDED_AT = "2026-09-06T07:30:00.250000+00:00"
HELD_AT = "2026-09-06T07:45:00+00:00"
VM_STATE = {"state": "warm", "idle_expires_at": "2026-09-06T08:15:00Z"}


def released_context(**extra):
    """The context of a job whose workspace a release put to sleep."""
    record = {
        "release_id": RELEASE_ID,
        "phase": "released",
        "wait_status": "pending_review",
        "episode_id": "1b2a3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d",
        "episode_revision": 2,
        "runtime_incarnation": POD_UID,
        "workspace_generation": "2c3d4e5f-6a7b-4c8d-9e0f-1a2b3c4d5e6f",
        "ssh_host_key_fingerprint": HOST_KEY,
        "recorded_at": "2026-09-06T07:28:00+00:00",
        "snapshot": {"checksum_sha256": "b" * 64},
    }
    return {
        "workspace_container": {
            "status": "suspended",
            "provisioner": "k8s",
            "_runtime_incarnation": POD_UID,
            "namespace": "agent-workspaces",
            "pod_name": None,
            "pod_ip": None,
            "host_key_fingerprint": HOST_KEY,
            "_snapshot_restore_required": True,
            "suspended_at": SUSPENDED_AT,
        },
        "snapshot": {"status": "available", "checksum_sha256": "b" * 64},
        "idle_release": record,
        "last_idle_release": {**record, "outcome": "released", "reason": "ok"},
        **extra,
    }


def sql_row(job_id, *, status, context, config=None):
    """A row as the list SQL returns it, before ``query_jobs`` projects it:
    JSONB arrives as text."""
    selected = row(
        id=UUID(job_id), status=status, display_root_id=UUID(job_id), subjob_count=0
    )
    for computed in ("workspace_contract", "held_by", "held_by_job_id"):
        del selected[computed]
    return {
        **selected,
        "_workspace_context": json.dumps(context),
        "_workspace_config_override": None if config is None else json.dumps(config),
        "_workspace_recovery": None,
        "_vm_creation": None,
        "_stopped_ancestor_id": None,
    }


LIST_SQL_ROWS = [
    sql_row(ASLEEP_JOB, status="pending_review", context=released_context()),
    sql_row(
        HELD_JOB,
        status="queued",
        context=released_context(
            workspace_restore={
                "attempts": 4,
                "held": True,
                "held_at": HELD_AT,
                "last_error": "snapshot store unavailable",
                "notice_pending": False,
                "notice_id": NOTICE_ID,
                "source": "snapshot",
            }
        ),
    ),
    sql_row(
        VM_JOB,
        status="pending_review",
        context={
            "_workspace_contract": {
                "version": 1,
                "requested_backend": "vm",
                "assigned_backend": "vm",
                "assignment_source": "job_create",
            },
            "vm": {"status": "ready"},
        },
        config={"workspace": {"backend": "vm"}},
    ),
    sql_row(
        RUNNING_JOB,
        status="processing",
        context={
            "workspace_container": {
                "status": "ready",
                "provisioner": "k8s",
                "_runtime_incarnation": "6d5c4b3a-2918-4706-8e5d-4c3b2a190817",
            }
        },
    ),
]


@pytest.fixture
def list_store(wire, monkeypatch):
    """The real ``query_jobs`` over a connection that answers the list SQL
    with ``LIST_SQL_ROWS``, and a VM reader that knows the VM job."""
    from orchestrator.database.postgres import PostgresDB
    from orchestrator.routers import job_reads as job_reads_router_module

    conn = SimpleNamespace(
        fetch=AsyncMock(return_value=copy.deepcopy(LIST_SQL_ROWS)),
        fetchval=AsyncMock(return_value=len(LIST_SQL_ROWS)),
    )
    store = PostgresDB.__new__(PostgresDB)
    store._pool = object()

    @asynccontextmanager
    async def acquire():
        yield conn

    store.acquire = acquire
    store.container_workspace_creation_views = AsyncMock(return_value={})
    store.get_system_setting = AsyncMock(return_value=None)

    async def read_vm_idle_states(_store, *, owner_kind, owner_ids):
        assert owner_kind == "job"
        return {VM_JOB: dict(VM_STATE)} if VM_JOB in owner_ids else {}

    monkeypatch.setattr(main.app.state.resources, "postgres_db", store)
    monkeypatch.setattr(
        job_reads_router_module, "read_vm_idle_states", read_vm_idle_states
    )
    return conn


@pytest.mark.asyncio
async def test_the_list_shows_what_a_container_workspace_is_doing(wire, list_store):
    response = await get(wire)

    assert response.status_code == 200, response.text
    lifecycle = {
        job["id"]: job["workspace_lifecycle"] for job in response.json()["jobs"]
    }
    assert lifecycle == {
        ASLEEP_JOB: {
            "state": "suspended",
            "since": SUSPENDED_AT,
            "reason_code": None,
            "idle_expires_at": None,
            "next_retry_at": None,
        },
        HELD_JOB: {
            "state": "wake_held",
            "since": HELD_AT,
            "reason_code": "snapshot_store_unavailable",
            "idle_expires_at": None,
            "next_retry_at": None,
        },
        VM_JOB: VM_STATE,
        RUNNING_JOB: None,
    }
    list_store.fetch.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_held_job_is_not_listed_as_one_that_starts_by_itself(wire, list_store):
    """Its last volume can still be busy, but only a Resume goes on with it."""
    waits = {"workspace_restore": {"last_error": RESTORE_WAITS_FOR_LAST_VOLUME}}
    hold = {"_operator_pause_hold": {"source": "public_pause", "hold_id": "h"}}

    async def listed(context):
        list_store.fetch.return_value = [
            sql_row(ASLEEP_JOB, status="paused", context=context)
        ]
        response = await get(wire, {"as_of": WATERMARK})
        assert response.status_code == 200, response.text
        return response.json()

    waiting, held = await listed(waits), await listed({**waits, **hold})

    assert waiting["jobs"][0].pop("workspace_lifecycle") == {
        "state": "waking",
        "since": None,
        "reason_code": "last_volume_busy",
        "idle_expires_at": None,
        "next_retry_at": None,
    }
    assert held["jobs"][0].pop("workspace_lifecycle") is None
    assert waiting["jobs"][0].pop("held_by") is None
    assert held["jobs"][0].pop("held_by") == "public_pause"
    assert held == waiting


@pytest.mark.asyncio
async def test_a_job_below_a_stopped_one_is_not_listed_as_one_that_goes_on(
    wire, list_store
):
    """Its last Pod can still be stopping, but it goes on with the job above it."""
    waits = released_context(
        workspace_restore={"last_error": RESTORE_WAITS_FOR_LAST_POD, "held": False}
    )

    async def listed(above):
        selected = sql_row(ASLEEP_JOB, status="paused", context=waits)
        list_store.fetch.return_value = [{**selected, "_stopped_ancestor_id": above}]
        (listed,) = (await get(wire, {"as_of": WATERMARK})).json()["jobs"]
        assert listed["held_by"] is None
        return (
            listed["held_by_job_id"],
            listed["workspace_lifecycle"]["state"],
            listed["workspace_lifecycle"]["reason_code"],
        )

    assert await listed(None) == (None, "suspended", "last_pod_stopping")
    assert await listed(UUID(HELD_JOB)) == (HELD_JOB, "suspended", None)


@pytest.mark.asyncio
async def test_the_list_leaks_no_record_and_nothing_the_view_read(wire, list_store):
    response = await get(wire)

    assert response.status_code == 200, response.text
    text = response.text
    for private in (
        POD_UID,
        HOST_KEY,
        RELEASE_ID,
        NOTICE_ID,
        "snapshot store unavailable",
        "idle_release",
        # The record's key; the public workspace_restored_from and
        # workspace_restored_at begin with the same letters.
        '"workspace_restore"',
        "workspace_container",
        "_runtime_incarnation",
        "_snapshot_restore_required",
        "_workspace_context",
        "_workspace_config_override",
        "_stopped_ancestor_id",
    ):
        assert private not in text, private
    for job in response.json()["jobs"]:
        assert "context" not in job
