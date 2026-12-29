"""Authorized detail/project reads preserve enrichment, SQL, and error ordering."""

import asyncio
import json
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

from fastapi import HTTPException, Query
import pytest

from orchestrator.services.job_reads import (
    JobReadDependencies,
    read_job,
    read_project_jobs,
)


STATUSES = ("created", "processing", "completed", "cancelled", "blocked_undelivered")
PROJECT = "10000000-0000-4000-8000-000000000001"
JOB = "20000000-0000-4000-8000-000000000002"
OTHER_JOB = "30000000-0000-4000-8000-000000000003"
PROJECT_SQL = (
    "SELECT js.*, jcr.delivery_status, jcr.delivery_ref, "
    "jcr.delivery_sha, jcr.record_type AS change_record_type, "
    "j.diff_status, j.cloud_diff_baseline_commit, j.title, "
    "j.context->'cloud_checkout' AS cloud_checkout, "
    "CASE j.config_override->>'phases' WHEN 'true' THEN true "
    "WHEN 'false' THEN false END AS phases "
    "FROM job_summary js "
    "JOIN jobs j ON j.id = js.id "
    "LEFT JOIN job_change_records jcr ON jcr.job_id = js.id "
    "WHERE js.project_id = $1"
)


@pytest.fixture
def reads():
    events = []
    rows = [
        {
            "id": UUID(JOB),
            "config_override": {"safe": 1},
            "extension": {"nullable": None},
        },
        {"id": UUID(OTHER_JOB), "config_override": None, "extension": 4},
    ]
    conn = SimpleNamespace(fetch=AsyncMock(return_value=rows))

    @asynccontextmanager
    async def acquire():
        events.append("acquire")
        try:
            yield conn
        finally:
            events.append("release")

    async def get_project(_project_id):
        events.append("project")
        return {"id": PROJECT, "main_cloud_folder_handle": "opaque"}

    async def get_audit_counts(job_ids):
        events.append("audit_batch")
        return {JOB: 3}

    def redact(job):
        events.append("redact")
        assert "audit_count" in job
        assert "project_has_cloud_folder" not in job
        return dict(job)

    def cloud(job):
        events.append("cloud")
        value = dict(job)
        value["cloud_review_mode"] = (
            "diff" if value.pop("project_has_cloud_folder", False) else "open_folder"
        )
        return value

    store = SimpleNamespace(
        acquire=Mock(side_effect=acquire),
        get_project=AsyncMock(side_effect=get_project),
    )
    audit = SimpleNamespace(
        is_available=True,
        get_audit_count=AsyncMock(return_value=7),
        get_audit_counts=AsyncMock(side_effect=get_audit_counts),
    )
    deps = JobReadDependencies(
        store=store,
        audit_reader=audit,
        redact_job=Mock(side_effect=redact),
        with_cloud_review_mode=Mock(side_effect=cloud),
        status_filter_values=STATUSES,
    )
    return SimpleNamespace(
        deps=deps, store=store, audit=audit, conn=conn, rows=rows, events=events
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("available,count", [(False, None), (True, 0), (True, 7)])
async def test_detail_reads_exact_authorized_row_and_preserves_optional_audit(
    reads, available, count
):
    reads.audit.is_available = available
    reads.audit.get_audit_count.return_value = count
    row = {"id": JOB, "extension": {"unmodeled": True}}

    result = await read_job(job_id=JOB, authorized_job=row, dependencies=reads.deps)

    assert result == {
        **row,
        "audit_count": count,
        "cloud_review_mode": "open_folder",
        # A row that states no ``phases`` (a job from before the setting).
        "phases": None,
        "review_skipped": False,
        # Nor does it name an Expert or a model.
        "expert_display_name": None,
        "model": None,
        "model_source": None,
        "admission_model_notices": [],
        # Nor a network (a job from before jobs had their own).
        "network_tier": None,
        "network_tier_source": None,
        # Nor a memory: it is nobody in particular.
        "memory": None,
        # Nobody cancelled it.
        "cancelled_by": None,
    }
    # Existing access-row mutation remains observable to in-process callers.
    assert row["audit_count"] == count
    assert reads.deps.redact_job.call_args.args[0] is row
    assert reads.events == ["redact", "cloud"]
    reads.store.acquire.assert_not_called()
    reads.store.get_project.assert_not_awaited()
    reads.audit.get_audit_counts.assert_not_awaited()
    if available:
        reads.audit.get_audit_count.assert_awaited_once_with(JOB)
    else:
        reads.audit.get_audit_count.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row_config", "expected"),
    [
        ({"config_override": {"phases": False}}, False),
        ({"config_override": {"phases": True}}, True),
        (
            {
                "resolved_config": {"agent": {"phases": True}},
                "config_override": {"phases": False},
            },
            True,
        ),
    ],
)
async def test_detail_reports_the_phases_setting_from_the_unredacted_row(
    reads, row_config, expected
):
    """The frozen configuration is what the job runs with, so it wins over the
    value admission wrote on ``config_override``; both are read before the
    row is redacted."""

    def redact(job):
        return {
            key: value
            for key, value in job.items()
            if key not in ("resolved_config", "config_override")
        }

    reads.deps.redact_job.side_effect = redact
    row = {"id": JOB, **row_config}

    result = await read_job(job_id=JOB, authorized_job=row, dependencies=reads.deps)

    assert result["phases"] is expected
    assert "resolved_config" not in result and "config_override" not in result


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "expected"),
    [
        (
            {
                "network_tier": "no-internet",
                "context": {"workspace_sources": {"tier": "project", "network": "job"}},
            },
            ("no-internet", "job"),
        ),
        (
            {
                "network_tier": "internet-only",
                # asyncpg hands a JSONB column back as text.
                "context": json.dumps(
                    {"workspace_sources": {"network": "installation"}}
                ),
            },
            ("internet-only", "installation"),
        ),
        # Admitted before jobs had a network: no column value, no record.
        (
            {"network_tier": None, "context": {"workspace_sources": {"tier": "x"}}},
            (None, None),
        ),
        ({}, (None, None)),
    ],
)
async def test_detail_reports_the_network_and_where_it_came_from(reads, row, expected):
    """The column passes through and the source is read from the server-owned
    ``workspace_sources`` record of the unredacted row, so it is there even
    when the projection drops the job's context."""

    def redact(job):
        return {key: value for key, value in job.items() if key != "context"}

    reads.deps.redact_job.side_effect = redact

    result = await read_job(
        job_id=JOB, authorized_job={"id": JOB, **row}, dependencies=reads.deps
    )

    assert (result["network_tier"], result["network_tier_source"]) == expected
    assert "context" not in result


EXPERT = "40000000-0000-4000-8000-000000000004"
TEMPLATE = "50000000-0000-4000-8000-000000000005"


def frozen(display_name="Framework Worker Base", model="frozen-model", **agent):
    return {"agent": {"display_name": display_name, "llm": {"model": model}, **agent}}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "stored", "expected", "looked_up"),
    [
        pytest.param(
            {"config_name": "worker_base", "expert_id": UUID(EXPERT)},
            {EXPERT: "General Worker"},
            "General Worker",
            [UUID(EXPERT)],
            id="the stored Expert the job selected",
        ),
        pytest.param(
            {
                "config_name": "worker_base",
                "context": {
                    "expert_selection": {"source": "inline"},
                    "expert_based_on": TEMPLATE,
                },
                "resolved_config": frozen(),
            },
            {TEMPLATE: "Empfang"},
            "Empfang",
            [UUID(TEMPLATE)],
            id="an inline copy is named by the stored Expert it started from",
        ),
        pytest.param(
            {
                "config_name": "worker_base",
                "context": json.dumps({"expert_based_on": "developer"}),
                "resolved_config": frozen("Developer"),
            },
            {},
            "Bundled developer",
            None,
            id="an inline copy of a bundled Expert, by its slug",
        ),
        pytest.param(
            {"config_name": "scholar", "resolved_config": frozen("Scholar (old)")},
            {},
            "Bundled scholar",
            None,
            id="a bundled Expert reads as it does in the list",
        ),
        pytest.param(
            {
                "config_name": "worker_base",
                "context": {"expert_selection": {"source": "inline"}},
                "resolved_config": json.dumps(frozen("Graph builder")),
            },
            {},
            "Graph builder",
            None,
            id="an inline Expert that names itself",
        ),
        pytest.param(
            {"config_name": "worker_base", "resolved_config": frozen()},
            {},
            None,
            None,
            id="the role base's own name names no Expert",
        ),
        pytest.param(
            {"config_name": "my-deployment-config"},
            {},
            None,
            None,
            id="a config the catalogue does not know",
        ),
    ],
)
async def test_detail_names_the_expert_the_job_runs_as(
    reads, monkeypatch, row, stored, expected, looked_up
):
    monkeypatch.setattr(
        "orchestrator.services.job_reads.role_base_names",
        lambda: frozenset({"Framework Worker Base"}),
    )
    reads.conn.fetch.return_value = [
        {"id": UUID(key), "display_name": value} for key, value in stored.items()
    ]
    deps = replace(
        reads.deps,
        bundled_expert_name=lambda slug: (
            f"Bundled {slug}" if slug in ("developer", "scholar") else None
        ),
    )

    result = await read_job(
        job_id=JOB, authorized_job={"id": JOB, **row}, dependencies=deps
    )

    assert result["expert_display_name"] == expected
    if looked_up is None:
        reads.store.acquire.assert_not_called()
    else:
        reads.conn.fetch.assert_awaited_once_with(
            "SELECT id, display_name FROM experts WHERE id = ANY($1::uuid[])",
            looked_up,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("row", "expected"),
    [
        pytest.param(
            {
                "config_override": {"llm": {"model": "asked-for"}},
                "resolved_config": frozen(_model_source="job"),
            },
            ("frozen-model", "job"),
            id="set on the job",
        ),
        pytest.param(
            {"resolved_config": frozen(_model_source="account_default")},
            ("frozen-model", "account_default"),
            id="the owner's default model",
        ),
        pytest.param(
            {"resolved_config": json.dumps(frozen(_model_source="system_default"))},
            ("frozen-model", "system_default"),
            id="the installation's default model",
        ),
        pytest.param(
            {
                "expert_id": UUID(EXPERT),
                "resolved_config": frozen(_model_source="expert"),
            },
            ("frozen-model", "expert"),
            id="the Expert's model",
        ),
        pytest.param(
            {
                "context": {"expert_selection": {"source": "inline"}},
                "resolved_config": frozen(_model_source="expert"),
            },
            ("frozen-model", "job"),
            id="an inline Expert's model was set for this job",
        ),
        pytest.param(
            {
                "config_override": json.dumps({"llm": {"model": "asked-for"}}),
                "resolved_config": frozen(),
            },
            ("frozen-model", "job"),
            id="before the record: the job's own override names a model",
        ),
        pytest.param(
            {"config_override": {"phases": False}, "resolved_config": frozen()},
            ("frozen-model", None),
            id="before the record: nothing is inferred",
        ),
        pytest.param(
            {"resolved_config": frozen(_model_source="made-up")},
            ("frozen-model", None),
            id="an unknown record is not passed on",
        ),
        pytest.param(
            {"config_override": {"llm": {"model": "asked-for"}}},
            ("asked-for", "job"),
            id="no frozen configuration: the override is all there is",
        ),
        pytest.param({}, (None, None), id="no frozen configuration, no override"),
    ],
)
async def test_detail_names_the_model_and_where_it_came_from(reads, row, expected):
    reads.conn.fetch.return_value = []

    def redact(job):
        return {key: value for key, value in job.items() if key != "resolved_config"}

    reads.deps.redact_job.side_effect = redact

    result = await read_job(
        job_id=JOB, authorized_job={"id": JOB, **row}, dependencies=reads.deps
    )

    assert (result["model"], result["model_source"]) == expected
    assert "resolved_config" not in result


@pytest.mark.asyncio
@pytest.mark.parametrize("failure_stage", ["audit", "redact", "cloud"])
@pytest.mark.parametrize("http_error", [False, True])
async def test_detail_error_mapping_keeps_http_errors_and_stops_later_work(
    reads, failure_stage, http_error
):
    error = (
        HTTPException(status_code=409, detail={"reason": "existing"})
        if http_error
        else ValueError("read unavailable")
    )
    target = {
        "audit": reads.audit.get_audit_count,
        "redact": reads.deps.redact_job,
        "cloud": reads.deps.with_cloud_review_mode,
    }[failure_stage]
    target.side_effect = error

    with pytest.raises(HTTPException) as caught:
        await read_job(job_id=JOB, authorized_job={"id": JOB}, dependencies=reads.deps)

    if http_error:
        assert caught.value is error
    else:
        assert caught.value.status_code == 500
        assert caught.value.detail == "read unavailable"
        assert caught.value.__cause__ is error
    if failure_stage == "audit":
        reads.deps.redact_job.assert_not_called()
    if failure_stage != "cloud":
        reads.deps.with_cloud_review_mode.assert_not_called()


@pytest.mark.asyncio
async def test_detail_task_cancellation_is_not_translated(reads):
    reads.audit.get_audit_count.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await read_job(job_id=JOB, authorized_job={}, dependencies=reads.deps)
    reads.deps.redact_job.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status, suffix, params",
    [
        (None, " ORDER BY js.created_at DESC LIMIT $2", (PROJECT, 17)),
        (Query(default=None), " ORDER BY js.created_at DESC LIMIT $2", (PROJECT, 17)),
        (
            "processing",
            " AND js.status = $2 ORDER BY js.created_at DESC LIMIT $3",
            (PROJECT, "processing", 17),
        ),
        (
            "cancelled",
            " AND js.status = $2 AND js.completion_outcome_kind IS DISTINCT FROM 'blocked_undelivered' ORDER BY js.created_at DESC LIMIT $3",
            (PROJECT, "cancelled", 17),
        ),
        (
            "blocked_undelivered",
            " AND js.completion_outcome_kind = $2 ORDER BY js.created_at DESC LIMIT $3",
            (PROJECT, "blocked_undelivered", 17),
        ),
    ],
)
async def test_project_reads_keep_distinct_unpaged_summary_sql(
    reads, status, suffix, params
):
    before = deepcopy(reads.rows)

    result = await read_project_jobs(
        project_id=PROJECT, status=status, limit=17, dependencies=reads.deps
    )

    reads.conn.fetch.assert_awaited_once_with(PROJECT_SQL + suffix, *params)
    assert reads.rows == before
    assert isinstance(result, list)
    assert [job["id"] for job in result] == [UUID(JOB), UUID(OTHER_JOB)]
    assert [job["audit_count"] for job in result] == [3, 0]
    assert [job["cloud_review_mode"] for job in result] == ["diff", "diff"]
    assert result[0]["extension"] == {"nullable": None}
    assert result[1]["extension"] == 4
    assert reads.events == [
        "acquire",
        "release",
        "project",
        "audit_batch",
        "redact",
        "cloud",
        "redact",
        "cloud",
    ]
    reads.audit.get_audit_counts.assert_awaited_once_with([JOB, OTHER_JOB])
    reads.audit.get_audit_count.assert_not_awaited()
    reads.store.get_project.assert_awaited_once_with(PROJECT)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["", "unknown", "completed OR true"])
async def test_invalid_project_status_is_refused_before_storage(reads, status):
    with pytest.raises(HTTPException) as caught:
        await read_project_jobs(
            project_id=PROJECT, status=status, limit=17, dependencies=reads.deps
        )
    assert caught.value.status_code == 422
    assert (
        caught.value.detail
        == f"Unknown job status/outcome: {status}. Valid values: {', '.join(STATUSES)}"
    )
    reads.store.acquire.assert_not_called()
    reads.store.get_project.assert_not_awaited()
    reads.audit.get_audit_counts.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("available", [False, True])
async def test_empty_project_still_resolves_cloud_then_optional_batched_audit(
    reads, available
):
    reads.conn.fetch.return_value = []
    reads.audit.is_available = available
    assert (
        await read_project_jobs(
            project_id=PROJECT, status=None, limit=100, dependencies=reads.deps
        )
        == []
    )
    reads.store.get_project.assert_awaited_once_with(PROJECT)
    if available:
        reads.audit.get_audit_counts.assert_awaited_once_with([])
        assert reads.events == ["acquire", "release", "project", "audit_batch"]
    else:
        reads.audit.get_audit_counts.assert_not_awaited()
        assert reads.events == ["acquire", "release", "project"]
    reads.deps.redact_job.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "project",
    [None, {}, {"main_cloud_folder_handle": None}, {"main_cloud_folder_handle": ""}],
)
async def test_project_without_cloud_folder_uses_open_folder_and_unavailable_audit_is_null(
    reads, project
):
    reads.store.get_project.side_effect = None
    reads.store.get_project.return_value = project
    reads.audit.is_available = False
    result = await read_project_jobs(
        project_id=PROJECT, status=None, limit=100, dependencies=reads.deps
    )
    assert [job["cloud_review_mode"] for job in result] == [
        "open_folder",
        "open_folder",
    ]
    assert [job["audit_count"] for job in result] == [None, None]
    reads.audit.get_audit_counts.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure_stage", ["fetch", "project", "audit", "redact", "cloud"]
)
@pytest.mark.parametrize("http_error", [False, True])
async def test_project_error_mapping_keeps_http_errors_and_releases_connection(
    reads, failure_stage, http_error
):
    error = (
        HTTPException(status_code=503, detail="existing unavailable")
        if http_error
        else ValueError("project read unavailable")
    )
    target = {
        "fetch": reads.conn.fetch,
        "project": reads.store.get_project,
        "audit": reads.audit.get_audit_counts,
        "redact": reads.deps.redact_job,
        "cloud": reads.deps.with_cloud_review_mode,
    }[failure_stage]
    target.side_effect = error

    with pytest.raises(HTTPException) as caught:
        await read_project_jobs(
            project_id=PROJECT, status=None, limit=100, dependencies=reads.deps
        )

    if http_error:
        assert caught.value is error
    else:
        assert caught.value.status_code == 500
        assert caught.value.detail == "project read unavailable"
        assert caught.value.__cause__ is error
    assert reads.events[:2] == ["acquire", "release"]
    if failure_stage == "fetch":
        reads.store.get_project.assert_not_awaited()
    if failure_stage in ("fetch", "project"):
        reads.audit.get_audit_counts.assert_not_awaited()
    if failure_stage in ("fetch", "project", "audit"):
        reads.deps.redact_job.assert_not_called()
    if failure_stage != "cloud":
        reads.deps.with_cloud_review_mode.assert_not_called()


@pytest.mark.asyncio
async def test_project_fetch_cancellation_releases_connection_without_error_translation(
    reads,
):
    reads.conn.fetch.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await read_project_jobs(
            project_id=PROJECT, status=None, limit=100, dependencies=reads.deps
        )
    assert reads.events == ["acquire", "release"]
    reads.store.get_project.assert_not_awaited()


@pytest.mark.asyncio
async def test_read_dependencies_do_not_share_audit_or_projection_state(reads):
    other_audit = SimpleNamespace(
        is_available=False, get_audit_count=AsyncMock(), get_audit_counts=AsyncMock()
    )
    other = replace(
        reads.deps,
        audit_reader=other_audit,
        with_cloud_review_mode=lambda job: {**job, "other": True},
    )
    first, second = await asyncio.gather(
        read_job(job_id=JOB, authorized_job={"id": JOB}, dependencies=reads.deps),
        read_job(
            job_id=OTHER_JOB, authorized_job={"id": OTHER_JOB}, dependencies=other
        ),
    )
    assert first["audit_count"] == 7 and "other" not in first
    assert second["audit_count"] is None and second["other"] is True
    other_audit.get_audit_count.assert_not_awaited()


@pytest.mark.asyncio
async def test_detail_shows_the_outcome_of_a_job_whose_expert_declares_outcomes(reads):
    row = {
        "id": JOB,
        "resolved_config": {"agent": {"completion": {"outcomes": ["wake", "no_wake"]}}},
        "freeze_data": {"outcome": "no_wake"},
    }

    result = await read_job(job_id=JOB, authorized_job=row, dependencies=reads.deps)

    assert result["outcome"] == "no_wake"


@pytest.mark.asyncio
@pytest.mark.parametrize("context", [{}, {"verification_skipped": {"at": "now"}}])
async def test_detail_says_whether_the_configured_review_was_skipped(reads, context):
    row = {"id": JOB, "status": "completed", "context": context}

    result = await read_job(job_id=JOB, authorized_job=row, dependencies=reads.deps)

    assert result["review_skipped"] is bool(context)


@pytest.mark.asyncio
async def test_detail_has_no_outcome_key_for_an_undeclared_value(reads):
    row = {"id": JOB, "resolved_config": {"agent": {}}, "freeze_data": {"outcome": "x"}}

    result = await read_job(job_id=JOB, authorized_job=row, dependencies=reads.deps)

    assert "outcome" not in result


@pytest.mark.asyncio
async def test_project_origin_filter_precedes_limit_and_combines_with_status(reads):
    await read_project_jobs(
        project_id=PROJECT,
        status="completed",
        origins=["user", "wake_check"],
        limit=17,
        dependencies=reads.deps,
    )
    query, *params = reads.conn.fetch.await_args.args
    assert (
        "AND js.status = $2 AND j.origin = ANY($3::text[]) ORDER BY js.created_at DESC LIMIT $4"
        in query
    )
    assert params == [PROJECT, "completed", ["user", "wake_check"], 17]
