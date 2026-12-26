"""Virtual file reads through real Job admission, snapshots and access reads."""

import asyncio
import json
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
import pytest_asyncio
from starlette.requests import Request

from orchestrator.routers import job_repo
from orchestrator.security import access
from orchestrator.services import canvas_files, job_repo_reads, virtual_workspace
from tests import test_manifest_native_full_schema as full_schema
from tests._mounted_router import mount_router
from tests.test_rclone_object_store import _write_listing_rclone
from tests.test_rclone_object_store import _write_exact_read_rclone

postgres_url = full_schema.postgres_url
database = full_schema.database
actor = full_schema.actor
pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def virtual_job(database, actor, monkeypatch):
    created = await database.create_job(
        "Read virtual output",
        user_id=str(actor["id"]),
        config_override={"workspace": {"backend": "virtual"}},
    )
    assert "context" not in created
    job_id = str(created["id"])
    assert (
        await database.fetchval(
            "SELECT resolved_config FROM jobs WHERE id=$1", created["id"]
        )
        is None
    )
    snapshot = await database.fetchval(
        "SELECT resolved #> '{spec,execution,expert,inline,runtime,config,resolved}' "
        "FROM srw_execution_specs WHERE work_kind='Job' AND work_id=$1",
        created["id"],
    )
    assert snapshot is not None
    job = await database.get_job(job_id)
    assert job["context"]
    assert job["resolved_config"] == snapshot
    assert job_repo_reads.uses_virtual_job_files(job)
    monkeypatch.setattr(access, "require_approved_user", AsyncMock(return_value=actor))
    slots = asyncio.Semaphore(1)
    monkeypatch.setattr(canvas_files, "_RESPONSE_BUFFER_SEMAPHORE", slots)
    deps = job_repo.JobRepoDependencies(
        store=database,
        repo_reads=job_repo_reads.JobRepoReadDependencies(
            forge=SimpleNamespace(is_initialized=False),
            resolve_job_repo=AsyncMock(
                side_effect=AssertionError("Unexpected Git read")
            ),
            get_job=database.get_job,
        ),
    )
    app = mount_router(job_repo.router)
    app.state.job_repo_dependencies_factory = lambda: deps
    return SimpleNamespace(id=job_id, deps=deps, app=app, slots=slots)


@pytest.mark.parametrize("download", [False, True])
@pytest.mark.parametrize("finish", ["sent", "cancelled", "disconnected"])
async def test_real_job_response_holds_capacity_until_send_finishes(
    virtual_job, monkeypatch, tmp_path, download, finish
):
    _write_exact_read_rclone(tmp_path).rename(tmp_path / "rclone")
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ.get('PATH', '')}")
    monkeypatch.setattr(
        virtual_workspace,
        "virtual_workspace_rclone_spec",
        lambda: {"type": "s3", "config": {}, "root": "bucket"},
    )
    response = await job_repo.get_repo_file(
        Request({"type": "http", "method": "GET", "headers": []}),
        virtual_job.id,
        path="output/payload",
        ref=None,
        download=download,
        dependencies=virtual_job.deps,
    )
    if download:
        assert response.body == b"data"
    else:
        assert json.loads(response.body)["content"] == "data"
    started, allow = asyncio.Event(), asyncio.Event()

    async def send(message):
        if message["type"] == "http.response.body":
            started.set()
            await allow.wait()
            if finish == "disconnected":
                raise OSError("client disconnected")

    sending = asyncio.create_task(response({"type": "http"}, None, send))
    await asyncio.wait_for(started.wait(), 1)
    try:
        assert virtual_job.slots.locked()
    finally:
        if finish == "cancelled":
            sending.cancel()
        else:
            allow.set()
    if finish == "sent":
        await sending
    else:
        with pytest.raises(
            asyncio.CancelledError if finish == "cancelled" else OSError
        ):
            await sending
    assert virtual_job.slots._value == 1


@pytest.mark.parametrize("case", ["names", "bytes", "entries"])
async def test_real_job_listing_skips_invalid_names_and_bounds_transport(
    virtual_job, monkeypatch, tmp_path, case
):
    _write_listing_rclone(tmp_path)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ.get('PATH', '')}")
    marker = tmp_path / "pid"
    payload = json.dumps(
        [
            {"Path": "bad\nname", "Size": 1, "IsDir": False},
            {"Path": "markers/.keep", "Size": 0, "IsDir": False},
            {"Path": "good.md", "Size": 4, "IsDir": False},
        ]
    )
    monkeypatch.setattr(
        virtual_workspace,
        "virtual_workspace_rclone_spec",
        lambda: {
            "type": "s3",
            "config": {"payload": payload, "mode": case, "marker": str(marker)},
        },
    )
    monkeypatch.setattr(job_repo_reads, "MAX_JOB_LIST_BYTES", 4096)
    monkeypatch.setattr(job_repo_reads, "MAX_JOB_LIST_ENTRIES", 3)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=virtual_job.app), base_url="http://test"
    ) as client:
        response = await client.get(f"/api/jobs/{virtual_job.id}/repo/contents")
    if case == "names":
        assert response.status_code == 200
        assert response.json() == [
            {"name": "good.md", "path": "good.md", "type": "file", "size": 4}
        ]
    else:
        assert response.status_code == 413
        assert response.json() == {"detail": "Directory listing is too large"}
    with pytest.raises(ProcessLookupError):
        os.kill(int(marker.read_text()), 0)
