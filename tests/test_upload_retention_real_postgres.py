"""Which stored work keeps an upload, on the real application schema."""

from __future__ import annotations

import json
import os
import re
import secrets
import time
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio

pytest.importorskip("testcontainers.postgres")

from orchestrator import uploads  # noqa: E402
from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.services.upload_retention import delete_unused_uploads  # noqa: E402

APP_MIGRATIONS = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "migrations"
    / "app"
)


@pytest.fixture(scope="module")
def pg_dsn():
    from testcontainers.postgres import PostgresContainer

    container = PostgresContainer("postgres:15")
    try:
        container.start()
    except Exception as exc:  # pragma: no cover - environment without a runtime
        pytest.skip(f"no container runtime for testcontainers: {exc}")
    try:
        yield re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )
    finally:
        container.stop()


@pytest_asyncio.fixture
async def pool(pg_dsn):
    async with asyncpg.create_pool(pg_dsn, min_size=1, max_size=2) as pool:
        await run_migrations(pool, APP_MIGRATIONS)
        yield pool


@pytest.mark.asyncio
async def test_every_kind_of_stored_work_keeps_its_upload(pool, tmp_path, monkeypatch):
    monkeypatch.setattr(uploads, "UPLOADS_DIR", tmp_path)

    def upload(kind="documents") -> str:
        path = tmp_path / f"{kind}_1700000000000_{secrets.token_hex(8)}"
        path.mkdir()
        (path / "metadata.json").write_text("{}")
        for entry in (path / "metadata.json", path):
            os.utime(entry, (time.time() - 30 * 86400,) * 2)
        return path.name

    async def job(context: dict, status: str = "created"):
        return await pool.fetchval(
            "INSERT INTO jobs (description, context, status) "
            "VALUES ('d', $1::jsonb, $2) RETURNING id",
            json.dumps(context),
            status,
        )

    kept = {
        "documents": upload(),
        "config of a finished job": upload("config"),
        "instructions of a failed job": upload("instructions"),
        "text of a brief": upload(),
        "session": upload(),
        "automation": upload(),
        "bench": upload(),
        "manifest": upload(),
        "admitted manifest": upload(),
    }
    await job({"upload_id": kept["documents"]})
    await job({"config_upload_id": kept["config of a finished job"]}, "completed")
    await job(
        {"instructions_upload_id": kept["instructions of a failed job"]}, "failed"
    )
    await job({"instructions": f"Read /api/uploads/{kept['text of a brief']}/files."})
    await pool.execute(
        "INSERT INTO threads (metadata) VALUES ($1::jsonb)",
        json.dumps({"note": kept["session"]}),
    )
    user = await pool.fetchval(
        "INSERT INTO users (display_name, email) "
        "VALUES ('u', 'u@example.test') RETURNING id"
    )
    await pool.execute(
        "INSERT INTO automations (owner_id, name, trigger_type, cron_expr, expert, "
        "prompt) VALUES ($1, 'a', 'cron', '0 0 * * *', 'e', $2)",
        user,
        f"use {kept['automation']}",
    )
    await pool.execute(
        "INSERT INTO bench_runs (name, created_by, spec) VALUES ('b', $1, $2::jsonb)",
        user,
        json.dumps({"tasks": [{"description": kept["bench"]}]}),
    )
    await pool.execute(
        "INSERT INTO srw_resources (kind, scope_kind, scope_name, name, document, "
        "resolved, revision) VALUES ('Job', 'Account', 'u', 'm', $1::jsonb, '{}', 'r')",
        json.dumps({"spec": {"task": {"data": kept["manifest"]}}}),
    )
    await pool.execute(
        "INSERT INTO srw_execution_specs (work_kind, work_id, document, resolved, "
        "revision, harness_adapter) "
        "VALUES ('Session', gen_random_uuid(), $1::jsonb, '{}', 'r', 'srw')",
        json.dumps({"spec": {"task": {"data": kept["admitted manifest"]}}}),
    )
    deleted_job = await job({"upload_id": (of_deleted_job := upload())})
    await pool.execute("DELETE FROM jobs WHERE id = $1", deleted_job)
    never_used = upload()

    sweep = await delete_unused_uploads(pool, retention_days=7)

    left = {path.name for path in tmp_path.iterdir()}
    assert {what for what, name in kept.items() if name not in left} == set()
    assert not {of_deleted_job, never_used} & left
    assert (sweep.deleted, sweep.in_use) == (2, len(kept))
