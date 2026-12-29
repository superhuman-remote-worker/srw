"""A job that finished without the review its configuration asks for says so.

The mark is written where every job's transition to ``completed`` passes
(``apply_terminal_job_side_effects``), by one statement that itself checks that
no critic ran, and the job read answers it as ``review_skipped``.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio

from orchestrator.database.postgres import PostgresDB
from orchestrator.services.completion import apply_terminal_job_side_effects
from orchestrator.services.job_create_ingress import PUBLIC_JOB_CONTEXT_RESERVED_KEYS
from orchestrator.services.job_projection import review_skipped
from shared.orch_surface.formatters import format_job_detail

SCHEMA_FILE = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/schema_current.sql"
)
REVIEWED = {"agent": {"verification": {"enabled": True, "max_rounds": 5}}}
NOT_REVIEWED = {"agent": {"verification": {"enabled": False}}}
MARK = {"at": "2026-12-23T10:00:00+00:00"}
ROUND = {"round": 1, "critic_job_id": "c", "verdict": "approved"}


def _row(**over):
    return {
        "id": str(uuid4()),
        "status": "pending_review",
        "parent_job_id": None,
        "config_name": "designer",
        "context": {},
        "resolved_config": REVIEWED,
        **over,
    }


async def _finish(job, status="completed", *, marked=True):
    db = SimpleNamespace(
        mark_verification_skipped=AsyncMock(return_value=marked),
        create_job_change_record=AsyncMock(return_value=True),
        get_project=AsyncMock(return_value=None),
    )
    await apply_terminal_job_side_effects(job, status, gitea=None, db=db)
    return db.mark_verification_skipped


class TestWhichJobsAreMarked:
    @pytest.mark.asyncio
    async def test_a_completed_job_with_a_configured_review_is_checked(self, caplog):
        job = _row()
        with caplog.at_level(logging.WARNING):
            mark = await _finish(job)

        mark.assert_awaited_once_with(job["id"])
        warnings = [r.getMessage() for r in caplog.records if job["id"] in r.message]
        assert len(warnings) == 1 and "review" in warnings[0]

    @pytest.mark.asyncio
    async def test_a_job_the_statement_refuses_is_not_reported(self, caplog):
        job = _row()
        with caplog.at_level(logging.WARNING):
            await _finish(job, marked=False)

        assert not [r for r in caplog.records if job["id"] in r.message]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "job,status",
        [
            (_row(resolved_config=NOT_REVIEWED), "completed"),
            (_row(parent_job_id=str(uuid4())), "completed"),
            (_row(), "failed"),
            (_row(), "cancelled"),
        ],
        ids=["review off", "subjob", "failed", "cancelled"],
    )
    async def test_the_others_are_left_alone(self, job, status):
        (await _finish(job, status)).assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_failed_write_does_not_stop_the_completion(self, caplog):
        job = _row()
        db = SimpleNamespace(
            mark_verification_skipped=AsyncMock(side_effect=OSError("db away")),
            create_job_change_record=AsyncMock(return_value=True),
            get_project=AsyncMock(return_value=None),
        )
        outcome = await apply_terminal_job_side_effects(
            job, "completed", gitea=None, db=db
        )
        assert outcome["record_written"] is True


class TestWhatTheReadAnswers:
    @pytest.mark.parametrize(
        "status,context,expected",
        [
            ("completed", {"verification_skipped": MARK}, True),
            ("completed", json.dumps({"verification_skipped": MARK}), True),
            ("completed", {}, False),
            ("completed", None, False),
            # Written just before the status; a job sent back to work is not
            # finished either.
            ("processing", {"verification_skipped": MARK}, False),
            # It was reviewed after all, on a later round of work.
            (
                "completed",
                {"verification_skipped": MARK, "verification_rounds": [ROUND]},
                False,
            ),
        ],
    )
    def test_review_skipped(self, status, context, expected):
        assert review_skipped({"status": status, "context": context}) is expected

    def test_a_caller_cannot_set_the_mark(self):
        assert "verification_skipped" in PUBLIC_JOB_CONTEXT_RESERVED_KEYS

    def test_the_mcp_job_detail_says_it(self):
        assert "Review: skipped" in format_job_detail(
            {"id": "j", "status": "completed", "review_skipped": True}
        )
        assert "Review:" not in format_job_detail(
            {"id": "j", "status": "completed", "review_skipped": False}
        )


# -- the statement, on real PostgreSQL -------------------------------------- #


@pytest.fixture(scope="module")
def pg_dsn():
    from testcontainers.postgres import PostgresContainer

    with PostgresContainer("postgres:16") as pg:
        yield pg.get_connection_url().replace("postgresql+psycopg2", "postgresql")


@pytest_asyncio.fixture(scope="module")
async def schema(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(SCHEMA_FILE.read_text())
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def db(pg_dsn, schema):
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=3)
    await store.connect()
    try:
        yield store
    finally:
        await store.close()


async def _insert(db, *, status="completed", parent=None, context=None):
    return await db.fetchval(
        "INSERT INTO jobs (description, status, parent_job_id, context, config_name) "
        "VALUES ('review mark', $1, $2, $3::jsonb, 'designer') RETURNING id",
        status,
        parent,
        json.dumps(context or {}),
    )


async def _context(db, job_id):
    return json.loads(
        await db.fetchval("SELECT context::text FROM jobs WHERE id = $1", job_id)
    )


class TestTheStatement:
    @pytest.mark.asyncio
    async def test_marks_once_and_keeps_the_other_keys(self, db):
        job_id = await _insert(db, context={"kept": 1, "verification_rounds": None})

        assert await db.mark_verification_skipped(str(job_id)) is True
        first = await _context(db, job_id)
        assert first["kept"] == 1 and first["verification_skipped"]["at"]

        assert await db.mark_verification_skipped(str(job_id)) is False
        assert await _context(db, job_id) == first

    @pytest.mark.asyncio
    async def test_a_recorded_round_is_a_review(self, db):
        job_id = await _insert(db, context={"verification_rounds": [ROUND]})

        assert await db.mark_verification_skipped(str(job_id)) is False
        assert "verification_skipped" not in await _context(db, job_id)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "status,context,marked",
        [
            ("completed", {"verification_target": "t"}, False),
            ("failed", {"verification_target": "t"}, False),
            ("processing", {"verification_target": "t"}, False),
            # Approved by hand while its critic was still waiting for an agent.
            ("created", {"verification_target": "t"}, True),
            # A scholar or a delegated child is no reviewer.
            ("completed", {"scholar_target": "t"}, True),
        ],
    )
    async def test_only_a_critic_that_started_counts(self, db, status, context, marked):
        job_id = await _insert(db)
        await _insert(db, status=status, parent=job_id, context=context)

        assert await db.mark_verification_skipped(str(job_id)) is marked

    @pytest.mark.asyncio
    async def test_unknown_or_unusable_ids_are_no_error(self, db):
        assert await db.mark_verification_skipped(str(uuid4())) is False
        assert await db.mark_verification_skipped("not-an-id") is False
