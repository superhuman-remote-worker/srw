"""``GET /api/jobs?search=``: every word, in any order, as ordinary text."""

from __future__ import annotations

import pytest

pytest.importorskip("testcontainers.postgres")

from tests.test_job_rename_real_postgres import (  # noqa: E402,F401
    _schema_applied,
    db,
    pg_dsn,
)


async def _job(db, description, title=None) -> str:  # noqa: F811
    async with db.acquire() as conn:
        return str(
            await conn.fetchval(
                "INSERT INTO jobs (description, title) VALUES ($1, $2) RETURNING id",
                description,
                title,
            )
        )


@pytest.mark.asyncio
async def test_every_word_must_occur_and_none_is_a_pattern(db):  # noqa: F811
    async with db.acquire() as conn:
        await conn.execute("TRUNCATE jobs CASCADE")
    export = await _job(db, "Write the export of every invoice")
    named = await _job(db, "Something else", "Invoice EXPORT")
    split = await _job(db, "All about the invoice", "The export job")
    only = await _job(db, "An invoice, nothing more")
    percent = await _job(db, "Reach 100% of my_file")

    async def found(search):
        page = await db.query_jobs(search=search, limit=25)
        return {str(row["id"]) for row in page.jobs}

    assert await found("invoice export") == {export, named, split}
    assert await found('"invoice export"') == {named}
    assert await found("invoice") == {export, named, split, only}
    assert await found("invoice refund") == set()
    assert await found("100%") == {percent}
    assert await found("my_file") == {percent}
    assert await found("1%0") == set()
    assert await found("myxfile") == set()
    assert await found(only[:8].upper()) == {only}
    assert await found(only[4:12]) == set()
    assert len(await found(None)) == len(await found("  ")) == 5
