"""A capture's outcome lands only on its own record, on real PostgreSQL.

``finish_snapshot_capture`` (jobs) and ``finish_thread_snapshot_capture``
(Sessions) write a capture's outcome where the snapshot record still reads
``capturing`` under the capture's token; the begin is the ordinary merge.
"""

from __future__ import annotations

import json
from uuid import uuid4

import pytest
import pytest_asyncio

from tests import test_non_pinned_workspace_lifecycle_real_postgres as lifecycle

pg_dsn = lifecycle.pg_dsn
_schema_applied = lifecycle._schema_applied
db = lifecycle.db

TOKEN = "1" * 32
OTHER_TOKEN = "2" * 32

# An earlier capture's record, with the errors of a try after it.
EARLIER = {
    "status": "available",
    "source_type": "pod",
    "created_at": "2026-12-01T10:00:00+00:00",
    "size_compressed_bytes": 4096,
    "phase_number": None,
    "checksum_sha256": "a" * 64,
    "error": "SSH tar/zstd failed (rc=2)",
    "last_capture_error": "Snapshot exceeds size limit",
    "last_capture_failed_at": "2026-12-01T11:00:00+00:00",
}
ERROR_KEYS = ("error", "last_capture_error", "last_capture_failed_at")


def _begin(token):
    return {
        "status": "capturing",
        "capture_token": token,
        "capture_started_at": "2026-12-09T08:00:00+00:00",
    }


class Owner:
    """A job's ``context`` or a Session's ``metadata``, and its writers."""

    def __init__(self, db, kind):
        self.db = db
        self.kind = kind
        self.id = uuid4()
        self.table, self.column, self.touched = (
            ("jobs", "context", "updated_at")
            if kind == "job"
            else ("threads", "metadata", "last_activity")
        )

    async def create(self, state):
        if self.kind == "job":
            await self.db.execute(
                "INSERT INTO jobs (id, description, status, context) "
                "VALUES ($1, 'capture token', 'completed', $2::jsonb)",
                self.id,
                json.dumps(state),
            )
        else:
            await self.db.execute(
                "INSERT INTO threads (id, metadata) VALUES ($1, $2::jsonb)",
                self.id,
                json.dumps(state),
            )

    async def merge(self, updates):
        merge = (
            self.db.merge_snapshot_context
            if self.kind == "job"
            else self.db.merge_thread_snapshot_context
        )
        assert await merge(str(self.id), updates)

    async def finish(self, token, updates, drop_keys=()):
        finish = (
            self.db.finish_snapshot_capture
            if self.kind == "job"
            else self.db.finish_thread_snapshot_capture
        )
        return await finish(
            str(self.id), capture_token=token, updates=updates, drop_keys=drop_keys
        )

    async def state(self):
        value = await self.db.fetchval(
            f"SELECT {self.column} FROM {self.table} WHERE id=$1", self.id
        )
        return json.loads(value) if isinstance(value, str) else value

    async def snapshot(self):
        return (await self.state()).get("snapshot")

    async def touched_at(self):
        return await self.db.fetchval(
            f"SELECT {self.touched} FROM {self.table} WHERE id=$1", self.id
        )

    async def age_touched_at(self):
        await self.db.execute(
            f"UPDATE {self.table} SET {self.touched} = "
            f"{self.touched} - interval '1 hour' WHERE id=$1",
            self.id,
        )


@pytest_asyncio.fixture(params=["job", "thread"])
async def owner(request, db):
    owner = Owner(db, request.param)
    await owner.create({"snapshot": EARLIER, "ordinary": "kept"})
    return owner


@pytest.mark.asyncio
async def test_a_capture_writes_its_outcome_over_its_own_capturing_record(owner):
    await owner.merge(_begin(TOKEN))
    await owner.age_touched_at()
    before = await owner.touched_at()

    assert (
        await owner.finish(
            TOKEN,
            {"status": "available", "checksum_sha256": "b" * 64},
            drop_keys=ERROR_KEYS,
        )
        is True
    )

    # The token, the start and the errors of the earlier try are gone; the
    # other fields of the record and the rest of the owner's state stay.
    assert await owner.snapshot() == {
        "status": "available",
        "source_type": "pod",
        "created_at": "2026-12-01T10:00:00+00:00",
        "size_compressed_bytes": 4096,
        "phase_number": None,
        "checksum_sha256": "b" * 64,
    }
    assert (await owner.state())["ordinary"] == "kept"
    assert await owner.touched_at() > before
    # Written once: the record is no longer this capture's.
    assert await owner.finish(TOKEN, {"status": "capture_failed"}) is False
    assert (await owner.snapshot())["status"] == "available"


@pytest.mark.asyncio
async def test_a_failure_keeps_the_errors_it_is_not_told_to_drop(owner):
    await owner.merge(_begin(TOKEN))

    assert (
        await owner.finish(
            TOKEN,
            {
                "status": "available",
                "last_capture_error": "stopped",
                "last_capture_failed_at": "2026-12-09T08:05:00+00:00",
            },
        )
        is True
    )

    assert await owner.snapshot() == {
        **EARLIER,
        "last_capture_error": "stopped",
        "last_capture_failed_at": "2026-12-09T08:05:00+00:00",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "taken_over",
    [_begin(OTHER_TOKEN), {"status": "deleted"}, {"status": "gc_deleted"}],
    ids=["second_begin", "deleted", "gc_deleted"],
)
async def test_a_capture_whose_record_was_taken_over_writes_nothing(owner, taken_over):
    await owner.merge(_begin(TOKEN))
    await owner.merge(taken_over)
    before = await owner.state()
    touched = await owner.touched_at()

    assert (
        await owner.finish(
            TOKEN,
            {"status": "available", "last_capture_error": "stopped"},
            drop_keys=ERROR_KEYS,
        )
        is False
    )

    assert await owner.state() == before
    assert await owner.touched_at() == touched


@pytest.mark.asyncio
async def test_only_the_capture_whose_token_the_record_names_writes(owner):
    await owner.merge(_begin(TOKEN))
    await owner.merge(_begin(OTHER_TOKEN))

    assert await owner.finish(TOKEN, {"status": "capture_failed"}) is False
    assert await owner.finish(OTHER_TOKEN, {"status": "capture_failed"}) is True
    snapshot = await owner.snapshot()
    assert snapshot["status"] == "capture_failed"
    assert "capture_token" not in snapshot and "capture_started_at" not in snapshot


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "state",
    [
        # A record a version without the token wrote.
        {"snapshot": {"status": "capturing"}},
        {"snapshot": "capturing"},
        {"snapshot": None},
        {},
    ],
    ids=["token_less_capturing", "not_an_object", "null", "absent"],
)
async def test_a_record_that_is_not_this_captures_object_is_not_written(db, state):
    for kind in ("job", "thread"):
        owner = Owner(db, kind)
        await owner.create(state)

        assert await owner.finish(TOKEN, {"status": "capture_failed"}) is False

        assert await owner.state() == state


@pytest.mark.asyncio
async def test_an_owner_id_that_is_not_a_uuid_is_refused(db):
    for finish in (db.finish_snapshot_capture, db.finish_thread_snapshot_capture):
        assert (
            await finish("not-a-uuid", capture_token=TOKEN, updates={"status": "x"})
            is False
        )
