"""Access lease store against a real PostgreSQL."""

import re
from datetime import timedelta
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest

from orchestrator.services.ide_access_lease import IdeAccessLease
from orchestrator.services.workspace_access_leases import (
    ACCESS_LEASE_TTL_SECONDS,
    AccessState,
    acquire_access_lease,
    close_access_lease,
    prune_access_leases,
    read_access_state_on_conn,
    renew_access_lease,
)
from tests.test_vm_creation_retry_real_postgres import (
    db as _db_fixture,
    postgres_db_fixture,  # noqa: F401
    pg_dsn,  # noqa: F401
    _schema_applied,  # noqa: F401
)

db = _db_fixture


async def new_job(db) -> str:
    job_id = uuid4()
    await db.execute(
        "INSERT INTO jobs(id,description,status) VALUES($1,'lease fixture','waiting_for_reply')",
        job_id,
    )
    return str(job_id)


async def acquire(db, job_id, holder="alice", kind="ide"):
    return await acquire_access_lease(
        db,
        owner_kind="job",
        owner_id=job_id,
        access_kind=kind,
        holder=holder,
        runtime_incarnation=str(uuid4()),
    )


async def state(db, job_id) -> AccessState:
    async with db.acquire() as conn:
        return await read_access_state_on_conn(conn, owner_kind="job", owner_id=job_id)


async def row(db, lease_id):
    return await db.fetchrow(
        "SELECT * FROM workspace_access_leases WHERE id=$1", UUID(lease_id)
    )


@pytest.mark.asyncio
async def test_acquire_makes_the_owner_live(db):
    job = await new_job(db)
    await acquire(db, job)
    now = await db.fetchval("SELECT clock_timestamp()")
    s = await state(db, job)
    assert s.live is True
    expected = now + timedelta(seconds=ACCESS_LEASE_TTL_SECONDS)
    assert abs((s.last_access_at - expected).total_seconds()) < 5


@pytest.mark.asyncio
async def test_acquire_is_idempotent_per_holder(db):
    job = await new_job(db)
    first = await acquire(db, job)
    second = await acquire(db, job)
    assert first == second
    count = await db.fetchval(
        "SELECT count(*) FROM workspace_access_leases WHERE owner_id=$1", UUID(job)
    )
    assert count == 1


@pytest.mark.asyncio
async def test_reacquire_reopens_a_closed_lease(db):
    job = await new_job(db)
    lease = await acquire(db, job)
    await close_access_lease(db, lease)
    assert (await state(db, job)).live is False
    assert await acquire(db, job) == lease
    assert (await state(db, job)).live is True
    assert (await row(db, lease))["closed_at"] is None


@pytest.mark.asyncio
async def test_renew_extends_and_refuses_a_closed_lease(db):
    job = await new_job(db)
    lease = await acquire(db, job)
    await db.execute(
        "UPDATE workspace_access_leases SET expires_at = expires_at - interval '60 seconds' "
        "WHERE id=$1",
        UUID(lease),
    )
    before = (await row(db, lease))["expires_at"]
    assert await renew_access_lease(db, lease) is True
    assert (await row(db, lease))["expires_at"] > before
    await close_access_lease(db, lease)
    assert await renew_access_lease(db, lease) is False


@pytest.mark.asyncio
async def test_renew_refuses_an_expired_lease(db):
    job = await new_job(db)
    lease = await acquire(db, job)
    await db.execute(
        "UPDATE workspace_access_leases SET expires_at = clock_timestamp() - interval '1 minute' "
        "WHERE id=$1",
        UUID(lease),
    )
    assert await renew_access_lease(db, lease) is False


@pytest.mark.asyncio
async def test_close_ends_liveness_and_records_the_time(db):
    job = await new_job(db)
    lease = await acquire(db, job)
    await close_access_lease(db, lease)
    s = await state(db, job)
    first = (await row(db, lease))["closed_at"]
    assert s.live is False
    assert s.last_access_at == first
    await close_access_lease(db, lease)
    assert (await row(db, lease))["closed_at"] == first


@pytest.mark.asyncio
async def test_an_expired_lease_is_not_live(db):
    job = await new_job(db)
    lease = await acquire(db, job)
    await db.execute(
        "UPDATE workspace_access_leases SET expires_at = clock_timestamp() - interval '1 minute' "
        "WHERE id=$1",
        UUID(lease),
    )
    s = await state(db, job)
    assert s.live is False
    assert s.last_access_at == (await row(db, lease))["expires_at"]


@pytest.mark.asyncio
async def test_no_lease_means_no_access(db):
    job = await new_job(db)
    assert await state(db, job) == AccessState(live=False, last_access_at=None)


@pytest.mark.asyncio
async def test_acquire_waits_for_the_owner_row_lock(db):
    job = await new_job(db)
    async with db.acquire() as holder, holder.transaction():
        await holder.fetchval("SELECT id FROM jobs WHERE id=$1 FOR UPDATE", UUID(job))

        class LimitedPool:
            def acquire(self):
                return _Limited(db)

        with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
            await acquire_access_lease(
                LimitedPool(),
                owner_kind="job",
                owner_id=job,
                access_kind="ide",
                holder="alice",
                runtime_incarnation=None,
            )


class _Limited:
    """A pool.acquire() context whose connection has a 200 ms lock timeout."""

    def __init__(self, db):
        self._cm = db.acquire()

    async def __aenter__(self):
        conn = await self._cm.__aenter__()
        await conn.execute("SET lock_timeout = '200ms'")
        return conn

    async def __aexit__(self, *exc):
        return await self._cm.__aexit__(*exc)


@pytest.mark.asyncio
async def test_acquire_for_a_missing_owner_raises(db):
    with pytest.raises(LookupError):
        await acquire(db, str(uuid4()))


@pytest.mark.asyncio
@pytest.mark.parametrize("owner_kind,access_kind", [("vm", "ide"), ("job", "telnet")])
async def test_acquire_refuses_unknown_kinds_before_any_query(owner_kind, access_kind):
    class NoPool:
        def acquire(self):
            raise AssertionError("no query expected")

    with pytest.raises(ValueError):
        await acquire_access_lease(
            NoPool(),
            owner_kind=owner_kind,
            owner_id=str(uuid4()),
            access_kind=access_kind,
            holder="alice",
            runtime_incarnation=None,
        )


@pytest.mark.asyncio
async def test_prune_removes_old_rows_only(db):
    job = await new_job(db)
    closed = await acquire(db, job, "closed")
    expired = await acquire(db, job, "expired")
    live = await acquire(db, job, "live")
    await db.execute(
        "UPDATE workspace_access_leases SET closed_at = clock_timestamp() - interval '25 hours' "
        "WHERE id=$1",
        UUID(closed),
    )
    await db.execute(
        "UPDATE workspace_access_leases SET expires_at = clock_timestamp() - interval '25 hours' "
        "WHERE id=$1",
        UUID(expired),
    )
    assert await prune_access_leases(db) == 2
    left = {
        str(r["id"])
        for r in await db.fetch(
            "SELECT id FROM workspace_access_leases WHERE owner_id=$1", UUID(job)
        )
    }
    assert left == {live}


@pytest.mark.asyncio
async def test_a_dropped_socket_lets_the_lease_expire(db):
    """An IDE socket that drops without a close: no beat, no close, and the
    lease runs out by itself within its 120 s."""
    job = await new_job(db)
    await IdeAccessLease(db, owner_id=job, runtime_incarnation=str(uuid4())).open()
    assert (await state(db, job)).live is True

    await db.execute(
        "UPDATE workspace_access_leases SET expires_at = expires_at - interval '121 seconds' "
        "WHERE owner_kind='job' AND owner_id=$1",
        UUID(job),
    )

    assert (await state(db, job)).live is False


_ORCHESTRATOR = Path(__file__).resolve().parents[1] / "src" / "orchestrator"
_LEASE_STORE = _ORCHESTRATOR / "services" / "workspace_access_leases.py"
# The table's name, not a module path (``services.workspace_access_leases``)
# and not another table whose name ends the same.
_NAMES_THE_TABLE = re.compile(r"(?<![\w.])workspace_access_leases\b")
_IMPORT_LINE = re.compile(r"^\s*(?:from|import)\s")


def test_one_definition_of_a_live_lease():
    """Outside the lease store, no statement on ``workspace_access_leases``
    spells the live condition itself: each takes it from
    ``live_access_lease_sql``. Checked per statement (eight lines around each
    line that names the table), not per file, because other lease tables
    (``vm_idle_access_leases``) spell the same words."""
    named: list[str] = []
    spelled: list[str] = []
    for path in sorted(_ORCHESTRATOR.rglob("*.py")):
        if path == _LEASE_STORE:
            continue
        lines = path.read_text(encoding="utf-8").splitlines()
        for index, line in enumerate(lines):
            if not _NAMES_THE_TABLE.search(line) or _IMPORT_LINE.match(line):
                continue
            where = f"{path.relative_to(_ORCHESTRATOR)}:{index + 1}"
            named.append(where)
            around = lines[max(0, index - 8) : index + 9]
            if any("closed_at IS NULL" in other for other in around):
                spelled.append(where)
    assert named, "no statement on workspace_access_leases found"
    assert spelled == []
