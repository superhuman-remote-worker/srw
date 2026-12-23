"""Actual retained Resume/Ready authority with a modeled historical idle read.

Only that historical projection and controller/physical boundaries are modeled;
current actor, typed retained source, creation effects, quota and Ready are real
PostgreSQL workflows. No historical projection grants current access authority.
"""

import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from uuid import uuid4

import pytest
import pytest_asyncio

from orchestrator.services.vm_idle_access import VMIdleAccessStore, _identity
from orchestrator.services.vm_provisioning_phases import VMProvisioningPhaseStore
from tests.test_vm_session_retained_resume_real_postgres import (
    _base_db,  # noqa: F401
    _schema_applied,  # noqa: F401
    db as _resume_db,  # noqa: F401
    pg_dsn,  # noqa: F401
    thread_schema,  # noqa: F401
    resumed_effects,
)


@pytest_asyncio.fixture
async def db(_resume_db):  # noqa: F811
    yield _resume_db


async def ready_resume(db, monkeypatch):
    from tests import test_vm_resource_thread_source_real_postgres as sources

    (
        case,
        _,
        current,
        source,
        _,
        admitted,
        observations,
        carrier,
    ) = await resumed_effects(db, monkeypatch, adopt=True)

    async def adopted(*args, **kwargs):
        return (
            None,
            case["inventory"],
            case["resume_sample"],
            case["demand"],
            case["thread_id"],
            current["runtime_generation"],
            source["provision_generation"],
            source["request_id"],
            admitted,
            observations,
            carrier,
        )

    monkeypatch.setattr(sources, "_adopted_charged_thread", adopted)
    prepared = await sources._ready_charged_thread(db, monkeypatch)
    assert await VMProvisioningPhaseStore(db).publish_thread_ready(
        str(case["thread_id"]),
        str(source["provision_generation"]),
        prepared["registration"],
        prepared["vm_uid"],
        prepared["updates"],
    )
    prior = dict(
        id=uuid4(),
        phase="ready",
        wake_id=uuid4(),
        wake_request_id=case["request_id"],
        wake_generation=case["generation"],
        wake_ready_at=datetime.now(timezone.utc),
        pvc_uid=source["expected_pvc_uid"],
        closed_at=datetime.now(timezone.utc),
    )
    assert prior["wake_generation"] != source["provision_generation"]
    return case["thread_id"], prior


class HistoricalProjection:
    def __init__(self, conn, prior):
        self.conn, self.prior = conn, prior

    def __getattr__(self, name):
        return getattr(self.conn, name)

    async def fetchrow(self, query, *args):
        if (
            query.startswith("SELECT id FROM vm_idle_operations WHERE owner_kind")
            and self.prior["closed_at"] is None
        ):
            return {"id": self.prior["id"]}
        if query.startswith("SELECT id,phase,wake_id,wake_request_id,wake_generation,"):
            return self.prior
        return await self.conn.fetchrow(query, *args)


class HistoricalDb:
    def __init__(self, db, prior):
        self.db, self.prior = db, prior

    @asynccontextmanager
    async def acquire(self):
        async with self.db.acquire() as conn:
            yield HistoricalProjection(conn, self.prior)


@pytest.mark.asyncio
@pytest.mark.parametrize("historical_phase", ["ready", "superseded"])
async def test_exact_retained_resume_ready_can_access_after_historical_closed_idle(
    db, monkeypatch, historical_phase
):
    thread, prior = await ready_resume(db, monkeypatch)
    prior["phase"] = historical_phase
    access = VMIdleAccessStore(HistoricalDb(db, prior))
    async with db.acquire() as conn, conn.transaction():
        row = await access._locked_owner(conn, "thread", thread)
        expected = _identity(row)
        assert expected is not None
        assert await access._ready_identity(conn, "thread", thread, row) == (
            *expected,
            None,
        )
        assert await access._ready_identity(
            HistoricalProjection(conn, prior), "thread", thread, row
        ) == (*expected, None)
    lease = await access.acquire(
        owner_kind="thread",
        owner_id=str(thread),
        kind="ssh",
        claimant="actual-new-connection",
    )
    assert lease is not None and lease["wake_id"] is None
    assert (lease["provision_generation"], lease["vm_uid"]) == expected
    assert await access.renew(
        str(lease["id"]),
        owner_kind="thread",
        owner_id=str(thread),
        kind="ssh",
        claimant="actual-new-connection",
    )
    assert await access.close(
        str(lease["id"]),
        owner_kind="thread",
        owner_id=str(thread),
        kind="ssh",
        claimant="actual-new-connection",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field",
    [
        "retained_resume_id",
        "creation_request_id",
        "provision_generation",
        "vm_uid",
        "vmi_uid",
        "active_pod_uid",
        "rootdisk_pvc_uid",
        "identity_provision_generation",
        "identity_authenticated",
    ],
)
async def test_retained_access_refuses_changed_current_identity(db, monkeypatch, field):
    thread, prior = await ready_resume(db, monkeypatch)
    store = VMIdleAccessStore(db)
    async with db.acquire() as conn, conn.transaction():
        row = await store._locked_owner(conn, "thread", thread)
        altered = {**row, "metadata": json.loads(row["metadata"])}
        altered["metadata"]["vm"][field] = (
            False if field == "identity_authenticated" else str(uuid4())
        )
        assert (
            await store._ready_identity(
                HistoricalProjection(conn, prior), "thread", thread, altered
            )
            is None
        )
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM vm_idle_access_leases WHERE owner_kind='thread' AND owner_id=$1",
                thread,
            )
            == 0
        )


@pytest.mark.asyncio
async def test_current_retained_ready_cannot_bypass_an_open_idle_operation(
    db, monkeypatch
):
    thread, prior = await ready_resume(db, monkeypatch)
    prior["closed_at"] = None
    store = VMIdleAccessStore(HistoricalDb(db, prior))
    assert (
        await store.acquire(
            owner_kind="thread",
            owner_id=str(thread),
            kind="ssh",
            claimant="blocked-connection",
        )
        is None
    )
