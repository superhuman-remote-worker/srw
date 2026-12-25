"""Public IDE lease TTL at wake publication, with canonical append-only PG fixtures."""

from datetime import timedelta
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.schemas.job_controls import JobResumeRequest
from tests.test_vm_idle_access_wake_lineage_real_postgres import access_only_cycle
from tests.test_vm_idle_terminal_review_real_postgres import (
    controls_for,
    seed_final_review,
)
from tests.test_vm_idle_pinned_session_real_postgres import (
    _exercise_thread_wake_and_pause_clock,
)

SCHEMA = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/schema_current.sql"
)
PROFILE_IMAGE = "registry.example/srw-vm@sha256:" + "a" * 64


@pytest.fixture(scope="module")
def pg_dsn():
    """A new disposable database; no shared legacy teardown fixture."""
    try:
        container = PostgresContainer("postgres:15")
        container.start()
    except Exception as exc:
        pytest.skip(f"local PostgreSQL container unavailable: {exc}")
    try:
        yield container.get_connection_url().replace(
            "postgresql+psycopg2", "postgresql"
        )
    finally:
        container.stop()


@pytest_asyncio.fixture(scope="module")
async def canonical_schema(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(SCHEMA.read_text())
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def db(pg_dsn, canonical_schema):
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=8)
    await store.connect()
    # Preserve every owner and canonical operation created by earlier cases.
    async with store.acquire() as conn:
        before = {
            table: {row["id"] for row in await conn.fetch(f"SELECT id FROM {table}")}
            for table in ("jobs", "threads", "vm_idle_operations")
        }
    try:
        yield store
    finally:
        try:
            async with store.acquire() as conn:
                for table, ids in before.items():
                    after = {
                        row["id"] for row in await conn.fetch(f"SELECT id FROM {table}")
                    }
                    assert ids <= after, f"canonical {table} rows were removed"
        finally:
            await store.close()


@pytest.fixture(autouse=True)
def idle_env(monkeypatch):
    for key, value in {
        "WORKSPACE_IDLE_RELEASE_ENABLED": "true",
        "VM_CREATION_RETRY_ENABLED": "true",
        "VM_REMOTE_OPERATION_PROTOCOL_ENABLED": "true",
        "VM_MODE": "same-cluster",
        "VM_PERSISTENT_ROOTDISK": "true",
        "VM_NETWORK_PROFILE_IMAGE_ALLOWLIST": PROFILE_IMAGE
        + ",registry.example/vm@sha256:"
        + "a" * 64,
    }.items():
        monkeypatch.setenv(key, value)


@pytest.mark.asyncio
async def test_delayed_finish_grants_original_job_tab_a_fresh_public_ready_window(db):
    """The hidden mark-ready interval must not spend the tab's public TTL."""
    from orchestrator.services.vm_idle_access import VMIdleAccessStore
    from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore

    owner, episode, identity, _ = await seed_final_review(db)
    user = str(uuid4())
    operation, _, successor = await access_only_cycle(
        db, owner, episode, identity, access_user_id=user, finish=False
    )
    current_operation = await VMIdleLifecycleStore(db).get_operation(
        str(operation["id"])
    )
    lease = await db.fetchrow(
        "SELECT * FROM vm_idle_access_leases WHERE owner_id=$1 AND claimed_by LIKE $2",
        owner,
        user + ":%",
    )
    await db.execute(
        "UPDATE vm_idle_access_leases SET acquired_at=clock_timestamp()-interval '3 minutes',"
        "expires_at=clock_timestamp()-interval '1 second' WHERE id=$1",
        lease["id"],
    )
    access = VMIdleAccessStore(db)
    assert (
        await access.inspect_for_user(
            str(lease["id"]),
            owner_kind="job",
            owner_id=str(owner),
            kind="ide",
            user_id=user,
        )
        is None
    )
    assert await VMIdleLifecycleStore(db).finish_wake(str(operation["id"]))
    refreshed = await db.fetchrow(
        "SELECT * FROM vm_idle_access_leases WHERE id=$1", lease["id"]
    )
    now = await db.fetchval("SELECT clock_timestamp()")
    assert (
        refreshed["id"] == lease["id"]
        and refreshed["wake_id"] == current_operation["wake_id"]
    )
    assert refreshed["provision_generation"] == UUID(successor["generation"])
    assert refreshed["vm_uid"] == UUID(successor["vm_uid"])
    assert (
        now + timedelta(minutes=1)
        < refreshed["expires_at"]
        <= refreshed["max_expires_at"]
    )
    assert (
        await access.inspect_for_user(
            str(lease["id"]),
            owner_kind="job",
            owner_id=str(owner),
            kind="ide",
            user_id=user,
        )
        is not None
    )


@pytest.mark.asyncio
async def test_delayed_finish_refreshes_job_tab_joined_after_mark_ready(db):
    """An IDE tab that joins the open wake after mark-ready gets public TTL."""
    from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore

    owner, episode, identity, _ = await seed_final_review(db)
    operation, _, successor = await access_only_cycle(
        db, owner, episode, identity, access_user_id=str(uuid4()), finish=False
    )
    idle = VMIdleLifecycleStore(db)
    marked = await idle.get_operation(str(operation["id"]))
    assert marked["wake_ready_at"] is not None
    claimant = f"{uuid4()}:late-ide-tab"
    joined = await idle.request_wake(
        str(owner),
        execution_requested=False,
        access_kind="ide",
        access_claimant=claimant,
    )
    assert joined is not None and joined["wake_id"] == marked["wake_id"]
    lease = await db.fetchrow(
        "SELECT * FROM vm_idle_access_leases WHERE owner_kind='job' "
        "AND owner_id=$1 AND kind='ide' AND claimed_by=$2",
        owner,
        claimant,
    )
    assert lease is not None
    assert lease["wake_id"] == marked["wake_id"]
    assert lease["acquired_at"] > marked["wake_ready_at"]
    assert lease["provision_generation"] == UUID(successor["generation"])
    assert lease["vm_uid"] == UUID(successor["vm_uid"])
    await db.execute(
        "UPDATE vm_idle_access_leases SET "
        "expires_at=acquired_at+interval '1 microsecond' WHERE id=$1",
        lease["id"],
    )
    assert await db.fetchval(
        "SELECT expires_at<clock_timestamp() FROM vm_idle_access_leases WHERE id=$1",
        lease["id"],
    )
    assert await idle.finish_wake(str(operation["id"]))
    refreshed = await db.fetchrow(
        "SELECT * FROM vm_idle_access_leases WHERE id=$1", lease["id"]
    )
    now = await db.fetchval("SELECT clock_timestamp()")
    assert refreshed["id"] == lease["id"]
    assert refreshed["wake_id"] == marked["wake_id"]
    assert (
        now + timedelta(minutes=1)
        < refreshed["expires_at"]
        <= refreshed["max_expires_at"]
    )


@pytest.mark.asyncio
async def test_delayed_job_finish_excludes_closed_wrong_wake_and_maxed_tabs(db):
    from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore

    owner, episode, identity, _ = await seed_final_review(db)
    user = str(uuid4())
    operation, _, _ = await access_only_cycle(
        db, owner, episode, identity, access_user_id=user, finish=False
    )
    original = await db.fetchrow(
        "SELECT * FROM vm_idle_access_leases WHERE owner_id=$1 AND claimed_by LIKE $2",
        owner,
        user + ":%",
    )
    decoys = {}
    for label in ("closed", "wrong_wake", "maxed", "operation", "capped"):
        decoy_id = uuid4()
        decoys[label] = decoy_id
        await db.execute(
            "INSERT INTO vm_idle_access_leases"
            "(id,owner_kind,owner_id,provision_generation,vm_uid,wake_id,kind,claimed_by,"
            "acquired_at,expires_at,max_expires_at,closed_at) "
            "SELECT $1,owner_kind,owner_id,provision_generation,vm_uid,"
            "CASE WHEN $2='wrong_wake' THEN $3 ELSE wake_id END,kind,$4,"
            "clock_timestamp()-interval '4 minutes',"
            "clock_timestamp()-interval '2 minutes',"
            "CASE WHEN $2='maxed' THEN clock_timestamp()-interval '1 minute' "
            "WHEN $2='capped' THEN clock_timestamp()+interval '30 seconds' "
            "ELSE clock_timestamp()+interval '1 hour' END,"
            "CASE WHEN $2='closed' THEN clock_timestamp() ELSE NULL END "
            "FROM vm_idle_access_leases WHERE id=$5",
            decoy_id,
            label,
            uuid4(),
            (
                f"{uuid4()}:operation:{uuid4()}"
                if label == "operation"
                else f"{uuid4()}:{label}"
            ),
            original["id"],
        )
    before = {
        label: await db.fetchrow(
            "SELECT provision_generation,vm_uid,wake_id,expires_at,max_expires_at,closed_at "
            "FROM vm_idle_access_leases WHERE id=$1",
            value,
        )
        for label, value in decoys.items()
    }
    assert await VMIdleLifecycleStore(db).finish_wake(str(operation["id"]))
    for label, decoy_id in decoys.items():
        after = await db.fetchrow(
            "SELECT provision_generation,vm_uid,wake_id,expires_at,max_expires_at,closed_at "
            "FROM vm_idle_access_leases WHERE id=$1",
            decoy_id,
        )
        if label == "capped":
            assert after["expires_at"] == after["max_expires_at"]
            assert after["max_expires_at"] == before[label]["max_expires_at"]
        else:
            assert after == before[label], label


@pytest.mark.asyncio
async def test_delayed_thread_finish_refreshes_original_ide_lease_for_public_ready(
    db, monkeypatch
):
    await _exercise_thread_wake_and_pause_clock(
        db, monkeypatch, delayed_access=True, ready_only=True
    )


@pytest.mark.asyncio
async def test_delayed_thread_finish_refreshes_ide_tab_joined_after_mark_ready(
    db, monkeypatch
):
    await _exercise_thread_wake_and_pause_clock(
        db, monkeypatch, late_join_access=True, ready_only=True
    )


@pytest.mark.asyncio
async def test_job_tab_gets_public_ready_window_after_execution_upgrade(
    db, monkeypatch, tmp_path
):
    """Resume joins the access wake after mark-ready; the tab waited restoring."""
    from orchestrator.services import manifest_execution_snapshot
    from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore

    owner, episode, identity, _ = await seed_final_review(db)
    user = str(uuid4())
    operation, _, successor = await access_only_cycle(
        db, owner, episode, identity, access_user_id=user, finish=False
    )
    lease = await db.fetchrow(
        "SELECT * FROM vm_idle_access_leases WHERE owner_id=$1 AND claimed_by LIKE $2",
        owner,
        user + ":%",
    )
    assert lease is not None
    controls = await controls_for(db, monkeypatch, tmp_path)
    monkeypatch.setattr(
        manifest_execution_snapshot,
        "srw_snapshot_config",
        lambda snapshot: ({}, {}),
    )
    resumed = await controls.resume_job(
        str(owner),
        user={"id": "reviewer"},
        job=await db.get_job(str(owner)),
        request=JobResumeRequest(feedback="Use a shorter text."),
        req=None,
    )
    assert resumed["status"] == "waking"
    idle = VMIdleLifecycleStore(db)
    upgraded = await idle.get_operation(str(operation["id"]))
    assert upgraded["wake_id"] == lease["wake_id"]
    assert upgraded["post_ready_resume_requested"] is True
    assert upgraded["wake_execution_requested"] is False
    await db.execute(
        "UPDATE vm_idle_access_leases SET "
        "acquired_at=clock_timestamp()-interval '3 minutes',"
        "expires_at=clock_timestamp()-interval '1 second' WHERE id=$1",
        lease["id"],
    )
    assert await db.fetchval(
        "SELECT expires_at<clock_timestamp() FROM vm_idle_access_leases WHERE id=$1",
        lease["id"],
    )
    assert await idle.finish_wake(str(operation["id"]))
    refreshed = await db.fetchrow(
        "SELECT * FROM vm_idle_access_leases WHERE id=$1", lease["id"]
    )
    now = await db.fetchval("SELECT clock_timestamp()")
    assert refreshed["id"] == lease["id"]
    assert refreshed["wake_id"] == upgraded["wake_id"]
    assert refreshed["provision_generation"] == UUID(successor["generation"])
    assert refreshed["vm_uid"] == UUID(successor["vm_uid"])
    assert (
        now + timedelta(minutes=1)
        < refreshed["expires_at"]
        <= refreshed["max_expires_at"]
    )
    first_expiry = refreshed["expires_at"]
    assert await idle.finish_wake(str(operation["id"]))
    assert (
        await db.fetchval(
            "SELECT expires_at FROM vm_idle_access_leases WHERE id=$1", lease["id"]
        )
        == first_expiry
    )


@pytest.mark.asyncio
async def test_thread_tab_gets_public_ready_window_after_execution_upgrade(
    db, monkeypatch
):
    """A tab acquires the wake before Resume joins; finish must refresh it."""
    await _exercise_thread_wake_and_pause_clock(
        db,
        monkeypatch,
        second_execution=True,
        delayed_access=True,
        upgrade_after_access=True,
        ready_only=True,
    )
