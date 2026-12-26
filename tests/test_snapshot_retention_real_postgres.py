"""How long saved workspaces are kept, on real PostgreSQL: the stored setting,
``mark_snapshot_expired``, the claim that comes before an archive is moved, and
``unmark_snapshots_expired``, which takes it back when the archive stayed.

The claim decides alone: whoever else changes the row, only ended work whose
period is over may lose its archive.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
import pytest_asyncio

from orchestrator.services.snapshot_retention import (
    SYSTEM_SETTING_KEY,
    ended_job_days,
    settings_from_row,
    snapshot_kept_until,
)
from orchestrator.services.snapshot_service import SnapshotService
from orchestrator.services.system_settings import (
    SystemSettingsDependencies,
    get_snapshot_retention_settings,
    put_snapshot_retention_settings,
)
from tests import test_non_pinned_workspace_lifecycle_real_postgres as lifecycle
from tests.test_snapshot_service import FakeS3

pg_dsn = lifecycle.pg_dsn
_schema_applied = lifecycle._schema_applied
db = lifecycle.db

pytestmark = pytest.mark.asyncio


async def _until_waiting(db, count):
    """Until ``count`` statements of this database wait for a lock."""
    async with asyncio.timeout(20):
        while (
            await db.fetchval(
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname=current_database() AND wait_event_type='Lock'"
            )
            < count
        ):
            await asyncio.sleep(0.02)


@pytest_asyncio.fixture
async def setting(db, monkeypatch):
    """The admin's two calls over the real store, which has no row yet."""
    monkeypatch.delenv("SNAPSHOT_RETENTION_DAYS", raising=False)
    await db.execute("DELETE FROM system_settings WHERE key=$1", SYSTEM_SETTING_KEY)
    return Setting(db)


class Setting:
    def __init__(self, db):
        self.db = db
        self._dependencies = SystemSettingsDependencies(store=db)

    async def save(self, **body):
        return await put_snapshot_retention_settings(
            body=body,
            admin={"email": "admin@example.test"},
            dependencies=self._dependencies,
        )

    async def days(self):
        answer = await get_snapshot_retention_settings(dependencies=self._dependencies)
        assert settings_from_row(
            await self.db.get_system_setting(SYSTEM_SETTING_KEY)
        ) == {key: answer[key] for key in ("ended_job_days", "ended_session_days")}
        return answer["ended_job_days"], answer["ended_session_days"]

    async def store(self, value):
        await self.db.execute(
            "INSERT INTO system_settings (key, value) VALUES ($1, $2::jsonb)",
            SYSTEM_SETTING_KEY,
            value,
        )

    async def stored(self):
        return json.loads(
            await self.db.fetchval(
                "SELECT value FROM system_settings WHERE key=$1", SYSTEM_SETTING_KEY
            )
        )


async def test_the_numbers_are_stored_and_read_back_as_they_were_sent(setting):
    assert await setting.days() == (90, 0)

    answer = await setting.save(ended_session_days=365)

    assert await setting.stored() == {"ended_session_days": 365}
    assert await setting.days() == (90, 365)
    row = await setting.db.get_system_setting(SYSTEM_SETTING_KEY)
    assert (row["updated_by"], row["source"]) == ("admin@example.test", "ui")
    assert answer == {
        "ended_job_days": 90,
        "ended_session_days": 365,
        "updated_at": row["updated_at"].isoformat(),
        "updated_by": "admin@example.test",
    }

    await setting.save(ended_job_days=0)

    assert await setting.stored() == {"ended_job_days": 0, "ended_session_days": 365}
    assert await setting.days() == (0, 365)


@pytest.mark.parametrize("first_save", [True, False], ids=["no_row", "a_row"])
async def test_two_saves_at_once_keep_both_numbers(setting, first_save):
    """ "Jobs: for ever" must not go back to 90 days because somebody saved the
    number for Sessions at the same moment."""
    if not first_save:
        await setting.save(ended_job_days=30, ended_session_days=30)
    async with setting.db.acquire() as other:
        held = other.transaction()
        await held.start()
        # Both saves read what they read, then wait for this transaction.
        await other.execute(
            "INSERT INTO system_settings (key, value) VALUES ($1, '{}'::jsonb) "
            "ON CONFLICT (key) DO UPDATE SET value=system_settings.value",
            SYSTEM_SETTING_KEY,
        )
        saves = asyncio.gather(
            setting.save(ended_job_days=0), setting.save(ended_session_days=365)
        )
        await _until_waiting(setting.db, 2)
        await held.rollback()
        await saves

    assert await setting.stored() == {"ended_job_days": 0, "ended_session_days": 365}
    assert await setting.days() == (0, 365)


# Valid JSON that Python refuses to read: a number of more than 4300 digits.
UNREADABLE = '{"ended_job_days": 1e5000}'


@pytest.mark.parametrize(
    ("value", "days"),
    [
        ('{"ended_job_days": 30}', (30, 0)),
        ("{}", (90, 0)),
        ("null", (0, 0)),
        (json.dumps('{"ended_job_days": 30}'), (0, 0)),
        (UNREADABLE, (0, 0)),
    ],
    ids=["an_object", "empty", "null", "text_in_text", "unreadable"],
)
async def test_what_a_stored_value_means(setting, value, days):
    """Only an object without a number means "nobody set it"."""
    await setting.store(value)

    assert await setting.days() == days


@pytest.mark.parametrize(
    "value",
    ["null", '"nonsense"', "[90, 30]", "30"],
    ids=["null", "text", "list", "number"],
)
async def test_a_save_over_a_damaged_row_keeps_the_number_nobody_sent(setting, value):
    await setting.store(value)

    answer = await setting.save(ended_session_days=365)

    assert (answer["ended_job_days"], answer["ended_session_days"]) == (0, 365)
    assert await setting.stored() == {"ended_job_days": 0, "ended_session_days": 365}


async def test_an_unreadable_number_is_repaired_by_saving_that_number(setting):
    await setting.store(UNREADABLE)

    answer = await setting.save(ended_session_days=365)
    # Still nothing that can be read, so still "keep" for both.
    assert (answer["ended_job_days"], answer["ended_session_days"]) == (0, 0)

    await setting.save(ended_job_days=30)
    assert await setting.days() == (30, 365)


NOW = datetime(2026, 12, 24, 3, 0, tzinfo=timezone.utc)
CUTOFF = NOW - timedelta(days=30)
LONG_AGO = NOW - timedelta(days=400)
RECENTLY = NOW - timedelta(days=5)
LATER = NOW + timedelta(microseconds=1)

ARCHIVE = {
    "status": "available",
    "created_at": "2025-11-01T10:00:00+00:00",
    "checksum_sha256": "a" * 64,
}


class Owner:
    """A Job or a Session with an archive, and the claim on it."""

    def __init__(self, db, entity_type):
        self.db = db
        self.entity_type = entity_type
        self.id = uuid4()
        self.column = "context" if entity_type == "jobs" else "metadata"

    async def create(self, status, *, ended=LONG_AGO, snapshot=ARCHIVE, **state):
        state = json.dumps({"snapshot": snapshot, "ordinary": "kept", **state})
        if self.entity_type == "jobs":
            await self.db.execute(
                "INSERT INTO jobs (id, description, status, context, updated_at) "
                "VALUES ($1, 'retention', $2, $3::jsonb, $4)",
                self.id,
                status,
                state,
                ended,
            )
        else:
            await self.db.execute(
                "INSERT INTO threads (id, status, metadata, ended_at, last_activity) "
                "VALUES ($1, $2, $3::jsonb, $4, $5)",
                self.id,
                status,
                state,
                ended,
                LONG_AGO,
            )
        return self

    async def claim(self, expired_at=NOW):
        return await self.db.mark_snapshot_expired(
            str(self.id),
            entity_type=self.entity_type,
            cutoff=CUTOFF,
            expired_at=expired_at,
        )

    async def give_back(self, **claims):
        await self.db.unmark_snapshots_expired(
            [str(uuid4()), str(self.id)], entity_type=self.entity_type, **claims
        )

    async def row(self):
        return dict(
            await self.db.fetchrow(
                f"SELECT * FROM {self.entity_type} WHERE id=$1", self.id
            )
        )

    async def state(self):
        return json.loads((await self.row())[self.column])

    async def is_kept(self):
        """The claim is refused and leaves no trace."""
        before = await self.row()
        refused = await self.claim() is False
        return refused and await self.row() == before


ENDED = [
    ("jobs", "completed"),
    ("jobs", "failed"),
    ("jobs", "cancelled"),
    ("threads", "ended"),
]
ONE_OF_EACH = [("jobs", "completed"), ("threads", "ended")]
UNFINISHED = [
    *(
        ("jobs", status)
        for status in (
            "created",
            "processing",
            "pending_review",
            "reviewing",
            "waiting",
            "waiting_for_reply",
            "paused",
        )
    ),
    *(
        ("threads", status)
        for status in ("created", "active", "idle", "awaiting_user", "suspended")
    ),
]


@pytest.mark.parametrize(
    ("entity_type", "status", "allowed"),
    [(*work, True) for work in ENDED] + [(*work, False) for work in UNFINISHED],
)
async def test_only_ended_work_can_be_marked(db, entity_type, status, allowed):
    owner = await Owner(db, entity_type).create(status)

    if not allowed:
        assert await owner.is_kept()
        return
    before = await owner.row()
    assert await owner.claim() is True

    assert await owner.state() == {
        "snapshot": {
            **ARCHIVE,
            "status": "gc_deleted",
            "gc_deleted_at": NOW.isoformat(),
            "status_before_removal": "available",
        },
        "ordinary": "kept",
    }
    # A trigger moves jobs.updated_at. A Session does not become active by it.
    changed = {
        key for key, value in (await owner.row()).items() if value != before[key]
    }
    assert changed - {"updated_at"} == {owner.column}


@pytest.mark.parametrize("entity_type", ["jobs", "threads"])
async def test_a_row_that_is_gone_cannot_be_marked(db, entity_type):
    assert await Owner(db, entity_type).claim() is False


@pytest.mark.parametrize(("entity_type", "status"), ONE_OF_EACH)
async def test_a_resume_at_the_same_moment_wins(db, entity_type, status):
    owner = await Owner(db, entity_type).create(status)
    async with db.acquire() as other:
        resume = other.transaction()
        await resume.start()
        await other.execute(
            f"UPDATE {entity_type} SET status='created' WHERE id=$1", owner.id
        )
        claim = asyncio.create_task(owner.claim())
        await _until_waiting(db, 1)
        await resume.commit()

    assert await claim is False
    assert (await owner.state())["snapshot"] == ARCHIVE


@pytest.mark.parametrize(
    ("entity_type", "waits"),
    [
        ("jobs", {"ended": RECENTLY}),
        ("jobs", {"snapshot": {**ARCHIVE, "pinned": True}}),
        ("jobs", {"snapshot": {**ARCHIVE, "status": "capturing"}}),
        # The files on that disk are not proven saved.
        ("jobs", {"vm": {"status": "deleted", "rootdisk": "kept"}}),
        # Nor those on the volume of its container.
        ("jobs", {"final_save": {"state": "due", "pvc_uid": str(uuid4())}}),
        # The volume is still there, and may have to be saved once more.
        ("jobs", {"final_save": {"state": "saved", "pvc_uid": str(uuid4())}}),
        ("threads", {"ended": RECENTLY}),
        ("threads", {"ended": None}),
        ("threads", {"snapshot": {**ARCHIVE, "pinned": True}}),
        ("threads", {"snapshot": {**ARCHIVE, "status": "capturing"}}),
        *(
            ("threads", {key: value})
            for key, value in (
                ("_stateless_workspace_retirement_pending", True),
                ("_stateless_claim_retirement", {}),
                ("_stateless_claim_losses", {}),
                ("_stateless_claim_loss_hold", {}),
            )
        ),
    ],
)
async def test_a_row_that_must_wait_is_not_marked(db, entity_type, waits):
    owner = await Owner(db, entity_type).create(
        "completed" if entity_type == "jobs" else "ended", **waits
    )

    assert await owner.is_kept()


async def test_a_job_goes_on_the_date_that_the_api_shows(db, setting):
    """It counts from the job's end; a later write of the row moves nothing."""
    await setting.save(ended_job_days=30)
    owner = await Owner(db, "jobs").create("completed", ended=RECENTLY)
    await db.execute("UPDATE jobs SET completed_at=$2 WHERE id=$1", owner.id, CUTOFF)
    job = await db.get_job(str(owner.id))
    assert snapshot_kept_until(job, ended_job_days(job)) == NOW.isoformat()

    a_moment = timedelta(microseconds=1)
    for before, claimed in ((a_moment, False), (0 * a_moment, True)):
        assert claimed is await db.mark_snapshot_expired(
            str(owner.id),
            entity_type="jobs",
            cutoff=CUTOFF - before,
            expired_at=NOW,
        )


async def test_a_session_whose_runtime_is_still_retired_is_not_marked(db):
    owner = await Owner(db, "threads").create("ended")
    async with db.acquire() as conn:
        # The token's own protocol is not under test here.
        await lifecycle._execute_pre_0195(
            conn,
            "UPDATE threads SET runtime_retirement_token=$2, "
            "runtime_retirement_permanent=false, runtime_retirement_started_at=now() "
            "WHERE id=$1",
            owner.id,
            uuid4(),
        )

    assert await owner.is_kept()


@pytest.mark.parametrize(("entity_type", "status"), ONE_OF_EACH)
async def test_an_interrupted_removal_can_be_claimed_again(db, entity_type, status):
    """The claim itself moves ``jobs.updated_at`` past the cutoff."""
    owner = await Owner(db, entity_type).create(status)
    assert await owner.claim() is True

    assert await owner.claim(NOW + timedelta(days=1)) is True

    # Resumed in between, it is nobody's to remove.
    await db.execute(f"UPDATE {entity_type} SET status='created' WHERE id=$1", owner.id)
    assert await owner.is_kept()


@pytest.mark.parametrize(("entity_type", "status"), ONE_OF_EACH)
@pytest.mark.parametrize(
    "snapshot",
    [ARCHIVE, {**ARCHIVE, "status": "failed", "error": "e"}, {}],
    ids=["available", "failed", "no_record"],
)
@pytest.mark.parametrize("which", [{"expired_at": NOW}, {"expired_before": LATER}])
async def test_a_claim_is_taken_back_as_a_whole(
    db, entity_type, status, snapshot, which
):
    owner = await Owner(db, entity_type).create(status, snapshot=snapshot)
    before = await owner.row()
    # A second claim must not remember the first one as what was there before.
    assert await owner.claim(NOW - timedelta(days=1)) is True
    assert await owner.claim() is True

    # Neither of these is the claim that stands.
    for claims in ({"expired_at": NOW - timedelta(days=1)}, {"expired_before": NOW}):
        await owner.give_back(**claims)
        assert (await owner.state())["snapshot"]["status"] == "gc_deleted"

    await owner.give_back(**which)

    after = await owner.row()
    assert await owner.state() == json.loads(before[owner.column])
    assert {key for key, value in after.items() if value != before[key]} <= {
        "updated_at"
    }


@pytest.mark.parametrize("since", ["pinned", "captured"])
@pytest.mark.parametrize(("entity_type", "status"), ONE_OF_EACH)
async def test_what_changed_after_the_claim_is_not_taken_back(
    db, entity_type, status, since
):
    owner = await Owner(db, entity_type).create(status)
    assert await owner.claim() is True
    merge = (
        db.merge_snapshot_context
        if entity_type == "jobs"
        else db.merge_thread_snapshot_context
    )
    await merge(
        str(owner.id),
        {"pinned": True} if since == "pinned" else {"status": "capturing"},
    )
    changed = await owner.state()

    await owner.give_back(expired_at=NOW)
    await owner.give_back(expired_before=LATER)

    if since == "pinned":
        assert (await owner.state())["snapshot"] == {**ARCHIVE, "pinned": True}
    else:
        # A capture leaves the notes of the claim in the record.
        assert await owner.state() == changed


@pytest.mark.parametrize(("entity_type", "status"), ONE_OF_EACH)
async def test_a_removal_without_a_note_of_the_status_stays(db, entity_type, status):
    """Written by an earlier version, after its move."""
    removed = {**ARCHIVE, "status": "gc_deleted", "gc_deleted_at": NOW.isoformat()}
    owner = await Owner(db, entity_type).create(status, snapshot=removed)
    before = await owner.row()

    await owner.give_back(expired_before=LATER)

    assert await owner.row() == before


@pytest.fixture
def clean_up(db, setting):
    """One pass of the clean-up over this database and a store in memory."""
    store = SnapshotService()
    store._available, store._bucket, store._db = True, "snapshots", db
    store._s3 = FakeS3()
    return store


def put_archive(clean_up, owner, made_at=None):
    prefix = f"{owner.entity_type}/{owner.id}"
    made_at = made_at or datetime.now(timezone.utc) - timedelta(days=400)
    objects = {
        f"{prefix}/env.tar.zst": b"files",
        f"{prefix}/manifest.json": json.dumps(
            {"created_at": made_at.isoformat()}
        ).encode(),
    }
    clean_up._s3.store.update(objects)
    clean_up._s3.modified.update(dict.fromkeys(objects, made_at))
    return objects


@pytest.mark.parametrize(("entity_type", "status"), ONE_OF_EACH)
async def test_a_store_that_refuses_the_move_leaves_the_record_as_it_was(
    db, setting, clean_up, monkeypatch, entity_type, status
):
    await setting.save(ended_job_days=30, ended_session_days=30)
    owner = await Owner(db, entity_type).create(status)
    objects = put_archive(clean_up, owner)
    before = await owner.state()

    def full(*args, **kwargs):
        raise RuntimeError("the store is full")

    monkeypatch.setattr(clean_up._s3, "copy", full)
    stats = await clean_up.run_gc()

    assert stats == {"soft_deleted": 0, "purged": 0, "errors": 1}
    assert clean_up._s3.store == objects
    assert await owner.state() == before


async def test_the_copies_of_the_volumes_go_with_the_archive_of_the_job(
    db, setting, clean_up
):
    await setting.save(ended_job_days=30)
    owner = await Owner(db, "jobs").create("completed")
    put_archive(clean_up, owner)
    kept = f"jobs/{owner.id}/history/volume-a"
    clean_up._s3.store |= {
        f"{kept}/env.tar.zst": b"files",
        f"{kept}/manifest.json": b"{}",
    }

    assert (await clean_up.run_gc())["soft_deleted"] == 1

    moved = [key.split("/", 4)[-1] for key in clean_up._s3.store]
    assert sorted(moved) == [
        "env.tar.zst",
        "history/volume-a/env.tar.zst",
        "history/volume-a/manifest.json",
        "manifest.json",
    ]
    assert all(key.startswith("gc/pending_delete/") for key in clean_up._s3.store)


@pytest.mark.parametrize(("entity_type", "status"), ONE_OF_EACH)
async def test_an_archive_an_operator_copied_back_counts_again(
    db, setting, clean_up, entity_type, status
):
    """Within the seven days, as the troubleshooting guide says it."""
    await setting.save(ended_job_days=30, ended_session_days=30)
    owner = await Owner(db, entity_type).create(status)
    objects = put_archive(clean_up, owner)
    before = await owner.state()
    assert (await clean_up.run_gc())["soft_deleted"] == 1
    assert (await owner.state())["snapshot"]["status"] == "gc_deleted"

    store = clean_up._s3
    for key in sorted(store.store):
        source = {"Bucket": "snapshots", "Key": key}
        store.copy(
            source, "snapshots", f"{entity_type}/{owner.id}/{key.rsplit('/', 1)[1]}"
        )
    stats = await clean_up.run_gc()

    assert stats == {"soft_deleted": 0, "purged": 0, "errors": 0}
    assert objects.items() <= store.store.items()
    assert await owner.state() == before


@pytest.mark.parametrize(("entity_type", "status"), ONE_OF_EACH)
@pytest.mark.parametrize("since", ["longer_period", "resumed"])
async def test_a_claim_without_a_move_ends_when_the_archive_may_stay(
    db, setting, clean_up, entity_type, status, since
):
    """The orchestrator died after the claim. The archive may stay now, so the row
    must not say that it is gone."""
    owner = await Owner(db, entity_type).create(status)
    objects = put_archive(clean_up, owner)
    before = await owner.state()
    assert await owner.claim() is True
    days = 3650 if since == "longer_period" else 30
    await setting.save(ended_job_days=days, ended_session_days=days)
    if since == "resumed":
        await db.execute(
            f"UPDATE {entity_type} SET status='created' WHERE id=$1", owner.id
        )

    stats = await clean_up.run_gc()

    assert stats == {"soft_deleted": 0, "purged": 0, "errors": 0}
    assert clean_up._s3.store == objects
    assert await owner.state() == before


@pytest.mark.parametrize(("entity_type", "status"), ONE_OF_EACH)
async def test_a_slower_pass_leaves_the_claim_of_a_later_one(
    db, clean_up, monkeypatch, entity_type, status
):
    """Every replica cleans up. The first finds the archive 30 seconds too young;
    before it is done, the second, begun a minute later, moves it."""
    began = datetime.now(timezone.utc)
    owner = await Owner(db, entity_type).create(status)
    put_archive(clean_up, owner, began - timedelta(days=30, seconds=-30))
    periods = {"ended_job_days": 30, "ended_session_days": 30}
    first = {"soft_deleted": 0, "purged": 0, "errors": 0}
    second = dict(first)
    look = clean_up._gc_expire_snapshot

    async def overtaken(*args, **kwargs):
        monkeypatch.setattr(clean_up, "_gc_expire_snapshot", look)
        outcome = await look(*args, **kwargs)
        await clean_up._gc_soft_delete(began + timedelta(minutes=1), periods, second)
        return outcome

    monkeypatch.setattr(clean_up, "_gc_expire_snapshot", overtaken)
    await clean_up._gc_soft_delete(began, periods, first)

    assert (first["soft_deleted"], second["soft_deleted"]) == (0, 1)
    assert first["errors"] == second["errors"] == 0
    assert all(key.startswith("gc/pending_delete/") for key in clean_up._s3.store)
    assert (await owner.state())["snapshot"]["status"] == "gc_deleted"
