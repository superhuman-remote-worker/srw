"""How long saved workspaces are kept, on real PostgreSQL: the stored setting."""

from __future__ import annotations

import asyncio
import json

import pytest
import pytest_asyncio

from orchestrator.services.snapshot_retention import (
    SYSTEM_SETTING_KEY,
    settings_from_row,
)
from orchestrator.services.system_settings import (
    SystemSettingsDependencies,
    get_snapshot_retention_settings,
    put_snapshot_retention_settings,
)
from tests import test_non_pinned_workspace_lifecycle_real_postgres as lifecycle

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
