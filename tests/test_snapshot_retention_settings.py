"""How long the saved workspaces of ended Jobs and Sessions are kept: the
stored setting and its admin route.

The number decides later what is deleted, so the rule under test is: when in
doubt, keep. ``0`` keeps for ever, and everything that makes no sense reads 0.
"""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from orchestrator.services.snapshot_retention import (
    SYSTEM_SETTING_KEY,
    normalize_settings,
    settings_from_row,
)
from tests._mounted_router import mount_router

PATH = "/api/admin/system-settings/snapshot_retention"
ENV = "SNAPSHOT_RETENTION_DAYS"
UPDATED_AT = datetime(2026, 12, 23, 9, 0, tzinfo=timezone.utc)
NO_ROW = object()
NONSENSE = [-1, 3651, "abc", "30", None, True, 1.5]


@pytest.fixture(autouse=True)
def _no_chart_value(monkeypatch):
    monkeypatch.delenv(ENV, raising=False)


def _client(stored: Any = NO_ROW, *, gate=None, error=None):
    """The mounted routes over a store that keeps what it is given."""
    from orchestrator.routers.system_settings import (
        SystemSettingsDependencies as RouteDeps,
    )
    from orchestrator.routers.system_settings import router
    from orchestrator.services.system_settings import (
        SystemSettingsDependencies as OpDeps,
    )

    rows: dict[str, dict[str, Any]] = {}
    if stored is not NO_ROW:
        rows[SYSTEM_SETTING_KEY] = {"value": stored}

    async def get(key):
        if error is not None:
            raise error
        return rows.get(key)

    async def merge(key, updates, *, damaged_value, updated_by):
        if error is not None:
            raise error
        current = rows[key]["value"] if key in rows else {}
        if not isinstance(current, dict):
            current = damaged_value
        rows[key] = {
            "value": {**current, **updates},
            "updated_at": UPDATED_AT,
            "updated_by": updated_by,
        }
        return rows[key]

    store = SimpleNamespace(
        get_system_setting=AsyncMock(side_effect=get),
        merge_system_setting=AsyncMock(side_effect=merge),
    )

    async def require_admin(request):
        if gate is not None:
            return await gate(request)
        return {"id": "admin-1", "email": "admin@test"}

    deps = RouteDeps(operations=OpDeps(store=store), require_admin=require_admin)
    app = mount_router(
        router, factories={"system_settings_dependencies_factory": lambda: deps}
    )
    return TestClient(app), store


def _days(client) -> tuple[int, int]:
    answer = client.get(PATH)
    assert answer.status_code == 200
    return answer.json()["ended_job_days"], answer.json()["ended_session_days"]


def test_the_defaults_are_what_happens_today(monkeypatch):
    client, store = _client()
    assert client.get(PATH).json() == {
        "ended_job_days": 90,
        "ended_session_days": 0,
        "updated_at": None,
        "updated_by": None,
    }
    store.get_system_setting.assert_awaited_once_with("snapshot_retention")

    monkeypatch.setenv(ENV, "30")
    assert _days(client) == (30, 0)


@pytest.mark.parametrize("value", NONSENSE)
def test_a_value_that_makes_no_sense_keeps_the_archive(value):
    client, _ = _client({"ended_job_days": value, "ended_session_days": 7})
    assert _days(client) == (0, 7)
    client, _ = _client({"ended_job_days": 7, "ended_session_days": value})
    assert _days(client) == (7, 0)


@pytest.mark.parametrize("value", ["abc", "-5", "3651", "1.5", ""])
def test_a_chart_value_that_makes_no_sense_keeps_the_archive(monkeypatch, value):
    monkeypatch.setenv(ENV, value)
    assert _days(_client()[0]) == (0, 0)


@pytest.mark.parametrize("value", [None, "nonsense", [], [90, 30], 30, True])
def test_a_row_that_is_no_setting_at_all_keeps_both_archives(value):
    """Only a missing row means "nobody set anything"."""
    assert normalize_settings(value) == {"ended_job_days": 0, "ended_session_days": 0}
    assert settings_from_row({"value": value}) == normalize_settings(value)
    assert _days(_client(value)[0]) == (0, 0)


def test_the_largest_and_the_smallest_number_are_allowed():
    client, _ = _client()
    answer = client.put(PATH, json={"ended_job_days": 3650, "ended_session_days": 0})
    assert answer.status_code == 200
    assert _days(client) == (3650, 0)


def test_a_save_stores_only_what_the_admin_sent(monkeypatch):
    client, store = _client()
    answer = client.put(PATH, json={"ended_session_days": 365})
    assert answer.json() == {
        "ended_job_days": 90,
        "ended_session_days": 365,
        "updated_at": UPDATED_AT.isoformat(),
        "updated_by": "admin@test",
    }
    store.merge_system_setting.assert_awaited_once_with(
        "snapshot_retention",
        {"ended_session_days": 365},
        damaged_value={"ended_job_days": 0, "ended_session_days": 0},
        updated_by="admin@test",
    )

    monkeypatch.setenv(ENV, "30")
    assert _days(client) == (30, 365)

    client.put(PATH, json={"ended_job_days": 0})
    assert store.merge_system_setting.await_args.args[1] == {"ended_job_days": 0}
    assert _days(client) == (0, 365)


def test_a_save_does_not_turn_a_damaged_number_into_a_period():
    """The number the admin did not send reads "keep" before and after."""
    client, _ = _client({"ended_job_days": "abc"})
    client.put(PATH, json={"ended_session_days": 365})
    assert _days(client) == (0, 365)

    client, _ = _client("nonsense")
    client.put(PATH, json={"ended_session_days": 365})
    assert _days(client) == (0, 365)


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"something_else": 1},
        {"ended_job_days": 30, "something_else": 1},
        *(
            {key: value}
            for key in ("ended_job_days", "ended_session_days")
            for value in NONSENSE
        ),
    ],
)
def test_a_bad_save_is_refused(body):
    client, store = _client()
    answer = client.put(PATH, json=body)
    assert answer.status_code == 400
    assert answer.json()["detail"]
    store.merge_system_setting.assert_not_awaited()


def test_an_unreadable_setting_is_an_error_and_not_a_number():
    client, _ = _client(error=RuntimeError("db down"))
    assert client.get(PATH).status_code == 500
    assert client.put(PATH, json={"ended_job_days": 30}).status_code == 500


def test_only_an_admin_reads_and_changes_it():
    async def deny(_request):
        raise HTTPException(status_code=403, detail="Admin access required")

    client, store = _client(gate=deny)
    assert client.get(PATH).status_code == 403
    assert client.put(PATH, json={"ended_job_days": 30}).status_code == 403
    store.get_system_setting.assert_not_awaited()
    store.merge_system_setting.assert_not_awaited()
