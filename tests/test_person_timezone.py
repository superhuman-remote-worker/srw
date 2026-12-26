"""A person's time zone: stored, delivered with the work, shown in the prompt."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from orchestrator.routers.preferences import UserSettingsUpdate
from orchestrator.services import person_timezone
from shared.runtime.core import loader

BERLIN = "Europe/Berlin"


class _HalfPastMidnightInBerlin(datetime):
    @classmethod
    def now(cls, tz=None):
        return datetime(2027, 1, 14, 23, 30, tzinfo=timezone.utc).astimezone(tz)


class TestTheDateLine:
    def test_is_the_persons_day(self, monkeypatch):
        monkeypatch.setattr(loader, "datetime", _HalfPastMidnightInBerlin)
        assert loader.current_date_line() == (
            "Current date: 2027-01-14 (Thursday, UTC)"
        )
        assert loader.current_date_line(BERLIN) == (
            "Current date: 2027-01-15 (Friday, Europe/Berlin)"
        )

    def test_an_unknown_zone_is_utc_and_no_error(self):
        assert loader.current_date_line("Mars/Olympus") == loader.current_date_line()

    def test_a_line_is_rewritten_in_place(self, monkeypatch):
        monkeypatch.setattr(loader, "datetime", _HalfPastMidnightInBerlin)
        prompt = loader.with_current_date("You are a worker.") + "\n\nThe tail."
        dated = loader.with_current_date(prompt, BERLIN)
        assert dated == (
            "You are a worker.\n\nCurrent date: 2027-01-15 (Friday, Europe/Berlin)"
            "\n\nThe tail."
        )
        assert loader.with_current_date(dated, BERLIN) is dated

    @pytest.mark.parametrize(
        "extra, zone",
        [({"timezone": BERLIN}, BERLIN), ({}, None), ({"timezone": 3}, None)],
    )
    def test_the_zone_comes_from_the_delivered_config(self, extra, zone):
        assert loader.config_timezone(SimpleNamespace(extra=extra)) == zone

    def test_a_config_without_extra(self):
        assert loader.config_timezone(SimpleNamespace()) is None

    def test_a_child_gets_its_parents_zone(self):
        from agent.subagents.child import _apply_parent_timezone

        child = SimpleNamespace(extra={})
        _apply_parent_timezone(child, SimpleNamespace(config={"timezone": BERLIN}))
        assert loader.config_timezone(child) == BERLIN
        other = SimpleNamespace(extra={})
        _apply_parent_timezone(other, SimpleNamespace(config=None))
        assert other.extra == {}


class TestDelivery:
    @staticmethod
    def store(settings):
        return SimpleNamespace(get_user_settings=AsyncMock(return_value=settings))

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "settings, zone",
        [
            ({"timezone": BERLIN}, BERLIN),
            ({}, None),
            (None, None),
            ({"timezone": "EST"}, None),
        ],
    )
    async def test_reads_the_setting(self, settings, zone):
        store = self.store(settings)
        assert await person_timezone.delivered_timezone(store, "u") == zone

    @pytest.mark.asyncio
    async def test_no_person_and_a_failed_read_are_no_zone(self):
        store = self.store({"timezone": BERLIN})
        assert await person_timezone.delivered_timezone(store, None) is None
        store.get_user_settings.side_effect = OSError("away")
        assert await person_timezone.delivered_timezone(store, "u") is None

    def test_is_written_like_the_network(self):
        write = person_timezone.with_delivered_timezone
        blob = {"agent": {"llm": {}}, "tools": {}}
        resolved, override = write(blob, None, BERLIN)
        assert resolved == {"agent": {"llm": {}, "timezone": BERLIN}, "tools": {}}
        assert override is None and "timezone" not in blob["agent"]
        assert write(None, {"a": 1}, BERLIN) == (None, {"a": 1, "timezone": BERLIN})
        assert write(None, None, BERLIN) == (None, {"timezone": BERLIN})

    def test_without_a_zone_nothing_is_copied(self):
        blob, override = {"agent": {}}, {"a": 1}
        resolved, same = person_timezone.with_delivered_timezone(blob, override, None)
        assert resolved is blob and same is override


class TestThePreference:
    def test_is_checked_and_spelled_right(self):
        assert UserSettingsUpdate(timezone="europe/berlin").timezone == BERLIN
        assert UserSettingsUpdate(timezone=None).timezone is None
        for wrong in ("EST", "", "Berlin"):
            with pytest.raises(ValidationError, match="Europe/Berlin"):
                UserSettingsUpdate(timezone=wrong)
