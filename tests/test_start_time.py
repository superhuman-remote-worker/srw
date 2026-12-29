"""``shared.start_time``: how a planned start is read and said back."""

from datetime import datetime, timedelta, timezone

import zoneinfo
from pathlib import Path

import pytest

from shared import start_time
from shared.start_time import (
    PlannedStart,
    StartTimeError,
    check_timezone,
    read_start,
    resolve_local,
    say_duration,
    say_planned,
    tell_job,
)

UTC = timezone.utc
BERLIN = "Europe/Berlin"
# Thursday, 14 January 2027, 10:05:30 in Berlin.
NOW = datetime(2027, 1, 14, 9, 5, 30, tzinfo=UTC)


def plan(start_at=None, start_in=None, timezone=None, default=BERLIN, now=NOW):
    return read_start(
        start_at=start_at,
        start_in=start_in,
        timezone=timezone,
        default_timezone=default,
        now=now,
    )


def refusal(**kwargs) -> str:
    with pytest.raises(StartTimeError) as caught:
        plan(**kwargs)
    assert str(caught.value).startswith("Not planned: ")
    return str(caught.value)


class TestClockTime:
    def test_is_read_in_the_persons_zone(self):
        planned = plan("2027-01-15T15:00")
        assert planned == PlannedStart(
            datetime(2027, 1, 15, 14, tzinfo=UTC), BERLIN, datetime(2027, 1, 15, 15)
        )
        assert say_planned(planned, NOW) == (
            "Runs once on Friday, 15 January 2027 at 15:00 (Europe/Berlin, UTC+1), "
            "in 1 day 4 hours."
        )

    @pytest.mark.parametrize(
        "zone, expected, offset",
        [
            ("America/New_York", datetime(2027, 1, 15, 20, tzinfo=UTC), "UTC-5"),
            ("Asia/Kolkata", datetime(2027, 1, 15, 9, 30, tzinfo=UTC), "UTC+5:30"),
            ("Pacific/Kiritimati", datetime(2027, 1, 15, 1, tzinfo=UTC), "UTC+14"),
        ],
    )
    def test_the_requests_zone_wins(self, zone, expected, offset):
        planned = plan("2027-01-15T15:00", timezone=zone)
        assert (planned.start_at, planned.timezone) == (expected, zone)
        assert f"at 15:00 ({zone}, {offset})" in say_planned(planned, NOW)

    @pytest.mark.parametrize(
        "text", ["2027-01-15 15:00", "2027-01-15T15:00:00", " 2027-01-15T15:00:00.000 "]
    )
    def test_other_ways_to_write_it(self, text):
        assert plan(text).start_at == datetime(2027, 1, 15, 14, tzinfo=UTC)

    @pytest.mark.parametrize(
        "text",
        [
            "2027-01-15",
            "15:00",
            "tomorrow at nine",
            "15.01.2027 15:00",
            "2027-1-5T9:00",
        ],
    )
    def test_what_is_no_date_with_a_clock_time_is_refused(self, text):
        assert "2027-01-15T15:00" in refusal(start_at=text)

    @pytest.mark.parametrize("text", ["2027-02-30T15:00", "2027-01-15T25:00"])
    def test_a_date_that_does_not_exist(self, text):
        assert "not a real date" in refusal(start_at=text)

    def test_without_any_zone_nothing_is_guessed(self):
        text = refusal(start_at="2027-01-15T15:00", default=None)
        assert "time zone" in text and "Europe/Berlin" in text
        # An offset does not name the zone either: a model adds Z out of habit.
        assert "time zone" in refusal(start_at="2027-01-15T15:00Z", default=None)

    def test_an_offset_that_fits_is_accepted(self):
        assert plan("2027-01-15T15:00+01:00") == plan("2027-01-15T15:00")
        assert plan("2027-01-15T15:00Z", timezone="UTC").start_at.hour == 15

    def test_an_offset_that_does_not_fit_names_both_corrections(self):
        text = refusal(start_at="2027-01-15T15:00Z")
        assert "send 2027-01-15T15:00 without Z" in text
        assert "send 2027-01-15T16:00, the same moment in Europe/Berlin" in text
        # Both corrections can be sent as they are.
        assert plan("2027-01-15T16:00").start_at.hour == 15

    def test_far_in_the_future_is_fine_and_the_end_of_the_calendar_is_not(self):
        assert plan("2046-01-15T15:00").start_at.year == 2046
        assert "too far" in refusal(
            start_at="9999-12-31T23:59", timezone="America/New_York"
        )


class TestThePast:
    def test_a_moment_ago_means_now(self):
        planned = plan("2027-01-14T10:04")
        assert planned == PlannedStart(NOW, BERLIN)
        assert say_planned(planned, NOW).endswith("that is, now.")

    def test_longer_ago_is_refused_with_the_current_time(self):
        text = refusal(start_at="2027-01-14T10:03")
        assert "in the past" in text
        assert "Thursday, 14 January 2027 at 10:05 (Europe/Berlin, UTC+1)" in text


class TestClockChange:
    # Berlin 2027: forward on 28 March at 02:00, back on 31 October at 03:00.
    def test_a_time_that_is_skipped(self):
        text = refusal(start_at="2027-03-28T02:30")
        assert "does not exist in Europe/Berlin" in text
        assert "2027-03-28T03:30" in text
        assert plan("2027-03-28T03:30").start_at == datetime(
            2027, 3, 28, 1, 30, tzinfo=UTC
        )

    def test_a_time_that_comes_twice_is_the_first_one(self):
        planned = plan("2027-10-31T02:30")
        assert planned.start_at == datetime(2027, 10, 31, 0, 30, tzinfo=UTC)
        assert "comes twice; this is the first one" in say_planned(planned, NOW)

    def test_the_offset_chooses_the_second_one(self):
        planned = plan("2027-10-31T02:30+01:00")
        assert planned.start_at == datetime(2027, 10, 31, 1, 30, tzinfo=UTC)
        assert "second one" in planned.note
        # Worked out again from its clock time it would become the first.
        assert planned.start_local is None

    def test_the_other_half_of_the_world(self):
        # New York goes forward on 14 March 2027.
        assert "does not exist in America/New_York" in refusal(
            start_at="2027-03-14T02:30", timezone="America/New_York"
        )

    def test_the_instant_follows_from_the_clock_time(self):
        for text in ("2027-01-15T15:00", "2027-07-15T15:00", "2027-10-31T02:30"):
            planned = plan(text)
            assert resolve_local(planned.start_local, BERLIN) == planned.start_at


class TestDelay:
    @pytest.mark.parametrize(
        "text, expected",
        [
            ("45m", datetime(2027, 1, 14, 9, 51, tzinfo=UTC)),
            ("3h", datetime(2027, 1, 14, 12, 6, tzinfo=UTC)),
            ("1h30m", datetime(2027, 1, 14, 10, 36, tzinfo=UTC)),
            ("in 3 hours", datetime(2027, 1, 14, 12, 6, tzinfo=UTC)),
            ("2 days and 4 hours", datetime(2027, 1, 16, 13, 6, tzinfo=UTC)),
            ("1w", datetime(2027, 1, 21, 9, 6, tzinfo=UTC)),
        ],
    )
    def test_is_rounded_up_to_the_minute(self, text, expected):
        planned = plan(start_in=text)
        assert planned == PlannedStart(expected, BERLIN)

    def test_a_full_minute_stays(self):
        now = NOW.replace(second=0)
        assert plan(start_in="1h", now=now).start_at == now + timedelta(hours=1)

    def test_days_keep_the_clock_time_and_hours_are_elapsed_time(self):
        # Saturday, 27 March 2027, 12:00 in Berlin; the clocks change that night.
        now = datetime(2027, 3, 27, 11, tzinfo=UTC)
        assert plan(start_in="1d", now=now).start_at == now + timedelta(hours=23)
        assert plan(start_in="24h", now=now).start_at == now + timedelta(hours=24)

    def test_works_without_a_zone_and_says_utc(self):
        planned = plan(start_in="2d", default=None)
        assert planned.timezone == "UTC"
        assert "at 09:06 (UTC), in 2 days" in say_planned(planned, NOW)

    @pytest.mark.parametrize("text", ["soon", "3", "3x", "-3h", "3h later", "1.5h"])
    def test_what_cannot_be_read(self, text):
        assert "45m, 3h, 2d" in refusal(start_in=text)

    @pytest.mark.parametrize("text", ["9999999d", "99999999999999999999h"])
    def test_beyond_the_calendar(self, text):
        assert "too far away" in refusal(start_in=text)

    def test_zero(self):
        assert "zero" in refusal(start_in="0m")


def test_exactly_one_of_the_two():
    assert "not both" in refusal(start_at="2027-01-15T15:00", start_in="3h")
    assert "missing" in refusal()
    assert "missing" in refusal(start_at="  ", start_in="")


class TestZoneNames:
    @pytest.mark.parametrize(
        "name, exact",
        [
            ("Europe/Berlin", "Europe/Berlin"),
            ("europe/berlin", "Europe/Berlin"),
            ("utc", "UTC"),
            ("Etc/UTC", "UTC"),
        ],
    )
    def test_places(self, name, exact):
        assert check_timezone(name) == exact

    @pytest.mark.parametrize(
        "name",
        ["EST", "CET", "GMT", "Etc/GMT-1", "+01:00", "Berlin", "", "../etc/passwd"],
    )
    def test_what_is_no_place(self, name):
        with pytest.raises(ValueError, match="Europe/Berlin"):
            check_timezone(name)

    def test_a_wrong_zone_is_a_refusal(self):
        assert "'EST' is not a time zone" in refusal(
            start_at="2027-01-15T15:00", timezone="EST"
        )


class TestWhatTheJobIsTold:
    PLANNED = datetime(2027, 1, 15, 14, tzinfo=UTC)

    def test_on_time(self):
        assert tell_job(self.PLANNED, BERLIN, self.PLANNED + timedelta(minutes=4)) == (
            "This job was planned to start on Friday, 15 January 2027 at 15:00 "
            "(Europe/Berlin, UTC+1)."
        )

    def test_late(self):
        text = tell_job(self.PLANNED, BERLIN, self.PLANNED + timedelta(days=3, hours=2))
        assert "3 days 2 hours late, on Monday, 18 January 2027 at 17:00" in text


@pytest.mark.parametrize(
    "span, text",
    [
        (timedelta(seconds=30), "less than a minute"),
        (timedelta(minutes=1), "1 minute"),
        (timedelta(hours=1, minutes=5), "1 hour 5 minutes"),
        (timedelta(days=2, minutes=5), "2 days 5 minutes"),
        (timedelta(days=2, hours=3, minutes=5), "2 days 3 hours"),
    ],
)
def test_durations(span, text):
    assert say_duration(span) == text


@pytest.mark.parametrize("offset", ["+24:00", "-99:00"])
def test_an_impossible_offset_is_refused(offset):
    with pytest.raises(StartTimeError, match="no offset. Send 2027-01-15T15:00 for"):
        plan(f"2027-01-15T15:00{offset}")


class TestTheNamesBrowsersReport:
    """Chrome still says Asia/Calcutta, and the base image of the server has only
    the present names. The ``tzdata`` package has both."""

    @pytest.fixture(autouse=True)
    def _only_the_package(self):
        def forget():
            zoneinfo.ZoneInfo.clear_cache()
            start_time._zones_by_lower_name.cache_clear()

        zoneinfo.reset_tzpath(to=[])
        forget()
        yield
        zoneinfo.reset_tzpath()
        forget()

    @pytest.mark.parametrize(
        "name, offset",
        [
            ("Asia/Calcutta", "UTC+5:30"),
            ("Asia/Kolkata", "UTC+5:30"),
            ("Asia/Katmandu", "UTC+5:45"),
            ("Asia/Saigon", "UTC+7"),
            ("Europe/Kiev", "UTC+2"),
            ("America/Buenos_Aires", "UTC-3"),
        ],
    )
    def test_they_are_time_zones(self, name, offset):
        assert check_timezone(name) == name
        planned = plan("2027-01-15T15:00", default=name)
        assert f"at 15:00 ({name}, {offset})" in say_planned(planned, NOW)

    def test_the_server_image_installs_the_package(self):
        locks = Path(__file__).parents[1] / "requirements" / "locks"
        assert "\ntzdata==" in (locks / "orchestrator-py311.txt").read_text()
