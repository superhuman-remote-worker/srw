"""When a job that is planned for later starts: reads the time, says it back.

A start time comes as text from a person's form, a script or a model, and is
read here only, so that every surface follows the same rules:

* a date and clock time (``2027-01-15T15:00``) in a named time zone, or a delay
  (``45m``, ``3h``, ``2d``), never both;
* nothing is guessed. A missing zone, an offset that contradicts the zone and a
  time the clock change skips are refused, with what to write instead;
* the answer repeats the stored time in words, with the weekday, so that nobody
  promises something that was not saved.

The arithmetic is Python's and never SQL's. No I/O: the caller passes the
current time.

Design: knowledge-base/knowledge/features/one_time_runs.md § Times.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone as _timezone
from functools import lru_cache
from zoneinfo import ZoneInfo, available_timezones

UTC = _timezone.utc
REFUSAL_PREFIX = "Not planned: "
#: A time this little in the past means "now": the request took a moment.
PAST_TOLERANCE = timedelta(minutes=2)
#: From here on a job is told that it started late.
LATE_AFTER = timedelta(minutes=5)

_LOCAL_TIME = re.compile(
    r"(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}(?::\d{2})?)(?:\.\d+)?"
    r"\s*(Z|z|[+-]\d{2}:?\d{2})?"
)
_DELAY_PART = re.compile(
    r"(\d+)\s*(w|weeks?|d|days?|h|hrs?|hours?|m|mins?|minutes?)(?![a-z])\s*(?:,|and)?\s*",
    re.IGNORECASE,
)
_HOW_TO_DELAY = "write it like 45m, 3h, 2d or 1h30m"
_HOW_TO_TIME = "write a date and a clock time like 2027-01-15T15:00"


class StartTimeError(ValueError):
    """The time cannot be planned. The text says why and what to write."""

    def __init__(self, reason: str):
        super().__init__(f"{REFUSAL_PREFIX}{reason}")


@dataclass(frozen=True)
class PlannedStart:
    """One start: the instant, and the clock time a person asked for.

    ``start_local`` is the clock time without a zone, empty for a delay. It is
    kept because the instant follows from it: a country may change its clock
    rules before the day comes.
    """

    start_at: datetime
    timezone: str
    start_local: datetime | None = None
    note: str = ""


@lru_cache(maxsize=1)
def _zones_by_lower_name() -> dict[str, str]:
    return {name.lower(): name for name in available_timezones()}


def check_timezone(name: str) -> str:
    """The zone's exact IANA name. ``ValueError`` for anything else.

    A place is needed (``Europe/Berlin``), or ``UTC``. Abbreviations and fixed
    offsets (``EST``, ``Etc/GMT-1``) exist in the database too, but they never
    change the clock, and the sign of ``Etc/GMT-1`` is the reverse of what it
    looks like.
    """
    wanted = str(name or "").strip()
    if wanted.lower() in {"utc", "etc/utc", "z"}:
        return "UTC"
    exact = _zones_by_lower_name().get(wanted.lower())
    if exact is None or "/" not in exact or exact.startswith("Etc/"):
        raise ValueError(
            f"{wanted!r} is not a time zone. Use the name of a place, like "
            "Europe/Berlin or America/New_York, or UTC"
        )
    return exact


def resolve_local(start_local: datetime, timezone: str) -> datetime:
    """The instant of a clock time. The first one when the time exists twice."""
    return start_local.replace(tzinfo=ZoneInfo(timezone), fold=0).astimezone(UTC)


def _offset_text(offset: timedelta | None) -> str:
    minutes = int((offset or timedelta()).total_seconds() // 60)
    hours, rest = divmod(abs(minutes), 60)
    return f"UTC{'-' if minutes < 0 else '+'}{hours}" + (f":{rest:02d}" if rest else "")


def say_time(instant: datetime, timezone: str) -> str:
    """``Friday, 15 January 2027 at 15:00 (Europe/Berlin, UTC+1)``."""
    local = instant.astimezone(ZoneInfo(timezone))
    zone = (
        "UTC" if timezone == "UTC" else f"{timezone}, {_offset_text(local.utcoffset())}"
    )
    return f"{local:%A}, {local.day} {local:%B %Y} at {local:%H:%M} ({zone})"


def say_duration(span: timedelta) -> str:
    """The two largest units of a duration: ``1 day 4 hours``."""
    minutes = int(span.total_seconds() // 60)
    days, minutes = divmod(minutes, 24 * 60)
    hours, minutes = divmod(minutes, 60)
    parts = [
        f"{count} {unit}{'' if count == 1 else 's'}"
        for count, unit in ((days, "day"), (hours, "hour"), (minutes, "minute"))
        if count
    ]
    return " ".join(parts[:2]) or "less than a minute"


def _read_zone(timezone: str | None, default_timezone: str | None) -> str | None:
    chosen = (timezone or "").strip() or (default_timezone or "").strip()
    if not chosen:
        return None
    try:
        return check_timezone(chosen)
    except ValueError as exc:
        raise StartTimeError(f"{exc}.") from None


def _read_delay(text: str) -> tuple[int, timedelta]:
    """``(days, rest)``: days keep the clock time, the rest is elapsed time."""
    days, rest, position = 0, timedelta(), 0
    text = text.strip()
    if text.lower().startswith("in "):
        text = text[3:].lstrip()
    while position < len(text):
        part = _DELAY_PART.match(text, position)
        if part is None:
            break
        count, unit = int(part[1]), part[2][0].lower()
        try:
            if unit == "w":
                days += 7 * count
            elif unit == "d":
                days += count
            elif unit == "h":
                rest += timedelta(hours=count)
            else:
                rest += timedelta(minutes=count)
        except OverflowError:
            raise StartTimeError(f"start_in {text!r} is too far away.") from None
        position = part.end()
    if not text or position < len(text):
        raise StartTimeError(f"start_in {text!r} cannot be read; {_HOW_TO_DELAY}.")
    if not days and not rest:
        raise StartTimeError("start_in is zero. Start the job now instead.")
    return days, rest


def _plan_delay(text: str, zone: str, now: datetime) -> PlannedStart:
    days, rest = _read_delay(text)
    try:
        start = now
        if days:
            local = now.astimezone(ZoneInfo(zone)).replace(tzinfo=None)
            start = resolve_local(local + timedelta(days=days), zone)
        start = start + rest
        if start.second or start.microsecond:
            start = start.replace(second=0, microsecond=0) + timedelta(minutes=1)
    except (OverflowError, ValueError):
        raise StartTimeError(f"start_in {text!r} is too far away.") from None
    return PlannedStart(start.astimezone(UTC), zone)


def _plan_clock_time(text: str, zone: str | None, now: datetime) -> PlannedStart:
    match = _LOCAL_TIME.fullmatch(text.strip())
    if match is None:
        raise StartTimeError(f"start_at {text!r} cannot be read; {_HOW_TO_TIME}.")
    try:
        local = datetime.fromisoformat(f"{match[1]}T{match[2]}")
    except ValueError:
        raise StartTimeError(f"start_at {text!r} is not a real date or time.") from None
    if zone is None:
        raise StartTimeError(
            "it is not known which time zone the time is in. Pass timezone with "
            "the name of a place, like Europe/Berlin, or UTC."
        )

    place = ZoneInfo(zone)
    first = local.replace(tzinfo=place, fold=0)
    second = local.replace(tzinfo=place, fold=1)
    shown = f"{local:%Y-%m-%dT%H:%M}"
    try:
        there = first.astimezone(UTC).astimezone(place)
        twice = first.utcoffset() != second.utcoffset()
        if twice and there.replace(tzinfo=None) != local:
            raise StartTimeError(
                f"{shown} does not exist in {zone}: the clocks go forward then. "
                f"The same moment is called {there:%Y-%m-%dT%H:%M} on the new clock."
            )
        chosen, note = first, ""
        if match[3]:
            try:
                offset = datetime.fromisoformat(
                    f"{match[1]}T{match[2]}{match[3].upper()}"
                ).utcoffset()
            except ValueError:
                raise StartTimeError(
                    f"start_at ends in {match[3]}, which is no offset. Send {shown} "
                    f"for {local:%H:%M} in {zone}."
                ) from None
            if twice and offset == second.utcoffset():
                chosen = second
            elif offset != first.utcoffset():
                meant = local.replace(tzinfo=_timezone(offset or timedelta()))
                raise StartTimeError(
                    f"start_at ends in {match[3]}, which does not fit {zone} "
                    f"({_offset_text(first.utcoffset())} on that day). For "
                    f"{local:%H:%M} in {zone} send {shown} without {match[3]}. If "
                    f"{match[3]} is right, send "
                    f"{meant.astimezone(place):%Y-%m-%dT%H:%M}, the same moment "
                    f"in {zone}."
                )
        if twice:
            which = "first" if chosen is first else "second"
            note = (
                f"The clocks go back that night, so {local:%H:%M} comes twice; "
                f"this is the {which} one."
            )
        start = chosen.astimezone(UTC)
    except OverflowError:
        raise StartTimeError(f"start_at {text!r} is too far away.") from None

    if start < now:
        if now - start > PAST_TOLERANCE:
            raise StartTimeError(
                f"{shown} is in the past. It is now {say_time(now, zone)}."
            )
        return PlannedStart(now.astimezone(UTC), zone)
    # The second of two equal clock times is not what resolve_local gives, so
    # only its instant is kept.
    return PlannedStart(start, zone, local if chosen is first else None, note)


def read_start(
    *,
    start_at: str | None,
    start_in: str | None,
    timezone: str | None,
    default_timezone: str | None,
    now: datetime,
) -> PlannedStart:
    """The planned start of a request, or :class:`StartTimeError`.

    ``timezone`` is the request's own, ``default_timezone`` the person's.
    """
    clock_time, delay = (start_at or "").strip(), (start_in or "").strip()
    if clock_time and delay:
        raise StartTimeError("give start_at or start_in, not both.")
    if not clock_time and not delay:
        raise StartTimeError(
            f"the start time is missing. For start_at, {_HOW_TO_TIME}; for "
            f"start_in, {_HOW_TO_DELAY}."
        )
    zone = _read_zone(timezone, default_timezone)
    if delay:
        # A delay needs no zone to be exact; the answer then says UTC.
        return _plan_delay(delay, zone or "UTC", now)
    return _plan_clock_time(clock_time, zone, now)


def say_planned(planned: PlannedStart, now: datetime) -> str:
    """``Runs once on Friday, 15 January 2027 at 15:00 (…), in 1 day 4 hours.``"""
    wait = planned.start_at - now
    when = (
        f"in {say_duration(wait)}" if wait >= timedelta(minutes=1) else "that is, now"
    )
    text = f"Runs once on {say_time(planned.start_at, planned.timezone)}, {when}."
    return f"{text} {planned.note}" if planned.note else text


def tell_job(planned_for: datetime, timezone: str, started: datetime) -> str:
    """What the job itself is told about its start."""
    text = f"This job was planned to start on {say_time(planned_for, timezone)}."
    late = started - planned_for
    if late > LATE_AFTER:
        text += (
            f" It started {say_duration(late)} late, on "
            f"{say_time(started, timezone)}. Take that into account where the "
            "time matters."
        )
    return text


__all__ = [
    "LATE_AFTER",
    "PlannedStart",
    "REFUSAL_PREFIX",
    "StartTimeError",
    "check_timezone",
    "read_start",
    "resolve_local",
    "say_duration",
    "say_planned",
    "say_time",
    "tell_job",
]
