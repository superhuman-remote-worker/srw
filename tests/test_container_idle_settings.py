import pytest

from orchestrator.services.container_idle_settings import (
    CONTAINER_IDLE_WAIT_MAX_MINUTES,
    DEFAULT_RELEASE_MAX_FAILURES,
    DEFAULT_RESTORE_START_DEADLINE_SECONDS,
    container_idle_release_enabled,
    container_idle_release_max_failures,
    container_idle_release_max_per_tick,
    container_idle_wait_seconds,
    container_restore_max_attempts,
    container_restore_start_deadline_seconds,
)


def test_switch_defaults_to_off(monkeypatch):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED", raising=False)
    assert container_idle_release_enabled() is False
    for value, expected in [
        ("true", True),
        ("TRUE", True),
        ("1", False),
        ("yes", False),
    ]:
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", value)
        assert container_idle_release_enabled() is expected


def test_wait_defaults_to_fifteen_minutes(monkeypatch):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    assert container_idle_wait_seconds() == 900
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", "3")
    assert container_idle_wait_seconds() == 180


@pytest.mark.parametrize("value", ["0", "-5", "abc", "", "2.5", "inf", "nan"])
def test_invalid_wait_uses_the_default(monkeypatch, value):
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", value)
    assert container_idle_wait_seconds() == 900


@pytest.mark.parametrize(
    ("value", "seconds"),
    [("1e+06", 60_000_000), ("3.0", 180), (" 3 ", 180)],
)
def test_an_integral_wait_in_any_notation_is_kept(monkeypatch, value, seconds):
    # Helm renders a large waitMinutes as "1e+06"; falling back to 15 minutes
    # would release far earlier than the operator asked for.
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", value)
    assert container_idle_wait_seconds() == seconds


def test_per_tick_and_attempt_defaults(monkeypatch):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", raising=False)
    monkeypatch.delenv("CONTAINER_RESTORE_MAX_ATTEMPTS", raising=False)
    assert container_idle_release_max_per_tick() == 3
    assert container_restore_max_attempts() == 5
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "0")
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "0")
    assert container_idle_release_max_per_tick() == 3
    assert container_restore_max_attempts() == 5


def test_the_other_integer_settings_read_the_same_way(monkeypatch):
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "1e+01")
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "7.0")
    assert container_idle_release_max_per_tick() == 10
    assert container_restore_max_attempts() == 7
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "2.5")
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "0.0")
    assert container_idle_release_max_per_tick() == 3
    assert container_restore_max_attempts() == 5


def test_failures_past_the_mark_default_to_five(monkeypatch):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_MAX_FAILURES", raising=False)
    assert DEFAULT_RELEASE_MAX_FAILURES == 5
    assert container_idle_release_max_failures() == 5
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_FAILURES", "7")
    assert container_idle_release_max_failures() == 7


@pytest.mark.parametrize("value", ["0", "x", ""])
def test_an_invalid_failure_bound_uses_the_default(monkeypatch, value):
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_FAILURES", value)
    assert container_idle_release_max_failures() == 5


def test_a_huge_wait_is_capped(monkeypatch):
    assert CONTAINER_IDLE_WAIT_MAX_MINUTES == 5_256_000
    for value in ("1e30", "99999999", "5256001", "5256000"):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", value)
        assert container_idle_wait_seconds() == 5_256_000 * 60
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", "3")
    assert container_idle_wait_seconds() == 180


DEADLINE = "CONTAINER_RESTORE_START_DEADLINE_SECONDS"


def test_the_restore_start_deadline_defaults_to_fifteen_minutes(monkeypatch):
    monkeypatch.delenv(DEADLINE, raising=False)
    assert DEFAULT_RESTORE_START_DEADLINE_SECONDS == 900
    assert container_restore_start_deadline_seconds() == 900
    monkeypatch.setenv(DEADLINE, "600")
    assert container_restore_start_deadline_seconds() == 600
    # The floor itself is kept.
    monkeypatch.setenv(DEADLINE, "180")
    assert container_restore_start_deadline_seconds() == 180


@pytest.mark.parametrize("value", ["100", "179", "0", "x", "", "2.5"])
def test_a_restore_start_deadline_below_its_floor_or_unreadable_is_the_default(
    monkeypatch, value
):
    # Below 180 s a Pod could be cut while the creation still waits for it.
    monkeypatch.setenv(DEADLINE, value)
    assert container_restore_start_deadline_seconds() == 900


@pytest.mark.parametrize("switch", [None, "false", "true"])
def test_the_restore_start_deadline_does_not_read_the_switch(monkeypatch, switch):
    if switch is None:
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED", raising=False)
    else:
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", switch)
    monkeypatch.setenv(DEADLINE, "600")
    assert container_restore_start_deadline_seconds() == 600
