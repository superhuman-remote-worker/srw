import pytest

from orchestrator.services.container_idle_settings import (
    container_idle_release_enabled,
    container_idle_release_max_per_tick,
    container_idle_wait_seconds,
    container_restore_max_attempts,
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


@pytest.mark.parametrize("value", ["0", "-5", "abc", ""])
def test_invalid_wait_uses_the_default(monkeypatch, value):
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", value)
    assert container_idle_wait_seconds() == 900


def test_per_tick_and_attempt_defaults(monkeypatch):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", raising=False)
    monkeypatch.delenv("CONTAINER_RESTORE_MAX_ATTEMPTS", raising=False)
    assert container_idle_release_max_per_tick() == 3
    assert container_restore_max_attempts() == 5
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "0")
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "0")
    assert container_idle_release_max_per_tick() == 3
    assert container_restore_max_attempts() == 5
