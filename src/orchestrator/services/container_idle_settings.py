"""Settings for releasing idle container workspaces.

Each function reads ``os.environ`` on every call. The switch gates opening
episodes and starting releases; it never gates a wake or a restore. Turned
off, the next lifecycle tick ends the container idle episodes it opened.
"""

import os

DEFAULT_WAIT_MINUTES = 15
DEFAULT_MAX_PER_TICK = 3
DEFAULT_RESTORE_MAX_ATTEMPTS = 5


def _int_at_least(name: str, default: int, floor: int = 1) -> int:
    try:
        value = int(os.environ.get(name, "").strip())
    except ValueError:
        return default
    return value if value >= floor else default


def container_idle_release_enabled() -> bool:
    return (
        os.environ.get("CONTAINER_IDLE_RELEASE_ENABLED", "").strip().lower() == "true"
    )


def container_idle_wait_seconds() -> int:
    return (
        _int_at_least("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", DEFAULT_WAIT_MINUTES) * 60
    )


def container_idle_release_max_per_tick() -> int:
    return _int_at_least("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", DEFAULT_MAX_PER_TICK)


def container_restore_max_attempts() -> int:
    return _int_at_least("CONTAINER_RESTORE_MAX_ATTEMPTS", DEFAULT_RESTORE_MAX_ATTEMPTS)
