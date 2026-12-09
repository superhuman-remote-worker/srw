"""Settings for releasing idle container workspaces.

Each function reads ``os.environ`` on every call. The switch gates opening
episodes and starting releases; it never gates a wake or a restore. Turned
off, the next lifecycle tick ends the container idle episodes it opened.
"""

import os

DEFAULT_WAIT_MINUTES = 15
DEFAULT_MAX_PER_TICK = 3
DEFAULT_RESTORE_MAX_ATTEMPTS = 5
DEFAULT_RELEASE_MAX_FAILURES = 5
DEFAULT_RESTORE_START_DEADLINE_SECONDS = 900
# Ten years. A larger wait would overflow where it becomes a duration.
CONTAINER_IDLE_WAIT_MAX_MINUTES = 5_256_000


def _int_at_least(name: str, default: int, floor: int = 1) -> int:
    """The whole number in ``name``, in any notation; ``default`` otherwise.

    Helm renders a large number as ``1e+06``, so an integral value in float
    notation counts. A fraction, text, an empty value, infinity, NaN or a
    value below ``floor`` gives ``default``.
    """
    raw = os.environ.get(name, "").strip()
    try:
        value = int(raw)
    except ValueError:
        try:
            number = float(raw)
        except ValueError:
            return default
        if not number.is_integer():
            return default
        value = int(number)
    return value if value >= floor else default


def container_idle_release_enabled() -> bool:
    return (
        os.environ.get("CONTAINER_IDLE_RELEASE_ENABLED", "").strip().lower() == "true"
    )


def container_idle_wait_seconds() -> int:
    minutes = _int_at_least("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", DEFAULT_WAIT_MINUTES)
    return min(minutes, CONTAINER_IDLE_WAIT_MAX_MINUTES) * 60


def container_idle_release_max_per_tick() -> int:
    return _int_at_least("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", DEFAULT_MAX_PER_TICK)


def container_restore_max_attempts() -> int:
    return _int_at_least("CONTAINER_RESTORE_MAX_ATTEMPTS", DEFAULT_RESTORE_MAX_ATTEMPTS)


def container_idle_release_max_failures() -> int:
    """How many passes of a Session's idle release may fail after its point
    of no return before the release is held (tried once per wait period)."""
    return _int_at_least(
        "CONTAINER_IDLE_RELEASE_MAX_FAILURES", DEFAULT_RELEASE_MAX_FAILURES
    )


def container_restore_start_deadline_seconds() -> int:
    """How long a restored workspace's new Pod may take to become ready,
    counted from the latest of its restore reservation's first write, the
    issue of its Pod's creation and its settlement, in the database's time.

    ``CONTAINER_RESTORE_START_DEADLINE_SECONDS``: 900 when unset; a value
    below 180 (the creation's own 120-second wait for a Ready Pod and its
    30-second SSH check fit under it) or one that cannot be read gives 900.
    Read whether or not idle release is on: every restore has a deadline.
    """
    return _int_at_least(
        "CONTAINER_RESTORE_START_DEADLINE_SECONDS",
        DEFAULT_RESTORE_START_DEADLINE_SECONDS,
        floor=180,
    )
