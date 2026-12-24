"""Whole-number settings of the background loops, read from the environment."""

import logging
import os

logger = logging.getLogger(__name__)


def env_int(name: str, default: int) -> int:
    """``name`` as an int; ``default``, with a warning, for a malformed value.

    A loop that raises on a malformed interval ends before its first tick, and
    a leader-gated one is started again every second.
    """
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        return int(raw)
    except ValueError:
        logger.warning("%s=%r is not a whole number; using %d", name, raw, default)
        return default
