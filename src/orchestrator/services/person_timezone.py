"""The time zone of the person who works with SRW.

Stored as ``users.settings.timezone`` (an IANA name). The Cockpit fills it from
the browser, a person can change it in the settings. Two things read it: the
start time of a planned job, and the date line in an agent's prompt.
"""

from __future__ import annotations

import logging
from typing import Any

from shared.runtime.core.loader import TIMEZONE_CONFIG_KEY
from shared.start_time import check_timezone

logger = logging.getLogger(__name__)

TIMEZONE_SETTING = "timezone"


async def person_timezone(store: Any, user_id: Any) -> str | None:
    """The person's stored time zone, ``None`` when there is none."""
    if not user_id:
        return None
    settings = await store.get_user_settings(str(user_id)) or {}
    name = settings.get(TIMEZONE_SETTING)
    if not isinstance(name, str) or not name:
        return None
    try:
        return check_timezone(name)
    except ValueError:
        logger.warning("User %s has an unknown time zone stored", user_id)
        return None


async def delivered_timezone(store: Any, user_id: Any) -> str | None:
    """:func:`person_timezone` for a delivery, read next to the network.

    The date line is no reason to refuse a delivery, so a failed read counts
    as no zone.
    """
    try:
        return await person_timezone(store, user_id)
    except Exception:
        logger.warning("Time zone of user %s unreadable", user_id, exc_info=True)
        return None


def with_delivered_timezone(
    resolved_config: dict | None, config_override: dict | None, zone: str | None
) -> tuple[dict | None, dict | None]:
    """Write the person's zone into what an agent is handed, at the places of
    ``manifest_execution_snapshot.with_delivered_network``. Without a stored
    zone both stay as they are, and so does the prompt.
    """
    if zone is None:
        return resolved_config, config_override
    if resolved_config is not None:
        agent = {**(resolved_config.get("agent") or {}), TIMEZONE_CONFIG_KEY: zone}
        resolved_config = {**resolved_config, "agent": agent}
    if config_override is not None or resolved_config is None:
        config_override = {**(config_override or {}), TIMEZONE_CONFIG_KEY: zone}
    return resolved_config, config_override
