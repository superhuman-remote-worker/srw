"""Which voices a talk on a line has; browser_live_talk.md §4.11 "Which voice
counts" and "When a voice fails".

A job or its automation may name a voice (:func:`usable_voice`). Beside those an
admin keeps two for the whole installation (Admin → Defaults, two rows of
``system_settings``):

- ``live_voice``, the primary voice: it speaks where neither the job nor its
  expert has a voice;
- ``live_voice_fallback``, the backup voice: it goes on when the voice of a talk
  fails, whoever chose that one.

Each names a model that hears and speaks (``{"model"}``) or a stored voice
(``{"expert"}``), and only one that everybody may use. A default that cannot
speak on a line is passed over there, as every other default is that its job
cannot use: the line keeps its own voice, and there is no backup.
"""

from __future__ import annotations

import logging
from dataclasses import replace
from typing import Any, Mapping

from orchestrator.services.live.gateway import VoiceGatewayClient
from orchestrator.services.live.instructions import is_gpt_live
from orchestrator.services.live.own_voices import ready_gateway
from orchestrator.services.live.store import LiveSessionStore
from orchestrator.services.live.voice_models import own_voice
from orchestrator.services.live.voices import (
    NamedVoice,
    VoiceRefused,
    called,
    check_engine,
    find_voice,
    known_as,
    named_voice,
)
from shared.runtime.core.model_access import MODEL_DENIED_KEY
from shared.runtime.live.live_block import Voice, has_stages

logger = logging.getLogger(__name__)

PRIMARY = "live_voice"
BACKUP = "live_voice_fallback"
DEFAULT_KINDS = (PRIMARY, BACKUP)
HELPED_DAYS = 7


async def usable_voice(
    db: Any,
    voice: Any,
    *,
    user_id: str | None,
    project_id: str | None,
    line_model: str,
    grants: Mapping[str, Any] | None,
    gateway: VoiceGatewayClient | None = None,
    from_page: bool = False,
) -> NamedVoice:
    """The voice a job names, if this user's job can speak with it on this
    line; :class:`VoiceRefused` otherwise. With ``gateway`` a voice of its own
    is refused too when the line's gateway cannot take one now. ``from_page``:
    SRW makes the talk itself (``voices.check_engine``)."""
    named = await find_voice(
        db, voice, user_id=user_id, project_ids=[project_id] if project_id else []
    )
    usable = await check_engine(
        db,
        named.voice.engine,
        label=named.label,
        line_model=line_model,
        grants=grants,
        from_page=from_page,
    )
    if usable.own is not None and gateway is not None:
        await ready_gateway(db, gateway, line_model=line_model, label=named.label)
    return replace(named, default_voice=usable.default_voice)


async def default_setting(db: Any, kind: str) -> dict[str, str]:
    """What an admin chose for one of the two: ``{"model"}``, ``{"expert"}`` or
    ``{}``."""
    row = await db.get_system_setting(f"llm.default_{kind}_model")
    value = (row or {}).get("value")
    if isinstance(value, str):
        value = {"model": value}
    value = value if isinstance(value, Mapping) else {}
    for key in ("expert", "model"):
        if isinstance(value.get(key), str) and value[key]:
            return {key: value[key]}
    return {}


async def open_voice(db: Any, setting: Mapping[str, str]) -> NamedVoice:
    """The voice of a setting, or :class:`VoiceRefused` when not everybody can
    speak with it: a system default is there for every job."""
    if "expert" in setting:
        try:
            row = await db.get_expert_by_id(setting["expert"])
        except ValueError:
            row = None  # the caller's text; a value that is no id names no voice
        if row is None:
            raise VoiceRefused("The voice does not exist")
        named = named_voice(row, called(known_as(row)))
        if not row.get("is_global"):
            raise VoiceRefused(
                f"{named.label} is not shared with everybody, so it can't be a "
                "system default"
            )
    else:
        model = setting["model"]
        row = await db.resolve_catalog_model(model, capability="live_voice")
        named = NamedVoice(
            voice=Voice({"model": model}),
            label=called(model),
            name=str((row or {}).get("display_label") or model),
        )
    # Nobody's list: every restricted model is on it.
    restricted = await db.list_denied_model_ids(user_id=None, project_ids=[])
    usable = await check_engine(
        db,
        named.voice.engine,
        label=named.label,
        line_model=None,
        grants={MODEL_DENIED_KEY: restricted},
        user="everybody, so the voice can't be a system default",
    )
    return replace(named, default_voice=usable.default_voice)


async def line_default(
    db: Any,
    kind: str,
    *,
    line_model: str,
    grants: Mapping[str, Any] | None,
    gateway: VoiceGatewayClient | None = None,
    from_page: bool = False,
) -> NamedVoice | None:
    """The default voice of this kind for a job on this line. ``None``: there is
    none. :class:`VoiceRefused`: there is one, and it cannot speak here."""
    setting = await default_setting(db, kind)
    if not setting:
        return None
    usable = await usable_voice(
        db,
        await open_voice(db, setting),
        user_id=None,
        project_id=None,
        line_model=line_model,
        grants=grants,
        gateway=gateway,
        from_page=from_page,
    )
    return replace(usable, default=True)


async def primary_voice(
    db: Any,
    *,
    line_model: str,
    grants: Mapping[str, Any] | None,
    gateway: VoiceGatewayClient | None = None,
    from_page: bool = False,
) -> NamedVoice | None:
    """The voice for a job that has none, or ``None``: the line's model speaks."""
    try:
        primary = await line_default(
            db,
            PRIMARY,
            line_model=line_model,
            grants=grants,
            gateway=gateway,
            from_page=from_page,
        )
    except VoiceRefused as exc:
        logger.info("The primary voice is passed over on this line: %s", exc)
        return None
    if primary is None:
        return None
    model = primary.voice.engine.get("model")
    if primary.voice == Voice({"model": model}) and (
        model == line_model
        or (not from_page and is_gpt_live(model) and is_gpt_live(line_model))
    ):
        # The line's own model, which every call on a GPT-Live line keeps: nothing
        # would change but the voice's name that an expert may have for it.
        return None
    return replace(primary, voice=replace(primary.voice, primary=True))


async def backup_voice(
    db: Any,
    *,
    line_model: str,
    grants: Mapping[str, Any] | None,
    gateway: VoiceGatewayClient | None = None,
    from_page: bool = False,
) -> tuple[NamedVoice | None, str | None]:
    """``(the voice that goes on when another one fails, why it cannot)``; both
    are ``None`` in an installation without one."""
    try:
        backup = await line_default(
            db,
            BACKUP,
            line_model=line_model,
            grants=grants,
            gateway=gateway,
            from_page=from_page,
        )
        if backup is not None and has_stages(backup.voice.engine):
            # With every default, as the job freezes the voice it has.
            own = await own_voice(
                db, backup.voice.engine, label=backup.label, grants=grants
            )
            backup = replace(backup, voice=replace(backup.voice, engine=own.engine))
    except VoiceRefused as exc:
        logger.info("There is no backup voice on this line: %s", exc)
        return None, str(exc)
    return backup, None


async def default_voices(db: Any) -> dict[str, Any]:
    """What Admin → Defaults shows of the two: who speaks, why one cannot, and
    in how many talks of the last seven days the backup had to go on."""
    shown: dict[str, Any] = {}
    for kind in DEFAULT_KINDS:
        setting = await default_setting(db, kind)
        if not setting:
            shown[kind] = None
            continue
        name, problem = None, None
        try:
            name = (await open_voice(db, setting)).name
        except VoiceRefused as exc:
            problem = str(exc)
            if "expert" in setting:
                row = await db.get_expert_by_id(setting["expert"])
                name = known_as(row) if row is not None else None
        shown[kind] = {
            "model": setting.get("model"),
            "expert": setting.get("expert"),
            "name": name or setting.get("model"),
            "problem": problem,
        }
    helped = await LiveSessionStore(db).backup_spoke_since(HELPED_DAYS)
    return {**shown, "backup_helped_7_days": helped}


__all__ = [
    "BACKUP",
    "DEFAULT_KINDS",
    "PRIMARY",
    "backup_voice",
    "default_setting",
    "default_voices",
    "line_default",
    "open_voice",
    "primary_voice",
    "usable_voice",
]
