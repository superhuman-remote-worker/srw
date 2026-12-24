"""A voice of three own models reaches the gateway; browser_live_talk.md §4.11
"How the keys travel".

The voice is sent while the talk rings, after its job is bound and before the
line's pod accepts it. The message holds the models' keys. So the gateway is
asked first whether it is SRW's and can take such a voice, and the message is
built here, sent, and forgotten: no row, no log, no handoff and no exception has
any of it. The pod only learns the voice's name.

A changed key counts from the next talk, because the catalog is read again here.
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping

from orchestrator.services.live.exchange import line_engine
from orchestrator.services.live.gateway import GatewayRefused, VoiceGatewayClient
from orchestrator.services.live.instructions import (
    LIVE_VOICE_RULES,
    is_gpt_live,
    with_call_time,
)
from orchestrator.services.live.voice_models import OwnVoice, VoiceRefused, own_voice
from orchestrator.services.live.voices import known_as, voice_blocks
from shared.live_voice import Refused, build_push
from shared.live_voice.engine import instructions_fit
from shared.runtime.core.model_access import model_allowed
from shared.runtime.live.live_block import NOT_SENT_KEY, find_live_entry, has_stages

#: The ability (``pipeline`` in the gateway's answer) a voice of its own needs.
#: A gateway with a higher number can do more and takes it too.
OWN_VOICE = 1


async def ready_gateway(
    db: Any, gateway: VoiceGatewayClient, *, line_model: str, label: str
) -> dict[str, Any]:
    """The line's gateway, if it can take a voice of its own, or
    :class:`VoiceRefused`. ``label`` names the voice."""
    engine, problem = await line_engine(db, line_model)
    if engine is None:
        raise VoiceRefused(f"{label} cannot speak on this line. {problem}")
    try:
        able = (await gateway.about(engine)).own_voices
    except GatewayRefused as exc:
        raise _told(label, exc) from None
    if able < OWN_VOICE:
        raise VoiceRefused(
            f"{label} is made of three models of its own, and this line's voice "
            "gateway cannot take one. Update the gateway, or choose a voice that is "
            "installed in it."
        )
    return engine


async def gateways_here(
    db: Any, grants: Mapping[str, Any] | None
) -> list[list[dict[str, Any]]]:
    """The voice gateways of this installation, each as the catalog rows of its
    installed voices that the caller may use."""
    found: dict[str, list[dict[str, Any]]] = {}
    for row in await db.list_models(
        capabilities=["live_voice"], provider_kind="endpoint", enabled_only=True
    ):
        if not is_gpt_live(row["model_id"]) and model_allowed(row["model_id"], grants):
            found.setdefault(str(row["provider_ref"]), []).append(row)
    return list(found.values())


async def a_gateway_for_own_voices(
    db: Any,
    gateway: VoiceGatewayClient,
    *,
    label: str,
    grants: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Any gateway here that takes a voice of its own, for a voice that is tried
    out without a line, or :class:`VoiceRefused`."""
    away = None
    for installed in await gateways_here(db, grants):
        engine, _problem = await line_engine(db, installed[0]["model_id"])
        if engine is None:
            continue
        try:
            if (await gateway.about(engine)).own_voices >= OWN_VOICE:
                return engine
        except GatewayRefused as exc:
            away = _told(label, exc)
    raise away or VoiceRefused(
        f"{label} is made of three models of its own, and no voice gateway here can "
        "take one (Admin → Models). Update the gateway, or choose a voice that is "
        "installed in it.",
        status=409,
        code="no_pipeline",
    )


async def freeze_own_voice(db: Any, agent: dict[str, Any]) -> None:
    """Write the finished settings of a job's own voice into its configuration
    before it is frozen: every default, and which settings are not sent. So the
    job shows what its talk ran with after a default has changed. A voice whose
    models cannot be used stays as it is written; the job's admission refuses it.
    """
    found = find_live_entry(agent)
    live = found[1].get("live") if found is not None else None
    if not isinstance(live, dict):
        return
    live.pop(NOT_SENT_KEY, None)
    if not has_stages(live.get("engine")):
        return
    try:
        own = await own_voice(db, live["engine"], label="The voice", grants=None)
    except VoiceRefused:
        return
    live["engine"] = own.engine
    if own.not_sent:
        live[NOT_SENT_KEY] = list(own.not_sent)


async def no_room_for(
    db: Any, engine: Any, instructions: str, *, label: str
) -> str | None:
    """The warning for a voice of its own whose texts fill the window of its
    talking model, ``None`` for any other. A save only warns: the window may be
    corrected on the model's row, and the start of a talk refuses it."""
    if not has_stages(engine):
        return None
    try:
        own = await own_voice(db, engine, label=label, grants=None)
    except VoiceRefused:
        return None
    return None if _fits(own, with_call_time(instructions)) else _too_long(label, own)


async def expert_voice_warnings(db: Any, row: Mapping[str, Any]) -> dict[str, Any]:
    """``{"voice_warnings": [...]}`` for a stored expert that is such a voice or
    brings one, for the answer of a save and of a read; ``{}`` without any."""
    blocks = voice_blocks(
        row.get("config"),
        name=known_as(row),
        layers=row.get("harness_config_layers") or (),
    )
    found = []
    for block in blocks:
        texts = [
            text.strip()
            for key in ("persona", "facts", "prompt")
            if isinstance(text := block.live.get(key), str)
        ]
        found.append(
            await no_room_for(
                db,
                block.live["engine"],
                "\n\n".join([*texts, LIVE_VOICE_RULES]),
                label=block.label,
            )
        )
    return voice_warnings(found)


def voice_warnings(found: Iterable[str | None]) -> dict[str, Any]:
    warnings = [warning for warning in found if warning]
    return {"voice_warnings": warnings} if warnings else {}


async def give_own_voice(
    db: Any,
    gateway: VoiceGatewayClient,
    *,
    engine: Mapping[str, Any],
    name: str,
    label: str,
    line_model: str,
    provider_session_id: str,
    instructions: str,
    grants: Mapping[str, Any] | None,
) -> None:
    """Give the ringing talk its voice: ``engine`` is what the job froze and
    ``name`` what the accept will call it. :class:`VoiceRefused` when it cannot
    have it."""
    line = await ready_gateway(db, gateway, line_model=line_model, label=label)
    own = await own_voice(db, engine, label=label, grants=grants)
    if not _fits(own, instructions):
        raise VoiceRefused(_too_long(label, own))
    try:
        push = build_push(name, own.engine, own.servers, own.request_fields)
    except Refused as exc:
        raise VoiceRefused(f"{label}: {exc.at} {exc.reason}") from None
    try:
        await gateway.give_voice(line, provider_session_id, push)
    except GatewayRefused as exc:
        raise _told(label, exc) from None


def _told(label: str, exc: GatewayRefused) -> VoiceRefused:
    return VoiceRefused(
        f"{label} cannot speak now: {exc}", status=exc.status, code=exc.code
    )


def _fits(own: OwnVoice, instructions: str) -> bool:
    return instructions_fit(
        instructions, own.context_window, own.engine["llm"]["max_output_tokens"]
    )


def _too_long(label: str, own: OwnVoice) -> str:
    return (
        f"The texts for {label[:1].lower()}{label[1:]} leave no room for a talk: its "
        f"talking model {own.engine['llm']['model']!r} reads {own.context_window} "
        "tokens at once. Shorten the texts, or choose a model with a larger context "
        "window."
    )


__all__ = [
    "OWN_VOICE",
    "a_gateway_for_own_voices",
    "expert_voice_warnings",
    "freeze_own_voice",
    "gateways_here",
    "give_own_voice",
    "no_room_for",
    "ready_gateway",
    "voice_warnings",
]
