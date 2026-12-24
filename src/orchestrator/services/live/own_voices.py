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

from typing import Any, Mapping

from orchestrator.services.live.exchange import LivePinnedEndpoint, live_engine
from orchestrator.services.live.gateway import GatewayRefused, VoiceGatewayClient
from orchestrator.services.live.voice_models import VoiceRefused, own_voice
from shared.live_voice import Refused, build_push
from shared.live_voice.engine import instructions_fit
from shared.runtime.live.live_block import NOT_SENT_KEY, find_live_entry, has_stages

#: The ability (``pipeline`` in the gateway's answer) a voice of its own needs.
#: A gateway with a higher number can do more and takes it too.
OWN_VOICE = 1


async def ready_gateway(
    db: Any, gateway: VoiceGatewayClient, *, line_model: str, label: str
) -> dict[str, Any]:
    """The line's gateway, if it can take a voice of its own, or
    :class:`VoiceRefused`. ``label`` names the voice."""
    try:
        engine = await live_engine(db, line_model)
    except LivePinnedEndpoint as exc:
        raise VoiceRefused(f"{label} cannot speak on this line: {exc}") from None
    if engine is None:
        raise VoiceRefused(
            f"{label} cannot speak on this line: the line's live voice model "
            f"{line_model!r} is missing, switched off or has no key (Admin → Models)"
        )
    try:
        able = await gateway.own_voices(engine)
    except GatewayRefused as exc:
        raise _told(label, exc) from None
    if able < OWN_VOICE:
        raise VoiceRefused(
            f"{label} is made of three models of its own, and this line's voice "
            "gateway cannot take one. Update the gateway, or choose a voice that is "
            "installed in it."
        )
    return engine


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
    if not instructions_fit(
        instructions, own.context_window, own.engine["llm"]["max_output_tokens"]
    ):
        raise VoiceRefused(too_long_for(label, own.engine, own.context_window))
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


def too_long_for(label: str, engine: Mapping[str, Any], window: int | None) -> str:
    return (
        f"The texts for {_small(label)} leave no room for a talk: its talking model "
        f"{engine['llm']['model']!r} reads {window} tokens at once. Shorten the "
        "texts, or choose a model with a larger context window."
    )


def _small(label: str) -> str:
    return label[:1].lower() + label[1:]


__all__ = [
    "OWN_VOICE",
    "freeze_own_voice",
    "give_own_voice",
    "ready_gateway",
    "too_long_for",
]
