"""The models a voice names, found in the catalog; browser_live_talk.md §4.11.

A voice holds names and settings. Whether its models exist, are on and are open
to the user, how their servers are asked and with which key, stands in the model
catalog. Everything that must know asks here: a save, the start of a talk, and
the message that gives a voice of its own to the gateway (``own_voices.py``).

:class:`OwnVoice` holds keys. It is made for one use and goes into no row, no
job and no log; what may be kept is its ``engine`` and its ``not_sent``.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any, Mapping
from urllib.parse import urlsplit

from fastapi import HTTPException

from shared.live_voice import Refused, check_engine, finished_engine, not_sent
from shared.live_voice.row import STAGE_CAPABILITIES, stage_facts
from shared.live_voice.schema import STAGES
from shared.request_fields import OWN_SETTING, request_fields_from_params
from shared.runtime.core.model_access import model_allowed
from shared.runtime.core.model_registry import _catalog_row_to_meta
from shared.runtime.core.transport_resolution import (
    provider_base_url,
    same_endpoint,
    wire_model_id,
)
from shared.runtime.live.talking_model import (
    ANTHROPIC_BASE_URL,
    SAMPLING,
    ChatRequest,
    cannot_talk,
    chat_request_fields,
    note_role,
)
from shared.tls_pinning import pin_applies

#: What a message calls the model of a stage.
CALLED = {
    "stt": "recognition model",
    "llm": "talking model",
    "tts": "speaking model",
}
ELEVENLABS = "elevenlabs"
#: How SRW reaches ElevenLabs without a key on the row (as read-aloud does).
ELEVENLABS_KEY_ENV = "ELEVENLABS_API_KEY"
#: The voice's name for a setting that a row's own request field decides.
_DECIDED_BY_ROW = {
    "temperature": "temperature",
    "top_p": "top_p",
    "length": "max_output_tokens",
    "thinking": "thinking",
}


class VoiceRefused(ValueError):
    """The named voice cannot be used; the text says which one and why.
    ``field``: which field of the job or automation it is about. ``status``: the
    HTTP status where it is not the route's own (a gateway that is away), and
    ``code`` what a gateway called the reason. ``at`` and ``reason``: the field
    of the voice itself and what is wrong with it, for whoever writes the voice."""

    def __init__(
        self,
        message: str,
        field: str = "voice",
        status: int | None = None,
        code: str | None = None,
        at: str | None = None,
        reason: str | None = None,
    ):
        super().__init__(message)
        self.field = field
        self.status = status
        self.code = code
        self.at = at
        self.reason = reason

    def answer(self, status: int = 422) -> HTTPException:
        """What the caller of a route gets; a form shows it at the field."""
        return HTTPException(
            self.status or status,
            detail={
                "code": "voice_refused",
                "field": self.field,
                "message": str(self),
            },
        )


@dataclass(frozen=True)
class OwnVoice:
    """A voice of three own models, ready to be sent."""

    #: Every setting, defaults included: what a job keeps.
    engine: dict[str, Any]
    #: Settings that are not sent, as paths (``tts.settings.speed``).
    not_sent: tuple[str, ...]
    #: Per stage what its row says of its server, the key included.
    servers: dict[str, dict[str, Any]] = field(repr=False)
    #: The talking model's settings as its server calls them.
    request_fields: dict[str, Any] = field(repr=False)

    @property
    def context_window(self) -> int | None:
        return self.servers["llm"].get("context_window")


async def usable_model(
    db: Any,
    model: str,
    capability: str,
    *,
    label: str,
    called: str = "model",
    at: str = "engine.model",
    lacks: str = "is no live voice model",
    grants: Mapping[str, Any] | None,
    user: str,
) -> dict[str, Any]:
    """The catalog row of a voice's model, or :class:`VoiceRefused`. ``label``
    names the voice, ``user`` whose access is asked."""
    row = await db.resolve_catalog_model(model, capability=capability)
    if row is None:
        states = await db.catalog_model_states(model)
        if not states:
            why = "does not exist in this installation (Admin → Models)"
        elif any(capability in state["capabilities"] for state in states):
            why = "is switched off (Admin → Models)"
        else:
            why = lacks
        raise _refused_model(label, called, model, why, at)
    if not model_allowed(model, grants):
        raise _refused_model(label, called, model, f"is not available to {user}", at)
    return row


def _refused_model(
    label: str, called: str, model: str, why: str, at: str
) -> VoiceRefused:
    return VoiceRefused(
        f"{label} cannot speak: its {called} {model!r} {why}",
        at=at,
        reason=f"{model!r} {why}",
    )


async def own_voice(
    db: Any,
    engine: Mapping[str, Any],
    *,
    label: str,
    grants: Mapping[str, Any] | None,
    user: str = "the user this job runs as",
) -> OwnVoice:
    """The three models of a checked ``engine`` with everything a gateway needs,
    or :class:`VoiceRefused`."""
    rows = {}
    for stage in STAGES:
        capability = STAGE_CAPABILITIES[stage]
        rows[stage] = await usable_model(
            db,
            engine[stage]["model"],
            capability,
            label=label,
            called=CALLED[stage],
            at=f"engine.{stage}.model",
            lacks=f"is no {CALLED[stage]} (it lacks the capability {capability})",
            grants=grants,
            user=user,
        )
    servers = {}
    for stage, row in rows.items():
        try:
            servers[stage] = stage_server(stage, row)
        except _Unusable as exc:
            raise _refused_model(
                label,
                CALLED[stage],
                engine[stage]["model"],
                str(exc),
                f"engine.{stage}.model",
            ) from None
    engine = {**engine, "tts": {**catalog_voice(rows["tts"]), **engine["tts"]}}
    if servers["tts"]["api"] == ELEVENLABS and not engine["tts"].get("voice"):
        reason = "name its voice. ElevenLabs has none of its own."
        raise VoiceRefused(
            f"{label} cannot speak: {reason}", at="engine.tts.voice", reason=reason
        )
    try:
        check_engine(engine, servers)
        asked = _asked(engine["llm"], rows["llm"], servers["llm"])
    except Refused as exc:
        raise VoiceRefused(
            f"{label}: {exc.at} {exc.reason}", at=exc.at, reason=exc.reason
        ) from None
    return OwnVoice(
        engine=finished_engine({**engine, "llm": asked.settings}),
        not_sent=(
            *(f"llm.{name}" for name in asked.not_sent),
            *not_sent(engine, servers),
        ),
        servers=servers,
        request_fields=asked.fields,
    )


class _Unusable(ValueError):
    """Why a catalog row cannot be a stage; the model's name stands before it."""


def stage_server(stage: str, row: Mapping[str, Any]) -> dict[str, Any]:
    """What a stage's catalog row says of its server: the part of the gateway's
    message that is not the voice's."""
    params = row.get("params_json") or {}
    model = str(row["model_id"])
    served = str(row.get("served_model_id") or model)
    system = row.get("provider_kind") == "system"
    api, address = _api(stage, params, served), row.get("endpoint_base_url")
    if system:
        address = provider_base_url(row.get("provider_ref")) or (
            ANTHROPIC_BASE_URL if row.get("provider_ref") == "anthropic" else None
        )
    if not address:
        raise _Unusable("has no address a voice can use")
    if not system and (
        row.get("endpoint_tls_pin_cert") or row.get("endpoint_tls_pin_sha256")
    ):
        if pin_applies(address):
            raise _Unusable(
                "stands on an endpoint with a pinned certificate, which the voice "
                "gateway cannot check yet; give the endpoint a certificate that "
                "verifies"
            )
    address = str(address).rstrip("/")
    if same_endpoint(address, ANTHROPIC_BASE_URL):
        # The rows of Anthropic's own format have no path.
        address = ANTHROPIC_BASE_URL
    key = row.get("api_key")
    if api == ELEVENLABS:
        if not urlsplit(address).path:
            address += "/v1"
        key = (key or os.environ.get(ELEVENLABS_KEY_ENV) or "").strip()
    if not key and (system or api == ELEVENLABS):
        raise _Unusable("has no key (Admin → Models → Providers)")
    try:
        facts = stage_facts(params, stage)
        own_fields = request_fields_from_params(params)
    except (Refused, ValueError) as exc:
        why = f"{exc.at} {exc.reason}" if isinstance(exc, Refused) else str(exc)
        raise _Unusable(f"has a catalog row that cannot be read: {why}") from None
    server = {
        "api": api,
        "base_url": address,
        "model": wire_model_id(served, address),
        "api_key": key or None,
        **facts,
    }
    if stage != "llm":
        return server
    provider = _catalog_row_to_meta(dict(row)).provider
    server.setdefault(
        "note_role", note_role(model, provider=provider, base_url=address)
    )
    return {
        **server,
        "context_window": row.get("context_window"),
        "request_fields": own_fields,
    }


def _api(stage: str, params: Mapping[str, Any], served: str) -> str:
    """The format a model's server speaks."""
    if stage == "llm":
        return "openai-chat"
    provider = str(params.get("provider") or "").strip().lower()
    # As read-aloud tells them apart (``tts._resolve_tts_provider``).
    sniffed = not provider and served.lower().startswith(("eleven_", "scribe_"))
    if provider == ELEVENLABS or sniffed:
        return ELEVENLABS
    return "openai-transcriptions" if stage == "stt" else "openai-speech"


def catalog_voice(row: Mapping[str, Any]) -> dict[str, str]:
    """The voice the model's row names, for a voice that names none."""
    voice = (row.get("params_json") or {}).get("voice")
    named = isinstance(voice, str) and voice.strip()
    return {"voice": voice.strip()} if named else {}


def _setting_of(name: str) -> str:
    """The voice's name for the setting that a request field carries."""
    return _DECIDED_BY_ROW.get(OWN_SETTING.get(name, ""), name)


def _asked(
    llm: Mapping[str, Any], row: Mapping[str, Any], server: Mapping[str, Any]
) -> ChatRequest:
    """The talking model's settings as request fields. A field its row sets
    itself wins, whatever name it has there (``shared.request_fields``), and one the
    row says it does not take (``live_voice.not_taken``) is not sent."""
    route = {
        "provider": _catalog_row_to_meta(dict(row)).provider,
        "base_url": server["base_url"],
        "served_model": server["model"],
    }
    reason = cannot_talk(llm, **route)
    if reason is not None:
        raise Refused("engine.llm.model", f"{llm['model']!r} {reason}")
    asked = chat_request_fields(llm, **route)
    by_row = {
        OWN_SETTING.get(name.strip().lower())
        for name in server.get("request_fields") or {}
    } - {None}
    decided = [
        _DECIDED_BY_ROW[setting] for setting in _DECIDED_BY_ROW if setting in by_row
    ]
    fields = {
        name: value
        for name, value in asked.fields.items()
        if OWN_SETTING.get(name) not in by_row
    }
    # The gateway leaves these fields out as well; here the person is told.
    refused = set(server.get("not_taken") or ())
    left = {name for name in fields if {name, OWN_SETTING.get(name)} & refused}
    fields = {name: value for name, value in fields.items() if name not in left}
    decided += sorted(
        {_setting_of(name) for name in left} - {_setting_of(name) for name in fields}
    )
    return ChatRequest(
        fields=fields,
        settings=asked.settings,
        not_sent=tuple(
            dict.fromkeys(
                (
                    *asked.not_sent,
                    *(name for name in decided if name in asked.settings),
                )
            )
        ),
    )


def talking_settings(row: Mapping[str, Any], server: Mapping[str, Any]) -> ChatRequest:
    """What a talking model is asked with when a voice sets nothing, and which
    settings of the list never reach it. :class:`Refused` when it cannot talk."""
    model = str(row["model_id"])
    asked = _asked({"model": model}, row, server)
    settings = {**asked.settings, **dict.fromkeys(SAMPLING, 0.5)}
    tried = _asked({**settings, "top_k": 1}, row, server)
    settings = {name: each for name, each in asked.settings.items() if name != "model"}
    return ChatRequest(settings=settings, not_sent=tried.not_sent)


__all__ = [
    "CALLED",
    "ELEVENLABS_KEY_ENV",
    "OwnVoice",
    "VoiceRefused",
    "catalog_voice",
    "own_voice",
    "stage_server",
    "talking_settings",
    "usable_model",
]
