"""What a voice can be made of: the read behind the form of a voice;
browser_live_talk.md §4.11, §4.12.

One answer for the page "Voice pipelines" and for a caller of the API: the models
of each stage that the caller may use, the settings of each format as a JSON
Schema, what a single model does not take, and whether a voice gateway here can
speak with them. It is made with the functions a save and a talk ask
(``voice_models.py``), so a form offers what they take.

It holds no key and no address, only whether an address is outside the house.
"""

from __future__ import annotations

import asyncio
import ipaddress
from dataclasses import dataclass
from typing import Any, Mapping
from urllib.parse import urlsplit

from orchestrator.services.live.exchange import LivePinnedEndpoint, live_engine
from orchestrator.services.live.gateway import (
    GatewayAbout,
    GatewayRefused,
    VoiceGatewayClient,
)
from orchestrator.services.live.instructions import (
    is_gpt_live,
    session_instructions,
    with_call_time,
)
from orchestrator.services.live.own_voices import OWN_VOICE
from orchestrator.services.live.voice_models import (
    CALLED,
    catalog_voice,
    stage_server,
    talking_settings,
)
from shared.live_voice import Refused, check_engine
from shared.live_voice.engine import (
    CHARS_PER_TOKEN,
    RULES_TOKENS,
    TALK_TOKENS,
    engine_schema,
    tokens,
)
from shared.live_voice.models import not_taken
from shared.live_voice.row import STAGE_CAPABILITIES, only_for_voices
from shared.live_voice.schema import (
    BACKCHANNELS,
    LANGUAGES,
    SENTENCES,
    SETTINGS,
    STAGES,
)
from shared.runtime.core.model_access import model_allowed
from shared.url_safety import public_address_refusal

#: Looking up where a server stands must not hold the page.
_LOOK_UP_SECONDS = 2.0
_DESCRIPTION_CHARS = 300


def _formats(stage: str) -> dict[str, dict[str, Any]]:
    """``{format: the JSON Schema of engine.<stage>}``."""
    names = SETTINGS.get(stage) or ("openai-chat",)
    return {
        name: engine_schema({stage: {"api": name}})["properties"][stage]
        for name in names
    }


async def _is_outside(address: str) -> bool | None:
    """Whether what a stage hears, reads or says leaves the house: its server has
    a public address. ``None`` when its name leads nowhere from here."""
    host = urlsplit(address).hostname or ""
    try:
        found = await asyncio.wait_for(
            asyncio.get_running_loop().getaddrinfo(host, None), _LOOK_UP_SECONDS
        )
        places = {ipaddress.ip_address(info[4][0].partition("%")[0]) for info in found}
    except (OSError, ValueError, TimeoutError):
        return None
    return any(public_address_refusal(place) is None for place in places)


def _choice(
    stage: str, row: Mapping[str, Any]
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """``(one model as a choice for this stage, what its row says of its
    server)``, the second only for a model that can be chosen."""
    choice: dict[str, Any] = {
        "model": row["model_id"],
        "label": row["display_label"],
        "format": None,
        "defaults": {},
        "not_taken": [],
        "problem": None,
    }
    try:
        server = stage_server(stage, row)
        choice["format"] = server["api"]
        if stage == "llm":
            choice["context_window"] = server["context_window"]
            asked = talking_settings(row, server)
            choice["defaults"] = asked.settings
            choice["not_taken"] = list(asked.not_sent)
        else:
            choice["not_taken"] = list(
                not_taken(server["api"], server["model"], server.get("not_taken") or ())
            )
    except Refused as exc:
        choice["problem"] = exc.reason
        return choice, None
    except ValueError as exc:
        choice["problem"] = str(exc)
        return choice, None
    if stage == "tts":
        choice["defaults"] = catalog_voice(row)
    return choice, server


@dataclass(frozen=True)
class _Stages:
    #: The answer.
    shown: dict[str, Any]
    #: ``(stage, format, the server's name of the model)`` -> its catalog row, for
    #: the models that can be chosen.
    rows: dict[tuple[str, str, str], Mapping[str, Any]]


async def _stages(db: Any, grants: Mapping[str, Any] | None) -> _Stages:
    rows = [
        row
        for row in await db.list_models(
            capabilities=list(STAGE_CAPABILITIES.values()), enabled_only=True
        )
        if model_allowed(row["model_id"], grants)
    ]
    stages, addresses, serves = {}, {}, {}
    for stage in STAGES:
        capability = STAGE_CAPABILITIES[stage]
        models = []
        for row in rows:
            if capability not in row["capabilities"]:
                continue
            found = await db.resolve_catalog_model(
                row["model_id"], capability=capability
            )
            if found is None:
                continue
            choice, server = _choice(stage, found)
            models.append(choice)
            if server is None:
                continue
            addresses[id(choice)] = server["base_url"]
            # Two rows may serve one model: the one made for voices goes first.
            named = (stage, server["api"], server["model"])
            if named not in serves or only_for_voices(found.get("params_json")):
                serves[named] = found
        stages[stage] = {"formats": _formats(stage), "models": models}
    known = [address for address in dict.fromkeys(addresses.values()) if address]
    outside = dict(
        zip(known, await asyncio.gather(*map(_is_outside, known)), strict=True)
    )
    for stage in stages.values():
        for choice in stage["models"]:
            choice["outside"] = outside.get(addresses.get(id(choice)))
    return _Stages(shown=stages, rows=serves)


def _copied(
    said: Mapping[str, Any], rows: Mapping[tuple[str, str, str], Mapping[str, Any]]
) -> dict[str, Any]:
    """An installed voice as a voice of one's own: the ``engine`` its gateway
    tells, with the catalog's models in the place of its servers'. ``problem``:
    what a person must still choose. ``not_copied``: what else its profile sets,
    by the profile's own names, and the copy does not have."""
    nothing = {"engine": None, "problem": None, "not_copied": []}
    formats = said.get("format")
    try:
        servers = {stage: {"api": formats[stage]} for stage in STAGES}
        engine = check_engine(said["engine"], servers)
    except (KeyError, TypeError, Refused):
        # No chain of three models, or a gateway from before it told.
        return nothing
    left = [path for path in said.get("not_copied") or () if isinstance(path, str)]
    missing = []
    for stage in STAGES:
        served = engine[stage]["model"]
        row = rows.get((stage, servers[stage]["api"], served))
        if row is None:
            missing.append(f"{CALLED[stage]} {served!r}")
            continue
        engine[stage]["model"] = row["model_id"]
        server = stage_server(stage, row)
        known = {f"{stage}.{name}" for name, each in server.items() if each is not None}
        known |= {
            f"{stage}.extra_body.{name}" for name in server.get("request_fields") or ()
        }
        left = [path for path in left if path not in known]
    problems = []
    if missing:
        problems.append(
            f"No model you can choose here is its {' or its '.join(missing)} "
            "(Admin → Models). Choose another."
        )
    if "tts.voice" in left:
        left.remove("tts.voice")
        problems.append("Its voice is a file of the gateway. Choose a voice.")
    return {
        "engine": engine,
        "problem": " ".join(problems) or None,
        "not_copied": left,
    }


async def _gateways(
    db: Any,
    gateway: VoiceGatewayClient,
    grants: Mapping[str, Any] | None,
    rows: Mapping[tuple[str, str, str], Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """The voice gateways whose voices the caller may use, each asked once."""
    found: dict[str, dict[str, Any]] = {}
    for row in await db.list_models(
        capabilities=["live_voice"], provider_kind="endpoint", enabled_only=True
    ):
        model = row["model_id"]
        if is_gpt_live(model) or not model_allowed(model, grants):
            continue
        house = found.setdefault(str(row["provider_ref"]), {"models": []})
        house["models"].append(row)

    async def able(house: dict[str, Any]) -> dict[str, Any]:
        model = house["models"][0]["model_id"]
        row = await db.resolve_catalog_model(model, capability="live_voice")
        about, answered = GatewayAbout(), True
        try:
            engine = await live_engine(db, model)
            if engine is not None:
                about = await gateway.about(engine)
        except GatewayRefused:
            answered = False
        except LivePinnedEndpoint:
            pass
        return {
            "label": (row or {}).get("endpoint_label"),
            "models": [
                _installed(each, about.installed, rows) for each in house["models"]
            ],
            "own_voices": about.own_voices >= OWN_VOICE if answered else None,
        }

    return list(await asyncio.gather(*map(able, found.values())))


def _installed(
    row: Mapping[str, Any],
    installed: Mapping[str, Mapping[str, Any]],
    rows: Mapping[tuple[str, str, str], Mapping[str, Any]],
) -> dict[str, Any]:
    """An installed voice as a choice, and what a copy of it starts with."""
    said = installed.get(str(row.get("served_model_id") or row["model_id"])) or {}
    text = said.get("description")
    return {
        "id": row["model_id"],
        "label": row["display_label"],
        "description": text[:_DESCRIPTION_CHARS] if isinstance(text, str) else None,
        **_copied(said, rows),
    }


def _sentences() -> dict[str, dict[str, Any]]:
    """What a voice says of itself, and the words that do not interrupt it, when
    it sets none, per language."""
    return {
        language: {
            **{name: said[language] for name, said in SENTENCES.items()},
            "backchannels": BACKCHANNELS[language],
        }
        for language in LANGUAGES
    }


def _room() -> dict[str, Any]:
    """The numbers of ``instructions_fit``. A talk has room when ``characters /
    chars_per_token + reserved_tokens + max_output_tokens`` is within the talking
    model's window; reserved is what SRW and the gateway add to a voice's texts."""
    frame = with_call_time(session_instructions("", "", prompt="."))
    return {
        "chars_per_token": CHARS_PER_TOKEN,
        "reserved_tokens": tokens(frame) + RULES_TOKENS + TALK_TOKENS,
    }


async def voice_choices(
    db: Any, gateway: VoiceGatewayClient, *, grants: Mapping[str, Any] | None
) -> dict[str, Any]:
    """``engine``: the JSON Schema of a voice of three own models without its
    stages. ``stages``: per stage its ``formats`` (the schema of
    ``engine.<stage>``) and its ``models``. ``gateways``: who could speak it, and
    its installed voices to start from. ``sentences`` and ``room``: what counts
    when nothing is set, and how long the texts may be."""
    schema = engine_schema()
    talk = {k: v for k, v in schema["properties"].items() if k not in STAGES}
    stages = await _stages(db, grants)
    return {
        "engine": {**schema, "properties": talk},
        "stages": stages.shown,
        "gateways": await _gateways(db, gateway, grants, stages.rows),
        "sentences": _sentences(),
        "room": _room(),
    }


__all__ = ["voice_choices"]
