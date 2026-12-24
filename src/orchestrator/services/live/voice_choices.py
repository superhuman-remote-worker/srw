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
from typing import Any, Mapping
from urllib.parse import urlsplit

from orchestrator.services.live.exchange import LivePinnedEndpoint, live_engine
from orchestrator.services.live.gateway import GatewayRefused, VoiceGatewayClient
from orchestrator.services.live.instructions import is_gpt_live
from orchestrator.services.live.own_voices import OWN_VOICE
from orchestrator.services.live.voice_models import (
    catalog_voice,
    stage_server,
    talking_settings,
)
from shared.live_voice import Refused
from shared.live_voice.engine import engine_schema
from shared.live_voice.models import not_taken
from shared.live_voice.row import STAGE_CAPABILITIES
from shared.live_voice.schema import SETTINGS, STAGES
from shared.runtime.core.model_access import model_allowed
from shared.url_safety import public_address_refusal

#: Looking up where a server stands must not hold the page.
_LOOK_UP_SECONDS = 2.0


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


def _choice(stage: str, row: Mapping[str, Any]) -> tuple[dict[str, Any], str | None]:
    """``(one model as a choice for this stage, its server's address)``."""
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
    return choice, server["base_url"]


async def _stages(db: Any, grants: Mapping[str, Any] | None) -> dict[str, Any]:
    rows = [
        row
        for row in await db.list_models(
            capabilities=list(STAGE_CAPABILITIES.values()), enabled_only=True
        )
        if model_allowed(row["model_id"], grants)
    ]
    stages, addresses = {}, {}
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
            choice, address = _choice(stage, found)
            models.append(choice)
            addresses[id(choice)] = address
        stages[stage] = {"formats": _formats(stage), "models": models}
    known = [address for address in dict.fromkeys(addresses.values()) if address]
    outside = dict(
        zip(known, await asyncio.gather(*map(_is_outside, known)), strict=True)
    )
    for stage in stages.values():
        for choice in stage["models"]:
            choice["outside"] = outside.get(addresses[id(choice)])
    return stages


async def _gateways(
    db: Any, gateway: VoiceGatewayClient, grants: Mapping[str, Any] | None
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
        house["models"].append(model)

    async def able(house: dict[str, Any]) -> dict[str, Any]:
        model = house["models"][0]
        row = await db.resolve_catalog_model(model, capability="live_voice")
        try:
            engine = await live_engine(db, model)
            takes = engine and await gateway.own_voices(engine) >= OWN_VOICE
        except GatewayRefused:
            takes = None
        except LivePinnedEndpoint:
            takes = False
        return {
            "label": (row or {}).get("endpoint_label"),
            "models": house["models"],
            "own_voices": None if takes is None else bool(takes),
        }

    return list(await asyncio.gather(*map(able, found.values())))


async def voice_choices(
    db: Any, gateway: VoiceGatewayClient, *, grants: Mapping[str, Any] | None
) -> dict[str, Any]:
    """``engine``: the JSON Schema of a voice of three own models without its
    stages. ``stages``: per stage its ``formats`` (the schema of
    ``engine.<stage>``) and its ``models``. ``gateways``: who could speak it."""
    schema = engine_schema()
    talk = {k: v for k, v in schema["properties"].items() if k not in STAGES}
    stages, gateways = await asyncio.gather(
        _stages(db, grants), _gateways(db, gateway, grants)
    )
    return {
        "engine": {**schema, "properties": talk},
        "stages": stages,
        "gateways": gateways,
    }


__all__ = ["voice_choices"]
