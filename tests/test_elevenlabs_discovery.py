"""Discover on ElevenLabs' endpoint: the models of the account, added all or some.

The routes and services are real, the host is a fake one. ElevenLabs' list
(``GET /v1/models``) is a bare array and says of a model only whether it speaks.
"""
# ruff: noqa: F811  (the imported fixture is requested by name as a test argument)

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import httpx
import pytest

from shared.live_voice.row import only_for_voices, row_problem
from tests._mounted_router import mount_router
from tests.test_endpoint_test_capability_probe import (
    ENDPOINT_ID,
    REAL_ASYNC_CLIENT,
    endpoint_row,
    model_row,
    serve,  # noqa: F401
)

ADDRESS = "https://api.elevenlabs.io"
LIST = ("GET", "/v1/models")
OWN_KEY = "key-of-the-endpoint-71"
ENV_KEY = "key-of-the-installation-72"


def listed(model_id, name, *, speaks=True, **more):
    return {
        "model_id": model_id,
        "name": name,
        "can_do_text_to_speech": speaks,
        "can_do_voice_conversion": not speaks,
        "requires_alpha_access": False,
        **more,
    }


MODELS = [
    listed("eleven_v4_turbo", "Eleven v4 Turbo"),
    listed("eleven_multilingual_v2", "Eleven Multilingual v2"),
    listed("eleven_voice_changer_v2", "Eleven Voice Changer v2", speaks=False),
    listed("eleven_v5_preview", "Eleven v5 Preview", requires_alpha_access=True),
]

READ_ALOUD_ROW = model_row(
    model_id="eleven_multilingual_v2",
    capabilities=["tts"],
    params_json={"provider": "elevenlabs", "voice": "of-the-admin"},
)


@pytest.fixture
def store(monkeypatch):
    monkeypatch.setenv("ELEVENLABS_API_KEY", ENV_KEY)
    store = MagicMock()
    store.get_system_llm_endpoint = AsyncMock(
        return_value=endpoint_row(label="ElevenLabs", base_url=ADDRESS, api_key=None)
    )
    store.list_models = AsyncMock(return_value=[READ_ALOUD_ROW])
    store.create_model = AsyncMock(side_effect=lambda **row: row)
    store.list_default_pin_capabilities = AsyncMock(return_value=[])
    store.list_models_by_capability_alphabetical = AsyncMock(return_value=[])
    return store


@pytest.fixture(autouse=True)
def certificate(monkeypatch):
    from orchestrator.services import endpoint_tls

    preflight = AsyncMock(return_value=(None, True))
    monkeypatch.setattr(endpoint_tls, "preflight", preflight)
    return preflight


async def post(store, path, body=None):
    from orchestrator.routers import provider_catalog
    from orchestrator.services import discovery, subscription_discovery
    from orchestrator.services.llm_endpoint_probe import probe_endpoint_models
    from orchestrator.services.provider_catalog import ProviderCatalogService

    deps = provider_catalog.ProviderCatalogDependencies(
        service=ProviderCatalogService(
            store, discovery, probe_endpoint_models, subscription_discovery
        ),
        require_admin=AsyncMock(return_value={"id": "admin"}),
    )
    app = mount_router(
        provider_catalog.router,
        factories={"provider_catalog_dependencies_factory": lambda: deps},
    )
    async with REAL_ASYNC_CLIENT(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        return await client.post(
            f"/api/admin/providers/endpoints/{ENDPOINT_ID}/{path}", json=body
        )


@pytest.mark.asyncio
async def test_the_account_s_models_are_offered_with_what_each_is_for(serve, store):
    server = serve({LIST: httpx.Response(200, json=MODELS)})

    body = (await post(store, "discover")).json()

    assert (body["ok"], body["error"], body["importable"]) == (True, None, True)
    assert body["subscription"] is False
    assert body["probe_url"] == f"{ADDRESS}/v1/models"
    assert [
        (m["id"], m["display_label"], m["capability_hints"], m["support"])
        for m in body["models"]
    ] == [
        ("eleven_multilingual_v2", "Eleven Multilingual v2", ["tts"], "supported"),
        ("eleven_v4_turbo", "Eleven v4 Turbo", ["tts"], "supported"),
        # Their list says nothing of recognition; these exist all the same.
        ("scribe_v2", "ElevenLabs Scribe v2", ["whisper"], "supported"),
        ("scribe_v3", "ElevenLabs Scribe v3", ["whisper"], "supported"),
        ("eleven_v5_preview", "Eleven v5 Preview", ["tts"], "needs_review"),
    ]
    assert [m["id"] for m in body["models"] if m["registered"]] == [
        "eleven_multilingual_v2"
    ]
    # The key as read-aloud has it, in the header ElevenLabs reads.
    assert [(r.method, str(r.url)) for r in server.requests] == [
        ("GET", f"{ADDRESS}/v1/models")
    ]
    assert server.requests[0].headers["xi-api-key"] == ENV_KEY
    assert "authorization" not in server.requests[0].headers
    assert ENV_KEY not in str(body)


@pytest.mark.asyncio
async def test_a_recognition_is_marked_for_voices_only_and_a_speaking_model_is_not(
    serve, store
):
    serve({LIST: httpx.Response(200, json=MODELS)})

    body = (await post(store, "discover")).json()

    params = {m["id"]: m["params"] for m in body["models"]}
    assert params["scribe_v3"] == {
        "provider": "elevenlabs",
        "live_voice": {"only": True},
    }
    assert only_for_voices(params["scribe_v3"])
    assert row_problem(params["scribe_v3"]["live_voice"], ["whisper"]) is None
    assert set(params["eleven_v4_turbo"]) == {"provider", "voice"}
    assert params["eleven_v4_turbo"]["voice"]


@pytest.mark.asyncio
async def test_a_recognition_they_list_is_offered_once_and_a_live_one_not_at_all(
    serve, store
):
    """The voice gateway sends stretches of speech; a recognition that wants an
    open line is no use to it."""
    more = [
        listed("scribe_v3", "Scribe v3", speaks=False),
        listed("scribe_v4", "Scribe v4", speaks=False),
        listed("scribe_v3_live", "Scribe v3 Live", speaks=False),
        listed("scribe_v2_realtime", "Scribe v2 Realtime", speaks=False),
    ]
    serve({LIST: httpx.Response(200, json=more)})

    body = (await post(store, "discover")).json()

    assert [(m["id"], m["display_label"]) for m in body["models"]] == [
        ("scribe_v2", "ElevenLabs Scribe v2"),
        ("scribe_v3", "Scribe v3"),
        ("scribe_v4", "Scribe v4"),
    ]


@pytest.mark.asyncio
async def test_all_are_added_with_one_request_and_what_stands_stays(serve, store):
    serve({LIST: httpx.Response(200, json=MODELS)})

    body = (await post(store, "models/import", {})).json()

    assert body == {
        "created": ["eleven_v4_turbo", "scribe_v2", "scribe_v3"],
        "skipped": ["eleven_multilingual_v2"],
        "rejected": [
            {
                "id": "eleven_v5_preview",
                "reason": "ElevenLabs gives access to this model on request",
            }
        ],
    }
    rows = {c.kwargs["model_id"]: c.kwargs for c in store.create_model.await_args_list}
    assert rows["scribe_v3"] == {
        "provider_kind": "endpoint",
        "provider_ref": ENDPOINT_ID,
        "model_id": "scribe_v3",
        "display_label": "ElevenLabs Scribe v3",
        "capabilities": ["whisper"],
        "family": "elevenlabs",
        "context_window": None,
        "params_json": {"provider": "elevenlabs", "live_voice": {"only": True}},
        "enabled": True,
        "seeded_from": "elevenlabs:discover",
        "on_conflict_do_nothing": True,
    }
    assert rows["eleven_v4_turbo"]["params_json"]["provider"] == "elevenlabs"
    assert "routing" not in rows["eleven_v4_turbo"]["params_json"]


@pytest.mark.asyncio
async def test_some_are_added_and_a_model_on_request_when_it_is_ticked(serve, store):
    serve({LIST: httpx.Response(200, json=MODELS)})

    ticked = {"model_ids": ["eleven_v5_preview"], "include_needs_review": True}
    body = (await post(store, "models/import", ticked)).json()

    assert body == {"created": ["eleven_v5_preview"], "skipped": [], "rejected": []}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("address", "rows", "asked"),
    [
        # Nothing of theirs in the catalog yet: the address says whose it is.
        ("https://api.elevenlabs.io", [], "https://api.elevenlabs.io/v1/models"),
        ("https://api.elevenlabs.io/v1/", [], "https://api.elevenlabs.io/v1/models"),
        (
            "https://api.eu.residency.elevenlabs.io",
            [],
            "https://api.eu.residency.elevenlabs.io/v1/models",
        ),
        # A row typed by hand names no adapter.
        (
            "https://api.elevenlabs.io",
            [model_row(model_id="eleven_v3", capabilities=["tts"])],
            "https://api.elevenlabs.io/v1/models",
        ),
        # A relay of one's own: the rows say it.
        (
            "http://relay.invalid:9000",
            [READ_ALOUD_ROW],
            "http://relay.invalid:9000/v1/models",
        ),
    ],
)
async def test_whose_endpoint_it_is(serve, store, address, rows, asked):
    store.get_system_llm_endpoint.return_value = endpoint_row(
        base_url=address, api_key=OWN_KEY
    )
    store.list_models.return_value = rows
    server = serve({LIST: httpx.Response(200, json=MODELS)})

    body = (await post(store, "discover")).json()

    assert body["importable"] is True
    assert [str(r.url) for r in server.requests] == [asked]
    assert server.requests[0].headers["xi-api-key"] == OWN_KEY


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "address", ["https://elevenlabs.io.example.net", "https://notelevenlabs.io"]
)
async def test_another_host_never_gets_the_installation_s_key(serve, store, address):
    store.get_system_llm_endpoint.return_value = endpoint_row(
        base_url=address, api_key=None
    )
    store.list_models.return_value = []
    server = serve({("GET", "/models"): httpx.Response(200, json={"data": []})})

    body = (await post(store, "discover")).json()

    assert "importable" not in body
    assert [str(r.url) for r in server.requests] == [f"{address}/models"]
    assert ENV_KEY not in str(server.requests[0].headers)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("answer", "status", "error"),
    [
        (
            httpx.Response(
                401,
                json={"detail": {"status": "invalid_api_key", "message": "Bad key 73"}},
            ),
            401,
            "Bad key 73",
        ),
        (
            httpx.Response(200, json={"models": []}),
            200,
            "ElevenLabs did not answer with a list of models.",
        ),
        (
            httpx.Response(200, text="<html>"),
            200,
            "ElevenLabs did not answer with a list of models.",
        ),
        # A key goes to no address but the endpoint's own.
        (
            httpx.Response(302, headers={"location": "https://else.invalid/v1/models"}),
            302,
            "ElevenLabs returned an error (HTTP 302).",
        ),
    ],
)
async def test_a_refusal_is_said_and_adds_nothing(serve, store, answer, status, error):
    server = serve({LIST: answer})

    body = (await post(store, "discover")).json()
    assert (body["ok"], body["status"], body["error"], body["models"]) == (
        False,
        status,
        error,
        [],
    )
    refused = await post(store, "models/import", {})

    assert (refused.status_code, refused.json()["detail"]) == (502, error)
    store.create_model.assert_not_awaited()
    assert {r.url.host for r in server.requests} == {"api.elevenlabs.io"}


@pytest.mark.asyncio
async def test_without_a_key_nothing_is_asked(serve, store, monkeypatch):
    monkeypatch.delenv("ELEVENLABS_API_KEY")
    server = serve({LIST: httpx.Response(200, json=MODELS)})

    body = (await post(store, "discover")).json()

    assert body["ok"] is False
    assert "no key" in body["error"] and "Admin → Models → Providers" in body["error"]
    assert server.requests == []


@pytest.mark.asyncio
async def test_a_certificate_nobody_trusts_gets_no_key(serve, store, certificate):
    certificate.return_value = ({"reason": "self_signed"}, False)
    server = serve({LIST: httpx.Response(200, json=MODELS)})

    body = (await post(store, "discover")).json()

    assert (body["ok"], body["models"]) == (False, [])
    assert "certificate" in body["error"]
    assert (await post(store, "models/import", {})).status_code == 502
    assert server.requests == []


@pytest.mark.asyncio
async def test_other_endpoints_add_no_models_in_bulk(serve, store):
    store.get_system_llm_endpoint.return_value = endpoint_row()
    store.list_models.return_value = [model_row()]
    server = serve({})

    refused = await post(store, "models/import", {})

    assert refused.status_code == 400
    assert "ElevenLabs" in refused.json()["detail"]
    assert server.requests == []


@pytest.mark.asyncio
async def test_the_endpoint_list_says_which_service_has_a_list_of_models():
    from orchestrator.services import discovery, subscription_discovery
    from orchestrator.services.provider_catalog import ProviderCatalogService

    ids = [f"{n}3333333-3333-4333-8333-333333333333" for n in range(4)]
    store = MagicMock()
    store.get_system_setting = AsyncMock(return_value=None)
    store.list_system_llm_endpoints = AsyncMock(
        return_value=[endpoint_row(id=UUID(i)) for i in ids]
    )
    search = {"provider": "searxng", "ops": ["search"]}
    store.list_models = AsyncMock(
        return_value=[
            model_row(provider_ref=ids[0], params_json=search),
            {**READ_ALOUD_ROW, "provider_ref": ids[1]},
            model_row(provider_ref=ids[2]),
        ]
    )
    service = ProviderCatalogService(
        store, discovery, AsyncMock(), subscription_discovery
    )

    listed = await service.list_provider_endpoints()

    assert [(e["service_adapter"], e["discoverable"]) for e in listed] == [
        ("searxng", False),
        ("elevenlabs", True),
        (None, True),
        (None, True),
    ]
