"""Picture search through the real catalog, admin routes and HTTP transport."""

# ruff: noqa: F811
import threading
import time
from dataclasses import replace
from functools import partial
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import asyncpg
import httpx
import openai
import pytest
from fastapi import HTTPException
from PIL import Image
from pydantic import ValidationError

from orchestrator.routers import provider_catalog as routes
from orchestrator.schemas.model_catalog import (
    CatalogModelCreate,
    CatalogModelUpdate,
    PIN_ONLY_CAPABILITIES,
    LLM_MODEL_CAPABILITIES,
)
from orchestrator.schemas.provider_catalog import AdminDefaultModelSet, EmbeddingChoice
from orchestrator.seed.llm_config import seed
from orchestrator.services import (
    dispatch_credentials as dc,
    knowledge_index as kb,
    readiness,
    llm_endpoint_probe,
)
from orchestrator.services.model_grants import PIN_ONLY_KINDS
from orchestrator.services.provider_catalog import ProviderCatalogService
from orchestrator.services.usage_ledger import UsageLedger, UsageRates
from shared.embedding_recipes import embedding_row_problem, min_score_for_model
from shared.runtime.core import model_registry
from shared.runtime.knowledge.chunker import embedding_version_for_service
from shared.runtime.services.embedding_service import (
    EmbeddingService,
    EmbeddingDimensionError,
    EmbeddingInvalidVectorError,
)
from tests import test_readiness_auto_pin_real_postgres as models_db
from tests._mounted_router import mount_router
from tests._picture_model import PictureModel
from tests.tls_pin_fixtures import tls_certs, tls_server  # noqa: F401
from shared.tls_pinning import TlsPin
from tests.test_admin_models_api import model_catalog_service  # noqa: F401

pg_dsn = models_db.pg_dsn
schema_applied = models_db.schema_applied
db = models_db.db
MEDIA = "media_embedding"
ADMIN = {"id": "admin"}


@pytest.fixture
def model():
    with PictureModel() as server:
        yield server


def settings(model, caps, *, pin=False):
    return {
        "systemEndpoints": [
            {
                "label": "Squares",
                "baseUrl": model.base_url,
                "models": [
                    {
                        "id": "embeddinggemma-2-colours",
                        "servedModelId": "embeddinggemma-2",
                        "capabilities": caps,
                        "params": {"embedding": {"api": "content", "min_score": None}},
                    }
                ],
            }
        ],
        "defaults": {MEDIA: "embeddinggemma-2-colours"} if pin else {},
    }


def index(db, monkeypatch):
    monkeypatch.setattr(model_registry, "_catalog_lookup", db.resolve_catalog_model)
    dispatch = dc.DispatchCredentialDependencies(
        db, Mock(), model_registry.resolve_model
    )
    return SimpleNamespace(
        store=db,
        logger=Mock(),
        inject_system_kb_embedding_profile=partial(
            dc.inject_system_kb_embedding_profile, dependencies=dispatch
        ),
    )


def square():
    buf = BytesIO()
    Image.new("RGB", (32, 64), "red").save(buf, "PNG")
    return buf.getvalue()


def metered_ledger():
    ledger = UsageLedger(None, UsageRates(None))
    ledger.record_events = AsyncMock()
    return ledger


def test_role_and_score_defaults():
    assert (
        MEDIA in LLM_MODEL_CAPABILITIES
        and MEDIA in PIN_ONLY_CAPABILITIES
        and MEDIA in PIN_ONLY_KINDS
    )
    assert min_score_for_model("org/EmbeddingGemma-2") == 0.65
    assert min_score_for_model("Qwen/Qwen3-VL-Embedding-2B") == 0.36
    assert min_score_for_model("qwen3-embedding-8b") is None
    assert embedding_row_problem({"api": "chat"}, [MEDIA])
    assert not embedding_row_problem({"api": "messages", "recipe": "qwen3-vl"}, [MEDIA])
    for value in (0, 0.4, 1, None):
        assert not embedding_row_problem(
            {"min_score": value, "api": "content"}, [MEDIA]
        )
    for value in (-0.1, 1.1, True, "1", float("nan")):
        assert embedding_row_problem({"min_score": value}, [MEDIA])


@pytest.mark.asyncio
@pytest.mark.parametrize("flag", ["add_generation_prompt", "add_special_tokens"])
async def test_stand_in_requires_both_flags_for_messages(model, flag):
    body = {
        "model": "squares",
        "messages": [{"role": "user", "content": [{"type": "text", "text": "red"}]}],
        "add_generation_prompt": True,
        "add_special_tokens": True,
        "encoding_format": "float",
    }
    async with httpx.AsyncClient(base_url=model.base_url) as client:
        assert (await client.post("/embeddings", json=body)).status_code == 200
        del body[flag]
        assert (await client.post("/embeddings", json=body)).status_code == 400


@pytest.mark.asyncio
@pytest.mark.parametrize("pictures", [False, True])
async def test_messages_from_catalog_to_measurement_and_search(
    db, model, model_catalog_service, monkeypatch, pictures
):
    config = settings(model, ["embedding", MEDIA] if pictures else ["embedding"])
    row = config["systemEndpoints"][0]["models"][0]
    name = "Qwen/Qwen3-VL-Embedding-2B-local"
    row.update(id=name, servedModelId="Qwen/Qwen3-VL-Embedding-2B")
    row["params"]["embedding"] = {"api": "messages"}
    config["defaults"] = {"embedding": name}
    if pictures:
        config["defaults"][MEDIA] = name
    await seed(db, config)
    saved = await db.find_model_by_model_id(name)
    assert saved["params_json"]["embedding"] == {"api": "messages", "dimensions": 48}
    admin = replace(model_catalog_service, store=db)
    count = len(model.calls)
    assert count > 0
    assert (await admin.test_catalog_model(str(saved["id"])))["ok"]
    assert len(model.calls) - count == (4 if pictures else 1)

    deps = index(db, monkeypatch)
    text = await kb.build_kb_embedding_service(dependencies=deps)
    red = await text.embed_query("red")
    blue = await text.embed("blue")
    assert red != blue
    assert await text.embed_batch(["blue", "red"]) == [blue, red]
    if pictures:
        picture = await kb.build_kb_picture_service(deps)
        assert picture.same_model(text)
        assert await picture.embed_query("red") == red
        assert await picture.embed_picture(square(), "image/png") == red[:48]
        assert model.calls[-1]["size"] == (32, 64)
    for call in model.calls:
        assert call["model"] == "Qwen/Qwen3-VL-Embedding-2B"
        assert call["form"] == "messages"
        assert call["system"] == "Represent the user's input."


@pytest.mark.asyncio
async def test_qwen_vl_defaults_to_content_and_both_settings_change_stamps(model):
    def service(**kwargs):
        return EmbeddingService(
            model="Qwen/Qwen3-VL-Embedding-8B",
            base_url=model.base_url,
            api_key="fixture",
            expected_dimensions=48,
            **kwargs,
        )

    default = service()
    assert default.recipe == "qwen3-vl"
    await default.embed_picture(square(), "image/png")
    await default.embed_query("red")
    assert [c["form"] for c in model.calls] == ["content", "text"]
    messages = service(api="messages")
    plain = service(api="messages", recipe="none")
    await plain.embed("blue")
    assert model.calls[-1]["system"] is None
    for other in (default, plain):
        assert not messages.same_model(other)
        assert kb.picture_stamp(messages) != kb.picture_stamp(other)
        assert embedding_version_for_service(messages) != embedding_version_for_service(
            other
        )


@pytest.mark.asyncio
async def test_messages_keep_order_with_a_few_requests_at_a_time(model, monkeypatch):
    service = EmbeddingService(
        model="alias",
        base_url=model.base_url,
        api_key="fixture",
        expected_dimensions=48,
        api="messages",
        recipe="qwen3-vl",
    )
    texts = [f"section {i}" for i in range(13)]
    expected = [await service.embed(t) for t in texts]
    model.calls.clear()
    active = peak = 0
    lock = threading.Lock()
    embed = model._embed

    def delayed(body, auth):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(active, peak)
        response = embed(body, auth)
        if body["messages"][-1]["content"][0]["text"] == "extra":
            response[1]["data"] *= 2
        time.sleep(0.08 if "section 0" in str(body) else 0.01)
        with lock:
            active -= 1
        return response

    monkeypatch.setattr(model, "_embed", delayed)
    assert await service.embed_batch(texts) == expected
    assert 1 < peak <= 4
    assert sorted(c["text"] for c in model.calls) == sorted(texts)
    assert all(c["system"] == "Represent the user's input." for c in model.calls)
    with pytest.raises(EmbeddingInvalidVectorError, match="exactly one"):
        await service.embed_batch(["red", "extra"])


@pytest.mark.asyncio
async def test_picture_only_never_chosen_or_counted(
    db, model, model_catalog_service, monkeypatch
):
    await seed(db, settings(model, [MEDIA]), auto_pin=True)
    row = await db.find_model_by_model_id("embeddinggemma-2-colours")
    assert row and not model.calls
    assert await db.resolve_default_for_capability(MEDIA) is None
    assert await kb.build_kb_picture_service(index(db, monkeypatch)) is None
    available = await replace(model_catalog_service, store=db).list_available_models()
    assert "media_embedding_models" not in available
    assert row["model_id"] not in str(available)
    ready = await readiness.compute_readiness(db)
    assert ready["missing_providers"] == ["any"]
    assert MEDIA not in ready["missing_capabilities"]
    with pytest.raises(HTTPException, match="restricted"):
        await replace(model_catalog_service, store=db).update_catalog_model(
            str(row["id"]), CatalogModelUpdate(access="restricted")
        )
    caps = [MEDIA, "chat"]
    with pytest.raises(ValidationError):
        CatalogModelUpdate(capabilities=caps)
    with pytest.raises(ValueError):
        await db.update_model(str(row["id"]), capabilities=caps)
    with pytest.raises(asyncpg.CheckViolationError):
        await db.execute("UPDATE models SET capabilities=$1", caps)


@pytest.mark.asyncio
async def test_auto_pin_on_a_dual_model_enables_only_text(
    db, model, model_catalog_service, monkeypatch
):
    ledger = metered_ledger()
    admin = replace(model_catalog_service, store=db, usage_ledger=ledger)
    endpoint = await db.create_system_llm_endpoint(
        label="Squares", base_url=model.base_url, api_key=None, key_prefix=None
    )
    name = "embeddinggemma-2"
    row = await admin.create_catalog_model(
        CatalogModelCreate(
            provider_kind="endpoint",
            provider_ref=str(endpoint["id"]),
            model_id=name,
            display_label="Squares",
            family="default",
            capabilities=[MEDIA],
            params_json={"embedding": {"api": "content", "min_score": 0.4}},
        )
    )
    assert not model.calls and await db.embedding_defaults() == (None, None)
    with pytest.raises(HTTPException, match="lowest picture score"):
        await admin.update_catalog_model(
            row["id"], CatalogModelUpdate(params_json={"embedding": {"min_score": 1.1}})
        )
    edited = await admin.update_catalog_model(
        row["id"], CatalogModelUpdate(capabilities=["embedding", MEDIA])
    )
    assert [call["form"] for call in model.calls] == ["text"]
    await ledger.drain()
    ledger.record_events.assert_not_awaited()
    assert edited["params_json"]["embedding"] == {
        "api": "content",
        "min_score": 0.4,
        "dimensions": 48,
    }
    assert await db.embedding_defaults() == (name, None)
    assert await kb.build_kb_picture_service(index(db, monkeypatch)) is None
    await db.set_default_llm_model(MEDIA, name)
    await models_db._add(db, row["provider_ref"], "other", MEDIA)
    deleted = await admin.delete_catalog_model(row["id"])
    assert MEDIA in deleted["warning"] and "falls back" not in deleted["warning"]
    assert await kb.build_kb_picture_service(index(db, monkeypatch)) is None


def test_picture_identity_tracks_the_vector_space_but_ignores_keys_and_scores():
    def service(**overrides):
        args = dict(
            model="embeddinggemma-2",
            base_url="http://localhost:9000/v1",
            api_key="fixture",
            expected_dimensions=48,
        )
        return EmbeddingService(**(args | overrides))

    original = service()
    rotated = service(api_key="different", picture_settings={"min_score": 0.1})
    assert original.min_score == 0.65 and rotated.min_score == 0.1
    assert original.same_model(rotated)
    assert kb.picture_stamp(original) == kb.picture_stamp(rotated)
    for changed in (
        service(base_url="http://localhost:9001/v1"),
        service(model="other"),
        service(recipe="none"),
        service(expected_dimensions=384),
    ):
        assert not original.same_model(changed)
        assert kb.picture_stamp(original) != kb.picture_stamp(changed)


@pytest.mark.asyncio
async def test_picture_pin_and_row_test_measure_a_shared_space(
    db, model, model_catalog_service, monkeypatch
):
    await seed(db, settings(model, [MEDIA], pin=True))
    row = await db.find_model_by_model_id("embeddinggemma-2-colours")
    assert row["params_json"]["embedding"] == {
        "api": "content",
        "dimensions": 48,
        "min_score": None,
    }
    assert [c["form"] for c in model.calls] == ["content", "content", "text", "text"]
    assert all(c["model"] == "embeddinggemma-2" for c in model.calls)
    assert all(c["size"] == (64, 64) for c in model.calls[:2])
    assert [c["text"] for c in model.calls[2:]] == [
        f"task: search result | query: a {colour} square" for colour in ("red", "blue")
    ]
    svc = await kb.build_kb_picture_service(index(db, monkeypatch))
    assert svc.min_score is None
    assert len(await svc.embed_picture(square(), "image/png")) == 48
    assert (
        model.calls[-1]["size"] == (32, 64)
        and model.calls[-1]["media_type"] == "image/png"
    )
    ledger = metered_ledger()
    admin = replace(model_catalog_service, store=db, usage_ledger=ledger)
    assert (await admin.test_catalog_model(str(row["id"])))["ok"]
    await ledger.drain()
    assert [
        call.args[0][0].details["via"] for call in ledger.record_events.await_args_list
    ] == ["kb_picture", "kb_picture", "kb_picture_query", "kb_picture_query"]
    await db.update_model(str(row["id"]), enabled=False)
    assert await kb.build_kb_picture_service(index(db, monkeypatch)) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "reason", "refuse"),
    [
        (500, "HTTP 500", False),
        (429, "HTTP 429", False),
        ("slow", "did not answer", False),
        ("wrong_length", "different lengths", True),
        ("ignores", "same vector", True),
        ("refuses", "does not accept pictures", True),
        ("half_read", "only zeros", True),
        ("swapped", "match the words", True),
        ("invalid", "invalid numbers", True),
        ("multiple", "exactly one", True),
    ],
)
async def test_test_and_pin_failures(
    db, model, model_catalog_service, failure, reason, refuse, monkeypatch
):
    await seed(db, settings(model, [MEDIA]))
    row = await db.find_model_by_model_id("embeddinggemma-2-colours")
    model.failure = failure
    if failure == "slow":
        model.delay = 0.25
        monkeypatch.setattr(
            llm_endpoint_probe,
            "probe_picture_model",
            partial(llm_endpoint_probe.probe_picture_model, timeout=0.05),
        )
    admin = replace(model_catalog_service, store=db)
    result = await admin.test_catalog_model(str(row["id"]))
    assert not result["ok"] and reason in result["error"]
    service = ProviderCatalogService(db, None, None, None)
    pin = service.set_provider_default(
        MEDIA, AdminDefaultModelSet(model="embeddinggemma-2-colours"), admin=ADMIN
    )
    if refuse:
        with pytest.raises(HTTPException, match=reason):
            await pin
        assert await db.get_default_llm_model(MEDIA) is None
    else:
        await pin
        assert await db.get_default_llm_model(MEDIA) == "embeddinggemma-2-colours"
    assert (await db.get_model(str(row["id"])))["params_json"] == row["params_json"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "error"),
    [
        (500, openai.InternalServerError),
        (429, openai.RateLimitError),
        ("refuses", openai.BadRequestError),
        ("wrong_length", EmbeddingDimensionError),
        ("invalid", EmbeddingInvalidVectorError),
        ("multiple", EmbeddingInvalidVectorError),
    ],
)
async def test_service_one_request_and_no_retries(model, failure, error):
    model.failure = failure
    svc = EmbeddingService(
        base_url=model.base_url, api_key="test-key", expected_dimensions=48
    )
    with pytest.raises(error):
        await svc.embed_picture(square(), "image/png")
    assert (
        len(model.calls) == 1 and model.calls[0]["authorization"] == "Bearer test-key"
    )


@pytest.mark.asyncio
async def test_clear_pictures_when_the_shared_model_stops_reading_them(
    db, model, monkeypatch
):
    await seed(db, settings(model, ["embedding", MEDIA]))
    admin = ProviderCatalogService(db, None, None, None)
    name = "embeddinggemma-2-colours"
    both = EmbeddingChoice(text=name, pictures=name)
    await admin.set_embedding_choice(both, admin=ADMIN)
    model.failure = "refuses"
    model.calls.clear()
    await admin.set_embedding_choice(
        EmbeddingChoice(text=name, pictures=None), admin=ADMIN
    )
    assert not model.calls
    assert await db.embedding_defaults() == (name, None)
    text = await kb.build_kb_embedding_service(dependencies=index(db, monkeypatch))
    assert len(await text.embed_query("red")) == 4096
    with pytest.raises(HTTPException, match="does not accept pictures"):
        await admin.set_embedding_choice(both, admin=ADMIN)
    assert [c["form"] for c in model.calls] == ["text", "content"]
    assert await db.embedding_defaults() == (name, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("route", ["paired", "single", "seed"])
async def test_shared_row_chosen_only_for_text(db, model, route):
    config = settings(model, ["embedding", MEDIA])
    name = "embeddinggemma-2-colours"
    model.failure = "refuses"
    if route == "seed":
        config["defaults"] = {"embedding": name}
    await seed(db, config)
    admin = ProviderCatalogService(db, None, None, None)
    if route == "paired":
        await admin.set_embedding_choice(
            EmbeddingChoice(text=name, pictures=None), admin=ADMIN
        )
    if route == "single":
        await admin.set_provider_default(
            "embedding", AdminDefaultModelSet(model=name), admin=ADMIN
        )
    assert await db.embedding_defaults() == (name, None)
    assert [call["form"] for call in model.calls] == ["text"]


@pytest.mark.asyncio
async def test_one_request_for_both_pins_and_one_query(db, model, monkeypatch):
    await seed(db, settings(model, ["embedding", MEDIA]))
    row = await db.find_model_by_model_id("embeddinggemma-2-colours")
    await models_db._add(db, row["provider_ref"], "notes", "embedding")
    service = ProviderCatalogService(db, None, None, None)
    admin = AsyncMock(side_effect=HTTPException(status_code=403))
    deps = routes.ProviderCatalogDependencies(service, admin)
    app = mount_router(
        routes.router, factories={"provider_catalog_dependencies_factory": lambda: deps}
    )
    url = "/api/admin/providers/embedding"
    both = {"text": "embeddinggemma-2-colours", "pictures": "embeddinggemma-2-colours"}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (await client.get(url)).status_code == 403
        assert (await client.put(url, json=both)).status_code == 403
        admin.side_effect = None
        admin.return_value = ADMIN
        assert (await client.get(url, params=both)).json()["pictures_outside"] is False
        assert await db.embedding_defaults() == (None, None)
        assert not model.calls
        assert (
            await client.put(url, json={"text": "notes", "pictures": "notes"})
        ).status_code == 400
        result = (await client.put(url, json=both)).json()
        assert len(model.calls) == 4
        assert result == {
            **both,
            "mode": "one",
            "pictures_outside": False,
            "pictures_waiting": None,
            "notes": None,
        }
        assert (await client.get(url)).json() == result
        deps_index = index(db, monkeypatch)
        deps_index.usage_ledger = metered_ledger()
        text = await kb.build_kb_embedding_service(dependencies=deps_index)
        pictures = await kb.build_kb_picture_service(deps_index)
        assert pictures.same_model(text)
        stamp = kb.picture_stamp(pictures)
        assert (
            stamp == f"embeddinggemma-2:{text.profile_fingerprint}:48:gemma-v1:1024:85"
        )
        query = await text.embed_query("rot")
        assert len(query) == 4096 and pictures.short_query(
            query
        ) == await pictures.embed_picture(square(), "image/png")
        assert len(model.calls) == 6
        await deps_index.usage_ledger.drain()
        assert deps_index.usage_ledger.record_events.await_count == 2
        model.failure = "ignores"
        model.calls.clear()
        changed = (
            await client.put(
                url, json={"text": "notes", "pictures": "embeddinggemma-2-colours"}
            )
        ).json()
        assert changed["mode"] == "two"
        assert [(c["form"], c["model"]) for c in model.calls] == [("text", "notes")]
        assert not pictures.same_model(
            await kb.build_kb_embedding_service(dependencies=deps_index)
        )
        only = (await client.put(url, json={"text": "notes", "pictures": None})).json()
        assert only["mode"] == "text" and only["pictures_outside"] is None
        assert await db.embedding_defaults() == ("notes", None)


@pytest.mark.asyncio
async def test_public_picture_destination_is_reported_without_sending_a_picture(db):
    await seed(db, settings(SimpleNamespace(base_url="https://8.8.8.8/v1"), [MEDIA]))
    service = ProviderCatalogService(db, None, None, None)
    state = await service.embedding_choice("notes", "embeddinggemma-2-colours")
    assert state["pictures_outside"] is True
    assert await db.embedding_defaults() == (None, None)


@pytest.mark.asyncio
async def test_stand_in_understands_position_and_plain_text(model):
    image = Image.new("RGB", (64, 64))
    image.paste("blue", (0, 0, 32, 32))
    buf = BytesIO()
    image.save(buf, "PNG")
    svc = EmbeddingService(
        base_url=model.base_url, api_key="fixture", expected_dimensions=48
    )
    grid = await svc.embed_picture(buf.getvalue(), "image/png")
    for question in ("blue top left", "blaues Quadrat oben links"):
        assert svc.short_query(await svc.embed_query(question)) == grid
    assert svc.short_query(await svc.embed_query("blue bottom right")) != grid
    ordinary = await svc.embed_query("a flower")
    assert ordinary == await svc.embed_query("a flower")
    assert max(svc.short_query(ordinary)) < 0


@pytest.mark.asyncio
async def test_picture_request_uses_the_endpoint_certificate(tls_certs):
    pin = TlsPin.from_pem(tls_certs.leaf.read_text())
    with tls_server(tls_certs.leaf, tls_certs.leaf_key) as srv:
        service = EmbeddingService(
            base_url=srv.url, api_key="fixture", tls_pin=pin, expected_dimensions=2
        )
        assert await service.embed_picture(square(), "image/png") == [0.1, 0.2]
        assert srv.requests[0]["authorization"] == "Bearer fixture"
    with tls_server(tls_certs.swap, tls_certs.swap_key) as srv:
        service = EmbeddingService(
            base_url=srv.url, api_key="fixture", tls_pin=pin, expected_dimensions=2
        )
        with pytest.raises(openai.APIConnectionError):
            await service.embed_picture(square(), "image/png")
        assert srv.requests == []


@pytest.mark.asyncio
async def test_failure_between_the_writes_rolls_back_both_pins(db, model, monkeypatch):
    await seed(db, settings(model, ["embedding", MEDIA]))
    service = ProviderCatalogService(db, None, None, None)
    await db.set_default_llm_model("embedding", "before")
    write = db.set_default_llm_model

    async def fail_second(kind, *args, **kwargs):
        if kind == MEDIA:
            assert (
                await db.get_default_llm_model("embedding")
                == "embeddinggemma-2-colours"
            )
            raise RuntimeError("between pins")
        await write(kind, *args, **kwargs)

    monkeypatch.setattr(db, "set_default_llm_model", fail_second)
    with pytest.raises(RuntimeError, match="between pins"):
        await service.set_embedding_choice(
            EmbeddingChoice(
                text="embeddinggemma-2-colours", pictures="embeddinggemma-2-colours"
            ),
            admin=ADMIN,
        )
    assert await db.embedding_defaults() == ("before", None)


@pytest.mark.asyncio
async def test_picture_choice_rings_the_worker_after_commit(db, model, monkeypatch):
    await seed(db, settings(model, ["embedding", MEDIA]))
    deps = index(db, monkeypatch)
    deps.wake_picture_embedder = Mock()
    deps.usage_ledger = metered_ledger()
    admin = ProviderCatalogService(db, None, None, None, knowledge_index=deps)
    model_id = "embeddinggemma-2-colours"
    await admin.set_provider_default(
        MEDIA, AdminDefaultModelSet(model=model_id), admin=ADMIN
    )
    deps.wake_picture_embedder.assert_called_once()
    await deps.usage_ledger.drain()
    assert deps.usage_ledger.record_events.await_count == 4
    with patch.object(ProviderCatalogService, "embedding_impact", return_value={}):
        await admin.set_embedding_choice(
            EmbeddingChoice(text=model_id, pictures=None), admin=ADMIN
        )
    assert deps.wake_picture_embedder.call_count == 2
    assert await db.embedding_defaults() == (model_id, None)
