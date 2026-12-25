"""Saving a catalog row with request fields (Admin → Models, the Helm seed).

What SRW fills in itself is refused, a setting with a place of its own only
warns, and a route whose client does not send the fields refuses the row by
name.
Design: knowledge-base/knowledge/features/browser_live_talk.md §4.12.
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from orchestrator.schemas.model_catalog import CatalogModelCreate, CatalogModelUpdate
from shared.request_fields import FILLED_BY_SRW
from tests.test_admin_models_api import (  # noqa: F401 (fixture)
    TestOneRowPerModelId as _Catalog,
    _row,
    model_catalog_service,
)
from tests.test_seed_llm_config import _fake_db, seed

FAST = {"speed": "fast"}
OWN_PRICE = {"input": 8, "output": 40}
PROXY = {
    "id": "ep-1",
    "label": "House subscription",
    "base_url": "http://proxy:8317/v1",
}


@pytest.fixture
def catalog(model_catalog_service):  # noqa: F811
    """The service on fakes; ``catalog.store.endpoint`` is the one endpoint."""
    store = model_catalog_service.store
    _Catalog._arm(store)
    store.get_system_llm_endpoint = AsyncMock(
        side_effect=lambda ref: {
            "id": ref,
            "label": "Workshop server",
            "base_url": "http://models.example/v1",
            **(getattr(store, "endpoint", None) or {}),
        }
    )
    store.endpoint = None
    # No voice speaks with any of these models.
    store.fetch = AsyncMock(return_value=[])
    return model_catalog_service


def _create(params, **overrides):
    return _Catalog._create(
        model_id="claude-opus-5-5-fast",
        served_model_id="claude-opus-5-5",
        params_json=params,
        **overrides,
    )


async def _refusal(call) -> str:
    with pytest.raises(HTTPException) as exc:
        await call
    assert exc.value.status_code == 422
    assert isinstance(exc.value.detail, str)
    return exc.value.detail


class TestCreate:
    @pytest.mark.asyncio
    async def test_the_row_is_stored_and_shown_with_its_fields(self, catalog):
        params = {"request_fields": FAST, "rate_usd_per_million_tokens": OWN_PRICE}
        out = await catalog.create_catalog_model(_create(params))
        assert catalog.store.create_model.await_args.kwargs["params_json"] == params
        assert out["request_fields"] == FAST
        assert out["request_fields_warnings"] == []

    @pytest.mark.parametrize("name", sorted(FILLED_BY_SRW))
    @pytest.mark.asyncio
    async def test_what_srw_fills_in_is_refused(self, catalog, name):
        detail = await _refusal(
            catalog.create_catalog_model(
                _create({"request_fields": {name: "sk-value-not-repeated"}})
            )
        )
        assert f"'{name}'" in detail
        assert "sk-value-not-repeated" not in detail
        catalog.store.create_model.assert_not_awaited()

    @pytest.mark.parametrize("value", ["fast", ["speed"], 3, True, [], "", 0, False])
    @pytest.mark.asyncio
    async def test_anything_but_an_object_is_refused(self, catalog, value):
        detail = await _refusal(
            catalog.create_catalog_model(_create({"request_fields": value}))
        )
        assert "JSON object" in detail

    @pytest.mark.parametrize(
        "provider, says",
        [("google", "Google"), ("groq", "Groq"), ("mistral", "Mistral")],
    )
    @pytest.mark.asyncio
    async def test_a_provider_that_would_drop_them_is_refused_by_name(
        self, catalog, provider, says
    ):
        body = _Catalog._create(
            provider_ref=provider,
            model_id="some-model",
            family="default",
            params_json={"request_fields": {"tier": "x"}},
        )
        detail = await _refusal(catalog.create_catalog_model(body))
        assert says in detail
        catalog.store.create_model.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_subscription_proxy_is_refused_by_name(self, catalog):
        catalog.store.endpoint = {"transport_kind": "subscription-proxy"}
        detail = await _refusal(
            catalog.create_catalog_model(
                _create(
                    {"request_fields": FAST},
                    provider_kind="endpoint",
                    provider_ref="ep-1",
                )
            )
        )
        assert "the subscription proxy" in detail

    @pytest.mark.asyncio
    async def test_an_endpoint_of_ones_own_takes_them(self, catalog):
        out = await catalog.create_catalog_model(
            _create(
                {"request_fields": {"priority": 7}},
                provider_kind="endpoint",
                provider_ref="ep-1",
            )
        )
        assert out["request_fields"] == {"priority": 7}

    @pytest.mark.parametrize(
        "capability", ["embedding", "rerank", "whisper", "tts", "live_voice"]
    )
    @pytest.mark.asyncio
    async def test_a_call_that_is_no_chat_request_is_refused(self, catalog, capability):
        body = _Catalog._create(
            provider_ref="openai",
            model_id="some-model",
            family="default",
            capabilities=[capability],
            params_json={"request_fields": {"tier": "x"}},
        )
        detail = await _refusal(catalog.create_catalog_model(body))
        assert capability in detail

    @pytest.mark.asyncio
    async def test_a_wrong_own_price_is_refused(self, catalog):
        detail = await _refusal(
            catalog.create_catalog_model(
                _create({"rate_usd_per_million_tokens": {"input": 8}})
            )
        )
        assert "output" in detail


class TestWarnings:
    @pytest.mark.asyncio
    async def test_a_setting_with_its_own_place_is_saved_with_a_warning(self, catalog):
        fields = {
            "temperature": 0.1,
            "top_p": 0.5,
            "max_completion_tokens": 900,
            "reasoning_effort": "low",
            "service_tier": "fast",
        }
        out = await catalog.create_catalog_model(
            _create(
                {"request_fields": fields, "rate_usd_per_million_tokens": OWN_PRICE}
            )
        )
        assert out["request_fields"] == fields
        assert [(w["code"], w["field"]) for w in out["request_fields_warnings"]] == [
            ("overrides_temperature", "temperature"),
            ("overrides_top_p", "top_p"),
            ("overrides_length", "max_completion_tokens"),
            ("overrides_thinking", "reasoning_effort"),
        ]

    @pytest.mark.parametrize(
        "price, warned",
        [
            ({}, True),
            ({"pricing_id": ""}, True),
            ({"pricing_id": "openai/gpt-6.2-sol"}, False),
            ({"rate_usd_per_million_tokens": OWN_PRICE}, False),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_row_without_a_price_says_so(self, catalog, price, warned):
        out = await catalog.create_catalog_model(
            _create({"request_fields": FAST, **price})
        )
        codes = [w["code"] for w in out["request_fields_warnings"]]
        assert codes == (["no_price"] if warned else [])

    @pytest.mark.asyncio
    async def test_a_plain_row_has_neither(self, catalog):
        out = await catalog.create_catalog_model(_create({"top_p": 0.9}))
        assert out["request_fields"] is None
        assert out["request_fields_warnings"] == []

    def test_a_row_written_past_the_check_can_still_be_listed(self, catalog):
        shape = catalog._serialize_catalog_model(
            _row(params_json={"request_fields": ["speed"]})
        )
        assert shape["request_fields"] == ["speed"]
        assert [w["code"] for w in shape["request_fields_warnings"]] == ["unreadable"]


class TestUpdate:
    async def _update(self, catalog, existing, **fields):
        _Catalog._arm(catalog.store, existing=_row(**existing))
        return await catalog.update_catalog_model(
            "11111111-1111-1111-1111-111111111111", CatalogModelUpdate(**fields)
        )

    @pytest.mark.asyncio
    async def test_the_same_refusals(self, catalog):
        detail = await _refusal(
            self._update(catalog, {}, params_json={"request_fields": {"stream": False}})
        )
        assert "'stream'" in detail
        catalog.store.update_model.assert_not_awaited()

    @pytest.mark.parametrize(
        "patch, says",
        [
            ({"provider_ref": "google"}, "Google"),
            ({"capabilities": ["embedding"]}, "embedding"),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_row_with_fields_cannot_move_where_they_are_dropped(
        self, catalog, patch, says
    ):
        existing = {"params_json": {"request_fields": FAST}}
        assert says in await _refusal(self._update(catalog, existing, **patch))
        catalog.store.update_model.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_it_can_when_the_fields_go_with_the_same_change(self, catalog):
        existing = {"params_json": {"request_fields": FAST}}
        out = await self._update(
            catalog, existing, provider_ref="google", params_json=None
        )
        assert out["request_fields"] is None

    @pytest.mark.asyncio
    async def test_other_changes_do_not_check_an_old_row(self, catalog):
        existing = {"params_json": {"request_fields": {"model": "x"}}}
        await self._update(catalog, existing, enabled=False)
        catalog.store.update_model.assert_awaited_once()


class TestSeed:
    @staticmethod
    def _entry(**fields):
        return {
            "id": "claude-opus-5-5-fast",
            "servedModelId": "claude-opus-5-5",
            "capabilities": ["chat"],
            **fields,
        }

    @pytest.mark.asyncio
    async def test_a_declared_row_is_seeded_with_its_fields(self):
        db = _fake_db(existing_api_keys=[{"provider": "anthropic"}])
        params = {"request_fields": FAST, "rate_usd_per_million_tokens": OWN_PRICE}
        report = await seed(
            db, {"systemModels": [self._entry(provider="anthropic", params=params)]}
        )
        assert report.models_seeded == [("anthropic", "claude-opus-5-5-fast")]
        assert db.create_model.await_args.kwargs["params_json"] == params

    @pytest.mark.parametrize(
        "provider, params, says",
        [
            ("anthropic", {"request_fields": {"api_key": "sk-hidden-1"}}, "'api_key'"),
            ("google", {"request_fields": FAST}, "Google"),
            ("anthropic", {"rate_usd_per_million_tokens": 8}, "object"),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_row_the_admin_form_refuses_is_refused_and_reported(
        self, caplog, provider, params, says
    ):
        db = _fake_db(existing_api_keys=[{"provider": provider}])
        with caplog.at_level("ERROR", logger="orchestrator.seed.llm_config"):
            report = await seed(
                db, {"systemModels": [self._entry(provider=provider, params=params)]}
            )
        db.create_model.assert_not_awaited()
        [(anchor, model, reason)] = report.models_refused
        assert (anchor, model) == (provider, "claude-opus-5-5-fast")
        assert says in reason and says in caplog.text
        assert "sk-hidden-1" not in reason + caplog.text


def test_the_create_body_leaves_the_check_to_the_catalog():
    # One place refuses, with one text: a validation error of the body would
    # reach the form as a list of objects.
    body = CatalogModelCreate(
        provider_kind="system",
        provider_ref="openai",
        model_id="m",
        display_label="M",
        capabilities=["chat"],
        family="default",
        params_json={"request_fields": {"model": "x"}},
    )
    assert body.params_json == {"request_fields": {"model": "x"}}
