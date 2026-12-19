"""Cortecs (api.cortecs.ai) as a system LLM provider.

Cortecs is a router: one key reaches many labs' models over an OpenAI-compatible
API, with bare ids (``glm-5.4``, ``gpt-5.4``). Catalog ids carry the
``cortecs/`` routing prefix so they never collide with the labs' own rows; every
layer that strips or recognises a routing prefix must know it.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest

from orchestrator.schemas.provider_catalog import VALID_SYSTEM_API_KEY_PROVIDERS
from orchestrator.services.audit_usage import catalog_wire_name
from orchestrator.services.dispatch_credentials import provider_of_model
from orchestrator.services.family_matcher import detect_family
from shared.runtime.core.loader import (
    CORTECS_BASE_URL,
    LLMConfig,
    _create_cortecs_llm,
    create_llm,
)
from shared.runtime.core.model_registry import (
    _factory_provider,
    family_of,
    served_model_problem,
)
from shared.runtime.core.transport_resolution import (
    catalog_model_of,
    llm_role_violation,
    provider_base_url,
    wire_model_id,
)


@pytest.fixture(autouse=True)
def _no_cortecs_env(monkeypatch):
    monkeypatch.delenv("CORTECS_API_KEY", raising=False)


def _kwargs(chat) -> dict:
    return chat.call_args.kwargs


class TestFactory:
    @patch("shared.runtime.core.loader.ReasoningChatOpenAI")
    def test_create_llm_routes_to_cortecs_with_the_bare_id(self, chat):
        llm = create_llm(
            LLMConfig(model="cortecs/glm-5.4", provider="cortecs", api_key="ck")
        )
        kwargs = _kwargs(chat)
        assert kwargs["model"] == "glm-5.4"
        assert kwargs["base_url"] == CORTECS_BASE_URL == "https://api.cortecs.ai/v1"
        assert kwargs["api_key"] == "ck"
        assert kwargs["use_responses_api"] is False
        # Usage and rates stay keyed on the catalog id.
        assert catalog_model_of(llm) == "cortecs/glm-5.4"

    @patch("shared.runtime.core.loader.ReasoningChatOpenAI")
    def test_a_responses_only_family_uses_the_responses_api(self, chat):
        # Cortecs serves /v1/responses; GPT-6.3 needs it for tool calls.
        _create_cortecs_llm(LLMConfig(model="cortecs/gpt-6.3-astra", api_key="ck"))
        assert _kwargs(chat)["model"] == "gpt-6.3-astra"
        assert _kwargs(chat)["use_responses_api"] is True

    @patch("shared.runtime.core.loader.ReasoningChatOpenAI")
    def test_a_served_string_is_sent_without_the_prefix(self, chat):
        _create_cortecs_llm(
            LLMConfig(
                model="cortecs/glm-5.4-eu",
                served_model="cortecs/glm-5.4",
                api_key="ck",
            )
        )
        assert _kwargs(chat)["model"] == "glm-5.4"

    @patch("shared.runtime.core.loader.ReasoningChatOpenAI")
    def test_the_env_key_is_used_for_cortecs_own_endpoint(self, chat, monkeypatch):
        monkeypatch.setenv("CORTECS_API_KEY", "env-ck")
        _create_cortecs_llm(LLMConfig(model="cortecs/glm-5.4"))
        assert _kwargs(chat)["api_key"] == "env-ck"

    def test_the_env_key_never_follows_another_host(self, monkeypatch):
        monkeypatch.setenv("CORTECS_API_KEY", "env-ck")
        with pytest.raises(ValueError, match="CORTECS_API_KEY"):
            _create_cortecs_llm(
                LLMConfig(model="cortecs/glm-5.4", base_url="https://evil.example/v1")
            )

    def test_no_key_raises(self):
        with pytest.raises(ValueError, match="CORTECS_API_KEY"):
            _create_cortecs_llm(LLMConfig(model="cortecs/glm-5.4"))


class TestTransport:
    def test_a_role_without_a_key_is_refused_before_dispatch(self):
        reason = llm_role_violation(
            "llm", {"model": "cortecs/glm-5.4", "provider": "cortecs"}, env={}
        )
        assert reason and "cortecs" in reason

    def test_a_role_with_the_env_key_is_usable(self):
        section = {"model": "cortecs/glm-5.4", "provider": "cortecs"}
        assert llm_role_violation("llm", section, env={"CORTECS_API_KEY": "ck"}) is None

    def test_flat_capabilities_reach_cortecs_own_api(self):
        assert provider_base_url("cortecs") == CORTECS_BASE_URL

    def test_the_prefix_is_dropped_only_for_cortecs_own_api(self):
        assert wire_model_id("cortecs/glm-5.4", CORTECS_BASE_URL) == "glm-5.4"
        assert (
            wire_model_id("cortecs/glm-5.4", "https://other.example/v1")
            == "cortecs/glm-5.4"
        )


class TestCatalog:
    def test_the_system_key_whitelist_takes_cortecs(self):
        assert "cortecs" in VALID_SYSTEM_API_KEY_PROVIDERS

    def test_a_cortecs_row_gets_the_cortecs_factory(self):
        assert _factory_provider("cortecs") == "cortecs"

    @pytest.mark.parametrize(
        "bare",
        ["glm-5.4", "claude-opus-5-5", "gpt-6.3-astra", "deepseek-v4.1-flash"],
    )
    def test_the_family_is_the_bare_models(self, bare):
        assert family_of(f"cortecs/{bare}") == family_of(bare)
        assert detect_family(f"cortecs/{bare}") == detect_family(bare)

    def test_a_served_string_may_differ_by_its_routing_prefix(self):
        assert served_model_problem("cortecs/glm-5.4", "glm-5.4") is None

    def test_the_provider_heuristic_names_cortecs(self):
        assert provider_of_model("cortecs/glm-5.4") == "cortecs"

    def test_usage_maps_the_sent_name_back_to_the_row(self):
        row = {
            "model_id": "cortecs/glm-5.4",
            "served_model_id": None,
            "provider_kind": "system",
            "provider_ref": "cortecs",
        }
        assert catalog_wire_name(row) == "glm-5.4"
