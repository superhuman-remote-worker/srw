"""A catalog row's request fields on their way to the agent.

Dispatch writes them next to the model of every slot, clears them when the
model changes, takes them from the row only, and no session stores them.
Design: knowledge-base/knowledge/features/browser_live_talk.md §4.12.
"""

from __future__ import annotations

import json
import logging
import os
from unittest.mock import AsyncMock, MagicMock

import pytest

os.environ.setdefault("VECTOR_DB_URL", "postgresql://test@localhost/test")

from orchestrator.security.config_redaction import (  # noqa: E402
    redact_config_override,
    strip_in_flight_only_keys,
    with_sent_request_fields,
)
from orchestrator.services import dispatch_credentials as dc  # noqa: E402
from shared.runtime.core.model_registry import (  # noqa: E402
    UnknownModelError,
    _catalog_row_to_meta,
)

ENDPOINT_ID = "22222222-2222-2222-2222-222222222222"

#: model id -> its row's request fields. Each value stands nowhere else.
ROWS = {
    "gpt-6.2-sol-ultrafast": {"service_tier": "tier-main-a1"},
    "glm-5.3-onehost": {"provider": {"order": ["host-sum-b2"]}},
    "claude-opus-5-5-fast": {"speed": "speed-aux-c3"},
    "minimax-m4-x": {"service_tier": "tier-roster-d4"},
    "qwen3.8-max-x": {"service_tier": "tier-entry-e5"},
    "plain-model": None,
}


def _row(model_id: str) -> dict:
    return {
        "provider_kind": "endpoint",
        "provider_ref": ENDPOINT_ID,
        "model_id": model_id,
        "endpoint_id": ENDPOINT_ID,
        "endpoint_base_url": "https://models.example/v1",
        "params_json": {"request_fields": ROWS[model_id], "max_output_tokens": 900},
    }


def _deps() -> dc.DispatchCredentialDependencies:
    store = MagicMock()
    store.get_user_llm_endpoint = AsyncMock(
        return_value={"base_url": "https://models.example/v1", "api_key": "sk-row"}
    )
    store.catalog_model_states = AsyncMock(return_value=[])
    store.resolve_system_api_keys = AsyncMock(return_value={})
    store.resolve_default_for_capability = AsyncMock(return_value=None)
    store.get_user_settings = AsyncMock(return_value={})

    async def resolve(model_id, **_):
        if model_id not in ROWS:
            raise UnknownModelError(model_id)
        return _catalog_row_to_meta(_row(model_id))

    return dc.DispatchCredentialDependencies(
        store=store, logger=logging.getLogger("test"), resolve_model=resolve
    )


async def _inject(section: dict) -> dict:
    await dc.inject_model_credentials(
        section=section,
        model_id=section["model"],
        user_id=None,
        resolved_keys={},
        dependencies=_deps(),
    )
    return section


async def _inject_env(env: dict, prefix: str, model_id: str) -> dict:
    await dc.inject_env_key_credentials(
        env_keys=env,
        prefix=prefix,
        model_id=model_id,
        user_id=None,
        resolved_keys={},
        dependencies=_deps(),
    )
    return env


class TestRegistry:
    def test_both_row_shapes_carry_them(self):
        endpoint = _catalog_row_to_meta(_row("gpt-6.2-sol-ultrafast"))
        system = _catalog_row_to_meta(
            {
                "provider_kind": "system",
                "provider_ref": "anthropic",
                "model_id": "claude-opus-5-5-fast",
                "params_json": {"request_fields": {"speed": "sys-f6"}},
            }
        )
        assert endpoint.request_fields == {"service_tier": "tier-main-a1"}
        assert system.request_fields == {"speed": "sys-f6"}
        assert _catalog_row_to_meta(_row("plain-model")).request_fields is None

    def test_a_row_stays_hashable(self):
        assert isinstance(hash(_catalog_row_to_meta(_row("glm-5.3-onehost"))), int)

    def test_a_broken_row_can_be_listed_but_not_run(self):
        # Written past the check (SQL): the admin list still opens, and the
        # model never runs as if it had no fields.
        meta = _catalog_row_to_meta(
            {**_row("plain-model"), "params_json": {"request_fields": ["speed"]}}
        )
        with pytest.raises(ValueError, match="JSON object"):
            meta.request_fields_wire


class TestModelSection:
    @pytest.mark.asyncio
    async def test_the_rows_fields_ride_next_to_the_model(self):
        section = await _inject({"model": "gpt-6.2-sol-ultrafast"})
        assert json.loads(section["request_fields"]) == {"service_tier": "tier-main-a1"}
        assert "extra_body" not in section

    @pytest.mark.asyncio
    async def test_a_callers_own_never_survive(self):
        for own in ({"speed": "mine"}, '{"speed": "mine"}'):
            section = await _inject(
                {"model": "gpt-6.2-sol-ultrafast", "request_fields": own}
            )
            assert json.loads(section["request_fields"]) == {
                "service_tier": "tier-main-a1"
            }

    @pytest.mark.asyncio
    async def test_a_row_without_fields_clears_the_previous_models(self):
        section = await _inject(
            {"model": "plain-model", "request_fields": '{"speed": "old"}'}
        )
        assert "request_fields" in section
        assert section["request_fields"] is None

    def test_a_dropped_slot_drops_them(self):
        section = {"model": "a", "request_fields": "{}", "temperature": 0.4}
        dc.clear_section_route(section)
        assert section == {"temperature": 0.4}
        env = {"VISION_MODEL": "a", "VISION_REQUEST_FIELDS": "{}", "OTHER": "1"}
        dc.clear_env_route(env, "VISION")
        assert env == {"OTHER": "1"}


class TestEnvBlock:
    @pytest.mark.parametrize("prefix", ["VISION", "CITATION_LLM"])
    @pytest.mark.asyncio
    async def test_the_clients_that_send_chat_requests_get_them(self, prefix):
        env = await _inject_env({}, prefix, "gpt-6.2-sol-ultrafast")
        assert json.loads(env[f"{prefix}_REQUEST_FIELDS"]) == {
            "service_tier": "tier-main-a1"
        }

    @pytest.mark.asyncio
    async def test_a_reused_block_drops_a_previous_rows(self):
        env = await _inject_env(
            {"VISION_REQUEST_FIELDS": '{"speed": "old"}'}, "VISION", "plain-model"
        )
        assert "VISION_REQUEST_FIELDS" not in env

    @pytest.mark.asyncio
    async def test_a_callers_own_endpoint_gets_none(self):
        env = await _inject_env(
            {
                "VISION_BASE_URL": "https://byo.example/v1",
                "VISION_API_KEY": "sk-owner",
                "VISION_REQUEST_FIELDS": '{"speed": "old"}',
            },
            "VISION",
            "gpt-6.2-sol-ultrafast",
        )
        assert "VISION_REQUEST_FIELDS" not in env

    def test_the_agent_may_export_them_and_clears_them(self, monkeypatch):
        from shared.runtime.core.transport_resolution import (
            clear_served_model_env,
            exportable_env_keys,
        )

        exportable, dropped = exportable_env_keys(
            {"VISION_REQUEST_FIELDS": "{}", "CITATION_LLM_REQUEST_FIELDS": "{}"}
        )
        assert len(exportable) == 2 and not dropped
        for prefix in ("VISION", "CITATION_LLM"):
            monkeypatch.setenv(f"{prefix}_REQUEST_FIELDS", '{"speed": "old"}')
        clear_served_model_env()
        assert "VISION_REQUEST_FIELDS" not in os.environ
        assert "CITATION_LLM_REQUEST_FIELDS" not in os.environ


#: slot -> the fields that slot's own row brings.
EVERY_SLOT = {
    "llm": "tier-main-a1",
    "llm.summarization": "host-sum-b2",
    "auxiliary": "speed-aux-c3",
    "subagents.llm": "tier-roster-d4",
    "subagents.roster.scout.llm": "tier-entry-e5",
}


def _every_slot() -> dict:
    return {
        "llm": {
            "model": "gpt-6.2-sol-ultrafast",
            "summarization": {"model": "glm-5.3-onehost"},
        },
        "auxiliary": {"model": "claude-opus-5-5-fast"},
        "subagents": {
            "llm": {"model": "minimax-m4-x"},
            "roster": {
                "scout": {"llm": {"model": "qwen3.8-max-x"}},
                "plain": {
                    "llm": {"model": "plain-model", "request_fields": '{"a": 1}'}
                },
            },
        },
    }


def _at(config: dict, path: str) -> dict:
    for part in path.split("."):
        config = config[part]
    return config


class TestEverySlot:
    @pytest.mark.asyncio
    async def test_of_a_session(self):
        out = await dc.inject_thread_dispatch_credentials(
            _every_slot(), user_id=None, dependencies=_deps()
        )
        for path, value in EVERY_SLOT.items():
            assert value in _at(out, path)["request_fields"], path
        assert _at(out, "subagents.roster.plain.llm")["request_fields"] is None

    @pytest.mark.asyncio
    async def test_of_a_job(self):
        from orchestrator.services import job_dispatch_credentials as jdc

        deps = _deps()

        async def inject_model(**kwargs):
            kwargs.pop("dependencies", None)
            return await dc.inject_model_credentials(**kwargs, dependencies=deps)

        out = await jdc.inject_dispatch_credentials(
            {"id": "j1", "user_id": None, "project_id": None},
            _every_slot(),
            dependencies=jdc.DispatchCredentialDependencies(
                store=deps.store,
                logger=deps.logger,
                resolve_model=deps.resolve_model,
                inject_model_credentials=inject_model,
                inject_env_key_credentials=AsyncMock(return_value=None),
                inject_search_credentials=AsyncMock(side_effect=lambda co, **kw: co),
                inject_system_kb_embedding_profile=AsyncMock(return_value=None),
                dispatch_llm_provider_fallback=lambda job, co: None,
                nested_model_slots=dc.nested_model_slots,
            ),
        )
        for path, value in EVERY_SLOT.items():
            assert value in _at(out, path)["request_fields"], path
        assert _at(out, "subagents.roster.plain.llm")["request_fields"] is None

    @pytest.mark.asyncio
    async def test_a_value_in_a_slot_without_a_model_is_dropped(self):
        config = {
            "llm": {
                "model": "plain-model",
                "summarization": {"request_fields": '{"speed": "mine"}'},
            }
        }
        out = await dc.inject_thread_dispatch_credentials(
            config, user_id=None, dependencies=_deps()
        )
        assert "request_fields" not in out["llm"]["summarization"]


class TestNothingStoresThem:
    CONFIG = {
        "llm": {
            "model": "m",
            "request_fields": '{"service_tier": "x"}',
            "summarization": {"model": "n", "request_fields": '{"speed": "x"}'},
        },
        "env_keys": {"VISION_MODEL": "v", "VISION_REQUEST_FIELDS": "{}"},
        "subagents": {"roster": {"a": {"llm": {"request_fields": "{}"}}}},
    }

    def test_what_is_stored_is_without_them(self):
        stored = redact_config_override(self.CONFIG)
        assert "request_fields" not in json.dumps(stored).lower()
        assert stored["llm"]["model"] == "m"
        assert stored["env_keys"] == {"VISION_MODEL": "v"}

    def test_a_jobs_resolved_configuration_can_keep_them(self):
        shown = redact_config_override(
            {**self.CONFIG, "api_key": "sk"}, keep_request_fields=True
        )
        assert shown["llm"]["request_fields"] == '{"service_tier": "x"}'
        assert "api_key" not in shown

    def test_every_dispatch_starts_without_them(self):
        config = json.loads(json.dumps(self.CONFIG))
        strip_in_flight_only_keys(config)
        assert "request_fields" not in json.dumps(config).lower()


class TestAJobShowsWhatItSends:
    """The stored resolved configuration is rendered before dispatch writes
    the fields, so they are copied over from what was delivered."""

    STORED = {
        "agent": {
            "llm": {"model": "gpt-6.2-sol-ultrafast", "temperature": 0.3},
            "auxiliary": {"model": None, "timeout": 9},
        }
    }
    DELIVERED = {
        "agent": {
            "llm": {
                "model": "gpt-6.2-sol-ultrafast",
                "served_model": "gpt-6.2-sol",
                "request_fields": '{"service_tier":"tier-main-a1"}',
                "api_key": "sk-row",
                "base_url": "https://models.example/v1",
            },
            "auxiliary": {
                "model": "claude-opus-5-5-fast",
                "request_fields": '{"speed":"speed-aux-c3"}',
                "timeout": 9,
            },
            "env_keys": {
                "VISION_MODEL": "glm-5.3-onehost",
                "VISION_API_KEY": "sk-vision",
                "VISION_REQUEST_FIELDS": '{"provider":{"order":["host-sum-b2"]}}',
                "EMBEDDING_MODEL": "e",
            },
            "subagents": {"roster": {"a": {"llm": {"request_fields": None}}}},
        }
    }

    def test_every_slot_with_fields_is_shown_with_the_model_that_got_them(self):
        shown = with_sent_request_fields(self.STORED, self.DELIVERED)
        assert shown == {
            "agent": {
                "llm": {
                    "model": "gpt-6.2-sol-ultrafast",
                    "served_model": "gpt-6.2-sol",
                    "request_fields": {"service_tier": "tier-main-a1"},
                    "temperature": 0.3,
                },
                "auxiliary": {
                    "model": "claude-opus-5-5-fast",
                    "request_fields": {"speed": "speed-aux-c3"},
                    "timeout": 9,
                },
                "env_keys": {
                    "VISION_MODEL": "glm-5.3-onehost",
                    "VISION_REQUEST_FIELDS": {"provider": {"order": ["host-sum-b2"]}},
                },
            }
        }
        assert "sk-" not in json.dumps(shown)

    def test_a_job_without_fields_is_stored_as_before(self):
        delivered = {"agent": {"llm": {"model": "m", "request_fields": None}}}
        assert with_sent_request_fields(self.STORED, delivered) == self.STORED

    def test_the_job_view_keeps_them(self):
        from orchestrator.services.job_projection import redact_job_config_override

        stored = with_sent_request_fields(self.STORED, self.DELIVERED)
        for value in (stored, json.dumps(stored)):
            view = redact_job_config_override(
                {"id": "j", "resolved_config": value},
                vm_mode=lambda: "disabled",
                runtime_incarnation_key="runtime_incarnation",
                redact_config_override=redact_config_override,
            )
            shown = view["resolved_config"]
            shown = json.loads(shown) if isinstance(shown, str) else shown
            assert shown["agent"]["llm"]["request_fields"] == {
                "service_tier": "tier-main-a1"
            }

    def test_the_run_record_of_a_start_keeps_them(self):
        from orchestrator.services.run_record_scrub import delivered_changes

        changes = delivered_changes(self.STORED, self.DELIVERED)["set"]
        assert changes["/agent/llm/request_fields"] == '{"service_tier":"tier-main-a1"}'
