"""A credential that a request header or a URL carries is hidden on every read.

A caller may send its own ``llm.extra_headers`` with a job, and a model
endpoint's URL may hold a login or a key. Both are accepted and reach the
agent, so the stored value stays whole; a reader sees ``***`` in its place,
and that mark is never stored back over the value.
"""

from __future__ import annotations

import copy
import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException

from orchestrator.application import jobs as jobs_composition
from orchestrator.database import audit_store
from orchestrator.routers import automations as automations_router
from orchestrator.routers import bench as bench_router
from orchestrator.security.config_redaction import (
    redact_config_override,
    redact_public_config_override,
    restore_hidden_config_values,
)
from orchestrator.services import bench as bench_service
from orchestrator.services.config_overrides import refuse_hidden_values
from orchestrator.services.provider_catalog import ProviderCatalogService
from orchestrator.services.thread_projection import redact_thread_metadata
from shared.hidden_credentials import (
    HIDDEN_VALUE,
    hide_transport_credentials,
    take_out_hidden_values,
)
from shared.logging_format import redact as redact_log_line

SECRETS = ("caller-bearer", "caller-key", "url-pass", "url-key")


def _override(**llm: Any) -> dict[str, Any]:
    return {
        "autonomy": "review",
        "llm": {
            "model": "model-a",
            "temperature": 0.2,
            "base_url": "https://bob:url-pass@llm.example:8443/v1?key=url-key&v=2",
            "extra_headers": {
                "Authorization": "Bearer caller-bearer",
                "X-Api-Key": "caller-key",
                "Anthropic-Beta": "beta-1",
                "X-Title": "nightly",
            },
            **llm,
        },
    }


SHOWN = {
    "autonomy": "review",
    "llm": {
        "model": "model-a",
        "temperature": 0.2,
        "base_url": "https://***@llm.example:8443/v1?key=***&v=2",
        "extra_headers": {
            "Authorization": "***",
            "X-Api-Key": "***",
            "Anthropic-Beta": "beta-1",
            "X-Title": "nightly",
        },
    },
}


class TestWhatIsHidden:
    def test_the_values_go_and_everything_else_stays(self):
        stored = _override()
        before = copy.deepcopy(stored)
        assert hide_transport_credentials(stored) == SHOWN
        assert stored == before
        assert hide_transport_credentials(SHOWN) == SHOWN

    @pytest.mark.parametrize(
        "name",
        [
            "authorization",
            "Proxy-Authorization",
            "x-api-key",
            "api-key",
            "Cookie",
            "X-Auth-Token",
            "client_secret",
            "access_token",
            "x-goog-api-key",
            "X-Auth-Key",
        ],
    )
    @pytest.mark.parametrize("holder", ["extra_headers", "default_headers", "headers"])
    def test_a_header_with_a_credentials_name(self, holder, name):
        assert hide_transport_credentials({holder: {name: "v"}}) == {
            holder: {name: HIDDEN_VALUE}
        }

    def test_a_header_name_outside_a_header_map_is_not_touched(self):
        document = {"limits": {"max_tokens_authorization": 5}, "authorization": "x"}
        assert hide_transport_credentials(document) == document

    @pytest.mark.parametrize(
        ("url", "shown"),
        [
            ("https://u:p@h/v1", "https://***@h/v1"),
            ("https://token@h/v1", "https://***@h/v1"),
            ("ssh://git@h/repo.git", "ssh://git@h/repo.git"),
            ("https://h/v1?api_key=k", "https://h/v1?api_key=***"),
            (
                "https://h/v1?a=1&access_token=k#x",
                "https://h/v1?a=1&access_token=***#x",
            ),
            ("https://h/v1?api-version=2026", "https://h/v1?api-version=2026"),
            ("https://h/v1", "https://h/v1"),
            # A text that starts with a URL is not a URL setting.
            ("https://h/?key=k is an example", "https://h/?key=k is an example"),
        ],
    )
    def test_a_url(self, url, shown):
        assert hide_transport_credentials([url]) == [shown]

    def test_what_is_stored_for_the_agent_keeps_them(self):
        """The frozen configuration goes through ``redact_config_override``."""
        assert redact_config_override(_override()) == _override()


class TestReads:
    @pytest.mark.parametrize("as_text", [False, True])
    def test_a_job(self, as_text):
        def stored(value):
            return json.dumps(value) if as_text else value

        job = {
            "id": "j",
            "config_override": stored(_override()),
            "resolved_config": stored({"agent": _override()}),
        }
        read = jobs_composition.redact_job_config_override(job)
        text = json.dumps(read, default=str)
        for secret in SECRETS:
            assert secret not in text
        override = read["config_override"]
        resolved = read["resolved_config"]
        if as_text:
            override, resolved = json.loads(override), json.loads(resolved)
        assert override["llm"]["extra_headers"] == SHOWN["llm"]["extra_headers"]
        assert (
            resolved["agent"]["llm"]["extra_headers"] == SHOWN["llm"]["extra_headers"]
        )

    def test_a_session(self):
        thread = {"id": "t", "metadata": {"config_override": _override()}}
        read = redact_thread_metadata(thread)
        text = json.dumps(read, default=str)
        for secret in SECRETS:
            assert secret not in text
        assert (
            read["metadata"]["config_override"]["llm"]["extra_headers"]
            == SHOWN["llm"]["extra_headers"]
        )

    def test_a_document_that_embeds_overrides(self):
        document = {"spec": {"runtime": {"config": {"layers": [_override()]}}}}
        assert redact_public_config_override(document) == {
            "spec": {"runtime": {"config": {"layers": [SHOWN]}}}
        }

    def test_an_old_audit_row_with_a_copy_of_the_configuration(self):
        row = {
            "id": 1,
            "job_id": "j",
            "agent_type": "a",
            "iteration": 0,
            "step_type": "llm_call",
            "node_name": "execute",
            "step_number": 1,
            "timestamp": None,
            "phase": None,
            "phase_number": None,
            "latency_ms": None,
            "metadata": {
                "description": "https://h/?key=in-a-text stays",
                "config_override": _override(api_key="delivered"),
                "resolved_config": {"agent": _override()},
            },
            "payload": {},
        }
        metadata = audit_store._audit_row_to_doc(row)["metadata"]
        assert metadata["config_override"] == SHOWN
        assert metadata["resolved_config"] == {"agent": SHOWN}
        assert metadata["description"] == "https://h/?key=in-a-text stays"

    def test_the_line_the_agent_logs(self):
        line = redact_log_line(
            "Created LLM: base_url=https://bob:url-pass@h/v1?key=url-key&v=2, timeout=3"
        )
        assert "url-pass" not in line and "url-key" not in line
        assert "&v=2, timeout=3" in line


class TestARoundTrip:
    def test_editing_something_else_keeps_the_values(self):
        sent = copy.deepcopy(SHOWN)
        sent["autonomy"] = "full"
        sent["llm"]["temperature"] = 0.9
        assert restore_hidden_config_values(sent, _override()) == {
            **_override(temperature=0.9),
            "autonomy": "full",
        }

    def test_a_value_entered_again_is_kept(self):
        sent = copy.deepcopy(SHOWN)
        sent["llm"]["extra_headers"]["Authorization"] = "Bearer new"
        sent["llm"]["base_url"] = "https://bob:new@llm.example:8443/v1?key=url-key&v=2"
        restored = restore_hidden_config_values(sent, json.dumps(_override()))
        assert restored["llm"]["extra_headers"]["Authorization"] == "Bearer new"
        assert restored["llm"]["extra_headers"]["X-Api-Key"] == "caller-key"
        assert restored["llm"]["base_url"] == sent["llm"]["base_url"]

    def test_a_removed_header_stays_removed(self):
        sent = copy.deepcopy(SHOWN)
        del sent["llm"]["extra_headers"]["Authorization"]
        restored = restore_hidden_config_values(sent, _override())
        assert "Authorization" not in restored["llm"]["extra_headers"]

    @pytest.mark.parametrize(
        "change",
        [
            {"base_url": "https://other.example/v1"},
            {"base_url": "https://***@other.example/v1?key=***&v=2"},
            {"provider": "openrouter"},
            {"summarization": {"base_url": "https://other.example/v1"}},
        ],
    )
    def test_another_address_gets_none_of_them(self, change):
        sent = copy.deepcopy(SHOWN)
        sent["llm"].update(change)
        restored = restore_hidden_config_values(sent, _override())
        for secret in SECRETS:
            assert secret not in json.dumps(restored)

    def test_another_model_does_not_get_the_header(self):
        sent = copy.deepcopy(SHOWN)
        sent["llm"]["model"] = "model-b"
        restored = restore_hidden_config_values(sent, _override())
        assert restored["llm"]["extra_headers"]["Authorization"] == HIDDEN_VALUE
        # The URL itself is the same, so it still holds its login.
        assert restored["llm"]["base_url"] == _override()["llm"]["base_url"]

    def test_a_mark_that_stays_is_named_and_taken_out(self):
        cleaned, paths = take_out_hidden_values({"list": [SHOWN]})
        assert sorted(paths) == [
            "list[0].llm.base_url",
            "list[0].llm.extra_headers.Authorization",
            "list[0].llm.extra_headers.X-Api-Key",
        ]
        assert cleaned["list"][0]["llm"] == {
            "model": "model-a",
            "temperature": 0.2,
            "extra_headers": {"Anthropic-Beta": "beta-1", "X-Title": "nightly"},
        }

    def test_a_mark_is_refused_by_name(self):
        refuse_hidden_values(_override())
        refuse_hidden_values(None)
        with pytest.raises(HTTPException) as caught:
            refuse_hidden_values(SHOWN)
        assert caught.value.status_code == 422
        assert "llm.extra_headers.Authorization" in caught.value.detail


AUTOMATION_ID = "00000000-0000-0000-0000-00000000bb01"
OWNER_ID = "00000000-0000-0000-0000-00000000bb02"
JOB_OVERRIDE = {
    "llm": {
        "model": "model-a",
        "extra_headers": {"Authorization": "Bearer caller-bearer"},
    }
}


class TestAnAutomation:
    @pytest.fixture
    def env(self, monkeypatch):
        row = {
            "id": AUTOMATION_ID,
            "owner_id": OWNER_ID,
            "project_id": None,
            "name": "Nightly",
            "trigger_type": "manual",
            "job_shape": {},
            "enabled": True,
            "config_override": copy.deepcopy(JOB_OVERRIDE),
        }
        caller = {"id": OWNER_ID, "is_admin": False}
        mod = automations_router
        monkeypatch.setattr(
            mod, "require_approved_user", AsyncMock(return_value=caller)
        )
        monkeypatch.setattr(
            mod, "_resolve_automation_or_404", AsyncMock(return_value=row)
        )
        monkeypatch.setattr(mod, "_check_job_shape", AsyncMock())

        async def edit(_store, stored, _id, **fields):
            return {**stored, **fields}

        edited = AsyncMock(side_effect=edit)
        monkeypatch.setattr(mod.manifest_officers, "edit_automation", edited)
        store = MagicMock()
        store.list_automations = AsyncMock(return_value=[row])
        deps = mod.AutomationsDependencies(
            store=store,
            gitea_client=MagicMock(),
            main_cloud_router=MagicMock(),
            trigger_dispatch=MagicMock(),
            project_job=MagicMock(),
        )
        return deps, edited

    @pytest.mark.asyncio
    async def test_read_change_the_prompt_and_save(self, env):
        mod, (deps, edited) = automations_router, env
        read = await mod.get_automation(MagicMock(), AUTOMATION_ID, dependencies=deps)
        listed = await mod.list_automations(MagicMock(), None, dependencies=deps)
        assert "caller-bearer" not in json.dumps([read, listed])
        override = read["config_override"]
        assert override["llm"]["extra_headers"] == {"Authorization": HIDDEN_VALUE}

        answer = await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(
                prompt="Do it", config_override={**override, "autonomy": "full"}
            ),
            dependencies=deps,
        )
        assert edited.await_args.kwargs["config_override"] == {
            **JOB_OVERRIDE,
            "autonomy": "full",
        }
        assert "caller-bearer" not in json.dumps(answer)

    @pytest.mark.asyncio
    async def test_the_mark_is_not_saved_for_another_model(self, env):
        mod, (deps, edited) = automations_router, env
        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(
                    config_override={
                        "llm": {
                            "model": "model-b",
                            "extra_headers": {"Authorization": HIDDEN_VALUE},
                        }
                    }
                ),
                dependencies=deps,
            )
        assert caught.value.status_code == 422
        edited.assert_not_awaited()


class TestABenchRun:
    def test_a_mark_in_a_task_or_an_arm_is_refused(self):
        marked = {"llm": {"extra_headers": {"Authorization": HIDDEN_VALUE}}}
        task = {"id": "t", "description": "d"}
        arm = {"name": "a", "model": "m"}
        for spec in (
            {"tasks": [{**task, "config_override": marked}], "arms": [arm]},
            {"tasks": [task], "arms": [{**arm, "config_override": marked}]},
        ):
            with pytest.raises(HTTPException) as caught:
                bench_service.freeze_spec(spec)
            assert caught.value.status_code == 422

    @pytest.mark.asyncio
    async def test_a_read_run_hides_them(self, monkeypatch):
        run = {"id": "r", "spec": {"arms": [{"config_override": _override()}]}}
        store = MagicMock()
        store.list_runs = AsyncMock(return_value=[run])
        deps = MagicMock(store=store)
        monkeypatch.setattr(bench_router, "_request_dependencies", lambda _r: deps)
        monkeypatch.setattr(
            bench_router,
            "require_approved_user",
            AsyncMock(return_value={"id": OWNER_ID, "is_admin": True}),
        )
        monkeypatch.setattr(
            bench_router, "_visible_run_or_404", AsyncMock(return_value=run)
        )
        shown = {"id": "r", "spec": {"arms": [{"config_override": SHOWN}]}}
        assert await bench_router.get_run(MagicMock(), "r") == shown
        assert await bench_router.list_runs(MagicMock(), 100) == [shown]


ENDPOINT_URL = "https://bob:url-pass@llm.example/v1"


class TestAModelEndpoint:
    def _service(self):
        row = {"id": "e", "label": "Lab", "base_url": ENDPOINT_URL, "source": "ui"}
        store = MagicMock()
        store.get_system_llm_endpoint = AsyncMock(return_value=row)
        store.list_models = AsyncMock(return_value=[])

        async def update(**fields):
            stored = {k: v for k, v in fields.items() if k == "base_url" and v}
            return {**row, **stored}

        store.update_system_llm_endpoint = AsyncMock(side_effect=update)
        store.get_system_setting = AsyncMock(return_value=None)
        service = ProviderCatalogService(store, MagicMock(), MagicMock(), MagicMock())
        return service, store.update_system_llm_endpoint

    @staticmethod
    def _body(**fields):
        from orchestrator.schemas.provider_catalog import LlmEndpointUpdate

        return LlmEndpointUpdate(**fields)

    @pytest.mark.asyncio
    async def test_renaming_it_keeps_its_login(self):
        service, update = self._service()
        answer = await service.update_provider_endpoint("e", self._body(label="Lab 2"))
        assert answer["base_url"] == "https://***@llm.example/v1"

        # The edit form sends the URL it was shown.
        await service.update_provider_endpoint(
            "e", self._body(label="Lab 2", base_url=answer["base_url"])
        )
        assert update.await_args.kwargs["base_url"] == ENDPOINT_URL

    @pytest.mark.asyncio
    async def test_another_url_needs_it_again(self):
        service, update = self._service()
        with pytest.raises(HTTPException) as caught:
            await service.update_provider_endpoint(
                "e", self._body(base_url="https://***@other.example/v1")
            )
        assert caught.value.status_code == 400
        update.assert_not_awaited()

        await service.update_provider_endpoint(
            "e", self._body(base_url="https://bob:new@other.example/v1")
        )
        assert (
            update.await_args.kwargs["base_url"] == "https://bob:new@other.example/v1"
        )
