"""Restricted models: the system-default guard (WP3), the filtered model list
(WP4, server) and the per-model access routes (WP5, server).

Design: knowledge-base/knowledge/features/restricted_models.md (§ System
defaults, § What users see, § Admin → Models and Helm; acceptance A1, A4, A12,
A16).
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException

from orchestrator.schemas.model_catalog import CatalogModelUpdate, ModelAccessSet
from orchestrator.schemas.provider_catalog import AdminDefaultModelSet
from orchestrator.services.model_catalog import ModelCatalogService
from orchestrator.services.model_grants import picker_model_grants
from orchestrator.services.provider_catalog import ProviderCatalogService
from shared.runtime.core.model_access import MODEL_DENIED_KEY


def _row(model_id, *, caps=("chat", "auxiliary"), access="everyone", enabled=True):
    return {
        "id": f"row-{model_id}",
        "provider_kind": "system",
        "provider_ref": "openai",
        "model_id": model_id,
        "served_model_id": None,
        "display_label": model_id,
        "capabilities": list(caps),
        "family": "default",
        "context_window": None,
        "reasoning_level": None,
        "params_json": None,
        "enabled": enabled,
        "access": access,
        "created_at": None,
        "updated_at": None,
    }


def _catalog_service(store):
    return ModelCatalogService(
        store=store,
        probe=AsyncMock(),
        get_config_dir=MagicMock(),
        load_settings_matrix=MagicMock(return_value={}),
        settings_for_family=MagicMock(return_value=128000),
        family_detector=MagicMock(),
        reasoning_capability=MagicMock(return_value={"method": "none"}),
    )


# ---------------------------------------------------------------------------
# WP3: a restricted model is never a system default
# ---------------------------------------------------------------------------


class TestSetProviderDefault:
    def _service(self, row):
        store = MagicMock()
        store.find_model_by_model_id = AsyncMock(return_value=row)
        store.set_default_llm_model = AsyncMock()
        store.get_default_llm_model = AsyncMock(return_value=None)
        return ProviderCatalogService(
            store, MagicMock(), AsyncMock(), MagicMock()
        ), store

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "row,needle",
        [
            (None, "not in the catalog"),
            (_row("m", enabled=False), "disabled"),
            (_row("m", caps=("tts",)), "no 'chat' capability"),
            (_row("m", access="restricted"), "restricted"),
        ],
    )
    async def test_refused_with_400_naming_the_model(self, row, needle):
        service, store = self._service(row)
        with pytest.raises(HTTPException) as raised:
            await service.set_provider_default(
                "chat", AdminDefaultModelSet(model="m"), admin={"id": "a"}
            )
        assert raised.value.status_code == 400
        assert needle in str(raised.value.detail)
        store.set_default_llm_model.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_citation_needs_a_chat_row_and_clearing_is_always_allowed(self):
        service, store = self._service(_row("m"))
        await service.set_provider_default(
            "citation", AdminDefaultModelSet(model="m"), admin={"id": "a"}
        )
        service, store = self._service(None)
        await service.set_provider_default(
            "chat", AdminDefaultModelSet(model=""), admin={"id": "a"}
        )
        store.find_model_by_model_id.assert_not_awaited()
        store.set_default_llm_model.assert_awaited_once()


class TestRestrictingIsGuarded:
    def _store(self, row, pins=()):
        store = MagicMock()
        store.get_model = AsyncMock(return_value=row)
        store.list_default_pin_kinds_for_model = AsyncMock(return_value=list(pins))
        store.update_model = AsyncMock(return_value={**row, "access": "restricted"})
        store.set_model_access = AsyncMock(
            return_value={"access": "restricted", "users": [], "projects": []}
        )
        store.get_system_setting = AsyncMock(return_value=None)
        store.list_system_llm_endpoints = AsyncMock(return_value=[])
        return store

    @pytest.mark.asyncio
    async def test_a_pinned_model_cant_be_restricted_409_names_every_kind(self):
        store = self._store(_row("m"), pins=["builder", "chat"])
        with pytest.raises(HTTPException) as raised:
            await _catalog_service(store).update_catalog_model(
                "row-m", CatalogModelUpdate(access="restricted")
            )
        assert raised.value.status_code == 409
        assert raised.value.detail["kinds"] == ["builder", "chat"]
        assert "builder" in raised.value.detail["message"]
        store.update_model.assert_not_awaited()
        with pytest.raises(HTTPException) as raised:
            await _catalog_service(store).set_model_access(
                "row-m",
                ModelAccessSet(access="restricted", user_ids=[]),
                admin={"id": "a"},
            )
        assert raised.value.status_code == 409
        store.set_model_access.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_embedding_or_rerank_rows_cant_be_restricted(self):
        store = self._store(_row("e", caps=("embedding",)))
        with pytest.raises(HTTPException) as raised:
            await _catalog_service(store).set_model_access(
                "row-e", ModelAccessSet(access="restricted"), admin={"id": "a"}
            )
        assert raised.value.status_code == 400

    @pytest.mark.asyncio
    async def test_the_access_write_passes_the_granting_admin(self):
        store = self._store(_row("m"))
        out = await _catalog_service(store).set_model_access(
            "row-m",
            ModelAccessSet(access="restricted", user_ids=["u1"], project_ids=["p1"]),
            admin={"id": "admin-1"},
        )
        assert out["access"] == "restricted"
        assert store.set_model_access.await_args.kwargs == {
            "access": "restricted",
            "user_ids": ["u1"],
            "project_ids": ["p1"],
            "granted_by": "admin-1",
        }

    @pytest.mark.asyncio
    async def test_unknown_people_are_a_400(self):
        store = self._store(_row("m"))
        store.set_model_access = AsyncMock(side_effect=ValueError("unknown user u9"))
        with pytest.raises(HTTPException) as raised:
            await _catalog_service(store).set_model_access(
                "row-m",
                ModelAccessSet(access="restricted", user_ids=["u9"]),
                admin={"id": "a"},
            )
        assert raised.value.status_code == 400
        assert "u9" in raised.value.detail


# ---------------------------------------------------------------------------
# WP4 (server): GET /api/models lists only what the caller may use
# ---------------------------------------------------------------------------


class TestFilteredModelList:
    def _store(self):
        store = MagicMock()
        store.list_models = AsyncMock(
            return_value=[
                _row("open-chat", caps=("chat", "auxiliary", "vision")),
                _row("x", caps=("chat", "auxiliary", "embedding"), access="restricted"),
                _row("tts-1", caps=("tts",)),
                _row("embed-1", caps=("embedding",)),
                _row("rerank-1", caps=("rerank",)),
            ]
        )
        store.list_system_llm_endpoints = AsyncMock(return_value=[])
        return store

    @pytest.mark.asyncio
    async def test_hidden_not_greyed_and_embedding_always_listed(self):
        grants = {MODEL_DENIED_KEY: ["x"], "model_selection": None}
        data = await _catalog_service(self._store()).list_available_models(
            grants=grants
        )
        chat = [m for g in data["groups"] for m in g["models"]]
        assert chat == ["open-chat"]
        assert [m["id"] for m in data["auxiliary_models"]] == ["open-chat"]
        # A restricted chat+embedding row still serves embedding (decision 4).
        assert [m["id"] for m in data["embedding_models"]] == ["x", "embed-1"]
        assert [m["id"] for m in data["rerank_models"]] == ["rerank-1"]
        assert data["filtered"] is True
        assert "x" not in data["reasoning_by_model"]

    @pytest.mark.asyncio
    async def test_a_list_hides_helpers_off_it(self):
        grants = {MODEL_DENIED_KEY: [], "model_selection": ["open-chat"]}
        data = await _catalog_service(self._store()).list_available_models(
            grants=grants
        )
        assert data["tts_models"] == []
        assert [m["id"] for m in data["embedding_models"]] == ["x", "embed-1"]

    @pytest.mark.asyncio
    async def test_admins_and_unfiltered_callers_see_everything(self):
        for kwargs in ({"grants": None}, {}):
            data = await _catalog_service(self._store()).list_available_models(**kwargs)
            chat = [m for g in data["groups"] for m in g["models"]]
            assert chat == ["open-chat", "x"]
            assert data["filtered"] is False


class TestPickerScope:
    @pytest.mark.asyncio
    async def test_admin_and_view_as(self):
        store = MagicMock()
        assert (
            await picker_model_grants(
                store, {"id": "a", "is_admin": True}, [], role_in_project=AsyncMock()
            )
            is None
        )

    @pytest.mark.asyncio
    async def test_a_viewer_project_does_not_count(self):
        store = SimpleNamespace(
            list_grants_for_scopes=AsyncMock(
                return_value={"user": [], "project": [], "global": []}
            ),
            list_denied_model_ids=AsyncMock(return_value=["x"]),
        )
        roles = {"p-edit": "editor", "p-view": "viewer"}
        await picker_model_grants(
            store,
            {"id": "u"},
            ["p-edit", "p-view"],
            role_in_project=AsyncMock(side_effect=roles.get),
        )
        kwargs = store.list_denied_model_ids.await_args.kwargs
        assert kwargs == {"user_id": "u", "project_ids": ["p-edit"]}
