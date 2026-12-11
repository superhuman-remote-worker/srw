"""A catalog model's colour (``models.color``, 0596) on a real PostgreSQL.

The column is optional with no CHECK (the admin API validates it). The store
writes it on create and update (left out = unchanged, ``None`` = cleared),
and the admin service stores a hex lower-case and leaves ``source`` alone
when the colour is all a PATCH changes, so a Helm-managed row shows no drift
(knowledge-base/knowledge/features/legion_view_on_the_new_chat_landing.md
§ Model colour).
"""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from orchestrator.schemas.model_catalog import CatalogModelUpdate
from orchestrator.services.model_catalog import ModelCatalogService
from shared.helm_provenance import SOURCE_HELM
from tests import test_readiness_auto_pin_real_postgres as models_db

pg_dsn = models_db.pg_dsn
schema_applied = models_db.schema_applied
db = models_db.db


async def _model(db, **extra) -> str:
    endpoint = await db.create_system_llm_endpoint(
        label="Gateway",
        base_url="https://gateway.invalid/v1",
        api_key=None,
        key_prefix=None,
    )
    row = await db.create_model(
        provider_kind="endpoint",
        provider_ref=str(endpoint["id"]),
        model_id="claude-opus-5-5",
        display_label="Claude Opus 5.5",
        capabilities=["chat", "auxiliary"],
        family="claude-opus-5-5",
        **extra,
    )
    return str(row["id"])


def _service(db) -> ModelCatalogService:
    from orchestrator.services.family_matcher import detect_family
    from shared.runtime.core import loader

    return ModelCatalogService(
        store=db,
        probe=AsyncMock(),
        get_config_dir=lambda: loader.get_project_root() / "config",
        load_settings_matrix=lambda path: {},
        settings_for_family=loader.bundled_settings_for_family,
        family_detector=detect_family,
        reasoning_capability=loader.reasoning_capability,
    )


@pytest.mark.asyncio
async def test_the_column_is_optional_and_unchecked(db):
    column = await db.fetchrow(
        "SELECT data_type, is_nullable, column_default "
        "FROM information_schema.columns "
        "WHERE table_name = 'models' AND column_name = 'color'"
    )
    assert dict(column) == {
        "data_type": "text",
        "is_nullable": "YES",
        "column_default": None,
    }
    checks = await db.fetchval(
        "SELECT count(*) FROM pg_constraint "
        "WHERE conrelid = 'public.models'::regclass AND contype = 'c' "
        "AND pg_get_constraintdef(oid) LIKE '%color%'"
    )
    assert checks == 0
    row_id = await _model(db)
    assert (await db.get_model(row_id))["color"] is None


@pytest.mark.asyncio
async def test_create_writes_it(db):
    row_id = await _model(db, color="#3b82f6")
    assert (await db.get_model(row_id))["color"] == "#3b82f6"
    listed = await db.list_models()
    assert [r["color"] for r in listed] == ["#3b82f6"]


@pytest.mark.asyncio
async def test_update_leaves_it_out_changes_it_or_clears_it(db):
    row_id = await _model(db, color="copper")

    async def color() -> str | None:
        return (await db.get_model(row_id))["color"]

    assert await db.update_model(row_id, display_label="Opus")
    assert await color() == "copper"
    assert await db.update_model(row_id, color="#3b82f6")
    assert await color() == "#3b82f6"
    assert await db.update_model(row_id, color=None)
    assert await color() is None


@pytest.mark.asyncio
async def test_a_colour_patch_leaves_the_helm_provenance_alone(db):
    row_id = await _model(db, source=SOURCE_HELM, helm_value_hash="h1")
    before = await db.get_model(row_id)
    service = _service(db)

    shaped = await service.update_catalog_model(
        row_id, CatalogModelUpdate(color="#3B82F6")
    )
    after = await db.get_model(row_id)
    assert after["color"] == "#3b82f6"
    assert (after["source"], after["helm_value_hash"]) == (SOURCE_HELM, "h1")
    assert after["source_updated_at"] == before["source_updated_at"]
    assert (shaped["color"], shaped["default_color"]) == ("#3b82f6", "copper")
    assert shaped["maker"] == "anthropic"

    await service.update_catalog_model(row_id, CatalogModelUpdate(color=None))
    after = await db.get_model(row_id)
    assert (after["color"], after["source"]) == (None, SOURCE_HELM)

    # Any other field is an admin edit, as before.
    await service.update_catalog_model(
        row_id, CatalogModelUpdate(color="teal", display_label="Opus")
    )
    after = await db.get_model(row_id)
    assert (after["color"], after["source"]) == ("teal", "ui")
    assert after["source_updated_at"] > before["source_updated_at"]
