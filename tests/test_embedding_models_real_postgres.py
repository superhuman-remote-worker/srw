# ruff: noqa: F811
"""Measure the model selected by each catalog entry point against real rows."""

from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from orchestrator.schemas.model_catalog import CatalogModelUpdate
from orchestrator.schemas.provider_catalog import AdminDefaultModelSet
from orchestrator.seed.llm_config import seed
from orchestrator.services import llm_endpoint_probe, readiness
from orchestrator.services.provider_catalog import ProviderCatalogService
from tests import test_readiness_auto_pin_real_postgres as models_db
from tests.test_admin_models_api import model_catalog_service  # noqa: F401

pg_dsn = models_db.pg_dsn
schema_applied = models_db.schema_applied
db = models_db.db


def payload(*, dimensions=None, recipe="gemma", default=False):
    facts = {"recipe": recipe}
    if dimensions is not None:
        facts["dimensions"] = dimensions
    return {
        "systemEndpoints": [
            {
                "label": "Local",
                "baseUrl": "http://local.invalid/v1",
                "models": [
                    {
                        "id": "tiny",
                        "capability": "embedding",
                        "params": {"embedding": facts, "temperature": 0.3},
                    }
                ],
            }
        ],
        "defaults": {"embedding": "tiny"} if default else {},
    }


@pytest.fixture
def measure(monkeypatch):
    probe = AsyncMock(
        return_value=llm_endpoint_probe.ProbeResult(
            True,
            200,
            None,
            "http://local.invalid/v1/embeddings",
            dimensions=768,
        )
    )
    monkeypatch.setattr(llm_endpoint_probe, "probe_endpoint_capability", probe)
    return probe


@pytest.mark.asyncio
@pytest.mark.parametrize("declared", [True, False])
async def test_seed_and_auto_pins_measure_one_vector(db, measure, declared):
    await seed(db, payload(default=declared), auto_pin=True)
    assert await db.get_default_llm_model("embedding") == "tiny"
    row = await db.find_model_by_model_id("tiny")
    assert row["params_json"] == {
        "temperature": 0.3,
        "embedding": {"dimensions": 768, "recipe": "gemma"},
    }
    assert row["source"] == "helm"
    assert measure.await_count == 1
    assert measure.await_args.kwargs["model"] == "tiny"
    await readiness.auto_pin_required_defaults(db)
    assert measure.await_count == 1


@pytest.mark.asyncio
async def test_seed_offline_then_test_and_pin(db, measure, model_catalog_service):
    from dataclasses import replace

    admin = replace(model_catalog_service, store=db)
    service = ProviderCatalogService(db, None, None, None)
    measure.return_value = llm_endpoint_probe.ProbeResult(False, None, "offline", "")
    await seed(db, payload(dimensions=512, default=True))
    row = await db.find_model_by_model_id("tiny")
    assert row["params_json"]["embedding"]["dimensions"] == 512
    assert await db.get_default_llm_model("embedding") == "tiny"
    await db.set_default_llm_model("embedding", None)

    async def pin():
        return await service.set_provider_default(
            "embedding", AdminDefaultModelSet(model="tiny"), admin={"id": "admin"}
        )

    measure.return_value = llm_endpoint_probe.ProbeResult(
        False, 200, "Too many numbers", "", dimensions=4097
    )
    with pytest.raises(HTTPException, match="Too many"):
        await pin()
    assert await db.get_default_llm_model("embedding") is None
    assert not (await admin.test_catalog_model(str(row["id"])))["ok"]
    assert await readiness.auto_pin_required_defaults(db) == []
    assert await db.get_default_llm_model("embedding") is None

    measure.return_value = llm_endpoint_probe.ProbeResult(False, 503, "offline", "")
    assert (await pin())["model"] == "tiny"
    assert (await db.get_model(str(row["id"])))["params_json"] == row["params_json"]
    measure.return_value = llm_endpoint_probe.ProbeResult(
        True, 200, None, "", dimensions=768
    )
    assert (await admin.test_catalog_model(str(row["id"])))["ok"]
    assert (await db.get_model(str(row["id"])))["params_json"]["embedding"][
        "dimensions"
    ] == 768
    measure.reset_mock()
    measure.return_value = llm_endpoint_probe.ProbeResult(
        True, 200, None, "", dimensions=1024
    )
    await pin()
    assert measure.await_count == 1
    assert (await db.get_model(str(row["id"])))["params_json"]["embedding"][
        "dimensions"
    ] == 1024


@pytest.mark.asyncio
async def test_a_measurement_keeps_edits_and_cannot_follow_a_replaced_model(db):
    await seed(db, payload())
    row = await db.find_model_by_model_id("tiny")
    catalog_id = str(row["id"])
    await db.update_model(catalog_id, params_json={"embedding": {"recipe": "none"}})
    await db.set_embedding_dimensions(row, 768)
    assert (await db.get_model(catalog_id))["params_json"] == {
        "embedding": {"recipe": "none", "dimensions": 768}
    }
    await db.update_model(catalog_id, served_model_id="replacement", params_json=None)
    await db.set_embedding_dimensions(row, 768)
    assert (await db.get_model(catalog_id))["params_json"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad",
    [
        {"api": "x"},
        {"dimensions": 0},
        {"dimensions": 4097},
        {"dimensions": True},
        {"dimensions": "768"},
        {"recipe": "unknown"},
        [],
        None,
    ],
)
async def test_admin_and_seed_reject_the_same_settings(db, model_catalog_service, bad):
    from dataclasses import replace

    admin = replace(model_catalog_service, store=db)
    config = payload()
    config["systemEndpoints"][0]["models"][0]["params"]["embedding"] = bad
    report = await seed(db, config)
    assert len(report.models_refused) == 1
    assert await db.find_model_by_model_id("tiny") is None
    await seed(db, payload())
    row = await db.find_model_by_model_id("tiny")
    with pytest.raises(HTTPException) as error:
        await admin.update_catalog_model(
            str(row["id"]), CatalogModelUpdate(params_json={"embedding": bad})
        )
    assert error.value.status_code == 422
    assert error.value.detail == report.models_refused[0][2]
    with pytest.raises(HTTPException, match="embedding capability"):
        await admin.update_catalog_model(
            str(row["id"]), CatalogModelUpdate(capabilities=["chat"])
        )


@pytest.mark.asyncio
async def test_auto_pin_does_not_retry_a_refused_seed_default(db, measure):
    measure.return_value = llm_endpoint_probe.ProbeResult(
        False, 200, "Too many numbers", "", dimensions=4097
    )
    report = await seed(db, payload(default=True), auto_pin=True)
    assert report.defaults_refused == [("embedding", "tiny", "Too many numbers")]
    assert measure.await_count == 1
    assert await db.get_default_llm_model("embedding") is None


@pytest.mark.asyncio
async def test_admin_save_returns_the_length_measured_by_auto_pin(
    db, measure, model_catalog_service
):
    from dataclasses import replace

    admin = replace(model_catalog_service, store=db)
    await seed(db, payload())
    row = await db.find_model_by_model_id("tiny")
    result = await admin.update_catalog_model(
        str(row["id"]), CatalogModelUpdate(enabled=True)
    )
    assert measure.await_count == 1
    assert result["params_json"]["embedding"]["dimensions"] == 768
