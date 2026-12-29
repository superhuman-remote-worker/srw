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
    measure.assert_not_awaited()
    await db.set_default_llm_model("embedding", None)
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
    endpoint = await db.get_system_llm_endpoint(row["provider_ref"])
    await db.set_embedding_dimensions(row, 768, endpoint=endpoint)
    current = await db.get_model(catalog_id)
    assert current["params_json"] == {"embedding": {"recipe": "none"}}
    await db.update_model(catalog_id, served_model_id="replacement", params_json=None)
    await db.set_embedding_dimensions(current, 768, endpoint=endpoint)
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


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["display", "declared", "served", "address"])
async def test_reconcile_measured_embedding(db, measure, change):
    config = payload(default=True, dimensions=512 if change == "declared" else None)
    endpoint = config["systemEndpoints"][0]
    model = endpoint["models"][0]
    endpoint["reconcile"] = model["reconcile"] = True
    model["id"] = config["defaults"]["embedding"] = "tiny-local"
    await seed(db, config, auto_pin=True)
    measure.return_value = llm_endpoint_probe.ProbeResult(
        True, 200, None, "", dimensions=1024
    )
    if change in ("display", "declared"):
        model["displayName"] = "Local model"
    elif change == "served":
        model["servedModelId"] = "tiny"
    else:
        endpoint["baseUrl"] = "http://new.invalid/v1"
    await seed(db, config, auto_pin=True)
    await seed(db, config, auto_pin=True)
    row = await db.find_model_by_model_id("tiny-local")
    expected = 768 if change in ("display", "declared") else 1024
    assert row["params_json"]["embedding"] == {
        "recipe": "gemma",
        "dimensions": expected,
    }
    assert measure.await_count == (1 if expected == 768 else 2)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["address", "address_without_retest", "row"])
async def test_delayed_probe_cannot_replace_a_new_measurement(db, measure, change):
    import asyncio

    await seed(db, payload())
    old = await db.find_model_by_model_id("tiny")
    started, resume = asyncio.Event(), asyncio.Event()

    async def delayed(**kwargs):
        if not started.is_set():
            started.set()
            await resume.wait()
            return llm_endpoint_probe.ProbeResult(True, 200, None, "", dimensions=768)
        return llm_endpoint_probe.ProbeResult(True, 200, None, "", dimensions=1024)

    measure.side_effect = delayed
    slow = asyncio.create_task(llm_endpoint_probe.measure_embedding_row(db, old))
    await asyncio.wait_for(started.wait(), 5)
    try:
        if change.startswith("address"):
            await db.update_system_llm_endpoint(
                old["provider_ref"], base_url="http://new.invalid/v1"
            )
        else:
            await db.update_model(
                str(old["id"]), params_json={"embedding": {"recipe": "none"}}
            )
        if change != "address_without_retest":
            current = await db.find_model_by_model_id("tiny")
            await llm_endpoint_probe.measure_embedding_row(db, current)
    finally:
        resume.set()
        await slow
    row = await db.find_model_by_model_id("tiny")
    expected = None if change == "address_without_retest" else 1024
    assert row["params_json"]["embedding"].get("dimensions") == expected


@pytest.mark.asyncio
async def test_oversize_model_stays_out_of_fallback_until_retested(db, measure):
    measure.return_value = llm_endpoint_probe.ProbeResult(
        False, 200, "Too many numbers", "", dimensions=4097
    )
    config = payload()
    config["systemEndpoints"][0]["models"][0]["capabilities"] = ["chat", "embedding"]
    await seed(db, config, auto_pin=True)
    assert await db.get_default_llm_model("embedding") is None
    assert await db.resolve_default_for_capability("embedding") is None
    assert await db.resolve_default_for_capability("chat") == "tiny"
    measure.return_value = llm_endpoint_probe.ProbeResult(
        True, 200, None, "", dimensions=768
    )
    await llm_endpoint_probe.measure_embedding_row(
        db, await db.find_model_by_model_id("tiny")
    )
    assert await db.resolve_default_for_capability("embedding") == "tiny"


@pytest.mark.asyncio
async def test_auto_pin_tries_the_next_model_after_a_refusal(db, measure):
    config = payload()
    models = config["systemEndpoints"][0]["models"]
    models.append({**models[0], "id": "zebra"})
    measure.side_effect = [
        llm_endpoint_probe.ProbeResult(
            False, 200, "Too many numbers", "", dimensions=4097
        ),
        llm_endpoint_probe.ProbeResult(True, 200, None, "", dimensions=768),
    ]
    await seed(db, config, auto_pin=True)
    assert await db.get_default_llm_model("embedding") == "zebra"
    await db.set_default_llm_model("embedding", "tiny")
    assert await db.resolve_default_for_capability("embedding") == "zebra"


@pytest.mark.asyncio
async def test_reconciled_route_revalidates_a_refused_candidate_once(db, measure):
    config = payload()
    endpoint = config["systemEndpoints"][0]
    endpoint["reconcile"] = True
    measure.side_effect = [
        llm_endpoint_probe.ProbeResult(
            False, 200, "Too many numbers", "", dimensions=4097
        ),
        llm_endpoint_probe.ProbeResult(True, 200, None, "", dimensions=768),
    ]
    await seed(db, config, auto_pin=True)
    endpoint["baseUrl"] = "http://replacement.invalid/v1"
    await seed(db, config, auto_pin=True)
    assert await db.get_default_llm_model("embedding") == "tiny"
    assert measure.await_count == 2
