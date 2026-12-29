"""What a catalog row says about a model as a part of a voice
(``params_json.live_voice``; shared.live_voice.row, browser_live_talk.md §4.12)."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

from orchestrator.schemas.model_catalog import CatalogModelUpdate
from shared.live_voice import PUSH_SCHEMA, Refused
from shared.live_voice.row import row_problem, row_schema, stage_facts
from tests.test_model_catalog_one_row_per_id_postgres import (  # noqa: F401 (fixtures)
    db,
    pg_dsn,
    schema_applied,
)
from tests.test_request_fields_catalog import (  # noqa: F401 (fixtures)
    _create,
    _refusal,
    catalog,
    model_catalog_service,
)
from tests.test_seed_llm_config import _fake_db, seed

FACTS = {"response_format": "wav", "sample_rate": 22050, "max_talks": 3, "only": True}


class TestARow:
    @pytest.mark.asyncio
    async def test_it_is_stored_and_checked_like_the_gateways_message(self, catalog):  # noqa: F811
        await catalog.create_catalog_model(
            _create({"live_voice": FACTS}, capabilities=["tts"])
        )
        stored = catalog.store.create_model.await_args.kwargs["params_json"]
        assert stored == {"live_voice": FACTS}

    @pytest.mark.parametrize(
        ("capabilities", "facts", "says"),
        [
            (["tts"], {"note_role": "user"}, "live_voice.note_role: is not a field"),
            (["chat"], {"response_format": "wav"}, "live_voice.response_format: is"),
            (["chat"], {"max_talks": 0}, "live_voice.max_talks: must be an integer"),
            (["chat"], {"api_key": "sk-hidden-1"}, "live_voice.api_key: is not a"),
            (["chat"], {"context_window": 4096}, "live_voice.context_window: is"),
            (["whisper"], "local", "live_voice: must be a mapping"),
            (["embedding"], {"max_talks": 1}, "one of the capabilities whisper, chat"),
        ],
    )
    @pytest.mark.asyncio
    async def test_what_it_cannot_say_is_refused(
        self,
        catalog,  # noqa: F811
        capabilities,
        facts,
        says,
    ):
        refusal = await _refusal(
            catalog.create_catalog_model(
                _create({"live_voice": facts}, capabilities=capabilities)
            )
        )
        assert says in refusal and "sk-hidden-1" not in refusal

    @pytest.mark.asyncio
    async def test_a_change_is_checked_with_the_rows_capabilities(self, catalog):  # noqa: F811
        catalog.store.get_model.return_value = {
            "id": "row-1",
            "provider_kind": "system",
            "provider_ref": "openai",
            "model_id": "gpt-transcribe",
            "capabilities": ["whisper"],
            "params_json": {},
        }
        body = CatalogModelUpdate(params_json={"live_voice": {"note_role": "user"}})
        assert "live_voice.note_role" in await _refusal(
            catalog.update_catalog_model("row-1", body)
        )

    @pytest.mark.asyncio
    async def test_the_values_file_cannot_bring_in_a_wrong_one(self):
        entry = {"id": "m", "provider": "openai", "capabilities": ["tts"]}
        store = _fake_db(existing_api_keys=[{"provider": "openai"}])
        params = {"live_voice": {"sample_rate": 1}}
        report = await seed(store, {"systemModels": [{**entry, "params": params}]})
        store.create_model.assert_not_awaited()
        [(_anchor, _model, reason)] = report.models_refused
        assert "live_voice.sample_rate" in reason


def test_every_fact_is_a_field_of_the_message():
    """A fact with another name would be saved and then refused in every talk."""
    for stage, capability in (("stt", "whisper"), ("llm", "chat"), ("tts", "tts")):
        for message in PUSH_SCHEMA["oneOf"][0]["properties"][stage]["oneOf"]:
            facts = set(row_schema([capability])["properties"]) - {"only"}
            assert facts <= set(message["properties"])


def test_a_model_that_is_two_stages_gives_each_its_own():
    params = {
        "live_voice": {"note_role": "user", "sample_rate": 8000, "timeout_secs": 4}
    }
    assert row_problem(params["live_voice"], ["chat", "tts"]) is None
    assert stage_facts(params, "llm") == {"note_role": "user", "timeout_secs": 4}
    assert stage_facts(params, "tts") == {"sample_rate": 8000, "timeout_secs": 4}
    assert stage_facts({}, "stt") == {}
    with pytest.raises(Refused):
        stage_facts({"live_voice": {"unknown": 1}}, "stt")


class TestOnlyForVoices:
    @pytest_asyncio.fixture
    async def rows(self, db):  # noqa: F811
        for name, params in (
            ("a-small-one", {"live_voice": {"only": True}}),
            ("b-ordinary", {"live_voice": {"only": False, "max_talks": 1}}),
            ("c-plain", None),
        ):
            await db.create_model(
                provider_kind="system",
                provider_ref="openai",
                model_id=name,
                display_label=name,
                capabilities=["chat"],
                family="default",
                params_json=params,
                enabled=True,
            )
        return db

    @pytest.mark.asyncio
    async def test_it_is_no_model_for_anything_else(self, rows):
        found = await rows.list_models_by_capability_alphabetical("chat")
        assert [row["model_id"] for row in found] == ["b-ordinary", "c-plain"]
        counts = await rows.count_enabled_models_by_capability()
        assert counts["chat"] == 2
        # A voice finds it, and so does the administrator.
        assert await rows.resolve_catalog_model("a-small-one", capability="chat")
        assert len(await rows.list_models()) == 3

    @pytest.mark.asyncio
    async def test_nobody_is_offered_it(self, rows, model_catalog_service):  # noqa: F811
        enabled = await rows.list_models(enabled_only=True)
        store = model_catalog_service.store
        store.list_models = AsyncMock(return_value=enabled)
        store.list_system_llm_endpoints = AsyncMock(return_value=[])
        listed = await model_catalog_service.list_available_models()
        names = {m for group in listed["groups"] for m in group["models"]}
        assert names == {"b-ordinary", "c-plain"}
