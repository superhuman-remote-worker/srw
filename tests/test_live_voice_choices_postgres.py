"""``GET /api/live/voice-models``: what a voice can be made of
(services/live/voice_choices.py; browser_live_talk.md §4.11).

The catalog, the application and SRW's own gateway are real; the servers of the
models are never asked."""

from __future__ import annotations

import pytest
import pytest_asyncio

from orchestrator.services.live import voice_choices
from shared.live_voice import check_engine, engine_schema
from tests.test_live_own_voices_postgres import (  # noqa: F401 (fixtures)
    KEYS,
    engine,
    gateway,
    house,
    models,
)
from tests.test_live_start_postgres import (  # noqa: F401 (fixtures)
    KEY,
    VOICE,
    db,
    desk,
    pg,
)


@pytest_asyncio.fixture
async def ask(house):  # noqa: F811
    # Only this test's models: the catalog is shared by the file.
    await house.db.execute(
        "UPDATE models SET enabled = false WHERE model_id <> ALL($1::text[])",
        ["hears", "gemma-4-12b-it", "eleven_v4_turbo", VOICE],
    )

    async def read(who=None, **params):
        response = await house.desk.client.get(
            "/api/live/voice-models", params=params, headers=who or house.owner
        )
        assert response.status_code == 200, response.text
        return response.json()

    read.house = house
    return read


def _models(answer: dict, stage: str) -> dict[str, dict]:
    return {each["model"]: each for each in answer["stages"][stage]["models"]}


class TestTheModels:
    @pytest.mark.asyncio
    async def test_each_says_its_format_what_counts_and_what_it_does_not_take(
        self, ask
    ):
        await ask.house.rows(
            tts={"params_json": {"provider": "elevenlabs", "voice": "alma-7"}},
            llm={"context_window": 12288, "display_label": "Gemma, small"},
        )
        answer = await ask()
        assert answer["stages"]["llm"]["models"] == [
            {
                "model": "gemma-4-12b-it",
                "label": "Gemma, small",
                "format": "openai-chat",
                "context_window": 12288,
                "defaults": {
                    "thinking": "off",
                    "temperature": 0.3,
                    "top_p": 0.95,
                    "top_k": 64,
                    "max_output_tokens": 300,
                },
                "not_taken": [],
                "outside": False,
                "problem": None,
            }
        ]
        assert _models(answer, "tts")["eleven_v4_turbo"] == {
            "model": "eleven_v4_turbo",
            "label": "eleven_v4_turbo",
            "format": "elevenlabs",
            "defaults": {"voice": "alma-7"},
            "not_taken": ["speed", "style", "use_speaker_boost"],
            "outside": False,
            "problem": None,
        }
        heard = _models(answer, "stt")["hears"]
        assert (heard["format"], heard["not_taken"]) == (
            "openai-transcriptions",
            ["keywords"],
        )

    @pytest.mark.asyncio
    async def test_what_the_row_says_counts(self, ask):
        """A model for voices only stands here and nowhere else, and a field that
        its row decides is not the voice's."""
        await ask.house.rows(
            llm={
                "params_json": {
                    "live_voice": {"only": True},
                    "request_fields": {"temperature": 0.2},
                }
            },
            tts={
                "params_json": {
                    "provider": "openai",
                    "live_voice": {"not_taken": ["instructions"]},
                }
            },
        )
        # Its address is ElevenLabs' in the other tests; the format is the row's.
        answer = await ask()
        assert _models(answer, "llm")["gemma-4-12b-it"]["not_taken"] == ["temperature"]
        said = _models(answer, "tts")["eleven_v4_turbo"]
        assert (said["format"], said["not_taken"]) == (
            "openai-speech",
            ["instructions"],
        )
        listed = await ask.house.desk.client.get("/api/models", headers=ask.house.owner)
        assert "gemma-4-12b-it" not in listed.text

    @pytest.mark.asyncio
    async def test_one_that_cannot_be_chosen_says_why(self, ask, monkeypatch):
        monkeypatch.delenv("ELEVENLABS_API_KEY")
        await ask.house.db.execute(
            "UPDATE models SET model_id = 'gpt-6.2-sol', provider_kind = 'system', "
            "provider_ref = 'openai' WHERE model_id = 'gemma-4-12b-it'"
        )
        await ask.house.db.upsert_system_api_key("openai", "openai-mark-31", "mark")
        try:
            answer = await ask()
        finally:
            await ask.house.db.delete_system_api_key("openai")
            await ask.house.db.execute(
                "DELETE FROM models WHERE model_id = 'gpt-6.2-sol'"
            )
        talks = _models(answer, "llm")["gpt-6.2-sol"]
        assert "takes tools only in OpenAI's Responses format" in talks["problem"]
        assert talks["outside"] is None
        said = _models(answer, "tts")["eleven_v4_turbo"]
        assert "has no key" in said["problem"] and said["format"] is None

    @pytest.mark.asyncio
    async def test_a_restricted_one_is_not_told(self, ask):
        row = await ask.house.db.find_model_by_model_id("hears")
        await ask.house.db.update_model(str(row["id"]), access="restricted")
        room = ask.house.desk
        person = await room.token(await room.person(), "jobs:read")
        assert _models(await ask(person), "stt") == {}
        admin = await room.token(await room.person(admin=True), "admin")
        assert set(_models(await ask(admin), "stt")) == {"hears"}

    @pytest.mark.asyncio
    async def test_neither_an_address_nor_a_key_is_told(self, ask):
        text = str(await ask())
        for secret in (*KEYS.values(), KEY, ask.house.models.address, "http"):
            assert secret not in text


class TestTheSchemas:
    @pytest.mark.asyncio
    async def test_a_form_made_of_them_is_what_a_save_takes(self, ask):
        """The parts together are the schema a save checks with, for the formats
        of the chosen models."""
        answer = await ask()
        chosen = {
            "stt": _models(answer, "stt")["hears"],
            "llm": _models(answer, "llm")["gemma-4-12b-it"],
            "tts": _models(answer, "tts")["eleven_v4_turbo"],
        }
        whole = dict(answer["engine"])
        whole["properties"] = whole["properties"] | {
            stage: answer["stages"][stage]["formats"][model["format"]]
            for stage, model in chosen.items()
        }
        servers = {stage: {"api": each["format"]} for stage, each in chosen.items()}
        assert whole == engine_schema(servers)
        assert (
            "stability"
            in whole["properties"]["tts"]["properties"]["settings"]["properties"]
        )
        assert set(answer["stages"]["stt"]["formats"]) == {
            "openai-transcriptions",
            "elevenlabs",
        }
        assert check_engine(engine(), servers)


class TestTheGateways:
    @pytest.mark.asyncio
    async def test_whether_one_can_speak_with_it(self, ask):
        async def told() -> list:
            [one] = (await ask())["gateways"]
            assert one["models"] == [VOICE] and one["label"]
            return one["own_voices"]

        assert await told() is True
        ask.house.gateway.real.own_voices = False
        assert await told() is False
        row = await ask.house.db.find_model_by_model_id(VOICE)
        await ask.house.db.execute(
            "UPDATE llm_endpoints SET base_url = 'http://127.0.0.1:9/v1' "
            "WHERE id = $1::uuid",
            str(row["provider_ref"]),
        )
        assert await told() is None


class TestOutside:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("address", "outside"),
        [
            ("http://127.0.0.1:8000/v1", False),
            ("http://10.42.0.7/v1", False),
            ("http://[fd00::7]:80/v1", False),
            ("https://8.8.8.8/v1", True),
            ("http://nowhere.invalid/v1", None),
        ],
    )
    async def test_it_follows_from_the_address(self, address, outside):
        assert await voice_choices._is_outside(address) is outside


@pytest.mark.asyncio
async def test_a_token_that_only_starts_talks_cannot_read_it(ask):
    page = await ask.house.desk.token(ask.house.desk.owner, "live:start")
    for headers, status in ((page, 403), ({}, 401)):
        refused = await ask.house.desk.client.get(
            "/api/live/voice-models", headers=headers
        )
        assert refused.status_code == status, refused.text
