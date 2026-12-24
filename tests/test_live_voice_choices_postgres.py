"""``GET /api/live/voice-models``: what a voice can be made of
(services/live/voice_choices.py; browser_live_talk.md §4.11).

The catalog, the application and SRW's own gateway are real; the servers of the
models are never asked."""

from __future__ import annotations

import httpx
import pytest
import pytest_asyncio

from orchestrator.services.live import voice_choices
from orchestrator.services.live.gateway import VoiceGatewayClient
from shared.live_voice import check_engine, engine_schema, finished_engine
from tests.test_live_own_voices_postgres import (  # noqa: F401 (fixtures)
    KEYS,
    _inline,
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
from voice_gateway.engines import build_engines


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
            [voice] = one["models"]
            assert (voice["id"], voice["engine"]) == (VOICE, None) and one["label"]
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


class TestStartFromAnInstalledVoice:
    """The gateway tells what its voices are made of, with its servers' names
    (docs/voice-gateway.md); the page gets a voice it can save."""

    ENGINE = finished_engine(
        {
            "language": "en",
            "stt": {"model": "hears"},
            "llm": {"model": "served-gemma", "thinking": "server", "temperature": 0.3},
            "tts": {"model": "eleven_v4_turbo", "voice": "alma-7"},
        }
    )
    FORMAT = {"stt": "openai-transcriptions", "llm": "openai-chat", "tts": "elevenlabs"}

    async def _told(self, ask, **said) -> dict:
        """The one installed voice, as the page gets it."""
        entry = {"id": VOICE, "owned_by": "srw-voice-gateway"} | said
        body = {"object": "list", "pipeline": 2, "data": [entry]}
        client = VoiceGatewayClient(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(200, json=body)
            )
        )
        answer = await voice_choices.voice_choices(ask.house.db, client, grants=None)
        [one] = answer["gateways"]
        [voice] = one["models"]
        return voice

    @pytest.mark.asyncio
    async def test_it_is_a_voice_that_can_be_saved(self, ask):
        await ask.house.rows(
            llm={
                "served_model_id": "served-gemma",
                "context_window": 12288,
                "params_json": {
                    "live_voice": {"prewarm": False},
                    "request_fields": {"cache_prompt": True},
                },
            }
        )
        voice = await self._told(
            ask,
            description="Calm, for a hotel",
            engine=self.ENGINE,
            format=self.FORMAT,
            not_copied=[
                "llm.context_window",
                "llm.extra_body.cache_prompt",
                "llm.extra_body.id_slot",
                "llm.prewarm",
                "prompt",
                "tts.sample_rate",
            ],
        )
        copy = voice["engine"]
        assert copy["llm"]["model"] == "gemma-4-12b-it"
        assert copy | {"llm": self.ENGINE["llm"]} == self.ENGINE
        assert voice == {
            "id": VOICE,
            "label": "Front desk voice",
            "description": "Calm, for a hotel",
            "engine": copy,
            "problem": None,
            # The row says the rest itself.
            "not_copied": ["llm.extra_body.id_slot", "prompt", "tts.sample_rate"],
        }
        saved = await ask.house.desk.client.post(
            "/api/experts",
            json={
                "name": "copied",
                "display_name": "Copied",
                "expert_type": "worker",
                "config": {"driver": "live", "live": {"engine": copy}},
            },
            headers=ask.house.owner,
        )
        assert saved.status_code == 200, saved.text

    @pytest.mark.asyncio
    async def test_as_the_real_gateway_tells_it(self, ask, tmp_path):
        """Both halves of the copy: a profile an operator wrote, read by the
        gateway and turned into a voice a job can speak with."""
        (tmp_path / "key").write_text("of-the-operator-5")
        address = {"base_url": "http://models.example:8000/v1"}
        profile = {
            "engine": "cascade",
            "description": "Speaks slowly",
            "language": "en",
            "stt": {**address, "model": "hears"},
            "llm": {**address, "model": "gemma-4-12b-it", "temperature": 0.15},
            "tts": {
                **address,
                "api": "elevenlabs",
                "model": "eleven_v4_turbo",
                "voice": "alma-7",
                "api_key_file": str(tmp_path / "key"),
            },
        }
        real = ask.house.gateway.real
        real.config.profiles[VOICE] = profile
        real.engines = build_engines(real.config.profiles, real.config.base_dir)
        response = await ask()
        [one] = response["gateways"]
        [voice] = one["models"]
        assert (voice["description"], voice["problem"]) == ("Speaks slowly", None)
        copy = voice["engine"]
        assert (copy["llm"]["temperature"], copy["tts"]["voice"]) == (0.15, "alma-7")
        assert "models.example" not in str(response)
        assert "of-the-operator-5" not in str(response)
        made = await ask.house.ask(voice=_inline(copy))
        assert made.status_code == 200, made.text
        frozen = (await ask.house.frozen(made.json()["id"]))["engine"]
        # The job also has the defaults of the talking model's family.
        extra = {k: frozen["llm"].pop(k) for k in set(frozen["llm"]) - set(copy["llm"])}
        assert (frozen, extra) == (copy, {"top_p": 0.95, "top_k": 64})

    @pytest.mark.asyncio
    async def test_the_row_made_for_voices_goes_first(self, ask):
        only = {"live_voice": {"only": True}}
        for name, params in (("aa", None), ("for-voices", only), ("zz", None)):
            await ask.house.row("llm", name, "k", served_model_id="served-gemma")
            row = await ask.house.db.find_model_by_model_id(name)
            await ask.house.db.update_model(str(row["id"]), params_json=params)
        try:
            voice = await self._told(ask, engine=self.ENGINE, format=self.FORMAT)
        finally:
            for name in ("aa", "for-voices", "zz"):
                row = await ask.house.db.find_model_by_model_id(name)
                await ask.house.db.delete_model(str(row["id"]))
        assert voice["engine"]["llm"]["model"] == "for-voices"

    @pytest.mark.asyncio
    async def test_what_a_person_must_still_choose(self, ask):
        """A model without a row, one spoken to in another format, and a voice
        that is a file on the gateway's machine."""
        engine = finished_engine(
            {**self.ENGINE, "tts": {"model": "eleven_v4_turbo", "voice_label": "Alma"}}
        )
        voice = await self._told(
            ask,
            engine=engine,
            format=self.FORMAT | {"tts": "openai-speech"},
            not_copied=["tts.voice"],
        )
        assert voice["engine"] == engine
        assert voice["problem"] == (
            "No model you can choose here is its talking model 'served-gemma' or its "
            "speaking model 'eleven_v4_turbo' (Admin → Models). Choose another. Its "
            "voice is a file of the gateway. Choose a voice."
        )
        assert voice["not_copied"] == []

    @pytest.mark.asyncio
    async def test_what_cannot_be_copied_has_no_engine(self, ask):
        for said in (
            {},
            {"engine": {"stt": {"model": "x"}}, "format": self.FORMAT},
            {"engine": self.ENGINE},
            {"engine": self.ENGINE, "format": {"stt": 7}},
            {"engine": [], "format": self.FORMAT, "description": 7},
        ):
            voice = await self._told(ask, **said)
            assert voice["engine"] is None and voice["description"] is None


class TestWhatAFormMustKnow:
    @pytest.mark.asyncio
    async def test_the_sentences_that_count_when_none_is_set(self, ask):
        said = (await ask())["sentences"]
        for language in ("de", "en"):
            finished = finished_engine({**engine(), "language": language})
            words = finished.pop("barge_in")["backchannels"]
            told = dict(said[language])
            assert told.pop("backchannels") == words
            assert told == {name: finished[name] for name in told} and len(told) == 7

    @pytest.mark.asyncio
    async def test_the_room_a_save_warns_with(self, ask):
        """The numbers of the read and the warning of a save are one: the longest
        text the form allows is saved without a warning, a little more is not."""
        await ask.house.rows(llm={"context_window": 4000})
        room = (await ask())["room"]
        left = 4000 - room["reserved_tokens"] - 300
        fits = int(left * room["chars_per_token"])
        for length, warned in ((fits, False), (fits + 60, True)):
            saved = await ask.house.desk.client.post(
                "/api/experts",
                json={
                    "name": f"room-{length}",
                    "display_name": "Room",
                    "expert_type": "worker",
                    "config": {
                        "driver": "live",
                        "live": {"engine": engine(), "prompt": "w" * length},
                    },
                },
                headers=ask.house.owner,
            )
            assert saved.status_code == 200, saved.text
            assert ("voice_warnings" in saved.json()) is warned

    def test_what_stands_on_top(self):
        def top(stage, api) -> set:
            stage = engine_schema({stage: {"api": api}})["properties"][stage]
            settings = stage["properties"].get("settings", stage)["properties"]
            return {n for n, each in settings.items() if "x-srw-group" not in each}

        assert top("llm", "openai-chat") == {
            "model",
            "temperature",
            "max_output_tokens",
        }
        assert top("tts", "elevenlabs") == {
            "stability",
            "similarity_boost",
            "speed",
            "style",
        }
        assert top("tts", "openai-speech") == {"speed", "instructions"}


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
