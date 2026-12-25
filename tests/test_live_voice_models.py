"""The three models of a voice of its own, out of the catalog
(``services/live/voice_models.py``; browser_live_talk.md §4.11, §4.12).

What each voice of ``tests/live_voice/catalog_voices.json`` becomes is written
by hand there; the gateway's tests ask its fake model servers with the same
messages.
"""

from __future__ import annotations

import copy

import pytest

from orchestrator.services.live.voice_models import (
    ELEVENLABS_KEY_ENV,
    VoiceRefused,
    own_voice,
    stage_server,
    talking_settings,
)
from shared.live_voice import build_push, check_engine, finished_engine
from shared.runtime.core.model_access import MODEL_DENIED_KEY
from tests._voice_catalog import CATALOG_VOICES, Catalog

NAMES = [voice["name"] for voice in CATALOG_VOICES]
ELEVEN, OPENAI, MIXED = CATALOG_VOICES
LABEL = "The voice 'front-desk'"


async def resolved(voice: dict, **over):
    engine = check_engine(over.pop("engine", voice["engine"]))
    catalog = over.pop("catalog", None) or Catalog(voice["rows"])
    return await own_voice(catalog, engine, label=LABEL, grants=None, **over)


async def refusal(voice: dict, **over) -> str:
    with pytest.raises(VoiceRefused) as refused:
        await resolved(voice, **over)
    assert str(refused.value).startswith(LABEL)
    return str(refused.value)


def engine_with(case: dict, stage: str, **settings) -> dict:
    engine = copy.deepcopy(case["engine"])
    engine[stage] |= settings
    return engine


@pytest.fixture(autouse=True)
def platform_key(monkeypatch):
    monkeypatch.setenv(ELEVENLABS_KEY_ENV, ELEVEN["platform_key"])


@pytest.mark.asyncio
@pytest.mark.parametrize("voice", CATALOG_VOICES, ids=NAMES)
async def test_a_stored_voice_and_its_rows_become_the_gateways_message(voice):
    own = await resolved(voice)
    push = build_push("own:front-desk", own.engine, own.servers, own.request_fields)
    # The talk's own settings are whole in the message; the file has a few.
    assert {name: push[name] for name in voice["push"]} == voice["push"]
    assert push["language"] == voice["engine"].get("language", "de")
    assert list(own.not_sent) == voice["not_sent"]


@pytest.mark.asyncio
@pytest.mark.parametrize("voice", CATALOG_VOICES, ids=NAMES)
async def test_what_a_job_keeps_is_whole_and_sends_the_same_again(voice):
    own = await resolved(voice)
    for stage, frozen in voice["frozen"].items():
        assert own.engine[stage] == frozen
    # Every setting of the talk with its default.
    assert own.engine == finished_engine(own.engine)
    assert {"turn", "barge_in", "filler", "hold_phrases"} <= set(own.engine)
    again = await resolved(voice, engine=own.engine)
    assert (again.engine, again.not_sent) == (own.engine, own.not_sent)
    assert again.request_fields == own.request_fields
    # Neither a key nor an address is a part of it, and nobody sees one by
    # printing the rest.
    kept = f"{own.engine} {own.not_sent} {own!r}"
    for server in own.servers.values():
        assert server["base_url"] not in kept
        assert not server["api_key"] or server["api_key"] not in kept


class TestARowThatCannotBeAStage:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("change", "says"),
        [
            (
                {"enabled": False},
                "talking model 'qwen3.8-27b' is switched off (Admin → Models)",
            ),
            (
                {"capabilities": ["embedding"]},
                "talking model 'qwen3.8-27b' is no talking model (it lacks the "
                "capability chat)",
            ),
            ({"model_id": "x"}, "'qwen3.8-27b' does not exist in this installation"),
            (
                {
                    "endpoint_base_url": "https://llm.example/v1",
                    "endpoint_tls_pin_cert": "PEM",
                },
                "a pinned certificate, which the voice gateway cannot check yet",
            ),
            (
                {"params_json": {"live_voice": {"prewarm": "soon"}}},
                "a catalog row that cannot be read: live_voice.prewarm must be true",
            ),
        ],
    )
    async def test_the_refusal_names_the_stage_and_the_model(self, change, says):
        catalog = Catalog(ELEVEN["rows"])
        catalog.rows["llm"] |= change
        assert says in await refusal(ELEVEN, catalog=catalog)

    @pytest.mark.asyncio
    async def test_a_restricted_model_is_not_for_everybody(self):
        catalog = Catalog(ELEVEN["rows"])
        engine = check_engine(ELEVEN["engine"])
        grants = {MODEL_DENIED_KEY: ["eleven_v4_turbo"]}
        with pytest.raises(VoiceRefused, match="speaking model .* available to you"):
            await own_voice(catalog, engine, label=LABEL, grants=grants, user="you")

    @pytest.mark.asyncio
    async def test_a_provider_without_a_key_is_said(self, monkeypatch):
        monkeypatch.delenv(ELEVENLABS_KEY_ENV)
        assert "recognition model 'scribe_v3' has no key" in await refusal(ELEVEN)
        catalog = Catalog(OPENAI["rows"])
        catalog.rows["tts"]["api_key"] = None
        assert "speaking model 'tts-1' has no key" in await refusal(
            OPENAI, catalog=catalog
        )
        # A server of one's own may have none.
        assert (await resolved(MIXED)).servers["stt"]["api_key"] is None


class TestAModelThatCannotTalk:
    @pytest.mark.asyncio
    async def test_one_that_needs_the_responses_format(self):
        catalog = Catalog(OPENAI["rows"])
        catalog.rows["llm"] |= {"model_id": "gpt-6.2-sol", "served_model_id": None}
        reason = await refusal(
            OPENAI,
            catalog=catalog,
            engine=engine_with(OPENAI, "llm", model="gpt-6.2-sol"),
        )
        assert "llm.model" in reason and "Responses format" in reason

    @pytest.mark.asyncio
    async def test_luna_with_thinking_on_names_the_switch(self):
        engine = engine_with(OPENAI, "llm", thinking="on")
        assert "set thinking to off" in await refusal(OPENAI, engine=engine)

    @pytest.mark.asyncio
    async def test_claude_over_its_own_address(self):
        """A row of Anthropic's provider has no address, one of an endpoint may
        lack the path; both talk over the address for OpenAI's format."""
        for row in (
            {"provider_ref": "anthropic", "api_key": "claude-key"},
            {
                "endpoint": {
                    "base_url": "https://api.anthropic.com",
                    "api_key": "claude-key",
                }
            },
        ):
            rows = {**MIXED["rows"], "llm": {"model_id": "claude-haiku-5-5", **row}}
            engine = engine_with(MIXED, "llm", model="claude-haiku-5-5")
            own = await resolved(MIXED, catalog=Catalog(rows), engine=engine)
            assert own.servers["llm"]["base_url"] == "https://api.anthropic.com/v1"
            assert own.servers["llm"]["note_role"] == "user"
            assert own.request_fields == {"max_completion_tokens": 280}


class TestSettings:
    @pytest.mark.asyncio
    async def test_a_field_its_format_does_not_have_is_refused(self):
        """Only the row says which format a model speaks."""
        engine = engine_with(MIXED, "tts", settings={"stability": 0.4})
        reason = await refusal(MIXED, engine=engine)
        assert "engine.tts.settings.stability is not a field" in reason

    @pytest.mark.asyncio
    async def test_elevenlabs_needs_a_voice(self):
        catalog = Catalog(ELEVEN["rows"])
        catalog.rows["tts"]["params_json"].pop("voice")
        assert "name its voice. ElevenLabs" in await refusal(ELEVEN, catalog=catalog)

    @pytest.mark.asyncio
    async def test_the_voices_own_name_wins_over_the_rows(self):
        engine = engine_with(ELEVEN, "tts", voice="b3rta-2")
        own = await resolved(ELEVEN, engine=engine)
        assert own.engine["tts"]["voice"] == "b3rta-2"

    @pytest.mark.asyncio
    async def test_what_the_talking_models_row_does_not_take(self):
        """Some servers have thinking off already, and Gemma's template does
        worse when the switch is in the request."""
        gemma = {"model_id": "gemma-4-12b-it", "served_model_id": None}

        async def asked(not_taken: list[str], **llm):
            catalog = Catalog(ELEVEN["rows"])
            params = {"live_voice": {"not_taken": not_taken}}
            catalog.rows["llm"] |= {**gemma, "params_json": params}
            engine = engine_with(ELEVEN, "llm", model="gemma-4-12b-it", **llm)
            own = await resolved(ELEVEN, catalog=catalog, engine=engine)
            shown = talking_settings(
                catalog.rows["llm"], stage_server("llm", catalog.rows["llm"])
            )
            said = [name for name in own.not_sent if name.startswith("llm.")]
            return own.request_fields, said, shown.not_sent

        switch = "chat_template_kwargs"
        fields, said, _shown = await asked([], thinking="off")
        assert fields[switch] == {"enable_thinking": False} and said == []
        for name in (switch, "thinking"):
            fields, said, shown = await asked([name], thinking="off", temperature=0.2)
            assert switch not in fields and fields["temperature"] == 0.2
            assert said == ["llm.thinking"] and shown == ("thinking",)
        # Nothing is said of it when the voice says nothing itself.
        _fields, said, _shown = await asked([switch], thinking="server")
        assert said == []
        fields, said, shown = await asked(["temperature", "top_k"], temperature=0.2)
        assert not {"temperature", "top_k"} & set(fields)
        assert {"llm.temperature", "llm.top_k"} <= set(said)
        assert {"temperature", "top_k"} <= set(shown)
