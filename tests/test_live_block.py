"""What a voice may hold, and the one check of a ``live`` block
(``shared/runtime/live/live_block.py``; browser_live_talk.md §4.11 step 2)."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest
import yaml
from jsonschema import Draft202012Validator

from shared.live_voice import check_engine, engine_schema, finished_engine
from shared.live_voice.tryout import TEST_SCHEMA
from shared.manifests import parse_documents, validate_documents
from shared.runtime.core.subagent_roster import LiveEntryError, validate_roster_fragment
from shared.runtime.live.live_block import (
    ENGINE_MODEL_KEYS,
    SPEECH_EAGERNESS,
    VOICE_KEYS,
    VOICE_TEST_KEY,
    LiveBlockError,
    Voice,
    engine_models,
    find_live_entry,
    set_voice,
    validate_engine,
    validate_live_block,
    validate_voice_expert,
    validate_voice_test,
    voice_that_counts,
    without_test,
)

GATEWAY = {"model": "cascade-de", "voice": "de-3"}
STAGES = {
    "language": "en",
    "stt": {"model": "whisper-small"},
    "llm": {"model": "gemma-4-12b-it", "thinking": "off", "top_p": 0.83},
    "tts": {"model": "house-voice", "voice": "alma", "settings": {"speed": 1.1}},
}


def voice_config(**live: Any) -> dict[str, Any]:
    return {"driver": "live", "live": {"engine": dict(GATEWAY), **live}}


class TestTheDocumentedVoice:
    """The example people copy is a voice that a save accepts."""

    def test_the_example_manifest_is_a_voice(self):
        root = Path(__file__).resolve().parents[1]
        [document] = parse_documents(
            (root / "examples/manifests/voice.yaml").read_text()
        )
        voice = validate_voice_expert(document["spec"]["runtime"]["config"]["config"])
        assert voice.engine == {"model": "gpt-live-1.2", "voice": "marin"}
        assert voice.prompt.startswith("Speak slowly")

    def test_the_example_of_three_models_is_a_voice(self):
        """With the settings its models' formats have, and the same as in the API
        guide."""
        root = Path(__file__).resolve().parents[1]
        [document] = parse_documents(
            (root / "examples/manifests/voice-of-three-models.yaml").read_text()
        )
        voice = validate_voice_expert(document["spec"]["runtime"]["config"]["config"])
        formats = {
            "stt": {"api": "openai-transcriptions"},
            "llm": {"api": "openai-chat"},
            "tts": {"api": "elevenlabs"},
        }
        assert check_engine(voice.engine, formats) == voice.engine
        guide = (root / "docs/api.md").read_text()
        [documented] = [
            yaml.safe_load(block)
            for block in re.findall(r"```yaml\n(.*?)```", guide, re.S)
            if "stt:" in block
        ]
        short = validate_voice_expert(documented)
        assert check_engine(short.engine, formats) == short.engine
        assert list(engine_models({"engine": short.engine})) == list(
            engine_models({"engine": voice.engine})
        )

    def test_the_documented_live_job_names_it(self):
        """The fragment in the manifest guide, completed to a whole Job."""
        root = Path(__file__).resolve().parents[1]
        guide = (root / "examples/manifests/README.md").read_text()
        [fragment] = [
            yaml.safe_load(block)
            for block in re.findall(r"```yaml\n(.*?)```", guide, re.S)
            if "liveSession" in block
        ]
        scope = {"kind": "Account", "name": "personal"}
        job = {
            "apiVersion": "srw/v1alpha1",
            "kind": "Job",
            "metadata": {"name": "call", "scope": scope},
            "spec": {**fragment["spec"], "task": {"text": "Answer the call"}},
        }
        [parsed] = parse_documents(json.dumps(job))
        validate_documents([parsed])
        assert parsed["spec"]["execution"]["voice"] == {"ref": {"name": "calm-evening"}}


class TestAStoredVoice:
    def test_engine_and_prompt_are_the_voice(self):
        voice = validate_voice_expert(
            {**voice_config(prompt="  Short sentences. "), "description": "Calm."}
        )
        assert voice == Voice(engine=GATEWAY, prompt="Short sentences.")

    def test_an_ordinary_expert_is_no_voice(self):
        assert validate_voice_expert({"tools": {"shell": []}}) is None

    @pytest.mark.parametrize(
        ("key", "value", "hint"),
        [
            ("facts", "Open 9-5.", "voice_prompt"),
            ("facts_file", "facts.md", "voice_prompt"),
            ("persona", "You are the desk.", "voice_prompt"),
            ("persona_file", "persona.md", "voice_prompt"),
            ("greeting", "Workshop, hello.", r"roster\.<name>\.live\.greeting"),
            ("texts", {"goodbye": "Bye."}, r"roster\.<name>\.live\.texts"),
            ("voice", "de-3", r"live\.engine\.voice"),
            ("voice_prompt", "Open 9-5.", "field of the live job"),
            ("colour", "red", "not a field of a voice"),
        ],
    )
    def test_what_belongs_to_the_job_is_refused_with_its_place(self, key, value, hint):
        with pytest.raises(LiveBlockError, match=rf"^live\.{key}: .*{hint}"):
            validate_voice_expert(voice_config(**{key: value}))

    @pytest.mark.parametrize(
        ("config", "message"),
        [
            ({"driver": "banana", "live": {}}, "'banana' is not a driver"),
            ({"live": {"engine": GATEWAY}}, "requires driver: live"),
            ({"driver": "live"}, "needs its live block"),
            ({"driver": "live", "live": {"prompt": "Slow."}}, "live.engine: say what"),
            ({**voice_config(), "tools": {"shell": ["x"]}}, "^tools: a voice holds"),
            ({**voice_config(), "llm": {"model": "m"}}, "^llm: a voice holds"),
            (voice_config(prompt=7), "live.prompt: expected a string"),
            (voice_config(prompt="Say {agent_display_name}"), "plain text"),
        ],
    )
    def test_an_unusable_voice_is_refused(self, config, message):
        with pytest.raises(LiveBlockError, match=message):
            validate_voice_expert(config)

    def test_an_experts_prompts_are_refused(self):
        with pytest.raises(LiveBlockError, match="live.prompt"):
            validate_voice_expert(voice_config(), {"persona": "You are the desk."})
        assert validate_voice_expert(voice_config(), {"persona": ""}) is not None


class TestEngine:
    def test_every_field_of_one_model(self):
        validate_engine(
            {
                "model": "gpt-live-1.1",
                "voice": "cedar",
                "voice_label": "Warm",
                "speech_eagerness": "low",
            },
            "engine",
        )

    def test_three_models_are_kept_as_they_are_written(self):
        assert validate_engine(STAGES, "engine") == STAGES
        # A job's frozen voice, copied into another one.
        whole = finished_engine(STAGES)
        assert validate_engine(whole, "engine") == whole

    def test_a_bare_off_of_yaml_is_kept_as_the_word(self):
        written = yaml.safe_load("{stt: {model: s}, llm: {model: m, thinking: off}}")
        assert written["llm"]["thinking"] is False
        voice = validate_voice_expert(
            {"driver": "live", "live": {"engine": {**written, "tts": {"model": "t"}}}}
        )
        assert voice.engine["llm"]["thinking"] == "off"

    @pytest.mark.parametrize(
        ("engine", "message"),
        [
            ("cascade-de", "expected a mapping"),
            ({}, "name the live voice model"),
            ({"model": " "}, "name the live voice model"),
            ({**GATEWAY, "tts": {"model": "t"}}, "either one model .* not both"),
            ({**STAGES, "model": "m"}, "either one model .* not both"),
            ({"stt": {}, "llm": {}, "tts": {}}, r"engine\.stt\.model: is missing"),
            ({k: STAGES[k] for k in ("stt", "llm")}, r"engine\.tts: is missing"),
            ({**STAGES, "voice": "anna"}, r"engine\.voice: is not a field here"),
            (
                {**STAGES, "tts": {"model": "t", "base_url": "http://x"}},
                r"engine\.tts\.base_url: is not a field here",
            ),
            (
                {**STAGES, "llm": {"model": "m", "extra_body": {"a": 1}}},
                r"engine\.llm\.extra_body: is not a field here",
            ),
            (
                {**STAGES, "llm": {"model": "m", "top_p": 1.7}},
                r"engine\.llm\.top_p: must be a number from 0.01 to 1$",
            ),
            ({**GATEWAY, "voice": {"id": "voice_1"}}, "by its id is not possible yet"),
            ({**GATEWAY, "voice": ""}, "engine.voice: expected a name"),
            ({**GATEWAY, "api_key": "x"}, "engine.api_key: not a field"),
            ({**GATEWAY, "base_url": "http://x"}, "engine.base_url: not a field"),
            ({**GATEWAY, "speech_eagerness": "auto"}, "one of low, medium, high"),
        ],
    )
    def test_refusals_name_the_field(self, engine, message):
        with pytest.raises(LiveBlockError, match=message):
            validate_engine(engine, "engine")

    def test_the_models_for_the_access_check(self):
        assert list(engine_models({"engine": GATEWAY})) == ["cascade-de"]
        assert list(engine_models({"engine": STAGES})) == [
            "whisper-small",
            "gemma-4-12b-it",
            "house-voice",
        ]
        broken = {"stt": {"model": "a"}, "llm": {"model": "b"}, "tts": {"voice": "c"}}
        assert list(engine_models({"engine": broken})) == ["a", "b"]
        assert list(engine_models({"persona": "x"})) == []


def _valid(value: Any, *, definition: str) -> bool:
    """Whether ``config/schema.json`` takes ``value`` as this definition."""
    schema = json.loads(Path("config/schema.json").read_text())
    return Draft202012Validator(
        {"$ref": f"#/$defs/{definition}", "$defs": schema["$defs"]}
    ).is_valid(value)


class TestWhatAVoiceIsTriedOutWith:
    GOOD = {"situations": [{"say": "Is the pool open?", "handover": "must"}]}
    BAD = {"situations": [{"say": "Is the pool open?", "handover": "maybe"}]}

    def test_it_stands_beside_the_voice_and_changes_nothing_of_it(self):
        plain = validate_voice_expert(voice_config(prompt="Slow."))
        config = voice_config(prompt="Slow.", test=self.GOOD)
        assert validate_voice_expert(config) == plain
        validate_voice_test(config)
        assert without_test(config["live"]) == {"engine": GATEWAY, "prompt": "Slow."}
        assert config["live"]["test"] == self.GOOD

    def test_a_mistake_is_said_when_it_is_saved_and_stops_no_talk(self):
        config = voice_config(test=self.BAD)
        assert validate_voice_expert(config) is not None
        with pytest.raises(
            LiveBlockError, match=r"^live\.test\.situations\[0\]\.handover: "
        ):
            validate_voice_test(config)

    def test_a_jobs_expert_has_none(self):
        with pytest.raises(LiveBlockError, match="live.test: .*kept with the voice"):
            validate_live_block({"greeting": "Hi.", "test": self.GOOD}, "live")


class TestTheSchemaSaysTheSame:
    """An editor that reads ``config/schema.json`` marks what the check refuses."""

    def test_the_fields(self):
        defs = json.loads(Path("config/schema.json").read_text())["$defs"]
        engine = defs["voiceModel"]["properties"]
        assert tuple(engine) == ENGINE_MODEL_KEYS
        assert tuple(engine["speech_eagerness"]["enum"]) == SPEECH_EAGERNESS
        voice = defs["voiceExpert"]["properties"]["live"]["properties"]
        assert tuple(voice) == (*VOICE_KEYS, VOICE_TEST_KEY)
        assert {**defs["voiceTest"], "description": ""} == {
            **TEST_SCHEMA,
            "description": "",
        }
        entry = defs["subagentRosterEntry"]["properties"]["live"]["properties"]
        assert set(VOICE_KEYS) <= set(entry)
        stages = dict(defs["voiceStages"])
        assert stages.pop("description")
        assert stages == engine_schema()

    @pytest.mark.parametrize(
        "engine",
        [
            GATEWAY,
            {"model": "gpt-live-1.1", "voice_label": "Warm", "speech_eagerness": "low"},
            {},
            {"model": " "},
            {"model": "m", "voice": ""},
            {"model": "m", "voice": {"id": "voice_1"}},
            {"model": "m", "speech_eagerness": "auto"},
            {"model": "m", "api_key": "x"},
            {"stt": {}, "llm": {}, "tts": {}},
            STAGES,
            finished_engine(STAGES),
            {**STAGES, "model": "m"},
            {**STAGES, "llm": {"model": "m", "thinking": "maybe"}},
            {**STAGES, "tts": {"model": "m", "api_key": "x"}},
            {k: STAGES[k] for k in ("stt", "llm")},
        ],
    )
    def test_an_engine_in_all_three_places(self, engine):
        try:
            validate_engine(engine, "engine")
            taken = True
        except LiveBlockError:
            taken = False
        assert _valid(engine, definition="voiceEngine") is taken
        live = {"engine": engine, "prompt": "Slow."}
        voice = {"driver": "live", "live": live}
        assert _valid(voice, definition="voiceExpert") is taken
        assert _valid(voice, definition="subagentRosterEntry") is taken

    def test_a_job_s_text_in_a_voice(self):
        assert not _valid(voice_config(facts="Pool: 9"), definition="voiceExpert")
        assert _valid(voice_config(facts="Pool: 9"), definition="subagentRosterEntry")


class TestARosterEntry:
    def test_engine_and_prompt_stand_beside_the_jobs_texts(self):
        validate_live_block(
            {
                "persona": "You.",
                "greeting": "Hi.",
                "engine": GATEWAY,
                "prompt": "Slow.",
            },
            "live",
        )

    def test_the_roster_check_uses_it(self):
        entry = {"driver": "live", "live": {"greeting": "Hi.", "engine": {"model": 3}}}
        with pytest.raises(
            LiveEntryError, match=r"roster\.desk\.live\.engine\.model: name the live"
        ):
            validate_roster_fragment({"roster": {"desk": entry}})

    def test_a_jobs_voice_prompt_is_not_written_by_an_author(self):
        with pytest.raises(
            LiveBlockError, match="live.voice_prompt: .*persona or facts"
        ):
            validate_live_block({"voice_prompt": "Open 9-5."}, "live")


class TestTheVoiceThatCounts:
    ENTRY = {
        "driver": "live",
        "live": {"greeting": "Hi.", "engine": GATEWAY, "prompt": "The desk's way."},
    }

    def test_the_jobs_before_the_experts_before_the_lines(self):
        named = Voice(engine={"model": "gpt-live-1"})
        assert voice_that_counts(named, self.ENTRY) is named
        assert voice_that_counts(None, self.ENTRY) == Voice(GATEWAY, "The desk's way.")
        plain = {"driver": "live", "live": {"greeting": "Hi.", "prompt": "Slow."}}
        assert voice_that_counts(None, plain) is None

    def test_a_voice_replaces_both_parts_and_keeps_the_rest(self):
        entry = set_voice(self.ENTRY, Voice(engine={"model": "gpt-live-1"}))
        assert entry["live"] == {"greeting": "Hi.", "engine": {"model": "gpt-live-1"}}
        assert self.ENTRY["live"]["prompt"] == "The desk's way."

    def test_without_a_chosen_voice_only_the_jobs_text_is_added(self):
        entry = set_voice(self.ENTRY, None, "Closed on Monday.")
        assert entry["live"] == {
            **self.ENTRY["live"],
            "voice_prompt": "Closed on Monday.",
        }

    def test_the_default_entry_speaks_when_it_is_live(self):
        live, other = {"driver": "live"}, {"description": "Looks things up."}
        roster = {"clerk": other, "day": live, "night": live}

        def entry(default):
            agent = {"subagents": {"default": default, "roster": roster}}
            return find_live_entry(agent)[0]

        assert (entry("night"), entry("clerk"), entry(None)) == ("night", "day", "day")
        assert find_live_entry({"subagents": {"roster": {"clerk": other}}}) is None
