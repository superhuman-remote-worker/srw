"""The contract between SRW and the voice gateway for a voice put together from
three models; browser_live_talk.md §4.11.

The expected values are the hand-written files in ``tests/live_voice/``. The
gateway's side reads the same files in ``tests/test_voice_gateway_pipeline.py``.
"""

import copy
import json
from pathlib import Path

import jsonschema
import pytest

from shared.live_voice import (
    BACKUP_VERSION,
    MAX_INSTRUCTIONS,
    MAX_PUSH_BYTES,
    PIPELINE_VERSION,
    PUSH_SCHEMA,
    Refused,
    build_backup,
    build_push,
    check_engine,
    check_push,
    engine_schema,
    finished_engine,
    instructions_fit,
    is_installed,
    not_sent,
)
from shared.live_voice.engine import RULES_TOKENS, tokens
from shared.live_voice.models import NOT_TAKEN, not_taken
from shared.live_voice.schema import SETTINGS
from voice_gateway.engines.cascade.prompt import delegate_schema, system_prompt

DATA = Path(__file__).parent / "live_voice"


def read(name: str) -> list[dict]:
    return json.loads((DATA / name).read_text())


VOICES = read("voices.json")
NAMES = [voice["name"] for voice in VOICES]
PAIRS = read("two_voices.json")


def message_of(pair: dict) -> dict:
    """The whole message of one line in ``two_voices.json``."""
    used = {} if pair["voice"] is None else VOICES[pair["voice"]]["push"]
    return copy.deepcopy({**used, **pair["message"]})


def parts_of(number: int | None) -> tuple:
    """What SRW has of a voice put together; nothing of an installed one."""
    if number is None:
        return ()
    voice = VOICES[number]
    engine = check_engine(voice["engine"], voice["servers"])
    return engine, voice["servers"], voice["request_fields"]


def changed(value: dict, change: dict) -> dict:
    """The value with the change of one line in a ``refused_*.json``."""
    value = copy.deepcopy(value)
    path, new = change.get("set") or (change["drop"], None)
    *parents, last = path.split(".")
    inner = value
    for name in parents:
        inner = inner.setdefault(name, {})
    if "set" in change:
        inner[last] = new
    else:
        del inner[last]
    return value


@pytest.mark.parametrize("voice", VOICES, ids=NAMES)
def test_a_stored_voice_becomes_the_message(voice):
    engine = check_engine(voice["engine"], voice["servers"])
    assert not_sent(engine, voice["servers"]) == voice["not_sent"]
    push = build_push(
        "own:front-desk", engine, voice["servers"], voice["request_fields"]
    )
    assert push == voice["push"]
    assert check_push(json.loads(json.dumps(push))) == push
    assert len(json.dumps(push)) < MAX_PUSH_BYTES


@pytest.mark.parametrize("change", read("refused_engines.json"), ids=str)
def test_a_voice_that_cannot_be_used_is_refused_at_its_field(change):
    voice = VOICES[0]
    with pytest.raises(Refused) as refused:
        check_engine(changed(voice["engine"], change), voice["servers"])
    assert (refused.value.at, refused.value.reason) == (change["at"], change["reason"])


@pytest.mark.parametrize("change", read("refused_pushes.json"), ids=str)
def test_a_message_that_cannot_be_used_is_refused_at_its_field(change):
    body = changed(VOICES[0]["push"], change)
    with pytest.raises(Refused) as refused:
        check_push(body)
    assert refused.value.at == change["at"]
    assert refused.value.reason.startswith(change["reason"])
    # Neither the key nor another value is repeated: this text is shown.
    assert "tts-key" not in str(refused.value) and "llm-key" not in str(refused.value)


@pytest.mark.parametrize("pair", PAIRS, ids=[pair["name"] for pair in PAIRS])
def test_a_voice_and_its_backup_become_one_message(pair):
    given, message = pair["backup"], message_of(pair)
    backup = build_backup(
        given["name"],
        given["instructions"],
        *parts_of(given.get("voice")),
        voice=given.get("installed_voice"),
    )
    push = build_push(message["model"], *parts_of(pair["voice"]), backup=backup)
    assert push == message == check_push(json.loads(json.dumps(push)))
    assert is_installed(push) == (pair["voice"] is None)
    assert is_installed(push["backup"]) == ("voice" not in given)
    jsonschema.Draft202012Validator(PUSH_SCHEMA).validate(push)


@pytest.mark.parametrize("change", read("refused_backups.json"), ids=str)
def test_a_backup_that_cannot_be_used_is_refused_at_its_field(change):
    body = changed(message_of(PAIRS[change["of"]]), change)
    with pytest.raises(Refused) as refused:
        check_push(body)
    assert refused.value.at == change["at"]
    assert refused.value.reason.startswith(change["reason"])
    assert "tts-key" not in str(refused.value) and "llm-key" not in str(refused.value)
    if not change["at"].endswith((".base_url", ".api_key")):
        assert not jsonschema.Draft202012Validator(PUSH_SCHEMA).is_valid(body)


def test_the_longest_instructions_of_a_backup_have_room_in_the_message():
    longest = "\u00fc" * MAX_INSTRUCTIONS  # six bytes each in JSON
    push = {**message_of(PAIRS[0])}
    push["backup"]["instructions"] = longest
    assert len(json.dumps(check_push(push))) < MAX_PUSH_BYTES
    push["backup"]["instructions"] += "x"
    with pytest.raises(Refused, match="^backup.instructions must be at most 48000"):
        check_push(push)


def test_a_gateway_that_takes_a_backup_takes_a_voice_without_one():
    """The number only grows: a client asks for "at least"."""
    assert 1 < BACKUP_VERSION <= PIPELINE_VERSION
    assert all("backup" not in check_push(voice["push"]) for voice in VOICES)


def test_the_published_schemas_say_what_the_check_does():
    """The form and other clients read the schemas with a library."""
    message = jsonschema.Draft202012Validator(PUSH_SCHEMA)
    message.check_schema(PUSH_SCHEMA)
    for voice in VOICES:
        message.validate(voice["push"])
        jsonschema.validate(voice["engine"], engine_schema(voice["servers"]))
    # What the schema language cannot say: an address without a password in it,
    # and that nothing follows the key, not even a line break.
    only_checked = {"llm.base_url", "tts.api_key"}
    for change in read("refused_pushes.json"):
        if change["at"] not in only_checked:
            assert not message.is_valid(changed(VOICES[0]["push"], change)), change
    schema = engine_schema(VOICES[0]["servers"])
    for change in read("refused_engines.json"):
        if change["at"] != "engine.tts.voice":
            valid = jsonschema.Draft202012Validator(schema).is_valid(
                changed(VOICES[0]["engine"], change)
            )
            assert not valid, change


def test_a_model_of_another_installation_is_checked_without_its_settings():
    engine = changed(VOICES[0]["engine"], {"set": ["tts.settings.speed", 9]})
    assert check_engine(engine, {})["tts"]["settings"]["speed"] == 9
    with pytest.raises(Refused, match="engine.llm.thinking"):
        check_engine(changed(engine, {"set": ["llm.thinking", 3]}), {})


def test_yaml_reads_a_bare_off_as_false_and_the_word_is_stored():
    engine = changed(VOICES[0]["engine"], {"set": ["llm.thinking", False]})
    assert check_engine(engine)["llm"]["thinking"] == "off"
    engine = changed(VOICES[0]["engine"], {"set": ["llm.thinking", True]})
    assert check_engine(engine)["llm"]["thinking"] == "on"


def test_the_frozen_voice_shows_every_default_and_nothing_that_was_not_set():
    engine = finished_engine(check_engine(VOICES[1]["engine"], VOICES[1]["servers"]))
    assert engine["llm"] == {
        "model": "gemma-4-12b-it",
        "thinking": "off",
        "max_output_tokens": 300,
    }
    assert engine["turn"]["smart_turn_stop_secs"] == 2.0
    assert engine["barge_in"]["min_words"] == 2
    assert "mhm" in engine["barge_in"]["backchannels"]
    assert engine["hold_phrases"][1] == "Ich bin gleich so weit."
    assert engine["checking_phrases"] == ["Einen Moment, ich schaue nach."]
    assert engine["person_phrases"] == ["Einen Moment, ich frage nach."]
    assert engine["tts"] == {"model": "piper-thorsten"}
    # It may be copied into another job as it is.
    assert check_engine(engine, VOICES[1]["servers"]) == engine

    engine = finished_engine(check_engine(VOICES[2]["engine"], VOICES[2]["servers"]))
    assert engine["filler"] == "Let me look."
    assert engine["hold_phrases"][1] == "I'm almost there."
    assert engine["checking_phrases"] == ["One moment, I'll check."]
    assert engine["person_phrases"] == ["One moment, I'll ask."]
    assert engine["barge_in"]["backchannels"] == []


def test_every_exception_names_a_setting_of_its_format():
    for api, models in NOT_TAKEN.items():
        known = {"language"}
        for formats in SETTINGS.values():
            known |= set(formats.get(api, {}).get("properties", {}))
        for names in models.values():
            assert set(names) <= known, api


def test_the_longest_start_of_a_models_name_counts():
    assert not_taken("openai-transcriptions", "whisper-large-v3") == ("keywords",)
    assert not_taken("openai-transcriptions", "gpt-transcribe") == ()
    assert "speed" in not_taken("elevenlabs", "eleven_v4_turbo")
    assert not_taken("elevenlabs", "eleven_v9") == ()
    assert not_taken("elevenlabs", "eleven_v9", ["seed"]) == ("seed",)


def test_instructions_that_leave_no_room_for_a_talk_do_not_fit():
    assert instructions_fit("x" * 4_000, 12_288, 300)
    assert instructions_fit("x" * 41_000, 12_288, 300)
    assert not instructions_fit("x" * 48_000, 12_288, 300)
    assert instructions_fit("x" * 48_000, None, 300)


@pytest.mark.parametrize("language", ["de", "en"])
def test_the_room_kept_for_the_gateways_own_rules_is_enough(language):
    rules = system_prompt("", language) + json.dumps(delegate_schema())
    assert tokens(rules) <= RULES_TOKENS <= tokens(rules) * 1.3
