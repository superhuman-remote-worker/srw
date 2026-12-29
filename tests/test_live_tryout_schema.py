"""The ``test`` block of a voice and the message of a test; browser_live_talk.md §4.11 step 3."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from shared.live_voice.schema import Refused
from shared.live_voice.tryout import (
    check_test,
    check_test_request,
    check_test_talk,
)

PUSH = json.loads((Path(__file__).parent / "live_voice" / "voices.json").read_text())[
    0
]["push"]
BLOCK = {
    "knows": {"persona": "The front desk.", "facts": "Breakfast from 7."},
    "situations": [
        {
            "say": "Is a room free?",
            "handover": "must",
            "must_say": ["417|four seventeen"],
            "answer": "Room 417 is free.",
        }
    ],
    "answers": [{"keywords": ["bill|invoice"], "answer": "It goes out today."}],
    "answer": "Done.",
}
REQUEST = {
    "session": {
        "type": "live",
        "model": "desk",
        "instructions": "Facts.",
        "audio": {"output": {"voice": ""}},
        "delegation": {"type": "client"},
    },
    "situations": BLOCK["situations"],
}


def changed(value, path, new):
    value = copy.deepcopy(value)
    *parents, last = path
    inner = value
    for name in parents:
        inner = inner[name]
    inner[last] = new
    return value


def test_a_block_is_kept_as_it_is_written():
    assert check_test(BLOCK) == BLOCK
    assert check_test({}) == {}
    assert check_test({"knows": {"example": "hotel-en"}}) == {
        "knows": {"example": "hotel-en"}
    }


@pytest.mark.parametrize(
    "path, new, at",
    [
        (["situation"], [], "test.situation"),
        (["situations", 0, "must_sya"], ["x"], "test.situations[0].must_sya"),
        (["situations", 0, "handover"], "should", "test.situations[0].handover"),
        (["situations", 0, "say"], "  ", "test.situations[0].say"),
        # Words that would be found everywhere or nowhere.
        (["situations", 0, "must_say"], ["?!"], "test.situations[0].must_say[0]"),
        (["situations", 0, "must_say"], ["417|"], "test.situations[0].must_say[0]"),
        (["situations", 0, "must_not_say"], "417", "test.situations[0].must_not_say"),
        (["answers", 0, "keywords"], [], "test.answers[0].keywords"),
        (["knows", "example"], "hotel-en", "test.knows.example"),
        (["knows", "automation"], "1", "test.knows.automation"),
        (["knows", "prompt"], "x", "test.knows.prompt"),
    ],
)
def test_a_typing_error_is_refused_with_its_place(path, new, at):
    with pytest.raises(Refused) as refused:
        check_test(changed(BLOCK, path, new))
    assert refused.value.at == at


def test_a_situation_must_say_what_it_expects():
    with pytest.raises(Refused, match=r"situations\[0\].handover is missing"):
        check_test({"situations": [{"say": "Hello"}]})


def test_the_message_has_its_defaults():
    checked = check_test_request(REQUEST)
    assert checked["runs"] == 5
    assert checked["script"] == {"delay_s": 7.0, "max_duration_s": 300}
    assert check_test_talk({"session": REQUEST["session"]})["script"]["delay_s"] == 7.0


@pytest.mark.parametrize(
    "path, new, at",
    [
        (["runs"], 16, "runs"),
        (["runs"], 0, "runs"),
        (["situations"], [], "situations"),
        (["script"], {"max_duration_s": 301}, "script.max_duration_s"),
        (["script"], {"greting": "x"}, "script.greting"),
        (["script"], {"answers": [{"keywords": [], "answer": "x"}]}, None),
        (["session", "type"], "dead", "session.type"),
        (["session", "delegation"], {}, "session.delegation.type"),
        (["session", "audio", "output", "voice"], 7, "session.audio.output.voice"),
        (["session", "instructions"], "x" * 48_001, "session.instructions"),
        (["pipeline"], {**PUSH, "llm": {}}, "pipeline.llm.api"),
        (["pipeline"], {**PUSH, "backup": {"model": "b"}}, "pipeline.backup"),
        # The accept names another voice than the one that came along.
        (["pipeline"], PUSH, "session.model"),
        (["key"], "x", "key"),
    ],
)
def test_the_message_is_refused_with_its_place(path, new, at):
    with pytest.raises(Refused) as refused:
        check_test_request(changed(REQUEST, path, new))
    assert refused.value.at == (at or "script.answers[0].keywords")


def test_a_voice_of_its_own_goes_along_as_a_talks_does():
    named = changed(REQUEST, ["session", "model"], PUSH["model"])
    checked = check_test_request({**named, "pipeline": PUSH})
    assert checked["pipeline"]["llm"]["model"] == PUSH["llm"]["model"]


def test_a_talk_has_no_situations():
    with pytest.raises(Refused, match="situations is not a field here"):
        check_test_talk(REQUEST)
