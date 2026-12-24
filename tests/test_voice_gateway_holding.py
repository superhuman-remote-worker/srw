"""Whether a reply is nothing but a holding sentence; browser_live_talk.md §4.11.

Needs no Pipecat: a test of a voice in text asks the same functions.
"""

from __future__ import annotations

import pytest

from voice_gateway.engines.cascade.holding import (
    CHECKING,
    PERSON,
    forgotten_request,
    only_holding,
)
from voice_gateway.engines.cascade.settings import parse_settings


def _settings(**more):
    stage = {"base_url": "http://voice.example/v1", "model": "m"}
    return parse_settings("p", {"stt": stage, "llm": stage, "tts": stage, **more})


@pytest.mark.parametrize(
    "language, text, kind",
    [
        ("de", "Einen Moment, ich schaue nach.", CHECKING),
        ("de", " einen moment – ich schaue nach!\n", CHECKING),
        ("de", "Einen Moment, ich frage nach.", PERSON),
        ("de", "Einen Moment, ich schaue nach. Einen Moment, ich frage nach.", PERSON),
        ("en", "One moment, I'll check.", CHECKING),
        ("en", "One moment, I’ll check.", CHECKING),
        ("en", "One moment.", CHECKING),  # the filler
        ("en", "One moment. One moment, I'll ask.", PERSON),
        # The same meaning in other words is no holding sentence: only the ones
        # the rules prescribe can be told without guessing.
        ("de", "Einen Moment bitte, ich schaue nach.", None),
        ("de", "Ich schaue nach.", None),
        ("de", "Einen Moment, ich schaue nach dem Schlüssel.", None),
        ("de", "One moment, I'll check.", None),
        ("en", "One moment, I'll check in.", None),
        ("de", "", None),
        ("de", "…", None),
    ],
)
def test_only_the_same_words_are_a_holding_sentence(language, text, kind):
    assert only_holding(text, _settings(language=language)) == kind


def test_a_voice_s_own_filler_counts():
    settings = _settings(filler="Ich sehe mal nach.")
    assert only_holding("Ich sehe mal nach", settings) == CHECKING
    assert only_holding("Einen Moment, ich schaue nach.", settings) == CHECKING
    assert only_holding("Hm.", _settings(filler="")) is None


def test_a_voice_s_own_sentences_count_instead_of_the_usual_ones():
    settings = _settings(
        filler="",
        checking_phrases=["Moment. Ich sehe nach.", "Ich kläre das."],
        person_phrases=["Ich hole jemanden dazu."],
    )
    assert only_holding("Ich kläre das!", settings) == CHECKING
    assert only_holding("Moment, ich sehe nach.", settings) == CHECKING
    assert only_holding("Ich hole jemanden dazu.", settings) == PERSON
    assert only_holding("Einen Moment, ich schaue nach.", settings) is None
    assert only_holding("Einen Moment, ich frage nach.", settings) is None
    # In its own words: nothing can be told by the wording.
    free = _settings(filler="", checking_phrases=[], person_phrases=[])
    assert only_holding("Einen Moment, ich schaue nach.", free) is None


def test_the_request_is_the_callers_last_words():
    settings = _settings()
    said = "Einen Moment, ich schaue nach."
    messages = [
        {"role": "user", "content": "Guten Tag."},
        {"role": "assistant", "content": "Guten Tag, was kann ich tun?"},
        {"role": "user", "content": "Ein Zimmer für {zwei},"},
        {"role": "developer", "content": "A note."},
        {"role": "user", "content": " ab Montag. "},
    ]
    assert (
        forgotten_request(said, messages, settings)
        == "Ein Zimmer für {zwei}, ab Montag."
    )
    person = "Einen Moment, ich frage nach."
    assert (
        forgotten_request(person, messages, settings)
        == "Möchte mit einem Menschen sprechen: Ein Zimmer für {zwei}, ab Montag."
    )
    assert (
        forgotten_request(
            "One moment, I'll ask.", messages[-1:], _settings(language="en")
        )
        == "Wants to speak to a person: ab Montag."
    )
    # What the caller hears last is the promise, whatever came before it.
    for before in ("Das weiß ich nicht auswendig. ", "Hm, ", "Ab 15 Uhr:\n"):
        assert forgotten_request(before + said, messages, settings) == (
            "Ein Zimmer für {zwei}, ab Montag."
        )
    assert forgotten_request(f"Gern. {person}", messages, settings).startswith("Möchte")
    # An answer or a question after it, or a sentence that only ends the same.
    for after in ("Ja, eines ist frei.", "Für wie viele Nächte?"):
        assert forgotten_request(f"{said} {after}", messages, settings) is None
    short = _settings(checking_phrases=["Gern."])
    assert forgotten_request("Das mache ich gern.", messages, short) is None
    assert forgotten_request("Ja. Gern.", messages, short) is not None
    # An answer, or a reply to nobody's words.
    assert forgotten_request("Ja, eines ist frei.", messages, settings) is None
    assert forgotten_request(said, messages[:2], settings) is None
    assert forgotten_request(said, [], settings) is None
