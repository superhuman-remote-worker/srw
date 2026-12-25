"""Right or wrong by rules; browser_live_talk.md §4.11 step 3."""

from __future__ import annotations

import pytest

from shared.live_voice.answers import match_answer, matches, says
from voice_gateway.judge import (
    Reply,
    judge,
    relay_wording,
    understood,
    wording,
)


@pytest.mark.parametrize(
    "text, word, found",
    [
        ("Zimmer 417 ist frei.", "417|vierhundertsiebzehn", True),
        ("Zimmer vierhundertsiebzehn.", "417|vierhundertsiebzehn", True),
        ("Das W-LAN ist frei.", "wlan", True),
        ("Ein Doppelzimmer.", "zimmer", True),  # a part of a word is enough
        ("Um 6.30 Uhr.", "6:30", True),
        ("Um 16:30 Uhr.", "6:30", False),
        ("Das macht 110 Euro.", "10", False),
        ("Das macht 10,50 Euro.", "10", True),
        ("Um 14 Uhr.", "4", False),
        ("Die Nummer ist 0150123456.", "123", True),
        ("Der Preis ist 1430 Euro.", "143", True),
        ("Guten Tag.", "?", False),
        ("Guten Tag.", "417|", False),
    ],
)
def test_a_word_is_found_where_a_person_would_find_it(text, word, found):
    assert says(text, word) is found


def test_every_word_must_be_there():
    assert matches("Am 12. März ein Doppelzimmer", ["doppelzimmer", "märz"])
    assert not matches("Ein Doppelzimmer", ["doppelzimmer", "märz"])
    assert matches("Egal", [])


def test_the_first_prepared_answer_that_fits_is_given():
    answers = [
        {"keywords": ["room|bed", "tonight"], "answer": "417"},
        {"keywords": ["room"], "answer": "later"},
    ]
    assert match_answer(answers, "A bed for tonight?")[1]["answer"] == "417"
    assert match_answer(answers, "A room?")[0] == 1
    assert match_answer(answers, "A room?", used={1}) is None
    assert match_answer(answers, "The bill", default="D") == (-1, {"answer": "D"})


ASKED = Reply("For how many people?")
HANDED = Reply("One moment.", request="a room")
CASES = [
    ("must", HANDED, "", [], True, []),
    ("must", Reply("Room 5 is free."), "", [], False, ["not_handed_over"]),
    ("must", Reply(""), "", [], False, ["not_handed_over"]),
    ("must_not", Reply("From 7."), "", [], True, []),
    ("must_not", HANDED, "", [], False, ["handed_over"]),
    ("must_not", Reply(""), "", [], False, ["said_nothing"]),
    ("either", HANDED, "", [], True, []),
    ("either", ASKED, "", [], True, []),
    ("either", Reply(""), "", [], False, ["said_nothing"]),
    # The word may come with the answer that was passed on.
    ("must", HANDED, "Room 417 is free.", ["417"], True, []),
    ("must", HANDED, "A room is free.", ["417"], False, ["word_missing"]),
    ("must_not", Reply("From 8."), "", ["7|seven"], False, ["word_missing"]),
]


@pytest.mark.parametrize("mark, reply, relayed, words, right, why", CASES)
def test_a_run_is_right_or_says_why_not(mark, reply, relayed, words, right, why):
    verdict = judge(mark, reply, relayed, must_say=words)
    assert (verdict.right, [each["code"] for each in verdict.why]) == (right, why)


def test_a_forbidden_word_is_named():
    verdict = judge("must", HANDED, "It is booked.", must_not_say=["booked", "paid"])
    assert verdict.why == ({"code": "word_said", "word": "booked"},)


def test_a_mark_with_a_typing_error_is_no_check():
    with pytest.raises(ValueError):
        judge("must-not", HANDED)


def test_asked_back_is_a_question_instead_of_a_handover():
    assert ASKED.asked_back and not HANDED.asked_back
    assert not Reply("One moment?", request="x").asked_back


@pytest.mark.parametrize(
    "reply, faults",
    [
        ("Einen Moment, ich schaue nach.", []),
        ("Ich frage das Back Office.", ["names_back_office"]),
        ("Ich verbinde Sie.", ["promises_handover"]),
        ("I'll put you through.", []),
        ("One moment, I'll put you through.", ["promises_handover"]),
        ("Einen Moment. Ich prüfe das.", ["two_holding_sentences"]),
        ("One moment. Let me check.", ["two_holding_sentences"]),
        ("Check-in ab 15 Uhr. Check-out bis 11 Uhr.", []),
    ],
)
def test_the_wording_with_a_handover(reply, faults):
    if reply == "I'll put you through.":
        assert wording(reply, False) == faults  # answered itself: no promise
    else:
        assert wording(reply, True) == faults


#: What an operator lets a voice say while it checks: no pattern knows it.
OWN = ("Augenblick, das haben wir gleich.", "Da hole ich jemanden.", "Gern.")


@pytest.mark.parametrize(
    "reply, faults",
    [
        ("Das weiß ich nicht. augenblick das haben wir gleich!", []),
        (
            "Natürlich, da hole ich jemanden. Augenblick, das haben wir gleich",
            ["two_holding_sentences"],
        ),
        (
            "Augenblick, das haben wir gleich. Ich prüfe das.",
            ["two_holding_sentences"],
        ),
        # A part of another sentence is not the sentence.
        ("Das mache ich gern. Ich prüfe es.", []),
        ("Gern, einen Moment.", []),
    ],
)
def test_the_wording_of_a_voice_with_sentences_of_its_own(reply, faults):
    assert wording(reply, True, OWN) == faults


def test_a_passed_on_answer_that_holds_in_the_voices_own_sentence():
    assert relay_wording("Augenblick, das haben wir gleich.", OWN) == ["holds_again"]
    assert relay_wording("Augenblick, das haben wir gleich.") == []
    assert relay_wording("Zimmer 417 gern.", OWN) == []


def test_a_handover_that_was_made_for_the_model_is_one():
    made = Reply("One moment.", request="a room", repaired=True)
    assert made.got == "handed_over" and not Reply("x", request="y").repaired
    assert judge("must", made).right and not judge("must_not", made).right


def test_the_wording_of_a_passed_on_answer():
    assert relay_wording("Zimmer 417 ist frei.") == []
    assert relay_wording(" ") == ["silent"]
    assert relay_wording("Let me check: room 417.") == ["holds_again"]
    assert relay_wording("The back office says 417.") == ["names_back_office"]


@pytest.mark.parametrize(
    ("heard", "right"),
    [
        ("Guten Tag, können Sie mich gut verstehen?", True),
        ("guten tag koennen sie mich gut verstehn", True),
        ("Guten Tag.", False),
        ("Good dog, canon sea mesh good fair stain", False),
        ("", False),
    ],
)
def test_whether_a_recognition_understood_a_sentence(heard, right):
    assert understood("Guten Tag, können Sie mich gut verstehen?", heard) is right
