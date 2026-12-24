"""What stays of a talk that outgrows its model's window; browser_live_talk.md §4.11.

Whole talks that do are in ``test_voice_gateway_pipeline.py``.
"""

from __future__ import annotations

from voice_gateway.engines.cascade.window import Window, characters


def turn(number: int, more: str = "") -> list[dict]:
    return [
        {"role": "user", "content": f"Question {number}. {more}"},
        {"role": "assistant", "content": f"Answer {number}."},
    ]


def call(number: int) -> list[dict]:
    asked = {"id": f"call_{number}", "function": {"name": "delegate"}}
    return [
        {"role": "user", "content": f"Request {number}."},
        {"role": "assistant", "tool_calls": [asked]},
        {"role": "tool", "tool_call_id": f"call_{number}", "content": "running"},
    ]


NOTE = {
    "role": "developer",
    "content": "Back office note for later replies (do not answer it now): Regular.",
}


def test_a_talk_that_fits_is_left_alone():
    messages = [m for n in range(20) for m in turn(n)]
    window = Window(4_000, 300)
    assert window.cut(messages, 1_000, ()) is None


def test_the_oldest_turns_go_and_what_is_still_needed_stays():
    messages = [*call(0), NOTE, *(m for n in range(1, 40) for m in turn(n, "x" * 200))]
    window = Window(2_000, 300)
    left = window.cut(messages, 1_000, {"call_0"})
    room = (2_000 - 300) * 0.95 * 4 - 1_000
    assert 0.4 * room < characters(left) <= 0.6 * room
    # The open call whole, the note, then the latest turns without a gap.
    assert left[:4] == messages[:4]
    assert left[4:] == messages[-len(left[4:]) :] and left[4]["role"] == "user"
    # Once answered it goes like any other.
    assert window.cut(messages, 1_000, ())[0] == NOTE
    # What remains has room to grow before the next cut.
    assert window.cut([*left, *turn(40, "x" * 200)], 1_000, {"call_0"}) is None


def test_notes_that_fill_the_window_go_last():
    note = {**NOTE, "content": NOTE["content"] + "y" * 200}
    messages = [note] * 40 + turn(1)
    left = Window(2_000, 300).cut(messages, 1_000, ())
    assert left[-2:] == turn(1) and 0 < left.count(note) < 40


def test_the_last_turn_always_stays():
    messages = [*turn(1), *turn(2, "z" * 9_000)]
    assert Window(2_000, 300).cut(messages, 1_000, ()) == messages[2:]


def test_the_servers_count_decides():
    messages = [m for n in range(25) for m in turn(n, "x" * 200)]
    window = Window(4_000, 300)
    assert window.cut(messages, 1_000, ()) is None
    window.counted(3_000, 1_500)  # two characters per token, not four
    assert window.cut(messages, 1_000, ()) is not None
    for wrong in (0, None, -4, 5, 9_000):  # no text has so few or so many
        window.counted(3_000, wrong)
    assert window.cut(messages, 1_000, ()) is not None
    window.counted(3_000, 600)
    assert window.cut(messages, 1_000, ()) is None
