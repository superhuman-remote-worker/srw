"""The line logic of personal memory (``shared.personal_memory``).

Ported from Advanced-LLM-Chat's ``test_memory`` and ``test_memory_limits``
(``backend/services/tests/knowledge_base_test.py``), fitted to SRW's four
sections and the result texts of personal_memory.md Appendix A.3.
"""

from __future__ import annotations

from datetime import date

import pytest

import shared.personal_memory as pm
from shared.personal_memory import Operation, Refused, apply, saved_text, usage

TODAY = date(2026, 11, 23)
D = TODAY.isoformat()


def add(text, section=None):
    return Operation("add", text=text, section=section)


def replace(line, text):
    return Operation("replace", line=line, text=text)


def remove(line):
    return Operation("remove", line=line)


def run(content, *operations):
    return apply(content, list(operations), today=TODAY)


def refused(content, *operations) -> Refused:
    with pytest.raises(Refused) as exc:
        run(content, *operations)
    return exc.value


class TestAdd:
    def test_a_first_line_goes_under_the_default_section_with_its_date(self):
        edit = run("", add("Answers in German"))
        assert (
            edit.content == f"## How they want things done\n- Answers in German ({D})\n"
        )
        assert edit.added == (f"- Answers in German ({D})",)
        assert saved_text(edit) == (
            f"Saved. Your notes have 1 of 200 lines.\nAdded:\n- Answers in German ({D})"
        )

    def test_the_same_fact_again_changes_nothing(self):
        note = run("", add("Likes tea")).content
        for again in ("likes TEA", "- Likes tea (2025-01-01)", "  Likes   tea  "):
            edit = run(note, add(again))
            assert not edit.changed
            assert saved_text(edit) == "Already in your notes. Nothing changed."

    def test_sections_are_made_once_in_their_order(self):
        note = run("", add("Uses pnpm"))
        note = run(note.content, add("Deadline is the 30th", "What is at stake now"))
        note = run(note.content, add("Name: Alex", "## about the user"))
        note = run(note.content, add("Has a cat, Mila", "About the user"))
        note = run(note.content, add("Thesis repo is srw-thesis", "Where things are"))
        assert note.content == (
            f"## About the user\n- Name: Alex ({D})\n- Has a cat, Mila ({D})\n\n"
            f"## How they want things done\n- Uses pnpm ({D})\n\n"
            f"## What is at stake now\n- Deadline is the 30th ({D})\n\n"
            f"## Where things are\n- Thesis repo is srw-thesis ({D})\n"
        )

    def test_an_unknown_section_is_refused_with_the_four_names(self):
        error = refused("", add("x", "Preferences"))
        assert error.case == "unknown_section"
        assert "About the user, How they want things done" in error.text

    def test_empty_and_overlong_text_are_refused(self):
        assert refused("", add("  ")).case == "empty"
        error = refused("", add("x" * (pm.LINE_CHARS + 1)))
        assert error.text == (
            "Not saved: a line can have at most 500 characters. Shorten it."
        )

    def test_text_is_put_on_one_line(self):
        edit = run("", add("two\nlines"))
        assert f"- two lines ({D})" in edit.content


class TestReplaceAndRemove:
    NOTE = (
        "## About the user\n- Name: Alex (2026-01-02)\n\n"
        "## How they want things done\n- Likes tea (2026-01-02)\n- Answers in German (2026-01-02)\n"
    )

    def test_replace_finds_a_line_by_a_few_words_and_dates_it(self):
        edit = run(self.NOTE, replace("likes TEA", "Likes green tea, no sugar"))
        assert f"- Likes green tea, no sugar ({D})" in edit.content
        assert "Likes tea" not in edit.content
        assert edit.removed == ("- Likes tea (2026-01-02)",)
        assert edit.added == (f"- Likes green tea, no sugar ({D})",)

    def test_ambiguous_and_missing_words_are_refused_with_lines(self):
        error = refused(self.NOTE, replace("(2026", "x"))
        assert error.case == "ambiguous"
        assert error.text.startswith(
            'Not saved: 3 lines contain "(2026". Give more words.'
        )
        error = refused(self.NOTE, remove("coffee"))
        assert error.case == "no_match"
        assert error.text.startswith(
            'Not saved: no line contains "coffee". Closest lines:'
        )
        assert len(error.text.splitlines()) == 4, "up to three closest lines"
        assert refused("", remove("coffee")).text.endswith("Your notes are empty.")

    def test_headings_are_not_lines(self):
        assert refused(self.NOTE, remove("About the user")).case == "no_match"

    def test_remove_takes_an_emptied_section_along(self):
        edit = run(self.NOTE, remove("Alex"))
        assert "## About the user" not in edit.content
        assert edit.removed == ("- Name: Alex (2026-01-02)",)
        assert saved_text(edit) == (
            "Saved. Your notes have 2 of 200 lines.\nRemoved:\n- Name: Alex (2026-01-02)\n"
            "Earlier versions stay in the history of the user's vault."
        )

    def test_replace_with_the_same_fact_changes_nothing(self):
        assert not run(self.NOTE, replace("tea", "likes tea")).changed

    def test_replace_into_another_line_merges_them(self):
        edit = run(self.NOTE, replace("German", "Likes tea"))
        assert edit.content.count("Likes tea") == 1
        assert edit.added == ()
        assert edit.removed == ("- Answers in German (2026-01-02)",)

    def test_empty_words_are_refused(self):
        assert refused(self.NOTE, remove("  ")).case == "no_words"


class TestEdit:
    def test_several_changes_are_one_edit(self):
        edit = run(
            TestReplaceAndRemove.NOTE,
            add("Prefers short answers"),
            replace("German", "Answers in English"),
            remove("Alex"),
        )
        assert edit.added == (
            f"- Prefers short answers ({D})",
            f"- Answers in English ({D})",
        )
        assert set(edit.removed) == {
            "- Answers in German (2026-01-02)",
            "- Name: Alex (2026-01-02)",
        }

    def test_one_failing_operation_changes_nothing(self):
        error = refused(
            TestReplaceAndRemove.NOTE, add("New fact"), remove("coffee"), add("Other")
        )
        assert error.case == "operation"
        assert error.text == (
            'Not saved: operation 2 failed (no line contains "coffee". Closest lines). '
            "Nothing was changed."
        )

    def test_operations_come_from_a_request_list(self):
        ops = pm.operations_from(
            [
                {"op": "add", "text": "a", "section": "Where things are"},
                {"op": "replace", "line": "a", "text": "b"},
                {"op": "remove", "line": "b"},
            ]
        )
        assert [o.op for o in ops] == ["add", "replace", "remove"]
        for bad in (
            [{"op": "add"}],
            [{"op": "replace", "line": "x"}],
            [{"op": "drop", "line": "x"}],
            [{"op": "add", "text": "x", "extra": 1}],
            [{"op": "add", "text": 3}],
            ["add"],
            {"op": "add"},
        ):
            with pytest.raises(Refused) as exc:
                pm.operations_from(bad)
            assert exc.value.case == "invalid"

    def test_nothing_and_too_much_are_refused(self):
        assert refused("").case == "invalid"
        too_many = [add(f"fact {n}") for n in range(pm.MAX_OPERATIONS + 1)]
        assert refused("", *too_many).case == "invalid"


class TestCaps:
    @pytest.fixture
    def small(self, monkeypatch):
        monkeypatch.setattr(pm, "MAX_LINES", 3)
        monkeypatch.setattr(pm, "MAX_CHARS", 10_000)

    def test_an_add_over_the_cap_returns_the_current_lines(self, small):
        note = run("", add("One"), add("Two"), add("Three")).content
        error = refused(note, add("Four"))
        assert error.case == "full"
        assert error.text.startswith(
            "Not saved: your notes are full. Replace or remove a line first. Current lines:"
        )
        assert f"- Three ({D})" in error.text
        assert usage(note)[0] == 3

    def test_replace_keeps_the_count_and_characters_count_too(self, small, monkeypatch):
        note = run("", add("One"), add("Two"), add("Three")).content
        note = run(note, replace("Three", "Three and four")).content
        monkeypatch.setattr(pm, "MAX_CHARS", len(note) + 5)
        assert refused(note, replace("One", "One" * 10)).case == "full"

    def test_a_note_over_the_caps_from_outside_takes_removes_and_replaces(self, small):
        outside = "".join(f"- line {n} (2026-01-01)\n" for n in range(5))
        assert refused(outside, add("more")).case == "full"
        shrunk = run(outside, remove("line 4"))
        assert usage(shrunk.content)[0] == 4, "nothing shortens it by itself"
        assert run(outside, replace("line 0", "line zero")).changed

    def test_a_save_at_80_percent_asks_for_a_rewrite_to_70(self, monkeypatch):
        monkeypatch.setattr(pm, "MAX_LINES", 5)
        note = run("", add("a"), add("b"), add("c")).content
        edit = run(note, add("d"))
        assert saved_text(edit).endswith(
            "Your notes are at 80 % of their size. Merge or remove lines until they "
            "are under 70 %."
        )
        assert "of their size" not in saved_text(run(note, remove("b")))


def test_officer_headings_keep_order_and_accept_the_cli_section_names():
    edit = apply(
        "",
        [
            add("Read the charter", "References"),
            add("Handled through 43"),
            add("Waiting for review", "What is at stake now"),
        ],
        today=TODAY,
        officer=True,
    )
    assert [line for line in edit.content.splitlines() if line.startswith("##")] == [
        "## Handled work",
        "## Open work",
        "## References",
    ]
    assert refused("", add("For the worker", "Open work")).case == "unknown_section"
