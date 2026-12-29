"""Small changes to a note's text (``shared.runtime.knowledge.note_edits``)."""

import pytest

from shared.runtime.knowledge.note_edits import (
    EditError,
    TextEdit,
    edit_text,
    new_note,
    set_title,
)

LIST = "# List\n\n- [ ] Milk\n- [ ] Milk chocolate\n\n## Later\n\n- [ ] Soap\n"


def _edited(text, *edits, **more):
    return edit_text(text, edits=edits, **more)[0]


@pytest.mark.parametrize(
    ("text", "edit", "wanted"),
    [
        (
            LIST,
            TextEdit("- [ ] Milk", "- [x] Milk", whole_line=True),
            "- [x] Milk\n- [",
        ),
        (LIST, TextEdit("Soap", "Eggs"), "- [ ] Eggs\n"),
        (LIST, TextEdit("- [ ]", "*", all=True), "* Milk\n* Milk chocolate\n"),
        # A text with signs an expression would read, and an empty new one.
        ("a (b) c\n", TextEdit("(b)", r"\1"), r"a \1 c"),
        ("a\nb\nc\n", TextEdit("b", "", whole_line=True), "a\nc\n"),
        ("a\nb", TextEdit("b", "", whole_line=True), "a\n"),
        # Several lines are one text.
        ("a\nb\nc\n", TextEdit("a\nb", "x", whole_line=True), "x\nc\n"),
    ],
)
def test_an_edit(text, edit, wanted):
    assert wanted in _edited(text, edit)


def test_edits_follow_each_other():
    text = _edited("a\n", TextEdit("a", "b"), TextEdit("b", "c"), append="d")
    assert text == "c\nd\n"


@pytest.mark.parametrize(
    ("edit", "code"),
    [
        (TextEdit("Eggs", "x"), "edit_no_match"),
        (TextEdit("Milk", "x"), "edit_not_unique"),
        (TextEdit("Milk", "x", whole_line=True), "edit_no_match"),
        # Only a whole line can say that it reads so already: `x` alone might
        # stand there for another reason.
        (TextEdit("Eggs", "Soap"), "edit_no_match"),
    ],
)
def test_an_edit_that_does_not_fit(edit, code):
    with pytest.raises(EditError) as error:
        _edited(LIST, edit)
    assert error.value.code == code


def test_a_line_that_reads_so_already():
    ticked = _edited(LIST, TextEdit("- [ ] Milk", "- [x] Milk", whole_line=True))
    again = TextEdit("- [ ] Milk", "- [x] Milk", whole_line=True)
    assert edit_text(ticked, edits=[again]) == (ticked, True)
    # One of two is new: the change as a whole is not there yet.
    text, already = edit_text(ticked, edits=[again, TextEdit("Soap", "Eggs")])
    assert "Eggs" in text and already is False


@pytest.mark.parametrize(
    ("text", "more", "wanted"),
    [
        # At the end, on a line of its own, without an empty line between.
        (LIST, {"append": "- [ ] Tea"}, LIST + "- [ ] Tea\n"),
        ("- a", {"append": "- b\n"}, "- a\n- b\n"),
        ("- a\n\n\n", {"append": "- b"}, "- a\n- b\n\n\n"),
        ("", {"append": "x"}, "x\n"),
        # Below the title, above the rest.
        (LIST, {"prepend": "- [ ] Tea"}, LIST.replace("\n\n", "\n\n- [ ] Tea\n", 1)),
        ("text\n", {"prepend": "x"}, "x\ntext\n"),
        ("\n# T\ntext\n", {"prepend": "x"}, "\n# T\n\nx\ntext\n"),
        # In a section: its own lines, up to the next heading.
        (
            LIST,
            {"append": "- [ ] Tea", "section": "list"},
            LIST.replace("chocolate\n", "chocolate\n- [ ] Tea\n"),
        ),
        (LIST, {"append": "- x", "section": "## Later"}, LIST + "- x\n"),
        (
            LIST,
            {"prepend": "- x", "section": "Later"},
            LIST.replace("- [ ] Soap", "- x\n- [ ] Soap"),
        ),
        ("## A\n## B\n", {"append": "x", "section": "A"}, "## A\n\nx\n## B\n"),
        # A heading in a code block is none.
        (
            "## A\n```\n# B\n```\n## B\n",
            {"append": "x", "section": "B"},
            "## A\n```\n# B\n```\n## B\n\nx\n",
        ),
    ],
)
def test_added_text(text, more, wanted):
    assert _edited(text, **more) == wanted


def test_text_goes_before_the_links_srw_keeps_at_the_end():
    links = "\n## Relationships\n**REFERENCES:** [b](b.md)\n"
    assert _edited(f"Text\n{links}", append="- x") == f"Text\n- x\n{links}"


@pytest.mark.parametrize(
    ("section", "code"),
    [("Nowhere", "section_not_found"), ("Twice", "section_not_unique")],
)
def test_a_section_that_cannot_be_told(section, code):
    with pytest.raises(EditError) as error:
        _edited("# Twice\n\n## Twice\n", append="x", section=section)
    assert error.value.code == code


def test_windows_line_ends_stay():
    text = "# L\r\n\r\n- [ ] Milk\r\n"
    edit = TextEdit("- [ ] Milk", "- [x] Milk\n- [ ] Tea", whole_line=True)
    assert _edited(text, edit, append="x") == (
        "# L\r\n\r\n- [x] Milk\r\n- [ ] Tea\r\nx\r\n"
    )


@pytest.mark.parametrize(
    ("text", "wanted"),
    [
        (
            "---\ntitle: Old # why\n---\n# Else\n",
            "---\ntitle: New # why\n---\n# Else\n",
        ),
        ("---\na: 1\n---\nIntro\n\n# Old\n", "---\na: 1\n---\nIntro\n\n# New\n"),
        ("Text\n", "---\ntitle: New\n---\nText\n"),
        ("---\na: 1\n---\nText\n", "---\na: 1\ntitle: New\n---\nText\n"),
    ],
)
def test_a_title_is_written_where_it_was_read(text, wanted):
    assert set_title(text, "New") == wanted


def test_a_new_note_has_its_header_and_the_text_as_sent():
    made = new_note("Text\r\n", {"id": "a", "due": "2027-01-01", "type": None})
    assert made == "---\nid: a\ndue: 2027-01-01\n---\nText\r\n"
