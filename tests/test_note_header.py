"""One field of a note's header changes, and not one other byte.

``shared.runtime.knowledge.note_header`` (knowledge base API, WP1). The cases
that no vault here contains, but other applications will bring: comments,
Windows line ends, ``18:30``, texts over several lines, anchors, broken input.
"""

from __future__ import annotations

import json
import random

import pytest
import yaml

from shared.runtime.knowledge.note_header import (
    HeaderError,
    edit_header,
    header_json,
    load_header,
    parse_note,
    split_note,
)

BODY = "# A title\n\nText with status: open in it.\n\n---\n\nMore.\n"


def note(header: str, body: str = BODY) -> str:
    return f"---\n{header}---\n{body}"


#: A header as an outside application may write it.
RICH = """\
# kept by the planner
id: summer-party
title: 'Summer party'   # shown on the board
type: task
status: proposal
time: 18:30
repeat: no
code: 007
version: 1.10
due: 2027-06-12
person: "anna"
aliases:
- party
-   sommerfest
tags: [ Party,garden ]  # two for now
description: |
  Two lines
    of text: yes

x-planner:
    color: "#ff0000"
    slots: [1,  2]
nothing:
"""


def lines_changed(before: str, after: str) -> tuple[list[str], list[str]]:
    old, new = before.splitlines(), after.splitlines()
    return (
        [line for line in old if line not in new],
        [line for line in new if line not in old],
    )


class TestReading:
    def test_values_follow_yaml_1_2(self):
        fields, body = parse_note(note(RICH))
        assert body == BODY
        assert {k: fields[k] for k in ("time", "repeat", "code", "version", "due")} == {
            "time": "18:30",
            "repeat": "no",
            "code": 7,
            "version": 1.1,
            "due": "2027-06-12",
        }
        assert fields["nothing"] is None
        assert fields["description"] == "Two lines\n  of text: yes\n"

    @pytest.mark.parametrize(
        ("written", "read"),
        [
            ("true", True),
            ("False", False),
            ("yes", "yes"),
            ("off", "off"),
            ("null", None),
            ("~", None),
            ("010", 10),
            ("0o17", 15),
            ("0xff", 255),
            ("-3", -3),
            ("1e3", 1000.0),
            (".5", 0.5),
            ("1_000", "1_000"),
            ("0b101", "0b101"),
            ("=", "="),
            ("2027-06-12T10:00:00Z", "2027-06-12T10:00:00Z"),
            ("9" * 5000, "9" * 5000),
        ],
    )
    def test_single_values(self, written, read):
        assert load_header(f"v: {written}\n")["v"] == read

    @pytest.mark.parametrize("line_end", ["\n", "\r\n"])
    @pytest.mark.parametrize("mark", ["", "\ufeff"])
    @pytest.mark.parametrize("space", ["", "  "])
    def test_a_header_is_found_however_the_file_was_saved(self, line_end, mark, space):
        text = f"{mark}---{space}\nid: a\n---{space}\n# T\n".replace("\n", line_end)
        parts = split_note(text)
        assert parts.join() == text
        assert parse_note(text) == ({"id": "a"}, f"# T{line_end}")

    @pytest.mark.parametrize(
        "text",
        ["", "# T\n", "---\nid: a\n", "text\n---\nid: a\n---\n", "----\nid: a\n---\n"],
    )
    def test_no_header(self, text):
        assert parse_note(text) == (None, text)

    def test_an_empty_header_and_a_header_at_the_end_of_the_file(self):
        assert parse_note("---\n---\nbody\n---\nx") == ({}, "body\n---\nx")
        assert parse_note("---\n# only a comment\n---\n") == ({}, "")
        assert parse_note("---\nid: a\n---") == ({"id": "a"}, "")

    @pytest.mark.parametrize(
        "header",
        ["a: [\n", "- a\n", "just text\n", "a: !unknown x\n", "[" * 3000 + "\n"],
    )
    def test_a_broken_header_is_an_error(self, header):
        with pytest.raises(ValueError):
            parse_note(note(header))

    def test_what_postgres_cannot_store_is_replaced(self):
        fields = load_header('a: "x\\0y"\nb: "\\ud83d\\ude00 \\ud800"\n')
        assert fields == {"a": "x\ufffdy", "b": "\U0001f600 \ufffd"}


class TestJson:
    def test_every_value_becomes_json(self):
        fields = load_header(RICH + "far: .inf\n1: one\nwhen: !!timestamp 2027-06-12\n")
        shown = json.loads(json.dumps(header_json(fields), allow_nan=False))
        assert shown["far"] == ".inf"
        assert shown["1"] == "one"
        assert shown["when"] == "2027-06-12"
        assert shown["x-planner"] == {"color": "#ff0000", "slots": [1, 2]}

    def test_no_header_is_an_empty_object(self):
        assert header_json(None) == {}

    def test_a_header_that_explodes_is_refused(self):
        """230 bytes of nested anchors became half a megabyte of JSON."""
        lines = ["a0: &a0 [x, x, x, x, x, x, x, x]"]
        lines += [f"a{i}: &a{i} [{', '.join([f'*a{i - 1}'] * 8)}]" for i in range(1, 7)]
        assert header_json(load_header("\n".join(lines) + "\n")) is None
        assert header_json(load_header("a: &a [*a]\n")) is None
        assert header_json({"a": "x" * 70_000}) is None


class TestOneFieldAndNothingElse:
    @pytest.mark.parametrize("line_end", ["\n", "\r\n"])
    @pytest.mark.parametrize("mark", ["", "\ufeff"])
    @pytest.mark.parametrize(
        ("change", "gone", "new"),
        [
            ({"set": {"status": "active"}}, ["status: proposal"], ["status: active"]),
            (
                {"set": {"title": "It's: a party"}},
                ["title: 'Summer party'   # shown on the board"],
                ["title: 'It''s: a party'   # shown on the board"],
            ),
            ({"set": {"due": "2027-06-13"}}, ["due: 2027-06-12"], ["due: 2027-06-13"]),
            ({"set": {"time": "19:15"}}, ["time: 18:30"], ["time: '19:15'"]),
            ({"set": {"nothing": 5}}, ["nothing:"], ["nothing: 5"]),
            ({"set": {"new": ["a", 1, None]}}, [], ["new: [a, 1, null]"]),
            (
                {"set": {"description": "One line"}},
                ["description: |", "  Two lines", "    of text: yes"],
                ["description: One line"],
            ),
            (
                {"set": {"aliases": ["fest"]}},
                ["aliases:", "- party", "-   sommerfest"],
                ["aliases: [fest]"],
            ),
            ({"remove": ["repeat"]}, ["repeat: no"], []),
            ({"remove": ["nothing"]}, ["nothing:"], []),
            (
                {"remove": ["x-planner"]},
                ["x-planner:", '    color: "#ff0000"', "    slots: [1,  2]"],
                [],
            ),
            (
                {"tags_add": ["New"], "tags_remove": ["party"]},
                ["tags: [ Party,garden ]  # two for now"],
                ["tags: [ garden, new ]  # two for now"],
            ),
            (
                {"tags_add": ["ready"]},
                ["tags: [ Party,garden ]  # two for now"],
                ["tags: [ Party,garden, ready ]  # two for now"],
            ),
        ],
    )
    def test_only_the_named_lines_change(self, change, gone, new, line_end, mark):
        before = (mark + note(RICH)).replace("\n", line_end)
        after = edit_header(before, **change)
        assert lines_changed(before, after) == (gone, new)
        assert after.count("\n") - after.count("\r\n") == (
            0 if line_end == "\r\n" else after.count("\n")
        )
        assert split_note(after).body == split_note(before).body

    @pytest.mark.parametrize(
        "change",
        [
            {},
            {"set": {"status": "proposal", "time": "18:30", "due": "2027-06-12"}},
            {"set": {"aliases": ["party", "sommerfest"], "code": 7}},
            {"remove": ["not-there"]},
            {"tags_add": ["PARTY"], "tags_remove": ["other"]},
        ],
    )
    def test_what_is_already_so_stays_as_it_is_written(self, change):
        assert edit_header(note(RICH), **change) == note(RICH)

    def test_there_and_back_gives_the_same_file(self):
        there = edit_header(note(RICH), set={"status": "active"}, tags_add=["ready"])
        back = edit_header(there, set={"status": "proposal"}, tags_remove=["ready"])
        assert lines_changed(note(RICH), back) == (
            ["tags: [ Party,garden ]  # two for now"],
            ["tags: [ Party, garden ]  # two for now"],
        )


class TestLists:
    BLOCK = "tags:\n  # people\n  - Anna  # first\n  - 'ben'\n# about x\nx: 1\n"

    def test_a_block_list_keeps_its_form(self):
        after = edit_header(note(self.BLOCK), tags_add=["carl"], tags_remove=["ANNA"])
        assert after == note(
            "tags:\n  # people\n  - 'ben'\n  - carl\n# about x\nx: 1\n"
        )

    def test_dashes_without_indent(self):
        after = edit_header(note("tags:\n- a\n- b\nx: 1\n"), tags_add=["c"])
        assert after == note("tags:\n- a\n- b\n- c\nx: 1\n")

    @pytest.mark.parametrize(
        ("header", "after"),
        [
            ("x: 1\n", "x: 1\ntags: [new]\n"),
            ("", "tags: [new]\n"),
            ("tags:\nx: 1\n", "tags: [new]\nx: 1\n"),
            ("tags: []\n", "tags: [new]\n"),
            ("tags: one, two\n", "tags: ['one, two', new]\n"),
            ("tags: # why\n", "tags: [new] # why\n"),
            ("tags: [a,\n  b] # c\n", "tags: [a,\n  b, new] # c\n"),
        ],
    )
    def test_adding_to_whatever_stands_there(self, header, after):
        assert edit_header(note(header), tags_add=["new"]) == note(after)

    def test_the_last_tag_goes(self):
        after = edit_header(note("tags:\n  - a\nx: 1\n"), tags_remove=["a"])
        assert after == note("tags: []\nx: 1\n")


class TestOddButValidHeaders:
    @pytest.mark.parametrize(
        ("header", "after"),
        [
            ('"status": open\n', '"status": done\n'),
            ("? status\n: open\n", "? status\n: done\n"),
            ("status:\n  open\n", "status: done\n"),
            ("status: open\n  still\nx: 1\n", "status: done\nx: 1\n"),
            ("status: # why\n  - a\n  - b\nx: 1\n", "status: done # why\nx: 1\n"),
            ("status:\n- a\n- b\n# about x\nx: 1\n", "status: done\n# about x\nx: 1\n"),
            ("m:\n  status: a\nstatus: b\n", "m:\n  status: a\nstatus: done\n"),
            ("  a: 1\n  status: b\n", "  a: 1\n  status: done\n"),
            ("  a: 1\n", "  a: 1\n  status: done\n"),
            ("status: >-\n  a\n\n  b\n\nx: 1\n", "status: done\n\nx: 1\n"),
            ("a: &t [x]\nb: *t\n", "a: &t [x]\nb: *t\nstatus: done\n"),
            ("a: &a {q: 1}\n<<: *a\n", "a: &a {q: 1}\n<<: *a\nstatus: done\n"),
        ],
    )
    def test_the_value_is_replaced_in_place(self, header, after):
        assert edit_header(note(header), set={"status": "done"}) == note(after)

    @pytest.mark.parametrize(
        "header",
        [
            "status: a\nstatus: b\n",  # which one counts depends on the reader
            "{status: open, x: 1}\n",
            "status: &s open\nb: *s\n",  # b would change with it
            "b: &s open\nstatus: *s\n",
            "status: [\n",
            "- status\n",
        ],
    )
    def test_refused_rather_than_written_anew(self, header):
        with pytest.raises(HeaderError):
            edit_header(note(header), set={"status": "done"})

    def test_another_field_of_a_header_with_anchors_can_go(self):
        header = "a: &t [x]\nb: *t\nc: 1\n"
        assert edit_header(note(header), remove=["b"]) == note("a: &t [x]\nc: 1\n")
        with pytest.raises(HeaderError):
            edit_header(note(header), remove=["a"])


class TestANoteWithoutAHeader:
    @pytest.mark.parametrize("line_end", ["\n", "\r\n"])
    def test_it_gets_one_and_the_text_stays(self, line_end):
        text = "# Title\n\nText\n".replace("\n", line_end)
        after = edit_header(text, set={"status": "done"}, tags_add=["a"])
        header = "---\nstatus: done\ntags: [a]\n---\n".replace("\n", line_end)
        assert after == header + text
        marked = edit_header("\ufeff" + text, set={"status": "done"})
        assert marked.startswith("\ufeff---") and marked.count("\ufeff") == 1

    def test_a_header_that_is_not_closed_is_not_buried_under_another(self):
        with pytest.raises(HeaderError):
            edit_header("---\nid: a\n# T\n", set={"status": "done"})

    def test_nothing_to_say_means_no_header(self):
        assert edit_header("# T\n", remove=["a"], tags_remove=["b"]) == "# T\n"


VALUES = [
    "word",
    "two words",
    "",
    " ",
    "yes",
    "18:30",
    "007",
    "1e3",
    "0o17",
    "2027-06-12",
    "2027-02-31",
    "2027-06-12T18:30:00+02:00",
    "a: b # c",
    "- x",
    "[[a-link|shown]]",
    "C:\\new\\table",
    'say "hi"',
    "it's",
    "line one\nline two\n",
    "tab\there",
    "emoji 🎉 äöü 日本",
    "\u2028 odd break",
    "@at",
    "`tick`",
    "%",
    "null",
    "~",
    "=",
    "<<",
    "x" * 300,
    0,
    -5,
    3.25,
    1e300,
    True,
    None,
    [],
    ["a", "b, c", 3, None, "18:30"],
    {"k": "v", "n": {"list": ["1", 1]}},
]


class TestAnyValue:
    @pytest.mark.parametrize("value", VALUES, ids=repr)
    def test_what_is_written_is_what_is_read(self, value):
        after = edit_header(note(RICH), set={"field": value, "status": value})
        fields, body = parse_note(after)
        assert fields["field"] == value and fields["status"] == value
        assert body == BODY
        assert after.count("\nfield: ") == 1

    @pytest.mark.parametrize(
        "value", [v for v in VALUES if isinstance(v, str) and "2027" not in v], ids=repr
    )
    def test_readers_of_yaml_1_1_get_the_same_text(self, value):
        """Older agent images and many other tools read notes with one."""
        after = edit_header(note(""), set={"field": value})
        assert yaml.safe_load(split_note(after).header) == {"field": value}

    def test_random_headers_and_changes(self):
        """Every untouched field keeps its bytes, whatever stands around it."""
        blocks = [
            "{n}: word\n",
            "{n}: 'quoted: # text'   # a comment\n",
            "{n}: 18:30\n",
            "{n}:\n",
            "{n}:\n- a\n-   b\n",
            "{n}:\n  - a # one\n  # between\n  - b\n",
            "{n}: [a,\n    b ]\n",
            "{n}: |\n  text: a\n\n  more\n\n",
            "{n}: >-\n    folded\n    text\n",
            "{n}: long plain\n  text\n",
            "{n}: {{k: 1, l: [2]}}\n",
            "{n}:\n    k: 1\n    # c\n    l:\n    - 2\n",
            '"{n}": "x\\ty"\n',
            "# a comment above\n{n}: 2027-06-12\n",
            "\n{n}: 007\n",
        ]
        rng = random.Random(20261225)
        for _ in range(1500):
            names = [f"f{i}" for i in range(rng.randint(1, 7))]
            parts = {n: rng.choice(blocks).format(n=n) for n in names}
            line_end = rng.choice(["\n", "\r\n"])
            text = note("".join(parts.values())).replace("\n", line_end)
            target = rng.choice([*names, "added"])
            others = [n for n in names if n != target]
            if rng.random() < 0.3:
                after = edit_header(text, remove=[target])
                assert target not in parse_note(after)[0]
            else:
                value = rng.choice(VALUES)
                after = edit_header(text, set={target: value})
                assert parse_note(after)[0][target] == value
            kept = split_note(after)
            assert kept.body == split_note(text).body
            position = 0
            for name in others:
                block = parts[name].replace("\n", line_end).rstrip()
                position = kept.header.index(block, position) + len(block)
