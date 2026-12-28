"""A change is applied to the file as it is now, and leaves the rest alone.

``shared.runtime.knowledge.note_changes`` (knowledge base API, WP1).
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from shared.runtime.knowledge.note_changes import (
    NoteChange,
    apply_note_change,
    reserved_fields_in,
    split_relationships,
)
from shared.runtime.knowledge.note_header import HeaderError, parse_note, split_note

NOW = datetime(2027, 1, 2, 3, 4, 5, tzinfo=timezone.utc)

#: A task of an outside application, with everything SRW does not know.
TASK = """\
---
# made by the planner
id: water-plants
title: Water the plants
type: task
status: proposal
time: 18:30
person: anna
tags: [Garden, home]
updated: 2026-12-24
---

- [ ] Front
- [ ] Back
"""


def apply(text: str = TASK, **change) -> str:
    return apply_note_change(text, NoteChange(**change), now=NOW)


def changed_lines(before: str, after: str) -> tuple[list[str], list[str]]:
    old, new = before.splitlines(), after.splitlines()
    return [x for x in old if x not in new], [x for x in new if x not in old]


STAMP = (["updated: 2026-12-24"], ["updated: 2027-01-02"])


class TestHeaderOnly:
    def test_a_status_changes_its_line_and_the_date_in_its_own_form(self):
        gone, new = changed_lines(TASK, apply(fields={"status": "resolved"}))
        assert gone == ["status: proposal", *STAMP[0]]
        assert new == ["status: resolved", *STAMP[1]]

    def test_nothing_new_means_the_same_file(self):
        assert apply(fields={"status": "proposal"}, tags_add=("home",)) == TASK
        assert apply() == TASK

    def test_own_fields_come_and_go(self):
        after = apply(fields={"person": None, "due": "2027-06-12"})
        gone, new = changed_lines(TASK, after)
        assert gone == ["person: anna", *STAMP[0]]
        assert new == [STAMP[1][0], "due: 2027-06-12"]

    def test_a_point_in_time_stays_one_and_modified_counts_before_updated(self):
        text = "---\nmodified: 2026-12-24T10:00:00+00:00\nupdated: 2026-12-24\n---\nx\n"
        after = apply(text, tags_add=("a",))
        assert "modified: 2027-01-02T03:04:05+00:00\n" in after
        assert "updated: 2026-12-24\n" in after

    def test_no_date_is_added_to_a_file_without_one(self):
        after = apply("---\nid: a\n---\nx\n", fields={"status": "active"})
        assert after == "---\nid: a\nstatus: active\n---\nx\n"

    def test_a_note_without_a_header_keeps_its_text(self):
        after = apply("# Title\n\nText\n", fields={"status": "archived"})
        assert after == "---\nstatus: archived\n---\n# Title\n\nText\n"

    def test_a_header_that_names_a_field_twice_is_refused(self):
        with pytest.raises(HeaderError):
            apply("---\nstatus: a\nstatus: b\n---\n", fields={"status": "c"})


class TestReady:
    TICKET = "---\nid: t\ntags: [category:executor]\n---\n# T\n"
    STAMPED = "ready_at: 2027-01-02T03:04:05+00:00"

    def test_ready_at_comes_and_goes_with_the_tag(self):
        ready = apply(self.TICKET, tags_add=("ready",))
        assert "tags: [category:executor, ready]" in ready and self.STAMPED in ready
        assert apply(ready, tags_remove=("ready",)) == self.TICKET

    def test_a_ready_ticket_keeps_its_time_unless_it_is_released_again(self):
        text = self.TICKET.replace("executor]", "executor, ready]\nready_at: '2026'")
        assert "ready_at: '2026'" in apply(text, tags_add=("ready", "x"))
        assert self.STAMPED in apply(text, tags_add=("ready",), release_again=True)

    def test_a_change_without_tags_does_not_touch_it(self):
        text = "---\nready_at: '2026'\n---\nx\n"
        assert "ready_at: '2026'" in apply(text, append="y", fields={"a": 1})


class TestText:
    def test_append_leaves_the_header_and_the_text_above(self):
        after = apply(append="- [ ] Balcony")
        assert after == TASK.replace(*STAMP[0], *STAMP[1]) + "\n- [ ] Balcony\n"

    def test_a_new_text_keeps_the_heading_and_the_links(self):
        text = (
            "---\nid: a\n---\n\n# Auth\n\nOld.\n\n## Relationships\n"
            "**DEPENDS_ON:** [b](b.md)\n"
        )
        after = apply(
            text, content="New.", links=({"type": "SUPPORTS", "target": "c"},)
        )
        assert after == (
            "---\nid: a\n---\n\n# Auth\n\nNew.\n\n## Relationships\n"
            "**DEPENDS_ON:** [b](b.md)\n**SUPPORTS:** [c](c.md)\n"
        )

    def test_a_new_text_can_bring_its_own_heading(self):
        after = apply("---\nid: a\n---\n# Old\n\nx\n", content="# New\n\ny")
        assert after == "---\nid: a\n---\n# New\n\ny\n"

    def test_a_note_titled_in_its_header_gets_no_second_title(self):
        assert parse_note(apply(content="Only text."))[1] == "\nOnly text.\n"

    def test_append_lands_before_a_single_links_block(self):
        text = "# A\n\nx\n\n## Relationships\n**REFERENCES:** [b](b.md)\n"
        after = apply(text, append="y")
        assert after == (
            "# A\n\nx\n\ny\n\n## Relationships\n**REFERENCES:** [b](b.md)\n"
        )

    def test_append_keeps_a_renamed_relationships_label_and_encoded_path(self):
        block = "## Relationships\n**REFERENCES:** [soup](../food/Pea%20soup.md), [sale](50%25.md)\n"
        text = "# Menu\n\n" + block
        _, links = split_relationships(text)
        assert [link["target"] for link in links] == ["../food/Pea soup", "50%"]
        assert apply(text, append="Bread") == "# Menu\n\nBread\n\n" + block

    def test_windows_line_ends_stay_everywhere(self):
        text = TASK.replace("\n", "\r\n")
        after = apply(
            text, append="one\ntwo", links=({"target": "b"},), tags_add=("new",)
        )
        assert "\n" not in after.replace("\r\n", "")
        assert after.endswith(
            "two\r\n\r\n## Relationships\r\n**REFERENCES:** [b](b.md)\r\n"
        )
        assert split_note(after).header.count("\r\n") == split_note(text).header.count(
            "\r\n"
        )

    def test_a_derived_description_follows_the_text_and_an_own_one_stays(self):
        derived = "---\ndescription: Old one.\n---\n# T\n\nOld one. More.\n"
        assert "description: New one.\n" in apply(derived, content="New one. Rest.")
        own = derived.replace("description: Old one.", "description: Why it is so")
        assert "description: Why it is so\n" in apply(own, content="New one. Rest.")
        none = "---\nid: a\n---\n# T\n\nOld one.\n"
        assert "description" not in apply(none, content="New one.")


class TestWire:
    def test_a_change_survives_the_way_to_the_orchestrator(self):
        change = NoteChange(
            content="",
            links=({"type": "SUPPORTS", "target": "b"},),
            fields={"due": None, "n": 0},
            tags_add=("a",),
        )
        assert NoteChange.from_json(change.to_json()) == change
        assert change.touches_text and not NoteChange(fields={"a": 1}).touches_text

    def test_the_ledgers_older_rows_are_understood(self):
        row = {"status": "resolved", "add_tags": ["a"], "remove_tags": [], "path": "x"}
        assert NoteChange.from_json(row) == NoteChange(
            fields={"status": "resolved"}, tags_add=("a",)
        )

    def test_fields_with_a_meaning_are_named(self):
        properties = {"due": 1, "Tags": ["ready"], "ready_at": "x", "priority": "low"}
        assert reserved_fields_in(properties) == ["Tags", "ready_at"]
