"""The index of the attached knowledge bases (agent.core.knowledge_index)."""

import uuid
from types import SimpleNamespace

import pytest
from langchain_core.messages import AIMessage, HumanMessage

from agent.core.context_injection import ContextSources, plan_context_entries
from agent.core.knowledge_index import (
    INDEX_MAX_LINE_CHARS,
    KnowledgeIndex,
    conversation_knowledge_index,
    knowledge_index_enabled,
    render_knowledge_index,
)
from agent.services.knowledge.bindings import KnowledgeBinding
from shared.runtime.core.context_entries import entry_body, entry_kind, entry_meta
from shared.runtime.core.loader import (
    _parse_knowledge_injection_config,
    project_notes_system_floor,
)

ON = SimpleNamespace(knowledge_injection=SimpleNamespace(enabled=True, index=True))
OFF = SimpleNamespace(knowledge_injection=SimpleNamespace(enabled=True, index=False))
TOOLS = ["kb_read", "kb_search"]


def binding(alias="project", kind="native"):
    return KnowledgeBinding(
        kb_id=uuid.uuid5(uuid.NAMESPACE_DNS, alias),
        alias=alias,
        name=alias.title(),
        kind=kind,
        writable=kind == "native",
    )


def note(number, description="what it says", title=None):
    return {
        "id": f"note-{number}",
        "title": title or f"Note {number}",
        "description": description,
    }


def base(notes, alias="project", total=None):
    return {
        "binding": binding(alias),
        "notes": notes,
        "total": len(notes) if total is None else total,
    }


class Store:
    def __init__(self, notes=(), error=None):
        self.notes, self.error, self.reads = list(notes), error, 0

    async def list_note_index(self, kb_id):
        self.reads += 1
        if self.error:
            raise self.error
        return self.notes, len(self.notes)


class TestRender:
    def test_a_line_names_the_note_the_way_kb_read_takes_it(self):
        text = render_knowledge_index([base([note(1)])])
        assert "## Project (1 notes)\n- note-1: what it says" in text

    def test_a_title_that_says_more_than_the_id_is_shown(self):
        text = render_knowledge_index([base([note(1, title="Why we use DuckDB")])])
        assert "- note-1: Why we use DuckDB — what it says" in text

    def test_no_notes_no_index(self):
        assert render_knowledge_index([base([]), base([], "other")]) == ""

    def test_a_long_or_broken_description_stays_one_short_line(self):
        text = render_knowledge_index([base([note(1, "first\nsecond " + "x" * 900)])])
        line = next(x for x in text.splitlines() if x.startswith("- "))
        assert "first second" in line and line.endswith("…")
        assert len(line) <= INDEX_MAX_LINE_CHARS

    def test_a_description_that_repeats_the_title_is_not_said_twice(self):
        text = render_knowledge_index([base([note(1, "Note 1 is about ports")])])
        assert "- note-1: Note 1 is about ports" in text

    def test_what_does_not_fit_is_counted(self):
        text = render_knowledge_index(
            [base([note(i) for i in range(100)], total=500)], max_chars=1000
        )
        shown = sum(x.startswith("- ") for x in text.splitlines())
        assert 0 < shown < 100
        assert f"and {500 - shown} more notes" in text
        assert "- note-0:" in text

    def test_a_small_knowledge_base_leaves_its_room_to_a_big_one(self):
        small, big = base([note(1)], "small"), base([note(i) for i in range(99)], "big")
        text = render_knowledge_index([big, small], max_chars=2000)
        assert "- small:note-1:" in text
        assert text.count("- big:") > 30
        assert text.index("## Big") < text.index("## Small")


class TestLoad:
    context = SimpleNamespace(knowledge_bindings=[binding()])

    async def load(self, store, config=ON, tools=TOOLS, context=None):
        return await conversation_knowledge_index(
            store, context or self.context, config=config, tool_names=tools
        )

    @pytest.mark.asyncio
    async def test_reads_the_attached_knowledge_bases(self):
        index = await self.load(Store([note(1)]))
        assert "- note-1: " in index.text
        assert index.handles == {"note-1"} and index.complete

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "change",
        [
            {"config": OFF},
            {"tools": ["kb_search"]},
            {"tools": None},
        ],
    )
    async def test_without_the_switch_or_the_tool_nothing_is_read(self, change):
        store = Store([note(1)])
        assert await self.load(store, **change) is None
        assert store.reads == 0

    @pytest.mark.asyncio
    async def test_without_a_knowledge_base_the_index_is_empty(self):
        none = SimpleNamespace(knowledge_bindings=[])
        assert await self.load(Store([note(1)]), context=none) == KnowledgeIndex()

    @pytest.mark.asyncio
    async def test_a_failed_read_costs_the_index_only(self):
        assert await self.load(Store(error=RuntimeError("down"))) is None


def index_of(*notes, total=None):
    bases = [base(list(notes), total=total)]
    return KnowledgeIndex(
        render_knowledge_index(bases),
        frozenset(n["id"] for n in notes),
        complete=total is None,
    )


class TestKeptCurrent:
    """The whole list once, then the lines that changed."""

    @staticmethod
    def turn(history, index):
        """One turn: what is added to the history, then an answer."""
        history.append(HumanMessage(content="next"))
        entries = plan_context_entries(
            history, ContextSources(knowledge_index=index), model=None, max_memories=5
        ).entries
        history += [*entries, AIMessage(content="done")]
        assert len(entries) <= 1
        return entry_body(entries[0]) if entries else ""

    def test_an_unchanged_list_is_given_once(self):
        history = []
        assert "- note-1: " in self.turn(history, index_of(note(1)))
        assert self.turn(history, index_of(note(1))) == ""

    def test_a_session_taken_up_again_learns_what_changed_meanwhile(self):
        many = [note(n) for n in range(1, 9)]
        history = []
        self.turn(history, index_of(*many))
        later = [note(9, "a new subject"), note(2, "moved to May"), *many[2:]]
        told = self.turn(history, index_of(*later))
        assert [entry_kind(m) for m in history if entry_kind(m)] == [
            "knowledge_index",
            "knowledge_index",
        ]
        changed, gone = told.split("No longer in force")
        assert "- note-9: a new subject" in changed
        assert "moved to May" in changed and "note-3" not in told
        assert "- note-1" in gone and "note-2" not in gone
        # Told once: the next turn has nothing to add.
        assert self.turn(history, index_of(*later)) == ""

    def test_a_note_that_comes_back_is_listed_again(self):
        many = [note(n) for n in range(1, 9)]
        history = []
        self.turn(history, index_of(*many))
        assert "- note-1" in self.turn(history, index_of(*many[1:]))
        assert "- note-1: " in self.turn(history, index_of(*many))

    def test_changes_that_outgrow_the_list_bring_the_whole_list(self):
        history = []
        self.turn(history, index_of(note(1)))
        for version in range(9):
            told = self.turn(history, index_of(note(1, f"version {version}")))
            assert f"version {version}" in told
        sections = [entry_meta(m)["section"] for m in history if entry_kind(m)]
        assert sections.count("knowledge_index") > 1
        assert "replaces the earlier one" in "".join(
            entry_body(m) for m in history if entry_kind(m)
        )

    def test_the_last_note_goes(self):
        history = []
        self.turn(history, index_of(note(1)))
        assert "- note-1" in self.turn(history, KnowledgeIndex())
        assert self.turn(history, KnowledgeIndex()) == ""

    def test_a_note_without_room_in_the_list_is_not_reported_as_gone(self):
        history = []
        self.turn(history, index_of(note(1), note(2)))
        shorter = index_of(note(1))
        no_room = KnowledgeIndex(shorter.text, frozenset({"note-1", "note-2"}))
        assert self.turn(history, no_room) == ""
        # More notes than were read: nothing is known about the others.
        assert self.turn(history, index_of(note(1), total=900)) == ""

    def test_a_failed_read_leaves_the_list_as_it_is(self):
        history = []
        self.turn(history, index_of(note(1)))
        assert self.turn(history, None) == ""

    def test_after_a_compaction_the_whole_list_of_now(self):
        history = []
        self.turn(history, index_of(note(1)))
        compacted = [HumanMessage(content="[summary] earlier work")]
        told = self.turn(compacted, index_of(note(1), note(2)))
        assert "- note-1: " in told and "- note-2: " in told


class TestSwitch:
    def test_only_an_explicit_true(self):
        for section in (None, {}, {"index": "yes"}, {"enabled": True}):
            assert _parse_knowledge_injection_config(section).index is False
        assert _parse_knowledge_injection_config({"index": True}).index is True

    def test_a_config_without_the_section(self):
        assert not knowledge_index_enabled(SimpleNamespace(), TOOLS)


class TestSaveRules:
    """What to write into the notes; it goes with the index and the tools."""

    TOOLS = ["kb_read", "kb_write", "kb_update"]

    def test_only_with_the_index_and_the_tools_that_write(self):
        assert project_notes_system_floor(ON, self.TOOLS).startswith(
            "## The project's notes"
        )
        assert project_notes_system_floor(OFF, self.TOOLS) == ""
        assert project_notes_system_floor(ON, ["kb_read", "kb_search"]) == ""
        assert project_notes_system_floor(ON, None) == ""

    def test_the_user_wide_preferences_go_to_the_notes_about_the_user(self):
        alone = project_notes_system_floor(ON, self.TOOLS)
        assert "exactly like that" in alone and "memory_add" not in alone
        both = project_notes_system_floor(ON, [*self.TOOLS, "memory_add"])
        assert "your notes about them (memory_add)" in both
        assert "exactly like that" not in both
        assert "{preferences}" not in alone + both

    @pytest.mark.parametrize("tools", [TOOLS, [*TOOLS, "memory_add"]])
    def test_a_talk_with_an_officer_keeps_facts_about_the_user_out(self, tools):
        """There memory_add writes the officer's file, which the project reads."""
        text = project_notes_system_floor(ON, tools, officer_talk=True)
        assert "memory_add" not in text and "your notes about them" not in text
        assert "holds for the user everywhere is not saved in this conversation" in text
        assert "{preferences}" not in text
