"""The index of the attached knowledge bases (agent.core.knowledge_index)."""

import uuid
from types import SimpleNamespace

import pytest
from langchain_core.messages import AIMessage, HumanMessage

from agent.core.context_injection import ContextSources, plan_context_entries
from agent.core.knowledge_index import (
    INDEX_MAX_LINE_CHARS,
    conversation_knowledge_index,
    knowledge_index_enabled,
    render_knowledge_index,
)
from agent.services.knowledge.bindings import KnowledgeBinding
from shared.runtime.core.context_entries import entry_body, entry_kind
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

    async def load(self, store, messages=(), config=ON, tools=TOOLS, context=None):
        return await conversation_knowledge_index(
            store, context or self.context, messages, config=config, tool_names=tools
        )

    @pytest.mark.asyncio
    async def test_reads_the_attached_knowledge_bases(self):
        assert "note-1" in await self.load(Store([note(1)]))

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "change",
        [
            {"config": OFF},
            {"tools": ["kb_search"]},
            {"tools": None},
            {"context": SimpleNamespace(knowledge_bindings=[])},
        ],
    )
    async def test_without_the_switch_the_tool_or_a_base_nothing_is_read(self, change):
        store = Store([note(1)])
        assert await self.load(store, **change) == ""
        assert store.reads == 0

    @pytest.mark.asyncio
    async def test_a_failed_read_costs_the_index_only(self):
        assert await self.load(Store(error=RuntimeError("down"))) == ""

    @pytest.mark.asyncio
    async def test_once_per_conversation_and_again_after_a_compaction(self):
        def plan(messages, text):
            sources = ContextSources(knowledge_index=text)
            return plan_context_entries(
                messages, sources, model=None, max_memories=5
            ).entries

        store = Store([note(1)])
        history = [HumanMessage(content="hello")]
        first = plan(history, await self.load(store, history))
        assert [entry_kind(e) for e in first] == ["knowledge_index"]
        history += [*first, AIMessage(content="hi"), HumanMessage(content="next")]

        store.notes.append(note(2))
        held = await self.load(store, history)
        assert store.reads == 1
        assert plan(history, held) == []
        # A compaction in this turn: the text the conversation had.
        compacted = [HumanMessage(content="[summary] earlier work")]
        again = plan(compacted, held)
        assert entry_body(again[0]) == entry_body(first[0])
        # A turn that starts after it: today's notes.
        assert "note-2" in await self.load(store, compacted)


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
