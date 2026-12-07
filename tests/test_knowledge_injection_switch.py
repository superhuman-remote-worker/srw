"""The knowledge-base feed has a switch, ``knowledge_injection.enabled``: off
for jobs, on for Sessions, as memory is.

The feed is the read of the attached knowledge bases that puts up to five
notes into the context before a job's model call or a Session's turn
(``agent.core.knowledge_injection.retrieve_bound_knowledge``). Owner decision
2026-12-07: jobs get nothing fed by default, like memory since 2026-11-29; the
model searches with the ``kb_*`` tools instead. A job turns the feed back on
with ``knowledge_injection.enabled: true`` in its config override. A config
frozen before the key existed keeps the feed (the dataclass default), as those
jobs ran with it. Issue:
knowledge-base/knowledge/issues/bound_knowledge_notes_are_injected_with_no_switch_even_with_memory_off.md
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage

from shared.runtime.core.loader import (
    KnowledgeInjectionConfig,
    OfficerConfig,
    get_system_prompt,
    load_agent_config,
    load_agent_config_from_dict,
    load_config_from_resolved,
    serialize_resolved_config,
)
from shared.runtime.services.knowledge_store import KnowledgeRecord
from tests._kb_context import attached_project_bindings
from tests.test_execute_prepared_layout import (
    CapturingLLM,
    FakeContextMgr,
    RecordingManager,
    _make_node,
    _run,
    _state,
    make_payload,
)

REPO = Path(__file__).resolve().parents[1]
EXPERTS = sorted(
    p.parent.name for p in (REPO / "config" / "experts").glob("*/config.yaml")
)
PROJECT = str(UUID(int=42))
INJECTED_LINE = "Injected every LLM call as transient messages."


def _expert(name: str, role: str):
    return load_agent_config(
        str(REPO / "config" / "experts" / name / "config.yaml"), role=role
    )


def _note() -> KnowledgeRecord:
    return KnowledgeRecord(
        note_id="release",
        project_id=UUID(PROJECT),
        title="Release process",
        note_type="process",
        content="Tag, then build.",
    )


def _store() -> MagicMock:
    store = MagicMock()
    store.embedding_service.model = "test-embed"
    store.embedding_service.expected_dimensions = 16
    store.search_chunks = AsyncMock(return_value=[_note()])
    store.hybrid_search = AsyncMock(return_value=[])
    store.get_watermark = AsyncMock(return_value=None)
    store.get_charter_note = AsyncMock(return_value=None)
    return store


# ---------------------------------------------------------------------------
# The defaults
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("expert", EXPERTS)
def test_every_bundled_expert_has_the_feed_off_as_a_job(expert):
    assert _expert(expert, "worker").knowledge_injection.enabled is False, expert


@pytest.mark.parametrize("expert", ["assistant", "general-worker"])
def test_the_same_expert_keeps_the_feed_in_a_session(expert):
    assert _expert(expert, "session").knowledge_injection.enabled is True


def test_a_config_without_the_key_keeps_the_feed():
    # Configs frozen before the key existed ran with the feed.
    config = load_agent_config_from_dict({"agent_id": "a", "display_name": "A"})
    assert config.knowledge_injection.enabled is True


def test_the_switch_survives_the_frozen_config_round_trip():
    config = _expert("general-worker", "worker")
    frozen = serialize_resolved_config(config)
    assert load_config_from_resolved(frozen).knowledge_injection.enabled is False


def test_a_job_override_turns_the_feed_back_on():
    config = load_agent_config_from_dict(
        {"agent_id": "a", "display_name": "A", "knowledge_injection": {"enabled": True}}
    )
    assert config.knowledge_injection.enabled is True


# ---------------------------------------------------------------------------
# A job's model call
# ---------------------------------------------------------------------------


@pytest.fixture
def job_env(tmp_path):
    from agent.core.workspace import WorkspaceManager
    from agent.managers import TodoManager
    from agent.tools.context import ToolContext
    from tests._fs_backend import FilesystemTestBackend

    ws = WorkspaceManager(
        job_id="feed-job", base_path=tmp_path, backend=FilesystemTestBackend(tmp_path)
    )
    ws.initialize()
    todo = TodoManager(ws)
    todo.add("Do the task")
    ctx = ToolContext(workspace_manager=ws)
    ctx.recall_store = AsyncMock()
    ctx.knowledge_store = _store()
    ctx.project_id = PROJECT
    ctx.knowledge_bindings = attached_project_bindings(PROJECT, None)
    return {
        "config": _expert("general-worker", "worker"),
        "workspace": ws,
        "todo": todo,
        "ctx": ctx,
        "context": FakeContextMgr(),
        "service": RecordingManager(make_payload(memories=(), notes=())),
    }


@pytest.mark.asyncio
async def test_a_job_with_the_feed_off_reads_no_knowledge_before_its_model_call(
    job_env,
):
    assert job_env["config"].knowledge_injection.enabled is False
    node = _make_node(job_env, CapturingLLM())

    await _run(node, _state())

    job_env["ctx"].knowledge_store.search_chunks.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_job_with_the_feed_on_reads_its_knowledge_bases(job_env):
    job_env["config"].knowledge_injection = KnowledgeInjectionConfig(enabled=True)
    node = _make_node(job_env, CapturingLLM())

    await _run(node, _state())

    job_env["ctx"].knowledge_store.search_chunks.assert_awaited()


# ---------------------------------------------------------------------------
# A Session's turn
# ---------------------------------------------------------------------------


async def _session_turn(knowledge_injection):
    from agent.persistent_graph import PersistentLoopCallbacks, _execute_turn

    config = MagicMock()
    config.extra = {}
    config.llm.model = None
    config.memory.query = None
    config.context_management.max_summary_length = 10_000
    config.officer = OfficerConfig()
    if knowledge_injection is not None:
        config.knowledge_injection = knowledge_injection

    store = _store()
    tool_context = MagicMock()
    tool_context.knowledge_bindings = attached_project_bindings(PROJECT, None)
    tool_context.citation_engine = None
    tool_context.subagent_runtime = None
    tool_context.consume_freeze_request.return_value = None

    context_manager = AsyncMock()
    context_manager.should_summarize = MagicMock(return_value=False)
    context_manager.record_main_request = MagicMock()
    context_manager.ensure_within_limits = AsyncMock(
        side_effect=lambda messages, *_args, **_kwargs: messages
    )

    async def _astream(_provider_input, **_kwargs):
        yield AIMessage(content="done")

    llm = MagicMock()
    llm.reasoning = None
    llm.astream = _astream
    callbacks = PersistentLoopCallbacks(
        get_user_input=AsyncMock(),
        on_token=AsyncMock(),
        on_thinking=AsyncMock(),
        on_tool_start=AsyncMock(),
        on_tool_result=AsyncMock(),
        permission_check=AsyncMock(return_value=True),
        on_turn_start=AsyncMock(),
        on_turn_complete=AsyncMock(),
        on_error=AsyncMock(),
        check_interrupt=MagicMock(return_value=False),
        persist_message=AsyncMock(return_value=True),
    )
    result = await _execute_turn(
        llm_with_tools=llm,
        tool_map={},
        context_manager=context_manager,
        messages=[SystemMessage(content="sys"), HumanMessage(content="hello")],
        callbacks=callbacks,
        llm_timeout=600,
        auxiliary_llm=None,
        config=config,
        knowledge_store=store,
        project_id=PROJECT,
        tool_context=tool_context,
    )
    assert result.error is None
    return store


@pytest.mark.asyncio
async def test_a_session_with_the_feed_off_reads_no_knowledge():
    store = await _session_turn(KnowledgeInjectionConfig(enabled=False))
    store.search_chunks.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_session_with_the_feed_on_reads_its_knowledge_bases():
    store = await _session_turn(KnowledgeInjectionConfig(enabled=True))
    store.search_chunks.assert_awaited()


# ---------------------------------------------------------------------------
# What the worker's system prompt says about it
# ---------------------------------------------------------------------------

_KB_TOOLS = ["kb_write", "kb_search", "kb_update"]


def test_the_worker_prompt_does_not_promise_a_feed_that_is_off():
    config = _expert("general-worker", "worker")
    prompt = get_system_prompt(config, tool_names=_KB_TOOLS)
    assert "Knowledge base — Persistent notes" in prompt
    assert INJECTED_LINE not in prompt


def test_the_worker_prompt_names_the_feed_when_a_job_turns_it_on():
    config = _expert("general-worker", "worker")
    config.knowledge_injection = KnowledgeInjectionConfig(enabled=True)
    prompt = get_system_prompt(config, tool_names=_KB_TOOLS)
    assert INJECTED_LINE in prompt
