"""One chat/aux model can run a job or Session, including a KB and citations."""

import os
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import UUID

import httpx
import pytest

from agent.agent import UniversalAgent, export_job_env_keys
from agent.api.persistent_session import MemoryUnavailableError, PersistentSession
from agent.api.session_attach import apply_session_embedding_env
from agent.api.turn_executor import attach_fingerprint
from agent.citation_engine.engine import CitationEngine
from agent.core.knowledge_injection import knowledge_injection_enabled
from agent.core.workspace import WorkspaceManager
from agent.managers import TodoManager
from agent.services.knowledge.bindings import KnowledgeBinding
from agent.services.knowledge.ingestion import KnowledgeVerdictService, gate_candidate
from agent.services.memory import AssembleRequest
from agent.services.memory.plugins.legacy import KbNotesRetriever
from shared.runtime.citation_engine.models import CitationContext
from shared.runtime.core.loader import AgentConfig, get_all_tool_names
from shared.runtime.core.model_availability import apply_memory_availability
from shared.runtime.services import embedding_service as embeddings
from shared.runtime.services.knowledge_store import KnowledgeStore
from tests._fs_backend import FilesystemTestBackend

JOB = "00000000-0000-0000-0000-0000000000a1"
CHAT_ONLY = {
    "SRW_EMBEDDING_AVAILABLE": "0",
    "SRW_RERANK_AVAILABLE": "0",
    "SRW_KB_EMBEDDING_AVAILABLE": "0",
}
FULL = {
    "SRW_EMBEDDING_AVAILABLE": "1",
    "SRW_RERANK_AVAILABLE": "1",
    "SRW_KB_EMBEDDING_AVAILABLE": "1",
    "EMBEDDING_MODEL": "tenant-memory",
    "EMBEDDING_BASE_URL": "https://memory.test/v1",
    "EMBEDDING_API_KEY": "tenant-key",
    "RERANK_MODEL": "tenant-rerank",
    "RERANK_BASE_URL": "https://rerank.test/v1",
    "RERANK_API_KEY": "rerank-key",
    "KB_EMBEDDING_MODEL": "central-kb",
    "KB_EMBEDDING_BASE_URL": "https://kb.test/v1",
    "KB_EMBEDDING_API_KEY": "kb-key",
}
KB = KnowledgeBinding(UUID(JOB), "notes", "Notes", "datasource", False)


@pytest.fixture(autouse=True)
def isolated_process():
    with patch.dict(os.environ, OPENAI_API_KEY="chat-key"):
        apply_session_embedding_env(None)
        try:
            yield
        finally:
            apply_session_embedding_env(None)


@pytest.fixture
def no_vector_client(monkeypatch):
    def fail(*args, **kwargs):
        pytest.fail("A chat-only dispatch must never construct an embedding client")

    monkeypatch.setattr(embeddings, "EmbeddingService", fail)


@pytest.fixture
def config():
    cfg = AgentConfig(agent_id="trial", display_name="Trial")
    cfg.memory.enabled = cfg.memory.manager_enabled = True
    cfg.memory.pipeline.extensions = ["memory_search"]
    cfg.memory.pipeline.retrievers = ["recall_hybrid"]
    cfg.memory.pipeline.scorers = ["reranker"]
    cfg.tools.memory = ["memory_search"]
    cfg.knowledge_injection.enabled = True
    assert "memory_search" in get_all_tool_names(cfg)
    return cfg


@pytest.fixture
def workspace(tmp_path):
    ws = WorkspaceManager(
        job_id=JOB, base_path=tmp_path, backend=FilesystemTestBackend(tmp_path)
    )
    ws.initialize()
    return ws


@pytest.mark.parametrize(
    ("embedding", "rerank", "active"),
    [("0", "0", False), ("0", "1", False), ("1", "0", False), ("1", "1", True)],
)
def test_memory_and_its_tool_require_both_roles(config, embedding, rerank, active):
    apply_memory_availability(
        config.memory,
        {
            "SRW_EMBEDDING_AVAILABLE": embedding,
            "SRW_RERANK_AVAILABLE": rerank,
        },
    )
    assert config.memory.enabled is active
    assert config.memory.manager_enabled is active
    assert ("memory_search" in get_all_tool_names(config)) is active


def test_keep_opt_out_and_legacy_dispatched_profiles(config):
    apply_memory_availability(config.memory, {})
    assert "memory_search" in get_all_tool_names(config)
    config.memory.enabled = False
    apply_memory_availability(config.memory, FULL)
    assert not config.memory.enabled


async def setup_session(config, workspace, vector_conn=None):
    session = PersistentSession(thread_id=JOB, config=config, knowledge_bindings=[KB])
    session.workspace_manager = workspace
    with (
        patch.object(session, "_setup_workspace"),
        patch.object(session, "_seed_workspace_baseline_commit"),
        patch.object(session, "_setup_shell_manager"),
        patch.object(session, "_bind_tools"),
        patch.object(session, "_setup_context_manager"),
        patch(
            "agent.api.persistent_session.get_phase_system_prompt",
            return_value="system",
        ),
    ):
        await session.setup(llm=MagicMock(), vector_conn=vector_conn)
    return session


@pytest.mark.asyncio
async def test_session_keeps_kb_text_tools_without_automatic_injection(
    config, workspace, no_vector_client
):
    apply_session_embedding_env(CHAT_ONLY)
    config.tools.knowledge = ["kb_search"]
    db = MagicMock()
    conn = db.acquire.return_value.__aenter__.return_value
    conn.transaction = MagicMock()
    conn.execute = AsyncMock()
    conn.fetch = AsyncMock(return_value=[])
    session = await setup_session(config, workspace, db)
    assert session.recall_store is None
    assert session.memory_service is None
    names = {t.name for t in session.tools}
    assert "memory_search" not in names
    assert "kb_search" in names
    assert session.knowledge_store.embedding_service is None
    results = await session.knowledge_store.search_chunks(
        kb_ids=[KB.kb_id], query="plan"
    )
    assert results.lexical_fallback
    assert not knowledge_injection_enabled(session.config)
    assert config.memory.enabled and config.memory.manager_enabled


@pytest.mark.asyncio
async def test_session_missing_required_reranker_is_a_setup_error(config, workspace):
    config.memory.required = True
    apply_session_embedding_env({**FULL, "SRW_RERANK_AVAILABLE": "0"})
    with pytest.raises(MemoryUnavailableError, match="rerank"):
        await setup_session(config, workspace)


@pytest.mark.asyncio
@pytest.mark.parametrize("required", [False, True])
async def test_worker_disables_memory_before_tool_binding(
    config, workspace, required, no_vector_client
):
    config.memory.required = required
    export_job_env_keys(CHAT_ONLY)
    agent = UniversalAgent(config)
    agent._current_job_id = JOB
    agent._job_metadata = {}
    agent._workspace_manager = workspace
    agent._todo_manager = TodoManager(workspace)
    agent._llm = MagicMock()
    with (
        patch.object(agent, "_install_subagent_runtime"),
        patch.object(agent, "_deploy_instruction_files"),
    ):
        await agent._setup_job_tools()
    agent._doc_registration_task.cancel()
    assert "memory_search" not in {t.name for t in agent._tools}
    assert agent._tool_context.recall_store is None
    assert not agent.config.memory.manager_enabled
    assert agent._memory_degraded is required
    assert agent.config.memory.required is required
    assert config.memory.enabled and config.memory.manager_enabled


@pytest.mark.parametrize("apply", [export_job_env_keys, apply_session_embedding_env])
def test_attached_notes_get_text_store_without_system_model_even_if_user_has_one(
    config, apply
):
    apply({**FULL, "SRW_KB_EMBEDDING_AVAILABLE": "0"})
    agent = UniversalAgent(config)
    agent.vector_conn = MagicMock()
    context = MagicMock(knowledge_bindings=[KB])
    agent._setup_job_knowledge(context, None)
    assert context.knowledge_store.embedding_service is None
    session = PersistentSession(thread_id=JOB, config=config, knowledge_bindings=[KB])
    config.memory.enabled = config.memory.manager_enabled = False
    session._setup_memory(None, agent.vector_conn)
    assert session.knowledge_store.embedding_service is None
    assert embeddings.get_embedding_service().model == "tenant-memory"


@pytest.mark.asyncio
async def test_citation_registration_and_keyword_search(no_vector_client):
    apply_session_embedding_env(CHAT_ONLY)
    db = MagicMock()
    db.fetchrow = AsyncMock(return_value=None)
    db.fetchval = AsyncMock(return_value=41)
    db.execute = AsyncMock()
    engine = CitationEngine(db, CitationContext(session_id=JOB, agent_id="trial"))
    source = await engine.add_custom_source("source", "a text passage")
    assert source.id == 41
    assert source.content == "a text passage"
    conn = db.acquire.return_value.__aenter__.return_value
    conn.fetch = AsyncMock(
        return_value=[
            {
                "source_id": 41,
                "source_name": "source",
                "source_type": "custom",
                "chunk_text": source.content,
                "rank": 0.9,
            }
        ]
    )
    hits = await engine.search_library("passage")
    assert hits.mode == "keyword"
    assert [r.source_id for r in hits.results] == [41]


@pytest.mark.parametrize(
    "first,second",
    [
        (apply_session_embedding_env, export_job_env_keys),
        (export_job_env_keys, export_job_env_keys),
        (export_job_env_keys, apply_session_embedding_env),
    ],
)
def test_claim_switch_discards_profiles_clients_and_flags(first, second):
    first(FULL)
    previous = embeddings.get_embedding_service()
    assert embeddings.get_kb_embedding_service().model == "central-kb"
    second(CHAT_ONLY)
    assert embeddings.peek_embedding_service() is None
    assert embeddings.get_kb_embedding_service() is None
    assert not (set(FULL) - set(CHAT_ONLY)) & os.environ.keys()
    second({**FULL, "EMBEDDING_MODEL": "other"})
    assert embeddings.get_embedding_service() is not previous
    assert embeddings.get_embedding_service().model == "other"
    second(None)
    assert not set(FULL) & os.environ.keys()


def test_stateless_job_restores_scrubbed_baseline_and_session_affinity_changes(config):
    apply_session_embedding_env(FULL)
    worker = UniversalAgent(config)
    attach = {"resolved_config": {"agent": {"env_keys": CHAT_ONLY}}}
    changed = {**CHAT_ONLY, "SRW_EMBEDDING_AVAILABLE": "1"}
    assert attach_fingerprint(attach) != attach_fingerprint(
        {"resolved_config": {"agent": {"env_keys": changed}}}
    )
    worker._capture_worker_environment(attach)
    export_job_env_keys(CHAT_ONLY)
    assert "EMBEDDING_API_KEY" not in os.environ
    worker._restore_worker_environment()
    assert {k: os.environ[k] for k in FULL} == FULL


@pytest.mark.parametrize("prefix", ["EMBEDDING", "KB_EMBEDDING"])
@pytest.mark.parametrize("field", ["MODEL", "BASE_URL", "API_KEY"])
def test_configured_profile_missing_transport_never_borrows_ambient_or_memory_credentials(
    prefix, field
):
    keys = FULL.copy()
    missing = f"{prefix}_{field}"
    del keys[missing]
    apply_session_embedding_env(keys)
    with pytest.raises(ValueError, match=missing):
        if prefix == "EMBEDDING":
            embeddings.get_embedding_service()
        else:
            embeddings.get_kb_embedding_service()


def test_explicit_openrouter_profile_does_not_borrow_ambient_key(monkeypatch):
    monkeypatch.setenv("OPENROUTER_API_KEY", "old-project-key")
    apply_session_embedding_env(
        {
            **CHAT_ONLY,
            "SRW_EMBEDDING_AVAILABLE": "1",
            "EMBEDDING_PROVIDER": "openrouter",
            "EMBEDDING_MODEL": "qwen/test",
            "EMBEDDING_API_KEY": "own-key",
        }
    )
    service = embeddings.get_embedding_service()
    assert service.api_key == "own-key"


def test_openrouter_profile_cannot_send_a_foreign_endpoint_key_to_its_public_api():
    apply_session_embedding_env({**FULL, "EMBEDDING_PROVIDER": "openrouter"})
    with pytest.raises(ValueError, match="EMBEDDING_BASE_URL"):
        embeddings.get_embedding_service()


@pytest.mark.asyncio
async def test_missing_configured_transport_remains_a_visible_session_failure(config):
    apply_session_embedding_env({**FULL, "EMBEDDING_BASE_URL": ""})
    session = PersistentSession(thread_id=JOB, config=config)
    with (
        patch.object(embeddings.EmbeddingService, "verify_dimensions"),
        pytest.raises(MemoryUnavailableError, match="RecallStore"),
    ):
        session._setup_memory(None, MagicMock())


@pytest.mark.asyncio
async def test_text_only_kb_skips_legacy_dense_retriever():
    store = KnowledgeStore(db=MagicMock(), embedding_service=None)
    retriever = KbNotesRetriever(store, project_id=JOB)
    assert await retriever.retrieve(AssembleRequest(query_text="passage")) == []


@pytest.mark.asyncio
async def test_required_job_freezes_before_the_graph(config, workspace, monkeypatch):
    config.memory.required = True
    monkeypatch.setenv("OPENROUTER_API_KEY", "pod-baseline")
    keys = {**CHAT_ONLY, "OPENROUTER_API_KEY": "job-key"}

    async def workspace_ready(job_id, metadata, *, resume):
        export_job_env_keys(metadata["config_override"]["env_keys"])
        return metadata

    agent = UniversalAgent(config)
    agent._initialized = True
    agent._workspace_manager = workspace
    agent._todo_manager = TodoManager(workspace)
    agent._llm = MagicMock()
    with (
        patch.object(agent, "_setup_job_workspace", side_effect=workspace_ready),
        patch.object(agent, "_install_subagent_runtime"),
        patch.object(agent, "_deploy_instruction_files"),
        patch.object(agent, "_commit_workspace_seed"),
    ):
        result = await agent.process_job(
            JOB, metadata={"config_override": {"env_keys": keys}}
        )
    assert result["freeze_data"]["freeze_type"] == "memory_unavailable"
    assert "rerank" in result["freeze_data"]["reason"]
    assert agent._graph is None
    assert os.environ["OPENROUTER_API_KEY"] == "pod-baseline"
    assert "SRW_RERANK_AVAILABLE" not in os.environ


@pytest.mark.asyncio
async def test_text_only_kb_write_skips_semantic_duplicate_check():
    store = KnowledgeStore(db=MagicMock(), embedding_service=None)
    result = await gate_candidate(
        KnowledgeVerdictService(None, None),
        store,
        KB.kb_id,
        content="a new note",
        prompt="check",
    )
    assert result.verdict.action == "ADD"
    assert result.targets == []


@pytest.mark.asyncio
async def test_readding_both_models_restores_recall_and_reranking(config, workspace):
    apply_session_embedding_env(CHAT_ONLY)
    previous = await setup_session(config, workspace, MagicMock())
    assert previous.memory_service is None

    apply_session_embedding_env(FULL)
    db = MagicMock()
    db.fetch = AsyncMock(
        return_value=[
            {"id": UUID(int=1), "content": "first"},
            {"id": UUID(int=2), "content": "second"},
        ]
    )
    db.execute = AsyncMock()

    async def rank(url, *, json):
        assert url == "https://rerank.test/v1/rerank"
        assert json["model"] == "tenant-rerank"
        assert json["documents"] == ["first", "second"]
        return httpx.Response(
            200,
            request=httpx.Request("POST", url),
            json={
                "results": [
                    {"index": 1, "relevance_score": 0.9},
                    {"index": 0, "relevance_score": 0.1},
                ]
            },
        )

    with (
        patch.object(embeddings.EmbeddingService, "verify_dimensions"),
        patch.object(embeddings.EmbeddingService, "embed_query", return_value=[0.1]),
        patch.object(httpx.AsyncClient, "post", side_effect=rank),
    ):
        session = await setup_session(config, workspace, db)
        assert "memory_search" in {tool.name for tool in session.tools}
        payload = await session.memory_service.assemble(
            AssembleRequest(query_text="passage")
        )
        assert not payload.stats.errors
        assert [r.content for r in payload.blocks[0].records] == ["second", "first"]


def test_deferred_profile_validation_only_consults_the_delivered_block():
    apply_session_embedding_env(FULL)
    with pytest.raises(ValueError, match="EMBEDDING_API_KEY"):
        embeddings.validate_dispatched_profile(
            "EMBEDDING", {**FULL, "EMBEDDING_API_KEY": ""}
        )
    apply_session_embedding_env(CHAT_ONLY)
    embeddings.validate_dispatched_profile("EMBEDDING", FULL)
