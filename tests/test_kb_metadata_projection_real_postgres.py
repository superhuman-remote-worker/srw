"""Check the ticket close against the real index and a stale row."""

from __future__ import annotations

import base64
import hashlib
import re
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import asyncpg
import pytest
import pytest_asyncio

pytest.importorskip("testcontainers.postgres")

from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.services.kb_reindex import KbRepoRef  # noqa: E402

PG_IMAGE = "pgvector/pgvector:pg15"
VECTOR_MIGRATIONS = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "migrations"
    / "vector"
)
NOTE_ID = "bp13-ready-projection"
NOTE_PATH = f"knowledge/{NOTE_ID}.md"


@pytest.fixture(scope="module")
def pg_dsn():
    from testcontainers.postgres import PostgresContainer

    container = PostgresContainer(PG_IMAGE)
    try:
        container.start()
    except Exception as exc:  # pragma: no cover - environment without a runtime
        pytest.skip(f"no container runtime for testcontainers: {exc}")
    try:
        yield re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )
    finally:
        container.stop()


@pytest_asyncio.fixture
async def vector_pool(pg_dsn):
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
    try:
        await run_migrations(pool, VECTOR_MIGRATIONS)
        yield pool
    finally:
        await pool.close()


class _Ledger:
    """Small stateful app-ledger double; vector persistence remains real."""

    def __init__(self) -> None:
        self.intent_id = uuid.uuid4()
        self.canonical = False
        self.projection_state = "pending"
        self.content = ""
        self.finish_calls = 0

    async def begin_knowledge_materialization(self, **kwargs):
        self.content = str(kwargs["content"])
        return {
            "id": self.intent_id,
            "project_id": kwargs["project_id"],
            "note_id": kwargs["note_id"],
            "canonical_state": "canonical" if self.canonical else "pending_sync",
            "projection_state": self.projection_state,
            "retry_state": "none" if self.canonical else "retryable",
            "attempt_claimed": not self.canonical,
            "attempt_token": uuid.uuid4(),
        }

    async def finish_knowledge_materialization(
        self, _intent_id, *, canonical, permanent, **_kwargs
    ):
        self.finish_calls += 1
        self.canonical = bool(canonical)
        return {
            "id": self.intent_id,
            "canonical_state": (
                "canonical"
                if canonical
                else ("failed" if permanent else "pending_sync")
            ),
            "projection_state": self.projection_state,
            "retry_state": (
                "none" if canonical else ("permanent" if permanent else "retryable")
            ),
        }

    async def finish_knowledge_projection(
        self, _intent_id, *, project_id, synced, error=None
    ):
        del project_id, error
        self.projection_state = "synced" if synced else "failed"
        return {
            "id": self.intent_id,
            "canonical_state": "canonical" if self.canonical else "pending_sync",
            "projection_state": self.projection_state,
        }


def _blob_sha(text: str) -> str:
    body = text.encode("utf-8")
    return hashlib.sha1(b"blob %d\0" % len(body) + body).hexdigest()  # noqa: S324


def _stateful_gitea(initial: str, *, fail_first: bool = False):
    # One write offers its commit five times before it gives up.
    state = {"content": initial, "failures": 5 if fail_first else 0}
    client = MagicMock()

    async def list_tree(_repo, _ref):
        return [{"path": NOTE_PATH, "type": "blob", "sha": _blob_sha(state["content"])}]

    async def get_file_content(_repo, path, ref=None):
        return state["content"] if path == NOTE_PATH else None

    async def change_files(_repo, _branch, files, *, message):
        del message
        if state["failures"]:
            state["failures"] -= 1
            raise RuntimeError("injected forge outage")
        state["content"] = base64.b64decode(files[0]["content_b64"]).decode()
        return True

    client.list_tree = AsyncMock(side_effect=list_tree)
    client.get_file_content = AsyncMock(side_effect=get_file_content)
    client.change_files = AsyncMock(side_effect=change_files)
    return client, state


async def _seed_note(pool, project_id: uuid.UUID, content: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO knowledge_index (
                note_id, project_id, title, note_type, status, tags, content,
                created_at, modified_at
            ) VALUES ($1, $2, 'BP-13 ticket', 'feature', 'active',
                      ARRAY['category:executor'], $3, now(), now())
            """,
            NOTE_ID,
            project_id,
            content,
        )


def _repo_ref() -> KbRepoRef:
    return KbRepoRef(
        forge="gitea",
        repo_url="",
        owner="",
        repo="bp13-knowledge",
        branch="main",
    )


async def _set_blob(pool, project_id: uuid.UUID, blob_sha: str) -> None:
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE knowledge_index SET blob_sha = $2 WHERE project_id = $1",
            project_id,
            blob_sha,
        )


async def _indexed_blob(pool, project_id: uuid.UUID) -> str:
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "SELECT blob_sha FROM knowledge_index WHERE project_id = $1", project_id
        )


async def _backlog_close(vector_pool, project_id, gitea, change: dict) -> None:
    from orchestrator.services.project_backlog import close_backlog_ticket

    assert await close_backlog_ticket(
        vector_pool,
        gitea,
        str(project_id),
        NOTE_ID,
        change["status"],
        postgres_db=_Ledger(),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("row_in_step", [True, False])
async def test_a_status_change_moves_the_indexed_blob_with_the_file(
    vector_pool, row_in_step
):
    """kb_update sends the row's blob as its precondition; a stale one is
    refused as "changed since you read it" until the next reindex."""
    project_id = uuid.uuid4()
    initial = (
        f"---\nid: {NOTE_ID}\ntype: feature\nstatus: active\n"
        "tags: [category:executor]\n---\n# BP-13\n"
    )
    await _seed_note(vector_pool, project_id, initial)
    before = _blob_sha(initial if row_in_step else initial + "older\n")
    await _set_blob(vector_pool, project_id, before)
    gitea, git = _stateful_gitea(initial)

    with patch(
        "orchestrator.services.kb_materialize.resolve_kb_repo",
        AsyncMock(return_value=_repo_ref()),
    ):
        await _backlog_close(vector_pool, project_id, gitea, {"status": "resolved"})

    assert git["content"] != initial
    assert await _indexed_blob(vector_pool, project_id) == (
        _blob_sha(git["content"]) if row_in_step else before
    )
