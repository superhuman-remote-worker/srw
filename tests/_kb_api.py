"""A stage for the tests of the knowledge base API.

Real requests, real access rules, a real pgvector index filled by the real
sweep from an in-memory forge. Only the app database is a stand-in: people,
projects, connectors and tokens; the table of idempotency keys is real.
"""

from __future__ import annotations

import hashlib
import re
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

pytest.importorskip("testcontainers.postgres")

import asyncpg  # noqa: E402
import httpx  # noqa: E402
import pytest_asyncio  # noqa: E402
from fastapi import FastAPI  # noqa: E402
from pgvector.asyncpg import register_vector  # noqa: E402

from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.routers import knowledge_bases as routes  # noqa: E402
from orchestrator.services import kb_changes, knowledge_index  # noqa: E402
from orchestrator.services import knowledge_bases as service  # noqa: E402
from orchestrator.services.kb_embedder import embed_due_notes  # noqa: E402
from orchestrator.services.kb_files import BatchUploads  # noqa: E402
from orchestrator.services.kb_reindex import KbRepoRef, reindex_kb  # noqa: E402
from orchestrator.services.kb_task_registry import (  # noqa: E402
    KbDatasourceTaskRegistry,
)
from shared.commit_turns import CommitTurns  # noqa: E402
from shared.runtime.services.knowledge_store import KnowledgeStore  # noqa: E402
from tests._forge_fake import ForgeFake  # noqa: E402

VECTOR_MIGRATIONS = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/migrations/vector"
)
WRITE_REQUESTS = VECTOR_MIGRATIONS.parent / "app" / "0637_knowledge_write_requests.sql"
REPO = "vault"
HOME, WORK, CONNECTED = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
ANNA, BEN, ADMIN = (str(uuid.uuid4()) for _ in range(3))

FILES = {
    "knowledge/family/party.md": (
        "---\ntype: plan\ntitle: Summer party\ntags: [Family, party]\n"
        "due: 2027-06-12\nperson: anna\naliases: [Garden party]\n---\n"
        "# Summer party\n\nInvite the neighbours, see [[shopping]] and [[nowhere]].\n"
    ),
    "knowledge/shopping.md": (
        "---\ntype: plan\ntags: [family]\nstatus: proposal\ndue: 2027-01-02\n---\n"
        "# Shopping\n\n- [ ] Milk\n- [x] Bread\n"
    ),
    "knowledge/old.md": (
        "---\ntype: decision\nstatus: archived\n---\n# Old\n\nNo more milk.\n"
    ),
    "knowledge/broken.md": "---\ntags: [unclosed\n---\n# Broken\n",
    "knowledge/index.md": "# Index\n",
    "knowledge/photo.png": "not really",
    "memory/anna.md": "private",
}


@pytest.fixture(scope="module", name="pg_dsn")
def postgres():
    from testcontainers.postgres import PostgresContainer

    container = PostgresContainer("pgvector/pgvector:pg15")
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


class Embeddings:
    """Meaning as a handful of topics: a stand-in for the embedding server."""

    model, expected_dimensions = "model-a", 4096
    catalog_model, profile_fingerprint, recipe = model, None, "none"
    topics = ("party guests neighbours celebration", "milk bread shopping food")

    def __init__(self):
        self.down = False

    async def embed_batch(self, texts):
        if self.down:
            raise ConnectionError("no route to host")
        found = []
        for text in texts:
            words = set(re.findall(r"[a-z]+", text.lower()))
            lead = [len(words & set(t.split())) + 0.01 for t in self.topics]
            found.append([*lead, *([0.0] * 4094)])
        return found

    async def embed_query(self, text):
        return (await self.embed_batch([text]))[0]


class People:
    """The app database: who there is, and what they may reach."""

    def __init__(self, pool):
        #: Where the table of idempotency keys lives.
        self.execute, self.fetchrow = pool.execute, pool.fetchrow
        self.fetchval = pool.fetchval
        self.users = {
            ANNA: {"id": ANNA, "is_admin": False},
            BEN: {"id": BEN, "is_admin": False},
            ADMIN: {"id": ADMIN, "is_admin": True},
        }
        self.projects = {
            HOME: {"id": HOME, "name": "Home", "status": "active"},
            WORK: {"id": WORK, "name": "Work", "status": "active"},
        }
        self.roles = {
            (HOME, ANNA): "owner",
            (HOME, BEN): "viewer",
            (WORK, BEN): "editor",
        }
        self.connectors = {
            CONNECTED: {
                "id": CONNECTED,
                "name": "Handbook",
                "type": "kb",
                "created_by": ANNA,
                "config": {},
                "credentials": {"token": "secret"},
            }
        }
        self.tokens: dict[str, dict] = {}
        self.events: list[dict] = []

    def token(self, user_id, *scopes) -> str:
        token = "ak_" + uuid.uuid4().hex
        self.tokens[hashlib.sha256(token.encode()).hexdigest()] = {
            "id": uuid.uuid4(),
            "user_id": user_id,
            "kind": "api",
            "scopes": list(scopes),
        }
        return token

    async def resolve_default_for_capability(self, capability):
        return None

    async def get_auth_token_by_hash(self, digest):
        return self.tokens.get(digest)

    async def get_user(self, user_id):
        user = self.users.get(user_id)
        return user and {**user, "is_approved": True, "email": f"{user_id}@x.test"}

    async def touch_auth_token(self, *_):
        return None

    async def record_security_event(self, **event):
        self.events.append(event)

    async def get_project(self, project_id):
        return self.projects.get(uuid.UUID(project_id))

    async def get_user_role_in_project(self, project_id, user_id):
        return self.roles.get((uuid.UUID(project_id), user_id))

    async def list_member_project_ids(self, user_id):
        return [p for p, member in self.roles if member == user_id]

    async def list_projects_with_role(self, user_id, *, every=False):
        return [
            {**p, "role": self.roles.get((p["id"], user_id))}
            for p in self.projects.values()
            if every or (p["id"], user_id) in self.roles
        ]

    async def get_datasource(self, datasource_id):
        return self.connectors.get(uuid.UUID(datasource_id))

    async def list_datasources(self, **_):
        return list(self.connectors.values())

    async def mark_knowledge_projections_synced(self, project_id):
        return 0

    async def list_datasource_projects(self, datasource_id):
        return []

    async def list_datasource_projects_bulk(self, ids):
        return {}


class Api:
    def __init__(self, pool):
        self.pool, self.people, self.forge = pool, People(pool), ForgeFake()
        self.forge.add_repo(REPO)
        self.embeddings = Embeddings()
        self.store = KnowledgeStore(db=pool, embedding_service=None)
        self.model = True
        #: The ledger the agents' writes go through.
        self.ledger = AsyncMock()
        self.ledger.begin_knowledge_materialization.side_effect = lambda **_: {
            "id": uuid.uuid4(),
            "attempt_claimed": True,
        }
        self.ledger.finish_knowledge_materialization.side_effect = (
            lambda _id, *, canonical, **_: {
                "canonical_state": "canonical" if canonical else "failed",
                "retry_state": None,
            }
        )
        self.index = knowledge_index.KnowledgeIndexDependencies(
            store=self.people,
            vector_db=pool,
            gitea_client=self.forge,
            logger=MagicMock(),
            tasks=KbDatasourceTaskRegistry(),
            inject_system_kb_embedding_profile=AsyncMock(),
        )
        self.app = app = FastAPI()
        app.add_middleware(BatchUploads)
        app.include_router(routes.router)
        dependencies = routes.KnowledgeBasesDependencies(
            store=self.people,
            service=self.service(),
            feeds=kb_changes.FeedMemory(),
        )
        app.state.knowledge_bases_dependencies_factory = lambda: dependencies
        self.http = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://srw"
        )

    def service(self) -> service.KnowledgeBaseDependencies:
        """The collaborators of one orchestrator: each call is another one."""
        return service.KnowledgeBaseDependencies(
            store=self.people,
            vector_db=self.pool,
            gitea_client=self.forge,
            logger=MagicMock(),
            knowledge_index=self.index,
            turns=CommitTurns(),
        )

    async def build_service(self, **_):
        return self.embeddings if self.model else None

    async def sweep(self, kb=HOME):
        return await reindex_kb(
            gitea_client=self.forge,
            store=self.store,
            embedding_service=self.embeddings if self.model else None,
            kb_id=kb,
            repo_name=REPO,
        )

    async def ask(self, method, path, who=ANNA, status=200, *, headers=None, **kw):
        token = who
        if not who.startswith("ak_"):
            token = self.people.token(who, "knowledge:read", "knowledge:write")
        response = await self.http.request(
            method,
            f"/api/knowledge{path}",
            headers={"Authorization": f"Bearer {token}", **(headers or {})},
            **kw,
        )
        assert response.status_code == status, response.text
        return response.json()

    async def get(self, path, who=ANNA, status=200, **params):
        return await self.ask("GET", path, who, status, params=params)

    async def search(self, who=ANNA, expect=200, **body):
        return await self.ask("POST", "/search", who, expect, json=body)

    async def refused(self, method, path, who, status, **kw) -> str:
        return (await self.ask(method, path, who, status, **kw))["detail"]["code"]


@pytest_asyncio.fixture(name="api")
async def stage(pg_dsn):
    async with asyncpg.create_pool(pg_dsn, min_size=1, max_size=2) as plain:
        await run_migrations(plain, VECTOR_MIGRATIONS)
        await plain.execute(WRITE_REQUESTS.read_text())
    ref = KbRepoRef(
        forge="gitea", repo_url="", owner="", repo=REPO, branch="main", role="knowledge"
    )

    async def find_repo(_db, project_id):
        return ref if project_id == str(HOME) else None

    async with asyncpg.create_pool(
        pg_dsn, min_size=1, max_size=4, init=register_vector
    ) as pool:
        for table in (
            "knowledge_index",
            "knowledge_note_revisions",
            "kb_index_watermark",
            "knowledge_skipped_files",
            "knowledge_write_requests",
        ):
            await pool.execute(f"DELETE FROM {table}")
        api = Api(pool)
        for path, text in FILES.items():
            api.forge.write_outside(REPO, path, text)
        with (
            patch.object(
                knowledge_index, "build_kb_embedding_service", api.build_service
            ),
            patch.object(service, "resolve_kb_repo", find_repo),
            patch("orchestrator.services.kb_reindex.resolve_kb_repo", find_repo),
            patch("orchestrator.services.kb_materialize.resolve_kb_repo", find_repo),
        ):
            assert (await api.sweep())["errors"] == 0
            await embed_due_notes(api.store, api.embeddings)
            async with api.http:
                try:
                    yield api
                finally:
                    await api.index.tasks.drain()


BASE = f"/bases/{HOME}"
