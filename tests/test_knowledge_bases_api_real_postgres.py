"""The knowledge base API for applications, from the request to the database.

Real requests, real access rules, a real pgvector index filled by the real
sweep from an in-memory forge. Only the app database is a stand-in: people,
projects, connectors and tokens.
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
from orchestrator.services import knowledge_bases as service  # noqa: E402
from orchestrator.services import knowledge_index  # noqa: E402
from orchestrator.services.kb_embedder import embed_due_notes  # noqa: E402
from orchestrator.services.kb_reindex import KbRepoRef, reindex_kb  # noqa: E402
from orchestrator.services.kb_task_registry import (  # noqa: E402
    KbDatasourceTaskRegistry,
)
from shared.runtime.services.knowledge_store import KnowledgeStore  # noqa: E402
from tests._forge_fake import ForgeFake  # noqa: E402

VECTOR_MIGRATIONS = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/migrations/vector"
)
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


@pytest.fixture(scope="module")
def pg_dsn():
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

    async def embed(self, text):
        return (await self.embed_batch([text]))[0]


class People:
    """The app database: who there is, and what they may reach."""

    def __init__(self):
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

    async def list_datasource_projects(self, datasource_id):
        return []

    async def list_datasource_projects_bulk(self, ids):
        return {}


class Api:
    def __init__(self, pool):
        self.pool, self.people, self.forge = pool, People(), ForgeFake()
        self.forge.add_repo(REPO)
        self.embeddings = Embeddings()
        self.store = KnowledgeStore(db=pool, embedding_service=None)
        self.model = True
        self.index = knowledge_index.KnowledgeIndexDependencies(
            store=self.people,
            vector_db=pool,
            gitea_client=self.forge,
            logger=MagicMock(),
            tasks=KbDatasourceTaskRegistry(),
            inject_system_kb_embedding_profile=AsyncMock(),
        )
        app = FastAPI()
        app.include_router(routes.router)
        dependencies = routes.KnowledgeBasesDependencies(
            store=self.people,
            service=service.KnowledgeBaseDependencies(
                store=self.people,
                vector_db=pool,
                gitea_client=self.forge,
                logger=MagicMock(),
                knowledge_index=self.index,
            ),
        )
        app.state.knowledge_bases_dependencies_factory = lambda: dependencies
        self.http = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://srw"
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

    async def ask(self, method, path, who=ANNA, status=200, **kw):
        token = (
            who if who.startswith("ak_") else self.people.token(who, "knowledge:read")
        )
        response = await self.http.request(
            method,
            f"/api/knowledge{path}",
            headers={"Authorization": f"Bearer {token}"},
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


@pytest_asyncio.fixture
async def api(pg_dsn):
    async with asyncpg.create_pool(pg_dsn, min_size=1, max_size=2) as plain:
        await run_migrations(plain, VECTOR_MIGRATIONS)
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
            "kb_index_watermark",
            "knowledge_skipped_files",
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
        ):
            assert (await api.sweep())["errors"] == 0
            await embed_due_notes(api.store, api.embeddings)
            async with api.http:
                yield api


BASE = f"/bases/{HOME}"


@pytest.mark.asyncio
async def test_a_note_as_an_application_sees_it(api):
    note = await api.get(f"{BASE}/notes/party", include="links")
    links = note.pop("links")
    assert links == {
        "out": 1,
        "in": 0,
        "open": 1,
        "outgoing": [{"id": "shopping", "title": "Shopping"}],
        "incoming": [],
        "unresolved": ["nowhere"],
    }
    text = FILES["knowledge/family/party.md"]
    changed = note.pop("modified_at")
    # The day of the commit that brought the file, from Git.
    assert changed.startswith("2026-11-23T10:")
    assert note == {
        "id": "party",
        "kb_id": str(HOME),
        "path": "knowledge/family/party.md",
        "title": "Summer party",
        "type": "plan",
        "type_derived": False,
        "status": "active",
        "superseded_by": None,
        "description": note["description"],
        "tags": ["family", "party"],
        "aliases": ["Garden party"],
        "properties": {
            "type": "plan",
            "title": "Summer party",
            "tags": ["Family", "party"],
            "due": "2027-06-12",
            "person": "anna",
            "aliases": ["Garden party"],
        },
        "body": text.split("---\n", 2)[2],
        "version": hashlib.sha1(b"blob %d\x00" % len(text) + text.encode()).hexdigest(),
        "created_at": None,
        "index": {"text": "ready", "embedding": "ready"},
        "access": {"can_edit": True, "can_delete": True},
    }
    shopping = await api.get(f"{BASE}/notes/shopping")
    assert shopping["links"] == {"out": 0, "in": 1, "open": 0}
    # A value SRW does not know stays visible beside what it means here.
    assert shopping["status"] == "active"
    assert shopping["properties"]["status"] == "proposal"
    assert await api.refused("GET", f"{BASE}/notes/nothing", ANNA, 404) == "not_found"
    assert await api.refused("GET", f"{BASE}/notes/broken", ANNA, 404) == "not_found"


@pytest.mark.asyncio
async def test_lists_with_filters_pages_and_typing_errors(api):
    async def ids(query):
        answer = await api.ask("GET", f"{BASE}/notes?{query}")
        return [note["id"] for note in answer["notes"]]

    assert await ids("sort=title") == ["old", "shopping", "party"]
    assert await ids("sort=property.due&type=plan") == ["shopping", "party"]
    assert await ids("sort=property.due&order=desc") == ["party", "shopping", "old"]
    assert await ids("tag=Family&tag=party&tag_mode=all") == ["party"]
    assert await ids("property.due.gte=2027-02-01") == ["party"]
    assert await ids("property.person=anna&property.due.lte=2027-12-31") == ["party"]
    assert await ids("property.due.exists=false") == ["old"]
    assert await ids("path_prefix=knowledge/family/") == ["party"]
    assert await ids("modified_after=2026-11-23T12:00:00+01:00&sort=path") == []
    assert len(await ids("modified_after=2026-11-23T11:00:00+01:00")) == 3
    assert await ids("status=archived&status=resolved") == ["old"]

    first = await api.get(f"{BASE}/notes", sort="title", limit=2)
    assert (len(first["notes"]), first["total"]) == (2, 3)
    assert "preview" in first["notes"][0] and "body" not in first["notes"][0]
    second = await api.get(
        f"{BASE}/notes",
        sort="title",
        limit=2,
        cursor=first["cursor"],
        include="body,links",
    )
    ((note,), end) = second["notes"], second["cursor"]
    assert (note["id"], end) == ("party", None)
    assert note["body"].startswith("# Summer party")
    assert note["links"]["unresolved"] == ["nowhere"]

    typo = await api.ask("GET", f"{BASE}/notes?property.duo=1")
    assert (typo["notes"], typo["unknown_properties"]) == ([], ["duo"])
    for query, code in (
        ("tags=family", "invalid_parameter"),
        ("status=open", "invalid_parameter"),
        ("sort=colour", "invalid_parameter"),
        ("limit=0", "invalid_parameter"),
        ("property.person=anna&property.person=ben", "invalid_parameter"),
        ("property.due.gte=1&property.due=2", "invalid_parameter"),
        ("modified_after=yesterday", "invalid_parameter"),
        ("cursor=xyz", "invalid_cursor"),
        (f"sort=path&cursor={first['cursor']}", "invalid_cursor"),
    ):
        assert await api.refused("GET", f"{BASE}/notes?{query}", ANNA, 422) == code


@pytest.mark.asyncio
async def test_search_by_meaning_and_by_words(api):
    found = await api.search(query="celebration with guests")
    assert (found["mode"], found["notice"], found["pending"]) == ("hybrid", None, 0)
    # No word of the question stands in the note.
    first = found["hits"][0]
    assert first["note"]["id"] == "party"
    assert "body" not in first["note"] and "neighbours" in first["snippet"]
    # Only active notes, as for the agents, unless one asks for others.
    assert {h["note"]["id"] for h in found["hits"]} == {"party", "shopping"}

    words = await api.search(query="milk", mode="words", status=["active", "archived"])
    assert {h["note"]["id"] for h in words["hits"]} == {"shopping", "old"}
    # The agents' tool gets the same notes in the same order.
    agent = KnowledgeStore(db=api.pool, embedding_service=api.embeddings)
    for query in ("milk", "celebration with guests"):
        tool = await agent.search_chunks([HOME], query)
        rest = await api.search(query=query)
        assert [h["note"]["id"] for h in rest["hits"]] == [r.note_id for r in tool]

    narrow = await api.search(
        query="milk", tag="family", properties={"due": {"lte": "2027-02-01"}}
    )
    assert [h["note"]["id"] for h in narrow["hits"]] == ["shopping"]
    assert (
        await api.refused(
            "POST",
            "/search",
            ANNA,
            422,
            json={"query": "x", "properties": {"due": {"above": 1}}},
        )
        == "invalid_parameter"
    )


@pytest.mark.asyncio
async def test_a_search_says_when_it_could_only_compare_words(api):
    api.embeddings.down = True
    api.forge.write_outside(REPO, "knowledge/new.md", "# New\n\nA zeppelin.\n")
    await api.sweep()
    found = await api.search(query="zeppelin")
    assert found["mode"] == "words" and "not available now" in found["notice"]
    assert ([h["note"]["id"] for h in found["hits"]], found["pending"]) == (["new"], 1)
    assert found["hits"][0]["note"]["index"]["embedding"] == "pending"
    await embed_due_notes(api.store, api.embeddings)
    state = (await api.get(f"{BASE}/notes/new"))["index"]
    assert state["embedding"] == "failed" and "no route" in state["error"]
    assert state["next_attempt_at"]

    api.model = False
    found = await api.search(query="zeppelin")
    assert found["mode"] == "words" and "no embedding model" in found["notice"]
    assert (await api.get(f"{BASE}/notes/new"))["index"]["embedding"] == "off"


@pytest.mark.asyncio
async def test_search_line_by_line(api):
    found = await api.search(query="milk", mode="exact")
    ((hit,), total) = found["hits"], found["total"]
    assert (hit["note"]["id"], total) == ("shopping", 1)
    lines = FILES["knowledge/shopping.md"].splitlines()
    assert lines[hit["line"] - 1] == hit["text"] == "- [ ] Milk"
    assert (hit["before"], hit["after"]) == ([""], ["- [x] Bread"])
    found = await api.search(query=r"^- \[x\]", mode="regex", context=0)
    assert [(h["text"], h["before"]) for h in found["hits"]] == [("- [x] Bread", [])]
    refused = await api.refused(
        "POST", "/search", ANNA, 422, json={"query": "(", "mode": "regex"}
    )
    assert refused == "invalid_pattern"


@pytest.mark.asyncio
async def test_a_knowledge_base_and_its_files(api):
    base = await api.get(BASE)
    index = base.pop("index")
    assert base == {
        "id": str(HOME),
        "name": "Home",
        "kind": "project",
        "role": "owner",
        "member": True,
        "archived": False,
        "access": {"can_edit": True, "can_delete": True},
        "notes": 3,
        "types": {"plan": 2, "decision": 1},
        "statuses": {"active": 2, "archived": 1},
        "tags": {"family": 2, "party": 1},
    }
    assert index["state"] == "ready"
    assert index["indexed_commit"] == index["newest_commit"]
    assert (index["model"], index["embedded"], index["pending"]) == ("model-a", 3, 0)
    ((broken,),) = (index["skipped"],)
    assert broken["path"] == "knowledge/broken.md" and "header" in broken["reason"]

    files = {f["path"]: f for f in (await api.get(f"{BASE}/files"))["files"]}
    # Only the knowledge folder: personal memory lies in the same repository.
    assert set(files) == {p for p in FILES if p.startswith("knowledge/")}
    assert files["knowledge/photo.png"]["kind"] == "file"
    assert files["knowledge/index.md"]["kind"] == "file"
    assert files["knowledge/shopping.md"]["note_id"] == "shopping"
    assert "header" in files["knowledge/broken.md"]["error"]

    # Repaired in Git: until the next look it is only behind, then a note.
    api.forge.write_outside(REPO, "knowledge/broken.md", "# Whole again\n")
    (file,) = (await api.get(f"{BASE}/files", path_prefix="knowledge/br"))["files"]
    assert (file["error"], file["pending"], file["note_id"]) == (None, True, None)
    writer = api.people.token(ANNA, "knowledge:write")
    answer = await api.ask("POST", f"{BASE}/reindex", writer, 202)
    assert answer == {"status": "scheduled"}
    for task in api.index.tasks.pending():
        await task
    assert (await api.get(f"{BASE}/notes/broken"))["title"] == "Whole again"
    assert (await api.get(BASE))["index"]["skipped"] == []

    api.forge.down = True
    assert await api.refused("GET", f"{BASE}/files", ANNA, 503) == "storage_unavailable"
    # What is in the index can still be read.
    assert (await api.get(f"{BASE}/notes/party"))["id"] == "party"


@pytest.mark.asyncio
async def test_who_reaches_what(api):
    async def names(who):
        bases = (await api.get("/bases", who))["bases"]
        return {b["name"]: (b["role"], b["access"]["can_edit"]) for b in bases}

    assert await names(ANNA) == {"Home": ("owner", True), "Handbook": ("owner", False)}
    assert await names(BEN) == {"Home": ("viewer", False), "Work": ("editor", True)}
    boss = api.people.token(ADMIN, "admin")
    assert await names(boss) == {
        "Home": ("owner", True),
        "Work": ("owner", True),
        "Handbook": ("owner", False),
    }
    members = {b["name"]: b["member"] for b in (await api.get("/bases", boss))["bases"]}
    assert members == {"Home": False, "Work": False, "Handbook": False}
    # An admin's token without that scope reaches what the person is a member of.
    assert await names(ADMIN) == {}
    assert "secret" not in str(await api.get("/bases", ANNA))

    # Not reachable and not there look the same.
    for kb in (WORK, uuid.uuid4(), "nonsense"):
        assert await api.refused("GET", f"/bases/{kb}", ANNA, 404) == "not_found"
        assert await api.refused("GET", f"/bases/{kb}/notes", ANNA, 404) == "not_found"
    refused = await api.refused(
        "POST", "/search", ANNA, 404, json={"query": "x", "bases": [str(WORK)]}
    )
    assert refused == "not_found"
    assert api.people.events, "a refusal leaves a trace"

    # A viewer's token may have the scope, the person has not the role.
    viewer = api.people.token(BEN, "knowledge:write")
    assert await api.refused("POST", f"{BASE}/reindex", viewer, 403) == "read_only"
    # A connected knowledge base has no files to list, a project may have none.
    connected = f"/bases/{CONNECTED}/files"
    assert await api.refused("GET", connected, ANNA, 501) == "not_supported_here"
    assert await api.refused("GET", f"/bases/{WORK}/files", BEN, 409) == "no_repository"

    api.people.projects[HOME]["status"] = "archived"
    base = await api.get(BASE)
    assert (base["archived"], base["access"]) == (
        True,
        {"can_edit": False, "can_delete": True},
    )
    api.people.projects[HOME]["deletion_requested_at"] = "now"
    assert await api.refused("GET", BASE, ANNA, 404) == "not_found"


@pytest.mark.asyncio
async def test_a_token_for_one_knowledge_base(api):
    api.people.roles[WORK, ANNA] = "owner"
    reader = api.people.token(ANNA, f"knowledge:read:{HOME}")
    writer = api.people.token(ANNA, f"knowledge:write:{str(HOME).upper()}")
    for token in (reader, writer):
        bases = (await api.get("/bases", token))["bases"]
        assert [b["name"] for b in bases] == ["Home"]
        assert (await api.get(f"{BASE}/notes", token))["total"] == 3
        assert (await api.search(token, query="milk"))["hits"]
        for path in (f"/bases/{WORK}", f"/bases/{CONNECTED}/notes"):
            detail = (await api.get(path, token, 403))["detail"]
            assert "Insufficient token scope" in detail
        await api.search(token, 404, query="milk", bases=[str(WORK)])
    base = await api.get(BASE, reader)
    assert base["access"] == {"can_edit": False, "can_delete": False}
    assert (await api.get(BASE, writer))["access"]["can_edit"] is True
    await api.ask("POST", f"{BASE}/reindex", reader, 403)
    await api.ask("POST", f"{BASE}/reindex", writer, 202)
    for task in api.index.tasks.pending():
        await task
    # Membership still decides: a token outlives it, its reach does not.
    del api.people.roles[HOME, ANNA]
    assert await api.refused("GET", BASE, reader, 404) == "not_found"
    assert (await api.get("/bases", reader))["bases"] == []


@pytest.mark.asyncio
async def test_a_change_in_git_moves_the_date_of_that_note_only(api):
    before = {
        n["id"]: n["modified_at"] for n in (await api.get(f"{BASE}/notes"))["notes"]
    }
    api.forge.write_outside(
        REPO,
        "knowledge/shopping.md",
        "---\nmodified: 2020-01-01\n---\n# Shopping\n\n- [ ] Cheese\n",
    )
    await api.sweep()
    after = {
        n["id"]: n["modified_at"] for n in (await api.get(f"{BASE}/notes"))["notes"]
    }
    # The commit's time, not what the header still says.
    assert after.pop("shopping") > before.pop("shopping")
    assert after == before
