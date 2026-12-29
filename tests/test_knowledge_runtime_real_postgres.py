"""The run's own credentials, live app rows and a file in a fake forge."""

import json
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import UUID, uuid4

import pytest
import pytest_asyncio

from orchestrator.application.preparation import runtime_connectors
from orchestrator.routers import mail_runtime, session_runtime_knowledge
from orchestrator.security import access
from orchestrator.services import (
    kb_files,
    knowledge_bases,
    knowledge_index,
    runtime_actor,
)
from shared.connectors.platform import project_kb_key
from shared.runtime.services.embedding_service import EmbeddingService
from shared.runtime_actor import RUNTIME_ACTOR_HEADER
from tests._forge_fake import Symlink
from tests._kb_api import HOME, REPO, postgres, stage  # noqa: F401
from tests import test_officer_loop_real_postgres as loop
from tests.test_runtime_actor_liveness_real_postgres import _seed_officer

pg, db, home = loop.pg, loop.db, loop.home
pytestmark = pytest.mark.asyncio
ROOT = "/api/session-runtime/knowledge"
PATH = "knowledge/photo.png"
DATA = b"\x89PNG\r\n\x1a\n\x00\xff"


@pytest_asyncio.fixture
async def web(api, db, monkeypatch):
    monkeypatch.setattr(access, "_INTERNAL_KEY", "local")
    app = api.app
    app.add_middleware(kb_files.FileTransfers)
    app.include_router(session_runtime_knowledge.router)
    app.include_router(mail_runtime.router)
    app.state.runtime_connectors_factory = lambda: runtime_connectors(
        SimpleNamespace(postgres_db=db)
    )
    deps = app.state.knowledge_bases_dependencies_factory()
    app.state.knowledge_bases_dependencies_factory = lambda: replace(
        deps,
        store=db,
        service=replace(deps.service, store=db, knowledge_file_max_bytes=kb_files.MB),
    )
    # Every project would answer with the picture if a scope check were missing.
    repo = await knowledge_bases.resolve_kb_repo(db, str(HOME))
    api.forge.push(
        REPO, {PATH: DATA, "knowledge/menu.md": "![[photo.png]] [Bowl](photo.png)"}
    )
    api.http.headers["X-Internal-Key"] = "local"
    # Restore the API fixture's resolver before that fixture itself unwinds.
    with patch.object(knowledge_bases, "resolve_kb_repo", AsyncMock(return_value=repo)):
        yield api.http


async def read(web, project, path=PATH):
    return await web.get(f"{ROOT}/file", params={"kb": project, "path": path})


def missing(response, path=PATH):
    assert response.status_code == 404, response.text
    assert response.json()["detail"]["message"] == f"There is no file at {path}"


async def session(db, home, ids=(), *, conference=False):
    metadata = {"datasource_ids": ids}
    if conference:
        metadata["config_override"] = {"officer": {"conference": True}}
    async with db.acquire() as conn:
        thread = await conn.fetchval(
            """INSERT INTO threads (project_id,user_id,execution_lane,status,metadata)
               VALUES ($1,$2,'stateless','active',$3) RETURNING id""",
            UUID(home.project),
            UUID(home.owner),
            json.dumps(metadata),
        )
    return await runtime_actor.mint_thread_runtime_actor(db, thread_id=str(thread))


async def connector(db, home):
    row = await db.create_datasource(
        name="Kitchen",
        ds_type="kb",
        created_by=home.owner,
        read_only=True,
        config={"native_project_id": home.project, "root_path": "knowledge"},
        scope_mode="projects",
        project_ids=[home.project],
        managed_key=project_kb_key(home.project),
    )
    return str(row["id"])


async def test_session_selection_is_checked_again(web, db, home, api):
    before = await session(db, home)
    kb = await connector(db, home)
    omitted = await session(db, home)
    selected = await session(db, home, [kb])
    await api.sweep(UUID(home.project))
    missing(await read(web, home.project))
    web.headers[RUNTIME_ACTOR_HEADER] = omitted.access_credential
    missing(await read(web, home.project))
    for actor in (before, selected):
        web.headers[RUNTIME_ACTOR_HEADER] = actor.access_credential
        answer = await read(web, home.project)
        assert answer.content == DATA, answer.text
        assert answer.headers["content-type"] == "image/png"
        assert json.loads(answer.headers["x-knowledge-notes"]) == ["menu"]
        missing(await read(web, kb))
        missing(await read(web, str(uuid4())))
    await db.execute(
        "UPDATE threads SET metadata='{}' WHERE id=$1", UUID(selected.thread_id)
    )
    missing(await read(web, home.project))
    web.headers[RUNTIME_ACTOR_HEADER] = before.access_credential
    await db.execute(
        "UPDATE threads SET status='ended' WHERE id=$1", UUID(before.thread_id)
    )
    missing(await read(web, home.project))


@pytest.mark.parametrize("userless", [True, False])
async def test_only_the_current_job_can_read(web, db, home, userless):
    user = None if userless else home.owner
    async with db.acquire() as conn:
        job = await conn.fetchval(
            """INSERT INTO jobs (project_id,user_id,description,status,context)
               VALUES ($1,$2,'Kitchen','processing','{"datasource_selection":{"datasource_ids":[]}}')
               RETURNING id""",
            UUID(home.project),
            UUID(user) if user else None,
        )

    async def mint():
        return await runtime_actor.mint_worker_runtime_actor(
            db, project_id=home.project, user_id=user, job_id=str(job)
        )

    old = await mint()
    current = await mint()
    web.headers[RUNTIME_ACTOR_HEADER] = old.access_credential
    missing(await read(web, home.project))
    web.headers[RUNTIME_ACTOR_HEADER] = current.access_credential
    answer = await read(web, home.project)
    assert answer.content == DATA, answer.text
    missing(await read(web, str(uuid4())))
    if userless:
        denied = await web.post(
            "/api/mail-runtime/submission",
            json={"action": "check", "connector_id": str(uuid4())},
        )
        assert (
            denied.status_code == 403 and "live mail grant" in denied.json()["detail"]
        )
        await db.execute("UPDATE jobs SET status='completed' WHERE id=$1", job)
    else:
        await db.execute(
            "DELETE FROM project_members WHERE project_id=$1", UUID(home.project)
        )
    missing(await read(web, home.project))


async def test_officer_must_still_be_live(web, db):
    ids = await _seed_officer(db)
    web.headers[RUNTIME_ACTOR_HEADER] = ids["access_token"]
    assert (await read(web, ids["project_id"])).content == DATA
    await db.execute(
        "UPDATE agents SET last_heartbeat=now()-interval '1 day' WHERE id=$1",
        UUID(ids["agent_id"]),
    )
    missing(await read(web, ids["project_id"]))


async def test_conference_can_open_its_notes_files_but_cannot_use_mail(web, db, home):
    actor = await session(db, home, conference=True)
    assert actor.caller_kind == "conference"
    web.headers[RUNTIME_ACTOR_HEADER] = actor.access_credential
    assert (await read(web, home.project)).content == DATA
    denied = await web.post(
        "/api/mail-runtime/submission",
        json={"action": "check", "connector_id": str(uuid4())},
    )
    assert denied.status_code == 403 and denied.json()["detail"]["code"] == "mail_scope"


async def test_search_only_the_selected_bases(web, db, home):
    actor = await session(db, home)
    web.headers[RUNTIME_ACTOR_HEADER] = actor.access_credential
    body = {"query": "bowl", "bases": [home.project, str(uuid4())]}
    files = [{"path": f"knowledge/{i}.jpg"} for i in range(6)]
    with patch.object(
        knowledge_bases, "search_files", AsyncMock(return_value=files), create=True
    ) as search:
        answer = await web.post(f"{ROOT}/search-files", json=body)
        assert answer.json() == {"files": files[:5]}
        bases, query = search.await_args.args
        assert [kb.id for kb in bases] == query.bases == [UUID(home.project)]
        assert query.query == "bowl" and query.limit == 5
        body["bases"] = [str(uuid4())]
        assert (await web.post(f"{ROOT}/search-files", json=body)).json() == {
            "files": []
        }
        await db.execute(
            "DELETE FROM project_members WHERE project_id=$1", UUID(home.project)
        )
        missing(await read(web, home.project))
        body["bases"] = [home.project]
        assert (await web.post(f"{ROOT}/search-files", json=body)).status_code == 403
        search.assert_awaited_once()


async def test_runtime_search_offers_files_the_session_can_open(web, api, db, home):
    actor = await session(db, home)
    web.headers[RUNTIME_ACTOR_HEADER] = actor.access_credential
    large, small = "knowledge/telescope.png", "knowledge/telescope.txt"
    api.forge.push(REPO, {large: b"x" * (25 * kb_files.MB + 1), small: b"notes"})
    await api.sweep(UUID(home.project))
    assert (await read(web, home.project, large)).status_code == 413
    assert (await read(web, home.project, small)).content == b"notes"
    for mode in ("exact", "words"):
        response = await web.post(
            ROOT + "/search-files",
            json={
                "query": "telescope",
                "mode": mode,
                "bases": [home.project],
                "kind": "file",
                "limit": 1,
            },
        )
        assert [f["path"] for f in response.json()["files"]] == [small]


async def test_runtime_picture_search(web, api, db, home):
    actor = await session(db, home)
    web.headers[RUNTIME_ACTOR_HEADER] = actor.access_credential
    await api.sweep(UUID(home.project))
    pictures = EmbeddingService(
        model="picture", api_key="fixture", expected_dimensions=2
    )
    pictures.embed_query = AsyncMock(return_value=[1.0, 0.0] + [0.0] * 4094)
    await api.pool.execute(
        """INSERT INTO knowledge_file_vectors(kb_id, blob_sha, stamp, dimensions, embedding)
           SELECT kb_id, blob_sha, $1, 2, '[1,0]' FROM knowledge_files WHERE path=$2""",
        knowledge_index.picture_stamp(pictures),
        PATH,
    )
    with patch.object(
        knowledge_index, "build_kb_picture_service", AsyncMock(return_value=pictures)
    ):
        for question in ("blue", "bowl"):
            response = await web.post(
                f"{ROOT}/search-files",
                json={"query": question, "bases": [home.project, str(HOME)]},
            )
            (file,) = response.json()["files"]
            assert file["path"] == PATH and file["kb_id"] == home.project
            assert file.get("picture_only", False) == (question == "blue")
            assert file["links"]["incoming"][0]["id"] == "menu"
        for size in (25 * kb_files.MB, 25 * kb_files.MB + 1):
            await api.pool.execute(
                "UPDATE knowledge_files SET size=$1 WHERE path=$2", size, PATH
            )
            response = await web.post(
                f"{ROOT}/search-files", json={"query": "blue", "bases": [home.project]}
            )
            assert bool(response.json()["files"]) == (size == 25 * kb_files.MB)


async def test_paths_internal_gate_size_and_budget(web, api, db, home):
    actor = await session(db, home)
    web.headers[RUNTIME_ACTOR_HEADER] = actor.access_credential
    web.headers["X-MCP-User-Id"] = home.owner
    assert (await read(web, home.project)).status_code == 403
    del web.headers["X-MCP-User-Id"]
    assert (
        await web.post(
            f"{ROOT}/search-files", headers={"X-Internal-Key": ""}, json={"query": "x"}
        )
    ).status_code == 401
    api.forge.push(
        REPO,
        {
            "knowledge/link": Symlink("photo.png"),
            "knowledge/.hidden": "hidden",
            "knowledge/large": b"x" * (2 * kb_files.MB),
        },
    )
    for path in (
        "knowledge/missing",
        "knowledge/link",
        "knowledge/.hidden",
        "knowledge/menu.md",
        "memory/anna.md",
        "knowledge/../memory/anna.md",
    ):
        missing(await read(web, home.project, path), path)
    budget = api.app.state.knowledge_bases_dependencies_factory().service.file_budget
    original = api.forge.read_blob

    async def checked(*args, **kwargs):
        assert budget.available == budget.capacity - 2 * kb_files.MB
        assert kwargs["max_bytes"] == 25 * kb_files.MB
        return await original(*args, **kwargs)

    with patch.object(api.forge, "read_blob", checked):
        assert (
            len((await read(web, home.project, "knowledge/large")).content)
            == 2 * kb_files.MB
        )
    assert budget.available == budget.capacity
    api.forge.write_outside(REPO, "knowledge/huge", b"x" * (25 * kb_files.MB + 1))
    with patch.object(api.forge, "read_blob", side_effect=AssertionError):
        assert (await read(web, home.project, "knowledge/huge")).status_code == 413


@pytest.mark.parametrize("userless", [True, False])
async def test_selected_job_connector_requires_its_lease(web, db, home, userless):
    kb = await connector(db, home)
    user = None if userless else home.owner
    async with db.acquire() as conn:
        job = await conn.fetchval(
            """INSERT INTO jobs (project_id,user_id,description,status,context)
               VALUES ($1,$2,'A leased job','processing',$3)
               RETURNING id""",
            UUID(home.project),
            UUID(user) if user else None,
            json.dumps({"datasource_selection": {"datasource_ids": [kb]}}),
        )
        await conn.execute(
            """INSERT INTO run_queue(unit_id,unit_kind,state,lease_token,leased_until)
               VALUES ($1,'worker_batch','leased',7,now()+interval '1 minute')""",
            job,
        )
    await db.link_datasource_to_job(str(job), kb)
    actor = await runtime_actor.mint_worker_runtime_actor(
        db,
        project_id=home.project,
        user_id=user,
        job_id=str(job),
        job_lease_token=7,
    )
    web.headers[RUNTIME_ACTOR_HEADER] = actor.access_credential
    assert (await read(web, home.project)).content == DATA
    await db.execute("UPDATE run_queue SET leased_until=now() WHERE unit_id=$1", job)
    missing(await read(web, home.project))
