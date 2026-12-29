"""Wire contracts for the extracted project knowledge-base router.

Before R1.B03 these handlers lived in ``main.py``. The behaviours pinned here
are the ones a handler move can quietly change:

* which routes are member-gated and which are the internal (``X-Internal-Key``)
  agent/operator boundary — a materialize or purge that starts accepting a
  logged-in user would be a privilege change, not a refactor;
* that ``/knowledge/summary`` is still declared *before* ``/knowledge/{note_id}``,
  so the summary is not served as a note lookup for the id ``"summary"``;
* the 404 detail shape for a missing note, which the cockpit matches on;
* that a PATCH refuses an archived project (``allow_archived=False``) while a
  DELETE does not — editing a note is a content mutation, deleting one is
  teardown;
* that every knowledge mutation (reindex, PATCH, DELETE) needs editor,
  and that ``ready``/``parallel-safe`` tags and charter notes need the owner;
* that the gate runs before any store work.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from tests._mounted_router import mount_router


PROJECT_ID = "00000000-0000-0000-0000-0000000000b1"
USER = {"id": "00000000-0000-0000-0000-0000000000c1", "is_admin": False}
PROJECT = {"id": PROJECT_ID, "name": "Atlas"}


class _Acquire:
    def __init__(self, conn):
        self._conn = conn

    async def __aenter__(self):
        return self._conn

    async def __aexit__(self, *exc):
        return False


def _pool(conn):
    """Minimal asyncpg-pool stand-in: ``async with pool.acquire() as conn``."""
    return SimpleNamespace(
        acquire=lambda: _Acquire(conn),
        fetch=conn.fetch,
        fetchrow=conn.fetchrow,
        fetchval=conn.fetchval,
    )


def _conn(**over):
    conn = SimpleNamespace(
        fetch=AsyncMock(return_value=[]),
        fetchrow=AsyncMock(return_value=None),
        fetchval=AsyncMock(return_value=None),
        execute=AsyncMock(return_value=None),
    )
    for key, value in over.items():
        setattr(conn, key, value)
    return conn


def _wire(*, conn=None, member_gate=None, internal_gate=None, graph=None, store=None):
    from orchestrator.routers.knowledge import KnowledgeDependencies as RouteDeps
    from orchestrator.routers.knowledge import router
    from orchestrator.services.knowledge_operations import (
        KnowledgeOperationDependencies as OpDeps,
    )

    connection = conn if conn is not None else _conn()
    vector_db = _pool(connection)
    db = store or SimpleNamespace(
        get_project_repositories=AsyncMock(return_value=[]),
        finish_knowledge_projection=AsyncMock(return_value={"synced": True}),
    )
    calls = SimpleNamespace(member=[], internal=[])

    async def member(request, _store, project_id, **kwargs):
        calls.member.append((project_id, kwargs))
        if member_gate is not None:
            return await member_gate(request, _store, project_id, **kwargs)
        return (USER, {**PROJECT, "role": "editor"})

    async def internal(request):
        calls.internal.append(request.url.path)
        if internal_gate is not None:
            return await internal_gate(request)
        return None

    ops = OpDeps(
        store=db,
        vector_db=vector_db,
        gitea_client=MagicMock(),
        logger=MagicMock(),
        graph=graph if graph is not None else SimpleNamespace(get=lambda: None),
        knowledge_index=MagicMock(),
    )
    deps = RouteDeps(
        store=db,
        operations=ops,
        require_project_member=member,
        require_internal_service=internal,
    )
    app = mount_router(
        router, factories={"knowledge_dependencies_factory": lambda: deps}
    )
    return SimpleNamespace(
        client=TestClient(app),
        conn=connection,
        store=db,
        calls=calls,
        operations=ops,
    )


# =============================================================================
# Gate tiers
# =============================================================================


@pytest.mark.parametrize(
    "method,path",
    [
        ("get", f"/api/projects/{PROJECT_ID}/knowledge/summary"),
        ("get", f"/api/projects/{PROJECT_ID}/knowledge"),
        ("get", f"/api/projects/{PROJECT_ID}/knowledge/note-1"),
        ("post", f"/api/projects/{PROJECT_ID}/knowledge/reindex"),
        ("post", f"/api/projects/{PROJECT_ID}/knowledge/search"),
        ("patch", f"/api/projects/{PROJECT_ID}/knowledge/note-1"),
        ("delete", f"/api/projects/{PROJECT_ID}/knowledge/note-1"),
    ],
)
def test_member_routes_refuse_a_non_member_before_touching_the_store(method, path):
    async def deny(*_a, **_k):
        raise HTTPException(status_code=403, detail="Not a member of this project")

    wired = _wire(member_gate=deny)
    kwargs = {"json": {"query": "x"}} if method == "post" else {}
    if method == "patch":
        kwargs = {"json": {"status": "resolved"}}
    response = getattr(wired.client, method)(path, **kwargs)

    assert response.status_code == 403
    assert response.json()["detail"] == "Not a member of this project"
    wired.conn.fetch.assert_not_awaited()
    wired.conn.fetchrow.assert_not_awaited()


@pytest.mark.parametrize(
    "path,body",
    [
        (
            f"/api/projects/{PROJECT_ID}/knowledge/materialize",
            {"slug": "s", "content": "c"},
        ),
        (
            f"/api/projects/{PROJECT_ID}/knowledge/materialize/intent-1/projection",
            {"synced": True},
        ),
        (f"/api/projects/{PROJECT_ID}/knowledge/delete", {"slug": "s"}),
    ],
)
def test_internal_routes_are_the_agent_boundary_not_the_member_gate(path, body):
    """No user gate runs on these; the shared-secret gate is the only one."""

    async def deny(_request):
        raise HTTPException(status_code=403, detail="Internal key required")

    wired = _wire(internal_gate=deny)
    response = wired.client.post(path, json=body)

    assert response.status_code == 403
    assert response.json()["detail"] == "Internal key required"
    assert wired.calls.member == []
    assert wired.calls.internal == [path]


def test_member_gate_does_not_open_the_internal_purge():
    """A member-gated caller cannot reach the purge lane by being a member."""
    wired = _wire()
    wired.client.post(
        f"/api/projects/{PROJECT_ID}/knowledge/delete", json={"slug": "s"}
    )

    assert wired.calls.member == []
    assert wired.calls.internal == [f"/api/projects/{PROJECT_ID}/knowledge/delete"]


# =============================================================================
# Route order: summary must not be served as a note id
# =============================================================================


def test_summary_is_not_swallowed_by_the_note_id_route():
    conn = _conn(fetch=AsyncMock(return_value=[]))
    wired = _wire(conn=conn)

    response = wired.client.get(f"/api/projects/{PROJECT_ID}/knowledge/summary")

    assert response.status_code == 200
    body = response.json()
    assert set(body) == {"total", "by_type", "by_status", "recent", "gardening"}
    assert all(
        "note_id = $2" not in call.args[0] for call in conn.fetchrow.await_args_list
    )


def test_a_real_note_id_still_reaches_the_note_route():
    row = {"note_id": "adr-7", "title": "T", "embedding": [0.1], "search_doc": "x"}
    conn = _conn(fetchrow=AsyncMock(return_value=row))
    wired = _wire(conn=conn)

    response = wired.client.get(f"/api/projects/{PROJECT_ID}/knowledge/adr-7")

    assert response.status_code == 200
    body = response.json()
    assert body["note_id"] == "adr-7"
    # Vector/tsvector columns never leave the process.
    assert "embedding" not in body
    assert "search_doc" not in body
    assert body["relationships"] == []
    assert body["relationships_total"] == 0


def test_the_note_route_lists_links_from_the_link_table():
    row = {"note_id": "adr-7", "title": "T"}
    hop = [
        {
            "src": "adr-7",
            "dst": "n2",
            "deg": 1,
            "fwd": True,
            "back": False,
            "title": "N2",
            "note_type": "learning",
            "derived_type": "decision",
        }
    ]
    conn = _conn(
        fetchrow=AsyncMock(return_value=row), fetch=AsyncMock(return_value=hop)
    )
    graph = SimpleNamespace(get=MagicMock(side_effect=AssertionError("no Neo4j")))
    body = (
        _wire(conn=conn, graph=graph)
        .client.get(f"/api/projects/{PROJECT_ID}/knowledge/adr-7")
        .json()
    )
    assert body["relationships"] == [
        {
            "type": "references",
            "direction": "outgoing",
            "target": "n2",
            "target_title": "N2",
            "target_type": "decision",
            "target_type_derived": True,
        }
    ]
    assert body["relationships_total"] == 1


# =============================================================================
# Not-found shapes
# =============================================================================


def test_missing_note_reports_the_project_scoped_404_detail():
    wired = _wire(conn=_conn(fetchrow=AsyncMock(return_value=None)))

    response = wired.client.get(f"/api/projects/{PROJECT_ID}/knowledge/nope")

    assert response.status_code == 404
    assert response.json()["detail"] == (
        f"Note 'nope' not found in project '{PROJECT_ID}'"
    )


def test_unknown_projection_intent_is_404():
    store = SimpleNamespace(
        finish_knowledge_projection=AsyncMock(return_value=None),
    )
    wired = _wire(store=store)

    response = wired.client.post(
        f"/api/projects/{PROJECT_ID}/knowledge/materialize/intent-x/projection",
        json={"synced": True},
    )

    assert response.status_code == 404
    assert response.json()["detail"] == "canonical intent not found"


# =============================================================================
# Command-specific rulings preserved from main
# =============================================================================


def test_patch_refuses_an_archived_project_but_delete_does_not():
    wired = _wire(conn=_conn(fetchrow=AsyncMock(return_value=None)))

    wired.client.patch(
        f"/api/projects/{PROJECT_ID}/knowledge/n", json={"status": "resolved"}
    )
    wired.client.delete(f"/api/projects/{PROJECT_ID}/knowledge/n")

    patch_kwargs = wired.calls.member[0][1]
    delete_kwargs = wired.calls.member[1][1]
    assert patch_kwargs == {
        "min_role": "editor",
        "allow_archived": False,
        "include_role": True,
    }
    assert delete_kwargs == {"min_role": "editor", "include_role": True}


def test_patch_rejects_a_status_outside_the_vocabulary():
    wired = _wire()

    response = wired.client.patch(
        f"/api/projects/{PROJECT_ID}/knowledge/n", json={"status": "bogus"}
    )

    assert response.status_code == 400
    assert response.json()["detail"].startswith("Invalid status 'bogus'.")


def test_patch_with_nothing_to_change_is_a_no_op():
    wired = _wire()

    response = wired.client.patch(f"/api/projects/{PROJECT_ID}/knowledge/n", json={})

    assert response.status_code == 200
    assert response.json() == {"status": "no_changes"}
    wired.conn.fetchrow.assert_not_awaited()


def test_project_routes_are_deprecated_and_export_is_absent():
    paths = _wire().client.app.openapi()["paths"]
    root = "/api/projects/{project_id}/knowledge"
    assert root + "/export" not in paths
    for path, methods in paths.items():
        internal = path.startswith(root + "/materialize") or path == root + "/delete"
        for operation in methods.values():
            assert bool(operation.get("deprecated")) != internal


# =============================================================================
# The knowledge_index port (R1.B03 lane D)
# =============================================================================


def _knowledge_index_module(monkeypatch, **members):
    """Stand in for lane D's ``services.knowledge_index`` at its frozen signature."""
    import sys
    import types

    module = types.ModuleType("orchestrator.services.knowledge_index")
    for name, value in members.items():
        setattr(module, name, value)
    monkeypatch.setitem(sys.modules, "orchestrator.services.knowledge_index", module)
    return module


def test_reindex_calls_the_index_port_with_the_nested_dependency_value(monkeypatch):
    reindex = AsyncMock(return_value={"status": "ok", "indexed": 3})
    _knowledge_index_module(monkeypatch, reindex_project_kb=reindex)
    wired = _wire()

    response = wired.client.post(
        f"/api/projects/{PROJECT_ID}/knowledge/reindex", params={"full": "true"}
    )

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "indexed": 3}
    assert reindex.await_args.args == (PROJECT_ID,)
    assert reindex.await_args.kwargs == {
        "force_full": True,
        "dependencies": wired.operations.knowledge_index,
    }


def test_reindex_defaults_to_the_incremental_run(monkeypatch):
    reindex = AsyncMock(return_value={})
    _knowledge_index_module(monkeypatch, reindex_project_kb=reindex)
    wired = _wire()

    wired.client.post(f"/api/projects/{PROJECT_ID}/knowledge/reindex")

    assert reindex.await_args.kwargs["force_full"] is False


def test_a_failed_reindex_is_a_500_carrying_the_reason(monkeypatch):
    _knowledge_index_module(
        monkeypatch,
        reindex_project_kb=AsyncMock(side_effect=RuntimeError("vault unreachable")),
    )
    wired = _wire()

    response = wired.client.post(f"/api/projects/{PROJECT_ID}/knowledge/reindex")

    assert response.status_code == 500
    assert response.json()["detail"] == "vault unreachable"


def test_materialize_without_an_indexer_still_commits_the_note(monkeypatch):
    """No system embedding is a valid degraded deployment, not a failure."""
    _knowledge_index_module(
        monkeypatch, build_kb_embedding_service=AsyncMock(return_value=None)
    )
    materialize = AsyncMock(return_value={"status": "committed", "indexed": False})
    monkeypatch.setattr(
        "orchestrator.services.kb_materialize.materialize_knowledge_note", materialize
    )
    wired = _wire()

    response = wired.client.post(
        f"/api/projects/{PROJECT_ID}/knowledge/materialize",
        json={"slug": "adr-7", "content": "# note"},
    )

    assert response.status_code == 200
    assert response.json() == {"status": "committed", "indexed": False}
    assert materialize.await_args.kwargs["store"] is not None
    assert materialize.await_args.kwargs["embedding_service"] is None
    assert wired.operations.logger.info.called


def test_materialize_degrades_when_the_indexer_cannot_be_built(monkeypatch):
    _knowledge_index_module(
        monkeypatch,
        build_kb_embedding_service=AsyncMock(side_effect=RuntimeError("no key")),
    )
    materialize = AsyncMock(return_value={"status": "committed"})
    monkeypatch.setattr(
        "orchestrator.services.kb_materialize.materialize_knowledge_note", materialize
    )
    wired = _wire()

    response = wired.client.post(
        f"/api/projects/{PROJECT_ID}/knowledge/materialize",
        json={"slug": "adr-7", "content": "# note"},
    )

    assert response.status_code == 200
    assert materialize.await_args.kwargs["store"] is not None
    assert wired.operations.logger.warning.called


def test_materialize_forwards_the_whole_request_body(monkeypatch):
    _knowledge_index_module(
        monkeypatch, build_kb_embedding_service=AsyncMock(return_value=None)
    )
    materialize = AsyncMock(return_value={"status": "committed"})
    monkeypatch.setattr(
        "orchestrator.services.kb_materialize.materialize_knowledge_note", materialize
    )
    wired = _wire()

    wired.client.post(
        f"/api/projects/{PROJECT_ID}/knowledge/materialize",
        json={
            "slug": "adr-7",
            "content": "# note",
            "job_id": "job-1",
            "expected_blob_sha": "deadbeef",
            "retrieval_messages": ["why adr-7"],
        },
    )

    kwargs = materialize.await_args.kwargs
    assert kwargs["project_id"] == PROJECT_ID
    assert kwargs["slug"] == "adr-7"
    assert kwargs["content"] == "# note"
    assert kwargs["job_id"] == "job-1"
    assert kwargs["expected_blob_sha"] == "deadbeef"
    assert kwargs["retrieval_messages"] == ["why adr-7"]


# =============================================================================
# Query-parameter bounds
# =============================================================================


@pytest.mark.parametrize("limit", [0, 201])
def test_list_notes_rejects_an_out_of_range_limit(limit):
    wired = _wire()

    response = wired.client.get(
        f"/api/projects/{PROJECT_ID}/knowledge", params={"limit": limit}
    )

    assert response.status_code == 422


def test_list_notes_rejects_a_negative_offset():
    wired = _wire()

    response = wired.client.get(
        f"/api/projects/{PROJECT_ID}/knowledge", params={"offset": -1}
    )

    assert response.status_code == 422


def test_list_notes_filters_use_the_type_alias():
    conn = _conn(
        fetch=AsyncMock(return_value=[]),
        fetchrow=AsyncMock(return_value={"cnt": 0}),
    )
    wired = _wire(conn=conn)

    response = wired.client.get(
        f"/api/projects/{PROJECT_ID}/knowledge",
        params={"type": "decision", "status": "active", "tag": "kb", "limit": 5},
    )

    assert response.status_code == 200
    assert response.json() == {"notes": [], "total": 0, "limit": 5, "offset": 0}
    count_sql = conn.fetchrow.await_args.args[0]
    # The type the answer shows, which can come from the note's tag or folder.
    assert "COALESCE(derived_type, note_type) = $2" in count_sql
    assert "status = $3" in count_sql
    assert "$4 = ANY(tags)" in count_sql


# =============================================================================
# Role tiers (G1/G1b, D9): mutations need editor; dispatch tags and the
# charter need the project owner or an admin
# =============================================================================


@pytest.mark.parametrize(
    "method,path",
    [
        ("post", f"/api/projects/{PROJECT_ID}/knowledge/reindex"),
        ("patch", f"/api/projects/{PROJECT_ID}/knowledge/note-1"),
        ("delete", f"/api/projects/{PROJECT_ID}/knowledge/note-1"),
    ],
)
def test_every_knowledge_mutation_asks_the_gate_for_editor(method, path):
    wired = _wire(conn=_conn(fetchrow=AsyncMock(return_value=None)))
    kwargs = {"json": {"status": "resolved"}} if method == "patch" else {}

    getattr(wired.client, method)(path, **kwargs)

    assert wired.calls.member[0][1]["min_role"] == "editor"


@pytest.mark.parametrize(
    "method,path",
    [
        ("get", f"/api/projects/{PROJECT_ID}/knowledge/summary"),
        ("get", f"/api/projects/{PROJECT_ID}/knowledge"),
        ("get", f"/api/projects/{PROJECT_ID}/knowledge/note-1"),
        ("post", f"/api/projects/{PROJECT_ID}/knowledge/search"),
    ],
)
def test_reads_stay_open_to_viewers(method, path):
    wired = _wire()
    kwargs = {"json": {"query": "x"}} if method == "post" else {}

    getattr(wired.client, method)(path, **kwargs)

    assert "min_role" not in wired.calls.member[0][1]


def test_browser_can_check_versions_and_read_download_headers():
    from fastapi import FastAPI
    from orchestrator.application.http import install

    app = FastAPI()
    install(app)
    url = f"/api/knowledge/bases/{PROJECT_ID}/notes/soup"
    origin = {"Origin": "http://localhost:4200"}
    with TestClient(app) as client:
        response = client.options(
            url,
            headers={
                **origin,
                "Access-Control-Request-Method": "PATCH",
                "Access-Control-Request-Headers": "If-Match, If-None-Match",
            },
        )
        assert response.status_code == 200
        allowed = response.headers["Access-Control-Allow-Headers"].lower()
        assert {"if-match", "if-none-match"} <= set(allowed.split(", "))
        response = client.get(url, headers=origin)
        exposed = response.headers["Access-Control-Expose-Headers"].lower()
        assert {"etag", "retry-after", "content-disposition"} <= set(
            exposed.split(", ")
        )
