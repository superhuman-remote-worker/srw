"""Project and base writes through HTTP, the real index and a fake forge."""

import asyncio
from datetime import datetime
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio

from orchestrator.application import projects
from orchestrator.routers import knowledge
from orchestrator.services import kb_materialize, project_backlog
from orchestrator.services.kb_changes import FeedMemory
from orchestrator.services.kb_files import MB, FileBudget
from shared.commit_turns import CommitTurns
from shared.runtime.knowledge.gardener import parse_note_md
from shared.runtime.services.knowledge_graph import KnowledgeGraphDB
from tests._kb_api import (
    BASE,
    HOME,
    REPO,
    postgres,  # noqa: F401
    stage,  # noqa: F401
)

pytestmark = pytest.mark.asyncio
PROJECT = str(HOME)
PATH = "knowledge/recipes/bowl.md"
URL = f"/api/projects/{PROJECT}/knowledge/soup"
TEXT = "---\nid: soup\ntype: issue\npriority: 2\ntags: [herbs]\n---\n# Soup\n"


@pytest_asyncio.fixture
async def project(api, monkeypatch):
    api.graph = MagicMock(spec=KnowledgeGraphDB)
    api.graph.read_note.return_value = {"tags": ["herbs"]}
    api.handle = SimpleNamespace(enabled=True, get=MagicMock(return_value=api.graph))
    resources = SimpleNamespace(
        postgres_db=api.people,
        vector_db=api.pool,
        gitea_client=api.forge,
        knowledge_graph=api.handle,
        kb_write_turns=CommitTurns(),
        kb_file_budget=FileBudget(),
        settings=SimpleNamespace(knowledge_file_max_bytes=25 * MB),
        kb_feeds=FeedMemory(),
        kb_datasource_tasks=api.index.tasks,
        kb_embedder=SimpleNamespace(wake=lambda: None),
        kb_picture_embedder=SimpleNamespace(wake=lambda: None),
        usage_ledger=None,
    )
    api.app.include_router(knowledge.router)
    api.app.state.knowledge_dependencies_factory = (
        lambda: projects.knowledge_dependencies(resources)
    )
    api.app.state.knowledge_bases_dependencies_factory = (
        lambda: projects.knowledge_bases_dependencies(resources)
    )
    api.user = next(
        uid
        for (project, uid), role in api.people.roles.items()
        if project == HOME and role == "owner"
    )
    token = api.people.token(api.user, "knowledge:read", "knowledge:write")
    api.http.headers["Authorization"] = f"Bearer {token}"
    api.forge.write_outside(REPO, PATH, TEXT)
    await api.sweep()
    monkeypatch.setattr(kb_materialize, "pause_before_attempt", AsyncMock())
    yield api
    await finish_graph(api)


async def finish_graph(p):
    await asyncio.gather(*p.index.tasks.pending())


async def ticket(project):
    return await project_backlog.fetch_ticket_state(project.pool, PROJECT, "soup")


async def test_ready_ticket_and_projection(project):
    p = project
    response = await p.http.patch(URL, json={"add_tags": ["Ready", "parallel-safe"]})
    assert response.status_code == 200, response.text
    assert response.json() == {
        "status": "updated",
        "canonical_state": "canonical",
        "projection_state": "synced",
        "intent_id": None,
    }
    header, _ = parse_note_md(p.forge.text(REPO, PATH))
    ready = datetime.fromisoformat(str(header["ready_at"]))
    state = await ticket(p)
    assert state["tags"] == ["herbs", "ready", "parallel-safe"]
    assert state["ready_at"] == ready
    assert (await p.http.patch(URL, json={"add_tags": ["ready"]})).status_code == 200
    assert (await ticket(p))["ready_at"] == ready
    response = await p.http.patch(
        URL, json={"remove_tags": ["ready"], "status": "resolved"}
    )
    assert response.status_code == 200
    state = await ticket(p)
    assert state["ready_at"] is None
    assert state["status"] == "resolved"
    assert state["tags"] == ["herbs", "parallel-safe"]
    await finish_graph(p)
    assert p.graph.update_note.call_args.kwargs["status"] == "resolved"
    assert p.graph.update_note.call_args.kwargs["add_tags"] == ["parallel-safe"]


@pytest.mark.parametrize("when", ["during", "before"])
async def test_delete_keeps_a_newer_edit(project, when):
    p = project
    newer = TEXT + "Add thyme.\n"
    if when == "during":
        p.forge.before_commit = lambda: p.forge.write_outside(REPO, PATH, newer)
    else:
        p.forge.write_outside(REPO, PATH, newer)
    response = await p.http.delete(URL)
    assert response.status_code == 409, response.text
    assert "changed" in response.json()["detail"].lower()
    assert p.forge.text(REPO, PATH) == newer
    assert await ticket(p)
    assert len(p.forge.commit_calls) == (1 if when == "during" else 0)
    await finish_graph(p)
    p.graph.delete_note.assert_not_called()


async def test_delete_without_an_indexed_version_keeps_a_concurrent_edit(project):
    p = project
    path = "knowledge/recipes/bread.md"
    p.forge.write_outside(REPO, path, "# Bread\n")
    newer = "# Bread\nAdd seeds.\n"
    p.forge.before_commit = lambda: p.forge.write_outside(REPO, path, newer)
    response = await p.http.delete(URL.replace("/soup", "/bread"))
    assert response.status_code == 409
    assert p.forge.text(REPO, path) == newer
    assert len(p.forge.commit_calls) == 1


async def test_delete(project):
    p = project
    response = await p.http.delete(URL)
    assert response.status_code == 200, response.text
    assert response.json() == {
        "status": "deleted",
        "file_removed": True,
        "row_deleted": True,
        "path": PATH,
    }
    assert not p.forge.text(REPO, PATH)
    assert not await ticket(p)
    await finish_graph(p)
    p.graph.delete_note.assert_called_once_with(PROJECT, "soup")


async def test_viewer_cannot_edit_or_delete(project):
    p = project
    p.people.roles[HOME, p.user] = "viewer"
    assert (await p.http.delete(URL)).status_code == 403
    assert (await p.http.patch(URL, json={})).status_code == 403
    assert not p.forge.commit_calls


async def test_editor_changes_ordinary_status_and_tags(project):
    p = project
    p.people.roles[HOME, p.user] = "editor"
    response = await p.http.patch(
        URL, json={"add_tags": ["warm"], "remove_tags": ["herbs"], "status": "resolved"}
    )
    assert response.status_code == 200
    assert (await ticket(p))["tags"] == ["warm"]
    await finish_graph(p)
    p.graph.update_note.assert_called_once_with(
        PROJECT,
        "soup",
        content="# Soup\n",
        status="resolved",
        title="Soup",
        note_type="issue",
        add_tags=["warm"],
        remove_tags=["herbs"],
    )


@pytest.mark.parametrize("tag", ["Ready", "parallel-SAFE"])
async def test_dispatch_tags_need_the_owner_even_on_a_repeat(project, tag):
    p = project
    p.people.roles[HOME, p.user] = "editor"
    for field in ("add_tags", "remove_tags"):
        response = await p.http.patch(URL, json={field: [tag]})
        assert response.status_code == 403
        assert "owner" in response.json()["detail"].lower()
    p.forge.write_outside(REPO, PATH, TEXT.replace("herbs", tag))
    await p.sweep()
    for url in (URL, f"/api/knowledge{BASE}/notes/soup"):
        assert (await p.http.delete(url)).status_code == 403
    assert not p.forge.commit_calls
    p.people.roles[HOME, p.user] = "owner"
    assert (await p.http.delete(URL)).status_code == 200


async def test_archived_project_allows_only_deletion(project):
    p = project
    p.people.projects[HOME]["status"] = "archived"
    refused = await p.http.patch(URL, json={"status": "resolved"})
    assert refused.status_code == 409
    assert "archived" in refused.json()["detail"].lower()
    assert not p.forge.commit_calls
    assert (await p.http.delete(URL)).status_code == 200


async def test_missing_note(project):
    p = project
    url = URL.replace("/soup", "/bread")
    for response in (
        await p.http.patch(url, json={"status": "resolved"}),
        await p.http.delete(url),
    ):
        assert response.status_code == 404
        assert (
            response.json()["detail"]
            == f"Note 'bread' not found in project '{PROJECT}'"
        )
    assert not p.forge.commit_calls


@pytest.mark.parametrize("method", ["PATCH", "DELETE"])
@pytest.mark.parametrize(
    "failure,expected",
    [
        ("offline", "Nothing was written"),
        ("collide", "Nothing was written"),
        ("down", "may have been written"),
        ("lost_then_offline", "may have been written"),
    ],
)
async def test_repository_failure(project, method, failure, expected):
    p = project
    if failure == "offline":
        p.forge.down = True
    elif failure == "lost_then_offline":
        p.forge.script("down")
        kb_materialize.pause_before_attempt.side_effect = lambda _: setattr(
            p.forge, "down", True
        )
    else:
        p.forge.script(*([failure] * 5))
    response = await p.http.request(
        method, URL, json={"status": "resolved"} if method == "PATCH" else None
    )
    assert response.status_code == 503, response.text
    assert int(response.headers["Retry-After"]) > 0
    detail = response.json()["detail"]
    assert isinstance(detail, str)
    assert expected in detail
    assert (await ticket(p))["status"] == "active"
    assert not p.index.tasks.pending()
    p.graph.update_note.assert_not_called()
    p.graph.delete_note.assert_not_called()


async def test_charter(project):
    p = project
    p.people.roles[HOME, p.user] = "editor"
    p.forge.write_outside(REPO, PATH, TEXT.replace("issue", "charter"))
    await p.sweep()
    for refused in (
        await p.http.delete(URL),
        await p.http.patch(URL, json={"add_tags": ["hot"]}),
    ):
        assert refused.status_code == 403
        assert "charter" in refused.json()["detail"].lower()
    assert not p.forge.commit_calls


async def test_fileless_row(project):
    p = project
    await p.pool.execute(
        """INSERT INTO knowledge_index (project_id,note_id,title,note_type,status,content)
           VALUES ($1,'bread','Bread','issue','active','Bread')""",
        HOME,
    )
    url = URL.replace("/soup", "/bread")
    response = await p.http.patch(url, json={"status": "resolved"})
    assert response.status_code == 404
    response = await p.http.delete(url)
    assert response.json() == {
        "status": "deleted",
        "file_removed": False,
        "row_deleted": True,
        "path": "knowledge/bread.md",
    }
    assert (await p.http.delete(url)).status_code == 404
    assert (await p.http.patch(url, json={"status": "resolved"})).status_code == 404
    assert not p.forge.commit_calls


async def test_fileless_row_still_needs_owner_authority(project):
    p = project
    await p.pool.execute(
        """INSERT INTO knowledge_index (project_id,note_id,title,note_type,status,content)
           VALUES ($1,'bread','Bread','charter','active','Bread')""",
        HOME,
    )
    url = URL.replace("/soup", "/bread")
    p.people.roles[HOME, p.user] = "editor"
    refused = await p.http.delete(url)
    assert refused.status_code == 403
    assert "owner" in refused.json()["detail"].lower()
    p.people.roles[HOME, p.user] = "owner"
    assert (await p.http.delete(url)).status_code == 200
    await finish_graph(p)
    p.graph.delete_note.assert_called_once_with(PROJECT, "bread")


async def test_graph_scheduling_failure_cannot_fail_a_delete(project, monkeypatch):
    p = project
    p.forge.write_outside(REPO, PATH, None)
    monkeypatch.setattr(p.index.tasks, "schedule", MagicMock(side_effect=RuntimeError))
    response = await p.http.delete(URL)
    assert response.status_code == 200
    assert response.json()["row_deleted"]
    assert not await ticket(p)


async def test_file_already_gone_drops_only_the_old_row(project):
    p = project
    p.forge.write_outside(REPO, PATH, None)
    response = await p.http.delete(URL)
    assert response.json() == {
        "status": "deleted",
        "file_removed": False,
        "row_deleted": True,
        "path": PATH,
    }
    assert not await ticket(p)
    assert not p.forge.commit_calls


async def test_a_reused_path_keeps_the_other_file(project):
    p = project
    other = TEXT.replace("id: soup", "id: bread")
    p.forge.write_outside(REPO, PATH, other)
    response = await p.http.delete(URL)
    assert response.status_code == 409
    assert "changed" in response.json()["detail"].lower()
    assert await ticket(p)
    assert p.forge.text(REPO, PATH) == other
    assert not p.forge.commit_calls


async def test_a_concurrent_charter_edit_prevents_deletion(project):
    p = project
    p.people.roles[HOME, p.user] = "editor"
    charter = TEXT.replace("issue", "charter")
    p.forge.before_commit = lambda: p.forge.write_outside(REPO, PATH, charter)
    assert (await p.http.delete(URL)).status_code == 409
    assert p.forge.text(REPO, PATH) == charter
    p.graph.delete_note.assert_not_called()


@pytest.mark.parametrize("path", ["knowledge/loose.md", "knowledge/plans/loose.md"])
async def test_tag_changes_the_derived_type_and_preserves_a_push(project, path):
    p = project
    p.forge.write_outside(REPO, path, "# Loose\n")
    await p.sweep()
    p.forge.write_outside(REPO, path, "# Loose\nMore herbs.\n")
    for note in ("loose", "soup"):
        r = await p.http.patch(
            URL.removesuffix("soup") + note,
            json={"status": "active", "add_tags": ["issue"]},
        )
        assert r.status_code == 200, r.text
    rows = await p.pool.fetch(
        "SELECT note_id, note_type, derived_type, content FROM knowledge_index WHERE project_id=$1 AND note_id IN ('loose', 'soup')",
        HOME,
    )
    assert {r["note_id"]: (r["note_type"], r["derived_type"]) for r in rows} == {
        "loose": ("learning", "issue"),
        "soup": ("issue", None),
    }
    assert "More herbs." in p.forge.text(REPO, path)
    assert any("More herbs." in r["content"] for r in rows)


async def test_index_failure_is_reported_as_pending(project, monkeypatch):
    monkeypatch.setattr(
        kb_materialize,
        "store_committed_note",
        AsyncMock(return_value={"indexed": False}),
    )
    response = await project.http.patch(URL, json={"status": "resolved"})
    assert response.status_code == 200
    assert response.json() == {
        "status": "updated",
        "canonical_state": "canonical",
        "projection_state": "pending",
        "intent_id": None,
    }
    assert "resolved" in project.forge.text(REPO, PATH)


async def test_no_repository_keeps_the_row(project, monkeypatch):
    with monkeypatch.context() as scoped:
        scoped.setattr(
            "orchestrator.services.knowledge_bases.resolve_kb_repo",
            AsyncMock(return_value=None),
        )
        r = await project.http.patch(URL, json={"status": "resolved"})
        assert r.status_code == 409
        assert "no repository" in r.json()["detail"].lower()
        assert (await project.http.delete(URL)).status_code == 404
    assert await ticket(project)
    assert not project.forge.commit_calls


@pytest.mark.parametrize(
    "method, via", [("mcp", "mcp"), ("pat", "api"), ("cookie", "cockpit")]
)
async def test_member_and_door_are_on_both_commits(project, method, via):
    p = project
    deps = knowledge.KnowledgeDependencies(
        store=p.people,
        operations=p.app.state.knowledge_dependencies_factory().operations,
        require_project_member=AsyncMock(
            return_value=(
                {"id": p.user, "auth_method": method},
                {"id": HOME, "role": "owner"},
            )
        ),
    )
    p.app.state.knowledge_dependencies_factory = lambda: deps
    assert (await p.http.patch(URL, json={"status": "superseded"})).status_code == 200
    assert (await p.http.delete(URL)).status_code == 200
    for message in p.forge.log(REPO, PATH)[:2]:
        assert "SRW-Request:" in message
        assert f"SRW-User: {p.user}\nSRW-Via: {via}" in message


async def test_a_file_can_be_changed_and_deleted_before_the_sweep(project):
    p = project
    path = "knowledge/plans/bread.md"
    p.forge.write_outside(REPO, path, "# Bread\n")
    url = URL.replace("/soup", "/bread")
    assert (await p.http.patch(url, json={"status": "archived"})).status_code == 200
    assert "archived" in p.forge.text(REPO, path)
    assert (await p.http.delete(url)).status_code == 200
    assert not p.forge.text(REPO, path)


async def test_removing_ready_clears_the_indexed_grant(api):
    api.forge.write_outside(REPO, PATH, TEXT)
    await api.sweep()
    url = f"/bases/{HOME}/notes/soup"
    await api.ask("PATCH", url, json={"tags_add": ["ready"]})
    grant = (await ticket(api))["ready_at"]
    assert isinstance(grant, datetime)
    await api.ask("PATCH", url, json={"tags_add": ["warm"]})
    assert (await ticket(api))["ready_at"] == grant
    await api.ask("PATCH", url, json={"tags_remove": ["ready"]})
    assert "ready_at" not in api.forge.text(REPO, PATH)
    assert (await ticket(api))["ready_at"] is None


async def test_new_routes_project_create_move_links_and_delete(project):
    p = project
    p.graph.read_note.return_value = None
    notes = f"{BASE}/notes"
    made = await p.ask(
        "POST",
        notes,
        status=201,
        json={
            "id": "bread",
            "title": "Bread",
            "body": "Add water.\n",
            "tags": ["warm"],
            "type": "plan",
            "status": "resolved",
        },
    )
    await finish_graph(p)
    p.graph.create_note.assert_called_once_with(
        PROJECT,
        "Bread",
        "plan",
        made["body"],
        note_id="bread",
        tags=["warm"],
        keywords=[],
    )
    p.graph.update_note.assert_called_once_with(PROJECT, "bread", status="resolved")
    p.graph.reset_mock()
    p.graph.read_note.return_value = {"tags": ["warm"]}
    p.forge.write_outside(REPO, PATH, TEXT + "Serve with [[bread]].\n")
    await p.sweep()
    moved = await p.ask(
        "PATCH",
        notes + "/bread",
        json={
            "path": "knowledge/recipes/loaf.md",
            "title": "Loaf",
            "type": "decision",
            "status": "active",
            "append": "Bake it.",
            "tags": ["baked"],
        },
    )
    assert moved["moved_from"] == "knowledge/bread.md"
    await finish_graph(p)
    p.graph.delete_note.assert_not_called()
    calls = {call.args[1]: call.kwargs for call in p.graph.update_note.call_args_list}
    assert set(calls) == {"bread", "soup"}
    assert calls["bread"] == dict(
        title="Loaf",
        content=moved["body"],
        note_type="decision",
        status="active",
        add_tags=["baked"],
        remove_tags=["warm"],
    )
    assert calls["soup"]["content"] == (await p.get(notes + "/soup"))["body"]
    await p.ask("DELETE", notes + "/bread")
    await finish_graph(p)
    p.graph.delete_note.assert_called_once_with(PROJECT, "bread")


async def test_large_batch_and_dry_run(project):
    p = project
    changes = [dict(op="create", id=f"bowl-{i}", title=f"Bowl {i}") for i in range(26)]
    url = f"{BASE}/changes"
    await p.ask("POST", url, json={"operations": changes, "dry_run": True})
    await finish_graph(p)
    p.handle.get.assert_not_called()
    p.graph.read_note.return_value = None
    p.graph.create_note.side_effect = [RuntimeError("graph error"), *([None] * 25)]
    await p.ask("POST", url, json={"operations": changes})
    await finish_graph(p)
    assert {call.kwargs["note_id"] for call in p.graph.create_note.call_args_list} == {
        change["id"] for change in changes
    }


async def test_slow_graph_cannot_delay_a_write_or_reverse_its_order(project):
    p = project
    started, release, finished = Event(), Event(), Event()

    def read(*_):
        started.set()
        release.wait(5)
        finished.set()
        raise RuntimeError("graph down")

    p.graph.read_note.side_effect = read
    try:
        changed = await p.ask(
            "PATCH", f"{BASE}/notes/soup", json={"status": "resolved"}
        )
        assert changed["index"]["text"] == "ready"
        assert await asyncio.to_thread(started.wait, 2)
        assert (await p.http.delete(URL)).status_code == 200
        assert not finished.is_set()
        p.graph.delete_note.assert_not_called()
    finally:
        release.set()
    await finish_graph(p)
    p.graph.delete_note.assert_called_once_with(PROJECT, "soup")


async def test_disabled_graph(project):
    p = project
    p.handle.enabled = False
    assert (await p.http.patch(URL, json={"status": "resolved"})).status_code == 200
    await p.ask("DELETE", f"{BASE}/notes/soup")
    await finish_graph(p)
    p.handle.get.assert_not_called()


async def test_owner_can_set_ready_with_the_full_tag_list(project):
    project.people.roles[HOME, project.user] = "editor"
    refused = await project.ask(
        "PATCH", f"{BASE}/notes/soup", status=403, json={"tags": ["ready"]}
    )
    assert refused["detail"]["code"] == "owner_only"
    project.people.roles[HOME, project.user] = "owner"
    await project.ask("PATCH", f"{BASE}/notes/soup", json={"tags": ["herbs", "ready"]})
    assert isinstance((await ticket(project))["ready_at"], datetime)
