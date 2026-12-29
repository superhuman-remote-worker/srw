"""Drive the seven MCP tools through the knowledge router and its real index."""

from unittest.mock import AsyncMock
from uuid import uuid4

from fastmcp import Client
import httpx
import pytest
import pytest_asyncio

from orchestrator.services import kb_materialize, knowledge_index
from shared.runtime.services.embedding_service import EmbeddingService
from shared.orch_surface.client import AsyncCockpitClient
from tests._kb_api import HOME, REPO, postgres, stage  # noqa: F401


@pytest_asyncio.fixture
async def tools(api, monkeypatch):
    monkeypatch.setenv("MCP_TRANSPORT", "stdio")
    monkeypatch.setenv("MCP_INTERNAL_KEY", "test-key")
    from mcp_server import server

    project = str(HOME)
    user = next(
        uid
        for (kb, uid), role in api.people.roles.items()
        if kb == HOME and role == "owner"
    )
    caller = server.CallerCtx(
        kind="mcp", user_id=user, explicit_scope=f"project:{project}"
    )
    monkeypatch.setattr(server, "_get_mcp_caller_ctx", lambda: caller)
    async with AsyncCockpitClient(
        "http://srw", transport=httpx.ASGITransport(app=api.app)
    ) as client:
        monkeypatch.setattr(server, "_get_client", lambda: client)
        yield server, user


@pytest.mark.asyncio
async def test_knowledge_tools(api, tools):
    server, user = tools
    project = str(HOME)
    job = str(uuid4())
    for name in ("bowl", "soup", "plate"):
        api.forge.write_outside(
            REPO,
            f"knowledge/recipes/{name}.md",
            f"---\ntype: issue\ntags: [herbs]\njob: {job}\nconfidence: high\n---\n"
            f"# {name.title()}\n\n## Method\n\nAdd thyme to {name}.\n"
            + ("See [[bowl]] and [[spoon]].\n" if name == "soup" else ""),
        )
    await api.sweep()
    api.model = False
    summary = await server.get_knowledge_summary(project)
    assert "issue: 3" in summary and "Recent notes:" in summary
    assert "Index:" in summary and "skipped files" in summary
    assert "Skipped knowledge/broken.md" in summary
    filters = {
        "job_id": job,
        "note_type": "issue",
        "status": "active",
        "tag": "herbs",
    }
    page = await server.list_knowledge_notes(project, limit=1, offset=1, **filters)
    assert "2-2 of 3" in page and "offset=2" in page
    assert "confidence: high" in page and "Add thyme" in page
    assert "No knowledge" in await server.list_knowledge_notes(
        project, job_id=str(uuid4())
    )
    assert "No knowledge" in await server.list_knowledge_notes(
        project, offset=3, **filters
    )
    note = await server.get_knowledge_note(project, "soup")
    for value in (
        "ID: soup",
        "knowledge/recipes/soup.md",
        "Version:",
        f"Created by job: {job}",
        "Add thyme",
        "→ Bowl (bowl)",
        "Unresolved links: spoon",
    ):
        assert value in note
    assert "← Soup (soup)" in await server.get_knowledge_note(project, "bowl")
    updated = await server.update_knowledge_note(
        project, "soup", status="resolved", add_tags=["warm"], remove_tags=["herbs"]
    )
    assert "Status: resolved" in updated and "Tags: warm" in updated
    assert "Version:" in updated and "Index:" in updated
    found = await server.search_knowledge(project, "thyme")
    assert "words only" in found and "pending" in found
    assert "Add thyme to soup" in found and "Method" in found
    deleted = await server.delete_knowledge_note(project, "soup")
    assert "restore" in deleted and "knowledge/recipes/soup.md" in deleted
    assert "irreversible" not in deleted.lower()
    for message in api.forge.log(REPO, "knowledge/recipes/soup.md")[:2]:
        assert f"SRW-User: {user}\nSRW-Via: mcp" in message
    assert "scheduled" in await server.reindex_knowledge(project, full=True)
    await api.index.tasks.drain()


@pytest.mark.asyncio
async def test_creation_job_filter(tools, api):
    server, _ = tools
    job = str(uuid4())
    empty = await server.list_knowledge_notes(str(HOME), job_id=job)
    assert "job" in empty and "header" in empty
    api.forge.write_outside(
        REPO, "knowledge/soup.md", f"---\njob: {job}\n---\n# Soup\n"
    )
    await api.sweep()
    writer = uuid4()
    await api.pool.execute(
        "UPDATE knowledge_index SET job_id=$1 WHERE kb_id=$2 AND note_id='soup'",
        writer,
        HOME,
    )
    async with Client(server.mcp) as mcp:
        listed = next(
            t for t in await mcp.list_tools() if t.name == "list_knowledge_notes"
        )
        assert "job that created" in listed.description
        assert "header" in listed.description
        args = {"project_id": str(HOME)}
        page = await mcp.call_tool("list_knowledge_notes", {**args, "job_id": job})
        assert "ID: soup" in page.content[0].text
        different = await mcp.call_tool(
            "list_knowledge_notes", {**args, "job_id": str(writer)}
        )
        assert "No knowledge" in different.content[0].text
        note = await mcp.call_tool("get_knowledge_note", {**args, "note_id": "soup"})
        assert f"Created by job: {job}" in note.content[0].text
        assert str(writer) not in note.content[0].text


@pytest.mark.asyncio
@pytest.mark.parametrize("tool", ["update_knowledge_note", "list_knowledge_notes"])
async def test_empty_status_is_refused(tools, api, tool):
    server, _ = tools
    args = {"project_id": str(HOME), "status": ""}
    if tool == "update_knowledge_note":
        args.update(note_id="old", add_tags=["herbs"])
    async with Client(server.mcp) as mcp:
        result = await mcp.call_tool(tool, args, raise_on_error=False)
        assert result.is_error
        assert "422" in result.content[0].text and "status" in result.content[0].text
    assert not api.forge.commit_calls


@pytest.mark.asyncio
async def test_knowledge_refusals(tools, api, monkeypatch):
    server, user = tools
    api.people.roles[HOME, user] = "editor"
    path = "knowledge/soup.md"
    api.forge.write_outside(REPO, path, "# Soup\n")
    await api.sweep()
    monkeypatch.setattr(kb_materialize, "pause_before_attempt", AsyncMock())
    async with Client(server.mcp) as mcp:

        async def refused(tool, **args):
            result = await mcp.call_tool(
                tool, {"project_id": str(HOME), **args}, raise_on_error=False
            )
            assert result.is_error
            text = result.content[0].text
            assert "http://" not in text and "https://" not in text
            return text

        update = "update_knowledge_note"
        owner = await refused(update, note_id="soup", add_tags=["ready"])
        assert "403" in owner and "owner_only" in owner and "Only the owner" in owner
        missing = await refused("get_knowledge_note", note_id="bread")
        assert "404" in missing and "not_found" in missing
        no_access = await refused("get_knowledge_summary", project_id=str(uuid4()))
        assert "404" in no_access and "not_found" in no_access
        api.people.roles[HOME, user] = "viewer"
        reindex = await refused("reindex_knowledge")
        assert "403" in reindex and "read_only" in reindex
        api.people.roles[HOME, user] = "editor"
        bad_filter = await refused("list_knowledge_notes", status="cold")
        assert "invalid_parameter" in bad_filter and "status" in bad_filter
        invalid = await refused(update, note_id="soup", status="hot")
        assert "422" in invalid and "status" in invalid and "active" in invalid
        limit = await refused("search_knowledge", query="soup", limit=51)
        assert "422" in limit and "limit" in limit and "50" in limit

        api.forge.down = True
        offline = await refused(update, note_id="soup", status="resolved")
        assert "storage_unavailable" in offline and "Retry-After: 5" in offline
        assert "Nothing was written" in offline
        api.forge.down = False
        api.forge.script(*(["down"] * 5))
        lost = await refused(update, note_id="soup", status="resolved")
        assert "503" in lost and "Retry-After: 5" in lost
        assert "may have been written" in lost and "read the file" in lost

        api.forge.write_outside(REPO, path, "# Stew\nKeep the recipe private.\n")
        conflict = await refused("delete_knowledge_note", note_id="soup")
        assert "412" in conflict and "version_changed" in conflict
        assert "Stew" in conflict and "Keep the recipe" not in conflict
        assert "get_knowledge_note" in conflict
        await api.sweep()
        version = (await api.get(f"/bases/{HOME}/notes/soup"))["version"]
        assert version in conflict


@pytest.mark.asyncio
async def test_file_paths_follow_notes(api, tools):
    server, _ = tools
    api.forge.push(
        REPO,
        {
            "knowledge/menu.md": "# Menu\n![Receipt](voucher.jpg)\n",
            "knowledge/voucher.jpg": b"scan",
            "knowledge/walk.pdf": b"map",
        },
    )
    await api.sweep()
    api.model = False
    mixed = await server.search_knowledge(str(HOME), "receipt")
    assert mixed.index("Menu") < mixed.index("Files:")
    assert mixed.endswith(
        '  knowledge/voucher.jpg — "Receipt" (4 bytes), shown in menu'
    )
    alone = await server.search_knowledge(str(HOME), "walk")
    assert "No knowledge" not in alone
    assert alone.endswith("Files:\n  knowledge/walk.pdf (3 bytes)")
    assert "Files:" not in await server.search_knowledge(str(HOME), "milk")


@pytest.mark.asyncio
async def test_picture_notice_without_matches(api, tools, monkeypatch):
    server, _ = tools
    api.forge.push(REPO, {"knowledge/one.jpg": b"one", "knowledge/two.png": b"two"})
    await api.sweep()
    api.model = False
    picture = EmbeddingService(model="picture", api_key="fixture")
    picture.embed_query = AsyncMock(side_effect=ConnectionError)
    monkeypatch.setattr(
        knowledge_index, "build_kb_picture_service", AsyncMock(return_value=picture)
    )
    found = await server.search_knowledge(str(HOME), "red")
    assert "No knowledge" in found
    assert "the picture model did not answer" in found
    assert "3 pictures are not ready yet" in found
