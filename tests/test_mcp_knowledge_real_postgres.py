"""Drive the seven MCP tools through the knowledge router and its real index."""

from uuid import uuid4

import httpx
import pytest

from shared.orch_surface.client import AsyncCockpitClient
from tests._kb_api import HOME, REPO, postgres, stage  # noqa: F401


@pytest.mark.asyncio
async def test_knowledge_tools(api, monkeypatch):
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
    async with AsyncCockpitClient(
        "http://srw", transport=httpx.ASGITransport(app=api.app)
    ) as client:
        monkeypatch.setattr(server, "_get_client", lambda: client)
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
            job,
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
