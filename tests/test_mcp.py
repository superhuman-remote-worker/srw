"""Tests for the MCP server tools, async client, and formatters.

Covers:
- AsyncCockpitClient persistent thread methods (HTTP calls, params, error handling)
- MCP server tool functions (delegation to client, formatting, error wrapping)
- Persistent thread formatter functions (output structure, edge cases)
- MCP auth fallback (X-MCP-User-Id + X-Internal-Key header auth)
"""

import os
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

import httpx
import pytest

# Skip auth setup in server module
os.environ.setdefault("MCP_TRANSPORT", "stdio")

# The application package and the MCP SDK have independent import names.
from mcp_server import server as _mcp_server_mod  # noqa: E402


@pytest.mark.asyncio
async def test_knowledge_conflict_names_the_existing_note_without_its_text(monkeypatch):
    from fastmcp import Client

    def taken(request):
        return httpx.Response(
            409,
            json={
                "detail": {
                    "code": "id_exists",
                    "message": "There is a note 'soup' already",
                    "note": {
                        "id": "soup",
                        "title": "Herbs",
                        "version": "mint",
                        "body": "Chop.",
                    },
                }
            },
        )

    server = _mcp_server_mod
    async with (
        server.AsyncCockpitClient(
            "http://srw", transport=httpx.MockTransport(taken)
        ) as client,
        Client(server.mcp) as mcp,
    ):
        monkeypatch.setattr(server, "_get_client", lambda: client)
        result = await mcp.call_tool(
            "update_knowledge_note",
            {"project_id": "garden", "note_id": "soup", "add_tags": ["warm"]},
            raise_on_error=False,
        )
        assert result.is_error
        text = result.content[0].text
        for expected in ("id_exists", "already", "Herbs", "mint", "get_knowledge_note"):
            assert expected in text
        assert "Chop." not in text


@pytest.mark.asyncio
async def test_knowledge_tools_report_plain_refusals_and_lost_answers(monkeypatch):
    from fastmcp import Client

    def respond(request):
        if request.method == "GET":
            return httpx.Response(403, json={"detail": "Missing knowledge scope"})
        raise httpx.ReadTimeout("Lost answer")

    server = _mcp_server_mod
    async with (
        server.AsyncCockpitClient(
            "http://srw", transport=httpx.MockTransport(respond)
        ) as client,
        Client(server.mcp) as mcp,
    ):
        monkeypatch.setattr(server, "_get_client", lambda: client)
        for tool, args, expected in (
            ("list_knowledge_notes", {}, "Missing knowledge scope"),
            (
                "update_knowledge_note",
                {"note_id": "soup", "status": "active"},
                "may have been written",
            ),
            ("reindex_knowledge", {}, "get_knowledge_summary"),
        ):
            result = await mcp.call_tool(
                tool, {"project_id": "garden", **args}, raise_on_error=False
            )
            assert result.is_error
            assert expected in result.content[0].text


def test_ambiguous_mutation_is_not_labeled_as_confirmed_failure():
    error = _mcp_server_mod.MutationOutcomeUnknown("POST", "/api/jobs")

    rendered = _mcp_server_mod._format_action_error("create", "N/A", error)

    assert "unknown outcome" in rendered
    assert "failed" not in rendered.lower()


def test_typed_refusal_reads_as_its_message_not_a_dict_repr():
    """A 409 {code, message} used to reach MCP callers as a Python dict."""

    request = httpx.Request("POST", "http://orch/api/jobs/x/resume")
    response = httpx.Response(
        409,
        request=request,
        json={
            "detail": {
                "code": "job_state_conflict",
                "message": "The Job's workspace changed while this request ran.",
            }
        },
    )
    error = httpx.HTTPStatusError("conflict", request=request, response=response)

    rendered = _mcp_server_mod._format_action_error("resume", "job-1", error)

    assert "The Job's workspace changed while this request ran." in rendered
    assert "(job_state_conflict)" in rendered
    assert "{'code'" not in rendered


# ============================================================================
# Helpers
# ============================================================================


def _make_thread(
    thread_id=None,
    title="Test Session",
    status="active",
    config_name="defaults",
    permission_mode="read_only",
    project_id=None,
    agent_id=None,
    total_turns=5,
    total_tokens=1200,
    metadata=None,
):
    """Create a realistic thread dict."""
    return {
        "id": thread_id or str(uuid4()),
        "title": title,
        "status": status,
        "config_name": config_name,
        "permission_mode": permission_mode,
        "project_id": project_id,
        "agent_id": agent_id,
        "created_at": "2026-03-15T10:00:00Z",
        "last_activity": "2026-03-15T12:30:00Z",
        "ended_at": None,
        "total_turns": total_turns,
        "total_tokens": total_tokens,
        "metadata": metadata or {},
    }


def _make_message(role="assistant", content="Hello!", turn_number=1):
    """Create a realistic thread message dict."""
    return {
        "id": str(uuid4()),
        "role": role,
        "content": content,
        "tool_calls": None,
        "turn_number": turn_number,
        "metrics": None,
        "created_at": "2026-03-15T10:05:00Z",
    }


def _mock_response(json_data, status_code=200):
    """Create a mock httpx Response."""
    resp = MagicMock(spec=httpx.Response)
    resp.status_code = status_code
    resp.json.return_value = json_data
    resp.raise_for_status = MagicMock()
    if status_code >= 400:
        resp.raise_for_status.side_effect = httpx.HTTPStatusError(
            f"HTTP {status_code}",
            request=MagicMock(),
            response=resp,
        )
    return resp


# ============================================================================
# Formatter Tests
# ============================================================================


class TestFormatPersistentThreads:
    """Tests for format_persistent_threads."""

    def setup_method(self):
        from shared.orch_surface.formatters import format_persistent_threads

        self.fmt = format_persistent_threads

    def test_empty_list(self):
        assert self.fmt([]) == "No sessions found."

    def test_single_thread(self):
        threads = [_make_thread(title="My Session", status="active")]
        result = self.fmt(threads)
        assert "1 session(s)" in result
        assert "My Session" in result
        assert "[active]" in result
        assert "defaults" in result

    def test_says_when_something_was_last_said(self):
        said = {**_make_thread(), "last_message_at": "2026-12-05T10:00:00+00:00"}
        empty = {**_make_thread(), "last_message_at": None}
        result = self.fmt([said, empty])
        assert "Last message: 2026-12-05T10:00:00+00:00 |" in result
        assert "Last message: none |" in result

    def test_multiple_threads(self):
        threads = [
            _make_thread(status="active"),
            _make_thread(status="idle"),
            _make_thread(status="ended"),
        ]
        result = self.fmt(threads)
        assert "3 session(s)" in result
        assert "[active]" in result
        assert "[idle]" in result
        assert "[ended]" in result

    def test_shows_turns_and_tokens(self):
        threads = [_make_thread(total_turns=42, total_tokens=9999)]
        result = self.fmt(threads)
        assert "Turns: 42" in result
        assert "Tokens: 9999" in result


class TestFormatPersistentThreadDetail:
    """Tests for format_persistent_thread_detail."""

    def setup_method(self):
        from shared.orch_surface.formatters import format_persistent_thread_detail

        self.fmt = format_persistent_thread_detail

    def test_basic_fields(self):
        thread = _make_thread(title="Dev Session", status="active")
        result = self.fmt(thread)
        assert "Dev Session" in result
        assert "active" in result
        assert "defaults" in result
        assert "read_only" in result

    def test_shows_project_and_agent(self):
        thread = _make_thread(project_id="proj-123", agent_id="agent-456")
        result = self.fmt(thread)
        assert "proj-123" in result
        assert "agent-456" in result

    def test_shows_ended_at(self):
        thread = _make_thread(status="ended")
        thread["ended_at"] = "2026-03-15T14:00:00Z"
        result = self.fmt(thread)
        assert "Ended: 2026-03-15T14:00:00Z" in result

    def test_shows_project_ids(self):
        # Phase 1 of cloud_collaboration_model.md §9: project_ids now lives
        # at the top level of the thread response (derived from
        # thread_mounts by the orchestrator), not under metadata.
        thread = _make_thread()
        thread["project_ids"] = ["p1", "p2", "p3"]
        result = self.fmt(thread)
        assert "p1" in result
        assert "p2" in result

    def test_shows_config_override(self):
        thread = _make_thread(metadata={"config_override": {"llm": {"model": "gpt-4"}}})
        result = self.fmt(thread)
        assert "Config override" in result
        assert "gpt-4" in result

    def test_truncates_long_config_override(self):
        long_config = {"key_" + str(i): "v" * 50 for i in range(20)}
        thread = _make_thread(metadata={"config_override": long_config})
        result = self.fmt(thread)
        assert "..." in result

    def test_shows_workspace_status(self):
        thread = _make_thread(metadata={"workspace_container": {"status": "ready"}})
        result = self.fmt(thread)
        assert "Workspace: ready" in result

    def test_prints_no_pod_address(self):
        # The public Session answer carries no Pod address; a thread that
        # still has one must not bring the line back.
        thread = _make_thread(
            metadata={"workspace_container": {"status": "ready", "pod_ip": "10.0.0.5"}}
        )
        result = self.fmt(thread)
        assert "Workspace: ready" in result
        assert "10.0.0.5" not in result
        assert "Pod IP" not in result

    def test_metadata_as_string(self):
        """Handles metadata stored as JSON string (asyncpg edge case)."""
        import json

        thread = _make_thread()
        # config_override still flows through metadata after the Phase 1
        # cloud-collaboration refactor (only project_ids moved out), so it's
        # the right field to exercise the JSON-string parsing path with.
        thread["metadata"] = json.dumps(
            {"config_override": {"llm": {"model": "gpt-4"}}}
        )
        result = self.fmt(thread)
        assert "gpt-4" in result

    def test_metadata_none(self):
        thread = _make_thread()
        thread["metadata"] = None
        result = self.fmt(thread)
        assert "Thread:" in result

    @pytest.mark.parametrize(
        ("tier", "source", "line"),
        [
            ("no-internet", "project", "Network: No internet (project default)"),
            ("no-internet", "session", "Network: No internet (set on this session)"),
            (
                "internet-only",
                "installation",
                "Network: Internet only (installation default)",
            ),
            ("home-allowed", None, "Network: Home LAN allowed"),
        ],
    )
    def test_shows_the_network_and_where_it_came_from(self, tier, source, line):
        thread = _make_thread()
        thread.update(network_tier=tier, network_tier_source=source)
        assert line in self.fmt(thread).splitlines()

    def test_a_session_from_before_networks_gets_no_network_line(self):
        thread = _make_thread()
        thread.update(network_tier=None, network_tier_source=None)
        assert "Network:" not in self.fmt(thread)


class TestFormatNetwork:
    """The job, session and project details name the network the same way."""

    @pytest.mark.parametrize(
        ("source", "where"),
        [
            ("job", "set on this job"),
            ("session", "set on this session"),
            ("lineage", "from the job or session that started it"),
            ("project", "project default"),
            ("installation", "installation default"),
        ],
    )
    def test_a_job_detail_names_its_network_and_where_it_came_from(self, source, where):
        from shared.orch_surface.formatters import format_job_detail

        out = format_job_detail(
            {
                "id": "job-1",
                "status": "created",
                "network_tier": "no-internet",
                "network_tier_source": source,
            }
        )
        assert f"Network: No internet ({where})" in out.splitlines()

    def test_a_job_from_before_networks_gets_no_network_line(self):
        from shared.orch_surface.formatters import format_job_detail

        out = format_job_detail(
            {"id": "job-1", "status": "created", "network_tier": None}
        )
        assert "Network:" not in out

    @pytest.mark.parametrize(
        ("project", "view", "line"),
        [
            # The view resolves the installation's default by name.
            (
                {"network_tier": None},
                {
                    "network": {
                        "stored": None,
                        "effective": {
                            "tier": "internet-only",
                            "source": "installation",
                        },
                    }
                },
                "Network: Internet only (installation default)",
            ),
            (
                {"network_tier": "no-internet"},
                {
                    "network": {
                        "stored": "no-internet",
                        "effective": {"tier": "no-internet", "source": "project"},
                    }
                },
                "Network: No internet (project default)",
            ),
            # Without the view, the project's own value, and only the word
            # for the installation's default when the project has none.
            (
                {"network_tier": "home-allowed"},
                None,
                "Network: Home LAN allowed (project default)",
            ),
            ({"network_tier": None}, None, "Network: installation default"),
            ({}, {"stored": {}}, "Network: installation default"),
        ],
    )
    def test_a_project_detail_names_its_default_network(self, project, view, line):
        from shared.orch_surface.formatters import format_project_detail

        out = format_project_detail({"id": "p-1", "name": "Net", **project}, view)
        assert line in out.splitlines()


class TestMcpProjectTools:
    """get_project and update_project with a mocked client."""

    @pytest.fixture(autouse=True)
    def mock_client(self):
        self._mock = AsyncMock()
        with patch.object(_mcp_server_mod, "_get_client", return_value=self._mock):
            yield self._mock

    @pytest.mark.asyncio
    async def test_get_project_names_the_resolved_default_network(self, mock_client):
        mock_client.get_project.return_value = {
            "id": "p-1",
            "name": "Net",
            "network_tier": None,
        }
        mock_client.get_project_workspace_defaults.return_value = {
            "network": {
                "stored": None,
                "effective": {"tier": "internet-only", "source": "installation"},
            }
        }

        out = await _mcp_server_mod.get_project("p-1")

        mock_client.get_project_workspace_defaults.assert_awaited_once_with("p-1")
        assert "Network: Internet only (installation default)" in out.splitlines()

    @pytest.mark.asyncio
    async def test_get_project_answers_when_the_view_cannot_be_read(self, mock_client):
        mock_client.get_project.return_value = {
            "id": "p-1",
            "name": "Net",
            "network_tier": "no-internet",
        }
        request = httpx.Request(
            "GET", "http://orch/api/projects/p-1/workspace-defaults"
        )
        mock_client.get_project_workspace_defaults.side_effect = httpx.HTTPStatusError(
            "unavailable",
            request=request,
            response=httpx.Response(503, request=request),
        )

        out = await _mcp_server_mod.get_project("p-1")

        assert out.startswith("Project: Net")
        assert "Network: No internet (project default)" in out.splitlines()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", ["no-internet", ""])
    async def test_update_project_forwards_the_network(self, mock_client, value):
        mock_client.update_project.return_value = {"status": "updated"}

        await _mcp_server_mod.update_project("p-1", network_tier=value)

        # The client sends "" as null: the installation's default again.
        assert mock_client.update_project.await_args.kwargs["network_tier"] == value

    @pytest.mark.asyncio
    async def test_update_project_leaves_the_network_alone_by_default(
        self, mock_client
    ):
        mock_client.update_project.return_value = {"status": "updated"}

        await _mcp_server_mod.update_project("p-1", goal="Edited")

        assert mock_client.update_project.await_args.kwargs["network_tier"] is None


class TestFormatCreatedThread:
    """Tests for format_created_thread."""

    def setup_method(self):
        from shared.orch_surface.formatters import format_created_thread

        self.fmt = format_created_thread

    def test_shows_thread_id(self):
        result = self.fmt(
            {"thread_id": "abc-123", "status": "created"},
            config_name="persistent_defaults",
            title="My Session",
        )
        assert "abc-123" in result
        assert "My Session" in result
        assert "persistent_defaults" in result
        assert "created" in result

    def test_includes_usage_hint(self):
        result = self.fmt(
            {"thread_id": "tid-1", "status": "created"}, "defaults", "Test"
        )
        assert "get_persistent_thread" in result


class TestFormatPersistentThreadMessages:
    """Tests for format_persistent_thread_messages."""

    def setup_method(self):
        from shared.orch_surface.formatters import format_persistent_thread_messages

        self.fmt = format_persistent_thread_messages

    def test_empty_messages(self):
        data = {"thread_id": "tid-1", "messages": [], "total": 0}
        result = self.fmt(data)
        assert "No messages found" in result

    def test_single_message(self):
        data = {
            "thread_id": "tid-1",
            "messages": [_make_message(role="user", content="Hello")],
            "total": 1,
        }
        result = self.fmt(data)
        assert "1 of 1" in result
        assert "user" in result
        assert "Hello" in result

    def test_truncates_long_content(self):
        long_content = "x" * 600
        data = {
            "thread_id": "tid-1",
            "messages": [_make_message(content=long_content)],
            "total": 1,
        }
        result = self.fmt(data)
        assert "..." in result

    def test_full_content_not_truncated(self):
        long_content = "x" * 600
        data = {
            "thread_id": "tid-1",
            "messages": [_make_message(content=long_content)],
            "total": 1,
        }
        result = self.fmt(data, full_content=True)
        assert long_content in result
        assert "..." not in result

    def test_shows_tool_calls(self):
        msg = _make_message()
        msg["tool_calls"] = [
            {"name": "read_file", "arguments": {}},
            {"name": "write_file", "arguments": {}},
        ]
        data = {"thread_id": "tid-1", "messages": [msg], "total": 1}
        result = self.fmt(data)
        assert "read_file" in result
        assert "write_file" in result

    def test_pagination_hint(self):
        """Shows offset hint when more messages are available."""
        msgs = [_make_message(turn_number=i) for i in range(3)]
        data = {"thread_id": "tid-1", "messages": msgs, "total": 10}
        result = self.fmt(data)
        assert "offset=3" in result

    def test_no_pagination_hint_when_all_shown(self):
        msgs = [_make_message(turn_number=i) for i in range(3)]
        data = {"thread_id": "tid-1", "messages": msgs, "total": 3}
        result = self.fmt(data)
        assert "offset" not in result


class TestFormatPersistentThreadIde:
    """Tests for format_persistent_thread_ide."""

    def setup_method(self):
        from shared.orch_surface.formatters import format_persistent_thread_ide

        self.fmt = format_persistent_thread_ide

    def test_active_with_url(self):
        data = {
            "status": "active",
            "code_server_url": "http://proxy/ide/tid/proxy/",
            "source": "live_workspace",
            "gitea_url": "http://gitea/srw/thread-abc",
        }
        result = self.fmt(data)
        assert "active" in result
        assert "http://proxy/ide/tid/proxy/" in result
        assert "live_workspace" in result
        assert "http://gitea/srw/thread-abc" in result

    def test_unavailable(self):
        data = {"status": "unavailable", "code_server_url": None}
        result = self.fmt(data)
        assert "unavailable" in result
        assert "N/A" in result


class TestFormatThreadActionResult:
    """Tests for format_thread_action_result."""

    def setup_method(self):
        from shared.orch_surface.formatters import format_thread_action_result

        self.fmt = format_thread_action_result

    def test_basic_result(self):
        result = self.fmt("end_thread", "tid-1", {"status": "ended"})
        assert "end_thread" in result
        assert "tid-1" in result
        assert "ended" in result

    def test_extra_fields(self):
        result = self.fmt(
            "resume_thread", "tid-1", {"status": "created", "thread_id": "tid-1"}
        )
        assert "Thread: tid-1" in result
        # thread_id key is skipped (deduped with the Thread line)
        assert result.count("tid-1") == 1


# ============================================================================
# AsyncCockpitClient Tests
# ============================================================================


class TestAsyncCockpitClientPersistentThreads:
    """Tests for AsyncCockpitClient persistent thread methods."""

    @pytest.fixture
    def client(self):
        from shared.orch_surface.client import AsyncCockpitClient

        c = AsyncCockpitClient(base_url="http://localhost:8085")
        return c

    @pytest.mark.asyncio
    async def test_create_persistent_thread_default_params(self, client):
        """POST /api/persistent/threads with default body."""
        resp = _mock_response({"thread_id": "tid-1", "status": "created"})

        with patch.object(client._client, "post", AsyncMock(return_value=resp)) as mock:
            result = await client.create_persistent_thread()

            mock.assert_called_once()
            url = mock.call_args[0][0]
            body = mock.call_args[1]["json"]
            assert url == "/api/persistent/threads"
            assert body["config_name"] == "session_base"
            assert body["title"] == "Untitled Session"
            # Omitted, so the user's saved default applies.
            assert "permission_mode" not in body
            # Optional fields should NOT be in body
            assert "project_id" not in body
            assert "datasource_ids" not in body
            assert body["use_datasource_defaults"] is True
            assert "model" not in body
            assert result == {"thread_id": "tid-1", "status": "created"}

    @pytest.mark.asyncio
    async def test_create_persistent_thread_all_params(self, client):
        """POST with all optional params included."""
        resp = _mock_response({"thread_id": "tid-2", "status": "created"})

        with patch.object(client._client, "post", AsyncMock(return_value=resp)) as mock:
            await client.create_persistent_thread(
                config_name="persistent_defaults",
                title="Research Session",
                permission_mode="autonomous",
                project_id="proj-1",
                project_ids=["proj-1"],
                datasource_ids=[],
                model="openai/gpt-4",
                temperature=0.7,
            )

            body = mock.call_args[1]["json"]
            assert body["config_name"] == "persistent_defaults"
            assert body["title"] == "Research Session"
            assert body["permission_mode"] == "autonomous"
            assert body["project_id"] == "proj-1"
            assert body["project_ids"] == ["proj-1"]
            assert body["datasource_ids"] == []
            assert "use_datasource_defaults" not in body
            assert body["model"] == "openai/gpt-4"
            assert body["temperature"] == 0.7

    @pytest.mark.asyncio
    async def test_list_persistent_threads_no_filters(self, client):
        """GET /api/persistent/threads without filters."""
        resp = _mock_response({"threads": [_make_thread()]})

        with patch.object(client._client, "get", AsyncMock(return_value=resp)) as mock:
            result = await client.list_persistent_threads()

            mock.assert_called_once()
            url = mock.call_args[0][0]
            params = mock.call_args[1].get("params", {})
            assert url == "/api/persistent/threads"
            assert params == {}
            assert len(result["threads"]) == 1

    @pytest.mark.asyncio
    async def test_list_persistent_threads_with_filters(self, client):
        """GET with project_id and status filters."""
        resp = _mock_response({"threads": []})

        with patch.object(client._client, "get", AsyncMock(return_value=resp)) as mock:
            await client.list_persistent_threads(project_id="proj-1", status="active")

            params = mock.call_args[1]["params"]
            assert params["project_id"] == "proj-1"
            assert params["status"] == "active"

    @pytest.mark.asyncio
    async def test_list_persistent_threads_next_page(self, client):
        """GET with a page size and the cursor of the page before."""
        resp = _mock_response({"threads": [], "next_cursor": "third"})

        with patch.object(client._client, "get", AsyncMock(return_value=resp)) as mock:
            result = await client.list_persistent_threads(limit=10, cursor="second")

            assert mock.call_args[1]["params"] == {"limit": 10, "cursor": "second"}
            assert result["next_cursor"] == "third"

    @pytest.mark.asyncio
    async def test_get_persistent_thread(self, client):
        """GET /api/persistent/threads/{id}."""
        thread = _make_thread(thread_id="tid-1")
        resp = _mock_response(thread)

        with patch.object(client._client, "get", AsyncMock(return_value=resp)) as mock:
            result = await client.get_persistent_thread("tid-1")

            url = mock.call_args[0][0]
            assert url == "/api/persistent/threads/tid-1"
            assert result["id"] == "tid-1"

    @pytest.mark.asyncio
    async def test_end_persistent_thread_soft(self, client):
        """DELETE /api/persistent/threads/{id}?permanent=false."""
        resp = _mock_response({"status": "ended"})

        with patch.object(
            client._client, "delete", AsyncMock(return_value=resp)
        ) as mock:
            result = await client.end_persistent_thread("tid-1")

            url = mock.call_args[0][0]
            params = mock.call_args[1]["params"]
            assert url == "/api/persistent/threads/tid-1"
            assert params["permanent"] is False and params["force"] is False
            assert result["status"] == "ended"

    @pytest.mark.asyncio
    async def test_end_persistent_thread_permanent(self, client):
        """DELETE with permanent=True."""
        resp = _mock_response({"status": "deleted"})

        with patch.object(
            client._client, "delete", AsyncMock(return_value=resp)
        ) as mock:
            result = await client.end_persistent_thread(
                "tid-1", permanent=True, force=True
            )

            params = mock.call_args[1]["params"]
            assert params["permanent"] is True and params["force"] is True
            assert result["status"] == "deleted"

    @pytest.mark.asyncio
    async def test_resume_persistent_thread(self, client):
        """POST /api/persistent/threads/{id}/resume."""
        resp = _mock_response({"status": "created", "thread_id": "tid-1"})

        with patch.object(client._client, "post", AsyncMock(return_value=resp)) as mock:
            result = await client.resume_persistent_thread("tid-1")

            url = mock.call_args[0][0]
            assert url == "/api/persistent/threads/tid-1/resume"
            assert result["status"] == "created"

    @pytest.mark.asyncio
    async def test_get_persistent_thread_messages(self, client):
        """GET /api/persistent/threads/{id}/messages with pagination."""
        msgs_data = {
            "messages": [_make_message()],
            "total": 1,
            "thread_id": "tid-1",
        }
        resp = _mock_response(msgs_data)

        with patch.object(client._client, "get", AsyncMock(return_value=resp)) as mock:
            result = await client.get_persistent_thread_messages(
                "tid-1", limit=50, offset=10
            )

            url = mock.call_args[0][0]
            params = mock.call_args[1]["params"]
            assert url == "/api/persistent/threads/tid-1/messages"
            assert params["limit"] == 50
            assert params["offset"] == 10
            assert result["total"] == 1

    @pytest.mark.asyncio
    async def test_get_persistent_thread_ide(self, client):
        """GET /api/persistent/threads/{id}/ide."""
        ide_data = {
            "status": "active",
            "code_server_url": "http://proxy/ide/tid-1/proxy/",
            "source": "live_workspace",
            "gitea_url": None,
        }
        resp = _mock_response(ide_data)

        with patch.object(client._client, "get", AsyncMock(return_value=resp)) as mock:
            result = await client.get_persistent_thread_ide("tid-1")

            url = mock.call_args[0][0]
            assert url == "/api/persistent/threads/tid-1/ide"
            assert result["status"] == "active"

    @pytest.mark.asyncio
    async def test_http_error_propagates(self, client):
        """Client raises on non-2xx responses."""
        resp = _mock_response({}, status_code=404)

        with patch.object(client._client, "get", AsyncMock(return_value=resp)):
            with pytest.raises(httpx.HTTPStatusError):
                await client.get_persistent_thread("nonexistent")


# ============================================================================
# MCP Server Tool Tests
# ============================================================================


@pytest.mark.asyncio
async def test_list_datasources_tool_reports_full_ids_revisions_and_cursor():
    connector_id = "11111111-2222-4333-8444-555555555555"
    mock_client = AsyncMock()
    mock_client.list_datasources.return_value = {
        "items": [
            {
                "id": connector_id,
                "name": "Application database",
                "type": "postgresql",
                "scope_mode": "projects",
                "project_ids": ["aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"],
                "policy_revision": 23,
            }
        ],
        "next_cursor": "opaque-next-page",
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=mock_client):
        result = await _mcp_server_mod.list_datasources(
            ds_type="postgresql",
            q="application",
            scope_mode="projects",
            ownership="mine",
            limit=10,
            cursor="opaque-current-page",
        )

    mock_client.list_datasources.assert_awaited_once_with(
        ds_type="postgresql",
        q="application",
        project_id=None,
        scope_mode="projects",
        auto_attach=None,
        visibility=None,
        ownership="mine",
        availability=None,
        limit=10,
        cursor="opaque-current-page",
    )
    assert connector_id in result
    assert "Policy revision: 23" in result
    assert "Next cursor: opaque-next-page" in result


@pytest.mark.asyncio
async def test_list_connector_drivers_tool_reports_levels_and_enforcement():
    mock_client = AsyncMock()
    mock_client.list_connector_drivers.return_value = {
        "protocol_version": "1.0",
        "drivers": [
            {
                "name": "srw.postgresql/v1",
                "title": "PostgreSQL",
                "legacy_type": "postgresql",
                "plane": "harness",
                "delivery_forms": ["managed_connection"],
                "supported_backends": ["sandbox"],
                "access_levels": [
                    {
                        "id": "ReadOnly",
                        "enforced_by": "READ ONLY transaction",
                        "advisory": False,
                    }
                ],
                "trust": {"tier": "builtin", "claims_declared_by_author": False},
            }
        ],
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=mock_client):
        result = await _mcp_server_mod.list_connector_drivers()

    mock_client.list_connector_drivers.assert_awaited_once_with()
    assert "srw.postgresql/v1" in result
    assert "Access ReadOnly [enforced]: READ ONLY transaction" in result

    mock_client.list_connector_drivers.side_effect = RuntimeError("down")
    with patch.object(_mcp_server_mod, "_get_client", return_value=mock_client):
        failed = await _mcp_server_mod.list_connector_drivers()
    assert "list connector drivers" in failed


@pytest.mark.asyncio
async def test_get_datasource_tool_reports_exact_management_state():
    connector_id = "11111111-2222-4333-8444-555555555555"
    mock_client = AsyncMock()
    mock_client.get_datasource.return_value = {
        "id": connector_id,
        "name": "Application database",
        "type": "postgresql",
        "scope_mode": "all",
        "project_ids": [],
        "policy_revision": 24,
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=mock_client):
        result = await _mcp_server_mod.get_datasource(connector_id)

    mock_client.get_datasource.assert_awaited_once_with(connector_id)
    assert f"ID: {connector_id}" in result
    assert "Policy revision: 24" in result


@pytest.mark.asyncio
async def test_update_datasource_tool_reports_new_policy_revision():
    mock_client = AsyncMock()
    mock_client.update_datasource.return_value = {
        "id": "connector-1",
        "scope_mode": "projects",
        "project_ids": ["project-a"],
        "auto_attach": True,
        "policy_revision": 8,
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=mock_client):
        result = await _mcp_server_mod.update_datasource(
            "connector-1",
            scope_mode="projects",
            project_ids=["project-a"],
            auto_attach=True,
            policy_revision=7,
        )

    mock_client.update_datasource.assert_awaited_once_with(
        datasource_id="connector-1",
        name=None,
        description=None,
        connection_url=None,
        credentials=None,
        cli_hint=None,
        default_branch=None,
        config=None,
        is_global=None,
        read_only=None,
        scope_mode="projects",
        project_ids=["project-a"],
        auto_attach=True,
        policy_revision=7,
        tool_name=None,
    )
    assert "Policy revision: 8" in result
    assert "Availability scope: projects" in result
    assert "Projects: project-a" in result
    assert "Notice" not in result


@pytest.mark.asyncio
async def test_update_datasource_tool_says_that_a_new_host_needs_the_secret():
    import httpx

    request = httpx.Request("PUT", "http://api/api/datasources/connector-1")
    detail = {
        "code": "connector_secret_required",
        "message": "Enter the credential again",
        "field": "/credentials/token",
    }
    refusal = httpx.HTTPStatusError(
        "Client error '400 Bad Request'",
        request=request,
        response=httpx.Response(400, json={"detail": detail}, request=request),
    )
    mock_client = AsyncMock()
    mock_client.update_datasource.side_effect = refusal

    with patch.object(_mcp_server_mod, "_get_client", return_value=mock_client):
        result = await _mcp_server_mod.update_datasource(
            "connector-1", connection_url="https://other.example.org"
        )

    assert "Enter the credential again (connector_secret_required)" in result
    assert "connector connector-1" in result


@pytest.mark.asyncio
async def test_create_datasource_tool_says_why_it_was_refused():
    """Without the grant the person reads what is missing and whom to ask, not
    the address of the orchestrator."""
    mock_client = AsyncMock()
    reason = (
        "Creating connectors requires the 'create_datasources' capability grant. "
        "Ask an administrator to grant it (Settings → Grants)."
    )
    url = "http://srw-orchestrator:8085/api/datasources"
    mock_client.create_datasource.side_effect = httpx.HTTPStatusError(
        f"Client error '403 Forbidden' for url '{url}'",
        request=httpx.Request("POST", url),
        response=httpx.Response(403, json={"detail": reason}),
    )

    with patch.object(_mcp_server_mod, "_get_client", return_value=mock_client):
        result = await _mcp_server_mod.create_datasource(name="Orders", type="postgres")

    assert reason in result
    assert "srw-orchestrator" not in result


@pytest.mark.asyncio
async def test_update_datasource_tool_reports_each_notice():
    """An edit that dropped a stored variable no connector may set says so,
    one line per notice, as the cockpit does."""
    mock_client = AsyncMock()
    mock_client.update_datasource.return_value = {
        "id": "connector-1",
        "notices": [
            "Dropped from the stored variables: NODE_OPTIONS is not a variable",
            "Dropped from the stored variables: EDITOR is not a variable",
        ],
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=mock_client):
        result = await _mcp_server_mod.update_datasource(
            "connector-1", credentials={"env_vars": {"VENDOR_TOKEN": "t"}}
        )

    lines = result.splitlines()
    assert lines[1:] == [
        "Notice: Dropped from the stored variables: NODE_OPTIONS is not a variable",
        "Notice: Dropped from the stored variables: EDITOR is not a variable",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("full", [True, False])
async def test_reindex_reports_scheduling(full):
    client = AsyncMock()
    client.reindex_knowledge.return_value = {"status": "scheduled"}
    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        result = await _mcp_server_mod.reindex_knowledge("project-1", full=full)
    client.reindex_knowledge.assert_awaited_once_with("project-1", full=full)
    assert ("Full" if full else "Incremental") in result
    assert "scheduled" in result
    assert "get_knowledge_summary" in result
    assert "skipped" not in result


@pytest.mark.asyncio
async def test_update_project_tool_names_the_stored_secrets_it_dropped():
    """A read-modify-write through get_project + update_project that changes
    an endpoint keeps none of the redacted secrets; the tool must say so."""
    mock_client = AsyncMock()
    mock_client.update_project.return_value = {
        "status": "updated",
        "dropped_hidden_keys": ["llm.api_key", "workspace.remote"],
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=mock_client):
        result = await _mcp_server_mod.update_project(
            "project-1", default_config_override={"llm": {"base_url": "https://x"}}
        )

    assert "llm.api_key" in result
    assert "workspace.remote" in result

    mock_client.update_project.return_value = {"status": "updated"}
    with patch.object(_mcp_server_mod, "_get_client", return_value=mock_client):
        result = await _mcp_server_mod.update_project("project-1", name="n")

    assert result == "Project project-1 updated (updated)."


class TestMcpPersistentThreadTools:
    """Tests for MCP server persistent thread tool functions.

    Each tool is tested in isolation by mocking _get_client() to return
    a mock AsyncCockpitClient.
    """

    @pytest.fixture(autouse=True)
    def mock_client(self):
        """Provide a mock client via _get_client()."""
        self._mock = AsyncMock()
        with patch.object(_mcp_server_mod, "_get_client", return_value=self._mock):
            yield self._mock

    @pytest.mark.asyncio
    async def test_create_persistent_thread_success(self, mock_client):
        create_persistent_thread = _mcp_server_mod.create_persistent_thread

        mock_client.create_persistent_thread.return_value = {
            "thread_id": "tid-1",
            "status": "created",
        }

        result = await create_persistent_thread(title="Test", config_name="defaults")

        mock_client.create_persistent_thread.assert_awaited_once_with(
            config_name="defaults",
            title="Test",
            permission_mode=None,
            project_id=None,
            project_ids=None,
            datasource_ids=None,
            model=None,
            temperature=None,
        )
        assert "tid-1" in result
        assert "created" in result

    @pytest.mark.asyncio
    async def test_create_persistent_thread_forwards_explicit_empty_datasources(
        self, mock_client
    ):
        create_persistent_thread = _mcp_server_mod.create_persistent_thread
        mock_client.create_persistent_thread.return_value = {
            "thread_id": "tid-2",
            "status": "created",
        }

        await create_persistent_thread(datasource_ids=[])

        assert (
            mock_client.create_persistent_thread.await_args.kwargs["datasource_ids"]
            == []
        )

    @pytest.mark.asyncio
    async def test_create_persistent_thread_forwards_the_network(self, mock_client):
        mock_client.create_persistent_thread.return_value = {
            "thread_id": "tid-3",
            "status": "created",
        }

        await _mcp_server_mod.create_persistent_thread(network_tier="no-internet")

        assert (
            mock_client.create_persistent_thread.await_args.kwargs["network_tier"]
            == "no-internet"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "projects",
        [
            {"project_ids": ["proj-1", "proj-2"]},
            {"project_id": "proj-1", "project_ids": ["proj-2"]},
        ],
        ids=["two_project_ids", "project_id_plus_another"],
    )
    async def test_create_persistent_thread_refuses_a_second_project(
        self, mock_client, projects
    ):
        """Refused before the workspace lookup, which would otherwise search
        without a project and could report a misleading 'no such template'."""
        create_persistent_thread = _mcp_server_mod.create_persistent_thread

        result = await create_persistent_thread(workspace="my-template", **projects)

        assert result == (
            "Refusing to create the session: A Session can belong to one "
            "project at most. Pick one project, or none."
        )
        # The MCP image cannot import orchestrator code, so the words are
        # repeated there; this keeps them equal to the server's 422 detail.
        from orchestrator.services.thread_project_authorization import (
            ONE_PROJECT_PER_SESSION_DETAIL,
        )

        assert result.endswith(ONE_PROJECT_PER_SESSION_DETAIL)
        mock_client.create_persistent_thread.assert_not_awaited()
        mock_client.list_manifest_resources.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_create_persistent_thread_same_project_in_both_fields_is_one(
        self, mock_client
    ):
        create_persistent_thread = _mcp_server_mod.create_persistent_thread
        mock_client.create_persistent_thread.return_value = {
            "thread_id": "tid-3",
            "status": "created",
        }

        await create_persistent_thread(project_id="proj-1", project_ids=["proj-1"])

        kwargs = mock_client.create_persistent_thread.await_args.kwargs
        assert kwargs["project_id"] == "proj-1"
        assert kwargs["project_ids"] == ["proj-1"]

    @pytest.mark.asyncio
    async def test_create_persistent_thread_error(self, mock_client):
        create_persistent_thread = _mcp_server_mod.create_persistent_thread

        mock_client.create_persistent_thread.side_effect = httpx.HTTPStatusError(
            "500", request=MagicMock(), response=MagicMock(status_code=500)
        )

        result = await create_persistent_thread()

        assert "failed" in result.lower()

    @pytest.mark.asyncio
    async def test_list_persistent_threads(self, mock_client):
        list_persistent_threads = _mcp_server_mod.list_persistent_threads

        threads = [_make_thread(status="active"), _make_thread(status="idle")]
        mock_client.list_persistent_threads.return_value = {"threads": threads}

        result = await list_persistent_threads(status="active")

        mock_client.list_persistent_threads.assert_awaited_once_with(
            project_id=None, status="active", limit=50, cursor=None
        )
        assert "2 session(s)" in result
        assert result.endswith("Next cursor: none")

    @pytest.mark.asyncio
    async def test_list_persistent_threads_pages(self, mock_client):
        """The answer names the next cursor, and takes the one before."""
        mock_client.list_persistent_threads.return_value = {
            "threads": [_make_thread()],
            "next_cursor": "third",
        }

        result = await _mcp_server_mod.list_persistent_threads(limit=1, cursor="second")

        mock_client.list_persistent_threads.assert_awaited_once_with(
            project_id=None, status=None, limit=1, cursor="second"
        )
        assert result.endswith("Next cursor: third")

    @pytest.mark.asyncio
    async def test_list_persistent_threads_empty(self, mock_client):
        list_persistent_threads = _mcp_server_mod.list_persistent_threads

        mock_client.list_persistent_threads.return_value = {"threads": []}

        result = await list_persistent_threads()

        assert "No sessions found" in result

    @pytest.mark.asyncio
    async def test_get_persistent_thread(self, mock_client):
        get_persistent_thread = _mcp_server_mod.get_persistent_thread

        thread = _make_thread(thread_id="tid-1", title="My Session")
        mock_client.get_persistent_thread.return_value = thread

        result = await get_persistent_thread("tid-1")

        mock_client.get_persistent_thread.assert_awaited_once_with("tid-1")
        assert "My Session" in result
        assert "tid-1" in result

    @pytest.mark.asyncio
    async def test_end_persistent_thread_soft(self, mock_client):
        end_persistent_thread = _mcp_server_mod.end_persistent_thread

        mock_client.end_persistent_thread.return_value = {"status": "ended"}

        result = await end_persistent_thread("tid-1")

        mock_client.end_persistent_thread.assert_awaited_once_with(
            "tid-1", permanent=False, force=False
        )
        assert "ended" in result
        assert "end_thread" in result

    @pytest.mark.asyncio
    async def test_end_persistent_thread_permanent(self, mock_client):
        end_persistent_thread = _mcp_server_mod.end_persistent_thread

        mock_client.end_persistent_thread.return_value = {"status": "deleted"}

        result = await end_persistent_thread("tid-1", permanent=True)

        mock_client.end_persistent_thread.assert_awaited_once_with(
            "tid-1", permanent=True, force=False
        )
        assert "deleted" in result
        assert "delete_thread" in result

    @pytest.mark.asyncio
    async def test_end_persistent_thread_without_its_uploads(self, mock_client):
        """A folder that never uploads does not keep the session for ever, and
        the agent reads what was lost."""
        mock_client.end_persistent_thread.return_value = {
            "status": "deleted",
            "lost_uploads": [{"folder": "docs", "count": 1, "files": ["a.txt"]}],
        }

        result = await _mcp_server_mod.end_persistent_thread(
            "tid-1", permanent=True, force=True
        )

        mock_client.end_persistent_thread.assert_awaited_once_with(
            "tid-1", permanent=True, force=True
        )
        assert "a.txt" in result

    @pytest.mark.asyncio
    async def test_a_refused_delete_says_how_files_put_aside_are_kept(
        self, mock_client
    ):
        """The agent reads what the Cockpit asks a person."""
        from orchestrator.services.thread_retirement import cloud_uploads_pending

        place = "~/unsent-cloud-files/old-20261225T010000Z"
        put_aside = {"folder": "old", "count": 1, "files": ["a"], "kept_in": place}
        detail = cloud_uploads_pending([], record=[put_aside]).detail
        request = httpx.Request("DELETE", "http://test/api/persistent/threads/tid-1")
        mock_client.end_persistent_thread.side_effect = httpx.HTTPStatusError(
            "conflict",
            request=request,
            response=httpx.Response(409, json={"detail": detail}, request=request),
        )

        result = await _mcp_server_mod.end_persistent_thread("tid-1", permanent=True)

        assert place in result and "To keep them, resume the session" in result
        assert "again in a moment" not in result
        assert "~/unsent-cloud-files" in _mcp_server_mod.end_persistent_thread.__doc__

    @pytest.mark.asyncio
    async def test_end_persistent_thread_error(self, mock_client):
        end_persistent_thread = _mcp_server_mod.end_persistent_thread

        mock_client.end_persistent_thread.side_effect = Exception("DB down")

        result = await end_persistent_thread("tid-1")

        assert "failed" in result.lower()
        assert "tid-1" in result

    @pytest.mark.asyncio
    async def test_resume_persistent_thread_success(self, mock_client):
        resume_persistent_thread = _mcp_server_mod.resume_persistent_thread

        mock_client.resume_persistent_thread.return_value = {
            "status": "created",
            "thread_id": "tid-1",
        }

        result = await resume_persistent_thread("tid-1")

        mock_client.resume_persistent_thread.assert_awaited_once_with(
            "tid-1", acknowledge=None
        )
        assert "created" in result
        assert "resume_thread" in result

    @pytest.mark.asyncio
    async def test_resume_persistent_thread_forwards_acknowledge(self, mock_client):
        resume_persistent_thread = _mcp_server_mod.resume_persistent_thread

        mock_client.resume_persistent_thread.return_value = {
            "status": "created",
            "thread_id": "tid-1",
        }

        result = await resume_persistent_thread("tid-1", acknowledge=["connector:abc"])

        mock_client.resume_persistent_thread.assert_awaited_once_with(
            "tid-1", acknowledge=["connector:abc"]
        )
        assert "created" in result

    @pytest.mark.asyncio
    async def test_resume_persistent_thread_error(self, mock_client):
        resume_persistent_thread = _mcp_server_mod.resume_persistent_thread

        mock_client.resume_persistent_thread.side_effect = Exception("409 conflict")

        result = await resume_persistent_thread("tid-1")

        assert "failed" in result.lower()

    @pytest.mark.asyncio
    async def test_get_persistent_thread_messages(self, mock_client):
        get_thread_messages = _mcp_server_mod.get_persistent_thread_messages

        msgs = [_make_message(role="user", content="Hi", turn_number=1)]
        mock_client.get_persistent_thread_messages.return_value = {
            "messages": msgs,
            "total": 1,
            "thread_id": "tid-1",
        }

        result = await get_thread_messages("tid-1", limit=25, offset=0)

        mock_client.get_persistent_thread_messages.assert_awaited_once_with(
            "tid-1", limit=25, offset=0
        )
        assert "user" in result
        assert "Hi" in result

    @pytest.mark.asyncio
    async def test_get_persistent_thread_messages_clamps_limit(self, mock_client):
        get_thread_messages = _mcp_server_mod.get_persistent_thread_messages

        mock_client.get_persistent_thread_messages.return_value = {
            "messages": [],
            "total": 0,
            "thread_id": "tid-1",
        }

        await get_thread_messages("tid-1", limit=9999)

        # Should clamp to 500
        call_kwargs = mock_client.get_persistent_thread_messages.call_args
        assert call_kwargs[1]["limit"] == 500

    @pytest.mark.asyncio
    async def test_get_persistent_thread_messages_clamps_limit_low(self, mock_client):
        get_thread_messages = _mcp_server_mod.get_persistent_thread_messages

        mock_client.get_persistent_thread_messages.return_value = {
            "messages": [],
            "total": 0,
            "thread_id": "tid-1",
        }

        await get_thread_messages("tid-1", limit=-5)

        call_kwargs = mock_client.get_persistent_thread_messages.call_args
        assert call_kwargs[1]["limit"] == 1

    @pytest.mark.asyncio
    async def test_get_persistent_thread_ide(self, mock_client):
        get_thread_ide = _mcp_server_mod.get_persistent_thread_ide

        mock_client.get_persistent_thread_ide.return_value = {
            "status": "active",
            "code_server_url": "http://proxy/ide/tid-1/proxy/",
            "source": "live_vm",
            "gitea_url": "http://gitea/srw/thread-abc",
        }

        result = await get_thread_ide("tid-1")

        mock_client.get_persistent_thread_ide.assert_awaited_once_with("tid-1")
        assert "active" in result
        assert "http://proxy/ide/tid-1/proxy/" in result
        assert "live_vm" in result


# ============================================================================
# Auth Fallback Tests
# ============================================================================


def _mock_request_with_headers(header_map: dict[str, str]) -> MagicMock:
    """Create a mock Request whose .headers.get() returns from header_map.

    ``.cookies`` is a real empty dict — Starlette's Request exposes cookies
    as a dict, and the BFF cookie path in ``get_current_user`` does
    ``request.cookies.get('srw_session')``. Leaving it as a bare MagicMock
    would return a truthy MagicMock and falsely trigger the cookie branch.
    """
    mock_request = MagicMock()
    mock_headers = MagicMock()
    mock_headers.get = lambda key, default="": header_map.get(key, default)
    mock_request.headers = mock_headers
    mock_request.cookies = {}
    return mock_request


class TestMcpAuthFallback:
    """Tests for the MCP internal header auth fallback in get_current_user."""

    @pytest.mark.asyncio
    async def test_accepts_mcp_headers(self):
        """Valid X-MCP-User-Id + X-Internal-Key returns the user."""
        from orchestrator.security.auth import get_current_user

        user_id = str(uuid4())
        # Approval now flows from the user row (app-side admission); the MCP
        # header path no longer force-sets is_approved, so the row must carry it.
        user_record = {
            "id": user_id,
            "display_name": "MCP User",
            "email": "u@t.com",
            "is_approved": True,
        }

        mock_request = _mock_request_with_headers(
            {
                "Authorization": "",
                "X-MCP-User-Id": user_id,
                "X-Internal-Key": "test-secret",
            }
        )

        mock_db = AsyncMock()
        mock_db.get_user = AsyncMock(return_value=dict(user_record))

        with patch.dict(os.environ, {"MCP_INTERNAL_KEY": "test-secret"}):
            result = await get_current_user(mock_request, mock_db)

        assert result["id"] == user_id
        assert result["is_approved"] is True
        mock_db.get_user.assert_awaited_once_with(user_id)

    @pytest.mark.asyncio
    async def test_rejects_wrong_internal_key(self):
        """Wrong X-Internal-Key raises 401."""
        from fastapi import HTTPException

        from orchestrator.security.auth import get_current_user

        mock_request = _mock_request_with_headers(
            {
                "Authorization": "",
                "X-MCP-User-Id": "some-user",
                "X-Internal-Key": "wrong-key",
            }
        )

        mock_db = AsyncMock()

        with patch.dict(os.environ, {"MCP_INTERNAL_KEY": "correct-key"}):
            with pytest.raises(HTTPException) as exc_info:
                await get_current_user(mock_request, mock_db)
            assert exc_info.value.status_code == 401

    @pytest.mark.asyncio
    async def test_rejects_missing_headers(self):
        """No Bearer and no MCP headers raises 401."""
        from fastapi import HTTPException

        from orchestrator.security.auth import get_current_user

        mock_request = _mock_request_with_headers({})

        mock_db = AsyncMock()

        with patch.dict(os.environ, {"MCP_INTERNAL_KEY": "secret"}):
            with pytest.raises(HTTPException) as exc_info:
                await get_current_user(mock_request, mock_db)
            assert exc_info.value.status_code == 401

    @pytest.mark.asyncio
    async def test_rejects_user_not_found(self):
        """Valid headers but user not in DB raises 401."""
        from fastapi import HTTPException

        from orchestrator.security.auth import get_current_user

        mock_request = _mock_request_with_headers(
            {
                "Authorization": "",
                "X-MCP-User-Id": "missing-user",
                "X-Internal-Key": "test-secret",
            }
        )

        mock_db = AsyncMock()
        mock_db.get_user = AsyncMock(return_value=None)

        with patch.dict(os.environ, {"MCP_INTERNAL_KEY": "test-secret"}):
            with pytest.raises(HTTPException) as exc_info:
                await get_current_user(mock_request, mock_db)
            assert exc_info.value.status_code == 401


class TestAsyncCockpitClientAuditChatBulk:
    """The MCP bulk readers now page the lean ``/audit`` + ``/chat`` endpoints.

    The dedicated ``/audit/bulk`` + ``/chat/bulk`` routes were removed (they
    materialized whole-job histories incl. heavy per-row metadata and OOM'd the
    orchestrator). These tests pin the new request shapes so a regression can't
    silently re-point them at the dead routes or drop the lean projection.
    """

    @pytest.fixture
    def client(self):
        from shared.orch_surface.client import AsyncCockpitClient

        return AsyncCockpitClient(base_url="http://localhost:8085")

    @pytest.mark.asyncio
    async def test_get_audit_bulk_uses_lean_audit_endpoint(self, client):
        """audit bulk -> GET /audit?lean=true with offset/limit + filter."""
        resp = _mock_response(
            {"entries": [], "total": 0, "offset": 0, "limit": 200, "hasMore": False}
        )
        with patch.object(client._client, "get", AsyncMock(return_value=resp)) as mock:
            await client.get_audit_bulk(job_id="job-1", offset=20, limit=100)

            url = mock.call_args[0][0]
            params = mock.call_args[1]["params"]
            assert url == "/api/jobs/job-1/audit"
            assert params["lean"] == "true"
            assert params["offset"] == 20
            assert params["limit"] == 100
            assert params["filter"] == "all"

    @pytest.mark.asyncio
    async def test_get_audit_bulk_passes_filter(self, client):
        """The filter category must reach the endpoint (it was dropped before)."""
        resp = _mock_response({"entries": [], "total": 0, "hasMore": False})
        with patch.object(client._client, "get", AsyncMock(return_value=resp)) as mock:
            await client.get_audit_bulk(job_id="job-1", filter_category="errors")
            assert mock.call_args[1]["params"]["filter"] == "errors"

    @pytest.mark.asyncio
    async def test_get_audit_bulk_caps_limit_at_200(self, client):
        """The lean endpoint rejects limit>200, so the client must clamp."""
        resp = _mock_response({"entries": [], "total": 0, "hasMore": False})
        with patch.object(client._client, "get", AsyncMock(return_value=resp)) as mock:
            await client.get_audit_bulk(job_id="job-1", limit=5000)
            assert mock.call_args[1]["params"]["limit"] == 200

    @pytest.mark.asyncio
    async def test_get_chat_bulk_uses_chat_endpoint(self, client):
        """chat bulk -> GET /chat with offset/limit (no /chat/bulk)."""
        resp = _mock_response(
            {"entries": [], "total": 0, "offset": 0, "limit": 200, "hasMore": False}
        )
        with patch.object(client._client, "get", AsyncMock(return_value=resp)) as mock:
            await client.get_chat_bulk(job_id="job-1", offset=10, limit=50)

            url = mock.call_args[0][0]
            params = mock.call_args[1]["params"]
            assert url == "/api/jobs/job-1/chat"
            assert params["offset"] == 10
            assert params["limit"] == 50

    @pytest.mark.asyncio
    async def test_get_chat_bulk_caps_limit_at_200(self, client):
        resp = _mock_response({"entries": [], "total": 0, "hasMore": False})
        with patch.object(client._client, "get", AsyncMock(return_value=resp)) as mock:
            await client.get_chat_bulk(job_id="job-1", limit=5000)
            assert mock.call_args[1]["params"]["limit"] == 200


@pytest.mark.asyncio
async def test_create_datasource_tool_names_what_the_agent_sees():
    """``tool_name`` reaches the API and the summary names it (connector
    names per project: graph-c03 is "graph" to its job)."""
    mock_client = AsyncMock()
    mock_client.create_datasource.return_value = {
        "id": "connector-1",
        "name": "graph-c03",
        "tool_name": "graph",
        "type": "mcp",
        "scope_mode": "projects",
        "project_ids": ["project-c03"],
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=mock_client):
        result = await _mcp_server_mod.create_datasource(
            "graph-c03",
            "mcp",
            connection_url="https://graph.example.test/mcp",
            scope_mode="projects",
            project_ids=["project-c03"],
            tool_name="graph",
        )

    assert mock_client.create_datasource.await_args.kwargs["tool_name"] == "graph"
    assert "Name: graph-c03" in result
    assert "Name the agent sees: graph" in result
