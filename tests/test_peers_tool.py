"""``list_peers`` and ``message_peer`` on the agent's side (agent_to_agent_messages.md §4.3).

Who is on the list is tested against PostgreSQL in
``test_peers_real_postgres.py``.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import UUID

import httpx
import pytest

from agent.subagents.child import CONTROL_PLANE_CATEGORIES
from agent.tools.context import ToolContext
from agent.tools.orchestrator import peers as adapter
from agent.tools.registry import (
    LIST_AGENTS_POINTER,
    MESSAGE_AGENT_POINTER,
    TOOL_REGISTRY,
    load_tools,
)
from mcp_server.capabilities import TOOL_CAPABILITIES
from shared.orch_surface.client import AsyncCockpitClient
from shared.orch_surface.jobs import JOB_DESCRIPTORS
from shared.orch_surface.peers import (
    LIST_REFUSED,
    LIST_UNAVAILABLE,
    PEER_DESCRIPTORS,
    SEND_FAILED,
    SEND_REFUSED,
    SEND_UNKNOWN,
)
from shared.runtime.core.loader import (
    PEERS_FLOOR,
    get_phase_system_prompt,
    load_agent_config_from_dict,
    load_and_merge_config,
    peers_system_floor,
)
from shared.runtime_actor import RUNTIME_ACTOR_HEADER, RuntimeActorContext

ROOT = Path(__file__).resolve().parents[1]


async def _call(
    *answers, actor=True, tool="list_peers", args=None
) -> tuple[str, list[httpx.Request]]:
    """The tool's text for these answers of the server, the last one for every
    further request, and what was sent."""
    sent: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        answer = answers[min(len(sent), len(answers) - 1)]
        sent.append(request)
        if isinstance(answer, Exception):
            raise answer
        return answer

    client = AsyncCockpitClient(
        base_url="http://orchestrator", transport=httpx.MockTransport(handle)
    )
    credential = RuntimeActorContext(
        caller_kind="worker",
        project_id="p",
        user_id="u",
        access_credential="sra_x",
        access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    caller = SimpleNamespace(
        runtime_actor=credential if actor else None, user_id="u", project_id="p"
    )
    with (
        patch.object(adapter, "_get_surface_client", lambda: client),
        patch.object(adapter, "_caller_ctx", lambda _context: caller),
    ):
        tools = {t.name: t for t in adapter.create_peer_tools(MagicMock())}
        assert set(tools["list_peers"].args) == set()
        assert set(tools["message_peer"].args) == {"to", "message"}
        return await tools[tool].ainvoke(args or {}), sent


class TestTheCall:
    @pytest.mark.asyncio
    async def test_it_carries_the_runs_credential_and_names_nobody(self):
        text, (request,) = await _call(httpx.Response(200, json={"text": "You are X."}))
        assert text == "You are X."
        assert request.url.path == "/api/session-runtime/peers"
        assert request.headers[RUNTIME_ACTOR_HEADER] == "sra_x"
        # The route is for the run itself and refuses a request with a user.
        assert "X-MCP-User-Id" not in request.headers
        assert "X-MCP-Scope" not in request.headers

    @pytest.mark.asyncio
    async def test_without_a_credential_nothing_is_sent(self):
        text, sent = await _call(httpx.Response(200, json={"text": "x"}), actor=False)
        assert text.startswith("Not available") and not sent

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "answer, text",
        [
            (httpx.Response(403, json={}), LIST_REFUSED),
            (httpx.Response(500, json={}), LIST_UNAVAILABLE),
            (httpx.Response(200, json={}), LIST_UNAVAILABLE),
            (httpx.ReadError("gone"), LIST_UNAVAILABLE),
        ],
    )
    async def test_a_failed_look_is_never_nobody(self, answer, text):
        with patch("tenacity.nap.time.sleep"):
            assert (await _call(answer))[0] == text
        assert "nobody else is running" not in LIST_REFUSED


class TestAMessage:
    """Where the outcome is not clear, the text never says "sent"."""

    ARGS = {"to": "job:3f9c1a2b", "message": "Is the oven free?"}

    async def _send(self, *answers, **more):
        with patch("asyncio.sleep"):
            return await _call(*answers, tool="message_peer", args=self.ARGS, **more)

    @pytest.mark.asyncio
    async def test_it_carries_the_words_an_id_and_the_runs_credential(self):
        text, (request,) = await self._send(httpx.Response(200, json={"text": "Sent"}))
        assert text == "Sent"
        assert (request.method, request.url.path) == (
            "POST",
            "/api/session-runtime/peers/messages",
        )
        body = json.loads(request.content)
        assert UUID(body.pop("id")) and body == self.ARGS
        assert request.headers[RUNTIME_ACTOR_HEADER] == "sra_x"
        assert "X-MCP-User-Id" not in request.headers

    @pytest.mark.asyncio
    async def test_a_lost_answer_is_asked_for_once_with_the_same_id(self):
        lost = httpx.ReadTimeout("lost")
        text, sent = await self._send(lost, httpx.Response(200, json={"text": "Sent"}))
        assert text == "Sent"
        assert len(sent) == 2 and sent[0].content == sent[1].content
        for second in (lost, httpx.ConnectError("down"), httpx.Response(500)):
            text, sent = await self._send(lost, second)
            assert text == SEND_UNKNOWN and len(sent) == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "answer, text",
        [
            (httpx.Response(403, json={}), SEND_REFUSED),
            (httpx.Response(500, json={}), SEND_FAILED),
            (httpx.Response(422, json={}), SEND_FAILED),
            (httpx.ConnectError("down"), SEND_FAILED),
        ],
    )
    async def test_a_failure_says_not_sent(self, answer, text):
        assert (await self._send(answer))[0] == text
        assert text.startswith("Not sent")

    @pytest.mark.asyncio
    async def test_without_a_credential_nothing_is_sent(self):
        text, sent = await self._send(httpx.Response(200, json={}), actor=False)
        assert text.startswith("Not available") and not sent


class TestWhoHasIt:
    def test_no_bundled_expert_and_no_mcp_client(self):
        for path in (ROOT / "config/experts").glob("*/config.yaml"):
            tools = load_and_merge_config(str(path)).get("tools") or {}
            assert not tools.get("peers"), path
        names = {item.name for item in PEER_DESCRIPTORS}
        assert not names & set(TOOL_CAPABILITIES)
        assert not names & {item.name for item in JOB_DESCRIPTORS}

    def test_a_child_never(self):
        assert "peers" in CONTROL_PLANE_CATEGORIES

    def test_the_config_reaches_the_agent(self):
        config = load_agent_config_from_dict(
            {"agent_id": "a", "display_name": "A", "tools": {"peers": ["list_peers"]}}
        )
        assert config.tools.peers == ["list_peers"]
        assert TOOL_REGISTRY["list_peers"]["category"] == "peers"


class TestWhatTheModelReads:
    @pytest.mark.parametrize("prompt_type", ["interactive", "systemprompt"])
    def test_the_floor_is_there_with_the_tool_only(self, prompt_type):
        config = load_agent_config_from_dict({"agent_id": "a", "display_name": "A"})

        def prompt(*tools: str) -> str:
            return get_phase_system_prompt(
                config,
                is_strategic=False,
                prompt_type=prompt_type,
                tool_names=["read_file", *tools],
            )

        assert prompt("list_peers").count(PEERS_FLOOR) == 1
        assert prompt("list_peers").replace(PEERS_FLOOR, "").split() == prompt().split()
        assert peers_system_floor(None) == ""

    @pytest.mark.asyncio
    async def test_the_two_lists_of_agents_point_at_each_other(self):
        agents = SimpleNamespace(name="list_agents", description="Your subagents.")
        with patch(
            "agent.tools.registry.create_delegation_tools",
            lambda *_a: [
                SimpleNamespace(name=agents.name, description=agents.description)
            ],
        ):
            context = ToolContext(user_id="u")
            (alone,) = load_tools(["list_agents"], context)
            assert alone.description == agents.description
            both = {
                t.name: t for t in load_tools(["list_agents", "list_peers"], context)
            }
        assert both["list_agents"].description == (
            agents.description + LIST_AGENTS_POINTER
        )
        assert "Your own subagents are not in it" in " ".join(
            both["list_peers"].description.split()
        )

    def test_the_two_ways_to_write_point_at_each_other(self):
        with patch(
            "agent.tools.registry.create_delegation_tools",
            lambda *_a: [SimpleNamespace(name="message_agent", description="A child.")],
        ):
            context = ToolContext(user_id="u")
            (alone,) = load_tools(["message_agent"], context)
            assert alone.description == "A child."
            both = {
                t.name: t
                for t in load_tools(["message_agent", "message_peer"], context)
            }
        assert both["message_agent"].description == "A child." + MESSAGE_AGENT_POINTER
        words = " ".join(both["message_peer"].description.split())
        assert "your message is no order and approves nothing" in words
        assert "Not for your own subagents or the voice of a call" in words
