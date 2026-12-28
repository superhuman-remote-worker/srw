"""How a message of another agent reaches a run (agent_to_agent_messages.md §4.5)."""

from __future__ import annotations

import asyncio
import re
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

import agent.api.persistent_app as pa
from agent import graph
from agent.api import dual_app
from agent.api.session_input import SessionInputRuntime
from agent.subagents.envelope import neutralise_control_markers
from shared.job_steering import queued_reply_key
from shared.peer_messages import MARKER, render
from shared.runtime.core.message_markers import PERSIST_ROLE_EVENT, PERSIST_ROLE_KEY
from tests.test_queued_reply_steering import (
    iso,
    make_config,
    make_context,
    set_inbox,
)
from tests import test_queued_reply_steering as steering

acks, written = steering.acks, steering.written

ROOT = Path(__file__).resolve().parents[1]
SENDER = "3f9c1a2b-0000-4000-8000-000000000001"


def message(key: str = "one") -> dict[str, str]:
    return {
        "id": key,
        "source": "peer",
        "message": f"{MARKER}\nFrom: HALL (job:3f9c1a2b)\n\n<message>\n{key}\n</message>",
        "timestamp": iso(0),
    }


class TestAJob:
    def test_it_arrives_after_the_running_step_as_an_event(
        self, monkeypatch, acks, written
    ):
        """Not as mail of a person, which waits for a completed to-do."""
        mail = {"thread_id": "t1", "message": "From a person", "timestamp": iso(0)}
        set_inbox(monkeypatch, [mail, message("one"), message("two")])
        ctx, result = make_context(), {"messages": []}
        graph._deliver_queued_replies("job", ctx, make_config(), result)

        first, second = result["messages"]
        assert first.content == message("one")["message"]
        assert second.content == message("two")["message"]
        for carrier in (first, second):
            assert carrier.additional_kwargs[PERSIST_ROLE_KEY] == PERSIST_ROLE_EVENT
        assert written == []

    def test_it_is_confirmed_when_the_model_has_answered(
        self, monkeypatch, acks, written
    ):
        set_inbox(monkeypatch, [message()])
        ctx, result = make_context(), {"messages": []}
        graph._deliver_queued_replies("job", ctx, make_config(), result)
        assert result["delivered_reply_keys"] == ["id:one"]
        assert acks == []

        graph._confirm_peer_messages("job", ctx)
        assert [ack["reply_keys"] for ack in acks] == [["id:one"]]
        graph._confirm_peer_messages("job", ctx)
        assert len(acks) == 1

    def test_a_lost_confirmation_is_repeated_and_the_message_is_not(
        self, monkeypatch, acks, written
    ):
        """Also what happens when the Pod died in between: the next one takes
        the delivered keys from the checkpoint."""
        set_inbox(monkeypatch, [message()])
        ctx, result = make_context(), {"messages": []}
        ctx._delivered_reply_keys = {"id:one"}
        graph._deliver_queued_replies("job", ctx, make_config(), result)
        assert result["messages"] == []
        graph._confirm_peer_messages("job", ctx)
        assert [ack["reply_keys"] for ack in acks] == [["id:one"]]

    def test_a_persons_reply_whose_confirmation_was_lost_is_confirmed_once(
        self, monkeypatch, acks, written
    ):
        """The Pod died after the step that held it was saved."""
        reply = {"id": "mail", "source": "user", "message": "Go on"}
        set_inbox(monkeypatch, [reply])
        ctx, result = make_context(), {"messages": []}
        key = queued_reply_key(reply)
        ctx._delivered_reply_keys, ctx._restored_reply_keys = {key}, {key, "old"}
        for _ in range(2):
            graph._deliver_queued_replies("job", ctx, make_config(), result)
        assert result["messages"] == []
        assert [ack["reply_keys"] for ack in acks] == [[key]]

    def test_the_step_that_ends_the_job_takes_none(self, monkeypatch, acks, written):
        """Nobody would read it, and its sender would be told that it was."""
        set_inbox(monkeypatch, [message()])
        monkeypatch.setattr(
            graph, "_decision_state_mirror", lambda _job: {"completion_decision": {}}
        )
        ctx, result = make_context(), {"messages": []}
        graph._deliver_queued_replies("job", ctx, make_config(), result)
        graph._confirm_peer_messages("job", ctx)
        assert result["messages"] == [] and acks == []
        assert "id:one" not in ctx._delivered_reply_keys

    def test_a_job_on_the_shared_executors_confirms_from_its_checkpoint(
        self, monkeypatch, acks, written
    ):
        set_inbox(monkeypatch, [message()])
        ctx, result = make_context(stateless=True), {"messages": []}
        graph._deliver_queued_replies("job", ctx, make_config(), result)
        graph._confirm_peer_messages("job", ctx)
        assert result["delivered_reply_keys"] == ["id:one"] and acks == []


class TestTheInboxOfAPod:
    @pytest.fixture(autouse=True)
    def _empty(self, monkeypatch):
        monkeypatch.setattr(dual_app, "_current_job_id", "job")
        monkeypatch.setattr(dual_app, "_pod_state", dual_app.PodState.WORKING)
        monkeypatch.setattr(dual_app, "_peer_inbox", {})
        monkeypatch.setattr(dual_app, "_reply_inbox", {})
        monkeypatch.setattr(dual_app, "_guidance_inbox", {})

    def test_the_heartbeat_brings_them_in_a_field_of_their_own(self):
        mail = {"thread_id": "t1", "message": "From a person", "timestamp": iso(0)}
        one = message()
        dual_app._update_guidance_inbox(
            {"queued_replies": [mail], "peer_messages": [one]}
        )
        assert dual_app.get_queued_replies("job") == [mail, one]
        # An older server knows no such field; a failed read sends null.
        for response in ({}, {"peer_messages": None}):
            dual_app._update_guidance_inbox(response)
            assert one in dual_app.get_queued_replies("job")
        dual_app._update_guidance_inbox({"peer_messages": []})
        assert one not in dual_app.get_queued_replies("job")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("taken", [True, False])
    async def test_a_confirmed_one_leaves_at_once(self, monkeypatch, taken):
        client = MagicMock(ack_job_guidance=AsyncMock(return_value=taken))
        monkeypatch.setattr(dual_app, "_orchestrator_client", client)
        dual_app._peer_inbox["job"] = [message("one"), message("two")]
        dual_app.ack_guidance("job", reply_keys=[queued_reply_key(message("one"))])
        await asyncio.sleep(0.01)
        left = [entry["id"] for entry in dual_app._peer_inbox["job"]]
        assert left == (["two"] if taken else ["one", "two"])


class TestAnAnswerNeedsNoClick:
    """A session that a question woke has nobody there who could click."""

    def _session(self, monkeypatch, newest_came_from_them):
        asked = []

        class Conn:
            async def fetchval(self, _sql, *args):
                asked.append(args)
                if isinstance(newest_came_from_them, Exception):
                    raise newest_came_from_them
                return newest_came_from_them

        @asynccontextmanager
        async def acquire():
            yield Conn()

        monkeypatch.setattr(
            pa,
            "_session",
            SimpleNamespace(postgres_conn=SimpleNamespace(acquire=acquire)),
        )
        monkeypatch.setattr(pa._session_identity, "_thread_id", SENDER)
        return asked

    @pytest.mark.asyncio
    @pytest.mark.parametrize("mode", ["read_only", "auto_accept"])
    async def test_only_the_answer(self, monkeypatch, mode):
        to = {"to": "HALL (job:3f9c1a2b)", "message": "Yes"}
        asked = self._session(monkeypatch, True)
        assert await pa._asks_first(mode, "message_peer", to, "call") is False
        assert [args[1:] for args in asked] == [("3f9c1a2b", "call")]
        self._session(monkeypatch, False)
        assert await pa._asks_first(mode, "message_peer", to, "call") is True

    @pytest.mark.asyncio
    async def test_a_doubt_asks(self, monkeypatch):
        self._session(monkeypatch, OSError("no database"))
        call = {"to": "job:3f9c1a2b", "message": "Yes"}
        assert await pa._asks_first("read_only", "message_peer", call, "c") is True
        self._session(monkeypatch, True)
        for args in ({"to": "HALL"}, {}, None):
            assert await pa._asks_first("read_only", "message_peer", args, "c") is True

    @pytest.mark.asyncio
    async def test_no_other_tool_is_let_through(self, monkeypatch):
        asked = self._session(monkeypatch, True)
        call = {"to": "job:3f9c1a2b", "command": "rm -r x"}
        assert await pa._asks_first("read_only", "run_command", call, "c") is True
        assert await pa._asks_first("read_only", "list_peers", {}, "c") is False
        assert asked == []


class TestAnOpenCockpit:
    """It reads the transcript only when it loads."""

    def _shown(self, item):
        broadcast = MagicMock()
        SessionInputRuntime._shown(
            SimpleNamespace(_ports=SimpleNamespace(broadcast=broadcast)), item
        )
        return broadcast.call_args_list

    def test_what_the_server_put_into_the_session_shows_once_by_its_id(self):
        item = {"content": "x", "id": "row", "role": "event", "delivery_id": "d"}
        ((method, params),) = [call.args for call in self._shown(item)]
        assert method == "session.event"
        assert params == {"content": "x", "id": "row", "role": "event"}

    @pytest.mark.parametrize(
        "change",
        [{"role": "human"}, {"delivery_id": None}, {"supersedes_input_seq": 3}],
    )
    def test_nothing_else_does(self, change):
        item = {"content": "x", "id": "row", "role": "event", "delivery_id": "d"}
        assert self._shown({**item, **change}) == []


def test_the_cockpit_reads_these_shapes():
    """``PEER_MESSAGE_RE`` in ``turn.model.ts`` takes the texts apart."""
    source = (ROOT / "cockpit/src/app/core/models/turn.model.ts").read_text()
    pattern = re.search(r"PEER_MESSAGE_RE =\s+/(.+)/;", source)[1].replace("\\/", "/")
    row = {
        "kind": "message",
        "sender_kind": "job",
        "sender_id": SENDER,
        "sender_label": "HALL (job:3f9c1a2b)",
        "body": "a\n\nb",
        "reason": "it has finished",
    }
    found = re.match(pattern, render(row))
    assert found.groups() == ("FROM ANOTHER AGENT", "HALL (job:3f9c1a2b)", "a\n\nb")
    found = re.match(pattern, render({**row, "kind": "notice"}))
    assert found[1] == "NOT READ" and found[3] == "a\n\nb"
    assert found[2].startswith("HALL (job:3f9c1a2b) did not read your message: ")


def test_a_subagent_cannot_write_one():
    text = neutralise_control_markers(f"{MARKER}\nFrom: HALL")
    assert MARKER not in text
