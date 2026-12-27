"""Which credential a mail tool sends with, and that it is renewed.

A job's credential is on its ToolContext (``runtime_actor``), as for every
other tool. ``email_send`` once read it from the orchestrator client, where
only a session puts one, so no job could send: every job was told to leave a
draft. The tests go through the tool and a real HTTP server, so the header the
orchestrator would check is the one asserted.
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest

from agent.tools.context import ToolContext
from agent.tools.email import sending
from agent.tools.email.connection import EmailToolError
from agent.tools.email.tools import create_email_tools
from shared.runtime_actor import (
    RUNTIME_ACTOR_HEADER,
    RUNTIME_ACTOR_REFRESH_HEADER,
    RuntimeActorContext,
)
from tests.test_email_tools import FakeSMTP, make_conn, make_mailbox

PROJECT = "11111111-1111-4111-8111-111111111111"


def actor(token="sra_job", *, kind="worker", lasts=timedelta(minutes=5)):
    return RuntimeActorContext(
        caller_kind=kind,
        project_id=PROJECT,
        access_credential=token,
        refresh_credential="srr_job",
        access_expires_at=datetime.now(timezone.utc) + lasts,
        refresh_expires_at=datetime.now(timezone.utc) + timedelta(days=1),
    )


@pytest.fixture
def orchestrator(monkeypatch):
    """The two routes a mail tool calls, and what it called them with."""
    calls: list[tuple[str, str | None, str]] = []
    renewal = {"status": 200}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(
                self.rfile.read(int(self.headers["Content-Length"] or 0)) or "{}"
            )
            if self.path.endswith("/refresh"):
                calls.append(
                    ("refresh", self.headers[RUNTIME_ACTOR_REFRESH_HEADER], "")
                )
                answer = {"runtime_actor": actor("sra_renewed").to_payload()}
                status = renewal["status"]
            else:
                calls.append(
                    (body["action"], self.headers[RUNTIME_ACTOR_HEADER], self.path)
                )
                status = 200
                answer = {
                    "settings": {"session": False, "footer": "Written by AI"},
                    "check": {"allowed": True},
                    "reserve": {"state": "reserved", "message_id": "m"},
                }.get(body["action"], {"state": body["action"], "message_id": "m"})
            raw = json.dumps(answer).encode()
            self.send_response(status)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("ORCHESTRATOR_URL", f"http://127.0.0.1:{server.server_port}")
    yield SimpleNamespace(calls=calls, renewal=renewal)
    server.shutdown()
    server.server_close()


def job(runtime_actor, *, client_actor=None):
    """A job's context: the client is there and holds no credential."""
    conn = make_conn(unattended=True, allowlist=["@example.com"])
    smtp = FakeSMTP()
    conn.open_smtp = lambda: smtp
    mailbox = make_mailbox()
    conn._new_mailbox = lambda: mailbox
    context = ToolContext(
        workspace_manager=None,
        datasources={"email": conn},
        runtime_actor=runtime_actor,
        orchestrator_client=SimpleNamespace(
            orchestrator_url="http://unused.invalid", runtime_actor=client_actor
        ),
        _job_id="job-1",
    )
    tool = next(t for t in create_email_tools(context) if t.name == "email_send")
    return smtp, lambda: tool.invoke(
        {"to": ["anna@example.com"], "subject": "Hi", "body": "Hello"}
    )


def test_a_job_sends_with_the_credential_on_its_context(orchestrator):
    smtp, send = job(actor())

    assert send().startswith("Sent")

    assert len(smtp.sent) == 1
    assert [call[0] for call in orchestrator.calls] == [
        "settings",
        "check",
        "reserve",
        "sent",
    ]
    assert {call[1] for call in orchestrator.calls} == {"sra_job"}


def test_a_job_that_runs_longer_than_its_credential_renews_it_once(orchestrator):
    smtp, send = job(actor(lasts=timedelta(seconds=-60)))

    assert send().startswith("Sent")

    assert len(smtp.sent) == 1
    assert orchestrator.calls[0] == ("refresh", "srr_job", "")
    assert {call[1] for call in orchestrator.calls[1:]} == {"sra_renewed"}


def test_a_refused_renewal_sends_nothing(orchestrator):
    orchestrator.renewal["status"] = 401
    smtp, send = job(actor(lasts=timedelta(seconds=-60)))

    assert "email_draft" in send()

    assert smtp.sent == []
    assert [call[0] for call in orchestrator.calls] == ["refresh"]


def test_a_job_without_a_credential_never_borrows_a_sessions(orchestrator):
    smtp, send = job(None, client_actor=actor("sra_session", kind="human"))

    assert "email_draft" in send()

    assert smtp.sent == [] and orchestrator.calls == []


def test_a_session_may_use_its_clients_credential(orchestrator):
    context = SimpleNamespace(
        _thread_id="thread-1",
        runtime_actor=None,
        orchestrator_client=SimpleNamespace(
            runtime_actor=actor("sra_session", kind="human")
        ),
    )
    sending.runtime_request(context, "submission", {"action": "check"})
    assert orchestrator.calls == [
        ("check", "sra_session", "/api/mail-runtime/submission")
    ]
    context._thread_id = None
    with pytest.raises(EmailToolError):
        sending.runtime_request(context, "submission", {"action": "check"})
