"""Simulate Microsoft endpoints offline, including pre-authorised upload and token rotation."""

import json
from types import SimpleNamespace
from uuid import uuid4
from urllib.parse import parse_qs

import httpx
import pytest
import jwt
from cryptography import x509

from agent.tools.context import ToolContext
from agent.tools.email import sending
from agent.tools.email.graph import Graph, GraphConnection, _SPECIAL
from agent.tools.email.connection import EmailToolError
from agent.tools.email.attachments import Attachment
from agent.tools.email.tools import create_email_tools
from orchestrator.services import mail_graph
from orchestrator.services.connector_drivers.mail import EmailDriver


@pytest.mark.asyncio
async def test_certificate_and_binding():
    creds = mail_graph.validate(
        {
            "tenant_id": str(uuid4()),
            "client_id": str(uuid4()),
            "mailbox": "anna@example.test",
            "generate_certificate": True,
        }
    )
    assert mail_graph.validate(creds) == creds
    assert "private_key" not in mail_graph.public_config(creds)

    def authorize(req):
        body = parse_qs(req.content.decode())
        signed = body["client_assertion"][0]
        cert = x509.load_pem_x509_certificate(creds["certificate"].encode())
        parsed = jwt.decode(
            signed, cert.public_key(), algorithms=["PS256"], audience=str(req.url)
        )
        assert parsed["iss"] == creds["client_id"]
        return httpx.Response(200, json={"access_token": "fake", "expires_in": 3600})

    async with httpx.AsyncClient(transport=httpx.MockTransport(authorize)) as client:
        assert (await mail_graph.token(creds, client))["expires_in"] == 3600
    connector = {
        "id": str(uuid4()),
        "type": "email",
        "name": "sales",
        "config": {"access": "draft"},
        "credentials": creds,
    }
    payload = EmailDriver().bind(connector, creds, ctx=None)
    assert payload["credentials"] == {
        "username": creds["mailbox"],
        "backend": "microsoft_graph",
    }
    assert "private_key" not in str(payload)
    assert payload["config"]["connector_id"] == connector["id"]


@pytest.fixture
def graph(monkeypatch):
    folder_rows = {
        key: {"id": key, "displayName": name, "totalItemCount": 1, "unreadItemCount": 1}
        for key, name in _SPECIAL.items()
    }
    row = {
        "id": "M" * 158,
        "isRead": False,
        "subject": "Größe",
        "receivedDateTime": "2026-03-01T10:00:00Z",
        "from": {"emailAddress": {"name": "A", "address": "a@example.test"}},
        "toRecipients": [],
        "body": {"contentType": "text", "content": "Good morning"},
        "parentFolderId": "inbox",
        "internetMessageId": "<a@example.test>",
        "changeKey": "initial",
    }
    calls = []
    tokens = []
    drafts = {}

    def request(req):
        calls.append(req)
        path = req.url.path.split("/anna@example.test")[-1]
        if req.url.host == "outlook.office.com":
            assert "authorization" not in req.headers
            return httpx.Response(201)
        assert req.headers["Prefer"] == 'IdType="ImmutableId"'
        assert req.headers["Authorization"] == "Bearer token" + str(len(tokens))
        if path == "/mailFolders":
            data = {"value": list(folder_rows.values())}
        elif path == "/mailFolders/inbox/messages":
            data = {"value": [row]}
        elif path.startswith("/mailFolders/inbox/messages/"):
            if path.endswith("/move"):
                row["parentFolderId"] = json.loads(req.content)["destinationId"]
            elif req.method == "PATCH":
                row.update(json.loads(req.content))
            data = row
        elif path.startswith("/mailFolders/"):
            data = folder_rows[path.split("/")[2]]
        elif path == "/messages" and req.method == "POST":
            key = "draft" + str(len(drafts))
            data = drafts[key] = {
                "id": key,
                "isDraft": True,
                "changeKey": "created",
                "parentFolderId": "drafts",
            }
        elif path.endswith("/createUploadSession"):
            data = {"uploadUrl": "https://outlook.office.com/attachment/opaque"}
        elif path.startswith("/messages/"):
            data = drafts[path.split("/")[2]]
            if path.endswith("/send"):
                data.update(isDraft=False, parentFolderId="sentitems")
            if path.endswith("/move"):
                data.update(parentFolderId=json.loads(req.content)["destinationId"])
        else:
            raise AssertionError(path)
        return httpx.Response(200, json=data)

    def auth(ctx, path, payload):
        if path == "graph-token":
            tokens.append(payload)
            return {
                "mailbox": "anna@example.test",
                "access_token": "token" + str(len(tokens)),
                "expires_in": 3600,
            }
        if payload["action"] == "settings":
            return {"session": False, "footer": "Written by AI"}
        return {"state": "reserved"}

    monkeypatch.setattr(sending, "runtime_request", auth)
    conn = GraphConnection(
        {"username": "anna@example.test"},
        {
            "access": "send",
            "recipient_allowlist": ["@example.test"],
            "unattended_send": True,
            "connector_id": str(uuid4()),
        },
    )
    conn.graph.client.close()
    conn.graph = Graph(conn, transport=httpx.MockTransport(request))
    ctx = ToolContext(datasources={"email": conn}, workspace_manager=None)
    yield SimpleNamespace(
        api=conn.graph,
        tools={t.name: t for t in create_email_tools(ctx)},
        calls=calls,
        tokens=tokens,
        drafts=drafts,
        row=row,
    )
    conn.close()


def test_graph_eight_tools_and_token_refresh(graph):
    tools = graph.tools
    assert "INBOX" in tools["email_list_folders"].invoke({})
    result = tools["email_list"].invoke({"folder": "INBOX"})
    uid = graph.api.handles[graph.row["id"]]
    assert uid in result and graph.row["id"] not in result
    assert uid in tools["email_search"].invoke({"folder": "INBOX", "subject": "Größe"})
    assert len(graph.tokens) == 1
    graph.api.expires = 0
    assert "Good morning" in tools["email_read"].invoke({"folder": "INBOX", "uid": uid})
    assert len(graph.tokens) == 2
    params = {"folder": "INBOX", "uids": [uid], "uidvalidity": str(graph.api.validity)}
    assert "Marked" in tools["email_flag"].invoke(
        {**params, "flag": "seen", "set": True}
    )
    assert graph.row["isRead"]
    assert "Draft saved" in tools["email_draft"].invoke(
        {"reply_to_uid": uid, "folder": "INBOX", "body": "Hi"}
    )
    assert "Sent —" in tools["email_send"].invoke(
        {"to": ["a@example.test"], "subject": "New", "body": "Hello"}
    )
    assert graph.api.sent("draft1")
    assert "Moved" in tools["email_move"].invoke({**params, "destination": "Archive"})
    assert graph.row["parentFolderId"] == "archive"


def test_upload_session(graph, caplog):
    caplog.set_level("INFO", logger="httpx")
    graph.api.upload(
        "/messages/x/attachments", Attachment("größe.pdf", b"x" * 4_000_000)
    )
    assert graph.calls[-1].headers["Content-Range"] == "bytes 3276800-3999999/4000000"
    assert "createUploadSession" in caplog.text
    assert "/attachment/opaque" not in caplog.text


def test_unknown_handle_and_redirect(graph, monkeypatch):
    with pytest.raises(EmailToolError):
        graph.api.identifier("2")
    monkeypatch.setattr(
        graph.api,
        "request",
        lambda *a, **kw: {"value": [], "@odata.nextLink": "https://other.invalid"},
    )
    with pytest.raises(EmailToolError):
        list(graph.api.pages("/messages"))


def test_graph_draft_changes(graph):
    draft = graph.tools["email_draft"]
    args = {"body": "One", "to": ["a@example.test"]}
    draft.invoke(args)
    first = graph.api.handles["draft0"]
    result = draft.invoke({**args, "body": "Two", "replace_draft": first})
    assert "moved to Trash" in result
    second = graph.api.handles["draft1"]
    graph.drafts["draft1"]["changeKey"] = "edited"
    assert "changed" in draft.invoke({"withdraw": True, "replace_draft": second})
    assert graph.drafts["draft1"]["parentFolderId"] == "drafts"
    assert "Only a draft" in draft.invoke({"withdraw": True, "replace_draft": first})
