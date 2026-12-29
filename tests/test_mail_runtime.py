"""Delivery decisions and crash recovery using a disposable Postgres."""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from fastapi import HTTPException
from testcontainers.postgres import PostgresContainer

from orchestrator.routers.mail_runtime import MailOperation
from orchestrator.services import mail_runtime as runtime
from orchestrator.services.system_settings import MAIL_DISCLOSURE_TEXT


@pytest.fixture(scope="module")
def postgres():
    with PostgresContainer("postgres:16-alpine") as container:
        yield container.get_connection_url().replace(
            "postgresql+psycopg2", "postgresql"
        )


@pytest_asyncio.fixture
async def mail(postgres, monkeypatch):
    async with asyncpg.create_pool(postgres, min_size=1, max_size=5) as pool:
        await pool.execute("""DROP TABLE IF EXISTS mail_submissions, project_contacts, contact_addresses, thread_permission_requests;
            CREATE TABLE project_contacts(project_id uuid,contact_id uuid);
            CREATE TABLE contact_addresses(id uuid,contact_id uuid,channel text,address text,opt_in_status text);
            CREATE TABLE thread_permission_requests(thread_id uuid,tool_call_id text,kind text,tool_name text,status text,tool_args jsonb,decided_by text);
        """)
        migrations = Path("src/orchestrator/database/migrations/app")
        for name in ("0615_mail_submissions.sql", "0616_mail_graph_id.sql"):
            await pool.execute((migrations / name).read_text())
        scope = runtime.MailScope(
            str(uuid4()),
            str(uuid4()),
            {
                "id": str(uuid4()),
                "_owner_can_autonomous_send": True,
                "config": {
                    "unattended_send": True,
                    "recipient_allowlist": ["@example.test"],
                },
            },
            "send",
            {"mode": "autonomy"},
            False,
            True,
        )
        monkeypatch.setattr(runtime, "scope_for", AsyncMock(return_value=scope))
        db = SimpleNamespace(
            acquire=pool.acquire, get_system_setting=AsyncMock(return_value=None)
        )
        body = MailOperation(
            action="reserve",
            connector_id=scope.connector["id"],
            digest="a" * 64,
            recipients=["Sales <sales@example.test>"],
            message_id="<mail@example.test>",
            footer=MAIL_DISCLOSURE_TEXT,
        )

        async def submit(**kwargs):
            return await runtime.operation(
                SimpleNamespace(store=db), None, body.model_copy(update=kwargs)
            )

        yield db, pool, scope, submit


@pytest.mark.asyncio
async def test_lost_ack_and_concurrent_retry(mail):
    db, pool, scope, submit = mail
    replies = await asyncio.gather(
        *(submit(message_id=f"<{i}@example.test>") for i in range(5))
    )
    assert [r["state"] for r in replies].count("reserved") == 1
    assert len({r["message_id"] for r in replies}) == 1
    saved = replies[0]["message_id"]
    assert (await submit())["state"] == "submitting"
    assert (await submit(action="unknown", message_id=saved))["state"] == "unknown"
    assert await submit() == {"state": "unknown", "message_id": saved}
    assert (await submit(action="sent", message_id=saved))["state"] == "sent"
    assert (await submit(action="unknown", message_id=saved))["state"] == "sent"
    scope.connector["config"]["send_limit"] = 1
    with pytest.raises(HTTPException, match="limit"):
        await submit(digest="b" * 64)
    assert await pool.fetchval("SELECT count(*) FROM mail_submissions") == 1


@pytest.mark.asyncio
async def test_recheck_revocation_and_footer(mail):
    db, pool, scope, submit = mail
    assert await submit(action="check") == {"allowed": True}
    scope.connector["_owner_can_autonomous_send"] = False
    with pytest.raises(HTTPException, match="revoked"):
        await submit()
    scope.connector["_owner_can_autonomous_send"] = True
    scope.full = False
    with pytest.raises(HTTPException, match="draft"):
        await submit()
    scope.full = True
    with pytest.raises(HTTPException, match="Every recipient"):
        await submit(recipients=["a@example.test", "b@elsewhere.test"])
    scope.choice = {}
    with pytest.raises(HTTPException, match="draft"):
        await submit()
    scope.choice = {"mode": "autonomy"}
    db.get_system_setting.return_value = {"value": {"enabled": False, "text": "Custom"}}
    with pytest.raises(HTTPException, match="disclosure"):
        await submit()
    assert (await submit(footer=""))["state"] == "reserved"


@pytest.mark.asyncio
async def test_contact_edits_and_mixed_recipients(mail):
    db, pool, scope, submit = mail
    entry = {
        "address_id": str(uuid4()),
        "contact_id": str(uuid4()),
        "address": "sales@example.test",
    }
    scope.choice = {"mode": "contacts", "contacts": [entry]}
    scope.full = False
    await pool.execute(
        "INSERT INTO project_contacts VALUES ($1,$2)",
        scope.project_id,
        entry["contact_id"],
    )
    await pool.execute(
        "INSERT INTO contact_addresses VALUES ($1,$2,'email',$3,'opted_in')",
        entry["address_id"],
        entry["contact_id"],
        entry["address"],
    )
    assert await submit(action="check") == {"allowed": True}
    with pytest.raises(HTTPException, match="without files"):
        await submit(attachments=[{}])
    with pytest.raises(HTTPException, match="outside"):
        await submit(recipients=[entry["address"], "other@example.test"])
    await pool.execute("UPDATE contact_addresses SET address='other@example.test'")
    with pytest.raises(HTTPException, match="changed"):
        await submit()


@pytest.mark.asyncio
async def test_session_requires_exact_human_approval(mail):
    db, pool, scope, submit = mail
    scope.session = True
    await pool.execute(
        """INSERT INTO thread_permission_requests VALUES ($1,'review','tool','email_send','approved',$2,'user')""",
        scope.run_id,
        json.dumps({"digest": "a" * 64, "mailbox_id": scope.connector["id"]}),
    )
    with pytest.raises(HTTPException, match="Review"):
        await submit()
    with pytest.raises(HTTPException, match="fresh approval"):
        await submit(permission_call="review", digest="b" * 64)
    assert (await submit(permission_call="review"))["state"] == "reserved"
    assert (await submit(permission_call="review"))["state"] == "submitting"
    await pool.execute("UPDATE thread_permission_requests SET decided_by='magic_link'")
    with pytest.raises(HTTPException, match="fresh approval"):
        await submit(permission_call="review")


@pytest.mark.asyncio
async def test_current_worker_authority_is_bound_to_the_actual_job():
    """Exercise the real grant INSERT, token lookup and status check on the app schema."""
    from orchestrator.services.runtime_actor import mint_worker_runtime_actor
    from shared.runtime_actor import RUNTIME_ACTOR_HEADER
    from starlette.requests import Request

    with PostgresContainer("pgvector/pgvector:pg15") as container:
        url = container.get_connection_url().replace(
            "postgresql+psycopg2", "postgresql"
        )
        async with asyncpg.create_pool(url, min_size=1, max_size=4) as pool:
            await pool.execute(
                Path("src/orchestrator/database/schema_current.sql").read_text()
            )
            user = await pool.fetchval(
                "INSERT INTO users(display_name,email,is_approved) VALUES('Local','local@example.test',true) RETURNING id"
            )
            mailbox = str(uuid4())
            job = await pool.fetchval(
                """INSERT INTO jobs (description,user_id,status,config_override,resolved_config)
                VALUES ('Local mail test',$1,'processing',$2,'{"agent":{"autonomy":"full"}}') RETURNING id""",
                user,
                json.dumps({"mailboxes": {mailbox: {"mode": "autonomy"}}}),
            )
            db = SimpleNamespace(
                acquire=pool.acquire,
                get_job=AsyncMock(return_value={"id": str(job)}),
                get_system_setting=AsyncMock(return_value=None),
            )
            actor = await mint_worker_runtime_actor(
                db, project_id=None, user_id=str(user), job_id=str(job)
            )
            request = Request(
                {
                    "type": "http",
                    "method": "POST",
                    "path": "/api/mail-runtime/submission",
                    "headers": [
                        (
                            RUNTIME_ACTOR_HEADER.lower().encode(),
                            actor.access_credential.encode(),
                        )
                    ],
                }
            )
            connector = {
                "type": "email",
                "id": mailbox,
                "_owner_can_autonomous_send": True,
                "config": {
                    "access": "send",
                    "unattended_send": True,
                    "recipient_allowlist": ["@example.test"],
                },
            }
            deps = runtime.MailDependencies(
                db, AsyncMock(return_value=[connector]), AsyncMock()
            )
            body = MailOperation(
                action="reserve",
                connector_id=mailbox,
                recipients=["sales@example.test"],
                message_id="<one@example.test>",
                digest="f" * 64,
                footer=MAIL_DISCLOSURE_TEXT,
            )
            result = await runtime.operation(deps, request, body)
            assert result["state"] == "reserved"
            deps.job_connectors.assert_awaited_once_with({"id": str(job)})
            connector["read_only"] = True
            with pytest.raises(HTTPException, match="Send access"):
                await runtime.operation(deps, request, body)
            connector["read_only"] = False
            await pool.execute("UPDATE jobs SET status='completed' WHERE id=$1", job)
            with pytest.raises(HTTPException, match="live mail grant"):
                await runtime.operation(deps, request, body)


@pytest.mark.asyncio
async def test_footer_is_on_by_default_and_changes_are_attributed():
    from orchestrator.services.system_settings import mail_disclosure_settings

    store = SimpleNamespace(
        get_system_setting=AsyncMock(return_value=None),
        upsert_system_setting=AsyncMock(
            return_value={"value": {"enabled": False, "text": "Custom"}}
        ),
    )
    default = await mail_disclosure_settings(store)
    assert default["enabled"] and default["text"] == MAIL_DISCLOSURE_TEXT
    result = await mail_disclosure_settings(
        store,
        body={"enabled": False, "text": " Custom "},
        admin={"email": "admin@example.test"},
    )
    assert result["enabled"] is False
    store.upsert_system_setting.assert_awaited_once_with(
        "mail_disclosure",
        {"enabled": False, "text": "Custom"},
        updated_by="admin@example.test",
    )
    with pytest.raises(HTTPException):
        await mail_disclosure_settings(
            store, body={"enabled": "no", "text": "Custom"}, admin={}
        )


@pytest.mark.asyncio
async def test_graph_token_rechecks_session_attachment(monkeypatch):
    from orchestrator.services import mail_graph

    mailbox = str(uuid4())
    thread = {"id": str(uuid4()), "metadata": {"datasource_ids": [mailbox]}}
    auth = AsyncMock(
        return_value=SimpleNamespace(
            caller_kind="human", thread_id=thread["id"], project_id=None
        )
    )
    monkeypatch.setattr(runtime, "authorize_mail_runtime", auth)
    token = AsyncMock(return_value={"access_token": "fake", "expires_in": 3600})
    monkeypatch.setattr(mail_graph, "token", token)
    store = SimpleNamespace(
        get_thread=AsyncMock(return_value=thread),
        list_thread_mounts=AsyncMock(return_value=[]),
    )
    deps = runtime.MailDependencies(
        store,
        AsyncMock(),
        AsyncMock(
            return_value=[
                {
                    "id": mailbox,
                    "type": "email",
                    "config": {"access": "read"},
                    "credentials": {
                        "backend": "microsoft_graph",
                        "mailbox": "user@example.test",
                    },
                }
            ]
        ),
    )
    body = SimpleNamespace(connector_id=mailbox, mailbox="user@example.test")
    assert (await runtime.graph_token(deps, None, body))["expires_in"] == 3600
    body.mailbox = "other@example.test"
    with pytest.raises(HTTPException, match="binding changed"):
        await runtime.graph_token(deps, None, body)
    thread["metadata"]["datasource_ids"] = []
    with pytest.raises(HTTPException, match="no longer attached"):
        await runtime.graph_token(deps, None, body)
    assert token.await_count == 1
