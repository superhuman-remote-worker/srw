"""Which job an inbound email reply reaches (``agent+<job>+<thread>@domain``).

The recipient address is written by whoever sends the mail, so its job part
must be the exact eight characters SRW wrote into the Reply-To address, never
a pattern the job lookup would match against other jobs.
"""

import time
from dataclasses import replace
from email.message import EmailMessage
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
import pytest_asyncio
from fastapi import HTTPException
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.services.imap_poller import ImapPoller

JOB_ID = UUID("3fa9c1de-0000-4000-8000-000000000001")
NOT_A_SHORT_ID = [
    "%%%%",
    "%%%%%%%%",
    "____",
    "________",
    "3fa9",
    "3fa9c1d%",
    "3fa9c1dg",
]


def _reply(to: str) -> bytes:
    message = EmailMessage()
    message["Message-ID"] = "<reply@example.test>"
    message["From"] = "Someone <someone@example.test>"
    message["To"] = to
    message.set_content("Please go on.")
    return message.as_bytes()


@pytest.fixture
def poller(monkeypatch):
    monkeypatch.setenv("AGENT_EMAIL", "agent@example.test")
    poller = ImapPoller()
    poller._db = AsyncMock()
    poller._db.message_exists_by_email_id.return_value = False
    poller._db.resolve_message_by_email_id.return_value = None
    poller._db.get_job_by_short_id.return_value = {"id": JOB_ID}
    poller._db.claim_inbound_email.return_value = True
    poller._reply_handler = AsyncMock(return_value="resume")
    return poller


@pytest.mark.asyncio
@pytest.mark.parametrize("job_part", NOT_A_SHORT_ID)
async def test_an_address_without_a_whole_short_id_reaches_no_job(poller, job_part):
    result = await poller._process_email(
        _reply(f"agent+{job_part}+t1@example.test"), time.time()
    )

    assert result == "skipped"
    poller._db.get_job_by_short_id.assert_not_awaited()
    poller._reply_handler.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("job_part", ["3fa9c1de", "3FA9C1DE"])
async def test_the_address_srw_wrote_reaches_its_job(poller, job_part):
    """In any letter case: a mail system may change it on the way."""
    result = await poller._process_email(
        _reply(f"agent+{job_part}+t1@example.test"), time.time()
    )

    assert result == "routed"
    poller._db.get_job_by_short_id.assert_awaited_once_with("3fa9c1de")
    assert poller._reply_handler.await_args.args[:2] == (str(JOB_ID), "t1")


@pytest.fixture(scope="module")
def pg_dsn():
    with PostgresContainer("postgres:16") as pg:
        yield pg.get_connection_url().replace("postgresql+psycopg2", "postgresql")


@pytest_asyncio.fixture
async def db(pg_dsn):
    store = PostgresDB(connection_string=pg_dsn)
    await store.connect()
    async with store.acquire() as conn:
        await conn.execute("CREATE TABLE IF NOT EXISTS jobs (id uuid PRIMARY KEY)")
        await conn.execute("TRUNCATE jobs")
        await conn.execute("INSERT INTO jobs (id) VALUES ($1)", JOB_ID)
    yield store
    await store.close()


@pytest.mark.asyncio
async def test_the_job_lookup_takes_only_a_whole_short_id(db):
    for short_id in ["", *NOT_A_SHORT_ID, str(JOB_ID)]:
        assert await db.get_job_by_short_id(short_id) is None, short_id
    assert await db.get_job_by_short_id("ffffffff") is None
    for short_id in ("3fa9c1de", "3FA9C1DE"):
        assert (await db.get_job_by_short_id(short_id))["id"] == JOB_ID


@pytest.mark.asyncio
async def test_officer_handoff_owns_the_email_claim(poller):
    poller._db.get_job_by_short_id.return_value = {
        "id": JOB_ID,
        "officer_role": "worker",
        "automation_id": str(JOB_ID),
    }
    result = await poller._process_email(
        _reply("agent+3fa9c1de+t1@example.test"), time.time()
    )
    assert result == "routed"
    poller._db.claim_inbound_email.assert_not_awaited()
    assert poller._reply_handler.await_args.args[-1] == "<reply@example.test>"


@pytest.mark.asyncio
async def test_a_refused_answer_to_an_officer_waits_and_is_noted(poller):
    """Its claim fell with the hand-over; the refusal is still remembered."""
    poller._db.get_job_by_short_id.return_value = {
        "id": JOB_ID,
        "officer_role": "worker",
        "automation_id": str(JOB_ID),
    }
    poller._reply_handler.side_effect = HTTPException(409, "completing")
    mail = _reply("agent+3fa9c1de+t1@example.test")

    assert await poller._process_email(mail, time.time()) == "skipped"
    poller._db.release_inbound_email.assert_awaited_once_with("<reply@example.test>")
    assert await poller._process_email(mail, time.time()) == "skipped"
    assert poller._reply_handler.await_count == 1  # not before the pause is over

    held = poller._held["<reply@example.test>"]
    poller._held["<reply@example.test>"] = replace(held, look_again=0)
    poller._reply_handler.side_effect = None
    assert await poller._process_email(mail, time.time()) == "routed"
    assert not poller._held
