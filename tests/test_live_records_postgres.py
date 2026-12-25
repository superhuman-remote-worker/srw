"""What was said goes with its job (browser_live_talk.md §4.14), on a real store.

The whole application deletes a job over HTTP: its running talk is hung up at the
voice gateway (a fake one), its cost is written into a real usage ledger, and its
talks leave the database with the job's row.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio

from orchestrator.database.migrate import run_migrations
from orchestrator.services.live import direct, pods, retire
from orchestrator.services.live.exchange import LiveExchange, LivePod, StateBody
from orchestrator.services.usage_ledger import UsageLedger, UsageRates
from tests.test_live_start_postgres import (  # noqa: F401 (fixtures)
    BRIEFING,
    VOICE,
    db,
    desk,
    gateway,
    pg,
)

AUDIT = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/migrations/audit"
)
#: Said in the talk, and nowhere else.
SAID = "My locker is number 5513."


class _Vectors:
    """The vector store has no part in this: its retirement is answered."""

    def acquire(self):
        return self

    async def __aenter__(self):
        return AsyncMock()

    async def __aexit__(self, *_exc):
        return False


@pytest_asyncio.fixture
async def records(pg, desk, monkeypatch):  # noqa: F811
    """The desk with a usage ledger of its own, and a pod that reports the end
    of a talk once the gateway has closed it."""
    name = f"audit_{uuid4().hex[:10]}"
    admin = await asyncpg.connect(pg["dsn"])
    await admin.execute(f'CREATE DATABASE "{name}"')
    await admin.close()
    audit = await asyncpg.create_pool(
        pg["dsn"].rsplit("/", 1)[0] + f"/{name}", min_size=1, max_size=2
    )
    await run_migrations(audit, AUDIT)
    ledger = UsageLedger(audit, UsageRates(None))
    desk.app.state.resources.usage_ledger = ledger
    desk.app.state.resources.vector_db = _Vectors()
    # The pod's report is written by another copy of SRW: it has no ledger here,
    # so a cost row in these tests is the delete's own.
    exchange = LiveExchange(db=desk.db)
    pod = LivePod(
        identity_id=str(uuid4()), connector_id=desk.connector, driver="srw.gpt-live-sip"
    )
    state = SimpleNamespace(
        ledger=ledger, exchange=exchange, pod=pod, reports=True, desk=desk
    )
    close = desk.gateway._close_session

    async def closed(session, reason):
        running = session.status != "closed"
        await close(session, reason)
        if running and state.reports:
            row = await desk.db.fetchrow(
                "SELECT id FROM live_sessions WHERE provider_session_id = $1",
                session.session_id,
            )
            outcome = await exchange.state(
                pod,
                str(row["id"]),
                StateBody(
                    status="ended", close_reason="close_requested", usage_seconds=42.5
                ),
            )
            assert outcome.status == 200

    monkeypatch.setattr(desk.gateway, "_close_session", closed)

    async def talk(**body) -> SimpleNamespace:
        response = await desk.start(**body)
        assert response.status_code == 201, response.text
        answer = response.json()
        await desk.store.write_events(
            answer["session_id"],
            [{"kind": "transcript", "speaker": "caller", "text": SAID}],
        )
        return SimpleNamespace(job=answer["job_id"], session=answer["session_id"])

    async def delete(job: str):
        return await desk.client.delete(
            f"/api/jobs/{job}", headers=await desk.token(desk.owner, "jobs:write")
        )

    async def costs(session: str) -> list[asyncpg.Record]:
        return await audit.fetch(
            "SELECT * FROM usage_events WHERE source = 'live' AND source_id = $1",
            session,
        )

    async def rows(session: str) -> tuple[int, int]:
        async with desk.db.acquire() as conn:
            return (
                await conn.fetchval(
                    "SELECT count(*) FROM live_sessions WHERE id = $1", UUID(session)
                ),
                await conn.fetchval(
                    "SELECT count(*) FROM live_session_events WHERE session_id = $1",
                    UUID(session),
                ),
            )

    state.talk, state.delete, state.costs, state.rows = talk, delete, costs, rows
    yield state
    await audit.close()
    admin = await asyncpg.connect(pg["dsn"])
    await admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
    await admin.close()


async def _tables_with(db, words: str) -> list[str]:  # noqa: F811
    """Every table of the application's database that holds these words."""
    async with db.acquire() as conn:
        tables = await conn.fetch(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
        )
        return [
            table["tablename"]
            for table in tables
            if await conn.fetchval(
                f'SELECT EXISTS (SELECT 1 FROM public."{table["tablename"]}" t '
                "WHERE strpos(to_jsonb(t)::text, $1) > 0)",
                words,
            )
        ]


class TestDeletingAJob:
    @pytest.mark.asyncio
    async def test_a_running_talk_is_ended_paid_and_gone(self, records):
        front = records.desk
        kept = await records.talk()
        talk = await records.talk(briefing=BRIEFING)
        assert await _tables_with(front.db, "pool heating") == ["live_sessions"]
        [provider_id] = [
            sid for sid in front.gateway.sessions if sid != await _provider(front, kept)
        ]

        response = await records.delete(talk.job)
        assert response.status_code == 200, response.text
        engine = front.gateway.sessions[provider_id]
        assert engine.status == "closed"
        assert [call[0] for call in engine.rest_calls] == ["accept", "hangup"]
        assert await front.db.get_job(talk.job) is None
        assert await records.rows(talk.session) == (0, 0)
        # Nothing the page sent along is left anywhere either.
        assert await _tables_with(front.db, "pool heating") == []

        [cost] = await records.costs(talk.session)
        assert cost["quantity"] == Decimal("42.5")
        assert cost["resource"] == VOICE and cost["unit"] == "live-voice-second"
        assert str(cost["ref_id"]) == talk.job
        assert str(cost["user_id"]) == front.owner
        assert str(cost["project_id"]) == front.project

        # The other job's talk goes on.
        assert await records.rows(kept.session) == (1, 1)
        assert (await front.store.get(kept.session))["status"] == "active"

    @pytest.mark.asyncio
    async def test_a_talk_that_is_over_goes_too_and_is_paid_once(self, records):
        front = records.desk
        talk = await records.talk()
        records.exchange.ledger = records.ledger
        ended = StateBody(status="ended", usage_seconds=17.25)
        outcome = await records.exchange.state(records.pod, talk.session, ended)
        assert outcome.status == 200
        assert len(await records.costs(talk.session)) == 1

        assert (await records.delete(talk.job)).status_code == 200
        assert await records.rows(talk.session) == (0, 0)
        assert await _tables_with(front.db, SAID) == []
        [cost] = await records.costs(talk.session)
        assert cost["quantity"] == Decimal("17.25")
        # A talk that is over is not hung up again.
        [engine] = front.gateway.sessions.values()
        assert [call[0] for call in engine.rest_calls] == ["accept"]

    @pytest.mark.asyncio
    async def test_a_pod_that_reports_nothing_is_not_waited_for_long(
        self, records, monkeypatch
    ):
        """SRW ended the talk itself, so it knows how long it ran."""
        monkeypatch.setattr(retire, "REPORT_WAIT_SECONDS", 0.3)
        records.reports = False
        talk = await records.talk()
        await records.desk.db.execute(
            "UPDATE live_sessions SET accepted_at = now() - interval '61 seconds' "
            "WHERE id = $1",
            UUID(talk.session),
        )
        assert (await records.delete(talk.job)).status_code == 200
        assert await records.rows(talk.session) == (0, 0)
        [cost] = await records.costs(talk.session)
        assert Decimal(61) <= cost["quantity"] < Decimal(66)

    @pytest.mark.asyncio
    async def test_a_talk_that_cannot_be_ended_keeps_its_job(
        self, records, monkeypatch
    ):
        monkeypatch.setattr(retire, "END_WAIT_SECONDS", 0.6)
        talk = await records.talk()
        await records.desk.gateway.stop()
        response = await records.delete(talk.job)
        assert response.status_code == 503
        assert response.json()["detail"]["code"] == "live_talk_running"
        assert await records.desk.db.get_job(talk.job) is not None
        assert await records.rows(talk.session) == (1, 1)
        assert (await records.desk.store.get(talk.session))["status"] == "active"

        # Its longest time is over: nobody talks any more, and nobody knows
        # when it ended, so nothing is billed.
        await records.desk.db.execute(
            "UPDATE live_sessions SET accepted_at = now() - interval '2 hours' "
            "WHERE id = $1",
            UUID(talk.session),
        )
        assert (await records.delete(talk.job)).status_code == 200
        assert await records.rows(talk.session) == (0, 0)
        assert await records.costs(talk.session) == []

    @pytest.mark.asyncio
    async def test_a_talk_the_gateway_does_not_know_is_over(self, records, monkeypatch):
        monkeypatch.setattr(retire, "REPORT_WAIT_SECONDS", 0.3)
        talk = await records.talk()
        records.desk.gateway.sessions.clear()
        assert (await records.delete(talk.job)).status_code == 200
        assert await records.rows(talk.session) == (0, 0)
        assert await records.costs(talk.session) == []

    @pytest.mark.asyncio
    async def test_a_talk_that_is_just_being_handed_over_is_ended_after_it(
        self, records, monkeypatch
    ):
        """However long that takes: the time for a voice that does not answer the
        hang-up begins with the hang-up."""
        monkeypatch.setattr(retire, "END_WAIT_SECONDS", 0.3)
        front = records.desk
        front.pod.gate = asyncio.Event()
        start = asyncio.create_task(front.start())
        async with asyncio.timeout(20):
            while not front.pod.handoffs:
                await asyncio.sleep(0.01)
        session = await front.db.fetchrow(
            "SELECT id, job_id, status FROM live_sessions"
        )
        assert session["status"] == "ringing"
        delete = asyncio.create_task(records.delete(str(session["job_id"])))
        await asyncio.sleep(0.6)
        assert not delete.done()
        front.pod.gate.set()
        assert (await delete).status_code == 200
        await start
        assert await records.rows(str(session["id"])) == (0, 0)
        [engine] = front.gateway.sessions.values()
        assert engine.status == "closed"

    @pytest.mark.asyncio
    async def test_a_report_that_is_late_is_no_talk_that_goes_on(
        self, records, monkeypatch
    ):
        """The engine ended the talk: only its seconds are still missing."""
        monkeypatch.setattr(retire, "END_WAIT_SECONDS", 0.3)
        monkeypatch.setattr(retire, "REPORT_WAIT_SECONDS", 0.8)
        records.reports = False
        talk = await records.talk()
        assert (await records.delete(talk.job)).status_code == 200
        assert await records.rows(talk.session) == (0, 0)

    @pytest.mark.asyncio
    async def test_a_delete_that_fails_keeps_what_was_said(self, records):
        """The talks and the job's row are one transaction."""
        front = records.desk
        talk = await records.talk()
        await front.db.execute(
            "CREATE TABLE holds_a_job (job_id uuid REFERENCES jobs(id))"
        )
        try:
            await front.db.execute(
                "INSERT INTO holds_a_job VALUES ($1)", UUID(talk.job)
            )
            with pytest.raises(asyncpg.ForeignKeyViolationError):
                await front.db.delete_job(talk.job)
        finally:
            await front.db.execute("DROP TABLE holds_a_job")
        assert await records.rows(talk.session) == (1, 1)

    @pytest.mark.asyncio
    async def test_only_who_may_delete_the_job_ends_its_talk(self, records):
        front = records.desk
        talk = await records.talk()
        editor = await front.person()
        await front.db.add_project_member(front.project, editor, "editor")
        response = await front.client.delete(
            f"/api/jobs/{talk.job}", headers=await front.token(editor, "jobs:write")
        )
        assert response.status_code == 403
        assert (await front.store.get(talk.session))["status"] == "active"
        [engine] = front.gateway.sessions.values()
        assert engine.status == "accepted"


async def _provider(front, talk) -> str:
    return (await front.store.get(talk.session))["provider_session_id"]


class TestDeletingALine:
    @pytest.mark.asyncio
    async def test_talks_without_a_job_go_with_their_line(self, records):
        front = records.desk
        line, other = await front.line(), await front.line()

        async def refused(connector: str) -> str:
            async with front.db.acquire() as conn:
                row = await front.store.ensure_session(
                    conn,
                    connector_id=connector,
                    provider_session_id=f"rtc_{uuid4().hex}",
                    origin="api",
                )
            await front.store.transition(row["id"], "rejected")
            await front.store.write_events(
                str(row["id"]), [{"kind": "transcript", "text": SAID}]
            )
            return str(row["id"])

        gone, stays = await refused(line), await refused(other)
        with_job = await refused(line)
        job = await front.db.create_job("live job", user_id=front.owner)
        async with front.db.acquire() as conn:
            assert await front.store.bind_job(conn, with_job, job["id"])

        assert await front.db.delete_datasource(line)
        assert await records.rows(gone) == (0, 0)
        assert await records.rows(stays) == (1, 1)
        # A job keeps what was said in it, also without its line.
        assert await records.rows(with_job) == (1, 1)
        assert await front.db.delete_job(str(job["id"]))
        assert await records.rows(with_job) == (0, 0)


class TestTheClock:
    """A row nobody closed must not hold its job for ever."""

    NOW = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)

    @pytest.mark.parametrize(
        "status, age, limit, over",
        [
            ("ringing", 20, None, False),
            ("ringing", 40, None, True),
            ("active", 900, None, False),
            ("active", 940, None, True),
            ("active", 940, 1200, False),
            ("active", 1240, 1200, True),
        ],
    )
    def test_when_a_talk_is_over(self, status, age, limit, over):
        since = self.NOW - timedelta(seconds=age)
        session = {
            "status": status,
            "created_at": since,
            "accepted_at": since if status == "active" else None,
            "handoff": {"limits": {"max_duration_s": limit}} if limit else {},
        }
        assert retire._over_by_the_clock(session, self.NOW) is over

    def test_a_start_is_decided_before_its_ringing_is_over(self):
        """Else a delete would take the job from under a talk that then begins."""
        longest = direct.CREATE_TIMEOUT_SECONDS + pods.HANDOFF_TIMEOUT_SECONDS
        assert longest + 5 < retire.RINGING_SECONDS
