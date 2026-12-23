"""An answer is marked as answered, delivered or read only when it was delivered."""

from __future__ import annotations

import asyncio
from email.message import EmailMessage
import imaplib
import logging
import socketserver
import threading
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from fastapi import HTTPException
import pytest

from orchestrator.services import imap_poller as imap_module
from orchestrator.services import inbound_reply
from orchestrator.services.imap_poller import ImapPoller
from orchestrator.services.inbound_reply import (
    InboundReplyDependencies,
    route_inbound_reply,
)

JOB = "11111111-1111-1111-1111-111111111111"
THREAD = "abc123"


class Funnel:
    """The reply funnel over fakes; ``calls`` is the order of what it did."""

    def __init__(self, monkeypatch, *, job, route=None, accepted):
        self.calls = []

        def step(name, result=None):
            async def call(*args, **kwargs):
                self.calls.append(name)
                return result

            return call

        store = MagicMock()
        store.get_job = AsyncMock(return_value={"id": JOB, "user_id": "u1", **job})
        store.get_message_sequence = AsyncMock(return_value=2)
        store.get_user_settings = AsyncMock(return_value={})
        store.find_message_route_for_thread = AsyncMock(return_value=route)
        store.append_queued_reply = step("write", accepted)
        store.log_message = step("log")
        monkeypatch.setattr(
            inbound_reply, "record_route_reply_resolution", step("route")
        )
        self.dependencies = InboundReplyDependencies(
            store=store,
            notifier=SimpleNamespace(resolve_source=step("feed")),
            guard_completion_control=AsyncMock(),
            completion_dispatch_guard_kwargs=dict,
            internal_resume_job=step("write", accepted),
            kick_officer_event_drain=MagicMock(),
        )

    async def reply(self, **kwargs):
        return await route_inbound_reply(
            JOB, THREAD, "Use a comma.", dependencies=self.dependencies, **kwargs
        )


BLOCKING = {
    "status": "waiting_for_reply",
    "freeze_data": {"thread_id": THREAD, "route_id": "r1"},
}
LANES = {
    "blocking": ({"job": BLOCKING}, {}),
    "queued": ({"job": {"status": "processing"}}, {}),
    "queued_on_open_route": (
        {"job": {"status": "processing"}, "route": {"state": "pending_both"}},
        {},
    ),
    "urgent": ({"job": {"status": "paused"}}, {"urgent": True}),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", LANES)
async def test_a_refused_answer_leaves_the_question_open(monkeypatch, lane):
    seed, options = LANES[lane]
    funnel = Funnel(monkeypatch, accepted=False, **seed)
    with pytest.raises(HTTPException) as refused:
        await funnel.reply(**options)
    assert refused.value.status_code == 409
    assert funnel.calls == ["write"]


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", LANES)
async def test_an_accepted_answer_settles_the_question_after_the_write(
    monkeypatch, lane
):
    seed, options = LANES[lane]
    funnel = Funnel(monkeypatch, accepted=True, **seed)
    await funnel.reply(**options)
    has_route = lane in {"blocking", "queued_on_open_route"}
    assert funnel.calls[0] == "write"
    assert sorted(funnel.calls[1:]) == (
        ["feed", "log", "route"] if has_route else ["feed", "log"]
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", LANES)
async def test_an_error_after_the_write_is_no_refusal(monkeypatch, caplog, lane):
    """The person would send the text again, and the job would get it twice."""
    seed, options = LANES[lane]
    funnel = Funnel(monkeypatch, accepted=True, **seed)
    store = funnel.dependencies.store
    job = store.get_job.return_value

    async def get_job(job_id):
        if "write" in funnel.calls:
            raise ConnectionError("lost after the write")
        return job

    store.get_job = get_job
    store.log_message = AsyncMock(side_effect=ConnectionError("lost after the write"))
    with caplog.at_level(logging.ERROR, logger=inbound_reply.__name__):
        strategy, sequence = await funnel.reply(**options)
    assert strategy and sequence == 2
    assert "feed" in funnel.calls
    store.log_message.assert_awaited_once()
    assert any(record.levelno == logging.ERROR for record in caplog.records)
    assert "comma" not in "".join(record.getMessage() for record in caplog.records)


@pytest.mark.asyncio
async def test_a_reply_that_is_only_recorded_fails_when_it_is_not_recorded(monkeypatch):
    """To a finished job the record is the delivery, so its error is not hidden."""
    funnel = Funnel(
        monkeypatch,
        job={"status": "completed"},
        route={"state": "resolved_by_user"},
        accepted=True,
    )
    funnel.dependencies.store.log_message = AsyncMock(side_effect=ConnectionError)
    with pytest.raises(ConnectionError):
        await funnel.reply()
    assert funnel.calls == []


REFUSED = HTTPException(status_code=409, detail="Job changed")
LOST = ConnectionError("connection lost")
DAY = 24 * 3600


class Claims:
    """The two tables the poller asks, shared by every replica."""

    def __init__(self):
        self.claimed, self.refused, self.delivered = set(), set(), set()
        self.release_fails = self.read_fails = False

    async def message_exists_by_email_id(self, key):
        if self.read_fails and key in self.claimed:
            raise LOST
        return key in self.delivered

    async def get_job_by_short_id(self, short_id):
        return {"id": JOB}

    async def claim_inbound_email(self, key):
        won = key not in self.claimed
        self.claimed.add(key)
        return won

    async def release_inbound_email(self, key):
        if self.release_fails:
            raise LOST
        self.claimed.discard(key)
        self.refused.add(key)

    async def inbound_email_was_refused(self, key):
        return key in self.refused


class Mailbox:
    """One mailbox with a clock; every poller of it is one replica's leader.

    ``outcomes`` answers the reply funnel by text, one entry for each try; the
    last entry stays. A callable entry is awaited.
    """

    def __init__(self, monkeypatch, **outcomes):
        self.db, self.mails, self.read, self.tries = Claims(), {}, set(), []
        self.now = 1_800_000_000.0
        self.outcomes = {text: list(steps) for text, steps in outcomes.items()}
        monkeypatch.setattr(
            imap_module,
            "time",
            SimpleNamespace(
                monotonic=lambda: self.now, time=lambda: self.now, mktime=time.mktime
            ),
        )
        self.poller = self.start_poller()

    def start_poller(self):
        poller = ImapPoller()
        poller._available, poller._agent_email = True, "agent@example.org"
        poller._db, poller._reply_handler = self.db, self.route
        poller._fetch_unseen = lambda: [
            (number, raw, received)
            for number, (raw, received) in self.mails.items()
            if number not in self.read
        ]
        poller._update_flags = self.flag
        return poller

    def restart(self):
        self.poller = self.start_poller()

    def arrive(self, text, *, thread=THREAD, message_id=True):
        mail = EmailMessage()
        if message_id:
            mail["Message-ID"] = f"<{text}@example.org>"
        mail["From"] = "Person <person@example.org>"
        mail["To"] = f"agent+{JOB[:8]}+{thread}@example.org"
        mail.set_content(text)
        number = str(len(self.mails) + 1).encode()
        self.mails[number] = (mail.as_bytes(), self.now)
        return number

    async def route(self, job_id, thread_id, text, sender, message_id):
        self.tries.append(text)
        steps = self.outcomes.get(text, ["immediate_resume"])
        step = steps.pop(0) if len(steps) > 1 else steps[0]
        if callable(step):
            step = await step()
        if isinstance(step, BaseException):
            raise step
        self.db.delivered.add(message_id)
        return step

    def flag(self, seen, unseen):
        self.read = (self.read | set(seen)) - set(unseen)

    async def poll(self, *, after=0.0, times=1):
        for _ in range(times):
            self.now += after
            await self.poller.poll_once()
        return self.tries


def warnings(caplog, words=""):
    # By level: another test file of the same process may have turned INFO on.
    found = [
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.WARNING and words in record.getMessage()
    ]
    for message in found:
        # Neither the person's address nor their words belong in a log line.
        assert JOB[:8] in message
        assert "person@" not in message and "comma" not in message
    return len(found)


UNKNOWN = "may not have been delivered"


@pytest.mark.asyncio
@pytest.mark.parametrize("message_id", [True, False])
async def test_a_refused_mail_is_offered_again_after_a_pause(monkeypatch, message_id):
    mailbox = Mailbox(monkeypatch, comma=[REFUSED, "immediate_resume"])
    mail = mailbox.arrive("comma", message_id=message_id)
    assert len(await mailbox.poll()) == 1
    assert not mailbox.db.claimed and not mailbox.read
    # Polls inside the pause leave the mail alone.
    assert len(await mailbox.poll(after=30)) == 1
    assert not mailbox.read
    assert len(await mailbox.poll(after=31)) == 2
    assert mailbox.read == {mail} and len(mailbox.db.claimed) == 1


@pytest.mark.asyncio
async def test_a_broken_message_id_does_not_stop_the_other_mails(monkeypatch):
    mailbox = Mailbox(monkeypatch)
    broken, whole = mailbox.arrive("broken"), mailbox.arrive("whole")
    raw, received = mailbox.mails[broken]
    mailbox.mails[broken] = (raw.replace(b"<broken@", b"<br\xf6ken@"), received)
    assert await mailbox.poll() == ["broken", "whole"]
    assert mailbox.read == {broken, whole}


@pytest.mark.asyncio
async def test_a_mail_that_is_always_refused_ends_with_one_warning(monkeypatch, caplog):
    mailbox = Mailbox(monkeypatch, comma=[REFUSED])
    mailbox.arrive("comma")
    with caplog.at_level(logging.WARNING, logger=imap_module.__name__):
        await mailbox.poll(after=60, times=200)
    assert len(mailbox.tries) == len(imap_module.REFUSED_RETRY_SECONDS) + 1
    assert not mailbox.read and not mailbox.db.claimed
    assert warnings(caplog, "stays unread") == warnings(caplog) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["connection_lost", "poller_stopped", "release_failed", "read_failed"]
)
async def test_a_mail_with_an_unknown_outcome_is_neither_read_nor_sent_twice(
    monkeypatch, caplog, case
):
    step = {
        "poller_stopped": asyncio.CancelledError(),
        "release_failed": REFUSED,
    }.get(case, LOST)
    mailbox = Mailbox(monkeypatch, comma=[step])
    mailbox.db.release_fails = case == "release_failed"
    mailbox.db.read_fails = case == "read_failed"
    mailbox.arrive("comma")
    with caplog.at_level(logging.WARNING, logger=imap_module.__name__):
        if case == "poller_stopped":
            with pytest.raises(asyncio.CancelledError):
                await mailbox.poll()
            mailbox.restart()
        else:
            await mailbox.poll()
        # One pause first: another leader may be routing it now.
        await mailbox.poll(after=30, times=2)
        assert warnings(caplog, UNKNOWN) == 0
        mailbox.db.release_fails = False
        await mailbox.poll(after=60, times=100)
    assert mailbox.tries == ["comma"]
    assert not mailbox.read and len(mailbox.db.claimed) == 1
    # A read that fails at the first look is only tried again: nothing is known.
    assert warnings(caplog, UNKNOWN) == (0 if case == "read_failed" else 1)


@pytest.mark.asyncio
async def test_a_failed_read_behind_a_lost_claim_is_an_unknown_outcome(
    monkeypatch, caplog
):
    mailbox = Mailbox(monkeypatch, comma=[LOST])
    mailbox.arrive("comma")
    await mailbox.poll()
    caplog.clear()
    answers = iter([False, LOST] * 2)

    async def read(key):
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(mailbox.db, "message_exists_by_email_id", read)
    with caplog.at_level(logging.WARNING, logger=imap_module.__name__):
        await mailbox.poll(after=30)
        await mailbox.poll(after=600, times=5)
    assert mailbox.tries == ["comma"] and not mailbox.read
    assert warnings(caplog, UNKNOWN) == warnings(caplog) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("first", ["delivers", "is_refused"])
async def test_a_second_leader_waits_for_the_first(monkeypatch, caplog, first):
    routing, go = asyncio.Event(), asyncio.Event()

    async def slow():
        routing.set()
        await go.wait()
        return "immediate_resume" if first == "delivers" else REFUSED

    mailbox = Mailbox(monkeypatch, comma=[slow, "immediate_resume"])
    mail = mailbox.arrive("comma")
    leader = asyncio.create_task(mailbox.poller.poll_once())
    await asyncio.wait_for(routing.wait(), 5)
    mailbox.restart()
    with caplog.at_level(logging.WARNING, logger=imap_module.__name__):
        await mailbox.poll()
        assert mailbox.tries == ["comma"] and not mailbox.read
        go.set()
        await leader
        mailbox.read.clear()
        await mailbox.poll(after=600)
    assert mailbox.tries == ["comma"] * (1 if first == "delivers" else 2)
    assert mailbox.read == {mail}
    assert warnings(caplog) == 0


@pytest.mark.asyncio
async def test_a_later_mail_of_the_thread_waits_for_a_refused_one(monkeypatch):
    mailbox = Mailbox(monkeypatch, first=[REFUSED, REFUSED, "immediate_resume"])
    mailbox.arrive("first")
    mailbox.arrive("correction")
    mailbox.arrive("elsewhere", thread="def456")
    assert await mailbox.poll() == ["first", "elsewhere"]
    assert await mailbox.poll(after=61) == ["first", "elsewhere", "first"]
    await mailbox.poll(after=61)
    await mailbox.poll(after=61)
    assert mailbox.tries[3:] == ["first", "correction"]
    assert len(mailbox.read) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["tries_used_up", "taken_out_of_the_mailbox"])
async def test_a_later_mail_goes_on_when_the_refused_one_is_over(monkeypatch, ending):
    mailbox = Mailbox(monkeypatch, first=[REFUSED])
    first, later = mailbox.arrive("first"), mailbox.arrive("correction")
    await mailbox.poll()
    assert mailbox.tries == ["first"]
    if ending == "tries_used_up":
        await mailbox.poll(after=60, times=60)
        assert mailbox.tries == ["first"] * 6 + ["correction"]
        assert mailbox.read == {later}
    else:
        del mailbox.mails[first]
        assert await mailbox.poll(after=30) == ["first", "correction"]


@pytest.mark.asyncio
async def test_an_old_refused_mail_is_not_offered_again_after_a_restart(
    monkeypatch, caplog
):
    mailbox = Mailbox(monkeypatch, old=[REFUSED])
    mailbox.arrive("old")
    await mailbox.poll()
    mailbox.restart()
    # Younger than a day: the job may have refused it only for a moment.
    assert await mailbox.poll(after=DAY - 60) == ["old", "old"]
    later = mailbox.arrive("correction")
    mailbox.restart()
    with caplog.at_level(logging.WARNING, logger=imap_module.__name__):
        await mailbox.poll(after=120, times=5)
    assert mailbox.tries == ["old", "old", "correction"]
    assert mailbox.read == {later}
    assert warnings(caplog, "stays unread") == warnings(caplog) == 1


@pytest.mark.asyncio
async def test_an_old_mail_that_was_never_offered_is_routed(monkeypatch):
    """The poller was away for some days: these answers are still wanted."""
    mailbox = Mailbox(monkeypatch)
    mail = mailbox.arrive("comma")
    assert await mailbox.poll(after=3 * DAY) == ["comma"]
    assert mailbox.read == {mail}


@pytest.mark.parametrize(
    ("answer", "received"),
    [
        (
            [
                (
                    b'7 (INTERNALDATE "23-Dec-2026 22:00:00 +0100" BODY[] {3}',
                    b"raw",
                ),
                b")",
            ],
            1798059600.0,
        ),
        (
            [
                (b"7 (BODY[] {3}", b"raw"),
                b' INTERNALDATE "23-Dec-2026 22:00:00 +0100")',
            ],
            1798059600.0,
        ),
        ([(b"7 (BODY[] {3}", b"raw"), b")"], None),
    ],
)
def test_a_mail_is_fetched_with_the_date_the_server_received_it(
    monkeypatch, answer, received
):
    server = MagicMock()
    server.search.return_value = ("OK", [b"7"])
    server.fetch.return_value = ("OK", answer)
    poller = ImapPoller()
    monkeypatch.setattr(poller, "_connect_imap", lambda: server)
    assert poller._fetch_unseen() == [(b"7", b"raw", received)]
    # PEEK: fetching alone never marks a mail read.
    assert "BODY.PEEK[]" in server.fetch.call_args.args[1]


@pytest.mark.asyncio
async def test_an_error_of_one_mail_does_not_stop_the_others(monkeypatch, caplog):
    mailbox = Mailbox(monkeypatch)
    odd, whole = mailbox.arrive("odd"), mailbox.arrive("whole")
    mail_key = ImapPoller._mail_key

    def fails_for_one(raw):
        if b"<odd@" in raw:
            raise ValueError("no key")
        return mail_key(raw)

    monkeypatch.setattr(ImapPoller, "_mail_key", staticmethod(fails_for_one))
    with caplog.at_level(logging.WARNING, logger=imap_module.__name__):
        assert await mailbox.poll() == ["whole"]
    assert mailbox.read == {whole}
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING] == [
        f"Failed to process IMAP message {odd}: no key"
    ]


class ImapSession(socketserver.StreamRequestHandler):
    """Just enough of an IMAP server for one poll."""

    def handle(self):
        server = self.server
        self.wfile.write(b"* OK ready\r\n")
        for line in self.rfile:
            tag, command, *rest = line.split()
            command = command.upper()
            if command == b"CAPABILITY":
                self.wfile.write(b"* CAPABILITY IMAP4rev1\r\n")
            elif command == b"SEARCH":
                numbers = sorted(set(server.mails) - server.read)
                self.wfile.write(b"* SEARCH " + b" ".join(numbers) + b"\r\n")
            elif command == b"FETCH":
                self.wfile.write(self.fetched(rest[0]))
            elif command == b"STORE" and rest[1].startswith(b"+"):
                server.read.add(rest[0])
            self.wfile.write(tag + b" OK done\r\n")
            if command == b"LOGOUT":
                return

    def fetched(self, number):
        raw = self.server.mails[number]
        mail = (
            b'* %s FETCH (INTERNALDATE "23-Dec-2026 22:00:00 +0100" BODY[] {%d}\r\n'
            b"%s)\r\n" % (number, len(raw), raw)
        )
        # What another mail client changed; a server may tell it at any time.
        news = b"* 9 FETCH (FLAGS (\\Seen))\r\n"
        odd = self.server.odd if number == b"2" else None
        return {
            "news_first": news + mail,
            "news_second": mail + news,
            "no_body": news,
            "nothing": b"",
        }.get(odd, mail)


@pytest.fixture
def imap_server():
    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), ImapSession) as server:
        server.daemon_threads = True
        server.read, server.odd = set(), None
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        yield server
        server.shutdown()
        thread.join(5)


@pytest.mark.asyncio
@pytest.mark.parametrize("odd", ["news_first", "news_second", "no_body", "nothing"])
async def test_one_odd_answer_of_the_server_does_not_stop_the_other_mails(
    monkeypatch, caplog, imap_server, odd
):
    """With the real imaplib, which hands over whatever the server says."""
    mailbox = Mailbox(monkeypatch)
    for text in ("one", "two", "three"):
        number = mailbox.arrive(text)
        imap_server.mails = {
            **getattr(imap_server, "mails", {}),
            number: mailbox.mails[number][0].replace(b"\n", b"\r\n"),
        }
    imap_server.odd = odd
    poller = mailbox.poller
    del poller._fetch_unseen, poller._update_flags
    monkeypatch.setattr(
        poller, "_connect_imap", lambda: imaplib.IMAP4(*imap_server.server_address)
    )
    with caplog.at_level(logging.WARNING, logger=imap_module.__name__):
        await poller.poll_once()
    problems = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    if odd.startswith("news"):
        assert mailbox.tries == ["one", "two", "three"]
        assert imap_server.read == {b"1", b"2", b"3"} and problems == []
        return
    assert mailbox.tries == ["one", "three"]
    assert imap_server.read == {b"1", b"3"}
    (problem,) = problems
    assert "without its text" in problem
    # The mail is still there, and the next whole answer brings it in.
    imap_server.odd = None
    await poller.poll_once()
    assert mailbox.tries == ["one", "three", "two"]
    assert imap_server.read == {b"1", b"2", b"3"}
