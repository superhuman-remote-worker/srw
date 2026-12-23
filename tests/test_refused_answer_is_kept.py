"""An answer that is refused stays unanswered: nothing is marked before the write won."""

from __future__ import annotations

from email.message import EmailMessage
import logging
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


class Mailbox:
    """The poller over one unread mail, a claim table and a clock."""

    def __init__(self, monkeypatch, handler, *, message_id="<answer@example.org>"):
        mail = EmailMessage()
        if message_id:
            mail["Message-ID"] = message_id
        mail["From"] = "Person <person@example.org>"
        mail["To"] = f"agent+{JOB[:8]}+{THREAD}@example.org"
        mail.set_content("Use a comma.")
        self.claims, self.seen, self.now = set(), False, 1000.0
        monkeypatch.setattr(
            imap_module, "time", SimpleNamespace(monotonic=lambda: self.now)
        )

        async def claim(message_id):
            won = message_id not in self.claims
            self.claims.add(message_id)
            return won

        async def release(message_id):
            self.claims.discard(message_id)

        self.handler = AsyncMock(side_effect=handler)
        self.poller = ImapPoller()
        self.poller._available = True
        self.poller._agent_email = "agent@example.org"
        self.poller._reply_handler = self.handler
        self.poller._db = SimpleNamespace(
            message_exists_by_email_id=AsyncMock(return_value=False),
            get_job_by_short_id=AsyncMock(return_value={"id": JOB}),
            claim_inbound_email=claim,
            release_inbound_email=release,
        )
        self.poller._fetch_unseen = lambda: (
            [] if self.seen else [(b"1", mail.as_bytes())]
        )
        self.poller._update_flags = self.flag

    def flag(self, seen, unseen):
        assert not (seen and unseen)
        self.seen = bool(seen)

    async def poll(self, *, after=0.0):
        self.now += after
        await self.poller.poll_once()
        return self.handler.await_count


REFUSED = HTTPException(status_code=409, detail="Job changed")


@pytest.mark.asyncio
@pytest.mark.parametrize("message_id", ["<answer@example.org>", None])
async def test_a_refused_mail_is_offered_again_after_a_pause(monkeypatch, message_id):
    mailbox = Mailbox(monkeypatch, [REFUSED, "immediate_resume"], message_id=message_id)
    assert await mailbox.poll() == 1
    assert not mailbox.claims and not mailbox.seen
    # Polls inside the pause leave the mail alone.
    assert await mailbox.poll(after=30) == 1
    assert not mailbox.seen
    assert await mailbox.poll(after=31) == 2
    assert mailbox.seen and mailbox.claims == ({message_id} if message_id else set())
    assert not mailbox.poller._refused


@pytest.mark.asyncio
async def test_a_mail_that_is_always_refused_ends_with_one_warning(monkeypatch, caplog):
    mailbox = Mailbox(monkeypatch, [REFUSED] * 50)
    with caplog.at_level(logging.WARNING, logger=imap_module.__name__):
        for _ in range(200):
            await mailbox.poll(after=60)
    assert mailbox.handler.await_count == len(imap_module.REFUSED_RETRY_SECONDS) + 1
    assert not mailbox.seen and not mailbox.claims
    (warning,) = [record.getMessage() for record in caplog.records]
    assert "stays unread" in warning and JOB[:8] in warning
    # Neither the person's address nor their words belong in a log line.
    assert "person@example.org" not in warning and "comma" not in warning


@pytest.mark.asyncio
async def test_an_error_after_a_possible_delivery_keeps_the_claim(monkeypatch):
    """Not a refusal: the text may have reached the job, so it is not sent twice."""
    mailbox = Mailbox(monkeypatch, [RuntimeError("connection lost"), "never"])
    await mailbox.poll()
    assert mailbox.claims == {"<answer@example.org>"}
    assert await mailbox.poll(after=3600) == 1
