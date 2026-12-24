"""The voice subagent of a live-session job (live_session_jobs Part I §6.2).

The child follows a session on ``tests/_fake_live_pod.py``: the connector
pod's session API (server-sent events plus the POST controls, behind the
job's lease) and the orchestrator's journal of the session, in one fake.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import socket
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import pytest
import pytest_asyncio

import agent.subagents.live as live_mod
from agent.subagents.live import (
    DEFAULT_FOLLOW_UP,
    DEFAULT_GOODBYE,
    NOT_DELEGATED,
    LiveLease,
    LiveSessionSettings,
    LiveVoiceDriver,
    PodClient,
    Transcript,
    attach_live_session,
    is_live_entry,
    live_lease_from_payload,
    voice_briefing,
)
from shared.runtime.live.live_block import find_live_entry
from tests._fake_live_pod import INTERNAL_KEY, LEASE, FakeLivePod
from tests.test_subagent_background_runtime import StrictLedger
from tests.test_subagent_runtime import call, make_parent, runtime_for


def live_roster(**live: Any) -> Dict[str, Any]:
    entry: Dict[str, Any] = {
        "description": "The live voice session.",
        "driver": "live",
        "isolation": "shared",
        "write_policy": "none",
        "limits": {"return_budget_tokens": 6000},
    }
    if live:
        entry["live"] = live
    return {"roster": {"voice": entry}}


@pytest_asyncio.fixture
async def pod(monkeypatch):
    server = FakeLivePod()
    await server.start()
    monkeypatch.setenv("ORCHESTRATOR_URL", server.url)
    monkeypatch.setenv("MCP_INTERNAL_KEY", INTERNAL_KEY)
    for name, value in {
        "_BACKOFF_FIRST_S": 0.01,
        "_BACKOFF_MAX_S": 0.02,
        "_NOT_YET_WINDOW_S": 0.5,
        "_UNREACHABLE_WINDOW_S": 0.5,
        "_GOODBYE_GRACE_S": 0.05,
    }.items():
        monkeypatch.setattr(live_mod, name, value)
    try:
        yield server
    finally:
        await server.stop()


def parent_with_session(tmp_path, pod: FakeLivePod, sid: str, *, lease=LEASE, **live):
    ctx, _ = make_parent(tmp_path, subagents=live_roster(**live))
    ctx.config["live_session"] = {
        "session_id": sid,
        "connector_id": "conn-1",
        "provider_session_id": "rtc_fake",
        "endpoint_url": pod.url,
    }
    ctx._live_lease = LiveLease(
        token=lease, connector_id="conn-1", connection_url=pod.url
    )
    return ctx


async def start_voice(runtime) -> str:
    receipt = await runtime.run_background(
        call(
            "attach-1",
            subagent_type="voice",
            prompt="Handle the session.",
            run_in_background=True,
            live_attach=True,
        )
    )
    assert "queued" in receipt, receipt
    return receipt.split("[subagent ", 1)[1].split(" ", 1)[0]


def report_of(runtime, handle: str) -> str:
    return runtime._background[handle].envelope


def iso_ago(seconds: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()


def ago(
    pod: FakeLivePod,
    sid: str,
    seconds: float,
    speaker: str = "",
    text: str = "",
    *,
    delegation: str = "",
) -> str:
    """Something said, or handed over, too long ago for the pod's replay: only
    the journal has it. Returns the delegation's id."""
    row: Dict[str, Any] = {
        "event_id": f"evt_{uuid.uuid4().hex[:12]}",
        "created_at": iso_ago(seconds),
    }
    if delegation:
        row |= {"kind": "delegation", "delegation_id": delegation}
    else:
        row |= {"kind": "transcript", "speaker": speaker, "text": text}
    pod.journal_row(sid, row)
    return delegation


class TestHelpers:
    def test_is_live_entry(self):
        assert is_live_entry({"driver": "live"})
        assert not is_live_entry({"driver": "llm"})
        assert not is_live_entry({"driver": "phone"})
        assert not is_live_entry(None)

    def test_settings_need_the_session(self):
        with pytest.raises(ValueError):
            LiveSessionSettings.from_config({})
        with pytest.raises(ValueError):
            LiveSessionSettings.from_config({"live_session": {"session_id": "s"}})

    def test_settings_read_the_roster_entry_and_prefer_the_payload_url(self):
        lease = LiveLease(token=LEASE, connection_url="http://pod-now:8080")
        settings = LiveSessionSettings.from_config(
            {
                "live_session": {
                    "session_id": "s",
                    "connector_id": "c",
                    "endpoint_url": "http://pod-then:8080",
                }
            },
            {
                "live": {
                    "answer_timeout_s": 12,
                    "texts": {"follow_up": "Noted.", "goodbye": "Bye."},
                }
            },
            lease,
        )
        assert settings.endpoint_url == "http://pod-now:8080"
        assert settings.answer_timeout_s == 12
        assert (settings.follow_up, settings.goodbye) == ("Noted.", "Bye.")
        assert settings.lease_token == LEASE
        assert LEASE not in repr(settings) and LEASE not in repr(lease)

    def test_defaults_are_short_english_instructions(self):
        settings = LiveSessionSettings.from_config(
            {"live_session": {"session_id": "s", "endpoint_url": "http://p"}}
        )
        assert settings.follow_up == DEFAULT_FOLLOW_UP
        assert settings.goodbye == DEFAULT_GOODBYE
        assert settings.answer_timeout_s == 25.0

    def test_lease_comes_from_the_live_connector_entry(self):
        payload = [
            {"datasource_id": "pg-1", "type": "postgresql", "credentials": {}},
            {
                "datasource_id": "conn-1",
                "type": "gpt_live_sip",
                "connection_url": "http://srw-ep-x:8080",
                "credentials": {
                    "lease": {"id": "l-1", "connector_id": "conn-1", "token": LEASE}
                },
            },
        ]
        lease = live_lease_from_payload(payload, "conn-1")
        assert lease is not None
        assert lease.token == LEASE
        assert lease.connection_url == "http://srw-ep-x:8080"
        assert live_lease_from_payload(payload, "other") is None
        assert live_lease_from_payload(payload[:1], "pg-1") is None

    def test_pod_client_repr_hides_the_lease(self):
        client = PodClient("http://pod", "s", LEASE, journal_url="http://o")
        assert LEASE not in repr(client)

    def test_transcript_groups_deltas(self):
        transcript = Transcript()
        transcript.add("caller", "Do you have ", event_id="e1")
        transcript.add("caller", "a car park?", event_id="e2")
        transcript.add("caller", "a car park?", event_id="e2")  # replay
        transcript.add("assistant", "Yes.", event_id="e3")
        assert [t.text for t in transcript.turns] == ["Do you have a car park?", "Yes."]
        assert transcript.render() == "Caller: Do you have a car park?\nAssistant: Yes."

    def test_the_late_end_of_a_sentence_goes_to_its_sentence(self):
        """As GPT-Live sent it: the voice began before the question was written
        to its end, and the next request began with "Caller: ?"."""
        transcript = Transcript()
        for speaker, text, start in (
            ("caller", "Was steht heute noch", 7600),
            ("caller", " an", 8400),
            ("assistant", "Die Müll", 8400),
            ("caller", "? ", 8600),
            ("assistant", "tonne", 8600),
            ("assistant", " sollte raus.", 8800),
            ("caller", "Zeig mir den Planer", 14200),
        ):
            transcript.add(speaker, text, start, None, start + 200)
        assert transcript.render() == (
            "Caller: Was steht heute noch an?\n"
            "Assistant: Die Mülltonne sollte raus.\n"
            "Caller: Zeig mir den Planer"
        )

    def test_somebody_who_interrupts_has_a_turn_of_their_own(self):
        transcript = Transcript()
        transcript.add("caller", "And tomorrow?", 1000, None, 1800)
        transcript.add("assistant", "Tomorrow we have", 2600, None, 3400)
        transcript.add("caller", "Stop", 3600, None, 3800)
        transcript.add("assistant", " a", 3600, None, 3800)
        transcript.add("caller", ", thanks.", 3800, None, 4000)
        transcript.add("assistant", "Fine.", 6000, None, 6200)
        assert [t.text for t in transcript.turns] == [
            "And tomorrow?",
            "Tomorrow we have a",
            "Stop, thanks.",
            "Fine.",
        ]

    def test_without_a_clock_a_turn_ends_when_the_other_side_speaks(self):
        for start, end in ((None, None), (0, 0)):
            transcript = Transcript()
            for speaker, text in (("caller", "A"), ("assistant", "B"), ("caller", "C")):
                transcript.add(speaker, text, start, None, end)
            assert [t.text for t in transcript.turns] == ["A", "B", "C"]

    def test_the_request_is_the_callers_last_stretch_before_the_delegation(self):
        settings = LiveSessionSettings.from_config(
            {"live_session": {"session_id": "s", "endpoint_url": "http://p"}}
        )
        driver = LiveVoiceDriver(
            settings,
            handle="voice-1",
            subagent_type="voice",
            subagent_id="x",
            client=MagicMock(),
        )
        for speaker, text in [
            ("assistant", "Hello."),
            ("caller", "Do you have a car park?"),
            ("assistant", "Yes, behind the building."),
            ("caller", "I am ill. "),
            ("caller", "I need to cancel Tuesday's appointment."),
            ("assistant", "One moment, please."),
        ]:
            driver.transcript.add(speaker, text)
        assert (
            driver._request_upto(None)
            == "I am ill. I need to cancel Tuesday's appointment."
        )
        driver.transcript.add("caller", "And when do I leave?")
        assert driver._request_upto(None) == "And when do I leave?"

    def test_a_bare_confirmation_carries_the_exchange_it_confirms(self):
        """ "Yes, do that" names no topic (phone_calls_as_subagents §7.4 B5)."""
        settings = LiveSessionSettings.from_config(
            {"live_session": {"session_id": "s", "endpoint_url": "http://p"}}
        )
        driver = LiveVoiceDriver(
            settings,
            handle="voice-1",
            subagent_type="voice",
            subagent_id="x",
            client=MagicMock(),
        )
        for speaker, text in [
            ("assistant", "Hello."),
            ("caller", "How is the weather "),
            ("caller", "in Bad Orb?"),
            ("assistant", "Shall I look that up for you?"),
            ("caller", "Yes, please do that."),
            ("assistant", "One moment."),
        ]:
            driver.transcript.add(speaker, text)
        assert driver._request_upto(None) == (
            "Caller: How is the weather in Bad Orb?\n"
            "Assistant: Shall I look that up for you?\n"
            "Caller: Yes, please do that."
        )
        # The exchange may lie before the previous delegation's mark.
        driver.transcript.add("assistant", " It is sunny. Shall I check tomorrow?")
        driver.transcript.add("caller", "Yes.")
        assert driver._request_upto(None) == (
            "Caller: Yes, please do that.\n"
            "Assistant: One moment. It is sunny. Shall I check tomorrow?\n"
            "Caller: Yes."
        )
        # A short question stands on its own.
        driver.transcript.add("assistant", "Tomorrow is sunny too.")
        driver.transcript.add("caller", "Is it raining?")
        assert driver._request_upto(None) == "Is it raining?"


class TestLiveSubagent:
    @pytest.mark.asyncio
    async def test_question_answer_and_report(self, tmp_path, pod):
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)

        pod.say(sid, "assistant", "Hello, you are speaking with an AI assistant.")
        pod.say(sid, "caller", "I need to cancel my appointment on Tuesday.")
        delegation_id = pod.delegate(sid)

        waited = await runtime.wait_agent(handle, 10)
        assert waited["result"] == "question"
        question = waited["question"]
        assert question["delegation_id"] == delegation_id
        assert "cancel my appointment on Tuesday" in question["request"]

        answered = await runtime.message_agent(
            handle, "The Tuesday appointment is cancelled.", reply_to=delegation_id
        )
        assert answered["result"] == "answered"
        (append,) = pod.session(sid).appends
        assert append["kind"] == "commentary"
        assert append["delegation_id"] == delegation_id
        assert append["text"] == "The Tuesday appointment is cancelled."
        assert append["event_id"].startswith("job_")

        pod.say(sid, "caller", "Thanks, bye.")
        pod.close(sid)
        waited = await runtime.wait_agent(handle, 10)
        assert waited["result"] == "ready"
        assert waited["outcome"] == "completed"
        report = report_of(runtime, handle)
        assert "Caller: I need to cancel my appointment on Tuesday." in report
        assert "## Transcript" in report
        assert "## Questions the voice handed to the back office" in report
        assert "[answered]" in report and "Ended: remote_hangup." in report
        await pod.wait_for(
            lambda: {"question", "answer"} <= {row["kind"] for row in pod.job_rows(sid)}
        )
        answer_row = next(r for r in pod.job_rows(sid) if r["kind"] == "answer")
        assert answer_row["event_id"] == append["event_id"]
        assert set(pod.authorizations) == {f"Bearer {LEASE}"}
        assert set(pod.internal_keys) == {INTERNAL_KEY}
        await runtime.close()

    @pytest.mark.asyncio
    async def test_unanswered_question_becomes_a_follow_up(self, tmp_path, pod):
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid, answer_timeout_s=0.3)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "May I bring my dog?")
        delegation_id = pod.delegate(sid)
        await pod.wait_for(lambda: pod.session(sid).appends)
        (append,) = pod.session(sid).appends
        assert append["kind"] == "commentary"
        assert append["delegation_id"] == delegation_id
        assert append["text"] == DEFAULT_FOLLOW_UP
        pod.close(sid)
        await runtime.wait_agent(handle, 10)
        report = report_of(runtime, handle)
        assert "[follow_up]" in report
        assert "## Follow-ups to handle now" in report and "dog" in report
        await pod.wait_for(
            lambda: "follow_up" in {r["kind"] for r in pod.job_rows(sid)}
        )
        await runtime.close()

    @pytest.mark.asyncio
    async def test_the_expert_overrides_the_follow_up_text(self, tmp_path, pod):
        sid = pod.open_session()
        ctx = parent_with_session(
            tmp_path,
            pod,
            sid,
            answer_timeout_s=0.3,
            texts={"follow_up": "Say that a colleague will call back."},
        )
        runtime = runtime_for(ctx, ledger=StrictLedger())
        await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "Can someone call me?")
        pod.delegate(sid)
        await pod.wait_for(lambda: pod.session(sid).appends)
        assert pod.session(sid).appends[0]["text"] == (
            "Say that a colleague will call back."
        )
        await runtime.close()

    @pytest.mark.asyncio
    async def test_the_journal_backfills_and_the_replay_is_deduplicated(
        self, tmp_path, pod
    ):
        sid = pod.open_session()
        # Said before the job got there: older than the pod's 3 s replay, so
        # only the journal still has it ...
        pod.say(sid, "caller", "I would like a call back.")
        pod.session(sid).history[-1] = (
            time.monotonic() - 10,
            pod.session(sid).history[-1][1],
        )
        # ... while the delegation is in both the journal and the replay.
        delegation_id = pod.delegate(sid)
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)

        waited = await runtime.wait_agent(handle, 10)
        assert waited["result"] == "question"
        assert waited["question"]["delegation_id"] == delegation_id
        assert waited["question"]["request"] == "I would like a call back."
        assert len(runtime._background[handle].questions) == 1
        pod.close(sid)
        await runtime.wait_agent(handle, 10)
        report = report_of(runtime, handle)
        assert report.count("Caller: I would like a call back.") == 1
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_question_the_pod_already_noted_is_a_follow_up(self, tmp_path, pod):
        sid = pod.open_session()
        pod.say(sid, "caller", "Please call me back.")
        delegation_id = pod.delegate(sid)
        pod.journal_row(
            sid,
            {
                "event_id": "fallback-1",
                "kind": "fallback",
                "speaker": "system",
                "delegation_id": delegation_id,
            },
        )
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.close(sid)
        waited = await runtime.wait_agent(handle, 10)
        assert waited["result"] == "ready"  # never surfaced as a live question
        assert "[follow_up] Please call me back." in report_of(runtime, handle)
        await runtime.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("created_at", [None, "", "2026-01-02T03:04:05"])
    async def test_an_early_question_without_a_usable_time(
        self, tmp_path, pod, created_at
    ):
        sid = pod.open_session()
        ago(pod, sid, 14, "caller", "What about room 7741?")
        early = ago(pod, sid, 13, delegation="item_early")
        pod.journal[sid][-1]["created_at"] = created_at
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)

        waited = await runtime.wait_agent(handle, 10)
        assert waited["question"]["delegation_id"] == early
        assert "waited" not in waited["question"]
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_question_from_before_the_job_is_asked_live(self, tmp_path, pod):
        """Asked 13 s before the job joined. The pod told the caller that it takes
        longer, which settles nothing, and the talk went on."""
        sid = pod.open_session()
        ago(pod, sid, 14, "caller", "What did we agree on for room 7741?")
        early = ago(pod, sid, 13, delegation="item_early")
        asked = pod.journal[sid][-1]["created_at"]
        ago(pod, sid, 12, "assistant", "One moment, I'll check.")
        pod.journal_row(
            sid,
            {
                "event_id": f"srw_waiting_{sid}_{early}",
                "kind": "instruction",
                "speaker": "recorder",
                "text": "Tell the caller that it takes a little longer.",
                "delegation_id": early,
                "created_at": iso_ago(5),
            },
        )
        ago(pod, sid, 4, "assistant", "It takes a little longer.")
        ago(pod, sid, 3, "caller", "Is there parking?")
        ago(pod, sid, 2, "assistant", "Yes, behind the house.")
        ctx = parent_with_session(tmp_path, pod, sid, answer_timeout_s=30)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)

        waited = await runtime.wait_agent(handle, 10)
        assert waited["result"] == "question"
        question = waited["question"]
        assert question["delegation_id"] == early
        assert question["request"] == "What did we agree on for room 7741?"
        assert question["asked_at"] == asked
        ago_s = re.search(r"asked this (\d+) s ago", question["waited"])
        assert 13 <= int(ago_s[1]) <= 23
        assert "answer it first" in question["waited"]
        # What was said since: whether they took it back stands there.
        assert question["transcript_tail"].endswith("Assistant: Yes, behind the house.")
        # The time for the answer begins now, not when it was asked.
        left = datetime.fromisoformat(question["answer_by"]) - datetime.now(
            timezone.utc
        )
        assert 25 < left.total_seconds() <= 30

        answered = await runtime.message_agent(
            handle, "Late check-out until 14:20.", reply_to=early
        )
        assert answered["result"] == "answered"
        [said] = pod.session(sid).appends
        assert said["kind"] == "commentary" and said["delegation_id"] == early
        assert said["text"] == "Late check-out until 14:20."
        pod.close(sid)
        await runtime.wait_agent(handle, 10)
        report = report_of(runtime, handle)
        assert "→ answered: Late check-out until 14:20." in report
        assert "## Follow-ups" not in report
        await runtime.close()

    @pytest.mark.asyncio
    async def test_questions_from_before_the_job_come_in_their_order(
        self, tmp_path, pod
    ):
        sid = pod.open_session()
        ago(pod, sid, 40, "caller", "When does the pool open?")
        first = ago(pod, sid, 40, delegation="item_pool")
        ago(pod, sid, 20, "assistant", "One moment.")
        ago(pod, sid, 20, "caller", "And what does breakfast cost?")
        second = ago(pod, sid, 20, delegation="item_breakfast")
        ago(pod, sid, 15, "assistant", "I'll check that too.")
        ago(pod, sid, 12, "caller", "Can I bring a dog?")
        settled = ago(pod, sid, 12, delegation="item_dog")
        # The pod gave this one up: the caller was told not to wait for it.
        pod.journal_row(
            sid,
            {"kind": "fallback", "speaker": "recorder", "delegation_id": settled},
        )
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)

        waited = await runtime.wait_agent(handle, 10)
        assert waited["question"]["delegation_id"] == first
        assert "asked this 40 s ago" in waited["question"]["waited"]
        [other] = waited["other_open_questions"]
        assert other["delegation_id"] == second
        await runtime.message_agent(handle, "At 6:30.", reply_to=first)
        waited = await runtime.wait_agent(handle, 10)
        assert waited["question"]["delegation_id"] == second
        assert "asked this 20 s ago" in waited["question"]["waited"]
        await runtime.message_agent(handle, "14.50 euros.", reply_to=second)
        assert (await runtime.wait_agent(handle, 0.2))["result"] == "timeout"
        # A question asked now did not wait.
        pod.say(sid, "assistant", "Breakfast is 14.50 euros.")
        pod.say(sid, "caller", "And the sauna?")
        pod.delegate(sid)
        waited = await runtime.wait_agent(handle, 10)
        assert waited["question"]["request"] == "And the sauna?"
        assert "waited" not in waited["question"]
        pod.close(sid)
        await runtime.wait_agent(handle, 10)
        assert "[follow_up] Can I bring a dog?" in report_of(runtime, handle)
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_caller_who_left_before_the_job_came_is_a_follow_up(
        self, tmp_path, pod
    ):
        sid = pod.open_session()
        ago(pod, sid, 50, "caller", "Please keep room 7741 for me.")
        early = ago(pod, sid, 50, delegation="item_early")
        pod.journal_row(
            sid,
            {
                "kind": "instruction",
                "speaker": "recorder",
                "text": "Tell the caller that it takes a little longer.",
                "delegation_id": early,
                "created_at": iso_ago(42),
            },
        )
        pod.close(sid)
        pod.session(sid).forgotten = True
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: report_of(runtime, handle))
        report = report_of(runtime, handle)
        assert "[unanswered] Please keep room 7741 for me." in report
        follow_ups = report.split("## Follow-ups to handle now", 1)[1]
        assert "- Please keep room 7741 for me." in follow_ups
        assert pod.session(sid).appends == []
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_later_answer_covers_the_earlier_pieces(self, tmp_path, pod):
        # The owner's call 2026-10-22: a caller who paused was cut off ("Montag
        # bis"), and the rest ("Mittwoch") came as the next question.
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid, answer_timeout_s=0.4)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "Five people, three nights from Monday, Monday to")
        first = pod.delegate(sid)
        pod.say(sid, "assistant", "One moment, I'll check.")
        pod.say(sid, "caller", "Wednesday, probably.")
        second = pod.delegate(sid)
        await pod.wait_for(lambda: len(runtime._background[handle].questions) == 2)

        waited = await runtime.wait_agent(handle, 10)
        assert waited["question"]["delegation_id"] == first
        # The other pieces come with their words, so one answer can take
        # all of them in.
        (other,) = waited["other_open_questions"]
        assert other["delegation_id"] == second
        assert "Wednesday" in other["request"]
        assert "settles the open ones asked before it" in waited["how_to_answer"]

        answered = await runtime.message_agent(
            handle, "Monday to Wednesday: two rooms are free.", reply_to=second
        )
        assert answered == {
            "handle": handle,
            "result": "answered",
            "reply_to": second,
            "covered": [first],
        }
        await asyncio.sleep(0.8)  # past answer_timeout_s
        # Only the answer went to the voice; the earlier piece never expired
        # into a "noted" follow-up after it.
        assert [a["delegation_id"] for a in pod.session(sid).appends] == [second]
        assert (await runtime.wait_agent(handle, 0.1))["result"] == "timeout"

        pod.close(sid)
        await runtime.wait_agent(handle, 10)
        report = report_of(runtime, handle)
        assert "[covered]" in report and "answered with a later question" in report
        assert "## Follow-ups" not in report
        await runtime.close()

    @pytest.mark.asyncio
    async def test_an_earlier_answer_leaves_the_later_piece_open(self, tmp_path, pod):
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "Five people from Monday to")
        first = pod.delegate(sid)
        pod.say(sid, "caller", "Wednesday, probably.")
        second = pod.delegate(sid)
        await pod.wait_for(lambda: len(runtime._background[handle].questions) == 2)
        await runtime.wait_agent(handle, 10)
        answered = await runtime.message_agent(
            handle, "Five people need two rooms.", reply_to=first
        )
        assert "covered" not in answered
        waited = await runtime.wait_agent(handle, 10)
        assert waited["result"] == "question"
        assert waited["question"]["delegation_id"] == second
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_resume_reads_covered_pieces_from_the_journal(self, tmp_path, pod):
        sid = pod.open_session()
        pod.say(sid, "caller", "Five people from Monday to")
        first = pod.delegate(sid)
        pod.say(sid, "caller", "Wednesday, probably.")
        second = pod.delegate(sid)
        pod.journal_row(
            sid,
            {
                "event_id": "answer-2",
                "kind": "answer",
                "speaker": "job",
                "text": "Two rooms are free.",
                "delegation_id": second,
            },
        )
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        driver = runtime._background[handle].driver
        await pod.wait_for(lambda: first in driver.questions)
        assert driver.questions[first]["status"] == "covered"
        assert runtime._background[handle].questions == []  # none to answer
        pod.close(sid)
        waited = await runtime.wait_agent(handle, 10)
        assert waited["result"] == "ready"  # nothing to answer again
        assert "[covered] Five people from Monday to" in report_of(runtime, handle)
        await runtime.close()

    @pytest.mark.asyncio
    async def test_steer_and_transfer(self, tmp_path, pod):
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)

        steered = await runtime.message_agent(handle, "Ask for the caller's name.")
        assert steered["result"] == "steered"
        (append,) = pod.session(sid).appends
        assert append["kind"] == "instructions"
        assert append["delegation_id"] is None
        assert "caller's name" in append["text"]

        refused = await runtime.message_agent(
            handle, "One moment, I am putting you through.", call_action="transfer"
        )
        assert refused["transfer"]["result"] == "refused"

        pod.session(sid).transfer_target = "tel:+10000000000"
        transferred = await runtime.message_agent(
            handle, "One moment, I am putting you through.", call_action="transfer"
        )
        assert transferred["transfer"]["result"] == "transferring"
        assert pod.session(sid).transfers == [{"target": "tel:+10000000000"}]
        await pod.wait_for(lambda: "transfer" in {r["kind"] for r in pod.job_rows(sid)})
        pod.close(sid)
        await runtime.wait_agent(handle, 10)
        await runtime.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("is_answer", [True, False])
    async def test_a_hangup_while_a_message_is_sent_ends_the_session_not_the_job(
        self, tmp_path, pod, is_answer
    ):
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "Can someone call me back?")
        delegation_id = pod.delegate(sid)
        assert (await runtime.wait_agent(handle, 10))["result"] == "question"

        gate = pod.session(sid).append_gate = asyncio.Event()
        sending = asyncio.create_task(
            runtime.message_agent(
                handle,
                "Yes, this afternoon.",
                reply_to=delegation_id if is_answer else None,
            )
        )
        await pod.wait_for(lambda: pod.session(sid).appends_waiting == 1)
        pod.close(sid)
        try:
            sent = await asyncio.wait_for(sending, 10)
        finally:
            gate.set()

        assert sent["result"] == "session_ended"
        assert "follow-up" in sent["error"]
        assert (await runtime.wait_agent(handle, 10))["result"] == "ready"
        report = report_of(runtime, handle)
        assert "[unanswered] Can someone call me back?" in report
        assert "## Follow-ups to handle now" in report
        await runtime.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("message", ["answer", "steer", "transfer"])
    async def test_a_hangup_while_the_pod_is_looked_up_does_not_cancel_the_job(
        self, tmp_path, pod, monkeypatch, message
    ):
        # Closing an aiohttp session cancels the DNS lookup a request waits
        # for: the request ends in a CancelledError nobody asked for.
        looking_up = asyncio.Event()
        hold = False

        async def resolve(_self, host, port=0, family=0):
            if hold:
                looking_up.set()
                await asyncio.Event().wait()
            return [
                {
                    "hostname": host,
                    "host": "127.0.0.1",
                    "port": port,
                    "family": socket.AF_INET,
                    "proto": 0,
                    "flags": 0,
                }
            ]

        monkeypatch.setattr(aiohttp.DefaultResolver, "resolve", resolve)
        sid = pod.open_session(transfer_target="tel:+10000000000")
        ctx = parent_with_session(tmp_path, pod, sid)
        ctx._live_lease = LiveLease(
            token=LEASE,
            connector_id="conn-1",
            connection_url=pod.url.replace("127.0.0.1", "voice-pod.test"),
        )
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "Can someone call me back?")
        delegation_id = pod.delegate(sid)
        assert (await runtime.wait_agent(handle, 10))["result"] == "question"
        driver = runtime._background[handle].driver
        # The idle connection and the cached address have expired.
        await driver._client._pod_http.close()

        hold = True
        sending = asyncio.create_task(
            {
                "answer": lambda: runtime.message_agent(
                    handle, "Yes, this afternoon.", reply_to=delegation_id
                ),
                "steer": lambda: runtime.message_agent(handle, "Ask for a name."),
                "transfer": driver.transfer,
            }[message]()
        )
        await asyncio.wait_for(looking_up.wait(), 5)
        pod.close(sid)
        sent = await asyncio.wait_for(sending, 10)

        expected = "error" if message == "transfer" else "session_ended"
        assert sent["result"] == expected
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_cancelled_job_still_cancels_the_message_it_sends(
        self, tmp_path, pod
    ):
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)

        gate = pod.session(sid).append_gate = asyncio.Event()
        sending = asyncio.create_task(runtime.message_agent(handle, "Ask for a name."))
        await pod.wait_for(lambda: pod.session(sid).appends_waiting == 1)
        sending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(sending, 10)
        gate.set()
        await runtime.close()

    @pytest.mark.asyncio
    async def test_stop_agent_says_goodbye_and_hangs_up(self, tmp_path, pod):
        sid = pod.open_session()
        ctx = parent_with_session(
            tmp_path, pod, sid, texts={"goodbye": "Say goodbye now."}
        )
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)

        stopped = await runtime.stop_agent(handle, 2.0)

        assert stopped["result"] == "stopped"
        session = pod.session(sid)
        assert session.hangups == 1 and session.status == "ended"
        goodbye = [a for a in session.appends if a["kind"] == "instructions"]
        assert goodbye and goodbye[0]["text"] == "Say goodbye now."
        await pod.wait_for(lambda: "hangup" in {r["kind"] for r in pod.job_rows(sid)})
        # stop_agent ends the job's session: the job turns strategic.
        assert ctx.consume_live_session_end() == "close_requested"
        await runtime.close()

    @pytest.mark.asyncio
    async def test_runtime_close_leaves_the_session_up(self, tmp_path, pod):
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)

        await runtime.close()

        await pod.wait_for(lambda: not pod.session(sid).subscribers)
        assert pod.session(sid).status == "active"
        assert pod.session(sid).hangups == 0
        # A detach is not the session's end.
        assert ctx.consume_live_session_end() is None
        assert ctx.consume_replan_request() is None

    @pytest.mark.asyncio
    async def test_delegate_agent_never_starts_a_live_entry(self, tmp_path, pod):
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        ledger = StrictLedger()
        runtime = runtime_for(ctx, ledger=ledger)

        foreground = await runtime.run_foreground(
            call("fg", subagent_type="voice", prompt="x")
        )
        background = await runtime.run_background(
            call("bg", subagent_type="voice", prompt="x", run_in_background=True)
        )
        forked = await runtime.run_background(
            call(
                "fork",
                subagent_type="voice",
                prompt="x",
                fork=True,
                run_in_background=True,
                live_attach=True,
            )
        )

        assert foreground == f"Error: voice: {NOT_DELEGATED}"
        assert background == f"Error: voice: {NOT_DELEGATED}"
        assert forked.startswith("Error:") and "no fork" in forked
        assert not ledger.opened
        assert pod.session(sid).stream_opens == 0
        await runtime.close()

    @pytest.mark.asyncio
    async def test_reply_to_is_for_live_voice_subagents_only(self, tmp_path):
        ctx, _ = make_parent(tmp_path)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        for only_live in ({"reply_to": "item_1"}, {"then_wait": True}):
            result = await runtime.message_agent("explorer-0000", "x", **only_live)
            assert result == {
                "result": "invalid",
                "handle": "explorer-0000",
                "error": "reply_to, call_action and then_wait apply to live voice "
                "subagents only",
            }
        await runtime.close()


def lookup_tool(answer: str):
    """An ordinary tool of the job, such as one of an MCP server."""
    from langchain_core.tools import StructuredTool

    async def room_rate(room: str) -> str:
        """The rate of a room."""
        return f"{room}: {answer}"

    return StructuredTool.from_function(coroutine=room_rate, name="room_rate")


async def run_step(ctx, tools, *calls) -> Dict[str, str]:
    """One step of the job: its calls through the worker's real tool node.
    Returns each tool's answer by name."""
    from types import SimpleNamespace

    from langchain_core.messages import AIMessage, ToolMessage
    from langgraph.graph import END, START, StateGraph

    from agent.core.state import UniversalAgentState
    from agent.graph import create_audited_tool_node
    from agent.tools.delegation import create_delegation_tools
    from shared.runtime.core.loader import LimitsConfig

    node = create_audited_tool_node(
        [*create_delegation_tools(ctx, ["message_agent", "wait_agent"]), *tools],
        SimpleNamespace(
            agent_id="desk", limits=LimitsConfig(), llm=SimpleNamespace(model=None)
        ),
        tool_context=ctx,
    )
    graph = StateGraph(UniversalAgentState)
    graph.add_node("tools", node)
    graph.add_edge(START, "tools")
    graph.add_edge("tools", END)
    step = AIMessage(
        content="",
        tool_calls=[
            {"name": name, "id": f"c{number}", "args": args}
            for number, (name, args) in enumerate(calls)
        ],
    )
    result = await graph.compile().ainvoke(
        {
            "messages": [step],
            "job_id": "parent-job",
            "iteration": 1,
            "is_strategic_phase": False,
            "phase_number": 0,
            "metadata": {},
        }
    )
    return {
        message.name: str(message.content)
        for message in result["messages"]
        if isinstance(message, ToolMessage)
    }


class TestStepsOfALookup:
    """What one step of the job may do while a person waits
    (browser_live_talk §4.6)."""

    @pytest.mark.asyncio
    async def test_the_holding_line_and_the_lookup_are_one_step(self, tmp_path, pod):
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)

        answers = await run_step(
            ctx,
            [lookup_tool("81 euros")],
            ("message_agent", {"handle": handle, "message": "Say: One moment."}),
            ("room_rate", {"room": "Room 7"}),
        )

        assert answers["room_rate"] == "Room 7: 81 euros"
        assert json.loads(answers["message_agent"])["result"] == "steered"
        (append,) = pod.session(sid).appends
        assert append["text"] == "Say: One moment."
        await runtime.close()

    @pytest.mark.asyncio
    async def test_an_answer_and_the_wait_for_the_next_question_are_one_step(
        self, tmp_path, pod
    ):
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "What does Room 7 cost?")
        first = pod.delegate(sid)
        asked = await runtime.wait_agent(handle, 10)
        assert "then_wait=true" in asked["how_to_answer"]

        step = asyncio.create_task(
            run_step(
                ctx,
                [],
                (
                    "message_agent",
                    {
                        "handle": handle,
                        "message": "It costs 81 euros.",
                        "reply_to": first,
                        "then_wait": True,
                    },
                ),
            )
        )
        await pod.wait_for(lambda: len(pod.session(sid).appends) == 1)
        await asyncio.sleep(0.05)
        assert not step.done()  # it waits
        pod.say(sid, "caller", "Does that include breakfast?")
        second = pod.delegate(sid)

        outcome = json.loads((await step)["message_agent"])
        assert outcome["result"] == "answered"
        assert outcome["reply_to"] == first
        assert outcome["next"]["result"] == "question"
        assert outcome["next"]["question"]["delegation_id"] == second
        assert "breakfast" in outcome["next"]["question"]["request"]

        step = asyncio.create_task(
            runtime.message_agent(
                handle, "Yes, it does.", reply_to=second, then_wait=True
            )
        )
        await pod.wait_for(lambda: len(pod.session(sid).appends) == 2)
        pod.close(sid)
        assert (await step)["next"]["result"] == "ready"
        assert (await step)["next"]["outcome"] == "completed"
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_caller_is_handed_over_and_the_end_comes_back_in_the_same_step(
        self, tmp_path, pod
    ):
        sid = pod.open_session(transfer_target="tel:+10000000000")
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "I want to speak to somebody.")
        question = pod.delegate(sid)
        asked = await runtime.wait_agent(handle, 10)
        # Said with the question: an answer that only promises it calls nobody.
        assert 'call_action="transfer"' in asked["how_to_answer"]
        assert "nobody is called" in asked["how_to_answer"]

        step = asyncio.create_task(
            runtime.message_agent(
                handle,
                "I am putting you through.",
                reply_to=question,
                call_action="transfer",
                then_wait=True,
            )
        )
        await pod.wait_for(lambda: len(pod.session(sid).transfers) == 1)
        pod.close(sid)
        outcome = await asyncio.wait_for(step, 5)
        assert outcome["transfer"] == {"result": "transferring"}
        assert outcome["next"]["result"] == "ready"
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_refused_transfer_is_known_before_any_wait(self, tmp_path, pod):
        """The caller has just heard that somebody comes."""
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "I want to speak to somebody.")
        question = pod.delegate(sid)
        await runtime.wait_agent(handle, 10)

        outcome = await asyncio.wait_for(
            runtime.message_agent(
                handle,
                "I am putting you through.",
                reply_to=question,
                call_action="transfer",
                then_wait=True,
            ),
            2,
        )

        assert outcome["result"] == "answered"
        assert outcome["transfer"]["result"] == "refused"
        assert outcome["next"]["result"] == "not_waited"
        assert "nobody was called" in outcome["next"]["error"]
        await runtime.close()

    @pytest.mark.asyncio
    async def test_the_wait_never_starts_while_a_person_waits_for_an_answer(
        self, tmp_path, pod
    ):
        """A holding line sent with ``then_wait`` must not sit out the wait
        while its question is open."""
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "What does Room 7 cost?")
        question = pod.delegate(sid)
        await runtime.wait_agent(handle, 10)
        line = {"handle": handle, "message": "Say: One moment.", "then_wait": True}

        sent = await asyncio.wait_for(runtime.message_agent(**line), 2)

        assert sent["result"] == "steered"
        assert sent["next"] == {
            "result": "not_waited",
            "open_question": question,
            "error": "this question still waits for your answer; send it with reply_to",
        }

        # Beside a lookup, a message that asks to wait keeps its own turn.
        answers = await asyncio.wait_for(
            run_step(
                ctx,
                [lookup_tool("81 euros")],
                ("message_agent", line),
                ("room_rate", {"room": "Room 7"}),
            ),
            5,
        )
        assert answers["room_rate"].startswith("Not executed: `room_rate`")
        assert json.loads(answers["message_agent"])["next"]["result"] == "not_waited"
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_restart_during_the_wait_does_not_repeat_the_answer(
        self, tmp_path, pod
    ):
        """The step that answered and waited runs again after a restart. The
        journal knows the answer: the voice does not hear it twice, and the
        step goes on waiting."""
        sid = pod.open_session()
        pod.say(sid, "caller", "What does Room 7 cost?")
        first = pod.delegate(sid)
        pod.journal_row(
            sid,
            {
                "event_id": "job_before",
                "kind": "answer",
                "speaker": "job",
                "text": "It costs 81 euros.",
                "delegation_id": first,
            },
        )
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)

        # At once, before the new run has read the journal.
        step = asyncio.create_task(
            runtime.message_agent(
                handle, "It costs 81 euros.", reply_to=first, then_wait=True
            )
        )
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        await asyncio.sleep(0.1)
        assert not step.done()
        pod.say(sid, "caller", "Does that include breakfast?")
        second = pod.delegate(sid)

        outcome = await step
        assert outcome["result"] == "answered"
        assert outcome["next"]["question"]["delegation_id"] == second
        assert pod.session(sid).appends == []
        # Other words for that question are no repetition: they are not
        # reported as said.
        more = await runtime.message_agent(handle, "And a view.", reply_to=first)
        assert more["result"] == "unknown_question"
        await runtime.close()


class TestSessionStates:
    @pytest.mark.asyncio
    async def test_a_handoff_still_on_its_way_is_retried(self, tmp_path, pod):
        """The job can be dispatched before the pod has the session: 404 while
        the journal says ringing means not yet."""
        sid = pod.open_session(unknown_for=3, journal_status="ringing")
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)

        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.session(sid).journal_status = None
        pod.say(sid, "caller", "Hello?")
        pod.delegate(sid)
        assert (await runtime.wait_agent(handle, 10))["result"] == "question"
        await runtime.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "reason", "expected"),
        [
            ("ended", "remote_hangup", "remote_hangup"),
            ("failed", None, "failed"),
            ("rejected", None, "rejected"),
        ],
    )
    async def test_a_session_over_before_the_job_settles_at_once(
        self, tmp_path, pod, status, reason, expected
    ):
        """The missed-session path: the pod no longer knows the session and
        the journal says it is over; the run settles from the journal."""
        sid = pod.open_session(status=status, forgotten=True)
        pod.session(sid).close_reason = reason
        pod.say(sid, "caller", "Is anyone there?")
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)

        waited = await runtime.wait_agent(handle, 10)

        assert waited["result"] == "ready" and waited["outcome"] == "completed"
        report = report_of(runtime, handle)
        assert f"Ended: {expected}." in report
        assert "Caller: Is anyone there?" in report
        assert "comes from the session's journal" in report
        assert ctx._replan_request == f"live session ended: {expected}"
        assert ctx.consume_live_session_end() == expected
        await runtime.close()

    @pytest.mark.asyncio
    async def test_an_ended_session_past_its_replay_settles_from_the_pod(
        self, tmp_path, pod
    ):
        sid = pod.open_session()
        pod.say(sid, "caller", "Goodbye.")
        pod.close(sid)
        session = pod.session(sid)
        session.history = [(time.monotonic() - 10, e) for _, e in session.history]
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)

        waited = await runtime.wait_agent(handle, 10)

        assert waited["outcome"] == "completed"
        assert "Ended: remote_hangup." in report_of(runtime, handle)
        assert "Caller: Goodbye." in report_of(runtime, handle)
        assert ctx.consume_live_session_end() == "remote_hangup"
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_session_the_pod_never_learns_is_gone_after_the_window(
        self, tmp_path, pod
    ):
        sid = pod.open_session(forgotten=True)
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)

        waited = await runtime.wait_agent(handle, 10)

        assert waited["outcome"] == "completed"
        assert "Ended: session_gone." in report_of(runtime, handle)
        assert ctx.consume_live_session_end() == "session_gone"
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_refused_lease_ends_the_session_for_the_job(self, tmp_path, pod):
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid, lease="scl_wrong")
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)

        waited = await runtime.wait_agent(handle, 10)

        assert "Ended: not_authorized." in report_of(runtime, handle)
        assert waited["outcome"] == "completed"
        assert pod.session(sid).attached == 0
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_voice_subagent_that_fails_still_turns_the_job(self, tmp_path):
        ctx, _ = make_parent(tmp_path, subagents=live_roster())
        ctx.config["live_session"] = {"session_id": "s"}  # no endpoint anywhere
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)

        waited = await runtime.wait_agent(handle, 10)

        assert waited["outcome"] == "error"
        assert ctx.consume_live_session_end() == "the voice subagent failed"
        await runtime.close()


class TestVoiceFailed:
    """A talk whose voice failed tells the job so; a talk that ended does not
    (browser_live_talk §4.11)."""

    async def _settled(self, tmp_path, pod, sid):
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        handle = await start_voice(runtime)
        return ctx, runtime, handle

    @pytest.mark.asyncio
    async def test_the_error_before_the_close_is_the_jobs_failure(self, tmp_path, pod):
        sid = pod.open_session()
        ctx, runtime, handle = await self._settled(tmp_path, pod, sid)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "Do you have a room for the fourth of May?")
        pod.delegate(sid)
        assert (await runtime.wait_agent(handle, 10))["result"] == "question"
        pod.fail_voice(sid, "llm: 401")

        waited = await runtime.wait_agent(handle, 10)

        failure = (
            "The live session's voice failed (talking model: HTTP 401, the API "
            "key was refused)."
        )
        assert waited["result"] == "ready" and waited["error"] == failure
        assert ctx.consume_live_session_end() == "voice_failed"
        assert ctx.live_session_failure == failure
        report = report_of(runtime, handle)
        assert f"Ended: voice_failed. {failure} The conversation broke off" in report
        # Nothing of the talk is lost.
        assert "Caller: Do you have a room for the fourth of May?" in report
        assert "[unanswered] Do you have a room for the fourth of May?" in report
        await runtime.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("forgotten", [True, False])
    async def test_a_failure_from_before_the_attach_comes_from_the_journal(
        self, tmp_path, pod, forgotten
    ):
        sid = pod.open_session(forgotten=forgotten)
        pod.say(sid, "caller", "Is breakfast included?")
        pod.fail_voice(sid, "tts: 429")
        session = pod.session(sid)
        session.history = [(time.monotonic() - 10, e) for _, e in session.history]
        ctx, runtime, handle = await self._settled(tmp_path, pod, sid)

        await runtime.wait_agent(handle, 10)

        assert ctx.consume_live_session_end() == "voice_failed"
        assert ctx.live_session_failure == (
            "The live session's voice failed (speech output: HTTP 429, too many "
            "requests or no credit left)."
        )
        assert "Caller: Is breakfast included?" in report_of(runtime, handle)
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_close_whose_error_the_stream_lost_reads_the_journal(
        self, tmp_path, pod
    ):
        sid = pod.open_session()
        ctx, runtime, handle = await self._settled(tmp_path, pod, sid)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        await pod.wait_for(lambda: bool(pod.session(sid).subscribers))
        pod.fail_voice(sid, "stt: no answer", stream_error=False)

        await runtime.wait_agent(handle, 10)

        assert ctx.live_session_failure == (
            "The live session's voice failed (speech recognition: no answer)."
        )
        await runtime.close()

    @pytest.mark.asyncio
    async def test_a_close_without_any_error_still_fails(self, tmp_path, pod):
        sid = pod.open_session(status="ended", forgotten=True, close_reason="unknown")
        pod.journal_row(
            sid,
            {
                "event_id": "evt_only_the_close",
                "kind": "closed",
                "payload": {"reason": "unknown", "raw_reason": "voice_failed"},
            },
        )
        ctx, runtime, handle = await self._settled(tmp_path, pod, sid)

        await runtime.wait_agent(handle, 10)

        assert ctx.live_session_failure == (
            "The live session's voice failed (no reason was recorded)."
        )
        await runtime.close()

    @pytest.mark.asyncio
    async def test_the_failure_stands_when_another_end_wins_the_race(
        self, tmp_path, pod
    ):
        """The caller hangs up while the gateway is closing the failed talk."""
        sid = pod.open_session()
        ctx, runtime, handle = await self._settled(tmp_path, pod, sid)
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.engine_error(sid, "voice_failed", "llm: 402")
        pod.close(sid, "remote_hangup")

        await runtime.wait_agent(handle, 10)

        assert ctx.consume_live_session_end() == "voice_failed"
        assert "HTTP 402, no credit left" in ctx.live_session_failure
        await runtime.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("code", ["stage_failed", "rate_limited", None])
    @pytest.mark.parametrize("missed", [True, False])
    async def test_any_other_error_is_no_failure(self, tmp_path, pod, code, missed):
        """One failed turn, then the talk went on and the person hung up."""
        sid = pod.open_session()
        if missed:
            pod.engine_error(sid, code, "tts: 500")
            pod.close(sid)
        ctx, runtime, handle = await self._settled(tmp_path, pod, sid)
        if not missed:
            await pod.wait_for(lambda: pod.session(sid).attached == 1)
            pod.engine_error(sid, code, "tts: 500")
            pod.close(sid)

        waited = await runtime.wait_agent(handle, 10)

        assert "error" not in waited
        assert ctx.consume_live_session_end() == "remote_hangup"
        assert ctx.live_session_failure is None
        assert "Ended: remote_hangup.\n" in report_of(runtime, handle)
        await runtime.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "reason", ["expired", "connection_lost", "close_requested", "unknown", "idle"]
    )
    async def test_every_ordinary_end_is_no_failure(self, tmp_path, pod, reason):
        sid = pod.open_session()
        pod.close(sid, reason)
        ctx, runtime, handle = await self._settled(tmp_path, pod, sid)

        await runtime.wait_agent(handle, 10)

        assert ctx.consume_live_session_end() == reason
        assert ctx.live_session_failure is None
        silence = (
            "Ended: idle. Nobody spoke any more, so the line ended the session. "
            "That is a normal end, not a fault.\n"
        )
        assert (silence in report_of(runtime, handle)) is (reason == "idle")
        await runtime.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("error", "detail"),
        [
            (
                "handoff failed: engine request refused, HTTP 401 invalid_api_key",
                "engine request refused, HTTP 401 invalid_api_key",
            ),
            ("accept failed: HTTP 500 server_error", "HTTP 500 server_error"),
            (
                "accept failed: HTTP 409 busy",
                "every place at its voice was taken, try again later",
            ),
            (
                "handoff failed: engine request refused, HTTP 409 busy",
                "every place at its voice was taken, try again later",
            ),
            (None, "no reason was recorded"),
        ],
    )
    async def test_a_handover_that_failed_is_the_jobs_failure(
        self, tmp_path, pod, error, detail
    ):
        sid = pod.open_session(status="failed", forgotten=True, error=error)
        ctx, runtime, handle = await self._settled(tmp_path, pod, sid)

        await runtime.wait_agent(handle, 10)

        assert ctx.consume_live_session_end() == "failed"
        assert ctx.live_session_failure == (
            f"The live session could not start: its line did not take it ({detail})."
        )
        await runtime.close()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            "accept failed: HTTP 404 session_not_found",
            "handoff failed: engine request refused, HTTP 404 session_not_found",
        ],
    )
    async def test_a_caller_gone_before_the_accept_is_a_missed_call(
        self, tmp_path, pod, error
    ):
        """The engine knows no such call any more: the person hung up while it
        rang. Hanging up is no failure."""
        sid = pod.open_session(status="failed", forgotten=True, error=error)
        ctx, runtime, handle = await self._settled(tmp_path, pod, sid)

        await runtime.wait_agent(handle, 10)

        assert ctx.consume_live_session_end() == "failed"
        assert ctx.live_session_failure is None
        await runtime.close()

    @pytest.mark.parametrize(
        ("message", "expected"),
        [
            ("llm: 401", "talking model: HTTP 401, the API key was refused"),
            (
                "stt: HTTP 503",
                "speech recognition: HTTP 503, the provider had an error",
            ),
            ("tts: 418", "speech output: HTTP 418"),
            ("speech: no answer", "speech: no answer"),
            ("the model would not load", "the model would not load"),
            ("  ", "no reason was recorded"),
        ],
    )
    def test_stage_and_status_in_a_persons_words(self, message, expected):
        assert live_mod.voice_failure_reason(message) == expected


class TestLeaseStaysInProcess:
    @pytest.mark.asyncio
    async def test_the_lease_never_reaches_logs_reports_or_the_journal(
        self, tmp_path, pod, caplog
    ):
        caplog.set_level(logging.DEBUG)
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())
        exchange = await attach_live_session(ctx)
        handle = exchange[1].content.split("[subagent ", 1)[1].split(" ", 1)[0]
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "What time is it?")
        delegation_id = pod.delegate(sid)
        await runtime.wait_agent(handle, 10)
        await runtime.message_agent(handle, "It is noon.", reply_to=delegation_id)
        listed = await runtime.list_agents()
        await runtime.stop_agent(handle, 2.0)
        run = runtime._background[handle]

        surfaces = [
            caplog.text,
            run.envelope,
            str(exchange),
            json.dumps(listed),
            json.dumps(pod.journal[sid]),
            runtime.active_subagents_block(),
            repr(ctx),
            json.dumps(ctx.config, default=str),
        ]
        for surface in surfaces:
            assert LEASE not in surface
        await runtime.close()


class TestLiveJob:
    """A live-session job starts with its session attached as the voice subagent."""

    @pytest.mark.asyncio
    async def test_attach_seeds_a_delegate_exchange(self, tmp_path, pod):
        from langchain_core.messages import AIMessage, ToolMessage

        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid)
        runtime = runtime_for(ctx, ledger=StrictLedger())

        exchange = await attach_live_session(ctx)

        assert isinstance(exchange[0], AIMessage)
        assert isinstance(exchange[1], ToolMessage)
        call_ = exchange[0].tool_calls[0]
        assert call_["name"] == "delegate_agent"
        assert call_["args"]["subagent_type"] == "voice"
        assert call_["args"]["run_in_background"] is True
        assert exchange[1].tool_call_id == call_["id"]
        assert "queued" in exchange[1].content
        handle = exchange[1].content.split("[subagent ", 1)[1].split(" ", 1)[0]
        assert runtime._background[handle].live_primary is True
        await pod.wait_for(lambda: pod.session(sid).attached == 1)
        pod.say(sid, "caller", "When is my appointment?")
        pod.delegate(sid)
        assert (await runtime.wait_agent(handle, 10))["result"] == "question"
        pod.close(sid)
        await runtime.wait_agent(handle, 10)
        assert ctx.consume_live_session_end() == "remote_hangup"
        assert "<voice_facts>" not in exchange[1].content
        await runtime.close()

    @pytest.mark.asyncio
    async def test_the_receipt_tells_the_back_office_the_voices_facts(
        self, tmp_path, pod
    ):
        """The voice answers what its facts cover; the job must know them too
        (phone_calls_as_subagents §7.4 I1)."""
        sid = pod.open_session()
        ctx = parent_with_session(
            tmp_path, pod, sid, facts="We open at nine.", greeting="Hello."
        )
        runtime = runtime_for(ctx, ledger=StrictLedger())

        exchange = await attach_live_session(ctx)

        receipt = exchange[1].content
        assert "queued" in receipt
        assert receipt.endswith("<voice_facts>\nWe open at nine.\n</voice_facts>")
        await runtime.close()

    def test_the_briefing_reads_a_facts_file_and_skips_what_it_cannot_read(
        self, tmp_path
    ):
        (tmp_path / "facts.md").write_text("Parking is free.\n")
        entry = {"_deployment_dir": str(tmp_path), "live": {"facts_file": "facts.md"}}
        assert "Parking is free." in voice_briefing(entry)
        missing = {"_deployment_dir": str(tmp_path), "live": {"facts_file": "x.md"}}
        assert voice_briefing(missing) == ""
        assert voice_briefing({"live": {"facts": "  "}}) == ""
        assert "Late check-in" in voice_briefing(
            {**missing, "live": {**missing["live"], "voice_prompt": "Late check-in."}}
        )
        assert voice_briefing(None) == ""

    def test_the_briefing_holds_what_the_job_adds_and_not_how_the_voice_speaks(self):
        entry = {
            "live": {
                "facts": "Parking is free.",
                "voice_prompt": "Room 12 is closed today.",
                "prompt": "Speak in short sentences.",
            }
        }
        assert voice_briefing(entry).endswith(
            "<voice_facts>\nParking is free.\n\nRoom 12 is closed today.\n"
            "</voice_facts>"
        )
        assert "Speak in short" not in voice_briefing(entry)

    @pytest.mark.asyncio
    async def test_the_attached_voice_is_the_one_the_orchestrator_speaks_with(
        self, tmp_path, pod
    ):
        """Two live entries: the roster's default speaks, not the first."""
        sid = pod.open_session()
        ctx = parent_with_session(tmp_path, pod, sid, facts="Day desk facts.")
        block = ctx.config["subagents"]
        night = {**block["roster"]["voice"], "live": {"facts": "Night desk facts."}}
        block["roster"]["night"], block["default"] = night, "night"
        runtime = runtime_for(ctx, ledger=StrictLedger())

        exchange = await attach_live_session(ctx)

        assert find_live_entry(ctx.config)[0] == "night"
        assert exchange[0].tool_calls[0]["args"]["subagent_type"] == "night"
        assert "Night desk facts." in exchange[1].content
        await runtime.close()

    @pytest.mark.asyncio
    async def test_other_jobs_are_untouched(self, tmp_path):
        ctx, _ = make_parent(tmp_path)
        assert await attach_live_session(ctx) is None

    @pytest.mark.asyncio
    async def test_a_job_whose_expert_has_no_live_entry_turns_strategic(self, tmp_path):
        ctx, _ = make_parent(tmp_path)
        runtime_for(ctx, ledger=StrictLedger())
        ctx.config["live_session"] = {"session_id": "s", "endpoint_url": "http://p"}

        assert await attach_live_session(ctx) is None
        assert ctx.consume_live_session_end() == "the voice subagent could not start"

    @pytest.mark.asyncio
    async def test_resume_supersedes_the_old_run_and_attaches_a_new_one(
        self, tmp_path, pod
    ):
        """recover_orphans ends the predecessor's row superseded, without an
        interrupted delivery; the re-attach reads the journal from the start
        and the old handle leads to the new run."""
        sid = pod.open_session()
        pod.say(sid, "caller", "Are you still there?")
        delegation_id = pod.delegate(sid)
        ctx = parent_with_session(tmp_path, pod, sid)
        ledger = StrictLedger()
        ledger.live = [
            {
                "thread_id": "11111111-2222-4333-8444-555555555555",
                "runtime_generation": "aaaaaaaa-1111-4222-8333-444444444444",
                "handle": "voice-0ld0",
                "subagent_type": "voice",
                "run_in_background": True,
                "total_turns": 3,
            }
        ]
        runtime = runtime_for(ctx, ledger=ledger)

        recovered = await runtime.recover_orphans()

        assert recovered[0]["outcome"] == "interrupted:superseded"
        assert ledger.updates == [
            (
                "11111111-2222-4333-8444-555555555555",
                {
                    "status": "interrupted",
                    "outcome": "interrupted:superseded",
                    "turns": 3,
                    "tokens": 0,
                    "error": "superseded by a new attach to the live session",
                },
            )
        ]
        assert not ledger.terminal_calls  # no interrupted report delivered
        assert not runtime.drain_local_deliveries()

        await attach_live_session(ctx)
        (run,) = runtime._background.values()
        assert run.replaces == ["voice-0ld0"]
        assert "Reconnected to the live session" in runtime.active_subagents_block()
        assert "voice-0ld0" in runtime.active_subagents_block()
        waited = await runtime.wait_agent("voice-0ld0", 10)
        assert waited["result"] == "question"
        assert waited["handle"] == run.handle
        assert waited["question"]["delegation_id"] == delegation_id
        await runtime.close()

    def test_init_node_starts_tactical_with_the_exchange(self, tmp_path):
        from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

        from agent.graph import create_init_strategic_todos_node
        from agent.managers.todo import TodoManager

        workspace = MagicMock()
        workspace.read_file.side_effect = lambda name: (
            "A live session on the voice desk." if name == "task_brief.md" else ""
        )
        todo = TodoManager(workspace=MagicMock())
        exchange = [
            AIMessage(
                content="",
                tool_calls=[
                    {
                        "name": "delegate_agent",
                        "args": {},
                        "id": "call_live_1",
                        "type": "tool_call",
                    }
                ],
            ),
            ToolMessage(
                content="[subagent voice-ab12 · voice · queued]",
                tool_call_id="call_live_1",
            ),
        ]
        tool_context = MagicMock(_initial_tool_exchange=exchange)
        config = MagicMock()
        config.extra = {"live_session": {"session_id": "s"}}
        config._deployment_dir = None
        config.llm.model = ""
        node = create_init_strategic_todos_node(
            workspace, todo, config, tool_context=tool_context
        )

        result = node({"job_id": "j", "phase_number": 0})

        assert result["is_strategic_phase"] is False
        assert result["phase_number"] == 0
        first = result["messages"][0]
        assert isinstance(first, HumanMessage)
        assert "You are starting in tactical mode" in first.content
        assert "Current Tasks — Phase 0 (Tactical)" in first.content
        assert result["messages"][1:] == exchange
        (live_todo,) = todo.list_all()
        assert live_todo.content.startswith(
            "Handle the live session until it ends: wait for the voice "
            "subagent's questions and answer them."
        )
        assert result["todos"][0]["content"] == live_todo.content
        assert todo.is_strategic_phase is False
        assert tool_context._initial_tool_exchange is None

    def test_receptionist_expert(self):
        """The shipped live-session expert (receptionist_expert.md)."""
        import yaml

        from shared.runtime.core.loader import (
            get_live_post_session_todos_from_config,
            load_agent_config,
        )

        path = Path(__file__).resolve().parents[1] / "config/experts/receptionist"
        # Dispatch resolves the expert's directory from its asset_name.
        cfg = load_agent_config(str(path / "config.yaml"), deployment_dir=str(path))
        assert cfg.delegation.enabled is True
        entry = cfg.subagents.roster["voice"]
        assert is_live_entry(entry)
        assert cfg.subagents.default is None  # never delegated by default
        assert entry["live"]["voice"] == "marin"
        assert "AI assistant" in entry["live"]["greeting"]
        assert "take a message" in entry["live"]["persona"].lower()
        assert {"wait_agent", "message_agent", "delegate_agent", "stop_agent"} <= set(
            cfg.tools.delegation
        )
        # A person waits for every answer; their details stay out of memory.
        assert cfg.llm.reasoning_level == "low"
        assert cfg.memory.enabled is False
        raw = yaml.safe_load((path / "config.yaml").read_text())
        authored = raw["spec"]["runtime"]["config"]["config"]
        assert authored["tools"]["research"] == ["web_search", "extract_webpage"]
        assert authored["tools"]["knowledge"] == [
            "kb_search",
            "kb_read",
            "kb_list",
            "kb_write",
            "kb_update",
        ]
        assert authored["tools"]["communication"] == []
        # The automation sets the autonomy (no per-job-kind rules).
        assert "autonomy" not in authored
        assert raw["spec"]["workspacePreference"] == {"backend": "none"}
        # It starts tactical from the framework's live todos and records the
        # conversation and its knowledge gaps from its own post-session todos.
        assert not (path / "strategic_todos_initial.yaml").exists()
        after = get_live_post_session_todos_from_config(cfg, None)
        assert [t["id"] for t in after] == ["todo_1", "todo_2"]
        assert 'kb_write(type="question"' in after[0]["content"]
        assert "job_complete" in after[1]["content"]


class TestAgentAttach:
    """``UniversalAgent._attach_live_session`` at a fresh start and a resume."""

    def _agent(self, context, values=None):
        from agent.agent import UniversalAgent

        agent = UniversalAgent.__new__(UniversalAgent)
        agent._tool_context = context
        agent._current_job_id = "job-1"
        agent._graph = MagicMock()
        agent._graph.aget_state = AsyncMock(return_value=MagicMock(values=values or {}))
        return agent

    @pytest.mark.asyncio
    async def test_a_fresh_start_seeds_the_exchange(self, monkeypatch):
        attach = AsyncMock(return_value=["exchange"])
        monkeypatch.setattr(live_mod, "attach_live_session", attach)
        context = MagicMock(config={"live_session": {"session_id": "s"}})
        agent = self._agent(context)

        await agent._attach_live_session({"job_id": "job-1"}, {})

        attach.assert_awaited_once_with(context)
        assert context._initial_tool_exchange == ["exchange"]
        agent._graph.aget_state.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_resume_reattaches_until_the_end_was_taken_in(self, monkeypatch):
        attach = AsyncMock(return_value=["exchange"])
        monkeypatch.setattr(live_mod, "attach_live_session", attach)
        context = MagicMock(config={"live_session": {"session_id": "s"}})
        context._initial_tool_exchange = None

        await self._agent(context)._attach_live_session(None, {})
        attach.assert_awaited_once_with(context)
        assert context._initial_tool_exchange is None  # history not reseeded

        attach.reset_mock()
        ended = {"live_session_ended": {"reason": "expired", "phase_number": 0}}
        await self._agent(context, ended)._attach_live_session(None, {})
        attach.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_other_jobs_attach_nothing(self, monkeypatch):
        attach = AsyncMock()
        monkeypatch.setattr(live_mod, "attach_live_session", attach)
        await self._agent(MagicMock(config={}))._attach_live_session({}, {})
        attach.assert_not_awaited()
