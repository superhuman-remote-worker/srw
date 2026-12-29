"""Steering across real ownership fences and the main Session provider call."""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import asyncpg
import httpx
import pytest
import pytest_asyncio
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from testcontainers.postgres import PostgresContainer

from agent.api.session_steering import SessionSteering, SteeringUnavailable, _batch_ids
from agent.core.thread_messages import _serialize_message_row
from agent.persistent_graph import (
    PermissionOutcome,
    PersistentLoopCallbacks,
    run_persistent_loop,
)
from agent.services.image_content import ExtractedImage, make_multimodal_user_message
from orchestrator.database.postgres import PostgresDB
from shared.row_identity import _coerce_row_id
from shared.runtime.core.message_markers import CORRECTION_ID_KEY, is_protected_message
from shared.runtime.llm.reasoning_chat import ReasoningChatOpenAI
from shared.runtime.llm.key_ring import KeyRing
from shared.session_subagent_authority import (
    SessionParentAuthority,
    SessionParentAuthorityRefused,
)


@pytest.fixture(scope="module")
def dsn():
    with PostgresContainer("postgres:15") as pg:
        yield pg.get_connection_url().replace("postgresql+psycopg2", "postgresql")


@pytest_asyncio.fixture(scope="module")
async def schema(dsn):
    conn = await asyncpg.connect(dsn)
    try:
        path = (
            Path(__file__).resolve().parents[1]
            / "src/orchestrator/database/schema_current.sql"
        )
        await conn.execute(path.read_text())
    finally:
        await conn.close()


@pytest_asyncio.fixture(params=["stateless", "pinned"])
async def turn(dsn, schema, request):
    async with asyncpg.create_pool(dsn, min_size=1, max_size=4) as db:
        lane = request.param
        owner, tid, mid, aid = uuid4(), uuid4(), uuid4(), uuid4()
        await db.execute(
            "INSERT INTO users (id,display_name) VALUES($1,'owner')", owner
        )
        await db.execute(
            "INSERT INTO threads (id,user_id,status,execution_lane,metadata) "
            "VALUES ($1,$2,'active',$3,$4::jsonb)",
            tid,
            owner,
            lane,
            json.dumps(
                {
                    "_stateless_active_claim": {
                        "lease_token": 1,
                        "pod": "worker",
                        "pod_uid": "pod-1",
                    }
                }
                if lane == "stateless"
                else {}
            ),
        )
        if lane == "stateless":
            await db.execute(
                """INSERT INTO run_queue
                   (unit_id,unit_kind,state,leased_by,lease_token,leased_until,
                    interrupt_admission_lease_token,interrupt_admission_turn_id,
                    input_delivery_capable_lease_token)
                   VALUES ($1,'session_turn','leased','worker',1,now()+interval '5 min',1,1,1)""",
                tid,
            )
            authority = SessionParentAuthority(
                execution_lane=lane,
                parent_thread_id=tid,
                lease_token=1,
                executor_id="worker",
                executor_pod_uid="pod-1",
            )
        else:
            store = PostgresDB(dsn, min_connections=1, max_connections=2)
            await store.connect()
            try:
                provision = dict(
                    thread_id=str(tid),
                    expected_runtime_generation=str(
                        await db.fetchval(
                            "SELECT runtime_generation FROM threads WHERE id=$1", tid
                        )
                    ),
                    attempt_id=str(uuid4()),
                    pod_name=str(aid),
                    namespace="test",
                )
                assert await store.reserve_pinned_agent_pod_provision_intent(
                    **provision, provisioner="agent"
                )
                assert await store.publish_pinned_agent_pod_provision_intent(
                    **provision, pod_uid=str(tid)
                )
            finally:
                await store.close()
            async with db.acquire() as conn, conn.transaction():
                await conn.execute(
                    "INSERT INTO agents (id,config_name,status,hostname,pod_uid) "
                    "VALUES ($1,'session_base','session',$2,$3)",
                    aid,
                    str(aid),
                    str(tid),
                )
                binding = await conn.fetchrow(
                    "UPDATE threads SET agent_id=$2 WHERE id=$1 RETURNING runtime_generation,runtime_attach_token",
                    tid,
                    aid,
                )
                await conn.execute(
                    "UPDATE agents SET thread_id=$1 WHERE id=$2", tid, aid
                )
            authority = SessionParentAuthority(
                execution_lane=lane,
                parent_thread_id=tid,
                agent_id=aid,
                pod_uid=str(tid),
                session_runtime_generation=binding["runtime_generation"],
                runtime_attach_token=binding["runtime_attach_token"],
            )
        await db.execute(
            "INSERT INTO thread_messages(id,thread_id,role,content,turn_number) VALUES ($1,$2,'human','start',1)",
            mid,
            tid,
        )
        steering = SessionSteering(
            db,
            authority,
            1,
            mid,
            0,
            Mock(),
            process_generation=str(uuid4()) if lane == "pinned" else None,
        )
        assert await steering.open()
        await db.execute(
            "INSERT INTO thread_events(thread_id,epoch,seq,kind,payload) VALUES ($1,0,1,'turn.started',$2::jsonb)",
            tid,
            json.dumps(
                {
                    "input_id": str(mid),
                    "activation_id": str(steering.activation_id),
                    "turn_id": 1,
                }
            ),
        )
        yield steering


async def _submit(turn, content, action="steer"):
    return await turn.db.fetchval(
        """INSERT INTO thread_submissions
            (thread_id,actor_id,request_id,action,content,conversation_revision,activation_id,turn_id,input_id,state)
            SELECT id,user_id,$2,$3,$4,conversation_revision,$5,1,$6,$7 FROM threads WHERE id=$1 RETURNING id""",
        turn.thread_id,
        uuid4(),
        action,
        content,
        turn.activation_id,
        turn.input_id,
        "held" if action == "steer" else "waiting",
    )


async def _save(turn, msg):
    row = _serialize_message_row(msg, 1)
    await turn.db.execute(
        """INSERT INTO thread_messages (id,thread_id,role,content,turn_number,tool_calls,tool_call_id)
            VALUES($1,$2,$3,$4,1,$5::jsonb,$6) ON CONFLICT(id) DO NOTHING""",
        UUID(_coerce_row_id(row["id"])),
        turn.thread_id,
        row["role"],
        row["content"],
        json.dumps(row["tool_calls"]) if row.get("tool_calls") else None,
        row.get("tool_call_id"),
    )
    return True


def _batch():
    return [
        AIMessage(
            content="",
            id=str(uuid4()),
            tool_calls=[
                {"id": key, "name": "lookup", "args": {}} for key in ("first", "last")
            ],
        ),
        ToolMessage(content="2", id=str(uuid4()), tool_call_id="last"),
        ToolMessage(content="1", id=str(uuid4()), tool_call_id="first"),
    ]


def _config():
    return SimpleNamespace(
        llm=SimpleNamespace(model="gpt-4o", timeout=5),
        limits=SimpleNamespace(model_max_context_tokens=20000),
        memory=SimpleNamespace(enabled=False, observer_interval=5),
        context_management=SimpleNamespace(max_summary_length=10000),
        extra={},
    )


def _provider():
    return ReasoningChatOpenAI(
        api_key="test", base_url="http://127.0.0.1:1/v1", model="gpt-4o", max_retries=3
    ).bind_tools([])


def test_batch_requires_each_result_once_before_repair():
    ai, b, a = _batch()
    for partial in ([ai, b], [ai, b, b], [ai, b, a, a], [a, b]):
        with pytest.raises(SteeringUnavailable):
            _batch_ids(partial)
    assert _batch_ids([ai, b, a])[1] == ["last", "first"]


@pytest.mark.asyncio
async def test_pickup_is_ordered_durable_and_late_insert_waits(turn):
    claims = [await _submit(turn, "same"), await _submit(turn, "same")]
    queued = await _submit(turn, "later", "queue")
    batch = _batch()
    for msg in batch[:-1]:
        await _save(turn, msg)
    with pytest.raises(SteeringUnavailable):
        await turn.pickup(batch)
    assert (
        await turn.db.fetchval(
            "SELECT count(*) FROM thread_submissions WHERE thread_id=$1 AND state='held'",
            turn.thread_id,
        )
        == 2
    )
    await _save(turn, batch[-1])
    corrections = await turn.pickup(batch)
    late = await _submit(turn, "arrived later")
    assert [m.id for m in corrections] == list(map(str, claims))
    assert all(is_protected_message(m) for m in corrections)
    provider = _provider()
    request = batch + corrections
    manager = SimpleNamespace(get_token_count=lambda _: 20)
    for invalid in (batch, request + corrections, batch + corrections[::-1]):
        with pytest.raises(SteeringUnavailable):
            await turn.dispatch(invalid, provider, manager, _config(), {})
    with pytest.raises(SteeringUnavailable, match="fit"):
        await turn.dispatch(
            request,
            provider,
            SimpleNamespace(get_token_count=lambda _: 25000),
            _config(),
            {},
        )
    assert not await turn.db.fetchval(
        "SELECT 1 FROM thread_submission_attempts WHERE thread_id=$1", turn.thread_id
    )
    prepared = await turn.dispatch(request, provider, manager, _config(), {})
    assert prepared.bound.root_async_client.max_retries == 0
    assert provider.bound.root_async_client.max_retries == 3
    await turn.observe(AIMessage(content="", id="lc_run--local"))
    assert not await turn.db.fetchval(
        "SELECT 1 FROM thread_messages WHERE thread_id=$1 AND role='correction'",
        turn.thread_id,
    )
    await turn.observe(AIMessage(content="received", id="chatcmpl-demo"))
    await turn.observe(AIMessage(content="more"))
    turn.release(request)
    assert not any(is_protected_message(m) for m in corrections)
    assert turn.emit.call_count == 2
    assert turn.emit.call_args.args[1]["after_tool_id"] == "first"
    states = {
        row["id"]: row["state"]
        for row in await turn.db.fetch(
            "SELECT id,state FROM thread_submissions WHERE thread_id=$1", turn.thread_id
        )
    }
    assert states == {
        claims[0]: "included",
        claims[1]: "included",
        queued: "waiting",
        late: "held",
    }
    assert [
        r["role"]
        for r in await turn.db.fetch(
            "SELECT role FROM thread_messages WHERE thread_id=$1 ORDER BY seq",
            turn.thread_id,
        )
    ] == ["human", "ai", "tool", "tool", "correction", "correction"]
    attempt = await turn.db.fetchrow(
        "SELECT * FROM thread_submission_attempts WHERE thread_id=$1", turn.thread_id
    )
    assert (
        attempt["submission_ids"] == claims
        and attempt["provider_id"] == "chatcmpl-demo"
    )
    assert [
        m["position"] for m in json.loads(attempt["membership"])["corrections"]
    ] == [3, 4]
    assert "same" not in attempt["membership"]


@pytest.mark.asyncio
async def test_stale_owner_or_stop_cannot_dispatch(turn):
    await _submit(turn, "redirect")
    batch = _batch()
    for m in batch:
        await _save(turn, m)
    corrections = await turn.pickup(batch)
    if turn.authority.execution_lane == "stateless":
        await turn.db.execute(
            """INSERT INTO thread_interrupt_requests(thread_id,client_request_id,target_turn_id,
                   accepted_lease_token,accepted_leased_by,requested_by)
               VALUES ($1,$2,1,1,'worker','user')""",
            turn.thread_id,
            uuid4(),
        )
    else:
        await turn.db.execute(
            "UPDATE agents SET status='offline' WHERE id=$1", turn.authority.agent_id
        )
    messages = batch + corrections
    with pytest.raises((SteeringUnavailable, SessionParentAuthorityRefused)):
        await turn.dispatch(
            messages,
            _provider(),
            SimpleNamespace(get_token_count=lambda _: 0),
            _config(),
            {},
        )
    turn.release(messages)
    assert messages == batch
    assert not await turn.db.fetchval(
        "SELECT 1 FROM thread_submission_attempts WHERE thread_id=$1", turn.thread_id
    )


def _sse(delta, finish):
    payload = {
        "id": f"chatcmpl-{uuid4()}",
        "model": "gpt-4o",
        "object": "chat.completion.chunk",
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
    }
    return httpx.Response(
        200,
        headers={"content-type": "text/event-stream"},
        content=f"data: {json.dumps(payload)}\n\ndata: [DONE]\n\n",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "outcome", ["ok", "lost", "stop", "final", "mixed", "park", "rejected"]
)
async def test_loop_uses_one_real_sdk_attempt_after_complete_batch(
    turn, outcome, monkeypatch
):
    # A transport double below the SDK catches hidden SDK and wrapper retries.
    # Only the token counter is replaced so this test never needs a BPE download.
    monkeypatch.setattr(
        "shared.runtime.llm.reasoning_chat.count_request_tokens", lambda *_: 10
    )
    calls, messages = [], []
    provider = _provider()
    if outcome == "rejected":
        provider.bound.http_async_client._key_ring = KeyRing(["test-a", "test-b"])
    corrections = [await _submit(turn, "redirect"), await _submit(turn, "redirect")]
    await _submit(turn, "later", "queue")
    before = []

    async def answer(request):
        calls.append(json.loads(request.content)["messages"])
        if len(calls) == 1 and outcome != "final":
            tool_calls = [
                {
                    "id": name,
                    "index": i,
                    "type": "function",
                    "function": {
                        "name": "delegate_agent"
                        if outcome == "mixed" and i == 0
                        else "lookup",
                        "arguments": "{}",
                    },
                }
                for i, name in enumerate(("c1", "c2"))
            ]
            return _sse({"role": "assistant", "tool_calls": tool_calls}, "tool_calls")
        if outcome == "lost":
            raise httpx.ReadError("Response lost")
        if outcome == "rejected":
            return httpx.Response(429, json={"error": {"message": "quota exceeded"}})
        return _sse({"role": "assistant", "content": "done"}, "stop")

    monkeypatch.setattr(
        provider.bound.http_async_client, "_transport", httpx.MockTransport(answer)
    )
    interrupted = False

    async def compact(history, *args, **kwargs):
        nonlocal interrupted
        before.append([m.id for m in history])
        if outcome == "stop" and turn.pending:
            interrupted = True
        return history

    def stop():
        nonlocal interrupted
        if interrupted:
            interrupted = False
            return "hard"

    manager = SimpleNamespace(
        should_summarize=lambda _: False,
        ensure_within_limits=compact,
        get_token_count=lambda _: 100,
    )
    callbacks = PersistentLoopCallbacks(
        get_user_input=AsyncMock(
            side_effect=[
                {"content": "start", "id": str(turn.input_id)},
                asyncio.CancelledError,
            ]
        ),
        on_token=AsyncMock(),
        on_thinking=AsyncMock(),
        on_tool_start=AsyncMock(),
        on_tool_result=AsyncMock(),
        permission_check=AsyncMock(
            return_value=PermissionOutcome.NO_ANSWER if outcome == "park" else True
        ),
        on_turn_start=AsyncMock(return_value=turn),
        on_turn_complete=AsyncMock(),
        on_error=AsyncMock(),
        check_interrupt=stop,
        session_composer=True,
        persist_message=lambda m: _save(turn, m),
        current_turn_count=lambda: 0,
    )
    tool = SimpleNamespace(name="lookup", ainvoke=AsyncMock(return_value="found"))
    await run_persistent_loop(
        provider,
        [tool],
        manager,
        _config(),
        "system",
        callbacks,
        messages,
        initial_turn_count=40,
    )
    callbacks.on_turn_start.assert_awaited_once_with(
        1, input_message_id=str(turn.input_id), human=True
    )
    assert callbacks.on_turn_complete.await_count == 1
    terminal = callbacks.on_turn_complete.await_args.kwargs
    assert terminal["composer_outcome"] == {
        "lost": "failed",
        "stop": "interrupted",
        "park": "failed",
        "rejected": "failed",
    }.get(outcome, "completed"), callbacks.on_error.await_args
    assert len(calls) == (1 if outcome in {"final", "stop", "park"} else 2), (
        callbacks.on_error.await_args
    )
    assert "redirect" not in json.dumps(calls[0])
    assert all(m.get("content") != "later" for request in calls for m in request)
    if len(calls) > 1:
        assert calls[1][: len(calls[0])] == calls[0]
        assert [m["role"] for m in calls[1][-4:]] == ["tool", "tool", "user", "user"]
        assert [m["content"] for m in calls[1][-2:]] == ["redirect", "redirect"]
        assert CORRECTION_ID_KEY not in json.dumps(calls[1])
        assert before[-1][-2:] == list(map(str, corrections))
    assert tool.ainvoke.await_count == (
        0 if outcome in {"mixed", "final", "park"} else 2
    )
    assert not any(is_protected_message(m) for m in messages)
    assert [
        m.id
        for m in messages
        if isinstance(m, HumanMessage) and m.content == "redirect"
    ] == (list(map(str, corrections)) if outcome in {"ok", "mixed"} else [])
    expected = {
        "lost": "uncertain",
        "final": "held",
        "stop": "preparing",
        "park": "held",
        "rejected": "review",
    }.get(outcome, "included")
    assert (
        await turn.db.fetchval(
            "SELECT count(*) FROM thread_submissions WHERE thread_id=$1 AND state=$2",
            turn.thread_id,
            expected,
        )
        == 2
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", [False, True])
async def test_real_event_writer_admission_and_terminal_classification(
    turn, monkeypatch, stop
):
    """The API observes the exact owner hash and opening committed by the agent."""
    from agent.api import persistent_app as app
    from orchestrator.schemas.session_submissions import NewSubmission
    from orchestrator.services.session_submissions import (
        mutate_submission,
        reconcile_thread,
        submissions,
    )

    owner = turn.authority
    stateless = owner.execution_lane == "stateless"
    tid = turn.thread_id
    actor = {
        "id": str(
            await turn.db.fetchval("SELECT user_id FROM threads WHERE id=$1", tid)
        )
    }
    raw_input = f"msg_{uuid4().hex[:24]}"
    mid = UUID(_coerce_row_id(raw_input))
    await turn.db.execute(
        "UPDATE thread_messages SET id=$1 WHERE id=$2", mid, turn.input_id
    )
    writer = app._OrderedPersistentEventWriter(
        postgres_conn=turn.db,
        thread_id=str(tid),
        epoch=0,
        on_terminal_failure=Mock(),
        lease=SimpleNamespace(unit_id=str(tid), lease_token=1) if stateless else None,
        pinned_agent_id=owner.agent_id,
        pinned_runtime_generation=owner.session_runtime_generation,
        pinned_runtime_attach_token=owner.runtime_attach_token,
    )
    monkeypatch.setattr(app, "_event_writer", writer)
    monkeypatch.setattr(app, "_next_seq", 1)
    monkeypatch.setattr(app, "_events_epoch", 0)
    monkeypatch.setattr(
        app,
        "_session_identity",
        SimpleNamespace(
            thread_id=str(tid),
            parent_authority=lambda: owner,
            process_generation=turn.process_generation,
        ),
    )
    monkeypatch.setattr(
        app,
        "_session",
        SimpleNamespace(
            postgres_conn=turn.db, turn_count=0, workspace_sync=None, tool_decisions={}
        ),
    )
    monkeypatch.setattr(
        app, "_session_input", SimpleNamespace(clear_interrupt=Mock(return_value=stop))
    )
    monkeypatch.setattr(app, "_stateless_mode", lambda: stateless)
    monkeypatch.setattr(app, "_turn_event_open", False)
    monkeypatch.setattr(app, "_turn_start_external_hook", None)
    monkeypatch.setattr(app, "_cloud_sync_retry_pending", False)
    monkeypatch.setattr(app, "_should_notify_cloud_stage", lambda: False)
    monkeypatch.setattr(app, "_wire_session_aux_archiver", Mock())
    monkeypatch.setattr(app, "_fan_out_live_frame", Mock())
    for name in (
        "_await_pending_cloud_push",
        "_assert_no_pending_stateless_cloud_generation",
        "_cancel_background_cloud_push",
        "_auto_title_after_first_turn",
        "_retire_announced_permission_rows",
        "_reconcile_turn_with_retry",
    ):
        monkeypatch.setattr(app, name, AsyncMock())

    writer.start()
    try:
        active = await app._loop_on_turn_start(
            1, input_message_id=raw_input, human=True
        )
        assert active is not None and active.input_id == mid
        caps = await submissions(turn.db, tid, actor, "steer", None)
        assert caps["can_steer"] and caps["can_queue"]
        assert caps["activation_id"] == str(active.activation_id)
        opening = json.loads(
            await turn.db.fetchval(
                "SELECT payload FROM thread_events WHERE thread_id=$1 AND seq=2", tid
            )
        )
        assert opening["started_at"] and opening["input_id"] == str(mid)
        assert opening["activation_owner"] and str(
            owner.runtime_attach_token
        ) not in json.dumps(opening)
        for action in ("queue", "steer"):
            await mutate_submission(
                turn.db,
                tid,
                actor,
                "steer",
                NewSubmission(
                    action=action,
                    content=action,
                    request_id=uuid4(),
                    target_turn_id=1,
                    activation_id=active.activation_id,
                    expected_conversation_revision=active.revision,
                ),
            )
        await app._loop_on_turn_complete(
            1,
            turn_input_message_id=raw_input,
            steering=active,
            composer_outcome="completed",
        )
        completed = json.loads(
            await turn.db.fetchval(
                "SELECT payload FROM thread_events WHERE thread_id=$1 AND kind='turn.completed'",
                tid,
            )
        )
        assert completed["activation_id"] == str(active.activation_id)
        assert completed["composer_outcome"] == ("interrupted" if stop else "completed")
        assert app._reconcile_turn_with_retry.await_args.kwargs["strict_reconcile"]
        if stateless:
            await turn.db.execute(
                """UPDATE run_queue SET state='done',interrupt_admission_turn_id=NULL,
                    interrupt_admission_lease_token=NULL,leased_by=NULL,leased_until=NULL
                   WHERE unit_id=$1""",
                tid,
            )
        await reconcile_thread(SimpleNamespace(store=turn.db), tid)
        states = await submissions(turn.db, tid, actor, "steer", None)
        assert not states["can_steer"]
        assert [x["state"] for x in states["items"]] == (
            ["paused", "review"] if stop else ["waiting", "waiting"]
        )
    finally:
        await writer.close()


@pytest.mark.asyncio
async def test_image_carrier_and_pinned_delivery_hint_do_not_change_target(turn):
    if turn.authority.execution_lane == "pinned":
        # The hint is assigned when a request enters the inbox. The admission
        # can number it differently after deferral or while other inputs drain.
        await turn.db.execute(
            "UPDATE thread_messages SET turn_number=5 WHERE id=$1", turn.input_id
        )
        await turn.db.execute(
            """INSERT INTO thread_input_deliveries
               (delivery_id,thread_id,message_id,source,state,admitted_turn_number,
                admitted_at,owner_agent_id,owner_pod_uid,owner_runtime_generation,claim_generation)
               VALUES ($1,$2,$3,'direct_human','admitted',1,now(),$4,$5,$6,1)""",
            uuid4(),
            turn.thread_id,
            turn.input_id,
            turn.authority.agent_id,
            turn.authority.pod_uid,
            UUID(turn.process_generation),
        )
    batch = _batch()
    image = make_multimodal_user_message(
        "Image content from tool call last:", [ExtractedImage("aW1hZ2U=", "image/png")]
    )
    image.id = str(uuid4())
    batch.append(image)
    for msg in batch:
        await _save(turn, msg)
    claim = await _submit(turn, "include the image")
    if turn.authority.execution_lane == "pinned":
        generation = turn.process_generation
        turn.process_generation = str(uuid4())
        with pytest.raises(SteeringUnavailable):
            await turn.pickup(batch)
        turn.process_generation = generation
    corrections = await turn.pickup(batch)
    assert [c.id for c in corrections] == [str(claim)]
    assert (
        await turn.db.fetchval(
            "SELECT count(*) FROM thread_messages WHERE thread_id=$1 AND role='human'",
            turn.thread_id,
        )
        == 1
    )


@pytest.mark.asyncio
async def test_context_entries_stay_after_correction_and_are_not_repeated(turn):
    from shared.runtime.core.context_entries import (
        make_context_entry,
        fold_context_entries,
    )

    batch = _batch()
    await _submit(turn, "check the queue")
    for msg in batch:
        await _save(turn, msg)
    (correction,) = await turn.pickup(batch)
    entry = make_context_entry("memory", "some context", section="memory", turn=1)
    entry.id = str(uuid4())
    turn.pending_context.append(entry)
    unfolded = [*batch, correction, entry]
    request = fold_context_entries(unfolded)
    assert turn.without_provisional(unfolded) == batch
    assert request[-1].content.startswith("check the queue")
    manager = SimpleNamespace(get_token_count=lambda _: 100)
    for _ in range(2):
        await turn.dispatch(request, _provider(), manager, _config(), {})
        await turn.observe(AIMessage(content="included"))
    assert [
        row["role"]
        for row in await turn.db.fetch(
            "SELECT role FROM thread_messages WHERE thread_id=$1 ORDER BY seq",
            turn.thread_id,
        )
    ] == ["human", "ai", "tool", "tool", "correction", "context"]
    assert turn.emit.call_count == 1
    assert (
        await turn.db.fetchval(
            "SELECT count(*) FROM thread_submission_attempts WHERE thread_id=$1 AND state='included'",
            turn.thread_id,
        )
        == 2
    )
