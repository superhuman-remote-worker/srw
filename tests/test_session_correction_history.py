"""Recovery and rewind of a turn whose corrections land after a later input."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from langchain_core.messages import AIMessage, HumanMessage, RemoveMessage, ToolMessage

from agent.api import persistent_app as pa
from agent.api.turn_executor import _PENDING_INPUT_SQL, strip_restored_pending_humans
from agent.core.context import ContextConfig, ContextManager
from agent.core.thread_messages import _serialize_message_row
from orchestrator.services.thread_rewind import RewindFailure, ThreadRewindService
from shared.runtime.core.message_markers import (
    CORRECTION_ID_KEY,
    is_compaction_summary,
    is_protected_message,
    pin_turn_input,
    stamp_turn_membership,
)
from shared.thread_rewind import UnsafeRewind
from tests import test_stateless_rewind_real_postgres as rewind
from tests.test_subagent_thread_migration import _agent_db

pg_dsn = rewind.pg_dsn
_schema_applied = rewind._schema_applied
db = rewind.db


def _correction(mid):
    return HumanMessage(
        content="same text",
        id=str(mid),
        additional_kwargs={CORRECTION_ID_KEY: str(mid)},
    )


@pytest.mark.parametrize("stateless", [False, True])
def test_equal_text_is_neither_a_turn_boundary_nor_a_pending_input(stateless):
    input_id = str(uuid4())
    messages = [
        HumanMessage(content="same text", id=input_id),
        AIMessage(content="before the correction", id=str(uuid4())),
        ToolMessage(content="ok", tool_call_id="result", id=str(uuid4())),
        _correction(uuid4()),
        _correction(uuid4()),
    ]
    for message in messages:
        stamp_turn_membership(message, 4)
    turn = pa._select_turn_messages(
        messages,
        4,
        authoritative_turn_boundary=stateless,
        turn_input_message_id=input_id if stateless else None,
    )
    assert turn == messages[1:]
    rows = [_serialize_message_row(msg, 4) for msg in turn]
    assert [row["role"] for row in rows] == ["ai", "tool", "correction", "correction"]
    assert rows[-1]["additional_kwargs"] == {CORRECTION_ID_KEY: messages[-1].id}
    assert (
        strip_restored_pending_humans(
            messages, [{"id": str(uuid4()), "role": "human", "content": "same text"}]
        )
        == 0
    )
    restored = pa._db_rows_to_lc_messages([*rows[-2:], rows[-1]])
    assert [m.id for m in restored] == [messages[-2].id, messages[-1].id]
    assert all(isinstance(m, HumanMessage) for m in restored)
    assert all(not is_protected_message(m) for m in restored)


async def _seed(db, lane="stateless"):
    user, tid, (a, call, b, reply) = await rewind._seed_idle_thread(db)
    agent = _agent_db(db.pool)
    async with db.acquire() as conn:
        if lane != "stateless":
            await conn.execute("DELETE FROM run_queue WHERE unit_id=$1", tid)
            await conn.execute(
                "UPDATE threads SET execution_lane='pinned' WHERE id=$1", tid
            )
            # Its hint is wrong. The delivery identifies the consuming turn.
            await conn.execute(
                "UPDATE thread_messages SET turn_number=1 WHERE id=$1", b
            )
            await conn.execute(
                """INSERT INTO thread_input_deliveries
                (delivery_id,thread_id,message_id,source,state,admitted_at,admitted_turn_number,
                 settled_at,execution_lane)
                VALUES ($1,$2,$3,'direct_human','settled',now(),2,now(),'pinned')""",
                uuid4(),
                tid,
                b,
            )
        await conn.execute(
            """UPDATE thread_messages SET tool_calls='[{"id":"c","name":"read","args":{}}]'
               WHERE id=$1""",
            call,
        )
        # B is a promoted steer. It owns a new scheduling row, never a correction of A.
        await conn.execute(
            """INSERT INTO thread_submissions
                (thread_id,actor_id,request_id,action,content,conversation_revision,turn_id,
                 input_id,state,message_id)
               VALUES ($1,$2,$3,'steer','second prompt',0,2,$4,'started',$5)""",
            tid,
            UUID(user["id"]),
            uuid4(),
            a,
            b,
        )
    result, first, second, final = [uuid4() for _ in range(4)]
    messages = [
        ToolMessage(content="large result " * 150, id=str(result), tool_call_id="c"),
        _correction(first),
        _correction(second),
        AIMessage(content="done", id=str(final)),
    ]
    rows = [_serialize_message_row(msg, 1) for msg in messages]
    await agent.save_thread_messages(str(tid), rows)
    # Reconciliation upserts the exact same rows even after a tool boundary.
    await agent.save_thread_messages(str(tid), rows)
    async with db.acquire() as conn:
        for mid in (first, second):
            await conn.execute(
                """INSERT INTO thread_submissions
                    (id,thread_id,actor_id,request_id,action,content,conversation_revision,
                     turn_id,input_id,state,message_id)
                   VALUES ($1,$2,$3,$4,'steer','same text',0,1,$5,'included',$1)""",
                mid,
                tid,
                UUID(user["id"]),
                uuid4(),
                a,
            )
    return SimpleNamespace(
        user=user,
        tid=tid,
        agent=agent,
        a=a,
        b=b,
        reply=reply,
        first=first,
        second=second,
        retained=[str(mid) for mid in (a, call, result, first, second, final)],
    )


def _attach(monkeypatch, s, manager):
    session = SimpleNamespace(
        messages=[],
        turn_count=1,
        postgres_conn=s.agent,
        context_manager=manager,
        auxiliary_llm=None,
        config=SimpleNamespace(context_management=None),
    )
    monkeypatch.setattr(pa, "_session", session)
    monkeypatch.setattr(pa, "_agent", SimpleNamespace(postgres_conn=s.agent))
    monkeypatch.setattr(pa._session_identity, "_thread_id", str(s.tid))
    return session


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_midturn_compaction_reloads_ordered_pins_once(db, monkeypatch, lane):
    s = await _seed(db, lane)
    manager = ContextManager(
        config=ContextConfig(keep_recent_messages=1),
        model="gpt-4",
        preserve_message_identity=True,
    )
    session = _attach(monkeypatch, s, manager)
    rows = await s.agent.get_thread_messages_history(str(s.tid), newest_first=True)
    full = pa._db_rows_to_lc_messages(rows)
    assert [m.id for m in full] == [*s.retained, str(s.b), str(s.reply)]
    if lane == "stateless":
        async with db.acquire() as conn:
            pending = await conn.fetch(_PENDING_INPUT_SQL, s.tid, -1, 10)
            assert {row["id"] for row in pending} == {s.a, s.b}

    # The current turn is still running. B is waiting, outside the live context.
    live = full[:-2]
    for i in [0, 3, 4]:
        pin_turn_input(live[i])
    assert not any(
        "same text" in line for line in manager._format_messages_for_summary(live)
    )
    manager.summarize_conversation = AsyncMock(return_value="recap")
    bounded = await manager.summarize_and_compact(live, None)
    bounded = [m for m in bounded if not isinstance(m, RemoveMessage)]
    assert is_compaction_summary(bounded[0])
    pins = [str(s.a), str(s.first), str(s.second)]
    assert [m.id for m in bounded[1:4]] == pins
    assert await pa._persist_compaction_checkpoint(
        "recap", len(live), len(bounded), "auto"
    )
    checkpoint = await s.agent.get_latest_compaction_checkpoint(str(s.tid))
    # The boundary is the last summarized tool result. Both reseated
    # corrections are already in the tail and must still occur only once.
    assert checkpoint["boundary_id"] == s.retained[2]
    assert checkpoint["protected_ids"] == pins
    await pa._restore_session_messages()
    assert is_compaction_summary(session.messages[0])
    assert [m.id for m in session.messages[1:]] == [
        *pins,
        s.retained[-1],
        str(s.b),
        str(s.reply),
    ]
    # A boundary on B must not reload the rows of A inserted after B.
    seq = await s.agent.get_seq_for_message_id(str(s.tid), str(s.b))
    after = await s.agent.get_thread_messages_history(str(s.tid), seq_gt=seq)
    assert [r["id"] for r in after] == [str(s.reply)]


@pytest.mark.asyncio
async def test_unconfirmed_manifest_entry_forces_clean_rebuild_or_refusal(
    db, monkeypatch
):
    s = await _seed(db)
    session = _attach(monkeypatch, s, None)
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE thread_submissions SET state='review',message_id=NULL WHERE id=$1",
            s.second,
        )
    seq = await s.agent.get_seq_for_message_id(str(s.tid), str(s.first))
    await s.agent.save_thread_message(
        str(s.tid),
        role="summary",
        turn_number=1,
        content="stale",
        metrics={
            "boundary_id": str(s.first),
            "boundary_seq": seq,
            "protected_ids": [str(s.first), str(s.second)],
        },
    )
    await pa._restore_session_messages()
    assert [m.id for m in session.messages] == [
        *[mid for mid in s.retained if mid != str(s.second)],
        str(s.b),
        str(s.reply),
    ]
    visible = await db.get_thread_messages_history(str(s.tid))
    assert await db.get_thread_message_count(str(s.tid)) == len(visible)
    page, _ = await db.get_thread_messages_page(str(s.tid), limit=50)
    assert visible == page
    assert [r["id"] for r in page if r["role"] == "correction"] == [str(s.first)]
    assert all(isinstance(r["seq"], str) for r in page)
    session.messages.clear()
    monkeypatch.setattr(pa, "_resume_message_limit", 2)
    with pytest.raises(pa._SessionHistoryUnavailable):
        await pa._restore_session_messages()
    assert session.messages == []


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned", "detached"])
async def test_rewind_later_turn_preserves_previous_results_and_both_corrections(
    db, lane
):
    s = await _seed(db, lane)
    tid = str(s.tid)
    service = ThreadRewindService(db, lambda: True)
    await s.agent.save_thread_message(
        tid, role="summary", turn_number=2, content="future"
    )
    if lane == "stateless":
        assert (
            await service.preview(tid, s.first, s.user)
        ).refusal_code == "target_invalid"
    else:
        assert await s.agent.get_live_message(tid, str(s.first)) is None

    for expected_turn, target in [(1, s.b), (0, s.a)]:
        if lane == "stateless":
            body = await rewind._preview_request(service, s.user, s.tid, target)
            result, _ = await service.apply(tid, body, s.user)
            assert result.surviving_turn == expected_turn
        elif lane == "pinned":
            row = await s.agent.get_live_message(tid, str(target))
            assert not row["rewind_refusal"]
            if target == s.b:
                assert row["interleaved"]
            result = await s.agent.apply_rewind(tid, row["seq"], "conversation")
            assert result["surviving_turn"] == expected_turn
            assert await s.agent.resweep_rewind(tid, row["seq"]) == 0
        else:
            row = await db.get_live_thread_message(tid, str(target))
            result = await db.apply_thread_rewind(tid, row["seq"], s.user["id"])
            assert result["surviving_turn"] == expected_turn
        remaining = await db.get_thread_messages_history(tid)
        assert [row["id"] for row in remaining] == (s.retained if expected_turn else [])
        async with db.acquire() as conn:
            receipts = await conn.fetch(
                "SELECT state,content FROM thread_submissions WHERE thread_id=$1 ORDER BY ordinal",
                s.tid,
            )
            assert [(r["state"], r["content"]) for r in receipts] == [
                ("removed", ""),
                *(
                    [("included", "same text")] * 2
                    if expected_turn
                    else [("removed", "")] * 2
                ),
            ]
            assert (
                await conn.fetchval(
                    "SELECT conversation_revision FROM threads WHERE id=$1", s.tid
                )
                == 2 - expected_turn
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize("block", ["waiting", "attempt", "ambiguous"])
async def test_recheck_refuses_new_work_without_mutation(db, lane, block):
    s = await _seed(db, lane)
    tid = str(s.tid)
    service = ThreadRewindService(db, lambda: True)
    if lane == "stateless":
        body = await rewind._preview_request(service, s.user, s.tid, s.b)
    else:
        row = await s.agent.get_live_message(tid, str(s.b))
    async with db.acquire() as conn:
        if block == "attempt":
            await conn.execute(
                """INSERT INTO thread_submission_attempts
                  (id,thread_id,activation_id,submission_ids,fingerprint,state)
                  VALUES ($1,$2,$3,$4,'test','uncertain')""",
                uuid4(),
                s.tid,
                uuid4(),
                [s.first],
            )
        elif block == "waiting":
            await conn.execute(
                """INSERT INTO thread_submissions
                (thread_id,actor_id,request_id,action,content,conversation_revision,state)
                VALUES ($1,$2,$3,'queue','pending',0,'waiting')""",
                s.tid,
                UUID(s.user["id"]),
                uuid4(),
            )
        else:
            await conn.execute(
                "INSERT INTO thread_messages(thread_id,role,content,turn_number) VALUES ($1,'human','duplicate',1)",
                s.tid,
            )
    if lane == "stateless":
        with pytest.raises(RewindFailure, match="rewind_busy"):
            await service.apply(tid, body, s.user)
    else:
        assert (await s.agent.get_live_message(tid, str(s.b)))["rewind_refusal"]
        with pytest.raises(UnsafeRewind):
            await s.agent.apply_rewind(tid, row["seq"], "conversation")
    async with db.acquire() as conn:
        assert not await conn.fetchval(
            "SELECT count(*) FROM thread_messages WHERE thread_id=$1 AND rewound_at IS NOT NULL",
            s.tid,
        )
        assert not await conn.fetchval(
            "SELECT count(*) FROM thread_rewinds WHERE thread_id=$1", s.tid
        )


def test_pinned_walk_crosses_tool_images_and_corrections():
    from agent.services.image_content import make_multimodal_user_message

    request = HumanMessage(content="check this image", id=str(uuid4()))
    result = ToolMessage(content="ok", tool_call_id="t", id=str(uuid4()))
    image = make_multimodal_user_message("Image content from tool call t:", [])
    correction = _correction(uuid4())
    rows = pa._select_turn_messages(
        [request, result, image, correction],
        1,
        authoritative_turn_boundary=False,
        turn_input_message_id=None,
    )
    assert rows == [result, image, correction]


@pytest.mark.asyncio
async def test_failed_steering_checkpoint_is_not_announced_or_adopted(monkeypatch):
    s = SimpleNamespace(agent=SimpleNamespace(), tid=uuid4())
    session = _attach(monkeypatch, s, None)
    session.messages = [pin_turn_input(_correction(uuid4()))]
    persist = AsyncMock(side_effect=RuntimeError("checkpoint failed"))
    broadcast = Mock()
    monkeypatch.setattr(pa, "_persist_compaction_checkpoint", persist)
    monkeypatch.setattr(pa, "_broadcast", broadcast)
    with pytest.raises(RuntimeError, match="checkpoint failed"):
        await pa._record_compaction("cannot use", 10, 4, "auto")
    broadcast.assert_not_called()


@pytest.mark.asyncio
async def test_resweep_only_catches_abandoned_turn_stragglers(db):
    s = await _seed(db, "pinned")
    tid = str(s.tid)
    row = await s.agent.get_live_message(tid, str(s.b))
    await s.agent.apply_rewind(tid, row["seq"], "conversation")
    async with db.acquire() as conn:
        await conn.execute(
            """INSERT INTO thread_messages(thread_id,role,content,turn_number) VALUES
            ($1,'ai','retained',1), ($1,'ai','straggler',2)""",
            s.tid,
        )
    assert await s.agent.resweep_rewind(tid, row["seq"]) == 1
    async with db.acquire() as conn:
        await conn.execute(
            """INSERT INTO thread_messages(thread_id,role,content,turn_number) VALUES
            ($1,'human','replacement',2), ($1,'ai','already answered',2)""",
            s.tid,
        )
    assert await s.agent.resweep_rewind(tid, row["seq"]) == 0
    history = await db.get_thread_messages_history(tid)
    assert [r["content"] for r in history[-3:]] == [
        "retained",
        "replacement",
        "already answered",
    ]


@pytest.mark.asyncio
async def test_legacy_checkpoint_cannot_hide_a_correction_in_the_same_turn(
    db, monkeypatch
):
    s = await _seed(db)
    session = _attach(monkeypatch, s, None)
    seq = await s.agent.get_seq_for_message_id(str(s.tid), s.retained[-1])
    await s.agent.save_thread_message(
        str(s.tid),
        role="summary",
        turn_number=1,
        content="legacy",
        metrics={"boundary_seq": seq, "boundary_turn": 1},
    )
    await pa._restore_session_messages()
    assert [m.id for m in session.messages] == [*s.retained, str(s.b), str(s.reply)]


@pytest.mark.asyncio
async def test_safe_boundary_restores_an_earlier_equal_text_pin(db, monkeypatch):
    s = await _seed(db)
    session = _attach(monkeypatch, s, None)
    seq = await s.agent.get_seq_for_message_id(str(s.tid), s.retained[-1])
    await s.agent.save_thread_message(
        str(s.tid),
        role="summary",
        turn_number=1,
        content="covered A",
        metrics={
            "boundary_seq": seq,
            "boundary_id": s.retained[-1],
            "protected_ids": [str(s.a), str(s.first), str(s.second)],
        },
    )
    await pa._restore_session_messages()
    assert is_compaction_summary(session.messages[0])
    assert [m.id for m in session.messages[1:]] == [
        str(s.a),
        str(s.first),
        str(s.second),
        str(s.b),
        str(s.reply),
    ]
