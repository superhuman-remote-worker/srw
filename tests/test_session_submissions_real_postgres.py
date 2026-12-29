"""Dual-lane composer contract with independent writers and a real PostgreSQL."""

import asyncio
import hashlib
import json
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from orchestrator.schemas.session_submissions import (
    EditSubmission,
    NewSubmission,
    RemoveSubmission,
    SubmissionMutation,
)
from orchestrator.services.session_submissions import (
    mutate_submission,
    submissions,
    reconcile_thread,
)
from orchestrator.services.stateless_input_admission import (
    StatelessInputDependencies,
    admit_stateless_input,
)
from shared.session_activation import activation_owner
from tests import test_session_state_snapshot_real_postgres as pg

pg_dsn = pg.pg_dsn
_schema_applied = pg._schema_applied
db = pg.db


@pytest.mark.asyncio
async def test_frozen_submission_migration_rolls_back_and_retries(db):
    """The Squawk exception for 0612 covers only this atomic, new-table DDL."""
    ddl = (
        Path(__file__).resolve().parents[1]
        / "src/orchestrator/database/migrations/app/0612_session_submissions.sql"
    ).read_bytes()
    assert hashlib.sha256(ddl).hexdigest() == (
        "f468ad1c9217c55cbed6e927f4559ae6901f1be90613aab3778c73fcafd57f47"
    )
    async with db.acquire() as conn, conn.transaction():
        # Isolate the retry from the already installed snapshot in public.
        await conn.execute("CREATE SCHEMA composer_install")
        await conn.execute("SET LOCAL search_path = composer_install, public")
        with pytest.raises(asyncpg.DivisionByZeroError):
            async with conn.transaction():
                await conn.execute(ddl.decode())
                await conn.execute("SELECT 1 / 0")
        assert await conn.fetchval(
            "SELECT to_regclass('composer_install.thread_submissions') IS NULL"
        )
        await conn.execute(ddl.decode())
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM pg_tables WHERE schemaname = 'composer_install'"
            )
            == 4
        )


def request(action="queue", text="later", target=None):
    return NewSubmission(
        request_id=uuid4(),
        expected_conversation_revision=0,
        content=text,
        action=action,
        activation_id=target,
        target_turn_id=1 if target else None,
    )


class Session:
    def __init__(self, db, tid, actor, activation, lane):
        self.db, self.tid, self.user, self.activation, self.lane = (
            db,
            tid,
            {"id": actor},
            activation,
            lane,
        )
        self.deps = StatelessInputDependencies(
            store=db, schedule_stateless_workspace_ensure=lambda _: None
        )

    async def write(self, body, item=None, mode="steer"):
        resp = await mutate_submission(
            self.db, self.tid, self.user, mode, body, UUID(item["id"]) if item else None
        )
        assert resp["accepted"]
        return resp["item"]

    async def read(self, after=None):
        return await submissions(self.db, self.tid, self.user, "steer", after)

    async def reconcile(self):
        await reconcile_thread(self.deps, self.tid)

    async def finish(self, outcome="completed"):
        async with self.db.acquire() as conn:
            await conn.execute(
                """INSERT INTO thread_events(thread_id,epoch,seq,kind,payload)
                   VALUES ($1,0,2,'turn.completed',$2::jsonb)""",
                self.tid,
                json.dumps(
                    {
                        "turn_id": 1,
                        "activation_id": str(self.activation),
                        "composer_outcome": outcome,
                    }
                ),
            )
            await conn.execute(
                """UPDATE run_queue SET state='done',leased_by=NULL,leased_until=NULL,
                   interrupt_admission_lease_token=NULL,interrupt_admission_turn_id=NULL,
                   consumed_seq=input_seq WHERE unit_id=$1""",
                self.tid,
            )


async def active(db, lane):
    aid, mid = uuid4(), uuid4()
    actor, tid = uuid4(), uuid4()
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO users (id, display_name, email) VALUES ($1,'composer',$2)",
            actor,
            f"{actor}@example.test",
        )
        await conn.execute(
            """INSERT INTO threads (id,user_id,status,execution_lane,total_turns,metadata)
               VALUES ($1,$2,'active',$3,1,'{"config_override":{"workspace":{"backend":"virtual"}}}'::jsonb)""",
            tid,
            actor,
            lane,
        )
        if lane == "pinned":
            agent = uuid4()
            generation = await conn.fetchval(
                "SELECT runtime_generation FROM threads WHERE id=$1", tid
            )
            provision = dict(
                thread_id=str(tid),
                expected_runtime_generation=str(generation),
                attempt_id=str(uuid4()),
                pod_name=str(agent),
                namespace="test",
            )
            assert await db.reserve_pinned_agent_pod_provision_intent(
                **provision, provisioner="agent"
            )
            assert await db.publish_pinned_agent_pod_provision_intent(
                **provision, pod_uid=str(tid)
            )
            async with conn.transaction():
                await conn.execute(
                    """INSERT INTO agents(id,config_name,hostname,status,pod_uid)
                   VALUES ($1,'session_base',$2,'session',$3)""",
                    agent,
                    str(agent),
                    str(tid),
                )
                attach = await conn.fetchval(
                    "UPDATE threads SET agent_id=$2 WHERE id=$1 RETURNING runtime_attach_token",
                    tid,
                    agent,
                )
                await conn.execute(
                    "UPDATE agents SET thread_id=$1 WHERE id=$2", tid, agent
                )
            owner = activation_owner(
                tid,
                agent_id=agent,
                pod_uid=str(tid),
                runtime_generation=generation,
                runtime_attach_token=attach,
            )
        else:
            owner = activation_owner(tid, lease_token=1)
        await conn.execute(
            """INSERT INTO thread_events(thread_id,epoch,seq,kind,payload)
                 VALUES($1,0,1,'turn.started',$2::jsonb)""",
            tid,
            json.dumps(
                {
                    "activation_owner": owner,
                    "activation_id": str(aid),
                    "input_id": str(mid),
                    "turn_id": 1,
                }
            ),
        )
        seq = await conn.fetchval(
            """INSERT INTO thread_messages(id,thread_id,turn_number,role,content)
               VALUES ($1,$2,1,'human','first') RETURNING seq""",
            mid,
            tid,
        )
        if lane == "stateless":
            await conn.execute(
                """INSERT INTO run_queue(unit_id,unit_kind,state,leased_by,lease_token,
                   leased_until,interrupt_admission_lease_token,interrupt_admission_turn_id,
                   input_seq, consumed_seq) VALUES($1,'session_turn','leased','worker',1,
                   now()+interval '60 seconds',1,1,$2,0)""",
                tid,
                seq,
            )
    return Session(db, tid, actor, aid, lane)


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_exact_receipt_before_mutable_checks_and_cursor(db, lane):
    s = await active(db, lane)
    cmd = request("steer", "first correction", s.activation)
    a, b = await asyncio.gather(s.write(cmd), s.write(cmd))
    assert a == b
    page = await s.read()
    assert page["can_steer"] and page["items"] == [a]
    assert (await s.read(page["cursor"]))["items"] == []
    with pytest.raises(HTTPException) as exc:
        await s.write(cmd.model_copy(update={"content": "different"}))
    assert exc.value.detail["code"] == "request_id_reused"
    with pytest.raises(HTTPException) as exc:
        await submissions(db, s.tid, {"id": uuid4()}, "steer", None)
    assert exc.value.status_code == 403
    await s.finish()
    await s.reconcile()
    delta = await s.read(page["cursor"])
    assert delta["items"][0]["state"] == "waiting"
    assert (await s.write(cmd, mode="off"))["id"] == a["id"]
    with pytest.raises(HTTPException) as exc:
        await s.write(request("steer", "late", s.activation))
    assert exc.value.detail["code"] == "stale_target"


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_edited_head_transfers_once_with_no_reserved_gaps(db, lane):
    s = await active(db, lane)
    a = await s.write(request(text="delete me"))
    b = await s.write(request(text="edit me"))
    await s.write(request(text="last"))
    after = (await s.read())["cursor"]
    removed = await s.write(
        RemoveSubmission(
            request_id=uuid4(), expected_conversation_revision=0, expected_version=1
        ),
        a,
    )
    assert removed["state"] == "removed" and not removed["content"]
    edit = EditSubmission(
        request_id=uuid4(),
        expected_conversation_revision=0,
        expected_version=1,
        content="edited",
    )
    updated = await s.write(edit, b)
    assert updated["version"] == 2
    assert (await s.read(after))["items"] == [removed, updated]
    with pytest.raises(HTTPException) as exc:
        await s.write(edit.model_copy(update={"request_id": uuid4()}), b)
    assert exc.value.detail["item"] == updated
    await s.reconcile()
    async with db.acquire() as conn:
        assert (
            await conn.fetchval("SELECT total_turns FROM threads WHERE id=$1", s.tid)
            == 1
        )
    await s.finish()
    await s.reconcile()
    await asyncio.gather(s.reconcile(), s.reconcile())
    current = await s.read()
    assert [i["state"] for i in current["items"]] == ["starting", "waiting"]
    with pytest.raises(HTTPException):
        await s.write(
            RemoveSubmission(
                request_id=uuid4(),
                expected_conversation_revision=0,
                expected_version=current["items"][0]["version"],
            ),
            updated,
        )
    async with db.acquire() as conn:
        humans = await conn.fetch(
            "SELECT content,turn_number FROM thread_messages WHERE thread_id=$1 AND role='human' ORDER BY seq",
            s.tid,
        )
        assert [(r["content"], r["turn_number"]) for r in humans] == [
            ("first", 1),
            ("edited", 2),
        ]
        if lane == "pinned":
            assert (
                await conn.fetchval(
                    "SELECT COUNT(*) FROM thread_input_deliveries WHERE thread_id=$1",
                    s.tid,
                )
                == 1
            )
        else:
            assert (
                await conn.fetchval(
                    "SELECT state FROM run_queue WHERE unit_id=$1", s.tid
                )
                == "queued"
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_edit_steer_preserves_target_and_closes_at_pickup(db, lane):
    s = await active(db, lane)
    original = await s.write(request("steer", "first", s.activation))
    edit = EditSubmission(
        request_id=uuid4(),
        expected_conversation_revision=0,
        expected_version=original["version"],
        content="revised",
    )
    updated = await s.write(edit, original)
    for key in ("id", "action", "state", "ordinal", "activation_id", "turn_id"):
        assert updated[key] == original[key]
    assert updated["version"] == original["version"] + 1
    assert await s.write(edit, original) == updated
    with pytest.raises(HTTPException) as stale:
        await s.write(edit.model_copy(update={"request_id": uuid4()}), original)
    assert stale.value.detail["item"] == updated

    async with db.acquire() as conn:
        claimed = await conn.fetchrow(
            """UPDATE thread_submissions SET state='preparing'
               WHERE id=$1 AND state='held' RETURNING content, version""",
            UUID(original["id"]),
        )
    assert claimed["content"] == "revised"
    with pytest.raises(HTTPException) as picked_up:
        await s.write(
            edit.model_copy(
                update={
                    "request_id": uuid4(),
                    "expected_version": claimed["version"],
                    "content": "too late",
                }
            ),
            original,
        )
    assert picked_up.value.detail["code"] == "submission_changed"
    assert picked_up.value.detail["item"]["content"] == "revised"


@pytest.mark.asyncio
async def test_stop_holds_correction_and_pauses_fifo(db):
    s = await active(db, "stateless")
    await s.write(request("steer", "change", s.activation))
    await s.write(request())
    await s.finish("interrupted")
    await s.reconcile()
    rows = (await s.read())["items"]
    assert [r["state"] for r in rows] == ["review", "paused"]
    await s.write(
        RemoveSubmission(
            request_id=uuid4(),
            expected_version=rows[0]["version"],
            expected_conversation_revision=0,
        ),
        rows[0],
    )
    resume = SubmissionMutation(request_id=uuid4(), expected_conversation_revision=0)
    await s.write(resume)
    await s.write(resume)
    await s.reconcile()
    assert (await s.read())["items"][0]["state"] == "starting"


@pytest.mark.asyncio
async def test_late_promotions_follow_existing_tasks_in_order(db):
    s = await active(db, "stateless")
    for text in ("one", "two"):
        await s.write(request("steer", text, s.activation))
    await s.write(request(text="earlier task"))
    async with db.acquire() as conn:
        thread = dict(await conn.fetchrow("SELECT * FROM threads WHERE id=$1", s.tid))
    with pytest.raises(HTTPException) as exc:
        await admit_stateless_input(thread, "jump", dependencies=s.deps)
    assert exc.value.detail["code"] == "follow_ups_pending"
    await s.finish()
    await s.reconcile()
    assert [r["content"] for r in (await s.read())["items"]] == [
        "earlier task",
        "one",
        "two",
    ]


def test_strict_contract_and_catalog():
    from shared.runtime.core.loader import session_follow_up_for_family
    from shared.runtime.core.model_registry import family_of

    with pytest.raises(ValidationError):
        request(action="steer")
    with pytest.raises(ValidationError):
        request(text="    ")
    for key in ["gpt-6", "gpt-6.1-sol", "gpt-6.2", "gpt-6.3"]:
        assert session_follow_up_for_family(key) == "steer"
    assert session_follow_up_for_family(family_of("openai/gpt-6.2-astra")) == "steer"
    assert session_follow_up_for_family("new-model") == "queue"


@pytest.mark.asyncio
async def test_cannot_target_an_opening_from_an_older_lease(db):
    s = await active(db, "stateless")
    async with db.acquire() as conn:
        await conn.execute(
            """UPDATE run_queue SET lease_token=2, interrupt_admission_lease_token=2
                      WHERE unit_id=$1""",
            s.tid,
        )
    assert not (await s.read())["can_steer"]
    with pytest.raises(HTTPException) as exc:
        await s.write(request("steer", "late", s.activation))
    assert exc.value.detail["code"] == "stale_target"


@pytest.mark.asyncio
async def test_completion_cannot_promote_before_interrupt_window_closes(db):
    s = await active(db, "stateless")
    await s.write(request("steer", "first", s.activation))
    await s.finish()
    async with db.acquire() as conn:
        await conn.execute(
            """UPDATE run_queue SET state='leased',leased_by='worker',leased_until=now()+interval '60 seconds',
                         interrupt_admission_turn_id=1,interrupt_admission_lease_token=lease_token
                         WHERE unit_id=$1""",
            s.tid,
        )
    await s.reconcile()
    assert (await s.read())["items"][0]["state"] == "held"


@pytest.mark.asyncio
async def test_consumed_legacy_head_without_new_opening_pauses_tail(db):
    s = await active(db, "stateless")
    for text in ("one", "two"):
        await s.write(request(text=text))
    await s.finish()
    await s.reconcile()
    await s.reconcile()
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE run_queue SET state='done', consumed_seq=input_seq WHERE unit_id=$1",
            s.tid,
        )
    await s.reconcile()
    await s.reconcile()
    assert [row["state"] for row in (await s.read())["items"]] == ["started", "paused"]
    async with db.acquire() as conn:
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM thread_messages WHERE thread_id=$1 AND role='human'",
                s.tid,
            )
            == 2
        )
