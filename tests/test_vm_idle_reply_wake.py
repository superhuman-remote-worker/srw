"""Pure transaction-boundary checks; real PostgreSQL races have separate coverage."""

from contextlib import asynccontextmanager
from copy import deepcopy
from datetime import datetime, timezone
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from orchestrator.services.job_workspace_wake import (
    QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON,
)
from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore


class WakeRows:
    def __init__(self, *, ready=False):
        self.owner, self.route, self.generation, self.pvc, operation_id = (
            uuid4() for _ in range(5)
        )
        self.operation = {
            "id": operation_id,
            "owner_id": self.owner,
            "release_kind": "stateless",
            "phase": "waking" if ready else "suspended",
            "terminal_source_command_id": None,
            "provision_generation": self.generation,
            "pvc_uid": self.pvc,
            "wake_generation": self.generation if ready else None,
            "wake_requested": ready,
            "wake_execution_requested": ready,
            "post_ready_resume_requested": False,
            "wake_ready_at": datetime.now(timezone.utc) if ready else None,
            "wake_id": uuid4() if ready else None,
            "wake_request_id": uuid4() if ready else None,
            "closed_at": None,
            "access_rebind_proof": None,
        }
        self.job = {
            "status": "waiting_for_reply",
            "execution_lane": "stateless",
            "priority": 0,
            "user_id": None,
            "workspace_idle_episode": None,
            "workspace_idle_revision": 1,
            "context": {
                "vm": {
                    "status": "ready" if ready else "suspended",
                    "provision_generation": str(self.generation),
                    "rootdisk_pvc_uid": str(self.pvc),
                    "vm_uid": str(uuid4()),
                    "idle_wake_operation_id": str(operation_id),
                }
            },
        }
        self.refuse_queue = False

    @asynccontextmanager
    async def acquire(self):
        yield self

    @asynccontextmanager
    async def transaction(self):
        before = deepcopy((self.job, self.operation))
        try:
            yield
        except BaseException:
            self.job, self.operation = before
            raise

    async def fetchrow(self, query, *args):
        if query.startswith("SELECT unit_"):
            return {"unit_kind": "worker_batch", "unit_id": self.owner}
        if query.startswith("SELECT owner_id"):
            return {"owner_id": self.owner}
        if query.startswith(
            "SELECT status,execution_lane,context FROM jobs"
        ) or query.startswith("SELECT * FROM jobs"):
            return deepcopy(self.job)
        if query.startswith("SELECT * FROM vm_idle_operations"):
            return deepcopy(self.operation)
        if "UPDATE vm_idle_operations SET" in query and "wake_requested=true" in query:
            self.operation.update(
                phase="waking",
                wake_requested=True,
                wake_execution_requested=self.operation["wake_execution_requested"]
                or args[1],
                wake_id=self.operation["wake_id"] or args[2],
                wake_generation=self.operation["wake_generation"] or args[3],
                wake_request_id=self.operation["wake_request_id"] or args[4],
            )
            return deepcopy(self.operation)
        if query.startswith(
            "UPDATE vm_idle_operations SET post_ready_resume_requested=true"
        ):
            self.operation["post_ready_resume_requested"] = True
            return deepcopy(self.operation)
        raise AssertionError(query)

    async def fetchval(self, query, *args):
        assert query.startswith("SELECT freeze_data FROM jobs")
        return {"route_id": str(self.route)}

    async def execute(self, query, *args):
        if query.startswith("UPDATE jobs SET context=COALESCE"):
            self.job["context"].update(json.loads(args[1]))
        elif query.startswith("UPDATE vm_idle_operations SET phase='ready'"):
            self.operation.update(phase="ready", closed_at=datetime.now(timezone.utc))
        elif query.startswith("UPDATE vm_idle_access_leases SET"):
            pass
        elif query.startswith(
            "UPDATE jobs SET context=context #- '{vm,idle_wake_operation_id}'"
        ):
            self.job["context"]["vm"].pop("idle_wake_operation_id", None)
        else:
            raise AssertionError(query)
        return "UPDATE 1"

    async def _queue_job_for_resume_on_conn(self, conn, owner, merge, **kwargs):
        # Represents the ordinary queue CAS's open-owner exclusion.
        if self.operation["closed_at"] is None or self.refuse_queue:
            return None
        self.job["context"].update(merge)
        self.job["status"] = "paused"
        return {"id": owner, "operator_pause_held": False}


@pytest.mark.asyncio
async def test_stateless_wake_stores_one_durable_feedback_delivery():
    rows = WakeRows()
    result = await VMIdleLifecycleStore(rows).request_wake(
        str(rows.owner),
        execution_requested=True,
        expected_route_id=str(rows.route),
        context_merge={"queued_feedback": "Use a comma."},
    )
    assert result is not None
    assert rows.job["context"]["queued_feedback"] == "Use a comma."
    assert UUID(rows.job["context"]["queued_feedback_delivery_id"])
    assert rows.job["status"] == "waiting_for_reply"


@pytest.mark.asyncio
@pytest.mark.parametrize("after_rebind", [False, True])
async def test_every_reply_to_a_reserved_route_is_kept(after_rebind):
    rows = WakeRows()
    if after_rebind:
        rows.operation["access_rebind_proof"] = {"version": 1}
    idle = VMIdleLifecycleStore(rows)

    async def reply(text):
        assert await idle.request_wake(
            str(rows.owner),
            execution_requested=True,
            expected_route_id=str(rows.route),
            context_merge={"queued_feedback": text},
        )
        return deepcopy(rows.job["context"])

    first = await reply("First answer.")
    joined = await reply("Second answer.")
    assert joined["queued_feedback"] == "First answer.\n\n---\n\nSecond answer."
    assert joined["queued_feedback_reason"] == QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON
    assert UUID(joined["queued_feedback_delivery_id"])
    assert joined["queued_feedback_delivery_id"] != first["queued_feedback_delivery_id"]
    assert rows.job["status"] == "waiting_for_reply"


@pytest.mark.asyncio
async def test_a_reply_after_a_resume_without_text_is_kept():
    rows = WakeRows()
    idle = VMIdleLifecycleStore(rows)
    assert await idle.request_wake(str(rows.owner), execution_requested=True)
    assert await idle.request_wake(
        str(rows.owner),
        execution_requested=True,
        expected_route_id=str(rows.route),
        context_merge={"queued_feedback": "Use a comma."},
    )
    assert rows.job["context"]["queued_feedback"] == "Use a comma."
    assert UUID(rows.job["context"]["queued_feedback_delivery_id"])


@pytest.mark.asyncio
async def test_the_same_text_sent_twice_is_stored_once():
    rows = WakeRows()
    idle = VMIdleLifecycleStore(rows)

    async def send(text):
        assert await idle.request_wake(
            str(rows.owner),
            execution_requested=True,
            context_merge={"queued_feedback": text, "queued_feedback_reason": "R"},
        )
        return deepcopy(rows.job["context"])

    first = await send("Use a comma.")
    assert await send("Use a comma.") == first
    joined = await send("And no header.")
    assert await send("And no header.") == joined
    assert joined["queued_feedback"] == "Use a comma.\n\n---\n\nAnd no header."
    # Only a whole text is the same one, and only the last one.
    assert (await send("header."))["queued_feedback"].endswith(
        "And no header.\n\n---\n\nheader."
    )
    assert (await send("Use a comma."))["queued_feedback"].endswith(
        "header.\n\n---\n\nUse a comma."
    )


@pytest.mark.asyncio
async def test_a_text_joins_a_stored_text_before_any_execution_request():
    rows = WakeRows()
    rows.job["context"]["queued_feedback"] = "Stored before the sleep."
    assert await VMIdleLifecycleStore(rows).request_wake(
        str(rows.owner),
        execution_requested=True,
        context_merge={"queued_feedback": "Use a comma."},
    )
    assert (
        rows.job["context"]["queued_feedback"]
        == "Stored before the sleep.\n\n---\n\nUse a comma."
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("after_rebind", [False, True])
async def test_resume_text_joins_the_text_the_reserved_wake_holds(after_rebind):
    rows = WakeRows()
    if after_rebind:
        rows.operation["access_rebind_proof"] = {"version": 1}
    idle = VMIdleLifecycleStore(rows)

    async def resume(**merge):
        assert await idle.request_wake(
            str(rows.owner), execution_requested=True, context_merge=merge or None
        )
        return deepcopy(rows.job["context"])

    first = await resume(queued_feedback="Use a comma.", queued_feedback_reason="A")
    assert await resume() == first
    joined = await resume(queued_feedback="And no header.", queued_feedback_reason="B")
    assert joined["queued_feedback"] == "Use a comma.\n\n---\n\nAnd no header."
    assert joined["queued_feedback_reason"] == QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON
    assert UUID(joined["queued_feedback_delivery_id"])
    assert joined["queued_feedback_delivery_id"] != first["queued_feedback_delivery_id"]


@pytest.mark.asyncio
async def test_stale_route_cannot_reserve_wake_or_input():
    rows = WakeRows()
    before = deepcopy((rows.job, rows.operation))
    assert (
        await VMIdleLifecycleStore(rows).request_wake(
            str(rows.owner),
            execution_requested=True,
            expected_route_id=str(uuid4()),
            context_merge={"queued_feedback": "Stale answer."},
        )
        is None
    )
    assert (rows.job, rows.operation) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("refuse_queue", [False, True])
async def test_finish_closes_attested_owner_and_queues_in_one_transaction(
    monkeypatch, refuse_queue
):
    rows = WakeRows(ready=True)
    rows.refuse_queue = refuse_queue
    before = deepcopy((rows.job, rows.operation))
    enqueue = AsyncMock(return_value=SimpleNamespace(state="queued"))
    monkeypatch.setattr("shared.worker_queue.enqueue_worker_batch_wake", enqueue)
    monkeypatch.setattr(
        "shared.worker_queue.reset_worker_batch_attempts", AsyncMock(return_value=0)
    )
    idle = VMIdleLifecycleStore(rows)
    assert await idle.finish_wake(str(rows.operation["id"])) is (not refuse_queue)
    if refuse_queue:
        assert (rows.job, rows.operation) == before
    else:
        assert (
            rows.job["status"] == "paused" and rows.operation["closed_at"] is not None
        )
        resume_id = rows.job["context"]["worker_resume_id"]
        assert await idle.finish_wake(str(rows.operation["id"]))
        assert rows.job["context"]["worker_resume_id"] == resume_id
        assert enqueue.await_count == 1
