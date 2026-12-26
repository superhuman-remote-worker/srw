"""The stateless retirement protocol's second outcome: an idle release.

An idle Session's release reuses End's protocol (the queue fence, the process
stages with their acknowledgements, a capture, a settle) but ends in
``suspended``: the Session stays resumable, its queue stays fenced while the
release is pending, and a message, a cancel or a real End or Delete decides
what happens next. Only the database side runs here; the SSH-bearing stages
are patched exactly as End's own tests patch them, and nothing calls a quiesce.
"""

import asyncio
import json
import time
from dataclasses import replace
from datetime import datetime, timezone
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import account_retirement
from orchestrator.services import connector_credential_leases as leases
from orchestrator.services import stateless_session_retirement as protocol
from orchestrator.services.cloud_mount_status import record_files_put_aside
from orchestrator.services.stale_agent_detector import retry_stateless_end_settlement
from orchestrator.services.thread_mount_rows import slugify_mount_name
from orchestrator.services.thread_retirement import (
    ThreadRetirementOperations,
    end_thread_flow,
)
from orchestrator.services.workspace_access_leases import (
    acquire_access_lease,
    close_access_lease,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from shared.run_queue.queries import record_input_seq
from shared.runtime.services.cloud_mount import mount_state_name
from shared.session_retirement import stateless_retirement_release_authorized
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_workspace_continuation_real_postgres as continuation

actor = continuation.actor
database = continuation.database
postgres_url = continuation.postgres_url
metadata = continuation.metadata

IDLE_KEYS = ("idle_release", "last_idle_release")
PENDING_KEYS = (
    "_stateless_workspace_retirement_pending",
    "_stateless_claim_retirement",
    "_stateless_resident_retirement_ack",
    "_stateless_shell_retirement_ack",
)


async def wait_for_person(database, case):
    """The Session's last turn ended an hour ago; it waits for its owner."""
    await database.execute(
        "UPDATE threads SET status='awaiting_user', "
        "awaiting_user_since=now() - interval '1 hour' WHERE id=$1::uuid",
        case.thread_id,
    )
    case.awaiting_user_since = await database.fetchval(
        "SELECT awaiting_user_since FROM threads WHERE id=$1::uuid", case.thread_id
    )
    return case


async def idle_session(database, actor, monkeypatch, *, pvc_enabled: bool = False):
    """A ready Session that has waited an hour, its home on a volume claim
    (``pvc_enabled``) or in an emptyDir."""
    case = await end_resume.ready_session(
        database, actor, monkeypatch, pvc_enabled=pvc_enabled
    )
    return await wait_for_person(database, case)


async def begin_idle(database, case, *, wait=60):
    return await database.begin_stateless_thread_workspace_retirement(
        case.thread_id, disposition="suspended", idle_wait_seconds=wait
    )


async def rows(database, case):
    thread = dict(
        await database.fetchrow(
            "SELECT * FROM threads WHERE id=$1::uuid", case.thread_id
        )
    )
    queue = await database.fetchrow(
        "SELECT * FROM run_queue WHERE unit_id=$1::uuid", case.thread_id
    )
    return thread, None if queue is None else dict(queue)


async def current(database, case):
    return metadata(await database.get_thread(case.thread_id))


async def marker(database, case):
    return (await current(database, case))["_stateless_claim_retirement"]


async def stop_processes(database, case, token):
    """The release's process stage: mark it, record process zero, then ack.

    The same order as the protocol's resident stage; the SSH proofs are what
    the patched stages would return.
    """
    assert await database.mark_stateless_thread_idle_release_process_stage(
        case.thread_id, terminal_token=token
    )
    assert await database.record_managed_repository_workspace_process_zero(
        case.thread_id,
        owner_kind="thread",
        scope="workspace_container",
        provisioner="k8s",
        runtime_incarnation=case.pod_uid,
    )
    authority = await marker(database, case)
    fields = dict(
        terminal_token=token,
        workspace_generation=authority["workspace_generation"],
        endpoint_generation=authority["endpoint_generation"],
        runtime_incarnation=authority["runtime_incarnation"],
        host_key_fingerprint=authority["host_key_fingerprint"],
    )
    assert await database.acknowledge_stateless_thread_resident_retirement(
        case.thread_id, proof={"residents": 0}, **fields
    )
    assert await database.acknowledge_stateless_thread_shell_retirement(
        case.thread_id, **fields
    )


async def settle_asleep(case, *, snapshot_restore_required=True):
    """The release's settle: the production suspension writer deletes the Pod."""
    return await case.suspension.settle_container_suspension(
        case.owner,
        runtime_incarnation=case.pod_uid,
        suspended_at=datetime.now(timezone.utc).isoformat(),
        snapshot_restore_required=snapshot_restore_required,
    )


async def queue_input_behind_the_release(database, case):
    """A message kept behind a release advances only the input counter."""
    await database.execute(
        "UPDATE run_queue SET input_seq = COALESCE(input_seq, 0) + 1 "
        "WHERE unit_id=$1::uuid",
        case.thread_id,
    )


def with_deletable_snapshots(case):
    case.dependencies = replace(
        case.dependencies,
        snapshot_service=SimpleNamespace(
            is_available=True, delete_snapshot=AsyncMock(return_value=True)
        ),
    )


def watch_begin(database, monkeypatch):
    """Record the pending marker each Begin leaves behind."""
    begin = type(database).begin_stateless_thread_workspace_retirement
    seen = []

    async def recording(store, thread_id, **kwargs):
        result = await begin(store, thread_id, **kwargs)
        row = await store.get_thread(thread_id)
        seen.append(
            (
                kwargs,
                result,
                row["status"],
                metadata(row).get("_stateless_claim_retirement"),
                {key: metadata(row).get(key) for key in IDLE_KEYS},
            )
        )
        return result

    monkeypatch.setattr(
        type(database), "begin_stateless_thread_workspace_retirement", recording
    )
    return seen


@pytest.mark.asyncio
async def test_begin_suspended_fences_the_queue_and_keeps_the_session_resumable(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    for wrong in (
        dict(force=True),
        dict(permanent=True),
        dict(idle_wait_seconds=None),
        dict(idle_wait_seconds=True),
    ):
        arguments = dict(disposition="suspended", idle_wait_seconds=60)
        arguments.update(wrong)
        with pytest.raises(ValueError):
            await database.begin_stateless_thread_workspace_retirement(
                case.thread_id, **arguments
            )

    result = await begin_idle(database, case)

    assert result["state"] == "closed"
    assert result["terminal_token"] == 3
    assert result["permanent"] is False
    assert result["retry"] is False
    thread, queue = await rows(database, case)
    assert thread["status"] == "suspended"
    assert thread["ended_at"] is None
    assert thread["awaiting_user_since"] == case.awaiting_user_since
    assert queue["state"] == "done"
    assert queue["lease_token"] == 3
    state = await current(database, case)
    assert state["_stateless_workspace_retirement_pending"] is True
    authority = state["_stateless_claim_retirement"]
    assert authority["disposition"] == "suspended"
    assert authority["process_stage_started"] is False
    assert authority["permanent"] is False
    assert authority["runtime_incarnation"] == case.pod_uid
    record = state["idle_release"]
    assert record["phase"] == "recorded"
    assert record["terminal_token"] == 3
    assert record["runtime_incarnation"] == case.pod_uid
    assert record["ssh_host_key_fingerprint"] == continuation.FINGERPRINT
    UUID(record["release_id"])
    datetime.fromisoformat(record["recorded_at"])
    # The workspace is untouched: the Pod still serves until the process stage.
    assert state["workspace_container"]["status"] == "ready"

    # A retry of the same release reuses its token and changes nothing.
    before = await rows(database, case)
    again = await begin_idle(database, case)
    assert again["state"] == "closed"
    assert again["terminal_token"] == 3
    assert again["retry"] is True
    assert await rows(database, case) == before


@pytest.mark.asyncio
async def test_begin_suspended_refuses_a_session_that_has_not_waited_long_enough(
    database, actor, monkeypatch
):
    """The wait is checked when the release decides, under the row lock and
    by the database's clock, not only when the due list selected it: a turn
    that finished in between restarts the wait."""
    case = await idle_session(database, actor, monkeypatch)
    before = await rows(database, case)

    # Waited an hour; the wait is two hours.
    assert await begin_idle(database, case, wait=7200) == {
        "state": "busy",
        "reason": "warm",
    }
    assert await rows(database, case) == before

    # A turn just finished: the wait starts again.
    await database.execute(
        "UPDATE threads SET awaiting_user_since = clock_timestamp() WHERE id=$1::uuid",
        case.thread_id,
    )
    before = await rows(database, case)
    assert await begin_idle(database, case, wait=60) == {
        "state": "busy",
        "reason": "warm",
    }
    assert await rows(database, case) == before

    # No recorded start of the wait: nothing proves the Session waited.
    await database.execute(
        "UPDATE threads SET awaiting_user_since = NULL WHERE id=$1::uuid",
        case.thread_id,
    )
    before = await rows(database, case)
    assert await begin_idle(database, case, wait=60) == {
        "state": "busy",
        "reason": "warm",
    }
    assert await rows(database, case) == before
    thread, queue = before
    assert thread["status"] == "awaiting_user"
    assert queue["state"] == "done"
    assert (await current(database, case))["workspace_container"]["status"] == "ready"


@pytest.mark.asyncio
async def test_a_retry_of_a_pending_release_is_not_refused_as_warm(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    first = await begin_idle(database, case, wait=60)
    assert first["state"] == "closed" and first["retry"] is False

    # The retry pass runs with a longer wait than the Session has waited: the
    # release it re-enters already decided.
    before = await rows(database, case)
    again = await begin_idle(database, case, wait=7200)

    assert again["state"] == "closed"
    assert again["retry"] is True
    assert again["terminal_token"] == first["terminal_token"]
    assert await rows(database, case) == before


@pytest.mark.asyncio
async def test_begin_refuses_with_live_subagents(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    child = uuid4()
    await database.execute(
        "INSERT INTO threads (id, user_id, title, status, kind, parent_thread_id) "
        "VALUES ($1, $2, 'child', 'active', 'subagent', $3::uuid)",
        child,
        actor["id"],
        case.thread_id,
    )
    child_before = dict(
        await database.fetchrow("SELECT * FROM threads WHERE id=$1", child)
    )
    before = await rows(database, case)

    assert await begin_idle(database, case) == {"state": "busy", "reason": "subagents"}

    assert await rows(database, case) == before
    assert (
        dict(await database.fetchrow("SELECT * FROM threads WHERE id=$1", child))
        == child_before
    )


@pytest.mark.asyncio
async def test_begin_suspended_is_busy_with_pending_input(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    await database.execute(
        "UPDATE run_queue SET state='leased', leased_by='executor-a', "
        "leased_until=now() + interval '1 minute' WHERE unit_id=$1::uuid",
        case.thread_id,
    )
    before = await rows(database, case)
    assert await begin_idle(database, case) == {
        "state": "busy",
        "reason": "pending_work",
    }
    assert await rows(database, case) == before

    await database.execute(
        "UPDATE run_queue SET state='done', leased_by=NULL, leased_until=NULL "
        "WHERE unit_id=$1::uuid",
        case.thread_id,
    )
    async with database.acquire() as conn:
        assert (
            await record_input_seq(
                conn, unit_id=case.thread_id, unit_kind="session_turn", input_seq=1
            )
            == "queued"
        )
    before = await rows(database, case)
    assert await begin_idle(database, case) == {
        "state": "busy",
        "reason": "pending_work",
    }
    assert await rows(database, case) == before


@pytest.mark.asyncio
async def test_begin_suspended_refuses_a_live_or_recent_access(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    lease = await acquire_access_lease(
        database,
        owner_kind="thread",
        owner_id=case.thread_id,
        access_kind="ssh",
        holder="h",
        runtime_incarnation=None,
    )
    before = await rows(database, case)
    assert await begin_idle(database, case) == {
        "state": "busy",
        "reason": "access_lease",
    }
    await close_access_lease(database, lease)
    assert await begin_idle(database, case, wait=60) == {
        "state": "busy",
        "reason": "warm",
    }
    assert await rows(database, case) == before

    await database.execute(
        "UPDATE workspace_access_leases "
        "SET closed_at = clock_timestamp() - interval '2 minutes' WHERE id=$1::uuid",
        lease,
    )
    assert (await begin_idle(database, case, wait=60))["state"] == "closed"


@pytest.mark.asyncio
async def test_begin_suspended_refuses_a_workspace_that_is_not_ready(
    database, actor, monkeypatch
):
    # The schema refuses a raw write of the workspace's status or restore
    # marker (managed_repository_workspace_authority_envelope_immutable), so
    # the shape is built by the production writers that leave it: End, Resume,
    # and a restore whose extraction keeps failing. The new Pod stays
    # `restoring` with the restore marker.
    case = await end_resume.ready_session_without_volume(database, actor, monkeypatch)
    assert await end_resume.end(case, database) == {"status": "ended"}
    assert await initial.resume_case(database, case, actor)
    case.suspension._extract_snapshot = AsyncMock(return_value=False)
    await end_resume.ensure_passes(case, database, limit=2)
    workspace = (await current(database, case))["workspace_container"]
    assert workspace["status"] == "restoring"
    assert workspace["_snapshot_restore_required"] is True
    assert workspace["_runtime_incarnation"]
    case = await wait_for_person(database, case)
    before = await rows(database, case)

    assert await begin_idle(database, case) == {
        "state": "busy",
        "reason": "not_releasable",
    }
    assert await rows(database, case) == before


async def refusal_for(database, case, state, *, claim_debt=False):
    """Begin's own decision about the real row, with ``state`` as its metadata:
    for shapes no production writer a test can drive leaves, and whose raw
    write the schema refuses."""
    async with database.acquire() as conn:
        return await database._stateless_idle_release_refusal_on_conn(
            conn,
            case.thread_id,
            status="awaiting_user",
            metadata=state,
            work={
                "queue_state": "done",
                "pending_input": False,
                "pending_control": False,
                "pending_interrupt": False,
                "pending_permission": False,
                "held_tool_input": False,
            },
            claim_debt=claim_debt,
            idle_wait_seconds=60,
            queue_lease_token=(await rows(database, case))[1]["lease_token"],
        )


@pytest.mark.asyncio
async def test_begin_suspended_refuses_a_ready_workspace_with_the_restore_marker(
    database, actor, monkeypatch
):
    # A `ready` Pod whose files were not yet extracted.
    case = await idle_session(database, actor, monkeypatch)
    state = await current(database, case)
    assert state["workspace_container"]["status"] == "ready"

    assert await refusal_for(database, case, state) is None
    marked = {
        **state,
        "workspace_container": {
            **state["workspace_container"],
            "_snapshot_restore_required": True,
        },
    }
    assert await refusal_for(database, case, marked) == "not_releasable"
    # An old executor's unresolved claim keeps the release away too.
    assert await refusal_for(database, case, state, claim_debt=True) == "pending_work"


@pytest.mark.asyncio
async def test_begin_suspended_takes_a_pod_with_or_without_a_volume_and_nothing_else(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    state = await current(database, case)

    for backing_id, refusal in (
        (f"k8s-pod:agent-workspaces:{case.pod_uid}", None),
        (f"k8s-pvc:agent-workspaces:{uuid4()}", None),
        (f"k8s-vm:agent-workspaces:{uuid4()}", "not_releasable"),
        (f"docker:{uuid4()}", "not_releasable"),
        ("", "not_releasable"),
        (None, "not_releasable"),
    ):
        bound = {**state, "_workspace_binding": {"backing_id": backing_id}}
        assert await refusal_for(database, case, bound) == refusal, backing_id
    # Not bound to anything yet.
    for binding in ({}, None):
        unbound = {**state, "_workspace_binding": binding}
        assert await refusal_for(database, case, unbound) == "not_releasable"


@pytest.mark.asyncio
async def test_begin_suspended_refuses_a_session_that_is_not_waiting(
    database, actor, monkeypatch
):
    case = await end_resume.ready_session_without_volume(database, actor, monkeypatch)
    assert (await database.get_thread(case.thread_id))["status"] != "awaiting_user"
    before = await rows(database, case)

    assert await begin_idle(database, case) == {
        "state": "busy",
        "reason": "not_waiting",
    }
    assert await rows(database, case) == before


@pytest.mark.asyncio
async def test_begin_suspended_refuses_a_session_without_a_queue_row(
    database, actor, monkeypatch
):
    # A release needs a queue token above zero: without one it could never be
    # cancelled, marked or finished.
    case = await idle_session(database, actor, monkeypatch)
    await database.execute(
        "DELETE FROM run_queue WHERE unit_id=$1::uuid", case.thread_id
    )
    before = await rows(database, case)
    assert before[1] is None

    assert await begin_idle(database, case) == {
        "state": "busy",
        "reason": "not_releasable",
    }

    assert await rows(database, case) == before
    state = await current(database, case)
    assert state["workspace_container"]["status"] == "ready"
    for key in PENDING_KEYS + IDLE_KEYS:
        assert key not in state


@pytest.mark.asyncio
@pytest.mark.parametrize("ack", ["protocol", "shell_absent", "process_zero", "claim"])
async def test_acks_accept_the_suspended_disposition(database, actor, monkeypatch, ack):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]

    if ack == "protocol":
        await stop_processes(database, case, token)
        thread = await database.get_thread(case.thread_id)
        assert metadata(thread)["workspace_container"]["status"] == (
            "retiring_process_zero"
        )
        authority = protocol.resolve_shell_retirement_authority(
            thread, terminal_token=token
        )
        assert authority.runtime_incarnation == case.pod_uid
        assert protocol.shell_retirement_ack_matches(thread, terminal_token=token)
    elif ack == "shell_absent":
        assert await database.mark_stateless_thread_idle_release_process_stage(
            case.thread_id, terminal_token=token
        )
        assert await database.acknowledge_stateless_thread_shell_absent(
            case.thread_id, terminal_token=token, runtime_incarnation=case.pod_uid
        )
    elif ack == "process_zero":
        assert await database.mark_stateless_thread_idle_release_process_stage(
            case.thread_id, terminal_token=token
        )
        assert await database.record_stateless_thread_workspace_process_zero(
            case.thread_id, runtime_incarnation=case.pod_uid
        )
        assert await database.acknowledge_stateless_thread_runtime_process_zero(
            case.thread_id, terminal_token=token, runtime_incarnation=case.pod_uid
        )
    else:
        # An old executor's claim the release found unresolved: the claimant
        # stage acknowledges it once Kubernetes shows its Pod gone.
        await database.execute(
            "UPDATE threads SET metadata = jsonb_set(jsonb_set(metadata, "
            "'{_stateless_claim_losses}', $2::jsonb), "
            "'{_stateless_claim_retirement,claimant_quiesced}', 'false') "
            "WHERE id=$1::uuid",
            case.thread_id,
            '{"2": {"pod": "executor-a", "pod_uid": "executor-a-uid", '
            '"quiesced": false}}',
        )
        assert await database.acknowledge_stateless_thread_claimant_absent(
            case.thread_id,
            terminal_token=token,
            previous_lease_token=2,
            previous_leased_by="executor-a",
            previous_pod_uid="executor-a-uid",
        )
        assert "_stateless_claim_losses" not in await current(database, case)
        assert (await marker(database, case))["claimant_quiesced"] is True
        return
    authority = await marker(database, case)
    assert authority["residents_retired"] is True
    assert authority["remote_retired"] is True
    assert (await database.get_thread(case.thread_id))["status"] == "suspended"


@pytest.mark.asyncio
async def test_acks_still_refuse_a_mismatch(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    authority = await marker(database, case)
    assert await database.record_stateless_thread_workspace_process_zero(
        case.thread_id, runtime_incarnation=case.pod_uid
    )
    # An End's marker on a Session that is not ended.
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(metadata, "
        "'{_stateless_claim_retirement,disposition}', '\"ended\"') "
        "WHERE id=$1::uuid",
        case.thread_id,
    )
    assert (await database.get_thread(case.thread_id))["status"] == "suspended"
    before = await rows(database, case)
    fields = dict(
        terminal_token=token,
        workspace_generation=authority["workspace_generation"],
        endpoint_generation=authority["endpoint_generation"],
        runtime_incarnation=authority["runtime_incarnation"],
        host_key_fingerprint=authority["host_key_fingerprint"],
    )

    assert not await database.acknowledge_stateless_thread_resident_retirement(
        case.thread_id, proof={"residents": 0}, **fields
    )
    assert not await database.acknowledge_stateless_thread_shell_retirement(
        case.thread_id, **fields
    )
    assert not await database.acknowledge_stateless_thread_shell_absent(
        case.thread_id, terminal_token=token, runtime_incarnation=case.pod_uid
    )
    assert not await database.acknowledge_stateless_thread_runtime_process_zero(
        case.thread_id, terminal_token=token, runtime_incarnation=case.pod_uid
    )
    assert await rows(database, case) == before
    thread = await database.get_thread(case.thread_id)
    with pytest.raises(protocol.ShellRetirementUnavailable):
        protocol.resolve_shell_retirement_authority(thread, terminal_token=token)
    assert not protocol.shell_retirement_ack_matches(thread, terminal_token=token)


@pytest.mark.asyncio
async def test_acks_before_the_mark_are_refused_for_an_idle_release(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    authority = await marker(database, case)
    # Every other condition of the four holds: the Pod's process-zero receipt
    # exists (the finalizer path writes it without looking at the release).
    assert await database.record_stateless_thread_workspace_process_zero(
        case.thread_id, runtime_incarnation=case.pod_uid
    )
    # The claimant stage runs before the mark and is acknowledged as before.
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(jsonb_set(metadata, "
        "'{_stateless_claim_losses}', $2::jsonb), "
        "'{_stateless_claim_retirement,claimant_quiesced}', 'false') "
        "WHERE id=$1::uuid",
        case.thread_id,
        '{"2": {"pod": "executor-a", "pod_uid": "executor-a-uid", "quiesced": false}}',
    )
    assert await database.acknowledge_stateless_thread_claimant_absent(
        case.thread_id,
        terminal_token=token,
        previous_lease_token=2,
        previous_leased_by="executor-a",
        previous_pod_uid="executor-a-uid",
    )
    assert (await marker(database, case))["process_stage_started"] is False
    fields = dict(
        terminal_token=token,
        workspace_generation=authority["workspace_generation"],
        endpoint_generation=authority["endpoint_generation"],
        runtime_incarnation=authority["runtime_incarnation"],
        host_key_fingerprint=authority["host_key_fingerprint"],
    )
    before = await rows(database, case)

    assert not await database.acknowledge_stateless_thread_resident_retirement(
        case.thread_id, proof={"residents": 0}, **fields
    )
    assert not await database.acknowledge_stateless_thread_shell_absent(
        case.thread_id, terminal_token=token, runtime_incarnation=case.pod_uid
    )
    assert not await database.acknowledge_stateless_thread_runtime_process_zero(
        case.thread_id, terminal_token=token, runtime_incarnation=case.pod_uid
    )
    assert await rows(database, case) == before

    # The shell stage's own precondition, residents retired by the protocol,
    # built as a fixture: the resident acknowledgement is refused above.
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(jsonb_set(metadata, "
        "'{_stateless_resident_retirement_ack}', $2::jsonb), "
        "'{_stateless_claim_retirement,residents_retired}', 'true') "
        "WHERE id=$1::uuid",
        case.thread_id,
        json.dumps({"kind": "protocol", "proof": {"residents": 0}, **fields}),
    )
    before = await rows(database, case)
    assert not await database.acknowledge_stateless_thread_shell_retirement(
        case.thread_id, **fields
    )
    assert await rows(database, case) == before
    assert not protocol.shell_retirement_ack_matches(
        await database.get_thread(case.thread_id), terminal_token=token
    )

    # With the mark, the same acknowledgement is accepted.
    assert await database.mark_stateless_thread_idle_release_process_stage(
        case.thread_id, terminal_token=token
    )
    assert await database.acknowledge_stateless_thread_shell_retirement(
        case.thread_id, **fields
    )


@pytest.mark.asyncio
async def test_finish_idle_release_leaves_no_tombstone(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    release_id = (await current(database, case))["idle_release"]["release_id"]
    await stop_processes(database, case, token)
    assert await settle_asleep(case)
    asleep = (await current(database, case))["workspace_container"]
    assert asleep["status"] == "suspended"
    assert asleep["_snapshot_restore_required"] is True
    assert asleep["_runtime_incarnation"] == case.pod_uid
    assert "pod" not in case.cluster.objects

    assert await database.finish_stateless_thread_idle_release(
        case.thread_id,
        terminal_token=token,
        durations_ms={"capture": 1200, "settle": 300},
    )

    thread, queue = await rows(database, case)
    assert thread["status"] == "suspended"
    assert thread["ended_at"] is None
    assert thread["awaiting_user_since"] == case.awaiting_user_since
    assert queue["state"] == "done" and queue["lease_token"] == token
    state = await current(database, case)
    for key in PENDING_KEYS + (
        "idle_release",
        "_stateless_workspace_retirement_settled",
    ):
        assert key not in state
    record = state["last_idle_release"]
    assert record["release_id"] == release_id
    assert record["outcome"] == "released"
    assert record["reason"] == "ok"
    assert record["durations_ms"] == {"capture": 1200, "settle": 300}
    datetime.fromisoformat(record["finished_at"])
    assert state["workspace_container"] == asleep
    # Settled once; a second finish has no pending release to finish.
    assert not await database.finish_stateless_thread_idle_release(
        case.thread_id, terminal_token=token, durations_ms={}
    )


@pytest.mark.asyncio
async def test_finish_refuses_without_the_restore_marker(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    await stop_processes(database, case, token)
    assert await settle_asleep(case, snapshot_restore_required=False)
    assert (await current(database, case))["workspace_container"].get(
        "_snapshot_restore_required"
    ) is not True
    before = await rows(database, case)

    assert not await database.finish_stateless_thread_idle_release(
        case.thread_id, terminal_token=token, durations_ms={}
    )
    assert await rows(database, case) == before


@pytest.mark.asyncio
async def test_finish_refuses_another_runtime(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    await stop_processes(database, case, token)
    assert await settle_asleep(case)
    # The pending release names a Pod other than the one that was settled.
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(metadata, "
        "'{_stateless_claim_retirement,runtime_incarnation}', to_jsonb($2::text)) "
        "WHERE id=$1::uuid",
        case.thread_id,
        str(uuid4()),
    )
    before = await rows(database, case)

    assert not await database.finish_stateless_thread_idle_release(
        case.thread_id, terminal_token=token, durations_ms={}
    )
    assert await rows(database, case) == before


@pytest.mark.asyncio
async def test_finish_with_a_wake_reopens_the_queue(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    async with database.acquire() as conn, conn.transaction():
        await conn.execute(
            "SELECT id FROM threads WHERE id=$1::uuid FOR UPDATE", case.thread_id
        )
        # No wake before the process stage: a message then cancels instead.
        assert not await database.set_stateless_thread_idle_release_wake(
            conn, case.thread_id, terminal_token=token
        )
    await stop_processes(database, case, token)
    async with database.acquire() as conn, conn.transaction():
        await conn.execute(
            "SELECT id FROM threads WHERE id=$1::uuid FOR UPDATE", case.thread_id
        )
        assert not await database.set_stateless_thread_idle_release_wake(
            conn, case.thread_id, terminal_token=token + 1
        )
        assert await database.set_stateless_thread_idle_release_wake(
            conn, case.thread_id, terminal_token=token
        )
    assert (await marker(database, case))["wake_after_release"] is True
    await queue_input_behind_the_release(database, case)
    assert (await rows(database, case))[1]["state"] == "done"
    assert await settle_asleep(case)

    assert await database.finish_stateless_thread_idle_release(
        case.thread_id, terminal_token=token, durations_ms={"capture": 1}
    )

    thread, queue = await rows(database, case)
    assert thread["status"] == "created"
    assert thread["awaiting_user_since"] is None
    assert thread["agent_id"] is None
    assert thread["control_admission_agent_id"] is None
    assert thread["ended_at"] is None
    assert queue["state"] == "queued"
    state = await current(database, case)
    assert state["last_idle_release"]["outcome"] == "released"
    for key in PENDING_KEYS + (
        "idle_release",
        "_stateless_workspace_retirement_settled",
    ):
        assert key not in state
    # The wake leaves the asleep workspace for the ensure to restore.
    assert state["workspace_container"]["status"] == "suspended"
    assert state["workspace_container"]["_snapshot_restore_required"] is True


@pytest.mark.asyncio
async def test_cancel_before_the_process_stage_reopens_the_session(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    release_id = (await current(database, case))["idle_release"]["release_id"]
    assert not await database.cancel_stateless_thread_idle_release(
        case.thread_id, terminal_token=token + 1, reason="person_message"
    )

    assert await database.cancel_stateless_thread_idle_release(
        case.thread_id, terminal_token=token, reason="person_message"
    )

    thread, queue = await rows(database, case)
    assert thread["status"] == "awaiting_user"
    assert thread["awaiting_user_since"] == case.awaiting_user_since
    assert thread["ended_at"] is None
    assert queue["state"] == "done" and queue["lease_token"] == token
    state = await current(database, case)
    for key in PENDING_KEYS + ("idle_release",):
        assert key not in state
    assert state["last_idle_release"] == {
        "release_id": release_id,
        "outcome": "cancelled",
        "reason": "person_message",
        "finished_at": state["last_idle_release"]["finished_at"],
        "durations_ms": {},
    }
    assert state["workspace_container"]["status"] == "ready"
    # A message admitted next revives the queue as for any idle Session.
    async with database.acquire() as conn:
        assert (
            await record_input_seq(
                conn, unit_id=case.thread_id, unit_kind="session_turn", input_seq=1
            )
            == "queued"
        )
    # Nothing is pending any more: a second cancel finds no release.
    assert not await database.cancel_stateless_thread_idle_release(
        case.thread_id, terminal_token=token, reason="person_message"
    )


@pytest.mark.asyncio
async def test_cancel_after_the_process_stage_is_refused(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    assert await database.mark_stateless_thread_idle_release_process_stage(
        case.thread_id, terminal_token=token
    )
    # The mark is idempotent for its own token and refuses another one.
    assert await database.mark_stateless_thread_idle_release_process_stage(
        case.thread_id, terminal_token=token
    )
    assert not await database.mark_stateless_thread_idle_release_process_stage(
        case.thread_id, terminal_token=token + 1
    )
    before = await rows(database, case)

    assert not await database.cancel_stateless_thread_idle_release(
        case.thread_id, terminal_token=token, reason="person_message"
    )
    async with database.acquire() as conn, conn.transaction():
        await conn.execute(
            "SELECT id FROM threads WHERE id=$1::uuid FOR UPDATE", case.thread_id
        )
        assert not await database.cancel_stateless_thread_idle_release(
            case.thread_id, terminal_token=token, reason="person_message", conn=conn
        )
    assert await rows(database, case) == before
    assert (await marker(database, case))["process_stage_started"] is True


@pytest.mark.asyncio
async def test_record_outcome_changes_only_the_record(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    release_id = (await current(database, case))["idle_release"]["release_id"]
    thread_before, queue_before = await rows(database, case)
    state_before = await current(database, case)

    assert await database.record_stateless_thread_idle_release_outcome(
        case.thread_id,
        terminal_token=token,
        outcome="abandoned",
        reason="capture_failed",
        durations_ms={"capture": 40},
    )
    assert not await database.record_stateless_thread_idle_release_outcome(
        case.thread_id,
        terminal_token=token + 1,
        outcome="abandoned",
        reason="capture_failed",
        durations_ms={},
    )

    thread, queue = await rows(database, case)
    assert queue == queue_before
    assert thread["status"] == thread_before["status"]
    state = await current(database, case)
    record = state.pop("last_idle_release")
    assert record["release_id"] == release_id
    assert record["outcome"] == "abandoned"
    assert record["reason"] == "capture_failed"
    assert record["durations_ms"] == {"capture": 40}
    assert state == state_before


@pytest.mark.asyncio
async def test_end_takes_over_a_pending_idle_release(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    seen = watch_begin(database, monkeypatch)

    assert await end_resume.end(case, database) == {"status": "ended"}

    kwargs, closure, status, authority, records = seen[0]
    assert closure["state"] == "closed" and closure["terminal_token"] == token
    assert status == "ended"
    assert authority["disposition"] == "ended"
    assert authority["permanent"] is False
    assert "process_stage_started" not in authority
    assert records["idle_release"] is None
    assert records["last_idle_release"]["outcome"] == "ended"
    ended = await database.get_thread(case.thread_id)
    assert ended["status"] == "ended"
    assert ended["ended_at"] is not None
    state = metadata(ended)
    tombstone = state["_stateless_workspace_retirement_settled"]
    assert tombstone["terminal_token"] == token
    assert tombstone["runtime_incarnation"] == case.pod_uid
    assert tombstone["snapshot_restore_required"] is True
    assert "idle_release" not in state
    assert state["last_idle_release"]["outcome"] == "ended"
    case.snapshots.capture_vm_snapshot.assert_awaited_once()
    assert "pod" not in case.cluster.objects


@pytest.mark.asyncio
async def test_delete_takes_over_a_pending_idle_release(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    with_deletable_snapshots(case)
    seen = watch_begin(database, monkeypatch)

    result = await end_thread_flow(
        case.thread_id,
        await database.get_thread(case.thread_id),
        permanent=True,
        force=False,
        dependencies=case.dependencies,
    )

    assert result == {"status": "deleted"}
    kwargs, closure, status, authority, records = seen[0]
    assert kwargs["permanent"] is True
    # Files that are not uploaded can still refuse it: it is an End until the
    # clients of its cloud folders are gone.
    assert closure["terminal_token"] == token and closure["permanent"] is False
    assert status == "ended"
    assert authority["permanent"] is False and authority["disposition"] == "ended"
    _, closure, _, authority, _ = seen[1]
    assert closure["terminal_token"] == token and closure["permanent"] is True
    assert authority["permanent"] is True and authority["residents_retired"] is True
    assert records["idle_release"] is None
    assert records["last_idle_release"]["outcome"] == "ended"
    assert await database.get_thread(case.thread_id) is None
    assert "pod" not in case.cluster.objects
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()


def with_an_upload_that_never_finishes(monkeypatch, *, uploaded=(), aside=()):
    """The residents stage of a Session whose detached cloud folder never
    uploads its files (or does, once ``uploaded`` has something in it):
    refused until they are given up. The first try puts ``aside`` what a
    folder with a dead client had left."""
    residents = protocol.retire_stateless_workspace_residents
    given_up = []

    async def stage(thread, *, terminal_token, abandon_uploads=False, **_):
        given_up.append(abandon_uploads)
        if not abandon_uploads and not uploaded:
            refusal = protocol.CloudUploadsUnfinished(
                [{"folder": "docs", "count": 1, "files": ["a.txt"]}]
            )
            refusal.lost_uploads = tuple(aside) if len(given_up) == 1 else ()
            raise refusal
        return await residents(thread, terminal_token=terminal_token)

    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", stage)
    return given_up


async def end_refused(database, case, *, permanent=False, status=503):
    with pytest.raises(HTTPException) as refused:
        await end_thread_flow(
            case.thread_id,
            await database.get_thread(case.thread_id),
            permanent=permanent,
            force=False,
            dependencies=case.dependencies,
        )
    assert refused.value.status_code == status
    return refused.value.detail


async def delete(database, case):
    """A Delete whose person gave up what is not uploaded."""
    return await end_thread_flow(
        case.thread_id,
        await database.get_thread(case.thread_id),
        permanent=True,
        force=False,
        abandon_uploads=True,
        dependencies=case.dependencies,
    )


def made_permanent(before):
    """The rows ``before``, with the pending End's marker a Delete's."""
    thread, queue = before
    state = metadata(thread)
    state["_stateless_claim_retirement"]["permanent"] = True
    return {**thread, "metadata": state}, queue


async def open_cleanup(database, case):
    return tuple(
        await database.fetchrow(
            "SELECT resource_policy, reclaim_shared_resources, terminal_queue_token "
            "FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='thread' AND owner_id=$1::uuid AND settled_at IS NULL",
            case.thread_id,
        )
    )


async def parsed_rows(database, case):
    thread, queue = await rows(database, case)
    return {**thread, "metadata": metadata(thread)}, queue


@pytest.mark.asyncio
@pytest.mark.parametrize("volume", (False, True))
async def test_delete_takes_over_a_soft_end_that_waits_for_an_upload(
    database, actor, monkeypatch, volume
):
    case = await wait_for_person(
        database,
        await end_resume.ready_session(
            database, actor, monkeypatch, pvc_enabled=volume
        ),
    )
    assert ("pvc" in case.cluster.objects) is volume
    given_up = with_an_upload_that_never_finishes(monkeypatch)
    refusal = await end_refused(database, case, status=409)
    assert refusal["code"] == "cloud_uploads_pending"
    pending = await marker(database, case)
    assert (await database.get_thread(case.thread_id))["status"] == "ended"
    assert "disposition" not in pending
    assert pending["permanent"] is False and pending["residents_retired"] is False
    # An idle release does not start beside a pending End.
    assert await begin_idle(database, case) == {"state": "busy", "reason": "ending"}
    with_deletable_snapshots(case)
    seen = watch_begin(database, monkeypatch)

    # The Delete waits for the files like the End, and leaves it an End.
    assert await end_refused(database, case, permanent=True, status=409) == refusal
    assert await marker(database, case) == pending
    assert "pod" in case.cluster.objects
    seen.clear()
    assert await delete(database, case) == {"status": "deleted"}

    _, closure, status, authority, _ = seen[0]
    assert closure["permanent"] is True and closure["retry"] is True
    assert closure["terminal_token"] == pending["terminal_token"]
    assert closure["resident_acknowledged"] is False
    assert status == "ended"
    assert authority == {**pending, "permanent": True}
    assert given_up == [False, False, True]
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("volume", (False, True))
@pytest.mark.parametrize("then", ("resume", "end", "delete"))
async def test_a_delete_that_waits_for_an_upload_can_be_taken_back(
    database, actor, monkeypatch, volume, then
):
    """A person sees which files would be lost, and keeps the Session."""
    case = await idle_session(database, actor, monkeypatch, pvc_enabled=volume)
    with_deletable_snapshots(case)
    monkeypatch.setattr(
        initial, "retirement_dependencies", lambda *_: case.dependencies
    )
    uploaded = []
    with_an_upload_that_never_finishes(monkeypatch, uploaded=uploaded)

    refusal = await end_refused(database, case, permanent=True, status=409)

    assert refusal["code"] == "cloud_uploads_pending"
    pending = await marker(database, case)
    assert (pending["permanent"], pending["residents_retired"]) == (False, False)
    assert await open_cleanup(database, case) == ("preserve", False, None)
    if then == "resume":
        with pytest.raises(HTTPException) as waits:
            await initial.resume_case(database, case, actor)
        assert waits.value.status_code == 409
        assert waits.value.detail["code"] == "cloud_uploads_pending"
        assert waits.value.detail["folders"] == refusal["folders"]
        # It says what this person can do, not what one who ends it can.
        assert waits.value.detail["message"] != refusal["message"]
        assert "Resume it again" in waits.value.detail["message"]
    uploaded.append(True)
    if then == "delete":
        answer = await end_resume.delete(case, database)
        assert answer == {"status": "deleted"}
    else:
        if then == "resume":
            await end_resume.resume_until_ready(case, database, actor)
        else:
            assert await end_resume.end(case, database) == {"status": "ended"}
        assert ("pvc" in case.cluster.objects) is volume
        # What is not uploaded by then is given up now.
        uploaded.clear()
        assert await delete(database, case) == {"status": "deleted"}

    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


PUT_ASIDE = {
    "folder": "old",
    "count": 1,
    "files": ["draft.odt"],
    "kept_in": "~/unsent-cloud-files/old-20261225T010000Z",
}
#: The place went with the home folder.
DELETED_WITH_FILES_PUT_ASIDE = {
    "status": "deleted",
    "lost_uploads": [{"folder": "old", "count": 1, "files": ["draft.odt"]}],
}


def listed(*entries, at=None):
    """What a look into the home folder found, now or ``at`` a time."""
    return {"listed_at": at or time.time_ns(), "folders": list(entries)}


async def ended_with_files_put_aside(database, actor, monkeypatch, *, permanent=False):
    """An End (or Delete) that put a folder's files aside, and was then refused
    because another folder still uploads. Second: what ends that wait."""
    case = await idle_session(database, actor, monkeypatch, pvc_enabled=True)
    with_deletable_snapshots(case)
    monkeypatch.setattr(
        initial, "retirement_dependencies", lambda *_: case.dependencies
    )
    uploaded = []
    with_an_upload_that_never_finishes(
        monkeypatch, uploaded=uploaded, aside=[PUT_ASIDE]
    )
    refusal = await end_refused(database, case, permanent=permanent, status=409)
    waits = [entry["folder"] for entry in refusal["folders"]]
    assert waits == (["old", "docs"] if permanent else ["docs"])
    return case, uploaded


async def lost_uploads(database, case):
    thread = await database.get_thread(case.thread_id)
    record = metadata(thread).get("cloud_uploads_lost")
    return record and record["folders"]


@pytest.mark.asyncio
@pytest.mark.parametrize("first", ("end", "delete"))
@pytest.mark.parametrize("then", ("end", "delete", "delete_while_it_uploads"))
async def test_files_put_aside_before_a_refusal_are_named_by_the_next_try(
    database, actor, monkeypatch, first, then
):
    case, uploaded = await ended_with_files_put_aside(
        database, actor, monkeypatch, permanent=first == "delete"
    )
    assert await lost_uploads(database, case) == [PUT_ASIDE]

    if then == "delete_while_it_uploads":
        refusal = await end_refused(database, case, permanent=True, status=409)
        assert [entry["folder"] for entry in refusal["folders"]] == ["old", "docs"]
        return
    uploaded.append(True)
    if then == "end":
        answer = await end_resume.end(case, database)
        assert answer == {"status": "ended", "lost_uploads": [PUT_ASIDE]}
        assert await lost_uploads(database, case) == [PUT_ASIDE]
    else:
        assert await delete(database, case) == DELETED_WITH_FILES_PUT_ASIDE


@pytest.mark.asyncio
async def test_the_delete_of_an_ended_session_names_what_was_not_uploaded(
    database, actor, monkeypatch
):
    """An End that nobody watched has told nobody."""
    case, uploaded = await ended_with_files_put_aside(database, actor, monkeypatch)
    uploaded.append(True)
    await end_resume.end(case, database)

    assert await delete(database, case) == DELETED_WITH_FILES_PUT_ASIDE


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", (False, True))
async def test_files_that_were_uploaded_after_all_are_not_named(
    database, actor, monkeypatch, permanent
):
    """A forced End lists what it gives up, and stops before its proof. The
    folder uploads the file after that."""
    case = await idle_session(database, actor, monkeypatch, pvc_enabled=True)
    with_deletable_snapshots(case)
    given_up = {"folder": "docs", "count": 1, "files": ["a.txt"]}
    stopped = protocol.ShellRetirementUnavailable("the Pod does not answer")
    stopped.lost_uploads = (given_up,)
    refusals = [stopped, protocol.CloudUploadsUnfinished([given_up])]
    residents = protocol.retire_stateless_workspace_residents

    async def stage(thread, *, terminal_token, **_):
        if refusals:
            raise refusals.pop(0)
        proof = await residents(thread, terminal_token=terminal_token)
        return replace(proof, uploaded_folders=("docs",))

    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", stage)
    with pytest.raises(HTTPException) as unanswered:
        await end_thread_flow(
            case.thread_id,
            await database.get_thread(case.thread_id),
            permanent=False,
            force=True,
            abandon_uploads=True,
            dependencies=case.dependencies,
        )
    assert unanswered.value.status_code == 503
    assert await lost_uploads(database, case) == [given_up]

    # It is one folder, and it waits.
    refusal = await end_refused(database, case, permanent=permanent, status=409)
    assert refusal["folders"] == [given_up]

    if permanent:
        assert await end_resume.delete(case, database) == {"status": "deleted"}
    else:
        assert await end_resume.end(case, database) == {"status": "ended"}
        assert await lost_uploads(database, case) is None


ANYWAY = (
    "To delete the session anyway, use force=true. A turn that is running by then is "
    "stopped, and files that are not uploaded are lost."
)
PUT_ASIDE_QUESTION = {
    "code": "cloud_uploads_pending",
    "message": "Files of a cloud folder that were not uploaded are in "
    "~/unsent-cloud-files/old-20261225T010000Z in the session's home folder. A "
    "permanent delete removes them. To keep them, resume the session if it has "
    f"ended, and copy them. {ANYWAY}",
    "folders": [PUT_ASIDE],
}


def stopped_for(question):
    """The same question of a Delete that has just ended the Session for it."""
    message = question["message"].replace(" if it has ended", "")
    return {
        **question,
        "message": f"The session has been stopped for this. {message}",
        "stopped": True,
    }


async def with_files_put_aside(database, actor, monkeypatch, where):
    """Nothing uploads any more, and the home folder has files put aside:
    ``running`` a message did it, ``asleep`` the Session sleeps since then,
    ``ending`` its End waited for another folder that is uploaded now, ``ended``
    that End is through."""
    if where in ("running", "asleep"):
        case = await idle_session(database, actor, monkeypatch, pvc_enabled=True)
        with_deletable_snapshots(case)
        monkeypatch.setattr(
            initial, "retirement_dependencies", lambda *_: case.dependencies
        )
        assert await record_files_put_aside(database, case.thread_id, listed(PUT_ASIDE))
        if where == "asleep":
            token = (await begin_idle(database, case))["terminal_token"]
            await stop_processes(database, case, token)
            assert await settle_asleep(case)
            assert await database.finish_stateless_thread_idle_release(
                case.thread_id, terminal_token=token, durations_ms={}
            )
        return case
    case, uploaded = await ended_with_files_put_aside(database, actor, monkeypatch)
    uploaded.append(True)
    if where == "ended":
        await end_resume.end(case, database)
    return case


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ("running", "asleep", "ending", "ended"))
async def test_a_delete_asks_for_files_put_aside_when_they_are_all_there_is(
    database, actor, monkeypatch, where
):
    """Waiting does not help them: the next Delete would take them, too."""
    case = await with_files_put_aside(database, actor, monkeypatch, where)
    before = await parsed_rows(database, case)

    for first in (True, False):
        refusal = await end_refused(database, case, permanent=True, status=409)
        stopped = first and where == "running"
        question = stopped_for(PUT_ASIDE_QUESTION) if stopped else PUT_ASIDE_QUESTION
        assert refusal == question

    # The Session can still be kept, with its files.
    thread, _ = await parsed_rows(database, case)
    assert "pvc" in case.cluster.objects
    assert await lost_uploads(database, case) == [PUT_ASIDE]
    if where in ("asleep", "ended"):
        # All that can be known is known: it was asked before anything began.
        assert await parsed_rows(database, case) == before
    else:
        # A Delete begins as an End, and that is how far it came.
        assert thread["status"] == "ended"
        assert (await marker(database, case))["permanent"] is False

    assert await delete(database, case) == DELETED_WITH_FILES_PUT_ASIDE
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ("running", "ended"))
async def test_a_delete_that_asked_for_files_put_aside_can_be_taken_back(
    database, actor, monkeypatch, where
):
    case = await with_files_put_aside(database, actor, monkeypatch, where)
    await end_refused(database, case, permanent=True, status=409)

    await end_resume.resume_until_ready(case, database, actor)

    assert (await database.get_thread(case.thread_id))["status"] != "ended"
    assert "pvc" in case.cluster.objects


@pytest.mark.asyncio
async def test_a_delete_that_has_begun_does_not_ask_for_files_put_aside(
    database, actor, monkeypatch
):
    """A person gave them up, and it stopped half way. Whoever goes on has
    nobody to ask."""
    case = await with_files_put_aside(database, actor, monkeypatch, "ending")
    with monkeypatch.context() as patch:
        with_a_shell_that_does_not_answer(patch, times=1)
        with pytest.raises(HTTPException) as stopped:
            await delete(database, case)
        assert stopped.value.status_code == 503
    assert (await marker(database, case))["permanent"] is True

    assert (await end_resume.delete(case, database))["status"] == "deleted"


LATER = {**PUT_ASIDE, "kept_in": "~/unsent-cloud-files/old-20261225T020000Z"}
GIVEN_UP = {"folder": "docs", "count": 1, "files": ["a.txt"]}


def with_residents_that_say(monkeypatch, database=None, put_aside=None, **said):
    """The residents stage finds this; with ``database`` a report of the agent
    (``PUT_ASIDE``) lands while it runs."""
    residents = protocol.retire_stateless_workspace_residents

    async def stage(thread, *, terminal_token, **_):
        if database is not None:
            assert await record_files_put_aside(
                database, str(thread["id"]), listed(PUT_ASIDE)
            )
        proof = await residents(thread, terminal_token=terminal_token)
        found = listed(*put_aside) if isinstance(put_aside, tuple) else put_aside
        return replace(proof, put_aside=found, **said)

    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", stage)


async def running_session(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch, pvc_enabled=True)
    with_deletable_snapshots(case)
    monkeypatch.setattr(
        initial, "retirement_dependencies", lambda *_: case.dependencies
    )
    return case


@pytest.mark.asyncio
async def test_a_resume_that_finishes_an_end_drops_nothing(
    database, actor, monkeypatch
):
    """Nobody was told what that End did not upload."""
    case, uploaded = await ended_with_files_put_aside(database, actor, monkeypatch)
    uploaded.append(True)
    with_residents_that_say(monkeypatch, lost_uploads=(GIVEN_UP,))

    await end_resume.resume_until_ready(case, database, actor)

    assert await lost_uploads(database, case) == [GIVEN_UP, PUT_ASIDE]


@pytest.mark.asyncio
async def test_a_resume_drops_only_what_the_home_folder_does_not_have(
    database, actor, monkeypatch
):
    """The person resumes to get the files: the Session must still say where."""
    case = await running_session(database, actor, monkeypatch)
    with monkeypatch.context() as patch:
        with_residents_that_say(
            patch, lost_uploads=(GIVEN_UP, PUT_ASIDE), put_aside=(PUT_ASIDE,)
        )
        answer = await end_resume.end(case, database)
    assert answer == {"status": "ended", "lost_uploads": [GIVEN_UP, PUT_ASIDE]}

    await end_resume.resume_until_ready(case, database, actor)

    assert await lost_uploads(database, case) == [PUT_ASIDE]
    answer = await end_resume.end(case, database)
    assert answer == {"status": "ended", "lost_uploads": [PUT_ASIDE]}


@pytest.mark.asyncio
async def test_the_home_folder_says_what_is_put_aside(database, actor, monkeypatch):
    """Each report is the whole of it."""
    case = await running_session(database, actor, monkeypatch)
    before = metadata(await database.get_thread(case.thread_id))

    for found, news in (
        ([], False),
        ([PUT_ASIDE], True),
        ([PUT_ASIDE], False),
        ([PUT_ASIDE, LATER], True),
        ([LATER], True),
    ):
        answer = await record_files_put_aside(database, case.thread_id, listed(*found))
        assert answer == (news, found)
        assert await lost_uploads(database, case) == (found or None)
    assert await record_files_put_aside(database, str(uuid4()), listed(LATER)) is None
    after = metadata(await database.get_thread(case.thread_id))
    assert after.pop("cloud_uploads_lost")["folders"] == [LATER]
    assert after == before

    # The person has taken them.
    answer = await record_files_put_aside(database, case.thread_id, listed())
    assert answer == (True, [])
    assert metadata(await database.get_thread(case.thread_id)) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("newest", (False, True))
async def test_an_older_list_of_the_home_folder_only_adds(
    database, actor, monkeypatch, newest
):
    """They can arrive in any order, and only the newest shows what is gone."""
    case = await running_session(database, actor, monkeypatch)
    kept = {**GIVEN_UP, "kept_in": "~/unsent-cloud-files/docs-20261225T000000Z"}
    known = [WAITS, kept]
    assert await database.change_thread_cloud_uploads_lost(
        case.thread_id, lambda *_: known
    )
    for found, mounted, now in (
        # The folder waits again since those files were put aside.
        (listed(kept, at=20), False, known),
        (listed(at=10), True, known),
        (listed(PUT_ASIDE, at=19), True, [*known, PUT_ASIDE]),
        # No news, but it is the newest from now on.
        (listed(kept, PUT_ASIDE, at=40), False, [*known, PUT_ASIDE]),
        (listed(at=39), True, [*known, PUT_ASIDE]),
        # It moved these files and could not look.
        ({"folders": [LATER]}, True, [*known, PUT_ASIDE, LATER]),
    ):
        news = now != await lost_uploads(database, case)
        answer = await record_files_put_aside(
            database, case.thread_id, found, mounted=mounted
        )
        assert answer == (news, [entry for entry in now if entry is not WAITS])
        assert await lost_uploads(database, case) == now
    with_residents_that_say(monkeypatch, put_aside=listed(at=41 if newest else 39))

    answer = await end_resume.end(case, database)

    named = {} if newest else {"lost_uploads": [*known, PUT_ASIDE, LATER]}
    assert answer == {"status": "ended", **named}


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", (False, True))
@pytest.mark.parametrize("found", (None, (), (LATER,)))
async def test_an_end_says_what_the_home_folder_has_now(
    database, actor, monkeypatch, permanent, found
):
    """None: it could not look, so what is known stays."""
    case = await running_session(database, actor, monkeypatch)
    assert await record_files_put_aside(database, case.thread_id, listed(PUT_ASIDE))
    with_residents_that_say(monkeypatch, put_aside=found)
    kept = [PUT_ASIDE] if found is None else list(found)

    if permanent and kept:
        refusal = await end_refused(database, case, permanent=True, status=409)
        assert refusal["folders"] == kept
    elif permanent:
        # They are gone from the home folder, so there is nothing to ask.
        assert await end_resume.delete(case, database) == {"status": "deleted"}
        return
    else:
        answer = await end_resume.end(case, database)
        named = {"lost_uploads": kept} if kept else {}
        assert answer == {"status": "ended", **named}
    assert await lost_uploads(database, case) == (kept or None)


@pytest.mark.asyncio
async def test_an_end_keeps_a_report_that_lands_while_it_runs(
    database, actor, monkeypatch
):
    case = await running_session(database, actor, monkeypatch)
    with_residents_that_say(monkeypatch, database, lost_uploads=(GIVEN_UP,))

    answer = await end_resume.end(case, database)

    assert answer == {"status": "ended", "lost_uploads": [GIVEN_UP, PUT_ASIDE]}
    assert await lost_uploads(database, case) == [GIVEN_UP, PUT_ASIDE]


WAITS = {**GIVEN_UP, "waits": True}
WAITS_QUESTION = {
    "code": "cloud_uploads_pending",
    "message": "Files in a cloud folder are not uploaded yet: they are uploaded "
    "after the next message to the session once the cloud answers again. A "
    "permanent delete removes them. To keep them, resume the session if it has "
    f"ended, and send that message. {ANYWAY}",
    "folders": [WAITS],
}


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ("running", "asleep", "ended"))
async def test_a_delete_asks_for_files_that_wait_for_the_next_message(
    database, actor, monkeypatch, where
):
    """Their folder is in the set, and its client is gone."""
    case = await running_session(database, actor, monkeypatch)
    if where == "asleep":
        assert await database.change_thread_cloud_uploads_lost(
            case.thread_id, lambda *_: [WAITS]
        )
        token = (await begin_idle(database, case))["terminal_token"]
        await stop_processes(database, case, token)
        assert await settle_asleep(case)
        assert await database.finish_stateless_thread_idle_release(
            case.thread_id, terminal_token=token, durations_ms={}
        )
    else:
        with_residents_that_say(monkeypatch, lost_uploads=(WAITS,), put_aside=())
    if where == "ended":
        answer = await end_resume.end(case, database)
        assert answer == {"status": "ended", "lost_uploads": [WAITS]}

    for first in (True, False):
        refusal = await end_refused(database, case, permanent=True, status=409)
        stopped = first and where == "running"
        assert refusal == (stopped_for(WAITS_QUESTION) if stopped else WAITS_QUESTION)
    assert "pvc" in case.cluster.objects
    status = (await database.get_thread(case.thread_id))["status"]
    assert status == ("suspended" if where == "asleep" else "ended")

    # They do not wait any more: they go.
    assert await delete(database, case) == {
        "status": "deleted",
        "lost_uploads": [GIVEN_UP],
    }


@pytest.mark.asyncio
async def test_a_delete_asks_for_every_file_that_is_not_uploaded(
    database, actor, monkeypatch
):
    """Of a client that is gone, put aside, and given up, beside the folder that
    still uploads."""
    case = await running_session(database, actor, monkeypatch)
    lost = {"folder": "team", "count": None, "files": []}
    uploads = {"folder": "photos", "count": 1, "files": ["b.jpg"]}
    stage = protocol.CloudUploadsUnfinished([uploads])
    stage.lost_uploads = (WAITS, PUT_ASIDE, lost)
    stage.put_aside = listed(PUT_ASIDE)

    async def refuses(*_, **__):
        raise stage

    with monkeypatch.context() as patch:
        patch.setattr(protocol, "retire_stateless_workspace_residents", refuses)
        refusal = await end_refused(database, case, permanent=True, status=409)

    given_up = {**lost, "given_up": True}
    assert refusal == {
        "code": "cloud_uploads_pending",
        "message": "The session has been stopped for this. Files in a cloud folder "
        "are not uploaded yet. Try again in a moment, or end the session anyway with "
        "force=true: files that are not uploaded by then are listed and may be lost. "
        "Files in a cloud folder are not uploaded yet: they are uploaded after the "
        "next message to the session once the cloud answers again. Files of a cloud "
        "folder that were not uploaded are in "
        "~/unsent-cloud-files/old-20261225T010000Z in the session's home folder. "
        "A permanent delete removes them. To keep them, resume the session, and send "
        "that message or copy them. Some files were not uploaded, and the session "
        f"will not upload them any more. {ANYWAY}",
        "folders": [WAITS, given_up, PUT_ASIDE, uploads],
        "stopped": True,
    }
    # The upload is through.
    refusal = await end_refused(database, case, permanent=True, status=409)
    assert refusal["folders"] == [WAITS, given_up, PUT_ASIDE]


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", (False, True))
async def test_the_refusal_of_a_busy_session_names_the_files_of_a_delete(
    database, actor, monkeypatch, permanent
):
    """The force that stops the turn removes them, too."""
    case = await running_session(database, actor, monkeypatch)
    assert await database.change_thread_cloud_uploads_lost(
        case.thread_id, lambda *_: [WAITS, GIVEN_UP]
    )
    await queue_input_behind_the_release(database, case)

    refusal = await end_refused(database, case, permanent=permanent, status=409)

    assert refusal.pop("code") == "stateless_end_busy"
    said = {key: refusal.get(key) for key in ("message", "folders")}
    assert said == (
        {
            "message": "Files in a cloud folder are not uploaded yet: they are "
            "uploaded after the next message to the session once the cloud answers "
            "again. A permanent delete removes them. To keep them, resume the session "
            "if it has ended, and send that message. Some files were not uploaded, "
            "and the session will not upload them any more.",
            "folders": [WAITS, {**GIVEN_UP, "given_up": True}],
        }
        if permanent
        else {"message": None, "folders": None}
    )


@pytest.mark.asyncio
async def test_files_that_wait_are_named_until_their_folder_has_uploaded_them(
    database, actor, monkeypatch
):
    """A resume alone uploads nothing."""
    case = await running_session(database, actor, monkeypatch)
    with monkeypatch.context() as patch:
        with_residents_that_say(patch, lost_uploads=(WAITS,), put_aside=())
        await end_resume.end(case, database)
    await end_resume.resume_until_ready(case, database, actor)
    assert await lost_uploads(database, case) == [WAITS]

    with_residents_that_say(monkeypatch, uploaded_folders=("docs",))
    assert await end_resume.delete(case, database) == {"status": "deleted"}


@pytest.mark.asyncio
@pytest.mark.parametrize("found", ((), ({**GIVEN_UP, "kept_in": LATER["kept_in"]},)))
@pytest.mark.parametrize("by", ("attach", "end"))
async def test_the_next_run_says_what_became_of_files_that_waited(
    database, actor, monkeypatch, by, found
):
    """Its client uploads them, or their folder was detached and they are put
    aside."""
    case = await running_session(database, actor, monkeypatch)
    assert await database.change_thread_cloud_uploads_lost(
        case.thread_id, lambda *_: [WAITS]
    )

    if by == "attach":
        # The cloud is silent, and its client did not start.
        report = partial(
            record_files_put_aside, database, case.thread_id, listed(*found)
        )
        assert await report(mounted=False) == (bool(found), list(found))
        assert await lost_uploads(database, case) == (list(found) or [WAITS])
        assert await report(mounted=True) == (not found, list(found))
    else:
        with_residents_that_say(monkeypatch, put_aside=found)
        named = {"lost_uploads": list(found)} if found else {}
        assert await end_resume.end(case, database) == {"status": "ended", **named}

    assert await lost_uploads(database, case) == (list(found) or None)


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ("attach", "attach_without_a_list", "end"))
async def test_a_folder_is_the_same_under_both_of_its_names(
    database, actor, monkeypatch, by
):
    """Its files wait under the name of its mount, and are put aside under that
    of its state directory."""
    mounted = slugify_mount_name("Team-Docs")
    waits = {**WAITS, "folder": mounted}
    moved = {
        **PUT_ASIDE,
        "folder": mount_state_name(mounted),
        "kept_in": f"~/unsent-cloud-files/{mount_state_name(mounted)}-20261225T010000Z",
    }
    assert waits["folder"] != moved["folder"]
    case = await running_session(database, actor, monkeypatch)
    assert await database.change_thread_cloud_uploads_lost(
        case.thread_id, lambda *_: [waits, WAITS]
    )

    if by != "end":
        found = listed(moved) if by == "attach" else {"folders": [moved]}
        said = await record_files_put_aside(database, case.thread_id, found)
        assert said == (True, [moved])
    else:
        # It could not list the home folder.
        with_residents_that_say(monkeypatch, lost_uploads=(moved,))
        assert await end_resume.end(case, database) == {
            "status": "ended",
            "lost_uploads": [WAITS, moved],
        }

    assert await lost_uploads(database, case) == [WAITS, moved]


@pytest.mark.asyncio
async def test_a_delete_is_one_once_nothing_can_refuse_it_for_uploads(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch, pvc_enabled=True)
    with_a_shell_that_does_not_answer(monkeypatch, times=1)

    await end_refused(database, case, permanent=True, status=503)

    pending = await marker(database, case)
    assert (pending["permanent"], pending["residents_retired"]) == (True, True)
    assert await open_cleanup(database, case) == (
        "terminal_reclaim",
        True,
        pending["terminal_token"],
    )


@pytest.mark.asyncio
async def test_a_delete_stops_when_the_clean_up_works_on_its_pod(
    database, actor, monkeypatch
):
    """That finishes the End, and the next Delete goes on from there."""
    case = await idle_session(database, actor, monkeypatch, pvc_enabled=True)
    with_deletable_snapshots(case)
    with monkeypatch.context() as patch:
        patch.setattr(
            database,
            "_make_stateless_end_permanent_on_conn",
            AsyncMock(return_value=None),
        )
        refusal = await end_refused(database, case, permanent=True, status=409)
    assert refusal["code"] == "session_is_ending"
    pending = await marker(database, case)
    assert (pending["permanent"], pending["residents_retired"]) == (False, True)
    assert (await database.get_thread(case.thread_id))["status"] == "ended"
    assert "pvc" in case.cluster.objects

    assert await end_resume.delete(case, database) == {"status": "deleted"}


def with_a_shell_that_does_not_answer(monkeypatch, *, times):
    """The shell stage fails ``times`` times, then it works again: an End
    stops between its stages."""
    stage = protocol.retire_stateless_session_shell
    left = [None] * times

    async def shell(*args, **kwargs):
        if left:
            left.pop()
            raise protocol.ShellRetirementUnavailable("the Pod does not answer")
        return await stage(*args, **kwargs)

    monkeypatch.setattr(protocol, "retire_stateless_session_shell", shell)


async def end_that_stopped_between_its_stages(
    database, actor, monkeypatch, *, volume=False
):
    case = await idle_session(database, actor, monkeypatch, pvc_enabled=volume)
    with_a_shell_that_does_not_answer(monkeypatch, times=1)
    await end_refused(database, case, status=503)
    pending = await marker(database, case)
    assert (pending["residents_retired"], pending["remote_retired"]) == (True, False)
    # The reaper takes it from there, with time for the shell.
    (candidate,) = await database.list_retryable_stateless_end_settlements()
    assert candidate["needs_shell"] is True
    return case


@pytest.mark.asyncio
@pytest.mark.parametrize("volume", (False, True))
async def test_delete_takes_over_a_soft_end_that_stopped_between_its_stages(
    database, actor, monkeypatch, volume
):
    case = await end_that_stopped_between_its_stages(
        database, actor, monkeypatch, volume=volume
    )
    pending = await marker(database, case)
    assert ("pvc" in case.cluster.objects) is volume
    assert await open_cleanup(database, case) == ("preserve", False, None)
    with_deletable_snapshots(case)
    seen = watch_begin(database, monkeypatch)
    residents = AsyncMock(side_effect=AssertionError("residents re-retired"))
    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", residents)

    assert await delete(database, case) == {"status": "deleted"}

    _, closure, status, authority, _ = seen[0]
    assert closure["permanent"] is True and closure["retry"] is True
    assert closure["terminal_token"] == pending["terminal_token"]
    # It goes on where the End stopped.
    assert closure["resident_acknowledged"] is True
    assert closure["remote_acknowledged"] is False
    assert status == "ended"
    assert authority == {**pending, "permanent": True}
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_a_delete_waits_for_the_end_that_runs_and_takes_over_what_it_left(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    with_a_shell_that_does_not_answer(monkeypatch, times=1)
    stage = protocol.retire_stateless_workspace_residents
    inside, go_on = asyncio.Event(), asyncio.Event()

    async def slow(*args, **kwargs):
        inside.set()
        await go_on.wait()
        return await stage(*args, **kwargs)

    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", slow)
    ending = asyncio.create_task(end_refused(database, case, status=503))
    await asyncio.wait_for(inside.wait(), 10)
    with_deletable_snapshots(case)
    deleting = asyncio.create_task(delete(database, case))
    await asyncio.sleep(0.5)

    # The End works on the Pod: the Delete changes nothing under it.
    assert not deleting.done()
    assert (await marker(database, case))["permanent"] is False
    go_on.set()
    await asyncio.wait_for(ending, 30)

    assert await asyncio.wait_for(deleting, 30) == {"status": "deleted"}
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_a_delete_waits_for_the_reaper_that_finishes_the_end(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    release = case.provisioner.release_workspace
    monkeypatch.setattr(
        case.provisioner,
        "release_workspace",
        AsyncMock(side_effect=HTTPException(503, "the cluster does not answer")),
    )
    await end_refused(database, case, status=503)
    assert stateless_retirement_release_authorized(await current(database, case))
    inside, go_on = asyncio.Event(), asyncio.Event()

    async def slow(*args, **kwargs):
        inside.set()
        await go_on.wait()
        return await release(*args, **kwargs)

    monkeypatch.setattr(case.provisioner, "release_workspace", slow)
    (candidate,) = await database.list_retryable_stateless_end_settlements()
    reaping = asyncio.create_task(
        retry_stateless_end_settlement(
            candidate,
            dependencies=SimpleNamespace(
                store=database,
                thread_retirement_operations=lambda dependencies=case.dependencies: (
                    ThreadRetirementOperations(dependencies)
                ),
            ),
        )
    )
    await asyncio.wait_for(inside.wait(), 10)
    with_deletable_snapshots(case)
    deleting = asyncio.create_task(delete(database, case))
    await asyncio.sleep(0.5)

    assert not deleting.done()
    assert (await marker(database, case))["permanent"] is False
    go_on.set()

    assert await asyncio.wait_for(reaping, 30) is True
    assert await asyncio.wait_for(deleting, 30) == {"status": "deleted"}
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_a_delete_that_stopped_after_its_takeover_is_finished_by_the_next(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    with_an_upload_that_never_finishes(monkeypatch)
    await end_refused(database, case, status=409)
    stage = protocol.retire_stateless_workspace_residents
    with_deletable_snapshots(case)

    async def stopped(*args, **kwargs):
        raise asyncio.CancelledError()

    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", stopped)
    with pytest.raises(asyncio.CancelledError):
        await delete(database, case)
    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", stage)
    taken = await marker(database, case)
    assert taken["permanent"] is True and taken["residents_retired"] is False
    before = await rows(database, case)

    # The Session is on its way out: a soft End does not take it back.
    assert await end_refused(database, case, status=409) == (
        "A different stateless retirement intent is still pending"
    )
    assert await rows(database, case) == before
    assert await delete(database, case) == {"status": "deleted"}
    assert await database.get_thread(case.thread_id) is None


@pytest.mark.asyncio
async def test_a_takeover_keeps_the_claimants_the_end_waits_for(
    database, actor, monkeypatch
):
    """Two Deletes at once: one makes the End permanent, the other joins it.
    Nothing but the intent changes, the unresolved claimants included."""
    case = await idle_session(database, actor, monkeypatch)
    token = (
        await database.begin_stateless_thread_workspace_retirement(case.thread_id)
    )["terminal_token"]
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(jsonb_set(metadata, "
        "'{_stateless_claim_losses}', $2::jsonb), "
        "'{_stateless_claim_retirement,claimant_quiesced}', 'false') "
        "WHERE id=$1::uuid",
        case.thread_id,
        '{"2": {"pod": "executor-a", "pod_uid": "executor-a-uid", "quiesced": false}}',
    )
    before = await parsed_rows(database, case)
    assert await open_cleanup(database, case) == ("preserve", False, None)

    closures = await asyncio.gather(
        *(
            database.begin_stateless_thread_workspace_retirement(
                case.thread_id, permanent=True
            )
            for _ in range(2)
        )
    )

    assert closures[0] == closures[1]
    assert closures[0]["permanent"] is True
    assert closures[0]["terminal_token"] == token
    assert closures[0]["claimant_quiesced"] is False
    assert [loss["pod"] for loss in closures[0]["claim_losses"]] == ["executor-a"]
    assert await parsed_rows(database, case) == made_permanent(before)
    # The End would have kept the volume; the Delete reclaims it.
    assert await open_cleanup(database, case) == ("terminal_reclaim", True, token)


@pytest.mark.asyncio
async def test_delete_does_not_take_over_the_end_of_a_workspace_that_never_started(
    database, actor, monkeypatch
):
    """It has no cloud folder to wait for, and the reaper finishes it."""
    case = await initial.workspace_attempt(database, actor, monkeypatch)
    creation = await case.provisioner.capture_initial_stateless_creation_retirement(
        WorkspaceOwner.session(case.thread_id)
    )
    assert creation is not None
    await database.begin_stateless_thread_workspace_retirement(
        case.thread_id, initial_creation=creation
    )
    assert (await marker(database, case))["residents_retired"] is False
    before = await rows(database, case)

    closure = await database.begin_stateless_thread_workspace_retirement(
        case.thread_id, permanent=True, initial_creation=creation
    )

    assert closure["permanent"] is False
    assert await rows(database, case) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("left_at", ("upload", "between_stages"))
async def test_an_account_deletion_gets_past_an_end_that_did_not_finish(
    database, actor, monkeypatch, left_at
):
    if left_at == "upload":
        case = await idle_session(database, actor, monkeypatch)
        given_up = with_an_upload_that_never_finishes(monkeypatch)
        await end_refused(database, case, status=409)
    else:
        case = await end_that_stopped_between_its_stages(database, actor, monkeypatch)
        given_up = with_an_upload_that_never_finishes(monkeypatch)
    with_deletable_snapshots(case)
    flows = []

    async def end_flow(thread_id, thread, **kwargs):
        flows.append(kwargs)
        return await end_thread_flow(
            thread_id, thread, dependencies=case.dependencies, **kwargs
        )

    retirement = account_retirement.RetirementDependencies(
        store=database,
        forge=None,
        end_thread_flow=end_flow,
        cancel_job=AsyncMock(),
        prepare_cloud_revoke=AsyncMock(),
        project_dependencies=lambda: None,
    )
    row = {"user_id": str(actor["id"])}

    # The Session is ended already, so only its Delete is left.
    await account_retirement._end_work(row, retirement)
    assert flows == []
    await account_retirement._delete_sessions(row, retirement)

    assert flows == [
        {
            "permanent": True,
            "force": True,
            "leave_another_claim": True,
            "abandon_uploads": True,
        }
    ]
    assert given_up == ([False, True] if left_at == "upload" else [])
    assert await database.get_thread(case.thread_id) is None


@pytest.mark.asyncio
async def test_delete_takes_over_after_the_process_stage(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    await stop_processes(database, case, token)
    async with database.acquire() as conn, conn.transaction():
        await conn.execute(
            "SELECT id FROM threads WHERE id=$1::uuid FOR UPDATE", case.thread_id
        )
        assert await database.set_stateless_thread_idle_release_wake(
            conn, case.thread_id, terminal_token=token
        )
    with_deletable_snapshots(case)
    seen = watch_begin(database, monkeypatch)
    resident_stage = AsyncMock(side_effect=AssertionError("residents re-retired"))
    monkeypatch.setattr(
        protocol, "retire_stateless_workspace_residents", resident_stage
    )

    result = await end_thread_flow(
        case.thread_id,
        await database.get_thread(case.thread_id),
        permanent=True,
        force=False,
        dependencies=case.dependencies,
    )

    assert result == {"status": "deleted"}
    kwargs, closure, status, authority, records = seen[0]
    assert closure["permanent"] is True and closure["retry"] is True
    assert closure["resident_acknowledged"] is True
    assert closure["remote_acknowledged"] is True
    assert status == "ended"
    assert authority["permanent"] is True
    assert authority["disposition"] == "ended"
    assert "process_stage_started" not in authority
    assert "wake_after_release" not in authority
    assert records["idle_release"] is None
    resident_stage.assert_not_awaited()
    assert await database.get_thread(case.thread_id) is None
    assert "pod" not in case.cluster.objects


@pytest.mark.asyncio
async def test_end_does_not_take_over_while_input_is_pending(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    await queue_input_behind_the_release(database, case)
    before = await rows(database, case)

    busy = await database.begin_stateless_thread_workspace_retirement(
        case.thread_id, force=False
    )

    assert busy["state"] == "busy"
    assert busy["pending_input"] is True
    assert busy["queue_state"] == "done"
    assert busy["lease_token"] == token
    assert await rows(database, case) == before
    assert (await marker(database, case))["disposition"] == "suspended"

    forced = await database.begin_stateless_thread_workspace_retirement(
        case.thread_id, force=True
    )

    assert forced["state"] == "closed"
    assert forced["terminal_token"] == token
    assert (await database.get_thread(case.thread_id))["status"] == "ended"
    authority = await marker(database, case)
    assert authority["disposition"] == "ended"
    assert authority["permanent"] is False
    state = await current(database, case)
    assert "idle_release" not in state
    assert state["last_idle_release"]["outcome"] == "ended"
    # The input stays pending for the queue a Resume revives.
    assert (await rows(database, case))[1]["input_seq"] == before[1]["input_seq"]


@pytest.mark.asyncio
async def test_delete_does_not_take_over_without_force_while_input_is_pending(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    await queue_input_behind_the_release(database, case)
    before = await rows(database, case)

    busy = await database.begin_stateless_thread_workspace_retirement(
        case.thread_id, permanent=True, force=False
    )

    assert busy["state"] == "busy"
    assert busy["pending_input"] is True
    assert busy["lease_token"] == token
    assert await rows(database, case) == before
    authority = await marker(database, case)
    assert authority["disposition"] == "suspended"
    assert authority["permanent"] is False

    forced = await database.begin_stateless_thread_workspace_retirement(
        case.thread_id, permanent=True, force=True
    )

    assert forced["state"] == "closed"
    assert forced["terminal_token"] == token
    assert forced["permanent"] is True
    assert (await database.get_thread(case.thread_id))["status"] == "ended"
    authority = await marker(database, case)
    assert authority["disposition"] == "ended"
    assert authority["permanent"] is True
    assert (await current(database, case))["last_idle_release"]["reason"] == "delete"


async def issue_connector_lease(database, case):
    """One live connector lease of the Session, issued by the production path."""
    connector_id = uuid4()
    async with database.acquire() as conn:
        await conn.execute(
            "INSERT INTO datasources (id, name, type, scope_mode, policy_revision, "
            "config) VALUES ($1, $2, 'lease_probe', 'all', 1, '{}'::jsonb)",
            connector_id,
            f"probe-{str(connector_id)[:8]}",
        )
        lease = await leases.issue_or_redeliver(
            conn,
            owner=leases.LeaseOwner.thread(case.thread_id),
            connector_id=str(connector_id),
            driver="srw.lease-probe/v1",
            access="ReadWrite",
        )
    return lease.id


async def lease_state(database, lease_id):
    row = await database.fetchrow(
        "SELECT revoked_at, revoke_reason FROM connector_credential_leases "
        "WHERE id=$1::uuid",
        lease_id,
    )
    return row["revoked_at"] is None, row["revoke_reason"]


@pytest.mark.asyncio
async def test_an_idle_release_revokes_execution_leases_only_at_its_process_stage(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    lease_id = await issue_connector_lease(database, case)
    assert await lease_state(database, lease_id) == (True, None)

    token = (await begin_idle(database, case))["terminal_token"]
    # Before the process stage the release can still be cancelled, and the
    # Pod then serves on with what it had.
    assert await lease_state(database, lease_id) == (True, None)
    assert await database.cancel_stateless_thread_idle_release(
        case.thread_id, terminal_token=token, reason="person_message"
    )
    assert await lease_state(database, lease_id) == (True, None)

    token = (await begin_idle(database, case))["terminal_token"]
    assert await lease_state(database, lease_id) == (True, None)
    assert await database.mark_stateless_thread_idle_release_process_stage(
        case.thread_id, terminal_token=token
    )

    assert await lease_state(database, lease_id) == (False, "session_suspended")


@pytest.mark.asyncio
async def test_a_cancel_before_the_mark_does_not_read_the_workspace_record(
    database, actor, monkeypatch
):
    """Before the mark the release has touched nothing of the workspace, so a
    cancel gives back the state the Session would have without a release,
    whatever the workspace record says by then."""
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    # The provisioner's finalizer path records process zero on its own,
    # without looking at the release.
    assert await database.record_stateless_thread_workspace_process_zero(
        case.thread_id, runtime_incarnation=case.pod_uid
    )
    assert (await current(database, case))["workspace_container"]["status"] == (
        "retiring_process_zero"
    )

    assert await database.cancel_stateless_thread_idle_release(
        case.thread_id, terminal_token=token, reason="pod_not_live"
    )

    thread, queue = await rows(database, case)
    assert thread["status"] == "awaiting_user"
    assert thread["awaiting_user_since"] == case.awaiting_user_since
    assert queue["state"] == "done"
    state = await current(database, case)
    for key in PENDING_KEYS + ("idle_release",):
        assert key not in state
    assert state["last_idle_release"]["outcome"] == "cancelled"
    assert state["last_idle_release"]["reason"] == "pod_not_live"
    # The record is left as the finalizer path wrote it (the state the
    # Session has without a release).
    assert state["workspace_container"]["status"] == "retiring_process_zero"
    assert state["workspace_container"]["_runtime_incarnation"] == case.pod_uid


class _TakenOverBetween:
    """A connection that lets End take the release over after each read."""

    def __init__(self, conn, between):
        self._conn = conn
        self._between = between

    async def fetchrow(self, *args, **kwargs):
        row = await self._conn.fetchrow(*args, **kwargs)
        await self._between()
        return row

    def __getattr__(self, name):
        return getattr(self._conn, name)


@pytest.mark.asyncio
async def test_the_wake_flag_is_not_written_on_a_release_that_end_took_over(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    await stop_processes(database, case, token)
    taken_over = []

    async def end_takes_over():
        taken_over.append(
            await database.begin_stateless_thread_workspace_retirement(
                case.thread_id, force=False
            )
        )

    # Outside a transaction the wake's row lock ends with its read, so End
    # can take the release over before the wake writes.
    async with database.acquire() as conn:
        assert not await database.set_stateless_thread_idle_release_wake(
            _TakenOverBetween(conn, end_takes_over),
            case.thread_id,
            terminal_token=token,
        )

    assert taken_over[0]["state"] == "closed"
    assert (await database.get_thread(case.thread_id))["status"] == "ended"
    authority = await marker(database, case)
    assert authority["disposition"] == "ended"
    assert "wake_after_release" not in authority


@pytest.mark.asyncio
async def test_end_takes_over_after_the_process_stage(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    await stop_processes(database, case, token)
    seen = watch_begin(database, monkeypatch)
    resident_stage = AsyncMock(side_effect=AssertionError("residents re-retired"))
    monkeypatch.setattr(
        protocol, "retire_stateless_workspace_residents", resident_stage
    )

    assert await end_resume.end(case, database) == {"status": "ended"}

    kwargs, closure, status, authority, records = seen[0]
    assert kwargs["permanent"] is False
    assert closure["state"] == "closed" and closure["retry"] is True
    assert closure["terminal_token"] == token and closure["permanent"] is False
    assert closure["resident_acknowledged"] is True
    assert closure["remote_acknowledged"] is True
    assert status == "ended"
    assert authority["disposition"] == "ended"
    assert "process_stage_started" not in authority
    assert records["idle_release"] is None
    assert records["last_idle_release"]["outcome"] == "ended"
    assert records["last_idle_release"]["reason"] == "end"
    resident_stage.assert_not_awaited()
    ended = await database.get_thread(case.thread_id)
    assert ended["status"] == "ended"
    assert ended["ended_at"] is not None
    state = metadata(ended)
    for key in PENDING_KEYS + ("idle_release",):
        assert key not in state
    tombstone = state["_stateless_workspace_retirement_settled"]
    assert tombstone["terminal_token"] == token
    assert tombstone["permanent"] is False
    assert tombstone["runtime_incarnation"] == case.pod_uid
    assert "pod" not in case.cluster.objects


async def park_on_an_unresolved_tool(database, case):
    """The exact park End lets through: an unknown tool result, not input.

    The successor-admission park's queue state and its ``turn.parked`` frame,
    as the executor writes them, for the queue's current token.
    """
    thread = await database.fetchrow(
        "SELECT events_epoch FROM threads WHERE id=$1::uuid", case.thread_id
    )
    queue = await database.fetchrow(
        "SELECT lease_token FROM run_queue WHERE unit_id=$1::uuid", case.thread_id
    )
    await database.execute(
        "UPDATE run_queue SET state='parked', "
        "park_reason='loop_died_after_tool_effect', leased_by=NULL, "
        "leased_until=NULL, input_seq=COALESCE(consumed_seq, 0) + 1 "
        "WHERE unit_id=$1::uuid",
        case.thread_id,
    )
    await database.execute(
        "INSERT INTO thread_events (id, thread_id, epoch, seq, kind, payload) "
        "VALUES ((SELECT COALESCE(max(id), 0) + 1 FROM thread_events), "
        "$1::uuid, $2::integer, "
        "(SELECT COALESCE(max(seq), 0) + 1 FROM thread_events "
        " WHERE thread_id=$1::uuid), 'turn.parked', $3::jsonb)",
        case.thread_id,
        thread["events_epoch"],
        json.dumps(
            {
                "lease_token": queue["lease_token"],
                "reason": "loop_died_after_tool_effect",
                "release_reason": "unresolved_predecessor_tool",
                "retryable": False,
            }
        ),
    )


@pytest.mark.asyncio
async def test_begin_suspended_counts_a_held_tool_park_as_pending_work(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    await park_on_an_unresolved_tool(database, case)
    before = await rows(database, case)

    assert await begin_idle(database, case) == {
        "state": "busy",
        "reason": "pending_work",
    }
    assert await rows(database, case) == before

    # The same park is the one a non-forced End retires (V20's contrast).
    ended = await database.begin_stateless_thread_workspace_retirement(
        case.thread_id, force=False
    )
    assert ended["state"] == "closed"


def test_the_pending_keys_are_the_protocols():
    from shared.session_retirement import (
        CLAIM_RETIREMENT_KEY,
        RESIDENT_RETIREMENT_ACK_KEY,
        SHELL_RETIREMENT_ACK_KEY,
        WORKSPACE_RETIREMENT_PENDING_KEY,
    )

    assert PENDING_KEYS == (
        WORKSPACE_RETIREMENT_PENDING_KEY,
        CLAIM_RETIREMENT_KEY,
        RESIDENT_RETIREMENT_ACK_KEY,
        SHELL_RETIREMENT_ACK_KEY,
    )


# Begin refuses the Session classes the due list never offers for a new
# release, whoever asks (ruling V65), by the columns the due list reads.


async def set_officer_flag(database, case, flag):
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(metadata, "
        "ARRAY['config_override', 'officer'], jsonb_build_object($2::text, true), "
        "true) WHERE id=$1::uuid",
        case.thread_id,
        flag,
    )
    assert metadata(await database.get_thread(case.thread_id))["config_override"][
        "officer"
    ] == {flag: True}


@pytest.mark.asyncio
async def test_begin_suspended_refuses_an_officer_session(database, actor, monkeypatch):
    case = await idle_session(database, actor, monkeypatch)
    await set_officer_flag(database, case, "enabled")
    before = await rows(database, case)

    assert await begin_idle(database, case) == {
        "state": "busy",
        "reason": "not_releasable",
    }

    assert await rows(database, case) == before


@pytest.mark.asyncio
async def test_begin_suspended_refuses_a_conference_session(
    database, actor, monkeypatch
):
    case = await idle_session(database, actor, monkeypatch)
    await set_officer_flag(database, case, "conference")
    before = await rows(database, case)

    assert await begin_idle(database, case) == {
        "state": "busy",
        "reason": "not_releasable",
    }

    assert await rows(database, case) == before


@pytest.mark.asyncio
async def test_a_release_in_flight_is_not_refused_for_the_class_the_session_has_now(
    database, actor, monkeypatch
):
    """Ruling V48: a release that has begun is finished or given back
    whatever the Session's settings say now."""
    case = await idle_session(database, actor, monkeypatch)
    token = (await begin_idle(database, case))["terminal_token"]
    await set_officer_flag(database, case, "enabled")

    again = await begin_idle(database, case)

    assert (again["state"], again["terminal_token"], again["retry"]) == (
        "closed",
        token,
        True,
    )
