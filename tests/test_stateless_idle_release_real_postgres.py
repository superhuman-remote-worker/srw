"""An idle stateless Session is saved and released, and a message brings it back.

The release service runs the stateless retirement protocol with
``disposition="suspended"`` up to the point where the Pod's processes are
stopped, then captures, verifies and settles the Pod itself and finishes the
release. The Session sleeps (``suspended``, its workspace asleep with the
restore marker); a message wakes it and the next ensure restores its files
into a new Pod.

Only the SSH-bearing stages and the snapshot store are fakes, patched exactly
as End's own tests patch them; the protocol, the release, the settle, the
wake and the restore run their production code against the real schema.
Nothing here runs a quiesce or sends a command to a Pod.
"""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timezone
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import asyncpg
import asyncssh
import pytest
from fastapi import HTTPException
from kubernetes.client.exceptions import ApiException

from agent.api import turn_executor as executor_module
from orchestrator.routers import ide as ide_routes
from orchestrator.routers.ide import IdeDependencies
from orchestrator.routers.ssh_access import (
    SshAccessDependencies,
    internal_container_ssh_access,
)
from orchestrator.schemas.session_submissions import (
    RemoveSubmission,
    SubmissionMutation,
)
from orchestrator.schemas.ssh_access import VMGatewayAccessRequest
from orchestrator.services import agent_cloud_mounts
from orchestrator.services import container_idle_release as release_module
from orchestrator.services import ide_access_lease as ide_lease_module
from orchestrator.services import session_workspace_access as session_access
from orchestrator.services import container_provisioner as provisioner_module
from orchestrator.services import stateless_input_admission
from orchestrator.services import stateless_session_retirement as protocol
from orchestrator.services import thread_retirement
from orchestrator.services import thread_workspace_delivery as delivery
from orchestrator.services.cloud_mount_sidecar import (
    PLAN_CONTEXT_KEY,
    PLAN_VERSION,
    plan_fingerprint,
)
from orchestrator.services.container_idle_release import (
    ContainerIdleReleaseService,
    ReleaseOutcome,
)
from orchestrator.services.ide_access_lease import IdeAccessLease
from orchestrator.services.session_attention import (
    IdleReleaseOffers,
    due_idle_release_session_ids,
    due_idle_release_sessions,
)
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.session_runtime_identity import thread_accepts_runtime
from orchestrator.services.session_submissions import mutate_submission
from orchestrator.services.session_workspace_view import session_container_lifecycle
from orchestrator.services.snapshot_service import SnapshotStoreUnreachable
from orchestrator.services.ssh_gateway_vm_access_proof import mint_vm_access_proof
from orchestrator.services.ssh_helpers import EXTRACT_HOME_REMOTE_CMD
from orchestrator.services.stateless_input_admission import (
    StatelessInputDependencies,
    admit_stateless_input,
)
from orchestrator.services.stateless_workspace_scheduler import (
    StatelessWorkspaceEnsureRegistry,
    StatelessWorkspaceScheduleDependencies,
    schedule_stateless_workspace_ensure,
)
from orchestrator.services.thread_projection import redact_thread_metadata
from orchestrator.services.thread_retirement import (
    ThreadRetirementOperations,
    end_thread_flow,
)
from orchestrator.services.workspace_access_leases import (
    acquire_access_lease,
    close_access_lease,
)
from orchestrator.services.workspace_lifecycle import EnsureOutcome
from orchestrator.services.workspace_suspension import _thread_is_vm_tier
from orchestrator.services.workspace_tier_policy import (
    backend_from_override,
    thread_workspace_backend,
)
from shared.run_queue import UNIT_KIND_SESSION_TURN, claim_unit
from shared.runtime.core.workspace_backend import WorkspaceUnavailableError
from tests import _b09_control_seams as control_seams
from tests import test_ide_access_lease as ide_lease_tests
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_workspace_continuation_real_postgres as continuation
from tests.test_non_pinned_workspace_lifecycle_real_postgres import _execute_pre_0195
from tests.test_workspace_pull_failure_real_postgres import (
    NeverPullingCluster,
    _precondition,
)

actor = continuation.actor
database = continuation.database
postgres_url = continuation.postgres_url
metadata = continuation.metadata

CHECKSUM = "a" * 64
PENDING_KEYS = idle_protocol.PENDING_KEYS
# One recorded in-workspace cloud folder (End rebuilds the resident's identity
# from this record, without a secret).
DELIVERED_MOUNTS = [
    {"mount_id": "folder-1", "workspace_name": "acme_launch", "access": "read_write"}
]


class Snapshots:
    """The snapshot store: the capture writes the Session's snapshot record."""

    def __init__(self, database):
        self.database = database
        self.is_available = True
        self.capture_answers: list[bool] = []
        self.during_capture = None
        self.capture_vm_snapshot = AsyncMock(side_effect=self._capture)
        self.verify_snapshot = AsyncMock(return_value=(True, "ok"))
        self.get_manifest = AsyncMock(return_value=None)

    async def _capture(self, job_id, ssh_host, ssh_port, **kwargs):
        # As the real one: the authority is asked before anything is read.
        authority = kwargs.get("capture_authority")
        if authority is not None and not await authority():
            return False
        if self.during_capture is not None:
            await self.during_capture()
        answer = self.capture_answers.pop(0) if self.capture_answers else True
        if answer:
            await self.database.merge_thread_snapshot_context(
                job_id, {"status": "available", "checksum_sha256": CHECKSUM}
            )
        return answer


def watch_process_stage(database, case, monkeypatch, *, fail_first=False):
    """Replace the resident stage's remote function; record what it saw.

    Each call records whether the row's marker had its process stage marked
    at that moment, and the cloud-folder input the stage was given.
    """
    calls = []

    async def residents(thread, *, terminal_token, cloud_mount_cfg=None, **_):
        marker = metadata(await database.get_thread(case.thread_id))[
            "_stateless_claim_retirement"
        ]
        calls.append(
            SimpleNamespace(
                marked=marker.get("process_stage_started"),
                cloud_mount_cfg=cloud_mount_cfg,
            )
        )
        if fail_first and len(calls) == 1:
            raise protocol.ShellRetirementUnavailable("residents did not stop")
        return protocol.ResidentRetirementProof(
            authority=protocol.resolve_shell_retirement_authority(
                thread, terminal_token=terminal_token
            )
        )

    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", residents)
    return calls


def watch_pod_deletes(case, monkeypatch):
    """The UID precondition of every Pod delete the cluster receives."""
    deletes = []
    delete = case.cluster.delete_namespaced_pod

    def recording(*, name, body=None, **kwargs):
        deletes.append(_precondition(body))
        return delete(name=name, body=body, **kwargs)

    monkeypatch.setattr(case.cluster, "delete_namespaced_pod", recording)
    return deletes


def counting(monkeypatch, target, name):
    """Count the awaited calls of ``target.name`` and pass each one through."""
    calls = []
    original = getattr(target, name)

    async def counted(*args, **kwargs):
        calls.append((args, kwargs))
        return await original(*args, **kwargs)

    monkeypatch.setattr(target, name, counted)
    return calls


async def idle_case(
    database, actor, monkeypatch, *, fail_first=False, pvc_enabled: bool = False
):
    """A ready Session that has waited an hour, and its release. Its home is on
    a volume claim (``pvc_enabled``) or in an emptyDir."""
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    case = await idle_protocol.idle_session(
        database, actor, monkeypatch, pvc_enabled=pvc_enabled
    )
    # The fixture's models are not in this test's registry; the model check
    # is not what these tests are about.
    monkeypatch.setattr(
        stateless_input_admission,
        "refuse_unavailable_session_models",
        AsyncMock(return_value=None),
    )
    case.release_snapshots = Snapshots(database)
    case.provisioner._snapshot_service = case.release_snapshots
    case.process_stage = watch_process_stage(
        database, case, monkeypatch, fail_first=fail_first
    )
    case.pod_deletes = watch_pod_deletes(case, monkeypatch)
    case.pod_ip = case.cluster.objects["pod"].status.pod_ip
    case.service = ContainerIdleReleaseService(
        db=database,
        provisioner=case.provisioner,
        snapshot_service=case.release_snapshots,
        suspension=case.suspension,
        session_retirement=lambda: ThreadRetirementOperations(case.dependencies),
    )
    return case


async def with_a_cloud_folder(database, case):
    """The Session's workspace was given one cloud folder; the protocol builds
    its cloud-folder input with the production builder."""
    await database.execute(
        "UPDATE threads SET metadata = metadata || jsonb_build_object("
        "'cloud_mount_delivered', jsonb_build_object('version', 1, 'mounts', $2::jsonb))"
        " WHERE id=$1::uuid",
        case.thread_id,
        json.dumps(DELIVERED_MOUNTS),
    )
    cloud = agent_cloud_mounts.AgentCloudMountDependencies(
        store=database,
        cloud_router=SimpleNamespace(),
        cloud_tasks=SimpleNamespace(protected_engage_get=lambda _key: None),
        is_protected_cloud_mode_enabled=lambda: False,
        cloud_workspace_driver=lambda: "rclone_mount",
        slugify_mount_name=str.lower,
    )
    case.dependencies = replace(
        case.dependencies,
        build_agent_cloud_mount=partial(
            agent_cloud_mounts._build_agent_cloud_mount, dependencies=cloud
        ),
    )


async def with_a_folder_of_the_sidecars(database, case, *, access):
    """The Session's Pod was created with one cloud folder in its sidecars."""
    body = {
        "version": PLAN_VERSION,
        "delivery": "sidecar",
        "mounts": [{"mount_id": "folder-1", "name": "acme_launch", "access": access}],
        "excluded": [],
        "drain_seconds": 30,
        "protected": False,
    }
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(metadata, "
        "ARRAY['workspace_container', $2::text], $3::jsonb) WHERE id=$1::uuid",
        case.thread_id,
        PLAN_CONTEXT_KEY,
        json.dumps(
            {
                **body,
                "fingerprint": plan_fingerprint(body),
                "runtime_incarnation": case.pod_uid,
            }
        ),
    )


def answer_uploads(monkeypatch, *answers):
    """The workspace's answers to the read-only question for uploads, one per
    question: "done", "pending", or "none" (it does not answer)."""
    asked = []
    left = list(answers)

    class Workspace:
        def resolve_home_path(self, relative_path):
            return f"/home/agent-host/{relative_path}"

        def exec_command(self, command, timeout=30):
            asked.append(command)
            answer = left.pop(0)
            if answer == "none":
                raise WorkspaceUnavailableError("no route to host")
            return {
                "done": "__SRW_RCLONE_MOUNT_OK__\n",
                "pending": "__SRW_UPLOADS_PENDING__\n",
            }[answer]

        def retire(self):
            pass

    monkeypatch.setattr(protocol, "_workspace_backend", lambda _authority: Workspace())
    return asked


async def admit(database, case, content="hello again"):
    return await admit_stateless_input(
        await database.get_thread(case.thread_id),
        content,
        dependencies=StatelessInputDependencies(
            store=database, schedule_stateless_workspace_ensure=lambda _thread: None
        ),
    )


async def queue_state(database, case):
    return await database.fetchval(
        "SELECT state FROM run_queue WHERE unit_id=$1::uuid", case.thread_id
    )


def assert_no_pending_release(state):
    for key in PENDING_KEYS + ("idle_release",):
        assert key not in state


@pytest.mark.asyncio
async def test_release_then_message_restores_the_session(database, actor, monkeypatch):
    case = await idle_case(database, actor, monkeypatch)
    await with_a_cloud_folder(database, case)
    asked = answer_uploads(monkeypatch, "done")

    outcome = await case.service.release_session(case.thread_id)

    assert outcome == ReleaseOutcome("released", "ok")
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "suspended"
    assert thread["awaiting_user_since"] == case.awaiting_user_since
    state = metadata(thread)
    asleep = state["workspace_container"]
    assert asleep["status"] == "suspended"
    assert asleep["_snapshot_restore_required"] is True
    assert asleep["_runtime_incarnation"] == case.pod_uid
    assert asleep["suspended_at"]
    assert isinstance(
        await case.provisioner.get_settled_workspace_suspension(
            case.owner, expected_runtime_incarnation=case.pod_uid
        ),
        dict,
    )
    assert_no_pending_release(state)
    assert "_stateless_workspace_retirement_settled" not in state
    record = state["last_idle_release"]
    assert (record["outcome"], record["reason"]) == ("released", "ok")
    assert set(record["durations_ms"]) == {"quiesce", "capture", "verify", "settle"}
    # Exactly one Pod delete, preconditioned on the released Pod's UID.
    assert case.pod_deletes == [case.pod_uid]
    assert "pod" not in case.cluster.objects
    # The capture read the attested Pod, strictly, into the Session's prefix.
    case.release_snapshots.capture_vm_snapshot.assert_awaited_once()
    capture = case.release_snapshots.capture_vm_snapshot.await_args.kwargs
    assert capture["job_id"] == case.thread_id
    assert capture["ssh_host"] == case.pod_ip
    assert capture["source_type"] == "pod"
    assert capture["entity_type"] == "threads"
    assert capture["strict_terminal"] is True
    assert capture["expected_host_key_fingerprint"] == continuation.FINGERPRINT
    case.release_snapshots.verify_snapshot.assert_awaited_once_with(
        case.thread_id,
        entity_type="threads",
        deep=True,
        expected_checksum_sha256=CHECKSUM,
    )
    # The process stage ran once, after its mark, with the cloud folder the
    # workspace was given (End's sidecar flush and strict drain need it).
    (stage,) = case.process_stage
    assert stage.marked is True
    assert stage.cloud_mount_cfg is not None
    assert stage.cloud_mount_cfg["mounts"] == DELIVERED_MOUNTS
    assert len(asked) == 1

    # A message wakes the Session; the ensure restores its files.
    await admit(database, case)
    assert (await database.get_thread(case.thread_id))["status"] == "created"
    assert await queue_state(database, case) == "queued"
    passes = await end_resume.ensure_passes(case, database)

    assert passes[-1].outcome == EnsureOutcome.READY
    case.suspension._extract_snapshot.assert_awaited_once()
    extract = case.suspension._extract_snapshot.await_args
    assert extract.args[0] == case.thread_id
    assert extract.kwargs["entity_type"] == "threads"
    assert extract.kwargs["remote_cmd"] == EXTRACT_HOME_REMOTE_CMD
    assert extract.kwargs["require_pipefail"] is True
    woken = metadata(await database.get_thread(case.thread_id))
    workspace = woken["workspace_container"]
    new_pod = case.cluster.objects["pod"].metadata.uid
    assert workspace["status"] == "ready"
    assert workspace.get("_snapshot_restore_required") is not True
    assert workspace["_runtime_incarnation"] == new_pod
    assert new_pod != case.pod_uid
    # The restore rewrote the binding for the new Pod (its host key comes from
    # the same attestation; every fake Pod has the same key).
    assert woken["_workspace_binding"]["backing_id"].endswith(f":{new_pod}")
    assert case.cluster.pod_create_calls == 2
    assert all(entry.pods_created - 1 == entry.extracts for entry in passes)
    # The message is still waiting for its turn.
    assert await queue_state(database, case) == "queued"


@pytest.mark.asyncio
async def test_failed_capture_keeps_the_pod_and_retries(database, actor, monkeypatch):
    case = await idle_case(database, actor, monkeypatch)
    case.release_snapshots.capture_answers = [False]
    attested = []
    pod_attests = case.service._pod_attests

    def counting_pod_attests(thread_id):
        attests = pod_attests(thread_id)

        async def counted():
            attested.append(thread_id)
            return await attests()

        return counted

    monkeypatch.setattr(case.service, "_pod_attests", counting_pod_attests)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "capture_failed"
    )
    assert attested == [case.thread_id]
    # Asked before the mark, and once more by the failed pass's count (whether
    # the store was the cause).
    assert case.release_snapshots.get_manifest.await_count == 2

    assert case.pod_deletes == []
    assert case.cluster.objects["pod"].metadata.uid == case.pod_uid
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "suspended"
    state = metadata(thread)
    assert state["_stateless_workspace_retirement_pending"] is True
    assert state["_stateless_claim_retirement"]["process_stage_started"] is True
    assert state["workspace_container"]["status"] == "retiring_process_zero"
    record = state["last_idle_release"]
    assert (record["outcome"], record["reason"]) == ("abandoned", "capture_failed")

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    # The retry did not stop the processes again: the acknowledgement skips it.
    assert len(case.process_stage) == 1
    # Past its mark, the release asks neither the store nor the Pod check again.
    assert attested == [case.thread_id]
    assert case.release_snapshots.get_manifest.await_count == 2
    assert case.release_snapshots.capture_vm_snapshot.await_count == 2
    assert case.pod_deletes == [case.pod_uid]
    assert (
        metadata(await database.get_thread(case.thread_id))["last_idle_release"][
            "outcome"
        ]
        == "released"
    )


@pytest.mark.asyncio
async def test_failed_verify_keeps_the_pod(database, actor, monkeypatch):
    case = await idle_case(database, actor, monkeypatch)
    case.release_snapshots.verify_snapshot.return_value = (False, "x")

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "verify_failed"
    )

    assert case.pod_deletes == []
    assert case.cluster.objects["pod"].metadata.uid == case.pod_uid
    state = metadata(await database.get_thread(case.thread_id))
    assert state["_stateless_workspace_retirement_pending"] is True
    assert state["last_idle_release"]["reason"] == "verify_failed"


@pytest.mark.asyncio
async def test_a_store_that_does_not_answer_cancels_the_release_before_the_process_stage(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    case.release_snapshots.get_manifest.side_effect = SnapshotStoreUnreachable("down")

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "store_unreachable"
    )

    case.release_snapshots.get_manifest.assert_awaited_once_with(
        case.thread_id,
        entity_type="threads",
        raise_unreachable=True,
        store_check=True,
    )
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    assert thread["awaiting_user_since"] == case.awaiting_user_since
    state = metadata(thread)
    assert_no_pending_release(state)
    record = state["last_idle_release"]
    assert record == {
        "release_id": record["release_id"],
        "outcome": "cancelled",
        "reason": "store_unreachable",
        "finished_at": record["finished_at"],
        "durations_ms": {},
    }
    assert case.process_stage == []
    case.release_snapshots.capture_vm_snapshot.assert_not_awaited()
    assert state["workspace_container"]["status"] == "ready"
    assert case.pod_deletes == []
    # The Session serves on: a message is admitted and queued.
    await admit(database, case)
    assert await queue_state(database, case) == "queued"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer,reason",
    [("pending", "uploads_pending"), ("none", "uploads_unanswered")],
)
async def test_files_still_uploading_cancel_the_release_before_the_process_stage(
    database, actor, monkeypatch, answer, reason
):
    case = await idle_case(database, actor, monkeypatch)
    await with_a_cloud_folder(database, case)
    asked = answer_uploads(monkeypatch, answer, "done")
    count = AsyncMock(wraps=database.count_stateless_thread_idle_release_failure)
    monkeypatch.setattr(database, "count_stateless_thread_idle_release_failure", count)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", reason
    )

    assert len(asked) == 1
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    assert thread["awaiting_user_since"] == case.awaiting_user_since
    state = metadata(thread)
    assert_no_pending_release(state)
    record = state["last_idle_release"]
    assert (record["outcome"], record["reason"]) == ("cancelled", reason)
    assert redact_thread_metadata(thread)["container_lifecycle"] is None
    count.assert_not_awaited()
    assert case.process_stage == []
    case.release_snapshots.capture_vm_snapshot.assert_not_awaited()
    assert state["workspace_container"]["status"] == "ready"
    assert case.pod_deletes == []
    # It is offered again, and falls asleep once the uploads are done.
    assert case.thread_id in await due(database, limit=10)
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )


@pytest.mark.asyncio
async def test_a_message_is_admitted_after_uploads_kept_the_session_awake(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    await with_a_cloud_folder(database, case)
    answer_uploads(monkeypatch, "pending")
    await case.service.release_session(case.thread_id)

    await admit(database, case)

    assert await queue_state(database, case) == "queued"


@pytest.mark.asyncio
async def test_a_write_after_the_question_is_refused_past_the_mark(
    database, actor, monkeypatch
):
    """The question answered "done", then the agent's shell wrote a file: the
    strict check past the mark refuses as before, and the next pass finishes
    without asking again."""
    case = await idle_case(database, actor, monkeypatch, fail_first=True)
    await with_a_cloud_folder(database, case)
    asked = answer_uploads(monkeypatch, "done")

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "protocol_stage"
    )
    state = metadata(await database.get_thread(case.thread_id))
    assert state["_stateless_claim_retirement"]["process_stage_started"] is True
    assert case.pod_deletes == []

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    assert len(asked) == 1


@pytest.mark.asyncio
async def test_a_session_without_a_cloud_folder_falls_asleep_unasked(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    asked = answer_uploads(monkeypatch)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    assert asked == []


@pytest.mark.asyncio
async def test_a_live_or_recent_access_skips_the_release(database, actor, monkeypatch):
    case = await idle_case(database, actor, monkeypatch)
    lease = await acquire_access_lease(
        database,
        owner_kind="thread",
        owner_id=case.thread_id,
        access_kind="ssh",
        holder="gateway",
        runtime_incarnation=None,
    )
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "access_lease"
    )
    await close_access_lease(database, lease)
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "warm"
    )
    assert (await database.get_thread(case.thread_id))["status"] == "awaiting_user"
    assert case.process_stage == []

    # Closed longer ago than the wait (15 minutes by default).
    await database.execute(
        "UPDATE workspace_access_leases "
        "SET closed_at = clock_timestamp() - interval '20 minutes' WHERE id=$1::uuid",
        lease,
    )
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )


@pytest.mark.asyncio
async def test_live_subagents_skip_the_release(database, actor, monkeypatch):
    case = await idle_case(database, actor, monkeypatch)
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

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "subagents"
    )

    assert (
        dict(await database.fetchrow("SELECT * FROM threads WHERE id=$1", child))
        == child_before
    )
    assert (await database.get_thread(case.thread_id))["status"] == "awaiting_user"
    assert case.process_stage == []


async def add_paused_follow_up(database, case, actor, *, state="paused"):
    """A follow-up that waits for its person's Resume, as an interrupted turn
    leaves it, or in another ``state``. Returns its id."""
    return await database.fetchval(
        "INSERT INTO thread_submissions (thread_id, actor_id, request_id, action, "
        "content, conversation_revision, state) "
        "VALUES ($1::uuid, $2, $3, 'queue', 'and then this', 0, $4) "
        "RETURNING id",
        case.thread_id,
        actor["id"],
        uuid4(),
        state,
    )


async def resume_follow_ups(database, case, actor):
    """The queue's own Resume."""
    return await mutate_submission(
        database,
        UUID(case.thread_id),
        dict(actor),
        "queue",
        SubmissionMutation(request_id=uuid4(), expected_conversation_revision=0),
    )


async def discard_follow_up(database, case, actor, follow_up):
    """The queue's own Discard (Remove) of one follow-up."""
    return await mutate_submission(
        database,
        UUID(case.thread_id),
        dict(actor),
        "queue",
        RemoveSubmission(
            request_id=uuid4(),
            expected_conversation_revision=0,
            expected_version=await database.fetchval(
                "SELECT version FROM thread_submissions WHERE id=$1", follow_up
            ),
        ),
        follow_up,
    )


async def assert_message_refused_for_follow_ups(database, case):
    with pytest.raises(HTTPException) as refused:
        await admit(database, case)
    assert refused.value.status_code == 409
    assert refused.value.detail == {"code": "follow_ups_pending"}


@pytest.mark.asyncio
async def test_a_session_with_paused_follow_ups_is_never_put_to_sleep(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    assert await due(database, limit=10) == [case.thread_id]
    follow_up = await add_paused_follow_up(database, case, actor)

    assert await due(database, limit=10) == []
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "follow_ups"
    )

    assert (await database.get_thread(case.thread_id))["status"] == "awaiting_user"
    assert case.process_stage == []
    # Awake, its person has a way on: not a new message, but Resume.
    await assert_message_refused_for_follow_ups(database, case)
    assert (await resume_follow_ups(database, case, actor))["accepted"] is True
    assert (
        await database.fetchval(
            "SELECT state FROM thread_submissions WHERE id=$1", follow_up
        )
        == "waiting"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["review", "uncertain"])
async def test_a_follow_up_that_needs_a_look_holds_a_session_until_it_is_discarded(
    database, actor, monkeypatch, state
):
    case = await idle_case(database, actor, monkeypatch)
    follow_up = await add_paused_follow_up(database, case, actor, state=state)

    assert await due(database, limit=10) == []
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "follow_ups"
    )
    assert (await database.get_thread(case.thread_id))["status"] == "awaiting_user"

    assert (await discard_follow_up(database, case, actor, follow_up))["accepted"]
    assert await due(database, limit=10) == [case.thread_id]
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )


@pytest.mark.asyncio
async def test_asleep_with_paused_follow_ups_is_the_dead_end(
    database, actor, monkeypatch
):
    """Why such a Session is kept awake: asleep, it refuses the message that
    would wake it and the Resume of its follow-ups. The one way out through the
    chat is to discard them."""
    case = await asleep_session(database, actor, monkeypatch)
    follow_up = await add_paused_follow_up(database, case, actor)

    await assert_message_refused_for_follow_ups(database, case)
    with pytest.raises(HTTPException) as refused:
        await resume_follow_ups(database, case, actor)
    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "queue_unavailable"
    assert (await database.get_thread(case.thread_id))["status"] == "suspended"

    assert (await discard_follow_up(database, case, actor, follow_up))["accepted"]
    await admit(database, case)
    assert (await database.get_thread(case.thread_id))["status"] == "created"
    passes = await end_resume.ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY


@pytest.mark.asyncio
async def test_follow_ups_take_a_session_off_the_due_list_only_before_its_release(
    database, actor, monkeypatch
):
    """Such a Session takes no turn from another one. A release that has begun
    is finished whatever waits."""
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    waits = await waited(database, await plain_session(database, actor, monkeypatch), 3)
    other = await waited(database, await plain_session(database, actor, monkeypatch), 2)
    begun = await plain_session(database, actor, monkeypatch)
    assert (await idle_protocol.begin_idle(database, begun))["state"] == "closed"
    follow_up = await add_paused_follow_up(database, waits, actor)
    await add_paused_follow_up(database, begun, actor)

    assert await due(database, limit=2) == [begun.thread_id, other.thread_id]

    # A follow-up that its person removed holds nothing.
    await database.execute(
        "UPDATE thread_submissions SET state='removed' WHERE id=$1", follow_up
    )
    assert await due(database, limit=2) == [begun.thread_id, waits.thread_id]


async def plain_session(database, actor, monkeypatch, **attempt):
    """A ready Session that has waited an hour, without the release's wiring."""
    case = await continuation.workspace_attempt(
        database,
        actor,
        monkeypatch,
        first_wait="ready",
        pvc_enabled=attempt.pop("pvc_enabled", False),
    )
    await database.execute(
        "INSERT INTO run_queue(unit_id,unit_kind,state,lease_token) "
        "VALUES($1::uuid,'session_turn','done',2)",
        case.thread_id,
    )
    return await idle_protocol.wait_for_person(database, case)


async def set_override(database, case, path, value):
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(metadata, $2::text[], $3::jsonb, true) "
        "WHERE id=$1::uuid",
        case.thread_id,
        path,
        json.dumps(value),
    )


@pytest.mark.asyncio
async def test_pinned_officer_and_never_auto_suspend_sessions_are_never_selected(
    database, actor, monkeypatch
):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    plain = await plain_session(database, actor, monkeypatch)

    officer = await plain_session(database, actor, monkeypatch)
    await set_override(
        database, officer, ["config_override", "officer"], {"enabled": True}
    )
    conference = await plain_session(database, actor, monkeypatch)
    await set_override(
        database, conference, ["config_override", "officer"], {"conference": True}
    )
    never = await plain_session(database, actor, monkeypatch)
    await set_override(
        database, never, ["config_override", "headless"], {"attention_sleep_minutes": 0}
    )
    other_user = await database.fetchrow(
        "INSERT INTO users(display_name,is_approved,is_admin,settings) "
        "VALUES('Never auto-suspend',TRUE,TRUE,"
        '\'{"persistent_agent": {"headless_attention_sleep_minutes": 0}}\'::jsonb) '
        "RETURNING id"
    )
    never_by_user = await plain_session(database, actor, monkeypatch)
    await database.execute(
        "UPDATE threads SET user_id=$2 WHERE id=$1::uuid",
        never_by_user.thread_id,
        other_user["id"],
    )
    recent = await plain_session(database, actor, monkeypatch)
    await database.execute(
        "UPDATE threads SET awaiting_user_since = now() - interval '1 minute' "
        "WHERE id=$1::uuid",
        recent.thread_id,
    )
    # No production writer leaves a ready workspace with the restore marker on
    # a waiting Session, and the schema refuses that raw write: the Session
    # with the marker is an asleep one set back to awaiting_user. Its status
    # clause excludes it as well, so the marker clause is not isolated here.
    asleep = await idle_case(database, actor, monkeypatch)
    assert await asleep.service.release_session(asleep.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    await database.execute(
        "UPDATE threads SET status='awaiting_user', "
        "awaiting_user_since = now() - interval '1 hour' WHERE id=$1::uuid",
        asleep.thread_id,
    )
    assert (
        metadata(await database.get_thread(asleep.thread_id))["workspace_container"][
            "_snapshot_restore_required"
        ]
        is True
    )
    # A release whose capture failed is retried before any new release.
    retry = await plain_session(database, actor, monkeypatch)
    assert (await idle_protocol.begin_idle(database, retry))["state"] == "closed"
    # A pinned Session that would otherwise qualify (the schema's workspace
    # authority trigger does not apply to the pinned lane).
    pinned_id = await database.create_thread(
        user_id=str(actor["id"]),
        datasource_ids=[],
        execution_lane="pinned",
        initial_metadata={
            "workspace_container": {"status": "ready", "provisioner": "k8s"},
            "_workspace_binding": {"backing_id": f"k8s-pod:agent-workspaces:{uuid4()}"},
        },
    )
    await database.execute(
        "UPDATE threads SET status='awaiting_user', "
        "awaiting_user_since = now() - interval '1 hour' WHERE id=$1::uuid",
        pinned_id,
    )

    async with database.acquire() as conn:
        due = await due_idle_release_session_ids(
            conn, wait_seconds=900, default_attention_minutes=60, limit=50
        )

    assert due == [retry.thread_id, plain.thread_id]
    async with database.acquire() as conn:
        assert await due_idle_release_session_ids(
            conn, wait_seconds=900, default_attention_minutes=60, limit=1
        ) == [retry.thread_id]


@pytest.mark.asyncio
async def test_a_session_on_a_volume_is_selected_like_any_other(
    database, actor, monkeypatch
):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    volume = await plain_session(database, actor, monkeypatch, pvc_enabled=True)
    assert metadata(volume.before)["_workspace_binding"]["backing_id"] == (
        f"k8s-pvc:agent-workspaces:{volume.pvc_uid}"
    )

    assert await due(database, limit=10) == [volume.thread_id]


async def waited(database, case, hours):
    await database.execute(
        "UPDATE threads SET awaiting_user_since = now() - make_interval(hours => $2) "
        "WHERE id=$1::uuid",
        case.thread_id,
        hours,
    )
    return case


async def due(database, *, limit, offered=(), begin_new=True):
    async with database.acquire() as conn:
        return await due_idle_release_session_ids(
            conn,
            wait_seconds=900,
            default_attention_minutes=60,
            limit=limit,
            offered=offered,
            begin_new=begin_new,
        )


@pytest.mark.asyncio
async def test_due_list_order_by_lets_every_session_take_a_turn(
    database, actor, monkeypatch
):
    """Five due Sessions that are never released, two per pass: the ORDER BY
    offers each once before any twice, whatever their age."""
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    sessions = [
        await waited(database, await plain_session(database, actor, monkeypatch), hours)
        for hours in (5, 4, 3, 2, 1)
    ]
    oldest_first = [case.thread_id for case in sessions]
    offers = IdleReleaseOffers()
    passes = []
    for _ in range(3):
        ids = await due(database, limit=2, offered=offers.ordered())
        for thread_id in ids:
            offers.offered(thread_id)
        passes.append(ids)

    assert passes == [
        oldest_first[0:2],
        oldest_first[2:4],
        [oldest_first[4], oldest_first[0]],
    ]
    # Without the rotation the two oldest would be offered on every pass.
    assert await due(database, limit=2) == oldest_first[0:2]


@pytest.mark.asyncio
async def test_due_list_offers_a_pending_release_on_every_pass(
    database, actor, monkeypatch
):
    """A release that has begun is retried on every pass: it comes before
    every candidate for a new release, even one never offered."""
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    older = await waited(database, await plain_session(database, actor, monkeypatch), 3)
    newer = await waited(database, await plain_session(database, actor, monkeypatch), 2)
    retry = await plain_session(database, actor, monkeypatch)
    assert (await idle_protocol.begin_idle(database, retry))["state"] == "closed"
    ids = [retry.thread_id, older.thread_id, newer.thread_id]

    # Nothing offered yet: the pending release first, then the oldest wait.
    assert await due(database, limit=10) == ids
    # Offered before, the pending release still comes first; the candidates
    # for a new release take turns behind it.
    assert await due(database, limit=10, offered=[retry.thread_id]) == ids
    assert await due(
        database, limit=10, offered=[older.thread_id, retry.thread_id]
    ) == [retry.thread_id, newer.thread_id, older.thread_id]
    assert await due(database, limit=1, offered=[retry.thread_id]) == [retry.thread_id]
    # An offered id that is no longer due changes nothing.
    assert await due(database, limit=10, offered=[str(uuid4())]) == ids
    # The rows say which are pending releases.
    from orchestrator.services.session_attention import due_idle_release_sessions

    async with database.acquire() as conn:
        assert await due_idle_release_sessions(
            conn, wait_seconds=900, default_attention_minutes=60, limit=10
        ) == [
            (retry.thread_id, True),
            (older.thread_id, False),
            (newer.thread_id, False),
        ]


@pytest.mark.asyncio
async def test_due_list_begins_no_new_release_while_pending_ones_fill_the_limit(
    database, actor, monkeypatch
):
    """The mark cannot be undone, so releases in flight stay bounded: while
    they fill the limit, no candidate for a new release is offered."""
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    waiting = [
        await waited(database, await plain_session(database, actor, monkeypatch), hours)
        for hours in (5, 4, 3)
    ]
    pending = []
    for _ in range(2):
        case = await plain_session(database, actor, monkeypatch)
        assert (await idle_protocol.begin_idle(database, case))["state"] == "closed"
        pending.append(case.thread_id)
    offers = IdleReleaseOffers()
    passes = []
    for _ in range(3):
        ids = await due(database, limit=2, offered=offers.ordered())
        for thread_id in ids:
            offers.offered(thread_id)
        passes.append(ids)

    assert all(sorted(ids) == sorted(pending) for ids in passes)
    # With a slot left, a new release is begun again.
    assert (await due(database, limit=3, offered=offers.ordered()))[2] == (
        waiting[0].thread_id
    )


@pytest.mark.asyncio
async def test_exact_absent_with_a_settled_suspension_arms_the_restore(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    arm = case.provisioner.prepare_stateless_workspace_restore_after_release

    # Still asleep: only a message or an SSH connection wakes it.
    before = await idle_protocol.rows(database, case)
    assert await arm(case.owner, expected_runtime_incarnation=case.pod_uid) is None
    assert await idle_protocol.rows(database, case) == before

    await admit(database, case)
    woken = await idle_protocol.rows(database, case)
    # A UID whose suspension was never settled arms nothing.
    assert await arm(case.owner, expected_runtime_incarnation=str(uuid4())) is None
    assert await idle_protocol.rows(database, case) == woken

    generation = await arm(case.owner, expected_runtime_incarnation=case.pod_uid)

    thread = await database.get_thread(case.thread_id)
    assert generation == str(thread["runtime_generation"])
    creation = metadata(thread)["workspace_container"]["_runtime_creation"]
    assert creation == {
        "generation": generation,
        "mode": "restore",
        "attempted": False,
        "replaces_uid": case.pod_uid,
    }


@pytest.mark.asyncio
async def test_a_release_cut_off_between_settle_and_finish_is_finished_by_the_next_pass(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    # The state an orchestrator restart leaves after the settle, built with the
    # production writers: the release's process stage, then its settle.
    token = (await idle_protocol.begin_idle(database, case))["terminal_token"]
    await idle_protocol.stop_processes(database, case, token)
    assert await idle_protocol.settle_asleep(case)
    assert "pod" not in case.cluster.objects
    pods_created = case.cluster.pod_create_calls
    identity = counting(
        monkeypatch, case.provisioner, "capture_terminal_workspace_identity"
    )
    settles = counting(monkeypatch, case.suspension, "settle_container_suspension")

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )

    state = metadata(await database.get_thread(case.thread_id))
    assert_no_pending_release(state)
    assert state["last_idle_release"]["outcome"] == "released"
    assert state["workspace_container"]["status"] == "suspended"
    assert state["workspace_container"]["_snapshot_restore_required"] is True
    assert (await database.get_thread(case.thread_id))["status"] == "suspended"
    assert case.cluster.pod_create_calls == pods_created
    case.suspension._extract_snapshot.assert_not_awaited()
    case.release_snapshots.capture_vm_snapshot.assert_not_awaited()
    case.release_snapshots.verify_snapshot.assert_not_awaited()
    assert identity == [] and settles == []
    assert case.process_stage == []


@pytest.mark.asyncio
async def test_a_release_taken_over_before_its_settle_stops(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)

    async def delete_takes_over():
        closure = await database.begin_stateless_thread_workspace_retirement(
            case.thread_id, force=True, permanent=True
        )
        assert closure["state"] == "closed" and closure["permanent"] is True

    case.release_snapshots.during_capture = delete_takes_over
    settles = counting(monkeypatch, case.suspension, "settle_container_suspension")

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "taken_over"
    )

    assert settles == []
    assert case.pod_deletes == []
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "ended"
    state = metadata(thread)
    assert state["_stateless_claim_retirement"]["disposition"] == "ended"
    assert state["_stateless_claim_retirement"]["permanent"] is True
    # The takeover's record stands; the release wrote nothing over it.
    assert state["last_idle_release"]["outcome"] == "ended"
    assert state["last_idle_release"]["reason"] == "delete"


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["first_pass", "retry_after_a_failed_process_stage"])
async def test_the_process_stage_never_runs_without_the_mark(
    database, actor, monkeypatch, path
):
    case = await idle_case(
        database,
        actor,
        monkeypatch,
        fail_first=path == "retry_after_a_failed_process_stage",
    )

    outcome = await case.service.release_session(case.thread_id)

    if path == "retry_after_a_failed_process_stage":
        assert outcome == ReleaseOutcome("abandoned", "protocol_stage")
        state = metadata(await database.get_thread(case.thread_id))
        assert state["_stateless_claim_retirement"]["process_stage_started"] is True
        assert state["last_idle_release"]["reason"] == "protocol_stage"
        assert case.pod_deletes == []
        # Asked before the mark, and once more by the failed pass's count.
        assert case.release_snapshots.get_manifest.await_count == 2
        outcome = await case.service.release_session(case.thread_id)
        # The retry neither asked the store again nor marked again.
        assert case.release_snapshots.get_manifest.await_count == 2
    assert outcome == ReleaseOutcome("released", "ok")
    expected_calls = 2 if path == "retry_after_a_failed_process_stage" else 1
    assert len(case.process_stage) == expected_calls
    assert all(call.marked is True for call in case.process_stage)


@pytest.mark.asyncio
async def test_a_store_that_does_not_answer_never_reaches_the_mark(
    database, actor, monkeypatch
):
    """End takes the release over between the store check and the cancel: the
    cancel is refused, and the pass ends there; it never marks."""
    case = await idle_case(database, actor, monkeypatch)
    marks = counting(
        monkeypatch, database, "mark_stateless_thread_idle_release_process_stage"
    )

    async def end_takes_over_then_the_store_is_down(*_args, **_kwargs):
        closure = await database.begin_stateless_thread_workspace_retirement(
            case.thread_id, force=False, permanent=False
        )
        assert closure["state"] == "closed"
        raise SnapshotStoreUnreachable("down")

    case.release_snapshots.get_manifest.side_effect = (
        end_takes_over_then_the_store_is_down
    )

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "taken_over"
    )

    assert marks == []
    assert case.process_stage == []
    case.release_snapshots.capture_vm_snapshot.assert_not_awaited()
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "ended"
    state = metadata(thread)
    assert state["_stateless_claim_retirement"]["disposition"] == "ended"
    assert state["last_idle_release"]["outcome"] == "ended"
    assert case.pod_deletes == []


# --- Rule (i): before the mark, the Pod is the exact live one ----------------


def _pod(case):
    return case.cluster.objects["pod"]


def _terminated():
    return SimpleNamespace(
        waiting=None,
        running=None,
        terminated=SimpleNamespace(exit_code=137, reason="Evicted", started_at=None),
    )


def pod_died(case, how):
    """The Session's Pod while the Session waited, as Kubernetes shows it."""
    if how == "terminal":
        # Evicted: Failed, every container terminated; the finalizer keeps
        # the object. Its containers as the Kubernetes client gives them
        # (objects, as the fake cluster's own delete converts them).
        pod = _pod(case)
        pod.spec.containers = [
            SimpleNamespace(**container) if isinstance(container, dict) else container
            for container in pod.spec.containers
        ]
        pod.status.phase = "Failed"
        for status in pod.status.container_statuses:
            status.ready = False
            status.state = _terminated()
    elif how == "absent":
        # The object is gone without a receipt.
        del case.cluster.objects["pod"]
    elif how == "other_uid":
        _pod(case).metadata.uid = str(uuid4())
    elif how == "terminating":
        # Deleted by someone, its containers still running.
        _pod(case).metadata.deletion_timestamp = datetime.now(timezone.utc)
    elif how == "not_ready":
        # Running, but the workspace container is not ready (sshd died).
        for status in _pod(case).status.container_statuses:
            status.ready = False
    else:  # pragma: no cover
        raise AssertionError(how)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "how", ["terminal", "absent", "other_uid", "terminating", "not_ready"]
)
async def test_a_pod_that_died_while_idle_is_not_released(
    database, actor, monkeypatch, how
):
    case = await idle_case(database, actor, monkeypatch)
    lease_id = await idle_protocol.issue_connector_lease(database, case)
    marks = counting(
        monkeypatch, database, "mark_stateless_thread_idle_release_process_stage"
    )
    pod_died(case, how)
    thread_before, queue_before = await idle_protocol.rows(database, case)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "pod_not_live"
    )

    assert case.process_stage == [] and marks == []
    assert await idle_protocol.lease_state(database, lease_id) == (True, None)
    case.release_snapshots.capture_vm_snapshot.assert_not_awaited()
    assert case.pod_deletes == []
    thread, queue = await idle_protocol.rows(database, case)
    state = metadata(thread)
    assert thread["status"] == "awaiting_user"
    assert thread["awaiting_user_since"] == case.awaiting_user_since
    assert_no_pending_release(state)
    assert (
        state["workspace_container"] == metadata(thread_before)["workspace_container"]
    )
    if how == "not_ready":
        # Kubernetes calls such a Pod live, so the release begins and gives
        # itself back before the mark when the attestation fails.
        assert state["last_idle_release"]["outcome"] == "cancelled"
        assert state["last_idle_release"]["reason"] == "pod_not_live"
    else:
        # A fresh release whose Pod is not live is not begun: nothing written.
        assert (thread, queue) == (thread_before, queue_before)
        case.release_snapshots.get_manifest.assert_not_awaited()

    if how == "terminal":
        # The Session is on the path it has without the release: the next
        # message gets a new (empty) Pod. The evicted Pod's containers are
        # objects already; the continuation fake's delete would convert them
        # a second time, so its base delete is used here.
        def delete(*, name, body=None, **kwargs):
            case.pod_deletes.append(_precondition(body))
            NeverPullingCluster.delete_namespaced_pod(
                case.cluster, name=name, body=body, **kwargs
            )

        monkeypatch.setattr(case.cluster, "delete_namespaced_pod", delete)
        await admit(database, case)
        passes = await end_resume.ensure_passes(case, database)
        assert passes[-1].outcome == EnsureOutcome.READY
        new_pod = _pod(case).metadata.uid
        assert new_pod != case.pod_uid
        assert (
            metadata(await database.get_thread(case.thread_id))["workspace_container"][
                "_runtime_incarnation"
            ]
            == new_pod
        )
        case.suspension._extract_snapshot.assert_not_awaited()
        assert case.pod_deletes == [case.pod_uid]


@pytest.mark.asyncio
async def test_an_unreachable_kubernetes_api_cancels_before_the_mark(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    read_pod = case.cluster.read_namespaced_pod

    def unreachable(*_args, **_kwargs):
        raise ApiException(status=503, reason="Service Unavailable")

    # Down from the start: a fresh release is not begun.
    monkeypatch.setattr(case.cluster, "read_namespaced_pod", unreachable)
    before = await idle_protocol.rows(database, case)
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "pod_not_live"
    )
    assert await idle_protocol.rows(database, case) == before

    # Down after the release began: it gives itself back before the mark.
    monkeypatch.setattr(case.cluster, "read_namespaced_pod", read_pod)

    async def api_goes_down(*_args, **_kwargs):
        monkeypatch.setattr(case.cluster, "read_namespaced_pod", unreachable)
        return None

    case.release_snapshots.get_manifest.side_effect = api_goes_down
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "pod_not_live"
    )
    assert case.process_stage == []
    state = metadata(await database.get_thread(case.thread_id))
    assert_no_pending_release(state)
    assert state["last_idle_release"]["reason"] == "pod_not_live"
    assert state["workspace_container"]["status"] == "ready"

    # The API is back: the next pass releases.
    monkeypatch.setattr(case.cluster, "read_namespaced_pod", read_pod)
    case.release_snapshots.get_manifest.side_effect = None
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    assert len(case.process_stage) == 1


@pytest.mark.asyncio
async def test_a_pod_lost_between_begin_and_the_mark_cancels(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)

    async def the_pod_is_lost(*_args, **_kwargs):
        del case.cluster.objects["pod"]
        return None

    case.release_snapshots.get_manifest.side_effect = the_pod_is_lost

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "pod_not_live"
    )

    assert case.process_stage == []
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    state = metadata(thread)
    assert_no_pending_release(state)
    assert (
        state["last_idle_release"]["outcome"],
        state["last_idle_release"]["reason"],
    ) == (
        "cancelled",
        "pod_not_live",
    )
    assert state["workspace_container"]["status"] == "ready"
    case.release_snapshots.capture_vm_snapshot.assert_not_awaited()


# --- The switch: begin no new release ----------------------------------------


@pytest.mark.asyncio
async def test_a_release_past_its_mark_is_finished_with_the_switch_off(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    case.release_snapshots.capture_answers = [False]
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "capture_failed"
    )

    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    assert case.service.submit_session(case.thread_id) is True
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )

    assert case.release_snapshots.capture_vm_snapshot.await_count == 2
    assert case.pod_deletes == [case.pod_uid]
    assert (await database.get_thread(case.thread_id))["status"] == "suspended"
    assert (
        metadata(await database.get_thread(case.thread_id))["last_idle_release"][
            "outcome"
        ]
        == "released"
    )


@pytest.mark.asyncio
async def test_a_release_before_its_mark_is_given_back_with_the_switch_off(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    # A release that began and was cut off before its mark.
    assert (await idle_protocol.begin_idle(database, case))["state"] == "closed"

    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "switch_off"
    )

    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    assert thread["awaiting_user_since"] == case.awaiting_user_since
    state = metadata(thread)
    assert_no_pending_release(state)
    record = state["last_idle_release"]
    assert (record["outcome"], record["reason"]) == ("cancelled", "switch_off")
    assert state["workspace_container"]["status"] == "ready"
    assert case.process_stage == []
    case.release_snapshots.get_manifest.assert_not_awaited()
    case.release_snapshots.capture_vm_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_no_release_is_begun_with_the_switch_off(database, actor, monkeypatch):
    case = await idle_case(database, actor, monkeypatch)
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    before = await idle_protocol.rows(database, case)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "switch_off"
    )

    assert await idle_protocol.rows(database, case) == before
    assert case.process_stage == []
    case.release_snapshots.get_manifest.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_due_list_lists_only_pending_releases_with_the_switch_off(
    database, actor, monkeypatch
):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    plain = await plain_session(database, actor, monkeypatch)
    retry = await plain_session(database, actor, monkeypatch)
    assert (await idle_protocol.begin_idle(database, retry))["state"] == "closed"

    assert await due(database, limit=10) == [retry.thread_id, plain.thread_id]
    assert await due(database, limit=10, begin_new=False) == [retry.thread_id]


# End, Delete and Resume of a Session whose workspace is asleep (Task 4).

# The host key of the Pod a restore creates; the released Pod had FINGERPRINT.
RESTORED_FINGERPRINT = "SHA256:" + "B" * 43


def restored_pods_have_their_own_host_key(monkeypatch):
    """The released Pod is gone: every Pod created after it reports its own
    host key (every fake Pod had the same one)."""
    monkeypatch.setattr(
        provisioner_module,
        "_isolated_pod_exec",
        lambda *args, **kwargs: f"256 {RESTORED_FINGERPRINT} workspace (ED25519)",
    )


async def asleep_session(database, actor, monkeypatch, *, pvc_enabled=False):
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=pvc_enabled)
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    return case


async def settled_before_its_finish(database, actor, monkeypatch, *, pvc_enabled=False):
    """The release stopped after its settle (a restart): the workspace is
    asleep for the marker's Pod, the pending release is still there."""
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=pvc_enabled)
    token = (await idle_protocol.begin_idle(database, case))["terminal_token"]
    await idle_protocol.stop_processes(database, case, token)
    assert await idle_protocol.settle_asleep(case)
    state = metadata(await database.get_thread(case.thread_id))
    assert state["_stateless_claim_retirement"]["process_stage_started"] is True
    assert state["workspace_container"]["status"] == "suspended"
    assert "pod" not in case.cluster.objects
    return case


async def end_or_delete(database, case, *, permanent, force=False):
    return await end_thread_flow(
        case.thread_id,
        await database.get_thread(case.thread_id),
        permanent=permanent,
        force=force,
        dependencies=case.dependencies,
    )


async def assert_ended_from_the_released_pod(database, case):
    """The shape a soft End of a live Session leaves since Task 1, for the
    released Pod: its record `deleted`, End's preserve deletion of it settled,
    the tombstone naming it with the restore marker, and the claim still there
    for a Session on a volume. Returns End's cleanup."""
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "ended"
    state = metadata(thread)
    tombstone = state["_stateless_workspace_retirement_settled"]
    assert tombstone["runtime_incarnation"] == case.pod_uid
    assert tombstone["snapshot_restore_required"] is True
    assert tombstone["backing_id"] == (
        f"k8s-pod:agent-workspaces:{case.pod_uid}"
        if case.pvc_uid is None
        else f"k8s-pvc:agent-workspaces:{case.pvc_uid}"
    )
    assert tombstone["permanent"] is False
    assert "_stateless_workspace_retirement_pending" not in state
    assert_no_pending_release(state)
    workspace = state["workspace_container"]
    assert workspace["status"] == "deleted"
    assert workspace["_runtime_incarnation"] is None
    assert workspace["_snapshot_restore_required"] is True
    assert "suspended_at" not in workspace
    suspension, end_cleanup = await end_resume.cleanup_intents(database, case.thread_id)
    assert (suspension["target_disposition"], suspension["result_kind"]) == (
        "suspended",
        "settled",
    )
    assert str(suspension["pod_uid"]) == case.pod_uid
    assert end_cleanup["target_disposition"] == "deleted"
    assert end_cleanup["resource_policy"] == "preserve"
    assert end_cleanup["reclaim_shared_resources"] is False
    assert end_cleanup["result_kind"] == "settled"
    assert str(end_cleanup["pod_uid"]) == case.pod_uid
    if case.pvc_uid is not None:
        assert str(end_cleanup["pvc_uid"]) == case.pvc_uid
        assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    return end_cleanup


async def assert_deleted_with_the_released_pod(database, case):
    assert await database.get_thread(case.thread_id) is None
    *_, terminal = await end_resume.cleanup_intents(database, case.thread_id)
    assert str(terminal["pod_uid"]) == case.pod_uid
    assert terminal["target_disposition"] == "deleted"
    assert terminal["resource_policy"] == "terminal_reclaim"
    assert terminal["reclaim_shared_resources"] is True
    assert terminal["result_kind"] == "settled"
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()


@pytest.mark.asyncio
async def test_end_of_an_asleep_session_settles(database, actor, monkeypatch):
    case = await asleep_session(database, actor, monkeypatch)
    ensures = counting(monkeypatch, thread_retirement, "ensure_session_workspace")
    pods_created = case.cluster.pod_create_calls

    assert await end_resume.end(case, database) == {"status": "ended"}

    await assert_ended_from_the_released_pod(database, case)
    # The files stay in the release's snapshot: End drove no restore, created
    # no Pod, captured nothing and deleted nothing more.
    assert ensures == []
    assert case.cluster.pod_create_calls == pods_created
    case.suspension._extract_snapshot.assert_not_awaited()
    case.snapshots.capture_vm_snapshot.assert_not_awaited()
    case.release_snapshots.capture_vm_snapshot.assert_awaited_once()
    assert metadata(await database.get_thread(case.thread_id))["snapshot"] == {
        "status": "available",
        "checksum_sha256": CHECKSUM,
    }
    assert case.pod_deletes == [case.pod_uid]


@pytest.mark.asyncio
async def test_resume_after_end_of_an_asleep_session_restores(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch)
    assert await end_resume.end(case, database) == {"status": "ended"}
    end_cleanup = await assert_ended_from_the_released_pod(database, case)
    cleanups = await end_resume.cleanup_intents(database, case.thread_id)
    restored_pods_have_their_own_host_key(monkeypatch)

    assert await initial.resume_case(database, case, actor) == {
        "status": "created",
        "thread_id": case.thread_id,
    }

    # Resume took Task 1's path: the restore replaces the released Pod, and
    # End's settled deletion of that Pod is its predecessor, although the
    # release's suspension of the same Pod is older.
    resumed = await database.get_thread(case.thread_id)
    creation = metadata(resumed)["workspace_container"]["_runtime_creation"]
    assert creation["mode"] == "restore"
    assert creation["replaces_uid"] == case.pod_uid
    predecessor = await database.get_stateless_thread_workspace_restore_predecessor(
        case.thread_id, generation=creation["generation"]
    )
    assert predecessor["id"] == end_cleanup["id"]
    passes = await end_resume.ensure_passes(case, database)

    assert passes[-1].outcome == EnsureOutcome.READY
    # One extract of the Session's own snapshot (the release's), home only,
    # strict, into the new Pod before it was published ready.
    case.suspension._extract_snapshot.assert_awaited_once()
    extract = case.suspension._extract_snapshot.await_args
    assert extract.args[0] == case.thread_id
    assert extract.kwargs["entity_type"] == "threads"
    assert extract.kwargs["remote_cmd"] == EXTRACT_HOME_REMOTE_CMD
    assert extract.kwargs["require_pipefail"] is True
    # Into the new Pod: the extract is bound to its key, not the released one's.
    assert extract.kwargs["expected_host_key_fingerprint"] == RESTORED_FINGERPRINT
    case.release_snapshots.capture_vm_snapshot.assert_awaited_once()
    case.snapshots.capture_vm_snapshot.assert_not_awaited()
    restored = metadata(await database.get_thread(case.thread_id))
    assert restored["snapshot"] == {"status": "available", "checksum_sha256": CHECKSUM}
    workspace = restored["workspace_container"]
    new_pod = case.cluster.objects["pod"].metadata.uid
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == new_pod
    assert new_pod != case.pod_uid
    assert workspace.get("_snapshot_restore_required") is not True
    binding = restored["_workspace_binding"]
    assert binding["backing_id"].endswith(f":{new_pod}")
    assert binding["ssh_host_key_fingerprint"] == RESTORED_FINGERPRINT
    assert case.cluster.pod_create_calls == 2
    assert all(entry.pods_created - 1 == entry.extracts for entry in passes)
    assert all(entry.extracts == 1 for entry in passes if entry.status == "ready")
    restore = await case.provisioner.get_current_workspace_creation_result(
        case.owner, operation_kind="restore"
    )
    assert restore["claimed_by"] == f"container-restore:{end_cleanup['id']}"
    assert restore["result_kind"] == "settled"
    assert restore["restore_work_result_kind"] == "ready"
    # Nothing new was written for the released Pod.
    assert await end_resume.cleanup_intents(database, case.thread_id) == cleanups


@pytest.mark.asyncio
@pytest.mark.parametrize("force", [False, True])
async def test_delete_of_an_asleep_session_settles(database, actor, monkeypatch, force):
    case = await asleep_session(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    ensures = counting(monkeypatch, thread_retirement, "ensure_session_workspace")
    pods_created = case.cluster.pod_create_calls

    assert await end_or_delete(database, case, permanent=True, force=force) == {
        "status": "deleted"
    }

    await assert_deleted_with_the_released_pod(database, case)
    assert ensures == []
    assert case.cluster.pod_create_calls == pods_created
    case.suspension._extract_snapshot.assert_not_awaited()
    assert case.pod_deletes == [case.pod_uid]


async def restore_not_finished(database, actor, monkeypatch):
    """A message woke the asleep Session; its restore created a new Pod, but
    the extract failed: the workspace is `restoring` for the new Pod, with
    the restore marker (a Session's restore publishes Ready only together
    with the extract)."""
    case = await asleep_session(database, actor, monkeypatch)
    restored_pods_have_their_own_host_key(monkeypatch)
    await admit(database, case)
    case.suspension._extract_snapshot.return_value = False
    passes = await end_resume.ensure_passes(case, database, limit=2)
    assert all(entry.outcome != EnsureOutcome.READY for entry in passes)
    state = metadata(await database.get_thread(case.thread_id))
    case.restored_pod = case.cluster.objects["pod"].metadata.uid
    assert case.restored_pod != case.pod_uid
    workspace = state["workspace_container"]
    assert workspace["status"] == "restoring"
    assert workspace["_runtime_incarnation"] == case.restored_pod
    assert workspace["_snapshot_restore_required"] is True
    assert "_runtime_creation" not in workspace
    # The restore bound the Session to the new Pod and its own host key.
    binding = state["_workspace_binding"]
    assert binding["backing_id"].endswith(f":{case.restored_pod}")
    assert binding["ssh_host_key_fingerprint"] == RESTORED_FINGERPRINT
    case.suspension._extract_snapshot.assert_awaited_once()
    return case


@pytest.mark.asyncio
async def test_delete_of_a_session_whose_restore_has_not_finished_settles(
    database, actor, monkeypatch
):
    case = await restore_not_finished(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    extracts = case.suspension._extract_snapshot.await_count
    ensures = counting(monkeypatch, thread_retirement, "ensure_session_workspace")
    # The message that woke the Session is still queued: as for any Session
    # with a queued message, a Delete without force is refused and writes
    # nothing.
    before = await idle_protocol.rows(database, case)
    with pytest.raises(HTTPException) as busy:
        await end_or_delete(database, case, permanent=True)
    assert busy.value.status_code == 409
    assert busy.value.detail["code"] == "stateless_end_busy"
    assert await idle_protocol.rows(database, case) == before

    assert await end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }

    # The Delete gave the snapshot up: it did not finish the restore first.
    assert ensures == []
    assert case.suspension._extract_snapshot.await_count == extracts
    # It retired the restored Pod it attested with that Pod's own key.
    assert case.pod_deletes == [case.pod_uid, case.restored_pod]
    assert "pod" not in case.cluster.objects
    assert await database.get_thread(case.thread_id) is None
    (terminal,) = [
        cleanup
        for cleanup in await end_resume.cleanup_intents(database, case.thread_id)
        if str(cleanup["runtime_incarnation"]) == case.restored_pod
    ]
    assert str(terminal["pod_uid"]) == case.restored_pod
    assert terminal["target_disposition"] == "deleted"
    assert terminal["reclaim_shared_resources"] is True
    assert terminal["result_kind"] == "settled"
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()


@pytest.mark.asyncio
async def test_end_of_a_session_whose_restore_has_not_finished_is_unchanged(
    database, actor, monkeypatch
):
    case = await restore_not_finished(database, actor, monkeypatch)
    ensures = counting(monkeypatch, thread_retirement, "ensure_session_workspace")

    with pytest.raises(HTTPException) as refused:
        await end_resume.end(case, database)

    # As before: End drives the restore first, and refuses while it has not
    # finished.
    assert refused.value.status_code == 503
    assert str(refused.value.detail).startswith(
        "Stateless workspace creation and restore must reach"
    )
    assert len(ensures) == 1
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] != "ended"
    assert "_stateless_workspace_retirement_pending" not in metadata(thread)
    assert case.cluster.objects["pod"].metadata.uid == case.restored_pod


@pytest.mark.asyncio
async def test_end_of_a_session_whose_release_had_settled_before_its_finish(
    database, actor, monkeypatch
):
    case = await settled_before_its_finish(database, actor, monkeypatch)
    ensures = counting(monkeypatch, thread_retirement, "ensure_session_workspace")
    pods_created = case.cluster.pod_create_calls

    assert await end_resume.end(case, database) == {"status": "ended"}

    await assert_ended_from_the_released_pod(database, case)
    record = metadata(await database.get_thread(case.thread_id))["last_idle_release"]
    assert (record["outcome"], record["reason"]) == ("ended", "end")
    assert ensures == []
    assert case.cluster.pod_create_calls == pods_created
    case.suspension._extract_snapshot.assert_not_awaited()
    case.snapshots.capture_vm_snapshot.assert_not_awaited()
    assert case.pod_deletes == [case.pod_uid]


@pytest.mark.asyncio
async def test_delete_of_a_session_whose_release_had_settled_before_its_finish(
    database, actor, monkeypatch
):
    case = await settled_before_its_finish(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    pods_created = case.cluster.pod_create_calls

    assert await end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }

    await assert_deleted_with_the_released_pod(database, case)
    assert case.cluster.pod_create_calls == pods_created
    case.suspension._extract_snapshot.assert_not_awaited()
    assert case.pod_deletes == [case.pod_uid]


@pytest.mark.asyncio
async def test_end_of_a_suspended_workspace_without_the_restore_marker_is_refused_as_today(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    token = (await idle_protocol.begin_idle(database, case))["terminal_token"]
    await idle_protocol.stop_processes(database, case, token)
    assert await idle_protocol.settle_asleep(case, snapshot_restore_required=False)
    assert (
        metadata(await database.get_thread(case.thread_id))["workspace_container"][
            "_snapshot_restore_required"
        ]
        is False
    )
    before = await idle_protocol.rows(database, case)

    with pytest.raises(asyncpg.CheckViolationError) as refused:
        await end_resume.end(case, database)

    assert (
        refused.value.constraint_name
        == "managed_repository_retired_workspace_runtime_reactivation"
    )
    assert await idle_protocol.rows(database, case) == before
    case.suspension._extract_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_resume_refuses_a_tombstone_for_another_uid(database, actor, monkeypatch):
    case = await asleep_session(database, actor, monkeypatch)
    assert await end_resume.end(case, database) == {"status": "ended"}
    await assert_ended_from_the_released_pod(database, case)
    other = str(uuid4())
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(metadata, "
        "'{_stateless_workspace_retirement_settled,runtime_incarnation}', "
        "to_jsonb($2::text)) WHERE id=$1::uuid",
        case.thread_id,
        other,
    )
    cleanups = await end_resume.cleanup_intents(database, case.thread_id)
    pods_created = case.cluster.pod_create_calls

    assert await initial.resume_case(database, case, actor)
    resumed = await database.get_thread(case.thread_id)
    creation = metadata(resumed)["workspace_container"]["_runtime_creation"]
    assert creation["replaces_uid"] == other

    # End's settled deletion is of the released Pod, not of the Pod the
    # tombstone names: no predecessor, so no Pod and no extract.
    assert (
        await database.get_stateless_thread_workspace_restore_predecessor(
            case.thread_id, generation=creation["generation"]
        )
        is None
    )
    passes = await end_resume.ensure_passes(case, database)
    assert len(passes) == 10
    assert all(entry.pods_created == pods_created for entry in passes)
    assert all(entry.extracts == 0 for entry in passes)
    assert await database.get_thread(case.thread_id) == resumed
    assert await end_resume.cleanup_intents(database, case.thread_id) == cleanups


@pytest.mark.asyncio
async def test_end_during_a_release_that_holds_the_lock_answers_a_refusal_that_can_be_retried(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    # End's wait for the release, short so the test does not wait 30 seconds.
    monkeypatch.setattr(thread_retirement, "SESSION_END_WORKSPACE_HANDOFF_TIMEOUT_S", 1)
    refusals = []

    async def end_arrives_during_the_capture():
        before = await idle_protocol.rows(database, case)
        with pytest.raises(HTTPException) as refused:
            await end_resume.end(case, database)
        refusals.append(refused.value)
        # The refusal wrote nothing.
        assert await idle_protocol.rows(database, case) == before

    case.release_snapshots.during_capture = end_arrives_during_the_capture

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )

    (refusal,) = refusals
    assert refusal.status_code == 503
    assert refusal.headers == {"Retry-After": "1"}
    assert refusal.detail["code"] == "session_workspace_lifecycle_busy"
    # The same End, once the release let the lock go.
    assert await end_resume.end(case, database) == {"status": "ended"}
    await assert_ended_from_the_released_pod(database, case)


# A soft End waits for an idle release that is settling (Task 4, ruling V45).

SETTLING_WINDOWS = ["pod_terminating", "pod_live"]
BUSY = {
    "code": "session_workspace_lifecycle_busy",
    "message": "Workspace work is still owned; End was not accepted. Retry End.",
}


async def release_settling(database, actor, monkeypatch, window):
    """A release that captured and verified the Pod's files and admitted its
    settle of the Pod, but whose settle did not settle:

    - ``pod_terminating``: Kubernetes accepted the Pod's delete, but the node
      does not confirm it; the Pod stays terminating.
    - ``pod_live``: the settle stopped after admitting its intent, before the
      Pod's delete; the Pod is still live.
    """
    case = await idle_case(database, actor, monkeypatch)
    with monkeypatch.context() as patch:
        if window == "pod_terminating":

            def accepted_but_not_confirmed(*, name, body=None, **_):
                pod = case.cluster._read("pod", name)
                case.pod_deletes.append(_precondition(body))
                pod.metadata.deletion_timestamp = datetime.now(timezone.utc)

            patch.setattr(
                case.cluster, "delete_namespaced_pod", accepted_but_not_confirmed
            )
            # The settle's wait for the Pod's absence, short.
            delete = case.provisioner.delete_workspace_with_outcome
            patch.setattr(
                case.provisioner,
                "delete_workspace_with_outcome",
                partial(delete, exact_absence_timeout_seconds=1.0),
            )
        else:

            async def stops_before_the_delete(*args, **kwargs):
                return provisioner_module._WORKSPACE_CLEANUP_RETRYABLE

            patch.setattr(
                case.provisioner,
                "reconcile_workspace_cleanup_intent",
                stops_before_the_delete,
            )
        assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
            "abandoned", "settle_failed"
        )
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "suspended"
    pending = metadata(thread)["_stateless_claim_retirement"]
    assert pending["disposition"] == "suspended"
    assert pending["process_stage_started"] is True
    (intent,) = await end_resume.cleanup_intents(database, case.thread_id)
    assert intent["target_disposition"] == "suspended"
    assert intent["settled_at"] is None
    assert str(intent["pod_uid"]) == case.pod_uid
    pod = case.cluster.objects["pod"]
    assert pod.metadata.uid == case.pod_uid
    assert (pod.metadata.deletion_timestamp is not None) is (
        window == "pod_terminating"
    )
    return case


@pytest.mark.asyncio
@pytest.mark.parametrize("window", SETTLING_WINDOWS)
async def test_a_soft_end_is_refused_while_a_release_is_settling(
    database, actor, monkeypatch, window
):
    case = await release_settling(database, actor, monkeypatch, window)
    before = await idle_protocol.rows(database, case)

    for force in (False, True):
        with pytest.raises(HTTPException) as refused:
            await end_or_delete(database, case, permanent=False, force=force)
        # The lock path's retryable answer, and nothing written: the Session
        # still sleeps under the release's marker, its intent still open.
        assert refused.value.status_code == 503
        assert refused.value.detail == BUSY
        assert refused.value.headers == {"Retry-After": "1"}
        assert await idle_protocol.rows(database, case) == before
    (intent,) = await end_resume.cleanup_intents(database, case.thread_id)
    assert (intent["target_disposition"], intent["settled_at"]) == ("suspended", None)

    # The cleanup reconciler finishes the release's settle (for the
    # terminating Pod, the node confirms its re-sent delete): the Session is
    # asleep, its pending release still owed its finish.
    assert await case.provisioner.reconcile_pending_workspace_cleanup_intents(
        limit=25
    ) == {"settled": 1, "superseded": 0, "retryable": 0}
    asleep = metadata(await database.get_thread(case.thread_id))
    assert asleep["workspace_container"]["status"] == "suspended"
    assert asleep["workspace_container"]["_snapshot_restore_required"] is True
    assert asleep["_stateless_claim_retirement"]["disposition"] == "suspended"

    # The same End now ends the Session from the release's snapshot.
    assert await end_resume.end(case, database) == {"status": "ended"}
    await assert_ended_from_the_released_pod(database, case)
    case.suspension._extract_snapshot.assert_not_awaited()
    case.snapshots.capture_vm_snapshot.assert_not_awaited()
    assert "pod" not in case.cluster.objects


@pytest.mark.asyncio
@pytest.mark.parametrize("window", SETTLING_WINDOWS)
async def test_a_forced_permanent_delete_while_a_release_is_settling_finishes(
    database, actor, monkeypatch, window
):
    case = await release_settling(database, actor, monkeypatch, window)
    idle_protocol.with_deletable_snapshots(case)

    if window == "pod_terminating":
        # The Delete takes the release over, then waits for the terminating
        # Pod like any End: a retryable answer after its Begin.
        with pytest.raises(HTTPException) as waiting:
            await end_or_delete(database, case, permanent=True, force=True)
        assert waiting.value.status_code == 503
        assert waiting.value.detail == (
            "Stateless workspace runtime authority changed or is ambiguous"
        )
        thread = await database.get_thread(case.thread_id)
        assert thread["status"] == "ended"
        assert metadata(thread)["_stateless_claim_retirement"]["permanent"] is True
        # The cleanup reconciler retires the Pod once the node confirms.
        assert (
            await case.provisioner.reconcile_pending_workspace_cleanup_intents(limit=25)
        )["settled"] == 1

    assert await end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }

    assert await database.get_thread(case.thread_id) is None
    (terminal,) = await end_resume.cleanup_intents(database, case.thread_id)
    assert str(terminal["pod_uid"]) == case.pod_uid
    assert terminal["target_disposition"] == "deleted"
    assert terminal["resource_policy"] == "terminal_reclaim"
    assert terminal["reclaim_shared_resources"] is True
    assert terminal["result_kind"] == "settled"
    assert "pod" not in case.cluster.objects
    case.suspension._extract_snapshot.assert_not_awaited()
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()


@pytest.mark.asyncio
async def test_delete_of_a_session_left_ready_with_the_restore_marker_settles(
    database, actor, monkeypatch
):
    """Before 2026-09-26 a Session's restore published its new Pod ``ready``
    with the restore marker and left the extract owed; nothing completes that
    record now, and no writer of today makes it. A permanent Delete retires
    it as it retires a ``restoring`` one."""
    case = await restore_not_finished(database, actor, monkeypatch)
    # The record as that release left it. Today's guard admits no writer of
    # it (managed_repository_workspace_authority_envelope_immutable), so it
    # is written as a previous release's row.
    async with database.acquire() as conn:
        await _execute_pre_0195(
            conn,
            "UPDATE threads SET metadata = jsonb_set(metadata, "
            "'{workspace_container,status}', '\"ready\"') WHERE id=$1::uuid",
            case.thread_id,
        )
    workspace = metadata(await database.get_thread(case.thread_id))[
        "workspace_container"
    ]
    assert workspace["status"] == "ready"
    assert workspace["_snapshot_restore_required"] is True
    assert "_runtime_creation" not in workspace
    idle_protocol.with_deletable_snapshots(case)
    extracts = case.suspension._extract_snapshot.await_count
    ensures = counting(monkeypatch, thread_retirement, "ensure_session_workspace")

    assert await end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }

    assert ensures == []
    assert case.suspension._extract_snapshot.await_count == extracts
    assert case.pod_deletes == [case.pod_uid, case.restored_pod]
    assert "pod" not in case.cluster.objects
    assert await database.get_thread(case.thread_id) is None
    # The Delete gave the snapshot up, and deleted it.
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()
    (terminal,) = [
        cleanup
        for cleanup in await end_resume.cleanup_intents(database, case.thread_id)
        if str(cleanup["runtime_incarnation"]) == case.restored_pod
    ]
    assert terminal["reclaim_shared_resources"] is True
    assert terminal["result_kind"] == "settled"


# A message during an idle release (Task 5). Before the release's mark (its
# point of no return) the message gives the release back and is admitted as
# for any waiting Session; after it the message is kept behind the release and
# wakes the Session when the release has finished.

CLAIMANT_POD = "srw-agent-stateless-c1"
CLAIMANT_POD_UID = "11111111-2222-4333-8444-555555555555"


async def send(database, case, content):
    """A person's message through the production admission. Returns its
    answer and the Sessions whose workspace ensure it scheduled."""
    scheduled = []
    answer = await admit_stateless_input(
        await database.get_thread(case.thread_id),
        content,
        dependencies=StatelessInputDependencies(
            store=database, schedule_stateless_workspace_ensure=scheduled.append
        ),
    )
    return answer, scheduled


async def human_messages(database, case):
    return [
        (row["seq"], row["content"])
        for row in await database.fetch(
            "SELECT seq, content FROM thread_messages "
            "WHERE thread_id=$1::uuid AND role='human' ORDER BY seq",
            case.thread_id,
        )
    ]


async def assert_kept_behind_the_release(database, case, answer, scheduled, token):
    """The message is accepted and stored; only the queue's input counter
    moved: the Session still sleeps, its queue is still fenced at the
    release's token, nothing was scheduled, and the release will wake it."""
    *_, (seq, _content) = await human_messages(database, case)
    assert answer["accepted"] is True
    assert answer["queue"]["state"] == "done"
    assert answer["queue"]["input_seq"] == seq
    assert answer["queue"]["queue_depth"] == 1
    assert answer["queue"]["pending_input"] is True
    assert scheduled == []
    thread, queue = await idle_protocol.rows(database, case)
    assert thread["status"] == "suspended"
    assert (queue["state"], queue["lease_token"], queue["input_seq"]) == (
        "done",
        token,
        seq,
    )
    authority = metadata(thread)["_stateless_claim_retirement"]
    assert authority["disposition"] == "suspended"
    assert authority["process_stage_started"] is True
    assert authority["wake_after_release"] is True
    return seq


def claimant_workspace_poll(database, case):
    """The claimant's workspace poll (``GET /api/agents/threads/{id}/workspace``)
    with the production single-flight scheduler and the production ensure:
    the path by which a woken queue gets its workspace back. Each poll waits
    for the ensure it scheduled."""
    registry = StatelessWorkspaceEnsureRegistry()
    schedule = partial(
        schedule_stateless_workspace_ensure,
        dependencies=StatelessWorkspaceScheduleDependencies(
            store=database,
            provisioner=case.provisioner,
            suspension=case.suspension,
            registry=registry,
            ensure_session_workspace=ensure_session_workspace,
        ),
    )
    dependencies = delivery.ThreadWorkspaceDeliveryDependencies(
        store=database,
        cloud_router=SimpleNamespace(active=SimpleNamespace(is_initialized=False)),
        gitea_client=SimpleNamespace(),
        container_provisioner=case.provisioner,
        GrantDenied=RuntimeError,
        LiteWorkspaceConfigError=ValueError,
        backend_from_override=backend_from_override,
        build_agent_cloud_mount=AsyncMock(return_value=None),
        build_agent_cloud_sync=lambda *args, **kwargs: None,
        build_protected_cloud_mount=lambda *args, **kwargs: None,
        cloud_workspace_driver=lambda: "sync",
        grant_violations_detail=lambda values: values,
        inject_lite_workspace_config=lambda value, **kwargs: value,
        inject_thread_dispatch_credentials=AsyncMock(
            side_effect=lambda value, **kwargs: value
        ),
        protected_cloud_delivery_state=AsyncMock(return_value=("ready", None)),
        protected_workspace_wait_payload=lambda **kwargs: kwargs,
        require_pinned_status_identity=lambda: True,
        resolve_session_config=AsyncMock(return_value=None),
        resolve_thread_datasources=AsyncMock(return_value=[]),
        resolve_thread_repositories=AsyncMock(return_value=[]),
        revalidate_thread_project_ids=AsyncMock(return_value=[]),
        ro_mount_matches_protected_selection=lambda *args, **kwargs: True,
        schedule_stateless_workspace_ensure=schedule,
        thread_accepts_runtime=thread_accepts_runtime,
        thread_project_ids=AsyncMock(return_value=[]),
        thread_workspace_backend=thread_workspace_backend,
        virtual_workspace_rclone_spec=lambda: None,
        vm_workspaces_on_pod_network=lambda: True,
    )

    async def poll():
        payload = await delivery.agent_get_thread_workspace_locked(
            case.thread_id, dependencies=dependencies
        )
        ensure = registry.get(case.thread_id)
        if ensure is not None:
            await ensure
        return payload

    return poll


async def claim_the_woken_session(database, case, monkeypatch):
    """The real claim of the Session's unit, then the claimant's workspace
    poll until it hands over a ready Pod. Returns the claim, the poll's
    answers and the input the executor answers for this claim, in order."""
    async with database.acquire() as conn:
        claim = await claim_unit(
            conn,
            unit_kind=UNIT_KIND_SESSION_TURN,
            pod_name=CLAIMANT_POD,
            affinity_grace_seconds=0.0,
        )
    assert claim is not None and str(claim.unit_id) == case.thread_id
    poll = claimant_workspace_poll(database, case)
    answers = []
    for _ in range(10):
        answers.append(await poll())
        if answers[-1].get("status") == "ready" and answers[-1].get("pod_ip"):
            break
    executor = executor_module.StatelessTurnExecutor(
        pod_name=CLAIMANT_POD, pod_uid=CLAIMANT_POD_UID
    )
    monkeypatch.setattr(
        executor_module.StatelessTurnExecutor, "_db", property(lambda _: database)
    )
    delivered = await executor._fetch_pending_rows(case.thread_id, claim.consumed_seq)
    return claim, answers, delivered


async def assert_restored_from_the_snapshot(database, case, answers):
    """The claim's ensure restored the Session's files into a new Pod, and
    the claimant was handed that Pod only once it was restored."""
    *waits, ready = answers
    assert waits and all(answer["status"] != "ready" for answer in waits)
    assert all(answer.get("pod_ip") is None for answer in waits)
    new_pod = case.cluster.objects["pod"].metadata.uid
    assert new_pod != case.pod_uid
    assert ready["status"] == "ready"
    assert ready["workspace_runtime_incarnation"] == new_pod
    assert ready["pod_ip"] == case.cluster.objects["pod"].status.pod_ip
    workspace = metadata(await database.get_thread(case.thread_id))[
        "workspace_container"
    ]
    assert workspace["status"] == "ready"
    assert workspace.get("_snapshot_restore_required") is not True
    assert workspace["_runtime_incarnation"] == new_pod
    case.suspension._extract_snapshot.assert_awaited_once()
    extract = case.suspension._extract_snapshot.await_args
    assert extract.args[0] == case.thread_id
    assert extract.kwargs["entity_type"] == "threads"
    assert extract.kwargs["remote_cmd"] == EXTRACT_HOME_REMOTE_CMD


def with_ends_snapshot_service(case):
    """End captures a live Pod through End's own snapshot fake (the one End's
    tests use); the release's fake has only what the release calls."""
    case.provisioner._snapshot_service = case.snapshots


def wait_at(event_reached, go_on):
    async def waits(*_args, **_kwargs):
        event_reached.set()
        await go_on.wait()
        return None

    return waits


@pytest.mark.asyncio
async def test_message_before_the_process_stage_cancels_the_release(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    lease_id = await idle_protocol.issue_connector_lease(database, case)
    marks = counting(
        monkeypatch, database, "mark_stateless_thread_idle_release_process_stage"
    )
    at_store_check, go_on = asyncio.Event(), asyncio.Event()
    case.release_snapshots.get_manifest.side_effect = wait_at(at_store_check, go_on)
    release = asyncio.create_task(case.service.release_session(case.thread_id))
    await asyncio.wait_for(at_store_check.wait(), timeout=30)
    begun = metadata(await database.get_thread(case.thread_id))
    assert begun["_stateless_claim_retirement"]["process_stage_started"] is False
    release_id = begun["idle_release"]["release_id"]

    answer, scheduled = await send(database, case, "are you still there?")

    # Admitted as for any waiting Session: the status a message leaves on a
    # waiting Session, the queue revived, the ensure scheduled.
    assert answer["accepted"] is True
    assert answer["queue"]["state"] == "queued"
    assert scheduled == [case.thread_id]
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    # The cancel gives the wait back as it was, and the message, as for any
    # waiting Session, leaves it until a claim makes the Session active.
    assert thread["awaiting_user_since"] == case.awaiting_user_since
    # Before its mark the release revoked nothing: the Session's execution
    # leases still hold.
    assert await idle_protocol.lease_state(database, lease_id) == (True, None)
    state = metadata(thread)
    assert_no_pending_release(state)
    assert state["last_idle_release"] == {
        "release_id": release_id,
        "outcome": "cancelled",
        "reason": "person_message",
        "finished_at": state["last_idle_release"]["finished_at"],
        "durations_ms": {},
    }
    assert state["workspace_container"]["status"] == "ready"
    assert await queue_state(database, case) == "queued"

    go_on.set()
    assert await asyncio.wait_for(release, timeout=60) == ReleaseOutcome(
        "skipped", "person_acted"
    )

    # The release never reached its mark: nothing was stopped, revoked or
    # deleted.
    assert marks == []
    assert await idle_protocol.lease_state(database, lease_id) == (True, None)
    assert case.process_stage == []
    assert case.pod_deletes == []
    case.release_snapshots.capture_vm_snapshot.assert_not_awaited()
    state = metadata(await database.get_thread(case.thread_id))
    assert_no_pending_release(state)
    assert state["last_idle_release"]["reason"] == "person_message"
    assert case.cluster.objects["pod"].metadata.uid == case.pod_uid
    # No pending key is left behind: a later End works.
    with_ends_snapshot_service(case)
    assert await end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }
    ended = metadata(await database.get_thread(case.thread_id))
    assert ended["_stateless_workspace_retirement_settled"]["runtime_incarnation"] == (
        case.pod_uid
    )


@pytest.mark.asyncio
async def test_message_after_the_process_stage_is_kept_and_wakes(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    at_capture, go_on = asyncio.Event(), asyncio.Event()
    case.release_snapshots.during_capture = wait_at(at_capture, go_on)
    release = asyncio.create_task(case.service.release_session(case.thread_id))
    await asyncio.wait_for(at_capture.wait(), timeout=30)
    during = metadata(await database.get_thread(case.thread_id))
    token = during["_stateless_claim_retirement"]["terminal_token"]
    assert during["_stateless_claim_retirement"]["process_stage_started"] is True
    assert during["workspace_container"]["status"] == "retiring_process_zero"

    answer, scheduled = await send(database, case, "one more thing")

    seq = await assert_kept_behind_the_release(database, case, answer, scheduled, token)
    assert (
        metadata(await database.get_thread(case.thread_id))["workspace_container"][
            "status"
        ]
        == "retiring_process_zero"
    )
    assert case.pod_deletes == []

    go_on.set()
    assert await asyncio.wait_for(release, timeout=60) == ReleaseOutcome(
        "released", "ok"
    )

    thread, queue = await idle_protocol.rows(database, case)
    assert thread["status"] == "created"
    assert queue["state"] == "queued"
    state = metadata(thread)
    assert_no_pending_release(state)
    assert state["last_idle_release"]["outcome"] == "released"
    # The finish leaves the asleep workspace for the claim's ensure.
    assert state["workspace_container"]["status"] == "suspended"
    assert state["workspace_container"]["_snapshot_restore_required"] is True
    assert case.pod_deletes == [case.pod_uid]
    case.suspension._extract_snapshot.assert_not_awaited()

    claim, answers, delivered = await claim_the_woken_session(
        database, case, monkeypatch
    )

    await assert_restored_from_the_snapshot(database, case, answers)
    assert claim.input_seq == seq
    assert [(row["seq"], row["content"]) for row in delivered] == [
        (seq, "one more thing")
    ]


@pytest.mark.asyncio
async def test_message_after_the_mark_is_kept_when_the_record_still_says_ready(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    token = (await idle_protocol.begin_idle(database, case))["terminal_token"]
    assert await database.mark_stateless_thread_idle_release_process_stage(
        case.thread_id, terminal_token=token
    )
    # The Pod terminated by itself: no process stage recorded process zero,
    # so the workspace record still says ready. The marker decides.
    pod_died(case, "terminal")
    assert (
        metadata(await database.get_thread(case.thread_id))["workspace_container"][
            "status"
        ]
        == "ready"
    )
    workspace_before = metadata(await database.get_thread(case.thread_id))[
        "workspace_container"
    ]

    answer, scheduled = await send(database, case, "hello?")

    await assert_kept_behind_the_release(database, case, answer, scheduled, token)
    assert (
        metadata(await database.get_thread(case.thread_id))["workspace_container"]
        == workspace_before
    )
    assert case.pod_deletes == []


@pytest.mark.asyncio
async def test_message_after_a_failed_capture_is_kept_and_wakes_after_the_retry(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    case.release_snapshots.capture_answers = [False]
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "capture_failed"
    )
    token = metadata(await database.get_thread(case.thread_id))[
        "_stateless_claim_retirement"
    ]["terminal_token"]

    answer, scheduled = await send(database, case, "did that work?")

    seq = await assert_kept_behind_the_release(database, case, answer, scheduled, token)
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    thread, queue = await idle_protocol.rows(database, case)
    assert (thread["status"], queue["state"]) == ("created", "queued")

    claim, answers, delivered = await claim_the_woken_session(
        database, case, monkeypatch
    )

    await assert_restored_from_the_snapshot(database, case, answers)
    assert claim.input_seq == seq
    # Delivered once: one stored message, answered once by this claim.
    assert await human_messages(database, case) == [(seq, "did that work?")]
    assert [(row["seq"], row["content"]) for row in delivered] == [
        (seq, "did that work?")
    ]


@pytest.mark.asyncio
async def test_message_wakes_a_session_whose_release_is_pending_after_a_failure(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    case.release_snapshots.capture_answers = [False]
    deletes_seen_by_captures = []

    async def capture_sees_the_deletes():
        deletes_seen_by_captures.append(list(case.pod_deletes))

    case.release_snapshots.during_capture = capture_sees_the_deletes
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "capture_failed"
    )
    await send(database, case, "ping")
    # The message kept the Pod as the failed capture left it.
    assert case.pod_deletes == []
    assert case.cluster.objects["pod"].metadata.uid == case.pod_uid

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )

    # The Pod was deleted once, after the capture that succeeded.
    assert deletes_seen_by_captures == [[], []]
    assert case.release_snapshots.capture_vm_snapshot.await_count == 2
    assert case.pod_deletes == [case.pod_uid]
    # The Session is usable: its claim gets the restored workspace.
    claim, answers, delivered = await claim_the_woken_session(
        database, case, monkeypatch
    )
    await assert_restored_from_the_snapshot(database, case, answers)
    assert [row["content"] for row in delivered] == ["ping"]


@pytest.mark.asyncio
async def test_two_messages_during_a_release_keep_their_order(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    case.release_snapshots.capture_answers = [False]
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "capture_failed"
    )
    token = metadata(await database.get_thread(case.thread_id))[
        "_stateless_claim_retirement"
    ]["terminal_token"]

    first, first_scheduled = await send(database, case, "first")
    first_seq = await assert_kept_behind_the_release(
        database, case, first, first_scheduled, token
    )
    second, second_scheduled = await send(database, case, "second")
    second_seq = await assert_kept_behind_the_release(
        database, case, second, second_scheduled, token
    )
    assert first_seq < second_seq
    assert second["turn_id"] == first["turn_id"] + 1

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    claim, answers, delivered = await claim_the_woken_session(
        database, case, monkeypatch
    )

    await assert_restored_from_the_snapshot(database, case, answers)
    assert claim.input_seq == second_seq
    assert [(row["seq"], row["content"]) for row in delivered] == [
        (first_seq, "first"),
        (second_seq, "second"),
    ]


@pytest.mark.asyncio
async def test_message_to_a_release_cut_off_between_settle_and_finish_wakes(
    database, actor, monkeypatch
):
    case = await settled_before_its_finish(database, actor, monkeypatch)
    token = metadata(await database.get_thread(case.thread_id))[
        "_stateless_claim_retirement"
    ]["terminal_token"]
    # The settle comes only after the capture wrote and verified the
    # Session's snapshot record.
    await database.merge_thread_snapshot_context(
        case.thread_id, {"status": "available", "checksum_sha256": CHECKSUM}
    )

    answer, scheduled = await send(database, case, "back again")

    seq = await assert_kept_behind_the_release(database, case, answer, scheduled, token)
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    thread, queue = await idle_protocol.rows(database, case)
    assert (thread["status"], queue["state"]) == ("created", "queued")
    assert_no_pending_release(metadata(thread))

    claim, answers, delivered = await claim_the_woken_session(
        database, case, monkeypatch
    )

    await assert_restored_from_the_snapshot(database, case, answers)
    assert claim.input_seq == seq
    assert await human_messages(database, case) == [(seq, "back again")]
    assert [(row["seq"], row["content"]) for row in delivered] == [(seq, "back again")]


async def message_kept_behind_a_failed_capture(database, actor, monkeypatch):
    case = await idle_case(database, actor, monkeypatch)
    case.release_snapshots.capture_answers = [False]
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "capture_failed"
    )
    case.token = metadata(await database.get_thread(case.thread_id))[
        "_stateless_claim_retirement"
    ]["terminal_token"]
    answer, scheduled = await send(database, case, "wait for me")
    case.kept_seq = await assert_kept_behind_the_release(
        database, case, answer, scheduled, case.token
    )
    return case


@pytest.mark.asyncio
async def test_end_without_force_is_refused_while_a_message_waits_behind_a_release(
    database, actor, monkeypatch
):
    case = await message_kept_behind_a_failed_capture(database, actor, monkeypatch)
    before = await idle_protocol.rows(database, case)

    with pytest.raises(HTTPException) as busy:
        await end_resume.end(case, database)

    assert busy.value.status_code == 409
    assert busy.value.detail["code"] == "stateless_end_busy"
    # The release is still pending and the message still kept.
    assert await idle_protocol.rows(database, case) == before
    assert await human_messages(database, case) == [(case.kept_seq, "wait for me")]
    assert case.pod_deletes == []


@pytest.mark.asyncio
async def test_forced_end_takes_over_a_release_with_a_kept_message(
    database, actor, monkeypatch
):
    case = await message_kept_behind_a_failed_capture(database, actor, monkeypatch)
    with_ends_snapshot_service(case)

    assert await end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }

    thread, queue = await idle_protocol.rows(database, case)
    assert thread["status"] == "ended"
    state = metadata(thread)
    assert_no_pending_release(state)
    assert state["_stateless_workspace_retirement_settled"]["terminal_token"] == (
        case.token
    )
    record = state["last_idle_release"]
    assert (record["outcome"], record["reason"]) == ("ended", "end")
    assert case.pod_deletes == [case.pod_uid]
    # End leaves pending input where it is, as for any Session it ends: the
    # kept message stays stored and unanswered on the fenced queue...
    assert await human_messages(database, case) == [(case.kept_seq, "wait for me")]
    assert (queue["state"], queue["lease_token"], queue["input_seq"]) == (
        "done",
        case.token,
        case.kept_seq,
    )
    assert queue["consumed_seq"] is None or queue["consumed_seq"] < case.kept_seq
    # ...and Resume revives the queue for it.
    assert await initial.resume_case(database, case, actor) == {
        "status": "created",
        "thread_id": case.thread_id,
    }
    assert await queue_state(database, case) == "queued"


@pytest.mark.asyncio
async def test_message_during_an_end_is_still_refused(database, actor, monkeypatch):
    case = await idle_case(database, actor, monkeypatch)

    async def unavailable(*_args, **_kwargs):
        raise protocol.ShellRetirementUnavailable("the Pod does not answer")

    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", unavailable)
    with pytest.raises(HTTPException) as soft:
        await end_resume.end(case, database)
    assert soft.value.status_code == 503
    before = await idle_protocol.rows(database, case)
    assert before[0]["status"] == "ended"
    assert "disposition" not in metadata(before[0])["_stateless_claim_retirement"]

    with pytest.raises(HTTPException) as refused:
        await send(database, case, "hello?")

    assert refused.value.status_code == 409
    assert await idle_protocol.rows(database, case) == before
    assert await human_messages(database, case) == []


# A release that has begun is offered whatever the Session's settings say now
# (ruling V48): the conditions that decide whether a Session may be released
# apply only to candidates for a new release.

NEVER_AUTO_SUSPEND_SET_BY = ["session", "owner"]


async def set_never_auto_suspend(database, case, actor, monkeypatch, set_by):
    """ "Never auto-suspend" (attention sleep 0) through the production writers:
    the Session's settings PATCH, or its owner's preferences."""
    if set_by == "session":
        import orchestrator.main as main

        monkeypatch.setattr(main.app.state.resources, "postgres_db", database)
        await control_seams.apply_thread_config_update(
            case.thread_id,
            await database.get_thread(case.thread_id),
            {"headless": {"attention_sleep_minutes": 0}},
            None,
            request=None,
            actor=None,
        )
        override = metadata(await database.get_thread(case.thread_id))[
            "config_override"
        ]
        assert override["headless"]["attention_sleep_minutes"] == 0
    else:
        assert await database.update_user_settings(
            str(actor["id"]),
            {"persistent_agent": {"headless_attention_sleep_minutes": 0}},
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("set_by", NEVER_AUTO_SUSPEND_SET_BY)
async def test_due_list_offers_a_pending_release_of_a_session_now_set_to_never_auto_suspend(
    database, actor, monkeypatch, set_by
):
    case = await message_kept_behind_a_failed_capture(database, actor, monkeypatch)

    await set_never_auto_suspend(database, case, actor, monkeypatch, set_by)

    async with database.acquire() as conn:
        assert await due_idle_release_sessions(
            conn, wait_seconds=900, default_attention_minutes=60, limit=10
        ) == [(case.thread_id, True)]
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    thread, queue = await idle_protocol.rows(database, case)
    assert (thread["status"], queue["state"]) == ("created", "queued")
    claim, answers, delivered = await claim_the_woken_session(
        database, case, monkeypatch
    )
    await assert_restored_from_the_snapshot(database, case, answers)
    assert claim.input_seq == case.kept_seq
    assert [(row["seq"], row["content"]) for row in delivered] == [
        (case.kept_seq, "wait for me")
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("set_by", NEVER_AUTO_SUSPEND_SET_BY)
async def test_due_list_never_offers_a_new_release_for_a_session_set_to_never_auto_suspend(
    database, actor, monkeypatch, set_by
):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    case = await plain_session(database, actor, monkeypatch)
    assert await due(database, limit=10) == [case.thread_id]

    await set_never_auto_suspend(database, case, actor, monkeypatch, set_by)

    assert await due(database, limit=10) == []


# SSH and the IDE keep a Session's workspace warm, and SSH wakes one that is
# asleep (Task 6). The gateway's route runs against the real schema; only the
# person's handle and key are resolved by a fake (the route's proof check and
# owner gate are covered without a database in test_ssh_container_access.py).

PERSONS_CONNECTION = "a" * 32


class PersonsStore:
    """The production database, with the person's SSH handle and key mapped
    to the Session and its owner."""

    def __init__(self, database, thread_id, user):
        self._database = database
        self._thread_id = thread_id
        self._user = user

    def __getattr__(self, name):
        return getattr(self._database, name)

    async def get_thread_id_by_ssh_handle(self, handle):
        return self._thread_id

    async def resolve_user_by_ssh_fingerprint(self, fingerprint):
        return self._user


def ssh_gateway(database, case, actor, monkeypatch):
    """The gateway's signed calls to the container access route. Returns the
    caller and the Sessions whose workspace ensure the route scheduled."""
    signer = asyncssh.generate_private_key("ssh-ed25519")
    monkeypatch.setenv("SSH_GATEWAY_PUBLIC_HOST_KEYS", "/public/gateway.pub")
    scheduled = []
    dependencies = SshAccessDependencies(
        store=PersonsStore(database, case.thread_id, {"id": str(actor["id"])}),
        operations=SimpleNamespace(
            host_keys=SimpleNamespace(
                load=lambda _paths: [
                    {"public_key": signer.export_public_key().decode()}
                ]
            ),
            thread_is_vm_tier=_thread_is_vm_tier,
        ),
        require_internal=AsyncMock(),
        user_can_access_ide_entity=AsyncMock(return_value=True),
        container_provisioner=case.provisioner,
        schedule_stateless_workspace_ensure=scheduled.append,
    )

    async def connect(action="admit", *, connection=PERSONS_CONNECTION, **lease):
        return await internal_container_ssh_access(
            action,
            object(),
            VMGatewayAccessRequest(
                proof=mint_vm_access_proof(
                    signer,
                    connection_id=connection,
                    handle="s-7f3a91c2",
                    fingerprint="SHA256:person",
                    action=action,
                    **lease,
                )
            ),
            dependencies=dependencies,
        )

    return connect, scheduled


async def session_leases(database, case):
    return [
        dict(row)
        for row in await database.fetch(
            "SELECT id::text AS id, access_kind, holder, runtime_incarnation::text "
            "AS runtime_incarnation, closed_at FROM workspace_access_leases "
            "WHERE owner_kind='thread' AND owner_id=$1::uuid ORDER BY acquired_at",
            case.thread_id,
        )
    ]


def begin_before_the_lease(database, case, monkeypatch, module, *, mark=False):
    """A release Begins (and, with ``mark``, reaches its mark) between the
    caller's read of the Session and the lease it takes."""
    acquire = module.acquire_access_lease
    begun = []

    async def acquire_after_a_begin(pool, **kwargs):
        token = (await idle_protocol.begin_idle(database, case))["terminal_token"]
        begun.append(token)
        if mark:
            assert await database.mark_stateless_thread_idle_release_process_stage(
                case.thread_id, terminal_token=token
            )
        return await acquire(pool, **kwargs)

    monkeypatch.setattr(module, "acquire_access_lease", acquire_after_a_begin)
    return begun


def assert_cancelled_by_a_connection(thread):
    assert thread["status"] == "awaiting_user"
    state = metadata(thread)
    assert_no_pending_release(state)
    assert (
        state["last_idle_release"]["outcome"],
        state["last_idle_release"]["reason"],
    ) == ("cancelled", "person_connected")
    assert state["workspace_container"]["status"] == "ready"


def assert_still_past_its_mark(thread, token):
    assert thread["status"] == "suspended"
    authority = metadata(thread)["_stateless_claim_retirement"]
    assert authority["disposition"] == "suspended"
    assert authority["terminal_token"] == token
    assert authority["process_stage_started"] is True


@pytest.mark.asyncio
async def test_a_live_lease_holds_the_session(database, actor, monkeypatch):
    case = await idle_case(database, actor, monkeypatch)
    connect, _scheduled = ssh_gateway(database, case, actor, monkeypatch)

    ssh = await connect()
    assert ssh["state"] == "ready"
    ide = IdeAccessLease(
        database,
        owner_id=case.thread_id,
        owner_kind="thread",
        runtime_incarnation=case.pod_uid,
    )
    await ide.open()
    leases = await session_leases(database, case)
    assert [(lease["access_kind"], lease["holder"]) for lease in leases] == [
        ("ssh", f"{actor['id']}:{PERSONS_CONNECTION}"),
        ("ide", leases[1]["holder"]),
    ]
    assert {lease["runtime_incarnation"] for lease in leases} == {case.pod_uid}

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "access_lease"
    )
    assert await connect("close", lease_id=ssh["lease_id"], binding=ssh["binding"]) == {
        "closed": True
    }
    # The IDE still holds the Session.
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "access_lease"
    )
    await ide.close()
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "warm"
    )
    assert (await database.get_thread(case.thread_id))["status"] == "awaiting_user"
    assert case.process_stage == []

    # Both closed longer ago than the wait (15 minutes by default).
    await database.execute(
        "UPDATE workspace_access_leases "
        "SET closed_at = clock_timestamp() - interval '20 minutes' "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid",
        case.thread_id,
    )
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )


@pytest.mark.asyncio
async def test_a_connection_to_a_session_with_a_volume_is_admitted_as_live(
    database, actor, monkeypatch
):
    """Awake, a Session on a volume is served like one without: the connection
    gets the live Pod and a lease on it, which keeps the Session awake."""
    case = await plain_session(database, actor, monkeypatch, pvc_enabled=True)
    connect, scheduled = ssh_gateway(database, case, actor, monkeypatch)
    before = dict(
        await database.fetchrow("SELECT * FROM threads WHERE id=$1", case.thread_id)
    )

    answer = await connect()

    [lease] = await session_leases(database, case)
    assert answer == {
        "state": "ready",
        "lease_id": lease["id"],
        "binding": session_access.container_access_binding(case.pod_uid),
    }
    assert lease["runtime_incarnation"] == case.pod_uid
    assert lease["closed_at"] is None
    assert scheduled == []
    assert (
        dict(
            await database.fetchrow("SELECT * FROM threads WHERE id=$1", case.thread_id)
        )
        == before
    )


@pytest.mark.asyncio
async def test_a_connection_wakes_an_asleep_session_and_its_files_come_back(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch)
    connect, scheduled = ssh_gateway(database, case, actor, monkeypatch)
    # The Session's magic-link extensions were used before it went to sleep.
    await database.execute(
        "UPDATE threads SET extend_count = 2 WHERE id=$1::uuid", case.thread_id
    )
    _thread, queue_before = await idle_protocol.rows(database, case)
    messages_before = await human_messages(database, case)

    assert await connect() == {"state": "waking"}

    # Woken without a message, an input or an agent: the Session waits for
    # its person again, and the ensure was scheduled once.
    assert scheduled == [case.thread_id]
    thread, queue = await idle_protocol.rows(database, case)
    assert thread["status"] == "awaiting_user"
    assert thread["awaiting_user_since"] > case.awaiting_user_since
    assert thread["agent_id"] is None
    assert thread["control_admission_agent_id"] is None
    # A person who connects is back, as one who writes is: the count restarts.
    assert thread["extend_count"] == 0
    assert queue == queue_before
    assert await human_messages(database, case) == messages_before
    assert await session_leases(database, case) == []

    passes = await end_resume.ensure_passes(case, database)

    assert passes[-1].outcome == EnsureOutcome.READY
    case.suspension._extract_snapshot.assert_awaited_once()
    assert case.suspension._extract_snapshot.await_args.args[0] == case.thread_id
    workspace = metadata(await database.get_thread(case.thread_id))[
        "workspace_container"
    ]
    new_pod = case.cluster.objects["pod"].metadata.uid
    assert new_pod != case.pod_uid
    assert workspace["status"] == "ready"
    assert workspace.get("_snapshot_restore_required") is not True
    assert workspace["_runtime_incarnation"] == new_pod
    assert (await database.get_thread(case.thread_id))["agent_id"] is None
    _thread, queue = await idle_protocol.rows(database, case)
    assert queue == queue_before

    again = await connect(connection="b" * 32)

    assert again["state"] == "ready"
    [lease] = await session_leases(database, case)
    assert lease["id"] == again["lease_id"]
    assert lease["runtime_incarnation"] == new_pod
    assert lease["closed_at"] is None


@pytest.mark.asyncio
async def test_a_session_woken_by_a_connection_is_not_released_again_before_the_wait(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch)
    connect, _scheduled = ssh_gateway(database, case, actor, monkeypatch)
    assert await connect() == {"state": "waking"}
    passes = await end_resume.ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY
    deletes = list(case.pod_deletes)

    # The wake restarted the Session's wait: a full period must pass again.
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "warm"
    )

    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    assert_no_pending_release(metadata(thread))
    assert metadata(thread)["workspace_container"]["status"] == "ready"
    assert case.pod_deletes == deletes


@pytest.mark.asyncio
async def test_a_release_begun_while_a_connection_was_being_admitted_is_cancelled(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    connect, _scheduled = ssh_gateway(database, case, actor, monkeypatch)
    begun = begin_before_the_lease(database, case, monkeypatch, session_access)

    answer = await connect()

    assert len(begun) == 1
    assert answer["state"] == "ready"
    assert_cancelled_by_a_connection(await database.get_thread(case.thread_id))
    [lease] = await session_leases(database, case)
    assert (lease["id"], lease["closed_at"]) == (answer["lease_id"], None)
    # The release cannot begin again while the connection holds its lease.
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "access_lease"
    )
    assert case.process_stage == []
    assert case.pod_deletes == []


@pytest.mark.asyncio
async def test_a_connection_admitted_after_the_mark_gives_its_lease_back(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    connect, scheduled = ssh_gateway(database, case, actor, monkeypatch)
    begun = begin_before_the_lease(
        database, case, monkeypatch, session_access, mark=True
    )

    assert await connect() == {"state": "waking"}

    [token] = begun
    assert_still_past_its_mark(await database.get_thread(case.thread_id), token)
    [lease] = await session_leases(database, case)
    assert lease["closed_at"] is not None
    assert scheduled == []


async def open_the_ide_of(database, case, actor, monkeypatch):
    """The browser IDE's websocket to the Session's workspace Pod, through the
    production proxy route; the upstream code-server is a fake."""
    import websockets

    connected = []

    @asynccontextmanager
    async def connect(url, **_kwargs):
        connected.append(url)
        yield ide_lease_tests._Upstream()

    monkeypatch.setattr(websockets, "connect", connect)
    monkeypatch.setattr(ide_routes, "_require_stateless_ide_lifecycle", AsyncMock())
    monkeypatch.setattr(
        "orchestrator.services.ssh_helpers.orchestrator_can_reach",
        lambda _host: True,
    )
    target = SimpleNamespace(
        entity_id=case.thread_id,
        owner_kind="thread",
        backend="k8s",
        scope="workspace_container",
        host=case.pod_ip,
        port=38080,
        authority=f"{case.pod_ip}:38080",
        credential="c0ffee",
        identity=("agent-workspaces", "workspace", case.pod_uid, case.pod_ip),
    )
    ws = ide_lease_tests._ws()
    await ide_routes.ide_proxy_ws(
        ws,
        case.thread_id,
        "",
        dependencies=IdeDependencies(
            store=database,
            ide_sessions=SimpleNamespace(),
            ide_proxy=SimpleNamespace(
                resolve_target=AsyncMock(return_value=target), evict=MagicMock()
            ),
            resolve_ws_user=AsyncMock(
                return_value={"id": str(actor["id"]), "is_approved": True}
            ),
            user_can_access_ide_entity=AsyncMock(return_value=True),
            log_security_event=AsyncMock(),
        ),
    )
    return ws, connected


@pytest.mark.asyncio
async def test_the_ide_of_a_session_cancels_a_release_begun_while_it_opened(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    begun = begin_before_the_lease(database, case, monkeypatch, ide_lease_module)

    ws, connected = await open_the_ide_of(database, case, actor, monkeypatch)

    assert len(begun) == 1
    assert_cancelled_by_a_connection(await database.get_thread(case.thread_id))
    # The IDE was served; its lease closed when the socket ended.
    assert connected == [f"ws://{case.pod_ip}:38080/"]
    assert all(call.kwargs.get("code") != 4409 for call in ws.close.await_args_list)
    [lease] = await session_leases(database, case)
    assert lease["access_kind"] == "ide"
    assert lease["closed_at"] is not None
    assert case.process_stage == []


@pytest.mark.asyncio
async def test_the_ide_of_a_session_whose_release_passed_its_mark_is_closed(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    begun = begin_before_the_lease(
        database, case, monkeypatch, ide_lease_module, mark=True
    )

    ws, connected = await open_the_ide_of(database, case, actor, monkeypatch)

    [token] = begun
    assert connected == []
    assert ws.close.await_args_list[0].kwargs == {
        "code": 4409,
        "reason": "Workspace lifecycle fenced",
    }
    [lease] = await session_leases(database, case)
    assert lease["closed_at"] is not None
    assert_still_past_its_mark(await database.get_thread(case.thread_id), token)


# The browser IDE of a Session while its workspace is released, asleep or
# being restored (Task 7): the status GET, the proxy service and the websocket
# run their production code on the rows the production writers left; the
# cluster and code-server are the fakes. The IDE wakes nothing (V4).


async def released_before_its_mark(database, actor, monkeypatch):
    case = await idle_case(database, actor, monkeypatch)
    await idle_protocol.begin_idle(database, case)
    return case


async def released_past_its_mark(database, actor, monkeypatch):
    """Marked, the process stage not yet recorded: the record says ``ready``."""
    case = await idle_case(database, actor, monkeypatch)
    token = (await idle_protocol.begin_idle(database, case))["terminal_token"]
    assert await database.mark_stateless_thread_idle_release_process_stage(
        case.thread_id, terminal_token=token
    )
    return case


async def released_past_its_process_stage(database, actor, monkeypatch):
    case = await idle_case(database, actor, monkeypatch)
    token = (await idle_protocol.begin_idle(database, case))["terminal_token"]
    await idle_protocol.stop_processes(database, case, token)
    assert (
        metadata(await database.get_thread(case.thread_id))["workspace_container"][
            "status"
        ]
        == "retiring_process_zero"
    )
    return case


def browser_ide(database, case, actor, monkeypatch):
    """The production proxy service for the Session, and its status GET
    (``GET /api/persistent/threads/{thread_id}/ide``) on the row as it is."""
    from orchestrator.routers.thread_files import get_thread_ide_status
    from orchestrator.services import ide_proxy

    monkeypatch.setenv("IDE_CREDENTIAL_KEY", "test-root-key")
    monkeypatch.setenv("IDE_PROXY_BASE_URL", "https://srw.test")
    service = ide_proxy.IdeProxyService()
    service.connect(database, case.provisioner)
    monkeypatch.setattr(ide_proxy, "ide_proxy_service", service)
    user = {"id": str(actor["id"]), "is_approved": True}

    async def status():
        return await get_thread_ide_status(
            case.thread_id,
            object(),
            dependencies=SimpleNamespace(
                store=database,
                require_thread_owner=AsyncMock(
                    return_value=(user, await database.get_thread(case.thread_id))
                ),
            ),
        )

    return SimpleNamespace(service=service, user=user, status=status)


def enforce_the_ide_credential(case):
    """The Session's current Pod runs a code-server that enforces its
    credential (the fake cluster's Pod spec carries none)."""
    from orchestrator.services.ide_credentials import (
        IDE_CREDENTIAL_ENV,
        ide_credential,
    )

    pod = case.cluster.objects["pod"]
    pod.spec.containers = [
        SimpleNamespace(
            env=[
                SimpleNamespace(
                    name=IDE_CREDENTIAL_ENV,
                    value=ide_credential(
                        namespace="agent-workspaces",
                        owner_kind="session",
                        owner_id=case.thread_id,
                        pod_name=pod.metadata.name,
                    ),
                )
            ]
        )
    ]


async def what_the_ide_gets(database, case, actor, monkeypatch):
    """The person's IDE for the Session as its row is now: the status GET's
    answer, the proxy's target and the websocket, through the production
    route functions and proxy service."""
    import websockets

    ide = browser_ide(database, case, actor, monkeypatch)
    service, user = ide.service, ide.user
    connected = []

    @asynccontextmanager
    async def connect(url, **_kwargs):
        connected.append(url)
        yield ide_lease_tests._Upstream()

    monkeypatch.setattr(websockets, "connect", connect)
    monkeypatch.setattr(
        "orchestrator.services.ssh_helpers.orchestrator_can_reach",
        lambda _host: True,
    )

    before = await idle_protocol.rows(database, case)
    status = await ide.status()
    # The GET is a read.
    assert await idle_protocol.rows(database, case) == before
    target = await service.resolve_target(case.thread_id)
    ws = ide_lease_tests._ws()
    await ide_routes.ide_proxy_ws(
        ws,
        case.thread_id,
        "",
        dependencies=IdeDependencies(
            store=database,
            ide_sessions=SimpleNamespace(),
            ide_proxy=service,
            resolve_ws_user=AsyncMock(return_value=user),
            user_can_access_ide_entity=AsyncMock(return_value=True),
            log_security_event=AsyncMock(),
        ),
    )
    return SimpleNamespace(status=status, target=target, ws=ws, connected=connected)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("shape", "status", "close"),
    [
        pytest.param(restore_not_finished, "restoring", 4503, id="being_restored"),
        pytest.param(released_past_its_mark, "unavailable", 4409, id="past_its_mark"),
        pytest.param(
            released_past_its_process_stage,
            "unavailable",
            4409,
            id="past_its_process_stage",
        ),
        pytest.param(asleep_session, "unavailable", 4409, id="asleep"),
        pytest.param(
            released_before_its_mark, "unavailable", 4409, id="before_its_mark"
        ),
    ],
)
async def test_the_ide_of_a_session_is_not_served_while_it_is_restored_released_or_asleep(
    database, actor, monkeypatch, shape, status, close
):
    case = await shape(database, actor, monkeypatch)
    thread_before = await database.get_thread(case.thread_id)

    ide = await what_the_ide_gets(database, case, actor, monkeypatch)

    assert ide.status["status"] == status
    assert ide.status["code_server_url"] is None
    assert ide.target is None
    ide.ws.accept.assert_not_awaited()
    assert ide.ws.close.await_args_list[0].kwargs["code"] == close
    assert ide.connected == []
    assert await session_leases(database, case) == []
    # Nothing was woken, cancelled or started.
    assert await database.get_thread(case.thread_id) == thread_before


@pytest.mark.asyncio
async def test_the_ide_of_a_ready_session_is_served_and_takes_its_lease(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch)
    monkeypatch.setenv("IDE_CREDENTIAL_KEY", "test-root-key")
    enforce_the_ide_credential(case)

    ide = await what_the_ide_gets(database, case, actor, monkeypatch)

    assert ide.status["status"] == "active"
    assert ide.status["code_server_url"].startswith(
        f"https://srw.test/api/ide/{case.thread_id}/proxy/"
    )
    assert (ide.target.backend, ide.target.scope) == ("k8s", "workspace_container")
    ide.ws.accept.assert_awaited_once()
    assert ide.connected == [f"ws://{case.pod_ip}:38080/"]
    [lease] = await session_leases(database, case)
    assert (lease["access_kind"], lease["runtime_incarnation"]) == (
        "ide",
        case.pod_uid,
    )
    assert lease["closed_at"] is not None


# The writers of a wake's restore, in the order the ensure calls them.
RESTORE_WRITERS = (
    "prepare_stateless_thread_workspace_creation",
    "clear_stateless_thread_workspace_runtime_for_recreation",
    "claim_stateless_thread_workspace_creation_attempt",
    "publish_stateless_thread_workspace_runtime",
    "complete_stateless_thread_workspace_creation",
)


@pytest.mark.asyncio
async def test_the_ide_status_is_restoring_from_the_wake_until_the_files_are_back(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch)
    restored_pods_have_their_own_host_key(monkeypatch)
    ide = browser_ide(database, case, actor, monkeypatch)
    seen = []

    async def look():
        """What the person's IDE is told now, beside the row it is told it of."""
        thread = await database.get_thread(case.thread_id)
        workspace = metadata(thread)["workspace_container"]
        creation = workspace.get("_runtime_creation") or {}
        answer = await ide.status()
        if answer["status"] != "active":
            assert answer["code_server_url"] is None
        stage = (
            thread["status"],
            workspace["status"],
            creation.get("mode"),
            answer["status"],
        )
        if not seen or seen[-1] != stage:
            seen.append(stage)

    # The IDE looks right after each writer of the restore has committed.
    for name in RESTORE_WRITERS:
        original = getattr(type(database), name)

        async def looking(self, *args, _original=original, **kwargs):
            result = await _original(self, *args, **kwargs)
            await look()
            return result

        monkeypatch.setattr(type(database), name, looking)

    await look()
    await admit(database, case)
    await look()
    passes = await end_resume.ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY
    enforce_the_ide_credential(case)
    await look()

    assert seen == [
        # Asleep, then woken by the message (the Session is ``created``):
        # nothing is bringing the files back yet, and the IDE starts nothing
        # (V4).
        ("suspended", "suspended", None, "unavailable"),
        ("created", "suspended", None, "unavailable"),
        # The wake's ensure armed a restore that replaces the released Pod.
        ("created", "suspended", "restore", "restoring"),
        # The released Pod's runtime cleared; then the creation claimed.
        ("created", "deleted", "restore", "restoring"),
        # The new Pod created and published.
        ("created", "created", "restore", "restoring"),
        # The new Pod is Ready; its files are being extracted.
        ("created", "restoring", None, "restoring"),
        # The files are back.
        ("created", "ready", None, "active"),
    ]
    case.suspension._extract_snapshot.assert_awaited_once()


# --- A Session on a volume ---------------------------------------------------
# Its files stay on the claim: nothing is saved before the Pod goes, and the
# wake takes the same claim back without unpacking anything over it.

OLDER_CHECKSUM = "b" * 64


async def assert_asleep_on_its_volume(database, case):
    """Asleep, for the released Pod, its claim still there. Returns the row's
    metadata."""
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "suspended"
    state = metadata(thread)
    assert_no_pending_release(state)
    asleep = state["workspace_container"]
    assert asleep["status"] == "suspended"
    assert asleep["_snapshot_restore_required"] is True
    assert asleep["_runtime_incarnation"] == case.pod_uid
    assert isinstance(
        await case.provisioner.get_settled_workspace_suspension(
            case.owner, expected_runtime_incarnation=case.pod_uid
        ),
        dict,
    )
    assert "pod" not in case.cluster.objects
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    assert state["_workspace_binding"]["backing_id"] == (
        f"k8s-pvc:agent-workspaces:{case.pvc_uid}"
    )
    case.release_snapshots.capture_vm_snapshot.assert_not_awaited()
    case.release_snapshots.verify_snapshot.assert_not_awaited()
    return state


async def assert_wakes_on_its_volume(database, case):
    """The ensure of a wake: one new Pod on the same claim, nothing extracted.
    Returns the row's metadata."""
    passes = await end_resume.ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY
    pod, claim = case.cluster.objects["pod"], case.cluster.objects["pvc"]
    assert pod.metadata.uid != case.pod_uid
    assert claim.metadata.uid == case.pvc_uid
    assert end_resume.claim_name_of_the_home(pod) == claim.metadata.name
    assert case.cluster.pod_create_calls == 2
    case.suspension._extract_snapshot.assert_not_awaited()
    state = metadata(await database.get_thread(case.thread_id))
    workspace = state["workspace_container"]
    assert workspace["status"] == "ready"
    assert workspace.get("_snapshot_restore_required") is not True
    assert workspace["_runtime_incarnation"] == pod.metadata.uid
    assert state["_workspace_binding"]["backing_id"] == (
        f"k8s-pvc:agent-workspaces:{case.pvc_uid}"
    )
    return state


@pytest.mark.asyncio
async def test_a_session_on_a_volume_sleeps_and_a_message_wakes_it(
    database, actor, monkeypatch
):
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=True)
    await with_a_cloud_folder(database, case)
    asked = answer_uploads(monkeypatch, "done")

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )

    state = await assert_asleep_on_its_volume(database, case)
    record = state["last_idle_release"]
    assert (record["outcome"], record["reason"]) == ("released", "ok")
    assert set(record["durations_ms"]) == {"quiesce", "settle"}
    assert case.pod_deletes == [case.pod_uid]
    # Its processes were stopped as without a volume: after the mark, with the
    # question for uploads asked before it.
    (stage,) = case.process_stage
    assert stage.marked is True
    assert len(asked) == 1

    await admit(database, case)
    assert (await database.get_thread(case.thread_id))["status"] == "created"
    await assert_wakes_on_its_volume(database, case)
    # The message is still waiting for its turn.
    assert await queue_state(database, case) == "queued"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer,reason",
    [("pending", "uploads_pending"), ("none", "uploads_unanswered")],
)
async def test_uploads_keep_a_session_on_a_volume_awake_too(
    database, actor, monkeypatch, answer, reason
):
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=True)
    await with_a_cloud_folder(database, case)
    answer_uploads(monkeypatch, answer)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", reason
    )

    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    assert_no_pending_release(metadata(thread))
    assert case.process_stage == []
    assert case.pod_deletes == []


@pytest.mark.asyncio
async def test_files_written_after_the_last_archive_survive_the_wake(
    database, actor, monkeypatch
):
    """The Session was saved once, before it had newer files on its volume."""
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=True)
    await database.merge_thread_snapshot_context(
        case.thread_id, {"status": "available", "checksum_sha256": OLDER_CHECKSUM}
    )
    archive = metadata(await database.get_thread(case.thread_id))["snapshot"]
    assert archive["checksum_sha256"] == OLDER_CHECKSUM

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    assert (await assert_asleep_on_its_volume(database, case))["snapshot"] == archive

    await admit(database, case)
    assert (await assert_wakes_on_its_volume(database, case))["snapshot"] == archive


@pytest.mark.asyncio
async def test_a_volume_release_and_wake_never_ask_the_store(
    database, actor, monkeypatch
):
    """No store is configured. The first pass fails past the mark, where a
    Session without a volume asks whether the store is the cause."""
    case = await idle_case(
        database, actor, monkeypatch, fail_first=True, pvc_enabled=True
    )
    store = case.release_snapshots
    store.is_available = case.snapshots.is_available = False
    store.get_manifest.side_effect = SnapshotStoreUnreachable("down")
    store.store_accepts_writes = AsyncMock(return_value=False)
    store.measure_strict_home = AsyncMock(side_effect=RuntimeError("no store"))
    assert case.suspension.is_enabled is False

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "protocol_stage"
    )
    state = metadata(await database.get_thread(case.thread_id))
    assert state["idle_release"]["failed_passes"] == 1
    assert state["idle_release"]["last_failure_reason"] == "protocol_stage"
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    await assert_asleep_on_its_volume(database, case)

    await admit(database, case)
    await assert_wakes_on_its_volume(database, case)
    store.get_manifest.assert_not_awaited()
    store.store_accepts_writes.assert_not_awaited()
    store.measure_strict_home.assert_not_awaited()


@pytest.mark.asyncio
async def test_without_a_store_a_session_asleep_on_a_volume_is_deleted(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    case.dependencies.snapshot_service.is_available = False

    assert await end_or_delete(database, case, permanent=True) == {"status": "deleted"}

    assert await database.get_thread(case.thread_id) is None
    assert "pvc" not in case.cluster.objects


def delete_evicted_pods(case, monkeypatch):
    """:func:`pod_died` made the Pod's containers objects already; the
    continuation fake's delete would convert them a second time, so its base
    delete is used."""

    def delete(*, name, body=None, **kwargs):
        case.pod_deletes.append(_precondition(body))
        NeverPullingCluster.delete_namespaced_pod(
            case.cluster, name=name, body=body, **kwargs
        )

    monkeypatch.setattr(case.cluster, "delete_namespaced_pod", delete)


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["terminal", "absent", "other_uid"])
async def test_a_dead_pod_with_its_volume_sleeps(database, actor, monkeypatch, how):
    """Evicted or out of memory, its object still there: nothing of it runs,
    and its files are on the volume. Without the object nothing proves that its
    processes stopped."""
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=True)
    pod_died(case, how)
    delete_evicted_pods(case, monkeypatch)
    before = await idle_protocol.rows(database, case)

    outcome = await case.service.release_session(case.thread_id)

    if how != "terminal":
        assert outcome == ReleaseOutcome("skipped", "pod_not_live")
        assert await idle_protocol.rows(database, case) == before
        assert case.pod_deletes == []
        assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
        return
    assert outcome == ReleaseOutcome("released", "ok")
    await assert_asleep_on_its_volume(database, case)
    # Nothing was sent to the dead Pod; its object went, by its UID.
    assert case.process_stage == []
    assert case.pod_deletes == [case.pod_uid]
    await admit(database, case)
    await assert_wakes_on_its_volume(database, case)


@pytest.mark.asyncio
async def test_a_pod_on_a_volume_that_dies_past_the_mark_is_released(
    database, actor, monkeypatch
):
    """The first pass fails past its mark, then the Pod is evicted. There is no
    way back from there, and nothing left to save."""
    case = await idle_case(
        database, actor, monkeypatch, fail_first=True, pvc_enabled=True
    )
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "protocol_stage"
    )
    pod_died(case, "terminal")
    delete_evicted_pods(case, monkeypatch)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )

    await assert_asleep_on_its_volume(database, case)
    assert case.pod_deletes == [case.pod_uid]
    await admit(database, case)
    await assert_wakes_on_its_volume(database, case)


@pytest.mark.asyncio
async def test_a_live_pod_on_a_volume_must_still_attest(database, actor, monkeypatch):
    """The process stage connects to it. Kubernetes calls a Pod whose sshd died
    live; the release begins and gives itself back before the mark."""
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=True)
    pod_died(case, "not_ready")

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "pod_not_live"
    )

    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    state = metadata(thread)
    assert_no_pending_release(state)
    assert state["last_idle_release"]["reason"] == "pod_not_live"
    assert case.process_stage == []
    assert case.pod_deletes == []


@pytest.mark.asyncio
async def test_a_volume_release_taken_over_before_its_settle_stops(
    database, actor, monkeypatch
):
    """Nothing is captured, so the check before the settle is the only one
    left between the stop and the delete of the Pod."""
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=True)
    protocol_run = release_module.reconcile_stateless_thread_retirement

    async def quiesced_then_a_delete(*args, **kwargs):
        result = await protocol_run(*args, **kwargs)
        assert result["state"] == "quiesced"
        closure = await database.begin_stateless_thread_workspace_retirement(
            case.thread_id, force=True, permanent=True
        )
        assert closure["state"] == "closed" and closure["permanent"] is True
        return result

    monkeypatch.setattr(
        release_module, "reconcile_stateless_thread_retirement", quiesced_then_a_delete
    )
    settles = counting(monkeypatch, case.suspension, "settle_container_suspension")

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "taken_over"
    )

    assert settles == []
    assert case.pod_deletes == []
    state = metadata(await database.get_thread(case.thread_id))
    assert state["_stateless_claim_retirement"]["disposition"] == "ended"
    assert state["last_idle_release"]["outcome"] == "ended"


@pytest.mark.asyncio
async def test_a_volume_release_cut_off_after_its_settle_is_finished(
    database, actor, monkeypatch
):
    case = await settled_before_its_finish(
        database, actor, monkeypatch, pvc_enabled=True
    )
    settles = counting(monkeypatch, case.suspension, "settle_container_suspension")

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )

    state = await assert_asleep_on_its_volume(database, case)
    assert state["last_idle_release"]["outcome"] == "released"
    assert settles == []
    assert case.pod_deletes == [case.pod_uid]
    await admit(database, case)
    await assert_wakes_on_its_volume(database, case)


@pytest.mark.asyncio
async def test_a_connection_wakes_a_session_asleep_on_a_volume(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    connect, scheduled = ssh_gateway(database, case, actor, monkeypatch)
    _thread, queue_before = await idle_protocol.rows(database, case)
    assert queue_before["state"] == "done"

    assert await connect() == {"state": "waking"}

    # As without a volume: it waits for its person again, the ensure was
    # scheduled once, and no work begins.
    assert scheduled == [case.thread_id]
    thread, queue = await idle_protocol.rows(database, case)
    assert thread["status"] == "awaiting_user"
    assert thread["awaiting_user_since"] > case.awaiting_user_since
    assert queue == queue_before
    await assert_wakes_on_its_volume(database, case)
    _thread, queue = await idle_protocol.rows(database, case)
    assert queue == queue_before
    assert (await connect(connection="b" * 32))["state"] == "ready"


# End, Resume and Delete of a Session asleep on its volume.


async def resume(database, case, actor):
    assert await initial.resume_case(database, case, actor) == {
        "status": "created",
        "thread_id": case.thread_id,
    }


async def workspace_of(database, case):
    return metadata(await database.get_thread(case.thread_id))["workspace_container"]


@pytest.mark.asyncio
@pytest.mark.parametrize("store", [True, False], ids=["store", "no_store"])
async def test_sleep_end_resume_on_a_volume_keeps_the_files(
    database, actor, monkeypatch, store
):
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    for service in (
        case.release_snapshots,
        case.snapshots,
        case.dependencies.snapshot_service,
    ):
        service.is_available = store
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )
    await assert_asleep_on_its_volume(database, case)

    assert await end_resume.end(case, database) == {"status": "ended"}
    end_cleanup = await assert_ended_from_the_released_pod(database, case)

    await resume(database, case, actor)
    creation = (await workspace_of(database, case))["_runtime_creation"]
    assert creation["mode"] == "restore"
    assert creation["replaces_uid"] == case.pod_uid
    predecessor = await database.get_stateless_thread_workspace_restore_predecessor(
        case.thread_id, generation=creation["generation"]
    )
    assert predecessor["id"] == end_cleanup["id"]
    await assert_wakes_on_its_volume(database, case)

    assert await end_or_delete(database, case, permanent=True) == {"status": "deleted"}
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("force", [False, True])
async def test_delete_of_a_session_asleep_on_a_volume(
    database, actor, monkeypatch, force
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    ensures = counting(monkeypatch, thread_retirement, "ensure_session_workspace")

    assert await end_or_delete(database, case, permanent=True, force=force) == {
        "status": "deleted"
    }

    await assert_deleted_with_the_released_pod(database, case)
    assert case.cluster.objects == {}
    assert ensures == []
    assert case.cluster.pod_create_calls == 1


@pytest.mark.asyncio
async def test_delete_after_the_end_of_a_session_asleep_on_a_volume(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    case.dependencies.snapshot_service.is_available = False
    assert await end_resume.end(case, database) == {"status": "ended"}
    await assert_ended_from_the_released_pod(database, case)

    assert await end_or_delete(database, case, permanent=True) == {"status": "deleted"}

    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_delete_of_a_session_on_a_volume_whose_restore_has_not_finished(
    database, actor, monkeypatch
):
    """The new Pod runs on the claim, but its restore could not be finished."""
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    restored_pods_have_their_own_host_key(monkeypatch)
    await admit(database, case)
    monkeypatch.setattr(
        case.suspension,
        "_attest_claimed_workspace_restore_target",
        AsyncMock(
            side_effect=provisioner_module.WorkspaceRuntimeAuthorityError("no answer")
        ),
    )
    await end_resume.ensure_passes(case, database, limit=2)
    workspace = await workspace_of(database, case)
    assert workspace["status"] == "restoring"
    restored_pod = case.cluster.objects["pod"].metadata.uid
    assert workspace["_runtime_incarnation"] == restored_pod != case.pod_uid
    ensures = counting(monkeypatch, thread_retirement, "ensure_session_workspace")

    assert await end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }

    assert ensures == []
    assert case.pod_deletes == [case.pod_uid, restored_pod]
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_a_predecessor_with_another_claim_is_refused(
    database, actor, monkeypatch
):
    """End's deletion of the released Pod names the claim it kept. It serves
    the restore only while the Session is bound to exactly that claim."""
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    assert await end_resume.end(case, database) == {"status": "ended"}
    await resume(database, case, actor)
    thread_uuid = UUID(case.thread_id)
    async with database.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            "SELECT status::text AS status, execution_lane, runtime_generation, "
            "metadata FROM threads WHERE id=$1 FOR UPDATE",
            thread_uuid,
        )
        found = {}
        for backing in (
            f"k8s-pvc:agent-workspaces:{case.pvc_uid}",
            f"k8s-pvc:agent-workspaces:{uuid4()}",
            f"k8s-pvc:elsewhere:{case.pvc_uid}",
            f"k8s-pod:agent-workspaces:{case.pod_uid}",
        ):
            state = dict(metadata(row))
            state["_workspace_binding"] = {
                **state["_workspace_binding"],
                "backing_id": backing,
            }
            # An in-memory row: the schema forbids storing another binding.
            found[backing] = await database._stateless_restore_predecessor_on_conn(
                conn,
                thread_uuid,
                {**dict(row), "metadata": json.dumps(state)},
                generation=str(row["runtime_generation"]),
                expected_runtime=case.pod_uid,
            )

    own, *others = found.values()
    assert str(own[0]["pvc_uid"]) == case.pvc_uid
    assert others == [None, None, None]


# The volume of a sleeping Session is gone (D6): the wake stops before it arms
# anything, and says so. Armed, it could never finish, and neither could End
# or Delete.

STORAGE_GONE = (
    "The storage of this Session is gone, so it can't be resumed; start a new Session"
)
STORAGE_REPLACED = (
    "The storage of this Session was replaced, so it can't be resumed. "
    "Ask an administrator before you delete it."
)
STORAGE_UNPROVEN = (
    "SRW can't confirm that the files of this Session are on its storage, so it "
    "can't be resumed. Ask an administrator before you delete it."
)
STORAGE_UNCHECKED = "The storage of this Session could not be checked. Try again."
#: Delete, while another claim has the name of the Session's own.
DELETE_REFUSED = (
    409,
    {
        "code": "volume_replaced",
        "message": "The storage of this workspace was replaced. "
        "Ask an administrator before you delete it.",
    },
)


def lose_the_claim(case, how):
    claim = case.cluster.objects["pvc"]
    if how == "gone":
        del case.cluster.objects["pvc"]
    elif how == "replaced":
        claim.metadata.uid = str(uuid4())
    elif how == "deleting":
        claim.metadata.deletion_timestamp = datetime.now(timezone.utc)
    else:  # pragma: no cover
        raise AssertionError(how)


def warnings_about(caplog, case):
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.WARNING
        and str(case.thread_id) in record.getMessage()
    ]


async def assert_wake_stopped(database, case, *, reason="volume_missing"):
    """Still asleep, nothing armed, nothing created; the view says why.
    Returns the record of the missing volume."""
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "created"
    workspace = metadata(thread)["workspace_container"]
    assert workspace["status"] == "suspended"
    assert workspace["_runtime_incarnation"] == case.pod_uid
    assert "_runtime_creation" not in workspace
    assert "pod" not in case.cluster.objects
    assert case.cluster.pod_create_calls == 1
    lifecycle = session_container_lifecycle(thread)
    assert (lifecycle["state"], lifecycle["reason_code"]) == ("waking", reason)
    missing = workspace["restore_volume_missing"]
    assert set(missing) - {"other_claim_uid"} == {"replaces_uid", "at"}
    assert missing["replaces_uid"] == case.pod_uid
    assert datetime.fromisoformat(missing["at"]).utcoffset() is not None
    # The message is still waiting for its turn.
    assert await queue_state(database, case) == "queued"
    return missing


@pytest.mark.asyncio
async def test_a_missing_claim_stops_the_wake_before_it_is_armed(
    database, actor, monkeypatch, caplog
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    lose_the_claim(case, "gone")
    await admit(database, case)
    caplog.clear()

    await end_resume.ensure_passes(case, database, limit=1)
    missing = await assert_wake_stopped(database, case)
    await end_resume.ensure_passes(case, database, limit=2)

    assert await assert_wake_stopped(database, case) == missing
    assert "pvc" not in case.cluster.objects
    (warning,) = warnings_about(caplog, case)
    assert case.pvc_uid in warning
    # Not armed, so it still has the asleep shape: End and Delete work.
    assert await end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }
    assert (await database.get_thread(case.thread_id))["status"] == "ended"
    assert await end_or_delete(database, case, permanent=True) == {"status": "deleted"}
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_ssh_says_that_the_claim_is_gone_until_it_is_there_again(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    claim = case.cluster.objects["pvc"]
    lose_the_claim(case, "gone")
    connect, scheduled = ssh_gateway(database, case, actor, monkeypatch)

    # Nobody has looked for the claim yet.
    assert await connect() == {"state": "waking"}
    await end_resume.ensure_passes(case, database, limit=1)
    assert await connect() == {"state": "volume_missing"}

    case.cluster.objects["pvc"] = claim
    assert await connect() == {"state": "volume_missing"}
    # Each of them asked for a pass, and this one finds the claim.
    assert scheduled == [case.thread_id] * 3
    passes = await end_resume.ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY
    assert (await connect())["state"] == "ready"


@pytest.mark.asyncio
@pytest.mark.parametrize("ended_first", [False, True])
async def test_a_replaced_claim_counts_as_missing(
    database, actor, monkeypatch, ended_first
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    lose_the_claim(case, "replaced")
    await admit(database, case)

    await end_resume.ensure_passes(case, database, limit=3)

    await assert_wake_stopped(database, case, reason="volume_replaced")
    if ended_first:
        assert await end_or_delete(database, case, permanent=False, force=True) == {
            "status": "ended"
        }
    # That claim is not the Session's: no Delete takes it away.
    with pytest.raises(HTTPException) as kept:
        await end_or_delete(database, case, permanent=True, force=True)
    assert (kept.value.status_code, kept.value.detail) == DELETE_REFUSED
    assert "pvc" in case.cluster.objects


def assert_says_another_claim_is_there(warning, case):
    """After a restore from a backup the files may be in it."""
    assert case.pvc_uid in warning
    assert case.cluster.objects["pvc"].metadata.uid in warning
    assert "restore from a backup" in warning
    assert "copy them out" in warning
    assert "cannot be deleted" in warning
    assert "End or delete" not in warning


@pytest.mark.asyncio
@pytest.mark.parametrize("armed", [False, True])
async def test_the_warning_names_a_claim_of_the_same_name_with_another_uid(
    database, actor, monkeypatch, caplog, armed
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    if armed:
        assert await end_resume.end(case, database) == {"status": "ended"}
        await resume(database, case, actor)
    else:
        await admit(database, case)
    claim = case.cluster.objects["pvc"]
    caplog.clear()

    # Gone first; then the backup brings it back, under a new UID.
    lose_the_claim(case, "gone")
    await end_resume.ensure_passes(case, database, limit=2)
    case.cluster.objects["pvc"] = claim
    lose_the_claim(case, "replaced")
    await end_resume.ensure_passes(case, database, limit=3)

    gone, replaced = warnings_about(caplog, case)
    assert "its volume is gone" in gone
    assert_says_another_claim_is_there(replaced, case)
    lifecycle = session_container_lifecycle(await database.get_thread(case.thread_id))
    assert (lifecycle["state"], lifecycle["reason_code"]) == (
        "waking",
        "volume_replaced",
    )
    assert case.cluster.objects["pvc"] is claim


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["taken_away", "own_claim_back"])
async def test_a_delete_after_a_resume_takes_away_no_claim_that_is_not_the_sessions(
    database, actor, monkeypatch, then
):
    """As after an End: it waits until somebody took that claim away, and
    leaves the Session as it was."""
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    assert await end_resume.end(case, database) == {"status": "ended"}
    await resume(database, case, actor)
    lose_the_claim(case, "replaced")
    await end_resume.ensure_passes(case, database, limit=1)

    with pytest.raises(HTTPException) as kept:
        await end_or_delete(database, case, permanent=True, force=True)

    assert (kept.value.status_code, kept.value.detail) == DELETE_REFUSED
    assert "pvc" in case.cluster.objects
    assert (await database.get_thread(case.thread_id))["status"] == "created"
    if then == "own_claim_back":
        case.cluster.objects["pvc"].metadata.uid = case.pvc_uid
        await assert_wakes_on_its_volume(database, case)
        return
    del case.cluster.objects["pvc"]
    assert await end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }
    assert await database.get_thread(case.thread_id) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("through_an_end", [False, True])
async def test_a_claim_that_is_there_again_lets_the_next_wake_go_on(
    database, actor, monkeypatch, through_an_end
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    claim = case.cluster.objects["pvc"]
    lose_the_claim(case, "gone")
    await admit(database, case)
    await end_resume.ensure_passes(case, database, limit=2)
    await assert_wake_stopped(database, case)

    case.cluster.objects["pvc"] = claim
    if through_an_end:
        assert await end_or_delete(database, case, permanent=False, force=True) == {
            "status": "ended"
        }
        await resume(database, case, actor)
        assert "restore_volume_missing" not in await workspace_of(database, case)

    state = await assert_wakes_on_its_volume(database, case)
    assert "restore_volume_missing" not in state["workspace_container"]
    assert (
        session_container_lifecycle(await database.get_thread(case.thread_id)) is None
    )


@pytest.mark.asyncio
async def test_an_unreachable_api_is_not_a_missing_claim(
    database, actor, monkeypatch, caplog
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    await admit(database, case)
    before = await idle_protocol.rows(database, case)
    caplog.clear()

    def unreachable(**_):
        raise ApiException(status=503, reason="Service Unavailable")

    with monkeypatch.context() as patched:
        patched.setattr(
            case.cluster, "read_namespaced_persistent_volume_claim", unreachable
        )
        await end_resume.ensure_passes(case, database, limit=2)

    assert await idle_protocol.rows(database, case) == before
    assert case.cluster.pod_create_calls == 1
    assert warnings_about(caplog, case) == []
    await assert_wakes_on_its_volume(database, case)


@pytest.mark.asyncio
async def test_the_missing_volume_is_recorded_only_for_the_sleeping_pod(
    database, actor, monkeypatch
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    record = database.record_stateless_restore_volume_missing
    asleep = await idle_protocol.rows(database, case)
    # Nobody woke it: nothing is said about a Session that sleeps on.
    assert await record(case.thread_id, replaces_uid=case.pod_uid) is False
    assert await idle_protocol.rows(database, case) == asleep

    await admit(database, case)
    assert await record(case.thread_id, replaces_uid=str(uuid4())) is False
    assert await record(str(uuid4()), replaces_uid=case.pod_uid) is False
    assert "restore_volume_missing" not in await workspace_of(database, case)

    assert await record(case.thread_id, replaces_uid=case.pod_uid) is True
    written = await idle_protocol.rows(database, case)
    assert await record(case.thread_id, replaces_uid=case.pod_uid) is False
    assert await idle_protocol.rows(database, case) == written

    await assert_wakes_on_its_volume(database, case)
    assert await record(case.thread_id, replaces_uid=case.pod_uid) is False


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["gone", "replaced", "deleting", "unanswered"])
async def test_resume_of_an_ended_session_without_its_claim_answers_409(
    database, actor, monkeypatch, how
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    assert await end_resume.end(case, database) == {"status": "ended"}
    before = await idle_protocol.rows(database, case)

    def unreachable(**_):
        raise ApiException(status=503, reason="Service Unavailable")

    with monkeypatch.context() as patched:
        if how == "unanswered":
            patched.setattr(
                case.cluster, "read_namespaced_persistent_volume_claim", unreachable
            )
        else:
            lose_the_claim(case, how)
        with pytest.raises(HTTPException) as refused:
            await initial.resume_case(database, case, actor)

    assert (refused.value.status_code, refused.value.detail) == {
        "unanswered": (503, STORAGE_UNCHECKED),
        "replaced": (409, STORAGE_REPLACED),
    }.get(how, (409, STORAGE_GONE))
    assert await idle_protocol.rows(database, case) == before
    assert before[0]["status"] == "ended"
    if how == "replaced":
        # As before: Delete takes away no claim that is not the one End kept.
        with pytest.raises(HTTPException) as kept:
            await end_or_delete(database, case, permanent=True)
        assert (kept.value.status_code, kept.value.detail) == DELETE_REFUSED
        assert "pvc" in case.cluster.objects
        # Refused before anything was written: Resume is still open.
        assert await idle_protocol.rows(database, case) == before
        case.cluster.objects["pvc"].metadata.uid = case.pvc_uid
        await resume(database, case, actor)
        await assert_wakes_on_its_volume(database, case)
        return
    if how == "deleting":
        # Nothing mounts it: the cluster takes it away.
        del case.cluster.objects["pvc"]
    assert await end_or_delete(database, case, permanent=True) == {"status": "deleted"}
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_a_refused_delete_leaves_the_resume_on_a_claim_from_a_backup(
    database, actor, monkeypatch
):
    """Ended while awake: its Resume takes the claim of its name."""
    case = await end_resume.ready_session(
        database, actor, monkeypatch, pvc_enabled=True
    )
    assert await end_resume.end(case, database) == {"status": "ended"}
    from_the_backup = str(uuid4())
    case.cluster.objects["pvc"].metadata.uid = from_the_backup
    before = await database.get_thread(case.thread_id)

    with pytest.raises(HTTPException) as kept:
        await end_or_delete(database, case, permanent=True)

    assert (kept.value.status_code, kept.value.detail) == DELETE_REFUSED
    assert await database.get_thread(case.thread_id) == before
    await end_resume.resume_until_ready(case, database, actor)
    assert case.cluster.objects["pvc"].metadata.uid == from_the_backup


@pytest.mark.asyncio
@pytest.mark.parametrize("configured", [True, False])
async def test_a_delete_names_the_archives_a_silent_store_may_keep(
    database, actor, monkeypatch, caplog, configured
):
    """A Session on a volume is deleted also while the store does not answer.
    An archive from before stays there without a record, and no clean-up takes
    one of those: an operator has to know where it is."""
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    assert await end_resume.end(case, database) == {"status": "ended"}
    case.dependencies = replace(
        case.dependencies,
        snapshot_service=SimpleNamespace(
            is_available=False, needs_reprobe=configured, delete_snapshot=AsyncMock()
        ),
    )
    caplog.clear()

    assert await end_or_delete(database, case, permanent=True) == {"status": "deleted"}

    assert await database.get_thread(case.thread_id) is None
    case.dependencies.snapshot_service.delete_snapshot.assert_not_awaited()
    said = warnings_about(caplog, case)
    assert len(said) == (1 if configured else 0)
    assert all(f"threads/{case.thread_id}/" in warning for warning in said)


# The claim goes after the restore was armed, and before a Pod was asked for.
# The armed restore is stopped as well, and End and Delete finish from there.

WAYS_OUT = ["end", "end_and_claim_back", "delete", "claim_back"]


async def unsettled_creations(database, case):
    return await database.fetchval(
        "SELECT count(*) FROM managed_repository_workspace_creation_reservations "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid AND settled_at IS NULL",
        case.thread_id,
    )


async def assert_armed_wake_stopped(database, case, *, creates):
    """The restore of the released Pod is armed and no Pod was asked for; the
    view says why it does not go on. Returns the record of the volume."""
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "created"
    workspace = metadata(thread)["workspace_container"]
    assert workspace["_snapshot_restore_required"] is True
    creation = workspace["_runtime_creation"]
    assert (creation["mode"], creation["attempted"], creation["replaces_uid"]) == (
        "restore",
        False,
        case.pod_uid,
    )
    assert "pod" not in case.cluster.objects
    assert case.cluster.pod_create_calls == creates
    lifecycle = session_container_lifecycle(thread)
    assert (lifecycle["state"], lifecycle["reason_code"]) == (
        "waking",
        "volume_missing",
    )
    missing = workspace["restore_volume_missing"]
    assert missing["replaces_uid"] == case.pod_uid
    return missing


async def assert_a_way_out(database, case, actor, *, claim, out, creates):
    """From a wake stopped by its missing volume: End, Resume refused and
    Delete; End, and Resume once the claim is there again; Delete at once; or
    the claim is there again and the wake goes on."""
    if out in ("end", "end_and_claim_back"):
        assert await end_or_delete(database, case, permanent=False, force=True) == {
            "status": "ended"
        }
        ended = await database.get_thread(case.thread_id)
        assert ended["status"] == "ended"
        tombstone = metadata(ended)["_stateless_workspace_retirement_settled"]
        assert tombstone["runtime_incarnation"] == case.pod_uid
        assert tombstone["snapshot_restore_required"] is True
        assert "unpublished_creation" not in tombstone
        assert await unsettled_creations(database, case) == 0
        with pytest.raises(HTTPException) as refused:
            await initial.resume_case(database, case, actor)
        assert (refused.value.status_code, refused.value.detail) == (409, STORAGE_GONE)
    if out == "end_and_claim_back":
        case.cluster.objects["pvc"] = claim
        await resume(database, case, actor)
    if out in ("claim_back", "end_and_claim_back"):
        case.cluster.objects["pvc"] = claim
        passes = await end_resume.ensure_passes(case, database)
        assert passes[-1].outcome == EnsureOutcome.READY
        assert case.cluster.pod_create_calls == creates + 1
        assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
        pod = case.cluster.objects["pod"]
        assert end_resume.claim_name_of_the_home(pod) == claim.metadata.name
        case.suspension._extract_snapshot.assert_not_awaited()
        thread = await database.get_thread(case.thread_id)
        assert "restore_volume_missing" not in metadata(thread)["workspace_container"]
        assert session_container_lifecycle(thread) is None
    assert await end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("out", WAYS_OUT)
async def test_a_claim_that_goes_after_a_resume_does_not_trap_the_session(
    database, actor, monkeypatch, caplog, out
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    assert await end_resume.end(case, database) == {"status": "ended"}
    await resume(database, case, actor)
    claim = case.cluster.objects["pvc"]
    lose_the_claim(case, "gone")
    creates = case.cluster.pod_create_calls
    caplog.clear()

    await end_resume.ensure_passes(case, database, limit=1)
    missing = await assert_armed_wake_stopped(database, case, creates=creates)
    await end_resume.ensure_passes(case, database, limit=2)

    assert await assert_armed_wake_stopped(database, case, creates=creates) == missing
    # Nothing was begun that somebody would have to finish.
    assert await unsettled_creations(database, case) == 0
    (warning,) = warnings_about(caplog, case)
    assert case.pvc_uid in warning
    await assert_a_way_out(database, case, actor, claim=claim, out=out, creates=creates)


@pytest.mark.asyncio
@pytest.mark.parametrize("out", WAYS_OUT)
async def test_a_claim_that_goes_between_arming_and_clearing_does_not_trap_the_session(
    database, actor, monkeypatch, out
):
    """A process that stopped after it armed the restore: the record still
    names the released Pod."""
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    await admit(database, case)
    with monkeypatch.context() as patched:
        patched.setattr(
            case.provisioner,
            "finalize_stateless_workspace_recreation_deletion",
            AsyncMock(return_value=False),
        )
        await end_resume.ensure_passes(case, database, limit=1)
    workspace = await workspace_of(database, case)
    assert (workspace["status"], workspace["_runtime_incarnation"]) == (
        "suspended",
        case.pod_uid,
    )
    claim = case.cluster.objects["pvc"]
    lose_the_claim(case, "gone")
    creates = case.cluster.pod_create_calls

    await end_resume.ensure_passes(case, database, limit=2)

    await assert_armed_wake_stopped(database, case, creates=creates)
    await assert_a_way_out(database, case, actor, claim=claim, out=out, creates=creates)


@pytest.mark.asyncio
@pytest.mark.parametrize("out", WAYS_OUT)
async def test_a_claim_that_goes_between_the_check_and_the_create_does_not_trap_the_session(
    database, actor, monkeypatch, out
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    await admit(database, case)
    claim = case.cluster.objects["pvc"]
    lose_the_claim(case, "gone")
    creates = case.cluster.pod_create_calls
    with monkeypatch.context() as patched:
        patched.setattr(
            case.provisioner,
            "read_saved_volume",
            AsyncMock(return_value=("present", None)),
        )
        await end_resume.ensure_passes(case, database, limit=1)
    assert await unsettled_creations(database, case) == 1

    await end_resume.ensure_passes(case, database, limit=2)

    await assert_armed_wake_stopped(database, case, creates=creates)
    # That creation's last call to the cluster may still be on its way for a
    # moment: End and Delete give the creation up, and wait for that.
    with pytest.raises(HTTPException) as early:
        await end_or_delete(database, case, permanent=out == "delete", force=True)
    assert early.value.status_code == 503
    await assert_armed_wake_stopped(database, case, creates=creates)
    await database.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET external_effects = jsonb_set(external_effects, '{pvc,ambiguity_until}', "
        "to_jsonb(now() - interval '1 second')), "
        "expires_at = created_at + interval '1 millisecond' "
        "WHERE owner_id = $1::uuid AND settled_at IS NULL",
        case.thread_id,
    )
    if out == "claim_back":
        # The person went on instead: the clean-up settles it, and a pass
        # asks for the Pod with a new one.
        await case.provisioner.reconcile_pending_workspace_creation_reservations(
            limit=25
        )
    await assert_a_way_out(database, case, actor, claim=claim, out=out, creates=creates)


STEPS_OF_AN_END = [
    ("database", "begin_stateless_thread_workspace_retirement", "after"),
    ("database", "acknowledge_stateless_thread_runtime_process_zero", "before"),
    ("provisioner", "release_absent_workspace", "before"),
    ("database", "finish_stateless_thread_workspace_retirement", "before"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("step", STEPS_OF_AN_END, ids=lambda step: step[1][:18])
@pytest.mark.parametrize(
    ("first", "retry"),
    [("end", "end"), ("end", "delete"), ("delete", "delete")],
)
async def test_an_end_without_the_volume_that_was_cut_off_is_finished(
    database, actor, monkeypatch, first, retry, step
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    assert await end_resume.end(case, database) == {"status": "ended"}
    await resume(database, case, actor)
    lose_the_claim(case, "gone")
    await end_resume.ensure_passes(case, database, limit=1)
    owner, name, when = step
    owner = database if owner == "database" else case.provisioner
    real = getattr(owner, name)

    async def cut_off(*args, **kwargs):
        if when == "after":
            await real(*args, **kwargs)
        raise ConnectionError("the process stopped here")

    with monkeypatch.context() as patched:
        patched.setattr(owner, name, cut_off)
        with pytest.raises(ConnectionError):
            await end_or_delete(database, case, permanent=first == "delete", force=True)

    if retry == "end":
        assert await end_or_delete(database, case, permanent=False, force=True) == {
            "status": "ended"
        }
        assert "_stateless_workspace_retirement_settled" in metadata(
            await database.get_thread(case.thread_id)
        )
    assert await end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_an_unreachable_api_leaves_an_armed_wake_waiting(
    database, actor, monkeypatch, caplog
):
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    assert await end_resume.end(case, database) == {"status": "ended"}
    await resume(database, case, actor)
    before = await idle_protocol.rows(database, case)
    caplog.clear()

    def unreachable(**_):
        raise ApiException(status=503, reason="Service Unavailable")

    with monkeypatch.context() as patched:
        patched.setattr(
            case.cluster, "read_namespaced_persistent_volume_claim", unreachable
        )
        await end_resume.ensure_passes(case, database, limit=2)

    assert await idle_protocol.rows(database, case) == before
    assert await unsettled_creations(database, case) == 0
    assert warnings_about(caplog, case) == []
    await assert_wakes_on_its_volume(database, case)


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["resume", "delete"])
async def test_a_claim_missing_at_the_end_and_back_afterwards_is_the_sessions(
    database, actor, monkeypatch, then
):
    """End's deletion of the released Pod names the claim that Pod was made on,
    as its suspension does, although it is not there."""
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    claim = case.cluster.objects["pvc"]
    lose_the_claim(case, "gone")
    assert await end_resume.end(case, database) == {"status": "ended"}
    _, end_cleanup = await end_resume.cleanup_intents(database, case.thread_id)
    assert str(end_cleanup["pvc_uid"]) == case.pvc_uid

    case.cluster.objects["pvc"] = claim
    if then == "resume":
        await resume(database, case, actor)
        await assert_wakes_on_its_volume(database, case)
    assert await end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_a_resume_that_could_never_finish_is_refused(
    database, actor, monkeypatch
):
    """An End of an earlier version recorded the other claim that had the name
    then: no record proves which files the Session would get."""
    case = await asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    own = case.pvc_uid
    lose_the_claim(case, "replaced")
    with monkeypatch.context() as earlier:
        earlier.setattr(type(database), "get_thread_workspace_claim", None)
        assert await end_resume.end(case, database) == {"status": "ended"}
    case.cluster.objects["pvc"].metadata.uid = own
    _, end_cleanup = await end_resume.cleanup_intents(database, case.thread_id)
    assert str(end_cleanup["pvc_uid"]) != own
    before = await idle_protocol.rows(database, case)

    with pytest.raises(HTTPException) as refused:
        await initial.resume_case(database, case, actor)

    assert (refused.value.status_code, refused.value.detail) == (409, STORAGE_UNPROVEN)
    assert await idle_protocol.rows(database, case) == before


# A release looks at the claim before its mark: with another one, or one that is
# going, the Session could never come back.


@pytest.mark.asyncio
@pytest.mark.parametrize("pod", ["live", "terminal"])
@pytest.mark.parametrize("how", ["gone", "replaced", "deleting"])
async def test_a_session_whose_claim_is_not_its_own_is_not_put_to_sleep(
    database, actor, monkeypatch, pod, how
):
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=True)
    if pod == "terminal":
        pod_died(case, "terminal")
        delete_evicted_pods(case, monkeypatch)
    lose_the_claim(case, how)
    before = await idle_protocol.rows(database, case)

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "pod_not_live"
    )

    # Nothing was begun, so nothing had to be given back.
    assert await idle_protocol.rows(database, case) == before
    assert case.process_stage == []
    assert case.pod_deletes == []


@pytest.mark.asyncio
@pytest.mark.parametrize("pod", ["live", "terminal"])
async def test_a_claim_lost_after_begin_gives_the_release_back(
    database, actor, monkeypatch, pod
):
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=True)
    if pod == "terminal":
        pod_died(case, "terminal")
        delete_evicted_pods(case, monkeypatch)
    begin = database.begin_stateless_thread_workspace_retirement

    async def begin_then_lose(*args, **kwargs):
        closure = await begin(*args, **kwargs)
        if case.cluster.objects["pvc"].metadata.uid == case.pvc_uid:
            lose_the_claim(case, "replaced")
        return closure

    monkeypatch.setattr(
        database, "begin_stateless_thread_workspace_retirement", begin_then_lose
    )

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "skipped", "pod_not_live"
    )

    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    state = metadata(thread)
    assert_no_pending_release(state)
    assert state["last_idle_release"]["reason"] == "pod_not_live"
    assert case.process_stage == []
    assert case.pod_deletes == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("folder", "lost"),
    [
        ("of_the_sidecars", True),
        ("of_the_sidecars_read_only", False),
        ("on_the_volume", False),
        (None, False),
    ],
)
async def test_a_dead_pod_is_not_asked_for_its_uploads(
    database, actor, monkeypatch, caplog, folder, lost
):
    """It cannot answer, and nothing of it uploads any more. What its sidecars
    had not sent went with the Pod, and that is said once; a client in the
    workspace keeps such files in the home folder, on the volume."""
    case = await idle_case(database, actor, monkeypatch, pvc_enabled=True)
    if folder == "on_the_volume":
        await with_a_cloud_folder(database, case)
    elif folder is not None:
        await with_a_folder_of_the_sidecars(
            database,
            case,
            access="read_only" if folder.endswith("read_only") else "read_write",
        )
    asked = answer_uploads(monkeypatch)
    pod_died(case, "terminal")
    delete_evicted_pods(case, monkeypatch)
    caplog.clear()

    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "released", "ok"
    )

    await assert_asleep_on_its_volume(database, case)
    assert asked == []
    assert len(warnings_about(caplog, case)) == (1 if lost else 0)
    await admit(database, case)
    await assert_wakes_on_its_volume(database, case)
