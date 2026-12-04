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

import json
from dataclasses import replace
from datetime import datetime, timezone
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from kubernetes.client.exceptions import ApiException

from orchestrator.services import agent_cloud_mounts
from orchestrator.services import stateless_input_admission
from orchestrator.services import stateless_session_retirement as protocol
from orchestrator.services.container_idle_release import (
    ContainerIdleReleaseService,
    ReleaseOutcome,
)
from orchestrator.services.session_attention import (
    IdleReleaseOffers,
    due_idle_release_session_ids,
)
from orchestrator.services.snapshot_service import SnapshotStoreUnreachable
from orchestrator.services.ssh_helpers import EXTRACT_HOME_REMOTE_CMD
from orchestrator.services.stateless_input_admission import (
    StatelessInputDependencies,
    admit_stateless_input,
)
from orchestrator.services.thread_retirement import ThreadRetirementOperations
from orchestrator.services.workspace_access_leases import (
    acquire_access_lease,
    close_access_lease,
)
from orchestrator.services.workspace_lifecycle import EnsureOutcome
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_workspace_continuation_real_postgres as continuation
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


async def idle_case(database, actor, monkeypatch, *, fail_first=False):
    """A ready Session without a volume that has waited an hour, and its release."""
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    case = await idle_protocol.idle_session(database, actor, monkeypatch)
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
    case.release_snapshots.get_manifest.assert_awaited_once()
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
        case.thread_id, entity_type="threads", raise_unreachable=True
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
async def test_pinned_officer_volume_and_never_auto_suspend_sessions_are_never_selected(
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
    volume = await plain_session(database, actor, monkeypatch, pvc_enabled=True)
    assert metadata(volume.before)["_workspace_binding"]["backing_id"].startswith(
        "k8s-pvc:"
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
        outcome = await case.service.release_session(case.thread_id)
        # The retry neither asked the store again nor marked again.
        case.release_snapshots.get_manifest.assert_awaited_once()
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
