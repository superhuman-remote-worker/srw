"""A waiting job's workspace is released, on real PostgreSQL.

The migration chain, the release store, the settle's database fence, the
cleanup intent and its projection are real. Only Kubernetes is faked: the
API client, the exec that reads the Pod's host key, and the SSH command that
retires the managed ssh-agents before a Pod delete. The snapshot service is a
fake that writes the job's snapshot record the way the real one does and asks
the capture authority where the real one asks it. The quiesce is always a
recorder: no test here runs the real quiesce, its program or its remote
command.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from kubernetes import client
from kubernetes.client.exceptions import ApiException

from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services import container_idle_release as release_module
from orchestrator.services import container_lifecycle_view as lifecycle_view_module
from orchestrator.services.completion_control import (
    COMPLETION_CONTROL_CLAIM_KEY,
    CompletionControl,
)
from orchestrator.services.container_idle_release import (
    ContainerIdleReleaseService,
    ReleaseOutcome,
)
from orchestrator.services.container_idle_release_store import record_idle_release
from orchestrator.services.ide_access_lease import IdeAccessLease
from orchestrator.services.ide_session import ide_workspace_wake_state
from orchestrator.services.job_completion_commands import (
    CompletionFenceRejected,
    accept_completion_command,
)
from orchestrator.services.job_workspace_quiesce import QuiesceResult
from orchestrator.services.job_workspace_restore_record import record_restore_success
from orchestrator.services.job_workspace_wake import (
    WakeDependencies,
    WakeResult,
    WakeState,
    wake_job_workspace,
)
from orchestrator.services.snapshot_service import CAPTURE_STOPPED_ERROR
from orchestrator.services.snapshot_retention import (
    ended_job_days,
    snapshot_kept_until,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService
from tests.test_container_idle_release_store_real_postgres import (
    ELAPSED,
    FAR_WAIT,
    INHERITS,
    SNAPSHOT,
    _schema_applied,  # noqa: F401
    add_talk,
    add_worker_batch,
    advance_to,
    db as _db_fixture,
    insert_job,
    open_lease,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    set_context_key,
    set_workspace,
    start_work,
    switch_on,  # noqa: F401
)
from tests.test_container_idle_wait_real_postgres import (
    job_row,
    reconcile,
    waiting_job,
    write_past_the_guards,
)
from tests.test_job_control_operations import _operations
from tests.test_workspace_cleanup_retry_real_postgres import _absent_pod_provisioner

db = _db_fixture

POD_IP = "10.42.0.77"
HOST_KEY = "SHA256:" + "R" * 43


@pytest.fixture(autouse=True)
def quiesce(monkeypatch):
    """The quiesce recorder; the real one never runs here. It stands in for
    the release's quiesce and for the one a job's own end runs in its
    teardown (``container_provisioner``)."""
    calls: list[dict] = []

    async def quiesce_job_workspace(
        *, host, port, host_key_fingerprint, timeout_seconds=60.0
    ):
        calls.append(
            {"host": host, "port": port, "host_key_fingerprint": host_key_fingerprint}
        )
        return QuiesceResult(True, "ok", 0)

    monkeypatch.setattr(release_module, "quiesce_job_workspace", quiesce_job_workspace)
    monkeypatch.setattr(
        "orchestrator.services.container_provisioner.quiesce_job_workspace",
        quiesce_job_workspace,
    )
    return calls


@pytest.fixture(autouse=True)
def one_second_wait(monkeypatch):
    """The service reads the wait here; the setting's floor is a minute."""
    monkeypatch.setattr(release_module, "container_idle_wait_seconds", lambda: 1)


@pytest.fixture(autouse=True)
def no_cleanup_flag(monkeypatch):
    monkeypatch.delenv("WORKSPACE_CLEANUP_RECONCILIATION_ENABLED", raising=False)


def wait_of(monkeypatch, seconds):
    monkeypatch.setattr(release_module, "container_idle_wait_seconds", lambda: seconds)


class FakeSnapshots:
    """The snapshot service as the release sees it; no SSH and no S3.

    ``capture_vm_snapshot`` asks the authority at its start, writes
    ``capturing`` with its own token, runs ``hook`` (the SSH read and the
    upload), asks the authority again where the real one asks it before it
    publishes, and then writes the ``available`` record with a new checksum
    through the same database methods: the begin is a merge, the outcome is
    written under the capture's token. Refused, it hands the record back
    under its token (an earlier ``available`` snapshot stays available) and
    returns False.
    """

    is_available = True

    def __init__(self, db):
        self.db = db
        self.hook = None
        self.captures: list[dict] = []
        self.checksums: list[str] = []
        self.authority_answers: list[bool] = []
        self.verify_answer = (True, "ok")
        self.stored_answer = True
        self.verify_hook = None
        self.verifies: list[tuple] = []
        # The release's reads of the store, and the error they raise.
        self.manifest_reads: list[tuple[str, str, bool]] = []
        self.manifest_error: BaseException | None = None
        # Of the reads that are about no job.
        self.blob_error: BaseException | None = None
        # The release's write probes, and what the probe answers.
        self.write_probes = 0
        self.write_answer = True

    async def store_accepts_writes(self, *, must_delete=True):
        self.write_probes += 1
        return self.write_answer

    async def keep_archive_of_volume(self, _job_id, _pvc_uid, *, checksum_sha256):
        return checksum_sha256 in self.checksums

    async def get_blob(self, _key, *, raise_unreachable, store_check):
        assert raise_unreachable and store_check
        if self.blob_error is not None:
            raise self.blob_error
        return None

    async def get_manifest(
        self,
        job_id,
        phase_number=None,
        entity_type="jobs",
        *,
        raise_unreachable=False,
        store_check=False,
    ):
        self.manifest_reads.append((job_id, entity_type, raise_unreachable))
        if self.manifest_error is not None:
            raise self.manifest_error
        return None

    async def capture_vm_snapshot(
        self, job_id, ssh_host, ssh_port, *, capture_authority=None, **kwargs
    ):
        self.captures.append(
            {"job_id": job_id, "ssh_host": ssh_host, "ssh_port": ssh_port, **kwargs}
        )
        if capture_authority is not None and not await capture_authority():
            return False
        previously_available = (
            await self.db.fetchval(
                "SELECT context #>> '{snapshot,status}' FROM jobs WHERE id=$1::uuid",
                str(job_id),
            )
            == "available"
        )
        token = uuid4().hex
        await self.db.merge_snapshot_context(
            job_id,
            {
                "status": "capturing",
                "capture_token": token,
                "capture_started_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        if self.hook is not None:
            await self.hook(job_id)
        if capture_authority is not None:
            answer = await capture_authority()
            self.authority_answers.append(answer)
            if not answer:
                await self.db.finish_snapshot_capture(
                    job_id,
                    capture_token=token,
                    updates=(
                        {
                            "status": "available",
                            "last_capture_error": CAPTURE_STOPPED_ERROR,
                            "last_capture_failed_at": datetime.now(
                                timezone.utc
                            ).isoformat(),
                        }
                        if previously_available
                        else {
                            "status": "capture_failed",
                            "error": CAPTURE_STOPPED_ERROR,
                        }
                    ),
                )
                return False
        checksum = uuid4().hex + uuid4().hex
        self.checksums.append(checksum)
        return await self.db.finish_snapshot_capture(
            job_id,
            capture_token=token,
            updates={
                "status": "available",
                "source_type": "pod",
                "created_at": datetime.now(timezone.utc).isoformat(),
                "size_compressed_bytes": 4096,
                "phase_number": None,
                "checksum_sha256": checksum,
            },
            drop_keys=("error", "last_capture_error", "last_capture_failed_at"),
        )

    async def snapshot_is_stored(self, _owner_id, *, size, generation=None):
        return self.stored_answer

    async def verify_snapshot(
        self, job_id, *, entity_type="jobs", deep=None, expected_checksum_sha256=None
    ):
        self.verifies.append((job_id, entity_type, deep, expected_checksum_sha256))
        if self.verify_hook is not None:
            await self.verify_hook(job_id)
        return self.verify_answer


def live_pod_cluster(db, owner, runtime, *, claim=None):
    """The job's Pod runs and is ready. Its home is an emptyDir, without a
    claim and a stable Service, or the volume claim with the UID ``claim``.
    Records every Pod delete; ``fail_deletes`` makes the apiserver refuse them
    with a 500."""
    provisioner, resources = _absent_pod_provisioner(
        db, owner, {"pvc_uid": claim or uuid4(), "service_uid": uuid4()}
    )
    provisioner._pvc_enabled = claim is not None
    if claim is None:
        del resources["pvc"]
        del resources["service"]
        home = {"empty_dir": client.V1EmptyDirVolumeSource(size_limit="10Gi")}
        backing = f"k8s-pod:{provisioner._namespace}:{runtime}"
    else:
        home = {
            "persistent_volume_claim": client.V1PersistentVolumeClaimVolumeSource(
                claim_name=resources["pvc"].metadata.name
            )
        }
        backing = f"k8s-pvc:{provisioner._namespace}:{claim}"
    resources["pod"] = client.V1Pod(
        metadata=client.V1ObjectMeta(
            name=owner.pod_name,
            namespace=provisioner._namespace,
            uid=runtime,
            labels={
                "app": "srw-workspace",
                owner.label_key: owner.id,
                "srw/component": owner.component_label,
                "srw.io/component": "agent-workspace",
                "srw.io/network-tier": "internet-only",
            },
        ),
        spec=client.V1PodSpec(
            containers=[
                client.V1Container(
                    name="workspace",
                    image="fixture",
                    volume_mounts=[
                        client.V1VolumeMount(
                            name="workspace-data", mount_path="/home/agent-host"
                        )
                    ],
                )
            ],
            volumes=[client.V1Volume(name="workspace-data", **home)],
        ),
        status=client.V1PodStatus(
            phase="Running",
            pod_ip=POD_IP,
            container_statuses=[
                client.V1ContainerStatus(
                    name="workspace",
                    image="fixture",
                    image_id="fixture",
                    ready=True,
                    restart_count=0,
                    state=client.V1ContainerState(
                        running=client.V1ContainerStateRunning()
                    ),
                )
            ],
        ),
    )
    cluster = SimpleNamespace(
        resources=resources, deletes=[], delete_attempts=0, fail_deletes=False
    )

    def read_pod(**kwargs):
        assert kwargs["name"] == owner.pod_name
        if "pod" not in resources:
            raise ApiException(status=404)
        return resources["pod"]

    def delete_pod(**kwargs):
        cluster.delete_attempts += 1
        if cluster.fail_deletes:
            raise ApiException(status=500, reason="etcd leader changed")
        assert kwargs["body"]["preconditions"]["uid"] == runtime
        cluster.deletes.append(kwargs)
        resources.pop("pod")

    provisioner._core_api.read_namespaced_pod.side_effect = read_pod
    provisioner._core_api.delete_namespaced_pod.side_effect = delete_pod
    # The exec that reads the host key from the Pod, and the SSH command that
    # retires the managed ssh-agents before a delete.
    provisioner._trusted_pod_ssh_identity = AsyncMock(
        return_value=(backing, HOST_KEY, runtime)
    )
    provisioner._retire_managed_repository_agents = AsyncMock(return_value=True)
    return provisioner, cluster


async def put_on_a_volume(db, job_id, claim):
    """The job's records name the claim ``claim``, as its creation left them:
    the binding, and the reservation that made its Pod."""
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{_workspace_binding,backing_id}',to_jsonb($2::text)) WHERE id=$1",
        job_id,
        f"k8s-pvc:agent-workspaces:{claim}",
    )
    await write_past_the_guards(
        db,
        "UPDATE managed_repository_workspace_creation_reservations SET pvc_uid=$2 "
        "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container'",
        job_id,
        UUID(claim),
    )


async def waiting_pod_job(db, *, volume=False, lane="pinned"):
    """A job waiting for review on a live Pod, its idle episode older than the
    one-second wait, and the release service. Its home is in the Pod or, with
    ``volume``, on the claim ``claim``."""
    job_id = await waiting_job(db, "pending_review")
    owner = WorkspaceOwner.job(str(job_id))
    claim = str(uuid4()) if volume else None
    if lane != "pinned":
        await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", job_id, lane)
    if claim is not None:
        await put_on_a_volume(db, job_id, claim)
    await set_workspace(db, job_id, pod_name=owner.pod_name, pod_ip=POD_IP)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{_workspace_binding,ssh_host_key_fingerprint}',to_jsonb($2::text)) "
        "WHERE id=$1",
        job_id,
        HOST_KEY,
    )
    assert await reconcile(db, job_id) == "entered"
    await asyncio.sleep(ELAPSED)
    runtime = (await job_row(db, job_id))["context"]["workspace_container"][
        "_runtime_incarnation"
    ]
    provisioner, cluster = live_pod_cluster(db, owner, runtime, claim=claim)
    snapshots = FakeSnapshots(db)
    suspension = WorkspaceSuspensionService()
    suspension.connect(db, snapshots, provisioner)
    service = ContainerIdleReleaseService(
        db=db,
        provisioner=provisioner,
        snapshot_service=snapshots,
        suspension=suspension,
    )
    return SimpleNamespace(
        job_id=job_id,
        owner=owner,
        runtime=runtime,
        claim=claim,
        provisioner=provisioner,
        cluster=cluster,
        snapshots=snapshots,
        service=service,
    )


async def cleanup_intents(db, job_id):
    return await db.fetchval(
        "SELECT count(*) FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1",
        job_id,
    )


async def assert_nothing_deleted(db, w):
    assert w.cluster.delete_attempts == 0
    assert "pod" in w.cluster.resources
    assert await cleanup_intents(db, w.job_id) == 0
    context = (await job_row(db, w.job_id))["context"]
    assert context["workspace_container"]["status"] == "ready"
    assert context["workspace_container"]["_runtime_incarnation"] == w.runtime
    assert "idle_release" not in context


@pytest.mark.asyncio
async def test_release_settles_a_waiting_job(db, quiesce):
    w = await waiting_pod_job(db)
    flag_seen = []

    async def hook(job_id):
        flag_seen.append(os.environ.get("WORKSPACE_CLEANUP_RECONCILIATION_ENABLED"))

    w.snapshots.hook = hook

    outcome = await w.service.release_job(str(w.job_id))

    assert outcome == ReleaseOutcome("released", "ok")
    row = await job_row(db, w.job_id)
    workspace = row["context"]["workspace_container"]
    assert workspace["status"] == "suspended"
    assert workspace["_snapshot_restore_required"] is True
    assert workspace.get("suspended_at")
    assert not workspace.get("pod_ip") and not workspace.get("pod_name")
    [delete] = w.cluster.deletes
    assert delete["body"]["preconditions"]["uid"] == w.runtime
    assert row["workspace_idle_episode"] is None
    [checksum] = w.snapshots.checksums
    record = row["context"]["idle_release"]
    assert record["phase"] == "released"
    assert record["snapshot"]["checksum_sha256"] == checksum
    assert row["context"]["snapshot"]["checksum_sha256"] == checksum
    last = row["context"]["last_idle_release"]
    assert last["outcome"] == "released"
    assert set(last["durations_ms"]) == {"quiesce", "capture", "verify", "settle"}
    # The release never depends on the cleanup flag, nor turns it on.
    assert flag_seen == [None]
    assert "WORKSPACE_CLEANUP_RECONCILIATION_ENABLED" not in os.environ
    assert w.provisioner._workspace_cleanup_reconciliation_enabled is False
    # Quiesced, saved and verified from the exact Pod.
    assert quiesce == [
        {"host": POD_IP, "port": 30022, "host_key_fingerprint": HOST_KEY}
    ]
    [capture] = w.snapshots.captures
    assert capture["ssh_host"] == POD_IP and capture["ssh_port"] == 30022
    assert capture["strict_terminal"] is True and capture["source_type"] == "pod"
    assert capture["expected_host_key_fingerprint"] == HOST_KEY
    assert w.snapshots.verifies == [(str(w.job_id), "jobs", True, checksum)]


@pytest.mark.asyncio
async def test_the_job_list_shows_a_released_workspace_asleep(db):
    w = await waiting_pod_job(db)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )
    workspace = (await job_row(db, w.job_id))["context"]["workspace_container"]

    page = await db.query_jobs(limit=500)

    [listed] = [job for job in page.jobs if str(job["id"]) == str(w.job_id)]
    lifecycle = listed["workspace_lifecycle"]
    assert lifecycle["state"] == "suspended"
    assert datetime.fromisoformat(lifecycle["since"]) == datetime.fromisoformat(
        workspace["suspended_at"]
    )
    assert "_workspace_context" not in listed and "context" not in listed


@pytest.mark.asyncio
async def test_the_job_list_hands_the_view_a_decoded_row(db, monkeypatch):
    # The list decodes each row's context and configuration once and hands
    # the view dicts; it does not leave the view to decode JSON text again.
    w = await waiting_pod_job(db)
    seen = []
    real_view = lifecycle_view_module.container_job_lifecycle_view

    def recording_view(row, **kwargs):
        seen.append(row)
        return real_view(row, **kwargs)

    monkeypatch.setattr(
        lifecycle_view_module, "container_job_lifecycle_view", recording_view
    )

    await db.query_jobs(limit=500)

    [row] = [row for row in seen if str(row["id"]) == str(w.job_id)]
    assert isinstance(row["context"], dict)
    assert row["context"]["workspace_container"]["status"] == "ready"
    assert isinstance(row["config_override"], dict)
    assert set(row) == {
        "id",
        "status",
        "parent_job_id",
        "config_override",
        "context",
        "_stopped_ancestor_id",
    }


@pytest.mark.asyncio
async def test_job_list_row_says_where_its_workspace_came_from(db):
    # A workspace the agent rebuilt from Git: the job panel says so from the
    # list row, which carries no context.
    w = await waiting_pod_job(db)
    await record_restore_success(db, job_id=str(w.job_id), source="git")
    record = (await job_row(db, w.job_id))["context"]["workspace_restore"]

    page = await db.query_jobs(limit=500)

    [listed] = [job for job in page.jobs if str(job["id"]) == str(w.job_id)]
    assert listed["workspace_restored_from"] == "git"
    assert listed["workspace_restored_at"] == record["restored_at"]
    assert "_workspace_context" not in listed and "context" not in listed


@pytest.mark.asyncio
async def test_job_list_and_job_say_until_when_the_files_are_kept(db, monkeypatch):
    # The Job waited 100 days on its snapshot, then a person approved it.
    monkeypatch.delenv("SNAPSHOT_RETENTION_DAYS", raising=False)
    w = await waiting_pod_job(db)
    saved = datetime.now(timezone.utc) - timedelta(days=100)
    await db.merge_snapshot_context(
        str(w.job_id), {"status": "available", "created_at": saved.isoformat()}
    )

    async def dates():
        page = await db.query_jobs(limit=500)
        [listed] = [job for job in page.jobs if str(job["id"]) == str(w.job_id)]
        assert not {"_completed_at", "_updated_at"} & set(listed)
        job = await db.get_job(str(w.job_id))
        return listed["snapshot_kept_until"], snapshot_kept_until(
            job, ended_job_days(job)
        )

    assert await dates() == (None, None)

    assert await db.update_job_status(str(w.job_id), "completed")
    [row] = await db.fetch("SELECT completed_at FROM jobs WHERE id=$1", w.job_id)

    until = (row["completed_at"] + timedelta(days=90)).isoformat()
    assert await dates() == (until, until)


@pytest.mark.asyncio
async def test_resume_during_capture_deletes_nothing(db):
    w = await waiting_pod_job(db)

    async def resume(job_id):
        assert await db.queue_job_for_resume(job_id)

    w.snapshots.hook = resume

    outcome = await w.service.release_job(str(w.job_id))

    assert outcome == ReleaseOutcome("abandoned", "person_acted")
    assert w.snapshots.authority_answers == [False]
    await assert_nothing_deleted(db, w)


@pytest.mark.asyncio
async def test_ide_attach_during_capture_deletes_nothing(db):
    w = await waiting_pod_job(db)

    async def attach(job_id):
        await open_lease(db, w.job_id)

    w.snapshots.hook = attach

    outcome = await w.service.release_job(str(w.job_id))

    assert outcome == ReleaseOutcome("abandoned", "person_acted")
    assert w.snapshots.authority_answers == [False]
    await assert_nothing_deleted(db, w)


@pytest.mark.asyncio
async def test_an_ide_access_lease_during_capture_keeps_the_pod(db):
    """The IDE proxy's own lease, opened the way the proxy opens it, keeps
    the Pod; its row names the Pod's UID."""
    w = await waiting_pod_job(db)
    pod_uid = (await job_row(db, w.job_id))["context"]["workspace_container"][
        "_runtime_incarnation"
    ]

    async def attach(job_id):
        await IdeAccessLease(
            db, owner_id=str(w.job_id), runtime_incarnation=pod_uid
        ).open()

    w.snapshots.hook = attach

    outcome = await w.service.release_job(str(w.job_id))

    assert outcome == ReleaseOutcome("abandoned", "person_acted")
    assert w.snapshots.authority_answers == [False]
    await assert_nothing_deleted(db, w)
    leases = await db.fetch(
        "SELECT holder, runtime_incarnation FROM workspace_access_leases "
        "WHERE owner_kind='job' AND owner_id=$1",
        w.job_id,
    )
    assert len(leases) == 1
    assert leases[0]["holder"].startswith("ws:")
    assert str(leases[0]["runtime_incarnation"]) == pod_uid == w.runtime


@pytest.mark.asyncio
async def test_switch_off_during_capture_drops_the_release(db, monkeypatch):
    w = await waiting_pod_job(db)

    async def switch_off(job_id):
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
        # The next lifecycle tick ends the episode the switch opened.
        assert await reconcile(db, w.job_id) == "exited"

    w.snapshots.hook = switch_off

    outcome = await w.service.release_job(str(w.job_id))

    assert outcome == ReleaseOutcome("abandoned", "switch_off")
    # The capture stopped: the authority said no and nothing was published.
    # The capture handed its record back; there was no earlier snapshot.
    assert w.snapshots.authority_answers == [False]
    assert w.snapshots.checksums == []
    snapshot = (await job_row(db, w.job_id))["context"]["snapshot"]
    assert snapshot == {"status": "capture_failed", "error": CAPTURE_STOPPED_ERROR}
    await assert_nothing_deleted(db, w)


@pytest.mark.asyncio
async def test_resume_after_the_verify_deletes_nothing(db):
    w = await waiting_pod_job(db)

    async def resume(job_id):
        assert await db.queue_job_for_resume(job_id)

    w.snapshots.verify_hook = resume

    outcome = await w.service.release_job(str(w.job_id))

    # Saved and verified; the database's check refused the settle.
    assert len(w.snapshots.checksums) == 1 and len(w.snapshots.verifies) == 1
    assert outcome == ReleaseOutcome("abandoned", "person_acted")
    await assert_nothing_deleted(db, w)
    last = (await job_row(db, w.job_id))["context"]["last_idle_release"]
    assert last["phase"] == "settling"
    assert set(last["durations_ms"]) == {"quiesce", "capture", "verify", "settle"}


def control_that_claims(db, w):
    """The control of a person's Resume; ``claim`` is the first half of it,
    ``finish`` the second. Between them the job's row looks as before but for
    the claim."""
    control = CompletionControl(db, AsyncMock())
    taken = []

    async def claim(job_id):
        taken.append(
            await control.claim_job(
                job_id,
                source="public_resume",
                expected_status="pending_review",
                expected_lane="pinned",
            )
        )

    async def finish():
        [claimed] = taken
        async with control.finish_claim(claimed) as (conn, _job):
            await conn.execute("UPDATE jobs SET status='paused' WHERE id=$1", w.job_id)
        row = await job_row(db, w.job_id)
        assert row["status"] == "paused"
        assert COMPLETION_CONTROL_CLAIM_KEY not in row["context"]

    return SimpleNamespace(claim=claim, finish=finish)


@pytest.mark.asyncio
async def test_a_claim_taken_during_the_capture_keeps_the_pod(db, caplog):
    w = await waiting_pod_job(db)
    control = control_that_claims(db, w)
    w.snapshots.hook = control.claim

    with caplog.at_level(logging.INFO, logger=release_module.logger.name):
        outcome = await w.service.release_job(str(w.job_id))

    assert outcome == ReleaseOutcome("abandoned", "completion_open")
    # The log names the kind of work, which the reason does not.
    [line] = [
        r.getMessage() for r in caplog.records if "control_claim" in r.getMessage()
    ]
    assert str(w.job_id) in line
    assert w.snapshots.authority_answers == [False]
    assert w.snapshots.checksums == []
    await assert_nothing_deleted(db, w)
    await control.finish()


@pytest.mark.asyncio
async def test_a_claim_taken_after_the_verify_keeps_the_pod(db):
    w = await waiting_pod_job(db)
    control = control_that_claims(db, w)
    w.snapshots.verify_hook = control.claim

    outcome = await w.service.release_job(str(w.job_id))

    # Saved and verified; the database's check refused the settle.
    assert len(w.snapshots.checksums) == 1 and len(w.snapshots.verifies) == 1
    assert outcome == ReleaseOutcome("abandoned", "completion_open")
    await assert_nothing_deleted(db, w)
    last = (await job_row(db, w.job_id))["context"]["last_idle_release"]
    assert (last["phase"], last["reason"]) == ("settling", "completion_open")
    await control.finish()


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_after_the_settle_a_late_report_is_refused(db, lane):
    """The other order: the workspace fell asleep first, then the worker (or
    the agent) that ran the job before its wait reports late. Its fence went
    when the wait began, not with the release; this proves that a release
    gives none back, so no command is written that would need the Pod."""
    w = await waiting_pod_job(db)
    fence = {"lease_token": None, "agent_id": str(uuid4())}
    if lane == "stateless":
        # Its batch ended when the job began to wait.
        await add_worker_batch(db, w.job_id, "done")
        fence = {"lease_token": 11, "agent_id": None}
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )
    assert len(w.cluster.deletes) == 1 and "pod" not in w.cluster.resources

    with pytest.raises(CompletionFenceRejected):
        await accept_completion_command(
            db,
            job_id=str(w.job_id),
            payload={
                "status": "completed",
                "should_stop": True,
                "result": {"summary": "late"},
                "freeze_data": {"freeze_type": "job_complete"},
            },
            client_report_id=str(uuid4()),
            requested_by="late-report",
            **fence,
        )

    assert not await db.fetchval(
        "SELECT count(*) FROM job_completion_commands WHERE job_id=$1", w.job_id
    )
    workspace = (await job_row(db, w.job_id))["context"]["workspace_container"]
    assert workspace["status"] == "suspended"


def act_during_the_release(w, monkeypatch, moment, act):
    """Run ``act`` once, right before the check that ``moment`` names."""
    if moment == "before_the_quiesce":
        accepts_writes = w.snapshots.store_accepts_writes

        async def probe():
            await act()
            return await accepts_writes()

        w.snapshots.store_accepts_writes = probe
    elif moment == "during_the_capture":
        w.snapshots.hook = lambda _job_id: act()
    elif moment == "during_the_verify":
        w.snapshots.verify_hook = lambda _job_id: act()
    else:
        assert moment == "before_the_admission"
        advance = release_module.advance_idle_release

        async def advance_then_act(pool, *, phase, **kwargs):
            moved = await advance(pool, phase=phase, **kwargs)
            if phase == "settling":
                await act()
            return moved

        monkeypatch.setattr(release_module, "advance_idle_release", advance_then_act)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "moment",
    [
        "before_the_quiesce",
        "during_the_capture",
        "during_the_verify",
        "before_the_admission",
    ],
)
@pytest.mark.parametrize("child", ["created", "resumed"])
async def test_a_child_that_starts_during_a_release_keeps_the_pod(
    db, monkeypatch, caplog, quiesce, child, moment
):
    """A child on the job's Pod that is created, or was finished and goes on,
    after the release was recorded: the release stops at its next check."""
    w = await waiting_pod_job(db)
    children = []
    if child == "resumed":
        children.append(
            await insert_job(
                db, parent_id=w.job_id, context=INHERITS, status="completed"
            )
        )

    async def start():
        if child == "resumed":
            assert await db.queue_job_for_resume(str(children[0]))
        else:
            children.append(await insert_job(db, parent_id=w.job_id, context=INHERITS))

    act_during_the_release(w, monkeypatch, moment, start)

    with caplog.at_level(logging.INFO, logger=release_module.logger.name):
        outcome = await w.service.release_job(str(w.job_id))

    assert len(children) == 1
    assert outcome == ReleaseOutcome("abandoned", "shared_child")
    assert any(
        str(w.job_id) in r.getMessage() and "shared_child" in r.getMessage()
        for r in caplog.records
    )
    await assert_nothing_deleted(db, w)
    assert bool(quiesce) is (moment != "before_the_quiesce")
    last = (await job_row(db, w.job_id))["context"]["last_idle_release"]
    assert (last["outcome"], last["reason"]) == ("abandoned", "shared_child")


@pytest.mark.asyncio
async def test_children_that_have_ended_do_not_hold_the_release(db):
    w = await waiting_pod_job(db)
    for ended in ("completed", "failed", "cancelled"):
        await insert_job(db, parent_id=w.job_id, context=INHERITS, status=ended)

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )


@pytest.mark.asyncio
async def test_ide_attach_after_the_verify_deletes_nothing(db):
    w = await waiting_pod_job(db)

    async def attach(job_id):
        await open_lease(db, w.job_id)

    w.snapshots.verify_hook = attach

    outcome = await w.service.release_job(str(w.job_id))

    assert len(w.snapshots.checksums) == 1 and len(w.snapshots.verifies) == 1
    assert outcome == ReleaseOutcome("abandoned", "person_acted")
    await assert_nothing_deleted(db, w)


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel", ["before", "between_the_read_and_the_reconcile"])
async def test_a_cancels_reclaim_is_not_carried_out_by_the_release(db, cancel):
    """A release left in ``settling`` without an admitted settle; the job is
    cancelled, and its terminal transition admits its own reclaim of the Pod
    (the workspace record says ``retiring_process_zero`` for it too).
    finish_interrupted must not carry that reclaim out, whether the cancel
    came before it or after it read the job."""
    w = await waiting_pod_job(db)
    record = await record_idle_release(db, job_id=str(w.job_id), wait_seconds=1)
    await db.merge_snapshot_context(
        str(w.job_id),
        {"status": "available", "source_type": "pod", **SNAPSHOT},
    )
    await advance_to(db, w.job_id, record, "settling")
    if cancel == "before":
        assert await db.cancel_job(str(w.job_id))
        context = (await job_row(db, w.job_id))["context"]
        assert context["workspace_container"]["status"] == "retiring_process_zero"
    else:
        read_settled = w.provisioner.get_settled_workspace_suspension

        async def cancel_then_read(owner, **kwargs):
            assert await db.cancel_job(str(w.job_id))
            return await read_settled(owner, **kwargs)

        w.provisioner.get_settled_workspace_suspension = cancel_then_read

    outcome = await w.service.finish_interrupted(str(w.job_id))

    # The store keeps a record whose Pod is being retired; nothing here
    # touched the reclaim.
    assert outcome == ReleaseOutcome("skipped", "settle_pending")
    assert w.cluster.delete_attempts == 0
    [intent] = await db.fetch(
        "SELECT target_disposition,resource_policy,claimed_by,settled_at "
        "FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1",
        w.job_id,
    )
    assert (intent["target_disposition"], intent["resource_policy"]) == (
        "deleted",
        "terminal_reclaim",
    )
    assert intent["claimed_by"] is None and intent["settled_at"] is None
    stored = (await job_row(db, w.job_id))["context"]["idle_release"]
    assert stored["release_id"] == record.release_id


async def job_intents(db, job_id):
    return await db.fetch(
        "SELECT intent_generation,admission_source,target_disposition,"
        "resource_policy,result_kind,claimed_by,settled_at "
        "FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1 ORDER BY intent_generation",
        job_id,
    )


@pytest.mark.asyncio
async def test_a_pending_automatic_suspension_is_not_carried_out_by_the_release(db):
    """A release left in ``settling`` whose own settle was never admitted;
    the lifecycle reaper then admitted its automatic suspension of the same
    Pod. That intent has the release's shape (suspended, preserve, restore
    required) and the workspace record says ``retiring_process_zero`` for it
    too, but it is not the release's: finish_interrupted must not carry it
    out."""
    w = await waiting_pod_job(db)
    record = await record_idle_release(db, job_id=str(w.job_id), wait_seconds=1)
    await db.merge_snapshot_context(
        str(w.job_id),
        {"status": "available", "source_type": "pod", **SNAPSHOT},
    )
    await advance_to(db, w.job_id, record, "settling")
    # What the reaper's prepare_workspace_cleanup_intent writes at the
    # database once the cleanup flag lets it admit (WorkspaceInstanceManager.
    # _delete_owned), with its capture claim since lapsed.
    reaped = await db.prepare_managed_repository_workspace_cleanup_intent(
        str(w.job_id),
        owner_kind="job",
        scope="workspace_container",
        runtime_incarnation=w.runtime,
        target_disposition="suspended",
        reclaim_shared_resources=False,
        pod_uid=w.runtime,
        resources_captured=False,
        suspended_at=datetime.now(timezone.utc).isoformat(),
        snapshot_restore_required=True,
        admission_source="automatic",
        automatic_admission_enabled=True,
        require_idle_owner=True,
    )
    assert reaped["admission_source"] == "automatic"
    context = (await job_row(db, w.job_id))["context"]
    assert context["workspace_container"]["status"] == "retiring_process_zero"

    outcome = await w.service.finish_interrupted(str(w.job_id))

    assert outcome.state != "released"
    assert outcome == ReleaseOutcome("skipped", "settle_pending")
    assert w.cluster.delete_attempts == 0
    [intent] = await job_intents(db, w.job_id)
    assert intent["intent_generation"] == reaped["intent_generation"]
    assert intent["admission_source"] == "automatic"
    assert intent["result_kind"] is None
    assert intent["claimed_by"] is None and intent["settled_at"] is None
    stored = (await job_row(db, w.job_id))["context"]["idle_release"]
    assert (stored["release_id"], stored["phase"]) == (record.release_id, "settling")


@pytest.mark.asyncio
async def test_a_newer_reclaim_after_the_own_settle_is_not_carried_out(db):
    """The release's settle was admitted and its Pod delete failed, so the
    release waits in ``settling``. Between finish_interrupted's read of that
    intent and its reconcile, the pending-intent sweep settles the intent and
    a cancel admits a newer reclaim generation for the same runtime. The
    release finishes on its own settled intent and leaves the reclaim."""
    w = await waiting_pod_job(db)
    w.cluster.fail_deletes = True
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "skipped", "settle_pending"
    )
    release_id = (await job_row(db, w.job_id))["context"]["idle_release"]["release_id"]
    [own] = await job_intents(db, w.job_id)
    assert (own["admission_source"], own["target_disposition"]) == (
        "explicit",
        "suspended",
    )
    w.cluster.fail_deletes = False
    reconcile = w.provisioner.reconcile_workspace_cleanup_intent
    interleaved = []

    async def sweep_and_cancel_first(owner, **kwargs):
        if not interleaved:
            interleaved.append(kwargs)
            swept = await reconcile(
                owner,
                expected_runtime_incarnation=w.runtime,
                intent_generation=own["intent_generation"],
            )
            assert swept.settled
            assert await db.cancel_job(str(w.job_id))
        return await reconcile(owner, **kwargs)

    w.provisioner.reconcile_workspace_cleanup_intent = sweep_and_cancel_first

    outcome = await w.service.finish_interrupted(str(w.job_id))

    assert interleaved, "the reconcile was not reached"
    # The release's own settle is what deleted the Pod, once.
    [delete] = w.cluster.deletes
    assert delete["body"]["preconditions"]["uid"] == w.runtime
    own_now, reclaim = await job_intents(db, w.job_id)
    assert own_now["intent_generation"] == own["intent_generation"]
    assert own_now["result_kind"] == "settled"
    assert reclaim["intent_generation"] > own["intent_generation"]
    assert (reclaim["target_disposition"], reclaim["resource_policy"]) == (
        "deleted",
        "terminal_reclaim",
    )
    assert reclaim["result_kind"] is None
    assert reclaim["claimed_by"] is None and reclaim["settled_at"] is None
    assert outcome == ReleaseOutcome("released", "resumed")
    stored = (await job_row(db, w.job_id))["context"]["idle_release"]
    assert (stored["release_id"], stored["phase"]) == (release_id, "released")


@pytest.mark.asyncio
async def test_a_second_attempt_waits_for_the_backoff(db, monkeypatch):
    w = await waiting_pod_job(db)
    w.snapshots.verify_answer = (False, "hash mismatch")
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "abandoned", "verify_failed"
    )

    # "Not yet" on a wait no runner delay reaches.
    wait_of(monkeypatch, FAR_WAIT)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "skipped", "backoff"
    )
    assert len(w.snapshots.captures) == 1


@pytest.mark.asyncio
async def test_a_store_that_refuses_writes_leaves_a_waiting_job_running(
    db, monkeypatch, quiesce
):
    # The store answers the read and refuses the write probe.
    w = await waiting_pod_job(db)
    w.snapshots.write_answer = False

    outcome = await w.service.release_job(str(w.job_id))

    assert outcome == ReleaseOutcome("abandoned", "store_unreachable")
    assert w.snapshots.manifest_reads == [(str(w.job_id), "jobs", True)]
    assert w.snapshots.write_probes == 1
    # Nothing was stopped, captured or deleted.
    assert quiesce == []
    assert w.snapshots.captures == []
    await assert_nothing_deleted(db, w)
    row = await job_row(db, w.job_id)
    assert row["status"] == "pending_review"
    context = row["context"]
    last = context["last_idle_release"]
    assert (last["outcome"], last["reason"], last["durations_ms"]) == (
        "abandoned",
        "store_unreachable",
        {},
    )
    # No "kept" notice: the job's processes were never stopped.
    assert "workspace_restore" not in context

    # No new offer within the wait: not even the probe is asked again.
    wait_of(monkeypatch, FAR_WAIT)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "skipped", "backoff"
    )
    assert w.snapshots.write_probes == 1
    assert quiesce == []


@pytest.mark.asyncio
async def test_failed_verify_leaves_the_pod(db):
    w = await waiting_pod_job(db)
    w.snapshots.verify_answer = (False, "hash mismatch")

    outcome = await w.service.release_job(str(w.job_id))

    assert outcome == ReleaseOutcome("abandoned", "verify_failed")
    await assert_nothing_deleted(db, w)
    last = (await job_row(db, w.job_id))["context"]["last_idle_release"]
    assert last["reason"] == "verify_failed"
    assert set(last["durations_ms"]) == {"quiesce", "capture", "verify"}


@pytest.mark.asyncio
async def test_a_replaced_record_stops_the_publication(db):
    w = await waiting_pod_job(db)
    foreign = str(uuid4())

    async def replace_record(job_id):
        await db.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{idle_release,release_id}',"
            "to_jsonb($2::text)) WHERE id=$1",
            w.job_id,
            foreign,
        )

    w.snapshots.hook = replace_record

    outcome = await w.service.release_job(str(w.job_id))

    # The capture authority the service passed said no: nothing published,
    # and the capture handed its record back.
    assert w.snapshots.authority_answers == [False]
    assert w.snapshots.checksums == []
    context = (await job_row(db, w.job_id))["context"]
    assert context["snapshot"] == {
        "status": "capture_failed",
        "error": CAPTURE_STOPPED_ERROR,
    }
    # The stored record is not this release's: the store refuses to drop it,
    # and the release says so.
    assert outcome == ReleaseOutcome("skipped", "record_gone")
    assert context["idle_release"]["release_id"] == foreign
    assert w.cluster.delete_attempts == 0
    assert await cleanup_intents(db, w.job_id) == 0


@pytest.mark.asyncio
async def test_cancel_during_capture_does_not_delete_through_the_release(db):
    w = await waiting_pod_job(db)

    async def cancel(job_id):
        assert await db.cancel_job(job_id)

    w.snapshots.hook = cancel

    outcome = await w.service.release_job(str(w.job_id))

    assert outcome.state == "abandoned"
    assert outcome == ReleaseOutcome("abandoned", "person_acted")
    assert w.cluster.delete_attempts == 0
    # The cancel's own terminal transition admits its reclaim; the release
    # admitted no suspension.
    intents = await db.fetch(
        "SELECT target_disposition,resource_policy "
        "FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1",
        w.job_id,
    )
    assert [tuple(intent) for intent in intents] == [("deleted", "terminal_reclaim")]
    context = (await job_row(db, w.job_id))["context"]
    assert "idle_release" not in context
    assert context["last_idle_release"]["reason"] == "person_acted"


@pytest.mark.asyncio
async def test_interrupted_settle_is_finished(db, monkeypatch):
    w = await waiting_pod_job(db)
    real_finish = release_module.finish_idle_release
    failures = []

    async def finish_once_lost(pool, **kwargs):
        if not failures:
            failures.append(kwargs["release_id"])
            raise ConnectionError("orchestrator died before the last write")
        return await real_finish(pool, **kwargs)

    monkeypatch.setattr(release_module, "finish_idle_release", finish_once_lost)

    first = await w.service.release_job(str(w.job_id))

    # The Pod is gone; the store will not drop a release whose settle was
    # admitted, so the record waits for the next turn.
    assert first == ReleaseOutcome("skipped", "settle_pending")
    context = (await job_row(db, w.job_id))["context"]
    assert context["idle_release"]["phase"] == "settling"
    assert context["workspace_container"]["status"] == "suspended"
    assert "last_idle_release" not in context

    second = await w.service.release_job(str(w.job_id))

    assert second == ReleaseOutcome("released", "resumed")
    assert len(w.snapshots.captures) == 1
    assert len(w.cluster.deletes) == 1
    row = await job_row(db, w.job_id)
    assert row["context"]["idle_release"]["phase"] == "released"
    assert (
        row["context"]["idle_release"]["snapshot"]["checksum_sha256"]
        == w.snapshots.checksums[0]
    )
    assert row["context"]["last_idle_release"]["outcome"] == "released"
    assert row["workspace_idle_episode"] is None


@pytest.mark.asyncio
async def test_a_settle_that_cannot_delete_the_pod_yet_stays_settling(db):
    w = await waiting_pod_job(db)
    # The apiserver refuses the delete for the whole first release (the
    # settle and the retry finish_interrupted makes right after it).
    w.cluster.fail_deletes = True

    first = await w.service.release_job(str(w.job_id))

    assert first == ReleaseOutcome("skipped", "settle_pending")
    assert w.cluster.delete_attempts >= 1 and w.cluster.deletes == []
    context = (await job_row(db, w.job_id))["context"]
    assert context["idle_release"]["phase"] == "settling"
    assert context["workspace_container"]["status"] == "retiring_process_zero"
    assert "last_idle_release" not in context
    assert await cleanup_intents(db, w.job_id) == 1

    w.cluster.fail_deletes = False
    second = await w.service.release_job(str(w.job_id))

    assert second == ReleaseOutcome("released", "resumed")
    assert len(w.snapshots.captures) == 1
    [delete] = w.cluster.deletes
    assert delete["body"]["preconditions"]["uid"] == w.runtime
    context = (await job_row(db, w.job_id))["context"]
    assert context["workspace_container"]["status"] == "suspended"
    assert context["idle_release"]["phase"] == "released"


@pytest.mark.asyncio
async def test_a_stale_capture_record_is_abandoned(db, monkeypatch):
    w = await waiting_pod_job(db)
    record = await record_idle_release(db, job_id=str(w.job_id), wait_seconds=1)
    await advance_to(db, w.job_id, record, "captured")
    long_ago = datetime.now(timezone.utc) - timedelta(minutes=20)
    await set_context_key(
        db,
        w.job_id,
        "idle_release",
        {
            **(await job_row(db, w.job_id))["context"]["idle_release"],
            "recorded_at": long_ago.isoformat(),
        },
    )

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "abandoned", "interrupted"
    )
    assert w.snapshots.captures == []
    await assert_nothing_deleted(db, w)

    wait_of(monkeypatch, FAR_WAIT)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "skipped", "backoff"
    )

    wait_of(monkeypatch, 1)
    await asyncio.sleep(ELAPSED)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )
    assert len(w.snapshots.captures) == 1
    released = (await job_row(db, w.job_id))["context"]["idle_release"]
    assert released["release_id"] != record.release_id


@pytest.mark.asyncio
async def test_resume_while_the_release_settles_is_queued_then_restored(
    db, tmp_path, monkeypatch
):
    # That module builds on this one's fixtures, so it is imported here.
    from tests.test_job_workspace_wake_real_postgres import (
        FakeExtract,
        restorable,
        suspension_for,
    )

    w = await waiting_pod_job(db)
    extract = FakeExtract(db)
    dependencies = WakeDependencies(
        store=db, workspace_suspension=suspension_for(db, w, extract)
    )
    deleting, go_on = threading.Event(), threading.Event()
    delete_pod = w.provisioner._core_api.delete_namespaced_pod.side_effect

    def delete_when_told(**kwargs):
        deleting.set()
        assert go_on.wait(20)
        return delete_pod(**kwargs)

    w.provisioner._core_api.delete_namespaced_pod.side_effect = delete_when_told
    release = asyncio.create_task(w.service.release_job(str(w.job_id)))
    try:
        assert await asyncio.to_thread(deleting.wait, 20)
        settling = await job_row(db, w.job_id)
        assert settling["context"]["idle_release"]["phase"] == "settling"
        workspace = settling["context"]["workspace_container"]
        assert workspace["status"] == "retiring_process_zero"
        # The admitted settle shows the open record of the Pod; the marker
        # comes with the settled suspension. The IDE shows the workspace
        # being started from the record.
        assert workspace.get("_snapshot_restore_required") is not True
        assert ide_workspace_wake_state(settling) == "starting"

        # A person's Resume, through the Resume control.
        result = await asyncio.wait_for(
            _operations(tmp_path, store=db).resume_job_internal(
                str(w.job_id),
                user={"id": str(uuid4())},
                job=settling,
                request=JobResumeRequest(feedback="Use a shorter text."),
            ),
            20,
        )

        assert result["status"] == "queued"
        assert result["message"] == (
            "Workspace asleep — queued; it is restored before the agent continues"
        )
        queued = await job_row(db, w.job_id)
        assert queued["status"] == "paused"
        assert queued["context"]["workspace_container"] == workspace
        assert "last_workspace_container" not in queued["context"]
        assert await wake_job_workspace(
            str(w.job_id), dependencies=dependencies, inline=True
        ) == WakeResult(WakeState.RELEASING)
    finally:
        go_on.set()

    assert await asyncio.wait_for(release, 20) == ReleaseOutcome("released", "ok")
    released = (await job_row(db, w.job_id))["context"]["workspace_container"]
    assert (
        released["status"] == "suspended"
        and released["_snapshot_restore_required"] is True
    )

    w.restore = restorable(w, monkeypatch)
    assert await wake_job_workspace(
        str(w.job_id), dependencies=dependencies, inline=True
    ) == WakeResult(WakeState.WAKING)

    row = await job_row(db, w.job_id)
    restored = row["context"]["workspace_container"]
    assert restored["status"] == "ready"
    assert restored["_snapshot_restore_required"] is False
    assert restored["_runtime_incarnation"] == w.restore.created[0] != w.runtime
    assert row["status"] == "paused"
    [call] = extract.calls
    assert call["expected_checksum_sha256"] == w.snapshots.checksums[0]
    assert await wake_job_workspace(
        str(w.job_id), dependencies=dependencies
    ) == WakeResult(WakeState.READY)


# =============================================================================
# A job whose files are on a volume
# =============================================================================

LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])


def phases_written(monkeypatch):
    """The phases the release writes, in order."""
    phases = []
    advance = release_module.advance_idle_release

    async def recording(pool, *, phase, **kwargs):
        written = await advance(pool, phase=phase, **kwargs)
        phases.append((phase, written))
        return written

    monkeypatch.setattr(release_module, "advance_idle_release", recording)
    return phases


async def assert_asleep_on_its_volume(db, w):
    """The Pod is gone, the claim and its files are not, and the wake is told
    to start a new Pod."""
    context = (await job_row(db, w.job_id))["context"]
    workspace = context["workspace_container"]
    assert workspace["status"] == "suspended"
    assert workspace["_snapshot_restore_required"] is True
    assert "pod" not in w.cluster.resources
    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    # The wake looks for the claim this cleanup recorded.
    assert (
        await db.fetchval(
            "SELECT pvc_uid::text FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='job' AND owner_id=$1 AND result_kind='settled'",
            w.job_id,
        )
        == w.claim
    )
    assert w.snapshots.captures == [] and w.snapshots.verifies == []
    assert "snapshot" not in context
    return context


@pytest.mark.asyncio
@LANES
async def test_a_job_on_a_volume_is_released_without_an_archive(
    db, quiesce, monkeypatch, lane
):
    w = await waiting_pod_job(db, volume=True, lane=lane)
    phases = phases_written(monkeypatch)

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )

    context = await assert_asleep_on_its_volume(db, w)
    assert phases == [("quiesced", True), ("settling", True)]
    record = context["idle_release"]
    assert (record["phase"], record["pvc_uid"]) == ("released", w.claim)
    last = context["last_idle_release"]
    assert (last["outcome"], last["reason"]) == ("released", "ok")
    assert set(last["durations_ms"]) == {"quiesce", "settle"}
    # The processes were stopped before the Pod went.
    assert [call["host"] for call in quiesce] == [POD_IP]
    [delete] = w.cluster.deletes
    assert delete["body"]["preconditions"]["uid"] == w.runtime


@pytest.mark.asyncio
@pytest.mark.parametrize("store", ["not_configured", "does_not_answer"])
async def test_a_volume_job_is_released_without_a_store(db, store):
    w = await waiting_pod_job(db, volume=True)
    without = await waiting_pod_job(db)
    for case in (w, without):
        if store == "not_configured":
            case.snapshots.is_available = False
        else:
            case.snapshots.manifest_error = ConnectionError("store away")
            case.snapshots.write_answer = False

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )

    await assert_asleep_on_its_volume(db, w)
    assert w.snapshots.manifest_reads == [] and w.snapshots.write_probes == 0
    # A job without a volume still needs it.
    assert await without.service.release_job(str(without.job_id)) == (
        ReleaseOutcome("skipped", "store_unavailable")
        if store == "not_configured"
        else ReleaseOutcome("abandoned", "store_unreachable")
    )
    await assert_nothing_deleted(db, without)


async def replace_the_claim_of(db, w, where):
    """The job's records name another claim than before."""
    other = str(uuid4())
    if where == "binding":
        # Its creation recorded no claim: only the binding names one.
        await write_past_the_guards(
            db,
            "UPDATE managed_repository_workspace_creation_reservations "
            "SET pvc_uid=NULL WHERE owner_kind='job' AND owner_id=$1",
            w.job_id,
        )
        await write_past_the_guards(
            db,
            "UPDATE jobs SET context=jsonb_set(context,"
            "'{_workspace_binding,backing_id}',to_jsonb($2::text)) WHERE id=$1",
            w.job_id,
            f"k8s-pvc:agent-workspaces:{other}",
        )
    else:
        await write_past_the_guards(
            db,
            "UPDATE managed_repository_workspace_creation_reservations "
            "SET pvc_uid=$2 WHERE owner_kind='job' AND owner_id=$1",
            w.job_id,
            UUID(other),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["binding", "creation"])
async def test_a_replaced_claim_stops_the_settle(db, monkeypatch, where):
    w = await waiting_pod_job(db, volume=True)
    advance = release_module.advance_idle_release

    async def then_the_claim_is_another(pool, *, phase, **kwargs):
        written = await advance(pool, phase=phase, **kwargs)
        if phase == "settling":
            await replace_the_claim_of(db, w, where)
        return written

    monkeypatch.setattr(
        release_module, "advance_idle_release", then_the_claim_is_another
    )

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "abandoned", "settle_refused"
    )
    await assert_nothing_deleted(db, w)
    assert w.cluster.resources["pvc"].metadata.uid == w.claim


@pytest.mark.asyncio
@pytest.mark.parametrize("there", ["another", "none"])
async def test_a_pod_on_another_claim_than_recorded_keeps_running(db, quiesce, there):
    w = await waiting_pod_job(db, volume=True)
    if there == "another":
        w.cluster.resources["pvc"].metadata.uid = str(uuid4())
    else:
        del w.cluster.resources["pvc"]

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "abandoned", "identity_changed"
    )
    await assert_nothing_deleted(db, w)
    assert quiesce == []


@pytest.mark.asyncio
async def test_a_job_that_went_on_after_its_volume_was_lost_sleeps_on_the_new_one(db):
    """A restore never writes the binding: it still names the lost claim. The
    claim that counts is the one the creation of the current Pod recorded."""
    w = await waiting_pod_job(db, volume=True)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{_workspace_binding,backing_id}',to_jsonb($2::text)) WHERE id=$1",
        w.job_id,
        f"k8s-pvc:agent-workspaces:{uuid4()}",
    )

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )

    context = await assert_asleep_on_its_volume(db, w)
    assert context["idle_release"]["pvc_uid"] == w.claim


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "volume, moment",
    [
        (False, "before_the_quiesce"),
        (False, "during_the_capture"),
        (False, "during_the_verify"),
        (False, "before_the_admission"),
        (True, "before_the_admission"),
    ],
)
async def test_a_talk_that_begins_during_a_release_keeps_the_pod(
    db, monkeypatch, volume, moment
):
    w = await waiting_pod_job(db, volume=volume)
    talks = []

    async def ring():
        talks.append(await add_talk(db, w.job_id, "ringing"))

    act_during_the_release(w, monkeypatch, moment, ring)

    outcome = await w.service.release_job(str(w.job_id))

    assert len(talks) == 1
    assert outcome == ReleaseOutcome("abandoned", "live_talk")
    await assert_nothing_deleted(db, w)
    last = (await job_row(db, w.job_id))["context"]["last_idle_release"]
    assert (last["outcome"], last["reason"]) == ("abandoned", "live_talk")


@pytest.mark.asyncio
@pytest.mark.parametrize("work", ["parked", "claim", "leased", "shared_child"])
async def test_open_work_that_starts_during_a_volume_release_keeps_the_pod(
    db, monkeypatch, work
):
    """The settle itself asks once more, under the job's row lock."""
    w = await waiting_pod_job(db, volume=True)

    async def starts():
        if work == "shared_child":
            await insert_job(db, parent_id=w.job_id, context=INHERITS)
        else:
            await start_work(db, w.job_id, work)

    advance = release_module.advance_idle_release

    async def then_work_starts(pool, *, phase, **kwargs):
        written = await advance(pool, phase=phase, **kwargs)
        if phase == "settling":
            await starts()
        return written

    monkeypatch.setattr(release_module, "advance_idle_release", then_work_starts)

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "abandoned", "shared_child" if work == "shared_child" else "completion_open"
    )
    await assert_nothing_deleted(db, w)


@pytest.mark.asyncio
@pytest.mark.parametrize("volume", [False, True], ids=["no-volume", "volume"])
async def test_a_failed_stop_is_said_once_and_keeps_the_pod(
    db, monkeypatch, caplog, volume
):
    w = await waiting_pod_job(db, volume=volume)
    monkeypatch.setattr(
        release_module,
        "quiesce_job_workspace",
        AsyncMock(return_value=QuiesceResult(False, "timeout", None)),
    )
    caplog.set_level(logging.INFO)

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "abandoned", "quiesce_timeout"
    )

    await assert_nothing_deleted(db, w)
    [warning] = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert str(w.job_id) in warning.getMessage() and "timeout" in warning.getMessage()


def lose_the_last_write(monkeypatch):
    """The orchestrator dies before a release's last write, once. Returns the
    ids of the releases it happened to."""
    finish, lost = release_module.finish_idle_release, []

    async def finish_once_lost(pool, **kwargs):
        if not lost:
            lost.append(kwargs["release_id"])
            raise ConnectionError("orchestrator died before the last write")
        return await finish(pool, **kwargs)

    monkeypatch.setattr(release_module, "finish_idle_release", finish_once_lost)
    return lost


@pytest.mark.asyncio
async def test_an_interrupted_settle_on_a_volume_is_finished(db, monkeypatch):
    w = await waiting_pod_job(db, volume=True)
    lose_the_last_write(monkeypatch)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "skipped", "settle_pending"
    )
    context = (await job_row(db, w.job_id))["context"]
    assert context["idle_release"]["phase"] == "settling"
    # An archive of this job from before its volume decides nothing.
    await db.merge_snapshot_context(
        str(w.job_id), {"status": "available", "checksum_sha256": "0" * 64}
    )

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "resumed"
    )

    row = await job_row(db, w.job_id)
    assert row["context"]["idle_release"]["phase"] == "released"
    last = row["context"]["last_idle_release"]
    assert (last["outcome"], last["reason"]) == ("released", "ok")
    assert row["workspace_idle_episode"] is None
    assert w.cluster.resources["pvc"].metadata.uid == w.claim


@pytest.mark.asyncio
async def test_an_interrupted_release_whose_archive_was_replaced_is_closed_without_it(
    db, monkeypatch
):
    from tests.test_job_workspace_wake_real_postgres import (
        FakeExtract,
        restorable,
        suspension_for,
        terminates_when_deleted,
    )

    w = await waiting_pod_job(db)
    lost = lose_the_last_write(monkeypatch)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "skipped", "settle_pending"
    )
    # Another capture replaced the archive after the release's verify.
    await db.merge_snapshot_context(str(w.job_id), {"checksum_sha256": "e" * 64})

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "snapshot_changed"
    )

    row = await job_row(db, w.job_id)
    assert "idle_release" not in row["context"]
    last = row["context"]["last_idle_release"]
    assert (last["outcome"], last["reason"]) == ("released", "snapshot_changed")
    assert last["release_id"] == lost[0]
    assert row["workspace_idle_episode"] is None
    assert row["context"]["workspace_container"]["status"] == "suspended"

    # It wakes, from the archive that is there, and can be released again.
    w.restore = restorable(w, monkeypatch)
    terminates_when_deleted(w)
    extract = FakeExtract(db)
    dependencies = WakeDependencies(
        store=db, workspace_suspension=suspension_for(db, w, extract)
    )
    assert await wake_job_workspace(
        str(w.job_id), dependencies=dependencies, inline=True
    ) == WakeResult(WakeState.WAKING)
    assert await wake_job_workspace(
        str(w.job_id), dependencies=dependencies
    ) == WakeResult(WakeState.READY)
    [call] = extract.calls
    assert call["expected_checksum_sha256"] is None
    assert await reconcile(db, w.job_id) == "entered"
    await asyncio.sleep(ELAPSED)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )


@pytest.mark.asyncio
@LANES
async def test_with_the_switch_off_a_job_on_a_volume_is_left_alone(
    db, quiesce, monkeypatch, lane
):
    w = await waiting_pod_job(db, volume=True, lane=lane)
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    before = await job_row(db, w.job_id)

    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "skipped", "switch_off"
    )

    assert await job_row(db, w.job_id) == before
    assert quiesce == []
    await assert_nothing_deleted(db, w)
