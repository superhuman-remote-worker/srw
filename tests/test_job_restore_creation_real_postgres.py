"""A job restore whose new Pod is not created, or whose creation was cut off,
on real PostgreSQL.

Built on ``tests/test_job_workspace_wake_real_postgres.py``: each job is
released by Stage 2's real release service, and the restore that follows is
real (the settled suspension it starts from, the creation reservation and its
re-entry, the publication of the new Pod, the restore-work lease, the restore
record). Faked: the Kubernetes API (:func:`restorable`, made here to refuse,
to start slowly or to fail), the extract (:class:`FakeExtract`), and for the
store the S3 client under the real snapshot service. The quiesce is the
recorder of the release suite's autouse fixture: nothing here runs the real
one.
"""

from __future__ import annotations

import asyncio
import io
import json
import threading
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError, ReadTimeoutError
from kubernetes.client.exceptions import ApiException

from orchestrator.services import workspace_suspension as suspension_module
from orchestrator.services.container_idle_release import ReleaseOutcome
from orchestrator.services.container_provisioner import WorkspaceImagePullError
from orchestrator.services.job_workspace_wake import WakeResult, WakeState
from orchestrator.services.snapshot_service import SnapshotService
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService
from tests.test_container_idle_release_real_postgres import (
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    no_cleanup_flag,  # noqa: F401
    one_second_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    quiesce,  # noqa: F401
    switch_on,  # noqa: F401
    waiting_pod_job,
)
from tests.test_container_idle_wait_real_postgres import job_row, write_past_the_guards
from tests.test_job_workspace_wake_real_postgres import (
    ARCHIVE,
    ARCHIVE_SHA256,
    EXTRACT_FAILED,
    MARKER,
    FakeExtract,
    assert_restored,
    context_of,
    released_job,
    restorable,
    restore_reservations,
    step_past_the_restore_backoff,
    suspension_for,
    wake,
)

db = _db_fixture

NOT_CREATED = "workspace pod was not created"
FAILED_TO_START = "workspace pod failed to start"
STORE_UNAVAILABLE = "snapshot store unavailable"


# =============================================================================
# The fake cluster, made to refuse, start slowly, fail or be cut off
# =============================================================================


def quota_refusal(pod_name):
    """The API server's answer to a Pod that exceeds the namespace quota."""
    refusal = ApiException(status=403, reason="Forbidden")
    refusal.body = json.dumps(
        {
            "kind": "Status",
            "apiVersion": "v1",
            "metadata": {},
            "status": "Failure",
            "message": f'pods "{pod_name}" is forbidden: exceeded quota: compute',
            "reason": "Forbidden",
            "details": {"name": pod_name, "kind": "pods"},
            "code": 403,
        }
    )
    return refusal


def refuse_pod_creations(w, times=None):
    """The fake cluster refuses the next ``times`` Pod creates (every one
    while ``times`` is None) with a quota 403. ``refused`` counts them."""
    api = w.provisioner._core_api.create_namespaced_pod
    create = api.side_effect
    cluster = SimpleNamespace(refused=0, times=times)

    def refusing(*, body, **kwargs):
        if cluster.times is None or cluster.refused < cluster.times:
            cluster.refused += 1
            raise quota_refusal(body["metadata"]["name"])
        return create(body=body, **kwargs)

    api.side_effect = refusing
    return cluster


def pods_start_as(w, phase):
    """Every Pod the fake cluster creates is ``Pending`` (scheduled, its image
    being pulled) or ``Failed`` (its container exited) instead of running."""
    api = w.provisioner._core_api.create_namespaced_pod
    create = api.side_effect

    def creating(*, body, **kwargs):
        pod = create(body=body, **kwargs)
        (container,) = pod.status.container_statuses
        pod.status.phase = phase
        container.ready = False
        if phase == "Pending":
            pod.status.pod_ip = None
            container.started = False
            container.state = SimpleNamespace(
                waiting=SimpleNamespace(reason="ContainerCreating"),
                running=None,
                terminated=None,
            )
        else:
            container.started = False
            container.state = SimpleNamespace(
                waiting=None,
                running=None,
                terminated=SimpleNamespace(exit_code=1, reason="Error"),
            )
        return pod

    api.side_effect = creating


def pod_turns_ready(w):
    pod = w.cluster.resources["pod"]
    (container,) = pod.status.container_statuses
    pod.status.phase = "Running"
    pod.status.pod_ip = "10.42.0.100"
    container.ready = True
    container.started = True
    container.state = SimpleNamespace(
        waiting=None, running=SimpleNamespace(), terminated=None
    )


def short_ready_wait(w, monkeypatch):
    """The creation's wait for a Ready Pod is a second (120 s in production)."""
    monkeypatch.setattr(w.provisioner, "_prepared_ready_timeout", lambda _: 1)


def cut_creation(w, after):
    """Stop the restore's creation for good at ``after``: right after it
    bound its new Pod to the reservation (``"bound"``, before the projection
    names it), or right after the projection write of ``"created"`` or
    ``"ready"``. The test cancels it there, as a restart cuts a process."""
    provisioner = w.provisioner
    cut = SimpleNamespace(reached=asyncio.Event())

    async def stop_here():
        cut.reached.set()
        await asyncio.Event().wait()

    if after == "bound":
        name = "_authorize_workspace_creation_runtime"
        real = provisioner._authorize_workspace_creation_runtime

        async def wrapped(*args, **kwargs):
            bound = await real(*args, **kwargs)
            if bound and not cut.reached.is_set():
                await stop_here()
            return bound

    else:
        name = "_set_context"
        real = provisioner._set_context

        async def wrapped(owner, updates):
            written = await real(owner, updates)
            if updates.get("status") == after and not cut.reached.is_set():
                await stop_here()
            return written

    setattr(provisioner, name, wrapped)
    cut.undo = lambda: delattr(provisioner, name)
    return cut


async def restore_record(db, w):
    return (await context_of(db, w)).get("workspace_restore") or {}


async def guard_is_free(db, w):
    """Nobody holds the provisioner's mutation guard of this workspace."""
    async with db.workspace_runtime_mutation_lock(
        str(w.job_id), owner_kind="job", scope="workspace_container", wait=False
    ) as acquired:
        return acquired is True


# =============================================================================
# A refused creation is counted and retried
# =============================================================================


@pytest.mark.asyncio
async def test_a_refused_pod_creation_is_counted_and_retried(db, monkeypatch):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    w = await released_job(db, monkeypatch)
    cluster = refuse_pod_creations(w, times=2)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    suspension = await w.provisioner.get_settled_workspace_suspension(
        w.owner, expected_runtime_incarnation=w.runtime
    )

    for attempt in (1, 2):
        assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

        row = await job_row(db, w.job_id)
        workspace = row["context"]["workspace_container"]
        assert workspace["status"] == "suspended"
        assert workspace[MARKER] is True
        assert workspace["_runtime_incarnation"] == w.runtime
        restore = row["context"]["workspace_restore"]
        assert (restore["attempts"], restore["held"]) == (attempt, False)
        assert restore["last_error"] == NOT_CREATED
        assert row["status"] == "pending_review"
        [reservation] = await restore_reservations(db, w)
        assert reservation["claimed_by"] == f"container-restore:{suspension['id']}"
        assert reservation["settled_at"] is None

    assert cluster.refused == 2
    assert w.restore.created == [] and extract.calls == []

    # The third wake: the cluster accepts the Pod and the restore completes,
    # in the one reservation of the suspension.
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    assert_restored(await context_of(db, w), w)
    assert len(extract.calls) == 1
    [reservation] = await restore_reservations(db, w)
    assert reservation["settled_at"] is not None
    assert str(reservation["runtime_incarnation"]) == w.restore.created[0]


@pytest.mark.asyncio
async def test_refused_creations_end_in_a_hold(db, monkeypatch):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "2")
    w = await released_job(db, monkeypatch)
    cluster = refuse_pod_creations(w)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    statuses = []

    async def statuses_now():
        row = await job_row(db, w.job_id)
        statuses.append(
            (row["status"], row["context"]["workspace_container"]["status"])
        )
        return row["context"]["workspace_restore"]

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    assert (await statuses_now())["held"] is False

    # The second refusal reaches the limit: the inline wake answers HELD.
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, NOT_CREATED
    )
    held = await statuses_now()
    assert (held["attempts"], held["held"]) == (2, True)
    assert held["last_error"] == NOT_CREATED

    # Held: the next wake answers HELD and asks the cluster for nothing.
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, NOT_CREATED
    )
    await statuses_now()
    assert cluster.refused == 2
    assert statuses == [("pending_review", "suspended")] * 3
    [reservation] = await restore_reservations(db, w)
    assert reservation["settled_at"] is None

    # The cluster accepts again; a retry of the held restore restores.
    cluster.times = cluster.refused
    assert await wake(db, w, service, retry_held=True, inline=True) == WakeResult(
        WakeState.WAKING
    )

    assert_restored(await context_of(db, w), w)
    assert len(extract.calls) == 1
    assert (await job_row(db, w.job_id))["status"] == "pending_review"


# =============================================================================
# A creation cut off by a restart is continued in its own reservation
# =============================================================================


async def cut_off(db, w, extract, *, after):
    """Cut the first restore's creation at ``after`` (:func:`cut_creation`).
    Returns the new Pod's UID and the open reservation it left."""
    cut = cut_creation(w, after)
    first = suspension_for(db, w, extract)
    restoring = asyncio.create_task(first.restore_workspace(str(w.job_id)))
    try:
        await asyncio.wait_for(cut.reached.wait(), 30)
    finally:
        restoring.cancel()
        await asyncio.gather(restoring, return_exceptions=True)
        cut.undo()
    assert restoring.cancelled()

    # What the cut left: the new Pod, bound to the open reservation, and the
    # marker. The projection names the Pod once ``created`` was written.
    [created] = w.restore.created
    [cut_off] = await restore_reservations(db, w)
    assert cut_off["settled_at"] is None
    assert cut_off["phase"] == "runtime_bound"
    assert str(cut_off["runtime_incarnation"]) == created
    workspace = (await context_of(db, w))["workspace_container"]
    assert workspace[MARKER] is True
    if after == "bound":
        assert workspace["status"] == "suspended"
        assert workspace["_runtime_incarnation"] == w.runtime
    else:
        assert workspace["status"] == after
        assert workspace["_runtime_incarnation"] == created
        assert workspace["_creation_reservation_id"] == str(cut_off["id"])
    assert extract.calls == []
    # The first process's mutation guard ended with it: its session lock
    # lives on a connection of its own, which the cancelled guard closed.
    assert await guard_is_free(db, w)
    return created, cut_off


async def cut_off_and_continue(db, w, *, after, lease):
    """Cut the first restore's creation at ``after``, then continue it on a
    second service, as a restarted orchestrator would. ``lease`` says whether
    the cut-off reservation's lease is still running or ran out before the
    continuation."""
    extract = FakeExtract(db)
    created, cut_off_reservation = await cut_off(db, w, extract, after=after)
    if lease == "expired":
        # The orchestrator came back after the reservation's 30-minute lease.
        await write_past_the_guards(
            db,
            "UPDATE managed_repository_workspace_creation_reservations "
            "SET created_at=created_at - interval '1 hour', "
            "expires_at=now() - interval '1 second' WHERE id=$1",
            cut_off_reservation["id"],
        )

    # The restarted orchestrator's restore continues the same reservation and
    # takes over the Pod the cut-off creation had made.
    second = suspension_for(db, w, extract)
    assert await second.restore_workspace(str(w.job_id)) is True

    assert w.restore.created == [created]
    # The continuation's create was answered "already exists" and adopted.
    assert w.provisioner._core_api.create_namespaced_pod.call_count == 2
    [reservation] = await restore_reservations(db, w)
    assert reservation["id"] == cut_off_reservation["id"]
    assert reservation["settled_at"] is not None
    assert reservation["result_kind"] == "settled"
    assert str(reservation["runtime_incarnation"]) == created
    if lease == "expired":
        assert reservation["claim_token"] != cut_off_reservation["claim_token"]
    else:
        assert reservation["claim_token"] == cut_off_reservation["claim_token"]
    assert len(extract.calls) == 1
    context = await context_of(db, w)
    assert_restored(context, w)
    assert context["workspace_container"]["_creation_claim_token"] == str(
        reservation["claim_token"]
    )
    assert await restore_record(db, w) == context["workspace_restore"]
    assert context["workspace_restore"]["attempts"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("lease", ["running", "expired"])
async def test_a_creation_cut_off_after_the_created_write_is_continued(
    db, monkeypatch, lease
):
    w = await released_job(db, monkeypatch)
    await cut_off_and_continue(db, w, after="created", lease=lease)


@pytest.mark.asyncio
@pytest.mark.parametrize("lease", ["running", "expired"])
async def test_a_creation_cut_off_after_the_ready_write_is_continued(
    db, monkeypatch, lease
):
    w = await released_job(db, monkeypatch)
    await cut_off_and_continue(db, w, after="ready", lease=lease)


@pytest.mark.asyncio
async def test_a_creation_cut_off_after_the_bind_is_continued(db, monkeypatch):
    # The projection still says `suspended`: the restore starts over from the
    # suspension, finds its reservation bound to a Pod that exists, and
    # re-enters it.
    w = await released_job(db, monkeypatch)
    await cut_off_and_continue(db, w, after="bound", lease="running")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("after", "pod"),
    [("created", "deleted"), ("created", "terminating"), ("bound", "deleted")],
)
async def test_a_cut_off_creation_whose_pod_is_gone_is_counted_and_not_re_entered(
    db, monkeypatch, after, pod
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    w = await released_job(db, monkeypatch)
    extract = FakeExtract(db)
    created, cut_off_reservation = await cut_off(db, w, extract, after=after)
    if pod == "deleted":
        del w.cluster.resources["pod"]
    else:
        w.cluster.resources["pod"].metadata.deletion_timestamp = datetime.now(
            timezone.utc
        )

    second = suspension_for(db, w, extract)
    assert await second.restore_workspace(str(w.job_id)) is False

    restore = await restore_record(db, w)
    assert (restore["attempts"], restore["held"]) == (1, False)
    assert restore["last_error"] == FAILED_TO_START
    # Not re-entered: the fake cluster was asked for one Pod, ever.
    assert w.provisioner._core_api.create_namespaced_pod.call_count == 1
    assert w.restore.created == [created]
    [reservation] = await restore_reservations(db, w)
    assert reservation["id"] == cut_off_reservation["id"]
    assert reservation["settled_at"] is None
    assert extract.calls == []
    assert (await job_row(db, w.job_id))["status"] == "pending_review"


@pytest.mark.asyncio
async def test_a_custom_image_that_cannot_be_pulled_is_counted_on_each_pass(
    db, monkeypatch
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "2")
    w = await released_job(db, monkeypatch)
    pods_start_as(w, "Pending")
    message = (
        "Workspace image registry.example/team/workspace:7 could not be "
        "pulled: ErrImagePull (manifest unknown)"
    )
    waits = []

    async def wait_for_ready(pod_name, **kwargs):
        # The readiness wait's classified pull failure (WorkspaceImagePullError).
        waits.append(kwargs["expected_runtime_incarnation"])
        raise WorkspaceImagePullError(message)

    monkeypatch.setattr(w.provisioner, "_wait_for_ready", wait_for_ready)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    # The first pass creates the Pod; its creation ends without a settled Pod.
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    row = await job_row(db, w.job_id)
    [created] = w.restore.created
    workspace = row["context"]["workspace_container"]
    assert workspace["status"] == "created"
    assert workspace[MARKER] is True
    assert workspace["_runtime_incarnation"] == created
    assert workspace["error"] == message
    restore = row["context"]["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (1, False)
    assert restore["last_error"] == NOT_CREATED
    [reservation] = await restore_reservations(db, w)
    assert reservation["settled_at"] is None

    # The second pass re-enters the open reservation (the create is answered
    # "already exists"), the pull fails again, and the hold is reached.
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, NOT_CREATED
    )

    row = await job_row(db, w.job_id)
    restore = row["context"]["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (2, True)
    assert restore["last_error"] == NOT_CREATED
    assert row["context"]["workspace_container"]["error"] == message
    assert row["status"] == "pending_review"
    assert w.restore.created == [created]
    assert w.provisioner._core_api.create_namespaced_pod.call_count == 2
    assert waits == [created, created]
    assert extract.calls == []
    # The same reservation, still open: each pass re-entered it.
    [still_open] = await restore_reservations(db, w)
    assert still_open["id"] == reservation["id"]
    assert still_open["settled_at"] is None


# =============================================================================
# A new Pod that is not ready
# =============================================================================


@pytest.mark.asyncio
async def test_a_slow_pod_is_not_a_failed_attempt(db, monkeypatch):
    w = await released_job(db, monkeypatch)
    pods_start_as(w, "Pending")
    short_ready_wait(w, monkeypatch)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    assert await service.restore_workspace(str(w.job_id)) is False

    row = await job_row(db, w.job_id)
    workspace = row["context"]["workspace_container"]
    [created] = w.restore.created
    assert workspace["status"] == "creating"
    assert workspace[MARKER] is True
    assert workspace["_runtime_incarnation"] == created
    assert (row["context"].get("workspace_restore") or {}).get("attempts", 0) == 0
    assert extract.calls == []
    # The creation's wait ended on a Pod that is not Ready; its reservation
    # settles on that Pod, which the next wake continues.
    [reservation] = await restore_reservations(db, w)
    assert reservation["settled_at"] is not None

    pod_turns_ready(w)
    # The restore work this call released is offered again after 30 s.
    await step_past_the_restore_backoff(db, w)
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    assert_restored(await context_of(db, w), w)
    assert len(extract.calls) == 1
    assert w.restore.created == [created]


@pytest.mark.asyncio
@pytest.mark.parametrize("pod", ["Failed", "gone"])
async def test_a_pod_that_failed_to_start_is_counted(db, monkeypatch, pod):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    w = await released_job(db, monkeypatch)
    pods_start_as(w, "Failed" if pod == "Failed" else "Pending")
    short_ready_wait(w, monkeypatch)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    if pod == "gone":
        # Pending at first: not counted. Then the Pod is deleted.
        assert await service.restore_workspace(str(w.job_id)) is False
        assert (await restore_record(db, w)).get("attempts", 0) == 0
        del w.cluster.resources["pod"]
        await step_past_the_restore_backoff(db, w)

    assert await service.restore_workspace(str(w.job_id)) is False

    row = await job_row(db, w.job_id)
    restore = row["context"]["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (1, False)
    assert restore["last_error"] == FAILED_TO_START
    workspace = row["context"]["workspace_container"]
    assert workspace["status"] == "creating"
    assert workspace[MARKER] is True
    assert row["status"] == "pending_review"
    assert extract.calls == []
    # The claimed restore work was released (its 30-second backoff is set).
    [reservation] = await restore_reservations(db, w)
    assert reservation["restore_work_claimed_by"] is None
    assert reservation["restore_work_completed_at"] is None


# =============================================================================
# Two callers
# =============================================================================


@pytest.mark.asyncio
async def test_two_callers_do_not_create_twice(db, monkeypatch):
    w = await released_job(db, monkeypatch)
    w.restore.hold = threading.Event()
    extract = FakeExtract(db)
    first, second = suspension_for(db, w, extract), suspension_for(db, w, extract)
    restoring = asyncio.create_task(first.restore_workspace(str(w.job_id)))
    try:
        async with asyncio.timeout(20):
            while not w.restore.holding.is_set():
                await asyncio.sleep(0.01)

        # The first is inside the creation, under the provisioner's guard.
        assert (
            await asyncio.wait_for(second.restore_workspace(str(w.job_id)), 10) is False
        )
        assert (await restore_record(db, w)).get("attempts", 0) == 0
        assert w.restore.created == []

        w.restore.hold.set()
        assert await asyncio.wait_for(restoring, 30) is True
    finally:
        w.restore.hold.set()
        if not restoring.done():
            restoring.cancel()
        await asyncio.gather(restoring, return_exceptions=True)

    assert len(w.restore.created) == 1
    assert w.provisioner._core_api.create_namespaced_pod.call_count == 1
    assert len(extract.calls) == 1
    assert_restored(await context_of(db, w), w)


# =============================================================================
# A store that cannot be reached is named
# =============================================================================


class S3Client:
    """The S3 client under the real snapshot service. It serves the job's
    manifest and archive; ``failures`` maps an object name (``manifest.json``,
    ``env.tar.zst``) to the exception its next read raises."""

    def __init__(self, job_id):
        prefix = f"jobs/{job_id}"
        self.manifest_key = f"{prefix}/manifest.json"
        self.archive_key = f"{prefix}/env.tar.zst"
        self.objects = {
            self.manifest_key: json.dumps(
                {
                    "checksum_sha256": ARCHIVE_SHA256,
                    "size_compressed_bytes": len(ARCHIVE),
                }
            ).encode(),
            self.archive_key: ARCHIVE,
        }
        self.failures: dict[str, Exception] = {}
        self.reads: list[str] = []

    def get_object(self, *, Bucket, Key):
        name = Key.rsplit("/", 1)[-1]
        self.reads.append(name)
        failure = self.failures.pop(name, None)
        if failure is not None:
            raise failure
        if Key not in self.objects:
            raise missing(Key)
        return {"Body": io.BytesIO(self.objects[Key])}


def missing(key):
    return ClientError({"Error": {"Code": "NoSuchKey", "Message": key}}, "GetObject")


async def released_job_with_archive(db, monkeypatch):
    """A released job whose release recorded the SHA-256 of ``ARCHIVE``."""
    w = await waiting_pod_job(db)
    capture = w.snapshots.capture_vm_snapshot

    async def capture_the_archive(job_id, *args, **kwargs):
        captured = await capture(job_id, *args, **kwargs)
        if captured:
            await db.merge_snapshot_context(
                str(job_id), {"checksum_sha256": ARCHIVE_SHA256}
            )
            w.snapshots.checksums[-1] = ARCHIVE_SHA256
        return captured

    w.snapshots.capture_vm_snapshot = capture_the_archive
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    w.restore = restorable(w, monkeypatch)
    return w


@pytest.mark.asyncio
async def test_a_store_that_is_down_is_named(db, monkeypatch, tmp_path):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "10")
    monkeypatch.setenv("SNAPSHOT_TMPDIR", str(tmp_path))
    w = await released_job_with_archive(db, monkeypatch)
    s3 = S3Client(w.job_id)
    snapshots = SnapshotService()
    snapshots._available = True
    snapshots._bucket = "srw-snapshots"
    snapshots._s3 = s3
    extracted = []

    async def stream_extract(host, port, tar_path, **kwargs):
        with open(tar_path, "rb") as archive:
            extracted.append(archive.read())
        return 0, ""

    monkeypatch.setattr(suspension_module, "stream_extract_snapshot", stream_extract)
    monkeypatch.setattr(suspension_module, "resolve_ssh_key_path", lambda: None)
    service = WorkspaceSuspensionService()
    service.connect(db, snapshots, w.provisioner)

    async def wake_once(*, reads):
        s3.reads.clear()
        await step_past_the_restore_backoff(db, w)
        assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
        assert s3.reads == reads
        row = await job_row(db, w.job_id)
        assert row["status"] == "pending_review"
        assert row["context"]["workspace_container"]["status"] != "failed"
        return row["context"]["workspace_restore"]

    # With the released archive's checksum the manifest is read first: the
    # store does not answer it.
    s3.failures["manifest.json"] = EndpointConnectionError(
        endpoint_url="http://srw-garage:3900/srw-snapshots/manifest.json"
    )
    restore = await wake_once(reads=["manifest.json"])
    assert (restore["attempts"], restore["last_error"]) == (1, STORE_UNAVAILABLE)

    # A manifest that names another archive is a checksum mismatch, and a
    # missing manifest is not a store that is down.
    s3.objects[s3.manifest_key] = json.dumps({"checksum_sha256": "0" * 64}).encode()
    restore = await wake_once(reads=["manifest.json"])
    assert (restore["attempts"], restore["last_error"]) == (2, EXTRACT_FAILED)
    del s3.objects[s3.manifest_key]
    restore = await wake_once(reads=["manifest.json"])
    assert (restore["attempts"], restore["last_error"]) == (3, EXTRACT_FAILED)

    # A restore without an expected checksum (the release record is gone)
    # reads the archive through the download: it times out.
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=context - 'idle_release' WHERE id=$1",
        w.job_id,
    )
    s3.objects[s3.manifest_key] = json.dumps(
        {"checksum_sha256": ARCHIVE_SHA256, "size_compressed_bytes": len(ARCHIVE)}
    ).encode()
    s3.failures["env.tar.zst"] = ReadTimeoutError(
        endpoint_url="http://srw-garage:3900/srw-snapshots/env.tar.zst"
    )
    restore = await wake_once(reads=["manifest.json", "env.tar.zst"])
    assert (restore["attempts"], restore["last_error"]) == (4, STORE_UNAVAILABLE)
    assert extracted == []
    assert list(tmp_path.iterdir()) == []

    # The store answers again: the restore completes.
    await wake_once(reads=["manifest.json", "env.tar.zst"])
    assert extracted == [ARCHIVE]
    assert_restored(await context_of(db, w), w)
    assert len(await restore_reservations(db, w)) == 1
