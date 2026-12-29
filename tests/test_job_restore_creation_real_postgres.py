"""A job restore whose new Pod is not created, or whose creation was cut off,
on real PostgreSQL.

Built on ``tests/test_job_workspace_wake_real_postgres.py``: each job is
released by Stage 2's real release service, and the restore that follows is
real (the settled suspension it starts from, the creation reservation and its
re-entry, the publication of the new Pod, the restore-work lease, the restore
record). Faked: the Kubernetes API (:func:`restorable`, made here to refuse,
to start slowly, to fail, or to keep a deleted Pod until its process-zero
finalizer is released, :func:`pods_keep_their_finalizer`), the extract
(:class:`FakeExtract`), and for the
store the S3 client under the real snapshot service. The quiesce is the
recorder of the release suite's autouse fixture: nothing here runs the real
one.
"""

from __future__ import annotations

import asyncio
import io
import json
import logging
import threading
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError, ReadTimeoutError
from kubernetes.client.exceptions import ApiException

from orchestrator.services import thread_retirement
from orchestrator.services import workspace_suspension as suspension_module
from orchestrator.services.container_idle_release import ReleaseOutcome
from orchestrator.services.container_idle_settings import (
    container_restore_start_deadline_seconds,
)
from orchestrator.services.container_provisioner import WorkspaceImagePullError
from orchestrator.services.job_workspace_restore_record import reset_restore_hold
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
    GOES_ON_FROM_GIT,
    MARKER,
    VOLUME_LANES,
    VOLUME_MISSING,
    FakeExtract,
    _ManifestModel,
    assert_awake,
    assert_held_for_its_volume,
    assert_restored,
    cancelled_and_deleted,
    context_of,
    lose_the_claim,
    no_dispatcher_error,  # noqa: F401
    person_resumes,
    released_job,
    restorable,
    restore_reservations,
    runs_again,
    step_past_the_restore_backoff,
    suspension_for,
    teardown_dependencies,
    volume_job,
    wake,
)

db = _db_fixture

NOT_CREATED = "workspace pod was not created"
FAILED_TO_START = "workspace pod failed to start"
STORE_UNAVAILABLE = "snapshot store unavailable"
START_TIMED_OUT = "workspace pod did not start in time"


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
            stop_every_container(pod)
        return pod

    api.side_effect = creating


def pods_start_slowly(w, monkeypatch):
    """Pods start ``Pending`` (:func:`pods_start_as`) and a creation waits a
    second for them (:func:`short_ready_wait`). Returns a function after which
    the Pods the fake cluster creates run and are ready at once again."""
    create = w.provisioner._core_api.create_namespaced_pod
    running = create.side_effect
    pods_start_as(w, "Pending")
    short_ready_wait(w, monkeypatch)

    def start_running():
        create.side_effect = running

    return start_running


def pods_keep_their_finalizer(w):
    """The fake cluster keeps a deleted Pod until its process-zero finalizer
    is released, as Kubernetes keeps every workspace Pod (each carries it): a
    delete marks the Pod terminating, and the provisioner's release of the
    finalizer (a JSON Patch, sent after it recorded the Pod's process zero)
    removes it. Each delete is recorded in ``w.restore.deleted``."""
    resources = w.cluster.resources

    def delete_pod(*, name, body=None, **_):
        pod = resources.get("pod")
        if pod is None or pod.metadata.name != name:
            raise ApiException(status=404)
        assert body["preconditions"]["uid"] == pod.metadata.uid
        w.restore.deleted.append(pod.metadata.uid)
        if pod.metadata.deletion_timestamp is None:
            pod.metadata.deletion_timestamp = datetime.now(timezone.utc)

    def release_finalizer(*, name, body, **_):
        pod = resources["pod"]
        assert {
            "op": "test",
            "path": "/metadata/uid",
            "value": pod.metadata.uid,
        } in body
        assert any(op["op"] == "remove" and "finalizers" in op["path"] for op in body)
        del resources["pod"]
        return pod

    w.provisioner._core_api.delete_namespaced_pod.side_effect = delete_pod
    w.provisioner._core_api.patch_namespaced_pod.side_effect = release_finalizer


def stop_every_container(pod):
    """Every container of ``pod`` exited: its phase is ``Failed`` and each
    declared container reports a terminated state (its process zero)."""
    pod.status.phase = "Failed"
    pod.status.pod_ip = None
    for spec_field, status_field in (
        ("containers", "container_statuses"),
        ("init_containers", "init_container_statuses"),
        ("ephemeral_containers", "ephemeral_container_statuses"),
    ):
        declared = [_ManifestModel(c) for c in getattr(pod.spec, spec_field)]
        setattr(pod.spec, spec_field, declared)
        setattr(
            pod.status,
            status_field,
            [
                SimpleNamespace(
                    name=c["name"],
                    ready=False,
                    started=False,
                    restart_count=0,
                    state=SimpleNamespace(
                        waiting=None,
                        running=None,
                        terminated=SimpleNamespace(exit_code=137, reason="Error"),
                    ),
                )
                for c in declared
            ],
        )


def drain(w):
    """The restore Pod is lost, as a node drain loses it: it is deleted and
    its containers stop. Its finalizer keeps it, terminating, until released
    (:func:`pods_keep_their_finalizer`)."""
    pod = w.cluster.resources["pod"]
    pod.metadata.deletion_timestamp = datetime.now(timezone.utc)
    stop_every_container(pod)
    return pod.metadata.uid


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


async def cleanup_intents_of(db, w, runtime):
    """The cleanup intents of the job's workspace Pod ``runtime``."""
    return [
        dict(row)
        for row in await db.fetch(
            "SELECT * FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='job' AND owner_id=$1 "
            "AND scope='workspace_container' AND runtime_incarnation=$2",
            w.job_id,
            UUID(runtime),
        )
    ]


async def past_the_restore_start_deadline(db, w, runtime):
    """The restore reservation that bound Pod ``runtime`` began its Kubernetes
    writes, issued that Pod's creation and was settled on that Pod, one
    restore start deadline ago, in the database's time."""
    aged = await db.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET external_mutation_started_at = now() - make_interval(secs => $3), "
        "settled_at = now() - make_interval(secs => $3), "
        "external_effects = jsonb_set(external_effects, '{pod,issued_at}', "
        "to_jsonb(now() - make_interval(secs => $3))) "
        "WHERE owner_kind='job' AND owner_id=$1 AND operation_kind='restore' "
        "AND runtime_incarnation=$2",
        w.job_id,
        UUID(runtime),
        container_restore_start_deadline_seconds(),
    )
    assert aged == "UPDATE 1"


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


async def cut_off_and_continue(db, w, *, after, lease, between=None):
    """Cut the first restore's creation at ``after``, then continue it on a
    second service, as a restarted orchestrator would. ``lease`` says whether
    the cut-off reservation's lease is still running or ran out before the
    continuation. ``between`` is called after the cut, before the
    continuation (what changed while the orchestrator was down)."""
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
    if between is not None:
        between()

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
@pytest.mark.parametrize("after", ["created", "bound"])
async def test_a_job_restore_creation_cut_off_keeps_its_plan_after_the_setting_changed(
    db, monkeypatch, after
):
    """Volumes were turned on while the orchestrator was down. The restore
    that continues the cut-off creation plans it as before, without a volume
    as the released Pod had none, so its reservation takes it back."""
    w = await released_job(db, monkeypatch)

    def volumes_on():
        w.provisioner._pvc_enabled = True

    await cut_off_and_continue(db, w, after=after, lease="running", between=volumes_on)

    assert "pvc" not in w.cluster.resources
    w.provisioner._core_api.create_namespaced_persistent_volume_claim.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("after", "pod"),
    [("created", "deleted"), ("bound", "deleted"), ("bound", "drained")],
)
async def test_a_cut_off_creation_whose_pod_is_gone_is_counted_and_closed(
    db, monkeypatch, after, pod
):
    # Nobody was let into the Pod of a wake that did not finish, so its
    # absence is enough: the creation is closed, not entered again, and the
    # next wake makes a new Pod.
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    extract = FakeExtract(db)
    created, cut_off_reservation = await cut_off(db, w, extract, after=after)
    if pod == "deleted":
        del w.cluster.resources["pod"]
    else:
        drain(w)

    second = suspension_for(db, w, extract)
    assert await second.restore_workspace(str(w.job_id)) is False

    restore = await restore_record(db, w)
    assert (restore["attempts"], restore["held"]) == (1, False)
    assert restore["last_error"] == FAILED_TO_START
    # Not re-entered: the fake cluster was asked for one Pod, ever.
    assert w.provisioner._core_api.create_namespaced_pod.call_count == 1
    assert w.restore.created == [created]
    assert extract.calls == []
    [reservation] = await restore_reservations(db, w)
    assert reservation["id"] == cut_off_reservation["id"]
    assert reservation["cancel_requested_at"] is not None
    assert reservation["settled_at"] is not None
    assert "pod" not in w.cluster.resources
    # Asleep: on the lost Pod where the record names it, else as before.
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("suspended", True)
    assert workspace["_runtime_incarnation"] == (
        created if after == "created" else w.runtime
    )
    assert (await job_row(db, w.job_id))["status"] == "pending_review"

    assert await second.restore_workspace(str(w.job_id)) is True

    assert w.provisioner._core_api.create_namespaced_pod.call_count == 2
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", False)
    assert workspace["_runtime_incarnation"] == w.restore.created[-1] != created


@pytest.mark.asyncio
@pytest.mark.parametrize("pod", ["drained", "terminating"])
async def test_a_cut_off_creation_whose_pod_was_drained_is_put_back_to_sleep_and_restored(
    db, monkeypatch, caplog, pod
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    # A Pod whose containers still run is waited for a second, not 20.
    monkeypatch.setattr(suspension_module, "RESTORE_POD_RETIREMENT_TIMEOUT_SECONDS", 1)
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    extract = FakeExtract(db)
    created, cut_off_reservation = await cut_off(db, w, extract, after="created")
    if pod == "drained":
        drain(w)
    else:
        # Being deleted, its containers still stopping.
        w.cluster.resources["pod"].metadata.deletion_timestamp = datetime.now(
            timezone.utc
        )

    second = suspension_for(db, w, extract)
    assert await second.restore_workspace(str(w.job_id)) is False

    restore = await restore_record(db, w)
    assert (restore["attempts"], restore["held"]) == (1, False)
    assert restore["last_error"] == FAILED_TO_START
    assert w.provisioner._core_api.create_namespaced_pod.call_count == 1
    # The lost Pod's retirement cancelled the open reservation.
    [reservation] = await restore_reservations(db, w)
    assert reservation["id"] == cut_off_reservation["id"]
    assert reservation["cancel_requested_at"] is not None
    assert extract.calls == []
    workspace = (await context_of(db, w))["workspace_container"]
    assert workspace[MARKER] is True
    assert workspace["_runtime_incarnation"] == created
    if pod == "terminating":
        # The cleanup waits for the Pod's process zero; the sweep finishes it
        # once the containers have stopped.
        assert workspace["status"] == "retiring_process_zero"
        stop_every_container(w.cluster.resources["pod"])
        await w.provisioner.reconcile_pending_workspace_cleanup_intents()
        workspace = (await context_of(db, w))["workspace_container"]
    assert workspace["status"] == "suspended"
    assert workspace[MARKER] is True
    [retirement] = await cleanup_intents_of(db, w, created)
    assert (retirement["target_disposition"], retirement["result_kind"]) == (
        "suspended",
        "settled",
    )
    assert "pod" not in w.cluster.resources
    row = await job_row(db, w.job_id)
    assert (row["status"], row["assigned_agent_id"]) == ("pending_review", None)

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger=suspension_module.__name__):
        assert await second.restore_workspace(str(w.job_id)) is True

    assert w.provisioner._core_api.create_namespaced_pod.call_count == 2
    [_, restored] = w.restore.created
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", False)
    assert workspace["_runtime_incarnation"] == restored != created
    row = await job_row(db, w.job_id)
    assert (row["status"], row["assigned_agent_id"]) == ("pending_review", None)
    # The cancellation re-claimed the reservation, so the chain cannot read
    # which suspension it was made for: the restore has no expected checksum,
    # and says so.
    [call] = extract.calls
    assert call["expected_checksum_sha256"] is None
    assert [
        r.getMessage()
        for r in caplog.records
        if r.name == suspension_module.__name__ and r.levelno >= logging.WARNING
    ] == [
        f"The restore of job {w.job_id} cannot follow a cancelled restore back "
        "to its released archive; it is restored without the release's checksum"
    ]


@pytest.mark.asyncio
async def test_a_restore_after_a_cancelled_creation_and_one_more_lost_pod_says_it_has_no_checksum(
    db, monkeypatch, caplog
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    extract = FakeExtract(db)
    # B's creation is cut off after the write and B is drained: the
    # retirement cancels B's reservation (a cancellation re-claims it).
    first, _ = await cut_off(db, w, extract, after="created")
    drain(w)
    service = suspension_for(db, w, extract)
    assert await service.restore_workspace(str(w.job_id)) is False
    # C, the next Pod, is lost and put back to sleep normally.
    start_running = pods_start_slowly(w, monkeypatch)
    second = await lose_a_restore_pod(db, w, service)
    suspension = await w.provisioner.get_settled_workspace_suspension(
        w.owner, expected_runtime_incarnation=second
    )
    assert "cancelled_creation_generation" not in json.loads(
        suspension["lifecycle_fingerprint"]
    )

    # D: the restore from C's suspension stops at A's re-claimed reservation.
    start_running()
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger=suspension_module.__name__):
        assert await service.restore_workspace(str(w.job_id)) is True

    [_, _, restored] = w.restore.created
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", False)
    assert workspace["_runtime_incarnation"] == restored not in {first, second}
    [call] = extract.calls
    assert call["expected_checksum_sha256"] is None
    assert [
        r.getMessage()
        for r in caplog.records
        if r.name == suspension_module.__name__ and r.levelno >= logging.WARNING
    ] == [
        f"The restore of job {w.job_id} cannot follow a cancelled restore back "
        "to its released archive; it is restored without the release's checksum"
    ]


def evict(w):
    """The kubelet evicts the restore Pod: its containers are stopped and its
    phase is ``Failed``, and nobody deleted it (no deletion timestamp)."""
    pod = w.cluster.resources["pod"]
    stop_every_container(pod)
    assert pod.metadata.deletion_timestamp is None
    return pod.metadata.uid


@pytest.mark.asyncio
@pytest.mark.parametrize("after", ["created", "bound"])
async def test_a_cut_off_creation_whose_pod_was_evicted_ends_in_a_new_pod_or_a_hold(
    db, monkeypatch, after
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    short_ready_wait(w, monkeypatch)
    extract = FakeExtract(db)
    evicted, cut_off_reservation = await cut_off(db, w, extract, after=after)
    evict(w)
    service = suspension_for(db, w, extract)

    def name(runtime):
        if runtime == evicted:
            return "B"
        if runtime == w.runtime:
            return "A"
        return "new" if runtime in w.restore.created else runtime

    sequence = []
    attempts = 0
    for _ in range(5):
        await step_past_the_restore_backoff(db, w)
        restored = await service.restore_workspace(str(w.job_id))
        context = await context_of(db, w)
        workspace = context["workspace_container"]
        record = context.get("workspace_restore") or {}
        reservations = sorted(
            await restore_reservations(db, w), key=lambda r: r["reservation_generation"]
        )
        sequence.append(
            (
                restored,
                record.get("attempts", 0),
                record.get("held", False),
                record.get("last_error"),
                workspace["status"],
                name(workspace["_runtime_incarnation"]),
                workspace[MARKER],
                [
                    (r["phase"], r["cancel_requested_at"] is not None)
                    for r in reservations
                ],
            )
        )
        if restored or record.get("held"):
            break
        # Every call that does not restore counts exactly one attempt.
        assert record.get("attempts", 0) == attempts + 1, sequence
        attempts += 1
        await w.provisioner.reconcile_pending_workspace_cleanup_intents()
    restored, _, held, last_error, status, runtime, marker, _ = sequence[-1]
    if restored:
        # A new Pod with a restored home.
        assert (status, marker) == ("ready", False)
        assert runtime == "new"
    else:
        # Held, with a visible reason.
        assert held is True and last_error
    assert (await job_row(db, w.job_id))["status"] == "pending_review"
    # Observed, cut after the write or after the bind alike: the evicted Pod
    # is not lost (its object is there, not being deleted), so the call
    # re-enters the open reservation, which settles on it and publishes it;
    # its first attestation is refused, B counts as failed to start and,
    # its object being there, is put back to sleep. No cancellation is ever
    # asked. The next call restores into a new Pod.
    assert sequence == [
        (
            False,
            1,
            False,
            FAILED_TO_START,
            "suspended",
            "B",
            True,
            [("settled", False)],
        ),
        (
            True,
            0,
            False,
            None,
            "ready",
            "new",
            False,
            [("settled", False), ("settled", False)],
        ),
    ]
    assert w.restore.deleted == [evicted]


@pytest.mark.asyncio
async def test_a_retirement_asked_after_the_job_ended_changes_nothing(db, monkeypatch):
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    # The restore's new Pod B is ready with the marker (its extract failed),
    # then it is lost: the state just before a retirement.
    service = suspension_for(db, w, FakeExtract(db, answers=[False]))
    assert await service.restore_workspace(str(w.job_id)) is False
    [lost] = w.restore.created
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", True)
    drain(w)

    # The job is cancelled and its teardown settles B's cleanup.
    assert await db.cancel_job(str(w.job_id)) is True
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    await thread_retirement.archive_and_cleanup_workspace(
        str(w.job_id), dependencies=await teardown_dependencies(db, w)
    )
    before = await job_row(db, w.job_id)
    assert before["status"] == "cancelled"
    workspace = before["context"]["workspace_container"]
    assert (workspace["status"], workspace["_runtime_incarnation"]) == (
        "deleted",
        lost,
    )
    [teardown] = await cleanup_intents_of(db, w, lost)
    assert (teardown["target_disposition"], teardown["result_kind"]) == (
        "deleted",
        "settled",
    )

    # Asked now, the retirement is refused by the database (a settled
    # retired runtime may not be reactivated): nothing is written.
    admitted = await service._retire_unrestored_restore_pod(
        w.owner, runtime_incarnation=lost
    )

    assert admitted is False
    after = await job_row(db, w.job_id)
    assert after["status"] == "cancelled"
    assert after["context"]["workspace_container"] == workspace
    assert await cleanup_intents_of(db, w, lost) == [teardown]
    assert (
        await db.fetch(
            "SELECT id FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='job' AND owner_id=$1 AND result_kind IS NULL",
            w.job_id,
        )
        == []
    )


@pytest.mark.asyncio
async def test_a_custom_image_that_cannot_be_pulled_is_counted_on_each_pass(
    db, monkeypatch
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "2")
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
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
    assert row["status"] == "pending_review"
    assert w.restore.created == [created]
    assert w.provisioner._core_api.create_namespaced_pod.call_count == 2
    assert waits == [created, created]
    assert extract.calls == []
    # The same reservation: each pass re-entered it. The hold gave its Pod
    # back, which cancelled it.
    [given_back] = await restore_reservations(db, w)
    assert given_back["id"] == reservation["id"]
    assert given_back["cancel_requested_at"] is not None
    assert w.restore.deleted == [created]
    assert "pod" not in w.cluster.resources
    workspace = row["context"]["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("suspended", True)
    assert workspace["_runtime_incarnation"] == created
    # The give-back moves the record to `suspended` and leaves the pull
    # failure's message on it.
    assert workspace["error"] == message


@pytest.mark.asyncio
async def test_a_held_pull_failure_gives_its_pod_back(db, monkeypatch, caplog):
    # A creation whose image cannot be pulled never settles: no restore work
    # is ever claimed. At the hold its Pod is given back at once, and the
    # cleanup cancels the creation's open reservation.
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "2")
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    start_running = pods_start_slowly(w, monkeypatch)
    real_wait = w.provisioner._wait_for_ready
    pulls = SimpleNamespace(fail=True)

    async def wait_for_ready(pod_name, **kwargs):
        if not pulls.fail:
            return await real_wait(pod_name, **kwargs)
        raise WorkspaceImagePullError("ErrImagePull (manifest unknown)")

    monkeypatch.setattr(w.provisioner, "_wait_for_ready", wait_for_ready)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    # Below the limit the Pod stays, bound to the open reservation.
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    [pulling] = w.restore.created
    [reservation] = await restore_reservations(db, w)
    assert (reservation["settled_at"], reservation["cancel_requested_at"]) == (
        None,
        None,
    )
    assert str(reservation["runtime_incarnation"]) == pulling
    assert w.restore.deleted == []
    assert await cleanup_intents_of(db, w, pulling) == []

    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, NOT_CREATED
    )

    restore = await restore_record(db, w)
    assert (restore["attempts"], restore["held"]) == (2, True)
    # Deleted with its own UID as the precondition (the fake asserts it),
    # gone once its finalizer was released.
    assert w.restore.deleted == [pulling]
    assert "pod" not in w.cluster.resources
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("suspended", True)
    assert workspace["_runtime_incarnation"] == pulling
    # The record keeps the pull failure's message; the job's view of the
    # hold says why from the restore record's `last_error`.
    assert workspace["error"] == "ErrImagePull (manifest unknown)"
    [retirement] = await cleanup_intents_of(db, w, pulling)
    assert (retirement["target_disposition"], retirement["result_kind"]) == (
        "suspended",
        "settled",
    )
    assert retirement["snapshot_restore_required"] is True
    [cancelled] = await restore_reservations(db, w)
    assert cancelled["id"] == reservation["id"]
    assert cancelled["cancel_requested_at"] is not None
    assert cancelled["restore_work_claimed_by"] is None
    assert extract.calls == []
    assert (await job_row(db, w.job_id))["status"] == "pending_review"

    # Pulls work again: a retry of the held restore starts from the
    # given-back Pod's suspension and restores into a new Pod. The cancelled
    # reservation cannot be followed back to the release, so it has no
    # expected checksum, and says so.
    pulls.fail = False
    start_running()
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger=suspension_module.__name__):
        assert await wake(db, w, service, retry_held=True, inline=True) == WakeResult(
            WakeState.WAKING
        )

    [_, restored] = w.restore.created
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", False)
    # The new Pod's Ready write clears it.
    assert workspace["error"] is None
    assert workspace["_runtime_incarnation"] == restored != pulling
    [call] = extract.calls
    assert call["expected_checksum_sha256"] is None
    assert [
        r.getMessage()
        for r in caplog.records
        if r.name == suspension_module.__name__ and r.levelno >= logging.WARNING
    ] == [
        f"The restore of job {w.job_id} cannot follow a cancelled restore back "
        "to its released archive; it is restored without the release's checksum"
    ]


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
async def test_the_restore_start_deadline_is_read_from_the_reservation_in_database_time(
    db, monkeypatch
):
    monkeypatch.delenv("CONTAINER_RESTORE_START_DEADLINE_SECONDS", raising=False)
    w = await released_job(db, monkeypatch)
    pods_start_as(w, "Pending")
    short_ready_wait(w, monkeypatch)
    service = suspension_for(db, w, FakeExtract(db))
    assert await service.restore_workspace(str(w.job_id)) is False
    [reservation] = await restore_reservations(db, w)
    [created] = w.restore.created
    assert reservation["external_mutation_started_at"] is not None

    async def overdue(owner_id=w.job_id, owner_kind="job", reservation_id=None):
        return await db.restore_start_overdue(
            str(owner_id),
            owner_kind=owner_kind,
            reservation_id=str(reservation_id or reservation["id"]),
            deadline_seconds=900,
        )

    # Just started: within its deadline.
    assert await overdue() is False
    await past_the_restore_start_deadline(db, w, created)
    assert await overdue() is True
    # Another reservation, another owner, another kind of owner: unknown.
    assert await overdue(reservation_id=uuid4()) is False
    assert await overdue(owner_id=uuid4()) is False
    assert await overdue(owner_kind="thread") is False
    # A reservation of the same owner that is not a restore's: not asked about.
    await set_operation_kind(db, reservation["id"], "create")
    assert await overdue() is False
    await set_operation_kind(db, reservation["id"], "restore")
    assert await overdue() is True
    # A reservation that never started its Kubernetes writes has no clock.
    await db.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET external_mutation_started_at = NULL WHERE id=$1",
        reservation["id"],
    )
    assert await overdue() is False


async def set_operation_kind(db, reservation_id, kind):
    assert (
        await db.execute(
            "UPDATE managed_repository_workspace_creation_reservations "
            "SET operation_kind=$2 WHERE id=$1",
            reservation_id,
            kind,
        )
        == "UPDATE 1"
    )


@pytest.mark.asyncio
async def test_a_pod_created_late_in_a_re_entered_reservation_has_its_whole_deadline(
    db, monkeypatch
):
    # A restore reservation whose Pod the cluster refused stays open and is
    # re-entered; its Kubernetes writes may have begun long before the Pod
    # that is finally created. That Pod's deadline counts from the record of
    # its creation (the reservation settled on it), not from the first try.
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    monkeypatch.delenv("CONTAINER_RESTORE_START_DEADLINE_SECONDS", raising=False)
    deadline = container_restore_start_deadline_seconds()
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    refuse_pod_creations(w, times=1)
    pods_start_as(w, "Pending")
    short_ready_wait(w, monkeypatch)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    # The cluster refuses the first Pod: counted, the reservation stays open.
    assert await service.restore_workspace(str(w.job_id)) is False
    [reservation] = await restore_reservations(db, w)
    assert reservation["settled_at"] is None
    assert reservation["external_mutation_started_at"] is not None
    # The refusals went on for a whole deadline.
    await db.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET external_mutation_started_at = now() - make_interval(secs => $2) "
        "WHERE id=$1",
        reservation["id"],
        deadline,
    )

    # The next pass re-enters the reservation and the cluster accepts a Pod,
    # which is still Pending: it is waited for, nothing more is counted.
    assert await service.restore_workspace(str(w.job_id)) is False

    [pending] = w.restore.created
    [settled] = await restore_reservations(db, w)
    assert settled["id"] == reservation["id"]
    assert settled["settled_at"] is not None
    assert str(settled["runtime_incarnation"]) == pending
    assert (
        await db.restore_start_overdue(
            str(w.job_id),
            owner_kind="job",
            reservation_id=str(settled["id"]),
            deadline_seconds=deadline,
        )
        is False
    )
    restore = await restore_record(db, w)
    assert (restore["attempts"], restore["last_error"]) == (1, NOT_CREATED)
    assert w.restore.deleted == []
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace["_runtime_incarnation"]) == (
        "creating",
        pending,
    )

    # Once the Pod's own record is a deadline old, it is counted and put back
    # to sleep.
    await past_the_restore_start_deadline(db, w, pending)
    assert (
        await db.restore_start_overdue(
            str(w.job_id),
            owner_kind="job",
            reservation_id=str(settled["id"]),
            deadline_seconds=deadline,
        )
        is True
    )
    await step_past_the_restore_backoff(db, w)
    assert await service.restore_workspace(str(w.job_id)) is False

    restore = await restore_record(db, w)
    assert (restore["attempts"], restore["last_error"]) == (2, START_TIMED_OUT)
    assert w.restore.deleted == [pending]
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("suspended", True)
    assert extract.calls == []


@pytest.mark.asyncio
async def test_a_restore_pod_that_does_not_start_by_its_deadline_is_counted_and_put_back_to_sleep(
    db, monkeypatch
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    monkeypatch.delenv("CONTAINER_RESTORE_START_DEADLINE_SECONDS", raising=False)
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    start_running = pods_start_slowly(w, monkeypatch)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    # Before its deadline the Pending Pod is waited for: nothing is counted.
    assert await service.restore_workspace(str(w.job_id)) is False
    assert (await restore_record(db, w)).get("attempts", 0) == 0
    [pending] = w.restore.created
    await past_the_restore_start_deadline(db, w, pending)
    await step_past_the_restore_backoff(db, w)

    assert await service.restore_workspace(str(w.job_id)) is False

    row = await job_row(db, w.job_id)
    restore = row["context"]["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (1, False)
    assert restore["last_error"] == START_TIMED_OUT
    workspace = row["context"]["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("suspended", True)
    assert workspace["_runtime_incarnation"] == pending
    # Deleted with its own UID as the precondition (the fake asserts it),
    # gone once its finalizer was released.
    assert w.restore.deleted == [pending]
    assert "pod" not in w.cluster.resources
    [retirement] = await cleanup_intents_of(db, w, pending)
    assert (retirement["target_disposition"], retirement["result_kind"]) == (
        "suspended",
        "settled",
    )
    assert retirement["snapshot_restore_required"] is True
    assert (row["status"], row["assigned_agent_id"]) == ("pending_review", None)
    assert extract.calls == []

    # Pods start again: the next wake starts from the retired Pod's
    # suspension and restores into a new Pod, still expecting the release's
    # checksum.
    start_running()
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", False)
    [_, restored] = w.restore.created
    assert workspace["_runtime_incarnation"] == restored != pending
    [call] = extract.calls
    assert call["expected_checksum_sha256"] == w.snapshots.checksums[0]
    assert (await restore_record(db, w))["attempts"] == 0


@pytest.mark.asyncio
async def test_a_pod_that_never_starts_ends_in_a_hold_without_a_pod(db, monkeypatch):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "2")
    monkeypatch.delenv("CONTAINER_RESTORE_START_DEADLINE_SECONDS", raising=False)
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    pods_start_slowly(w, monkeypatch)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    for counted in (1, 2):
        # A new Pod, Pending: waited for until its deadline, then counted and
        # put back to sleep.
        assert await service.restore_workspace(str(w.job_id)) is False
        assert (await restore_record(db, w)).get("attempts", 0) == counted - 1
        await past_the_restore_start_deadline(db, w, w.restore.created[-1])
        await step_past_the_restore_backoff(db, w)
        assert await service.restore_workspace(str(w.job_id)) is False

    restore = await restore_record(db, w)
    assert (restore["attempts"], restore["held"]) == (2, True)
    assert restore["last_error"] == START_TIMED_OUT
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("suspended", True)
    assert len(set(w.restore.created)) == 2
    assert w.restore.deleted == w.restore.created
    assert "pod" not in w.cluster.resources
    # The hold starts no restore and asks for no Pod.
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, START_TIMED_OUT
    )
    assert len(w.restore.created) == 2
    assert extract.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("pod", ["Failed", "drained", "gone"])
async def test_a_pod_that_failed_to_start_is_counted(db, monkeypatch, pod):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    pods_start_as(w, "Failed" if pod == "Failed" else "Pending")
    short_ready_wait(w, monkeypatch)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    if pod != "Failed":
        # Pending at first: not counted. Then the Pod is drained (its object
        # stays, terminating, until its finalizer is released) or gone from
        # the cluster.
        assert await service.restore_workspace(str(w.job_id)) is False
        assert (await restore_record(db, w)).get("attempts", 0) == 0
        if pod == "drained":
            drain(w)
        else:
            del w.cluster.resources["pod"]
        await step_past_the_restore_backoff(db, w)

    assert await service.restore_workspace(str(w.job_id)) is False

    row = await job_row(db, w.job_id)
    restore = row["context"]["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (1, False)
    assert restore["last_error"] == FAILED_TO_START
    [failed] = w.restore.created
    workspace = row["context"]["workspace_container"]
    assert workspace[MARKER] is True
    assert workspace["_runtime_incarnation"] == failed
    # Put back to sleep: deleted with its own UID as the precondition (the
    # fake asserts it), gone once its finalizer was released. A Pod that is
    # gone already needs no delete: nobody was let into it.
    assert workspace["status"] == "suspended"
    assert w.restore.deleted == ([] if pod == "gone" else [failed])
    assert "pod" not in w.cluster.resources
    assert row["status"] == "pending_review"
    assert extract.calls == []
    # The claimed restore work was released (its 30-second backoff is set).
    [reservation] = await restore_reservations(db, w)
    assert reservation["restore_work_claimed_by"] is None
    assert reservation["restore_work_completed_at"] is None


# =============================================================================
# A restore Pod that is lost is put back to sleep and restored into a new Pod
# =============================================================================


async def lose_a_restore_pod(db, w, service):
    """A restore makes a new Pod that is still starting (nothing counted);
    the Pod is then lost, as a node drain loses it, and the next restore
    counts it and puts the workspace back to sleep. Pods must start slowly
    (:func:`pods_start_slowly`). Returns the lost Pod's UID."""
    assert await service.restore_workspace(str(w.job_id)) is False
    lost = drain(w)
    assert lost == w.restore.created[-1]
    await step_past_the_restore_backoff(db, w)

    assert await service.restore_workspace(str(w.job_id)) is False

    workspace = (await context_of(db, w))["workspace_container"]
    assert workspace["status"] == "suspended"
    assert workspace[MARKER] is True
    assert workspace["_runtime_incarnation"] == lost
    return lost


@pytest.mark.asyncio
async def test_a_restore_pod_lost_after_its_creation_settled_is_put_back_to_sleep_and_restored(
    db, monkeypatch
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    start_running = pods_start_slowly(w, monkeypatch)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    # The new Pod is still starting: nothing is counted.
    assert await service.restore_workspace(str(w.job_id)) is False
    assert (await restore_record(db, w)).get("attempts", 0) == 0
    [lost] = w.restore.created
    drain(w)
    await step_past_the_restore_backoff(db, w)

    assert await service.restore_workspace(str(w.job_id)) is False

    row = await job_row(db, w.job_id)
    restore = row["context"]["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (1, False)
    assert restore["last_error"] == FAILED_TO_START
    workspace = row["context"]["workspace_container"]
    assert workspace["status"] == "suspended"
    assert workspace[MARKER] is True
    assert workspace["_runtime_incarnation"] == lost
    assert workspace.get("suspended_at")
    [retirement] = await cleanup_intents_of(db, w, lost)
    assert retirement["target_disposition"] == "suspended"
    assert retirement["result_kind"] == "settled"
    assert retirement["snapshot_restore_required"] is True

    # Pods start again: the next restore starts from the lost Pod's
    # suspension and restores into a new Pod.
    start_running()
    assert await service.restore_workspace(str(w.job_id)) is True

    row = await job_row(db, w.job_id)
    workspace = row["context"]["workspace_container"]
    assert workspace["status"] == "ready"
    assert workspace[MARKER] is False
    [_, restored] = w.restore.created
    assert workspace["_runtime_incarnation"] == restored != lost
    # The chain of restores leads back to the released Pod: the release's
    # checksum is still expected.
    assert extract.calls[-1]["expected_checksum_sha256"] == w.snapshots.checksums[0]
    assert row["status"] == "pending_review"
    assert row["assigned_agent_id"] is None


@pytest.mark.asyncio
async def test_lost_restore_pods_end_in_a_hold_that_resume_clears(db, monkeypatch):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "2")
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    start_running = pods_start_slowly(w, monkeypatch)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    lost = []
    for _ in range(2):
        lost.append(await lose_a_restore_pod(db, w, service))

    restore = await restore_record(db, w)
    assert (restore["attempts"], restore["held"]) == (2, True)
    assert restore["last_error"] == FAILED_TO_START
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("suspended", True)

    # Resume resets the hold; with Pods starting again the restore makes a
    # third Pod.
    assert await reset_restore_hold(db, job_id=str(w.job_id)) is True
    start_running()
    assert await service.restore_workspace(str(w.job_id)) is True

    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", False)
    [*_, restored] = w.restore.created
    assert len(w.restore.created) == 3 and restored not in lost
    assert workspace["_runtime_incarnation"] == restored
    [call] = extract.calls
    assert call["expected_checksum_sha256"] == w.snapshots.checksums[0]


@pytest.mark.asyncio
async def test_the_checksum_is_still_expected_after_five_lost_pods(
    db, monkeypatch, caplog
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "10")
    w = await released_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    start_running = pods_start_slowly(w, monkeypatch)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    with caplog.at_level(logging.WARNING, logger=suspension_module.__name__):
        lost = []
        for _ in range(5):
            lost.append(await lose_a_restore_pod(db, w, service))
        start_running()
        assert await service.restore_workspace(str(w.job_id)) is True

    assert len(set(lost)) == 5
    assert (await restore_record(db, w))["attempts"] == 0
    [call] = extract.calls
    assert call["expected_checksum_sha256"] == w.snapshots.checksums[0]
    assert not [
        r
        for r in caplog.records
        if r.levelno >= logging.WARNING and "checksum" in r.getMessage()
    ]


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


# =============================================================================
# A claim that goes after the wake began to use it
# =============================================================================


@pytest.mark.asyncio
@VOLUME_LANES
@pytest.mark.parametrize("then", ["goes_on_from_git", "cancelled_and_deleted"])
async def test_a_claim_deleted_while_the_cluster_refused_the_wake_holds_the_job(
    db,
    monkeypatch,
    tmp_path,
    no_dispatcher_error,  # noqa: F811
    lane,
    then,
):
    w = await volume_job(db, monkeypatch, lane=lane)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    cluster = refuse_pod_creations(w)
    await wake(db, w, service, inline=True)
    [armed] = await restore_reservations(db, w)
    assert armed["settled_at"] is None and str(armed["pvc_uid"]) == w.claim
    restore = await restore_record(db, w)
    assert (restore["last_error"], restore["held"]) == (NOT_CREATED, False)

    lose_the_claim(w, "gone")
    cluster.times = 0  # the cluster accepts again
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, VOLUME_MISSING
    )
    await assert_held_for_its_volume(db, w, attempts=2)

    if then == "cancelled_and_deleted":
        await cancelled_and_deleted(db, w, monkeypatch)
        return
    assert await person_resumes(db, tmp_path, monkeypatch, w) == GOES_ON_FROM_GIT
    delivered = await runs_again(db, w, service, monkeypatch, lane)
    [new_claim] = w.new_claims
    assert new_claim != w.claim
    assert_awake(delivered, w, source="git")
    assert extract.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["gone", "deleting"])
@pytest.mark.parametrize("pod", ["starting", "ready"])
async def test_a_claim_deleted_under_the_new_pod_gives_that_pod_back(
    db, monkeypatch, tmp_path, how, pod
):
    """The wake's Pod exists already when its claim goes. It can never be
    used, and a claim being deleted waits for it: it is given back, and the
    job is held. "Go on from Git" then starts from there."""
    w = await volume_job(db, monkeypatch)
    pods_keep_their_finalizer(w)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    if pod == "starting":
        start_running = pods_start_slowly(w, monkeypatch)
        await wake(db, w, service, inline=True)
        start_running()
    else:
        cut = cut_creation(w, "ready")
        waking = asyncio.create_task(wake(db, w, service, inline=True))
        async with asyncio.timeout(20):
            await cut.reached.wait()
        waking.cancel()
        await asyncio.gather(waking, return_exceptions=True)
        cut.undo()
    [lost] = w.restore.created
    lose_the_claim(w, how)

    real_delete = w.provisioner._core_api.delete_namespaced_pod.side_effect

    def delete_and_stop(**kwargs):
        real_delete(**kwargs)
        stop_every_container(w.cluster.resources["pod"])

    w.provisioner._core_api.delete_namespaced_pod.side_effect = delete_and_stop
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, VOLUME_MISSING
    )

    assert w.restore.deleted == [lost]
    held = await restore_record(db, w)
    await assert_held_for_its_volume(db, w, attempts=held["attempts"])
    [retired] = await cleanup_intents_of(db, w, lost)
    assert (retired["result_kind"], str(retired["pvc_uid"])) == ("settled", w.claim)

    if how == "deleting":  # its last Pod is gone: the cluster lets it go
        del w.cluster.resources["pvc"]
    assert await person_resumes(db, tmp_path, monkeypatch, w) == GOES_ON_FROM_GIT
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    assert_awake(await context_of(db, w), w, source="git")
    assert len(w.new_claims) == 1 and extract.calls == []


@pytest.mark.asyncio
async def test_a_claim_that_goes_as_the_creation_takes_it_is_never_made_new(
    db, monkeypatch, tmp_path
):
    """The claim goes after the creation's first look at it: the creation only
    reads it. The wake waits, and counts nothing, until no late answer to that
    creation can arrive; then the job is held."""
    w = await volume_job(db, monkeypatch)
    api = w.provisioner._core_api.read_namespaced_persistent_volume_claim
    answers, reads = api.side_effect, []

    def goes_before_the_third_read(**kwargs):
        reads.append(kwargs)
        if len(reads) == 3:
            lose_the_claim(w, "gone")
        return answers(**kwargs)

    api.side_effect = goes_before_the_third_read
    service = suspension_for(db, w, FakeExtract(db))
    await wake(db, w, service, inline=True)
    assert "pvc" not in w.cluster.resources
    assert (await restore_record(db, w))["attempts"] == 1

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    record = await restore_record(db, w)
    assert (record["attempts"], record["held"]) == (1, False)

    # 90 s later, in the database's time.
    await db.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET external_effects=jsonb_set(external_effects,'{pvc,ambiguity_until}',"
        "to_jsonb(now())) WHERE owner_kind='job' AND owner_id=$1",
        w.job_id,
    )
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, VOLUME_MISSING
    )
    await assert_held_for_its_volume(db, w, attempts=2)
    assert w.restore.created == []
