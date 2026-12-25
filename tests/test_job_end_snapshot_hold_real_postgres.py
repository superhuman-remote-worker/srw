"""The background clean-up and the request that ends a job, on real PostgreSQL.

The migration chain, the terminal-status trigger, the cleanup intents, the
clean-up's replay and the request's teardown are real. Kubernetes, the exec
that reads the Pod's host key and the retirement of the managed ssh-agents are
the fakes of ``tests/test_container_idle_release_real_postgres.py``; the
snapshot service is its ``FakeSnapshots``, whose ``hook`` runs where the real
service reads the home folder over SSH. The quiesce is that module's autouse
recorder: no test here runs the real quiesce, its program or its remote
command.

Other tests' rows stay in the module's database, and each test's fake cluster
knows only its own Pod, so every clean-up pass here lists only the test's own
job (:func:`sweep_sees_only`), and each test judges only its own job.
"""

from __future__ import annotations

import asyncio
import gc
import json
import logging
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from orchestrator.database import job_end_snapshot_hold as hold_bounds
from orchestrator.database.job_end_snapshot_hold import (
    JOB_END_SNAPSHOT_ADMISSION_HOLD_SECONDS,
    JOB_END_SNAPSHOT_LEASE_SECONDS,
    job_end_snapshot_hold_sql,
)
from orchestrator.services import job_workspace_runtime, thread_retirement
from orchestrator.services.container_provisioner import (
    ContainerProvisioner,
    WorkspaceCleanupOutcome,
    WorkspaceTeardownIdentity,
)
from orchestrator.services.job_end_snapshot_hold import JobEndSnapshotHold
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from tests.test_container_idle_release_real_postgres import (
    HOST_KEY,
    FakeSnapshots,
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
from tests.test_container_idle_wait_real_postgres import job_row

db = _db_fixture

CLEANUP_LOGGER = "orchestrator.services.container_provisioner"
HOLD_LOGGER = "orchestrator.services.job_end_snapshot_hold"
RETRYABLE = WorkspaceCleanupOutcome("retryable")


def _json(value):
    return json.loads(value) if isinstance(value, str) else value


async def teardown_dependencies(db, w):
    from orchestrator.services.vm_workspace_policy import vm_needs_release

    return SimpleNamespace(
        store=db,
        container_provisioner=w.provisioner,
        vm_provisioner=SimpleNamespace(lifecycle_available=False),
        recovery_store=SimpleNamespace(),
        docker_provisioner=None,
        get_container_context=job_workspace_runtime.get_container_context,
        get_vm_context=job_workspace_runtime.get_vm_context,
        vm_needs_release=vm_needs_release,
    )


def sweep_sees_only(monkeypatch, db, w):
    """The clean-up's two lists, cut to this test's job.

    The real list runs (with its own conditions) over up to 500 rows; only
    the rows of other tests' jobs are dropped before the clean-up sees them.
    """
    cls = type(db)
    for name in (
        "list_pending_managed_repository_workspace_cleanup_intents",
        "list_pending_managed_repository_workspace_creation_reservations",
    ):
        real = getattr(cls, name)

        async def own_rows(self, *, limit=100, _real=real, **kwargs):
            rows = await _real(self, limit=500, **kwargs)
            return [row for row in rows if str(row["owner_id"]) == str(w.job_id)][
                :limit
            ]

        monkeypatch.setattr(cls, name, own_rows)


async def sweep(w):
    """One pass of the clean-up's replay, as the lifecycle tick runs it."""
    await w.provisioner.reconcile_pending_workspace_cleanup_intents(limit=25)


async def job_intent(db, w):
    """The job's newest ``workspace_container`` cleanup intent."""
    row = await db.fetchrow(
        "SELECT * FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container' "
        "ORDER BY intent_generation DESC LIMIT 1",
        w.job_id,
    )
    if row is None:
        return None
    intent = dict(row)
    intent["lifecycle_fingerprint"] = _json(intent["lifecycle_fingerprint"])
    return intent


async def end_job(db, w, end):
    """End the job by its status change; returns the intent it admitted."""
    if end == "cancelled":
        assert await db.cancel_job(str(w.job_id))
    else:
        assert await db.update_job_status(str(w.job_id), status=end)
    intent = await job_intent(db, w)
    assert intent is not None
    assert intent["settled_at"] is None
    assert intent["lifecycle_fingerprint"]["admitted_by"] == (
        "terminal_owner_transition"
    )
    assert intent["lifecycle_fingerprint"]["runtime_status"] == "ready"
    return intent


async def age_admission(db, intent_id, seconds):
    """Move the admission (and an untouched hold with it) into the past."""
    await db.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET next_attempt_at = next_attempt_at - make_interval(secs => $2), "
        "eligible_after = eligible_after - make_interval(secs => $2) "
        "WHERE id = $1",
        intent_id,
        float(seconds),
    )


async def the_request(db, w, path):
    """The request that ends the job; True when its teardown finished."""
    if path == "job_end_teardown":
        actions = await thread_retirement.archive_and_cleanup_workspace(
            str(w.job_id), dependencies=await teardown_dependencies(db, w)
        )
        return "k8s workspace released" in actions
    identity = await w.provisioner.capture_terminal_workspace_identity(w.owner)
    return await w.provisioner.release_workspace(
        w.owner,
        teardown_identity=identity,
        strict=True,
        require_snapshot=True,
        strict_terminal_snapshot=True,
        terminal_snapshot_generation="1",
        terminal_snapshot_created_at=datetime.now(timezone.utc).isoformat(),
    )


async def reconcile_held(w, intent):
    """The clean-up's loop body for one listed intent."""
    return await w.provisioner.reconcile_workspace_cleanup_intent(
        WorkspaceOwner.job(str(intent["owner_id"])),
        expected_runtime_incarnation=str(intent["runtime_incarnation"]),
        intent_generation=int(intent["intent_generation"]),
        respect_end_snapshot_hold=True,
    )


def logged(caplog, logger, level, text):
    return [
        record
        for record in caplog.records
        if record.name == logger
        and record.levelno == level
        and text in record.getMessage()
    ]


class S36Snapshots(FakeSnapshots):
    """The snapshot service of a captured S36 completion: no earlier terminal
    generation is recorded, so the request captures one. ``probe_hook`` runs
    where the real service asks the store for that generation."""

    def __init__(self, db):
        super().__init__(db)
        self.terminal_reconciles: list[dict] = []
        self.probe_hook = None

    async def reconcile_terminal_snapshot_generation(self, job_id, **kwargs):
        self.terminal_reconciles.append(kwargs)
        if self.probe_hook is not None:
            await self.probe_hook(job_id)
        return (False, None)


async def leased(db, intent_id):
    """Whether the request's lease on the intent lies in the future."""
    return await db.fetchval(
        "SELECT eligible_after > now() "
        "FROM managed_repository_workspace_cleanup_intents WHERE id = $1",
        intent_id,
    )


async def held_until(db, intent_id):
    return await db.fetchval(
        "SELECT eligible_after FROM managed_repository_workspace_cleanup_intents "
        "WHERE id = $1",
        intent_id,
    )


async def eventually(condition, *, deadline=10.0):
    """Wait for ``condition()`` to be true, polling every 50 ms."""
    loop = asyncio.get_running_loop()
    give_up = loop.time() + deadline
    while not await condition():
        assert loop.time() < give_up, "condition not reached within the deadline"
        await asyncio.sleep(0.05)


def hold_tasks(job_id):
    return [
        task
        for task in asyncio.all_tasks()
        if task.get_name() == f"job-end-snapshot-hold:{job_id}" and not task.done()
    ]


def write_waits_after_commit(monkeypatch, db, *, call):
    """The ``call``-th lease write commits and then waits for ``go`` before
    it answers: a write whose answer is still on the wire."""
    real = type(db).hold_job_end_workspace_cleanup
    gate = SimpleNamespace(calls=0, committed=asyncio.Event(), go=asyncio.Event())

    async def write(self, job_id, **kwargs):
        gate.calls += 1
        written = await real(self, job_id, **kwargs)
        if gate.calls == call:
            gate.committed.set()
            await gate.go.wait()
        return written

    monkeypatch.setattr(type(db), "hold_job_end_workspace_cleanup", write)
    return gate


ADMITTED = {
    "owner_status": "cancelled",
    "runtime_status": "ready",
    "admitted_by": "terminal_owner_transition",
}


def _without(key):
    return {name: value for name, value in ADMITTED.items() if name != key}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    (
        "owner_kind",
        "scope",
        "settled",
        "fingerprint",
        "eligible_after",
        "next_attempt_at",
        "held",
    ),
    [
        pytest.param(
            "job", "workspace_container", False, ADMITTED, 0.0, 0.0, True,
            id="fresh-admission-of-a-ready-workspace",
        ),
        pytest.param(
            "job", "workspace_container", False,
            {**ADMITTED, "runtime_status": "retiring_process_zero"}, 0.0, 0.0, True,
            id="second-end-of-a-pod-that-a-clean-up-left",
        ),
        pytest.param(
            "job", "workspace_container", False,
            {**ADMITTED, "runtime_status": "creating"}, 0.0, 0.0, False,
            id="workspace-not-ready",
        ),
        pytest.param(
            "job", "workspace_container", False, _without("runtime_status"),
            0.0, 0.0, False,
            id="no-runtime-status",
        ),
        pytest.param(
            "job", "workspace_container", False, ADMITTED, -601.0, -601.0, False,
            id="admitted-601-seconds-ago",
        ),
        pytest.param(
            "job", "workspace_container", False, ADMITTED, 300.0, -601.0, True,
            id="lease-300-seconds-ahead",
        ),
        pytest.param(
            "job", "workspace_container", False, ADMITTED, -0.5, -1.0, False,
            id="lease-put-back",
        ),
        pytest.param(
            "job", "workspace_container", False, _without("admitted_by"),
            0.0, 0.0, False,
            id="another-admission",
        ),
        pytest.param(
            "thread", "workspace_container", False, ADMITTED, 0.0, 0.0, False,
            id="session-owner",
        ),
        pytest.param(
            "job", "ide", False, ADMITTED, 0.0, 0.0, False,
            id="ide-scope",
        ),
        pytest.param(
            "job", "workspace_container", True, ADMITTED, 0.0, 0.0, False,
            id="settled",
        ),
    ],
)  # fmt: skip
async def test_the_hold_predicate(
    db, owner_kind, scope, settled, fingerprint, eligible_after, next_attempt_at, held
):
    answer = await db.fetchval(
        f"SELECT {job_end_snapshot_hold_sql('a')} FROM (SELECT "
        "$1::text AS owner_kind, $2::text AS scope, "
        "CASE WHEN $3 THEN now() END AS settled_at, "
        "$4::text::jsonb AS lifecycle_fingerprint, "
        "now() + make_interval(secs => $5) AS eligible_after, "
        "now() + make_interval(secs => $6) AS next_attempt_at) AS a",
        owner_kind,
        scope,
        settled,
        json.dumps(fingerprint),
        eligible_after,
        next_attempt_at,
    )

    assert answer is held
    with pytest.raises(ValueError):
        job_end_snapshot_hold_sql("a; drop")


def test_the_hold_predicate_text():
    assert job_end_snapshot_hold_sql("intent") == (
        "COALESCE((intent.owner_kind = 'job' "
        "AND intent.scope = 'workspace_container' "
        "AND intent.settled_at IS NULL "
        "AND intent.lifecycle_fingerprint ->> 'admitted_by' = "
        "'terminal_owner_transition' "
        "AND (intent.eligible_after > now() "
        "OR (intent.lifecycle_fingerprint ->> 'runtime_status' "
        "IN ('ready', 'retiring_process_zero') "
        "AND intent.eligible_after <= intent.next_attempt_at "
        "AND intent.next_attempt_at > now() - make_interval(secs => 600)))), FALSE)"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize(
    ("end", "path"),
    [
        ("cancelled", "job_end_teardown"),
        ("failed", "job_end_teardown"),
        ("completed", "s36_strict_terminal"),
    ],
)
async def test_a_sweep_during_the_job_end_read_deletes_nothing(
    db, monkeypatch, end, path, lane
):
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    snapshots = S36Snapshots(db) if path == "s36_strict_terminal" else w.snapshots
    monkeypatch.setattr(w.provisioner, "_snapshot_service", snapshots)
    await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", w.job_id, lane)
    during = []

    async def sweep_during_the_read(job_id):
        before = w.cluster.delete_attempts
        await sweep(w)
        await sweep(w)
        during.append(
            {
                "delete_attempts": (before, w.cluster.delete_attempts),
                "pod": "pod" in w.cluster.resources,
                "intent": await job_intent(db, w),
            }
        )

    snapshots.hook = sweep_during_the_read
    admitted = await end_job(db, w, end)

    [released] = await asyncio.gather(the_request(db, w, path), return_exceptions=True)

    [read] = during
    assert read["delete_attempts"] == (0, 0)
    assert read["pod"] is True
    # The clean-up's replay did not prepare, claim or delete the intent. (The
    # tick's per-instance paths do prepare and claim it before they read the
    # hold, but they delete nothing either: see
    # test_the_tick_delete_of_a_held_job_end_deletes_nothing_and_the_request_settles.)
    assert read["intent"]["id"] == admitted["id"]
    assert read["intent"]["attempts"] == 0
    assert read["intent"]["claimed_by"] is None
    assert read["intent"]["resources_captured_at"] is None
    # The request read the snapshot and then tore the workspace down itself.
    assert released is True
    assert w.cluster.delete_attempts == 1
    assert "pod" not in w.cluster.resources
    settled = await job_intent(db, w)
    assert settled["id"] == admitted["id"]
    assert settled["result_kind"] == "settled"
    context = (await job_row(db, w.job_id))["context"]
    assert context["snapshot"]["status"] == "available"
    assert context["snapshot"]["checksum_sha256"] == snapshots.checksums[-1]
    assert context["workspace_container"]["status"] == "deleted"
    [capture] = snapshots.captures
    assert capture["expected_host_key_fingerprint"] == HOST_KEY
    if path == "s36_strict_terminal":
        assert [
            call["terminal_generation"] for call in snapshots.terminal_reconciles
        ] == ["1"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("end", "path"),
    [("cancelled", "job_end_teardown"), ("completed", "s36_strict_terminal")],
)
async def test_only_the_request_lease_keeps_the_sweep_off_during_the_read(
    db, monkeypatch, caplog, end, path
):
    """The admission hold is over before the request runs, so during the read
    only the request's own lease keeps the clean-up off. With completion
    commands the lease is taken before the probe for an earlier terminal
    generation, and the clean-up must not cut that off either."""
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    s36 = path == "s36_strict_terminal"
    snapshots = S36Snapshots(db) if s36 else w.snapshots
    monkeypatch.setattr(w.provisioner, "_snapshot_service", snapshots)
    seen = []

    def sweep_and_look(where):
        async def hook(job_id):
            before = w.cluster.delete_attempts
            await sweep(w)
            await sweep(w)
            seen.append(
                {
                    "where": where,
                    "delete_attempts": (before, w.cluster.delete_attempts),
                    "pod": "pod" in w.cluster.resources,
                    "leased": await leased(db, admitted["id"]),
                }
            )

        return hook

    snapshots.hook = sweep_and_look("read")
    if s36:
        snapshots.probe_hook = sweep_and_look("probe")
    admitted = await end_job(db, w, end)
    await age_admission(db, admitted["id"], JOB_END_SNAPSHOT_ADMISSION_HOLD_SECONDS + 1)
    caplog.set_level(logging.WARNING, logger=HOLD_LOGGER)

    [released] = await asyncio.gather(the_request(db, w, path), return_exceptions=True)

    for look in seen:
        assert look["delete_attempts"] == (0, 0), look["where"]
        assert look["pod"] is True, look["where"]
        assert look["leased"] is True, look["where"]
    assert [look["where"] for look in seen] == (["probe", "read"] if s36 else ["read"])
    assert released is True
    assert w.cluster.delete_attempts == 1
    assert (await job_intent(db, w))["result_kind"] == "settled"
    context = (await job_row(db, w.job_id))["context"]
    assert context["snapshot"]["checksum_sha256"] == snapshots.checksums[-1]
    # The lease came after the admission hold had lapsed, and says so.
    assert (
        len(
            logged(
                caplog,
                HOLD_LOGGER,
                logging.WARNING,
                "was free to take the workspace before this request held it",
            )
        )
        == 1
    )


@pytest.mark.asyncio
async def test_the_tick_delete_of_a_held_job_end_deletes_nothing_and_the_request_settles(
    db, monkeypatch, caplog
):
    """The tick's per-instance delete (``drain``, the unhealthy delete,
    ``give_up`` and the reap reach ``_delete_owned``) of a freshly ended job:
    its automatic prepare claims the held intent and records its resources,
    then the guarded reconcile reads the hold and deletes nothing. The
    request's teardown then reads its snapshot and settles that same intent
    as the claim's holder."""
    from orchestrator.services.lifecycle import Instance, WorkspaceInstanceManager

    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    # The tick admits automatic cleanup only where it is switched on.
    monkeypatch.setattr(
        w.provisioner, "_workspace_cleanup_reconciliation_enabled", True
    )
    reconcile = w.provisioner.reconcile_workspace_cleanup_intent
    outcomes = []

    async def recorded_reconcile(owner, **kwargs):
        outcome = await reconcile(owner, **kwargs)
        outcomes.append((kwargs.get("respect_end_snapshot_hold"), outcome))
        return outcome

    monkeypatch.setattr(
        w.provisioner, "reconcile_workspace_cleanup_intent", recorded_reconcile
    )
    admitted = await end_job(db, w, "cancelled")
    manager = WorkspaceInstanceManager(
        container_provisioner=w.provisioner,
        suspension_service=None,
        snapshot_service=w.snapshots,
        db=db,
    )
    instance = Instance(
        kind="workspace",
        id=w.owner.pod_name,
        bound_to=str(w.job_id),
        metadata={
            "labels": {"srw/job-id": str(w.job_id)},
            "pod_uid": w.runtime,
            "job_status": "cancelled",
        },
    )
    caplog.set_level(logging.INFO, logger=CLEANUP_LOGGER)

    await manager.delete(instance, grace_s=10)

    assert outcomes == [(True, RETRYABLE)]
    assert w.cluster.delete_attempts == 0
    assert "pod" in w.cluster.resources
    prepared = await job_intent(db, w)
    assert prepared["id"] == admitted["id"]
    assert prepared["settled_at"] is None
    # What the per-instance path leaves: the resources recorded and the claim
    # of its capture, outside the guard, before the hold was read.
    assert prepared["resources_captured_at"] is not None
    assert prepared["claimed_by"].startswith("cleanup-capture:")
    assert (
        len(
            logged(
                caplog,
                CLEANUP_LOGGER,
                logging.INFO,
                "is left to the request that ended the job",
            )
        )
        == 1
    )

    actions = await thread_retirement.archive_and_cleanup_workspace(
        str(w.job_id), dependencies=await teardown_dependencies(db, w)
    )

    assert "k8s workspace released" in actions
    assert len(w.snapshots.captures) == 1
    assert (await job_row(db, w.job_id))["context"]["snapshot"]["checksum_sha256"] == (
        w.snapshots.checksums[-1]
    )
    assert w.cluster.delete_attempts == 1
    settled = await job_intent(db, w)
    assert settled["id"] == admitted["id"]
    assert settled["result_kind"] == "settled"
    # The request's own reconcile passed no keyword.
    assert outcomes[1:] == [
        (None, WorkspaceCleanupOutcome("settled", settled["intent_generation"]))
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["cancelled", "failed", "completed"])
async def test_in_the_gap_after_the_job_ended_the_sweep_leaves_the_workspace_alone(
    db, monkeypatch, end
):
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    admitted = await end_job(db, w, end)

    await sweep(w)
    await sweep(w)

    assert w.cluster.delete_attempts == 0
    assert "pod" in w.cluster.resources
    intent = await job_intent(db, w)
    assert intent["id"] == admitted["id"]
    assert intent["settled_at"] is None
    assert intent["attempts"] == 0
    assert intent["resources_captured_at"] is None
    listed = await db.list_pending_managed_repository_workspace_cleanup_intents(
        limit=500
    )
    assert admitted["id"] not in {row["id"] for row in listed}
    # The clean-up's loop body, had it listed the intent: under the mutation
    # guard it reads the hold again and leaves the intent.
    assert (
        await w.provisioner.reconcile_workspace_cleanup_intent(
            w.owner,
            expected_runtime_incarnation=w.runtime,
            intent_generation=int(admitted["intent_generation"]),
            respect_end_snapshot_hold=True,
        )
        == RETRYABLE
    )
    assert w.cluster.delete_attempts == 0
    assert await db.job_end_workspace_cleanup_is_held(str(admitted["id"])) is True


@pytest.mark.asyncio
async def test_a_sweep_that_listed_the_intent_before_the_request_took_its_lease_leaves_it_alone(
    db, monkeypatch, caplog
):
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    admitted = await end_job(db, w, "cancelled")
    await age_admission(db, admitted["id"], JOB_END_SNAPSHOT_ADMISSION_HOLD_SECONDS + 1)
    # The admission hold is over: the clean-up lists the intent.
    rows = await db.list_pending_managed_repository_workspace_cleanup_intents(limit=500)
    [row] = [row for row in rows if row["id"] == admitted["id"]]
    # Both at INFO: the capture handler takes the level set last.
    caplog.set_level(logging.INFO, logger=HOLD_LOGGER)
    caplog.set_level(logging.INFO, logger=CLEANUP_LOGGER)

    # Then the request takes its lease, before the clean-up's loop reaches the
    # row.
    hold = JobEndSnapshotHold(db, job_id=str(w.job_id), runtime_incarnation=w.runtime)
    await hold.start()
    try:
        assert (
            len(
                logged(
                    caplog,
                    HOLD_LOGGER,
                    logging.WARNING,
                    "was free to take the workspace before this request held it",
                )
            )
            == 1
        )
        assert await reconcile_held(w, row) == RETRYABLE
        assert w.cluster.delete_attempts == 0
        assert (await job_intent(db, w))["attempts"] == 0
        assert (
            len(
                logged(
                    caplog,
                    CLEANUP_LOGGER,
                    logging.INFO,
                    "is left to the request that ended the job",
                )
            )
            == 1
        )
    finally:
        await hold.close()

    await reconcile_held(w, row)

    assert w.cluster.delete_attempts == 1


@pytest.mark.asyncio
async def test_the_sweep_takes_over_a_job_end_nobody_reads_after_the_admission_hold(
    db, monkeypatch
):
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    admitted = await end_job(db, w, "failed")

    await sweep(w)

    assert w.cluster.delete_attempts == 0

    await age_admission(db, admitted["id"], JOB_END_SNAPSHOT_ADMISSION_HOLD_SECONDS + 1)
    await sweep(w)

    assert w.cluster.delete_attempts == 1
    assert "pod" not in w.cluster.resources
    assert (await job_intent(db, w))["result_kind"] == "settled"


@pytest.mark.asyncio
async def test_the_sweep_takes_over_when_the_request_stops_renewing(db, monkeypatch):
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    admitted = await end_job(db, w, "cancelled")
    written = await db.hold_job_end_workspace_cleanup(
        str(w.job_id),
        runtime_incarnation=w.runtime,
        hold_seconds=JOB_END_SNAPSHOT_LEASE_SECONDS,
    )
    assert written.was_held is True

    await sweep(w)

    assert w.cluster.delete_attempts == 0

    # The request died during its read: its lease runs out, unrenewed.
    await asyncio.sleep(0.05)
    await db.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET eligible_after = next_attempt_at + interval '1 millisecond' "
        "WHERE id = $1",
        admitted["id"],
    )
    assert (
        await db.fetchval(
            "SELECT eligible_after <= now() "
            "FROM managed_repository_workspace_cleanup_intents WHERE id = $1",
            admitted["id"],
        )
        is True
    )
    await sweep(w)

    assert w.cluster.delete_attempts == 1
    assert (await job_intent(db, w))["result_kind"] == "settled"


@pytest.mark.asyncio
async def test_the_request_settles_its_own_cleanup_and_puts_the_hold_back(
    db, monkeypatch
):
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    is_held = type(db).job_end_workspace_cleanup_is_held
    asked = []

    async def counting_is_held(self, intent_id):
        asked.append(intent_id)
        return await is_held(self, intent_id)

    monkeypatch.setattr(type(db), "job_end_workspace_cleanup_is_held", counting_is_held)
    leased_during_the_read = []

    async def read(job_id):
        leased_during_the_read.append(
            await db.fetchval(
                "SELECT eligible_after > now() "
                "FROM managed_repository_workspace_cleanup_intents WHERE id = $1",
                admitted["id"],
            )
        )

    w.snapshots.hook = read
    admitted = await end_job(db, w, "cancelled")

    await thread_retirement.archive_and_cleanup_workspace(
        str(w.job_id), dependencies=await teardown_dependencies(db, w)
    )

    assert leased_during_the_read == [True]
    assert len(w.snapshots.captures) == 1
    assert w.cluster.delete_attempts == 1
    assert (await job_intent(db, w))["result_kind"] == "settled"
    # The request's own reconcile does not ask the hold.
    assert asked == []
    assert [
        task
        for task in asyncio.all_tasks()
        if task.get_name() == f"job-end-snapshot-hold:{w.job_id}"
    ] == []


@pytest.mark.asyncio
async def test_a_job_end_whose_teardown_fails_after_the_read_is_settled_by_the_next_sweep(
    db, monkeypatch
):
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    w.provisioner._retire_managed_repository_agents = AsyncMock(return_value=False)
    admitted = await end_job(db, w, "cancelled")

    with pytest.raises(RuntimeError, match="exact teardown is incomplete"):
        await thread_retirement.archive_and_cleanup_workspace(
            str(w.job_id), dependencies=await teardown_dependencies(db, w)
        )

    assert (await job_row(db, w.job_id))["context"]["snapshot"]["status"] == (
        "available"
    )
    assert w.cluster.delete_attempts == 0
    # The hold was put back when the request returned.
    assert await db.job_end_workspace_cleanup_is_held(str(admitted["id"])) is False

    w.provisioner._retire_managed_repository_agents = AsyncMock(return_value=True)
    await sweep(w)

    assert w.cluster.delete_attempts == 1
    assert (await job_intent(db, w))["result_kind"] == "settled"


@pytest.mark.asyncio
async def test_a_hold_that_cannot_be_written_does_not_stop_the_request(
    db, monkeypatch, caplog
):
    async def database_gone(self, job_id, **kwargs):
        raise RuntimeError("database gone")

    monkeypatch.setattr(type(db), "hold_job_end_workspace_cleanup", database_gone)
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    await end_job(db, w, "cancelled")
    caplog.set_level(logging.WARNING, logger=HOLD_LOGGER)

    actions = await thread_retirement.archive_and_cleanup_workspace(
        str(w.job_id), dependencies=await teardown_dependencies(db, w)
    )

    assert "k8s workspace released" in actions
    assert w.cluster.delete_attempts == 1
    assert (await job_intent(db, w))["result_kind"] == "settled"
    assert (
        len(
            logged(
                caplog,
                HOLD_LOGGER,
                logging.WARNING,
                "could not be written (database gone)",
            )
        )
        == 1
    )


@pytest.mark.asyncio
async def test_a_hold_check_that_fails_leaves_the_intent_for_a_later_pass(
    db, monkeypatch, caplog
):
    async def unreadable(self, intent_id):
        raise RuntimeError("database gone")

    monkeypatch.setattr(type(db), "job_end_workspace_cleanup_is_held", unreadable)
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    admitted = await end_job(db, w, "cancelled")
    caplog.set_level(logging.WARNING, logger=CLEANUP_LOGGER)

    assert await reconcile_held(w, admitted) == RETRYABLE

    assert w.cluster.delete_attempts == 0
    [warning] = logged(
        caplog, CLEANUP_LOGGER, logging.WARNING, "waits for a later pass"
    )
    assert warning.exc_info is not None


@pytest.mark.asyncio
async def test_a_hold_check_without_an_answer_leaves_the_intent_for_a_later_pass(
    db, monkeypatch, caplog
):
    async def no_answer(self, intent_id):
        return None

    monkeypatch.setattr(type(db), "job_end_workspace_cleanup_is_held", no_answer)
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    admitted = await end_job(db, w, "cancelled")
    await age_admission(db, admitted["id"], JOB_END_SNAPSHOT_ADMISSION_HOLD_SECONDS + 1)
    caplog.set_level(logging.WARNING, logger=CLEANUP_LOGGER)

    assert await reconcile_held(w, admitted) == RETRYABLE

    assert w.cluster.delete_attempts == 0
    [warning] = logged(
        caplog, CLEANUP_LOGGER, logging.WARNING, "waits for a later pass"
    )
    assert warning.exc_info is None


@pytest.mark.asyncio
async def test_the_hold_is_renewed_and_stops_at_its_ceiling(db, monkeypatch, caplog):
    monkeypatch.setattr(hold_bounds, "JOB_END_SNAPSHOT_RENEW_SECONDS", 0.1)
    monkeypatch.setattr(hold_bounds, "JOB_END_SNAPSHOT_LEASE_SECONDS", 5)
    monkeypatch.setattr(hold_bounds, "JOB_END_SNAPSHOT_HOLD_MAX_SECONDS", 2)
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    admitted = await end_job(db, w, "cancelled")
    caplog.set_level(logging.WARNING, logger=HOLD_LOGGER)

    hold = JobEndSnapshotHold(db, job_id=str(w.job_id), runtime_incarnation=w.runtime)
    await hold.start()
    try:
        first = await held_until(db, admitted["id"])

        async def renewed():
            return await held_until(db, admitted["id"]) > first

        await eventually(renewed)

        async def stopped_at_the_ceiling():
            return len(
                logged(caplog, HOLD_LOGGER, logging.WARNING, "is no longer renewed")
            ) == 1 and not hold_tasks(w.job_id)

        await eventually(stopped_at_the_ceiling)
        last = await held_until(db, admitted["id"])
        # The renewal has ended; three intervals more write nothing.
        await asyncio.sleep(0.3)
        assert await held_until(db, admitted["id"]) == last
    finally:
        await hold.close()

    assert await db.job_end_workspace_cleanup_is_held(str(admitted["id"])) is False


@pytest.mark.asyncio
async def test_a_renewal_write_in_flight_when_the_request_returns_is_put_back(
    db, monkeypatch
):
    monkeypatch.setattr(hold_bounds, "JOB_END_SNAPSHOT_RENEW_SECONDS", 0.05)
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    admitted = await end_job(db, w, "cancelled")
    # The first renewal (the second write) commits, and its answer waits.
    gate = write_waits_after_commit(monkeypatch, db, call=2)
    hold = JobEndSnapshotHold(db, job_id=str(w.job_id), runtime_incarnation=w.runtime)
    await hold.start()
    first = await held_until(db, admitted["id"])
    await asyncio.wait_for(gate.committed.wait(), 10)
    assert await held_until(db, admitted["id"]) > first

    # The request returns while that answer is on the wire.
    closing = asyncio.create_task(hold.close())
    await asyncio.sleep(0.2)
    gate.go.set()
    await asyncio.wait_for(closing, 10)

    assert await db.job_end_workspace_cleanup_is_held(str(admitted["id"])) is False
    assert await leased(db, admitted["id"]) is False
    assert gate.calls == 2
    assert not hold_tasks(w.job_id)


@pytest.mark.asyncio
async def test_close_returns_at_once_when_no_renewal_write_is_in_flight(
    db, monkeypatch
):
    monkeypatch.setattr(hold_bounds, "JOB_END_SNAPSHOT_RENEW_SECONDS", 30)
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    admitted = await end_job(db, w, "cancelled")
    hold = JobEndSnapshotHold(db, job_id=str(w.job_id), runtime_incarnation=w.runtime)
    await hold.start()
    assert await leased(db, admitted["id"]) is True

    loop = asyncio.get_running_loop()
    began = loop.time()
    await asyncio.wait_for(hold.close(), 10)

    # Far less than one renewal interval: the renewal is not waited out.
    assert loop.time() - began < 5
    assert await db.job_end_workspace_cleanup_is_held(str(admitted["id"])) is False
    assert not hold_tasks(w.job_id)


@pytest.mark.asyncio
async def test_a_request_cancelled_during_its_first_write_still_puts_the_hold_back(
    db, monkeypatch
):
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    admitted = await end_job(db, w, "cancelled")
    await age_admission(db, admitted["id"], JOB_END_SNAPSHOT_ADMISSION_HOLD_SECONDS + 1)
    gate = write_waits_after_commit(monkeypatch, db, call=1)
    hold = JobEndSnapshotHold(db, job_id=str(w.job_id), runtime_incarnation=w.runtime)

    starting = asyncio.create_task(hold.start())
    await asyncio.wait_for(gate.committed.wait(), 10)
    assert await leased(db, admitted["id"]) is True
    starting.cancel()
    await asyncio.sleep(0.2)
    gate.go.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(starting, 10)
    # What ``release_workspace``'s ``finally`` does on the way out.
    await hold.close()

    assert await leased(db, admitted["id"]) is False
    assert await db.job_end_workspace_cleanup_is_held(str(admitted["id"])) is False
    assert not hold_tasks(w.job_id)


@pytest.mark.asyncio
async def test_a_close_cancelled_during_a_renewal_write_puts_the_hold_back_and_stays_cancelled(
    db, monkeypatch
):
    monkeypatch.setattr(hold_bounds, "JOB_END_SNAPSHOT_RENEW_SECONDS", 0.05)
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    admitted = await end_job(db, w, "cancelled")
    gate = write_waits_after_commit(monkeypatch, db, call=2)
    hold = JobEndSnapshotHold(db, job_id=str(w.job_id), runtime_incarnation=w.runtime)
    await hold.start()
    await asyncio.wait_for(gate.committed.wait(), 10)

    closing = asyncio.create_task(hold.close())
    await asyncio.sleep(0.2)
    closing.cancel()
    await asyncio.sleep(0.2)
    gate.go.set()

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(closing, 10)
    assert closing.cancelled()
    assert await db.job_end_workspace_cleanup_is_held(str(admitted["id"])) is False
    assert not hold_tasks(w.job_id)


@pytest.mark.asyncio
async def test_a_write_left_by_a_second_cancellation_has_its_failure_read():
    """A second cancellation ends the wait for a lease write; the write goes
    on alone. If it then fails, its error is read, so Python does not report
    "Task exception was never retrieved". No database: the write is a fake."""
    entered = asyncio.Event()
    go = asyncio.Event()
    writes: list[asyncio.Task] = []

    class _LateFailingWrite:
        async def hold_job_end_workspace_cleanup(self, job_id, **_kwargs):
            writes.append(asyncio.current_task())
            entered.set()
            await go.wait()
            raise RuntimeError("the database went away")

    loop = asyncio.get_running_loop()
    reported: list[dict] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    try:
        hold = JobEndSnapshotHold(
            _LateFailingWrite(), job_id=str(uuid4()), runtime_incarnation=str(uuid4())
        )
        starting = asyncio.create_task(hold.start())
        await asyncio.wait_for(entered.wait(), 10)
        starting.cancel()
        await asyncio.sleep(0.05)
        # The first cancellation waits for the write; the second ends that wait.
        assert not starting.done()
        starting.cancel()
        await asyncio.wait({starting}, timeout=10)
        assert starting.cancelled()
        (write,) = writes
        assert not write.done()

        go.set()
        # Only waited for: the test must not read the write's error itself.
        await asyncio.wait({write}, timeout=10)
        assert write.done() and not write.cancelled()
        del starting, write, hold
        writes.clear()
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(previous)

    assert [
        context.get("message")
        for context in reported
        if "never retrieved" in str(context.get("message"))
    ] == []


@pytest.mark.asyncio
async def test_a_session_owner_takes_no_hold(db):
    provisioner = ContainerProvisioner()
    provisioner._db = db
    exact = WorkspaceTeardownIdentity(
        pod_uid=str(uuid4()), pvc_uid=None, service_uid=None
    )
    no_pod = WorkspaceTeardownIdentity(pod_uid=None, pvc_uid=None, service_uid=None)

    assert (
        provisioner._job_end_snapshot_hold(WorkspaceOwner.session(str(uuid4())), exact)
        is None
    )
    assert (
        provisioner._job_end_snapshot_hold(WorkspaceOwner.job(str(uuid4())), no_pod)
        is None
    )
    assert isinstance(
        provisioner._job_end_snapshot_hold(WorkspaceOwner.job(str(uuid4())), exact),
        JobEndSnapshotHold,
    )
