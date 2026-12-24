"""The release service's order of steps and its reasons, every collaborator faked.

The store functions, the provisioner, the snapshot service, the suspension
service and the quiesce are recorders that share one call list. The store
fakes answer as the real store does: an advance or an abandon of a record
that is not this release's is refused, and so is the abandon of a settle the
database admitted. The quiesce is always the recorder: no test here runs the
real quiesce, its program or its remote command.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import logging
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest

from orchestrator.services import container_idle_release as release_module
from orchestrator.services.container_idle_release import (
    ContainerIdleReleaseService,
    ReleaseOutcome,
)
from orchestrator.services.container_idle_release_store import (
    IDLE_RELEASE_PHASES,
    IDLE_RELEASE_STALE_SECONDS,
    IdleReleaseRecord,
    idle_release_from_context,
    idle_release_settle_admitted,
)
from orchestrator.services.container_provisioner import (
    WorkspaceCleanupOutcome,
    WorkspaceRuntimeAttestation,
    WorkspaceRuntimeAuthorityError,
    WorkspaceTeardownIdentity,
)
from orchestrator.services.job_workspace_quiesce import QuiesceResult
from orchestrator.services.snapshot_service import SnapshotStoreUnreachable
from orchestrator.services.workspace_lifecycle import WorkspaceOwner

JOB_ID = str(uuid4())
POD_UID = str(uuid4())
POD_IP = "10.42.0.7"
FINGERPRINT = "SHA256:" + "F" * 43
CHECKSUM = "c" * 64
SNAPSHOT = {
    "status": "available",
    "source_type": "pod",
    "checksum_sha256": CHECKSUM,
    "size_compressed_bytes": 2048,
    "created_at": "2026-12-02T03:00:00+00:00",
}
VERIFIED = {
    "checksum_sha256": CHECKSUM,
    "size_compressed_bytes": 2048,
    "created_at": "2026-12-02T03:00:00+00:00",
}
DURATION_KEYS = {"quiesce", "capture", "verify", "settle"}
# The pending intent a release's admitted settle leaves.
SETTLE_INTENT = {
    "intent_generation": 7,
    "result_kind": None,
    "admission_source": "explicit",
    "target_disposition": "suspended",
    "resource_policy": "preserve",
    "snapshot_restore_required": True,
    "reclaim_shared_resources": False,
}
# What a job's terminal transition admits, or turns a pending suspension into.
TERMINAL_RECLAIM = {
    "intent_generation": 8,
    "result_kind": None,
    "admission_source": "explicit",
    "target_disposition": "deleted",
    "resource_policy": "terminal_reclaim",
    "snapshot_restore_required": False,
    "reclaim_shared_resources": True,
}
# The lifecycle reaper's suspension of the same Pod: the release's shape,
# admitted automatically.
AUTOMATIC_SUSPENSION = {**SETTLE_INTENT, "admission_source": "automatic"}


def _iso(moment):
    return moment.astimezone(timezone.utc).isoformat()


def a_record(*, phase="recorded", age_seconds=0.0):
    return IdleReleaseRecord(
        release_id=str(uuid4()),
        phase=phase,
        wait_status="pending_review",
        episode_id=str(uuid4()),
        episode_revision=3,
        runtime_incarnation=POD_UID,
        workspace_generation=str(uuid4()),
        ssh_host_key_fingerprint=FINGERPRINT,
        recorded_at=_iso(datetime.now(timezone.utc) - timedelta(seconds=age_seconds)),
    )


class World:
    """The job's row and every collaborator's answer; one call list."""

    def __init__(self):
        self.calls: list[str] = []
        self.reads = 0
        self.job_missing = False
        self.status = "pending_review"
        self.context = {
            "workspace_container": {
                "status": "ready",
                "provisioner": "k8s",
                "_runtime_incarnation": POD_UID,
            }
        }
        self.record = a_record()
        self.record_answer: IdleReleaseRecord | str | BaseException = self.record
        # Answers of idle_release_authority, in order; the last one repeats.
        # An exception in the list is raised.
        self.authority: list = [True]
        self.authority_calls: list[tuple[str, str]] = []
        # The unfinished execution work that alone took the authority away.
        self.open_work: str | BaseException | None = None
        self.identity = WorkspaceTeardownIdentity(
            pod_uid=POD_UID, pvc_uid=None, service_uid=None
        )
        self.identity_error: BaseException | None = None
        self.identity_calls: list[dict] = []
        self.during_identity = None
        self.attestation = WorkspaceRuntimeAttestation(
            backing_id=f"k8s-pod:agent-workspaces:{uuid4()}",
            workspace_generation=str(uuid4()),
            runtime_incarnation=POD_UID,
            ssh_host_key_fingerprint=FINGERPRINT,
            host=POD_IP,
            pod_ip=POD_IP,
            port=30022,
        )
        self.attest_error: BaseException | None = None
        self.quiesce_answer = QuiesceResult(True, "ok", 0)
        self.quiesce_error: BaseException | None = None
        self.quiesce_calls: list[dict] = []
        self.during_quiesce = None
        self.during_capture = None
        self.capture_result = True
        self.capture_writes: dict | None = dict(SNAPSHOT)
        self.capture_calls: list[dict] = []
        # The release's reads of the snapshot store, and the error they raise.
        # (owner, entity type, raise_unreachable, store_check)
        self.manifest_reads: list[tuple[str, str, bool, bool]] = []
        self.manifest_error: BaseException | None = None
        self.during_manifest_read = None
        # The release's write probes, each as (store reads before it, the
        # calls before it), and what the probe answers.
        self.write_probes: list[tuple[int, list[str]]] = []
        self.write_answer = True
        self.verify_answer = (True, "ok")
        # The checksum the stored manifest names.
        self.manifest_checksum = CHECKSUM
        self.after_verify = None
        self.verify_calls: list[tuple] = []
        self.during_settle = None
        self.settle_result = True
        self.settle_calls: list[dict] = []
        self.settled_intent: dict | None = None
        self.settled_error: BaseException | None = None
        self.pending_intent: dict | None = dict(SETTLE_INTENT)
        self.reconcile_outcome: object = WorkspaceCleanupOutcome("retryable")
        self.reconcile_error: BaseException | None = None
        self.reconcile_generations: list = []
        self.advanced: list[tuple[str, dict | None]] = []
        self.abandoned: list[tuple[str, dict]] = []
        self.finished: list[tuple[dict, dict]] = []
        self.finish_error: BaseException | None = None

    def store_record(self, record):
        self.context["idle_release"] = asdict(record)

    def set_workspace(self, **fields):
        self.context["workspace_container"].update(fields)

    def stored_is(self, release_id):
        stored = idle_release_from_context(self.context)
        return stored is not None and stored.release_id == release_id


class FakeDB:
    def __init__(self, world):
        self.world = world

    async def get_job(self, job_id):
        self.world.reads += 1
        assert job_id == JOB_ID
        if self.world.job_missing:
            return None
        return {
            "id": job_id,
            "status": self.world.status,
            "context": copy.deepcopy(self.world.context),
        }

    async def get_managed_repository_workspace_cleanup_intent(
        self, owner_id, *, owner_kind, scope, runtime_incarnation
    ):
        self.world.calls.append("intent?")
        assert (owner_id, owner_kind, scope, runtime_incarnation) == (
            JOB_ID,
            "job",
            "workspace_container",
            POD_UID,
        )
        return self.world.pending_intent


class FakeProvisioner:
    def __init__(self, world):
        self.world = world

    async def capture_workspace_teardown_identity(
        self, owner, *, expected_runtime_incarnation=None
    ):
        self.world.calls.append("identity")
        self.world.identity_calls.append(
            {
                "owner": owner,
                "expected_runtime_incarnation": expected_runtime_incarnation,
            }
        )
        if self.world.during_identity is not None:
            self.world.during_identity()
        if self.world.identity_error is not None:
            raise self.world.identity_error
        return self.world.identity

    async def attest_workspace_runtime(self, owner):
        self.world.calls.append("attest")
        assert owner == WorkspaceOwner.job(JOB_ID)
        if self.world.attest_error is not None:
            raise self.world.attest_error
        return self.world.attestation

    async def get_settled_workspace_suspension(
        self, owner, *, expected_runtime_incarnation
    ):
        self.world.calls.append("settled?")
        assert expected_runtime_incarnation == POD_UID
        if self.world.settled_error is not None:
            raise self.world.settled_error
        return self.world.settled_intent

    async def reconcile_workspace_cleanup_intent(
        self, owner, *, expected_runtime_incarnation, intent_generation=None
    ):
        self.world.calls.append("reconcile")
        self.world.reconcile_generations.append(intent_generation)
        assert expected_runtime_incarnation == POD_UID
        if self.world.reconcile_error is not None:
            raise self.world.reconcile_error
        return self.world.reconcile_outcome


class FakeSnapshots:
    def __init__(self, world):
        self.world = world
        self.available = True

    @property
    def is_available(self):
        return self.available

    async def get_manifest(
        self,
        job_id,
        phase_number=None,
        entity_type="jobs",
        *,
        raise_unreachable=False,
        store_check=False,
    ):
        # Not in ``world.calls``: the order of the other steps stays as it is.
        self.world.manifest_reads.append(
            (job_id, entity_type, raise_unreachable, store_check)
        )
        if self.world.during_manifest_read is not None:
            self.world.during_manifest_read()
        if self.world.manifest_error is not None:
            raise self.world.manifest_error
        return None

    async def store_accepts_writes(self):
        # Not in ``world.calls`` either, for the same reason.
        self.world.write_probes.append(
            (len(self.world.manifest_reads), list(self.world.calls))
        )
        return self.world.write_answer

    async def capture_vm_snapshot(self, job_id, ssh_host, ssh_port, **kwargs):
        self.world.calls.append("capture")
        self.world.capture_calls.append(
            {"job_id": job_id, "ssh_host": ssh_host, "ssh_port": ssh_port, **kwargs}
        )
        if self.world.during_capture is not None:
            self.world.during_capture()
        if self.world.capture_writes is not None:
            self.world.context["snapshot"] = dict(self.world.capture_writes)
        return self.world.capture_result

    async def verify_snapshot(
        self, job_id, *, entity_type="jobs", deep=None, expected_checksum_sha256=None
    ):
        self.world.calls.append("verify")
        self.world.verify_calls.append(
            (job_id, entity_type, deep, expected_checksum_sha256)
        )
        if self.world.after_verify is not None:
            self.world.after_verify()
        # As the real one: a checksum the manifest does not name is refused.
        if (
            expected_checksum_sha256 is not None
            and expected_checksum_sha256 != self.world.manifest_checksum
        ):
            return False, "checksum mismatch (manifest names another checksum)"
        return self.world.verify_answer


class FakeSuspension:
    def __init__(self, world):
        self.world = world

    async def settle_container_suspension(self, owner, **kwargs):
        self.world.calls.append("settle")
        self.world.settle_calls.append({"owner": owner, **kwargs})
        if self.world.during_settle is not None:
            self.world.during_settle()
        return self.world.settle_result


@pytest.fixture(autouse=True)
def world(monkeypatch):
    world = World()
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_WAIT_MINUTES", raising=False)
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", raising=False)

    async def record_idle_release(pool, *, job_id, wait_seconds):
        world.calls.append("record")
        assert job_id == JOB_ID and wait_seconds == 900
        if isinstance(world.record_answer, BaseException):
            raise world.record_answer
        if isinstance(world.record_answer, IdleReleaseRecord):
            world.store_record(world.record_answer)
        return world.record_answer

    async def idle_release_authority(pool, *, job_id, release_id):
        world.calls.append("authority")
        world.authority_calls.append((job_id, release_id))
        answer = (
            world.authority.pop(0) if len(world.authority) > 1 else world.authority[0]
        )
        if isinstance(answer, BaseException):
            raise answer
        return answer

    # Not in ``world.calls``: it only names why the authority is gone.
    async def idle_release_stopped_by_open_work(pool, *, job_id, release_id):
        assert (job_id, release_id) == (JOB_ID, world.record.release_id)
        if isinstance(world.open_work, BaseException):
            raise world.open_work
        return world.open_work

    async def idle_release_age_seconds(pool, *, job_id, release_id):
        world.calls.append("age")
        if not world.stored_is(release_id):
            return None
        recorded_at = datetime.fromisoformat(
            world.context["idle_release"]["recorded_at"]
        )
        return (datetime.now(timezone.utc) - recorded_at).total_seconds()

    # As the store: only the record's own next phase is written.
    async def advance_idle_release(pool, *, job_id, release_id, phase, detail=None):
        world.calls.append(f"advance:{phase}")
        world.advanced.append((phase, detail))
        if not world.stored_is(release_id):
            return False
        stored = world.context["idle_release"]
        if IDLE_RELEASE_PHASES.index(stored["phase"]) + 1 != IDLE_RELEASE_PHASES.index(
            phase
        ):
            return False
        stored.update({**(detail or {}), "phase": phase})
        return True

    # As the store: refused for a record that is not this release's, a
    # released one, a settle the database admitted, and a row that is gone.
    async def abandon_idle_release(pool, *, job_id, release_id, reason, durations_ms):
        world.calls.append("abandon")
        world.abandoned.append((reason, dict(durations_ms)))
        if (
            world.job_missing
            or not world.stored_is(release_id)
            or world.context["idle_release"]["phase"] == "released"
            or idle_release_settle_admitted(world.context)
        ):
            return False
        world.context["last_idle_release"] = {
            **world.context.pop("idle_release"),
            "outcome": "abandoned",
            "reason": reason,
        }
        return True

    async def finish_idle_release(
        pool, *, job_id, release_id, snapshot, durations_ms, archive_replaced=False
    ):
        world.calls.append("finish")
        assert archive_replaced is False
        world.finished.append((dict(snapshot), dict(durations_ms)))
        if world.finish_error is not None:
            raise world.finish_error
        if world.stored_is(release_id):
            world.context["idle_release"]["phase"] = "released"

    async def quiesce_job_workspace(
        *, host, port, host_key_fingerprint, timeout_seconds=60.0
    ):
        world.calls.append("quiesce")
        world.quiesce_calls.append(
            {"host": host, "port": port, "host_key_fingerprint": host_key_fingerprint}
        )
        if world.during_quiesce is not None:
            world.during_quiesce()
        if world.quiesce_error is not None:
            raise world.quiesce_error
        return world.quiesce_answer

    for name, fake in (
        ("record_idle_release", record_idle_release),
        ("idle_release_authority", idle_release_authority),
        ("idle_release_stopped_by_open_work", idle_release_stopped_by_open_work),
        ("idle_release_age_seconds", idle_release_age_seconds),
        ("advance_idle_release", advance_idle_release),
        ("abandon_idle_release", abandon_idle_release),
        ("finish_idle_release", finish_idle_release),
        ("quiesce_job_workspace", quiesce_job_workspace),
    ):
        monkeypatch.setattr(release_module, name, fake)
    return world


def service_for(world):
    return ContainerIdleReleaseService(
        db=FakeDB(world),
        provisioner=FakeProvisioner(world),
        snapshot_service=FakeSnapshots(world),
        suspension=FakeSuspension(world),
    )


def run(coro):
    return asyncio.run(coro)


def errors_logged(caplog):
    return [r for r in caplog.records if r.levelno >= logging.ERROR]


# --- before the record -------------------------------------------------------


def test_switch_off_skips_before_any_read(world, monkeypatch):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    outcome = run(service_for(world).release_job(JOB_ID))
    assert outcome == ReleaseOutcome("skipped", "switch_off")
    assert world.calls == [] and world.reads == 0
    assert "idle_release" not in world.context


def test_unavailable_store_skips_a_job_without_a_volume(world):
    service = service_for(world)
    service._snapshot_service.available = False
    outcome = run(service.release_job(JOB_ID))
    assert outcome == ReleaseOutcome("skipped", "store_unavailable")
    # One read of the row, to learn that its files are on no volume.
    assert world.calls == [] and world.reads == 1
    assert "idle_release" not in world.context


@pytest.mark.parametrize("reason", ["not_waiting", "warm", "backoff", "access_lease"])
def test_an_ineligible_job_is_skipped_with_the_stores_reason(world, reason):
    world.record_answer = reason
    outcome = run(service_for(world).release_job(JOB_ID))
    assert outcome == ReleaseOutcome("skipped", reason)
    assert world.calls == ["record"]


def test_an_open_record_is_handed_to_finish_interrupted(world):
    world.store_record(a_record(phase="captured"))
    world.record_answer = "release_open"
    outcome = run(service_for(world).release_job(JOB_ID))
    assert outcome == ReleaseOutcome("skipped", "release_open")
    assert world.calls == ["record", "age"]


# --- the whole release ---------------------------------------------------------


def test_steps_run_in_the_fixed_order(world):
    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("released", "ok")
    assert world.calls == [
        "record",
        "identity",
        "attest",
        "authority",
        "quiesce",
        "advance:quiesced",
        "capture",
        "advance:captured",
        "verify",
        "advance:verified",
        "advance:settling",
        "settle",
        "finish",
    ]
    assert world.identity_calls == [
        {
            "owner": WorkspaceOwner.job(JOB_ID),
            "expected_runtime_incarnation": POD_UID,
        }
    ]
    assert dict(world.advanced)["verified"] == {"snapshot": VERIFIED}
    # The verify is tied to the checksum read from the job's snapshot record.
    assert world.verify_calls == [(JOB_ID, "jobs", True, CHECKSUM)]
    [settle] = world.settle_calls
    suspended_at = datetime.fromisoformat(settle.pop("suspended_at"))
    assert suspended_at.utcoffset() == timedelta(0)
    assert abs(datetime.now(timezone.utc) - suspended_at) < timedelta(minutes=1)
    assert settle == {
        "owner": WorkspaceOwner.job(JOB_ID),
        "runtime_incarnation": POD_UID,
        "snapshot_restore_required": True,
        "require_idle_owner": True,
        "expected_idle_release": (world.record.release_id, 3),
    }
    [(snapshot, durations)] = world.finished
    assert snapshot == VERIFIED
    assert set(durations) == DURATION_KEYS
    assert all(type(value) is int and value >= 0 for value in durations.values())
    assert world.abandoned == []
    assert world.context["idle_release"]["phase"] == "released"


def test_capture_is_strict_from_the_exact_pod(world):
    run(service_for(world).release_job(JOB_ID))

    [quiesce] = world.quiesce_calls
    assert quiesce == {
        "host": POD_IP,
        "port": 30022,
        "host_key_fingerprint": FINGERPRINT,
    }
    [capture] = world.capture_calls
    authority = capture.pop("capture_authority")
    assert capture == {
        "job_id": JOB_ID,
        "ssh_host": POD_IP,
        "ssh_port": 30022,
        "source_type": "pod",
        "entity_type": "jobs",
        "expected_host_key_fingerprint": FINGERPRINT,
        "strict_terminal": True,
    }

    world.authority_calls.clear()
    world.authority = [False]
    assert run(authority()) is False
    world.authority = [True]
    assert run(authority()) is True
    assert world.authority_calls == [
        (JOB_ID, world.record.release_id),
        (JOB_ID, world.record.release_id),
    ]


def test_the_capture_authority_says_no_when_it_cannot_be_read(world, caplog):
    run(service_for(world).release_job(JOB_ID))
    authority = world.capture_calls[0]["capture_authority"]

    world.authority = [ConnectionError("database gone")]
    with caplog.at_level(logging.WARNING, logger=release_module.logger.name):
        assert run(authority()) is False
        assert run(authority()) is False
    unreadable = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(unreadable) == 1 and unreadable[0].exc_info is not None


# --- the store is asked before the quiesce ---------------------------------------


def test_a_job_is_not_quiesced_while_the_store_does_not_answer(world, caplog):
    world.manifest_error = SnapshotStoreUnreachable("down")

    with caplog.at_level(logging.WARNING, logger=release_module.logger.name):
        outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("abandoned", "store_unreachable")
    assert world.quiesce_calls == []
    assert "capture" not in world.calls
    assert world.manifest_reads == [(JOB_ID, "jobs", True, True)]
    # The store is asked before the authority: neither was read.
    assert world.authority_calls == []
    assert world.calls == AFTER_IDENTITY + ["abandon"]
    # Nothing was timed: the quiesce never ran.
    assert world.abandoned == [("store_unreachable", {})]
    assert world.context["last_idle_release"]["reason"] == "store_unreachable"
    assert [r.getMessage() for r in caplog.records] == [
        f"Snapshot store did not answer for job {JOB_ID}: SnapshotStoreUnreachable"
    ]


def test_a_job_is_not_quiesced_while_the_store_refuses_writes(world, caplog):
    # The store answers the read and refuses the write probe: the capture
    # could not be uploaded, so the job's processes are not stopped for it.
    world.write_answer = False
    service = service_for(world)

    with caplog.at_level(logging.DEBUG, logger=release_module.logger.name):
        outcome = run(service.release_job(JOB_ID))

    assert outcome == ReleaseOutcome("abandoned", "store_unreachable")
    assert world.quiesce_calls == []
    assert "capture" not in world.calls
    assert world.manifest_reads == [(JOB_ID, "jobs", True, True)]
    # One probe, after the read and before the authority read.
    assert world.write_probes == [(1, AFTER_IDENTITY)]
    assert world.authority_calls == []
    assert world.calls == AFTER_IDENTITY + ["abandon"]
    assert world.abandoned == [("store_unreachable", {})]
    assert world.context["last_idle_release"]["reason"] == "store_unreachable"
    assert [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING] == [
        f"Snapshot store did not answer for job {JOB_ID}: write refused"
    ]
    # A job's refusal is not a Session outage: that log stays as it was.
    assert service._session_store_down is False
    assert not [r for r in caplog.records if "Sessions" in r.getMessage()]


@pytest.mark.parametrize(
    "error",
    [SnapshotStoreUnreachable("down"), RuntimeError("access denied")],
    ids=["unreachable", "refused_read"],
)
def test_a_job_whose_read_fails_is_not_write_probed(world, error):
    world.manifest_error = error

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("abandoned", "store_unreachable")
    assert world.manifest_reads == [(JOB_ID, "jobs", True, True)]
    assert world.write_probes == []
    assert world.quiesce_calls == []


def test_a_job_whose_store_answers_is_quiesced_as_before(world):
    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("released", "ok")
    assert world.write_probes == [(1, AFTER_IDENTITY)]
    assert world.quiesce_calls == [
        {"host": POD_IP, "port": 30022, "host_key_fingerprint": FINGERPRINT}
    ]
    assert world.abandoned == []


def test_the_authority_is_read_after_the_store_and_last_before_the_quiesce(world):
    # The quiesce stops a person's processes: no read that may take long
    # comes between the authority read and the quiesce.
    calls_at_the_store_read = []
    world.during_manifest_read = lambda: calls_at_the_store_read.append(
        list(world.calls)
    )

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("released", "ok")
    # The one store read came after the identity, before the authority read.
    assert calls_at_the_store_read == [AFTER_IDENTITY]
    # The one write probe came after that read, also before the authority read.
    assert world.write_probes == [(1, AFTER_IDENTITY)]
    # The authority read is the step right before the quiesce.
    assert world.calls[: len(AFTER_IDENTITY) + 2] == AFTER_IDENTITY + [
        "authority",
        "quiesce",
    ]


# --- every reason a release is dropped ----------------------------------------


def _another_pod_attested(world):
    world.attestation = replace(world.attestation, runtime_incarnation=str(uuid4()))


def _another_host_key(world):
    world.attestation = replace(
        world.attestation, ssh_host_key_fingerprint="SHA256:" + "G" * 43
    )


def _no_pod_ip(world):
    world.attestation = replace(world.attestation, pod_ip="")


def _another_pod_captured(world):
    world.identity = replace(world.identity, pod_uid=str(uuid4()))


def _no_identity(world):
    world.identity = None


def _capture_refuses(world):
    world.identity_error = WorkspaceRuntimeAuthorityError(
        "workspace Pod changed before cleanup intent capture"
    )


def _attestation_refuses(world):
    world.attest_error = WorkspaceRuntimeAuthorityError(
        "workspace Pod is not exactly Kubernetes-ready"
    )


def _attestation_breaks(world):
    world.attest_error = RuntimeError("Kubernetes exec transport is unavailable")


def _a_claim_nobody_recorded(world):
    world.identity = replace(world.identity, pvc_uid=str(uuid4()))


def _quiesce_survivors(world):
    world.quiesce_answer = QuiesceResult(False, "survivors", 1)


def _person_before_quiesce(world):
    world.authority = [False]


def _switch_off_before_quiesce(world, monkeypatch):
    def switch_off():
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
        world.authority = [False]

    world.during_identity = switch_off


def _authority_unreadable_before_quiesce(world):
    world.authority = [ConnectionError("database gone")]


def _open_work_before_quiesce(world):
    world.authority = [False]
    world.open_work = "worker_batch"


def _open_work_unreadable_before_quiesce(world):
    world.authority = [False]
    world.open_work = ConnectionError("database gone")


def _open_work_during_capture(world):
    _person_during_capture(world)
    world.open_work = "command"


def _child_before_quiesce(world):
    world.authority = [False]
    world.open_work = "shared_child"


def _capture_failed(world):
    world.capture_result = False
    world.capture_writes = {"status": "capture_failed", "error": "rc=2"}


def _person_during_capture(world):
    # The check before the quiesce passes; the person acts during the capture.
    world.authority = [True, False]
    world.capture_result = False
    world.capture_writes = {"status": "capturing"}


def _authority_unreadable_after_capture(world):
    world.authority = [True, ConnectionError("database gone")]
    world.capture_result = False
    world.capture_writes = {"status": "capturing"}


def _switch_off_during_capture(world, monkeypatch):
    world.capture_result = False
    world.capture_writes = {"status": "capturing"}

    def switch_off():
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
        world.authority = [False]

    world.during_capture = switch_off


def _capture_left_no_available_record(world):
    world.capture_writes = {"status": "capture_failed", "error": "upload"}


def _capture_left_no_checksum(world):
    world.capture_writes = {**SNAPSHOT, "checksum_sha256": None}


def _verify_failed(world):
    world.verify_answer = (False, "sha256 mismatch")


def _manifest_names_another_checksum(world):
    # Another writer published between the capture and the verify: the
    # manifest is not the one the job's snapshot record names.
    world.manifest_checksum = "e" * 64


def _snapshot_changed(world):
    def recaptured():
        world.context["snapshot"]["checksum_sha256"] = "d" * 64

    world.after_verify = recaptured


def _snapshot_gone_after_verify(world):
    def failed():
        world.context["snapshot"] = {"status": "capture_failed"}

    world.after_verify = failed


def _settle_refused(world):
    world.settle_result = False


def _owner_ended(world):
    world.settle_result = False

    def cancel():
        world.status = "cancelled"

    world.during_settle = cancel


def _person_at_settle(world):
    world.settle_result = False
    world.during_settle = lambda: world.authority.__setitem__(0, False)


def _switch_off_at_settle(world, monkeypatch):
    world.settle_result = False
    world.during_settle = lambda: monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")


def _settle_on_another_pod(world):
    # The workspace says suspended, but for another Pod: not this settle.
    world.settle_result = False

    def other():
        world.set_workspace(status="suspended", _runtime_incarnation=str(uuid4()))

    world.during_settle = other


def _quiesce_raises(world):
    world.quiesce_error = RuntimeError("ssh exploded")


def _phase_moved_during_quiesce(world):
    # The record is still this release's, in a phase the advance does not
    # follow from.
    world.during_quiesce = lambda: world.context["idle_release"].update(
        phase="captured"
    )


AFTER_IDENTITY = ["record", "identity", "attest"]
AFTER_QUIESCE = AFTER_IDENTITY + ["authority", "quiesce", "advance:quiesced"]
AFTER_CAPTURE = AFTER_QUIESCE + ["capture"]
AFTER_VERIFY = AFTER_CAPTURE + ["advance:captured", "verify"]
AT_SETTLE = AFTER_VERIFY + ["advance:verified", "advance:settling", "settle"]
QUIESCE_ONLY = {"quiesce"}
UP_TO_CAPTURE = {"quiesce", "capture"}
UP_TO_VERIFY = {"quiesce", "capture", "verify"}

ABANDON_CASES = {
    # id: (setup, reason, calls before the abandon, duration keys)
    "identity_changed_pod": (
        _another_pod_attested,
        "identity_changed",
        AFTER_IDENTITY,
        set(),
    ),
    "identity_changed_no_ip": (_no_pod_ip, "identity_changed", AFTER_IDENTITY, set()),
    "identity_changed_captured": (
        _another_pod_captured,
        "identity_changed",
        AFTER_IDENTITY,
        set(),
    ),
    "identity_changed_none": (
        _no_identity,
        "identity_changed",
        ["record", "identity"],
        set(),
    ),
    "identity_changed_capture_refused": (
        _capture_refuses,
        "identity_changed",
        ["record", "identity"],
        set(),
    ),
    "identity_changed_attestation_refused": (
        _attestation_refuses,
        "identity_changed",
        AFTER_IDENTITY,
        set(),
    ),
    "error_from_attestation": (
        _attestation_breaks,
        "error_RuntimeError",
        AFTER_IDENTITY,
        set(),
    ),
    "identity_changed_claim": (
        _a_claim_nobody_recorded,
        "identity_changed",
        AFTER_IDENTITY,
        set(),
    ),
    "person_acted_before_quiesce": (
        _person_before_quiesce,
        "person_acted",
        AFTER_IDENTITY + ["authority"],
        set(),
    ),
    "switch_off_before_quiesce": (
        _switch_off_before_quiesce,
        "switch_off",
        AFTER_IDENTITY + ["authority"],
        set(),
    ),
    "authority_unavailable_before_quiesce": (
        _authority_unreadable_before_quiesce,
        "authority_unavailable",
        AFTER_IDENTITY + ["authority"],
        set(),
    ),
    "completion_open_before_quiesce": (
        _open_work_before_quiesce,
        "completion_open",
        AFTER_IDENTITY + ["authority"],
        set(),
    ),
    "shared_child_before_quiesce": (
        _child_before_quiesce,
        "shared_child",
        AFTER_IDENTITY + ["authority"],
        set(),
    ),
    "open_work_unavailable_before_quiesce": (
        _open_work_unreadable_before_quiesce,
        "authority_unavailable",
        AFTER_IDENTITY + ["authority"],
        set(),
    ),
    "completion_open": (
        _open_work_during_capture,
        "completion_open",
        AFTER_CAPTURE + ["authority"],
        UP_TO_CAPTURE,
    ),
    "quiesce_survivors": (
        _quiesce_survivors,
        "quiesce_survivors",
        AFTER_IDENTITY + ["authority", "quiesce"],
        QUIESCE_ONLY,
    ),
    "record_changed": (
        _phase_moved_during_quiesce,
        "record_changed",
        AFTER_QUIESCE,
        QUIESCE_ONLY,
    ),
    "capture_failed": (
        _capture_failed,
        "capture_failed",
        AFTER_CAPTURE + ["authority"],
        UP_TO_CAPTURE,
    ),
    "person_acted": (
        _person_during_capture,
        "person_acted",
        AFTER_CAPTURE + ["authority"],
        UP_TO_CAPTURE,
    ),
    "authority_unavailable_after_capture": (
        _authority_unreadable_after_capture,
        "authority_unavailable",
        AFTER_CAPTURE + ["authority"],
        UP_TO_CAPTURE,
    ),
    "switch_off": (
        _switch_off_during_capture,
        "switch_off",
        AFTER_CAPTURE,
        UP_TO_CAPTURE,
    ),
    "capture_failed_no_available_record": (
        _capture_left_no_available_record,
        "capture_failed",
        AFTER_CAPTURE + ["advance:captured"],
        UP_TO_CAPTURE,
    ),
    "capture_failed_no_checksum": (
        _capture_left_no_checksum,
        "capture_failed",
        AFTER_CAPTURE + ["advance:captured"],
        UP_TO_CAPTURE,
    ),
    "verify_failed": (_verify_failed, "verify_failed", AFTER_VERIFY, UP_TO_VERIFY),
    "verify_failed_checksum_mismatch": (
        _manifest_names_another_checksum,
        "verify_failed",
        AFTER_VERIFY,
        UP_TO_VERIFY,
    ),
    "snapshot_changed": (
        _snapshot_changed,
        "snapshot_changed",
        AFTER_VERIFY,
        UP_TO_VERIFY,
    ),
    "snapshot_changed_gone": (
        _snapshot_gone_after_verify,
        "snapshot_changed",
        AFTER_VERIFY,
        UP_TO_VERIFY,
    ),
    "settle_refused": (
        _settle_refused,
        "settle_refused",
        AT_SETTLE + ["authority"],
        DURATION_KEYS,
    ),
    "settle_refused_other_pod": (
        _settle_on_another_pod,
        "settle_refused",
        AT_SETTLE + ["authority"],
        DURATION_KEYS,
    ),
    "owner_ended": (_owner_ended, "owner_ended", AT_SETTLE, DURATION_KEYS),
    "person_acted_at_settle": (
        _person_at_settle,
        "person_acted",
        AT_SETTLE + ["authority"],
        DURATION_KEYS,
    ),
    "switch_off_at_settle": (
        _switch_off_at_settle,
        "switch_off",
        AT_SETTLE,
        DURATION_KEYS,
    ),
    "error_RuntimeError": (
        _quiesce_raises,
        "error_RuntimeError",
        AFTER_IDENTITY + ["authority", "quiesce"],
        set(),
    ),
}


@pytest.mark.parametrize("case", list(ABANDON_CASES), ids=list(ABANDON_CASES))
def test_a_release_is_dropped_with_its_reason(world, monkeypatch, case):
    setup, reason, calls_before, duration_keys = ABANDON_CASES[case]
    if "monkeypatch" in setup.__code__.co_varnames:
        setup(world, monkeypatch)
    else:
        setup(world)

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("abandoned", reason)
    assert world.calls == calls_before + ["abandon"]
    [(abandoned_reason, durations)] = world.abandoned
    assert abandoned_reason == reason
    assert set(durations) == duration_keys
    # The settle runs only for the reasons step 8 names.
    settled = "settle" in world.calls
    assert settled == (duration_keys == DURATION_KEYS)
    assert "finish" not in world.calls
    assert "idle_release" not in world.context
    assert world.context["last_idle_release"]["reason"] == reason


def test_the_attested_host_key_of_the_records_pod_is_pinned(world):
    # A restored Pod presents its own host key while the job's binding, and
    # so the record, still names the released Pod's: the record pins the Pod
    # by its UID, and the SSH steps pin the key its attestation read.
    _another_host_key(world)

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("released", "ok")
    assert world.quiesce_calls == [
        {"host": POD_IP, "port": 30022, "host_key_fingerprint": "SHA256:" + "G" * 43}
    ]
    assert world.capture_calls[0]["expected_host_key_fingerprint"] == (
        "SHA256:" + "G" * 43
    )
    assert world.abandoned == []


def test_a_refused_identity_is_logged_without_a_traceback(world, caplog):
    _attestation_refuses(world)
    with caplog.at_level(logging.INFO, logger=release_module.logger.name):
        outcome = run(service_for(world).release_job(JOB_ID))
    assert outcome == ReleaseOutcome("abandoned", "identity_changed")
    [refused] = [r for r in caplog.records if "not the one" in r.getMessage()]
    assert refused.levelno == logging.INFO and refused.exc_info is None
    assert "not exactly Kubernetes-ready" in refused.getMessage()
    assert errors_logged(caplog) == []


def test_an_exception_is_logged_with_its_traceback(world, caplog):
    world.quiesce_error = RuntimeError("ssh exploded")
    with caplog.at_level(logging.INFO, logger=release_module.logger.name):
        outcome = run(service_for(world).release_job(JOB_ID))
    assert outcome == ReleaseOutcome("abandoned", "error_RuntimeError")
    [error] = errors_logged(caplog)
    assert error.exc_info is not None and error.exc_info[0] is RuntimeError


def test_cancellation_is_not_a_failure(world):
    world.quiesce_error = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        run(service_for(world).release_job(JOB_ID))
    assert "abandon" not in world.calls
    assert world.context["idle_release"]["release_id"] == world.record.release_id


# --- an abandon the store refuses ---------------------------------------------


def test_an_abandon_refused_after_an_admitted_settle_is_settle_pending(world):
    # The settle was admitted and the Pod deleted, then the last write
    # failed: the store will not drop the record.
    world.during_settle = lambda: world.set_workspace(status="suspended")
    world.finish_error = ConnectionError("database gone")

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("skipped", "settle_pending")
    assert world.calls[-2:] == ["finish", "abandon"]
    assert world.abandoned[0][0] == "error_ConnectionError"
    assert world.context["idle_release"]["phase"] == "settling"


def test_a_replaced_record_is_record_gone(world):
    # Someone dropped this release and a new one was recorded: the advance
    # and the abandon are refused, because the record is not this release's.
    other = a_record(phase="recorded")
    world.during_quiesce = lambda: world.store_record(other)

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("skipped", "record_gone")
    assert world.calls == AFTER_QUIESCE + ["abandon"]
    assert world.abandoned[0][0] == "record_changed"
    assert world.context["idle_release"] == asdict(other)


def test_a_record_dropped_by_someone_else_is_record_gone(world):
    world.capture_result = False
    world.capture_writes = {"status": "capturing"}
    world.during_capture = lambda: world.context.pop("idle_release")
    world.authority = [True, False]

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("skipped", "record_gone")
    assert world.abandoned[0][0] == "person_acted"


def test_a_job_row_gone_at_the_settle_is_record_gone(world):
    world.settle_result = False

    def deleted():
        world.job_missing = True

    world.during_settle = deleted

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("skipped", "record_gone")
    assert world.calls == AT_SETTLE + ["abandon"]
    assert world.abandoned[0][0] == "owner_ended"


def test_a_refused_abandon_is_logged_with_the_reason_it_tried(world, caplog):
    world.during_quiesce = lambda: world.store_record(a_record())
    with caplog.at_level(logging.INFO, logger=release_module.logger.name):
        run(service_for(world).release_job(JOB_ID))
    [line] = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert "skipped (record_gone), not dropped as record_changed" in line


# --- the settle that returned False --------------------------------------------


def test_a_pending_settle_is_not_abandoned(world):
    def admitted():
        world.set_workspace(status="retiring_process_zero")

    world.settle_result = False
    world.during_settle = admitted

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("skipped", "settle_pending")
    assert world.calls == AT_SETTLE + ["settled?", "intent?", "reconcile"]
    assert world.abandoned == []
    assert world.context["idle_release"]["phase"] == "settling"


def test_a_pending_settle_that_finishes_at_once_is_released(world):
    def admitted():
        world.set_workspace(status="retiring_process_zero")

    world.settle_result = False
    world.during_settle = admitted
    world.reconcile_outcome = WorkspaceCleanupOutcome("settled", 1)

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("released", "resumed")
    assert world.calls == AT_SETTLE + ["settled?", "intent?", "reconcile", "finish"]
    [(snapshot, durations)] = world.finished
    assert snapshot == {}
    assert set(durations) == DURATION_KEYS


def test_a_cancels_reclaim_is_never_reconciled_by_the_release(world):
    # The settle was refused; a cancel then admitted its own reclaim of the
    # Pod, which also says ``retiring_process_zero`` on the workspace record.
    def cancelled():
        world.status = "cancelled"
        world.set_workspace(status="retiring_process_zero")
        world.pending_intent = dict(TERMINAL_RECLAIM)

    world.settle_result = False
    world.during_settle = cancelled

    outcome = run(service_for(world).release_job(JOB_ID))

    assert "reconcile" not in world.calls
    assert world.calls == AT_SETTLE + ["settled?", "intent?", "abandon"]
    assert world.abandoned[0][0] == "owner_ended"
    # The store will not drop a record whose Pod is being retired.
    assert outcome == ReleaseOutcome("skipped", "settle_pending")


def test_an_error_in_the_handover_after_the_settle_is_not_dropped(world, caplog):
    world.settle_result = False
    world.during_settle = lambda: world.set_workspace(status="retiring_process_zero")
    world.settled_error = ConnectionError("database gone")

    with caplog.at_level(logging.INFO, logger=release_module.logger.name):
        outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("skipped", "error_ConnectionError")
    assert "abandon" not in world.calls
    [error] = errors_logged(caplog)
    assert error.exc_info is not None


# --- finish_interrupted ------------------------------------------------------

OLD = IDLE_RELEASE_STALE_SECONDS + 60


def _settling(world, *, age=0.0, workspace_status="ready", status=None, intent=None):
    world.store_record(a_record(phase="settling", age_seconds=age))
    world.context["idle_release"]["snapshot"] = dict(VERIFIED)
    world.context["snapshot"] = {"status": "available", **VERIFIED}
    world.set_workspace(status=workspace_status)
    if status is not None:
        world.status = status
    if intent is not None:
        world.pending_intent = dict(intent)


def _settled(world, **kwargs):
    _settling(world, workspace_status="suspended", **kwargs)
    world.settled_intent = {"id": 1, "result_kind": "settled"}


def _reconciled(world, **kwargs):
    _settling(world, workspace_status="retiring_process_zero", **kwargs)
    world.reconcile_outcome = WorkspaceCleanupOutcome("settled", 1)


def _superseded(world):
    _settling(world, workspace_status="retiring_process_zero")
    world.reconcile_outcome = WorkspaceCleanupOutcome(
        "superseded", SETTLE_INTENT["intent_generation"]
    )


def _reconcile_raises(world):
    _settling(world, age=OLD, workspace_status="retiring_process_zero")
    world.reconcile_error = RuntimeError("apiserver")


def _other_pod_suspended(world):
    _settling(world, age=OLD, workspace_status="suspended")
    world.set_workspace(_runtime_incarnation=str(uuid4()))


def _early(phase, *, age=0.0, status=None):
    def setup(world):
        world.store_record(a_record(phase=phase, age_seconds=age))
        if status is not None:
            world.status = status

    return setup


def _released(world):
    world.store_record(a_record(phase="released"))


FINISH_CASES = {
    # id: (setup, outcome, calls, abandoned reason or None)
    "no_record": (lambda w: None, ("skipped", "no_record"), [], None),
    "already_released": (_released, ("skipped", "already_released"), [], None),
    # settling: a settled suspension is finished first, whatever the job.
    "settled": (_settled, ("released", "resumed"), ["settled?", "finish"], None),
    "settled_terminal_job": (
        lambda w: _settled(w, status="cancelled"),
        ("released", "resumed"),
        ["settled?", "finish"],
        None,
    ),
    # settling, this release's settle admitted: reconciled, never dropped.
    "admitted_reconcile_settles": (
        _reconciled,
        ("released", "resumed"),
        ["settled?", "intent?", "reconcile", "finish"],
        None,
    ),
    "admitted_not_settled_old": (
        lambda w: _settling(w, age=OLD, workspace_status="retiring_process_zero"),
        ("skipped", "settle_pending"),
        ["settled?", "intent?", "reconcile"],
        None,
    ),
    "admitted_suspended_old": (
        lambda w: _settling(w, age=OLD, workspace_status="suspended"),
        ("skipped", "settle_pending"),
        ["settled?", "intent?", "reconcile"],
        None,
    ),
    "admitted_reconcile_raises": (
        _reconcile_raises,
        ("skipped", "settle_pending"),
        ["settled?", "intent?", "reconcile"],
        None,
    ),
    "admitted_terminal_job": (
        lambda w: _settling(
            w, workspace_status="retiring_process_zero", status="failed"
        ),
        ("skipped", "settle_pending"),
        ["settled?", "intent?", "reconcile"],
        None,
    ),
    # settling, retiring for another cleanup's sake: not this release's.
    "terminal_reclaim_not_reconciled": (
        lambda w: _settling(
            w,
            workspace_status="retiring_process_zero",
            status="cancelled",
            intent=TERMINAL_RECLAIM,
        ),
        ("skipped", "settle_pending"),
        ["settled?", "intent?", "abandon"],
        "owner_ended",
    ),
    "foreign_intent_young": (
        lambda w: _settling(
            w,
            workspace_status="retiring_process_zero",
            intent={**SETTLE_INTENT, "target_disposition": "deleted"},
        ),
        ("skipped", "settle_pending"),
        ["settled?", "intent?", "age"],
        None,
    ),
    "automatic_suspension_not_reconciled": (
        lambda w: _settling(
            w, workspace_status="retiring_process_zero", intent=AUTOMATIC_SUSPENSION
        ),
        ("skipped", "settle_pending"),
        ["settled?", "intent?", "age"],
        None,
    ),
    "intent_without_generation_not_reconciled": (
        lambda w: _settling(
            w,
            workspace_status="retiring_process_zero",
            intent={**SETTLE_INTENT, "intent_generation": None},
        ),
        ("skipped", "settle_pending"),
        ["settled?", "intent?", "age"],
        None,
    ),
    # The reconcile acts on the generation that was read; superseded since,
    # it settles nothing.
    "admitted_generation_superseded": (
        _superseded,
        ("skipped", "settle_pending"),
        ["settled?", "intent?", "reconcile"],
        None,
    ),
    # settling, not admitted.
    "not_admitted_terminal_job": (
        lambda w: _settling(w, status="failed"),
        ("abandoned", "owner_ended"),
        ["settled?", "abandon"],
        "owner_ended",
    ),
    "not_admitted_young": (
        lambda w: _settling(w),
        ("skipped", "settle_pending"),
        ["settled?", "age"],
        None,
    ),
    "not_admitted_old": (
        lambda w: _settling(w, age=OLD),
        ("abandoned", "interrupted"),
        ["settled?", "age", "abandon"],
        "interrupted",
    ),
    "not_admitted_other_pod_old": (
        _other_pod_suspended,
        ("abandoned", "interrupted"),
        ["settled?", "age", "abandon"],
        "interrupted",
    ),
    # earlier phases.
    "early_phase_terminal_job": (
        _early("captured", status="cancelled"),
        ("abandoned", "owner_ended"),
        ["abandon"],
        "owner_ended",
    ),
    "early_phase_young": (
        _early("quiesced"),
        ("skipped", "release_open"),
        ["age"],
        None,
    ),
    "early_phase_old": (
        _early("verified", age=OLD),
        ("abandoned", "interrupted"),
        ["age", "abandon"],
        "interrupted",
    ),
}


@pytest.mark.parametrize("case", list(FINISH_CASES), ids=list(FINISH_CASES))
def test_finish_interrupted_branches(world, case):
    setup, expected, calls, abandoned = FINISH_CASES[case]
    setup(world)

    outcome = run(service_for(world).finish_interrupted(JOB_ID))

    assert outcome == ReleaseOutcome(*expected)
    assert world.calls == calls
    assert [reason for reason, _ in world.abandoned] == (
        [abandoned] if abandoned else []
    )
    # Only the intent that was judged the release's own is reconciled.
    assert world.reconcile_generations == (
        [world.pending_intent["intent_generation"]] if "reconcile" in calls else []
    )
    if "finish" in calls:
        # The verified snapshot stays as stored; nothing is measured here.
        assert world.finished == [({}, {})]


def test_finish_interrupted_does_not_read_the_switch(world, monkeypatch):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    _settled(world)
    outcome = run(service_for(world).finish_interrupted(JOB_ID))
    assert outcome == ReleaseOutcome("released", "resumed")


def test_an_error_in_finish_interrupted_is_an_outcome(world, caplog):
    _settling(world, age=OLD)
    world.settled_error = RuntimeError("database gone")

    with caplog.at_level(logging.INFO, logger=release_module.logger.name):
        outcome = run(service_for(world).finish_interrupted(JOB_ID))

    assert outcome == ReleaseOutcome("skipped", "error_RuntimeError")
    assert world.abandoned == []
    assert world.context["idle_release"]["phase"] == "settling"
    [error] = errors_logged(caplog)
    assert error.exc_info is not None and error.exc_info[0] is RuntimeError
    lines = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert lines == [
        f"Idle release of job {JOB_ID}: skipped (error_RuntimeError), durations_ms={{}}"
    ]


def test_an_error_while_an_open_record_is_finished_is_an_outcome(world):
    _settling(world, age=OLD)
    world.record_answer = "release_open"
    world.settled_error = RuntimeError("database gone")

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("skipped", "error_RuntimeError")
    assert world.abandoned == []


def test_an_error_before_the_record_is_an_outcome(world):
    world.record_answer = ConnectionError("database gone")
    outcome = run(service_for(world).release_job(JOB_ID))
    assert outcome == ReleaseOutcome("skipped", "error_ConnectionError")
    assert world.calls == ["record"]


def test_an_abandon_that_fails_is_an_outcome(world, monkeypatch):
    world.quiesce_error = RuntimeError("ssh exploded")

    async def broken_abandon(pool, **kwargs):
        world.calls.append("abandon")
        raise ConnectionError("database gone")

    monkeypatch.setattr(release_module, "abandon_idle_release", broken_abandon)
    outcome = run(service_for(world).release_job(JOB_ID))
    assert outcome == ReleaseOutcome("skipped", "error_ConnectionError")
    assert world.calls[-1] == "abandon"


# --- logging ------------------------------------------------------------------


def test_each_outcome_is_one_info_line_without_addresses(world, caplog):
    with caplog.at_level(logging.INFO, logger=release_module.logger.name):
        run(service_for(world).release_job(JOB_ID))
    lines = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert len(lines) == 1
    [line] = lines
    assert JOB_ID in line and "released" in line and "ok" in line
    for key in DURATION_KEYS:
        assert key in line
    for secret in (POD_IP, FINGERPRINT, CHECKSUM):
        assert secret not in "\n".join(r.getMessage() for r in caplog.records)


# --- the queue and its worker ---------------------------------------------------


def test_submit_refuses_a_duplicate_and_a_full_queue(world, monkeypatch):
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "2")
    service = service_for(world)
    first, second, third = (str(uuid4()) for _ in range(3))

    assert service.submit(first) is True
    assert service.submit(first) is False
    assert service.submit(second) is True
    assert service.submit(third) is False

    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    other = service_for(world)
    assert other.submit(first) is False


def test_run_releases_one_at_a_time_and_survives_a_failure(world, monkeypatch):
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "3")
    service = service_for(world)
    first, failing, last = (str(uuid4()) for _ in range(3))
    seen: list[str] = []
    active = 0

    async def release_job(job_id):
        nonlocal active
        active += 1
        assert active == 1, "two releases ran at once"
        await asyncio.sleep(0.01)
        seen.append(job_id)
        active -= 1
        if job_id == failing:
            raise RuntimeError("broken release")
        return ReleaseOutcome("released", "ok")

    monkeypatch.setattr(service, "release_job", release_job)

    async def scenario():
        shutdown = asyncio.Event()
        for job_id in (first, failing, last):
            assert service.submit(job_id)
        worker = asyncio.create_task(service.run(shutdown))

        async def seen_at_least(count):
            while len(seen) < count:
                await asyncio.sleep(0.01)

        # A broken dispatch fails here instead of hanging.
        await asyncio.wait_for(seen_at_least(3), timeout=2)
        await asyncio.sleep(0.01)
        # Every id left the queued set, also the failing one.
        assert service.submit(failing) is True
        await asyncio.wait_for(seen_at_least(4), timeout=2)
        shutdown.set()
        await asyncio.wait_for(worker, timeout=1)

    run(scenario())
    assert seen == [first, failing, last, failing]


def test_run_returns_promptly_when_shutdown_is_set_while_it_waits(world):
    service = service_for(world)

    async def scenario():
        shutdown = asyncio.Event()
        worker = asyncio.create_task(service.run(shutdown))
        await asyncio.sleep(0.05)
        assert not worker.done()
        shutdown.set()
        await asyncio.wait_for(worker, timeout=0.5)

    run(scenario())


def test_run_does_not_start_after_shutdown(world, monkeypatch):
    service = service_for(world)
    called = []

    async def release_job(job_id):
        called.append(job_id)

    monkeypatch.setattr(service, "release_job", release_job)

    async def scenario():
        shutdown = asyncio.Event()
        shutdown.set()
        assert service.submit(JOB_ID)
        await asyncio.wait_for(service.run(shutdown), timeout=0.5)

    run(scenario())
    assert called == []


@pytest.mark.parametrize("steps", range(10))
def test_a_cancelled_worker_never_keeps_a_taken_id(world, monkeypatch, steps):
    """Cancel ``run`` after the item was put, at each of the next scheduling
    points: before the getter took it, between the getter and the release,
    and during the release. Whatever was taken and not finished must leave
    the queued set, so the id can be submitted again."""
    service = service_for(world)
    started = []

    async def release_job(job_id):
        started.append(job_id)
        await asyncio.Event().wait()

    monkeypatch.setattr(service, "release_job", release_job)

    async def scenario():
        shutdown = asyncio.Event()
        worker = asyncio.create_task(service.run(shutdown))
        await asyncio.sleep(0)
        assert service.submit(JOB_ID)
        for _ in range(steps):
            await asyncio.sleep(0)
        worker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker
        taken = service._queue.empty()
        # Taken and not run to the end: free again. Not taken: still queued.
        assert service.submit(JOB_ID) is taken
        return taken

    taken = run(scenario())
    if not taken:
        assert started == []


# --- Sessions share the worker -------------------------------------------------

THREAD_ID = str(uuid4())


class SessionLockDB(FakeDB):
    """The job store plus the Session's ensure lock, free or held elsewhere."""

    def __init__(self, world, *, lock_free=True):
        super().__init__(world)
        self.lock_free = lock_free
        self.lock_calls: list[tuple[str, bool]] = []

    @contextlib.asynccontextmanager
    async def stateless_session_workspace_ensure_lock(self, thread_id, *, wait=False):
        self.lock_calls.append((thread_id, wait))
        yield self.lock_free

    #: The thread a release reads that is switched off or has no store; None: it
    #: must read none.
    thread: dict | None = None

    async def get_thread(self, thread_id):
        if self.thread is None:  # pragma: no cover - never reached
            raise AssertionError("a skipped Session release reads no thread")
        return copy.deepcopy(self.thread)


def session_service_for(world, *, db=None, session_retirement="operations"):
    return ContainerIdleReleaseService(
        db=db if db is not None else SessionLockDB(world),
        provisioner=FakeProvisioner(world),
        snapshot_service=FakeSnapshots(world),
        suspension=FakeSuspension(world),
        session_retirement=(
            None
            if session_retirement is None
            else (lambda: SimpleNamespace(dependencies=object()))
        ),
    )


def test_jobs_and_sessions_share_one_worker(world, monkeypatch):
    service = session_service_for(world)
    spans: list[tuple[str, str, float, float]] = []

    async def recorded(kind, owner_id):
        started = asyncio.get_running_loop().time()
        await asyncio.sleep(0.02)
        spans.append((kind, owner_id, started, asyncio.get_running_loop().time()))
        return ReleaseOutcome("released", "ok")

    monkeypatch.setattr(service, "release_job", lambda job_id: recorded("job", job_id))
    monkeypatch.setattr(
        service, "release_session", lambda thread_id: recorded("thread", thread_id)
    )

    async def scenario():
        shutdown = asyncio.Event()
        assert service.submit(JOB_ID)
        assert service.submit_session(THREAD_ID)
        # The same id in the other queue kind is another item.
        assert service.submit_session(JOB_ID)
        assert not service.submit_session(THREAD_ID)
        worker = asyncio.create_task(service.run(shutdown))

        async def three_spans():
            while len(spans) < 3:
                await asyncio.sleep(0.01)

        # A broken dispatch fails here instead of hanging.
        await asyncio.wait_for(three_spans(), timeout=2)
        shutdown.set()
        await asyncio.wait_for(worker, timeout=1)

    run(scenario())
    assert [(kind, owner) for kind, owner, _, _ in spans] == [
        ("job", JOB_ID),
        ("thread", THREAD_ID),
        ("thread", JOB_ID),
    ]
    # One release at a time: each starts after the one before it ended.
    for (_, _, _, ended), (_, _, started, _) in zip(spans, spans[1:]):
        assert started >= ended
    # Every item left the queued set.
    assert service.submit_session(THREAD_ID) is True


@pytest.mark.parametrize(
    "reason", ["switch_off", "store_unavailable", "not_configured", "busy"]
)
def test_release_session_skips(world, monkeypatch, reason):
    protocol = []

    async def reconcile(*args, **kwargs):  # pragma: no cover - never reached
        protocol.append((args, kwargs))
        raise AssertionError("a skipped Session release runs no protocol")

    monkeypatch.setattr(
        release_module, "reconcile_stateless_thread_retirement", reconcile
    )
    db = SessionLockDB(world, lock_free=reason != "busy")
    service = session_service_for(
        world,
        db=db,
        session_retirement=None if reason == "not_configured" else "operations",
    )
    if reason in {"switch_off", "store_unavailable"}:
        # A waiting Session without a volume and without a pending release.
        db.thread = {
            "id": THREAD_ID,
            "status": "awaiting_user",
            "execution_lane": "stateless",
            "metadata": {
                "workspace_container": {"status": "ready"},
                "_workspace_binding": {"backing_id": f"k8s-pod:ns:{THREAD_ID}"},
            },
        }
    if reason == "switch_off":
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    elif reason == "store_unavailable":
        service._snapshot_service.available = False

    outcome = run(service.release_session(THREAD_ID))

    assert outcome == ReleaseOutcome("skipped", reason)
    assert protocol == []
    assert world.calls == []
    # Only a release that got this far asked for the ensure lock, without waiting.
    assert db.lock_calls == ([(THREAD_ID, False)] if reason == "busy" else [])
    if reason == "switch_off":
        # The switch means "begin no new release": the Session's item is still
        # accepted (a pending release is finished or given back), a job's is not.
        assert service.submit_session(THREAD_ID) is True
        assert service.submit(JOB_ID) is False


POD_UID = "33333333-3333-4333-8333-333333333333"
HOST_KEY = "SHA256:" + ("A" * 43)


def _identity(**changes):
    fields = dict(
        pod_uid=POD_UID,
        pvc_uid=None,
        service_uid=None,
        pod_ip="10.42.0.10",
        ssh_host_key_fingerprint=HOST_KEY,
    )
    fields.update(changes)
    return WorkspaceTeardownIdentity(**fields)


@pytest.mark.parametrize(
    "identity, expected",
    [
        (_identity(), True),
        (_identity(pod_uid=str(uuid4())), False),
        (_identity(ssh_host_key_fingerprint="SHA256:" + ("B" * 43)), False),
        (_identity(pod_ip=None), False),
        # What an exact_terminal Pod attests: its UID only.
        (_identity(pod_ip=None, ssh_host_key_fingerprint=None), False),
        (None, False),
    ],
    ids=["live", "other_uid", "host_key", "no_address", "terminal", "none"],
)
def test_a_pod_is_live_only_when_its_attestation_matches_the_release(
    identity, expected
):
    assert (
        release_module._attested_live_pod(
            identity, runtime_incarnation=POD_UID, host_key_fingerprint=HOST_KEY
        )
        is expected
    )
    # A release that names no host key or no Pod matches nothing.
    assert not release_module._attested_live_pod(
        identity, runtime_incarnation=POD_UID, host_key_fingerprint=None
    )
    assert not release_module._attested_live_pod(
        identity, runtime_incarnation="", host_key_fingerprint=HOST_KEY
    )


def _session_row(marker: dict | None) -> dict:
    metadata: dict = {"workspace_container": {"status": "retiring_process_zero"}}
    if marker is not None:
        metadata["_stateless_workspace_retirement_pending"] = True
        metadata["_stateless_claim_retirement"] = marker
    return {
        "id": THREAD_ID,
        "status": "suspended",
        "execution_lane": "stateless",
        "metadata": metadata,
    }


def test_the_switch_is_read_again_under_the_lock(world, monkeypatch):
    """With the switch off, the read before the lock saw a release past its
    mark; under the lock no pending release is left (it was finished or taken
    over meanwhile). No new release is begun: the protocol is not called."""
    protocol = []

    async def reconcile(*args, **kwargs):  # pragma: no cover - never reached
        protocol.append((args, kwargs))
        raise AssertionError("no release is begun with the switch off")

    monkeypatch.setattr(
        release_module, "reconcile_stateless_thread_retirement", reconcile
    )
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    past_its_mark = _session_row(
        {
            "terminal_token": 3,
            "disposition": "suspended",
            "process_stage_started": True,
            "claimant_quiesced": True,
            "shell_retirement_required": True,
            "resident_cleanup_required": True,
            # Past its mark, its stages not acknowledged yet.
            "residents_retired": False,
            "remote_retired": False,
            "permanent": False,
            "runtime_incarnation": POD_UID,
            "host_key_fingerprint": HOST_KEY,
        }
    )
    reads = [past_its_mark, _session_row(None)]
    db = SessionLockDB(world)

    async def get_thread(thread_id):
        return copy.deepcopy(reads.pop(0) if len(reads) > 1 else reads[0])

    db.get_thread = get_thread
    service = session_service_for(world, db=db)

    assert run(service.release_session(THREAD_ID)) == ReleaseOutcome(
        "skipped", "switch_off"
    )

    assert protocol == []
    assert reads == [_session_row(None)]
    assert db.lock_calls == [(THREAD_ID, False)]
    assert world.calls == []
