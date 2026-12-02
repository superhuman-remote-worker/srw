"""The release service's order of steps and its reasons, every collaborator faked.

The store functions, the provisioner, the snapshot service, the suspension
service and the quiesce are recorders that share one call list. The quiesce
is always the recorder: no test here runs the real quiesce, its program or
its remote command.
"""

from __future__ import annotations

import asyncio
import copy
import logging
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from orchestrator.services import container_idle_release as release_module
from orchestrator.services.container_idle_release import (
    ContainerIdleReleaseService,
    ReleaseOutcome,
)
from orchestrator.services.container_idle_release_store import (
    IDLE_RELEASE_STALE_SECONDS,
    IdleReleaseRecord,
)
from orchestrator.services.container_provisioner import (
    WorkspaceCleanupOutcome,
    WorkspaceRuntimeAttestation,
    WorkspaceTeardownIdentity,
)
from orchestrator.services.job_workspace_quiesce import QuiesceResult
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
        self.status = "pending_review"
        self.context = {
            "workspace_container": {
                "status": "ready",
                "provisioner": "k8s",
                "_runtime_incarnation": POD_UID,
            }
        }
        self.record = a_record()
        self.record_answer: IdleReleaseRecord | str = self.record
        # Answers of idle_release_authority, in order; the last one repeats.
        self.authority = [True]
        self.authority_calls: list[tuple[str, str]] = []
        self.authority_error: BaseException | None = None
        self.identity = WorkspaceTeardownIdentity(
            pod_uid=POD_UID, pvc_uid=None, service_uid=None
        )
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
        self.quiesce_answer = QuiesceResult(True, "ok", 0)
        self.quiesce_error: BaseException | None = None
        self.quiesce_calls: list[dict] = []
        self.during_capture = None
        self.capture_result = True
        self.capture_writes: dict | None = dict(SNAPSHOT)
        self.capture_calls: list[dict] = []
        self.verify_answer = (True, "ok")
        self.after_verify = None
        self.verify_calls: list[tuple] = []
        self.during_settle = None
        self.settle_result = True
        self.settle_calls: list[dict] = []
        self.settled_intent: dict | None = None
        self.reconcile_outcome: object = WorkspaceCleanupOutcome("retryable")
        self.reconcile_error: BaseException | None = None
        self.advance_result = True
        self.advanced: list[tuple[str, dict | None]] = []
        self.abandon_result = True
        self.abandoned: list[tuple[str, dict]] = []
        self.finished: list[tuple[dict, dict]] = []
        self.finish_error: BaseException | None = None

    def store_record(self, record):
        self.context["idle_release"] = asdict(record)

    def set_workspace(self, **fields):
        self.context["workspace_container"].update(fields)


class FakeDB:
    def __init__(self, world):
        self.world = world

    async def get_job(self, job_id):
        self.world.reads += 1
        assert job_id == JOB_ID
        return {
            "id": job_id,
            "status": self.world.status,
            "context": copy.deepcopy(self.world.context),
        }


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
        return self.world.identity

    async def attest_workspace_runtime(self, owner):
        self.world.calls.append("attest")
        assert owner == WorkspaceOwner.job(JOB_ID)
        return self.world.attestation

    async def get_settled_workspace_suspension(
        self, owner, *, expected_runtime_incarnation
    ):
        self.world.calls.append("settled?")
        assert expected_runtime_incarnation == POD_UID
        return self.world.settled_intent

    async def reconcile_workspace_cleanup_intent(
        self, owner, *, expected_runtime_incarnation, intent_generation=None
    ):
        self.world.calls.append("reconcile")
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

    async def verify_snapshot(self, job_id, *, entity_type="jobs", deep=None):
        self.world.calls.append("verify")
        self.world.verify_calls.append((job_id, entity_type, deep))
        if self.world.after_verify is not None:
            self.world.after_verify()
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
        if isinstance(world.record_answer, IdleReleaseRecord):
            world.store_record(world.record_answer)
        return world.record_answer

    async def idle_release_authority(pool, *, job_id, release_id):
        world.calls.append("authority")
        world.authority_calls.append((job_id, release_id))
        if world.authority_error is not None:
            raise world.authority_error
        return (
            world.authority.pop(0) if len(world.authority) > 1 else world.authority[0]
        )

    async def advance_idle_release(pool, *, job_id, release_id, phase, detail=None):
        world.calls.append(f"advance:{phase}")
        world.advanced.append((phase, detail))
        if world.advance_result:
            world.context["idle_release"].update({**(detail or {}), "phase": phase})
        return world.advance_result

    async def abandon_idle_release(pool, *, job_id, release_id, reason, durations_ms):
        world.calls.append("abandon")
        world.abandoned.append((reason, dict(durations_ms)))
        if world.abandon_result:
            world.context["last_idle_release"] = {
                **world.context.pop("idle_release"),
                "outcome": "abandoned",
                "reason": reason,
            }
        return world.abandon_result

    async def finish_idle_release(pool, *, job_id, release_id, snapshot, durations_ms):
        world.calls.append("finish")
        world.finished.append((dict(snapshot), dict(durations_ms)))
        if world.finish_error is not None:
            raise world.finish_error
        world.context["idle_release"]["phase"] = "released"

    async def quiesce_job_workspace(
        *, host, port, host_key_fingerprint, timeout_seconds=60.0
    ):
        world.calls.append("quiesce")
        world.quiesce_calls.append(
            {"host": host, "port": port, "host_key_fingerprint": host_key_fingerprint}
        )
        if world.quiesce_error is not None:
            raise world.quiesce_error
        return world.quiesce_answer

    for name, fake in (
        ("record_idle_release", record_idle_release),
        ("idle_release_authority", idle_release_authority),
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


# --- before the record -------------------------------------------------------


def test_switch_off_skips_before_any_read(world, monkeypatch):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    outcome = run(service_for(world).release_job(JOB_ID))
    assert outcome == ReleaseOutcome("skipped", "switch_off")
    assert world.calls == [] and world.reads == 0
    assert "idle_release" not in world.context


def test_unavailable_store_skips_before_any_read(world):
    service = service_for(world)
    service._snapshot_service.available = False
    outcome = run(service.release_job(JOB_ID))
    assert outcome == ReleaseOutcome("skipped", "store_unavailable")
    assert world.calls == [] and world.reads == 0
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
    assert world.calls == ["record"]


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
    assert world.verify_calls == [(JOB_ID, "jobs", True)]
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

    world.authority_error = ConnectionError("database gone")
    with caplog.at_level(logging.WARNING, logger=release_module.logger.name):
        assert run(authority()) is False
        assert run(authority()) is False
    unreadable = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(unreadable) == 1 and unreadable[0].exc_info is not None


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


def _a_volume(world):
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


def _capture_failed(world):
    world.capture_result = False
    world.capture_writes = {"status": "capture_failed", "error": "rc=2"}


def _person_during_capture(world):
    # The check before the quiesce passes; the person acts during the capture.
    world.authority = [True, False]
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


AFTER_IDENTITY = ["record", "identity", "attest"]
AFTER_QUIESCE = AFTER_IDENTITY + ["authority", "quiesce", "advance:quiesced"]
AFTER_CAPTURE = AFTER_QUIESCE + ["capture"]
AFTER_VERIFY = AFTER_CAPTURE + ["advance:captured", "verify"]
AT_SETTLE = AFTER_VERIFY + ["advance:verified", "advance:settling", "settle"]

ABANDON_CASES = {
    # id: (setup, reason, calls before the abandon, duration keys)
    "identity_changed_pod": (
        _another_pod_attested,
        "identity_changed",
        AFTER_IDENTITY,
        set(),
    ),
    "identity_changed_host_key": (
        _another_host_key,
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
    "has_volume": (_a_volume, "has_volume", AFTER_IDENTITY, set()),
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
    "quiesce_survivors": (
        _quiesce_survivors,
        "quiesce_survivors",
        AFTER_IDENTITY + ["authority", "quiesce"],
        {"quiesce"},
    ),
    "capture_failed": (
        _capture_failed,
        "capture_failed",
        AFTER_CAPTURE + ["authority"],
        {"quiesce", "capture"},
    ),
    "person_acted": (
        _person_during_capture,
        "person_acted",
        AFTER_CAPTURE + ["authority"],
        {"quiesce", "capture"},
    ),
    "switch_off": (
        _switch_off_during_capture,
        "switch_off",
        AFTER_CAPTURE,
        {"quiesce", "capture"},
    ),
    "capture_failed_no_available_record": (
        _capture_left_no_available_record,
        "capture_failed",
        AFTER_CAPTURE + ["advance:captured"],
        {"quiesce", "capture"},
    ),
    "capture_failed_no_checksum": (
        _capture_left_no_checksum,
        "capture_failed",
        AFTER_CAPTURE + ["advance:captured"],
        {"quiesce", "capture"},
    ),
    "verify_failed": (
        _verify_failed,
        "verify_failed",
        AFTER_VERIFY,
        {"quiesce", "capture", "verify"},
    ),
    "snapshot_changed": (
        _snapshot_changed,
        "snapshot_changed",
        AFTER_VERIFY,
        {"quiesce", "capture", "verify"},
    ),
    "snapshot_changed_gone": (
        _snapshot_gone_after_verify,
        "snapshot_changed",
        AFTER_VERIFY,
        {"quiesce", "capture", "verify"},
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


def test_an_exception_is_logged_with_its_traceback(world, caplog):
    world.quiesce_error = RuntimeError("ssh exploded")
    with caplog.at_level(logging.INFO, logger=release_module.logger.name):
        outcome = run(service_for(world).release_job(JOB_ID))
    assert outcome == ReleaseOutcome("abandoned", "error_RuntimeError")
    [error] = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert error.exc_info is not None and error.exc_info[0] is RuntimeError


def test_cancellation_is_not_a_failure(world):
    world.quiesce_error = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        run(service_for(world).release_job(JOB_ID))
    assert "abandon" not in world.calls
    assert world.context["idle_release"]["release_id"] == world.record.release_id


def test_an_abandon_the_store_refuses_leaves_the_record(world):
    # The settle was admitted, then the last write failed: the store will not
    # drop the record, so the release waits for finish_interrupted.
    world.finish_error = ConnectionError("database gone")
    world.abandon_result = False

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("skipped", "settle_pending")
    assert world.calls[-2:] == ["finish", "abandon"]
    assert world.abandoned[0][0] == "error_ConnectionError"
    assert world.context["idle_release"]["phase"] == "settling"


def test_a_record_that_moved_stops_the_release(world):
    world.advance_result = False
    outcome = run(service_for(world).release_job(JOB_ID))
    assert outcome == ReleaseOutcome("abandoned", "record_changed")
    assert world.calls == AFTER_QUIESCE + ["abandon"]


def test_a_pending_settle_is_not_abandoned(world):
    def admitted():
        world.set_workspace(status="retiring_process_zero")

    world.settle_result = False
    world.during_settle = admitted

    outcome = run(service_for(world).release_job(JOB_ID))

    assert outcome == ReleaseOutcome("skipped", "settle_pending")
    assert world.calls == AT_SETTLE + ["settled?", "reconcile"]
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
    assert world.calls == AT_SETTLE + ["settled?", "reconcile", "finish"]
    [(snapshot, durations)] = world.finished
    assert snapshot == {}
    assert set(durations) == DURATION_KEYS


# --- finish_interrupted ------------------------------------------------------

OLD = IDLE_RELEASE_STALE_SECONDS + 60


def _settling(world, *, age=0.0, workspace_status="ready", status=None):
    world.store_record(a_record(phase="settling", age_seconds=age))
    world.context["idle_release"]["snapshot"] = dict(VERIFIED)
    world.set_workspace(status=workspace_status)
    if status is not None:
        world.status = status


FINISH_CASES = {
    # id: (setup, outcome, calls, abandoned reason or None)
    "no_record": (lambda w: None, ("skipped", "no_record"), [], None),
    "already_released": (
        lambda w: w.store_record(a_record(phase="released")),
        ("skipped", "already_released"),
        [],
        None,
    ),
    "owner_ended": (
        lambda w: (
            w.store_record(a_record(phase="captured")),
            setattr(w, "status", "cancelled"),
        ),
        ("abandoned", "owner_ended"),
        ["abandon"],
        "owner_ended",
    ),
    "owner_ended_while_settling": (
        lambda w: _settling(w, status="failed"),
        ("abandoned", "owner_ended"),
        ["abandon"],
        "owner_ended",
    ),
    "settled_suspension": (
        lambda w: (
            _settling(w, workspace_status="suspended"),
            setattr(w, "settled_intent", {"id": 1}),
        ),
        ("released", "resumed"),
        ["settled?", "finish"],
        None,
    ),
    "settled_by_reconcile": (
        lambda w: (
            _settling(w, workspace_status="retiring_process_zero"),
            setattr(w, "reconcile_outcome", WorkspaceCleanupOutcome("settled", 1)),
        ),
        ("released", "resumed"),
        ["settled?", "reconcile", "finish"],
        None,
    ),
    "admitted_old_not_abandoned": (
        lambda w: _settling(w, age=OLD, workspace_status="retiring_process_zero"),
        ("skipped", "settle_pending"),
        ["settled?", "reconcile"],
        None,
    ),
    "admitted_suspended_old_not_abandoned": (
        lambda w: _settling(w, age=OLD, workspace_status="suspended"),
        ("skipped", "settle_pending"),
        ["settled?", "reconcile"],
        None,
    ),
    "admitted_reconcile_raises": (
        lambda w: (
            _settling(w, age=OLD, workspace_status="retiring_process_zero"),
            setattr(w, "reconcile_error", RuntimeError("apiserver")),
        ),
        ("skipped", "settle_pending"),
        ["settled?", "reconcile"],
        None,
    ),
    "not_admitted_young": (
        lambda w: _settling(w),
        ("skipped", "settle_pending"),
        ["settled?", "reconcile"],
        None,
    ),
    "not_admitted_old": (
        lambda w: _settling(w, age=OLD),
        ("abandoned", "interrupted"),
        ["settled?", "reconcile", "abandon"],
        "interrupted",
    ),
    "not_admitted_other_pod_old": (
        lambda w: (
            _settling(w, age=OLD, workspace_status="suspended"),
            w.set_workspace(_runtime_incarnation=str(uuid4())),
        ),
        ("abandoned", "interrupted"),
        ["settled?", "reconcile", "abandon"],
        "interrupted",
    ),
    "early_phase_young": (
        lambda w: w.store_record(a_record(phase="quiesced")),
        ("skipped", "release_open"),
        [],
        None,
    ),
    "early_phase_old": (
        lambda w: w.store_record(a_record(phase="verified", age_seconds=OLD)),
        ("abandoned", "interrupted"),
        ["abandon"],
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
    if "finish" in calls:
        # The verified snapshot stays as stored; nothing is measured here.
        assert world.finished == [({}, {})]


def test_finish_interrupted_does_not_read_the_switch(world, monkeypatch):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    _settling(world, workspace_status="suspended")
    world.settled_intent = {"id": 1}
    outcome = run(service_for(world).finish_interrupted(JOB_ID))
    assert outcome == ReleaseOutcome("released", "resumed")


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
        while len(seen) < 3:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.01)
        # Every id left the queued set, also the failing one.
        assert service.submit(failing) is True
        while len(seen) < 4:
            await asyncio.sleep(0.01)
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
