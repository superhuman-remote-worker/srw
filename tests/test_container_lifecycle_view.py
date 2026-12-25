"""What a job's container workspace is doing, as the job API shows it.

``container_job_lifecycle_view`` reads the job's row as the store returns it.
The rules are tried in order and the first that matches answers. The last
tests hold the view against the wake's predicate and against the wake's own
answer for a bounded product of row shapes.
"""

from __future__ import annotations

import asyncio
import copy
import itertools
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio

from orchestrator.services.container_idle_release_store import (
    IDLE_RELEASE_STALE_SECONDS,
)
from orchestrator.services import container_lifecycle_view as view_module
from orchestrator.services.container_lifecycle_view import (
    container_job_lifecycle_view,
)
from orchestrator.services.job_workspace_restore_record import (
    RESTORE_WAITS_FOR_LAST_POD,
    RESTORE_WAITS_FOR_LAST_VOLUME,
)
from orchestrator.services import job_final_save
from orchestrator.services import job_workspace_wake as wake_module
from orchestrator.services.ide_session import ide_workspace_wake_state
from orchestrator.services.job_projection import redact_job_config_override
from orchestrator.services.job_workspace_runtime import job_needs_vm
from orchestrator.services.job_workspace_wake import (
    WakeDependencies,
    WakeState,
    job_workspace_needs_wake,
    wake_job_workspace,
)

JOB_ID = "6f1f2a51-58d3-4c55-9a3c-1d6a7c2b9e01"
PARENT_ID = "8e7d6c5b-4a39-4281-9f0e-1d2c3b4a5f6e"
POD = "0b5a4c1e-4f7e-4e0e-9a51-2c1a3d4e5f60"
OTHER_POD = "9d8c7b6a-5f4e-4d3c-8b2a-1f0e9d8c7b6a"
MARKER = "_snapshot_restore_required"
NOW = datetime(2026, 12, 2, 12, 0, tzinfo=timezone.utc)
RECORDED_AT = "2026-12-02T11:59:00+00:00"
SUSPENDED_AT = "2026-12-02T09:30:00+00:00"
HELD_AT = "2026-12-02T11:00:00+00:00"
UPDATED_AT = "2026-12-02T11:58:00+00:00"


def workspace(status, *, marker=None, pod=POD, provisioner="k8s", **fields):
    projection = {"status": status, "provisioner": provisioner, **fields}
    if pod is not None:
        projection["_runtime_incarnation"] = pod
    if marker is not None:
        projection[MARKER] = marker
    return projection


def asleep(**fields):
    """A workspace a release put to sleep, as the settle leaves it."""
    return workspace(
        "suspended",
        marker=True,
        **{"pod_ip": None, "suspended_at": SUSPENDED_AT, **fields},
    )


def release_record(phase, *, pod=POD, recorded_at=RECORDED_AT):
    """A whole release record, as the store writes it."""
    return {
        "release_id": "4a3b2c1d-0e9f-4a8b-9c7d-6e5f4a3b2c1d",
        "phase": phase,
        "wait_status": "pending_review",
        "episode_id": "6a2b4c8d-1e3f-4a5b-9c7d-8e0f1a2b3c4d",
        "episode_revision": 1,
        "runtime_incarnation": pod,
        "workspace_generation": "9b8a7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d",
        "ssh_host_key_fingerprint": "SHA256:" + "R" * 43,
        "recorded_at": recorded_at,
    }


def held(last_error="restore timed out", *, held_at=HELD_AT):
    return {
        "attempts": 4,
        "held": True,
        "held_at": held_at,
        "last_error": last_error,
    }


def job(*, status="paused", ws=None, **context):
    full = dict(context)
    if ws is not None:
        full["workspace_container"] = ws
    return {"id": JOB_ID, "status": status, "updated_at": UPDATED_AT, "context": full}


def view(row, *, now=NOW):
    return container_job_lifecycle_view(row, now=now)


def shown(state, *, since=None, reason_code=None):
    return {
        "state": state,
        "since": since,
        "reason_code": reason_code,
        "idle_expires_at": None,
        "next_retry_at": None,
    }


def ago(seconds):
    return (NOW - timedelta(seconds=seconds)).isoformat()


# --- rule 1: a finished job, a job in a VM -----------------------------------


@pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
@pytest.mark.parametrize(
    "context",
    [
        pytest.param({"ws": asleep()}, id="asleep"),
        pytest.param({"ws": asleep(), "workspace_restore": held()}, id="held"),
        pytest.param({"workspace_restore": held()}, id="held-without-a-workspace"),
        pytest.param({"ws": workspace("ready", marker=True)}, id="restoring"),
        pytest.param({"ws": workspace("retiring_process_zero")}, id="retiring"),
        pytest.param(
            {"ws": workspace("ready"), "idle_release": release_record("settling")},
            id="releasing",
        ),
    ],
)
def test_a_finished_job_has_no_view(status, context):
    assert view(job(status=status, **context)) is None


def unsaved(*, pod=POD, **fields):
    """The record of a finished job's kept workspace."""
    return {
        "runtime_incarnation": pod,
        "since": RECORDED_AT,
        "reason_code": "snapshot_failed",
        "attempts": 1,
        "next_try_at": UPDATED_AT,
        "kept_until": "2026-12-09T11:59:00+00:00",
        **fields,
    }


@pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
def test_a_finished_job_shows_the_workspace_whose_files_are_not_saved(status):
    row = job(
        status=status,
        ws=workspace("retiring_process_zero"),
        _unsaved_workspace=unsaved(),
    )

    assert view(row) == {
        **shown("unsaved", since=RECORDED_AT, reason_code="snapshot_failed"),
        "next_retry_at": UPDATED_AT,
        "kept_until": "2026-12-09T11:59:00+00:00",
    }


@pytest.mark.parametrize(
    ("status", "ws", "record"),
    [
        pytest.param("completed", workspace("deleted"), unsaved(), id="deleted"),
        pytest.param(
            "completed", workspace("ready"), unsaved(pod=OTHER_POD), id="another-pod"
        ),
        pytest.param("completed", None, unsaved(), id="no-workspace"),
        pytest.param("processing", workspace("ready"), unsaved(), id="not-finished"),
    ],
)
def test_a_leftover_record_shows_nothing(status, ws, record):
    assert view(job(status=status, ws=ws, _unsaved_workspace=record)) is None


def waiting_volume(**fields):
    """The record of an ended job's volume that waits for its save."""
    return {
        "state": "due",
        "pvc_uid": "claim-uid",
        "runtime_incarnation": POD,
        "since": RECORDED_AT,
        "attempts": 1,
        "last_error": "its files could not be copied to the snapshot store",
        "next_attempt_at": UPDATED_AT,
        **fields,
    }


@pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
@pytest.mark.parametrize(
    ("days", "until"), [(None, None), (7, "2026-12-09T11:59:00+00:00")]
)
def test_a_volume_whose_save_failed_shows_like_a_kept_workspace(
    monkeypatch, status, days, until
):
    monkeypatch.setattr(job_final_save, "UNSAVED_VOLUME_KEEP_DAYS", days)
    row = job(status=status, ws=workspace("deleted"), final_save=waiting_volume())

    assert view(row) == {
        **shown("unsaved", since=RECORDED_AT, reason_code="snapshot_failed"),
        "next_retry_at": UPDATED_AT,
        "kept_until": until,
    }


@pytest.mark.parametrize(
    "why",
    [
        "the snapshot store does not answer",
        "the snapshot store takes no files",
        "no snapshot store is configured",
    ],
)
def test_a_volume_that_waits_for_its_store_shows_that(why):
    """No try of the job is counted then."""
    record = waiting_volume(attempts=0, next_attempt_at=None, last_error=why)

    assert view(job(status="completed", final_save=record)) == {
        **shown("unsaved", since=RECORDED_AT, reason_code="snapshot_store_unavailable"),
        "next_retry_at": None,
        "kept_until": None,
    }


@pytest.mark.parametrize(
    "record",
    [
        pytest.param(waiting_volume(attempts=0, last_error=None), id="not-tried-yet"),
        pytest.param(waiting_volume(state="saved"), id="saved"),
    ],
)
def test_a_volume_whose_save_did_not_fail_shows_nothing(record):
    assert view(job(status="completed", final_save=record)) is None


def test_a_volume_that_is_being_deleted_is_not_shown_as_kept():
    record = waiting_volume(last_error="its volume is being deleted")

    assert view(job(status="completed", final_save=record)) == {
        **shown("unsaved", since=RECORDED_AT, reason_code="volume_being_deleted"),
        "next_retry_at": None,
        "kept_until": None,
    }


#: The contract ``_upgrade_job_to_vm_internal`` writes.
VM_UPGRADE_CONTRACT = {
    "version": 1,
    "requested_backend": "vm",
    "assigned_backend": "vm",
    "assignment_source": "operator_vm_upgrade",
}


def upgraded_job(**leftover):
    """A job after its VM upgrade, with the container it ran in before."""
    row = job(
        _workspace_contract=VM_UPGRADE_CONTRACT,
        vm={"requested": True, "upgrade_from": "container"},
        **leftover,
    )
    row["config_override"] = {"workspace": {"backend": "vm"}}
    return row


@pytest.mark.parametrize(
    "leftover",
    [
        pytest.param({"ws": asleep()}, id="asleep"),
        pytest.param({"ws": workspace("ready", marker=True)}, id="not-restored"),
        pytest.param({"ws": asleep(), "workspace_restore": held()}, id="held"),
        pytest.param({"ws": workspace("retiring_process_zero")}, id="retiring"),
        pytest.param(
            {"ws": workspace("ready"), "idle_release": release_record("captured")},
            id="releasing",
        ),
    ],
)
def test_a_job_in_a_vm_has_no_view_of_the_container_it_left(leftover):
    row = upgraded_job(**leftover)
    assert job_needs_vm(row) is True

    assert view(row) is None


def test_a_subjob_on_its_parents_workspace_has_no_view_of_a_workspace_in_its_row():
    # A child that rides its parent's workspace owns none: a workspace record
    # in its own row is not its workspace, whatever it says. The predicate
    # answers the same by the same test.
    row = job(ws=asleep(), inherits_parent_workspace=True)
    row["parent_job_id"] = PARENT_ID

    assert job_workspace_needs_wake(row) is False
    assert view(row) is None


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(job(status="completed", ws=asleep()), id="finished"),
        pytest.param(job(), id="no-workspace"),
        pytest.param(job(ws=asleep(provisioner="docker")), id="docker"),
    ],
)
def test_a_row_without_a_kubernetes_workspace_or_a_hold_never_resolves_a_contract(
    row, monkeypatch
):
    # The cheap exits come first: the contract is resolved only for a row
    # the view could show something for.
    def resolve(job):
        raise AssertionError("the contract was resolved")

    monkeypatch.setattr(view_module, "job_needs_vm", resolve)

    assert view(row) is None


# --- rule 2: a held restore ---------------------------------------------------


@pytest.mark.parametrize(
    ("last_error", "reason_code"),
    [
        ("snapshot store unavailable", "snapshot_store_unavailable"),
        ("workspace volume is gone", "volume_missing"),
        ("workspace volume was replaced", "volume_replaced"),
        ("workspace pod was not created", "workspace_start_failed"),
        ("workspace pod failed to start", "workspace_start_failed"),
        ("workspace pod did not start in time", "workspace_start_failed"),
        ("restore timed out", "restore_failed"),
        ("snapshot extraction failed on restore", "restore_failed"),
        ("no SSH host after provisioning for restore", "restore_failed"),
        ("restore exception", "restore_failed"),
        (None, "restore_failed"),
    ],
)
@pytest.mark.parametrize(
    "ws",
    [
        pytest.param(asleep(), id="asleep"),
        pytest.param(workspace("ready", marker=True), id="new-pod"),
        pytest.param(workspace("creating", marker=True), id="creating"),
        pytest.param(workspace("retiring_process_zero"), id="retiring"),
        pytest.param(None, id="no-workspace"),
        pytest.param(asleep(provisioner="docker"), id="docker"),
    ],
)
def test_a_held_restore_says_why_from_its_last_error(ws, last_error, reason_code):
    # Also without a Kubernetes workspace: the predicate holds such a job
    # until a person retries.
    row = job(ws=ws, workspace_restore=held(last_error))

    assert view(row) == shown("wake_held", since=HELD_AT, reason_code=reason_code)


def test_a_restore_that_is_counted_but_not_held_is_not_held():
    row = job(ws=asleep(), workspace_restore={**held(), "held": False})

    assert view(row) == shown("suspended", since=SUSPENDED_AT)


# --- rule 3: no Kubernetes workspace ------------------------------------------


def subjob_on_its_parents_workspace():
    # The live runtime is never copied into a child's row; only the flag is.
    row = job(inherits_parent_workspace=True)
    row["parent_job_id"] = PARENT_ID
    return row


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(job(), id="no-workspace"),
        pytest.param(job(ws=asleep(provisioner="docker")), id="docker"),
        pytest.param(job(ws="suspended"), id="workspace-not-an-object"),
        pytest.param(
            job(idle_release=release_record("settling")),
            id="open-record-without-a-workspace",
        ),
        pytest.param(subjob_on_its_parents_workspace(), id="subjob-on-its-parent"),
    ],
)
def test_a_job_without_a_kubernetes_workspace_has_no_view(row):
    assert view(row) is None


# --- rule 4: a Pod being retired ----------------------------------------------


@pytest.mark.parametrize("marker", [None, True])
@pytest.mark.parametrize("recorded_at", [RECORDED_AT, ago(10 * 3600)])
def test_a_pod_retired_under_its_release_is_releasing_since_the_record(
    recorded_at, marker
):
    # The settle was admitted: the release finishes however old its record.
    row = job(
        ws=workspace("retiring_process_zero", marker=marker),
        idle_release=release_record("settling", recorded_at=recorded_at),
    )

    assert view(row) == shown("releasing", since=recorded_at)


@pytest.mark.parametrize("marker", [None, True])
@pytest.mark.parametrize(
    "record",
    [
        pytest.param(None, id="no-record"),
        pytest.param(release_record("settling", pod=OTHER_POD), id="another-pods"),
        pytest.param(release_record("released"), id="released"),
    ],
)
def test_a_pod_retired_without_a_release_of_its_own_is_releasing(record, marker):
    # The lifecycle's own suspension retires a Pod without a release record.
    ws = workspace("retiring_process_zero", marker=marker)
    row = job(ws=ws) if record is None else job(ws=ws, idle_release=record)

    assert view(row) == shown("releasing")


# --- rule 5: asleep -------------------------------------------------------------


def test_a_released_workspace_is_suspended_since_it_was_put_to_sleep():
    assert view(job(ws=asleep(), idle_release=release_record("released"))) == shown(
        "suspended", since=SUSPENDED_AT
    )


def test_a_workspace_that_waits_for_its_last_pod_says_so():
    waits = {"attempts": 1, "last_error": RESTORE_WAITS_FOR_LAST_POD, "held": False}

    assert view(job(ws=asleep(), workspace_restore=waits)) == shown(
        "suspended", since=SUSPENDED_AT, reason_code="last_pod_stopping"
    )


def test_a_job_that_something_else_stops_does_not_wait_for_its_last_pod():
    """The text of that reason says that the job goes on by itself."""
    waits = {"attempts": 1, "last_error": RESTORE_WAITS_FOR_LAST_POD, "held": False}
    asleep_only = shown("suspended", since=SUSPENDED_AT)

    for hold in (
        {"_operator_pause_hold": {"source": "public_pause"}},
        {"_worker_execution_hold": {"version": 1}},
    ):
        assert view(job(ws=asleep(), workspace_restore=waits, **hold)) == asleep_only
    below = {
        **job(ws=asleep(), workspace_restore=waits),
        "_stopped_ancestor_id": PARENT_ID,
    }
    assert view(below) == asleep_only
    # The single job is projected from the same row.
    single = redact_job_config_override(
        below,
        vm_mode=lambda: "external",
        runtime_incarnation_key="_runtime_incarnation",
        redact_config_override=lambda config: config,
    )
    assert single["workspace_lifecycle"] == asleep_only


def test_a_job_that_waits_for_its_last_volume_says_so_until_it_has_a_workspace():
    waits = {"attempts": 0, "last_error": RESTORE_WAITS_FOR_LAST_VOLUME, "held": False}

    for ws in (None, workspace("deleted")):
        assert view(job(ws=ws, workspace_restore=waits)) == shown(
            "waking", reason_code="last_volume_busy"
        )
        # Not below a stopped job; its IDE never asks for this wait.
        below = {**job(ws=ws, workspace_restore=waits), "_stopped_ancestor_id": "p"}
        assert view(below) is None
        assert ide_workspace_wake_state(job(ws=ws, workspace_restore=waits)) is None
    assert view(job(ws=workspace("ready"), workspace_restore=waits)) is None
    assert view(job(status="cancelled", workspace_restore=waits)) is None


@pytest.mark.parametrize(
    "hold",
    [
        {"_operator_pause_hold": {"source": "public_pause", "hold_id": "h"}},
        {"_operator_pause_hold": {"source": "workspace_disk_full"}},
        {"_operator_pause_hold": True},
        {"_worker_execution_hold": {"reason": "unknown"}},
    ],
)
def test_a_job_that_waits_for_a_resume_does_not_wait_for_its_last_volume(hold):
    """The dispatcher leaves it alone, so the free volume does not start it."""
    waits = {"attempts": 0, "last_error": RESTORE_WAITS_FOR_LAST_VOLUME, "held": False}

    for ws in (None, workspace("deleted")):
        assert view(job(ws=ws, workspace_restore=waits, **hold)) is None


def test_a_workspace_put_to_sleep_without_a_time_has_no_since():
    ws = asleep()
    del ws["suspended_at"]

    assert view(job(ws=ws)) == shown("suspended")


# --- rule 6: being started ------------------------------------------------------


@pytest.mark.parametrize(
    "status", ["ready", "restoring", "created", "creating", "pending"]
)
def test_a_workspace_being_restored_is_waking(status):
    assert view(job(ws=workspace(status, marker=True))) == shown("waking")


# --- rule 7: a restore the wake cannot start ----------------------------------


@pytest.mark.parametrize(
    "status",
    [
        pytest.param("failed", id="failed"),
        pytest.param(None, id="no-status"),
        pytest.param("being-invented", id="unknown-status"),
        pytest.param(["ready"], id="status-not-a-string"),
    ],
)
def test_a_restore_marker_on_a_workspace_the_wake_cannot_restore_is_held(status):
    ws = workspace(status, marker=True)
    if status is None:
        del ws["status"]

    assert view(job(ws=ws)) == shown("wake_held", reason_code="restore_failed")


@pytest.mark.parametrize("status", ["paused", "pending_review", "waiting"])
def test_a_restore_marker_left_on_a_deleted_workspace_shows_nothing(status):
    # A job that ended under restore and was resumed: its workspace is gone,
    # and the marker is a leftover nothing is restored from.
    row = job(status=status, ws=workspace("deleted", marker=True))

    assert job_workspace_needs_wake(row) is False
    assert view(row) is None


@pytest.mark.parametrize("marker", [None, True])
@pytest.mark.parametrize(
    "phase", ["recorded", "quiesced", "captured", "verified", "settling"]
)
@pytest.mark.parametrize("status", ["cancelled", "paused"])
def test_an_open_release_record_left_on_a_deleted_workspace_shows_nothing(
    status, phase, marker
):
    # The job ended while a release of its Pod was open, and the job-end
    # teardown deleted that Pod; a Resume queues it for a new workspace. The
    # record holds nothing, so nothing is shown as being put to sleep.
    row = job(
        status=status,
        ws=workspace("deleted", marker=marker),
        idle_release=release_record(phase),
    )

    assert job_workspace_needs_wake(row) is False
    assert view(row) is None


@pytest.mark.parametrize("status", ["suspended", "restoring"])
@pytest.mark.parametrize("marker", [None, False])
def test_a_workspace_asleep_without_the_restore_marker_is_held(status, marker):
    # The wake cannot restore it, and the job stays queued.
    ws = workspace(status, marker=marker, suspended_at=SUSPENDED_AT)

    assert view(job(ws=ws)) == shown("wake_held", reason_code="restore_failed")


# --- rule 8: being put to sleep -------------------------------------------------


@pytest.mark.parametrize(
    "phase", ["recorded", "quiesced", "captured", "verified", "settling"]
)
def test_a_release_in_progress_on_a_ready_pod_is_releasing(phase):
    # From the moment it is recorded: the quiesce may already be running.
    row = job(ws=workspace("ready"), idle_release=release_record(phase))

    assert view(row) == shown("releasing", since=RECORDED_AT)


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(
            job(
                ws=workspace("ready", marker=False),
                idle_release=release_record("settling", pod=OTHER_POD),
            ),
            id="another-pods",
        ),
        pytest.param(
            job(
                ws=workspace("ready", pod=None),
                idle_release=release_record("captured"),
            ),
            id="workspace-without-a-pod",
        ),
        pytest.param(
            job(ws=workspace("ready"), idle_release=release_record("released")),
            id="released",
        ),
        pytest.param(
            job(ws=workspace("ready"), idle_release={"phase": "settling"}),
            id="record-that-does-not-parse",
        ),
    ],
)
def test_a_release_record_that_is_not_an_open_one_of_this_pod_shows_nothing(row):
    assert view(row) is None


def test_a_stale_release_record_is_not_releasing():
    def at_age(seconds):
        return job(
            ws=workspace("ready"),
            idle_release=release_record("settling", recorded_at=ago(seconds)),
        )

    assert view(at_age(IDLE_RELEASE_STALE_SECONDS + 1)) is None
    assert view(at_age(IDLE_RELEASE_STALE_SECONDS)) is None
    assert view(at_age(IDLE_RELEASE_STALE_SECONDS - 1)) == shown(
        "releasing", since=ago(IDLE_RELEASE_STALE_SECONDS - 1)
    )


def test_the_age_of_a_release_is_measured_against_the_current_time():
    def recorded(moment):
        return job(
            ws=workspace("ready"),
            idle_release=release_record("captured", recorded_at=moment.isoformat()),
        )

    current = datetime.now(timezone.utc)

    assert container_job_lifecycle_view(recorded(current))["state"] == "releasing"
    assert container_job_lifecycle_view(recorded(current - timedelta(hours=2))) is None


# --- rule 9: otherwise nothing ---------------------------------------------------


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(job(ws=workspace("ready")), id="ready"),
        pytest.param(job(ws=workspace("ready", marker=False)), id="restored"),
        pytest.param(
            job(
                ws=workspace("ready", marker=False),
                workspace_restore={
                    "attempts": 0,
                    "held": False,
                    "held_at": None,
                    "last_error": None,
                    "restored_at": "2026-12-02T11:30:00+00:00",
                    "notice_pending": True,
                    "notice_id": "1d2c3b4a-5f6e-4d7c-8b9a-0f1e2d3c4b5a",
                    "source": "snapshot",
                },
            ),
            id="restored-notice-pending",
        ),
        pytest.param(job(ws=workspace("creating")), id="first-creation"),
        pytest.param(job(ws=workspace("failed")), id="failed"),
        pytest.param(job(ws=workspace("deleted")), id="deleted"),
    ],
)
def test_a_ready_workspace_has_no_view(row):
    assert view(row) is None


# --- since ------------------------------------------------------------------------


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(job(ws=asleep(updated_at=UPDATED_AT)), id="asleep"),
        pytest.param(job(ws=workspace("suspended", marker=True)), id="asleep-no-time"),
        pytest.param(job(ws=workspace("ready", marker=True)), id="waking"),
        pytest.param(job(ws=workspace("failed", marker=True)), id="held-by-status"),
        pytest.param(
            job(ws=asleep(), workspace_restore={**held(), "held_at": None}),
            id="held-no-time",
        ),
        pytest.param(
            job(ws=workspace("suspended", suspended_at=SUSPENDED_AT)),
            id="held-without-the-marker",
        ),
        pytest.param(job(ws=workspace("retiring_process_zero")), id="retiring"),
        pytest.param(
            job(ws=workspace("ready"), idle_release=release_record("captured")),
            id="releasing",
        ),
    ],
)
def test_since_never_comes_from_updated_at(row):
    result = view(row)

    assert result is not None
    assert result["since"] != UPDATED_AT
    assert UPDATED_AT not in json.dumps(result)


@pytest.mark.parametrize(
    ("stored", "since"),
    [
        ("2026-12-02T10:30:00+01:00", "2026-12-02T09:30:00+00:00"),
        ("2026-12-02T09:30:00.123456Z", "2026-12-02T09:30:00.123456+00:00"),
        ("2026-12-02T09:30:00", None),
        ("yesterday", None),
        (1764667800, None),
    ],
)
def test_since_is_utc_or_none(stored, since):
    assert view(job(ws=asleep(suspended_at=stored)))["since"] == since
    row = job(ws=asleep(), workspace_restore=held(held_at=stored))
    assert view(row)["since"] == since


# --- malformed rows ---------------------------------------------------------------


def test_a_context_stored_as_text_is_read():
    row = job()
    row["context"] = json.dumps({"workspace_container": asleep()})

    assert view(row) == shown("suspended", since=SUSPENDED_AT)


def subjob_with_a_workspace_in_its_row():
    row = job(ws=asleep(), inherits_parent_workspace=True)
    row["parent_job_id"] = PARENT_ID
    return row


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(job(ws=asleep()), id="asleep"),
        pytest.param(job(ws=asleep(), workspace_restore=held()), id="held"),
        pytest.param(job(workspace_restore=held()), id="held-without-a-workspace"),
        pytest.param(job(ws=workspace("ready", marker=True)), id="waking"),
        pytest.param(
            job(ws=workspace("ready"), idle_release=release_record("captured")),
            id="releasing",
        ),
        pytest.param(upgraded_job(ws=asleep()), id="vm-tier"),
        pytest.param(subjob_with_a_workspace_in_its_row(), id="subjob"),
    ],
)
def test_a_row_given_as_dicts_or_as_json_text_shows_the_same(row):
    as_text = {**row, "context": json.dumps(row["context"])}
    if "config_override" in row:
        as_text["config_override"] = json.dumps(row["config_override"])

    assert view(as_text) == view(row)


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(None, id="no-row"),
        pytest.param("opaque", id="row-not-an-object"),
        pytest.param({"id": JOB_ID, "status": "paused"}, id="no-context"),
        *(
            pytest.param({"id": JOB_ID, "status": "paused", "context": value}, id=name)
            for name, value in [
                ("context-null", None),
                ("context-opaque-text", "opaque"),
                ("context-invalid-json", "{invalid"),
                ("context-json-list", "[]"),
                ("context-json-null", "null"),
                ("context-list", []),
                ("context-number", 17),
            ]
        ),
        pytest.param(
            {"status": ["paused"], "context": {"workspace_container": asleep()}},
            id="status-not-a-string",
        ),
        pytest.param(job(ws=asleep(), workspace_restore="held"), id="restore-text"),
        pytest.param(
            job(ws=asleep(), workspace_restore=held(["boom"])), id="error-not-text"
        ),
        pytest.param(job(ws=workspace("ready"), idle_release="open"), id="record-text"),
        pytest.param(
            job(ws=workspace("suspended", marker="true")), id="marker-not-a-bool"
        ),
    ],
)
def test_a_malformed_row_does_not_raise(row):
    result = view(row)

    assert result is None or set(result) == {
        "state",
        "since",
        "reason_code",
        "idle_expires_at",
        "next_retry_at",
    }


# --- agreement with the wake ---------------------------------------------------------

#: Workspace statuses, and the release records a row can carry: the age is
#: the record's at ``NOW``; the wake asks the database for the same age.
STATUSES = [
    "ready",
    "suspended",
    "restoring",
    "retiring_process_zero",
    "created",
    "creating",
    "pending",
    "failed",
    "deleted",
    None,
    "being-invented",
]
RECORDS = {
    "no-record": None,
    "recorded": release_record("recorded", recorded_at=ago(60)),
    "recorded-past-quiesce": release_record("recorded", recorded_at=ago(200)),
    "quiesced": release_record("quiesced", recorded_at=ago(60)),
    "settling": release_record("settling", recorded_at=ago(60)),
    "settling-stale": release_record(
        "settling", recorded_at=ago(IDLE_RELEASE_STALE_SECONDS + 60)
    ),
    "released": release_record("released", recorded_at=ago(60)),
    "another-pods": release_record("settling", pod=OTHER_POD, recorded_at=ago(60)),
}
#: Records that are open and name the current Pod.
OWN_OPEN_RECORDS = {
    "recorded",
    "recorded-past-quiesce",
    "quiesced",
    "settling",
    "settling-stale",
}

#: The two shapes where the predicate holds a job and the view says None, on
#: purpose (ruling S42).
STALE_RECORD_OF_ITS_OWN_POD = (
    "a ready workspace under a stale record of its own Pod: the wake drops the "
    "record and goes on"
)
RECORD_ON_ANOTHER_STATUS = (
    "an open record of the current Pod on a workspace that is not ready, "
    "suspended, restoring, retiring or deleted and has no marker: a record "
    "names a Pod that was ready when it was written"
)


def intended_difference(status, marker, held_restore, record):
    """Which named difference a shape is, or None. Rows with the marker on
    any status but deleted, and suspended or restoring rows without it, are
    shown by rules 5 to 7; the marker and an open release record on a
    deleted workspace are leftovers that neither the predicate nor the view
    counts: the Pod they name went with the job's end."""
    if held_restore or (marker and status != "deleted"):
        return None
    if record not in OWN_OPEN_RECORDS or status == "deleted":
        return None
    if status == "ready" and record == "settling-stale":
        return STALE_RECORD_OF_ITS_OWN_POD
    if status not in {"ready", "suspended", "restoring", "retiring_process_zero"}:
        return RECORD_ON_ANOTHER_STATUS
    return None


def shape(status, marker, held_restore, record, *, provisioner="k8s"):
    context = {}
    if provisioner is not None:
        ws = workspace(status, marker=marker, provisioner=provisioner)
        if status is None:
            del ws["status"]
        context["workspace_container"] = ws
    if held_restore:
        context["workspace_restore"] = held()
    if RECORDS[record] is not None:
        context["idle_release"] = RECORDS[record]
    return job(**context)


#: Every combination for a Kubernetes workspace, and the rows without one.
#: Left out on purpose: ready with the marker under a young ``recorded``
#: record of its own Pod (the view says waking, the wake RELEASING). It
#: cannot arise: ``record_idle_release`` refuses a workspace whose marker is
#: set (``restore_open``), and a restore makes a new Pod the record does not
#: name.
SHAPES = [
    pytest.param(
        shape(status, marker, held_restore, record),
        intended_difference(status, marker, held_restore, record),
        id=f"{status}-{'marker' if marker else 'no-marker'}"
        f"-{'held' if held_restore else 'not-held'}-{record}",
    )
    for status, marker, held_restore, record in itertools.product(
        STATUSES, [None, True], [False, True], RECORDS
    )
    if not (status == "ready" and marker and not held_restore and record == "recorded")
] + [
    pytest.param(
        shape("suspended", True, held_restore, record, provisioner=provisioner),
        None,
        id=f"{provisioner or 'no'}-workspace-{'held' if held_restore else 'not-held'}"
        f"-{record}",
    )
    for provisioner, held_restore, record in itertools.product(
        [None, "docker"], [False, True], RECORDS
    )
]


@pytest.mark.parametrize(("row", "difference"), SHAPES)
def test_the_view_shows_every_job_the_wake_predicate_holds(row, difference):
    assert job_needs_vm(row) is False
    held_by_the_wake = job_workspace_needs_wake(row)
    result = view(row)

    # Held by the predicate and shown as nothing. For a row with a Kubernetes
    # workspace this is also the other direction: a view of None means the
    # predicate does not hold the job.
    breaks = held_by_the_wake and result is None
    # These and only these shapes differ.
    assert breaks is (difference is not None), difference


@pytest.fixture
def wake_writes(monkeypatch):
    """The wake's record and release writes, replaced by recorders: nothing
    real is read or written, and no quiesce is involved."""
    calls = SimpleNamespace(
        finish=AsyncMock(return_value=None),
        # Every drop the wake asks for here is of a release on a ready Pod,
        # whose settle the database has not admitted: the drop succeeds.
        abandon=AsyncMock(return_value=True),
        age=AsyncMock(),
        read_record=AsyncMock(return_value=None),
        reset=AsyncMock(return_value=True),
        attempt=AsyncMock(return_value={}),
    )
    monkeypatch.setattr(wake_module, "finish_idle_release", calls.finish)
    monkeypatch.setattr(wake_module, "abandon_idle_release", calls.abandon)
    monkeypatch.setattr(wake_module, "idle_release_age_seconds", calls.age)
    monkeypatch.setattr(wake_module, "read_restore_record", calls.read_record)
    monkeypatch.setattr(wake_module, "reset_restore_hold", calls.reset)
    monkeypatch.setattr(wake_module, "record_restore_attempt", calls.attempt)
    return calls


@pytest_asyncio.fixture(autouse=True)
async def no_restore_outlives_its_test():
    yield
    left = list(wake_module._restore_tasks.values())
    for task in left:
        task.cancel()
    await asyncio.gather(*left, return_exceptions=True)
    wake_module._restore_tasks.clear()


class OneJobStore:
    """``get_job`` only, returning a copy of the one row."""

    def __init__(self, row):
        self.row = row

    async def get_job(self, job_id):
        return copy.deepcopy(self.row) if job_id == JOB_ID else None


#: What the view may say for each answer of the wake.
VIEW_FOR_WAKE_ANSWER = {
    WakeState.HELD: {"wake_held"},
    WakeState.RELEASING: {"releasing"},
    # The young record the wake drops when asked shows releasing until then.
    WakeState.READY: {None, "releasing"},
}


@pytest.mark.asyncio
@pytest.mark.parametrize(("row", "difference"), SHAPES)
async def test_the_view_does_not_contradict_the_wake(wake_writes, row, difference):
    record = row["context"].get("idle_release")
    if record is not None:
        wake_writes.age.return_value = (
            NOW - datetime.fromisoformat(record["recorded_at"])
        ).total_seconds()
    restorer = SimpleNamespace(restore=AsyncMock(return_value=True))

    answer = await wake_job_workspace(
        JOB_ID,
        dependencies=WakeDependencies(
            store=OneJobStore(row), workspace_suspension=restorer
        ),
        inline=True,
    )
    result = view(row)
    state = result["state"] if result is not None else None

    if answer.state is WakeState.WAKING:
        # From a restore it started: asleep or starting. Without one, a
        # first creation, which is workspace_creation's to show.
        allowed = {"waking", "suspended"} if restorer.restore.await_count else {None}
    elif answer.state is WakeState.UNAVAILABLE:
        allowed = {"wake_held"} if job_workspace_needs_wake(row) else {None}
    else:
        allowed = VIEW_FOR_WAKE_ANSWER[answer.state]
    # Only the record on another status breaks it: the wake answers
    # UNAVAILABLE for a failed or unknown status under it.
    breaks = state not in allowed
    assert breaks is (
        difference == RECORD_ON_ANOTHER_STATUS and answer.state is WakeState.UNAVAILABLE
    ), (answer, state)
