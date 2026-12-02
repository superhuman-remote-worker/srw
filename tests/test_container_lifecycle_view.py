"""What a job's container workspace is doing, as the job API shows it.

``container_job_lifecycle_view`` reads the job's row as the store returns it.
The rules are tried in order and the first that matches answers; the last
test checks the view against the wake's own predicate.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from orchestrator.services.container_idle_release_store import (
    IDLE_RELEASE_STALE_SECONDS,
)
from orchestrator.services.container_lifecycle_view import (
    container_job_lifecycle_view,
)
from orchestrator.services.job_workspace_runtime import job_needs_vm
from orchestrator.services.job_workspace_wake import job_workspace_needs_wake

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


# --- rule 1: no Kubernetes workspace, a finished job, a job in a VM ----------


def subjob_on_its_parents_workspace():
    # The live runtime is never copied into a child's row; only the flag is.
    row = job(inherits_parent_workspace=True)
    row["parent_job_id"] = PARENT_ID
    return row


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(job(), id="no-workspace"),
        pytest.param(
            job(ws=asleep(provisioner="docker"), workspace_restore=held()),
            id="docker",
        ),
        pytest.param(job(ws="suspended"), id="workspace-not-an-object"),
        pytest.param(job(workspace_restore=held()), id="held-without-a-workspace"),
        pytest.param(
            job(idle_release=release_record("settling")),
            id="open-record-without-a-workspace",
        ),
        pytest.param(subjob_on_its_parents_workspace(), id="subjob-on-its-parent"),
    ],
)
def test_a_job_without_a_kubernetes_workspace_has_no_view(row):
    assert view(row) is None


@pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
@pytest.mark.parametrize(
    "context",
    [
        pytest.param({"ws": asleep()}, id="asleep"),
        pytest.param({"ws": asleep(), "workspace_restore": held()}, id="held"),
        pytest.param({"ws": workspace("ready", marker=True)}, id="restoring"),
        pytest.param(
            {
                "ws": workspace("retiring_process_zero"),
                "idle_release": release_record("settling"),
            },
            id="releasing",
        ),
    ],
)
def test_a_finished_job_has_no_view(status, context):
    assert view(job(status=status, **context)) is None


#: The contract ``_upgrade_job_to_vm_internal`` writes.
VM_UPGRADE_CONTRACT = {
    "version": 1,
    "requested_backend": "vm",
    "assigned_backend": "vm",
    "assignment_source": "operator_vm_upgrade",
}


@pytest.mark.parametrize(
    "leftover",
    [
        pytest.param({"ws": asleep()}, id="asleep"),
        pytest.param({"ws": workspace("ready", marker=True)}, id="not-restored"),
        pytest.param({"ws": asleep(), "workspace_restore": held()}, id="held"),
        pytest.param(
            {
                "ws": workspace("retiring_process_zero"),
                "idle_release": release_record("settling"),
            },
            id="releasing",
        ),
    ],
)
def test_a_job_in_a_vm_has_no_view_of_the_container_it_left(leftover):
    row = job(
        _workspace_contract=VM_UPGRADE_CONTRACT,
        vm={"requested": True, "upgrade_from": "container"},
        **leftover,
    )
    row["config_override"] = {"workspace": {"backend": "vm"}}
    assert job_needs_vm(row) is True

    assert view(row) is None


# --- rule 2: a held restore ---------------------------------------------------


@pytest.mark.parametrize(
    ("last_error", "reason_code"),
    [
        ("snapshot store unavailable", "snapshot_store_unavailable"),
        ("workspace pod was not created", "workspace_start_failed"),
        ("workspace pod failed to start", "workspace_start_failed"),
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
    ],
)
def test_a_held_restore_says_why_from_its_last_error(ws, last_error, reason_code):
    row = job(ws=ws, workspace_restore=held(last_error))

    assert view(row) == shown("wake_held", since=HELD_AT, reason_code=reason_code)


def test_a_restore_that_is_counted_but_not_held_is_not_held():
    row = job(ws=asleep(), workspace_restore={**held(), "held": False})

    assert view(row) == shown("suspended", since=SUSPENDED_AT)


# --- rule 3: asleep -------------------------------------------------------------


def test_a_released_workspace_is_suspended_since_it_was_put_to_sleep():
    assert view(job(ws=asleep(), idle_release=release_record("released"))) == shown(
        "suspended", since=SUSPENDED_AT
    )


def test_a_workspace_put_to_sleep_without_a_time_has_no_since():
    ws = asleep()
    del ws["suspended_at"]

    assert view(job(ws=ws)) == shown("suspended")


def test_a_workspace_suspended_without_the_restore_marker_is_not_asleep():
    assert view(job(ws=workspace("suspended", suspended_at=SUSPENDED_AT))) is None


# --- rule 4: being started ------------------------------------------------------


@pytest.mark.parametrize(
    "status", ["ready", "restoring", "created", "creating", "pending"]
)
def test_a_workspace_being_restored_is_waking(status):
    assert view(job(ws=workspace(status, marker=True))) == shown("waking")


# --- rule 4a: a restore the wake cannot start ----------------------------------


@pytest.mark.parametrize(
    "status",
    [
        pytest.param("failed", id="failed"),
        pytest.param("deleted", id="deleted"),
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


# --- rule 5: being put to sleep -------------------------------------------------


@pytest.mark.parametrize("recorded_at", [RECORDED_AT, ago(10 * 3600)])
def test_a_release_retiring_the_current_pod_is_releasing(recorded_at):
    # The settle was admitted: the release finishes however old its record.
    row = job(
        ws=workspace("retiring_process_zero"),
        idle_release=release_record("settling", recorded_at=recorded_at),
    )

    assert view(row) == shown("releasing", since=recorded_at)


@pytest.mark.parametrize("phase", ["quiesced", "captured", "verified", "settling"])
def test_a_release_in_progress_on_a_ready_pod_is_releasing(phase):
    row = job(ws=workspace("ready"), idle_release=release_record(phase))

    assert view(row) == shown("releasing", since=RECORDED_AT)


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(
            job(
                ws=workspace("retiring_process_zero"),
                idle_release=release_record("settling", pod=OTHER_POD),
            ),
            id="retiring",
        ),
        pytest.param(
            job(
                ws=workspace("ready", marker=False),
                idle_release=release_record("settling", pod=OTHER_POD),
            ),
            id="ready",
        ),
        pytest.param(
            job(
                ws=workspace("ready", pod=None),
                idle_release=release_record("captured"),
            ),
            id="workspace-without-a-pod",
        ),
    ],
)
def test_a_release_record_of_another_pod_shows_nothing(row):
    assert view(row) is None


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(
            job(ws=workspace("ready"), idle_release=release_record("recorded")),
            id="recorded",
        ),
        pytest.param(
            job(ws=workspace("ready"), idle_release=release_record("released")),
            id="released",
        ),
        pytest.param(
            job(
                ws=workspace("retiring_process_zero"),
                idle_release=release_record("released"),
            ),
            id="retiring-under-a-released-record",
        ),
        pytest.param(
            job(ws=workspace("ready"), idle_release={"phase": "settling"}),
            id="record-that-does-not-parse",
        ),
    ],
)
def test_a_release_that_has_not_quiesced_or_has_ended_is_not_releasing(row):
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


# --- rule 6: otherwise nothing ---------------------------------------------------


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


def disagrees(reason):
    return pytest.mark.xfail(strict=True, reason=reason)


#: Row shapes of a job that has not ended and is not in a VM. A row the wake
#: holds (``job_workspace_needs_wake``) has a view, and a job with a
#: Kubernetes workspace whose view is None is not held. The marked shapes are
#: where the brief's rules and the predicate part; the report names them.
AGREEMENT_ROWS = [
    pytest.param(job(ws=workspace("ready")), id="ready"),
    pytest.param(job(ws=workspace("ready", marker=False)), id="restored"),
    pytest.param(job(ws=workspace("creating")), id="first-creation"),
    pytest.param(job(ws=workspace("failed")), id="failed"),
    pytest.param(job(ws=workspace("deleted")), id="deleted"),
    pytest.param(job(ws=asleep()), id="asleep"),
    pytest.param(
        job(ws=asleep(), idle_release=release_record("settling")),
        id="asleep-release-last-write-missing",
    ),
    pytest.param(
        job(ws=asleep(), idle_release=release_record("released")),
        id="asleep-released",
    ),
    *(
        pytest.param(job(ws=workspace(status, marker=True)), id=f"{status}-marker")
        for status in ["ready", "restoring", "created", "creating", "pending"]
    ),
    *(
        pytest.param(job(ws=workspace(status, marker=True)), id=f"{status}-marker")
        for status in ["failed", "deleted", "being-invented"]
    ),
    pytest.param(
        job(ws=workspace("retiring_process_zero", marker=True)),
        id="retiring-marker",
    ),
    pytest.param(job(ws=asleep(), workspace_restore=held()), id="held"),
    pytest.param(
        job(ws=workspace("ready", marker=False), workspace_restore=held()),
        id="held-on-a-restored-pod",
    ),
    pytest.param(
        job(ws=workspace("ready"), workspace_restore={**held(), "held": False}),
        id="counted-not-held",
    ),
    pytest.param(
        job(
            ws=workspace("retiring_process_zero"),
            idle_release=release_record("settling"),
        ),
        id="retiring-under-its-release",
    ),
    *(
        pytest.param(
            job(ws=workspace("ready"), idle_release=release_record(phase)),
            id=f"ready-{phase}",
        )
        for phase in ["quiesced", "captured", "verified", "settling"]
    ),
    pytest.param(
        job(
            ws=workspace("ready", marker=False),
            idle_release=release_record("settling", pod=OTHER_POD),
        ),
        id="ready-record-of-another-pod",
    ),
    pytest.param(
        job(ws=workspace("ready"), idle_release=release_record("released")),
        id="ready-released-record",
    ),
    pytest.param(
        job(workspace_restore=held()),
        id="held-without-a-workspace",
        marks=disagrees(
            "rule 1 shows nothing without a Kubernetes workspace; the predicate "
            "holds a held record (the wake answers UNAVAILABLE)"
        ),
    ),
    pytest.param(
        job(ws=workspace("retiring_process_zero")),
        id="retiring-without-a-release",
        marks=disagrees(
            "rule 5 needs a release record; a retirement without one (the "
            "lifecycle's own suspension) is RELEASING to the wake"
        ),
    ),
    pytest.param(
        job(ws=workspace("suspended", suspended_at=SUSPENDED_AT)),
        id="suspended-without-the-marker",
        marks=disagrees("rule 3 needs the marker; the predicate holds the status"),
    ),
    pytest.param(
        job(ws=workspace("restoring")),
        id="restoring-without-the-marker",
        marks=disagrees("rule 4 needs the marker; the predicate holds the status"),
    ),
    pytest.param(
        job(ws=workspace("deleted"), idle_release=release_record("settling")),
        id="open-record-of-a-deleted-pod",
        marks=disagrees(
            "rule 5 needs a ready or retiring Pod; the predicate holds any open "
            "record of the current Pod (the wake answers UNAVAILABLE)"
        ),
    ),
    pytest.param(
        job(ws=workspace("ready"), idle_release=release_record("recorded")),
        id="ready-recorded",
        marks=disagrees(
            "rule 5 leaves out phase recorded; the wake answers RELEASING for "
            "its first 90 s and the predicate holds it"
        ),
    ),
    pytest.param(
        job(
            ws=workspace("ready"),
            idle_release=release_record(
                "settling", recorded_at=ago(IDLE_RELEASE_STALE_SECONDS + 60)
            ),
        ),
        id="ready-stale-settling",
        marks=disagrees(
            "a stale record shows nothing; the predicate holds it until the "
            "wake drops it"
        ),
    ),
]


@pytest.mark.parametrize("row", AGREEMENT_ROWS)
def test_the_view_does_not_contradict_the_wake_predicate(row):
    assert row["status"] not in {"completed", "failed", "cancelled"}
    assert job_needs_vm(row) is False
    needs_wake = job_workspace_needs_wake(row)
    result = view(row)
    has_kubernetes_workspace = (
        isinstance(row["context"].get("workspace_container"), dict)
        and row["context"]["workspace_container"].get("provisioner") == "k8s"
    )

    if needs_wake:
        assert result is not None
    if result is None and has_kubernetes_workspace:
        assert needs_wake is False
