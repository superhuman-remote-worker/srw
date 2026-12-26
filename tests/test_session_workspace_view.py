"""What a Session's container workspace is doing, as the public Session shows it.

The public field ``container_lifecycle`` says whether a stateless Session's
container workspace is asleep, being brought back, or held. A Session whose
idle release keeps failing after its point of no return is held: its processes
are stopped, it is tried only once per wait period, and the field says that it
needs attention.
"""

import json
import subprocess
import sys

import pytest

from orchestrator.services.session_workspace_view import (
    REASON_START_TIMED_OUT,
    REASON_VOLUME_MISSING,
    REASON_VOLUME_REPLACED,
    projected_idle_release,
    session_container_lifecycle,
)

ATTENTION_AT = "2026-12-07T09:00:00.123456+00:00"


def test_a_held_release_names_the_store_when_the_store_is_the_cause():
    thread = {
        "metadata": {
            "idle_release": {
                "attention_at": ATTENTION_AT,
                "failed_passes": 5,
                "last_failure_reason": "store_unreachable",
            }
        }
    }

    assert session_container_lifecycle(thread)["reason_code"] == "store_unreachable"


def test_a_held_release_is_shown_as_needing_attention():
    thread = {
        "metadata": {
            "idle_release": {
                "attention_at": ATTENTION_AT,
                "failed_passes": 2,
                "last_failure_reason": "capture_failed",
            }
        }
    }

    assert session_container_lifecycle(thread) == {
        "state": "release_held",
        "since": ATTENTION_AT,
        "reason_code": "release_failed",
        "idle_expires_at": None,
        "next_retry_at": None,
    }


@pytest.mark.parametrize(
    "metadata",
    [
        {},
        {
            "idle_release": {
                "failed_passes": 1,
                "last_failure_reason": "capture_failed",
                "last_failure_at": ATTENTION_AT,
            }
        },
        {"idle_release": "held"},
        {"idle_release": {"attention_at": 1765098000, "failed_passes": 5}},
    ],
    ids=[
        "no_idle_release",
        "no_attention_at",
        "idle_release_a_string",
        "attention_at_not_a_string",
    ],
)
def test_a_session_without_a_held_release_has_no_view(metadata):
    assert session_container_lifecycle({"metadata": metadata}) is None


# The view of a container Session's own workspace: asleep, being brought back,
# or none. Rows are what the store returns: metadata is JSON text.

THREAD_ID = "6f1d3c1e-7a51-4c55-9f3a-8f9a3d1f0b11"
POD_A = "4a7e9c2d-1b3f-4e5a-9c8d-7f6e5d4c3b2a"
POD_B = "7c1d2e3f-4a5b-4c6d-8e7f-9a0b1c2d3e4f"
GENERATION = "33333333-3333-4333-8333-333333333333"
SUSPENDED_AT = "2026-12-06T10:12:00+00:00"
ASLEEP = {
    "status": "suspended",
    "_snapshot_restore_required": True,
    "suspended_at": SUSPENDED_AT,
}
AWAKE_STATUSES = ["created", "active", "awaiting_user"]


def _row(status="active", workspace=None, **metadata):
    """A stateless Session's row as the store returns it."""
    root = {
        "workspace_container": {"status": "ready", "provisioner": "k8s"}
        | (workspace or {}),
        **metadata,
    }
    return {
        "id": THREAD_ID,
        "status": status,
        "execution_lane": "stateless",
        "metadata": json.dumps(root),
    }


def _restore_creation(*, mode="restore", replaces_uid=POD_A):
    return {
        "generation": GENERATION,
        "mode": mode,
        "attempted": False,
        "replaces_uid": replaces_uid,
    }


def _release_marker(*, process_stage_started=True, **extra):
    return {
        "terminal_token": 3,
        "disposition": "suspended",
        "process_stage_started": process_stage_started,
        "runtime_incarnation": POD_A,
        **extra,
    }


def _releasing(*, record="ready", idle_release=None, **marker):
    """A Session in the middle of an idle release (Begin left it suspended)."""
    metadata = {
        "_stateless_workspace_retirement_pending": True,
        "_stateless_claim_retirement": _release_marker(**marker),
        "idle_release": {"release_id": "release-1", "terminal_token": 3}
        | (idle_release or {}),
    }
    return _row("suspended", {"status": record}, **metadata)


def _view(state, *, since=None, reason_code=None):
    return {
        "state": state,
        "since": since,
        "reason_code": reason_code,
        "idle_expires_at": None,
        "next_retry_at": None,
    }


def _without_workspace(row):
    metadata = json.loads(row["metadata"])
    metadata.pop("workspace_container")
    return {**row, "metadata": json.dumps(metadata)}


def test_an_awake_session_with_a_ready_workspace_has_no_view():
    assert session_container_lifecycle(_row()) is None


@pytest.mark.parametrize(
    "thread",
    [
        _row("ended", ASLEEP),
        _row(
            "ended",
            ASLEEP,
            _stateless_workspace_retirement_pending=True,
            _stateless_claim_retirement={"terminal_token": 3, "permanent": False},
        ),
        {
            **_row(
                "active",
                {
                    **ASLEEP,
                    "status": "deleted",
                    "_runtime_creation": _restore_creation(),
                },
            ),
            "runtime_retirement_token": "retire",
            "runtime_retirement_authorized_at": "2026-12-06T10:00:00+00:00",
        },
    ],
    ids=["ended_asleep", "pending_end", "awake_armed_with_authorized_end"],
)
def test_an_ended_session_or_a_pending_end_has_no_view(thread):
    assert session_container_lifecycle(thread) is None


@pytest.mark.parametrize(
    "thread",
    [
        {**_row("suspended", ASLEEP), "execution_lane": "pinned"},
        _row("suspended", {**ASLEEP, "provisioner": "docker"}),
        _without_workspace(_row("suspended", ASLEEP)),
    ],
    ids=["pinned", "docker", "no_workspace_container"],
)
def test_a_pinned_or_non_kubernetes_session_has_no_view(thread):
    assert session_container_lifecycle(thread) is None


def test_an_asleep_session_is_suspended_since_it_was_put_to_sleep():
    assert session_container_lifecycle(_row("suspended", ASLEEP)) == {
        "state": "suspended",
        "since": "2026-12-06T10:12:00+00:00",
        "reason_code": None,
        "idle_expires_at": None,
        "next_retry_at": None,
    }


@pytest.mark.parametrize("record", ["ready", "retiring_process_zero"])
@pytest.mark.parametrize("process_stage_started", [False, True])
def test_a_pending_idle_release_without_a_waiting_message_is_suspended(
    record, process_stage_started
):
    thread = _releasing(record=record, process_stage_started=process_stage_started)

    assert session_container_lifecycle(thread) == _view("suspended")


def test_a_message_kept_behind_a_release_makes_it_waking():
    thread = _releasing(record="retiring_process_zero", wake_after_release=True)

    assert session_container_lifecycle(thread) == _view("waking")


@pytest.mark.parametrize("status", AWAKE_STATUSES)
@pytest.mark.parametrize(
    "workspace",
    [
        {**ASLEEP, "_runtime_creation": _restore_creation()},
        {
            **ASLEEP,
            "status": "deleted",
            "_runtime_creation": _restore_creation(),
        },
        {
            **ASLEEP,
            "status": "created",
            "_runtime_creation": _restore_creation(),
        },
        {"status": "restoring", "_snapshot_restore_required": True},
    ],
    ids=["suspended_armed", "deleted_armed", "created", "restoring"],
)
def test_an_awake_session_whose_restore_is_on_its_way_is_waking(status, workspace):
    assert session_container_lifecycle(_row(status, workspace)) == _view("waking")


def test_an_awake_session_with_an_asleep_record_and_nothing_armed_is_waking():
    # The admission woke it; its ensure has not armed the restore yet.
    assert session_container_lifecycle(_row("active", ASLEEP)) == _view("waking")


def _without_its_volume(status="active", **missing):
    """Woken, but the volume of the Pod that was released (A) is gone."""
    return _row(
        status,
        {
            **ASLEEP,
            "_runtime_incarnation": POD_A,
            "restore_volume_missing": {"replaces_uid": POD_A, "at": T1} | missing,
        },
    )


@pytest.mark.parametrize("status", AWAKE_STATUSES)
def test_a_wake_whose_volume_is_gone_is_waking_with_the_reason(status):
    assert REASON_VOLUME_MISSING == "volume_missing"
    assert session_container_lifecycle(_without_its_volume(status)) == _view(
        "waking", reason_code="volume_missing"
    )


def test_another_claim_with_the_name_of_the_volume_has_its_own_reason():
    assert REASON_VOLUME_REPLACED == "volume_replaced"
    replaced = _without_its_volume(other_claim_uid=POD_B)
    assert session_container_lifecycle(replaced) == _view(
        "waking", reason_code="volume_replaced"
    )
    for unreadable in (None, "", 7):
        assert session_container_lifecycle(
            _without_its_volume(other_claim_uid=unreadable)
        ) == _view("waking", reason_code="volume_missing")


def test_a_missing_volume_is_not_shown_for_another_pod_or_another_state():
    assert session_container_lifecycle(
        _without_its_volume(replaces_uid=POD_B)
    ) == _view("waking")
    assert session_container_lifecycle(_without_its_volume(replaces_uid=None)) == _view(
        "waking"
    )
    assert session_container_lifecycle(
        _row("active", {**ASLEEP, "restore_volume_missing": "gone"})
    ) == _view("waking")
    # Asleep again, or on its way back: it is not what the person waits for.
    asleep = session_container_lifecycle(_without_its_volume("suspended"))
    assert (asleep["state"], asleep["reason_code"]) == ("suspended", None)
    # A restore armed for another Pod than the one the record names.
    armed = json.loads(_without_its_volume()["metadata"])["workspace_container"]
    armed["_runtime_creation"] = _restore_creation(replaces_uid=POD_B)
    assert session_container_lifecycle(_row("active", armed)) == _view("waking")


@pytest.mark.parametrize("cleared", [False, True])
@pytest.mark.parametrize(
    ("other", "reason"),
    [({}, "volume_missing"), ({"other_claim_uid": POD_B}, "volume_replaced")],
)
def test_an_armed_restore_whose_volume_is_gone_says_so_before_a_refusal(
    cleared, other, reason
):
    armed = json.loads(_without_its_volume(**other)["metadata"])["workspace_container"]
    armed["_runtime_creation"] = _restore_creation(replaces_uid=POD_A)
    armed["restore_refusals"] = {"count": 2, "replaces_uid": POD_A, "last_at": T1}
    if cleared:
        armed.update(status="deleted", _runtime_incarnation=None)

    assert session_container_lifecycle(_row("active", armed)) == _view(
        "waking", reason_code=reason
    )


@pytest.mark.parametrize(
    "thread",
    [
        _row("active", {"_snapshot_restore_required": True}),
        _row("active", {**ASLEEP, "status": "deleted"}),
        _row("active", {"status": "failed"}),
        _row(
            "created",
            {
                "status": "created",
                "_runtime_creation": _restore_creation(
                    mode="create", replaces_uid=None
                ),
            },
        ),
        _row(
            "awaiting_user",
            None,
            last_idle_release={"release_id": "release-1", "outcome": "cancelled"},
        ),
    ],
    ids=[
        "ready_with_old_marker",
        "deleted_without_restore",
        "failed",
        "first_creation",
        "release_given_back_before_its_mark",
    ],
)
def test_a_workspace_that_is_not_coming_back_has_no_view(thread):
    assert session_container_lifecycle(thread) is None


def _malformed(change):
    thread = _row("active", {**ASLEEP, "status": "deleted"})
    metadata = json.loads(thread["metadata"])
    change(metadata)
    return {**thread, "metadata": json.dumps(metadata)}


@pytest.mark.parametrize(
    "thread",
    [
        {**_row(), "metadata": "not json"},
        {**_row(), "metadata": "[]"},
        {**_row(), "metadata": json.dumps({"workspace_container": ["ready"]})},
        _malformed(lambda m: m["workspace_container"].update(_runtime_creation="x")),
        {
            **_releasing(),
            "metadata": json.dumps(
                {
                    "workspace_container": {"status": "ready", "provisioner": "k8s"},
                    "_stateless_workspace_retirement_pending": True,
                    "_stateless_claim_retirement": "suspended",
                }
            ),
        },
        {
            **_releasing(),
            "metadata": json.dumps(
                {
                    **json.loads(_releasing()["metadata"]),
                    "idle_release": ["attention_at"],
                }
            ),
        },
        _malformed(
            lambda m: m["workspace_container"].update(
                _runtime_creation=_restore_creation(), restore_refusals=[POD_A, 2]
            )
        ),
        _malformed(
            lambda m: m["workspace_container"].update(
                _runtime_creation=_restore_creation(),
                restore_refusals={"replaces_uid": POD_A, "count": "2"},
            )
        ),
        _row("suspended", {**ASLEEP, "suspended_at": "yesterday"}),
        _row("suspended", {**ASLEEP, "suspended_at": 42}),
        _malformed(lambda m: m["workspace_container"].update(status=["x"])),
        _malformed(lambda m: m["workspace_container"].update(status={"a": 1})),
    ],
    ids=[
        "metadata_not_json",
        "metadata_a_list",
        "workspace_a_list",
        "creation_a_string",
        "marker_a_string",
        "idle_release_a_list",
        "refusals_a_list",
        "refusal_count_text",
        "suspended_at_not_a_time",
        "suspended_at_a_number",
        "workspace_status_a_list",
        "workspace_status_an_object",
    ],
)
def test_a_malformed_row_does_not_raise(thread):
    view = session_container_lifecycle(thread)

    assert view is None or view["since"] is None
    if view is not None:
        assert view["reason_code"] is None


def test_since_is_utc_or_none():
    in_berlin = _row(
        "suspended", {**ASLEEP, "suspended_at": "2026-12-06T11:12:00+01:00"}
    )
    no_offset = _row("suspended", {**ASLEEP, "suspended_at": "2026-12-06T10:12:00"})

    assert session_container_lifecycle(in_berlin)["since"] == (
        "2026-12-06T10:12:00+00:00"
    )
    assert session_container_lifecycle(no_offset) == _view("suspended")


def test_importing_the_view_loads_no_store_or_provisioner():
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            (
                "import sys\n"
                "import orchestrator.services.session_workspace_view\n"
                "loaded = sorted(name for name in (\n"
                "    'orchestrator.database.postgres',\n"
                "    'orchestrator.services.container_provisioner',\n"
                "    'asyncpg',\n"
                "    'fastapi',\n"
                ") if name in sys.modules)\n"
                "print(loaded)\n"
                "sys.exit(1 if loaded else 0)\n"
            ),
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, result.stdout + result.stderr


def test_the_idle_release_the_projection_strips_is_the_one_the_view_reads():
    pending = json.loads(_releasing()["metadata"])
    end = {
        **pending,
        "_stateless_claim_retirement": {"terminal_token": 3, "permanent": False},
    }
    stateless = {"execution_lane": "stateless"}

    assert (
        projected_idle_release(stateless, pending)
        == pending["_stateless_claim_retirement"]
    )
    assert projected_idle_release(stateless, end) is None
    assert projected_idle_release({"execution_lane": "pinned"}, pending) is None
    assert (
        projected_idle_release(
            stateless, {**pending, "_stateless_workspace_retirement_pending": "yes"}
        )
        is None
    )


# Step 5: a release held after failing past its point of no return.

T1 = "2026-12-06T10:30:00+00:00"
T2 = "2026-12-06T10:45:00+00:00"


def test_a_held_release_needs_attention_since_it_was_held():
    held = {
        "failed_passes": 5,
        "last_failure_reason": "capture_failed",
        "last_failure_at": T1,
        "attention_at": T2,
    }

    assert session_container_lifecycle(
        _releasing(record="retiring_process_zero", idle_release=held)
    ) == {
        "state": "release_held",
        "since": T2,
        "reason_code": "release_failed",
        "idle_expires_at": None,
        "next_retry_at": None,
    }
    assert (
        session_container_lifecycle(
            _releasing(idle_release=held, wake_after_release=True)
        )["state"]
        == "release_held"
    )
    counted = {key: held[key] for key in held if key != "attention_at"}
    assert session_container_lifecycle(
        _releasing(idle_release={**counted, "failed_passes": 3})
    ) == _view("suspended")
    assert (
        session_container_lifecycle(
            _releasing(
                idle_release={**held, "last_failure_reason": "store_unreachable"}
            )
        )["reason_code"]
        == "store_unreachable"
    )


# Step 6: a wake whose restore Pod the cluster refused waits for its next try.


def _refused(*, record="deleted", **refusals):
    return _row(
        "active",
        {
            **ASLEEP,
            "status": record,
            "_runtime_creation": _restore_creation(),
            "restore_refusals": {
                "replaces_uid": POD_A,
                "count": 2,
                "last_status": 403,
                "last_reason": "exceeded quota",
                "last_at": T1,
            }
            | refusals,
        },
    )


def test_a_refused_wake_is_waking_with_the_reason():
    assert session_container_lifecycle(_refused()) == {
        "state": "waking",
        "since": None,
        "reason_code": "cluster_refused",
        "idle_expires_at": None,
        "next_retry_at": None,
    }
    # The cluster accepted the retry's Pod (the record is ``created`` only
    # then): the refusal no longer holds, though it is still counted.
    assert session_container_lifecycle(_refused(record="created")) == _view("waking")


@pytest.mark.parametrize(
    "refusals",
    [{"replaces_uid": POD_B}, {"count": 0}, {"count": True}],
    ids=["another_released_pod", "no_refusal", "count_a_bool"],
)
def test_a_refusal_of_an_earlier_wake_is_not_shown(refusals):
    assert session_container_lifecycle(_refused(**refusals)) == _view("waking")


# Task 5: a wake whose restore Pod did not start in time asks for a new one.


def _timed_out(*, record="deleted", refusals=None, **timeouts):
    workspace = {
        **ASLEEP,
        "status": record,
        "_runtime_creation": _restore_creation(),
        "restore_start_timeouts": {
            "replaces_uid": POD_A,
            "count": 1,
            "last_runtime": POD_B,
            "last_reason": "start_deadline",
            "last_at": T1,
        }
        | timeouts,
    }
    if refusals is not None:
        workspace["restore_refusals"] = {
            "replaces_uid": POD_A,
            "count": 1,
            "last_status": 403,
            "last_reason": "exceeded quota",
            "last_at": T1,
        } | refusals
    return _row("active", workspace)


def test_a_wake_whose_restore_pod_did_not_start_in_time_is_waking_with_the_reason():
    assert REASON_START_TIMED_OUT == "start_timed_out"
    assert session_container_lifecycle(_timed_out()) == _view(
        "waking", reason_code="start_timed_out"
    )
    assert session_container_lifecycle(_timed_out(last_reason="stopped")) == _view(
        "waking", reason_code="start_timed_out"
    )
    # The cluster accepted the next Pod (the record is ``created`` only
    # then): it is that Pod's start that is awaited now.
    assert session_container_lifecycle(_timed_out(record="created")) == _view("waking")


@pytest.mark.parametrize(
    "timeouts",
    [{"replaces_uid": POD_B}, {"count": 0}, {"count": True}],
    ids=["another_released_pod", "no_give_back", "count_a_bool"],
)
def test_a_start_timeout_of_an_earlier_wake_is_not_shown(timeouts):
    assert session_container_lifecycle(_timed_out(**timeouts)) == _view("waking")


def test_the_later_of_a_refusal_and_a_start_timeout_is_the_reason():
    refused_last = _timed_out(refusals={"last_at": T2})
    timed_out_last = _timed_out(last_at=T2, refusals={"last_at": T1})

    assert session_container_lifecycle(refused_last) == _view(
        "waking", reason_code="cluster_refused"
    )
    assert session_container_lifecycle(timed_out_last) == _view(
        "waking", reason_code="start_timed_out"
    )
