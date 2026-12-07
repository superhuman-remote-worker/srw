"""The Cockpit shows a Session in the middle of an idle release as asleep.

``redact_thread_metadata`` is the one reader that tells an idle release from
an End: a pending End is ``ending`` with End-retry and Delete controls, while
a pending idle release is the Session's own ``suspended`` status. Public JSON
never carries a release record, a Pod UID or a host-key fingerprint of it.
"""

import copy
import json

from orchestrator.services.thread_projection import redact_thread_metadata

THREAD_ID = "6f1d3c1e-7a51-4c55-9f3a-8f9a3d1f0b11"
GENERATION = "0b6c2f0e-3a1d-4c0e-8d55-4c8e2f9a1b22"
POD_UID = "4a7e9c2d-1b3f-4e5a-9c8d-7f6e5d4c3b2a"
RESERVATION_ID = "9d8c7b6a-5f4e-4d3c-8b2a-1f0e9d8c7b6a"
FINGERPRINT = "SHA256:" + "Q" * 43


def _session(*, disposition=None, with_records=True):
    marker = {
        "terminal_token": 3,
        "previous_lease_token": None,
        "previous_leased_by": None,
        "previous_queue_state": "done",
        "claimant_quiesced": True,
        "quiesced_by": "no_unresolved_claims",
        "shell_retirement_required": True,
        "resident_cleanup_required": True,
        "residents_retired": True,
        "residents_retired_by": "protocol",
        "remote_retired": False,
        "permanent": False,
        "workspace_absence_proven": False,
        "workspace_generation": GENERATION,
        "runtime_incarnation": POD_UID,
        "host_key_fingerprint": FINGERPRINT,
        "endpoint_generation": GENERATION,
    }
    if disposition is not None:
        marker["disposition"] = disposition
    if disposition == "suspended":
        marker["process_stage_started"] = True
    ack = {
        "kind": "protocol",
        "terminal_token": 3,
        "workspace_generation": GENERATION,
        "endpoint_generation": GENERATION,
        "runtime_incarnation": POD_UID,
        "host_key_fingerprint": FINGERPRINT,
        "proof": {},
    }
    metadata = {
        "workspace_container": {
            "status": "retiring_process_zero",
            "provisioner": "k8s",
        },
        "_stateless_workspace_retirement_pending": True,
        "_stateless_claim_retirement": marker,
        "_stateless_resident_retirement_ack": ack,
    }
    if with_records:
        metadata["idle_release"] = {
            "release_id": "release-1",
            "phase": "recorded",
            "terminal_token": 3,
            "runtime_incarnation": POD_UID,
            "ssh_host_key_fingerprint": FINGERPRINT,
            "recorded_at": "2026-12-04T09:00:00+00:00",
        }
    return {
        "id": THREAD_ID,
        "status": "suspended" if disposition == "suspended" else "ended",
        "execution_lane": "stateless",
        "runtime_generation": GENERATION,
        "metadata": json.dumps(metadata),
    }


def test_a_pending_idle_release_is_shown_as_asleep():
    result = redact_thread_metadata(_session(disposition="suspended"))

    assert result["runtime_retirement_pending"] is False
    assert result["retirement_disposition"] is None
    assert result["retirement_permanent"] is False
    assert result["status"] == "suspended"


def test_a_pending_end_is_still_shown_as_ending():
    thread = _session(with_records=False)
    result = redact_thread_metadata(copy.deepcopy(thread))

    assert result["runtime_retirement_pending"] is True
    assert result["retirement_disposition"] == "ended"
    assert result["retirement_permanent"] is False
    assert result["status"] == "ended"
    # Byte for byte what a pending End publishes today, marker included.
    assert result["metadata"] == json.loads(thread["metadata"])


def test_release_records_are_not_in_public_session_responses():
    pending = _session(disposition="suspended")
    state = json.loads(pending["metadata"])
    state["last_idle_release"] = {
        "release_id": "release-0",
        "outcome": "released",
        "reason": "ok",
        "finished_at": "2026-12-04T08:00:00+00:00",
        "durations_ms": {},
        "runtime_incarnation": POD_UID,
        "ssh_host_key_fingerprint": FINGERPRINT,
    }
    state["_stateless_shell_retirement_ack"] = dict(
        state["_stateless_resident_retirement_ack"]
    )
    pending["metadata"] = json.dumps(state)
    # An ended Session keeps its last release record for people only.
    ended = {
        **_session(with_records=False),
        "metadata": json.dumps(
            {
                "workspace_container": {"status": "deleted"},
                "last_idle_release": state["last_idle_release"],
                "idle_release": state["idle_release"],
            }
        ),
    }

    for thread in (pending, ended):
        result = redact_thread_metadata(thread)
        published = json.dumps(result)
        for key in (
            "idle_release",
            "last_idle_release",
        ):
            assert key not in result["metadata"]
        assert POD_UID not in published
        assert FINGERPRINT not in published
    published = json.dumps(redact_thread_metadata(pending))
    for key in (
        "_stateless_workspace_retirement_pending",
        "_stateless_claim_retirement",
        "_stateless_resident_retirement_ack",
        "_stateless_shell_retirement_ack",
        "idle_release",
        "last_idle_release",
    ):
        assert key not in published


def test_a_held_release_reaches_the_public_session_as_container_lifecycle():
    held = _session(disposition="suspended")
    state = json.loads(held["metadata"])
    state["idle_release"].update(
        {
            "failed_passes": 5,
            "last_failure_reason": "capture_failed",
            "last_failure_at": "2026-12-04T09:20:00+00:00",
            "attention_at": "2026-12-04T09:20:00+00:00",
        }
    )
    held["metadata"] = json.dumps(state)

    result = redact_thread_metadata(held)

    assert result["container_lifecycle"]["state"] == "release_held"
    assert result["container_lifecycle"]["since"] == "2026-12-04T09:20:00+00:00"
    assert "idle_release" not in result["metadata"]
    assert POD_UID not in json.dumps(result)
    # A Session without a view: the field is there and null. (A pending
    # release without a hold is asleep: see the container lifecycle tests.)
    for thread in (
        _session(with_records=False),
        {"id": THREAD_ID, "status": "awaiting_user", "metadata": None},
    ):
        result = redact_thread_metadata(thread)
        assert "container_lifecycle" in result
        assert result["container_lifecycle"] is None


def test_restore_refusals_are_not_in_public_session_responses():
    """The count of a refused restore Pod and the cluster's own reason are for
    people reading the database, not for the owner API."""
    thread = {
        "id": THREAD_ID,
        "status": "created",
        "execution_lane": "stateless",
        "runtime_generation": GENERATION,
        "metadata": json.dumps(
            {
                "workspace_container": {
                    "status": "deleted",
                    "provisioner": "k8s",
                    "_snapshot_restore_required": True,
                    "restore_refusals": {
                        "replaces_uid": POD_UID,
                        "count": 2,
                        "last_status": 403,
                        "last_reason": "exceeded quota: workspace-pods",
                        "last_at": "2026-12-07T04:00:00+00:00",
                    },
                }
            }
        ),
    }

    result = redact_thread_metadata(thread)

    workspace = result["metadata"]["workspace_container"]
    assert "restore_refusals" not in workspace
    assert workspace["status"] == "deleted"
    assert "exceeded quota" not in json.dumps(result)


def test_public_session_carries_the_container_lifecycle_view():
    asleep = redact_thread_metadata(_session(disposition="suspended"))
    ending = redact_thread_metadata(_session(with_records=False))

    assert asleep["container_lifecycle"]["state"] == "suspended"
    assert ending["container_lifecycle"] is None


def test_the_view_is_computed_before_the_release_records_are_stripped():
    thread = _session(disposition="suspended")
    state = json.loads(thread["metadata"])
    state["_stateless_claim_retirement"]["wake_after_release"] = True
    thread["metadata"] = json.dumps(state)

    result = redact_thread_metadata(thread)

    assert result["container_lifecycle"]["state"] == "waking"
    assert "_stateless_claim_retirement" not in result["metadata"]


def test_the_creation_records_are_not_in_public_session_responses():
    """A wake's creation names the released Pod and the reservation that
    creates its successor; they are for the orchestrator, not the owner API."""
    thread = {
        "id": THREAD_ID,
        "status": "active",
        "execution_lane": "stateless",
        "runtime_generation": GENERATION,
        "metadata": json.dumps(
            {
                "workspace_container": {
                    "status": "deleted",
                    "provisioner": "k8s",
                    "_snapshot_restore_required": True,
                    "_runtime_creation": {
                        "generation": GENERATION,
                        "mode": "restore",
                        "attempted": False,
                        "replaces_uid": POD_UID,
                    },
                    "_creation_reservation_id": RESERVATION_ID,
                    "_creation_claim_token": "7",
                    "restore_refusals": {"replaces_uid": POD_UID, "count": 1},
                }
            }
        ),
    }

    result = redact_thread_metadata(thread)

    workspace = result["metadata"]["workspace_container"]
    for key in (
        "_runtime_creation",
        "_creation_reservation_id",
        "_creation_claim_token",
        "restore_refusals",
    ):
        assert key not in workspace
    assert POD_UID not in json.dumps(result)
    assert RESERVATION_ID not in json.dumps(result)
    assert workspace == {
        "status": "deleted",
        "provisioner": "k8s",
        "_snapshot_restore_required": True,
    }
    assert result["container_lifecycle"]["state"] == "waking"
