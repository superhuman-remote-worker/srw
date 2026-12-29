"""The Cockpit shows a Session in the middle of an idle release as asleep.

``redact_thread_metadata`` is the one reader that tells an idle release from
an End: a pending End is ``ending`` with End-retry and Delete controls, while
a pending idle release is the Session's own ``suspended`` status. Public JSON
never carries an End's or a release's record, a Pod UID or a host-key
fingerprint of it, nor the IDE record, the claim records of the executors,
the workspace Pod's address or its UID in the cloud mount records; the owner
reads ``runtime_retirement_pending``, ``retirement_disposition``,
``retirement_permanent`` and ``container_lifecycle``.
"""

import copy
import json

import pytest

from orchestrator.services.thread_projection import redact_thread_metadata
from shared.session_retirement import (
    ClaimantAuthority,
    active_claim_authority,
    claim_loss_hold,
    stateless_retirement_authority,
    stateless_settled_retirement_authority,
    unresolved_claim_losses,
)

THREAD_ID = "6f1d3c1e-7a51-4c55-9f3a-8f9a3d1f0b11"
GENERATION = "0b6c2f0e-3a1d-4c0e-8d55-4c8e2f9a1b22"
POD_UID = "4a7e9c2d-1b3f-4e5a-9c8d-7f6e5d4c3b2a"
RESERVATION_ID = "9d8c7b6a-5f4e-4d3c-8b2a-1f0e9d8c7b6a"
FINGERPRINT = "SHA256:" + "Q" * 43
PVC_UID = "5b4a3928-1706-4f5e-8d4c-3b2a19087f6e"
SUSPENSION_INTENT_ID = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d"
CLEAR_INTENT_ID = "2b3c4d5e-6f7a-4b8c-9d0e-1f2a3b4c5d6e"
NAMESPACE = "agent-workspaces"

#: The End's and the release's records (``shared.session_retirement``).
END_RECORD_KEYS = (
    "_stateless_workspace_retirement_pending",
    "_stateless_claim_retirement",
    "_stateless_resident_retirement_ack",
    "_stateless_shell_retirement_ack",
    "_stateless_workspace_retirement_settled",
)
#: What those records name: the Pod, its host key, its storage, the
#: reservation of a refused restore and the intents behind it.
END_RECORD_IDENTITIES = (
    POD_UID,
    FINGERPRINT,
    PVC_UID,
    RESERVATION_ID,
    SUSPENSION_INTENT_ID,
    CLEAR_INTENT_ID,
)

POD_IP = "10.42.7.31"
CLAIMANT_POD = "srw-agent-stateless-68d8c97ff6-w97cz"
CLAIMANT_POD_UID = "c3d4e5f6-a7b8-4c9d-8e0f-1a2b3c4d5e6f"
LOST_POD = "srw-agent-stateless-68d8c97ff6-q7w9z"
LOST_POD_UID = "d4e5f6a7-b8c9-4d0e-9f1a-2b3c4d5e6f70"
SETTLED_POD = "srw-agent-stateless-68d8c97ff6-k1p3n"
SETTLED_POD_UID = "e5f6a7b8-c9d0-4e1f-8a2b-3c4d5e6f7081"
IDE_LAST_ACTIVITY = "2026-12-08T08:41:07.512345+00:00"

#: The IDE record, the executors' claim records (``shared.session_retirement``)
#: and the workspace Pod's address in the provisioner's ready record.
WORKSPACE_IDENTITY_KEYS = (
    "ide_session",
    "_stateless_active_claim",
    "_stateless_claim_losses",
    "_stateless_claim_loss_hold",
    "_stateless_claim_loss_receipts",
    "pod_ip",
)
#: What they name: the executor Pods by name and UID, the workspace Pod's
#: address and the IDE's last activity.
WORKSPACE_IDENTITIES = (
    POD_IP,
    CLAIMANT_POD,
    CLAIMANT_POD_UID,
    LOST_POD,
    LOST_POD_UID,
    SETTLED_POD,
    SETTLED_POD_UID,
    IDE_LAST_ACTIVITY,
)

#: A cloud mount plan's fingerprint (``cloud_mount_sidecar.plan_fingerprint``).
MOUNT_PLAN_FINGERPRINT = "7d" * 32
#: One folder the Pod's sidecars mounted, as the agent's report left it.
PROJECT_FOLDER_MOUNT = {
    "mount_kind": "project",
    "target_path": "/cloud/project",
    "access": "read_write",
    "state": "mounted",
    "reason": None,
    "reported_by": "agent",
    "updated_at": "2026-12-08T08:39:12.000001+00:00",
}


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


def _pending_end(*, permanent):
    """An End (or, permanent, a Delete) answered 503 before its retirement
    settled: its marker, both acknowledgements and the binding they attest
    are still on the row, as ``stateless_retirement_authority`` reads them."""
    thread = _session(with_records=False)
    state = json.loads(thread["metadata"])
    state["_stateless_claim_retirement"].update(
        permanent=permanent, remote_retired=True, remote_retired_by="protocol"
    )
    state["_stateless_shell_retirement_ack"] = dict(
        state["_stateless_resident_retirement_ack"]
    )
    state["_workspace_binding"] = {
        "generation": GENERATION,
        "kind": "remote",
        "backing_id": f"k8s-pvc:{NAMESPACE}:{PVC_UID}",
        "ssh_host_key_fingerprint": FINGERPRINT,
    }
    state["workspace_container"].update(
        _runtime_incarnation=POD_UID, _canvas_workspace_generation=GENERATION
    )
    thread["metadata"] = json.dumps(state)
    return thread


def _settled_end(*, settled, workspace):
    return {
        "id": THREAD_ID,
        "status": "ended",
        "execution_lane": "stateless",
        "runtime_generation": GENERATION,
        "metadata": json.dumps(
            {
                "workspace_container": workspace,
                "_stateless_workspace_retirement_settled": settled,
            }
        ),
    }


def _settled_end_of_a_refused_restore():
    """A soft End settled a woken Session's refused restore without a Pod
    (PostgresDB's settle of the retirement): the record names the released
    Pod, whose snapshot keeps the files, and the restore's reservation
    (tests/test_stateless_idle_release_refused_restore_real_postgres.py)."""
    return _settled_end(
        settled={
            "terminal_token": 3,
            "cleanup_complete": True,
            "permanent": False,
            "backing_id": f"k8s-pod:{NAMESPACE}:{POD_UID}",
            "runtime_incarnation": None,
            "snapshot_restore_required": True,
            "workspace_absence_proven": False,
            "unpublished_creation": {
                "generation": GENERATION,
                "reservation_id": RESERVATION_ID,
                "reservation_generation": 4,
                "namespace": NAMESPACE,
                "restored": {
                    "replaces_uid": POD_UID,
                    "suspension_intent_id": SUSPENSION_INTENT_ID,
                    "clear_intent_id": CLEAR_INTENT_ID,
                },
            },
        },
        workspace={
            "status": "deleted",
            "provisioner": "k8s",
            "_snapshot_restore_required": True,
        },
    )


def _settled_end_a_delete_took_over():
    """A soft End kept the volume and settled; a Delete then admitted the
    disk's cleanup and turned the settled record permanent until the row
    goes."""
    return _settled_end(
        settled={
            "terminal_token": 3,
            "cleanup_complete": True,
            "permanent": True,
            "backing_id": f"k8s-pvc:{NAMESPACE}:{PVC_UID}",
            "runtime_incarnation": POD_UID,
            "snapshot_restore_required": False,
            "workspace_absence_proven": False,
        },
        workspace={"status": "deleted", "provisioner": "k8s"},
    )


def _no_end():
    return {
        "id": THREAD_ID,
        "status": "active",
        "execution_lane": "stateless",
        "runtime_generation": GENERATION,
        "metadata": json.dumps(
            {"workspace_container": {"status": "ready", "provisioner": "k8s"}}
        ),
    }


def _held_release():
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
    return held


#: A Session that carries an End's records, and the three public retirement
#: fields it shows: ``runtime_retirement_pending``, ``retirement_disposition``
#: and ``retirement_permanent``.
END_RECORD_CASES = [
    pytest.param(
        lambda: _pending_end(permanent=False), (True, "ended", False), id="pending-end"
    ),
    pytest.param(
        lambda: _pending_end(permanent=True),
        (True, "ended", True),
        id="pending-permanent-delete",
    ),
    pytest.param(
        _settled_end_of_a_refused_restore, (False, None, False), id="settled-end"
    ),
    pytest.param(
        _settled_end_a_delete_took_over,
        (True, "ended", True),
        id="settled-end-a-delete-took-over",
    ),
]


def _view(state, since=None, reason_code=None):
    return {
        "state": state,
        "since": since,
        "reason_code": reason_code,
        "idle_expires_at": None,
        "next_retry_at": None,
    }


def _ready_workspace():
    """A Session's workspace once its Pod is ready, as the provisioner records
    it: the Pod's address and port, its Service's name, and the Pod UID and
    Canvas generation the binding pairs with."""
    return {
        "status": "ready",
        "provisioner": "k8s",
        "pod_ip": POD_IP,
        "port": 30022,
        "host": f"ws-thread-{THREAD_ID[:12]}.{NAMESPACE}.svc.cluster.local",
        "_runtime_incarnation": POD_UID,
        "_canvas_workspace_generation": GENERATION,
    }


def _claim_loss_receipts():
    """The bounded trail of settled claim losses: the lost executor by name
    and UID and how its loss was settled (acknowledge_session_claim_quiesced
    with the reaper's exact-terminal receipt). Nothing reads it to decide."""
    return [
        {
            "evidence": "exact_terminal",
            "lease_token": 5,
            "pod": SETTLED_POD,
            "pod_uid": SETTLED_POD_UID,
            "quiesced_by": "pod_terminal",
            "settled_at": "2026-12-07T22:10:00.000001+00:00",
        }
    ]


def _awake(status, **records):
    return {
        "id": THREAD_ID,
        "status": status,
        "execution_lane": "stateless",
        "runtime_generation": GENERATION,
        "metadata": json.dumps({"workspace_container": _ready_workspace(), **records}),
    }


def _no_claim():
    return _awake("awaiting_user")


def _turn_in_flight():
    """The executor running the turn, stamped when its claim bound the
    credentials (unit_claim_bundle), next to an earlier loss's trail."""
    return _awake(
        "active",
        _stateless_active_claim={
            "lease_token": 7,
            "pod": CLAIMANT_POD,
            "pod_uid": CLAIMANT_POD_UID,
            "credential_bound_at": "2026-12-08T08:40:00.101112+00:00",
        },
        _stateless_claim_loss_receipts=_claim_loss_receipts(),
    )


def _claim_loss_on_hold():
    """A steal (run_queue_reaper): the lost executor by name and UID, still
    unproven, and the hold that keeps the queue unit until it is proven
    gone."""
    return _awake(
        "active",
        _stateless_claim_losses={
            "6": {"pod": LOST_POD, "pod_uid": LOST_POD_UID, "quiesced": False}
        },
        _stateless_claim_loss_hold={
            "lease_token": 7,
            "intended_state": "queued",
            "attempts_since_completion": 1,
            "queued_at": "2026-12-08T08:30:00+00:00",
            "run_after": None,
        },
        _stateless_claim_loss_receipts=_claim_loss_receipts(),
    )


def _open_ide():
    """A VM Session with its IDE open: the guest's heartbeat merges its
    connection count and last activity into the IDE record
    (merge_thread_ide_session_context, for the VM of the live generation)."""
    return {
        "id": THREAD_ID,
        "status": "active",
        "execution_lane": "pinned",
        "runtime_generation": GENERATION,
        "metadata": json.dumps(
            {
                "vm": {"status": "ready", "provision_generation": GENERATION},
                "ide_session": {
                    "restore_type": "vm",
                    "status": "active",
                    "code_server_connections": 1,
                    "last_activity": IDE_LAST_ACTIVITY,
                },
            }
        ),
    }


def _with_trail(thread, **workspace):
    """``thread`` with the settled-loss trail, which End leaves on the row,
    and ``workspace`` merged into its workspace record."""
    state = json.loads(thread["metadata"])
    state["_stateless_claim_loss_receipts"] = _claim_loss_receipts()
    state["workspace_container"].update(workspace)
    thread["metadata"] = json.dumps(state)
    return thread


def _pending_end_of_a_ready_workspace():
    # Retirement moves the ready record to retiring_process_zero and keeps
    # its other fields (PostgresDB's stateless retirement state update).
    return _with_trail(_pending_end(permanent=False), pod_ip=POD_IP, port=30022)


def _settled_end_of_a_deleted_workspace():
    # The provisioner's delete writes the address as null.
    return _with_trail(_settled_end_of_a_refused_restore(), pod_ip=None)


#: A Session in each state the IDE record, the claim records and the Pod's
#: address appear in; the three public retirement fields and the
#: ``container_lifecycle`` it shows.
WORKSPACE_IDENTITY_CASES = [
    pytest.param(_no_claim, (False, None, False), None, id="no-claim"),
    pytest.param(_turn_in_flight, (False, None, False), None, id="active-claim"),
    pytest.param(
        _claim_loss_on_hold, (False, None, False), None, id="claim-loss-on-hold"
    ),
    pytest.param(_open_ide, (False, None, False), None, id="open-ide"),
    pytest.param(
        _pending_end_of_a_ready_workspace,
        (True, "ended", False),
        None,
        id="pending-end",
    ),
    pytest.param(
        _settled_end_of_a_deleted_workspace,
        (False, None, False),
        None,
        id="settled-end",
    ),
]


def test_a_pending_end_is_still_shown_as_ending():
    thread = _session(with_records=False)
    result = redact_thread_metadata(copy.deepcopy(thread))

    assert result["runtime_retirement_pending"] is True
    assert result["retirement_disposition"] == "ended"
    assert result["retirement_permanent"] is False
    assert result["status"] == "ended"
    # The End's marker and acknowledgement are for the database; the owner
    # reads the fields above.
    assert result["metadata"] == {
        "workspace_container": {
            "status": "retiring_process_zero",
            "provisioner": "k8s",
        }
    }


@pytest.mark.parametrize(
    ("make", "parse"),
    [
        (lambda: _pending_end(permanent=False), stateless_retirement_authority),
        (lambda: _pending_end(permanent=True), stateless_retirement_authority),
        (_settled_end_of_a_refused_restore, stateless_settled_retirement_authority),
        (_settled_end_a_delete_took_over, stateless_settled_retirement_authority),
    ],
)
def test_the_end_cases_are_records_the_server_reads(make, parse):
    # The server's own parsers accept each case's records: none is a shape
    # the code never writes.
    assert parse(json.loads(make()["metadata"])) is not None


@pytest.mark.parametrize(("make", "public"), END_RECORD_CASES)
def test_the_end_records_are_not_in_public_session_responses(make, public):
    thread = make()
    stored = copy.deepcopy(thread)

    result = redact_thread_metadata(thread)

    assert thread == stored
    published = json.dumps(result)
    for key in END_RECORD_KEYS:
        assert key not in published
    for identity in END_RECORD_IDENTITIES:
        assert identity not in published
    assert (
        result["runtime_retirement_pending"],
        result["retirement_disposition"],
        result["retirement_permanent"],
    ) == public


@pytest.mark.parametrize(
    ("make", "public", "lifecycle"),
    [
        pytest.param(_no_end, (False, None, False), None, id="no-end"),
        pytest.param(
            lambda: _pending_end(permanent=False),
            (True, "ended", False),
            None,
            id="pending-soft-end",
        ),
        pytest.param(
            lambda: _pending_end(permanent=True),
            (True, "ended", True),
            None,
            id="pending-permanent-delete",
        ),
        pytest.param(
            _settled_end_of_a_refused_restore,
            (False, None, False),
            None,
            id="settled-end",
        ),
        pytest.param(
            _settled_end_a_delete_took_over,
            (True, "ended", True),
            None,
            id="settled-end-a-delete-took-over",
        ),
        pytest.param(
            lambda: _session(disposition="suspended"),
            (False, None, False),
            _view("suspended"),
            id="idle-release-in-flight",
        ),
        pytest.param(
            _held_release,
            (False, None, False),
            _view(
                "release_held",
                since="2026-12-04T09:20:00+00:00",
                reason_code="release_failed",
            ),
            id="held-release",
        ),
    ],
)
def test_the_public_retirement_fields_say_what_they_said(make, public, lifecycle):
    """What each state showed before the End's records left the answer."""
    result = redact_thread_metadata(make())

    assert (
        result["runtime_retirement_pending"],
        result["retirement_disposition"],
        result["retirement_permanent"],
    ) == public
    assert result["container_lifecycle"] == lifecycle


def test_the_claim_cases_are_records_the_server_reads():
    # The server's own parsers accept each claim record and each End case
    # still carries a record its parser accepts. The trail of settled losses
    # has no parser: nothing reads it to decide anything.
    in_flight = json.loads(_turn_in_flight()["metadata"])
    on_hold = json.loads(_claim_loss_on_hold()["metadata"])

    assert active_claim_authority(in_flight) == (
        7,
        ClaimantAuthority(pod=CLAIMANT_POD, pod_uid=CLAIMANT_POD_UID),
    )
    assert unresolved_claim_losses(on_hold) == {
        6: ClaimantAuthority(pod=LOST_POD, pod_uid=LOST_POD_UID)
    }
    assert claim_loss_hold(on_hold) is not None
    assert stateless_retirement_authority(
        json.loads(_pending_end_of_a_ready_workspace()["metadata"])
    )
    assert stateless_settled_retirement_authority(
        json.loads(_settled_end_of_a_deleted_workspace()["metadata"])
    )


@pytest.mark.parametrize(("make", "public", "lifecycle"), WORKSPACE_IDENTITY_CASES)
def test_the_public_session_carries_no_ide_record_claim_record_or_pod_address(
    make, public, lifecycle
):
    thread = make()
    stored = copy.deepcopy(thread)

    result = redact_thread_metadata(thread)

    assert thread == stored
    published = json.dumps(result)
    for key in WORKSPACE_IDENTITY_KEYS:
        assert key not in published
    for identity in WORKSPACE_IDENTITIES:
        assert identity not in published
    assert (
        result["runtime_retirement_pending"],
        result["retirement_disposition"],
        result["retirement_permanent"],
    ) == public
    assert result["container_lifecycle"] == lifecycle


def test_the_public_workspace_record_keeps_its_status_port_and_service_name():
    result = redact_thread_metadata(_no_claim())

    assert result["metadata"]["workspace_container"] == {
        "status": "ready",
        "provisioner": "k8s",
        "port": 30022,
        "host": f"ws-thread-{THREAD_ID[:12]}.{NAMESPACE}.svc.cluster.local",
    }


def _cloud_mount_status():
    """The cloud folders' record of the Pod (``cloud_mount_status``): its
    plan's fingerprint, its UID, so an earlier Pod's report never lands on
    its successor's record, and one mount the agent reported."""
    return {
        "version": 1,
        "fingerprint": MOUNT_PLAN_FINGERPRINT,
        "runtime_incarnation": POD_UID,
        "updated_at": "2026-12-08T08:39:12.000001+00:00",
        "notice": None,
        "mounts": {"project": dict(PROJECT_FOLDER_MOUNT)},
        "excluded": [],
    }


def _mounted_cloud_folders(*, as_text=True):
    """A Session whose ready Pod carries both cloud mount records that name
    its UID: the record of a Pod created without a plan
    (``cloud_mount_planless``, ``planless_record``) and the folders' record.
    One Pod records one or the other; the fixture carries both to check
    both at once."""
    metadata = {
        "workspace_container": {
            **_ready_workspace(),
            "cloud_mount_planless": {
                "runtime_incarnation": POD_UID,
                "detail": "needs_new_pod",
            },
        },
        "cloud_mount_status": _cloud_mount_status(),
    }
    return {
        "id": THREAD_ID,
        "status": "awaiting_user",
        "execution_lane": "stateless",
        "runtime_generation": GENERATION,
        "metadata": json.dumps(metadata) if as_text else metadata,
    }


@pytest.mark.parametrize("as_text", [False, True], ids=["object", "text"])
def test_the_public_session_names_no_pod_uid_in_its_mount_records(as_text):
    thread = _mounted_cloud_folders(as_text=as_text)
    stored = copy.deepcopy(thread)

    result = redact_thread_metadata(thread)

    # The row is not changed: the agent's workspace route and its mount
    # status report read both records from it.
    assert thread == stored
    row = json.loads(thread["metadata"]) if as_text else thread["metadata"]
    assert row["workspace_container"]["cloud_mount_planless"] == {
        "runtime_incarnation": POD_UID,
        "detail": "needs_new_pod",
    }
    assert row["cloud_mount_status"]["runtime_incarnation"] == POD_UID
    metadata = result["metadata"]
    assert "cloud_mount_planless" not in metadata["workspace_container"]
    status = metadata["cloud_mount_status"]
    assert "runtime_incarnation" not in status
    assert status["fingerprint"] == MOUNT_PLAN_FINGERPRINT
    assert status["mounts"] == {"project": PROJECT_FOLDER_MOUNT}
    assert status == {
        key: value
        for key, value in _cloud_mount_status().items()
        if key != "runtime_incarnation"
    }
    assert POD_UID not in json.dumps(result)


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
    result = redact_thread_metadata(_held_release())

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


def test_restore_start_timeouts_are_not_in_public_session_responses():
    """The count of restore Pods given back after their start deadline names
    those Pods; it is for people reading the database. The owner reads the
    reason in ``container_lifecycle``, computed from the row before the record
    is dropped, and the row itself is not changed."""
    given_back_pod = "5b8f0d3e-2c4a-4f6b-8d9e-0a1b2c3d4e5f"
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
                    "restore_start_timeouts": {
                        "replaces_uid": POD_UID,
                        "count": 1,
                        "last_runtime": given_back_pod,
                        "last_reason": "start_deadline",
                        "last_at": "2026-12-09T04:00:00+00:00",
                    },
                }
            }
        ),
    }
    stored = json.loads(thread["metadata"])

    result = redact_thread_metadata(thread)

    workspace = result["metadata"]["workspace_container"]
    assert "restore_start_timeouts" not in workspace
    assert given_back_pod not in json.dumps(result)
    assert result["container_lifecycle"]["state"] == "waking"
    assert result["container_lifecycle"]["reason_code"] == "start_timed_out"
    assert json.loads(thread["metadata"]) == stored


def test_a_missing_volume_record_is_not_in_public_session_responses():
    """It names the released Pod. The owner reads the reason in
    ``container_lifecycle``."""
    thread = {
        "id": THREAD_ID,
        "status": "active",
        "execution_lane": "stateless",
        "runtime_generation": GENERATION,
        "metadata": json.dumps(
            {
                "workspace_container": {
                    "status": "suspended",
                    "provisioner": "k8s",
                    "_snapshot_restore_required": True,
                    "_runtime_incarnation": POD_UID,
                    "restore_volume_missing": {
                        "replaces_uid": POD_UID,
                        "at": "2026-12-09T04:00:00+00:00",
                    },
                }
            }
        ),
    }

    result = redact_thread_metadata(thread)

    assert "restore_volume_missing" not in result["metadata"]["workspace_container"]
    assert result["container_lifecycle"]["state"] == "waking"
    assert result["container_lifecycle"]["reason_code"] == "volume_missing"
