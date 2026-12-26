import json
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from shared.session_retirement import (
    active_claim_authority,
    acknowledge_session_claim_quiesced,
    claim_loss_hold,
    mark_session_claim_eviction_requested,
    stateless_retirement_authority,
    stateless_retirement_release_authorized,
    stateless_settled_retirement_authority,
    unresolved_claim_losses,
    update_stateless_claim_status,
)


THREAD_ID = UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")


class _Txn:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *_exc):
        return False


class _Conn:
    def transaction(self):
        return _Txn()


def _db(metadata, queue):
    conn = _Conn()

    async def _fetchrow(sql, *_args):
        if "FROM threads" in sql:
            return {
                "status": "active",
                "execution_lane": "stateless",
                "metadata": metadata,
            }
        if "FROM run_queue" in sql:
            return queue
        raise AssertionError(sql)

    async def _fetchval(sql, *_args):
        if "UPDATE threads" in sql:
            return THREAD_ID
        if "UPDATE run_queue" in sql:
            return _args[2]
        raise AssertionError(sql)

    conn.fetchrow = AsyncMock(side_effect=_fetchrow)
    conn.fetchval = AsyncMock(side_effect=_fetchval)
    return conn


def _eviction_materializing_db(metadata, queue):
    """Simulate PostgreSQL's jsonb_set create-if-missing behavior."""

    conn = _db(metadata, queue)

    async def _fetchval(sql, *_args):
        if "UPDATE threads" not in sql:
            raise AssertionError(sql)
        token, owner, owner_uid = _args[1:4]
        entry = metadata.get("_stateless_claim_losses", {}).get(token)
        if (
            not isinstance(entry, dict)
            or entry.get("pod") != owner
            or entry.get("pod_uid") != owner_uid
            or "eviction_requested_at" in entry
        ):
            return None
        normalized_sql = " ".join(sql.split())
        if "to_jsonb(now()), true )" in normalized_sql:
            entry["eviction_requested_at"] = "2026-08-11T12:00:01+00:00"
        # PostgreSQL returns the row even when jsonb_set(..., false) silently
        # leaves an absent final path unchanged.
        return THREAD_ID

    conn.fetchval = AsyncMock(side_effect=_fetchval)
    return conn


def _metadata(*, uid="uid-a", intended="queued", **hold_extra):
    return {
        "kept": True,
        "_stateless_claim_losses": {
            "8": {"pod": "pod-a", "pod_uid": uid, "quiesced": False}
        },
        "_stateless_claim_loss_hold": {
            "lease_token": 9,
            "intended_state": intended,
            "attempts_since_completion": 2,
            "queued_at": "2026-08-11T12:00:00+00:00",
            "run_after": "2026-08-11T12:00:03+00:00",
            **hold_extra,
        },
    }


def _queue(*, input_seq=4, consumed_seq=4):
    return {
        "state": "parked",
        "lease_token": 9,
        "attempts_since_completion": 2,
        "input_seq": input_seq,
        "consumed_seq": consumed_seq,
        "control_input_seq": 0,
        "control_consumed_seq": 0,
    }


@pytest.mark.parametrize("value", [None, False, 0, "", [], {}])
def test_present_falsey_loss_ledger_is_never_absence(value):
    with pytest.raises(RuntimeError, match="claim-loss ledger"):
        unresolved_claim_losses({"_stateless_claim_losses": value})


@pytest.mark.parametrize("value", [None, False, 0, "", [], {}])
def test_present_falsey_active_claim_is_never_absence(value):
    with pytest.raises(RuntimeError, match="active claim"):
        active_claim_authority({"_stateless_active_claim": value})


@pytest.mark.parametrize("value", [None, False, 0, "", [], {}])
def test_present_falsey_claim_hold_is_never_absence(value):
    with pytest.raises(RuntimeError, match="claim-loss hold"):
        claim_loss_hold({"_stateless_claim_loss_hold": value})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "marker_key",
    [
        "_stateless_workspace_retirement_pending",
        "_stateless_claim_retirement",
        "_stateless_claim_loss_hold",
        "_stateless_claim_losses",
    ],
)
@pytest.mark.parametrize("value", [None, False, 0, "", [], {}])
async def test_present_stop_marker_refuses_claim_status_without_queue_write(
    marker_key, value
):
    conn = _db({marker_key: value}, _queue())

    assert (
        await update_stateless_claim_status(
            conn,
            thread_id=THREAD_ID,
            lease_token=8,
            status="active",
        )
        is False
    )
    assert conn.fetchrow.await_count == 1
    conn.fetchval.assert_not_awaited()


def _retirement_metadata() -> dict:
    generation = "11111111-1111-4111-8111-111111111111"
    runtime = "22222222-2222-4222-8222-222222222222"
    fingerprint = "SHA256:trusted"
    ack = {
        "kind": "protocol",
        "terminal_token": 8,
        "workspace_generation": generation,
        "endpoint_generation": generation,
        "runtime_incarnation": runtime,
        "host_key_fingerprint": fingerprint,
    }
    return {
        "_stateless_workspace_retirement_pending": True,
        "_stateless_claim_retirement": {
            "terminal_token": 8,
            "claimant_quiesced": True,
            "shell_retirement_required": True,
            "resident_cleanup_required": True,
            "residents_retired": True,
            "residents_retired_by": "protocol",
            "remote_retired": True,
            "remote_retired_by": "protocol",
            "permanent": False,
            "workspace_generation": generation,
            "endpoint_generation": generation,
            "runtime_incarnation": runtime,
            "host_key_fingerprint": fingerprint,
        },
        "_stateless_resident_retirement_ack": dict(ack),
        "_stateless_shell_retirement_ack": dict(ack),
        "_workspace_binding": {
            "generation": generation,
            "ssh_host_key_fingerprint": fingerprint,
        },
        "workspace_container": {
            "_canvas_workspace_generation": generation,
            "_runtime_incarnation": runtime,
        },
    }


def test_missing_retired_by_fields_are_recovered_from_exact_ack_kinds():
    metadata = _retirement_metadata()
    marker = metadata["_stateless_claim_retirement"]
    del marker["residents_retired_by"]
    del marker["remote_retired_by"]

    parsed = stateless_retirement_authority(metadata)

    assert parsed is not None
    assert parsed["residents_retired_by"] == "protocol"
    assert parsed["remote_retired_by"] == "protocol"


@pytest.mark.parametrize(
    ("retired_by_key", "ack_key"),
    [
        ("residents_retired_by", "_stateless_resident_retirement_ack"),
        ("remote_retired_by", "_stateless_shell_retirement_ack"),
    ],
)
def test_present_null_retired_by_is_not_inferred(retired_by_key, ack_key):
    metadata = _retirement_metadata()
    metadata["_stateless_claim_retirement"][retired_by_key] = None
    assert metadata[ack_key]["kind"] == "protocol"

    with pytest.raises(RuntimeError, match="acknowledgement is malformed"):
        stateless_retirement_authority(metadata)


def test_inferred_protocol_kind_still_enforces_workspace_drift_checks():
    metadata = _retirement_metadata()
    marker = metadata["_stateless_claim_retirement"]
    del marker["residents_retired_by"]
    del marker["remote_retired_by"]
    metadata["workspace_container"]["_runtime_incarnation"] = (
        "33333333-3333-4333-8333-333333333333"
    )

    with pytest.raises(RuntimeError, match="workspace authority changed"):
        stateless_retirement_authority(metadata)


@pytest.mark.parametrize("malformed", [None, 0, 1, "false", "yes", [], {}])
@pytest.mark.parametrize(
    "field",
    [
        "claimant_quiesced",
        "shell_retirement_required",
        "resident_cleanup_required",
        "residents_retired",
        "remote_retired",
        "permanent",
    ],
)
def test_retirement_booleans_are_exact_json_booleans(field, malformed):
    metadata = _retirement_metadata()
    metadata["_stateless_claim_retirement"][field] = malformed

    with pytest.raises(RuntimeError, match=field):
        stateless_retirement_authority(metadata)


def test_release_authority_binds_endpoint_generation_and_ack():
    metadata = _retirement_metadata()
    assert stateless_retirement_release_authorized(metadata)["terminal_token"] == 8

    metadata["_stateless_shell_retirement_ack"]["endpoint_generation"] = (
        "33333333-3333-4333-8333-333333333333"
    )
    with pytest.raises(RuntimeError, match="shell retirement acknowledgement"):
        stateless_retirement_release_authorized(metadata)


def test_release_authority_remains_retryable_after_exact_context_cleanup():
    metadata = _retirement_metadata()
    metadata["workspace_container"].update(
        {"status": "deleted", "_runtime_incarnation": None}
    )

    assert stateless_retirement_release_authorized(metadata)["terminal_token"] == 8

    metadata["workspace_container"]["_canvas_workspace_generation"] = "drifted"
    with pytest.raises(RuntimeError, match="workspace authority changed"):
        stateless_retirement_release_authorized(metadata)


def test_loss_ledger_rejects_noncanonical_token_aliases():
    with pytest.raises(RuntimeError, match="noncanonical"):
        unresolved_claim_losses(
            {
                "_stateless_claim_losses": {
                    "01": {"pod": "pod-a", "pod_uid": "uid-a", "quiesced": False}
                }
            }
        )


@pytest.mark.parametrize("malformed", [None, False, 0, "", [], {}])
def test_present_falsey_settled_tombstone_is_never_absence(malformed):
    with pytest.raises(RuntimeError, match="settled retirement"):
        stateless_settled_retirement_authority(
            {"_stateless_workspace_retirement_settled": malformed}
        )


def test_pending_workspace_absence_proof_is_unsupported():
    metadata = _retirement_metadata()
    marker = metadata["_stateless_claim_retirement"]
    marker.update(
        {
            "workspace_absence_proven": True,
            "runtime_incarnation": None,
            "shell_retirement_required": False,
            "resident_cleanup_required": False,
            "residents_retired": True,
            "remote_retired": True,
        }
    )
    metadata.pop("_stateless_resident_retirement_ack")
    metadata.pop("_stateless_shell_retirement_ack")

    with pytest.raises(RuntimeError, match="absence proof is unsupported"):
        stateless_retirement_authority(metadata)


UNPUBLISHED = {
    "generation": "11111111-1111-4111-8111-111111111111",
    "reservation_id": "33333333-3333-4333-8333-333333333333",
    "reservation_generation": 4,
    "namespace": "agent-workspaces",
}


def _unpublished_metadata(**marker_changes) -> dict:
    """A refused creation's End: no Pod ever existed, so nothing to retire."""
    marker = {
        "terminal_token": 1,
        "claimant_quiesced": True,
        "shell_retirement_required": False,
        "resident_cleanup_required": False,
        "residents_retired": True,
        "remote_retired": True,
        "permanent": False,
        "workspace_generation": None,
        "endpoint_generation": None,
        "runtime_incarnation": None,
        "host_key_fingerprint": None,
        "unpublished_creation": dict(UNPUBLISHED),
    }
    marker.update(marker_changes)
    return {
        "_stateless_workspace_retirement_pending": True,
        "_stateless_claim_retirement": marker,
        "workspace_container": {"status": "pending", "provisioner": "k8s"},
    }


def test_an_unpublished_creation_end_needs_no_shell_or_resident_proof():
    marker = stateless_retirement_release_authorized(_unpublished_metadata())
    assert marker["unpublished_creation"] == UNPUBLISHED


@pytest.mark.parametrize(
    "change",
    [
        {"runtime_incarnation": "22222222-2222-4222-8222-222222222222"},
        {"shell_retirement_required": True, "remote_retired": False},
        {"resident_cleanup_required": True, "residents_retired": False},
        {"terminal_token": 0},
        {"unpublished_creation": {**UNPUBLISHED, "pod_uid": None}},
        {"unpublished_creation": {**UNPUBLISHED, "reservation_generation": 0}},
        {"initial_creation": {}},
    ],
    ids=[
        "runtime",
        "shell",
        "resident",
        "no-token",
        "extra-field",
        "no-generation",
        "two-variants",
    ],
)
def test_an_unpublished_creation_marker_refuses_any_other_shape(change):
    with pytest.raises(RuntimeError):
        stateless_retirement_authority(_unpublished_metadata(**change))


@pytest.mark.parametrize(
    "change,accepted",
    [
        ({}, True),
        ({"backing_id": "k8s-pvc:agent-workspaces:pvc-uid"}, False),
        ({"runtime_incarnation": "22222222-2222-4222-8222-222222222222"}, False),
        ({"snapshot_restore_required": True}, False),
    ],
)
def test_a_settled_unpublished_creation_names_no_runtime_or_backing(change, accepted):
    settled = {
        "terminal_token": 1,
        "cleanup_complete": True,
        "permanent": False,
        "backing_id": None,
        "runtime_incarnation": None,
        "snapshot_restore_required": False,
        "unpublished_creation": dict(UNPUBLISHED),
        **change,
    }
    metadata = {"_stateless_workspace_retirement_settled": settled}
    if accepted:
        parsed = stateless_settled_retirement_authority(metadata)
        assert parsed["unpublished_creation"] == UNPUBLISHED
    else:
        with pytest.raises(RuntimeError):
            stateless_settled_retirement_authority(metadata)


@pytest.mark.parametrize(
    "backing_id,accepted",
    [
        ("k8s-pod:agent-workspaces:55555555-5555-4555-8555-555555555555", True),
        ("k8s-pvc:agent-workspaces:66666666-6666-4666-8666-666666666666", True),
        ("k8s-pvc:elsewhere:66666666-6666-4666-8666-666666666666", False),
        ("k8s-pvc:agent-workspaces:pvc-uid", False),
        ("k8s-pod:agent-workspaces:66666666-6666-4666-8666-666666666666", False),
        (None, False),
    ],
)
def test_a_settled_refused_restore_names_the_pod_or_the_volume(backing_id, accepted):
    """The files of the released Pod wait in its snapshot or on its volume."""
    unpublished = {
        **UNPUBLISHED,
        "restored": {
            "replaces_uid": "55555555-5555-4555-8555-555555555555",
            "suspension_intent_id": "77777777-7777-4777-8777-777777777777",
            "clear_intent_id": "88888888-8888-4888-8888-888888888888",
        },
    }
    metadata = {
        "_stateless_workspace_retirement_settled": {
            "terminal_token": 1,
            "cleanup_complete": True,
            "permanent": False,
            "backing_id": backing_id,
            "runtime_incarnation": None,
            "snapshot_restore_required": True,
            "unpublished_creation": unpublished,
        }
    }
    if accepted:
        settled = stateless_settled_retirement_authority(metadata)
        assert settled["unpublished_creation"] == unpublished
    else:
        with pytest.raises(RuntimeError):
            stateless_settled_retirement_authority(metadata)


def test_settled_workspace_absence_proof_is_unsupported():
    with pytest.raises(RuntimeError, match="absence proof is unsupported"):
        stateless_settled_retirement_authority(
            {
                "_stateless_workspace_retirement_settled": {
                    "terminal_token": 0,
                    "cleanup_complete": True,
                    "permanent": False,
                    "backing_id": None,
                    "runtime_incarnation": None,
                    "snapshot_restore_required": False,
                    "workspace_absence_proven": True,
                }
            }
        )


@pytest.mark.asyncio
async def test_exact_uid_ack_removes_debt_and_restores_intended_state():
    conn = _db(_metadata(), _queue())

    assert await acknowledge_session_claim_quiesced(
        conn,
        thread_id=THREAD_ID,
        previous_lease_token=8,
        leased_by="pod-a",
        pod_uid="uid-a",
    )

    thread_update = conn.fetchval.await_args_list[0]
    assert thread_update.args[2] == "8"
    stored = json.loads(thread_update.args[3])
    assert stored == {"kept": True}
    queue_update = conn.fetchval.await_args_list[1]
    assert queue_update.args[3:7] == (
        "queued",
        2,
        "2026-08-11T12:00:03+00:00",
        "2026-08-11T12:00:00+00:00",
    )
    assert (
        "run_after = COALESCE($5::text::timestamptz, run_after)" in queue_update.args[0]
    )
    assert "ELSE $6::text::timestamptz END" in queue_update.args[0]
    assert "THEN NULL" not in queue_update.args[0]
    # The hold's own claim_loss_hold reason leaves with it: a row that is not
    # parked carries no park reason (nor park time) once the hold is gone.
    assert queue_update.args[7] is None
    sql = " ".join(queue_update.args[0].split())
    assert (
        "park_reason = CASE WHEN $3::text = 'parked' THEN COALESCE($7::text, "
        "'reaper_max_attempts') ELSE NULL END" in sql
    )
    assert "parked_at = CASE WHEN $3::text = 'parked' THEN parked_at ELSE NULL END" in (
        sql
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("hold_extra", "reason"),
    [
        ({"park_reason": "reaper_max_attempts"}, "reaper_max_attempts"),
        # A hold stored before it kept the reason: the SQL default applies,
        # the only park a steal installs before its hold.
        ({}, None),
    ],
)
async def test_ack_of_a_max_attempts_park_restores_its_reason(hold_extra, reason):
    conn = _db(_metadata(intended="parked", **hold_extra), _queue())

    assert await acknowledge_session_claim_quiesced(
        conn,
        thread_id=THREAD_ID,
        previous_lease_token=8,
        leased_by="pod-a",
        pod_uid="uid-a",
    )

    queue_update = conn.fetchval.await_args_list[1]
    assert queue_update.args[3] == "parked"
    assert queue_update.args[7] == reason


@pytest.mark.parametrize("reason", ["", "  ", 7, ["reaper_max_attempts"]])
def test_a_malformed_held_park_reason_is_refused(reason):
    with pytest.raises(RuntimeError, match="claim-loss hold"):
        claim_loss_hold(_metadata(intended="parked", park_reason=reason))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operation",
    [acknowledge_session_claim_quiesced, mark_session_claim_eviction_requested],
)
async def test_same_name_replacement_uid_cannot_write_old_claim(operation):
    conn = _db(_metadata(), _queue())

    assert not await operation(
        conn,
        thread_id=THREAD_ID,
        previous_lease_token=8,
        leased_by="pod-a",
        pod_uid="uid-replacement",
    )
    conn.fetchval.assert_not_awaited()


@pytest.mark.asyncio
async def test_new_human_while_held_requeues_an_intended_done_row():
    conn = _db(_metadata(intended="done"), _queue(input_seq=5, consumed_seq=4))

    assert await acknowledge_session_claim_quiesced(
        conn,
        thread_id=THREAD_ID,
        previous_lease_token=8,
        leased_by="pod-a",
        pod_uid="uid-a",
    )

    queue_update = conn.fetchval.await_args_list[1]
    assert queue_update.args[3] == "queued"


@pytest.mark.asyncio
async def test_exact_uid_eviction_marker_materializes_absent_json_leaf():
    metadata = _metadata()
    conn = _eviction_materializing_db(metadata, _queue())

    assert await mark_session_claim_eviction_requested(
        conn,
        thread_id=THREAD_ID,
        previous_lease_token=8,
        leased_by="pod-a",
        pod_uid="uid-a",
    )

    thread_update = conn.fetchval.await_args
    assert thread_update.args[2] == "8"
    assert "to_jsonb(now()), true )" in " ".join(thread_update.args[0].split())
    assert unresolved_claim_losses(metadata)[8].eviction_requested is True


@pytest.mark.asyncio
async def test_duplicate_eviction_marker_is_idempotent_without_update():
    metadata = _metadata()
    metadata["_stateless_claim_losses"]["8"]["eviction_requested_at"] = (
        "2026-08-11T12:00:01+00:00"
    )
    conn = _eviction_materializing_db(metadata, _queue())

    assert await mark_session_claim_eviction_requested(
        conn,
        thread_id=THREAD_ID,
        previous_lease_token=8,
        leased_by="pod-a",
        pod_uid="uid-a",
    )
    conn.fetchval.assert_not_awaited()


@pytest.mark.asyncio
async def test_present_null_eviction_marker_fails_closed_without_overwrite():
    metadata = _metadata()
    metadata["_stateless_claim_losses"]["8"]["eviction_requested_at"] = None
    conn = _eviction_materializing_db(metadata, _queue())

    assert not await mark_session_claim_eviction_requested(
        conn,
        thread_id=THREAD_ID,
        previous_lease_token=8,
        leased_by="pod-a",
        pod_uid="uid-a",
    )
    assert metadata["_stateless_claim_losses"]["8"]["eviction_requested_at"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operation",
    [acknowledge_session_claim_quiesced, mark_session_claim_eviction_requested],
)
async def test_claim_loss_write_rejects_mismatched_token(operation):
    conn = _db(_metadata(), _queue())

    assert not await operation(
        conn,
        thread_id=THREAD_ID,
        previous_lease_token=7,
        leased_by="pod-a",
        pod_uid="uid-a",
    )
    conn.fetchval.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operation",
    [acknowledge_session_claim_quiesced, mark_session_claim_eviction_requested],
)
async def test_claim_loss_write_refuses_malformed_ledger_token(operation):
    metadata = _metadata()
    metadata["_stateless_claim_losses"]["08"] = metadata["_stateless_claim_losses"].pop(
        "8"
    )
    conn = _db(metadata, _queue())

    with pytest.raises(RuntimeError, match="noncanonical"):
        await operation(
            conn,
            thread_id=THREAD_ID,
            previous_lease_token=8,
            leased_by="pod-a",
            pod_uid="uid-a",
        )
    conn.fetchval.assert_not_awaited()


# =============================================================================
# The one reader of "is this pending marker an idle release's?"
# =============================================================================


_ABSENT = object()


def _pending_idle_release(**changes):
    """A Session's metadata with a pending idle release's marker."""
    marker = {
        "terminal_token": 3,
        "disposition": "suspended",
        "process_stage_started": False,
        "claimant_quiesced": True,
        "shell_retirement_required": True,
        "resident_cleanup_required": True,
        "residents_retired": False,
        "remote_retired": False,
        "permanent": False,
        "runtime_incarnation": "0b7f8c1e-2d3a-4c5b-9e6f-7a8b9c0d1e2f",
    }
    for key, value in changes.items():
        if value is _ABSENT:
            marker.pop(key, None)
        else:
            marker[key] = value
    return {
        "_stateless_workspace_retirement_pending": True,
        "_stateless_claim_retirement": marker,
    }


def test_no_pending_marker_is_none():
    from shared.session_retirement import (
        PENDING_RETIREMENT_NONE,
        classify_pending_retirement,
    )

    assert classify_pending_retirement({}) == (PENDING_RETIREMENT_NONE, None)
    assert classify_pending_retirement("{}") == (PENDING_RETIREMENT_NONE, None)
    assert classify_pending_retirement(
        {"_stateless_workspace_retirement_settled": {"terminal_token": 2}}
    ) == (PENDING_RETIREMENT_NONE, None)


@pytest.mark.parametrize("marked", [False, True])
def test_a_pending_idle_release_comes_with_its_parsed_marker(marked):
    from shared.session_retirement import (
        PENDING_IDLE_RELEASE,
        classify_pending_retirement,
    )

    metadata = _pending_idle_release(process_stage_started=marked)
    kind, marker = classify_pending_retirement(metadata)

    assert kind == PENDING_IDLE_RELEASE
    assert marker == stateless_retirement_authority(metadata)
    assert marker["terminal_token"] == 3
    assert marker["process_stage_started"] is marked
    # A JSON string root is read the same way.
    assert classify_pending_retirement(json.dumps(metadata))[0] == PENDING_IDLE_RELEASE


@pytest.mark.parametrize(
    "metadata",
    [
        # End's or Delete's marker (an old marker has no disposition at all).
        _pending_idle_release(disposition="ended"),
        _pending_idle_release(disposition=_ABSENT),
        # A token of 0 could never be cancelled, marked or finished.
        _pending_idle_release(terminal_token=0),
        # process_stage_started missing or not an exact bool.
        _pending_idle_release(process_stage_started=_ABSENT),
        _pending_idle_release(process_stage_started="false"),
        _pending_idle_release(process_stage_started=0),
        # Malformed markers the protocol's parser refuses.
        _pending_idle_release(terminal_token="3"),
        _pending_idle_release(claimant_quiesced="yes"),
        {"_stateless_workspace_retirement_pending": True},
        {
            "_stateless_workspace_retirement_pending": "true",
            "_stateless_claim_retirement": _pending_idle_release()[
                "_stateless_claim_retirement"
            ],
        },
        {
            "_stateless_claim_retirement": _pending_idle_release()[
                "_stateless_claim_retirement"
            ]
        },
        # A metadata root that is not an object.
        "not json",
        ["_stateless_workspace_retirement_pending"],
    ],
    ids=[
        "end-marker",
        "no-disposition",
        "token-0",
        "no-process-stage-flag",
        "process-stage-flag-string",
        "process-stage-flag-int",
        "token-string",
        "malformed-bool",
        "pending-without-record",
        "pending-flag-not-true",
        "record-without-pending-flag",
        "root-not-json",
        "root-not-object",
    ],
)
def test_any_other_pending_marker_is_other(metadata):
    from shared.session_retirement import (
        PENDING_RETIREMENT_OTHER,
        classify_pending_retirement,
    )

    assert classify_pending_retirement(metadata) == (PENDING_RETIREMENT_OTHER, None)


def test_the_marker_shape_check_reads_a_raw_marker():
    from shared.session_retirement import is_idle_release_marker

    raw = _pending_idle_release()["_stateless_claim_retirement"]
    assert is_idle_release_marker(raw) is True
    assert is_idle_release_marker({**raw, "process_stage_started": True}) is True
    for changed in (
        {"disposition": "ended"},
        {"terminal_token": 0},
        {"terminal_token": True},
        {"terminal_token": 3.0},
        {"process_stage_started": None},
    ):
        assert is_idle_release_marker({**raw, **changed}) is False
    assert is_idle_release_marker(None) is False
    assert is_idle_release_marker([raw]) is False
