"""A Session whose restore Pod the cluster refused asks for it again, and can be
ended, which keeps its snapshot for a later Resume.

An asleep Session is woken by a message; its restore arms a one-shot Pod
creation, and the cluster refuses that create (an admission policy or a
quota answering 403). An attempted creation only adopts, never creates
again, so the workspace record stays ``deleted`` with the restore marker and
the creation armed. Once the refusal's pause has passed (15 s, doubling to
5 minutes), the next ensure pass gives the creation back and asks for the Pod
again; until then every pass waits quietly. A person's soft End settles the
refused creation without a Pod, during the pause and after it, and keeps the
snapshot; after that End a permanent Delete answers 503 before anything is
written: it would first have to retire the Pod the restore replaced, which
End's markers do not name. A permanent Delete of the live Session, and an End
ahead of one (account retirement's), keep asking for the restore through the
ensure pass as before, and the Delete is done once the cluster accepts the
Pod. Only a Session woken from an idle release's sleep is ended through the
refusal; one Resumed after an End is not. A restore failure that is not a
recorded refusal still holds End with a 503. Resume after the End through the
refusal restores the files into a new Pod, from the clear the wake wrote for
the released Pod; once the cluster accepts that Pod the Session can be used or
deleted, and while it refuses, the restore is asked for again after the pause.
A restore Pod the cluster accepted but whose start-up check stopped it is
deleted and asked for again in the same pass.

The protocol, the restore and the database run their production code; only
Kubernetes, the snapshot store and the SSH-bearing stages are fakes, as in
``test_stateless_idle_release_real_postgres``.
"""

import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest
from fastapi import HTTPException

from orchestrator.services import thread_retirement
from orchestrator.services.container_provisioner import (
    _pod_stopped_by_its_network_gate,
)
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.ssh_gateway_targets import workspace_restore_on_its_way
from orchestrator.services.workspace_lifecycle import EnsureOutcome, WorkspaceOwner
from orchestrator.services.workspace_startup_gate import (
    WorkspaceNetworkGateError,
    startup_gate_from_env,
)
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_idle_release_real_postgres as idle
from tests import test_stateless_refused_creation_end_real_postgres as refused
from tests import test_workspace_pull_failure_real_postgres as pull_fixtures
from tests import test_workspace_startup_gate as gate_tests

actor = idle.actor
database = idle.database
postgres_url = idle.postgres_url
metadata = idle.metadata

# The loggers of the ensure pass, the restore and the provisioner.
ENSURE_LOGGERS = {
    "orchestrator.services.container_provisioner",
    "orchestrator.services.workspace_suspension",
    "orchestrator.services.session_provisioner",
}


def give_back():
    """Task 1's helpers (``age_refusal``, ``restore_reservations``, ``cancel``).

    That file imports this one, so it is imported when first used.
    """
    from tests import test_stateless_refused_restore_give_back_real_postgres

    return test_stateless_refused_restore_give_back_real_postgres


async def restore_pod_refused(database, actor, monkeypatch, *, pvc_enabled=False):
    """Asleep, woken by a message, and the restore's Pod create refused."""
    case = await idle.asleep_session(
        database, actor, monkeypatch, pvc_enabled=pvc_enabled
    )
    idle.restored_pods_have_their_own_host_key(monkeypatch)
    await idle.admit(database, case)

    def refuse(*, body, **_):
        case.cluster.pod_create_calls += 1
        raise refused._refusal()

    monkeypatch.setattr(case.cluster, "create_namespaced_pod", refuse)
    creates = case.cluster.pod_create_calls
    await end_resume.ensure_passes(case, database, limit=3)
    # One create, refused; an attempted creation is never made again.
    assert case.cluster.pod_create_calls == creates + 1
    assert "pod" not in case.cluster.objects
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "created"
    workspace = metadata(thread)["workspace_container"]
    assert workspace["status"] == "deleted"
    assert workspace["_snapshot_restore_required"] is True
    assert workspace["_runtime_creation"]["mode"] == "restore"
    case.suspension._extract_snapshot.assert_not_awaited()
    return case


async def restored_lineage(database, case):
    """What End names for the refused restore: the released Pod A, its
    settled suspension S and the clear D the wake wrote for it."""
    suspension, clear = await end_resume.cleanup_intents(database, case.thread_id)
    assert suspension["target_disposition"] == "suspended"
    assert json.loads(clear["lifecycle_fingerprint"]) == {
        "admitted_by": "stateless_restore_predecessor_clear",
        "suspension_intent_id": str(suspension["id"]),
    }
    return {
        "replaces_uid": case.pod_uid,
        "suspension_intent_id": str(suspension["id"]),
        "clear_intent_id": str(clear["id"]),
    }


async def assert_ended_keeping_the_snapshot(database, case, *, creates, restored):
    """A soft End settled the refused restore without a Pod and kept the
    snapshot: the Session is ended, its files wait in the release's snapshot."""
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "ended"
    state = metadata(thread)
    assert "_stateless_workspace_retirement_pending" not in state
    workspace = state["workspace_container"]
    assert workspace["status"] == "deleted"
    assert workspace["_snapshot_restore_required"] is True
    settled = state["_stateless_workspace_retirement_settled"]
    assert settled["snapshot_restore_required"] is True
    assert settled["unpublished_creation"]["restored"] == restored
    (reservation,) = await give_back().restore_reservations(database, case.thread_id)
    assert reservation["result_kind"] == "aborted"
    assert reservation["cancel_resource_policy"] == "preserve"
    assert case.cluster.pod_create_calls == creates
    assert "pod" not in case.cluster.objects
    case.suspension._extract_snapshot.assert_not_awaited()
    case.dependencies.snapshot_service.delete_snapshot.assert_not_awaited()


# End's retryable answer while a creation or restore is not exactly Ready.
NOT_READY = (
    "Stateless workspace creation and restore must reach "
    "exact Ready authority before retirement"
)
# A permanent Delete's answer after a soft End of a refused restore, which
# would first have to retire the Pod the restore replaced (A) with a terminal
# reclaim: only a Resume leads on.
ENDED_DURING_A_REFUSAL = (
    "This Session was ended while the cluster refused its workspace. Resume "
    "it, and delete it once its workspace runs again."
)


@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=HTTPException,
    reason=(
        "Ruling Z14 fallback: a permanent Delete of a refused restore answers "
        "503 before Begin writes anything. Retiring the replaced Pod A for it "
        "is refused by the schema: the settle of A's terminal reclaim "
        "(PostgresDB.settle_managed_repository_workspace_cleanup_intent) "
        "writes _runtime_incarnation=A back into the record, and "
        "prevent_retired_workspace_runtime_rebinding raises "
        "managed_repository_retired_workspace_runtime_rebind because "
        "stateless_terminal_reclaim_projection_is_authorized needs the "
        "permanent marker's runtime_incarnation to name A"
    ),
)
async def test_a_forced_permanent_delete_gets_a_session_out_whose_restore_pod_was_refused(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    creates = case.cluster.pod_create_calls

    assert await idle.end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }

    assert await database.get_thread(case.thread_id) is None
    # The Delete gave the snapshot up: no restore was tried again, and the
    # Session's snapshot was deleted with it.
    assert case.cluster.pod_create_calls == creates
    assert "pod" not in case.cluster.objects
    case.suspension._extract_snapshot.assert_not_awaited()
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()


async def end_thread(
    database, case, *, permanent, force, ahead_of_permanent_delete=False
):
    return await thread_retirement.end_thread_flow(
        case.thread_id,
        await database.get_thread(case.thread_id),
        permanent=permanent,
        force=force,
        ahead_of_permanent_delete=ahead_of_permanent_delete,
        dependencies=case.dependencies,
    )


async def assert_refused_before_anything_is_written(
    database,
    case,
    monkeypatch,
    *,
    permanent,
    force,
    ahead_of_permanent_delete=False,
    status_code=503,
    detail=NOT_READY,
):
    """End or Delete is refused before Begin (by default with End's
    retryable 503): the thread, its markers, the restore creation and its
    refusal count are as they were, and neither a Pod nor the snapshot was
    touched. Returns the thread and the ensure passes that ran inside the
    request."""
    before = await database.get_thread(case.thread_id)
    reservations = await give_back().restore_reservations(database, case.thread_id)
    creates = case.cluster.pod_create_calls
    ensures = idle.counting(monkeypatch, thread_retirement, "ensure_session_workspace")

    with pytest.raises(HTTPException) as refused_request:
        await end_thread(
            database,
            case,
            permanent=permanent,
            force=force,
            ahead_of_permanent_delete=ahead_of_permanent_delete,
        )

    assert refused_request.value.status_code == status_code
    assert refused_request.value.detail == detail
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == before["status"]
    assert thread["runtime_generation"] == before["runtime_generation"]
    assert metadata(thread) == metadata(before)
    assert (
        await give_back().restore_reservations(database, case.thread_id) == reservations
    )
    assert case.cluster.pod_create_calls == creates
    assert "pod" not in case.cluster.objects
    case.suspension._extract_snapshot.assert_not_awaited()
    case.dependencies.snapshot_service.delete_snapshot.assert_not_awaited()
    return thread, ensures


def assert_live_and_unended(thread):
    state = metadata(thread)
    assert thread["status"] != "ended"
    assert "_stateless_claim_retirement" not in state
    assert "_stateless_workspace_retirement_pending" not in state
    assert "_stateless_workspace_retirement_settled" not in state
    assert state["workspace_container"]["_runtime_creation"]["mode"] == "restore"


@pytest.mark.asyncio
async def test_a_forced_permanent_delete_during_a_refusal_is_refused_before_anything_is_written(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)

    thread, ensures = await assert_refused_before_anything_is_written(
        database, case, monkeypatch, permanent=True, force=True
    )

    # The Delete asked for the restore through the ensure pass, as before;
    # during the pause that pass waits, and nothing of End is written.
    assert ensures
    assert_live_and_unended(thread)


@pytest.mark.asyncio
async def test_a_forced_permanent_delete_is_done_once_the_cluster_accepts_the_pod_again(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    await give_back().age_refusal(database, case.thread_id, 16)
    accept_again(case, monkeypatch)
    creates = case.cluster.pod_create_calls

    assert await end_thread(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }

    assert await database.get_thread(case.thread_id) is None
    # The Delete's ensure gave the creation back and the cluster accepted the
    # Pod; the restored Session was then deleted with its snapshot.
    assert case.cluster.pod_create_calls == creates + 1
    case.suspension._extract_snapshot.assert_awaited_once()
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()


@pytest.mark.asyncio
async def test_an_end_ahead_of_a_permanent_delete_does_not_take_the_refused_restore_capture(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)

    thread, ensures = await assert_refused_before_anything_is_written(
        database,
        case,
        monkeypatch,
        permanent=False,
        force=True,
        ahead_of_permanent_delete=True,
    )

    assert ensures
    assert_live_and_unended(thread)


@pytest.mark.asyncio
async def test_a_session_resumed_after_a_normal_end_whose_restore_pod_was_refused_is_not_ended_through_the_capture(
    database, actor, monkeypatch
):
    case = await end_resume.ready_session_without_volume(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    assert await end_resume.end(case, database) == {"status": "ended"}
    assert await initial.resume_case(database, case, actor)

    def refuse(*, body, **_):
        case.cluster.pod_create_calls += 1
        raise refused._refusal()

    monkeypatch.setattr(case.cluster, "create_namespaced_pod", refuse)
    creates = case.cluster.pod_create_calls
    await end_resume.ensure_passes(case, database, limit=3)
    # The Resume's restore: one create, refused (a 403 Status, recorded).
    assert case.cluster.pod_create_calls == creates + 1
    workspace = metadata(await database.get_thread(case.thread_id))[
        "workspace_container"
    ]
    assert workspace["_runtime_creation"]["mode"] == "restore"
    (reservation,) = await give_back().restore_reservations(database, case.thread_id)
    effects = reservation["external_effects"]
    effects = json.loads(effects) if isinstance(effects, str) else effects
    assert effects["pod"]["refused"] is not None
    # Its restore's predecessor is End's deletion, not an idle release's
    # suspension: the capture names nothing.
    assert (
        await database.get_stateless_unpublished_creation_candidate(
            case.thread_id, namespace=workspace["namespace"]
        )
        is None
    )

    thread, ensures = await assert_refused_before_anything_is_written(
        database, case, monkeypatch, permanent=False, force=True
    )

    assert ensures
    assert_live_and_unended(thread)


@pytest.mark.asyncio
async def test_a_soft_end_of_a_session_whose_restore_pod_was_refused_keeps_its_snapshot(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    restored = await restored_lineage(database, case)
    creates = case.cluster.pod_create_calls

    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }

    await assert_ended_keeping_the_snapshot(
        database, case, creates=creates, restored=restored
    )


@pytest.mark.asyncio
async def test_a_permanent_delete_after_that_soft_end_is_refused_before_anything_is_written(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    restored = await restored_lineage(database, case)
    creates = case.cluster.pod_create_calls
    # Before any End, a Delete during the refusal waits for the restore on
    # the ensure path: End's retryable 503.
    thread, ensures = await assert_refused_before_anything_is_written(
        database, case, monkeypatch, permanent=True, force=True
    )
    assert ensures
    assert_live_and_unended(thread)
    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }
    await assert_ended_keeping_the_snapshot(
        database, case, creates=creates, restored=restored
    )

    for force in (False, True):
        thread, ensures = await assert_refused_before_anything_is_written(
            database,
            case,
            monkeypatch,
            permanent=True,
            force=force,
            status_code=409,
            detail=ENDED_DURING_A_REFUSAL,
        )
        # No ensure path is left after that End: the guard answers first,
        # and only a Resume leads on.
        assert ensures == []

    # The settled marker was not made permanent: the Session stays ended,
    # its files waiting in the snapshot.
    settled = metadata(thread)["_stateless_workspace_retirement_settled"]
    assert settled["permanent"] is False
    await assert_ended_keeping_the_snapshot(
        database, case, creates=creates, restored=restored
    )


@pytest.mark.asyncio
async def test_end_during_the_pause_creates_no_pod(database, actor, monkeypatch):
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    restored = await restored_lineage(database, case)
    creates = case.cluster.pod_create_calls
    ensures = idle.counting(monkeypatch, thread_retirement, "ensure_session_workspace")

    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }

    # The recorded refusal answered End: no ensure pass ran inside it.
    assert ensures == []
    await assert_ended_keeping_the_snapshot(
        database, case, creates=creates, restored=restored
    )


@pytest.mark.asyncio
async def test_end_after_the_pause_creates_no_pod(database, actor, monkeypatch):
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    restored = await restored_lineage(database, case)
    await give_back().age_refusal(database, case.thread_id, 16)
    # The quota has freed: an ensure pass inside End would give the creation
    # back and create the Pod now.
    accept_again(case, monkeypatch)
    before = await workspace_of(database, case)
    creates = case.cluster.pod_create_calls
    ensures = idle.counting(monkeypatch, thread_retirement, "ensure_session_workspace")

    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }

    assert ensures == []
    await assert_ended_keeping_the_snapshot(
        database, case, creates=creates, restored=restored
    )
    # End gave nothing back: the refusal count did not grow.
    assert (await workspace_of(database, case)).get("restore_refusals") == (
        before.get("restore_refusals")
    )


@pytest.mark.asyncio
async def test_end_of_a_restore_failure_that_is_not_a_refusal_still_answers_503(
    database, actor, monkeypatch
):
    # restore_pod_refused raises whatever refused._refusal() returns: a 403
    # without a Status body may have stored the Pod, so nothing is recorded.
    monkeypatch.setattr(
        refused,
        "_refusal",
        lambda: pull_fixtures.ApiException(status=403, reason="Forbidden"),
    )
    case = await restore_pod_refused(database, actor, monkeypatch)
    await give_back().age_refusal(database, case.thread_id, 600)
    await close_the_ambiguity_window(database, case.thread_id)
    creates = case.cluster.pod_create_calls

    with pytest.raises(HTTPException) as refused_end:
        await idle.end_or_delete(database, case, permanent=False, force=True)

    assert refused_end.value.status_code == 503
    assert str(refused_end.value.detail).startswith(
        "Stateless workspace creation and restore must reach"
    )
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] != "ended"
    assert "_stateless_workspace_retirement_pending" not in metadata(thread)
    assert case.cluster.pod_create_calls == creates


# The refused restore is asked for again after a growing pause (Task 2).


def accept_again(case, monkeypatch):
    """The quota frees: the fake cluster's own create is used again."""
    monkeypatch.delattr(case.cluster, "create_namespaced_pod")


async def one_pass(case, database):
    return await ensure_session_workspace(
        case.thread_id,
        db=database,
        provisioner=case.provisioner,
        suspension=case.suspension,
    )


async def workspace_of(database, case):
    return metadata(await database.get_thread(case.thread_id))["workspace_container"]


async def generation_of(database, case):
    return str((await database.get_thread(case.thread_id))["runtime_generation"])


async def close_the_ambiguity_window(database, thread_id):
    """The latest restore creation's window for a late Pod has long passed."""
    await database.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET external_effects = jsonb_set(external_effects, '{pod,ambiguity_until}', "
        "to_jsonb(now() - interval '600 seconds')) "
        "WHERE id = (SELECT id FROM managed_repository_workspace_creation_reservations "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid "
        "AND scope='workspace_container' AND operation_kind='restore' "
        "ORDER BY reservation_generation DESC LIMIT 1)",
        thread_id,
    )


# The give-back's lines, worded for the owner (W1 for a wake's first refusal,
# W2 for every later one).
W1 = (
    "The cluster refused the restore Pod of Session %s (HTTP %d: %s; refusal %d); "
    "asking for it again now. While the cluster keeps refusing, each new try "
    "waits longer, up to 5 minutes, and is logged at INFO."
)
W2 = (
    "The cluster refused the restore Pod of Session %s again (HTTP %d: %s; "
    "refusal %d); asking for it again now."
)


def refusal_lines(caplog):
    """The give-back's lines: (level, text, refusal count)."""
    return [
        (record.levelno, record.msg, record.args[3])
        for record in caplog.records
        if record.msg in (W1, W2)
    ]


def _status_error(code):
    return give_back()._status_error(code)


@pytest.mark.asyncio
async def test_a_wake_refused_by_the_cluster_is_created_again_once_the_quota_frees(
    database, actor, monkeypatch, caplog
):
    caplog.set_level(logging.INFO)
    case = await restore_pod_refused(database, actor, monkeypatch)
    refused_creates = case.cluster.pod_create_calls
    await give_back().age_refusal(database, case.thread_id, 16)
    accept_again(case, monkeypatch)

    passes = await end_resume.ensure_passes(case, database, limit=4)

    assert passes[-1].outcome == EnsureOutcome.READY
    # Two creates since the wake: the refused one and the one asked for again.
    assert case.cluster.pod_create_calls == refused_creates + 1
    case.suspension._extract_snapshot.assert_awaited_once()
    first, second = await give_back().restore_reservations(database, case.thread_id)
    assert (first["result_kind"], second["result_kind"]) == ("aborted", "settled")
    # The new creation was planned as the first: same predecessor, same storage.
    assert second["desired_manifest_digest"] == first["desired_manifest_digest"]
    workspace = await workspace_of(database, case)
    assert workspace["status"] == "ready"
    assert workspace.get("_snapshot_restore_required") is not True
    assert "_runtime_creation" not in workspace
    warnings = [
        record
        for record in caplog.records
        if record.levelno == logging.WARNING
        and case.thread_id in record.getMessage()
        and "403" in record.getMessage()
        and refused.REFUSAL in record.getMessage()
    ]
    assert len(warnings) == 1
    assert refusal_lines(caplog) == [(logging.WARNING, W1, 1)]
    assert not [
        record
        for record in caplog.records
        if record.levelno >= logging.ERROR
        and "Failed to create pod for restore" in record.getMessage()
    ]


@pytest.mark.asyncio
async def test_polls_during_the_pause_create_nothing_and_log_nothing(
    database, actor, monkeypatch, caplog
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    creates = case.cluster.pod_create_calls
    before = await database.get_thread(case.thread_id)
    caplog.set_level(logging.INFO)
    caplog.clear()

    for _ in range(5):
        result = await one_pass(case, database)
        assert result is not None and result.outcome == EnsureOutcome.PENDING

    assert case.cluster.pod_create_calls == creates
    assert [
        (record.name, record.levelname, record.getMessage())
        for record in caplog.records
        if record.name in ENSURE_LOGGERS and record.levelno >= logging.WARNING
    ] == []
    # A poll writes nothing.
    assert await database.get_thread(case.thread_id) == before


@pytest.mark.asyncio
async def test_a_cluster_that_keeps_refusing_is_tried_with_a_growing_pause(
    database, actor, monkeypatch, caplog
):
    caplog.set_level(logging.INFO)
    case = await restore_pod_refused(database, actor, monkeypatch)
    creates = case.cluster.pod_create_calls

    # Each pause is one doubling longer: 15 s, 30 s, 60 s.
    for seconds in (16, 31, 61):
        await give_back().age_refusal(database, case.thread_id, seconds)
        await one_pass(case, database)

    # Four creates since the wake, each refused.
    assert case.cluster.pod_create_calls == creates + 3
    assert (await workspace_of(database, case))["restore_refusals"]["count"] == 3
    assert refusal_lines(caplog) == [
        (logging.WARNING, W1, 1),
        (logging.INFO, W2, 2),
        (logging.INFO, W2, 3),
    ]

    # The fourth pause is 120 s.
    await give_back().age_refusal(database, case.thread_id, 119)
    await one_pass(case, database)
    assert case.cluster.pod_create_calls == creates + 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    [
        lambda: pull_fixtures.ApiException(status=403, reason="Forbidden"),
        lambda: _status_error(409),
        lambda: _status_error(500),
        lambda: TimeoutError("no answer"),
    ],
    ids=["403-without-a-body", "409", "500", "timeout"],
)
async def test_a_create_that_failed_without_a_definite_refusal_still_holds(
    database, actor, monkeypatch, error
):
    # restore_pod_refused raises whatever refused._refusal() returns.
    monkeypatch.setattr(refused, "_refusal", error)
    case = await restore_pod_refused(database, actor, monkeypatch)
    creates = case.cluster.pod_create_calls
    # Long past any pause, and past the window for a late Pod: such a create
    # may still have stored the Pod, so only a recorded refusal gives it back.
    await give_back().age_refusal(database, case.thread_id, 600)
    await close_the_ambiguity_window(database, case.thread_id)

    await end_resume.ensure_passes(case, database, limit=3)

    # One create in all since the wake.
    assert case.cluster.pod_create_calls == creates
    workspace = await workspace_of(database, case)
    assert workspace["_runtime_creation"]["attempted"] is True
    assert "restore_refusals" not in workspace


@pytest.mark.asyncio
async def test_a_give_back_cut_after_its_cancel_is_finished_by_the_next_pass(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    creates = case.cluster.pod_create_calls
    await give_back().age_refusal(database, case.thread_id, 16)
    # The give-back's cancel, then a cut (a restart): the creation is still
    # attempted.
    await give_back().cancel(case)
    assert (await workspace_of(database, case))["_runtime_creation"]["attempted"]
    accept_again(case, monkeypatch)

    await one_pass(case, database)

    assert case.cluster.pod_create_calls == creates + 1
    passes = await end_resume.ensure_passes(case, database, limit=4)
    assert passes[-1].outcome == EnsureOutcome.READY
    assert case.cluster.pod_create_calls == creates + 1


@pytest.mark.asyncio
async def test_a_session_waiting_out_a_refusal_says_restoring(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    current = await generation_of(database, case)

    # Refused, waiting out the pause.
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "created"
    assert workspace_restore_on_its_way(metadata(thread)["workspace_container"])

    # Given back, its Pod not yet asked for.
    await give_back().age_refusal(database, case.thread_id, 16)
    assert (
        await case.provisioner.give_back_refused_stateless_restore(
            WorkspaceOwner.session(case.thread_id), generation=current
        )
        == "given_back"
    )
    thread = await database.get_thread(case.thread_id)
    workspace = metadata(thread)["workspace_container"]
    assert workspace["_runtime_creation"]["attempted"] is False
    assert thread["status"] == "created"
    assert workspace_restore_on_its_way(workspace)


# Resume after that End restores the saved files (Task 4).


async def ended_through_the_refusal(database, actor, monkeypatch):
    """Task 3's soft End of a woken Session whose restore Pod the cluster
    refused: ended, its files kept in the release's snapshot. The cluster
    still refuses. Returns the case and the lineage End named (A, S, D)."""
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    restored = await restored_lineage(database, case)
    creates = case.cluster.pod_create_calls
    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }
    await assert_ended_keeping_the_snapshot(
        database, case, creates=creates, restored=restored
    )
    return case, restored


async def resume(database, case, actor):
    assert await initial.resume_case(database, case, actor) == {
        "status": "created",
        "thread_id": case.thread_id,
    }


async def assert_resumed_into_a_restore_of(database, case, *, ended):
    """The Resume armed one restore, in a new generation, of the Pod the
    refused restore was to replace; End's tombstone is gone."""
    resumed = await database.get_thread(case.thread_id)
    assert resumed["status"] == "created"
    assert str(resumed["runtime_generation"]) != str(ended["runtime_generation"])
    state = metadata(resumed)
    assert "_stateless_workspace_retirement_settled" not in state
    workspace = state["workspace_container"]
    assert workspace["status"] == "deleted"
    assert workspace["_snapshot_restore_required"] is True
    assert workspace["_runtime_creation"] == {
        "generation": str(resumed["runtime_generation"]),
        "mode": "restore",
        "attempted": False,
        "replaces_uid": case.pod_uid,
    }
    return resumed


async def assert_restored_from_the_snapshot(database, case, passes, *, restored):
    """The restore's Pod is Ready with the saved files, extracted once; its
    predecessor is the clear D the wake wrote for A."""
    assert passes[-1].outcome == EnsureOutcome.READY
    case.suspension._extract_snapshot.assert_awaited_once()
    restore = await case.provisioner.get_current_workspace_creation_result(
        WorkspaceOwner.session(case.thread_id), operation_kind="restore"
    )
    assert restore["claimed_by"] == f"container-restore:{restored['clear_intent_id']}"
    assert restore["result_kind"] == "settled"
    workspace = await workspace_of(database, case)
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == (
        case.cluster.objects["pod"].metadata.uid
    )
    assert workspace["_runtime_incarnation"] != case.pod_uid
    assert workspace.get("_snapshot_restore_required") is not True
    assert "_runtime_creation" not in workspace
    case.dependencies.snapshot_service.delete_snapshot.assert_not_awaited()
    return workspace


@pytest.mark.asyncio
async def test_resume_after_a_soft_end_of_a_refused_wake_restores_the_files(
    database, actor, monkeypatch
):
    case, restored = await ended_through_the_refusal(database, actor, monkeypatch)
    ended = await database.get_thread(case.thread_id)
    accept_again(case, monkeypatch)
    creates = case.cluster.pod_create_calls

    await resume(database, case, actor)

    await assert_resumed_into_a_restore_of(database, case, ended=ended)
    passes = await end_resume.ensure_passes(case, database)
    # One Pod for the restore, Ready only after the extract.
    assert case.cluster.pod_create_calls == creates + 1
    assert all(entry.extracts == 1 for entry in passes if entry.status == "ready")
    workspace = await assert_restored_from_the_snapshot(
        database, case, passes, restored=restored
    )
    assert "restore_refusals" not in workspace


@pytest.mark.asyncio
async def test_a_resumed_refused_wake_with_another_binding_is_not_restored(
    database, actor, monkeypatch
):
    case, restored = await ended_through_the_refusal(database, actor, monkeypatch)
    await resume(database, case, actor)
    generation = await generation_of(database, case)
    predecessor = await database.get_stateless_thread_workspace_restore_predecessor(
        case.thread_id, generation=generation
    )
    assert str(predecessor["id"]) == restored["clear_intent_id"]
    another_pod = f"k8s-pod:agent-workspaces:{uuid4()}"
    before = metadata(await database.get_thread(case.thread_id))["_workspace_binding"]

    # (a) The schema refuses to bind the Pod-less record to another Pod: the
    # state cannot arise.
    with pytest.raises(asyncpg.exceptions.CheckViolationError) as refused_write:
        await database.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata, "
            "'{_workspace_binding,backing_id}', to_jsonb($2::text)) "
            "WHERE id=$1::uuid",
            case.thread_id,
            another_pod,
        )
    assert refused_write.value.constraint_name == (
        "managed_repository_uidless_workspace_runtime_transition_forbidden"
    )
    after = metadata(await database.get_thread(case.thread_id))["_workspace_binding"]
    assert after == before

    # (b) The read refuses it as well. The private read is handed an
    # in-memory row, because the schema forbids storing this shape (a).
    thread_uuid = UUID(case.thread_id)
    async with database.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                "SELECT status::text AS status, execution_lane, runtime_generation, "
                "metadata FROM threads WHERE id=$1 FOR UPDATE",
                thread_uuid,
            )
            stored = await database._stateless_restore_predecessor_on_conn(
                conn,
                thread_uuid,
                row,
                generation=generation,
                expected_runtime=case.pod_uid,
            )
            state = dict(metadata(row))
            state["_workspace_binding"] = {
                **state["_workspace_binding"],
                "backing_id": another_pod,
            }
            rebound = await database._stateless_restore_predecessor_on_conn(
                conn,
                thread_uuid,
                {**dict(row), "metadata": json.dumps(state)},
                generation=generation,
                expected_runtime=case.pod_uid,
            )

    assert str(stored[0]["id"]) == restored["clear_intent_id"]
    assert rebound is None
    assert (
        metadata(await database.get_thread(case.thread_id))["_workspace_binding"]
        == before
    )


@pytest.mark.asyncio
async def test_a_permanent_delete_after_the_resume_is_done_once_the_cluster_accepts_the_pod(
    database, actor, monkeypatch
):
    case, _ = await ended_through_the_refusal(database, actor, monkeypatch)
    await resume(database, case, actor)
    accept_again(case, monkeypatch)
    creates = case.cluster.pod_create_calls

    assert await end_thread(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }

    assert await database.get_thread(case.thread_id) is None
    # The Delete's ensure restored the Session into a new Pod, then deleted it
    # with its snapshot.
    assert case.cluster.pod_create_calls == creates + 1
    case.suspension._extract_snapshot.assert_awaited_once()
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_resume_whose_restore_pod_is_refused_again_is_asked_again_after_the_pause(
    database, actor, monkeypatch, caplog
):
    caplog.set_level(logging.INFO)
    case, restored = await ended_through_the_refusal(database, actor, monkeypatch)
    await resume(database, case, actor)
    creates = case.cluster.pod_create_calls

    # The cluster still refuses: the Resume's restore, one create, refused.
    await end_resume.ensure_passes(case, database, limit=3)
    assert case.cluster.pod_create_calls == creates + 1
    *_, refused_again = await give_back().restore_reservations(database, case.thread_id)
    assert give_back().effects(refused_again)["pod"]["refused"]["status"] == 403
    case.suspension._extract_snapshot.assert_not_awaited()
    await give_back().age_refusal(database, case.thread_id, 16)
    accept_again(case, monkeypatch)

    passes = await end_resume.ensure_passes(case, database, limit=4)

    assert case.cluster.pod_create_calls == creates + 2
    workspace = await assert_restored_from_the_snapshot(
        database, case, passes, restored=restored
    )
    # The first give-back for this Resume's restore: one WARNING, and the
    # count (which stays, as after any wake) starts at one.
    assert refusal_lines(caplog) == [(logging.WARNING, W1, 1)]
    assert workspace["restore_refusals"]["count"] == 1
    assert workspace["restore_refusals"]["replaces_uid"] == case.pod_uid


@pytest.mark.asyncio
async def test_resume_drops_the_refusal_count(database, actor, monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    restored = await restored_lineage(database, case)
    # The wake's restore was given back once and refused again.
    await give_back().age_refusal(database, case.thread_id, 16)
    await one_pass(case, database)
    assert (await workspace_of(database, case))["restore_refusals"]["count"] == 1
    creates = case.cluster.pod_create_calls
    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }
    *_, given_back = await give_back().restore_reservations(database, case.thread_id)
    assert (given_back["result_kind"], given_back["cancel_resource_policy"]) == (
        "aborted",
        "preserve",
    )
    ended = await database.get_thread(case.thread_id)
    assert (
        metadata(ended)["_stateless_workspace_retirement_settled"][
            "unpublished_creation"
        ]["restored"]
        == restored
    )
    assert metadata(ended)["workspace_container"]["restore_refusals"]["count"] == 1
    assert case.cluster.pod_create_calls == creates

    await resume(database, case, actor)

    await assert_resumed_into_a_restore_of(database, case, ended=ended)
    assert "restore_refusals" not in await workspace_of(database, case)


@pytest.mark.asyncio
async def test_a_resume_finishes_an_end_through_the_refusal_cut_after_begin_and_restores_the_files(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    restored = await restored_lineage(database, case)
    # End is cut after Begin, before its finish (a restart): the Session is
    # ended with End's pending marker naming the refused restore.
    monkeypatch.setattr(
        database,
        "finish_stateless_thread_workspace_retirement",
        AsyncMock(return_value=False),
    )
    with pytest.raises(HTTPException) as cut:
        await idle.end_or_delete(database, case, permanent=False, force=True)
    assert cut.value.status_code == 503
    monkeypatch.delattr(database, "finish_stateless_thread_workspace_retirement")
    ended = await database.get_thread(case.thread_id)
    assert ended["status"] == "ended"
    state = metadata(ended)
    assert state["_stateless_claim_retirement"]["unpublished_creation"]["restored"] == (
        restored
    )
    assert "_stateless_workspace_retirement_settled" not in state
    assert state["workspace_container"]["_runtime_creation"]["attempted"] is True
    accept_again(case, monkeypatch)
    creates = case.cluster.pod_create_calls

    await resume(database, case, actor)

    await assert_resumed_into_a_restore_of(database, case, ended=ended)
    passes = await end_resume.ensure_passes(case, database)
    assert case.cluster.pod_create_calls == creates + 1
    await assert_restored_from_the_snapshot(database, case, passes, restored=restored)


@pytest.mark.asyncio
async def test_after_the_resume_a_refused_restore_pod_keeps_end_and_delete_on_the_ensure_path(
    database, actor, monkeypatch
):
    case, _ = await ended_through_the_refusal(database, actor, monkeypatch)
    await resume(database, case, actor)
    creates = case.cluster.pod_create_calls
    ensures = idle.counting(monkeypatch, thread_retirement, "ensure_session_workspace")

    # A permanent Delete right after the Resume: its ensure asks for the
    # restore's Pod, the cluster refuses it, and nothing of End is written.
    with pytest.raises(HTTPException) as refused_delete:
        await end_thread(database, case, permanent=True, force=True)

    assert refused_delete.value.status_code == 503
    assert refused_delete.value.detail == NOT_READY
    assert ensures
    assert case.cluster.pod_create_calls == creates + 1
    thread = await database.get_thread(case.thread_id)
    assert_live_and_unended(thread)
    assert metadata(thread)["workspace_container"]["_runtime_creation"]["attempted"]
    *_, refused_again = await give_back().restore_reservations(database, case.thread_id)
    assert give_back().effects(refused_again)["pod"]["refused"]["status"] == 403
    case.suspension._extract_snapshot.assert_not_awaited()
    case.dependencies.snapshot_service.delete_snapshot.assert_not_awaited()
    # Its restore's predecessor is D read as End's deletion, not S and D: a
    # person's soft End takes the ensure path too (Z16) and, during the
    # pause, answers 503 with nothing written.
    assert (
        await database.get_stateless_unpublished_creation_candidate(
            case.thread_id, namespace="agent-workspaces"
        )
        is None
    )
    thread, ensures = await assert_refused_before_anything_is_written(
        database, case, monkeypatch, permanent=False, force=True
    )
    assert ensures
    assert_live_and_unended(thread)


# The same on a volume: the files wait on the claim, not in a snapshot.


@pytest.mark.asyncio
async def test_end_and_resume_of_a_refused_wake_on_a_volume_keep_the_files(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    restored = await restored_lineage(database, case)
    creates = case.cluster.pod_create_calls

    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }

    await assert_ended_keeping_the_snapshot(
        database, case, creates=creates, restored=restored
    )
    ended = await database.get_thread(case.thread_id)
    assert (
        metadata(ended)["_stateless_workspace_retirement_settled"]["backing_id"]
        == f"k8s-pvc:agent-workspaces:{case.pvc_uid}"
    )
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    # A Delete after such an End is refused, as without a volume.
    with pytest.raises(HTTPException) as refused_delete:
        await idle.end_or_delete(database, case, permanent=True, force=True)
    assert (refused_delete.value.status_code, refused_delete.value.detail) == (
        409,
        ENDED_DURING_A_REFUSAL,
    )

    accept_again(case, monkeypatch)
    await resume(database, case, actor)
    await assert_resumed_into_a_restore_of(database, case, ended=ended)
    passes = await end_resume.ensure_passes(case, database)

    assert passes[-1].outcome == EnsureOutcome.READY
    assert case.cluster.pod_create_calls == creates + 1
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    case.suspension._extract_snapshot.assert_not_awaited()
    assert "_runtime_creation" not in await workspace_of(database, case)
    assert await end_thread(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_the_end_of_a_refused_wake_needs_the_claim_the_session_is_bound_to(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch, pvc_enabled=True)
    unpublished = await database.get_stateless_unpublished_creation_candidate(
        case.thread_id, namespace="agent-workspaces"
    )
    assert unpublished["restored"] == await restored_lineage(database, case)
    found = {}
    async with database.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            "SELECT id, status::text AS status, execution_lane, runtime_generation, "
            "metadata FROM threads WHERE id=$1::uuid FOR UPDATE",
            case.thread_id,
        )
        for backing in (
            f"k8s-pvc:agent-workspaces:{case.pvc_uid}",
            f"k8s-pvc:agent-workspaces:{uuid4()}",
            f"k8s-pvc:elsewhere:{case.pvc_uid}",
            f"k8s-pod:agent-workspaces:{case.pod_uid}",
        ):
            state = dict(metadata(row))
            state["_workspace_binding"] = {
                **state["_workspace_binding"],
                "backing_id": backing,
            }
            # An in-memory row: the schema forbids storing another binding.
            found[
                backing
            ] = await database._unpublished_creation_retirement_is_current_on_conn(
                conn,
                {**dict(row), "metadata": json.dumps(state)},
                unpublished,
                admission=True,
            )

    own, *others = found.values()
    assert str(own["id"]) == unpublished["reservation_id"]
    assert others == [None, None, None]


@pytest.mark.asyncio
@pytest.mark.parametrize("out", idle.WAYS_OUT)
async def test_a_claim_that_goes_while_the_cluster_refuses_does_not_trap_the_session(
    database, actor, monkeypatch, out
):
    case = await restore_pod_refused(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    claim = case.cluster.objects["pvc"]
    idle.lose_the_claim(case, "gone")
    await give_back().age_refusal(database, case.thread_id, 16)
    accept_again(case, monkeypatch)
    creates = case.cluster.pod_create_calls

    await end_resume.ensure_passes(case, database, limit=3)

    # The volume, not the refusal that is over, is why it waits.
    await idle.assert_armed_wake_stopped(database, case, creates=creates)
    assert await idle.unsettled_creations(database, case) == 0
    await idle.assert_a_way_out(
        database, case, actor, claim=claim, out=out, creates=creates
    )


@pytest.mark.asyncio
async def test_a_session_ended_through_a_refusal_whose_claim_is_gone_is_deleted(
    database, actor, monkeypatch
):
    """Resume says that the storage is gone: Delete must not send the person
    back to Resume."""
    case = await restore_pod_refused(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }
    ended = await database.get_thread(case.thread_id)

    def unreachable(**_):
        raise idle.ApiException(status=503, reason="Service Unavailable")

    with monkeypatch.context() as patched:
        patched.setattr(
            case.cluster, "read_namespaced_persistent_volume_claim", unreachable
        )
        with pytest.raises(HTTPException) as unknown:
            await idle.end_or_delete(database, case, permanent=True)
    # Not known to be gone: the files may be there for a Resume.
    assert (unknown.value.status_code, unknown.value.detail) == (
        409,
        ENDED_DURING_A_REFUSAL,
    )
    assert await database.get_thread(case.thread_id) == ended

    idle.lose_the_claim(case, "gone")
    with pytest.raises(HTTPException) as gone:
        await initial.resume_case(database, case, actor)
    assert (gone.value.status_code, gone.value.detail) == (409, idle.STORAGE_GONE)

    assert await idle.end_or_delete(database, case, permanent=True) == {
        "status": "deleted"
    }
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["taken_away", "own_claim_back"])
async def test_a_delete_after_a_refusal_takes_away_no_claim_that_is_not_the_sessions(
    database, actor, monkeypatch, then
):
    """After a restore from a backup the files may be in that claim."""
    case = await restore_pod_refused(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }
    idle.lose_the_claim(case, "replaced")
    claim = case.cluster.objects["pvc"]
    before = await database.get_thread(case.thread_id)

    for _ in range(2):
        with pytest.raises(HTTPException) as kept:
            await idle.end_or_delete(database, case, permanent=True)
        assert (kept.value.status_code, kept.value.detail) == idle.DELETE_REFUSED
        assert case.cluster.objects["pvc"] is claim
        # Refused before anything was written: Resume is still open.
        assert await database.get_thread(case.thread_id) == before

    if then == "own_claim_back":
        claim.metadata.uid = case.pvc_uid
        accept_again(case, monkeypatch)
        await idle.resume(database, case, actor)
        passes = await end_resume.ensure_passes(case, database)
        assert passes[-1].outcome == EnsureOutcome.READY
        assert case.cluster.objects["pvc"] is claim
        case.suspension._extract_snapshot.assert_not_awaited()
        return
    del case.cluster.objects["pvc"]
    assert await idle.end_or_delete(database, case, permanent=True) == {
        "status": "deleted"
    }
    assert await database.get_thread(case.thread_id) is None


# A restore Pod stopped by its network gate (Task 5).


def next_pod_stops_in_its_network_gate(case, monkeypatch):
    """The start-up gate is on, and the next Pod created stops in its check
    as the Pod measured on k3s does (exit 1: the cluster did not enforce the
    workspace's network policy); every later Pod starts. Returns the list
    that receives that Pod's UID once it is created."""
    # As ``gated`` does for a new provisioner: the chart value, and a probe
    # Service whose ClusterIP can be read.
    monkeypatch.setenv("WORKSPACE_STARTUP_GATE", json.dumps(gate_tests.GATE))
    case.provisioner._startup_gate = startup_gate_from_env()
    read_service = case.cluster.read_namespaced_service

    def read_namespaced_service(*, name, **kwargs):
        if name == gate_tests.GATE["service"]:
            return SimpleNamespace(spec=SimpleNamespace(cluster_ip=gate_tests.PROBE_IP))
        return read_service(name=name, **kwargs)

    stopped = []
    create = case.cluster.create_namespaced_pod
    become_ready = case.cluster.become_ready

    def create_namespaced_pod(*, body, **kwargs):
        pod = create(body=body, **kwargs)
        if not stopped:
            stopped.append(pod.metadata.uid)
        return pod

    def become_ready_unless_stopped():
        # Called by every readiness wait (``ready_session``'s ``ready_on_wait``).
        pod = case.cluster.objects.get("pod")
        if pod is None or pod.metadata.uid not in stopped:
            become_ready()
            return
        measured = gate_tests.measured("exit-1")
        pod.spec.restart_policy = measured.spec.restart_policy
        pod.spec.node_name = measured.spec.node_name
        pod.status = measured.status

    delete = case.cluster.delete_namespaced_pod

    def delete_namespaced_pod(*, name, body=None, **kwargs):
        delete(name=name, body=body, **kwargs)
        # The fake's delete reports every container terminated. On k3s the
        # Pod stopped by its gate reads the same before and after its
        # deletion (``measured(..., deleting=True)``), so it keeps its proof
        # while its finalizer holds it.
        pod = case.cluster.objects.get("pod")
        if pod is not None and pod.metadata.uid in stopped:
            pod.status = gate_tests.measured("exit-1", deleting=True).status

    monkeypatch.setattr(
        case.cluster, "read_namespaced_service", read_namespaced_service
    )
    monkeypatch.setattr(case.cluster, "create_namespaced_pod", create_namespaced_pod)
    monkeypatch.setattr(case.cluster, "become_ready", become_ready_unless_stopped)
    monkeypatch.setattr(case.cluster, "delete_namespaced_pod", delete_namespaced_pod)
    return stopped


def readiness_errors(case, monkeypatch):
    """What each readiness wait raised."""
    raised = []
    wait_for_ready = case.provisioner._wait_for_ready

    async def recorded(*args, **kwargs):
        try:
            return await wait_for_ready(*args, **kwargs)
        except Exception as exc:
            raised.append(exc)
            raise

    monkeypatch.setattr(case.provisioner, "_wait_for_ready", recorded)
    return raised


@pytest.mark.asyncio
async def test_a_session_restore_pod_stopped_by_its_network_gate_is_not_stranded(
    database, actor, monkeypatch
):
    try:
        case = await idle.asleep_session(database, actor, monkeypatch)
    except AssertionError as exc:
        pytest.fail(f"the Session was not put to sleep: {exc}")
    idle.restored_pods_have_their_own_host_key(monkeypatch)
    stopped = next_pod_stops_in_its_network_gate(case, monkeypatch)
    raised = readiness_errors(case, monkeypatch)
    await idle.admit(database, case)
    creates = case.cluster.pod_create_calls

    # The wake's restore creates B, publishes it, and its wait sees B stop in
    # its start-up check.
    await end_resume.ensure_passes(case, database, limit=1)

    # Preconditions, read before a fix could change them; a miss is not the
    # expected failure.
    if case.cluster.pod_create_calls != creates + 1 or len(stopped) != 1:
        pytest.fail("the wake's restore did not create exactly one Pod")
    (stopped_uid,) = stopped
    workspace = await workspace_of(database, case)
    if (
        workspace.get("_runtime_incarnation") != stopped_uid
        or workspace.get("_snapshot_restore_required") is not True
        or (workspace.get("_runtime_creation") or {}).get("mode") != "restore"
    ):
        pytest.fail(f"the restore Pod B was not published: {workspace}")
    pod = case.cluster.objects.get("pod")
    if pod is None or not _pod_stopped_by_its_network_gate(pod):
        pytest.fail("B does not read as stopped by its network gate")
    if [type(exc) for exc in raised] != [WorkspaceNetworkGateError]:
        pytest.fail(f"the restore's wait did not stop on B's check: {raised!r}")

    await end_resume.ensure_passes(case, database, limit=2)

    # What a fix must give: B is deleted and the restore asks for a new Pod.
    pod = case.cluster.objects.get("pod")
    assert pod is None or pod.metadata.uid != stopped_uid
    assert case.cluster.pod_create_calls == creates + 2
