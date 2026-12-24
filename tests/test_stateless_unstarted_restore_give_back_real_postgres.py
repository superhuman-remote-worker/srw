"""A Session's restore Pod that does not start in time, or stops before it is
ready, is given back and asked for again.

An asleep Session is woken by a message; its restore creates a new Pod B and
publishes it at once. When B is not Ready within the restore start deadline,
or stops before it is ready (its network gate, an exit), B is deleted as a
deletion that keeps the restore source, the creation is reset for the
released Pod A, and the same pass asks for a new Pod. The deadline counts
from the latest of the restore reservation's first Kubernetes write, the issue
of its Pod's creation and its settlement, in database time.

The protocol, the restore and the database run their production code; only
Kubernetes, the snapshot store and the SSH-bearing stages are fakes, as in
``test_stateless_idle_release_real_postgres``.
"""

import json
from datetime import datetime, timezone
from functools import partial
from types import SimpleNamespace
import logging
from unittest.mock import MagicMock
from uuid import UUID

import pytest
from fastapi import HTTPException

from orchestrator.services.container_idle_settings import (
    container_restore_start_deadline_seconds,
)
from orchestrator.services import session_attention
from orchestrator.services.workspace_lifecycle import EnsureOutcome, WorkspaceOwner
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_idle_release_real_postgres as idle
from tests import test_stateless_refused_creation_end_real_postgres as refused
from tests import (
    test_stateless_idle_release_refused_restore_real_postgres as refused_restore,
)
from tests import (
    test_stateless_refused_restore_background_drive_real_postgres as background_drive,
)
from tests import test_stateless_refused_restore_give_back_real_postgres as refusals
from tests.test_stateless_idle_release_refused_restore_real_postgres import (
    ENDED_DURING_A_REFUSAL,
    NOT_READY,
)

actor = idle.actor
database = idle.database
postgres_url = idle.postgres_url
metadata = idle.metadata

# The give-back's line, worded for the owner: WARNING the first time for a
# released Pod, INFO after.
GIVEN_BACK = (
    "The restore Pod %s of Session %s did not become ready within %d seconds "
    "(%s); it is deleted and a new Pod is asked for."
)


def restore_pods_stay_pending(case, monkeypatch):
    """Every readiness wait ends without Ready until ``start()`` is called.

    Returns ``start``: after it, the waits are the fixture's own again, which
    make the fake Pod ready first."""
    ready_on_wait = case.provisioner._wait_for_ready
    switch = {"pending": True}

    async def wait(*args, **kwargs):
        if switch["pending"]:
            return None
        return await ready_on_wait(*args, **kwargs)

    monkeypatch.setattr(case.provisioner, "_wait_for_ready", wait)

    def start():
        switch["pending"] = False

    return start


async def workspace_of(database, case):
    return metadata(await database.get_thread(case.thread_id))["workspace_container"]


async def generation_of(database, case):
    return str((await database.get_thread(case.thread_id))["runtime_generation"])


async def restore_pod_published(database, actor, monkeypatch, *, pvc_enabled=False):
    """Asleep, woken by a message; the restore created B, published it, and
    B is not Ready. Sets ``case.restore_pod_uid`` (B) and ``case.start``."""
    case = await idle.asleep_session(
        database, actor, monkeypatch, pvc_enabled=pvc_enabled
    )
    idle.restored_pods_have_their_own_host_key(monkeypatch)
    case.start = restore_pods_stay_pending(case, monkeypatch)
    await idle.admit(database, case)
    creates = case.cluster.pod_create_calls
    passes = await end_resume.ensure_passes(case, database, limit=1)
    assert passes[-1].outcome == EnsureOutcome.PENDING
    assert case.cluster.pod_create_calls == creates + 1
    case.restore_pod_uid = case.cluster.objects["pod"].metadata.uid
    workspace = await workspace_of(database, case)
    assert workspace["status"] == "created"
    assert workspace["_runtime_incarnation"] == case.restore_pod_uid
    assert workspace["_runtime_creation"]["mode"] == "restore"
    assert workspace["_runtime_creation"]["attempted"] is True
    assert workspace["_runtime_creation"]["replaces_uid"] == case.pod_uid
    return case


async def restore_reservations(database, thread_id):
    return [
        dict(row)
        for row in await database.fetch(
            "SELECT * FROM managed_repository_workspace_creation_reservations "
            "WHERE owner_kind='thread' AND owner_id=$1::uuid "
            "AND scope='workspace_container' AND operation_kind='restore' "
            "ORDER BY reservation_generation",
            thread_id,
        )
    ]


async def process_zero_receipts(database, thread_id):
    return {
        str(row["runtime_incarnation"])
        for row in await database.fetch(
            "SELECT runtime_incarnation FROM managed_repository_process_zero_receipts "
            "WHERE owner_kind='thread' AND owner_id=$1::uuid",
            thread_id,
        )
    }


async def age_the_first_write(database, reservation_id, seconds):
    await database.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET external_mutation_started_at = now() - make_interval(secs => $2) "
        "WHERE id = $1",
        reservation_id,
        seconds,
    )


async def age_the_pod_issue(database, reservation_id, seconds):
    await database.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET external_effects = jsonb_set(external_effects, '{pod,issued_at}', "
        "to_jsonb(now() - make_interval(secs => $2))) WHERE id = $1",
        reservation_id,
        seconds,
    )


async def past_the_restore_start_deadline(database, case):
    """The open restore reservation that bound B began its Kubernetes writes
    and issued B's creation one restore start deadline ago."""
    (*_, reservation) = await restore_reservations(database, case.thread_id)
    assert str(reservation["runtime_incarnation"]) == case.restore_pod_uid
    assert reservation["settled_at"] is None
    deadline = container_restore_start_deadline_seconds()
    await age_the_first_write(database, reservation["id"], deadline)
    await age_the_pod_issue(database, reservation["id"], deadline)
    return reservation


async def overdue(database, case, reservation_id):
    return await database.restore_start_overdue(
        case.thread_id,
        owner_kind="thread",
        reservation_id=str(reservation_id),
        deadline_seconds=container_restore_start_deadline_seconds(),
    )


def restore_pod_stopped(case, monkeypatch):
    """B stopped before it was ready: Failed, every container terminated, the
    finalizer keeping the object (``idle.pod_died(case, "terminal")``, which
    gives the containers as the Kubernetes client does). The fake cluster's
    own delete converts the manifest's containers to those objects; it is
    given the manifests back first."""
    idle.pod_died(case, "terminal")
    delete = case.cluster.delete_namespaced_pod

    def delete_namespaced_pod(**kwargs):
        pod = case.cluster.objects.get("pod")
        if pod is not None:
            pod.spec.containers = [
                dict(vars(container))
                if isinstance(container, SimpleNamespace)
                else container
                for container in pod.spec.containers
            ]
        return delete(**kwargs)

    monkeypatch.setattr(case.cluster, "delete_namespaced_pod", delete_namespaced_pod)


def given_back_lines(caplog):
    """The give-back's lines: (level, restore Pod, reason)."""
    return [
        (record.levelno, record.args[0], record.args[3])
        for record in caplog.records
        if record.msg == GIVEN_BACK
    ]


async def released_lineage(database, case):
    """A's settled suspension S and the clear D the wake wrote for A."""
    rows = await end_resume.cleanup_intents(database, case.thread_id)
    suspension, clear = rows[0], rows[1]
    assert suspension["target_disposition"] == "suspended"
    assert str(suspension["runtime_incarnation"]) == case.pod_uid
    assert json.loads(clear["lifecycle_fingerprint"]) == {
        "admitted_by": "stateless_restore_predecessor_clear",
        "suspension_intent_id": str(suspension["id"]),
    }
    return suspension, clear


def assert_reset_for_the_released_pod(workspace, case, generation):
    """The record the give-back leaves: no Pod, the creation reset for A."""
    assert workspace["status"] == "deleted"
    assert workspace["_runtime_incarnation"] is None
    assert workspace["pod_name"] is None
    assert workspace["pod_ip"] is None
    assert workspace["_snapshot_restore_required"] is True
    assert workspace["_runtime_creation"] == {
        "generation": generation,
        "mode": "restore",
        "attempted": False,
        "replaces_uid": case.pod_uid,
    }


# Step 2: what the clean-up path leaves, characterised before anything is built.


@pytest.mark.asyncio
async def test_a_published_restore_pod_retired_as_a_source_keeping_deletion(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    owner = WorkspaceOwner.session(case.thread_id)
    before = metadata(await database.get_thread(case.thread_id))
    generation = await generation_of(database, case)
    (reservation,) = await restore_reservations(database, case.thread_id)
    suspension, clear = await end_resume.cleanup_intents(database, case.thread_id)
    assert reservation["phase"] == "runtime_bound"
    assert reservation["settled_at"] is None
    assert reservation["claimed_by"] == f"container-restore:{suspension['id']}"
    assert str(reservation["runtime_incarnation"]) == case.restore_pod_uid

    # The retirement the give-back makes: a deletion that keeps the source.
    prepared = await case.provisioner.prepare_workspace_cleanup_intent(
        owner,
        expected_runtime_incarnation=case.restore_pod_uid,
        target_disposition="deleted",
        reclaim_shared_resources=False,
        snapshot_restore_required=True,
        admission_source="explicit",
    )
    assert isinstance(prepared, dict)
    cleanup = await case.provisioner.reconcile_workspace_cleanup_intent(
        owner,
        expected_runtime_incarnation=case.restore_pod_uid,
        intent_generation=int(prepared["intent_generation"]),
    )
    assert cleanup.settled
    assert "pod" not in case.cluster.objects

    # (a) The projection clears B's runtime and keeps what a new restore from
    # A needs: the creation marker (still attempted, still naming A), the
    # restore flag, A's suspension time and the binding naming A.
    after = metadata(await database.get_thread(case.thread_id))
    workspace = after["workspace_container"]
    assert workspace["status"] == "deleted"
    assert workspace["_runtime_incarnation"] is None
    assert workspace["pod_name"] is None
    assert workspace["pod_ip"] is None
    assert workspace["_runtime_creation"] == {
        "generation": generation,
        "mode": "restore",
        "attempted": True,
        "replaces_uid": case.pod_uid,
    }
    assert workspace["_snapshot_restore_required"] is True
    assert workspace["suspended_at"] == before["workspace_container"]["suspended_at"]
    assert workspace["_creation_reservation_id"] == str(reservation["id"])
    assert after["_workspace_binding"] == before["_workspace_binding"]
    assert after["_workspace_binding"]["backing_id"] == (
        f"k8s-pod:agent-workspaces:{case.pod_uid}"
    )

    # (c) The cancelled creation was handed off to a clean-up of its own,
    # whose lineage names the restore reservation it came from.
    *_, retired = await end_resume.cleanup_intents(database, case.thread_id)
    assert retired["id"] not in {suspension["id"], clear["id"]}
    assert json.loads(retired["lifecycle_fingerprint"]) == {
        "owner_status": "created",
        "runtime_status": "retiring_process_zero",
        "cancelled_creation_generation": reservation["reservation_generation"],
    }
    assert str(retired["runtime_incarnation"]) == case.restore_pod_uid
    assert str(retired["thread_runtime_generation"]) == generation
    assert (
        retired["target_disposition"],
        retired["resource_policy"],
        retired["reclaim_shared_resources"],
        retired["result_kind"],
        retired["snapshot_restore_required"],
    ) == ("deleted", "preserve", False, "settled", True)
    assert case.restore_pod_uid in await process_zero_receipts(database, case.thread_id)
    (aborted,) = await restore_reservations(database, case.thread_id)
    assert (
        aborted["phase"],
        aborted["result_kind"],
        aborted["cancel_target_disposition"],
        aborted["cancel_resource_policy"],
    ) == ("aborted", "aborted", "deleted", "preserve")
    assert str(aborted["runtime_incarnation"]) == case.restore_pod_uid
    assert aborted["restore_work_completed_at"] is None

    # (b) The two triggers accept the give-back's write of the creation
    # reset for A, with no runtime, in restore mode.
    reset = dict(workspace)
    reset["_runtime_creation"] = {**workspace["_runtime_creation"], "attempted": False}
    reset["restore_start_timeouts"] = {
        "replaces_uid": case.pod_uid,
        "count": 1,
        "last_runtime": case.restore_pod_uid,
        "last_reason": "start_deadline",
        "last_at": "2026-12-09T00:00:00+00:00",
    }
    assert (
        await database.execute(
            "UPDATE threads SET metadata = jsonb_set(metadata, "
            "'{workspace_container}', $2::jsonb) WHERE id = $1",
            UUID(case.thread_id),
            json.dumps(reset),
        )
        == "UPDATE 1"
    )


# The clock: the latest of the first write, the Pod's issue and the settlement.


class RestoreCutOff(BaseException):
    """The process stops before the restore claims its one Pod create."""


@pytest.mark.asyncio
async def test_a_pod_created_late_in_a_re_entered_restore_reservation_has_its_whole_deadline(
    database, actor, monkeypatch
):
    deadline = container_restore_start_deadline_seconds()
    case = await idle.asleep_session(database, actor, monkeypatch)
    idle.restored_pods_have_their_own_host_key(monkeypatch)
    restore_pods_stay_pending(case, monkeypatch)
    await idle.admit(database, case)
    creates = case.cluster.pod_create_calls

    async def cut_off(*_args, **_kwargs):
        raise RestoreCutOff

    # The wake's first pass marks its reservation started, then a restart
    # cuts it before its one Pod create.
    with monkeypatch.context() as interruption:
        interruption.setattr(
            type(database), "claim_stateless_thread_workspace_creation_attempt", cut_off
        )
        with pytest.raises(RestoreCutOff):
            await end_resume.ensure_passes(case, database, limit=1)
    (cut,) = await restore_reservations(database, case.thread_id)
    assert cut["external_mutation_started_at"] is not None
    assert cut["runtime_incarnation"] is None
    assert case.cluster.pod_create_calls == creates
    # The cut pass had issued B's creation (``begin('pod')``) before the cut.
    assert json.loads(cut["external_effects"])["pod"]["issued_at"] is not None
    # The next pass comes a whole deadline later (the next message): the
    # first write and the cut pass's issue are both a deadline old.
    await age_the_first_write(database, cut["id"], deadline + 60)
    await age_the_pod_issue(database, cut["id"], deadline + 60)
    assert await overdue(database, case, cut["id"]) is True

    await end_resume.ensure_passes(case, database, limit=1)

    # B is created now, in the same reservation, which keeps its first write
    # and stays open while B is not Ready; the pass issued B's creation again
    # before its create, so B has its whole deadline.
    assert case.cluster.pod_create_calls == creates + 1
    (reentered,) = await restore_reservations(database, case.thread_id)
    assert reentered["id"] == cut["id"]
    assert (
        reentered["external_mutation_started_at"] < cut["external_mutation_started_at"]
    )
    assert reentered["settled_at"] is None
    restore_pod = case.cluster.objects["pod"].metadata.uid
    assert str(reentered["runtime_incarnation"]) == restore_pod
    assert await overdue(database, case, reentered["id"]) is False
    # The issue of B's creation is written once, before its create; a pass
    # that only waits for B does not move it.
    effects = json.loads(reentered["external_effects"])
    passes = await end_resume.ensure_passes(case, database, limit=1)
    assert passes[-1].outcome == EnsureOutcome.PENDING
    (later,) = await restore_reservations(database, case.thread_id)
    assert (
        json.loads(later["external_effects"])["pod"]["issued_at"]
        == (effects["pod"]["issued_at"])
    )
    assert case.cluster.objects["pod"].metadata.uid == restore_pod
    assert "restore_start_timeouts" not in await workspace_of(database, case)

    # Once B's own issue is a deadline old, B is overdue.
    await age_the_pod_issue(database, cut["id"], deadline)
    assert await overdue(database, case, cut["id"]) is True


# Given back and asked for again.


@pytest.mark.asyncio
async def test_a_restore_pod_pending_past_its_deadline_is_given_back_and_created_again(
    database, actor, monkeypatch, caplog
):
    caplog.set_level(logging.INFO)
    case = await restore_pod_published(database, actor, monkeypatch)
    creates = case.cluster.pod_create_calls
    await past_the_restore_start_deadline(database, case)
    case.start()

    passes = await end_resume.ensure_passes(case, database, limit=2)

    # B was given back, and the same pass asked for C, restored the files
    # into it and published it ready.
    assert passes[0].pods_created == creates + 1
    assert passes[-1].outcome == EnsureOutcome.READY
    case.suspension._extract_snapshot.assert_awaited_once()
    restore_pod = case.cluster.objects["pod"].metadata.uid
    assert restore_pod != case.restore_pod_uid
    given_back, settled = await restore_reservations(database, case.thread_id)
    assert (given_back["result_kind"], settled["result_kind"]) == ("aborted", "settled")
    assert str(given_back["runtime_incarnation"]) == case.restore_pod_uid
    assert str(settled["runtime_incarnation"]) == restore_pod
    *_, retired = await end_resume.cleanup_intents(database, case.thread_id)
    assert str(retired["runtime_incarnation"]) == case.restore_pod_uid
    assert (retired["target_disposition"], retired["result_kind"]) == (
        "deleted",
        "settled",
    )
    workspace = await workspace_of(database, case)
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == restore_pod
    assert "_runtime_creation" not in workspace
    assert workspace.get("_snapshot_restore_required") is not True
    timeouts = workspace["restore_start_timeouts"]
    assert {key: timeouts[key] for key in timeouts if key != "last_at"} == {
        "replaces_uid": case.pod_uid,
        "count": 1,
        "last_runtime": case.restore_pod_uid,
        "last_reason": "start_deadline",
    }
    assert isinstance(timeouts["last_at"], str)
    assert given_back_lines(caplog) == [
        (logging.WARNING, case.restore_pod_uid, "start_deadline")
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("out", idle.WAYS_OUT)
async def test_a_claim_that_goes_with_the_pod_given_back_does_not_trap_the_session(
    database, actor, monkeypatch, out
):
    case = await restore_pod_published(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    creates = case.cluster.pod_create_calls
    await past_the_restore_start_deadline(database, case)
    case.start()
    claim = case.cluster.objects["pvc"]
    idle.lose_the_claim(case, "gone")

    await end_resume.ensure_passes(case, database, limit=3)

    await idle.assert_armed_wake_stopped(database, case, creates=creates)
    await idle.assert_a_way_out(
        database, case, actor, claim=claim, out=out, creates=creates
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("out", ["end", "delete"])
async def test_a_claim_being_deleted_under_an_overdue_pod_does_not_trap_the_session(
    database, actor, monkeypatch, out
):
    """Somebody deletes the claim while the wake's Pod still names it: the
    cluster keeps it until that Pod is gone."""
    case = await restore_pod_published(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    creates = case.cluster.pod_create_calls
    await past_the_restore_start_deadline(database, case)
    case.start()
    claim = case.cluster.objects["pvc"]
    idle.lose_the_claim(case, "deleting")

    await end_resume.ensure_passes(case, database, limit=3)

    # The Pod was given back, and none was asked for on that claim.
    await idle.assert_armed_wake_stopped(database, case, creates=creates)
    assert await idle.unsettled_creations(database, case) == 0
    del case.cluster.objects["pvc"]
    await idle.assert_a_way_out(
        database, case, actor, claim=claim, out=out, creates=creates
    )


@pytest.mark.asyncio
async def test_polls_before_the_deadline_create_nothing(
    database, actor, monkeypatch, caplog
):
    case = await restore_pod_published(database, actor, monkeypatch)
    creates = case.cluster.pod_create_calls
    caplog.set_level(logging.INFO)
    caplog.clear()

    for _ in range(5):
        passes = await end_resume.ensure_passes(case, database, limit=1)
        assert passes[-1].outcome == EnsureOutcome.PENDING

    # B is still there and still waited for; nothing was given back.
    assert case.cluster.pod_create_calls == creates
    assert case.cluster.objects["pod"].metadata.uid == case.restore_pod_uid
    (reservation,) = await restore_reservations(database, case.thread_id)
    assert (reservation["phase"], reservation["settled_at"]) == (
        "runtime_bound",
        None,
    )
    assert len(await end_resume.cleanup_intents(database, case.thread_id)) == 2
    workspace = await workspace_of(database, case)
    assert workspace["_runtime_incarnation"] == case.restore_pod_uid
    assert "restore_start_timeouts" not in workspace
    assert given_back_lines(caplog) == []


@pytest.mark.asyncio
async def test_a_restore_pod_the_api_cannot_read_is_not_given_back(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, case)
    before = await database.get_thread(case.thread_id)
    reservations = await restore_reservations(database, case.thread_id)

    def unreadable(**_kwargs):
        raise refused.pull_fixtures.ApiException(status=500, reason="etcd timeout")

    monkeypatch.setattr(case.cluster, "read_namespaced_pod", unreadable)

    assert (
        await case.provisioner.give_back_unstarted_stateless_restore(
            WorkspaceOwner.session(case.thread_id),
            generation=await generation_of(database, case),
            runtime_incarnation=case.restore_pod_uid,
        )
        == "none"
    )

    # Nothing is written on that pass.
    assert await database.get_thread(case.thread_id) == before
    assert await restore_reservations(database, case.thread_id) == reservations
    assert case.cluster.objects["pod"].metadata.uid == case.restore_pod_uid


@pytest.mark.asyncio
async def test_a_session_stranded_by_an_older_version_is_given_back(
    database, actor, monkeypatch, caplog
):
    caplog.set_level(logging.INFO)
    case = await restore_pod_published(database, actor, monkeypatch)
    creates = case.cluster.pod_create_calls
    generation = await generation_of(database, case)
    # B stopped before it was ready, and a version from 0.5.0 to 0.6.x
    # re-armed the creation for B: the marker names the stopped Pod.
    restore_pod_stopped(case, monkeypatch)
    await database.execute(
        "UPDATE threads SET metadata = jsonb_set(metadata, "
        "'{workspace_container,_runtime_creation}', $2::jsonb) WHERE id = $1",
        UUID(case.thread_id),
        json.dumps(
            {
                "generation": generation,
                "mode": "restore",
                "attempted": False,
                "replaces_uid": case.restore_pod_uid,
            }
        ),
    )
    case.start()

    passes = await end_resume.ensure_passes(case, database, limit=2)

    # Given back at once (B stopped), for the released Pod A taken from the
    # suspension the restore was claimed for, not from the marker.
    assert passes[0].pods_created == creates + 1
    assert passes[-1].outcome == EnsureOutcome.READY
    case.suspension._extract_snapshot.assert_awaited_once()
    workspace = await workspace_of(database, case)
    assert workspace["status"] == "ready"
    timeouts = workspace["restore_start_timeouts"]
    assert (
        timeouts["replaces_uid"],
        timeouts["count"],
        timeouts["last_runtime"],
        timeouts["last_reason"],
    ) == (case.pod_uid, 1, case.restore_pod_uid, "stopped")
    assert given_back_lines(caplog) == [
        (logging.WARNING, case.restore_pod_uid, "stopped")
    ]


@pytest.mark.asyncio
async def test_a_refused_retry_after_a_give_back_can_still_be_ended(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    suspension, clear = await released_lineage(database, case)
    await past_the_restore_start_deadline(database, case)

    def refuse(*, body, **_):
        case.cluster.pod_create_calls += 1
        raise refused._refusal()

    monkeypatch.setattr(case.cluster, "create_namespaced_pod", refuse)
    creates = case.cluster.pod_create_calls
    # B is given back and the retry's Pod is refused by the cluster.
    passes = await end_resume.ensure_passes(case, database, limit=1)
    assert passes[-1].outcome == EnsureOutcome.PENDING
    assert case.cluster.pod_create_calls == creates + 1
    assert "pod" not in case.cluster.objects
    workspace = await workspace_of(database, case)
    assert workspace["restore_start_timeouts"]["count"] == 1
    assert workspace["_runtime_creation"]["attempted"] is True
    assert workspace["_runtime_creation"]["replaces_uid"] == case.pod_uid

    # A person's soft End goes through the refusal: its lineage still names
    # A, S and D across the given-back Pod's deletion.
    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }

    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "ended"
    state = metadata(thread)
    settled = state["_stateless_workspace_retirement_settled"]
    assert settled["snapshot_restore_required"] is True
    assert settled["unpublished_creation"]["restored"] == {
        "replaces_uid": case.pod_uid,
        "suspension_intent_id": str(suspension["id"]),
        "clear_intent_id": str(clear["id"]),
    }
    assert state["workspace_container"]["_snapshot_restore_required"] is True
    given_back, refused_retry = await restore_reservations(database, case.thread_id)
    assert str(given_back["runtime_incarnation"]) == case.restore_pod_uid
    assert (refused_retry["result_kind"], refused_retry["cancel_resource_policy"]) == (
        "aborted",
        "preserve",
    )
    assert case.cluster.pod_create_calls == creates + 1
    case.suspension._extract_snapshot.assert_not_awaited()
    case.dependencies.snapshot_service.delete_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_forced_permanent_delete_after_a_given_back_retry_was_refused_is_refused_before_anything_is_written(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    await past_the_restore_start_deadline(database, case)

    def refuse(*, body, **_):
        case.cluster.pod_create_calls += 1
        raise refused._refusal()

    monkeypatch.setattr(case.cluster, "create_namespaced_pod", refuse)
    await end_resume.ensure_passes(case, database, limit=1)
    before = await database.get_thread(case.thread_id)
    creates = case.cluster.pod_create_calls

    # As for a refusal without a give-back (ruling Z15): the Delete asks for
    # the restore through the ensure pass, which waits out the pause, and
    # nothing of End is written.
    with pytest.raises(HTTPException) as refused_delete:
        await idle.end_or_delete(database, case, permanent=True, force=True)

    assert refused_delete.value.status_code == 503
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == before["status"]
    assert metadata(thread) == metadata(before)
    assert case.cluster.pod_create_calls == creates
    case.dependencies.snapshot_service.delete_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_session_given_back_and_ready_is_ended_and_deleted_as_any_ready_session(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, case)
    case.start()
    passes = await end_resume.ensure_passes(case, database, limit=2)
    assert passes[-1].outcome == EnsureOutcome.READY
    restore_pod = case.cluster.objects["pod"].metadata.uid

    idle.with_ends_snapshot_service(case)
    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }
    ended = metadata(await database.get_thread(case.thread_id))
    assert ended["_stateless_workspace_retirement_settled"]["runtime_incarnation"] == (
        restore_pod
    )
    assert "pod" not in case.cluster.objects

    idle_protocol.with_deletable_snapshots(case)
    assert await idle.end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }
    assert await database.get_thread(case.thread_id) is None
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()


async def cleanup_of(database, case, runtime):
    """The newest cleanup record of Pod ``runtime``."""
    return await database.fetchrow(
        "SELECT * FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid "
        "AND runtime_incarnation=$2::uuid ORDER BY intent_generation DESC LIMIT 1",
        case.thread_id,
        runtime,
    )


def location_of(record):
    location = record["resource_location"]
    return json.loads(location) if isinstance(location, str) else location


@pytest.mark.asyncio
async def test_the_given_back_pods_deletion_carries_its_location_from_the_start(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, case)

    assert (
        await case.provisioner.give_back_unstarted_stateless_restore(
            WorkspaceOwner.session(case.thread_id),
            generation=await generation_of(database, case),
            runtime_incarnation=case.restore_pod_uid,
        )
        == "given_back"
    )

    # The names a record prepared directly for that Pod captures, and the
    # ones a permanent Delete proves absent.
    deletion = await cleanup_of(database, case, case.restore_pod_uid)
    assert "cancelled_creation_generation" in json.loads(
        deletion["lifecycle_fingerprint"]
    )
    assert deletion["capture_complete"] is True
    assert location_of(deletion) == case.provisioner.workspace_cleanup_location(
        WorkspaceOwner.session(case.thread_id)
    )


@pytest.mark.asyncio
async def test_a_conversion_by_ends_cancellation_still_writes_no_location(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)

    # End's call for a Session whose creation is still open
    # (thread_retirement), unchanged: no location is passed.
    cancelled = await case.provisioner.request_workspace_creation_cancellation(
        WorkspaceOwner.session(case.thread_id),
        target_disposition="deleted",
        reclaim_shared_resources=False,
    )

    assert cancelled["reconciliation_outcome"] == "handed_off"
    handed_off = await cleanup_of(database, case, case.restore_pod_uid)
    assert "cancelled_creation_generation" in json.loads(
        handed_off["lifecycle_fingerprint"]
    )
    assert handed_off["capture_complete"] is True
    assert handed_off["resource_location"] is None


async def woken_and_ready(database, actor, monkeypatch):
    """Asleep, woken by a message, its restore Pod Ready within its deadline."""
    case = await idle.asleep_session(database, actor, monkeypatch)
    idle.restored_pods_have_their_own_host_key(monkeypatch)
    await idle.admit(database, case)
    passes = await end_resume.ensure_passes(case, database, limit=2)
    assert passes[-1].outcome == EnsureOutcome.READY
    return case


async def end_then_delete(database, case, *, soft_end_first):
    if soft_end_first:
        idle.with_ends_snapshot_service(case)
        assert await idle.end_or_delete(
            database, case, permanent=False, force=True
        ) == {"status": "ended"}
    idle_protocol.with_deletable_snapshots(case)
    assert await idle.end_or_delete(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }
    assert await database.get_thread(case.thread_id) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "soft_end_first", [True, False], ids=["end_then_delete", "delete"]
)
async def test_a_session_never_woken_is_ended_and_deleted(
    database, actor, monkeypatch, soft_end_first
):
    case = await idle.asleep_session(database, actor, monkeypatch)

    await end_then_delete(database, case, soft_end_first=soft_end_first)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "soft_end_first", [True, False], ids=["end_then_delete", "delete"]
)
async def test_a_session_woken_and_ready_is_ended_and_deleted(
    database, actor, monkeypatch, soft_end_first
):
    case = await woken_and_ready(database, actor, monkeypatch)
    assert "restore_start_timeouts" not in await workspace_of(database, case)

    await end_then_delete(database, case, soft_end_first=soft_end_first)


@pytest.mark.asyncio
async def test_a_session_given_back_and_ready_is_deleted_without_an_end_first(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, case)
    case.start()
    passes = await end_resume.ensure_passes(case, database, limit=2)
    assert passes[-1].outcome == EnsureOutcome.READY
    assert (await workspace_of(database, case))["restore_start_timeouts"]["count"] == 1

    await end_then_delete(database, case, soft_end_first=False)
    case.dependencies.snapshot_service.delete_snapshot.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "in_flight",
    [
        "first_restore_pod_pending",
        "given_back_no_new_pod",
        "given_back_new_pod_pending",
    ],
)
async def test_a_permanent_delete_before_the_new_pod_is_ready_waits_as_for_any_restore(
    database, actor, monkeypatch, in_flight
):
    # The first state is a restore without a give-back (as before this
    # change); the two others are a give-back's, before and after the new
    # Pod was asked for. Each answers the Delete as any restore in flight
    # does, and is deleted once its Pod is Ready.
    case = await restore_pod_published(database, actor, monkeypatch)
    if in_flight != "first_restore_pod_pending":
        await past_the_restore_start_deadline(database, case)
    if in_flight == "given_back_no_new_pod":
        assert (
            await case.provisioner.give_back_unstarted_stateless_restore(
                WorkspaceOwner.session(case.thread_id),
                generation=await generation_of(database, case),
                runtime_incarnation=case.restore_pod_uid,
            )
            == "given_back"
        )
        assert (await workspace_of(database, case))["_runtime_incarnation"] is None
    elif in_flight == "given_back_new_pod_pending":
        passes = await end_resume.ensure_passes(case, database, limit=1)
        assert passes[-1].outcome == EnsureOutcome.PENDING
        new_pod = case.cluster.objects["pod"].metadata.uid
        assert new_pod != case.restore_pod_uid
        assert (await workspace_of(database, case))["_runtime_incarnation"] == new_pod
    idle_protocol.with_deletable_snapshots(case)

    with pytest.raises(HTTPException) as waiting:
        await idle.end_or_delete(database, case, permanent=True, force=True)

    assert (waiting.value.status_code, waiting.value.detail) == (503, NOT_READY)
    assert (await database.get_thread(case.thread_id))["status"] != "ended"
    case.dependencies.snapshot_service.delete_snapshot.assert_not_awaited()

    case.start()
    passes = await end_resume.ensure_passes(case, database, limit=5)
    assert passes[-1].outcome == EnsureOutcome.READY
    await end_then_delete(database, case, soft_end_first=False)


def refuse_every_create(case, monkeypatch):
    """The cluster refuses every Pod create (a quota), until accepted again."""

    def refuse(*, body, **_):
        case.cluster.pod_create_calls += 1
        raise refused._refusal()

    monkeypatch.setattr(case.cluster, "create_namespaced_pod", refuse)


async def ended_through_a_refused_retry_after_a_give_back(database, actor, monkeypatch):
    """A wake's B given back after its deadline (generation G), the retry's
    Pod refused by the cluster, then a soft End through the refusal: S, D and
    B's deletion stay. Sets ``case.suspension_intent``, ``case.clear_intent``
    and ``case.given_back_generation`` (G)."""
    case = await restore_pod_published(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    case.suspension_intent, case.clear_intent = await released_lineage(database, case)
    await past_the_restore_start_deadline(database, case)
    refuse_every_create(case, monkeypatch)
    await end_resume.ensure_passes(case, database, limit=1)
    assert (await workspace_of(database, case))["restore_start_timeouts"]["count"] == 1
    case.given_back_generation = await generation_of(database, case)
    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }
    return case


@pytest.mark.asyncio
async def test_a_session_ended_through_a_refused_retry_after_a_give_back_is_resumed_and_deleted(
    database, actor, monkeypatch
):
    case = await ended_through_a_refused_retry_after_a_give_back(
        database, actor, monkeypatch
    )
    refused_restore.accept_again(case, monkeypatch)
    case.start()

    await refused_restore.resume(database, case, actor)

    # A new generation over the same source: the clear D the wake wrote for
    # A, past the deletion of the Pod given back in G.
    generation = await generation_of(database, case)
    assert generation != case.given_back_generation
    predecessor = await database.get_stateless_thread_workspace_restore_predecessor(
        case.thread_id, generation=generation
    )
    assert predecessor["id"] == case.clear_intent["id"]
    creates = case.cluster.pod_create_calls
    passes = await end_resume.ensure_passes(case, database, limit=5)
    assert passes[-1].outcome == EnsureOutcome.READY
    assert case.cluster.pod_create_calls == creates + 1
    case.suspension._extract_snapshot.assert_awaited_once()

    await end_then_delete(database, case, soft_end_first=False)


@pytest.mark.asyncio
async def test_a_resumed_session_whose_new_restore_pod_is_given_back_again_is_restored(
    database, actor, monkeypatch
):
    # A second give-back, in the Resume's generation: both given-back Pods'
    # deletions are looked past.
    case = await ended_through_a_refused_retry_after_a_give_back(
        database, actor, monkeypatch
    )
    refused_restore.accept_again(case, monkeypatch)
    await refused_restore.resume(database, case, actor)
    generation = await generation_of(database, case)
    passes = await end_resume.ensure_passes(case, database, limit=1)
    assert passes[-1].outcome == EnsureOutcome.PENDING
    resumed_pod = case.cluster.objects["pod"].metadata.uid
    (*_, reservation) = await restore_reservations(database, case.thread_id)
    assert str(reservation["runtime_incarnation"]) == resumed_pod
    deadline = container_restore_start_deadline_seconds()
    await age_the_first_write(database, reservation["id"], deadline)
    await age_the_pod_issue(database, reservation["id"], deadline)

    passes = await end_resume.ensure_passes(case, database, limit=1)

    assert case.cluster.objects["pod"].metadata.uid != resumed_pod
    workspace = await workspace_of(database, case)
    assert workspace["restore_start_timeouts"]["count"] == 1
    assert workspace["restore_start_timeouts"]["last_runtime"] == resumed_pod
    assert (await cleanup_of(database, case, resumed_pod))[
        "thread_runtime_generation"
    ] == UUID(generation)
    case.start()
    passes = await end_resume.ensure_passes(case, database, limit=5)
    assert passes[-1].outcome == EnsureOutcome.READY
    case.suspension._extract_snapshot.assert_awaited_once()
    await end_then_delete(database, case, soft_end_first=True)


@pytest.mark.asyncio
async def test_a_session_ended_through_a_refused_retry_after_a_give_back_answers_a_delete_as_wave_3(
    database, actor, monkeypatch
):
    # Before a Resume, a permanent Delete keeps wave 3's answer to a Session
    # ended through a refused restore, and writes nothing.
    case = await ended_through_a_refused_retry_after_a_give_back(
        database, actor, monkeypatch
    )
    before = await database.get_thread(case.thread_id)

    for force in (False, True):
        with pytest.raises(HTTPException) as refused_delete:
            await idle.end_or_delete(database, case, permanent=True, force=force)

        assert (refused_delete.value.status_code, refused_delete.value.detail) == (
            409,
            ENDED_DURING_A_REFUSAL,
        )
        thread = await database.get_thread(case.thread_id)
        assert thread["status"] == "ended"
        assert metadata(thread) == metadata(before)
    case.dependencies.snapshot_service.delete_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_overdue_restore_pod_that_is_ready_is_not_given_back(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, case)
    # B became Ready after the last pass gave up waiting.
    case.cluster.become_ready()
    owner = WorkspaceOwner.session(case.thread_id)
    deletes = idle.watch_pod_deletes(case, monkeypatch)

    assert (
        await case.provisioner.give_back_unstarted_stateless_restore(
            owner,
            generation=await generation_of(database, case),
            runtime_incarnation=case.restore_pod_uid,
        )
        == "none"
    )
    assert deletes == []

    # The pass the sweeper schedules takes B as it is.
    case.start()
    creates = case.cluster.pod_create_calls
    passes = await end_resume.ensure_passes(case, database, limit=5)
    assert passes[-1].outcome == EnsureOutcome.READY
    assert case.cluster.pod_create_calls == creates
    assert deletes == []
    workspace = await workspace_of(database, case)
    assert workspace["_runtime_incarnation"] == case.restore_pod_uid
    assert "restore_start_timeouts" not in workspace
    (reservation,) = await restore_reservations(database, case.thread_id)
    assert reservation["result_kind"] == "settled"


@pytest.mark.asyncio
async def test_an_overdue_restore_pod_running_but_not_ready_is_given_back(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, case)
    pod = case.cluster.objects["pod"]
    pod.status.phase = "Running"
    assert pod.status.pod_ip
    assert not any(status.ready for status in pod.status.container_statuses)

    assert (
        await case.provisioner.give_back_unstarted_stateless_restore(
            WorkspaceOwner.session(case.thread_id),
            generation=await generation_of(database, case),
            runtime_incarnation=case.restore_pod_uid,
        )
        == "given_back"
    )
    assert "pod" not in case.cluster.objects


@pytest.mark.asyncio
async def test_a_given_back_pod_the_reconciler_sweep_hands_off_keeps_its_location(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, case)
    quiescent = type(
        database
    ).managed_repository_workspace_creation_effects_are_quiescent
    calls = []

    async def not_quiescent_once(store, *args, **kwargs):
        calls.append(args)
        if len(calls) == 1:
            return False
        return await quiescent(store, *args, **kwargs)

    monkeypatch.setattr(
        type(database),
        "managed_repository_workspace_creation_effects_are_quiescent",
        not_quiescent_once,
    )
    creates = case.cluster.pod_create_calls

    # The give-back's own hand-off answers "retryable": the creation stays
    # cancelled, B is still there, nothing is given back yet.
    passes = await end_resume.ensure_passes(case, database, limit=1)
    assert passes[-1].outcome != EnsureOutcome.READY
    assert case.cluster.pod_create_calls == creates
    assert case.cluster.objects["pod"].metadata.uid == case.restore_pod_uid
    (reservation,) = await restore_reservations(database, case.thread_id)
    assert reservation["cancel_requested_at"] is not None
    assert reservation["settled_at"] is None
    assert "restore_start_timeouts" not in await workspace_of(database, case)

    # Its lease lapses and the reconciler sweep converts the creation, as it
    # would for the give-back's own hand-off.
    # (An expiry stays after the reservation's creation, a schema check.)
    await database.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET expires_at = created_at + interval '1 millisecond' WHERE id = $1",
        reservation["id"],
    )
    # (The background sweep: the creation reservations first, then the
    # cleanup records, which deletes B and settles its record.)
    counts = await case.provisioner.reconcile_pending_workspace_cleanup_intents()
    assert counts["settled"] == 1
    handed_off = await cleanup_of(database, case, case.restore_pod_uid)
    assert handed_off["settled_at"] is not None
    assert location_of(handed_off) == case.provisioner.workspace_cleanup_location(
        WorkspaceOwner.session(case.thread_id)
    )
    assert "pod" not in case.cluster.objects
    assert (await workspace_of(database, case))["_runtime_incarnation"] is None

    # A later pass finishes the give-back and asks for the new Pod.
    passes = await end_resume.ensure_passes(case, database, limit=1)
    assert case.cluster.pod_create_calls == creates + 1
    assert case.cluster.objects["pod"].metadata.uid != case.restore_pod_uid
    workspace = await workspace_of(database, case)
    assert workspace["restore_start_timeouts"]["count"] == 1
    assert workspace["restore_start_timeouts"]["last_runtime"] == case.restore_pod_uid
    case.start()
    passes = await end_resume.ensure_passes(case, database, limit=5)
    assert passes[-1].outcome == EnsureOutcome.READY
    await end_then_delete(database, case, soft_end_first=False)


@pytest.mark.asyncio
async def test_a_restore_pod_in_phase_unknown_is_given_back_once_its_deadline_passed(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    owner = WorkspaceOwner.session(case.thread_id)
    generation = await generation_of(database, case)
    # Its node was lost: Kubernetes shows B in phase Unknown.
    case.cluster.objects["pod"].status.phase = "Unknown"

    assert (
        await case.provisioner.give_back_unstarted_stateless_restore(
            owner, generation=generation, runtime_incarnation=case.restore_pod_uid
        )
        == "none"
    )
    assert case.cluster.objects["pod"].metadata.uid == case.restore_pod_uid

    await past_the_restore_start_deadline(database, case)

    assert (
        await case.provisioner.give_back_unstarted_stateless_restore(
            owner, generation=generation, runtime_incarnation=case.restore_pod_uid
        )
        == "given_back"
    )
    workspace = await workspace_of(database, case)
    assert workspace["restore_start_timeouts"]["last_reason"] == "start_deadline"


@pytest.mark.asyncio
async def test_a_pass_cut_between_the_retirement_and_the_reset_is_finished_by_the_next(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, case)
    owner = WorkspaceOwner.session(case.thread_id)
    # The give-back's retirement settled, then the process stopped before its
    # writer: the record names no Pod and still B's attempted creation.
    assert await case.provisioner._retire_unstarted_restore_pod(
        owner, runtime_incarnation=case.restore_pod_uid
    )
    workspace = await workspace_of(database, case)
    assert (workspace["status"], workspace["_runtime_incarnation"]) == ("deleted", None)
    assert workspace["_runtime_creation"]["attempted"] is True
    assert "restore_start_timeouts" not in workspace
    creates = case.cluster.pod_create_calls
    case.start()

    passes = await end_resume.ensure_passes(case, database, limit=5)

    assert passes[-1].outcome == EnsureOutcome.READY
    assert case.cluster.pod_create_calls == creates + 1
    workspace = await workspace_of(database, case)
    assert workspace["restore_start_timeouts"]["count"] == 1
    assert workspace["restore_start_timeouts"]["last_runtime"] == case.restore_pod_uid


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "in_flight",
    [
        "first_restore_pod_pending",
        "given_back_no_new_pod",
        "given_back_new_pod_pending",
    ],
)
async def test_a_soft_end_before_the_new_pod_is_ready_waits_as_for_any_restore(
    database, actor, monkeypatch, in_flight
):
    # As for the permanent Delete: the first state is a restore without a
    # give-back (as before this change).
    case = await restore_pod_published(database, actor, monkeypatch)
    if in_flight != "first_restore_pod_pending":
        await past_the_restore_start_deadline(database, case)
    if in_flight == "given_back_no_new_pod":
        assert (
            await case.provisioner.give_back_unstarted_stateless_restore(
                WorkspaceOwner.session(case.thread_id),
                generation=await generation_of(database, case),
                runtime_incarnation=case.restore_pod_uid,
            )
            == "given_back"
        )
    elif in_flight == "given_back_new_pod_pending":
        await end_resume.ensure_passes(case, database, limit=1)
        assert case.cluster.objects["pod"].metadata.uid != case.restore_pod_uid
    idle.with_ends_snapshot_service(case)

    with pytest.raises(HTTPException) as waiting:
        await idle.end_or_delete(database, case, permanent=False, force=True)

    assert (waiting.value.status_code, waiting.value.detail) == (503, NOT_READY)
    assert (await database.get_thread(case.thread_id))["status"] != "ended"

    case.start()
    passes = await end_resume.ensure_passes(case, database, limit=5)
    assert passes[-1].outcome == EnsureOutcome.READY
    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }


@pytest.mark.asyncio
async def test_resume_drops_the_start_timeout_count(database, actor, monkeypatch):
    case = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, case)
    case.start()
    passes = await end_resume.ensure_passes(case, database, limit=2)
    assert passes[-1].outcome == EnsureOutcome.READY
    assert (await workspace_of(database, case))["restore_start_timeouts"]["count"] == 1
    idle.with_ends_snapshot_service(case)
    assert await idle.end_or_delete(database, case, permanent=False, force=True) == {
        "status": "ended"
    }
    ended = await workspace_of(database, case)
    assert ended["restore_start_timeouts"]["count"] == 1

    assert await initial.resume_case(database, case, actor) == {
        "status": "created",
        "thread_id": case.thread_id,
    }

    resumed = await workspace_of(database, case)
    assert resumed["_runtime_creation"]["mode"] == "restore"
    assert "restore_start_timeouts" not in resumed


@pytest.mark.asyncio
async def test_overdue_restore_sessions_are_listed_once_their_deadline_passed(
    database, actor, monkeypatch
):
    case = await restore_pod_published(database, actor, monkeypatch)

    async def listed(limit=10):
        async with database.acquire() as conn:
            return await session_attention.overdue_stateless_restore_session_ids(
                conn,
                limit=limit,
                deadline_seconds=container_restore_start_deadline_seconds(),
            )

    # Within its deadline: not listed.
    assert await listed() == []
    reservation = await past_the_restore_start_deadline(database, case)
    # The list and the check read the same clock.
    assert await overdue(database, case, reservation["id"]) is True
    assert await listed() == [case.thread_id]
    assert await listed(limit=0) == []
    # The issue of the Pod's creation is the latest time: a Pod issued now
    # is not overdue, whatever the first write says.
    await age_the_pod_issue(database, reservation["id"], 0)
    assert await overdue(database, case, reservation["id"]) is False
    assert await listed() == []
    await age_the_pod_issue(database, reservation["id"], 10_000)

    # Given back: no published Pod, not listed any more.
    assert (
        await case.provisioner.give_back_unstarted_stateless_restore(
            WorkspaceOwner.session(case.thread_id),
            generation=await generation_of(database, case),
            runtime_incarnation=case.restore_pod_uid,
        )
        == "given_back"
    )
    assert await listed() == []


# The attention sweeper's list of overdue restores: the newest first (ruling
# P2-R22), the retired stage of a give-back (ruling P2-R23), and the per-pass
# limit it shares with the refused restores' drive.


async def overdue_ids(database, *, limit=10):
    """The sweeper's list of Sessions whose restore Pod did not start in time."""
    async with database.acquire() as conn:
        return await session_attention.overdue_stateless_restore_session_ids(
            conn,
            limit=limit,
            deadline_seconds=container_restore_start_deadline_seconds(),
        )


async def overdue_by(database, case, seconds):
    """B's open restore reservation began its writes and issued B's creation
    one deadline and ``seconds`` ago: B has been overdue for ``seconds``."""
    (*_, reservation) = await restore_reservations(database, case.thread_id)
    assert str(reservation["runtime_incarnation"]) == case.restore_pod_uid
    assert reservation["settled_at"] is None
    deadline = container_restore_start_deadline_seconds()
    await age_the_first_write(database, reservation["id"], deadline + seconds)
    await age_the_pod_issue(database, reservation["id"], deadline + seconds)


async def one_sweeper_pass(database, monkeypatch, schedule, *, limit=None):
    """One pass of the attention sweeper, with the idle release switched off
    (both restore drives run whatever it says) and the per-pass limit
    ``limit`` (the default, 3, when None)."""
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "false")
    if limit is None:
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", raising=False)
    else:
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", str(limit))
    await background_drive.one_sweeper_pass(
        background_drive.attention(database, schedule, release=MagicMock())
    )


@pytest.mark.asyncio
async def test_a_session_overdue_later_is_driven_before_older_ones_that_stay_overdue(
    database, actor, monkeypatch
):
    # Three Sessions overdue for most of an hour whose drives did not take
    # their Pods away: a Pod Kubernetes shows Ready that the ensure then
    # refuses (SSH, attestation) is never given back, and its reservation
    # stays open and bound with the same clock. One more became overdue a
    # minute ago.
    stuck = [
        await restore_pod_published(database, actor, monkeypatch) for _ in range(3)
    ]
    for case, seconds in zip(stuck, (3600, 3000, 2400)):
        await overdue_by(database, case, seconds)
    later = await restore_pod_published(database, actor, monkeypatch)
    await overdue_by(database, later, 60)
    oldest, middle, newest = (case.thread_id for case in stuck)

    # The newest clock first.
    assert await overdue_ids(database) == [later.thread_id, newest, middle, oldest]
    assert await overdue_ids(database, limit=3) == [later.thread_id, newest, middle]

    # A pass with the default per-pass limit (3) drives the later one.
    scheduled = []
    await one_sweeper_pass(database, monkeypatch, scheduled.append)
    assert scheduled == [later.thread_id, newest, middle]


@pytest.mark.asyncio
async def test_the_refused_and_the_overdue_drives_share_the_per_pass_limit(
    database, actor, monkeypatch
):
    refused_cases = [
        await refused_restore.restore_pod_refused(database, actor, monkeypatch)
        for _ in range(2)
    ]
    for case, seconds in zip(refused_cases, (100, 40)):
        await refusals.age_refusal(database, case.thread_id, seconds)
    overdue_cases = [
        await restore_pod_published(database, actor, monkeypatch) for _ in range(2)
    ]
    for case, seconds in zip(overdue_cases, (600, 60)):
        await overdue_by(database, case, seconds)
    first_refused, second_refused = (case.thread_id for case in refused_cases)
    older_overdue, newer_overdue = (case.thread_id for case in overdue_cases)

    async def one_pass(limit):
        scheduled = []
        await one_sweeper_pass(database, monkeypatch, scheduled.append, limit=limit)
        return scheduled

    # The refused restores' drive goes first, the oldest refusal first; the
    # overdue drive takes what is left of the limit, the newest clock first.
    # Together they never schedule more than the limit.
    assert await one_pass(3) == [first_refused, second_refused, newer_overdue]
    assert await one_pass(2) == [first_refused, second_refused]
    assert await one_pass(1) == [first_refused]
    assert await one_pass(5) == [
        first_refused,
        second_refused,
        newer_overdue,
        older_overdue,
    ]


def pod_deletes_wait_for_their_node(case, monkeypatch):
    """B runs, not Ready (its container started), so its process zero is
    proven only once it is gone; Kubernetes accepts its delete but the node
    does not confirm it: B stays, terminating, until ``confirm()`` is
    called. The retirement's wait for B's absence is short."""
    pod = case.cluster.objects["pod"]
    assert pod.metadata.uid == case.restore_pod_uid
    pod.status.phase = "Running"
    for status in pod.status.container_statuses:
        status.ready = False
        status.started = True
        status.state = SimpleNamespace(
            waiting=None, running=SimpleNamespace(), terminated=None
        )
    delete = case.cluster.delete_namespaced_pod
    switch = {"confirmed": False}

    def accepted_but_not_confirmed(*, name, body=None, **kwargs):
        if switch["confirmed"]:
            return delete(name=name, body=body, **kwargs)
        pod = case.cluster._read("pod", name)
        pod.metadata.deletion_timestamp = datetime.now(timezone.utc)

    monkeypatch.setattr(
        case.cluster, "delete_namespaced_pod", accepted_but_not_confirmed
    )
    monkeypatch.setattr(
        case.provisioner,
        "delete_workspace_with_outcome",
        partial(
            case.provisioner.delete_workspace_with_outcome,
            exact_absence_timeout_seconds=1.0,
        ),
    )

    def confirm():
        switch["confirmed"] = True

    return confirm


def hand_off_retryable_once(database, monkeypatch):
    """The give-back's hand-off of B answers "retryable" once: the first
    quiescence check of the cancelled creation answers False."""
    quiescent = type(
        database
    ).managed_repository_workspace_creation_effects_are_quiescent
    calls = []

    async def not_quiescent_once(store, *args, **kwargs):
        calls.append(args)
        if len(calls) == 1:
            return False
        return await quiescent(store, *args, **kwargs)

    monkeypatch.setattr(
        type(database),
        "managed_repository_workspace_creation_effects_are_quiescent",
        not_quiescent_once,
    )


def assert_in_the_retired_stage(workspace, case):
    """B's retirement settled, nothing finished the give-back: the record
    names no Pod and still B's attempted creation, with no count."""
    assert (workspace["status"], workspace["_runtime_incarnation"]) == ("deleted", None)
    assert workspace["_runtime_creation"]["attempted"] is True
    assert workspace["_runtime_creation"]["replaces_uid"] == case.pod_uid
    assert "restore_start_timeouts" not in workspace


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "left_in_flight",
    ["retirement_outlasts_the_pass", "hand_off_retryable"],
)
async def test_a_give_back_the_clean_up_sweep_settled_is_finished_by_the_sweeper(
    database, actor, monkeypatch, caplog, left_in_flight
):
    caplog.set_level(logging.INFO)
    case = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, case)
    creates = case.cluster.pod_create_calls
    if left_in_flight == "retirement_outlasts_the_pass":
        confirm = pod_deletes_wait_for_their_node(case, monkeypatch)
        passes = await end_resume.ensure_passes(case, database, limit=1)
        assert passes[-1].outcome == EnsureOutcome.PENDING
        # The retiring stage: B's creation handed to a deletion that has not
        # settled, the record still naming B. Not named: an ensure there
        # answers workspace_status_unavailable.
        workspace = await workspace_of(database, case)
        assert workspace["status"] == "retiring_process_zero"
        assert workspace["_runtime_incarnation"] == case.restore_pod_uid
        assert (await cleanup_of(database, case, case.restore_pod_uid))[
            "settled_at"
        ] is None
        assert case.cluster.objects["pod"].metadata.deletion_timestamp is not None
        assert await overdue_ids(database) == []
        confirm()
    else:
        hand_off_retryable_once(database, monkeypatch)
        passes = await end_resume.ensure_passes(case, database, limit=1)
        assert passes[-1].outcome != EnsureOutcome.READY
        (reservation,) = await restore_reservations(database, case.thread_id)
        assert reservation["cancel_requested_at"] is not None
        assert reservation["settled_at"] is None
        # Its lease lapses (an expiry stays after the reservation's creation,
        # a schema check).
        await database.execute(
            "UPDATE managed_repository_workspace_creation_reservations "
            "SET expires_at = created_at + interval '1 millisecond' WHERE id = $1",
            reservation["id"],
        )
    assert case.cluster.pod_create_calls == creates

    # The clean-up sweep (every tick, no switch) settles B's deletion.
    counts = await case.provisioner.reconcile_pending_workspace_cleanup_intents()
    assert counts["settled"] == 1
    assert "pod" not in case.cluster.objects
    assert_in_the_retired_stage(await workspace_of(database, case), case)

    # The retired stage is named, and one sweeper pass schedules its ensure.
    assert await overdue_ids(database) == [case.thread_id]
    background = background_drive.Background(database, case)
    await one_sweeper_pass(database, monkeypatch, background.schedule)
    assert background.scheduled == [case.thread_id]
    await background.finished()

    # That ensure finished the give-back and asked for the new Pod.
    assert case.cluster.pod_create_calls == creates + 1
    new_pod = case.cluster.objects["pod"].metadata.uid
    assert new_pod != case.restore_pod_uid
    workspace = await workspace_of(database, case)
    assert workspace["_runtime_incarnation"] == new_pod
    timeouts = workspace["restore_start_timeouts"]
    assert (
        timeouts["replaces_uid"],
        timeouts["count"],
        timeouts["last_runtime"],
        timeouts["last_reason"],
    ) == (case.pod_uid, 1, case.restore_pod_uid, "start_deadline")
    assert given_back_lines(caplog) == [
        (logging.WARNING, case.restore_pod_uid, "start_deadline")
    ]
    # Completed: not named any more.
    assert await overdue_ids(database) == []
    case.start()
    passes = await end_resume.ensure_passes(case, database, limit=5)
    assert passes[-1].outcome == EnsureOutcome.READY
    case.suspension._extract_snapshot.assert_awaited_once()


async def in_the_retired_stage(database, actor, monkeypatch):
    """B overdue; its retirement settled (by the give-back's pass or the
    clean-up sweep), then nothing finished the give-back."""
    case = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, case)
    assert await case.provisioner._retire_unstarted_restore_pod(
        WorkspaceOwner.session(case.thread_id), runtime_incarnation=case.restore_pod_uid
    )
    assert_in_the_retired_stage(await workspace_of(database, case), case)
    return case


@pytest.mark.asyncio
async def test_a_completed_give_back_is_not_named_by_the_sweeper(
    database, actor, monkeypatch
):
    case = await in_the_retired_stage(database, actor, monkeypatch)
    assert await overdue_ids(database) == [case.thread_id]

    # The give-back completes without a new Pod yet (the creation is reset
    # for A, not attempted): not named.
    assert (
        await case.provisioner.give_back_unstarted_stateless_restore(
            WorkspaceOwner.session(case.thread_id),
            generation=await generation_of(database, case),
            runtime_incarnation=None,
        )
        == "given_back"
    )
    assert_reset_for_the_released_pod(
        await workspace_of(database, case), case, await generation_of(database, case)
    )
    assert await overdue_ids(database) == []

    # The new Pod asked for and not Ready yet (a new reservation, open, within
    # its deadline): not named.
    passes = await end_resume.ensure_passes(case, database, limit=1)
    assert passes[-1].outcome == EnsureOutcome.PENDING
    assert case.cluster.objects["pod"].metadata.uid != case.restore_pod_uid
    assert await overdue_ids(database) == []


@pytest.mark.asyncio
async def test_no_session_is_named_by_both_restore_drives(database, actor, monkeypatch):
    published = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, published)
    retired = await in_the_retired_stage(database, actor, monkeypatch)
    # B given back, then the retry's Pod refused by the cluster, long ago.
    refused_retry = await restore_pod_published(database, actor, monkeypatch)
    await past_the_restore_start_deadline(database, refused_retry)
    refuse_every_create(refused_retry, monkeypatch)
    await end_resume.ensure_passes(refused_retry, database, limit=1)
    workspace = await workspace_of(database, refused_retry)
    assert workspace["restore_start_timeouts"]["count"] == 1
    assert workspace["_runtime_creation"]["attempted"] is True
    await refusals.age_refusal(database, refused_retry.thread_id, 600)

    overdue = await overdue_ids(database)
    refused_list = await background_drive.refused_ids(database)

    assert sorted(overdue) == sorted([published.thread_id, retired.thread_id])
    assert refused_list == [refused_retry.thread_id]
    assert set(overdue).isdisjoint(refused_list)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("permanent", "force"),
    [(False, True), (True, False), (True, True)],
    ids=["soft_end", "delete", "forced_delete"],
)
async def test_an_end_or_delete_in_the_retired_stage_waits_as_for_any_restore(
    database, actor, monkeypatch, permanent, force
):
    # End and permanent Delete run an ensure first: it finishes the give-back
    # and asks for the new Pod, and the request then answers as for any
    # restore in flight. Nothing strands the Session: once the new Pod is
    # Ready it is ended and deleted.
    case = await in_the_retired_stage(database, actor, monkeypatch)
    creates = case.cluster.pod_create_calls
    idle.with_ends_snapshot_service(case)
    idle_protocol.with_deletable_snapshots(case)

    with pytest.raises(HTTPException) as waiting:
        await idle.end_or_delete(database, case, permanent=permanent, force=force)

    assert (waiting.value.status_code, waiting.value.detail) == (503, NOT_READY)
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "created"
    workspace = metadata(thread)["workspace_container"]
    assert case.cluster.pod_create_calls == creates + 1
    new_pod = case.cluster.objects["pod"].metadata.uid
    assert workspace["_runtime_incarnation"] == new_pod != case.restore_pod_uid
    assert (
        workspace["restore_start_timeouts"]["count"],
        workspace["restore_start_timeouts"]["last_runtime"],
    ) == (1, case.restore_pod_uid)
    case.dependencies.snapshot_service.delete_snapshot.assert_not_awaited()

    case.start()
    passes = await end_resume.ensure_passes(case, database, limit=5)
    assert passes[-1].outcome == EnsureOutcome.READY
    assert case.cluster.pod_create_calls == creates + 1
    await end_then_delete(database, case, soft_end_first=not permanent)
