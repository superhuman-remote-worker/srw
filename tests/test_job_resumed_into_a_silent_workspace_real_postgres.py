"""A Job that is resumed while its workspace still does not answer is held again.

It was held because its workspace did not answer, and a person pressed Resume.
The server looks at the Pod before an agent gets the Job, and refuses. Neither
the worker's five tries nor the pinned lane's three rounds may end the Job, or
leave it with a reason that says nothing of the workspace: it is held again, and
the Pod with its files stays. The next Resume starts a new Pod if that one is
over by then. A clean-up that it leaves open ends in the lifecycle loop, also
where the chart lets no loop begin one.

Real PostgreSQL, the real claim bundle, agent client, worker driver, pinned
delivery, lease recovery, recovery arm and Resume. Only the Kubernetes API, the
SSH transport and the agent's own work are faked.
"""

from __future__ import annotations

import asyncio
import functools
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import httpx
import pytest
from fastapi import HTTPException
from fastapi.exception_handlers import http_exception_handler
from kubernetes.client.exceptions import ApiException

from agent.api import turn_executor
from agent.api.orchestrator_client import OrchestratorClient
from orchestrator.database.postgres import LEASE_RECOVERY_UNCHANGED_LIMIT
from orchestrator.services import (
    completion,
    container_provisioner,
    job_control_delivery,
    job_start_bundle,
    job_workspace_authority,
    job_workspace_runtime,
    unit_claim_bundle,
)
from orchestrator.services.job_completion_commands import accept_completion_command
from orchestrator.services.job_controls import (
    JOB_STATE_CONFLICT_DETAIL,
    JobControlOperations,
)
from shared.worker_queue import claim_worker_batch, release_worker_batch
from tests import test_job_end_during_wake_real_postgres as end_cases
from tests import test_silent_job_workspace_is_kept_real_postgres as silent
from tests import test_stateless_worker_runtime as worker_helpers
from tests import test_workspace_pull_failure_real_postgres as creator_cases
from tests import (
    test_workspace_report_after_automatic_cleanup_real_postgres as report_cases,
)
from tests.test_completion_finalizer_real_postgres import _claimed_runner
from tests.test_job_end_snapshot_hold_real_postgres import sweep_sees_only

pg_dsn = silent.pg_dsn
_schema_applied = silent._schema_applied
db = silent.db
no_pause_between_the_looks = silent.no_pause_between_the_looks
worker_runtime = worker_helpers.worker_runtime

current_job = silent.current_job

WORKER = "silent-workspace-worker"
TRIES = 5


def authority(db, w):
    return SimpleNamespace(
        store=db,
        logger=logging.getLogger(__name__),
        workspace_provisioner=w.provisioner,
        vm_mode=lambda: "external",
    )


async def held_job(db, monkeypatch, *, lane, volume=False):
    w = await silent.job_at_work(db, monkeypatch, lane=lane, volume=volume)
    w.pod = w.cluster.objects["pod"]
    await silent.held_and_kept(db, w, await silent.silent_report(db, w))
    return w


def stops_answering(w, monkeypatch, how):
    """What the cluster says of the Pod from now on. Undone by the answer."""
    if how == "not_ready":
        for status in w.pod.status.container_statuses:
            status.ready = False

        def answers_again():
            for status in w.pod.status.container_statuses:
                status.ready = True

        return answers_again
    read = w.cluster.read_namespaced_pod
    w.cluster.read_namespaced_pod = Mock(side_effect=ApiException(status=500))
    return functools.partial(setattr, w.cluster, "read_namespaced_pod", read)


def server(db, w, monkeypatch):
    """The real claim-bundle request of the real client. Its refusals."""
    monkeypatch.setenv("POD_NAME", WORKER)
    monkeypatch.setenv("POD_UID", str(uuid4()))
    refusals = []
    dependencies = SimpleNamespace(
        db=db,
        recovery_store=None,
        completion_commands_enabled=lambda: True,
        attest_stateless_claimant=AsyncMock(return_value=()),
        job_workspace_authority_dependencies=lambda: authority(db, w),
    )

    async def answer(request):
        try:
            await unit_claim_bundle.claim_bundle_for_unit(
                request.url.path.split("/")[-2],
                lease_token=int(request.url.params["lease_token"]),
                pod_name=request.url.params["pod_name"],
                pod_uid=request.url.params["pod_uid"],
                dependencies=dependencies,
            )
        except HTTPException as exc:
            refusals.append(exc)
            response = await http_exception_handler(request, exc)
            return httpx.Response(response.status_code, content=response.body)
        raise AssertionError("a bundle for a workspace that does not answer")

    client = OrchestratorClient("http://test", "127.0.0.1", 8000, "worker", "default")
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(answer))
    return client, refusals


async def worker_gives_up(db, w, monkeypatch, *, before_last=None):
    """The worker's tries, each with its own claim. The report of the last."""
    client, refusals = server(db, w, monkeypatch)

    async def release(_conn, **terms):
        return await release_worker_batch(db, **{**terms, "backoff_base_seconds": 0})

    for attempt in range(1, TRIES + 1):
        if attempt == TRIES and before_last is not None:
            await before_last()
        claim = await claim_worker_batch(
            db,
            pod_name=WORKER,
            affinity_grace_seconds=0,
            completion_commands_enabled=True,
        )
        assert claim is not None and claim.unit_id == w.job_id
        assert claim.unit.attempts_since_completion == attempt
        executor, _, reports, *_ = worker_helpers._install(monkeypatch, claim, {})
        monkeypatch.setattr(turn_executor, "release_worker_batch", release)
        reports.get_claim_bundle = client.get_claim_bundle
        await executor._serve_worker_claim(claim)
        assert reports.report_completion.await_count == (attempt == TRIES)
        reports.report_workspace_recovery.assert_not_awaited()
    assert [refusal.status_code for refusal in refusals] == [409] * TRIES
    return reports.report_completion.await_args.args[1]


async def settled(db, w, payload):
    """What the server makes of the worker's last report."""
    accepted = await accept_completion_command(
        db._pool,
        job_id=str(w.job_id),
        payload=payload,
        lease_token=await db.fetchval(
            "SELECT lease_token FROM run_queue WHERE unit_id=$1", w.job_id
        ),
        agent_id=None,
        client_report_id=str(uuid4()),
        requested_by="resumed-into-a-silent-workspace",
    )
    w.job = await current_job(db, w.job_id)
    assert completion.is_container_worker_workspace_exhaustion(
        w.job, payload["error"]
    ), completion.determine_job_status(w.job, payload)
    runner = await _claimed_runner(db, accepted.command_id)
    return await silent.recovered(db, w, runner, payload["error"])


async def held_again(db, w, *, source, status="ready"):
    held = await current_job(db, w.job_id)
    assert held["status"] == "paused"
    assert held["freeze_data"] is None
    assert held["assigned_agent_id"] is None
    assert held["context"]["_operator_pause_hold"]["source"] == source
    workspace = held["context"]["workspace_container"]
    assert workspace["status"] == status
    assert workspace["_runtime_incarnation"] == w.runtime
    return held


def kept(w):
    assert w.cluster.objects["pod"] is w.pod
    assert (w.cluster.pods_created, w.cluster.pod_deletes) == (1, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["not_ready", "no_answer"])
async def test_a_worker_that_never_gets_the_workspace_leaves_the_job_held(
    db, worker_runtime, monkeypatch, tmp_path, how
):
    # The worker's code for a VM's recovery must leave a container alone.
    monkeypatch.setenv("VM_WORKSPACE_RECOVERY_ENABLED", "true")
    w = await held_job(db, monkeypatch, lane="stateless")
    answers_again = stops_answering(w, monkeypatch, how)
    await silent.resume(db, tmp_path, w)

    outcome = await settled(db, w, await worker_gives_up(db, w, monkeypatch))

    assert outcome["held_for_resume"] is True
    held = await held_again(db, w, source="workspace_recovery_exhausted")
    assert "whether the workspace still runs is not known" in held["error_message"]
    kept(w)
    assert await report_cases._intents(db, w.job_id) == []

    answers_again()
    await silent.resume(db, tmp_path, w)
    await silent.claimed(db, w.job_id)
    job = await current_job(db, w.job_id)
    await silent.assert_it_runs(w, job["context"]["workspace_container"])
    kept(w)


@pytest.mark.asyncio
@pytest.mark.parametrize("retired_by_the_tick", [False, True])
async def test_a_workspace_that_ends_between_the_tries_is_made_again(
    db, worker_runtime, monkeypatch, tmp_path, retired_by_the_tick
):
    """It ended after Resume had looked, with or without a tick that notices."""
    w = await held_job(db, monkeypatch, lane="stateless")
    w.provisioner._workspace_cleanup_reconciliation_enabled = retired_by_the_tick
    stops_answering(w, monkeypatch, "not_ready")
    await silent.resume(db, tmp_path, w)

    async def ends():
        silent.ended(w.pod)
        if retired_by_the_tick:
            await silent.tick(db, w, status="processing")

    outcome = await settled(
        db, w, await worker_gives_up(db, w, monkeypatch, before_last=ends)
    )

    assert outcome["held_for_resume"] is True
    await held_again(
        db,
        w,
        source="workspace_recovery_exhausted",
        status="deleted" if retired_by_the_tick else "ready",
    )
    await silent.resume(db, tmp_path, w)
    workspace = await silent.dispatched(db, w, monkeypatch)
    await silent.assert_it_runs(w, workspace)
    assert workspace["_runtime_incarnation"] != w.runtime
    assert w.cluster.pods_created == 2


async def round_of_the_pinned_lane(db, w, deliver):
    """An agent claims the Job, the server refuses, and the claim runs out."""
    agent = await db.fetchval(
        "INSERT INTO agents(config_name,hostname,status) "
        "VALUES('worker_base',$1,'ready') RETURNING id",
        f"silent-workspace-{uuid4()}",
    )
    assert await db.claim_job_for_agent(str(w.job_id), str(agent))
    values = {
        name: MagicMock()
        for name in job_control_delivery.JobDeliveryDependencies.__dataclass_fields__
    }
    values.update(
        store=db,
        logger=logging.getLogger(__name__),
        completion_commands_enabled=lambda: True,
        redispatch_livelock_trip=job_start_bundle.redispatch_livelock_trip,
        get_container_context=job_workspace_runtime.get_container_context,
        prepare_job_workspace_runtime=functools.partial(
            job_workspace_authority.prepare_job_workspace_runtime,
            dependencies=authority(db, w),
        ),
        attest_pinned_k8s_job_workspace=functools.partial(
            job_workspace_authority.attest_pinned_k8s_job_workspace,
            dependencies=authority(db, w),
        ),
        http_client_factory=Mock(side_effect=AssertionError("no agent is asked")),
    )
    assert not await deliver(
        await current_job(db, w.job_id),
        {"id": str(agent), "pod_ip": "10.42.1.9"},
        dependencies=job_control_delivery.JobDeliveryDependencies(**values),
    )
    await db.execute(
        "UPDATE jobs SET lease_expires_at=now()-interval '1 second' "
        "WHERE id=$1 AND status='processing'",
        w.job_id,
    )
    await db.recover_expired_lease_jobs(completion_commands_enabled=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["not_ready", "no_answer"])
@pytest.mark.parametrize(
    "deliver",
    [
        job_control_delivery.dispatch_job_to_agent,
        job_control_delivery.resume_job_on_agent,
    ],
)
async def test_a_pinned_job_is_held_for_its_workspace_and_not_for_a_livelock(
    db, monkeypatch, tmp_path, how, deliver
):
    w = await held_job(db, monkeypatch, lane="pinned")
    answers_again = stops_answering(w, monkeypatch, how)

    for _ in range(2):
        await silent.resume(db, tmp_path, w)
        for number in range(1, LEASE_RECOVERY_UNCHANGED_LIMIT + 1):
            job = await current_job(db, w.job_id)
            # Until the last round it is tried again without a person.
            assert "_operator_pause_hold" not in job["context"], number
            await round_of_the_pinned_lane(db, w, deliver)
        held = await held_again(db, w, source="workspace_recovery_unavailable")
        assert "whether the workspace still runs is not known" in held["error_message"]
        assert job_start_bundle.redispatch_livelock_trip(held) is None
        kept(w)
    assert await report_cases._intents(db, w.job_id) == []

    answers_again()
    await silent.resume(db, tmp_path, w)
    workspace = await silent.dispatched(db, w, monkeypatch)
    await silent.assert_it_runs(w, workspace)
    kept(w)


async def refused_until_held(db, w, monkeypatch):
    """What becomes of a resumed Job whose workspace stays away, on its lane."""
    if w.lane == "stateless":
        await settled(db, w, await worker_gives_up(db, w, monkeypatch))
        return await held_again(db, w, source="workspace_recovery_exhausted")
    for _ in range(LEASE_RECOVERY_UNCHANGED_LIMIT):
        await round_of_the_pinned_lane(db, w, job_control_delivery.resume_job_on_agent)
    return await held_again(db, w, source="workspace_recovery_unavailable")


@pytest.mark.asyncio
@silent.LANES
@silent.VOLUME
@pytest.mark.parametrize("cleanup", [False, True], ids=["chart_default", "tick"])
async def test_an_administrator_deletes_a_pod_that_stays_silent(
    db, worker_runtime, monkeypatch, tmp_path, lane, volume, cleanup
):
    """The steps of docs/troubleshooting.md, "A Job is held because its
    workspace does not answer"."""
    w = await held_job(db, monkeypatch, lane=lane, volume=volume)
    w.provisioner._workspace_cleanup_reconciliation_enabled = cleanup
    claim = w.cluster.objects.get("pvc")
    stops_answering(w, monkeypatch, "not_ready")
    await silent.resume(db, tmp_path, w)
    await refused_until_held(db, w, monkeypatch)
    kept(w)

    w.cluster.delete_namespaced_pod(name=w.owner.pod_name)
    assert w.cluster.objects["pod"] is w.pod, "SRW's finalizer keeps it"
    if cleanup:
        await silent.tick(db, w)
    await silent.resume(db, tmp_path, w)

    workspace = await silent.dispatched(db, w, monkeypatch)
    await silent.assert_it_runs(w, workspace)
    assert workspace["_runtime_incarnation"] != w.runtime
    assert w.cluster.pods_created == 2
    assert w.cluster.objects.get("pvc") is claim


def a_process_runs_on(w):
    """The workspace's container has ended, a cloud folder's beside it has not.
    Returns what ends it too."""
    silent.ended(w.pod, phase="Running")
    sidecar = SimpleNamespace(
        name="srw-cloud-mount",
        state=SimpleNamespace(waiting=None, running=SimpleNamespace(), terminated=None),
    )
    w.pod.status.init_container_statuses = [sidecar]

    def ends():
        sidecar.state = w.pod.status.container_statuses[0].state

    return ends


async def resume_leaves_the_clean_up_open(db, monkeypatch, tmp_path, w, why):
    """The chart's default: only a Resume begins this clean-up. Its end is
    left to the lifecycle loop. Returns what must happen before that."""
    w.provisioner._workspace_cleanup_reconciliation_enabled = False
    sweep_sees_only(monkeypatch, db, w)
    if why == "a_process_runs":
        ends = a_process_runs_on(w)
        with pytest.raises(HTTPException) as refused:
            await silent.resume(db, tmp_path, w)
        assert refused.value.status_code == 409
        assert refused.value.detail["code"] == "workspace_cleanup_in_progress"
    else:
        # The orchestrator dies before the Pod goes, or before it is recorded.
        silent.ended(w.pod)
        ends = None
        target, step = {
            "cut_off_before_the_pod_goes": (
                w.provisioner,
                "delete_workspace_with_outcome",
            ),
            "cut_off_after_the_pod_went": (
                type(db),
                "settle_managed_repository_workspace_cleanup_intent",
            ),
        }[why]
        with monkeypatch.context() as dies:
            dies.setattr(target, step, AsyncMock(side_effect=ConnectionError("dies")))
            with pytest.raises((ConnectionError, HTTPException)):
                await silent.resume(db, tmp_path, w)
    assert ("pod" in w.cluster.objects) is (why != "cut_off_after_the_pod_went")
    await held_again(
        db,
        w,
        source="workspace_recovery_unavailable",
        status="retiring_process_zero",
    )
    (intent,) = await report_cases._intents(db, w.job_id)
    assert (intent["resource_policy"], intent["settled_at"]) == ("preserve", None)
    return ends


async def pass_of_the_lifecycle_loop(db, w):
    """What every tick does last, with the switch for new clean-ups off."""
    assert w.provisioner._workspace_cleanup_reconciliation_enabled is False
    (workspaces,) = report_cases._reconciler(db, w.provisioner).managers
    await workspaces.reap_orphans()
    (intent,) = await report_cases._intents(db, w.job_id)
    return intent


LEFT_OPEN = pytest.mark.parametrize(
    "why",
    ["a_process_runs", "cut_off_before_the_pod_goes", "cut_off_after_the_pod_went"],
)


@pytest.mark.asyncio
@silent.LANES
@LEFT_OPEN
async def test_a_job_queued_behind_an_open_clean_up_gets_its_new_workspace(
    db, monkeypatch, tmp_path, lane, why
):
    """The next Resume queues the Job, and the lifecycle loop finishes what
    the first began. Until then no agent and no second Pod."""
    w = await held_job(db, monkeypatch, lane=lane)
    ends = await resume_leaves_the_clean_up_open(db, monkeypatch, tmp_path, w, why)

    await silent.resume(db, tmp_path, w)
    if ends is not None:
        assert (await pass_of_the_lifecycle_loop(db, w))["settled_at"] is None
        ends()
    waiting = await silent.dispatcher_pass(db, w, monkeypatch)
    assert waiting["status"] != "processing"
    workspace = waiting["context"]["workspace_container"]
    assert workspace["status"] == "retiring_process_zero"
    assert w.cluster.pods_created == 1

    assert (await pass_of_the_lifecycle_loop(db, w))["result_kind"] == "settled"
    workspace = await silent.dispatched(db, w, monkeypatch)
    await silent.assert_it_runs(w, workspace)
    assert workspace["_runtime_incarnation"] != w.runtime
    assert w.cluster.pods_created == 2


async def controls_without_ssh(db, monkeypatch, w):
    no_ssh = AsyncMock(side_effect=AssertionError("nothing answers in there"))
    for name in ("quiesce_job_workspace", "retire_managed_repository_processes"):
        monkeypatch.setattr(container_provisioner, name, no_ssh)
    controls = await end_cases.end_controls(db, w, commands_on=True)
    controls.wait_for_stateless_cancel_settle = functools.partial(
        controls.wait_for_stateless_cancel_settle, timeout_seconds=0
    )
    return controls, no_ssh


@pytest.mark.asyncio
@silent.LANES
@pytest.mark.parametrize("cluster_answers", [True, False])
async def test_a_delete_after_the_cancel_does_not_wait_ten_minutes(
    db, monkeypatch, tmp_path, lane, cluster_answers
):
    """The lifecycle loop leaves the workspace of a cancelled Job alone for ten
    minutes. Delete finishes it itself, as soon as no process runs on it. Until
    then it says so, if the cluster shows it."""
    w = await held_job(db, monkeypatch, lane=lane)
    ends = await resume_leaves_the_clean_up_open(
        db, monkeypatch, tmp_path, w, "a_process_runs"
    )
    controls, no_ssh = await controls_without_ssh(db, monkeypatch, w)
    await end_cases.cancel(db, w, controls)

    with monkeypatch.context() as asked, pytest.raises(HTTPException) as refused:
        if not cluster_answers:
            no = AsyncMock(return_value=False)
            asked.setattr(w.provisioner, "workspace_still_runs", no, raising=False)
        await end_cases.delete(db, w, controls)
    assert refused.value.status_code == 503
    if cluster_answers:
        assert refused.value.detail["code"] == "job_workspace_still_running"
    else:
        assert refused.value.detail == "Workspace authority retirement is incomplete"

    ends()
    assert (await pass_of_the_lifecycle_loop(db, w))["settled_at"] is None
    assert (await end_cases.delete(db, w, controls))["status"] == "deleted"
    no_ssh.assert_not_awaited()
    assert await db.get_job(w.owner.id) is None
    assert w.cluster.objects == {}


@pytest.mark.asyncio
@silent.LANES
@LEFT_OPEN
async def test_a_job_with_an_open_clean_up_is_cancelled_and_deleted(
    db, monkeypatch, tmp_path, lane, why
):
    """Cancel makes the open clean-up the Job's last one. While a process runs
    on it stays open, and the lifecycle loop finishes it."""
    w = await held_job(db, monkeypatch, lane=lane)
    ends = await resume_leaves_the_clean_up_open(db, monkeypatch, tmp_path, w, why)
    controls, no_ssh = await controls_without_ssh(db, monkeypatch, w)

    with pytest.raises(HTTPException) as refused:
        await end_cases.delete(db, w, controls)
    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "job_workspace_kept"

    answer = await end_cases.cancel(db, w, controls)
    (intent,) = await report_cases._intents(db, w.job_id)
    assert intent["resource_policy"] == "terminal_reclaim"
    if ends is not None:
        assert intent["settled_at"] is None
        # The pinned lane says so. The other has cancelled the Job.
        pending = {"cleanup_pending": True} if lane == "pinned" else {}
        assert answer == {"status": "cancelled", **pending}
        assert (await pass_of_the_lifecycle_loop(db, w))["settled_at"] is None
        await end_cases.still_ending(db, w, controls)
        ends()
        await end_cases.past_the_snapshot_hold(db, w)
    assert (await pass_of_the_lifecycle_loop(db, w))["result_kind"] == "settled"

    ended = await current_job(db, w.job_id)
    assert ended["status"] == "cancelled"
    assert ended["context"]["workspace_container"]["status"] == "deleted"
    no_ssh.assert_not_awaited()
    assert (await end_cases.delete(db, w, controls))["status"] == "deleted"
    assert await db.get_job(w.owner.id) is None
    assert w.cluster.objects == {}


@pytest.mark.asyncio
@silent.LANES
@pytest.mark.parametrize("commands_on", [False, True])
@pytest.mark.parametrize(
    "meanwhile", ["cancelled", "queued", "starting", "resumed", "queued_and_cancelled"]
)
async def test_what_a_person_does_while_a_resume_cleans_up_stays(
    db, monkeypatch, tmp_path, lane, commands_on, meanwhile
):
    """The Resume reads the Job again right after that. It leaves a cancelled
    Job alone, and joins an earlier Resume, whose Job waits, gets its new
    workspace or is at work already."""
    w = await held_job(db, monkeypatch, lane=lane)
    w.provisioner._workspace_cleanup_reconciliation_enabled = False
    silent.ended(w.pod)
    controls = await end_cases.end_controls(db, w, commands_on=commands_on)
    resume = functools.partial(silent.resume, commands_on=commands_on)
    clean_up = w.provisioner.reconcile_workspace_cleanup_intent
    held = await current_job(db, w.job_id)

    async def then_a_person_acts(*args, **terms):
        outcome = await clean_up(*args, **terms)
        w.provisioner.reconcile_workspace_cleanup_intent = clean_up
        if meanwhile == "cancelled":
            answer = await end_cases.cancel(db, w, controls)
            assert answer == {"status": "cancelled"}
            return outcome
        await resume(db, tmp_path, w, job=held)
        if meanwhile == "starting":
            with monkeypatch.context() as its_pod:
                its_pod.setattr(silent, "started", AsyncMock())
                await silent.dispatcher_pass(db, w, monkeypatch)
        elif meanwhile == "resumed":
            await silent.dispatched(db, w, monkeypatch)
        elif meanwhile == "queued_and_cancelled":
            assert await end_cases.cancel(db, w, controls) == {"status": "cancelled"}
        return outcome

    w.provisioner.reconcile_workspace_cleanup_intent = then_a_person_acts
    if meanwhile in ("cancelled", "queued_and_cancelled"):
        with pytest.raises(HTTPException) as refused:
            await resume(db, tmp_path, w, job=held)
        assert refused.value.status_code == 409
        assert refused.value.detail == JOB_STATE_CONFLICT_DETAIL
    else:
        answer = await resume(db, tmp_path, w, job=held)
        assert "already lifted by a concurrent resume" in answer["message"]

    job = await current_job(db, w.job_id)
    assert (job["status"], w.cluster.pods_created) == {
        "cancelled": ("cancelled", 1),
        "queued": ("paused", 1),
        "starting": ("paused", 2),
        "resumed": ("processing", 2),
        "queued_and_cancelled": ("cancelled", 1),
    }[meanwhile]


@pytest.mark.asyncio
@silent.LANES
async def test_a_cancel_while_another_volume_is_looked_for_is_named(
    db, monkeypatch, tmp_path, lane
):
    """No clean-up is pending there, so the answer must not say so."""
    w = await held_job(db, monkeypatch, lane=lane)
    w.provisioner._workspace_cleanup_reconciliation_enabled = False
    silent.ended(w.pod)
    controls = await end_cases.end_controls(db, w, commands_on=False)
    look = JobControlOperations._refuse_beside_another_volume

    async def then_cancelled(self, *args):
        await look(self, *args)
        assert await end_cases.cancel(db, w, controls) == {"status": "cancelled"}

    monkeypatch.setattr(
        JobControlOperations, "_refuse_beside_another_volume", then_cancelled
    )
    with pytest.raises(HTTPException) as refused:
        await silent.resume(db, tmp_path, w, commands_on=False)
    assert refused.value.status_code == 409
    assert refused.value.detail == JOB_STATE_CONFLICT_DETAIL
    assert (await current_job(db, w.job_id))["status"] == "cancelled"


def on_another_replica(db, w, monkeypatch):
    other = creator_cases._provisioner(monkeypatch, db, w.cluster)
    for name in (
        "_pvc_enabled",
        "_trusted_pod_ssh_identity",
        "_workspace_cleanup_reconciliation_enabled",
    ):
        setattr(other, name, getattr(w.provisioner, name))
    return SimpleNamespace(**{**vars(w), "provisioner": other})


@pytest.mark.asyncio
@silent.LANES
@pytest.mark.parametrize("words", [False, True], ids=["same", "own_words"])
@pytest.mark.parametrize("open_already", [False, True], ids=["ready", "open"])
async def test_two_resumes_on_two_replicas_start_one_workspace(
    db, monkeypatch, tmp_path, lane, words, open_already
):
    """Both have read the held Job. One queues it. The other is told so, or is
    refused: always when its own text would be lost."""
    w = await held_job(db, monkeypatch, lane=lane)
    if open_already:
        await resume_leaves_the_clean_up_open(
            db, monkeypatch, tmp_path, w, "cut_off_before_the_pod_goes"
        )
    else:
        w.provisioner._workspace_cleanup_reconciliation_enabled = False
        silent.ended(w.pod)
        sweep_sees_only(monkeypatch, db, w)
    replicas = [w, on_another_replica(db, w, monkeypatch)]
    both_found_it_over = asyncio.Barrier(2)
    for replica in replicas:
        prepare = replica.provisioner.prepare_workspace_cleanup_intent

        async def together(*args, _prepare=prepare, _first=iter([True]), **terms):
            if next(_first, False):
                async with asyncio.timeout(20):
                    await both_found_it_over.wait()
            return await _prepare(*args, **terms)

        if not open_already:
            replica.provisioner.prepare_workspace_cleanup_intent = together
    job = await current_job(db, w.job_id)

    answers = await asyncio.gather(
        *(
            silent.resume(
                db,
                tmp_path,
                replica,
                job=dict(job),
                feedback=f"Go on with part {number}." if words else None,
            )
            for number, replica in enumerate(replicas)
        ),
        return_exceptions=True,
    )

    refused = [answer for answer in answers if isinstance(answer, HTTPException)]
    queued = [answer for answer in answers if isinstance(answer, dict)]
    assert len(refused) + len(queued) == 2, answers
    won = [a for a in queued if "by a concurrent resume" not in a["message"]]
    assert len(won) == 1, answers
    # Which of the answers the other one gets depends on how far the first is.
    assert not words or len(refused) == 1, answers
    for answer in refused:
        assert answer.status_code == 409
        assert answer.detail in (
            JOB_STATE_CONFLICT_DETAIL,
            "Job changed while it was being queued for resume",
            "job control is already in progress",
        )
    if open_already:
        await pass_of_the_lifecycle_loop(db, w)
    (intent,) = await report_cases._intents(db, w.job_id)
    assert intent["result_kind"] == "settled"
    assert w.cluster.pod_deletes == 1

    workspace = await silent.dispatched(db, w, monkeypatch)
    await silent.assert_it_runs(w, workspace)
    assert w.cluster.pods_created == 2


@pytest.mark.asyncio
@silent.LANES
@pytest.mark.parametrize("pod", ["gone", "replaced"])
async def test_resume_opens_no_clean_up_that_could_never_settle(
    db, worker_runtime, monkeypatch, tmp_path, lane, pod
):
    """Nobody can prove any more that the processes of the old Pod stopped."""
    w = await held_job(db, monkeypatch, lane=lane)
    if pod == "gone":
        del w.cluster.objects["pod"]
    else:
        w.pod.metadata.uid = str(uuid4())

    await silent.resume(db, tmp_path, w)

    if pod == "gone":
        await refused_until_held(db, w, monkeypatch)
    assert await report_cases._intents(db, w.job_id) == []
    assert (w.cluster.pods_created, w.cluster.pod_deletes) == (1, 0)
