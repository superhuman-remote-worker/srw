"""A Job whose workspace does not answer keeps it until its end is proven.

An agent reports its workspace as unavailable, and the SSH port does not answer
the orchestrator either. That is no proof: a node or network that stalls looks
the same, and without a volume the home folder is deleted with the Pod. So the
Job is held for a Resume and nothing is deleted, unless the cluster says that
the workspace is over.

Real PostgreSQL with the full migration chain, the real creator, recovery arm,
Resume, lifecycle tick and dispatcher, on both lanes; only the Kubernetes API
and the SSH transport are faked.
"""

from __future__ import annotations

import dataclasses
import functools
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from kubernetes.client.exceptions import ApiException

from orchestrator.services import (
    completion,
    container_provisioner,
    job_workspace_runtime,
)
from orchestrator.services.completion_finalizer import CompletionFinalizer
from orchestrator.services.job_controls import (
    JobControlOperations,
    JobResumeRequest,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from shared.worker_queue import claim_worker_batch
from shared.workspace_disk import workspace_kept_clause
from tests import test_b11_job_dispatcher as dispatch_tests
from tests import test_container_recovery_retention_real_postgres as retention
from tests import test_workspace_pull_failure_real_postgres as creator_cases
from tests import (
    test_workspace_report_after_automatic_cleanup_real_postgres as report_cases,
)
from tests.test_active_workspace_creator_cancel_real_postgres import _make_ready
from tests.test_job_workspace_wake_real_postgres import (
    dispatcher_for,
    ready_published_by_the_startup_observer,
)

pg_dsn = retention.pg_dsn
_schema_applied = retention._schema_applied
db = retention.db

current_job = retention.current_job

LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])
VOLUME = pytest.mark.parametrize("volume", [False, True], ids=["no_volume", "volume"])


class RunningCluster(creator_cases.NeverPullingCluster):
    """One owner's objects; a created Pod runs and is Ready at once."""

    def __init__(self, monkeypatch):
        super().__init__()
        self.resources = self.objects
        self.monkeypatch = monkeypatch
        self.pods_created = 0

    def create_namespaced_pod(self, **kwargs):
        pod = super().create_namespaced_pod(**kwargs)
        _make_ready(self, self.monkeypatch)
        self.pods_created += 1
        return pod

    def list_namespaced_pod(self, **_):
        return SimpleNamespace(items=[p for p in [self.objects.get("pod")] if p])

    def list_namespaced_persistent_volume_claim(self, **_):
        return SimpleNamespace(items=[c for c in [self.objects.get("pvc")] if c])

    async def identity(self, *_, **__):
        """What the control plane says of the Pod: backing, host key, UID."""
        pod, claim = self.objects["pod"], self.objects.get("pvc")
        kind, backing = ("pvc", claim) if claim else ("pod", pod)
        return (
            f"k8s-{kind}:agent-workspaces:{backing.metadata.uid}",
            f"SHA256:{'a' * 43}",
            pod.metadata.uid,
        )


def ended(pod, *, phase="Failed"):
    """The workspace container of this Pod has stopped, as its kubelet says."""
    pod.status.phase = phase
    for status in pod.status.container_statuses:
        status.ready = False
        status.state = SimpleNamespace(
            waiting=None,
            running=None,
            terminated=SimpleNamespace(
                exit_code=255, reason="Error", started_at=None, finished_at=None
            ),
        )


@pytest.fixture(autouse=True)
def no_pause_between_the_looks(monkeypatch):
    monkeypatch.setattr(completion, "WORKSPACE_END_LOOK_PAUSES_S", (0, 0, 0))
    # Read when the provisioner is built: the lifecycle tick settles cleanups.
    monkeypatch.setenv("WORKSPACE_CLEANUP_RECONCILIATION_ENABLED", "true")
    # With it the creator records what the home folder is on.
    monkeypatch.setenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", "true")


async def job_at_work(db, monkeypatch, *, lane, volume):
    """A Job at work in a workspace that the real creator made."""
    await report_cases._drain_queue(db)
    job_id = await creator_cases._job(db)
    await db.execute(
        "UPDATE jobs SET execution_lane=$2, "
        'config_override=\'{"workspace":{"backend":"sandbox"}}\' WHERE id=$1',
        job_id,
        lane,
    )
    cluster = RunningCluster(monkeypatch)
    provisioner = creator_cases._provisioner(monkeypatch, db, cluster)
    provisioner._pvc_enabled = volume
    provisioner._trusted_pod_ssh_identity = cluster.identity
    monkeypatch.setattr(
        container_provisioner,
        "wait_for_agent_ssh",
        AsyncMock(return_value=(True, 1, None)),
    )
    owner = WorkspaceOwner.job(str(job_id))
    w = SimpleNamespace(
        job_id=job_id, lane=lane, owner=owner, cluster=cluster, provisioner=provisioner
    )
    assert await provisioner.create_workspace(owner)
    await started(db, w)
    if lane == "stateless":
        admitted, _ = await db.admit_stateless_worker_job(
            str(job_id), fair_key=None, priority=5, completion_commands_enabled=True
        )
        assert admitted
        await claimed(db, job_id)
    else:
        agent = await db.fetchval(
            "INSERT INTO agents(config_name,hostname,status) "
            "VALUES('worker_base',$1,'ready') RETURNING id",
            f"silent-workspace-{uuid4()}",
        )
        assert await db.claim_job_for_agent(str(job_id), str(agent))
    job = await current_job(db, job_id)
    assert job["status"] == "processing"
    workspace = job["context"]["workspace_container"]
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == cluster.objects["pod"].metadata.uid
    w.runtime = workspace["_runtime_incarnation"]
    return w


async def started(db, w):
    """A Pod that is being made reports itself Ready, and that is recorded."""
    job = await current_job(db, w.job_id)
    if job["context"]["workspace_container"]["status"] == "creating":
        uid = w.cluster.objects["pod"].metadata.uid
        assert await ready_published_by_the_startup_observer(db, w, uid)


async def claimed(db, job_id):
    claim = await claim_worker_batch(
        db,
        pod_name="silent-workspace-worker",
        affinity_grace_seconds=0,
        completion_commands_enabled=True,
    )
    assert claim is not None and claim.unit_id == job_id


async def silent_report(db, w):
    """The agent's accepted report, and the recovery arm; the port is silent."""
    w.job = await current_job(db, w.job_id)
    accept = (
        report_cases._accept_report(db, w.job_id)
        if w.lane == "stateless"
        else retention.accepted_recovery(db, w.job)
    )
    return await recovered(db, w, await accept, report_cases.REPORT)


async def recovered(db, w, runner, error):
    """The recovery arm of an accepted report, and its end."""
    workspace = w.job["context"]["workspace_container"]
    outcome = await completion.handle_pod_workspace_recovery(
        w.job,
        str(w.job_id),
        error,
        db=db,
        delete_workspace=AsyncMock(side_effect=AssertionError("untyped deletion")),
        cleanup_service=w.provisioner,
        trigger_dispatch=Mock(side_effect=AssertionError("no automatic replay")),
        probe=AsyncMock(return_value=False),
        workspace_has_ended=lambda: w.provisioner.workspace_has_ended(
            w.owner, workspace
        ),
        completion_command_id=runner.command_id,
        completion_finalizing_by=runner.owner,
    )
    await CompletionFinalizer(db)._finish(runner.command_id, runner.owner, outcome)
    return outcome


async def held_and_kept(db, w, outcome):
    """The Job waits for a person, and nothing of its workspace was touched."""
    assert outcome["held_for_resume"] is True
    assert outcome["cleanup_pending"] is False
    held = await current_job(db, w.job_id)
    assert held["status"] == "paused"
    hold = held["context"]["_operator_pause_hold"]
    assert hold["source"] == "workspace_recovery_unavailable"
    assert hold["attention"]["reason"] == "interrupted_command_outcome_unknown"
    workspace = held["context"]["workspace_container"]
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == w.runtime
    assert "recovery_cleanup" not in workspace
    assert await report_cases._intents(db, w.job_id) == []
    assert w.cluster.pod_deletes == 0
    return held


async def resume(db, tmp_path, w, *, job=None, feedback=None, commands_on=True):
    """A person's Resume, with the deployment's test of a missing workspace.
    ``job``: the row as this request has read it, if not just now."""
    base = report_cases._job_controls(
        db, tmp_path, w.provisioner, commands_on=commands_on
    )
    operations = JobControlOperations(
        dataclasses.replace(
            base.dependencies,
            resume_missing_workspace=functools.partial(
                job_workspace_runtime.resume_missing_workspace,
                dependencies=SimpleNamespace(vm_mode=lambda: "external"),
            ),
            workspace_context_keys=job_workspace_runtime.WORKSPACE_CONTEXT_KEYS,
            container_provisioner=w.provisioner,
        )
    )
    answer = await operations.resume_job_internal(
        w.owner.id,
        user={"id": str(uuid4())},
        job=job or await current_job(db, w.job_id),
        request=JobResumeRequest(feedback=feedback),
    )
    assert answer["status"] == "queued"
    operations.dependencies.resume_job_on_agent.assert_not_awaited()
    queued = await current_job(db, w.job_id)
    assert "_operator_pause_hold" not in queued["context"]
    return answer


async def dispatcher_pass(db, w, monkeypatch):
    """One pass of the real dispatcher on the Job's lane. The Job after it."""
    monkeypatch.setattr(w.provisioner, "_in_cluster", True)
    suspension = AsyncMock(side_effect=AssertionError("nothing sleeps here"))
    dispatcher = await dispatcher_for(db, w, suspension, monkeypatch)
    deps = dispatcher.deps
    if w.lane == "stateless":
        deps = dataclasses.replace(
            deps, auto_assign_enabled=False, stateless_worker_enabled=True
        )
    try:
        await dispatch_tests.dispatch_pending_jobs(dependencies=deps)
    finally:
        await deps.state.drain()
    await started(db, w)
    job = await current_job(db, w.job_id)
    if job["status"] == "processing":
        assert str(job["assigned_agent_id"]) == dispatcher.agent_id
    return job


async def dispatched(db, w, monkeypatch):
    """Passes of the dispatcher, until the Job is at work again on its lane.
    The workspace it was given."""
    # A pass makes the Pod, a later one hands the Job over.
    for _ in range(3):
        job = await dispatcher_pass(db, w, monkeypatch)
        if job["status"] == "processing":
            break
    if w.lane == "stateless":
        await claimed(db, w.job_id)
        job = await current_job(db, w.job_id)
    assert job["status"] == "processing", job["error_message"]
    return job["context"]["workspace_container"]


async def assert_it_runs(w, workspace):
    """What the agent was given is the Pod that runs."""
    attested = await w.provisioner.attest_workspace_runtime(w.owner)
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == attested.runtime_incarnation
    assert attested.runtime_incarnation == w.cluster.objects["pod"].metadata.uid


@pytest.mark.asyncio
@LANES
@VOLUME
async def test_a_silent_workspace_goes_on_in_the_same_pod_after_resume(
    db, monkeypatch, tmp_path, lane, volume
):
    """The node or the network stalled for a moment. The home folder is where
    it was: in the same Pod, which nobody deleted or made again."""
    w = await job_at_work(db, monkeypatch, lane=lane, volume=volume)
    pod, claim = w.cluster.objects["pod"], w.cluster.objects.get("pvc")

    outcome = await silent_report(db, w)

    held = await held_and_kept(db, w, outcome)
    attention = held["context"]["_operator_pause_hold"]["attention"]
    assert attention["runtime_replaced"] is None
    assert attention["volume_kept"] is volume
    text = workspace_kept_clause(runtime_replaced=None, volume_kept=volume)
    assert outcome["actions"][0].endswith(text)
    assert ("are kept" in text.replace("saved progress is kept", "")) is volume

    await resume(db, tmp_path, w)
    workspace = await dispatched(db, w, monkeypatch)

    await assert_it_runs(w, workspace)
    assert workspace["_runtime_incarnation"] == w.runtime
    assert w.cluster.objects["pod"] is pod and w.cluster.objects.get("pvc") is claim
    assert (w.cluster.pods_created, w.cluster.pod_deletes) == (1, 0)
    assert await report_cases._intents(db, w.job_id) == []


async def tick(db, w, *, status="paused"):
    """The lifecycle tick takes a Pod that is over away and settles it.
    ``status``: the Job's, which the tick leaves alone."""
    stats = await report_cases._reconciler(db, w.provisioner).tick()
    assert stats["workspace"]["unhealthy"] == 1
    assert "pod" not in w.cluster.objects
    held = await current_job(db, w.job_id)
    assert held["status"] == status
    assert held["context"]["workspace_container"]["status"] == "deleted"


@pytest.mark.asyncio
@LANES
@VOLUME
@pytest.mark.parametrize("later", ["stopped", "deleted_from_outside"])
async def test_a_silent_workspace_that_ends_later_is_made_again_after_resume(
    db, monkeypatch, tmp_path, lane, volume, later
):
    """Held on "not known", and then the Pod turns out to be over. The
    lifecycle tick retires it, and Resume starts a new one."""
    w = await job_at_work(db, monkeypatch, lane=lane, volume=volume)
    claim = w.cluster.objects.get("pvc")
    await held_and_kept(db, w, await silent_report(db, w))
    if later == "stopped":
        ended(w.cluster.objects["pod"])
    else:
        # `kubectl delete`: SRW's finalizer keeps the object until it settled.
        w.cluster.delete_namespaced_pod(name=w.owner.pod_name)
    await tick(db, w)

    await resume(db, tmp_path, w)
    workspace = await dispatched(db, w, monkeypatch)

    await assert_it_runs(w, workspace)
    assert workspace["_runtime_incarnation"] != w.runtime
    assert w.cluster.pods_created == 2
    assert w.cluster.objects.get("pvc") is claim


@pytest.mark.asyncio
@LANES
@VOLUME
@pytest.mark.parametrize("later", ["stopped", "deleted_from_outside"])
async def test_resume_itself_finds_that_the_workspace_is_over(
    db, monkeypatch, tmp_path, lane, volume, later
):
    """Without automatic clean-up, which is off in the chart, no tick retires a
    Pod that ended after the hold. Resume looks again and starts a new one."""
    w = await job_at_work(db, monkeypatch, lane=lane, volume=volume)
    w.provisioner._workspace_cleanup_reconciliation_enabled = False
    claim = w.cluster.objects.get("pvc")
    await held_and_kept(db, w, await silent_report(db, w))
    if later == "stopped":
        ended(w.cluster.objects["pod"])
    else:
        w.cluster.delete_namespaced_pod(name=w.owner.pod_name)

    await resume(db, tmp_path, w)
    workspace = await dispatched(db, w, monkeypatch)

    await assert_it_runs(w, workspace)
    assert workspace["_runtime_incarnation"] != w.runtime
    assert w.cluster.pods_created == 2
    assert w.cluster.objects.get("pvc") is claim
    (intent,) = await report_cases._intents(db, w.job_id)
    assert (intent["resource_policy"], intent["runtime"]) == ("preserve", w.runtime)
    assert intent["result_kind"] == "settled"


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize(
    "proof", ["stopped", "container_ended_beside_a_sidecar", "gone", "replaced"]
)
async def test_a_workspace_that_is_proven_over_is_cleaned_up_as_before(
    db, monkeypatch, lane, proof
):
    w = await job_at_work(db, monkeypatch, lane=lane, volume=False)
    pod = w.cluster.objects["pod"]
    if proof == "stopped":
        ended(pod)
    elif proof == "container_ended_beside_a_sidecar":
        ended(pod, phase="Running")
        pod.status.init_container_statuses = [
            SimpleNamespace(
                name="srw-cloud-mount",
                state=SimpleNamespace(
                    waiting=None, running=SimpleNamespace(), terminated=None
                ),
            )
        ]
    elif proof == "gone":
        del w.cluster.objects["pod"]
    else:
        pod.metadata.uid = str(uuid4())

    if proof == "stopped":
        outcome = await silent_report(db, w)
        assert outcome["held_for_resume"] is True
        assert "pod" not in w.cluster.objects
    else:
        # Admitted and held; the cleanup waits, as before, until all processes
        # of this exact Pod are proven to have stopped.
        with pytest.raises(RuntimeError, match="cleanup is pending"):
            await silent_report(db, w)

    held = await current_job(db, w.job_id)
    assert held["status"] == "paused"
    hold = held["context"]["_operator_pause_hold"]
    assert hold["attention"]["runtime_replaced"] is True
    assert "recovery_cleanup" in held["context"]["workspace_container"]
    (intent,) = await report_cases._intents(db, w.job_id)
    assert (intent["resource_policy"], intent["runtime"]) == ("preserve", w.runtime)
    if proof == "replaced":
        # Another Pod under the name is never this cleanup's to delete.
        assert w.cluster.objects["pod"] is pod and w.cluster.pod_deletes == 0


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize(
    "answer", ["timeout", "server_error", "not_ready", "other_namespace"]
)
async def test_what_proves_nothing_deletes_nothing(db, monkeypatch, lane, answer):
    w = await job_at_work(db, monkeypatch, lane=lane, volume=False)
    pod = w.cluster.objects["pod"]
    if answer == "not_ready":
        for status in pod.status.container_statuses:
            status.ready = False
    elif answer == "other_namespace":
        # Nobody by that name here: that says nothing about the Job's Pod.
        monkeypatch.setattr(w.provisioner, "_namespace", "another-namespace")
        monkeypatch.delitem(w.cluster.objects, "pod")
    else:
        error = TimeoutError() if answer == "timeout" else ApiException(status=500)
        w.cluster.read_namespaced_pod = Mock(side_effect=error)

    await held_and_kept(db, w, await silent_report(db, w))
