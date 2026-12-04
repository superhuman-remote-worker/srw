"""A Job whose workspace fails its start-up check fails, then is cleaned up.

Real PostgreSQL with the full migration chain; only Kubernetes is faked, and
the fake follows what k3s v1.31 reported for a ``restartPolicy: Never`` Pod
whose first init container, ``canary-wait``, exited 1: phase ``Failed``,
``Initialized`` False, the workspace container never created, and the same
status after deletion while the finalizer holds the Pod. The Pod is exact
process zero, so the creation hands off to the Job's terminal cleanup, the
cleanup deletes it without SSH, and the finalizer is released.

With the start-up stage off (the chart default) the legacy wait fails the
Job's creation at once with the check's own words; with it on, the stage
records ``network_policy_unenforced`` and the Job shows it until cancelled.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from orchestrator.services import container_provisioner as provisioner_module
from orchestrator.services.workspace_lifecycle import (
    EnsureOutcome,
    WorkspaceOwner,
    ensure_workspace,
)
from orchestrator.services.workspace_startup_gate import MESSAGE_BY_REASON
from tests import _b09_control_seams as control_seams
from tests import test_workspace_pull_failure_real_postgres as fixtures

db = fixtures.db
pg_dsn = fixtures.pg_dsn
_schema_applied = fixtures._schema_applied

GATE = {
    "image": "ghcr.io/superhuman-remote-worker/srw-driver-shim@sha256:" + "a" * 64,
    "service": "srw-workspace-gate",
    "allow_port": 8090,
    "deny_port": 8091,
    "timeout_seconds": 60,
}
UNENFORCED = MESSAGE_BY_REASON["network_policy_unenforced"]


class UnenforcingCluster(fixtures.NeverPullingCluster):
    """A cluster that enforces no NetworkPolicy: every check exits 1."""

    def __init__(self):
        super().__init__()
        self.created_bodies: list[dict] = []

    def read_namespaced_service(self, *, name, **kwargs):
        if name == GATE["service"]:
            return SimpleNamespace(spec=SimpleNamespace(cluster_ip="10.43.7.9"))
        return super().read_namespaced_service(name=name, **kwargs)

    def create_namespaced_pod(self, *, body, **kwargs):
        self.created_bodies.append(body)
        pod = super().create_namespaced_pod(body=body, **kwargs)
        # Created and scheduled after its creation receipt, as in a cluster.
        scheduled = datetime.now(timezone.utc)
        pod.metadata.creation_timestamp = scheduled
        pod.spec.restart_policy = body["spec"]["restartPolicy"]
        pod.spec.node_name = "test-worker"
        pod.spec.containers = [
            SimpleNamespace(**item) for item in body["spec"]["containers"]
        ]
        pod.status.phase = "Failed"
        pod.status.reason = None
        pod.status.conditions = [
            SimpleNamespace(
                type="PodScheduled",
                status="True",
                reason=None,
                last_transition_time=scheduled,
            ),
            SimpleNamespace(
                type="Initialized",
                status="False",
                reason="ContainersNotInitialized",
                last_transition_time=scheduled,
            ),
            SimpleNamespace(
                type="Ready",
                status="False",
                reason="PodFailed",
                last_transition_time=scheduled,
            ),
        ]
        (workspace,) = pod.status.container_statuses
        workspace.ready = False
        workspace.started = False
        workspace.restart_count = 0
        workspace.container_id = None
        workspace.last_state = None
        workspace.state = SimpleNamespace(
            waiting=SimpleNamespace(reason="PodInitializing", message=None),
            running=None,
            terminated=None,
        )
        pod.status.init_container_statuses = [
            SimpleNamespace(
                name="canary-wait",
                ready=False,
                started=False,
                restart_count=0,
                container_id="containerd://canary-wait",
                last_state=None,
                state=SimpleNamespace(
                    waiting=None,
                    running=None,
                    terminated=SimpleNamespace(
                        exit_code=1,
                        reason="Error",
                        message=(
                            "srw-driver-shim: canary-wait: no 3 rounds in a row "
                            "with the allowed targets answering and the canaries "
                            "refused in 1m0s: the default deny is not enforced\n"
                        ),
                        finished_at=scheduled + timedelta(seconds=1),
                    ),
                ),
            )
        ]
        return pod

    def delete_namespaced_pod(self, *, name, body=None, **_):
        # Measured: nothing runs, so the kubelet has nothing to stop and the
        # status stays as it was; the finalizer holds the object.
        pod = self._read("pod", name)
        if fixtures._precondition(body) not in {None, pod.metadata.uid}:
            raise fixtures.ApiException(status=409, reason="Conflict")
        self.pod_deletes += 1
        pod.metadata.deletion_timestamp = datetime.now(timezone.utc)
        if not pod.metadata.finalizers:
            del self.objects["pod"]


def _gated_provisioner(monkeypatch, db, cluster):
    monkeypatch.setenv("WORKSPACE_STARTUP_GATE", json.dumps(GATE))
    p = fixtures._provisioner(monkeypatch, db, cluster)
    p.attest_workspace_runtime = AsyncMock(
        side_effect=AssertionError("a Pod stopped in its check has no SSH endpoint")
    )
    p._retire_managed_repository_agents = AsyncMock(
        side_effect=AssertionError("a Pod stopped in its check needs no retirement")
    )
    return p


async def _reservation(db, job):
    return await db.fetchrow(
        "SELECT phase, settled_at, startup_protocol_version, startup_state, "
        "startup_reason_code, startup_exit_code, startup_network_verified_at, "
        "cancel_requested_at, runtime_incarnation "
        "FROM managed_repository_workspace_creation_reservations "
        "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container'",
        job,
    )


async def _clean_up_and_delete(db, monkeypatch, p, cluster, job, runtime_uid):
    assert await p.reconcile_pending_workspace_creation_reservations(limit=25) == {
        "handed_off": 1,
        "aborted": 0,
        "retryable": 0,
    }
    assert await fixtures._open_authority(db, job) == {"reservations": 0, "intents": 1}
    counts = await p.reconcile_pending_workspace_cleanup_intents(limit=25)
    assert counts["settled"] == 1
    # Deleted with its UID precondition, then released by the finalizer's
    # own process-zero proof on the unchanged status.
    assert cluster.pod_deletes == 1
    assert "pod" not in cluster.objects
    p.attest_workspace_runtime.assert_not_awaited()
    p._retire_managed_repository_agents.assert_not_awaited()
    assert (await fixtures._workspace(db, job))["status"] == "deleted"
    assert await fixtures._open_authority(db, job) == {"reservations": 0, "intents": 0}
    assert (
        await db.fetchval(
            "SELECT count(*) FROM managed_repository_process_zero_receipts "
            "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container' "
            "AND provisioner='k8s' AND runtime_incarnation=$2",
            job,
            runtime_uid,
        )
        == 1
    )
    monkeypatch.setattr(provisioner_module, "container_provisioner", p)
    import orchestrator.main as main

    monkeypatch.setattr(main.app.state.resources, "postgres_db", db)
    assert await control_seams.archive_and_cleanup_workspace(str(job)) == []
    async with db.acquire() as conn:
        await conn.execute("DELETE FROM jobs WHERE id=$1", job)
        assert await conn.fetchval("SELECT count(*) FROM jobs WHERE id=$1", job) == 0


@pytest.mark.asyncio
async def test_a_job_whose_check_failed_fails_and_is_cleaned_up_without_ssh(
    db, monkeypatch
):
    monkeypatch.delenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", raising=False)
    job = await fixtures._job(db)
    cluster = UnenforcingCluster()
    p = _gated_provisioner(monkeypatch, db, cluster)

    # The dispatcher's ensure: a real create and the real legacy wait.
    result = await ensure_workspace(
        WorkspaceOwner.job(str(job)),
        provisioner=p,
        suspension=SimpleNamespace(),
        current_status=None,
        fail_on_exited_container=True,
    )
    assert result.outcome is EnsureOutcome.FAILED

    (body,) = cluster.created_bodies
    assert [item["name"] for item in body["spec"]["initContainers"]] == ["canary-wait"]
    assert body["spec"]["initContainers"][0]["args"][1:5] == [
        "--allow",
        "10.43.7.9:8090",
        "--deny",
        "10.43.7.9:8091",
    ]
    workspace = await fixtures._workspace(db, job)
    runtime_uid = cluster.objects["pod"].metadata.uid
    assert workspace["error"] == UNENFORCED
    assert workspace["_runtime_incarnation"] == runtime_uid
    receipt = await _reservation(db, job)
    assert (receipt["phase"], receipt["settled_at"]) == ("runtime_bound", None)
    assert receipt["startup_network_verified_at"] is None

    # The dispatcher fails the Job with the recorded error; its terminal
    # transition cancels the creation and opens the cleanup intent.
    await fixtures._fail_like_the_dispatcher(db, job)
    assert await fixtures._open_authority(db, job) == {"reservations": 1, "intents": 1}

    await _clean_up_and_delete(db, monkeypatch, p, cluster, job, runtime_uid)


@pytest.mark.asyncio
async def test_the_stage_shows_the_failed_check_and_a_cancel_cleans_up(db, monkeypatch):
    monkeypatch.setenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", "true")
    job = await fixtures._job(db)
    cluster = UnenforcingCluster()
    p = _gated_provisioner(monkeypatch, db, cluster)

    assert await p.create_workspace(WorkspaceOwner.job(str(job))) is True

    receipt = await _reservation(db, job)
    assert (
        receipt["startup_protocol_version"],
        receipt["startup_state"],
        receipt["startup_reason_code"],
        receipt["startup_exit_code"],
    ) == (1, "attention", "network_policy_unenforced", None)
    view = (await db.container_workspace_creation_views("job", [str(job)]))[job]
    assert (view["state"], view["reason_code"], view["exit_code"]) == (
        "attention",
        "network_policy_unenforced",
        None,
    )
    assert await db.container_workspace_network_checks("job", [str(job)]) == {}

    runtime_uid = cluster.objects["pod"].metadata.uid
    assert await db.cancel_job(str(job))
    await _clean_up_and_delete(db, monkeypatch, p, cluster, job, runtime_uid)
