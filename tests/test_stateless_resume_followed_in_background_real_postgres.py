"""The start of a resumed Session on a volume, when nobody writes to it.

A start that nobody looked at in time can be ended, whatever the Session went
through before.

Only the SSH-bearing stages, the snapshot store and the cluster are fakes; End,
Resume and the start run their production code.
"""

import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.workspace_lifecycle import EnsureOutcome
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_workspace_continuation_real_postgres as continuation

actor = continuation.actor
database = continuation.database
postgres_url = continuation.postgres_url
metadata = continuation.metadata


def pod_condition(kind, *, at=None, status="True"):
    return SimpleNamespace(
        type=kind, status=status, last_transition_time=at or datetime.now(timezone.utc)
    )


@pytest.fixture
def startup_tracking(monkeypatch):
    """The startup tracking of the chart's default, and Pods that say when
    they were scheduled and Ready."""
    monkeypatch.setenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", "true")
    cluster = continuation.DelayedWorkspaceCluster
    create, become_ready = cluster.create_namespaced_pod, cluster.become_ready

    def scheduled(self, *, body, **kwargs):
        pod = create(self, body=body, **kwargs)
        if getattr(self, "full", False):
            pod.spec.node_name = None
            pod.status.conditions = [pod_condition("PodScheduled", status="False")]
        else:
            pod.spec.node_name = "node8"
            pod.status.conditions = [pod_condition("PodScheduled")]
        return pod

    def ready(self):
        become_ready(self)
        self.objects["pod"].status.conditions.append(pod_condition("Ready"))

    monkeypatch.setattr(cluster, "create_namespaced_pod", scheduled)
    monkeypatch.setattr(cluster, "become_ready", ready)


async def second_life(database, actor, monkeypatch):
    """Ended and resumed once: an earlier creation made its volume."""
    case = await end_resume.ready_session(
        database, actor, monkeypatch, pvc_enabled=True
    )
    assert await end_resume.end(case, database) == {"status": "ended"}
    await end_resume.resume_until_ready(case, database, actor)
    return case


BEFORE = [second_life]


async def last_creation(database, case):
    return await database.fetchrow(
        "SELECT * FROM managed_repository_workspace_creation_reservations "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid "
        "ORDER BY reservation_generation DESC LIMIT 1",
        case.thread_id,
    )


async def ensure_once(case, database):
    return await ensure_session_workspace(
        case.thread_id,
        db=database,
        provisioner=case.provisioner,
        suspension=case.suspension,
    )


async def ended_and_resumed(case, database, actor, monkeypatch):
    """End and Resume; the one start that Resume schedules made the Pod, and
    the Pod still waits for its node."""
    assert await end_resume.end(case, database) == {"status": "ended"}
    case.cluster.full = True
    monkeypatch.setattr(
        case.provisioner,
        "_wait_for_ready",
        type(case.provisioner)._wait_for_ready.__get__(case.provisioner),
    )
    assert await initial.resume_case(database, case, actor)
    started = await ensure_once(case, database)
    assert started.outcome != EnsureOutcome.READY
    creation = await last_creation(database, case)
    assert (creation["phase"], creation["startup_protocol_version"]) == (
        "runtime_bound",
        1,
    )
    assert str(creation["pvc_uid"]) == case.pvc_uid


def the_pod_became_ready(case):
    case.cluster.full = False
    case.cluster.become_ready()
    pod = case.cluster.objects["pod"]
    now = datetime.now(timezone.utc)
    pod.spec.node_name = "node8"
    pod.status.conditions = [
        pod_condition("PodScheduled", at=now),
        pod_condition("Ready", at=now),
    ]


async def ssh_deadline_missed(case, database):
    """Nobody looked at the Ready Pod within its time for SSH (here 0.1 s)."""
    case.provisioner._ssh_auth_ready_timeout = 0.1
    the_pod_became_ready(case)
    await asyncio.sleep(0.2)
    await ensure_once(case, database)
    case.provisioner._ssh_auth_ready_timeout = 30.0
    creation = await last_creation(database, case)
    assert (creation["startup_state"], creation["startup_reason_code"]) == (
        "attention",
        "ssh_deadline",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", [False, True], ids=["end", "delete"])
@pytest.mark.parametrize("before", BEFORE)
async def test_a_start_that_missed_its_ssh_deadline_can_be_ended(
    database, actor, monkeypatch, startup_tracking, before, permanent
):
    case = await before(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    await ssh_deadline_missed(case, database)

    assert await end_resume.end(case, database) == {"status": "ended"}

    assert "pod" not in case.cluster.objects
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    if permanent:
        assert await end_resume.delete(case, database) == {"status": "deleted"}
        assert case.cluster.objects == {}
        assert await database.get_thread(case.thread_id) is None
        return
    # The next start is an ordinary one.
    monkeypatch.setattr(
        case.provisioner, "_wait_for_ready", ready_on_wait(case, case.provisioner)
    )
    await end_resume.resume_until_ready(case, database, actor)
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid


def ready_on_wait(case, provisioner):
    wait_for_ready = type(provisioner)._wait_for_ready.__get__(provisioner)

    async def wait(*args, **kwargs):
        case.cluster.become_ready()
        return await wait_for_ready(*args, **kwargs)

    return wait


@pytest.mark.asyncio
async def test_the_end_after_a_missed_deadline_refuses_the_claim_of_another(
    database, actor, monkeypatch, startup_tracking
):
    case = await second_life(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    await ssh_deadline_missed(case, database)
    claim = case.cluster.objects["pvc"].metadata
    claim.uid, own = str(uuid4()), claim.uid

    with pytest.raises(HTTPException) as refused:
        await end_resume.end(case, database)

    assert refused.value.status_code == 503
    assert "pod" in case.cluster.objects
    claim.uid = own
    assert await end_resume.end(case, database) == {"status": "ended"}
