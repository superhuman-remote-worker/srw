"""A resumed Session on a volume starts although nobody writes to it.

After End and Resume only the background follows the new Pod to Ready. It does
so whatever the Session went through before that End: an earlier End and
Resume, a Pod that was replaced, a sleep, a start that missed its deadline. A
start that nobody looked at in time can be ended.

Only the SSH-bearing stages, the snapshot store and the cluster are fakes; End,
Resume, the start and its background runner run their production code.
"""

import asyncio
from datetime import datetime, timezone
from functools import partial
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services.session_creation_continuation import (
    SessionCreationContinuationRunner,
)
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.workspace_lifecycle import EnsureOutcome
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_idle_release_real_postgres as idle
from tests import test_stateless_workspace_continuation_real_postgres as continuation
from tests.test_workspace_pull_failure_real_postgres import NeverPullingCluster

actor = continuation.actor
database = continuation.database
postgres_url = continuation.postgres_url
metadata = continuation.metadata


async def changed_by_hand(database, query, *args):
    """What no code writes: without the guards of the tables."""
    async with database.acquire() as conn:
        async with conn.transaction():
            await conn.execute("SET LOCAL session_replication_role = replica")
            assert (await conn.execute(query, *args)).endswith(" 1")


async def five_hours_pass(case, database):
    """For the lease of the start; nobody renewed it."""
    await database.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET created_at = created_at - interval '5 hours', "
        "expires_at = now() - interval '4 hours' WHERE id = $1",
        (await last_creation(database, case))["id"],
    )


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


async def evicted_and_replaced(case, database, monkeypatch):
    """The Pod of the awake Session was evicted, and a message got it another."""
    pods = case.cluster.pod_create_calls
    idle.pod_died(case, "terminal")
    # ``pod_died`` made the containers objects already, as the fake's own
    # delete would.
    with monkeypatch.context() as evicted:
        evicted.setattr(
            case.cluster,
            "delete_namespaced_pod",
            partial(NeverPullingCluster.delete_namespaced_pod, case.cluster),
        )
        passes = await end_resume.ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY
    assert case.cluster.pod_create_calls == pods + 1


async def pod_replaced(database, actor, monkeypatch):
    """Its Pod was replaced once; it never slept."""
    case = await end_resume.ready_session(
        database, actor, monkeypatch, pvc_enabled=True
    )
    await evicted_and_replaced(case, database, monkeypatch)
    return case


async def slept(database, actor, monkeypatch):
    """It fell asleep once, and a message woke it."""
    case = await idle.asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    await idle.admit(database, case)
    passes = await end_resume.ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY
    await database.execute(
        "UPDATE run_queue SET state='done', consumed_seq=input_seq "
        "WHERE unit_id=$1::uuid",
        case.thread_id,
    )
    assert (await last_creation(database, case))["operation_kind"] == "restore"
    return case


async def slept_and_pod_replaced(database, actor, monkeypatch):
    """The Pod that woke it was replaced as well."""
    case = await slept(database, actor, monkeypatch)
    await evicted_and_replaced(case, database, monkeypatch)
    return case


async def tracking_was_off(database, actor, monkeypatch):
    """Its first Pod started before the installation tracked starts."""
    with monkeypatch.context() as before_the_update:
        before_the_update.setenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", "false")
        case = await end_resume.ready_session(
            database, actor, monkeypatch, pvc_enabled=True
        )
    assert case.creation["startup_protocol_version"] is None
    return case


async def missed_once(database, actor, monkeypatch):
    """It was resumed before, and that start missed its SSH deadline."""
    case = await end_resume.ready_session(
        database, actor, monkeypatch, pvc_enabled=True
    )
    await ended_and_resumed(case, database, actor, monkeypatch)
    await ssh_deadline_missed(case, database)
    return case


BEFORE = [
    second_life,
    pod_replaced,
    slept,
    slept_and_pod_replaced,
    tracking_was_off,
    missed_once,
]


async def workspace_of(database, case):
    return metadata(await database.get_thread(case.thread_id))["workspace_container"]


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


def use_the_real_wait(case, monkeypatch):
    monkeypatch.setattr(
        case.provisioner,
        "_wait_for_ready",
        type(case.provisioner)._wait_for_ready.__get__(case.provisioner),
    )


async def ended_and_resumed(case, database, actor, monkeypatch):
    """End and Resume; the one start that Resume schedules made the Pod, and
    the Pod still waits for its node."""
    assert await end_resume.end(case, database) == {"status": "ended"}
    case.cluster.full = True
    use_the_real_wait(case, monkeypatch)
    assert await initial.resume_case(database, case, actor)
    started = await ensure_once(case, database)
    assert started.outcome != EnsureOutcome.READY
    creation = await last_creation(database, case)
    assert (creation["phase"], creation["startup_protocol_version"]) == (
        "runtime_bound",
        1,
    )
    volume = creation["pvc_uid"]
    assert (volume and str(volume)) == case.pvc_uid


async def in_the_background(case, database, *, until, timeout=10):
    """Only the background runner, until ``until`` holds."""
    shutdown = asyncio.Event()
    runner = asyncio.create_task(
        SessionCreationContinuationRunner(
            db=database,
            provisioner=case.provisioner,
            shutdown_event=shutdown,
            round_delay_s=0.05,
        ).run()
    )
    try:
        async with asyncio.timeout(timeout):
            while not await until():
                await asyncio.sleep(0.05)
    finally:
        shutdown.set()
        await runner


async def first_start(database, actor, monkeypatch, *, pvc_enabled=True):
    """The first start of the Session, still open."""
    with monkeypatch.context() as slow:
        slow.setattr(
            continuation,
            "workspace_attempt",
            partial(open_attempt, continuation.workspace_attempt),
        )
        case = await end_resume.ready_session(
            database, actor, monkeypatch, pvc_enabled=pvc_enabled
        )
    use_the_real_wait(case, monkeypatch)
    return case


async def open_attempt(attempt, *args, first_wait, **kwargs):
    return await attempt(*args, first_wait="not_ready", **kwargs)


async def resumed_start(database, actor, monkeypatch):
    """The start after an End and a Resume, still open."""
    case = await second_life(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    return case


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
@pytest.mark.parametrize("before", BEFORE)
async def test_a_resumed_session_gets_ready_although_nobody_writes(
    database, actor, monkeypatch, startup_tracking, before
):
    case = await before(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    pods = case.cluster.pod_create_calls
    the_pod_became_ready(case)

    async def is_ready():
        return (await workspace_of(database, case))["status"] == "ready"

    await in_the_background(case, database, until=is_ready)

    assert (await last_creation(database, case))["result_kind"] == "settled"
    assert case.cluster.pod_create_calls == pods
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    assert await end_resume.end(case, database) == {"status": "ended"}


@pytest.mark.asyncio
@pytest.mark.parametrize("before", BEFORE)
async def test_a_start_that_nobody_followed_for_hours_can_be_ended(
    database, actor, monkeypatch, startup_tracking, before
):
    """The background of an older version did not follow it."""
    case = await before(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    case.provisioner._ssh_auth_ready_timeout = 0.1
    the_pod_became_ready(case)
    await asyncio.sleep(0.2)
    await five_hours_pass(case, database)

    async def seen():
        return (await last_creation(database, case))["startup_state"] == "attention"

    await in_the_background(case, database, until=seen)

    assert await end_resume.end(case, database) == {"status": "ended"}
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    assert await end_resume.delete(case, database) == {"status": "deleted"}
    assert case.cluster.objects == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("start", [first_start, resumed_start])
async def test_a_start_that_missed_its_deadline_waits_for_the_person_alone(
    database, actor, monkeypatch, startup_tracking, start
):
    case = await start(database, actor, monkeypatch)
    await ssh_deadline_missed(case, database)
    await five_hours_pass(case, database)
    before = (
        await database.get_thread(case.thread_id),
        await last_creation(database, case),
    )
    rounds = []
    read_page = database.list_current_session_creation_candidates

    async def page_read(**kwargs):
        rounds.append(await read_page(**kwargs))
        return rounds[-1]

    async def three_rounds():
        return len(rounds) >= 3

    monkeypatch.setattr(database, "list_current_session_creation_candidates", page_read)
    await in_the_background(case, database, until=three_rounds)

    assert all(len(page.candidates) == 1 for page in rounds)
    assert before == (
        await database.get_thread(case.thread_id),
        await last_creation(database, case),
    )
    assert await end_resume.end(case, database) == {"status": "ended"}


async def without_triggers(database, query, *args):
    async with database.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role = replica")
        assert not (await conn.execute(query, *args)).endswith(" 0")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "conflict", ["open_cleanup", "pinned_history", "claim_of_another"]
)
async def test_what_the_background_still_leaves_alone(
    database, actor, monkeypatch, startup_tracking, conflict
):
    case = await pod_replaced(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    page = await database.list_current_session_creation_candidates()
    assert [candidate.route for candidate in page.candidates] == ["retained_create"]
    if conflict == "open_cleanup":
        await without_triggers(
            database,
            "UPDATE managed_repository_workspace_cleanup_intents "
            "SET settled_at=NULL, phase='captured', result_kind=NULL, "
            "cleanup_completed_at=NULL, projection_transaction_id=NULL "
            "WHERE runtime_incarnation=$1::uuid",
            case.pod_uid,
        )
    elif conflict == "pinned_history":
        await without_triggers(
            database,
            "INSERT INTO thread_workspace_provision_intents "
            "(attempt_id,thread_id,runtime_generation,namespace,pod_name,"
            "network_tier,manifest_fingerprint) "
            "VALUES (gen_random_uuid(),$1::uuid,gen_random_uuid(),"
            "'agent-workspaces','workspace','default',repeat('f',64))",
            case.thread_id,
        )
    else:
        await without_triggers(
            database,
            "UPDATE threads SET metadata=jsonb_set(metadata,"
            "'{_workspace_binding,backing_id}',"
            "to_jsonb('k8s-pvc:agent-workspaces:' || gen_random_uuid()::text)) "
            "WHERE id=$1::uuid",
            case.thread_id,
        )

    page = await database.list_current_session_creation_candidates()

    assert page.candidates == ()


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


async def deadline_missed(case, database, reason):
    """The Pod got its node, and was not Ready within its time (here 0.2 s)."""
    case.provisioner._reattach_ready_timeout = 0.2
    case.provisioner._image_pull_timeout = 0.2
    pod = case.cluster.objects["pod"]
    pod.spec.node_name = "node8"
    pod.status.conditions = [pod_condition("PodScheduled")]
    if reason == "readiness_deadline":
        pod.status.phase = "Running"
        pod.status.container_statuses[0].state = SimpleNamespace(
            waiting=None, running=SimpleNamespace(), terminated=None
        )
    await ensure_once(case, database)
    if case.pvc_uid is None:
        # A start without a volume has two minutes, which no setting changes.
        await changed_by_hand(
            database,
            "UPDATE managed_repository_workspace_creation_reservations "
            "SET ready_budget_seconds=0.2 WHERE id=$1",
            (await last_creation(database, case))["id"],
        )
    await asyncio.sleep(0.3)
    if (await last_creation(database, case))["startup_state"] != "attention":
        # One look more after that would give the Pod back.
        await ensure_once(case, database)
    creation = await last_creation(database, case)
    assert (creation["startup_state"], creation["startup_reason_code"]) == (
        "attention",
        reason,
    )
    case.cluster.full = False


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", [False, True], ids=["end", "delete"])
@pytest.mark.parametrize("reason", ["pull_deadline", "readiness_deadline"])
async def test_a_resumed_start_that_was_too_slow_can_be_ended(
    database, actor, monkeypatch, startup_tracking, reason, permanent
):
    case = await resumed_start(database, actor, monkeypatch)
    await deadline_missed(case, database, reason)
    if reason == "readiness_deadline":
        # Too late.
        the_pod_became_ready(case)
    await five_hours_pass(case, database)

    assert await end_resume.end(case, database) == {"status": "ended"}

    assert "pod" not in case.cluster.objects
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    if permanent:
        assert await end_resume.delete(case, database) == {"status": "deleted"}
        assert case.cluster.objects == {}
        return
    monkeypatch.setattr(
        case.provisioner, "_wait_for_ready", ready_on_wait(case, case.provisioner)
    )
    await end_resume.resume_until_ready(case, database, actor)
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid


def waits_with(case, reason):
    state = case.cluster.objects["pod"].status.container_statuses[0].state
    state.waiting = SimpleNamespace(reason=reason, message=None)


def network_check_failed(case, exit_code):
    """The first container of the Pod stopped it; nothing else ran."""
    pod = case.cluster.objects["pod"]
    waits_with(case, "PodInitializing")
    pod.spec.restart_policy = "Never"
    pod.spec.init_containers = [
        SimpleNamespace(name="canary-wait", restart_policy=None)
    ]
    pod.status.phase = "Failed"
    pod.status.conditions.append(pod_condition("Initialized", status="False"))
    pod.status.init_container_statuses = [
        SimpleNamespace(
            name="canary-wait",
            restart_count=0,
            container_id="containerd://canary-wait",
            state=SimpleNamespace(
                waiting=None,
                running=None,
                terminated=SimpleNamespace(
                    exit_code=exit_code, reason="Error", message="", started_at=None
                ),
            ),
        )
    ]


NEVER_READY = {
    "invalid_image": partial(waits_with, reason="InvalidImageName"),
    "invalid_configuration": partial(waits_with, reason="CreateContainerConfigError"),
    "network_policy_unenforced": partial(network_check_failed, exit_code=1),
    "network_gate_unreachable": partial(network_check_failed, exit_code=3),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", NEVER_READY)
async def test_a_resumed_start_that_can_never_get_ready_can_be_ended(
    database, actor, monkeypatch, startup_tracking, reason
):
    case = await second_life(database, actor, monkeypatch)
    assert await end_resume.end(case, database) == {"status": "ended"}
    create = case.cluster.create_namespaced_pod

    def never_ready(**kwargs):
        pod = create(**kwargs)
        NEVER_READY[reason](case)
        return pod

    monkeypatch.setattr(case.cluster, "create_namespaced_pod", never_ready)
    use_the_real_wait(case, monkeypatch)
    assert await initial.resume_case(database, case, actor)
    await ensure_once(case, database)
    creation = await last_creation(database, case)
    assert (creation["startup_state"], creation["startup_reason_code"]) == (
        "attention",
        reason,
    )

    assert await end_resume.end(case, database) == {"status": "ended"}

    assert "pod" not in case.cluster.objects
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
