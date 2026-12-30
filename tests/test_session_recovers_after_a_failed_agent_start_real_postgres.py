"""A pinned Session whose agent failed to start gets an agent again.

The agent's failed start stops every process of the workspace, so the recovery
makes a new workspace Pod before it starts the next agent. Real provisioner,
real recovery and real PostgreSQL; the cluster and the agent are doubles.
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from orchestrator.routers import sessions
from orchestrator.services import container_provisioner as provisioner_module
from orchestrator.services import session_attach_recovery as recovery
from orchestrator.services.session_attach_binding import release_session_attach_binding
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.session_runtime_admission import thread_runtime_authority
from orchestrator.services.workspace_lifecycle import EnsureOutcome, EnsureResult
from tests import test_persistent_recycler_real_postgres as fixtures
from tests import test_pinned_failed_start_end_real_postgres as start

db = fixtures.db
pg_dsn = fixtures.pg_dsn
_schema_applied = start._schema_applied

FINGERPRINT = "SHA256:" + "A" * 43
WITH_AND_WITHOUT_A_VOLUME = pytest.mark.parametrize(
    "volume", [False, True], ids=["no_volume", "volume"]
)


class StartingCluster(start.PinnedPullCluster):
    """Every Pod it creates runs and is Ready."""

    def __init__(self):
        super().__init__()
        self.created = []

    def create_namespaced_pod(self, *, body, **kwargs):
        pod = super().create_namespaced_pod(body=body, **kwargs)
        pod.status.phase = "Running"
        for status in pod.status.container_statuses:
            status.ready = status.started = True
            status.state = SimpleNamespace(
                waiting=None, running=SimpleNamespace(), terminated=None
            )
        self.created.append(pod.metadata.uid)
        return pod


async def session(db, thread_id):
    """The Session's row, its workspace and its binding."""
    row = await db.get_thread(thread_id)
    metadata = fixtures._json(row["metadata"])
    return row, metadata["workspace_container"], metadata["_workspace_binding"]


async def new_session(db, monkeypatch, *, volume):
    """A pinned Session with a ready workspace and an agent that is starting."""
    ids = await fixtures._seed(db, bind_agent=False, publish_agent_pod=False)
    await db.execute(
        "DELETE FROM project_officers WHERE thread_id=$1::uuid", ids["thread"]
    )
    await db.execute(
        "UPDATE threads SET status='created',config_name='assistant',"
        "metadata=$2::jsonb WHERE id=$1::uuid",
        ids["thread"],
        json.dumps(
            {
                "config_override": {
                    "officer": {"enabled": False},
                    "workspace": {"backend": "sandbox"},
                }
            }
        ),
    )
    cluster = StartingCluster()
    provisioner = start.pull._provisioner(monkeypatch, db, cluster)
    provisioner._pvc_enabled = volume
    provisioner.wait_for_workspace_code_server = AsyncMock(return_value=True)
    monkeypatch.setattr(
        provisioner_module,
        "wait_for_agent_ssh",
        AsyncMock(return_value=(True, 1, None)),
    )
    monkeypatch.setattr(
        provisioner_module, "workspace_private_key_fingerprint", lambda _: FINGERPRINT
    )
    monkeypatch.setattr(
        provisioner_module,
        "_isolated_pod_exec",
        lambda *_, **__: f"256 {FINGERPRINT} workspace (ED25519)",
    )
    assert await provisioner.create_pinned_thread_workspace(ids["thread"])
    await start._attach_after_start(db, ids["thread"])
    return ids, cluster, provisioner


async def agent_start_fails(db, ids):
    """What the agent reports after a failed setup: it stopped every process of
    the workspace. Its registration goes with it."""
    row, workspace, binding = await session(db, ids["thread"])
    assert row["status"] == "created"
    agent = str(row["agent_id"])
    assert (
        await release_session_attach_binding(
            agent,
            ids["thread"],
            expected_runtime_generation=str(row["runtime_generation"]),
            expected_attach_token=str(row["runtime_attach_token"]),
            expected_agent_pod_uid=(await db.get_agent(agent))["pod_uid"],
            local_runtime_quiesced=True,
            local_quiescence_protocol="workspace_process_zero_v1",
            workspace_generation=binding["generation"],
            workspace_runtime_incarnation=workspace["_runtime_incarnation"],
            dependencies=SimpleNamespace(store=db),
        )
        == "released"
    )
    assert await db.delete_agent(agent)


def recovery_of(
    db, provisioner, *, ensure=ensure_session_workspace, end_thread_flow=None
):
    """The recovery as the orchestrator wires it; the agent starts at once."""

    async def an_agent_starts(_user, thread_id, *_, runtime_generation):
        row = await db.get_thread(thread_id)
        assert str(row["runtime_generation"]) == runtime_generation
        await fixtures._bind_replacement_agent(
            db,
            thread_id=thread_id,
            pod_uid=str(uuid4()),
            pod_name="successor-" + str(uuid4())[:12],
        )

    async def reconcile(candidate):
        return await recovery.reconcile_attach_abort_successor(
            candidate, dependencies=dependencies
        )

    dependencies = recovery.SessionAttachRecoveryDependencies(
        store=db,
        container_provisioner=provisioner,
        docker_provisioner=None,
        workspace_suspension_service=None,
        ensure_session_workspace=ensure,
        thread_project_ids=AsyncMock(return_value=[]),
        reconcile_attach_abort_successor=reconcile,
        provision_or_assign=AsyncMock(side_effect=an_agent_starts),
        end_thread_flow=end_thread_flow,
        successor_tasks={},
    )
    return dependencies


async def one_pass(db, dependencies):
    """What the sweep of the stale agents does with a failed start."""
    left = await db.list_retryable_thread_attach_abort_successors(limit=25)
    for work in left:
        await recovery.schedule_attach_abort_successor(
            str(work["thread_id"]),
            retired_runtime_generation=str(work["retired_runtime_generation"]),
            retired_attach_token=str(work["retired_attach_token"]),
            retired_agent_id=str(work["retired_agent_id"]),
            dependencies=dependencies,
        )
    return len(left)


def failed_start(work):
    """The recorded failed start, as the recovery names it to the database."""
    return {
        "retired_runtime_generation": str(work["retired_runtime_generation"]),
        "retired_attach_token": str(work["retired_attach_token"]),
        "retired_agent_id": str(work["retired_agent_id"]),
        "successor_generation": str(work["successor_generation"]),
        "workspace_generation": str(work["workspace_generation"]),
        "workspace_runtime_incarnation": str(work["workspace_runtime_incarnation"]),
    }


async def an_older_version_cleared_the_row(db, cluster, ids):
    """The old Pod is gone, and its name is all the row still has of it."""
    name = cluster.objects.pop("pod").metadata.name
    (work,) = await db.list_retryable_thread_attach_abort_successors(limit=25)
    assert await db.clear_pinned_attach_abort_workspace_endpoint(
        ids["thread"], **failed_start(work)
    )
    await write_workspace(db, ids, {"pod_name": name})
    return work


async def write_workspace(db, ids, fields):
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,'{workspace_container}',"
        "metadata->'workspace_container' || $2::jsonb) WHERE id=$1::uuid",
        ids["thread"],
        json.dumps(fields),
    )


async def assert_it_works_again(db, cluster, ids, *, first_pod, claim):
    row, workspace, binding = await session(db, ids["thread"])
    assert row["agent_id"] is not None
    pod = cluster.objects["pod"]
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == pod.metadata.uid != first_pod
    # One new Pod, not one for every pass.
    assert cluster.created == [first_pod, pod.metadata.uid]
    if claim is None:
        assert binding["backing_id"].endswith(pod.metadata.uid)
    else:
        assert cluster.objects["pvc"].metadata.uid == claim
        assert binding["backing_id"].endswith(claim)


def claim_of(cluster):
    return cluster.objects["pvc"].metadata.uid if "pvc" in cluster.objects else None


@pytest.mark.asyncio
@pytest.mark.parametrize("cleared_before", [False, True], ids=["new_row", "old_row"])
@WITH_AND_WITHOUT_A_VOLUME
async def test_the_recovery_starts_an_agent_on_a_new_workspace(
    db, monkeypatch, volume, cleared_before
):
    """Also when an older version cleared the row and got no further."""
    ids, cluster, provisioner = await new_session(db, monkeypatch, volume=volume)
    first_pod, claim = cluster.objects["pod"].metadata.uid, claim_of(cluster)
    assert (claim is not None) == volume
    await agent_start_fails(db, ids)
    if cleared_before:
        await an_older_version_cleared_the_row(db, cluster, ids)

    dependencies = recovery_of(db, provisioner)
    passes = 0
    while passes < 5 and await one_pass(db, dependencies):
        passes += 1

    assert dependencies.provision_or_assign.await_count == 1, f"{passes} passes"
    await assert_it_works_again(db, cluster, ids, first_pod=first_pod, claim=claim)
    assert await one_pass(db, dependencies) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("where", ["at_the_old_pod", "at_its_absence", "at_the_check"])
async def test_a_recovery_that_stops_says_why(db, monkeypatch, caplog, where):
    """The old Pod is deleted and no new one is there. The next sweep makes it."""
    ids, cluster, provisioner = await new_session(db, monkeypatch, volume=False)
    await agent_start_fails(db, ids)
    dependencies = recovery_of(db, provisioner)
    lost = ConnectionError("the connection is lost")
    with monkeypatch.context() as patch:
        if where == "at_its_absence":
            read = cluster.read_namespaced_pod

            def read_namespaced_pod(**kwargs):
                if "pod" not in cluster.objects:
                    raise lost
                return read(**kwargs)

            patch.setattr(cluster, "read_namespaced_pod", read_namespaced_pod)
        else:
            step = {
                "at_the_old_pod": "record_managed_repository_workspace_process_zero",
                "at_the_check": "session_workspace_observation_yield_requested",
            }[where]
            patch.setattr(type(db), step, AsyncMock(side_effect=lost))
        assert await one_pass(db, dependencies) == 1

    assert len(cluster.created) == 1 and cluster.pod_deletes == 1
    dependencies.provision_or_assign.assert_not_awaited()
    said = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    (why,) = [line for line in said if ids["thread"] in line]
    assert "the connection is lost" in why

    assert await one_pass(db, dependencies) == 1
    dependencies.provision_or_assign.assert_awaited_once()
    assert len(cluster.created) == 2


NEW_POD = {
    "status": "ready",
    "_runtime_incarnation": "5d0f6a35-7a4c-4b0e-9d43-0f2f1c3f8a11",
    "_canvas_workspace_generation": "8a4f3a57-2f0b-4a35-8a53-6c1df3b9b2c2",
    "pod_ip": "10.42.0.99",
    "host": "ws-thread.agent-workspaces.svc.cluster.local",
    "port": 30022,
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "newer",
    [NEW_POD, {"status": "pending"}]
    + [{field: NEW_POD[field]} for field in NEW_POD if field != "status"],
    ids=["ready", "pending", "uid", "generation", "ip", "host", "port"],
)
async def test_the_name_of_a_newer_workspace_stays(db, monkeypatch, newer):
    """Only a row with nothing but the name left of the old Pod is cleared again."""
    ids, cluster, _ = await new_session(db, monkeypatch, volume=True)
    await agent_start_fails(db, ids)
    work = await an_older_version_cleared_the_row(db, cluster, ids)
    await write_workspace(db, ids, newer)
    before = await session(db, ids["thread"])

    assert not await db.clear_pinned_attach_abort_workspace_endpoint(
        ids["thread"], **failed_start(work)
    )

    assert (await session(db, ids["thread"]))[1:] == before[1:]


@pytest.mark.asyncio
async def test_a_row_of_another_failed_start_stays(db, monkeypatch):
    """The second agent failed too, and an older version cleared the row after it."""
    ids, cluster, provisioner = await new_session(db, monkeypatch, volume=True)
    await agent_start_fails(db, ids)
    (first,) = await db.list_retryable_thread_attach_abort_successors(limit=25)
    dependencies = recovery_of(db, provisioner)
    await one_pass(db, dependencies)
    # The double's agent is at work at once; this one is still starting.
    await db.execute(
        "UPDATE threads SET status='created' WHERE id=$1::uuid", ids["thread"]
    )
    await agent_start_fails(db, ids)
    second = await an_older_version_cleared_the_row(db, cluster, ids)
    before = await session(db, ids["thread"])

    assert first["workspace_generation"] == second["workspace_generation"]
    for wrong in (
        failed_start(first),
        {
            **failed_start(first),
            "successor_generation": str(second["successor_generation"]),
        },
        {
            **failed_start(second),
            "workspace_runtime_incarnation": str(
                first["workspace_runtime_incarnation"]
            ),
        },
    ):
        assert not await db.clear_pinned_attach_abort_workspace_endpoint(
            ids["thread"], **wrong
        )
        assert (await session(db, ids["thread"]))[1:] == before[1:]

    await one_pass(db, dependencies)
    assert (await session(db, ids["thread"]))[0]["agent_id"] is not None


@pytest.mark.asyncio
async def test_a_pod_of_that_name_keeps_its_row(db, monkeypatch):
    """Nobody but the cluster knows that no Pod has the name any more."""
    ids, cluster, provisioner = await new_session(db, monkeypatch, volume=True)
    await agent_start_fails(db, ids)
    pod = cluster.objects["pod"]
    await an_older_version_cleared_the_row(db, cluster, ids)
    pod.metadata.uid = str(uuid4())
    cluster.objects["pod"] = pod
    before = await session(db, ids["thread"])
    dependencies = recovery_of(db, provisioner)

    await one_pass(db, dependencies)

    assert (await session(db, ids["thread"]))[1:] == before[1:]
    assert cluster.objects["pod"] is pod
    dependencies.provision_or_assign.assert_not_awaited()


async def the_person_opens_it(db, monkeypatch, ids, provisioner, *, agent_starts=True):
    async def provision_agent(*, thread_id, **_):
        if agent_starts:
            await fixtures._bind_replacement_agent(
                db,
                thread_id=thread_id,
                pod_uid=str(uuid4()),
                pod_name="opened-" + str(uuid4())[:12],
            )

    workspace_is_done = asyncio.Event()

    async def ensure(*args, **terms):
        try:
            return await ensure_session_workspace(*args, **terms)
        finally:
            workspace_is_done.set()

    monkeypatch.setenv("AGENT_BIND_TIMEOUT_S", "1")
    monkeypatch.setattr(sessions, "wait_for_ready", AsyncMock(return_value=True))
    row = await db.get_thread(ids["thread"])
    assert row["agent_id"] is None
    opened = await sessions._do_prepare(
        ids["thread"],
        ids["user"],
        "session_base",
        {},
        thread_runtime_authority(row),
        dependencies=sessions.SessionsDependencies(
            store=db,
            agent_provisioner=SimpleNamespace(provision_agent=provision_agent),
            container_provisioner=provisioner,
            workspace_suspension_service=None,
            session_router=SimpleNamespace(
                ensure_route=AsyncMock(), teardown_route=AsyncMock(return_value=True)
            ),
            session_tokens=None,
            ensure_session_workspace=ensure,
            await_late_cloud_setup=AsyncMock(),
            await_protected_cloud_runtime_ready=AsyncMock(return_value=True),
            session_grant_violations=AsyncMock(return_value=[]),
            session_endpoint_violations=AsyncMock(return_value=[]),
            find_idle_persistent_agent=AsyncMock(return_value=None),
            send_session_attach=AsyncMock(return_value=False),
        ),
    )
    await asyncio.wait_for(workspace_is_done.wait(), 60)
    return opened


@pytest.mark.asyncio
@WITH_AND_WITHOUT_A_VOLUME
async def test_a_session_that_is_opened_again_gets_an_agent(db, monkeypatch, volume):
    """The recovery made the Pod, and could not start an agent yet."""
    ids, cluster, provisioner = await new_session(db, monkeypatch, volume=volume)
    first_pod, claim = cluster.objects["pod"].metadata.uid, claim_of(cluster)
    await agent_start_fails(db, ids)
    dependencies = recovery_of(db, provisioner)
    dependencies.provision_or_assign.side_effect = None
    await one_pass(db, dependencies)

    assert await the_person_opens_it(db, monkeypatch, ids, provisioner) is True

    await assert_it_works_again(db, cluster, ids, first_pod=first_pod, claim=claim)
    assert await one_pass(db, dependencies) == 0


@pytest.mark.asyncio
@WITH_AND_WITHOUT_A_VOLUME
async def test_an_agent_starts_in_the_pod_that_the_person_brought(
    db, monkeypatch, volume
):
    """The recovery got no Pod. The person's opening did, and then no agent."""
    ids, cluster, provisioner = await new_session(db, monkeypatch, volume=volume)
    first_pod, claim = cluster.objects["pod"].metadata.uid, claim_of(cluster)
    await agent_start_fails(db, ids)
    no_pod = AsyncMock(return_value=EnsureResult(EnsureOutcome.FAILED))
    await one_pass(db, recovery_of(db, provisioner, ensure=no_pod))
    assert "pod" not in cluster.objects

    assert not await the_person_opens_it(
        db, monkeypatch, ids, provisioner, agent_starts=False
    )
    second_pod = cluster.objects["pod"].metadata.uid
    assert (await db.get_thread(ids["thread"]))["agent_id"] is None

    await one_pass(db, recovery_of(db, provisioner))

    assert cluster.created == [first_pod, second_pod]
    await assert_it_works_again(db, cluster, ids, first_pod=first_pod, claim=claim)


@pytest.mark.asyncio
async def test_a_pod_belongs_to_the_life_it_was_started_for(db, monkeypatch):
    ids, cluster, provisioner = await new_session(db, monkeypatch, volume=False)
    first_pod = cluster.objects["pod"].metadata.uid
    first = str((await db.get_thread(ids["thread"]))["runtime_generation"])
    await agent_start_fails(db, ids)
    await one_pass(db, recovery_of(db, provisioner))
    second_pod = cluster.objects["pod"].metadata.uid
    second = str((await db.get_thread(ids["thread"]))["runtime_generation"])
    assert first != second

    async def started_for(generation, pod_uid):
        return await db.pinned_workspace_was_started_for(
            ids["thread"], runtime_generation=generation, pod_uid=pod_uid
        )

    assert await started_for(first, first_pod) is True
    assert await started_for(second, second_pod) is True
    assert await started_for(second, first_pod) is False
    assert await started_for(first, second_pod) is False


@pytest.mark.asyncio
async def test_a_pod_that_never_got_ready_does_not_count(db, monkeypatch):
    ids, cluster, provisioner = await new_session(db, monkeypatch, volume=False)
    await agent_start_fails(db, ids)
    monkeypatch.setattr(
        provisioner_module,
        "wait_for_agent_ssh",
        AsyncMock(return_value=(False, 1, "refused")),
    )
    dependencies = recovery_of(db, provisioner)
    await one_pass(db, dependencies)

    start = await db.fetchrow(
        "SELECT status, pod_uid, runtime_generation::text AS generation "
        "FROM thread_workspace_provision_intents WHERE thread_id=$1::uuid "
        "ORDER BY created_at DESC LIMIT 1",
        ids["thread"],
    )
    row = await db.get_thread(ids["thread"])
    assert start["status"] == "planned"
    assert start["pod_uid"] == cluster.created[-1]
    assert start["generation"] == str(row["runtime_generation"])
    assert not await db.pinned_workspace_was_started_for(
        ids["thread"],
        runtime_generation=start["generation"],
        pod_uid=start["pod_uid"],
    )
    dependencies.provision_or_assign.assert_not_awaited()
