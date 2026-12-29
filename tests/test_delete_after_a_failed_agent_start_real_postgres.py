"""A Session that survived a failed agent start can be deleted for good.

The agent's set-up had begun when its start failed, so it reports that it
stopped what it had started. The recovery gives the Session a new agent. End
and permanent Delete must then also remove the Pod of the failed start: it
stays on its finalizer until SRW takes it. Real agent release, recovery,
workspace provisioner, retirement and PostgreSQL; the cluster and the agent
are doubles.
"""

from __future__ import annotations

import json
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from orchestrator import main
from orchestrator.application import controls as controls_composition
from orchestrator.services import agent_provisioner as agent_provisioner_module
from orchestrator.services import container_provisioner as provisioner_module
from orchestrator.services.agent_provisioner import AgentProvisioner
from orchestrator.services.historical_agent_pod_cleanup import _exact_aborted_life
from orchestrator.services.session_attach_binding import release_session_attach_binding
from tests import test_persistent_recycler_real_postgres as authority
from tests import test_pinned_failed_start_end_real_postgres as start
from tests import (
    test_session_recovers_after_a_failed_agent_start_real_postgres as recovers,
)
from tests.test_historical_agent_pod_cleanup_real_postgres import ClaimantK8sApi

db = authority.db
pg_dsn = authority.pg_dsn
_schema_applied = start._schema_applied

NAMESPACE = "agents-a"
WORKSPACE_STOPPED = "workspace_process_zero_v1"
NO_WORKSPACE = "agent_runtime_zero_v1"
NEVER_BEGUN = "agent_attach_not_started_v1"
AGENT_CLAIM = pytest.mark.parametrize(
    "claim", [False, True], ids=["no_agent_claim", "agent_claim"]
)
NOT_YET = "not yet"
# What the agent reports, and the Session it reports it for.
FAILED_STARTS = [
    pytest.param(WORKSPACE_STOPPED, False, id="workspace_without_volume"),
    pytest.param(WORKSPACE_STOPPED, True, id="workspace_with_volume"),
    pytest.param(NO_WORKSPACE, None, id="no_workspace"),
]


class Session:
    """One Session, its two clusters and the services that act on them."""

    def __init__(self, db, monkeypatch, *, claim):
        self.db, self.claim = db, claim
        self.agents = []
        self.workspaces = None
        self.workspace_provisioner = None
        self.k8s = ClaimantK8sApi()
        self.k8s.list_namespaced_pod = lambda **_: NS(
            items=list(self.k8s.pods.values())
        )
        self.provider = AgentProvisioner()
        self.provider._k8s_available = True
        self.provider._core_api = self.k8s
        self.provider._db = db
        self.provider._namespace = NAMESPACE
        monkeypatch.setattr(main.app.state.resources, "postgres_db", db)
        monkeypatch.setattr(
            agent_provisioner_module, "agent_provisioner", self.provider
        )
        monkeypatch.setattr(
            main.app.state.resources.session_router,
            "teardown_route",
            AsyncMock(return_value=True),
        )

    async def row(self):
        return await self.db.get_thread(self.id)

    async def an_agent_starts(self, *, status="active"):
        """Its Pod runs, with the Session's agent claim or without one."""
        generation = str((await self.row())["runtime_generation"])
        agent = {
            "thread": self.id,
            "generation": generation,
            "agent": str(uuid4()),
            "attach_token": str(uuid4()),
            "attempt": str(uuid4()),
            "pod_name": f"srw-agent-s-{uuid4().hex[:8]}",
            "pod_uid": str(uuid4()),
        }
        reserved = await self.db.reserve_pinned_agent_pod_provision_intent(
            self.id,
            expected_runtime_generation=generation,
            attempt_id=agent["attempt"],
            pod_name=agent["pod_name"],
            provisioner="agent",
            namespace=NAMESPACE,
            pvc_name=f"pvc-agent-s-{self.id[:12]}" if self.claim else None,
        )
        claim = reserved["workspace_claim"]
        assert (claim is not None) == self.claim
        if claim:
            assert await self.db.publish_pinned_agent_workspace_claim(
                self.id,
                expected_runtime_generation=generation,
                claim_id=str(claim["claim_id"]),
                pvc_name=claim["pvc_name"],
                pvc_uid=f"pvc-{self.id}",
                namespace=NAMESPACE,
            )
            if (NAMESPACE, claim["pvc_name"]) not in self.k8s.pvcs:
                self.k8s.install_pvc(
                    namespace=NAMESPACE,
                    name=claim["pvc_name"],
                    uid=f"pvc-{self.id}",
                    labels={
                        "srw.io/thread-id": self.id,
                        "srw.io/runtime-generation": str(
                            claim["created_runtime_generation"]
                        ),
                        "srw.io/workspace-claim": str(claim["claim_id"]),
                        "srw.io/provision-attempt": str(claim["create_attempt"]),
                        "srw.io/claim-provisioner": "agent",
                    },
                )
        assert await self.db.publish_pinned_agent_pod_provision_intent(
            self.id,
            expected_runtime_generation=generation,
            attempt_id=agent["attempt"],
            pod_name=agent["pod_name"],
            pod_uid=agent["pod_uid"],
            namespace=NAMESPACE,
        )
        pod = self.k8s.install_claimant(agent, claim or {"pvc_name": None})
        pod.metadata.name = agent["pod_name"]
        pod.spec.restart_policy = "Never"
        if not claim:
            pod.spec.volumes = []
        async with self.db.acquire() as conn, conn.transaction():
            await conn.execute(
                "INSERT INTO agents (id,config_name,hostname,pod_uid,status,agent_mode,"
                "last_heartbeat) VALUES ($1::uuid,'assistant',$2,$3,'session',"
                "'persistent',now())",
                agent["agent"],
                agent["pod_name"],
                agent["pod_uid"],
            )
            await conn.execute(
                "UPDATE threads SET status=$4,agent_id=$2::uuid,"
                "control_admission_agent_id=$2::uuid,runtime_attach_token=$3::uuid "
                "WHERE id=$1::uuid",
                self.id,
                agent["agent"],
                agent["attach_token"],
                status,
            )
            await conn.execute(
                "UPDATE agents SET thread_id=$2::uuid WHERE id=$1::uuid",
                agent["agent"],
                self.id,
            )
        self.agents.append(agent)

    async def the_agent_exits(self):
        """Its registration goes, and its Pod has run to its end."""
        agent = self.agents[-1]
        assert await self.db.delete_agent(agent["agent"])
        self.k8s.mark_terminal(NAMESPACE, agent["pod_name"])

    async def the_start_fails(self, report):
        """The agent reports it, and the server accepts and records the report."""
        agent = self.agents[-1]
        metadata = authority._json((await self.row())["metadata"])
        named = {}
        if metadata.get("workspace_container"):
            named = {
                "workspace_generation": metadata["_workspace_binding"]["generation"],
                "workspace_runtime_incarnation": metadata["workspace_container"][
                    "_runtime_incarnation"
                ],
            }
        assert (
            await release_session_attach_binding(
                agent["agent"],
                self.id,
                expected_runtime_generation=agent["generation"],
                expected_attach_token=agent["attach_token"],
                expected_agent_pod_uid=agent["pod_uid"],
                local_runtime_quiesced=True,
                local_quiescence_protocol=report,
                dependencies=NS(store=self.db),
                **named,
            )
            == "released"
        )
        await self.the_agent_exits()
        assert report == await self.db.fetchval(
            "SELECT quiescence_protocol FROM thread_runtime_attach_abort_outcomes "
            "WHERE runtime_generation=$1::uuid",
            agent["generation"],
        )

    async def the_recovery_runs(self):
        async def an_agent_starts(*_, **__):
            await self.an_agent_starts()

        dependencies = recovers.recovery_of(self.db, self.workspace_provisioner)
        dependencies.provision_or_assign.side_effect = an_agent_starts
        started = len(self.agents)
        passes = 0
        while passes < 5 and await recovers.one_pass(self.db, dependencies):
            passes += 1
        assert len(self.agents) == started + 1, f"{passes} passes"

    async def _retire(self, *, permanent):
        """What End and permanent Delete do, up to the last row."""
        retirement = await self.db.begin_pinned_thread_retirement(
            self.id, permanent=permanent
        )
        assert retirement["state"] == "pending", retirement
        if retirement["context"].get("agent_id"):
            await authority._authorize_and_ack(self.db, self.agents[-1], retirement)
        else:
            assert await self.db.authorize_pinned_thread_retirement(
                self.id,
                token=retirement["token"],
                generation=retirement["generation"],
                settle_status="ended",
            )
        await controls_composition.pinned_retirement_operations(
            main.app.state.resources
        ).cleanup_pinned_thread_retirement(retirement, cleanup_agent_pod=False)
        return retirement

    async def end(self):
        retirement = await self._retire(permanent=False)
        assert await self.db.settle_pinned_thread_retirement(
            self.id,
            token=retirement["token"],
            generation=retirement["generation"],
            final_status="ended",
        )
        if retirement["context"].get("agent_id"):
            await self.the_agent_exits()

    async def delete(self):
        retirement = await self._retire(permanent=True)
        await self.db.delete_thread(
            self.id,
            expected_runtime_retirement_token=retirement["token"],
            expected_runtime_generation=retirement["generation"],
        )

    async def assert_nothing_is_left(self):
        assert await self.row() is None
        assert self.k8s.pods == {}
        assert sorted(self.k8s.removed_pods) == sorted(
            agent["pod_uid"] for agent in self.agents
        )
        if self.claim:
            (kept,) = self.k8s.pvcs.values()
            assert kept.metadata.labels["srw.io/workspace-claim-fence"] == "true"
            assert self.k8s.deleted_pvcs == [f"pvc-{self.id}"]
        if self.workspaces is not None:
            assert self.workspaces.objects == {}


async def a_starting_session(db, monkeypatch, *, claim, volume):
    """``volume`` is None for a Session that never has a workspace."""
    session = Session(db, monkeypatch, claim=claim)

    async def its_first_agent_starts(_db, thread_id):
        session.id = thread_id
        await session.an_agent_starts(status="created")

    if volume in (None, NOT_YET):
        ids = await authority._seed(db, bind_agent=False, publish_agent_pod=False)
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
                        "workspace": {"backend": "sandbox" if volume else "none"},
                    }
                }
            ),
        )
        await its_first_agent_starts(db, ids["thread"])
        return session
    monkeypatch.setattr(start, "_attach_after_start", its_first_agent_starts)
    _, session.workspaces, session.workspace_provisioner = await recovers.new_session(
        db, monkeypatch, volume=volume
    )
    monkeypatch.setattr(
        provisioner_module, "container_provisioner", session.workspace_provisioner
    )
    return session


@pytest.mark.asyncio
@AGENT_CLAIM
@pytest.mark.parametrize("report,volume", FAILED_STARTS)
async def test_a_session_with_a_new_agent_ends_and_is_deleted(
    db, monkeypatch, report, volume, claim
):
    """k3d, 2026-12-29: End worked, and the permanent Delete answered 503 for ever."""
    session = await a_starting_session(db, monkeypatch, claim=claim, volume=volume)
    await session.the_start_fails(report)
    await session.the_recovery_runs()

    await session.end()
    await session.delete()

    await session.assert_nothing_is_left()


@pytest.mark.asyncio
@AGENT_CLAIM
@pytest.mark.parametrize("report,volume", FAILED_STARTS)
async def test_the_reaper_takes_only_the_pod_of_the_failed_start(
    db, monkeypatch, report, volume, claim
):
    """While the new agent works, and without its Pod or the claim they share."""
    session = await a_starting_session(db, monkeypatch, claim=claim, volume=volume)
    await session.the_start_fails(report)
    await session.the_recovery_runs()
    first, second = session.agents
    claims = dict(session.k8s.pvcs)

    assert (await session.provider.reap_pods())["completed"] == 1

    assert session.k8s.removed_pods == [first["pod_uid"]]
    assert list(session.k8s.pods) == [(NAMESPACE, second["pod_name"])]
    assert session.k8s.pvcs == claims and session.k8s.deleted_pvcs == []
    assert str((await session.row())["agent_id"]) == second["agent"]
    await session.end()
    await session.delete()
    await session.assert_nothing_is_left()


@pytest.mark.asyncio
@AGENT_CLAIM
@pytest.mark.parametrize(
    "report,volume",
    [*FAILED_STARTS, pytest.param(NO_WORKSPACE, NOT_YET, id="workspace_not_yet")],
)
async def test_a_session_that_ends_before_the_recovery_is_deleted(
    db, monkeypatch, report, volume, claim
):
    """Its row still names the workspace of the failed start."""
    session = await a_starting_session(db, monkeypatch, claim=claim, volume=volume)
    await session.the_start_fails(report)

    await session.end()
    await session.delete()

    await session.assert_nothing_is_left()


@pytest.mark.asyncio
@recovers.WITH_AND_WITHOUT_A_VOLUME
async def test_two_failed_starts_on_one_workspace_do_not_keep_it(
    db, monkeypatch, volume
):
    """The first agent never began its set-up, so the second got its workspace."""
    session = await a_starting_session(db, monkeypatch, claim=False, volume=volume)
    await session.the_start_fails(NEVER_BEGUN)
    await session.an_agent_starts(status="created")
    await session.the_start_fails(WORKSPACE_STOPPED)

    await session.end()
    await session.delete()

    await session.assert_nothing_is_left()


async def a_failed_start_beside_its_successor(db, monkeypatch, **read_log):
    session = await a_starting_session(db, monkeypatch, claim=False, volume=None)
    await session.the_start_fails(NO_WORKSPACE)
    await session.the_recovery_runs()
    session.k8s.read_namespaced_pod_log = Mock(**read_log)
    return session, session.agents[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("readable", [True, False])
async def test_the_log_of_the_failed_start_outlives_its_pod(
    db, monkeypatch, caplog, readable
):
    """It says why the start failed. A log that can't be read stops nothing."""
    session, first = await a_failed_start_beside_its_successor(db, monkeypatch)

    def read_log(*, name, **_):
        assert (NAMESPACE, name) in session.k8s.pods
        if not readable:
            raise RuntimeError("no log")
        return "why the start failed"

    session.k8s.read_namespaced_pod_log.side_effect = read_log

    assert (await session.provider.reap_pods())["completed"] == 1

    assert session.k8s.removed_pods == [first["pod_uid"]]
    (read,) = session.k8s.read_namespaced_pod_log.call_args_list
    assert (read.kwargs["name"], read.kwargs["container"]) == (
        first["pod_name"],
        "agent",
    )
    assert ("why the start failed" in caplog.text) is readable


@pytest.mark.asyncio
async def test_a_pod_that_stays_is_logged_once(db, monkeypatch):
    session, first = await a_failed_start_beside_its_successor(
        db, monkeypatch, return_value="log"
    )
    pod = session.k8s.pods[(NAMESPACE, first["pod_name"])]
    pod.spec.restart_policy = "Always"
    for _ in range(3):
        assert (await session.provider.reap_pods())["completed"] == 0
    assert session.k8s.read_namespaced_pod_log.call_count == 1

    pod.spec.restart_policy = "Never"
    assert (await session.provider.reap_pods())["completed"] == 1

    assert session.k8s.read_namespaced_pod_log.call_count == 1
    assert session.k8s.removed_pods == [first["pod_uid"]]
    await session.provider.reap_pods()
    assert session.provider._reap_logs_captured == set()


@pytest.mark.asyncio
async def test_a_log_that_could_not_be_read_is_read_again(db, monkeypatch, caplog):
    session, first = await a_failed_start_beside_its_successor(
        db, monkeypatch, side_effect=[RuntimeError("no log"), "why the start failed"]
    )
    pod = session.k8s.pods[(NAMESPACE, first["pod_name"])]
    pod.spec.restart_policy = "Always"
    assert (await session.provider.reap_pods())["completed"] == 0

    pod.spec.restart_policy = "Never"
    assert (await session.provider.reap_pods())["completed"] == 1

    assert "why the start failed" in caplog.text


@pytest.mark.asyncio
async def test_the_read_of_a_log_has_a_time_limit(db, monkeypatch):
    session, _ = await a_failed_start_beside_its_successor(
        db, monkeypatch, return_value="log"
    )
    await session.provider.reap_pods()

    (read,) = session.k8s.read_namespaced_pod_log.call_args_list
    assert read.kwargs["_request_timeout"]


@pytest.mark.asyncio
async def test_only_a_failed_start_is_logged(db, monkeypatch):
    """The log of a Session that ended can hold what a person wrote."""
    session, first = await a_failed_start_beside_its_successor(
        db, monkeypatch, return_value="log"
    )
    await session.end()

    assert (await session.provider.reap_pods())["completed"] == 2

    (read,) = session.k8s.read_namespaced_pod_log.call_args_list
    assert read.kwargs["name"] == first["pod_name"]


@pytest.mark.parametrize("generation", [None, "workspace"])
@pytest.mark.parametrize("runtime", [None, "workspace-pod"])
@pytest.mark.parametrize(
    "report",
    [NEVER_BEGUN, NO_WORKSPACE, WORKSPACE_STOPPED, "workspace_actuator_zero_v1"],
)
def test_a_report_counts_only_with_the_workspace_that_belongs_to_it(
    report, generation, runtime
):
    life = {"thread_id": "thread", "runtime_generation": "first"}
    intent = {
        **life,
        "pod_uid": "pod",
        "status": "published",
        "workspace_claim_id": None,
        "protection_protocol": "finalizer_v1",
        "provisioner": "agent",
        "namespace": NAMESPACE,
    }
    outcome = {
        **life,
        "agent_pod_uid": "pod",
        "runtime_attach_token": "token",
        "agent_id": "agent",
        "successor_generation": "second",
        "release_kind": "process_zero",
        "quiescence_protocol": report,
        "workspace_generation": generation,
        "workspace_runtime_incarnation": runtime,
    }
    named = [bool(generation), bool(runtime)]
    belongs = {
        NEVER_BEGUN: True,
        NO_WORKSPACE: not any(named),
        WORKSPACE_STOPPED: all(named),
    }
    if belongs.get(report, False):
        assert _exact_aborted_life(intent, [outcome]) == "agent"
    else:
        with pytest.raises(RuntimeError, match="lacks one exact settlement"):
            _exact_aborted_life(intent, [outcome])
