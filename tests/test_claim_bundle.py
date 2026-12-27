"""GET /internal/units/{unit_id}/claim-bundle (stateless_agents.md §5.6, M4).

The pinned executor-facing contract: internal-key transport auth PLUS live
lease proof ((unit_id, lease_token) must match state='leased' with the exact
token, one SELECT that also reads the watermarks), then the attach payload
assembled by the SAME `_assemble_session_attach_payload` the pinned-lane
sender uses. Error taxonomy: 401 bad internal key; 403 generic on any lease
mismatch (no enumeration oracle); 404 absent unit row; 409 non-session unit /
wrong lane / assembly refused.
"""

from orchestrator.services.workspace_lifecycle import WorkspaceOwner
import asyncio
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, MagicMock
from uuid import UUID

import pytest
from fastapi import HTTPException

# R1.B06: the route moved to ``routers/unit_claim`` and its policy to
# ``services/unit_claim_bundle``, which calls the B05 operations directly
# rather than through main's wrappers. These cases therefore steer the B05
# services themselves. The application's claim-bundle dependencies factory
# (``orchestrator.application.sessions.unit_claim_bundle_dependencies``) reads
# the singletons through their owning modules and the stores from
# ``app.state.resources`` at call time, so patching those steers every route.
from orchestrator.services import (  # noqa: E402
    dispatch_credentials,
    job_start_bundle,
    job_workspace_authority,
    session_attach_payload,
    unit_claim_bundle,
)
from orchestrator.application import preparation as preparation_composition
from orchestrator.application import sessions as sessions_composition
from orchestrator.schemas import job_runtime as job_runtime_module
from orchestrator.security import access as access_module
from orchestrator.services import container_provisioner as container_provisioner_module
from orchestrator.services import (
    job_datasource_selection as job_datasource_selection_module,
)
from orchestrator.services import thread_mount_rows as thread_mount_rows_module
from orchestrator.services import (
    thread_project_authorization as thread_project_authorization_module,
)
from orchestrator.services import vm_provisioner as vm_provisioner_module
import dataclasses
import functools

UNIT_ID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
POD_NAME = "stateless-agent-1"
POD_UID = "aaaaaaaa-1111-2222-3333-bbbbbbbbbbbb"
WORKSPACE_GENERATION = "11111111-1111-4111-8111-111111111111"
WORKSPACE_RUNTIME = "22222222-2222-4222-8222-222222222222"
WORKSPACE_FINGERPRINT = "SHA256:" + ("A" * 43)

LEASED_ROW = {
    "unit_kind": "session_turn",
    "state": "leased",
    "lease_token": 7,
    "leased_by": POD_NAME,
    "input_seq": 41,
    "consumed_seq": 12,
    "thread_status": "created",
    "thread_lane": "stateless",
    "thread_metadata": {},
}


class _AsyncCM:
    def __init__(self, value=None):
        self._value = value

    async def __aenter__(self):
        return self._value

    async def __aexit__(self, *exc):
        return False


class FakeDB:
    def __init__(self, *, run_queue_row, thread, job=None):
        self._row = run_queue_row
        self._thread = thread
        self._job = job
        self.conn = MagicMock()
        self.conn.transaction = lambda: _AsyncCM()

        async def _fetchrow(sql, *_args):
            if "FROM run_queue AS queue LEFT JOIN threads" in sql:
                return self._row
            if "SELECT status::text AS status, execution_lane, metadata" in sql:
                return self._thread
            if "SELECT state, lease_token, leased_by FROM run_queue" in sql:
                return self._row
            if (
                "SELECT accepted_result AS receipt FROM vm_workspace_recovery_requests"
                in sql
            ):
                return None
            if "SELECT * FROM worker_batch_attempts" in sql:
                return None
            if "SELECT * FROM jobs WHERE id=$1 FOR SHARE" in sql:
                return self._job or getattr(self, "jobs", {}).get(str(_args[0]))
            if "FROM vm_creation_retries WHERE owner_kind='job'" in sql:
                return {
                    "request_id": UUID("99999999-9999-4999-8999-999999999999"),
                    "provision_generation": _args[1],
                    "observed_vm_uid": _args[2],
                    "observed_pvc_uid": _args[3],
                }
            raise AssertionError(f"unexpected fetchrow SQL: {sql}")

        self.conn.fetchrow = AsyncMock(side_effect=_fetchrow)

        async def _fetchval(sql, *_args):
            if "SELECT EXISTS (SELECT 1 FROM agents WHERE hostname" in sql:
                raise AssertionError(
                    "agents registration lookup must not be used for stateless "
                    "worker admission (claimant attestation replaces it)"
                )
            if "SELECT EXISTS (SELECT 1 FROM run_queue" in sql:
                # Final exact-token recheck: the live lease is still ours.
                return True
            if "SELECT 1 FROM run_queue WHERE unit_id" in sql:
                # record_bundle_authorized queue lock: lease still current.
                return 1
            if "UPDATE worker_batch_attempts SET bundle_authorized_at" in sql:
                return 1
            if sql.strip().startswith("UPDATE threads"):
                # Session-turn credential-bound stamp.
                return UNIT_ID
            raise AssertionError(f"unexpected fetchval SQL: {sql}")

        self.conn.fetchval = AsyncMock(side_effect=_fetchval)
        self.conn.execute = AsyncMock(return_value="INSERT 0 1")
        self.datasource_lock_calls = []
        # Bundle assembly rechecks repository authority the same way it
        # rechecks the lease: nothing current here, so nothing to invalidate.
        self.managed_repository_authorities_are_current = AsyncMock(return_value=True)

    def acquire(self):
        return _AsyncCM(self.conn)

    async def get_thread(self, tid):
        return self._thread

    async def get_job(self, jid):
        return self._job

    def thread_datasource_lock(self, tid):
        self.datasource_lock_calls.append(tid)
        return _AsyncCM()


class MultiJobFakeDB(FakeDB):
    """Production-shaped parent/child reads for inherited worker bundles."""

    def __init__(self, *, run_queue_row, jobs):
        super().__init__(run_queue_row=run_queue_row, thread=None, job=None)
        self.jobs = {str(job["id"]): deepcopy(job) for job in jobs}
        self.adoption_calls = []
        self.adoption_reservations = []
        self._adoption_reservation_id = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"

    async def get_job(self, jid):
        job = self.jobs.get(str(jid))
        return deepcopy(job) if job is not None else None

    async def reserve_managed_repository_workspace_creation(self, owner_id, **kwargs):
        self.adoption_reservations.append(("reserve", str(owner_id), deepcopy(kwargs)))
        return {
            "id": self._adoption_reservation_id,
            "reservation_generation": 1,
            "claim_token": 1,
        }

    async def authorize_managed_repository_workspace_creation_runtime(
        self, owner_id, **kwargs
    ):
        self.adoption_reservations.append(
            ("authorize", str(owner_id), deepcopy(kwargs))
        )
        return True

    async def abort_managed_repository_workspace_creation_reservation(
        self, owner_id, **kwargs
    ):
        self.adoption_reservations.append(("abort", str(owner_id), deepcopy(kwargs)))
        return True

    async def settle_managed_repository_workspace_creation_reservation(
        self, owner_id, **kwargs
    ):
        self.adoption_reservations.append(("settle", str(owner_id), deepcopy(kwargs)))
        return True

    async def adopt_legacy_k8s_job_workspace_runtime(self, job_id, **kwargs):
        self.adoption_calls.append((str(job_id), deepcopy(kwargs)))
        current = self.jobs.get(str(job_id))
        if current is None:
            return False
        context = current.get("context") or {}
        config = current.get("config_override") or {}
        if not (
            str(current.get("status") or "") == kwargs["expected_status"]
            and current.get("execution_lane") == kwargs["expected_execution_lane"]
            and (
                str(current["parent_job_id"]) if current.get("parent_job_id") else None
            )
            == kwargs["expected_parent_job_id"]
            and context.get("_workspace_contract") == kwargs["expected_contract"]
            and context.get("workspace_backend") == kwargs["expected_legacy_backend"]
            and config.get("workspace") == kwargs["expected_workspace_config"]
            and context.get("workspace_container") == kwargs["expected_workspace"]
        ):
            return False
        current["context"] = {
            **context,
            "workspace_container": deepcopy(kwargs["adopted_workspace"]),
        }
        return True


def _thread(**over):
    thread = {
        "id": UNIT_ID,
        "user_id": "user-1",
        "project_id": None,
        "execution_lane": "stateless",
        "status": "created",
        "config_name": "session_base",
        "metadata": {
            "config_override": {
                "llm": {"model": "m"},
                "workspace": {"backend": "virtual"},
            }
        },
    }
    thread.update(over)
    return thread


def _patch(monkeypatch, orch_main, db, *, attach="SENTINEL"):
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    monkeypatch.setattr(
        thread_mount_rows_module, "thread_project_ids", AsyncMock(return_value=[])
    )
    monkeypatch.setattr(
        thread_project_authorization_module,
        "thread_has_knowledge_scope",
        AsyncMock(return_value=False),
    )
    inject = AsyncMock(side_effect=lambda co, **kw: co)
    monkeypatch.setattr(
        dispatch_credentials, "inject_thread_dispatch_credentials", inject
    )
    assembly = AsyncMock(
        return_value=(
            {
                "thread_id": UNIT_ID,
                "config_override": {"llm": {"model": "m"}},
                "resolved_config": None,
                "project_ids": [],
                "datasources": None,
                "config_name": "session_base",
            }
            if attach == "SENTINEL"
            else attach
        )
    )
    monkeypatch.setattr(
        session_attach_payload, "assemble_session_attach_payload", assembly
    )
    return inject, assembly


def _worker_attestation(orch_main, **overrides):
    values = {
        "backing_id": ("k8s-pod:superhuman-remote-worker:" + WORKSPACE_GENERATION),
        "workspace_generation": WORKSPACE_GENERATION,
        "runtime_incarnation": WORKSPACE_RUNTIME,
        "ssh_host_key_fingerprint": WORKSPACE_FINGERPRINT,
        "host": "10.0.0.9",
        "pod_ip": "10.0.0.9",
        "port": 30022,
    }
    values.update(overrides)
    return container_provisioner_module.WorkspaceRuntimeAttestation(**values)


def _patch_worker_attestation(monkeypatch, orch_main, *attestations):
    if not attestations:
        exact = _worker_attestation(orch_main)
        attestations = (exact, exact)
    attest = AsyncMock(side_effect=attestations)
    monkeypatch.setattr(
        container_provisioner_module.container_provisioner,
        "attest_workspace_runtime",
        attest,
    )
    # Every pooled sandbox bundle also needs executor-Pod attestation; default
    # it to success so workspace-focused tests isolate their own refusal.
    # Failure-matrix tests override the claimant mock afterwards.
    _patch_worker_claimant(monkeypatch, orch_main)
    return attest


def _vm_worker_attestation(orch_main, **overrides):
    return _worker_attestation(
        orch_main,
        backing_id=f"k8s-vmi:{WORKSPACE_RUNTIME}",
        host="10.42.1.23",
        pod_ip="10.42.1.23",
        port=22,
        **overrides,
    )


def _patch_vm_worker_attestation(monkeypatch, orch_main, *attestations):
    if not attestations:
        exact = _vm_worker_attestation(orch_main)
        attestations = (exact, exact)
    attest = AsyncMock(side_effect=attestations)
    monkeypatch.setattr(
        vm_provisioner_module.vm_provisioner,
        "attest_workspace_runtime",
        attest,
    )
    _patch_worker_claimant(monkeypatch, orch_main)
    return attest


def _patch_worker_claimant(monkeypatch, orch_main, attest=None):
    """Inject a successful pooled-executor attestation for worker tests.

    Returns the mock so failure cases can override its side effect to a
    403/503 refusal. The mock is installed through the dependencies factory
    so both direct service calls and route-level apps observe it.
    """
    import dataclasses

    mock = attest if attest is not None else AsyncMock(return_value=None)
    # The composition factory takes the application's resources.
    original = sessions_composition.unit_claim_bundle_dependencies

    def _factory(resources):
        deps = original(resources)
        return dataclasses.replace(deps, attest_stateless_claimant=mock)

    monkeypatch.setattr(
        sessions_composition, "unit_claim_bundle_dependencies", _factory
    )
    return mock


def _worker_job_context(container, **extra):
    return {
        "_workspace_contract": {
            "version": 1,
            "requested_backend": "sandbox",
            "assigned_backend": "sandbox",
            "assignment_source": "test",
        },
        "workspace_container": {
            **container,
            "_runtime_incarnation": WORKSPACE_RUNTIME,
        },
        **extra,
    }


def _worker_vm_context(vm, **extra):
    return {
        "_workspace_contract": {
            "version": 1,
            "requested_backend": "vm",
            "assigned_backend": "vm",
            "assignment_source": "test",
        },
        "vm": vm,
        **extra,
    }


def _ready_worker_vm(**overrides):
    vm = {
        "status": "ready",
        "provision_generation": WORKSPACE_GENERATION,
        "identity_authenticated": True,
        "identity_provision_generation": WORKSPACE_GENERATION,
        "vm_uid": "admitted-vm-uid",
        "active_pod_uid": WORKSPACE_RUNTIME,
        "ssh_host_key_fingerprint": WORKSPACE_FINGERPRINT,
        "ssh_ready_source": "provisioner_probe",
        "ssh_host": "10.42.1.22",
        "pod_ip": "10.42.1.22",
        "ssh_port": 22,
    }
    vm.update(overrides)
    return vm


def _adopted_worker_container(orch_main, **overrides):
    attestation = _worker_attestation(orch_main, **overrides)
    return {
        "status": "ready",
        "provisioner": "k8s",
        "host": attestation.host,
        "pod_ip": attestation.pod_ip,
        "port": attestation.port,
        "_runtime_incarnation": attestation.runtime_incarnation,
        "_legacy_k8s_runtime_adoption": {
            "version": 1,
            "runtime_incarnation": attestation.runtime_incarnation,
            "workspace_generation": attestation.workspace_generation,
            "ssh_host_key_fingerprint": (attestation.ssh_host_key_fingerprint),
        },
    }


@pytest.mark.asyncio
async def test_happy_path_returns_watermarks_and_shared_assembly(monkeypatch):
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    inject, assembly = _patch(monkeypatch, orch_main, db)

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    # One SELECT validated the lease AND carried the watermarks.
    assert db.conn.fetchrow.await_count == 3
    assert "run_queue" in db.conn.fetchrow.await_args_list[0].args[0]
    assert out["unit_id"] == UNIT_ID
    assert out["thread_id"] == UNIT_ID
    assert out["unit_kind"] == "session_turn"
    assert out["execution_lane"] == "stateless"
    assert out["watermarks"] == {"input_seq": 41, "consumed_seq": 12}
    # attach came from the ONE shared assembly, called under the datasource
    # lock with the credential-injected override + canonical config name.
    assembly.assert_awaited_once()
    assert assembly.await_args.args == (UNIT_ID,)
    assert assembly.await_args.kwargs["config_name"]  # canonicalized, non-empty
    inject.assert_awaited_once()
    assert db.datasource_lock_calls == [UNIT_ID]
    assert out["attach"]["thread_id"] == UNIT_ID
    assert set(out["attach"]) == {
        "thread_id",
        "config_override",
        "resolved_config",
        "project_ids",
        "datasources",
        "config_name",
    }


@pytest.mark.asyncio
async def test_session_bundle_advertises_batch_settle_beside_attach(monkeypatch):
    """The capability rides at the top level of the bundle. ``attach`` is
    splatted into the agent's ``_attach_session``, and a deployed image without
    the new parameter would refuse every claim (parallel_subagents.md §12)."""
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _patch(monkeypatch, orch_main, db)

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    assert out["session_subagent_batch_settle_contract"] == 1
    assert "session_subagent_batch_settle_contract" not in out["attach"]
    # The operator's fan-out switch rides beside it too, off by default.
    assert out["session_subagent_fanout"] is False
    assert "session_subagent_fanout" not in out["attach"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stored", "carried"),
    [
        ({"v": 1, "id": "set-1", "memory": [{"content": "m"}]}, True),
        ({"v": 2, "id": "set-1"}, False),  # another version: ignored
        (None, False),
    ],
)
async def test_session_bundle_carries_the_pending_memory_set_beside_attach(
    monkeypatch, stored, carried
):
    """Append-only context injection WP4 (D32, B9): the thread's pending
    memory set rides beside ``attach``. Inside it would change the attach
    fingerprint at every turn end and force a re-attach; beside it, a warm
    session gets it too."""
    from orchestrator import main as orch_main

    thread = _thread()
    if stored is not None:
        thread["metadata"] = {**thread["metadata"], "aoci_pending_memory": stored}
    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=thread)
    _patch(monkeypatch, orch_main, db)

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    assert "aoci_pending_memory" not in out["attach"]
    if carried:
        assert out["aoci_pending_memory"] == stored
    else:
        assert "aoci_pending_memory" not in out


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("lanes", "expected"),
    [
        (frozenset(), False),
        (frozenset({"pinned"}), False),
        (frozenset({"stateless"}), True),
        (frozenset({"stateless", "pinned"}), True),
    ],
)
async def test_session_bundle_reads_the_fanout_switch_at_every_claim(
    monkeypatch, lanes, expected
):
    """parallel_subagents.md §12 (WP3c): the switch is the deployment setting
    evaluated for the stateless lane when the bundle is built, never a value
    frozen into the session, so flipping it reaches the next claim. It stays
    beside ``attach``: a deployed ``_attach_session`` has no such keyword."""
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _patch(monkeypatch, orch_main, db)
    resources = orch_main.app.state.resources
    monkeypatch.setattr(
        resources,
        "settings",
        dataclasses.replace(resources.settings, session_subagent_fanout_lanes=lanes),
    )

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(resources),
    )

    assert out["session_subagent_fanout"] is expected
    assert "session_subagent_fanout" not in out["attach"]


@pytest.mark.asyncio
async def test_session_bundle_stolen_during_slow_assembly_is_rejected(monkeypatch):
    """No attach credentials cross the response boundary after a token steal."""

    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _, assembly = _patch(monkeypatch, orch_main, db)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def _slow_assembly(*_args, **_kwargs):
        entered.set()
        await release.wait()
        return {"thread_id": UNIT_ID, "datasources": {"secret": "in-flight"}}

    assembly.side_effect = _slow_assembly
    request_task = asyncio.create_task(
        unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    )
    await asyncio.wait_for(entered.wait(), timeout=2)

    # The reaper/successor owns a newer token by the time assembly returns.
    async def _stolen_fetchval(sql, *_args):
        return None

    db.conn.fetchval.side_effect = _stolen_fetchval
    release.set()

    with pytest.raises(HTTPException) as exc:
        await request_task

    assert exc.value.status_code == 403
    assert exc.value.detail == "Lease validation failed"
    assert db.conn.fetchval.await_count == 1


@pytest.mark.asyncio
async def test_protected_cloud_flip_during_assembly_blocks_final_credentials(
    monkeypatch,
):
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _, assembly = _patch(monkeypatch, orch_main, db)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def _slow_assembly(*_args, **_kwargs):
        entered.set()
        await release.wait()
        return {"thread_id": UNIT_ID, "datasources": {"secret": "in-flight"}}

    assembly.side_effect = _slow_assembly
    request_task = asyncio.create_task(
        unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    )
    await asyncio.wait_for(entered.wait(), timeout=2)
    db._thread["metadata"] = {
        **db._thread["metadata"],
        "protected_cloud": True,
    }
    release.set()

    with pytest.raises(HTTPException) as exc:
        await request_task
    assert exc.value.status_code == 403
    assert exc.value.detail == "Lease validation failed"


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["enabled", "conference"])
@pytest.mark.parametrize("value", [None, 0, "", [], {}, "yes", 1, True])
async def test_malformed_or_pinned_session_class_refuses_claim_credentials(
    monkeypatch,
    field,
    value,
):
    from orchestrator import main as orch_main

    thread = _thread()
    thread["metadata"]["config_override"]["officer"] = {field: value}
    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=thread)
    _patch(monkeypatch, orch_main, db)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc.value.status_code in {403, 409}
    db.conn.fetchval.assert_not_awaited()


@pytest.mark.asyncio
async def test_session_class_flip_during_assembly_blocks_final_credentials(
    monkeypatch,
):
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _, assembly = _patch(monkeypatch, orch_main, db)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def _slow_assembly(*_args, **_kwargs):
        entered.set()
        await release.wait()
        return {"thread_id": UNIT_ID, "datasources": {"secret": "in-flight"}}

    assembly.side_effect = _slow_assembly
    request_task = asyncio.create_task(
        unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    )
    await asyncio.wait_for(entered.wait(), timeout=2)
    db._thread["metadata"]["config_override"]["officer"] = {"enabled": "yes"}
    release.set()

    with pytest.raises(HTTPException) as exc:
        await request_task
    assert exc.value.status_code == 403
    assert exc.value.detail == "Lease validation failed"


@pytest.mark.asyncio
async def test_token_mismatch_and_not_leased_are_one_generic_403(monkeypatch):
    from orchestrator import main as orch_main

    # Wrong token on a live lease.
    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _patch(monkeypatch, orch_main, db)
    with pytest.raises(HTTPException) as exc_token:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=6,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc_token.value.status_code == 403

    # Right token but the row is no longer leased (stolen/completed).
    row = dict(LEASED_ROW, state="queued")
    db2 = FakeDB(run_queue_row=row, thread=_thread())
    _patch(monkeypatch, orch_main, db2)
    with pytest.raises(HTTPException) as exc_state:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc_state.value.status_code == 403

    # Single generic detail: the two cases must be indistinguishable.
    assert exc_token.value.detail == exc_state.value.detail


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
async def test_present_falsey_stop_marker_refuses_credentials(
    monkeypatch, marker_key, value
):
    from orchestrator import main as orch_main

    row = dict(
        LEASED_ROW,
        thread_metadata={marker_key: value},
    )
    db = FakeDB(run_queue_row=row, thread=_thread())
    _patch(monkeypatch, orch_main, db)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc.value.status_code == 403


@pytest.mark.asyncio
async def test_absent_unit_row_404(monkeypatch):
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=None, thread=_thread())
    _patch(monkeypatch, orch_main, db)
    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc.value.status_code == 404

    # Malformed unit id short-circuits to the same 404 (no DataError 500).
    with pytest.raises(HTTPException) as exc2:
        await unit_claim_bundle.claim_bundle_for_unit(
            "not-a-uuid",
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc2.value.status_code == 404


@pytest.mark.asyncio
async def test_wrong_lane_and_unknown_unit_kind_409(monkeypatch):
    from orchestrator import main as orch_main

    # Pinned-lane thread behind a leased session unit.
    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread(execution_lane="pinned"))
    _patch(monkeypatch, orch_main, db)
    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc.value.status_code == 409

    # Vanished thread → same 409 family.
    db2 = FakeDB(run_queue_row=dict(LEASED_ROW), thread=None)
    _patch(monkeypatch, orch_main, db2)
    with pytest.raises(HTTPException) as exc2:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc2.value.status_code == 409

    # Unknown unit kinds carry no attach bundle.
    row = dict(LEASED_ROW, unit_kind="unknown")
    db3 = FakeDB(run_queue_row=row, thread=_thread())
    _patch(monkeypatch, orch_main, db3)
    with pytest.raises(HTTPException) as exc3:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc3.value.status_code == 409


@pytest.mark.asyncio
@pytest.mark.parametrize("refused", [False, True])
async def test_bg_task_bundle_uses_cloud_only_builder(monkeypatch, refused):
    from orchestrator import main as orch_main
    from orchestrator.services import cloud_push_recovery

    db = FakeDB(run_queue_row=dict(LEASED_ROW, unit_kind="bg_task"), thread=_thread())
    _patch(monkeypatch, orch_main, db)
    result = {"unit_id": UNIT_ID, "unit_kind": "bg_task", "obsolete": True}
    builder = AsyncMock(
        return_value=result,
        side_effect=(
            cloud_push_recovery.CloudPushBundleRefused("private refusal reason")
            if refused
            else None
        ),
    )
    monkeypatch.setattr(cloud_push_recovery, "build_cloud_push_bundle", builder)
    attach = AsyncMock(side_effect=AssertionError("session attach is forbidden"))
    monkeypatch.setattr(
        session_attach_payload, "assemble_session_attach_payload", attach
    )
    if refused:
        with pytest.raises(HTTPException) as exc:
            await unit_claim_bundle.claim_bundle_for_unit(
                UNIT_ID,
                lease_token=7,
                pod_name=POD_NAME,
                pod_uid=POD_UID,
                dependencies=sessions_composition.unit_claim_bundle_dependencies(
                    orch_main.app.state.resources
                ),
            )
        assert exc.value.status_code == 403
        assert exc.value.detail == "Lease validation failed"
    else:
        assert (
            await unit_claim_bundle.claim_bundle_for_unit(
                UNIT_ID,
                lease_token=7,
                pod_name=POD_NAME,
                pod_uid=POD_UID,
                dependencies=sessions_composition.unit_claim_bundle_dependencies(
                    orch_main.app.state.resources
                ),
            )
            == result
        )
    builder.assert_awaited_once_with(
        db,
        unit_id=UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        resolve_workspace=ANY,
    )
    assert callable(builder.await_args.kwargs["resolve_workspace"])
    attach.assert_not_awaited()


@pytest.mark.asyncio
async def test_worker_bundle_reuses_job_start_builder_and_rechecks_lease(monkeypatch):
    from orchestrator import main as orch_main

    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {
                "status": "ready",
                "provisioner": "k8s",
                "pod_ip": "10.0.0.8",
            },
            worker_batch_target_wall_seconds=360,
            worker_batch_iteration_cap=9,
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    built = job_runtime_module.JobStartRequest(job_id=UNIT_ID, description="work")
    builder = AsyncMock(return_value=built)
    monkeypatch.setattr(job_start_bundle, "build_job_start_request", builder)
    inherit = AsyncMock(return_value=("proceed", None))
    monkeypatch.setattr(
        job_workspace_authority, "resolve_subjob_inherited_workspace", inherit
    )
    attest = _patch_worker_attestation(monkeypatch, orch_main)

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    # R1.B06: the bundle calls the B05 operation directly now, so the call
    # also carries its injected ``dependencies``. Assert the subject, not
    # the plumbing.
    inherit.assert_awaited_once()
    assert inherit.await_args.args == (job,)
    builder.assert_awaited_once()
    attested_job = builder.await_args.args[0]
    assert attested_job is not job
    assert attested_job["context"]["workspace_container"] == {
        "status": "ready",
        "provisioner": "k8s",
        "pod_ip": "10.0.0.9",
        "host": "10.0.0.9",
        "port": 30022,
        "_runtime_incarnation": WORKSPACE_RUNTIME,
    }
    assert attested_job["config_override"]["workspace"]["remote"]["host"] == (
        "10.0.0.9"
    )
    # R1.B06: the bundle calls job_start_bundle directly, so the call also
    # carries its injected ``dependencies``. The subject of this assertion
    # is the flag.
    assert builder.await_args.kwargs["persist_dispatch_state"] is False
    assert attest.await_count == 2
    assert attest.await_args_list[0].args[0] == WorkspaceOwner.job(UNIT_ID)
    lease_reads = [
        call
        for call in db.conn.fetchval.await_args_list
        if "SELECT EXISTS (SELECT 1 FROM run_queue" in call.args[0]
    ]
    assert len(lease_reads) == 1
    assert lease_reads[0].args[1:] == (UNIT_ID, 7)
    assert out == {
        "unit_id": UNIT_ID,
        "job_id": UNIT_ID,
        "unit_kind": "worker_batch",
        "execution_lane": "stateless",
        "job": {
            "job_id": UNIT_ID,
            "description": "work",
            "config_name": "worker_base",
            "workspace_generation": WORKSPACE_GENERATION,
            "workspace_runtime_incarnation": WORKSPACE_RUNTIME,
            "workspace_ssh_host_key_fingerprint": WORKSPACE_FINGERPRINT,
            "workspace_owner_kind": "job",
            "workspace_owner_id": UNIT_ID,
        },
        "batch": {
            "target_wall_seconds": 360.0,
            "iteration_cap": 9,
            "min_wall_seconds": 300.0,
        },
    }


NOTICE_ID = "6f1c2f0d-0a11-4c5e-9d43-8a3f0f535a10"


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["snapshot", "kept"])
async def test_stateless_resume_carries_a_pending_notice(monkeypatch, source):
    """The worker's resume input is this bundle: the two keys ride in the
    job's ``context``, which the worker merges into the metadata it hands the
    agent. The notice is cleared only once a checkpoint that took it in is
    acknowledged (``test_supervisor_guidance``), not here."""

    from agent.api.models import JobStartRequest as AgentJobStartRequest
    from agent.api.turn_executor import StatelessTurnExecutor
    from orchestrator import main as orch_main
    from orchestrator.services import job_workspace_restore_record
    from shared.workspace_restore_notice import KEPT_NOTICE, RESTORED_NOTICE

    record = {"notice_pending": True, "notice_id": NOTICE_ID, "source": source}
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {"status": "ready", "provisioner": "k8s", "pod_ip": "10.0.0.8"},
            workspace_restore=record,
            queued_feedback="the dev server is on 3001 now",
        ),
    }
    db = FakeDB(
        run_queue_row=dict(LEASED_ROW, unit_kind="worker_batch"), thread=None, job=job
    )
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    # The builder passes the job's context on, as build_job_start_request does.
    built = job_runtime_module.JobStartRequest(
        job_id=UNIT_ID,
        description="work",
        context={
            "workspace_restore": record,
            "queued_feedback": "the dev server is on 3001 now",
        },
    )
    monkeypatch.setattr(
        job_start_bundle, "build_job_start_request", AsyncMock(return_value=built)
    )
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    _patch_worker_attestation(monkeypatch, orch_main)
    clear = AsyncMock()
    monkeypatch.setattr(job_workspace_restore_record, "clear_restore_notice", clear)

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    text = KEPT_NOTICE if source == "kept" else RESTORED_NOTICE
    assert out["job"]["context"]["workspace_notice"] == text
    assert out["job"]["context"]["workspace_notice_id"] == NOTICE_ID
    # Parsed as the worker parses it (``_parse_worker_bundle``).
    metadata = StatelessTurnExecutor._worker_job_metadata(
        AgentJobStartRequest.model_validate(out["job"])
    )
    assert metadata["workspace_notice"] == text
    assert metadata["workspace_notice_id"] == NOTICE_ID
    assert metadata["queued_feedback"] == "the dev server is on 3001 now"
    clear.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_stateless_bundle_without_a_pending_notice_has_no_notice_keys(
    monkeypatch,
):
    from orchestrator import main as orch_main

    record = {"notice_pending": False, "notice_id": NOTICE_ID, "source": "kept"}
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {"status": "ready", "provisioner": "k8s", "pod_ip": "10.0.0.8"},
            workspace_restore=record,
        ),
    }
    db = FakeDB(
        run_queue_row=dict(LEASED_ROW, unit_kind="worker_batch"), thread=None, job=job
    )
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    built = job_runtime_module.JobStartRequest(
        job_id=UNIT_ID, description="work", context={"workspace_restore": record}
    )
    monkeypatch.setattr(
        job_start_bundle, "build_job_start_request", AsyncMock(return_value=built)
    )
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    _patch_worker_attestation(monkeypatch, orch_main)

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    assert out["job"]["context"] == {"workspace_restore": record}


RESTORE_RECORD_HELD = {
    "attempts": 5,
    "last_error": "snapshot extraction failed on restore",
    "held": True,
    "held_at": "2026-12-01T11:00:00+00:00",
}
OPEN_IDLE_RELEASE = {
    "release_id": "8a3f0f53-5a10-4c5e-9d43-6f1c2f0d0a11",
    "phase": "quiesced",
    "wait_status": "pending_review",
    "episode_id": "1f0c6a59-3a38-4c63-8d7c-0b1d0e9f2b22",
    "episode_revision": 3,
    "runtime_incarnation": WORKSPACE_RUNTIME,
    "workspace_generation": WORKSPACE_GENERATION,
    "ssh_host_key_fingerprint": WORKSPACE_FINGERPRINT,
    "recorded_at": "2026-12-01T10:00:00+00:00",
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("marker", "extra"),
    [
        (True, {}),
        (True, {"workspace_restore": RESTORE_RECORD_HELD}),
        (False, {"idle_release": OPEN_IDLE_RELEASE}),
    ],
    ids=["not_restored", "held", "under_a_release"],
)
async def test_the_worker_claim_refuses_a_job_under_restore(monkeypatch, marker, extra):
    """The last fence: a runnable unit of a job whose own workspace needs the
    wake (not restored, held, or under a release whose quiesce may still be
    stopping its processes) gets no bundle and no authorization."""
    from orchestrator import main as orch_main

    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {
                "status": "ready",
                "provisioner": "k8s",
                "pod_ip": "10.0.0.8",
                "_snapshot_restore_required": marker,
            },
            **extra,
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    builder = AsyncMock(
        return_value=job_runtime_module.JobStartRequest(
            job_id=UNIT_ID, description="work"
        )
    )
    monkeypatch.setattr(job_start_bundle, "build_job_start_request", builder)
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    attest = _patch_worker_attestation(monkeypatch, orch_main)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )

    assert exc.value.status_code == 409
    assert exc.value.detail == "Job workspace authority is not ready"
    builder.assert_not_awaited()
    attest.assert_not_awaited()
    authorizations = [
        call
        for call in db.conn.fetchval.await_args_list
        if "worker_batch_attempts" in call.args[0]
    ]
    assert authorizations == []


@pytest.mark.asyncio
async def test_the_worker_claim_admits_a_job_under_a_release_record_of_another_pod(
    monkeypatch,
):
    """A restore made the job's current Pod; the release record left over
    names the Pod the release deleted. The wake leaves that record alone and
    answers READY, so neither fence (the first read nor the final re-read)
    refuses the job for it."""
    from orchestrator import main as orch_main

    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {
                "status": "ready",
                "provisioner": "k8s",
                "pod_ip": "10.0.0.8",
                "_snapshot_restore_required": False,
            },
            idle_release={
                **OPEN_IDLE_RELEASE,
                "phase": "settling",
                "runtime_incarnation": "33333333-3333-4333-8333-333333333333",
            },
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    built = job_runtime_module.JobStartRequest(job_id=UNIT_ID, description="work")
    builder = AsyncMock(return_value=built)
    monkeypatch.setattr(job_start_bundle, "build_job_start_request", builder)
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    attest = _patch_worker_attestation(monkeypatch, orch_main)

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    builder.assert_awaited_once()
    assert attest.await_count == 2
    assert out["job"]["job_id"] == UNIT_ID
    assert out["job"]["workspace_runtime_incarnation"] == WORKSPACE_RUNTIME


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("container", "extra"),
    [
        ({"_snapshot_restore_required": True}, {}),
        ({}, {"idle_release": OPEN_IDLE_RELEASE}),
    ],
    ids=["restore_marker", "release_record"],
)
async def test_the_worker_claim_refuses_a_job_that_needs_the_wake_by_its_final_read(
    monkeypatch, container, extra
):
    """A restore marker or a release record written while the bundle is
    assembled is caught by the final re-read of the job's own row: nothing
    else in the row changes, so no other check of that read refuses it."""
    from orchestrator import main as orch_main

    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {"status": "ready", "provisioner": "k8s", "pod_ip": "10.0.0.8"}
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    built = job_runtime_module.JobStartRequest(job_id=UNIT_ID, description="work")

    async def build(*_args, **_kwargs):
        # The first read of the row has passed every fence; the release or
        # the restore lands while the bundle is built.
        changed = deepcopy(job)
        changed["context"]["workspace_container"].update(container)
        changed["context"].update(extra)
        db._job = changed
        return built

    builder = AsyncMock(side_effect=build)
    monkeypatch.setattr(job_start_bundle, "build_job_start_request", builder)
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    _patch_worker_attestation(monkeypatch, orch_main)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )

    assert exc.value.status_code == 409
    assert exc.value.detail == "Job workspace contract changed during bundle assembly"
    builder.assert_awaited_once()
    db.conn.fetchval.assert_not_awaited()


def _refusing_worker_claim(
    monkeypatch, orch_main, built, *, checkpoint=False, commands_on=True
):
    """A leased worker claim whose start bundle returns ``built``."""

    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {"status": "ready", "provisioner": "k8s", "pod_ip": "10.0.0.8"}
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    # Whether the job ran before: the claim resumed it, and a refusal keeps
    # its workspace.
    db.job_has_checkpoint = AsyncMock(return_value=checkpoint)
    db.merge_job_context = AsyncMock()
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    monkeypatch.setattr(
        job_start_bundle, "build_job_start_request", AsyncMock(return_value=built)
    )
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    attest = _patch_worker_attestation(monkeypatch, orch_main)
    refuse = AsyncMock(return_value=True)
    dependencies = dataclasses.replace(
        sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
        refuse_job_start=refuse,
        completion_commands_enabled=lambda: commands_on,
    )
    return db, attest, refuse, dependencies


@pytest.fixture
def scrub(monkeypatch):
    """The file scrub; ``scrub.shells`` is the job's shell retirement."""
    from orchestrator.services import (
        managed_repository_process_retirement,
        refused_workspace_credentials,
    )

    run = AsyncMock(return_value=True)
    run.shells = AsyncMock(return_value=True)
    monkeypatch.setattr(
        managed_repository_process_retirement, "scrub_workspace_credentials", run
    )
    monkeypatch.setattr(refused_workspace_credentials, "retire_job_shells", run.shells)
    return run


@pytest.mark.asyncio
@pytest.mark.parametrize("checkpoint", [False, True], ids=["start", "resume"])
async def test_a_refused_worker_start_fails_the_job_under_the_claim_lease(
    monkeypatch, checkpoint, scrub
):
    """Connector drivers decision 34: the build stays read-only, and the
    refusal is admitted as this lease's terminal report."""
    from orchestrator import main as orch_main

    refusal = job_start_bundle.JobStartRefusal(
        "connector_unavailable", "connector_unavailable"
    )
    db, attest, refuse, dependencies = _refusing_worker_claim(
        monkeypatch, orch_main, refusal, checkpoint=checkpoint
    )

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=dependencies,
        )

    assert exc.value.status_code == 409
    assert exc.value.detail == "Job bundle assembly refused"
    refuse.assert_awaited_once_with(
        UNIT_ID,
        reason="connector_unavailable",
        message="connector_unavailable",
        resume=checkpoint,
        lease_token=7,
    )
    db.job_has_checkpoint.assert_awaited_once_with(UNIT_ID)
    if checkpoint:
        # A revoked resume keeps the workspace and scrubs SRW's credentials
        # from it, through the endpoint this claim attested; the job's shell
        # is retired under this claim's lease.
        scrub.assert_awaited_once_with(
            host="10.0.0.9", port=30022, host_key_fingerprint=WORKSPACE_FINGERPRINT
        )
        shell_job, shell_target = scrub.shells.await_args.args
        assert shell_job == UNIT_ID
        assert shell_target.shell_owner_token == 7
        assert shell_target.runtime_incarnation == WORKSPACE_RUNTIME
        db.merge_job_context.assert_awaited_once()
    else:
        # A fresh start is torn down whole.
        scrub.assert_not_awaited()
        db.merge_job_context.assert_not_awaited()
    # No credential crosses the boundary: the confirming attestation and the
    # final lease recheck never run.
    assert attest.await_count == 1
    assert not any(
        "SELECT EXISTS (SELECT 1 FROM run_queue" in call.args[0]
        for call in db.conn.fetchval.await_args_list
    )


@pytest.mark.asyncio
async def test_a_worker_refusal_that_was_not_admitted_scrubs_nothing(
    monkeypatch, scrub
):
    from orchestrator import main as orch_main

    refusal = job_start_bundle.JobStartRefusal(
        "connector_unavailable", "connector_unavailable"
    )
    db, _attest, refuse, dependencies = _refusing_worker_claim(
        monkeypatch, orch_main, refusal, checkpoint=True
    )
    refuse.return_value = False

    with pytest.raises(HTTPException):
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=dependencies,
        )

    refuse.assert_awaited_once()
    scrub.assert_not_awaited()
    scrub.shells.assert_not_awaited()
    db.merge_job_context.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_refusal_that_revokes_nothing_keeps_the_resumed_workspace_whole(
    monkeypatch, scrub
):
    from orchestrator import main as orch_main

    refusal = job_start_bundle.JobStartRefusal("unrouted_model", "no endpoint")
    _db, _attest, refuse, dependencies = _refusing_worker_claim(
        monkeypatch, orch_main, refusal, checkpoint=True
    )

    with pytest.raises(HTTPException):
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=dependencies,
        )

    assert refuse.await_args.kwargs["resume"] is True
    scrub.assert_not_awaited()


@pytest.mark.asyncio
async def test_with_completion_commands_off_a_worker_refusal_only_refuses_the_claim(
    monkeypatch, scrub
):
    from orchestrator import main as orch_main

    refusal = job_start_bundle.JobStartRefusal(
        "connector_unavailable", "connector_unavailable"
    )
    db, _attest, refuse, dependencies = _refusing_worker_claim(
        monkeypatch, orch_main, refusal, checkpoint=True, commands_on=False
    )

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=dependencies,
        )

    assert exc.value.status_code == 409
    db.job_has_checkpoint.assert_not_awaited()
    refuse.assert_not_awaited()
    scrub.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_worker_bundle_that_is_not_ready_is_not_a_refusal(monkeypatch):
    from orchestrator import main as orch_main

    _db, _attest, refuse, dependencies = _refusing_worker_claim(
        monkeypatch, orch_main, None
    )

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=dependencies,
        )

    assert exc.value.status_code == 409
    refuse.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("checkpoint", [False, True], ids=["start", "resume"])
@pytest.mark.parametrize("definitive", [True, False], ids=["refused", "pending"])
async def test_a_bind_refused_in_the_claim_transaction_fails_the_job(
    monkeypatch, definitive, checkpoint, scrub
):
    """A bind or provider mint that failed for good refuses the claim in its
    transaction; the job then fails under the same lease. A pending one only
    refuses this claim, as before."""
    from orchestrator import main as orch_main
    from orchestrator.services import connector_bind_time, connector_credential_leases

    built = job_runtime_module.JobStartRequest(job_id=UNIT_ID, description="work")
    _db, _attest, refuse, dependencies = _refusing_worker_claim(
        monkeypatch, orch_main, built, checkpoint=checkpoint
    )
    error = (
        connector_bind_time.BindTimeRefused("connector 'gitea' failed to bind")
        if definitive
        else connector_bind_time.BindTimePending("still binding")
    )
    monkeypatch.setattr(
        connector_credential_leases, "prepare_lease_delivery", AsyncMock()
    )
    monkeypatch.setattr(connector_credential_leases, "needs_leases", lambda _e: True)
    monkeypatch.setattr(
        connector_credential_leases,
        "deliver_connector_leases",
        AsyncMock(side_effect=error),
    )

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=dependencies,
        )

    assert exc.value.status_code == 409
    assert exc.value.detail == "Job bundle assembly refused"
    if definitive:
        refuse.assert_awaited_once_with(
            UNIT_ID,
            reason="connector_bind_refused",
            message="connector 'gitea' failed to bind",
            resume=checkpoint,
            lease_token=7,
        )
        assert scrub.await_count == (1 if checkpoint else 0)
    else:
        refuse.assert_not_awaited()
        scrub.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_message_of_a_refused_bind_has_no_half_credential(monkeypatch, scrub):
    """The error is cut at 1000 characters, here in the middle of the token."""
    from orchestrator import main as orch_main
    from orchestrator.services import connector_bind_time, connector_credential_leases

    built = job_runtime_module.JobStartRequest(job_id=UNIT_ID, description="work")
    _db, _attest, refuse, dependencies = _refusing_worker_claim(
        monkeypatch, orch_main, built, checkpoint=False
    )
    error = "x" * 976 + " https://oauth2:9f86d081884c7d65@git.local/r failed"
    monkeypatch.setattr(
        connector_credential_leases, "prepare_lease_delivery", AsyncMock()
    )
    monkeypatch.setattr(connector_credential_leases, "needs_leases", lambda _e: True)
    monkeypatch.setattr(
        connector_credential_leases,
        "deliver_connector_leases",
        AsyncMock(side_effect=connector_bind_time.BindTimeRefused(error)),
    )

    with pytest.raises(HTTPException):
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=dependencies,
        )

    message = refuse.await_args.kwargs["message"]
    assert message.startswith("x" * 976)
    assert "9f86" not in message
    assert len(message) <= 1000


def test_the_claim_bundle_routes_refusals_to_the_completion_ledger():
    from orchestrator import main as orch_main
    from orchestrator.services import job_completion

    dependencies = sessions_composition.unit_claim_bundle_dependencies(
        orch_main.app.state.resources
    )

    assert dependencies.refuse_job_start.__wrapped__ is job_completion.refuse_job_start


@pytest.mark.asyncio
async def test_a_stateless_job_claim_never_waits_on_a_bind(monkeypatch):
    """D6 re-review: the dispatcher's preflight already held the job until
    its registered drivers bound, so the claim prepares with no bind wait."""
    from orchestrator import main as orch_main
    from orchestrator.services import connector_credential_leases

    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {"status": "ready", "provisioner": "k8s", "pod_ip": "10.0.0.8"}
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    built = job_runtime_module.JobStartRequest(job_id=UNIT_ID, description="work")
    monkeypatch.setattr(
        job_start_bundle, "build_job_start_request", AsyncMock(return_value=built)
    )
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    _patch_worker_attestation(monkeypatch, orch_main)
    prepare = AsyncMock()
    monkeypatch.setattr(connector_credential_leases, "prepare_lease_delivery", prepare)

    await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    prepare.assert_awaited_once()
    assert prepare.await_args.kwargs["bind_wait"] == 0


@pytest.mark.asyncio
async def test_worker_vm_bundle_uses_attested_endpoint_and_stamps_host_key_pin(
    monkeypatch,
):
    from orchestrator import main as orch_main

    monkeypatch.setenv("VM_MODE", "same-cluster")
    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "vm"}},
        "context": _worker_vm_context(
            _ready_worker_vm(
                vm_uid="33333333-3333-4333-8333-333333333333",
                rootdisk_pvc_uid="55555555-5555-4555-8555-555555555555",
            ),
            worker_batch_target_wall_seconds=420,
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    builder = AsyncMock(
        return_value=job_runtime_module.JobStartRequest(
            job_id=UNIT_ID, description="vm work"
        )
    )
    monkeypatch.setattr(job_start_bundle, "build_job_start_request", builder)
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    attest = _patch_vm_worker_attestation(monkeypatch, orch_main)

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    assert attest.await_count == 2
    assert all(call.args == (UNIT_ID,) for call in attest.await_args_list)
    attested_job = builder.await_args.args[0]
    exact_vm = attested_job["context"]["vm"]
    assert exact_vm["ssh_host"] == "10.42.1.23"
    assert exact_vm["pod_ip"] == "10.42.1.23"
    assert exact_vm["ssh_port"] == 22
    assert exact_vm["provision_generation"] == WORKSPACE_GENERATION
    assert exact_vm["active_pod_uid"] == WORKSPACE_RUNTIME
    assert exact_vm["ssh_host_key_fingerprint"] == WORKSPACE_FINGERPRINT
    remote = attested_job["config_override"]["workspace"]["remote"]
    assert remote["host"] == "10.42.1.23"
    assert remote["port"] == 22
    assert out["job"]["workspace_generation"] == WORKSPACE_GENERATION
    assert out["job"]["workspace_runtime_incarnation"] == WORKSPACE_RUNTIME
    assert out["job"]["workspace_ssh_host_key_fingerprint"] == WORKSPACE_FINGERPRINT
    assert out["batch"]["target_wall_seconds"] == 420.0


@pytest.mark.asyncio
async def test_worker_vm_bundle_refuses_external_topology(monkeypatch):
    from orchestrator import main as orch_main

    monkeypatch.setenv("VM_MODE", "external")
    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "vm"}},
        "context": _worker_vm_context(_ready_worker_vm()),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    _patch_worker_claimant(monkeypatch, orch_main)
    builder = AsyncMock()
    monkeypatch.setattr(job_start_bundle, "build_job_start_request", builder)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )

    assert exc.value.status_code == 409
    assert exc.value.detail == "Job workspace contract is not stateless-compatible"
    builder.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "vm_updates",
    [
        {"identity_authenticated": False},
        {"ssh_host_key_fingerprint": None},
    ],
    ids=["not-ready-identity", "absent-pin"],
)
async def test_worker_vm_bundle_refuses_incomplete_ready_context(
    monkeypatch, vm_updates
):
    from orchestrator import main as orch_main

    monkeypatch.setenv("VM_MODE", "same-cluster")
    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "vm"}},
        "context": _worker_vm_context(_ready_worker_vm(**vm_updates)),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    builder = AsyncMock()
    monkeypatch.setattr(job_start_bundle, "build_job_start_request", builder)
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    attest = _patch_vm_worker_attestation(monkeypatch, orch_main)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )

    assert exc.value.status_code == 409
    assert exc.value.detail == "Stateless worker VM workspace is not Kubernetes-ready"
    attest.assert_not_awaited()
    builder.assert_not_awaited()


@pytest.mark.asyncio
async def test_worker_bundle_stolen_during_assembly_is_rejected(monkeypatch):
    from orchestrator import main as orch_main

    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {
                "status": "ready",
                "provisioner": "k8s",
                "host": "workspace.example",
            }
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)

    async def _stolen_worker_fetchval(sql, *_args):
        if "SELECT EXISTS (SELECT 1 FROM run_queue" in sql:
            return False
        if "SELECT 1 FROM run_queue WHERE unit_id" in sql:
            return None
        if "UPDATE worker_batch_attempts SET bundle_authorized_at" in sql:
            return None
        raise AssertionError(f"unexpected fetchval SQL: {sql}")

    db.conn.fetchval.side_effect = _stolen_worker_fetchval
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    monkeypatch.setattr(
        job_start_bundle,
        "build_job_start_request",
        AsyncMock(
            return_value=job_runtime_module.JobStartRequest(
                job_id=UNIT_ID, description="secret-bearing"
            )
        ),
    )
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    _patch_worker_attestation(monkeypatch, orch_main)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )

    assert exc.value.status_code == 403
    assert exc.value.detail == "Lease validation failed"


@pytest.mark.asyncio
async def test_worker_bundle_rejects_rotated_repository_authority(monkeypatch):
    """A repository authority rotated during assembly invalidates the bundle.

    The lease can still be exactly ours while the credentials the builder
    already baked into the bundle have been revoked underneath it, so this
    recheck is independent of the lease recheck above.
    """
    from orchestrator import main as orch_main

    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {
                "status": "ready",
                "provisioner": "k8s",
                "pod_ip": "10.0.0.8",
            }
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    db.managed_repository_authorities_are_current.return_value = False
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    credentials = [
        {
            "authority_id": "11111111-1111-4111-8111-111111111111",
            "generation": 3,
            "repo_name": "job-stateless",
            "access_mode": "write",
            "private_key": "hidden-runtime-bearer",
        }
    ]
    monkeypatch.setattr(
        job_start_bundle,
        "build_job_start_request",
        AsyncMock(
            return_value=job_runtime_module.JobStartRequest(
                job_id=UNIT_ID,
                description="secret-bearing",
                managed_repository_credentials=credentials,
            )
        ),
    )
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    _patch_worker_attestation(monkeypatch, orch_main)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )

    assert exc.value.status_code == 409
    assert exc.value.detail == "Job repository authority changed during bundle assembly"
    # The lease was still exactly ours; only the authority moved.
    db.conn.fetchval.assert_awaited_once()
    db.managed_repository_authorities_are_current.assert_awaited_once_with(credentials)


@pytest.mark.asyncio
@pytest.mark.parametrize("commands_on", [False, True])
async def test_worker_bundle_rejects_workspace_drift_after_slow_assembly(
    monkeypatch, commands_on
):
    from orchestrator import main as orch_main

    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {
                "status": "ready",
                "provisioner": "k8s",
                "pod_ip": "10.0.0.8",
            }
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    monkeypatch.setattr(
        job_start_bundle,
        "build_job_start_request",
        AsyncMock(
            return_value=job_runtime_module.JobStartRequest(
                job_id=UNIT_ID, description="x"
            )
        ),
    )
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    initial = _worker_attestation(orch_main)
    changed = _worker_attestation(
        orch_main,
        runtime_incarnation="33333333-3333-4333-8333-333333333333",
    )
    _patch_worker_attestation(monkeypatch, orch_main, initial, changed)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=dataclasses.replace(
                sessions_composition.unit_claim_bundle_dependencies(
                    orch_main.app.state.resources
                ),
                completion_commands_enabled=lambda: commands_on,
            ),
        )

    assert exc.value.status_code == 409
    # Without durable reports nothing could hold the Job for its workspace.
    message = "Stateless worker workspace authority unavailable"
    assert exc.value.detail == (
        {"code": "workspace_unavailable", "message": message}
        if commands_on
        else message
    )
    db.conn.fetchval.assert_not_awaited()


@pytest.mark.asyncio
async def test_inherited_worker_attests_parent_but_keeps_child_tmux_owner(monkeypatch):
    from orchestrator import main as orch_main

    parent_id = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "parent_job_id": parent_id,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {
                "status": "ready",
                "provisioner": "k8s",
                "host": "stale.example",
            },
            inherits_parent_workspace=True,
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    builder = AsyncMock(
        return_value=job_runtime_module.JobStartRequest(
            job_id=UNIT_ID, description="child"
        )
    )
    monkeypatch.setattr(job_start_bundle, "build_job_start_request", builder)
    attest = _patch_worker_attestation(monkeypatch, orch_main)

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    assert attest.await_count == 2
    assert all(
        call.args[0] == WorkspaceOwner.job(parent_id) for call in attest.await_args_list
    )
    assert builder.await_args.args[0]["context"]["workspace_container"]["host"] == (
        "10.0.0.9"
    )
    assert out["job"]["job_id"] == UNIT_ID
    assert out["job"]["workspace_owner_kind"] == "job"
    assert out["job"]["workspace_owner_id"] == parent_id


@pytest.mark.asyncio
async def test_pre_0175_inherited_worker_final_reread_converges_parent(monkeypatch):
    from orchestrator import main as orch_main

    parent_id = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
    row = dict(LEASED_ROW, unit_kind="worker_batch")
    parent = {
        "id": parent_id,
        "status": "waiting",
        "execution_lane": "pinned",
        "config_override": {"workspace": {"backend": "container"}},
        # Exact previous-release parent runtime: neither contract nor UID.
        "context": {
            "workspace_container": {
                "status": "ready",
                "provisioner": "k8s",
                "host": "10.0.0.7",
                "pod_ip": "10.0.0.7",
                "port": 30022,
            }
        },
    }
    child = {
        "id": UNIT_ID,
        "parent_job_id": parent_id,
        "status": "created",
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "container"}},
        # Exact pre-0175 child shape: the inherited snapshot has no contract,
        # adoption marker or Pod UID. Only the live parent may supply them.
        "context": {
            "inherits_parent_workspace": True,
            "workspace_container": {
                "status": "ready",
                "provisioner": "k8s",
                "pod_ip": "10.0.0.7",
                "port": 30022,
            },
        },
    }
    db = MultiJobFakeDB(run_queue_row=row, jobs=[parent, child])
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    builder = AsyncMock(
        return_value=job_runtime_module.JobStartRequest(
            job_id=UNIT_ID, description="child"
        )
    )
    monkeypatch.setattr(job_start_bundle, "build_job_start_request", builder)
    exact = _worker_attestation(orch_main)
    attest = _patch_worker_attestation(
        monkeypatch, orch_main, exact, exact, exact, exact, exact, exact, exact
    )

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    builder.assert_awaited_once()
    assert any(
        "UPDATE worker_batch_attempts SET bundle_authorized_at" in call.args[0]
        for call in db.conn.fetchval.await_args_list
    )
    assert out["job"]["workspace_owner_id"] == parent_id
    assert out["job"]["workspace_runtime_incarnation"] == WORKSPACE_RUNTIME
    assert attest.await_count == 7
    assert all(
        call.args[0] == WorkspaceOwner.job(parent_id) for call in attest.await_args_list
    )
    # The historical child row remains a snapshot; both the initial and final
    # contract checks obtained current authority from the parent overlay.
    stored_child = await db.get_job(UNIT_ID)
    assert "_runtime_incarnation" not in stored_child["context"]["workspace_container"]
    stored_parent = await db.get_job(parent_id)
    assert (
        stored_parent["context"]["workspace_container"]["_runtime_incarnation"]
        == WORKSPACE_RUNTIME
    )
    assert len(db.adoption_calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["replacement", "tier"], ids=["pod", "tier"])
async def test_inherited_worker_rejects_parent_change_after_assembly(
    monkeypatch, change
):
    from orchestrator import main as orch_main

    parent_id = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
    row = dict(LEASED_ROW, unit_kind="worker_batch")
    parent = {
        "id": parent_id,
        "status": "waiting",
        "execution_lane": "pinned",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(_adopted_worker_container(orch_main)),
    }
    child = {
        "id": UNIT_ID,
        "parent_job_id": parent_id,
        "status": "created",
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": {
            "inherits_parent_workspace": True,
            "workspace_container": {
                "status": "ready",
                "provisioner": "k8s",
                "pod_ip": "10.0.0.7",
                "port": 30022,
            },
        },
    }
    db = MultiJobFakeDB(run_queue_row=row, jobs=[parent, child])
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    builder = AsyncMock(
        return_value=job_runtime_module.JobStartRequest(
            job_id=UNIT_ID, description="child"
        )
    )
    monkeypatch.setattr(job_start_bundle, "build_job_start_request", builder)
    predecessor = _worker_attestation(orch_main)
    replacement = _worker_attestation(
        orch_main,
        runtime_incarnation="33333333-3333-4333-8333-333333333333",
        workspace_generation="44444444-4444-4444-8444-444444444444",
        host="10.0.0.10",
        pod_ip="10.0.0.10",
    )
    calls = 0

    async def attest(owner):
        nonlocal calls
        assert owner == WorkspaceOwner.job(parent_id)
        calls += 1
        if calls == 4:
            if change == "replacement":
                db.jobs[parent_id]["context"]["workspace_container"] = (
                    _adopted_worker_container(
                        orch_main,
                        runtime_incarnation=replacement.runtime_incarnation,
                        workspace_generation=replacement.workspace_generation,
                        host=replacement.host,
                        pod_ip=replacement.pod_ip,
                    )
                )
            else:
                db.jobs[parent_id]["config_override"] = {"workspace": {"backend": "vm"}}
                db.jobs[parent_id]["context"] = {
                    "_workspace_contract": {
                        "version": 1,
                        "requested_backend": "vm",
                        "assigned_backend": "vm",
                        "assignment_source": "operator",
                    },
                    "vm": {
                        "status": "ready",
                        "ssh_host": "vm.internal",
                        "ssh_port": 22,
                        "provision_generation": (
                            "55555555-5555-4555-8555-555555555555"
                        ),
                    },
                }
            # The replacement/tier transition begins just after the final live
            # attestation used by assembly, forcing the database reread fence.
            return predecessor
        return replacement if change == "replacement" and calls >= 5 else predecessor

    monkeypatch.setattr(
        container_provisioner_module.container_provisioner,
        "attest_workspace_runtime",
        AsyncMock(side_effect=attest),
    )
    _patch_worker_claimant(monkeypatch, orch_main)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )

    assert exc.value.status_code == 409
    assert exc.value.detail == "Job workspace contract changed during bundle assembly"
    builder.assert_awaited_once()
    db.conn.fetchval.assert_not_awaited()


@pytest.mark.asyncio
async def test_stateless_bundle_refusal_never_mutates_job_status(monkeypatch):
    from orchestrator import main as orch_main

    db = MagicMock()
    db.update_job_status = AsyncMock()
    # No execution snapshot, so the build reaches the connector check.
    db.fetchrow = AsyncMock(return_value=None)
    resolve = AsyncMock(side_effect=HTTPException(status_code=409, detail="revoked"))
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    monkeypatch.setattr(
        job_datasource_selection_module, "resolve_authorized_job_datasources", resolve
    )

    built = await job_start_bundle.build_job_start_request(
        {
            "id": UNIT_ID,
            "description": "work",
            "context": {},
            "config_override": {"workspace": {"backend": "sandbox"}},
        },
        persist_dispatch_state=False,
        dependencies=preparation_composition.job_start_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    resolve.assert_awaited_once()
    # Handed back for the claimant's lease-fenced report, never written here.
    assert built == job_start_bundle.JobStartRefusal(
        "connector_unavailable", "connector_unavailable"
    )
    db.update_job_status.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["sandbox", "vm", "future-tier", None])
async def test_non_lite_workspace_refused_before_attach_assembly(monkeypatch, backend):
    from orchestrator import main as orch_main

    metadata = (
        {"config_override": {"workspace": {"backend": backend}}}
        if backend is not None
        else {}
    )
    db = FakeDB(
        run_queue_row=dict(LEASED_ROW),
        thread=_thread(metadata=metadata),
    )
    inject, assembly = _patch(monkeypatch, orch_main, db)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )

    assert exc.value.status_code == 409
    assert "virtual/none" in str(exc.value.detail)
    inject.assert_not_awaited()
    assembly.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "physical_evidence",
    [
        {"workspace_container": {"status": "ready", "pod_ip": "10.0.0.8"}},
        {"vm": {"status": "provisioning", "provision_generation": "g1"}},
    ],
    ids=["sandbox-upgrade", "vm-upgrade"],
)
async def test_upgraded_lite_claim_refused_before_credentials_or_assembly(
    monkeypatch, physical_evidence
):
    from orchestrator import main as orch_main

    metadata = {
        "config_override": {"workspace": {"backend": "virtual"}},
        **physical_evidence,
    }
    db = FakeDB(
        run_queue_row=dict(LEASED_ROW),
        thread=_thread(metadata=metadata),
    )
    inject, assembly = _patch(monkeypatch, orch_main, db)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )

    assert exc.value.status_code == 409
    assert "virtual/none" in str(exc.value.detail)
    inject.assert_not_awaited()
    assembly.assert_not_awaited()
    assert db.datasource_lock_calls == []


SEED_FROM = {"backend": "virtual", "prefix": f"threads/{UNIT_ID}/", "binding": None}
SEED_CAPABLE = frozenset({"workspace_upgrade_seed.v1"})
S3_STORE = {"type": "s3", "root": "srw-workspaces", "config": {"endpoint": "e"}}


def _seed_pending_thread(seed_from=SEED_FROM, *, status="ready"):
    """An upgraded Session that still owes its copy: Ready (the binding and
    endpoint the Ready step writes) unless ``status`` names an earlier step."""
    metadata = {
        "config_override": {
            "llm": {"model": "m"},
            "workspace": {"backend": "sandbox"},
        },
    }
    if status == "ready":
        metadata["_workspace_binding"] = {
            "generation": WORKSPACE_GENERATION,
            "kind": "remote",
            "backing_id": "k8s-pvc:agent-workspaces:pvc-uid",
            "ssh_host_key_fingerprint": WORKSPACE_FINGERPRINT,
        }
        container = {
            "status": "ready",
            "provisioner": "k8s",
            "pod_ip": "10.0.0.8",
            "pod_port": 22,
            "pod_name": "ws-thread-bbbbbbbb-bbb",
            "namespace": "agent-workspaces",
            "_runtime_incarnation": WORKSPACE_RUNTIME,
            "_canvas_workspace_generation": WORKSPACE_GENERATION,
        }
    else:
        container = {
            "status": status,
            "provisioner": "k8s",
            "_runtime_creation": {
                "generation": "33333333-3333-4333-8333-333333333333",
                "mode": "create",
                "attempted": True,
                "replaces_uid": None,
            },
        }
    container["seed_from"] = seed_from
    metadata["workspace_container"] = container
    return _thread(metadata=metadata)


@pytest.mark.asyncio
async def test_seed_pending_bundle_refuses_a_claimant_without_the_capability(
    monkeypatch,
):
    """Review Focus 5: an old executor gets a transient 425 before any
    credential assembly, so a new executor seeds the copy."""
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_seed_pending_thread())
    _, assembly = _patch(monkeypatch, orch_main, db)

    with pytest.raises(HTTPException) as refused:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert refused.value.status_code == 425
    assert refused.value.detail == "Claimant cannot seed an upgraded workspace"
    assembly.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["pending", "created", "creating"])
async def test_an_upgrade_whose_container_is_not_ready_is_a_transient_425_before_any_effect(
    monkeypatch, status
):
    """F1: until Ready writes ``_workspace_binding`` the attach assembly
    refuses the claim with a 409, which the executor counts toward the park
    budget. A pending upgrade answers 425 instead (a transient release that
    never parks) before any credential, assembly, lock or stamp. The 425
    comes once the wait for the container is over, and names when to retry."""
    from orchestrator import main as orch_main

    monkeypatch.setattr(
        "orchestrator.services.virtual_workspace.virtual_workspace_rclone_spec",
        lambda: S3_STORE,
    )
    monkeypatch.setattr(unit_claim_bundle, "WORKSPACE_UPGRADE_CLAIM_WAIT_SECONDS", 0.0)
    db = FakeDB(
        run_queue_row=dict(LEASED_ROW),
        thread=_seed_pending_thread(status=status),
    )
    inject, assembly = _patch(monkeypatch, orch_main, db)

    with pytest.raises(HTTPException) as refused:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            claimant_capabilities=SEED_CAPABLE,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )

    assert refused.value.status_code == 425
    assert refused.value.detail == "Workspace upgrade is still creating the container"
    assert refused.value.headers == {"Retry-After": "1"}
    inject.assert_not_awaited()
    assembly.assert_not_awaited()
    thread_mount_rows_module.thread_project_ids.assert_not_awaited()
    assert db.datasource_lock_calls == []
    db.conn.fetchval.assert_not_awaited()
    db.conn.execute.assert_not_awaited()


def _upgrade_wait_dependencies(monkeypatch, orch_main, schedule, *, wait, poll=0.01):
    """The claim-bundle dependencies with ``schedule`` as the Session's
    workspace reconcile, and the wait for an upgrade's container shortened."""
    monkeypatch.setattr(
        "orchestrator.services.virtual_workspace.virtual_workspace_rclone_spec",
        lambda: S3_STORE,
    )
    monkeypatch.setattr(unit_claim_bundle, "WORKSPACE_UPGRADE_CLAIM_WAIT_SECONDS", wait)
    monkeypatch.setattr(unit_claim_bundle, "WORKSPACE_UPGRADE_CLAIM_POLL_SECONDS", poll)
    return dataclasses.replace(
        sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
        schedule_stateless_workspace_ensure=schedule,
    )


@pytest.mark.asyncio
async def test_a_claim_waits_for_the_upgrades_container_and_is_served_at_ready(
    monkeypatch,
):
    """The claim is held open while the container is created: the Session's
    reconcile runs, and the pass that publishes Ready is followed at once by
    the bundle, with nothing assembled before it."""
    from orchestrator import main as orch_main

    db = FakeDB(
        run_queue_row=dict(LEASED_ROW),
        thread=_seed_pending_thread(status="creating"),
    )
    inject, assembly = _patch(monkeypatch, orch_main, db)
    passes = []

    def schedule(thread_id):
        async def reconcile():
            passes.append(thread_id)
            assembly.assert_not_awaited()
            if len(passes) == 3:
                db._thread = _seed_pending_thread()  # Ready is published

        return asyncio.ensure_future(reconcile())

    dependencies = _upgrade_wait_dependencies(
        monkeypatch, orch_main, schedule, wait=5.0
    )
    started = asyncio.get_running_loop().time()

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        claimant_capabilities=SEED_CAPABLE,
        dependencies=dependencies,
    )

    assert out["workspace_upgrade_seed"]["seed_from"] == SEED_FROM
    assert passes == [UNIT_ID] * 3
    assembly.assert_awaited_once()
    # Three passes, one poll apart: far from the wait's end.
    assert asyncio.get_running_loop().time() - started < 2.0


@pytest.mark.asyncio
@pytest.mark.parametrize("capable", [False, True])
async def test_an_older_executor_leaves_an_mcp_session_in_the_queue(
    monkeypatch, capable
):
    """During a roll-out an executor of the version before still claims. 425
    is "not yet" and never spends the park budget, a 409 would."""
    from orchestrator import main as orch_main

    entry = {
        "datasource_id": UNIT_ID,
        "type": "mcp",
        "tool_selection": {"mode": "all", "names": [], "revision": 1},
    }
    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _patch(
        monkeypatch,
        orch_main,
        db,
        attach={"thread_id": UNIT_ID, "datasources": [entry]},
    )
    claim = unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        claimant_capabilities=frozenset({"mcp_tool_selection_v1"} if capable else ()),
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )
    if not capable:
        with pytest.raises(HTTPException) as refused:
            await claim
        assert refused.value.status_code == 425
        return
    await claim
    assert entry["selection_handle"]


@pytest.mark.asyncio
async def test_a_container_slower_than_the_wait_answers_425_with_retry_after(
    monkeypatch,
):
    from orchestrator import main as orch_main

    db = FakeDB(
        run_queue_row=dict(LEASED_ROW),
        thread=_seed_pending_thread(status="creating"),
    )
    inject, assembly = _patch(monkeypatch, orch_main, db)
    passes = []

    def schedule(thread_id):
        passes.append(thread_id)
        return asyncio.ensure_future(asyncio.sleep(0))

    dependencies = _upgrade_wait_dependencies(
        monkeypatch, orch_main, schedule, wait=0.08
    )

    with pytest.raises(HTTPException) as refused:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            claimant_capabilities=SEED_CAPABLE,
            dependencies=dependencies,
        )

    assert refused.value.status_code == 425
    assert refused.value.headers == {"Retry-After": "1"}
    assert len(passes) >= 2
    inject.assert_not_awaited()
    assembly.assert_not_awaited()
    db.conn.fetchval.assert_not_awaited()
    db.conn.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_lease_lost_while_waiting_for_the_container_answers_403(monkeypatch):
    """Every read during the wait proves the lease again, so End or a steal
    ends the wait at once and no bundle is assembled for the old token."""
    from orchestrator import main as orch_main

    db = FakeDB(
        run_queue_row=dict(LEASED_ROW),
        thread=_seed_pending_thread(status="creating"),
    )
    inject, assembly = _patch(monkeypatch, orch_main, db)

    def schedule(_thread_id):
        async def steal():
            db._row = {**LEASED_ROW, "lease_token": 8}
            db._thread = _seed_pending_thread()

        return asyncio.ensure_future(steal())

    dependencies = _upgrade_wait_dependencies(
        monkeypatch, orch_main, schedule, wait=5.0
    )

    with pytest.raises(HTTPException) as refused:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            claimant_capabilities=SEED_CAPABLE,
            dependencies=dependencies,
        )

    assert refused.value.status_code == 403
    inject.assert_not_awaited()
    assembly.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_reconcile_pass_that_outlives_its_slot_is_joined_not_restarted(
    monkeypatch,
):
    """One pass at a time, and a pass still running costs one read a slot:
    the wait never spins on the thread row."""
    from orchestrator import main as orch_main

    db = FakeDB(
        run_queue_row=dict(LEASED_ROW),
        thread=_seed_pending_thread(status="creating"),
    )
    _patch(monkeypatch, orch_main, db)
    never = asyncio.get_running_loop().create_future()
    scheduled = []

    def schedule(thread_id):
        scheduled.append(thread_id)
        return never

    dependencies = _upgrade_wait_dependencies(
        monkeypatch, orch_main, schedule, wait=0.2, poll=0.05
    )

    with pytest.raises(HTTPException) as refused:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            claimant_capabilities=SEED_CAPABLE,
            dependencies=dependencies,
        )
    never.cancel()

    assert refused.value.status_code == 425
    assert scheduled == [UNIT_ID]
    assert db.conn.fetchrow.await_count <= 8


@pytest.mark.asyncio
async def test_a_wait_without_a_reconcile_still_sees_ready(monkeypatch):
    """A composition that wires no reconcile leaves the observation to the
    background continuation; the wait only reads the thread again."""
    from orchestrator import main as orch_main

    db = FakeDB(
        run_queue_row=dict(LEASED_ROW),
        thread=_seed_pending_thread(status="creating"),
    )
    _patch(monkeypatch, orch_main, db)
    dependencies = _upgrade_wait_dependencies(monkeypatch, orch_main, None, wait=5.0)

    async def publish_ready():
        await asyncio.sleep(0.03)
        db._thread = _seed_pending_thread()

    publisher = asyncio.ensure_future(publish_ready())
    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        claimant_capabilities=SEED_CAPABLE,
        dependencies=dependencies,
    )
    await publisher

    assert out["workspace_upgrade_seed"]["seed_from"] == SEED_FROM


@pytest.mark.asyncio
async def test_a_ready_upgrade_bundle_carries_the_old_workspace_beside_attach(
    monkeypatch,
):
    from orchestrator import main as orch_main

    spec = {"type": "s3", "root": "srw-workspaces", "config": {"endpoint": "e"}}
    monkeypatch.setattr(
        "orchestrator.services.virtual_workspace.virtual_workspace_rclone_spec",
        lambda: spec,
    )
    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_seed_pending_thread())
    _patch(monkeypatch, orch_main, db)

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        claimant_capabilities=frozenset({"workspace_upgrade_seed.v1"}),
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    seed = out["workspace_upgrade_seed"]
    assert seed["version"] == 1
    assert seed["seed_from"] == SEED_FROM
    assert seed["workspace"]["mounts"][0]["prefix"] == f"threads/{UNIT_ID}/"
    assert "workspace_upgrade_seed" not in out["attach"]


@pytest.mark.asyncio
async def test_an_ordinary_bundle_carries_no_seed(monkeypatch):
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _patch(monkeypatch, orch_main, db)
    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )
    assert "workspace_upgrade_seed" not in out


@pytest.mark.parametrize(
    "raw,expected",
    [
        (None, frozenset()),
        ("", frozenset()),
        ("workspace_upgrade_seed.v1", frozenset({"workspace_upgrade_seed.v1"})),
        (" a , b,,", frozenset({"a", "b"})),
    ],
)
def test_parse_claimant_capabilities(raw, expected):
    assert unit_claim_bundle.parse_claimant_capabilities(raw) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("capabilities", [None, "other,workspace_upgrade_seed.v1"])
async def test_the_route_hands_the_declared_capabilities_to_the_bundle(
    monkeypatch, capabilities
):
    from orchestrator import main as orch_main
    from orchestrator.routers import unit_claim as unit_claim_router

    monkeypatch.setattr(
        "orchestrator.services.virtual_workspace.virtual_workspace_rclone_spec",
        lambda: S3_STORE,
    )
    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_seed_pending_thread())
    _patch(monkeypatch, orch_main, db)
    request = MagicMock()
    request.app.state.unit_claim_bundle_dependencies_factory = functools.partial(
        sessions_composition.unit_claim_bundle_dependencies,
        orch_main.app.state.resources,
    )

    call = unit_claim_router.internal_unit_claim_bundle(
        UNIT_ID, request, 7, POD_NAME, POD_UID, capabilities
    )
    if capabilities is None:
        with pytest.raises(HTTPException) as refused:
            await call
        assert refused.value.status_code == 425
    else:
        assert (await call)["workspace_upgrade_seed"]["seed_from"] == SEED_FROM


@pytest.mark.asyncio
@pytest.mark.parametrize("store", ["moved", "unconfigured"])
async def test_a_seed_source_the_current_store_cannot_serve_is_refused_before_any_effect(
    monkeypatch, store
):
    """R10: the copy source is proven from the pre-lock row, before any
    credential is assembled, the claim is stamped or a lease is delivered. A
    binding minted against another object store would otherwise copy 0 files
    and clear the marker silently."""
    from orchestrator import main as orch_main
    from orchestrator.services.workspace_binding import virtual_thread_backing_id

    old_store = {**S3_STORE, "root": "old-bucket"}
    seed_from = {
        **SEED_FROM,
        "binding": {
            "kind": "virtual",
            "backing_id": virtual_thread_backing_id(UNIT_ID, old_store),
        },
    }
    monkeypatch.setattr(
        "orchestrator.services.virtual_workspace.virtual_workspace_rclone_spec",
        lambda: S3_STORE if store == "moved" else None,
    )
    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_seed_pending_thread(seed_from))
    inject, assembly = _patch(monkeypatch, orch_main, db)

    with pytest.raises(HTTPException) as refused:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            claimant_capabilities=SEED_CAPABLE,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )

    assert refused.value.status_code == 409
    assert refused.value.detail == "Attach assembly refused"
    inject.assert_not_awaited()
    assembly.assert_not_awaited()
    db.conn.fetchval.assert_not_awaited()
    db.conn.execute.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["cleared", "appeared"])
async def test_a_seed_source_that_changes_before_the_claim_lock_stamps_nothing(
    monkeypatch, change
):
    """R10: the seed spec comes from the pre-lock row, so under the row lock the
    claim proves the copy source is unchanged, exactly like the other row facts
    it re-reads there; otherwise the generic lease refusal and no stamp."""
    from orchestrator import main as orch_main

    monkeypatch.setattr(
        "orchestrator.services.virtual_workspace.virtual_workspace_rclone_spec",
        lambda: S3_STORE,
    )
    db = FakeDB(
        run_queue_row=dict(LEASED_ROW),
        thread=_seed_pending_thread() if change == "cleared" else _thread(),
    )
    _, assembly = _patch(monkeypatch, orch_main, db)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def _slow_assembly(*_args, **_kwargs):
        entered.set()
        await release.wait()
        return {"thread_id": UNIT_ID, "datasources": {"secret": "in-flight"}}

    assembly.side_effect = _slow_assembly
    request_task = asyncio.create_task(
        unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            claimant_capabilities=SEED_CAPABLE,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    )
    await asyncio.wait_for(entered.wait(), timeout=2)
    if change == "cleared":
        del db._thread["metadata"]["workspace_container"]["seed_from"]
    else:
        db._thread["metadata"] = _seed_pending_thread()["metadata"]
    release.set()

    with pytest.raises(HTTPException) as exc:
        await request_task
    assert exc.value.status_code == 403
    assert exc.value.detail == "Lease validation failed"
    db.conn.fetchval.assert_not_awaited()


@pytest.mark.asyncio
async def test_assembly_refusal_is_generic_409(monkeypatch):
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _patch(monkeypatch, orch_main, db, attach=None)
    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc.value.status_code == 409
    # Generic reason — must not leak which fail-closed rule refused.
    assert "grant" not in str(exc.value.detail).lower()
    assert "datasource" not in str(exc.value.detail).lower()


@pytest.mark.asyncio
async def test_an_unavailable_model_refusal_names_the_model(monkeypatch):
    """Unlike the generic refusal, an unavailable model is the owner's to fix:
    the 409 carries the object detail the agent parks with
    (unavailable_model_handling.md §5). The flat fallback copy is injected
    non-strictly; the assembly's resolved config is what refuses."""
    from orchestrator import main as orch_main
    from orchestrator.services.model_availability import (
        ModelUnavailable,
        UnavailableModel,
    )

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    inject, assembly = _patch(monkeypatch, orch_main, db)
    assembly.side_effect = ModelUnavailable(
        [UnavailableModel("llm", "MiniMax-M3", "disabled")]
    )
    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc.value.status_code == 409
    assert exc.value.detail["code"] == "model.unavailable"
    assert "`MiniMax-M3` (main model)" in exc.value.detail["message"]
    assert inject.await_args.kwargs["strict"] is False


@pytest.mark.asyncio
async def test_an_outage_during_the_assembly_is_503_not_a_refusal(monkeypatch):
    """The agent counts a 409 against the session's tries and a 5xx not."""
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _inject, assembly = _patch(monkeypatch, orch_main, db)
    assembly.side_effect = session_attach_payload.SessionAttachUnavailable
    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert exc.value.status_code == 503
    assert exc.value.detail == "Attach assembly unavailable"


@pytest.mark.asyncio
async def test_internal_auth_failure_is_401_before_any_lookup(monkeypatch):
    """With the REAL require_internal and no/wrong X-Internal-Key the endpoint
    401s before touching the queue or the thread."""
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)

    # R1.B06: the transport guard is the router's, so this drives the router.
    # The point of the case is unchanged and still worth holding: the 401 must
    # land before the service is entered at all, which is why the db assertion
    # below is the real assertion.
    from orchestrator.routers import unit_claim as unit_claim_router

    request = MagicMock()
    request.headers = {"X-Internal-Key": ""}
    request.app.state.unit_claim_bundle_dependencies_factory = functools.partial(
        sessions_composition.unit_claim_bundle_dependencies,
        orch_main.app.state.resources,
    )
    with pytest.raises(HTTPException) as exc:
        await unit_claim_router.internal_unit_claim_bundle(
            UNIT_ID, request, 7, POD_NAME, POD_UID
        )
    assert exc.value.status_code == 401
    db.conn.fetchrow.assert_not_awaited()


class ProtocolRecoveryStore:
    """Persistence boundary double: acceptance survives each HTTP request."""

    def __init__(self, db):
        self.db = db
        self.receipt = None
        self.requests = {}
        self.authorized = False

    async def _accepted_request(self, conn, *, job_id, request_id, intent_digest):
        prior = self.requests.get(request_id)
        if prior and prior[0] != intent_digest:
            raise RuntimeError(
                "workspace recovery request ID reused with different intent"
            )
        return prior[1] if prior else None

    async def get_attempt_disposition(self, conn, *, job_id, lease_token):
        from shared.workspace_recovery import RecoveryAttemptDisposition

        if lease_token != 7:
            return None
        result = None
        if self.receipt:
            result = {
                "code": self.receipt.code.value,
                **self.receipt.as_error_detail()["recovery"],
            }
        return RecoveryAttemptDisposition(
            job_id,
            7,
            self.authorized,
            None,
            result,
            self.receipt.operation_id if self.receipt else None,
            False,
        )

    async def admit_hold(self, **kwargs):
        from shared.workspace_recovery import (
            WorkspaceRecoveryDisposition,
            WorkspaceRecoveryCode,
        )

        assert kwargs["accepted_lease_token"] == 7
        assert kwargs["owner_id"] == UUID(UNIT_ID)
        assert kwargs["prior_launcher_uid"] == UUID(WORKSPACE_RUNTIME)
        factory = WorkspaceRecoveryDisposition.hold_committed
        code = kwargs["code"]
        if any(
            kwargs[key] is None
            for key in (
                "prior_vmi_uid",
                "prior_launcher_uid",
                "vm_uid",
                "root_pvc_uid",
                "provision_generation",
                "namespace",
            )
        ):
            factory = WorkspaceRecoveryDisposition.paused_attention
            code = WorkspaceRecoveryCode.IDENTITY_CONFLICT
        self.receipt = factory(
            operation_id=UUID("cccccccc-cccc-4ccc-8ccc-cccccccccccc"),
            accepted_lease_token=7,
            hold_lease_token=8,
            code=code,
        )
        self.requests[kwargs["request_id"]] = (kwargs["intent_digest"], self.receipt)
        self.db._row.update(state="parked", lease_token=8)
        return self.receipt

    async def record_bundle_authorized(self, conn, **kwargs):
        assert kwargs["job_id"] == UUID(UNIT_ID)
        assert kwargs["lease_token"] == 7
        assert kwargs["authority_digest"]
        self.authorized = True
        return True


def recovery_protocol_app(monkeypatch, *, ready=False, complete_identity=True):
    from fastapi import FastAPI
    from orchestrator import main as orch_main
    from orchestrator.routers.unit_claim import router

    monkeypatch.setenv("VM_WORKSPACE_RECOVERY_ENABLED", "true")
    monkeypatch.setenv("VM_MODE", "same-cluster")
    vm = _ready_worker_vm(
        ssh_ready_source="provisioner_probe" if ready else None,
        vm_uid="33333333-3333-4333-8333-333333333333",
        vmi_uid="44444444-4444-4444-8444-444444444444" if complete_identity else None,
        rootdisk_pvc_uid="55555555-5555-4555-8555-555555555555",
        namespace="agent-vms",
        cluster_name="local",
    )
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "vm"}},
        "context": _worker_vm_context(vm),
    }
    db = FakeDB(
        run_queue_row=dict(LEASED_ROW, unit_kind="worker_batch"), thread=None, job=job
    )
    store = ProtocolRecoveryStore(db)
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    monkeypatch.setattr(
        job_start_bundle,
        "build_job_start_request",
        AsyncMock(
            return_value=job_runtime_module.JobStartRequest(
                job_id=UNIT_ID, description="work"
            )
        ),
    )
    _patch_vm_worker_attestation(monkeypatch, orch_main)
    claimant = _patch_worker_claimant(monkeypatch, orch_main)
    db.claimant_mock = claimant
    # The claim-bundle composition builds its recovery store per call; inject
    # the protocol store through that dependencies factory.
    claim_dependencies = sessions_composition.unit_claim_bundle_dependencies
    monkeypatch.setattr(
        sessions_composition,
        "unit_claim_bundle_dependencies",
        lambda resources: dataclasses.replace(
            claim_dependencies(resources), recovery_store=store
        ),
    )
    app = FastAPI()
    app.include_router(router)
    app.state.unit_claim_bundle_dependencies_factory = functools.partial(
        sessions_composition.unit_claim_bundle_dependencies,
        orch_main.app.state.resources,
    )
    return app, db, store


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "complete_identity,action", [(True, "hold_committed"), (False, "paused_attention")]
)
async def test_bundle_runtime_refusal_commits_and_replays_hold(
    monkeypatch, complete_identity, action
):
    import httpx

    app, db, store = recovery_protocol_app(
        monkeypatch, complete_identity=complete_identity
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        params = {"lease_token": 7, "pod_name": POD_NAME, "pod_uid": POD_UID}
        first = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle", params=params
        )
        assert first.status_code == 409
        assert first.json()["recovery"]["action"] == action
        assert db._row["lease_token"] == 8
        # Discarding the first response models delivery loss; stale replay must
        # recover the committed receipt before ordinary live-lease rejection.
        replay = await client.get(
            f"/internal/units/{UNIT_ID}/workspace-recovery-disposition",
            params={"lease_token": 7},
        )
        assert replay.status_code == 200
        assert replay.json() == first.json()
        retry = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle", params=params
        )
        assert retry.status_code == 409
        assert retry.json() == first.json()
        assert "job" not in retry.json()
        wrong = await client.get(
            f"/internal/units/{UNIT_ID}/workspace-recovery-disposition",
            params={"lease_token": 6},
        )
        assert wrong.status_code == 404


@pytest.mark.asyncio
async def test_hold_post_response_loss_replays_and_rejects_changed_intent(monkeypatch):
    import httpx

    app, db, store = recovery_protocol_app(monkeypatch)
    report = {
        "lease_token": 7,
        "pod_name": POD_NAME,
        "pod_uid": POD_UID,
        "code": "workspace_transport_unavailable",
        "request_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        url = f"/internal/units/{UNIT_ID}/workspace-recovery"
        first = await client.post(url, json=report)
        assert first.status_code == 200
        replay = await client.post(url, json=report)
        assert replay.status_code == 200
        assert replay.json() == first.json()
        changed = await client.post(
            url, json={**report, "code": "workspace_runtime_not_ready"}
        )
        assert changed.status_code == 409
        assert "recovery" not in changed.json()
        forged = await client.post(
            url, json={**report, "stop_proof": {"stopped": True}}
        )
        assert forged.status_code == 422


@pytest.mark.asyncio
async def test_accepted_replay_survives_pod_disappearance_without_second_hold(
    monkeypatch,
):
    """Accepted exact replay returns its disposition after rotation/Pod loss.

    The fresh-report path validates live Pod authority, but matching accepted
    replay is idempotent and must not demand a current lease or live Pod:
    admission already rotated the token and the original response may be lost.
    A conflicting replay or a stale new request must still be refused without
    a second hold.
    """
    import httpx
    from fastapi import HTTPException as _HTTPException

    app, db, store = recovery_protocol_app(monkeypatch)
    report = {
        "lease_token": 7,
        "pod_name": POD_NAME,
        "pod_uid": POD_UID,
        "code": "workspace_transport_unavailable",
        "request_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        url = f"/internal/units/{UNIT_ID}/workspace-recovery"
        first = await client.post(url, json=report)
        assert first.status_code == 200
        holds_before = len(
            [key for key in store.requests if store.requests[key][1] is not None]
        )
        # The Pod disappears (and the lease rotated to the hold token) after
        # admission. Exact replay must still return the stored disposition.
        db.claimant_mock.side_effect = _HTTPException(403, "Lease validation failed")
        replay = await client.post(url, json=report)
        assert replay.status_code == 200
        assert replay.json() == first.json()
        assert len(store.requests) == holds_before
        # A stale new recovery request for the rotated lease must not admit a
        # second hold for a stale claimant.
        stale = await client.post(
            url,
            json={**report, "request_id": "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"},
        )
        assert stale.status_code in {403, 409}
        assert len(store.requests) == holds_before


@pytest.mark.asyncio
async def test_fresh_recovery_report_without_live_claimant_refused(monkeypatch):
    import httpx
    from fastapi import HTTPException as _HTTPException

    app, db, store = recovery_protocol_app(monkeypatch)
    db.claimant_mock.side_effect = _HTTPException(403, "Lease validation failed")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.post(
            f"/internal/units/{UNIT_ID}/workspace-recovery",
            json={
                "lease_token": 7,
                "pod_name": POD_NAME,
                "pod_uid": POD_UID,
                "code": "workspace_transport_unavailable",
                "request_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
            },
        )
    assert response.status_code == 403
    assert store.receipt is None


@pytest.mark.asyncio
async def test_bundle_records_authority_before_credentials_and_stale_retry_never_replays_them(
    monkeypatch,
):
    import httpx

    app, db, store = recovery_protocol_app(monkeypatch, ready=True)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        params = {"lease_token": 7, "pod_name": POD_NAME, "pod_uid": POD_UID}
        first = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle", params=params
        )
        assert first.status_code == 200
        assert store.authorized
        db._row.update(lease_token=8)
        stale = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle", params=params
        )
        assert stale.status_code == 403
        assert "job" not in stale.json()


@pytest.mark.asyncio
async def test_recovery_routes_require_internal_auth(monkeypatch):
    import httpx

    app, db, store = recovery_protocol_app(monkeypatch)
    monkeypatch.setattr(
        access_module,
        "require_internal",
        AsyncMock(side_effect=HTTPException(401, "Unauthorized")),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            f"/internal/units/{UNIT_ID}/workspace-recovery-disposition",
            params={"lease_token": 7},
        )
        assert response.status_code == 401
        response = await client.post(
            f"/internal/units/{UNIT_ID}/workspace-recovery",
            json={
                "lease_token": 7,
                "pod_name": POD_NAME,
                "pod_uid": POD_UID,
                "code": "workspace_transport_unavailable",
                "request_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
            },
        )
        assert response.status_code == 401
        assert store.receipt is None


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["unknown", "untyped_409", "untyped_authority"])
async def test_vm_unknown_attestation_refusals_remain_generic(monkeypatch, failure):
    import httpx
    from orchestrator.services.container_provisioner import (
        WorkspaceRuntimeAuthorityError,
    )

    app, db, store = recovery_protocol_app(monkeypatch, ready=True)
    error = {
        "unknown": RuntimeError("unexpected bug"),
        "untyped_409": HTTPException(409, "unknown refusal"),
        "untyped_authority": WorkspaceRuntimeAuthorityError("unavailable"),
    }[failure]
    monkeypatch.setattr(
        vm_provisioner_module.vm_provisioner,
        "attest_workspace_runtime",
        AsyncMock(side_effect=error),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle",
            params={"lease_token": 7, "pod_name": POD_NAME, "pod_uid": POD_UID},
        )
    assert response.status_code == 409
    assert "recovery" not in response.json()
    assert "code" not in response.json()
    assert store.receipt is None
    assert not store.authorized


@pytest.mark.asyncio
async def test_untyped_authority_boundary_409_does_not_admit_recovery(monkeypatch):
    import httpx

    app, db, store = recovery_protocol_app(monkeypatch, ready=True)
    monkeypatch.setattr(
        job_workspace_authority,
        "attest_stateless_worker_vm_workspace",
        AsyncMock(side_effect=HTTPException(409, "generic refusal")),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle",
            params={"lease_token": 7, "pod_name": POD_NAME, "pod_uid": POD_UID},
        )
    assert response.status_code == 409
    assert "recovery" not in response.json()
    assert store.receipt is None


@pytest.mark.asyncio
async def test_disabled_admission_still_records_bundle_authorization(monkeypatch):
    import httpx

    app, db, store = recovery_protocol_app(monkeypatch, ready=True)
    monkeypatch.setenv("VM_WORKSPACE_RECOVERY_ENABLED", "false")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle",
            params={"lease_token": 7, "pod_name": POD_NAME, "pod_uid": POD_UID},
        )
    assert response.status_code == 200
    assert store.authorized


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "observation,code",
    [
        ({"ready": False}, "workspace_runtime_not_ready"),
        (
            {"active_pod_uid": "66666666-6666-4666-8666-666666666666"},
            "workspace_replacement_observed",
        ),
    ],
)
async def test_explicit_vm_attestation_condition_commits_typed_hold(
    monkeypatch, observation, code
):
    import httpx
    from orchestrator.services.vm_provisioner import VMProvisioner

    app, db, store = recovery_protocol_app(monkeypatch, ready=True)
    db._job["context"]["vm"]["ssh_registration_id"] = "registration-1"
    vm = db._job["context"]["vm"]
    provisioner = VMProvisioner()
    provisioner._controller_url = "http://vm-controller:8080"
    provisioner._http_client = MagicMock()
    provisioner._lifecycle_hmac_secret = b"test-attestation-secret-at-least-32-bytes"
    provisioner._db = db
    provisioner._query_http = AsyncMock(
        return_value={
            "_identity_authenticated": True,
            "provision_generation": vm["provision_generation"],
            "vm_uid": vm["vm_uid"],
            "active_pod_uid": vm["active_pod_uid"],
            "pod_ip": vm["pod_ip"],
            "ready": True,
            **observation,
        }
    )
    monkeypatch.setattr(vm_provisioner_module, "vm_provisioner", provisioner)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle",
            params={"lease_token": 7, "pod_name": POD_NAME, "pod_uid": POD_UID},
        )
    assert response.status_code == 409
    assert response.json()["recovery"]["action"] == "hold_committed"
    assert response.json()["code"] == code
    assert not store.authorized


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal", ["pod", "authorization", "assembly"])
async def test_bundle_fails_closed_without_recovering_unrelated_refusals(
    monkeypatch, refusal
):
    import httpx

    from fastapi import HTTPException as _HTTPException

    app, db, store = recovery_protocol_app(monkeypatch, ready=True)
    if refusal == "pod":
        db.claimant_mock.side_effect = _HTTPException(403, "Lease validation failed")
    elif refusal == "authorization":
        store.record_bundle_authorized = AsyncMock(return_value=False)
    else:
        monkeypatch.setattr(
            job_start_bundle, "build_job_start_request", AsyncMock(return_value=None)
        )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle",
            params={"lease_token": 7, "pod_name": POD_NAME, "pod_uid": POD_UID},
        )
    assert response.status_code == (409 if refusal == "assembly" else 403)
    assert "recovery" not in response.json()
    assert "job" not in response.json()
    assert store.receipt is None


@pytest.mark.asyncio
async def test_legacy_vm_missing_root_disk_identity_still_gets_attention_hold(
    monkeypatch,
):
    import httpx

    app, db, store = recovery_protocol_app(monkeypatch)
    db._job["context"]["vm"].pop("rootdisk_pvc_uid")
    db._job["context"]["vm"].pop("cluster_name")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle",
            params={"lease_token": 7, "pod_name": POD_NAME, "pod_uid": POD_UID},
        )
    assert response.status_code == 409
    assert response.json()["recovery"]["action"] == "paused_attention"


@pytest.mark.asyncio
async def test_disabling_admission_preserves_committed_receipt_replay(monkeypatch):
    import httpx

    app, db, store = recovery_protocol_app(monkeypatch)
    params = {"lease_token": 7, "pod_name": POD_NAME, "pod_uid": POD_UID}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        first = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle", params=params
        )
        assert first.status_code == 409
        monkeypatch.setenv("VM_WORKSPACE_RECOVERY_ENABLED", "false")
        replay = await client.get(
            f"/internal/units/{UNIT_ID}/workspace-recovery-disposition",
            params={"lease_token": 7},
        )
        assert replay.status_code == 200
        assert replay.json() == first.json()
        retry = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle", params=params
        )
        assert retry.status_code == 409
        assert retry.json() == first.json()


@pytest.mark.asyncio
async def test_bundle_malformed_worker_uid_is_generic_lease_refusal(monkeypatch):
    import httpx

    app, db, store = recovery_protocol_app(monkeypatch)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle",
            params={"lease_token": 7, "pod_name": POD_NAME, "pod_uid": "not-a-uid"},
        )
    assert response.status_code == 403
    assert "recovery" not in response.json()


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["inherited", "replacement"])
async def test_vm_runtime_refusals_during_assembly_commit_hold(monkeypatch, stage):
    import httpx
    from orchestrator import main as orch_main

    app, db, store = recovery_protocol_app(monkeypatch, ready=True)
    if stage == "inherited":
        monkeypatch.setattr(
            job_workspace_authority,
            "resolve_subjob_inherited_workspace",
            AsyncMock(return_value=("wait", None)),
        )
    else:
        _patch_vm_worker_attestation(
            monkeypatch,
            orch_main,
            _vm_worker_attestation(orch_main),
            _vm_worker_attestation(
                orch_main, runtime_incarnation="66666666-6666-4666-8666-666666666666"
            ),
        )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle",
            params={"lease_token": 7, "pod_name": POD_NAME, "pod_uid": POD_UID},
        )
    assert response.status_code == 409
    assert response.json()["recovery"]["action"] == "hold_committed"
    assert not store.authorized


# =============================================================================
# Run record: a batch is recorded once its authorization commits, a turn once
# its claim is stamped, a refused claim never; the executor's build identity
# rides the claim request and never refuses it (job_run_record.md § 2).
# =============================================================================


def _identity_param(**identity):
    from shared.run_record_executor_identity import encode_executor_identity

    return encode_executor_identity(identity)


@pytest.fixture
def recorders(monkeypatch):
    from orchestrator.services import run_record_capture

    batch = AsyncMock(return_value=True)
    turn = AsyncMock(return_value=True)
    monkeypatch.setattr(run_record_capture, "record_stateless_batch_start", batch)
    monkeypatch.setattr(run_record_capture, "record_stateless_session_turn", turn)
    return SimpleNamespace(batch=batch, turn=turn)


def _authorized_worker(monkeypatch, orch_main):
    row = dict(LEASED_ROW, unit_kind="worker_batch")
    job = {
        "id": UNIT_ID,
        "execution_lane": "stateless",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": _worker_job_context(
            {"status": "ready", "provisioner": "k8s", "pod_ip": "10.0.0.8"}
        ),
    }
    db = FakeDB(run_queue_row=row, thread=None, job=job)
    monkeypatch.setattr(access_module, "require_internal", AsyncMock())
    monkeypatch.setattr(orch_main.app.state.resources, "postgres_db", db)
    builder = AsyncMock(
        return_value=job_runtime_module.JobStartRequest(
            job_id=UNIT_ID, description="work"
        )
    )
    monkeypatch.setattr(job_start_bundle, "build_job_start_request", builder)
    monkeypatch.setattr(
        job_workspace_authority,
        "resolve_subjob_inherited_workspace",
        AsyncMock(return_value=("proceed", None)),
    )
    attest = _patch_worker_attestation(monkeypatch, orch_main)
    return db, builder, attest


@pytest.mark.asyncio
async def test_an_authorized_batch_is_recorded_with_its_executor(
    monkeypatch, recorders
):
    from orchestrator import main as orch_main
    from orchestrator.services import run_record_capture
    from shared.image_identity import image_observation

    _db, builder, _attest = _authorized_worker(monkeypatch, orch_main)
    first = (
        image_observation(
            role="stateless_executor",
            container="agent",
            requested_image=None,
            image_id="",
            node_name=None,
        ),
    )
    final = (
        image_observation(
            role="stateless_executor",
            container="agent",
            requested_image="r/agent:1",
            image_id="r/agent@sha256:" + "e" * 64,
            node_name="node-a",
        ),
    )
    _patch_worker_claimant(
        monkeypatch, orch_main, AsyncMock(side_effect=[first, final])
    )
    identity = run_record_capture.parse_executor_identity(
        _identity_param(build_sha="abc1234", image="r/agent:sha-abc1234")
    )

    await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        executor_identity=identity,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    recorders.batch.assert_awaited_once()
    kwargs = recorders.batch.await_args.kwargs
    assert kwargs["lease_token"] == 7
    assert (kwargs["pod_name"], kwargs["pod_uid"]) == (POD_NAME, POD_UID)
    assert kwargs["identity"] is identity
    # The observation of the claimant read made right before authorization.
    assert kwargs["executor_images"] == final
    assert kwargs["workspace_backend"] == "sandbox"
    assert kwargs["workspace_attestation"].runtime_incarnation == WORKSPACE_RUNTIME
    assert kwargs["facts"] is builder.await_args.kwargs["run_record"]
    recorders.turn.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_lease_mismatch_records_no_start(monkeypatch, recorders):
    from orchestrator import main as orch_main

    _authorized_worker(monkeypatch, orch_main)
    with pytest.raises(HTTPException) as worker:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=6,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert worker.value.status_code == 403

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _patch(monkeypatch, orch_main, db)
    with pytest.raises(HTTPException) as session:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=6,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=sessions_composition.unit_claim_bundle_dependencies(
                orch_main.app.state.resources
            ),
        )
    assert session.value.status_code == 403
    recorders.batch.assert_not_awaited()
    recorders.turn.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_batch_whose_authorization_lost_the_lease_records_nothing(
    monkeypatch, recorders
):
    from orchestrator import main as orch_main

    _authorized_worker(monkeypatch, orch_main)
    dependencies = sessions_composition.unit_claim_bundle_dependencies(
        orch_main.app.state.resources
    )
    # The authorization transaction finds the lease taken: it rolls back.
    dependencies.recovery_store.record_bundle_authorized = AsyncMock(return_value=False)

    with pytest.raises(HTTPException) as exc:
        await unit_claim_bundle.claim_bundle_for_unit(
            UNIT_ID,
            lease_token=7,
            pod_name=POD_NAME,
            pod_uid=POD_UID,
            dependencies=dependencies,
        )
    assert exc.value.status_code == 403
    recorders.batch.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_stamped_turn_is_recorded_after_its_claim(monkeypatch, recorders):
    from orchestrator import main as orch_main
    from orchestrator.services import run_record_capture

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _inject, assembly = _patch(monkeypatch, orch_main, db)
    identity = run_record_capture.parse_executor_identity(None)

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        executor_identity=identity,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )

    recorders.turn.assert_awaited_once()
    kwargs = recorders.turn.await_args.kwargs
    assert kwargs["thread_id"] == UNIT_ID
    assert kwargs["lease_token"] == 7
    assert (kwargs["pod_name"], kwargs["pod_uid"]) == (POD_NAME, POD_UID)
    assert kwargs["identity"] is identity
    assert kwargs["facts"] is assembly.await_args.kwargs["run_record"]
    assert callable(kwargs["observe_executor"])
    # Nothing of the record reaches the bundle the executor splats.
    assert "run_record" not in out["attach"]
    recorders.batch.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_failing_turn_recorder_never_fails_the_claim(monkeypatch, recorders):
    from orchestrator import main as orch_main

    db = FakeDB(run_queue_row=dict(LEASED_ROW), thread=_thread())
    _patch(monkeypatch, orch_main, db)
    recorders.turn.side_effect = RuntimeError("writer bug")

    out = await unit_claim_bundle.claim_bundle_for_unit(
        UNIT_ID,
        lease_token=7,
        pod_name=POD_NAME,
        pod_uid=POD_UID,
        dependencies=sessions_composition.unit_claim_bundle_dependencies(
            orch_main.app.state.resources
        ),
    )
    assert out["unit_kind"] == "session_turn"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "raw,expected",
    [
        (None, (None, "the executor sent no build identity")),
        ("%%%", (None, "invalid")),
        (
            "VALID",
            ({"build_sha": "abc1234", "image": "r/agent:sha-abc1234"}, None),
        ),
    ],
    ids=["absent", "invalid", "valid"],
)
async def test_the_route_reads_the_identity_and_never_refuses_for_it(
    monkeypatch, raw, expected
):
    import httpx
    from fastapi import FastAPI

    from orchestrator.routers.unit_claim import router
    from shared.run_record_executor_identity import PARAMETER

    seen = {}

    async def bundle(unit_id, **kwargs):
        seen.update(kwargs)
        return {"unit_id": unit_id}

    monkeypatch.setattr(unit_claim_bundle, "claim_bundle_for_unit", bundle)
    app = FastAPI()
    app.include_router(router)
    app.state.unit_claim_bundle_dependencies_factory = lambda: SimpleNamespace(
        require_internal=AsyncMock()
    )
    params = {"lease_token": 7, "pod_name": POD_NAME, "pod_uid": POD_UID}
    if raw == "VALID":
        params[PARAMETER] = _identity_param(
            build_sha="abc1234", image="r/agent:sha-abc1234"
        )
    elif raw is not None:
        params[PARAMETER] = raw
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        response = await client.get(
            f"/internal/units/{UNIT_ID}/claim-bundle", params=params
        )

    assert response.status_code == 200
    identity, error = expected
    parsed = seen["executor_identity"]
    assert parsed.identity == identity
    if error == "invalid":
        assert parsed.error.startswith("invalid build identity")
    else:
        assert parsed.error == error
