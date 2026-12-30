"""A Session with its own agent and no volume keeps its files over End and Resume.

End saves the files of its Pod and removes the Pod. Resume must bring a new Pod
with those files in it, and nobody may see that Pod before they are there: a
workspace that is ready and empty is worse than none. A Session that was resumed
and never got a workspace must still end, be deleted, and find its files.

Real End, Resume, workspace provisioner, recovery and PostgreSQL. The cluster,
the agent, the snapshot store and the SSH into the Pod are doubles.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from dataclasses import fields
from datetime import datetime, timezone
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from orchestrator import main
from orchestrator.application import controls
from orchestrator.services import stale_agent_detector
from orchestrator.services.session_attach_binding import release_session_attach_binding
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.thread_resume import ThreadResumeDependencies, resume_thread
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService
from orchestrator.services.workspace_tier_policy import thread_workspace_backend
from tests import test_delete_after_a_failed_agent_start_real_postgres as deletes
from tests import (
    test_session_recovers_after_a_failed_agent_start_real_postgres as recovers,
)

db = deletes.db
pg_dsn = deletes.pg_dsn
_schema_applied = deletes._schema_applied

FILES = {"workspace/notes.md": "from the first life", ".git/objects/ab": "history"}
END_OR_DELETE = pytest.mark.parametrize("permanent", [False, True], ids=["end", "del"])
NEVER_DELIVERED = "pre_delivery_no_payload_v1"
#: Each gives the Session another life in the same Pod. After the last kind the
#: recovery takes the Pod away, unless the Session is ended before it comes.
FAILED_STARTS = pytest.mark.parametrize(
    "failed",
    [
        [NEVER_DELIVERED],
        [deletes.NEVER_BEGUN],
        [deletes.WORKSPACE_STOPPED],
        [deletes.NEVER_BEGUN, NEVER_DELIVERED, deletes.WORKSPACE_STOPPED],
    ],
    ids=["never_delivered", "never_begun", "workspace_stopped", "one_after_the_other"],
)


class SnapshotStore:
    """An archive is a copy of the files of the Pod it was taken from."""

    is_available = True

    def __init__(self, db, cluster):
        self.db, self.cluster = db, cluster
        self.files = {}
        self.archive = None
        self.captures, self.extracts = [], []
        self.extract_answers = []

    @property
    def pod_uid(self):
        return self.cluster.objects["pod"].metadata.uid

    def files_in_the_pod(self):
        return self.files.get(self.pod_uid, {})

    async def reconcile_terminal_snapshot_generation(self, *_, **__):
        return False, "missing"

    async def capture_vm_snapshot(self, *, job_id, **terms):
        self.captures.append({**terms, "pod": self.pod_uid})
        self.archive = dict(self.files_in_the_pod())
        await self.record(
            job_id,
            status="available",
            created_at=datetime.now(timezone.utc).isoformat(),
            checksum_sha256=self.checksum(),
        )
        return True

    def checksum(self):
        return hashlib.sha256(repr(sorted(self.archive.items())).encode()).hexdigest()

    async def record(self, thread_id, **snapshot):
        await self.db.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,'{snapshot}',"
            "COALESCE(metadata->'snapshot','{}') || $2::jsonb) WHERE id=$1::uuid",
            thread_id,
            json.dumps({"source_type": "pod", **snapshot}),
        )

    async def extract(self, thread_id, ssh_host, *_, **terms):
        """What everybody else can see of the workspace meanwhile is kept."""
        row = await self.db.get_thread(thread_id)
        seen = deletes.authority._json(row["metadata"])["workspace_container"]
        self.extracts.append(
            {
                "pod": self.pod_uid,
                "status": seen["status"],
                "endpoint": seen.get("pod_ip") or seen.get("host"),
                "checksum": terms.get("expected_checksum_sha256"),
            }
        )
        if self.extract_answers and not self.extract_answers.pop(0):
            return False
        self.files[self.pod_uid] = dict(self.archive)
        return True


async def its_starts_fail(session, reports):
    """One start of its agent after the other fails, and no agent is left."""
    for number, report in enumerate(reports):
        if number:
            await session.an_agent_starts(status="created")
        if report != NEVER_DELIVERED:
            await session.the_start_fails(report)
            continue
        agent = session.agents[-1]
        assert "released" == await release_session_attach_binding(
            agent["agent"],
            session.id,
            expected_runtime_generation=agent["generation"],
            expected_attach_token=agent["attach_token"],
            pre_delivery=True,
            dependencies=NS(store=session.db),
        )
        await session.the_agent_exits()


async def a_session_at_work(db, monkeypatch, *, failed=()):
    """Its agent works, its Pod has no volume, and the files are in the Pod."""
    session = await deletes.a_starting_session(
        db, monkeypatch, claim=False, volume=False
    )
    await its_starts_fail(session, failed)
    if failed and failed[-1] != deletes.WORKSPACE_STOPPED:
        await session.an_agent_starts()
    elif not failed:
        await db.execute(
            "UPDATE threads SET status='active' WHERE id=$1::uuid", session.id
        )
    store = SnapshotStore(db, session.workspaces)
    store.files[store.pod_uid] = dict(FILES)
    session.store = store
    session.workspace_provisioner._snapshot_service = store
    session.suspension = WorkspaceSuspensionService()
    session.suspension.connect(db, store, session.workspace_provisioner)
    session.suspension._extract_snapshot = store.extract
    return session


async def resume(session):
    """Resume as the route does it; it starts no agent of its own here."""
    tasks = []

    def create_task(work):
        tasks.append(asyncio.ensure_future(work))
        return tasks[-1]

    nobody = NS(is_available=False)
    values = {field.name: None for field in fields(ThreadResumeDependencies)}
    values.update(
        store=session.db,
        agent_provisioner=nobody,
        persistent_provisioner=nobody,
        container_provisioner=session.workspace_provisioner,
        workspace_suspension_service=session.suspension,
        retirement=controls.thread_retirement_operations(main.app.state.resources),
        require_supported_protected_session_class=AsyncMock(),
        thread_workspace_backend=thread_workspace_backend,
        thread_project_ids=AsyncMock(return_value=[]),
        classify_thread_project_ids=AsyncMock(return_value=[]),
        resolve_session_config=AsyncMock(return_value={}),
        officer_conference_service=NS(thread_is_conference=lambda _: False),
        create_task=create_task,
        logger=logging.getLogger(__name__),
    )
    row = await session.row()
    answer = await resume_thread(
        session.id,
        {"id": str(row["user_id"]), "is_admin": False},
        row,
        dependencies=ThreadResumeDependencies(**values),
    )
    assert answer["status"] == "created"
    await asyncio.gather(*tasks)


async def ensure(session):
    return await ensure_session_workspace(
        session.id,
        db=session.db,
        provisioner=session.workspace_provisioner,
        suspension=session.suspension,
    )


async def resumed_without_a_workspace(session):
    """An agent started and gave up, because no workspace ever came."""
    assert await session.db.resume_thread(session.id)
    await session.an_agent_starts(status="created")
    agent = session.agents[-1]
    session.k8s.mark_terminal(deletes.NAMESPACE, agent["pod_name"])
    await session.db.execute(
        "UPDATE agents SET status='offline' WHERE id=$1::uuid", agent["agent"]
    )


async def the_person_ends_it(session, *, permanent):
    """The person's End or Delete, and then the sweep that finishes it."""
    resources = main.app.state.resources
    await controls.thread_retirement_operations(resources).end_thread_flow(
        session.id, dict(await session.row()), permanent=permanent, force=True
    )
    await the_sweep_goes_on(session)


async def the_sweep_goes_on(session):
    resources = main.app.state.resources
    for candidate in await session.db.list_retryable_pinned_retirements(
        grace_seconds=0
    ):
        await stale_agent_detector.retry_pending_pinned_retirement(
            candidate,
            dependencies=controls.stale_agent_detector_dependencies(resources),
        )


async def the_fence_is_retired(db, thread_id):
    """Resume waits ten minutes for late requests of a start that was ended."""
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role='replica'")
        await conn.execute(
            "UPDATE thread_workspace_provision_intents SET "
            "created_at=created_at-interval '1 hour',"
            "fenced_at=fenced_at-interval '1 hour',gc_after=gc_after-interval '1 hour' "
            "WHERE thread_id=$1::uuid AND status='fenced'",
            thread_id,
        )
    (fence,) = await db.list_pinned_thread_workspace_provision_fences_for_gc()
    assert await db.retire_pinned_thread_workspace_provision_fence(
        str(fence["attempt_id"]),
        **{
            f"expected_fence_{kind}_uid": fence[f"fence_{kind}_uid"]
            for kind in ("pod", "pvc", "configmap", "service")
        },
    )


async def assert_its_files_are_there(session, *, pods):
    row, workspace, binding = await recovers.session(session.db, session.id)
    store = session.store
    assert workspace["status"] == "ready", workspace
    assert workspace["_runtime_incarnation"] == store.pod_uid
    assert binding["backing_id"].endswith(store.pod_uid)
    assert store.files_in_the_pod() == FILES
    assert len(session.workspaces.created) == pods
    # Nobody could reach the Pod, or take it for ready, before they were there.
    for extract in store.extracts:
        assert extract["status"] != "ready" and extract["endpoint"] is None
    assert store.extracts[-1]["checksum"] == store.checksum()
    return row


def the_dead_name(row):
    metadata = deletes.authority._json(row["metadata"])
    return metadata["workspace_container"], metadata["_workspace_binding"]


@pytest.mark.asyncio
@END_OR_DELETE
async def test_a_session_without_its_workspace_ends_and_is_deleted(
    db, monkeypatch, permanent
):
    """k3d, 2026-12-29: End, Delete and the sweep were refused for good."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    named = the_dead_name(await session.row())
    await resumed_without_a_workspace(session)

    try:
        await the_person_ends_it(session, permanent=permanent)
    except HTTPException as refused:
        pytest.fail(f"{refused.status_code} {refused.detail}")

    row = await session.row()
    if permanent:
        assert row is None
        return
    assert row["status"] == "ended"
    # What says where its files are is still there, and it can be deleted.
    assert the_dead_name(row) == named
    assert len(session.store.captures) == 1
    await the_person_ends_it(session, permanent=True)
    assert await session.row() is None


@pytest.mark.asyncio
@FAILED_STARTS
async def test_a_failed_agent_start_in_that_pod_keeps_nobody(db, monkeypatch, failed):
    """The Pod was started in one life and ended in another."""
    session = await a_session_at_work(db, monkeypatch, failed=failed)
    await session.end()
    await resumed_without_a_workspace(session)

    await the_person_ends_it(session, permanent=False)

    assert (await session.row())["status"] == "ended"
    if NEVER_DELIVERED not in failed:
        # Delete waits for the agent Pod of a start that was never delivered.
        await the_person_ends_it(session, permanent=True)
        assert await session.row() is None


@pytest.mark.asyncio
@END_OR_DELETE
async def test_a_session_that_got_neither_workspace_nor_agent_ends(
    db, monkeypatch, permanent
):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    assert await db.resume_thread(session.id)

    await the_person_ends_it(session, permanent=permanent)

    row = await session.row()
    assert row is None if permanent else row["status"] == "ended"


@pytest.mark.asyncio
async def test_the_sweep_ends_a_session_whose_agent_gave_up(db, monkeypatch):
    """The ones that are stuck today get free without anybody."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    await resumed_without_a_workspace(session)
    sweep = controls.stale_agent_detector_dependencies(main.app.state.resources)

    await stale_agent_detector.retire_orphaned_pinned_runtime(
        dict(await session.row()), dependencies=sweep
    )
    await the_sweep_goes_on(session)

    assert (await session.row())["status"] == "ended"
    assert await db.resume_thread(session.id)


@pytest.mark.asyncio
async def test_a_delete_that_is_given_up_leaves_the_dead_name(db, monkeypatch):
    """Without it nobody could say any more which files are the Session's."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    await resumed_without_a_workspace(session)
    before = await session.row()

    begun = await db.begin_pinned_thread_retirement(session.id, permanent=True)
    assert begun["state"] == "pending", begun
    assert await db.abort_pinned_thread_retirement(
        session.id, token=begun["token"], generation=begun["generation"]
    )

    assert the_dead_name(await session.row()) == the_dead_name(before)


@pytest.mark.asyncio
async def test_delete_forgets_the_dead_name_and_not_the_repository(db, monkeypatch):
    """The last step of Delete reads from the row which repository to remove."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{workspace_container,repo_name}','\"thread-x\"') WHERE id=$1::uuid",
        session.id,
    )
    assert await db.resume_thread(session.id)

    await session._retire(permanent=True)

    metadata = deletes.authority._json((await session.row())["metadata"])
    workspace = metadata["workspace_container"]
    assert workspace["repo_name"] == "thread-x"
    assert workspace["pod_name"] is None and workspace["port"] is None
    assert "_workspace_binding" not in metadata


@pytest.mark.asyncio
async def test_delete_forgets_only_a_name_that_it_did_not_capture(db, monkeypatch):
    """A Delete that captured a workspace answers for that one and no other."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    begun = await db.begin_pinned_thread_retirement(session.id, permanent=True)
    assert await db.authorize_pinned_thread_retirement(
        session.id,
        token=begun["token"],
        generation=begun["generation"],
        settle_status="ended",
    )
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role='replica'")
        await conn.execute(
            "UPDATE threads SET runtime_retirement_context=jsonb_set("
            "runtime_retirement_context,'{workspace_binding,generation}',"
            "to_jsonb(gen_random_uuid())) WHERE id=$1::uuid",
            session.id,
        )

    assert not await db.clear_pinned_retirement_physical_runtime_endpoint(
        session.id,
        runtime_generation=begun["generation"],
        retirement_token=begun["token"],
        completed_quiescence_protocol="sandbox_actuator_zero_v1",
        completed_external_cleanup_protocol="sandbox_actuator_zero_v1",
    )


UNPROVEN = {
    "no_receipt_that_the_pod_stopped": (
        "DELETE FROM managed_repository_process_zero_receipts WHERE owner_id=$1::uuid"
    ),
    "the_end_is_not_settled": (
        "DELETE FROM thread_runtime_retirement_outcomes WHERE thread_id=$1::uuid"
    ),
    "the_end_was_permanent": (
        "UPDATE thread_runtime_retirement_outcomes SET permanent=true "
        "WHERE thread_id=$1::uuid"
    ),
    "the_session_was_deleted": (
        "UPDATE thread_runtime_retirement_outcomes SET outcome='deleted' "
        "WHERE thread_id=$1::uuid"
    ),
    "it_was_put_to_sleep": (
        "UPDATE thread_runtime_retirement_outcomes SET disposition='suspended' "
        "WHERE thread_id=$1::uuid"
    ),
    "its_creation_was_given_up": (
        "UPDATE thread_workspace_provision_intents SET status='retired',"
        "fence_pod_uid='x',fenced_at=now(),gc_after=now()+interval '10 minutes' "
        "WHERE thread_id=$1::uuid"
    ),
    "it_had_a_volume": (
        "UPDATE thread_workspace_provision_intents SET pvc_name='pvc-x',"
        "pvc_uid='x',service_name='ws-x',service_uid='x' WHERE thread_id=$1::uuid"
    ),
    "the_binding_is_of_another_pod": (
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{_workspace_binding,backing_id}',to_jsonb("
        "'k8s-pod:agent-workspaces:'||gen_random_uuid())) WHERE id=$1::uuid"
    ),
    "the_name_is_of_another_pod": (
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{workspace_container,pod_name}','\"ws-thread-other\"') WHERE id=$1::uuid"
    ),
    "it_ran_in_another_namespace": (
        "UPDATE threads SET metadata=jsonb_set(jsonb_set(metadata,"
        "'{workspace_container,namespace}','\"elsewhere\"'),"
        "'{_workspace_binding,backing_id}',to_jsonb(replace("
        "metadata#>>'{_workspace_binding,backing_id}','agent-workspaces','elsewhere'"
        "))) WHERE id=$1::uuid"
    ),
    "its_failed_start_was_in_another_pod": (
        "UPDATE thread_runtime_attach_abort_outcomes SET "
        "workspace_runtime_incarnation=gen_random_uuid() WHERE thread_id=$1::uuid"
    ),
    "the_row_says_it_is_still_going": (
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{workspace_container,status}','\"deleting\"') WHERE id=$1::uuid"
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", UNPROVEN)
@END_OR_DELETE
async def test_a_pod_that_is_not_proven_gone_is_not_forgotten(
    db, monkeypatch, missing, permanent
):
    failed = [deletes.NEVER_BEGUN] if "failed_start" in missing else []
    session = await a_session_at_work(db, monkeypatch, failed=failed)
    await session.end()
    assert await db.resume_thread(session.id)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role='replica'")
        assert not (await conn.execute(UNPROVEN[missing], session.id)).endswith(" 0")

    begun = await db.begin_pinned_thread_retirement(session.id, permanent=permanent)

    assert begun == {
        "state": "malformed",
        "reason": "physical_runtime_identity_malformed",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "snapshot",
    [
        {"status": "capture_failed", "error": "tar"},
        {"status": "gc_deleted"},
        {"status": "available", "created_at": "2026-01-01T00:00:00+00:00"},
    ],
    ids=["not_saved", "expired", "of_an_earlier_end"],
)
async def test_no_empty_workspace_takes_the_place_of_lost_files(
    db, monkeypatch, snapshot
):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    await session.store.record(session.id, **snapshot)
    assert await db.resume_thread(session.id)

    await ensure(session)

    assert (await recovers.session(db, session.id))[1]["status"] != "ready"
    assert "pod" not in session.workspaces.objects
