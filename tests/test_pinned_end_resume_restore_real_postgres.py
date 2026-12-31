"""A Session with its own agent and no volume keeps its files over End and Resume,
and over its sleep.

End saves the files of its Pod and removes the Pod. Resume must bring a new Pod
with those files in it, and nobody may see that Pod before they are there: a
workspace that is ready and empty is worse than none. A Session that was resumed
and never got a workspace must still end, be deleted, and find its files.

Real End, Resume, workspace provisioner, recovery and PostgreSQL. The cluster,
the agent, the snapshot store and the SSH into the Pod are doubles.
"""

from __future__ import annotations

import ast
import asyncio
import hashlib
import inspect
import json
import logging
import threading
from dataclasses import fields
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, create_autospec
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from agent.api import persistent_app
from orchestrator import main
from orchestrator.application import controls, lifecycle
from orchestrator.database.session_end_snapshot_hold import session_end_snapshot_name
from orchestrator.routers import sessions as sessions_router
from orchestrator.services import session_attention, stale_agent_detector
from orchestrator.services.blocking_effect import joined_blocking_call
from orchestrator.services.container_provisioner import ContainerProvisioner
from orchestrator.services.pinned_saved_files import RESTORE_FAILED
from orchestrator.services.session_attach_binding import release_session_attach_binding
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.session_runtime_admission import thread_runtime_authority
from orchestrator.services.session_vm_final_save import (
    VM_END_KEY,
    SessionVMSaveDue,
    give_the_files_up,
)
from orchestrator.services.snapshot_service import (
    SnapshotStoreUnreachable,
    snapshot_limit_seconds,
)
from orchestrator.services.thread_projection import redact_thread_metadata
from orchestrator.services.thread_resume import ThreadResumeDependencies, resume_thread
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from orchestrator.services.workspace_suspension import (
    WorkspaceSuspensionService,
    workspace_suspension_service,
)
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
    needs_reprobe = False

    def __init__(self, db, cluster):
        self.db, self.cluster = db, cluster
        self.files = {}
        #: The archive that a restore loads, and those that an End has named.
        self.archive, self.named = None, {}
        self.damaged = self.cut_short = self.unreachable = False
        self.captures, self.extracts, self.read = [], [], []
        self.capture_answers, self.extract_answers = [], []
        self.deletions = 0

    @property
    def pod_uid(self):
        return self.cluster.objects["pod"].metadata.uid

    def files_in_the_pod(self):
        return self.files.get(self.pod_uid, {})

    async def find_terminal_snapshot_generation(
        self,
        _thread_id,
        *,
        terminal_generation,
        expected_runtime_incarnation,
        expected_host_key_fingerprint,
        entity_type,
    ):
        assert entity_type == "threads"
        if self.unreachable:
            return None, "probe error: no route"
        archive = self.named.get(terminal_generation)
        if archive is None:
            return None, "missing"
        right = (expected_runtime_incarnation, expected_host_key_fingerprint)
        if self.cut_short or archive["of"] != right:
            return None, "partial: identity or integrity metadata mismatch"
        return b"{}", "complete"

    async def reconcile_terminal_snapshot_generation(self, thread_id, **terms):
        manifest, answer = await self.find_terminal_snapshot_generation(
            thread_id, **terms
        )
        if manifest is None:
            return False, answer
        self.read.append(terms["terminal_generation"])
        if self.damaged:
            return False, "partial: sha256 mismatch"
        found = self.named[terms["terminal_generation"]]
        self.archive = found["files"]
        await self.is_on_record(thread_id, found["created_at"])
        return True, "complete"

    async def get_manifest(self, _thread_id, *, entity_type, raise_unreachable):
        assert entity_type == "threads" and raise_unreachable
        if self.unreachable:
            raise SnapshotStoreUnreachable("no route")
        return None if self.archive is None else {"checksum_sha256": self.checksum()}

    def an_older_version_made_it(self):
        self.named.clear()

    def loses_everything(self):
        self.named.clear()
        self.archive = None

    async def delete_snapshot(self, _thread_id, *, entity_type):
        assert entity_type == "threads"
        self.deletions += 1
        if self.unreachable:
            return False
        self.loses_everything()
        return True

    async def capture_vm_snapshot(self, *, job_id, **terms):
        limit = snapshot_limit_seconds("A_LIMIT_THAT_NOBODY_SET")
        self.captures.append({**terms, "pod": self.pod_uid, "limit": limit})
        answer = self.capture_answers.pop(0) if self.capture_answers else True
        if callable(answer):
            answer = await answer(terms)
        if isinstance(answer, Exception):
            raise answer
        if not answer or not self.is_available:
            return False
        self.archive = dict(self.files_in_the_pod())
        now = datetime.now(timezone.utc).isoformat()
        created_at = terms.get("terminal_created_at") or now
        self.named[terms.get("terminal_generation")] = {
            "of": (self.pod_uid, terms["expected_host_key_fingerprint"]),
            "files": self.archive,
            "created_at": created_at,
        }
        await self.is_on_record(job_id, created_at)
        return True

    async def is_on_record(self, thread_id, created_at):
        await self.record(
            thread_id,
            status="available",
            created_at=created_at,
            checksum_sha256=self.checksum(),
        )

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
        assert terms["expected_host_key_fingerprint"] == recovers.FINGERPRINT
        if self.extract_answers and not self.extract_answers.pop(0):
            return False
        if terms["expected_checksum_sha256"] != self.checksum():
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


async def a_session_at_work(db, monkeypatch, *, volume=False, failed=()):
    """Its agent works, its Pod has no volume, and the files are in the Pod."""
    session = await deletes.a_starting_session(
        db, monkeypatch, claim=False, volume=volume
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
    session.workspace_provisioner._extract_snapshot = store.extract
    monkeypatch.setattr(controls.snapshot_service_module, "snapshot_service", store)
    return session


async def resume(session, **others):
    """Resume as the route does it; it starts no agent of its own here."""
    tasks, answered = [], asyncio.Event()

    async def after_the_answer(work):
        await answered.wait()
        return await work

    def create_task(work):
        tasks.append(asyncio.ensure_future(after_the_answer(work)))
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
    values.update(others)
    row, read = await session.row(), len(session.store.read)
    answer = await resume_thread(
        session.id,
        {"id": str(row["user_id"]), "is_admin": False},
        row,
        dependencies=ThreadResumeDependencies(**values),
    )
    assert answer["status"] == "created"
    # The person did not have to wait until a large archive was read.
    assert len(session.store.read) == read
    answered.set()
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
    await its_agent_is_gone(session)


async def its_agent_is_gone(session):
    agent = session.agents[-1]
    session.k8s.mark_terminal(deletes.NAMESPACE, agent["pod_name"])
    await session.db.execute(
        "UPDATE agents SET status='offline' WHERE id=$1::uuid", agent["agent"]
    )


async def the_person_ends_it(session, *, permanent, **how):
    """The person's End or Delete, and then the sweep that finishes it."""
    resources = main.app.state.resources
    await controls.thread_retirement_operations(resources).end_thread_flow(
        session.id, dict(await session.row()), permanent=permanent, force=True, **how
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


async def the_fence_is_retired(session):
    """Resume waits ten minutes for late requests of a start that was ended."""
    async with session.db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role='replica'")
        await conn.execute(
            "UPDATE thread_workspace_provision_intents SET "
            "created_at=created_at-interval '1 hour',"
            "fenced_at=fenced_at-interval '1 hour',gc_after=gc_after-interval '1 hour' "
            "WHERE thread_id=$1::uuid AND status='fenced'",
            session.id,
        )
    (fence,) = await session.db.list_pinned_thread_workspace_provision_fences_for_gc()
    delete = (
        session.workspace_provisioner.delete_pinned_workspace_provision_fences_exact
    )
    assert await delete(fence)
    assert await session.db.retire_pinned_thread_workspace_provision_fence(
        str(fence["attempt_id"]),
        **{
            f"expected_fence_{kind}_uid": fence[f"fence_{kind}_uid"]
            for kind in ("pod", "pvc", "configmap", "service")
        },
    )
    return fence["fence_pod_uid"]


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
    # An open restore would keep people from their files.
    assert "_snapshot_restore_required" not in workspace
    return row


def the_dead_name(row):
    metadata = deletes.authority._json(row["metadata"])
    return metadata["workspace_container"], metadata["_workspace_binding"]


@pytest.mark.asyncio
async def test_a_resumed_session_works_with_its_files(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    assert "pod" not in session.workspaces.objects

    await resume(session)

    await assert_its_files_are_there(session, pods=2)
    await session.an_agent_starts()
    await session.end()
    await session.delete()
    await session.assert_nothing_is_left()


@pytest.mark.asyncio
async def test_each_resume_brings_the_newest_files(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    newest = FILES
    for life in ("second", "third"):
        await session.end()
        await resume(session)
        assert session.store.files_in_the_pod() == newest
        await session.an_agent_starts()
        newest = {**newest, f"workspace/{life}.md": f"from the {life} life"}
        session.store.files[session.store.pod_uid] = newest
    # The first archive is in the store all the time, and nobody takes it again.
    assert len(session.store.named) == 2
    await session.end()
    await resume(session)

    assert session.store.files_in_the_pod() == newest
    assert len(session.workspaces.created) == 4


@pytest.mark.asyncio
async def test_a_failed_restore_is_tried_again_in_the_same_pod(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.store.extract_answers = [False]

    await resume(session)

    workspace = (await recovers.session(db, session.id))[1]
    assert len(session.store.extracts) == 1
    assert workspace["status"] == "pending"
    # An older version makes an empty workspace of plain ``true``.
    assert isinstance(workspace["_snapshot_restore_required"], dict)
    await ensure(session)
    await assert_its_files_are_there(session, pods=2)


async def the_clean_up_may_take_it(session, *, ended_before):
    return await session.db.mark_snapshot_expired(
        session.id,
        entity_type="threads",
        cutoff=ended_before,
        expired_at=datetime.now(timezone.utc),
    )


@pytest.mark.asyncio
async def test_a_session_that_ends_before_its_restore_keeps_its_snapshot(
    db, monkeypatch
):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    first_end = datetime.now(timezone.utc)
    session.store.extract_answers = [False]
    await resume(session)
    assert len(session.store.extracts) == 1
    tomorrow = first_end + timedelta(days=1)
    assert not await the_clean_up_may_take_it(session, ended_before=tomorrow)

    await the_person_ends_it(session, permanent=False)

    assert (await session.row())["status"] == "ended"
    # The half-filled Pod is no source of a snapshot.
    assert len(session.store.captures) == 1
    # The period of the archive starts again with this End.
    assert not await the_clean_up_may_take_it(session, ended_before=first_end)
    # The row names no Pod any more, and still no empty one may take its place.
    await assert_resume_is_refused(session, 409, "can be resumed in about 10 minutes")
    placeholder = await the_fence_is_retired(session)
    await resume(session)
    await assert_its_files_are_there(session, pods=4)
    assert session.workspaces.created[2] == placeholder


@pytest.mark.asyncio
@pytest.mark.parametrize("held", ["its_agent", "the_claim_of_its_agent"])
async def test_a_resume_says_when_the_names_of_the_last_start_are_free(
    db, monkeypatch, held
):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    until = "fenced_at=now(),gc_after=now()+interval '10 minutes',resolved_at=NULL"
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role='replica'")
        if held == "its_agent":
            changed = await conn.execute(
                f"UPDATE thread_agent_pod_provision_intents SET status='fenced',{until} "
                "WHERE thread_id=$1::uuid",
                session.id,
            )
        else:
            changed = await conn.execute(
                "INSERT INTO thread_agent_workspace_claims (claim_id,thread_id,"
                "created_runtime_generation,create_attempt,provisioner,pvc_name,status,"
                "pvc_uid,fenced_at,gc_after) SELECT gen_random_uuid(),id,"
                "runtime_generation,gen_random_uuid(),'agent','pvc-agent-s-x','fenced',"
                "'x',now(),now()+interval '10 minutes' FROM threads WHERE id=$1::uuid",
                session.id,
            )
    assert changed.endswith(" 1")

    await assert_resume_is_refused(session, 409, "can be resumed in about 10 minutes")


@pytest.mark.asyncio
async def test_an_archive_that_expires_after_an_unfinished_restore_is_missed(
    db, monkeypatch
):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.store.extract_answers = [False]
    await resume(session)
    await the_person_ends_it(session, permanent=False)
    await the_fence_is_retired(session)
    tomorrow = datetime.now(timezone.utc) + timedelta(days=1)
    assert await the_clean_up_may_take_it(session, ended_before=tomorrow)

    await assert_resume_is_refused(session, 409, "session_archive_expired")


@pytest.mark.asyncio
async def test_the_files_come_again_after_a_failed_agent_start(db, monkeypatch):
    """The recovery takes the Pod away, and with it the files it had got."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    await resume(session)
    await assert_its_files_are_there(session, pods=2)
    await session.an_agent_starts(status="created")
    await session.the_start_fails(deletes.WORKSPACE_STOPPED)

    dependencies = recovers.recovery_of(db, session.workspace_provisioner)
    dependencies.provision_or_assign.side_effect = None
    await recovers.one_pass(db, dependencies)

    await assert_its_files_are_there(session, pods=3)


@pytest.mark.asyncio
@FAILED_STARTS
async def test_the_files_come_back_after_failed_agent_starts(db, monkeypatch, failed):
    """In the first life and in a restored one: the Pod is the same all the time."""
    session = await a_session_at_work(db, monkeypatch, failed=failed)
    await session.end()
    await resume(session)
    await assert_its_files_are_there(session, pods=2)
    await session.an_agent_starts(status="created")
    await its_starts_fail(session, failed)
    newest = {**FILES, "workspace/second.md": "from the second life"}
    session.store.files[session.store.pod_uid] = newest

    await session.end()
    await resume(session)

    assert session.store.files_in_the_pod() == newest
    assert len(session.workspaces.created) == 3


async def a_failed_start_took_the_restored_pod(session, *, lost=False):
    """Only the record of its archive is left, and the store does not answer."""
    await session.end()
    await resume(session)
    await session.an_agent_starts(status="created")
    await session.the_start_fails(deletes.WORKSPACE_STOPPED)
    if lost:
        session.store.loses_everything()
    else:
        session.store.unreachable = True
    dependencies = recovers.recovery_of(session.db, session.workspace_provisioner)
    dependencies.provision_or_assign.side_effect = None
    await recovers.one_pass(session.db, dependencies)
    dependencies.provision_or_assign.assert_not_awaited()
    assert (await recovers.session(session.db, session.id))[1]["pod_name"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["the_store_is_down", "the_archive_is_gone"])
@END_OR_DELETE
async def test_a_restored_session_ends_after_a_failed_start_took_its_pod(
    db, monkeypatch, why, permanent
):
    """The Pod's name goes with it. What is left is the record of the archive."""
    session = await a_session_at_work(db, monkeypatch)
    await a_failed_start_took_the_restored_pod(
        session, lost=why == "the_archive_is_gone"
    )

    if permanent and why == "the_store_is_down":
        # Everything but the archive goes now.
        with pytest.raises(HTTPException) as refused:
            await the_person_ends_it(session, permanent=True)
        assert refused.value.status_code == 503
        session.store.unreachable = False
        await the_sweep_goes_on(session)
    else:
        await the_person_ends_it(session, permanent=permanent)

    if permanent:
        assert await session.row() is None
        return
    assert (await session.row())["status"] == "ended"
    if why == "the_archive_is_gone":
        await assert_resume_is_refused(session, 409, GONE)
    session.store.unreachable = False
    if why == "the_store_is_down":
        await resume(session)
        await assert_its_files_are_there(session, pods=3)
    await the_person_ends_it(session, permanent=True)
    assert await session.row() is None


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


@pytest.mark.asyncio
async def test_end_saves_all_files_and_names_the_pod_they_are_from(db, monkeypatch):
    """The archive is their only copy: with Git's objects, and proven whole."""
    session = await a_session_at_work(db, monkeypatch)
    pod = session.store.pod_uid

    await session.end()

    (capture,) = session.store.captures
    outcome = await db.fetchrow(
        "SELECT retirement_token FROM thread_runtime_retirement_outcomes "
        "WHERE thread_id=$1::uuid",
        session.id,
    )
    assert capture["pod"] == pod
    assert capture["strict_terminal"] is True
    assert capture["expected_runtime_incarnation"] == pod
    assert capture["expected_host_key_fingerprint"] == recovers.FINGERPRINT
    # Whoever knows this End and this Pod finds the archive again.
    assert capture["terminal_generation"] == session_end_snapshot_name(
        UUID(session.id),
        terminal_token=str(outcome["retirement_token"]),
        runtime_incarnation=pod,
    )


async def after_an_end(session):
    await session.end()


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "account"])
@pytest.mark.parametrize(
    "it_was_saved",
    [after_an_end, a_failed_start_took_the_restored_pod],
    ids=["ended", "restored"],
)
async def test_a_delete_takes_the_archives_along(db, monkeypatch, it_was_saved, who):
    session = await a_session_at_work(db, monkeypatch)
    await it_was_saved(session)
    assert session.store.named and session.store.archive
    of_an_account = {"leave_another_claim": True, "abandon_uploads": True}
    how = of_an_account if who == "account" else {}

    # Its row alone says whose archives they are.
    session.store.unreachable = True
    with pytest.raises(HTTPException) as refused:
        await the_person_ends_it(session, permanent=True, **how)
    assert refused.value.status_code == 503
    assert await session.row() is not None

    session.store.unreachable = False
    await the_sweep_goes_on(session)
    assert await session.row() is None
    assert not session.store.named and not session.store.archive


@pytest.mark.asyncio
async def test_a_delete_of_a_session_on_a_volume_does_not_wait_for_the_store(
    db, monkeypatch
):
    session = await a_session_at_work(db, monkeypatch, volume=True)
    await session.end()
    assert session.store.archive
    session.store.unreachable = True

    await the_person_ends_it(session, permanent=True)

    assert await session.row() is None
    assert session.store.deletions == 1


@pytest.mark.asyncio
async def test_a_delete_that_gives_the_files_up_does_not_wait_for_the_store(
    db, monkeypatch
):
    session = await a_session_at_work(db, monkeypatch)
    await an_end_that_can_not_save(session, monkeypatch, "the_capture_fails")
    await its_agent_is_gone(session)
    session.store.unreachable = True

    await the_person_ends_it(session, permanent=True)

    assert await session.row() is None


UNSAVED = {
    "the_capture_fails": lambda store, _: store.capture_answers.append(False),
    "the_capture_breaks": lambda store, _: store.capture_answers.append(
        RuntimeError("ssh")
    ),
    "the_store_is_down": lambda store, patch: (
        patch.setattr(store, "is_available", False),
        patch.setattr(store, "needs_reprobe", True),
    ),
}


async def an_end_that_can_not_save(session, monkeypatch, why):
    with monkeypatch.context() as patch:
        UNSAVED[why](session.store, patch)
        with pytest.raises(SessionVMSaveDue, match="are not saved yet"):
            await session.end()
    row = await session.row()
    assert row["status"] == "active" and row["runtime_retirement_token"]
    assert session.store.files_in_the_pod() == FILES
    return row


@pytest.mark.asyncio
@pytest.mark.parametrize("why", UNSAVED)
async def test_an_end_that_can_not_save_keeps_the_pod_and_is_tried_again(
    db, monkeypatch, why
):
    session = await a_session_at_work(db, monkeypatch)
    row = await an_end_that_can_not_save(session, monkeypatch, why)

    await its_agent_is_gone(session)
    await the_sweep_goes_on(session)

    assert (await session.row())["status"] == "ended"
    assert "pod" not in session.workspaces.objects
    assert session.store.archive == FILES
    first, second = session.store.captures
    assert first["terminal_generation"] == second["terminal_generation"]
    # The archive says when this End began, whichever try stored it.
    began = row["runtime_retirement_started_at"].isoformat()
    assert first["terminal_created_at"] == second["terminal_created_at"] == began


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "seen",
    [{"ready": False}, {"pod_ip": None}, {"runtime_incarnation": "another"}],
    ids=["not_ready", "no_address", "another_pod"],
)
async def test_a_workspace_that_can_not_be_read_is_not_deleted_by_end(
    db, monkeypatch, seen
):
    session = await a_session_at_work(db, monkeypatch)
    provisioner = session.workspace_provisioner
    status = provisioner.get_workspace_status

    async def what_is_seen(owner):
        return {**await status(owner), **seen}

    with monkeypatch.context() as patch:
        patch.setattr(provisioner, "get_workspace_status", what_is_seen)
        with pytest.raises(SessionVMSaveDue, match="are not saved yet"):
            await session.end()

    assert session.store.captures == []
    assert session.store.files_in_the_pod() == FILES


NOT_SAVED = (
    "The session is still ending: the files in its workspace are not saved yet. The "
    "server tries it again. To give the files up, delete the session."
)


async def what_the_page_shows(session):
    return redact_thread_metadata(dict(await session.row()))["container_lifecycle"]


@pytest.mark.asyncio
@pytest.mark.parametrize("ends_as", ["ended", "suspended"])
async def test_the_person_is_told_why_the_end_waits(db, monkeypatch, ends_as):
    session = await a_session_at_work(db, monkeypatch)
    assert await what_the_page_shows(session) is None
    session.store.capture_answers = [False] * 2
    with pytest.raises(SessionVMSaveDue):
        await (session.end() if ends_as == "ended" else it_falls_asleep(session))

    shown = await what_the_page_shows(session)
    assert shown["state"] == "unsaved"
    assert shown["reason_code"] == "session_files_not_saved"
    with pytest.raises(HTTPException) as refused:
        await resume(session)
    assert refused.value.detail == {"code": "session_ending", "message": NOT_SAVED}
    await its_agent_is_gone(session)
    with pytest.raises(HTTPException) as refused:
        await the_person_ends_it(session, permanent=False, by_a_person=True)
    assert refused.value.status_code == 503
    assert refused.value.detail["message"] == NOT_SAVED

    # From here on nobody waits for a save.
    row = await session.row()
    assert await give_the_files_up(
        db, row, str(row["runtime_retirement_token"]), then_delete=False
    )
    assert await what_the_page_shows(session) is None


@pytest.mark.asyncio
async def test_an_end_that_waits_for_something_else_names_no_files(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await an_end_that_can_not_save(session, monkeypatch, "the_capture_fails")
    await its_agent_is_gone(session)
    stays = AsyncMock(return_value=False)
    with monkeypatch.context() as patch:
        patch.setattr(
            session.workspace_provisioner, "_delete_pinned_workspace_legacy", stays
        )
        await the_sweep_goes_on(session)

    stays.assert_awaited_once()
    assert (await session.row())["runtime_retirement_token"]
    assert await what_the_page_shows(session) is None


class Detector:
    """Its passes over the Ends that are open, one after the other."""

    def __init__(self, monkeypatch):
        for grace in ("RETRY", "PROVEN_RETRY", "TERMINAL_PROBE"):
            name = f"PINNED_RETIREMENT_{grace}_GRACE_SECONDS"
            monkeypatch.setattr(stale_agent_detector, name, 0)
        monkeypatch.setattr(stale_agent_detector, "VM_END_WAIT_SECONDS", 0.3)
        self.dependencies = controls.stale_agent_detector_dependencies(
            main.app.state.resources
        )
        self.beside = {
            "vm_ends": stale_agent_detector._VMEnds(self.dependencies),
            "pod_ends": stale_agent_detector._PodEnds(self.dependencies),
        }

    async def sweeps(self):
        async def step(_name, work):
            return await work

        async with asyncio.timeout(10):
            await stale_agent_detector._retry_pinned_retirement_batch(
                **self.beside,
                dependencies=self.dependencies,
                retirement_cursor=None,
                resource_cursor=None,
                run_step=step,
            )

    async def has_finished_what_it_began(self):
        async with asyncio.timeout(10):
            await asyncio.gather(*self.beside["pod_ends"]._tasks.values())


async def an_end_is_left_to_the_detector(session, monkeypatch):
    row = await an_end_that_can_not_save(session, monkeypatch, "the_capture_fails")
    await its_agent_is_gone(session)
    return session.id, str(row["runtime_generation"])


@pytest.mark.asyncio
async def test_each_try_comes_later_and_may_take_longer(db, monkeypatch, caplog):
    session = await a_session_at_work(db, monkeypatch)
    end = await an_end_is_left_to_the_detector(session, monkeypatch)
    session.store.capture_answers = [False] * 6
    detector, pauses = Detector(monkeypatch), []

    for _ in range(6):
        await detector.sweeps()
        # This one looks too early.
        await detector.sweeps()
        _, pause = stale_agent_detector._offline_retirement_backoff[end]
        stale_agent_detector._offline_retirement_backoff[end] = (0.0, pause)
        pauses.append(pause)

    assert pauses == [300, 600, 1200, 2400, 3600, 3600]
    # The first two are that of the End itself and the first one here.
    assert [capture["limit"] for capture in session.store.captures] == [300, *pauses]
    assert "Next attempt in 300s" in caplog.text
    # One that waits is no failure of the pass.
    assert "remain unresolved" not in caplog.text
    await detector.sweeps()
    assert (await session.row())["status"] == "ended"
    assert end not in stale_agent_detector._offline_retirement_backoff


@pytest.mark.asyncio
async def test_a_long_save_does_not_hold_the_detector_up(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await an_end_is_left_to_the_detector(session, monkeypatch)
    read = asyncio.Event()
    session.store.capture_answers = [lambda _: read.wait()]
    detector = Detector(monkeypatch)

    await detector.sweeps()
    await detector.sweeps()

    assert len(session.store.captures) == 2
    assert (await session.row())["status"] == "active"
    read.set()
    await detector.has_finished_what_it_began()
    assert (await session.row())["status"] == "ended"
    assert session.store.archive == FILES


@pytest.mark.asyncio
async def test_a_delete_waits_neither_for_a_long_save_nor_for_the_pause(
    db, monkeypatch
):
    session = await a_session_at_work(db, monkeypatch)
    await an_end_is_left_to_the_detector(session, monkeypatch)

    session.store.capture_answers = [lambda _: asyncio.Event().wait()]
    detector = Detector(monkeypatch)
    await detector.sweeps()
    resources = main.app.state.resources
    answer = await controls.thread_retirement_operations(resources).end_thread_flow(
        session.id, dict(await session.row()), permanent=True, force=True
    )
    assert answer["status"] == "ending" and answer["retirement_permanent"] is True

    # What goes on without a save is not broken off again.
    provisioner, begun, goes_on = session.workspace_provisioner, [], asyncio.Event()
    delete_the_pod = provisioner._delete_pinned_workspace_legacy

    async def delete_it_slowly(*args, **how):
        begun.append(args)
        await goes_on.wait()
        return await delete_the_pod(*args, **how)

    monkeypatch.setattr(
        provisioner, "_delete_pinned_workspace_legacy", delete_it_slowly
    )
    for _ in range(3):
        await detector.sweeps()
    assert len(begun) == 1
    goes_on.set()
    await detector.has_finished_what_it_began()
    await stale_agent_detector._finish_accepted_deletes(
        dependencies=detector.dependencies
    )

    assert await session.row() is None
    assert len(session.store.captures) == 2


@pytest.mark.asyncio
async def test_an_upload_that_can_not_be_broken_off_does_not_hold_the_detector_up(
    db, monkeypatch
):
    """The real one runs in a thread, which no cancel reaches."""
    session = await a_session_at_work(db, monkeypatch)
    await an_end_is_left_to_the_detector(session, monkeypatch)
    uploaded = threading.Event()

    async def uploads(_):
        return await joined_blocking_call(uploaded.wait, 60)

    session.store.capture_answers = [uploads]
    detector, stays = Detector(monkeypatch), AsyncMock(return_value=False)
    monkeypatch.setattr(stale_agent_detector, "VM_END_WAIT_SECONDS", 1)
    await detector.sweeps()
    resources = main.app.state.resources
    await controls.thread_retirement_operations(resources).end_thread_flow(
        session.id, dict(await session.row()), permanent=True, force=True
    )
    try:
        with monkeypatch.context() as patch:
            patch.setattr(
                session.workspace_provisioner, "_delete_pinned_workspace_legacy", stays
            )
            await detector.sweeps()
            # Only the first sweep after the Delete waits for it at all.
            async with asyncio.timeout(0.9):
                await detector.sweeps()
                await detector.sweeps()
            # Nobody else goes on with this End meanwhile.
            stays.assert_not_awaited()
    finally:
        uploaded.set()
    await asyncio.wait(detector.beside["pod_ends"]._tasks.values(), timeout=10)

    await detector.sweeps()
    await detector.has_finished_what_it_began()
    await stale_agent_detector._finish_accepted_deletes(
        dependencies=detector.dependencies
    )
    assert await session.row() is None
    assert len(session.store.captures) == 2


@pytest.mark.asyncio
async def test_an_end_that_waits_for_something_else_does_not_pause(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    end = await an_end_is_left_to_the_detector(session, monkeypatch)
    detector = Detector(monkeypatch)
    stays = AsyncMock(return_value=False)
    with monkeypatch.context() as patch:
        patch.setattr(
            session.workspace_provisioner, "_delete_pinned_workspace_legacy", stays
        )
        await detector.sweeps()
        await detector.sweeps()

    assert stays.await_count == 2
    assert end not in stale_agent_detector._offline_retirement_backoff


@pytest.mark.parametrize(
    "ends_as, permanent, backing, beside",
    [
        ("ended", False, "k8s-pod:srw:uid", True),
        ("suspended", False, "k8s-pod:srw:uid", True),
        # It saves nothing.
        ("ended", True, "k8s-pod:srw:uid", False),
        ("ended", False, "k8s-pvc:srw:uid", False),
        ("ended", False, None, False),
    ],
)
def test_what_saves_the_files_of_a_pod_runs_beside_the_sweeps(
    ends_as, permanent, backing, beside
):
    context = {"settle_status": ends_as, "workspace_binding": {"backing_id": backing}}
    for stored in (context, json.dumps(context)):
        candidate = {
            "runtime_retirement_context": stored,
            "runtime_retirement_permanent": permanent,
        }
        assert stale_agent_detector._PodEnds.takes(candidate) is beside
        assert not stale_agent_detector._VMEnds.takes(candidate)


@pytest.mark.asyncio
async def test_the_detector_of_a_server_saves_beside_itself_and_stops(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await an_end_is_left_to_the_detector(session, monkeypatch)
    Detector(monkeypatch)
    stopped, saves = asyncio.Event(), asyncio.Event()

    async def for_good(_):
        saves.set()
        await asyncio.Event().wait()

    async def last_step(**_):
        await saves.wait()
        stopped.set()
        return 0

    session.store.capture_answers = [for_good]
    monkeypatch.setattr(db, "gc_offline_agents", last_step)
    monkeypatch.setattr(stale_agent_detector, "PINNED_RETIREMENT_POLL_SECONDS", 0.05)
    running = asyncio.all_tasks()
    async with asyncio.timeout(30):
        await stale_agent_detector.stale_agent_detector(
            stopped,
            dependencies=controls.stale_agent_detector_dependencies(
                main.app.state.resources
            ),
        )

    assert asyncio.all_tasks() <= running
    assert (await session.row())["status"] == "active"
    assert session.store.files_in_the_pod() == FILES


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["person", "account"])
async def test_a_delete_does_not_wait_for_the_save_of_an_open_end(db, monkeypatch, who):
    session = await a_session_at_work(db, monkeypatch)
    await an_end_that_can_not_save(session, monkeypatch, "the_capture_fails")
    await its_agent_is_gone(session)
    session.store.capture_answers = [False] * 9

    if who == "account":
        await the_person_ends_it(
            session, permanent=False, ahead_of_permanent_delete=True
        )
        assert (await session.row())["status"] == "ended"
    await the_person_ends_it(session, permanent=True)

    assert await session.row() is None
    assert "pod" not in session.workspaces.objects
    assert len(session.store.captures) == 1


@pytest.mark.asyncio
@END_OR_DELETE
async def test_a_delete_during_an_end_says_when_it_can_be_repeated(
    db, monkeypatch, permanent
):
    session = await a_session_at_work(db, monkeypatch)
    other = await db.begin_pinned_thread_retirement(session.id, permanent=not permanent)
    assert other["state"] == "pending", other

    with pytest.raises(HTTPException) as refused:
        await the_person_ends_it(session, permanent=permanent)

    assert refused.value.status_code == 409
    assert refused.value.detail["reason"] == "retirement_mode_changed"
    assert refused.value.detail.get("message") == (
        "The session is still ending. Delete it again in a minute."
        if permanent
        else None
    )


@pytest.mark.asyncio
async def test_a_delete_takes_a_working_session_without_a_strict_save(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    session.store.capture_answers = [False]

    await session.delete()

    assert await session.row() is None
    assert "pod" not in session.workspaces.objects


@pytest.mark.asyncio
async def test_an_installation_without_a_store_ends_its_sessions(db, monkeypatch):
    """Nothing is ever saved there, so no End may wait for it."""
    session = await a_session_at_work(db, monkeypatch)
    monkeypatch.setattr(session.store, "is_available", False)

    await session.end()

    assert (await session.row())["status"] == "ended"
    assert session.store.captures == []


@pytest.mark.asyncio
async def test_an_end_does_not_wait_for_a_pod_that_has_stopped(db, monkeypatch):
    """Nobody can read its files any more, so no try would ever save them."""
    session = await a_session_at_work(db, monkeypatch)
    provisioner = session.workspace_provisioner
    monkeypatch.setattr(
        provisioner, "workspace_pod_authority", AsyncMock(return_value="exact_terminal")
    )

    await session.end()

    assert (await session.row())["status"] == "ended"
    assert session.store.captures == []


@pytest.mark.asyncio
async def test_an_end_on_a_volume_is_not_held_for_its_files(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch, volume=True)
    monkeypatch.setattr(
        session.workspace_provisioner,
        "_delete_pinned_workspace_legacy",
        AsyncMock(return_value=False),
    )

    with pytest.raises(RuntimeError, match="cleanup is retryable"):
        await session.end()

    metadata = deletes.authority._json((await session.row())["metadata"])
    assert VM_END_KEY not in metadata


@pytest.mark.asyncio
async def test_a_volume_keeps_the_files_when_the_save_fails(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch, volume=True)
    session.store.capture_answers = [False]

    await session.end()

    assert (await session.row())["status"] == "ended"
    assert "pvc" in session.workspaces.objects
    (capture,) = session.store.captures
    assert not {"strict_terminal", "terminal_generation"} & set(capture)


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
async def test_a_session_that_never_got_its_workspace_finds_its_files(db, monkeypatch):
    """Also when an older version ended it: its archive has no name of its own."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.store.an_older_version_made_it()
    await resumed_without_a_workspace(session)

    await ensure(session)

    await assert_its_files_are_there(session, pods=2)


async def ended_without_its_files(session, monkeypatch, why):
    """It ends, and then its archive is not there or is no proof."""
    await session.end()
    store = session.store
    if why == "expired":
        await store.record(session.id, status="gc_deleted")
    elif why == "gone":
        store.loses_everything()
    elif why in ("cut_short", "damaged"):
        setattr(store, why, True)
    elif why == "no_store":
        monkeypatch.setattr(store, "is_available", False)
    elif why == "unproven":
        async with session.db.acquire() as conn, conn.transaction():
            await conn.execute("SET LOCAL session_replication_role='replica'")
            await conn.execute(
                "UPDATE managed_repository_process_zero_receipts SET "
                "runtime_incarnation=gen_random_uuid()::text WHERE owner_id=$1::uuid",
                session.id,
            )
    else:
        store.an_older_version_made_it()
        await store.record(session.id, **OF_AN_OLDER_VERSION[why])


async def told_in_the_chat(session):
    """What the chat and the agent's history got to read, and that starts no turn."""
    rows = await session.db.fetch(
        "SELECT role,content,turn_number FROM thread_messages WHERE thread_id=$1::uuid "
        "ORDER BY seq",
        session.id,
    )
    assert {(row["role"], row["turn_number"]) for row in rows} <= {("event", None)}
    assert not await session.db.fetchval(
        "SELECT count(*) FROM thread_input_deliveries WHERE thread_id=$1::uuid",
        session.id,
    )
    return [row["content"] for row in rows]


async def when_it_was_saved(session):
    snapshot = json.loads((await session.row())["metadata"])["snapshot"]
    saved = datetime.fromisoformat(snapshot["created_at"])
    return f", as they were saved on {saved:%Y-%m-%d at %H:%M} UTC."


BACK = "The files of this session are back"
NO_REPOS = (
    " The saved copy is of an older kind, without the folder repos/: clones there have "
    "to be made again, and work in them that was never pushed is lost. Git does not "
    "work in the workspace itself: commits and pushes fail, there is no history, and a "
    "rewind brings no files back. What was pushed before is still in the session's "
    "repository. If you need Git, start a new session and take the files along."
)
LATER_WORK = (
    " Work after that is lost: the workspace stopped before it could be saved again."
)


@pytest.mark.asyncio
@pytest.mark.parametrize("asleep", [False, True], ids=["ended", "asleep"])
async def test_an_archive_without_the_repositories_is_told_once(
    db, monkeypatch, asleep
):
    session = await a_session_at_work(db, monkeypatch)
    if asleep:
        await it_falls_asleep(session)
    else:
        await session.end()
    session.store.an_older_version_made_it()
    saved = await when_it_was_saved(session)
    await (ensure if asleep else resume)(session)

    await assert_its_files_are_there(session, pods=2)
    told = [BACK + saved + NO_REPOS]
    assert await told_in_the_chat(session) == told

    if asleep:
        return
    # The same archive once more, and then one that has everything.
    await session.an_agent_starts(status="created")
    await session.the_start_fails(deletes.WORKSPACE_STOPPED)
    dependencies = recovers.recovery_of(db, session.workspace_provisioner)
    dependencies.provision_or_assign.side_effect = None
    await recovers.one_pass(db, dependencies)
    await assert_its_files_are_there(session, pods=3)
    assert await told_in_the_chat(session) == told
    await session.an_agent_starts()
    await session.end()
    await resume(session)
    await assert_its_files_are_there(session, pods=4)
    assert await told_in_the_chat(session) == told


@pytest.mark.asyncio
async def test_an_archive_with_everything_needs_no_words(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    await resume(session)
    await assert_its_files_are_there(session, pods=2)
    assert await told_in_the_chat(session) == []


async def ends_after_its_pod_died(session, monkeypatch):
    """Nobody could read the files of that Pod any more."""
    with monkeypatch.context() as patch:
        patch.setattr(
            session.workspace_provisioner,
            "workspace_pod_authority",
            AsyncMock(return_value="exact_terminal"),
        )
        await session.end()
    assert (await session.row())["status"] == "ended"


async def works_after_a_resume(session):
    await resume(session)
    await session.an_agent_starts()
    later = {**FILES, "workspace/later.md": "from the second life"}
    session.store.files[session.store.pod_uid] = later
    return later


@pytest.mark.asyncio
@pytest.mark.parametrize("version", ["this_version", "an_older_one"])
async def test_a_restored_pod_that_dies_leaves_the_archive_from_before(
    db, monkeypatch, version
):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    told = []
    if version == "an_older_one":
        session.store.an_older_version_made_it()
        told.append(BACK + await when_it_was_saved(session) + NO_REPOS)
    without = NO_REPOS if told else ""
    saved = await when_it_was_saved(session)
    await works_after_a_resume(session)
    # Each Pod that dies loses other work.
    for pods in (3, 4):
        await ends_after_its_pod_died(session, monkeypatch)
        await resume(session)
        await assert_its_files_are_there(session, pods=pods)
        told.append(BACK + saved + LATER_WORK + without)
        assert await told_in_the_chat(session) == told
        await session.an_agent_starts()


@pytest.mark.asyncio
async def test_a_later_archive_goes_before_that_from_before(db, monkeypatch):
    """Something saved the restored Pod while it ran."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    later = await works_after_a_resume(session)
    session.store.archive = later
    await session.store.is_on_record(session.id, datetime.now(timezone.utc).isoformat())
    saved = await when_it_was_saved(session)
    await ends_after_its_pod_died(session, monkeypatch)

    await resume(session)

    assert session.store.files_in_the_pod() == later
    assert await told_in_the_chat(session) == [BACK + saved + NO_REPOS]


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["gone", "cut_short"])
async def test_an_archive_from_before_has_to_be_proven_too(db, monkeypatch, why):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    await works_after_a_resume(session)
    await ends_after_its_pod_died(session, monkeypatch)
    if why == "gone":
        session.store.loses_everything()
    else:
        session.store.cut_short = True

    await assert_resume_is_refused(session, 409, GONE)


OF_AN_OLDER_VERSION = {
    "not_saved": {"status": "capture_failed", "error": "tar"},
    "an_older_one_was_kept": {"last_capture_error": "tar"},
    "of_an_earlier_life": {"created_at": "2026-01-01T00:00:00+00:00"},
    "made_later": {"created_at": "2199-01-01T00:00:00+00:00"},
    "of_a_vm": {"source_type": "vm"},
    "another_checksum": {"checksum_sha256": "0" * 64},
    "no_checksum": {"checksum_sha256": None},
}
GONE = "The storage of this Session is gone"
LOST = {
    "expired": "session_archive_expired",
    "gone": GONE,
    "cut_short": GONE,
    "damaged": GONE,
    "no_store": GONE,
    "unproven": "SRW can't confirm that the files",
    **dict.fromkeys(OF_AN_OLDER_VERSION, GONE),
}


async def assert_resume_is_refused(session, status_code, answer):
    with pytest.raises(HTTPException) as refused:
        await resume(session)
    assert refused.value.status_code == status_code
    assert answer in str(refused.value.detail)
    assert (await session.row())["status"] == "ended"


@pytest.mark.asyncio
@pytest.mark.parametrize("why", [why for why in LOST if why != "damaged"])
async def test_a_resume_without_the_files_is_refused(db, monkeypatch, why):
    session = await a_session_at_work(db, monkeypatch)
    await ended_without_its_files(session, monkeypatch, why)

    await assert_resume_is_refused(session, 409, LOST[why])

    if why != "unproven":  # Nobody can prove its Pod for a Delete either.
        await session.delete()
        await session.assert_nothing_is_left()


@pytest.mark.asyncio
async def test_a_resume_waits_for_a_store_that_does_not_answer(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.store.unreachable = True
    await assert_resume_is_refused(session, 503, "could not be checked")

    session.store.unreachable = False
    await resume(session)
    await assert_its_files_are_there(session, pods=2)


@pytest.mark.asyncio
async def test_an_archive_that_is_taken_during_the_resume_is_missed(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    look = session.workspace_provisioner.saved_session_files

    async def and_then_the_clean_up_comes(thread_id, **how):
        files = await look(thread_id, **how)
        tomorrow = datetime.now(timezone.utc) + timedelta(days=1)
        assert await the_clean_up_may_take_it(session, ended_before=tomorrow)
        return files

    monkeypatch.setattr(
        session.workspace_provisioner,
        "saved_session_files",
        and_then_the_clean_up_comes,
    )
    await assert_resume_is_refused(session, 409, "session_archive_expired")


@pytest.mark.asyncio
async def test_the_archive_of_this_end_is_enough_for_a_resume(db, monkeypatch):
    """The copy that a restore loads is another one, if the End was cut off before it
    had made it. The restore makes it."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.store.archive = None

    await resume(session)

    await assert_its_files_are_there(session, pods=2)


@pytest.mark.asyncio
async def test_a_damaged_archive_is_told_after_the_resume(db, monkeypatch):
    """Only reading it shows that, and the Resume does not wait for that."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.store.damaged = True
    told = []

    assert await resume_with_an_agent(session, told, agents_stay=False) == []

    assert len(told) == 1 and GONE in told[0]
    assert "pod" not in session.workspaces.objects
    await the_person_ends_it(session, permanent=False)
    await the_person_ends_it(session, permanent=True)
    assert await session.row() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["virtual", "none", "vm"])
async def test_a_session_that_gets_no_pod_any_more_needs_no_files(
    db, monkeypatch, backend
):
    """Its kind of workspace was changed while it was ended."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{config_override,workspace,backend}',to_jsonb($2::text)) WHERE id=$1::uuid",
        session.id,
        backend,
    )
    session.store.loses_everything()
    await session.store.record(session.id, status="gc_deleted")
    told = []

    started = await resume_with_an_agent(session, told, agents_stay=False)

    assert (len(started), told) == (1, [])
    assert "pod" not in session.workspaces.objects
    await session.an_agent_starts()
    await its_agent_is_gone(session)
    for permanent in (False, True):
        await the_person_ends_it(session, permanent=permanent)
    await session.assert_nothing_is_left()


@pytest.mark.asyncio
@pytest.mark.parametrize("why", LOST)
async def test_no_empty_workspace_takes_the_place_of_lost_files(
    db, monkeypatch, caplog, why
):
    """Of a Session that is resumed already, as those that are stuck today."""
    session = await a_session_at_work(db, monkeypatch)
    await ended_without_its_files(session, monkeypatch, why)
    if why == "expired":
        await session.store.record(session.id, status="available")
    assert await db.resume_thread(session.id)
    if why == "expired":
        await session.store.record(session.id, status="gc_deleted")

    await ensure(session)

    assert (await recovers.session(db, session.id))[1]["status"] != "ready"
    assert "pod" not in session.workspaces.objects
    assert "because its files can't be brought back" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("locked", [False, True])
@pytest.mark.parametrize("restore", ["not_begun", "failed_once"])
async def test_nobody_publishes_the_workspace_before_its_files(
    db, monkeypatch, restore, locked
):
    """Some callers create the workspace without the ensure: a new Session, a child
    Session, a change of the tier, a wake, the repair of a lost Pod and the
    continuation of a start."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.store.extract_answers = [False, False]
    if restore == "failed_once":
        await resume(session)
    else:
        assert await db.resume_thread(session.id)

    async def create():
        create = session.workspace_provisioner.create_pinned_thread_workspace
        if not locked:
            return await create(session.id)
        async with db.thread_advisory_lock(session.id):
            return await create(session.id, runtime_lock_held=True)

    for _ in range(len(session.store.extract_answers)):
        assert not await create()
        workspace = (await recovers.session(db, session.id))[1]
        assert workspace["status"] == "pending"
        assert not (workspace["pod_ip"] or workspace["host"])
    assert await create()

    await assert_its_files_are_there(session, pods=2)


@pytest.mark.asyncio
async def test_the_database_publishes_no_pod_that_has_not_got_its_files(
    db, monkeypatch
):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.store.extract_answers = [False]
    await resume(session)
    intent = await db.fetchrow(
        "SELECT * FROM thread_workspace_provision_intents "
        "WHERE thread_id=$1::uuid AND status='planned'",
        session.id,
    )
    due = (await recovers.session(db, session.id))[1]["_snapshot_restore_required"]

    async def publish(**files):
        return await db.complete_pinned_thread_workspace_provision_intent(
            session.id,
            expected_runtime_generation=str(intent["runtime_generation"]),
            attempt_id=str(intent["attempt_id"]),
            expected_pod_uid=intent["pod_uid"],
            expected_pvc_uid=None,
            expected_seed_configmap_uid=intent["seed_configmap_uid"],
            expected_service_uid=None,
            pod_ip="10.0.0.9",
            ssh_host_key_fingerprint=recovers.FINGERPRINT,
            **files,
        )

    assert await publish() is None
    assert await publish(files={**due, "checksum_sha256": "0" * 64}) is None
    assert await publish(files=due)


@pytest.mark.asyncio
async def test_the_database_plans_a_pod_only_with_the_right_archive(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    assert await db.resume_thread(session.id)
    right = await session.workspace_provisioner.saved_session_files(session.id)

    async def plan(files, pvc_name=None):
        row, workspace, binding = await recovers.session(db, session.id)
        intent = await db.reserve_pinned_thread_workspace_provision_intent(
            session.id,
            expected_runtime_generation=str(row["runtime_generation"]),
            expected_agent_id=None,
            expected_attach_token=None,
            expected_workspace_context=workspace,
            expected_binding_context=binding,
            attempt_id=str(uuid4()),
            namespace=workspace["namespace"],
            pod_name=f"ws-session-{session.id}",
            pvc_name=pvc_name,
            seed_configmap_name=None,
            service_name=pvc_name,
            retained_service_uid=None,
            network_tier="internet-only",
            manifest_fingerprint="a" * 64,
            files=files,
        )
        return intent is not None

    assert not await plan(None)
    another = {**right, "runtime_incarnation": str(uuid4())}
    assert not await plan(another)
    assert not await plan(right, pvc_name="a-new-volume")
    # That the Pod had got another archive before is told, and not passed over.
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{workspace_container,_restored_snapshot}',$2::jsonb) WHERE id=$1::uuid",
        session.id,
        json.dumps(another),
    )
    assert not await plan(another)
    # The names are gone after a failed agent start; the record demands them still.
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,'{workspace_container}',"
        "metadata->'workspace_container' || $2::jsonb) WHERE id=$1::uuid",
        session.id,
        json.dumps({"pod_name": None, "namespace": None, "_restored_snapshot": right}),
    )
    namespace = session.workspace_provisioner._namespace
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{workspace_container,namespace}',to_jsonb($2::text)) WHERE id=$1::uuid",
        session.id,
        namespace,
    )
    assert not await plan(None)
    assert not await plan({**right, "checksum_sha256": "0" * 64})
    assert await plan(right)


@pytest.mark.asyncio
async def test_a_session_without_lost_files_gets_no_archive(db, monkeypatch):
    session = await deletes.a_starting_session(
        db, monkeypatch, claim=False, volume=False
    )
    assert await db.pinned_session_files(session.id) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("backing_id", ["k8s-vmi:x", "k8s-pvc:agent-workspaces:x"])
async def test_an_archive_means_nothing_once_the_files_are_elsewhere(
    db, monkeypatch, backing_id
):
    """A restored Session went on in a VM: its Resume does not ask for the archive."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    await resume(session)
    await session.an_agent_starts()
    await session.end()
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(jsonb_set(jsonb_set(metadata,"
        "'{_workspace_binding,backing_id}',to_jsonb($2::text)),"
        "'{workspace_container,pod_name}','null'),"
        "'{snapshot,status}','\"gc_deleted\"') WHERE id=$1::uuid",
        session.id,
        backing_id,
    )
    workspace = (await recovers.session(db, session.id))[1]
    assert workspace["_restored_snapshot"]

    assert await db.pinned_session_files(session.id) is None
    assert await db.resume_thread(session.id)


@pytest.mark.asyncio
async def test_files_from_a_pod_come_back_into_a_pod(db, monkeypatch):
    """Also when the installation gives new Sessions a volume by now."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    monkeypatch.setattr(session.workspace_provisioner, "_pvc_enabled", True)

    await resume(session)

    await assert_its_files_are_there(session, pods=2)
    assert "pvc" not in session.workspaces.objects


@pytest.mark.asyncio
async def test_a_server_that_can_not_unpack_says_so(db, monkeypatch, caplog):
    """Without that the Session gets no workspace, and nobody finds out why."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.workspace_provisioner._extract_snapshot = None

    await resume(session)

    assert (await recovers.session(db, session.id))[1]["status"] == "pending"
    assert f"unpack the files of session {session.id}" in caplog.text


@pytest.mark.asyncio
async def test_the_server_starts_with_what_unpacks_an_archive(monkeypatch):
    """The part that a double stands in for everywhere else in this file."""
    (connect,) = [
        node
        for node in ast.walk(ast.parse(inspect.getsource(lifecycle.bind_services)))
        if isinstance(node, ast.Call)
        and ast.unparse(node.func).endswith(".container_provisioner.connect")
    ]
    given = {word.arg: ast.unparse(word.value) for word in connect.keywords}
    unpacks = eval(given["extract_snapshot"], vars(lifecycle))
    assert unpacks == workspace_suspension_service._extract_snapshot
    provisioner = ContainerProvisioner()
    monkeypatch.setattr(provisioner, "_init_k8s", lambda: None)
    asked = create_autospec(unpacks, return_value=True)
    provisioner.connect(None, extract_snapshot=asked)

    assert await provisioner._bring_the_files_back(
        WorkspaceOwner.session(str(uuid4())),
        {"terminal_generation": None, "checksum_sha256": "0" * 64},
        pod_ip="10.0.0.9",
        host_key_fingerprint=recovers.FINGERPRINT,
    )

    asked.assert_awaited_once()


def test_an_older_version_does_not_finish_a_restore(monkeypatch):
    """It would publish the planned Pod without the files. It knows the Pod by the
    fingerprint of its manifest, which names the archive, too."""
    provisioner = ContainerProvisioner()
    known = dict.fromkeys(
        inspect.signature(
            provisioner._pinned_workspace_provision_fingerprint
        ).parameters
    )
    known |= {"owner": WorkspaceOwner.session(str(uuid4())), "seed_files": {}}
    known.pop("files")
    before = provisioner._pinned_workspace_provision_fingerprint(**known)

    def fingerprint(files):
        return provisioner._pinned_workspace_provision_fingerprint(**known, files=files)

    assert fingerprint(None) == before
    one, another = {"checksum_sha256": "1"}, {"checksum_sha256": "2"}
    assert len({before, fingerprint(one), fingerprint(another)}) == 3


async def resume_with_an_agent(session, told, *, agents_stay):
    """What the workspace was when the agent was started, or None without one."""
    seen = []

    async def provision_agent(**_):
        seen.append((await recovers.session(session.db, session.id))[1]["status"])
        return NS(usable=True)

    async def tell(_thread_id, _user_id, _authority, reason):
        told.append(reason)

    await resume(
        session,
        agent_provisioner=NS(
            is_available=not agents_stay, provision_agent=provision_agent
        ),
        persistent_provisioner=NS(
            is_available=agents_stay,
            create_agent_pod=lambda _, **how: provision_agent(**how),
        ),
        find_idle_persistent_agent=AsyncMock(return_value=None),
        thread_uses_pinned_execution=lambda _: True,
        await_protected_cloud_runtime_ready=AsyncMock(return_value=True),
        late_cloud_setup_tasks={},
        late_cloud_setup_attach_timeout_s=lambda: 1,
        emit_session_provisioning_failure=tell,
    )
    return seen


async def prepare_with_an_agent(session, told, monkeypatch):
    seen = []

    class Started(Exception):
        pass

    async def provision(**_):
        seen.append((await recovers.session(session.db, session.id))[1]["status"])
        raise Started

    def emit(_user_id, _thread_id, state, **extra):
        if state == "failed" and not seen:
            told.append(extra["reason"])

    monkeypatch.setattr(sessions_router, "_provision_agent_for_thread", provision)
    monkeypatch.setattr(sessions_router, "lifecycle_emit", emit)
    row = await session.row()
    before = asyncio.all_tasks()
    await sessions_router._do_prepare(
        session.id,
        str(row["user_id"]),
        None,
        None,
        thread_runtime_authority(row),
        dependencies=NS(
            store=session.db,
            container_provisioner=session.workspace_provisioner,
            workspace_suspension_service=session.suspension,
            ensure_session_workspace=ensure_session_workspace,
            await_late_cloud_setup=AsyncMock(),
            await_protected_cloud_runtime_ready=AsyncMock(return_value=True),
            session_grant_violations=AsyncMock(return_value=[]),
            session_endpoint_violations=AsyncMock(return_value=[]),
        ),
    )
    # It leaves an ensure behind, which holds the lock of the Session for a while.
    # The sweep comes again then, and a test calls it only once.
    await asyncio.gather(*asyncio.all_tasks() - before)
    return seen


async def opened(session, how, monkeypatch, told):
    if how != "prepare":
        return await resume_with_an_agent(
            session, told, agents_stay=how == "resume_with_agents_that_stay"
        )
    assert await session.db.resume_thread(session.id)
    return await prepare_with_an_agent(session, told, monkeypatch)


HOW_IT_IS_OPENED = pytest.mark.parametrize(
    "how", ["resume", "resume_with_agents_that_stay", "prepare"]
)


@pytest.mark.asyncio
@HOW_IT_IS_OPENED
async def test_the_agent_starts_after_the_files_are_back(db, monkeypatch, how):
    """It waits two minutes for its workspace and gives up then."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    told = []

    assert await opened(session, how, monkeypatch, told) == ["ready"]

    assert told == []
    await assert_its_files_are_there(session, pods=2)
    # Only so can the server take back a start that fails.
    assert (await session.row())["status"] == "created"


@pytest.mark.asyncio
@HOW_IT_IS_OPENED
async def test_no_agent_starts_while_the_files_are_not_back(db, monkeypatch, how):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.store.extract_answers = [False] * 3
    told = []

    assert await opened(session, how, monkeypatch, told) == []

    assert told == ["The saved workspace could not be restored. Try again."]
    # The next open is the next try.
    session.store.extract_answers = []
    assert await prepare_with_an_agent(session, told, monkeypatch) == ["ready"]
    assert len(told) == 1


@pytest.mark.asyncio
async def test_a_store_that_does_not_answer_is_not_a_lost_archive(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.store.extract_answers = [False]
    await resume(session)
    session.store.unreachable = True
    told = []

    assert await prepare_with_an_agent(session, told, monkeypatch) == []

    assert told == ["The storage of this Session could not be checked. Try again."]
    session.store.unreachable = False
    assert await prepare_with_an_agent(session, told, monkeypatch) == ["ready"]
    await assert_its_files_are_there(session, pods=2)


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["before_the_pod", "in_the_pod"])
async def test_a_restore_that_failed_for_good_is_told_and_can_be_left(
    db, monkeypatch, when
):
    """The archive went after the Resume. No endless start: whoever opens the Session
    is told, and can end and delete it."""
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    if when == "in_the_pod":
        session.store.extract_answers = [False]
        await resume(session)
    else:
        assert await db.resume_thread(session.id)
    session.store.loses_everything()

    for _ in range(2):
        told = []
        assert await prepare_with_an_agent(session, told, monkeypatch) == []
        assert len(told) == 1 and GONE in told[0]

    await the_person_ends_it(session, permanent=False)
    assert (await session.row())["status"] == "ended"
    if when == "in_the_pod":
        await the_fence_is_retired(session)
    await assert_resume_is_refused(session, 409, GONE)
    await the_person_ends_it(session, permanent=True)
    assert await session.row() is None


@pytest.mark.asyncio
async def test_a_restore_that_failed_for_good_can_be_deleted_at_once(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await session.end()
    session.store.extract_answers = [False]
    await resume(session)
    session.store.loses_everything()

    await the_person_ends_it(session, permanent=True)

    assert await session.row() is None


async def it_falls_asleep(session):
    """Its agent puts it to sleep, as after a long time without a message: it stops
    everything and says so, and the server saves and deletes the Pod."""
    retirement = await session.db.begin_pinned_thread_retirement(
        session.id, permanent=False, settle_status="suspended"
    )
    assert retirement["state"] == "pending", retirement
    await deletes.authority._authorize_and_ack(
        session.db, session.agents[-1], retirement, settle_status="suspended"
    )
    operations = controls.pinned_retirement_operations(main.app.state.resources)
    await operations.cleanup_pinned_thread_retirement(
        retirement, cleanup_agent_pod=False
    )
    assert await session.db.settle_pinned_thread_retirement(
        session.id,
        token=retirement["token"],
        generation=retirement["generation"],
        final_status="suspended",
    )
    await session.the_agent_exits()
    assert (await session.row())["status"] == "suspended"
    assert "pod" not in session.workspaces.objects


@pytest.mark.asyncio
async def test_a_session_that_slept_works_with_its_files(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await it_falls_asleep(session)
    told = []

    assert await prepare_with_an_agent(session, told, monkeypatch) == ["ready"]

    assert told == []
    await assert_its_files_are_there(session, pods=2)
    # The next sleep, and then an End, save what is newer.
    newest = FILES
    for rests, returns in ((it_falls_asleep, ensure), (deletes.Session.end, resume)):
        await session.an_agent_starts()
        newest = {**newest, f"workspace/{rests.__name__}.md": "newer"}
        session.store.files[session.store.pod_uid] = newest
        await rests(session)
        await returns(session)
        assert session.store.files_in_the_pod() == newest


async def while_an_ensure_looks_at_its_pod(session, monkeypatch, meanwhile):
    """The page asks for the workspace at each open, and the cluster takes its time
    to answer. What comes meanwhile does not wait for that."""
    provisioner = session.workspace_provisioner
    real, asked, go_on = (
        provisioner.workspace_pod_live,
        asyncio.Event(),
        asyncio.Event(),
    )

    async def workspace_pod_live(owner, **which):
        asked.set()
        await go_on.wait()
        return await real(owner, **which)

    with monkeypatch.context() as patch:
        patch.setattr(provisioner, "workspace_pod_live", workspace_pod_live)
        looks = asyncio.create_task(ensure(session))
        try:
            await asyncio.wait_for(asked.wait(), 10)
            answer = await meanwhile()
        finally:
            go_on.set()
            await looks
    return answer


@pytest.mark.asyncio
async def test_a_sleep_that_begins_while_an_ensure_looks_saves_the_files(
    db, monkeypatch
):
    session = await a_session_at_work(db, monkeypatch)
    pod = session.store.pod_uid
    begin = session.db.begin_pinned_thread_retirement

    async def begins(*args, **how):
        return await while_an_ensure_looks_at_its_pod(
            session, monkeypatch, lambda: begin(*args, **how)
        )

    with monkeypatch.context() as patch:
        patch.setattr(session.db, "begin_pinned_thread_retirement", begins)
        await it_falls_asleep(session)

    assert [capture["pod"] for capture in session.store.captures] == [pod]
    await ensure(session)
    await assert_its_files_are_there(session, pods=2)


@pytest.mark.asyncio
async def test_a_start_that_fails_while_an_ensure_looks_keeps_the_pod(db, monkeypatch):
    """Its newest files are nowhere else. Who follows on the failed start decides."""
    session = await a_session_at_work(db, monkeypatch)
    await it_falls_asleep(session)
    await ensure(session)
    await session.an_agent_starts(status="created")
    pod, newest = session.store.pod_uid, {**FILES, "workspace/in_the_ide.md": "newer"}
    session.store.files[pod] = newest

    await while_an_ensure_looks_at_its_pod(
        session, monkeypatch, lambda: session.the_start_fails(deletes.NEVER_BEGUN)
    )

    assert session.workspaces.objects["pod"].metadata.uid == pod
    assert session.store.files_in_the_pod() == newest


@pytest.mark.asyncio
@FAILED_STARTS
async def test_a_session_whose_start_failed_sleeps_and_wakes(db, monkeypatch, failed):
    session = await a_session_at_work(db, monkeypatch, failed=failed)
    if failed[-1] == deletes.WORKSPACE_STOPPED:
        await session.an_agent_starts()
    await it_falls_asleep(session)

    await ensure(session)

    await assert_its_files_are_there(session, pods=2)


@pytest.mark.asyncio
async def test_a_session_that_slept_gets_its_volume_again(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch, volume=True)
    volume = (await recovers.session(db, session.id))[2]["backing_id"]
    assert volume.startswith("k8s-pvc:")
    await it_falls_asleep(session)

    await ensure(session)

    _, workspace, binding = await recovers.session(db, session.id)
    assert (workspace["status"], binding["backing_id"]) == ("ready", volume)
    assert session.store.extracts == []
    await session.an_agent_starts()
    await session.end()
    await session.delete()
    await session.assert_nothing_is_left()


async def assert_it_got_its_volume_again(session, volume):
    _, workspace, binding = await recovers.session(session.db, session.id)
    assert (workspace["status"], binding["backing_id"]) == ("ready", volume)
    await session.an_agent_starts()
    await session.end()
    assert (await session.row())["status"] == "ended"


@pytest.mark.asyncio
@FAILED_STARTS
async def test_a_session_whose_start_failed_gets_its_volume_again(
    db, monkeypatch, failed
):
    session = await a_session_at_work(db, monkeypatch, volume=True, failed=failed)
    volume = (await recovers.session(db, session.id))[2]["backing_id"]
    await session.end()

    await resume(session)
    await ensure(session)

    await assert_it_got_its_volume_again(session, volume)


@pytest.mark.asyncio
async def test_a_session_whose_start_failed_wakes_with_its_volume(db, monkeypatch):
    session = await a_session_at_work(
        db, monkeypatch, volume=True, failed=[deletes.NEVER_BEGUN]
    )
    volume = (await recovers.session(db, session.id))[2]["backing_id"]
    await it_falls_asleep(session)

    await ensure(session)

    await assert_it_got_its_volume_again(session, volume)


@pytest.mark.asyncio
async def test_a_sleeping_session_ends_with_its_files(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await it_falls_asleep(session)

    await the_person_ends_it(session, permanent=False)

    assert (await session.row())["status"] == "ended"
    await resume(session)
    await assert_its_files_are_there(session, pods=2)


@pytest.mark.asyncio
async def test_a_sleeping_session_is_deleted(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await it_falls_asleep(session)

    await the_person_ends_it(session, permanent=True)

    assert await session.row() is None


@pytest.mark.asyncio
async def test_no_empty_workspace_wakes_in_place_of_lost_files(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await it_falls_asleep(session)
    session.store.loses_everything()
    told = []

    assert await prepare_with_an_agent(session, told, monkeypatch) == []

    assert GONE in told[0]
    assert (await session.row())["status"] == "suspended"
    await the_person_ends_it(session, permanent=True)
    assert await session.row() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("deleted", [False, True])
async def test_a_sleep_that_can_not_save_keeps_the_pod(db, monkeypatch, deleted):
    session = await a_session_at_work(db, monkeypatch)
    session.store.capture_answers = [False]
    with pytest.raises(SessionVMSaveDue, match="are not saved yet"):
        await it_falls_asleep(session)
    assert session.store.files_in_the_pod() == FILES
    await its_agent_is_gone(session)

    if deleted:
        session.store.capture_answers = [False] * 5
        await the_person_ends_it(session, permanent=True)
        assert await session.row() is None
        return
    await the_sweep_goes_on(session)

    assert (await session.row())["status"] == "suspended"
    await ensure(session)
    await assert_its_files_are_there(session, pods=2)


WITH_A_VOLUME_TOO = pytest.mark.parametrize("volume", [False, True])


async def its_agent_takes_messages(session, monkeypatch):
    """The agent starts, and asks itself whether it may."""
    await session.an_agent_starts(status=(await session.row())["status"])
    agent = session.agents[-1]
    with monkeypatch.context() as patch:
        patch.setattr(persistent_app, "_session", NS(postgres_conn=session.db))
        identity = NS(
            thread_id=session.id,
            session_generation=agent["generation"],
            attach_token=agent["attach_token"],
        )
        patch.setattr(persistent_app, "_session_identity", identity)
        return await persistent_app._set_pinned_control_admission(
            agent_id=agent["agent"], open_for_admission=True
        )


async def a_decision_by_mail(session):
    """Somebody clicked the link in the mail; returns the agents that it started."""
    started = []

    async def create_agent_pod(thread_id, **_):
        started.append((await recovers.session(session.db, thread_id))[1]["status"])
        return NS(usable=True)

    before = asyncio.all_tasks()
    await session_attention.wake_after_permission_decision(
        session.id,
        dependencies=NS(
            store=session.db,
            container_provisioner=session.workspace_provisioner,
            workspace_suspension=session.suspension,
            persistent_provisioner=NS(create_agent_pod=create_agent_pod),
            persistent_thread_recycler=lambda: None,
            emit_session_provisioning_failure=AsyncMock(),
        ),
    )
    await asyncio.gather(*asyncio.all_tasks() - before)
    return started


async def woken(session, how, monkeypatch, told):
    if how == "mail":
        return await a_decision_by_mail(session)
    return await prepare_with_an_agent(session, told, monkeypatch)


HOW_IT_IS_WOKEN = pytest.mark.parametrize("how", ["page", "mail"])


@pytest.mark.asyncio
@HOW_IT_IS_WOKEN
@WITH_A_VOLUME_TOO
async def test_a_session_that_is_woken_takes_messages(db, monkeypatch, how, volume):
    session = await a_session_at_work(db, monkeypatch, volume=volume)
    await it_falls_asleep(session)
    told = []

    assert await woken(session, how, monkeypatch, told) == ["ready"]

    assert ((await session.row())["status"], told) == ("created", [])
    assert await its_agent_takes_messages(session, monkeypatch)
    assert await db.mark_orphaned_threads_suspended() == []


@pytest.mark.asyncio
@HOW_IT_IS_WOKEN
@WITH_A_VOLUME_TOO
async def test_a_start_that_fails_after_the_wake_is_followed_by_another(
    db, monkeypatch, how, volume
):
    session = await a_session_at_work(db, monkeypatch, volume=volume)
    await it_falls_asleep(session)
    await woken(session, how, monkeypatch, [])

    await session.an_agent_starts(status=(await session.row())["status"])
    await session.the_start_fails(deletes.WORKSPACE_STOPPED)
    assert await db.mark_orphaned_threads_ended() == []
    dependencies = recovers.recovery_of(db, session.workspace_provisioner)
    dependencies.provision_or_assign.side_effect = None
    assert await recovers.one_pass(db, dependencies) == 1

    dependencies.provision_or_assign.assert_awaited_once()
    if volume:
        assert (await recovers.session(db, session.id))[1]["status"] == "ready"
    else:
        await assert_its_files_are_there(session, pods=3)


@pytest.mark.asyncio
@HOW_IT_IS_WOKEN
@WITH_A_VOLUME_TOO
async def test_a_session_sleeps_on_while_its_workspace_does_not_come(
    db, monkeypatch, how, volume
):
    """An agent would find it open and nothing in it."""
    session = await a_session_at_work(db, monkeypatch, volume=volume)
    await it_falls_asleep(session)
    told = []
    with monkeypatch.context() as patch:
        patch.setattr(
            session.workspace_provisioner,
            "create_pinned_thread_workspace",
            AsyncMock(return_value=False),
        )
        assert await woken(session, how, monkeypatch, told) == []

    assert (await session.row())["status"] == "suspended"
    assert told == ([RESTORE_FAILED] if how == "page" else [])
    # The next try has the workspace.
    assert await woken(session, how, monkeypatch, told) == ["ready"]
    assert (await session.row())["status"] == "created"


@pytest.mark.asyncio
@HOW_IT_IS_WOKEN
async def test_a_session_that_needs_no_pod_any_more_wakes(db, monkeypatch, how):
    session = await a_session_at_work(db, monkeypatch, volume=True)
    await it_falls_asleep(session)
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,'{config_override}',"
        """'{"workspace":{"backend":"none"}}') WHERE id=$1::uuid""",
        session.id,
    )
    told = []

    assert len(await woken(session, how, monkeypatch, told)) == 1

    assert ((await session.row())["status"], told) == ("created", [])


@pytest.mark.asyncio
async def test_only_the_life_that_sleeps_is_woken(db, monkeypatch):
    session = await a_session_at_work(db, monkeypatch)
    await it_falls_asleep(session)
    generation = str((await session.row())["runtime_generation"])

    async def wake(life):
        await session_attention.wake_pinned_session(db, session.id, generation=life)
        return (await session.row())["status"]

    assert await wake(str(uuid4())) == "suspended"
    begun = await db.begin_pinned_thread_retirement(session.id, permanent=False)
    assert begun["state"] == "pending", begun
    assert await wake(generation) == "suspended"
    assert await db.abort_pinned_thread_retirement(
        session.id, token=begun["token"], generation=generation
    )
    assert await wake(generation) == "created"
    await the_person_ends_it(session, permanent=False)
    assert await wake(generation) == "ended"


@pytest.mark.asyncio
async def test_a_session_that_waits_with_its_agent_goes_on(db, monkeypatch):
    """No other agent comes that would open it."""
    session = await a_session_at_work(db, monkeypatch)
    await db.execute(
        "UPDATE threads SET status='awaiting_user' WHERE id=$1::uuid", session.id
    )
    generation = str((await session.row())["runtime_generation"])

    await session_attention.wake_pinned_session(db, session.id, generation=generation)

    assert (await session.row())["status"] == "active"


@pytest.mark.asyncio
async def test_a_session_that_sleeps_is_not_put_to_sleep_again(db, monkeypatch):
    """The database lets no second sleep over the first one end, so it must not
    begin: neither End nor Delete would get such a Session out."""
    session = await a_session_at_work(db, monkeypatch)
    await it_falls_asleep(session)

    again = await db.begin_pinned_thread_retirement(
        session.id, permanent=False, settle_status="suspended"
    )

    assert again == {"state": "conflict", "reason": "already_suspended"}
    await the_person_ends_it(session, permanent=False)
    assert (await session.row())["status"] == "ended"


@pytest.mark.asyncio
@WITH_A_VOLUME_TOO
async def test_a_session_that_an_older_version_opened_in_its_sleep_ends(
    db, monkeypatch, volume
):
    """That version started an agent and left the Session asleep. The agent gave up."""
    session = await a_session_at_work(db, monkeypatch, volume=volume)
    await it_falls_asleep(session)
    await ensure(session)
    await session.an_agent_starts(status="suspended")
    await its_agent_is_gone(session)
    asked = []

    async def end_thread_flow(thread_id, _thread, **how):
        asked.append(how["settle_status"])
        begun = await db.begin_pinned_thread_retirement(
            thread_id, permanent=False, settle_status=how["settle_status"]
        )
        assert begun["state"] == "pending", begun

    (candidate,) = await db.mark_orphaned_threads_suspended()
    assert await stale_agent_detector.retire_orphaned_pinned_runtime(
        candidate,
        dependencies=NS(
            store=db,
            thread_retirement_operations=lambda: NS(end_thread_flow=end_thread_flow),
        ),
    )

    assert asked == ["ended"]
    await session.end()
    assert (await session.row())["status"] == "ended"
    await resume(session)
    await ensure(session)
    if volume:
        assert (await recovers.session(db, session.id))[1]["status"] == "ready"
    else:
        await assert_its_files_are_there(session, pods=3)
