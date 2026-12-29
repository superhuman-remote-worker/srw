"""The VM controller's own sweep of old disks, and a Job that ended while its VM slept.

``VM_ROOTDISK_GC_ENABLED``: the controller deletes disks without a VM that were made
more than 72 hours ago, when the orchestrator lets it. The disk of such a Job stays
until somebody deletes the Job. On real PostgreSQL with the real sweep, the real
answer of the orchestrator and the real ends. Kubernetes and the store are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from orchestrator.routers import vm_workspace_cleanup_authority as authority
from orchestrator.services.job_vm_final_save import (
    OTHER_WRITERS_SQL,
    claim_digest,
    job_disk_decision,
    writers_digest,
)
from orchestrator.services.vm_lifecycle_auth import configured_secret, sign_payload
from orchestrator.services.vm_workspace_recovery_store import VMWorkspaceRecoveryStore
from tests.test_job_end_saves_first_real_postgres import _unchecked
from tests.test_vm_idle_wake_limit_real_postgres import (
    _base_db,  # noqa: F401
    _db_fixture,  # noqa: F401
    _schema_applied,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    runtime_schema,  # noqa: F401
    whole_schema,  # noqa: F401
)
from tests.test_vm_idle_lifecycle_real_postgres import (
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_vm_job_end_while_asleep_real_postgres import job_while
from vm_controller.controller import (
    _PROVISION_GENERATION_ANNOTATION,
    CDI_PLURAL,
    VMController,
)

pytestmark = pytest.mark.asyncio

STAYS = "terminal_retention_unknown"
AGE = timedelta(hours=100)


class Sweep(VMController):
    """The controller's sweep over the one disk of this Job, ``AGE`` after it was made.

    ``stops_before_the_delete``: the controller goes down when it was let.
    """

    def __init__(self, job, monkeypatch):
        self.job = job
        self.name = f"agent-vm-{job.owner}-rootdisk"
        self.made = datetime.now(timezone.utc) - AGE
        self.stops_before_the_delete = False
        self.k8s_client = SimpleNamespace(list_namespaced_custom_object=self._listed)
        self._reconcile_workspace_cleanup_carriers = AsyncMock()
        self._active_recovery_pins = AsyncMock(return_value=())
        self._delete_workspace_cleanup_carrier = AsyncMock()
        monkeypatch.setattr(
            authority, "_store_factory", lambda: VMWorkspaceRecoveryStore(job.db)
        )
        monkeypatch.setattr(authority, "_snapshot_store", lambda: job.store)

    def _listed(self, *, plural, **_kwargs):
        if plural != CDI_PLURAL or not self.job.controller.disk_present:
            return {"items": []}
        return {
            "items": [
                {
                    "metadata": {
                        "name": self.name,
                        "uid": "the-disk",
                        "creationTimestamp": self.made.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "labels": {
                            "srw.io/rootdisk": "true",
                            "srw.io/owner-kind": "job",
                            "srw.io/owner-id": self.job.owner,
                        },
                        "annotations": {
                            _PROVISION_GENERATION_ANNOTATION: self.job.identity[
                                "generation"
                            ]
                        },
                    }
                }
            ]
        }

    async def _rootdisk_pvc_probe(self, name, **_kwargs):
        assert name == self.name
        return True, self.job.identity["pvc_uid"]

    async def _workspace_cleanup_authority_request(self, path, payload, *, operation):
        """What the orchestrator answers. Only the wire is left out."""
        route = {"acquire": authority.acquire, "complete": authority.complete}
        signed = sign_payload(
            payload,
            direction="request",
            operation=operation,
            secret=configured_secret(),
        )
        answer = await route[path.rsplit("/", 1)[1]](
            SimpleNamespace(json=AsyncMock(return_value=signed))
        )
        assert answer.status_code == 200, answer.body
        return json.loads(answer.body)

    async def _ensure_workspace_cleanup_carrier(self, reservation, **_kwargs):
        return {**reservation, "outcome": "deleted"}

    async def _refresh_workspace_cleanup_carrier(self, carrier):
        return carrier

    async def _delete_dv(self, name, *, expected_uid=None):
        assert (name, expected_uid) == (self.name, "the-disk")
        if self.stops_before_the_delete:
            raise ConnectionError("the controller goes down")
        self.job.controller.disk_present = False

    async def _reconcile_cleanup_carrier_old_identity(self, _carrier, **_kwargs):
        return not self.job.controller.disk_present


async def _others(job):
    return await job.db.fetchval(
        f"SELECT {OTHER_WRITERS_SQL} FROM jobs WHERE id=$1", UUID(job.owner)
    )


async def _its_files_are(job, files):
    """``saved``: the store has everything. ``no_store``: none is configured. In both
    cases the disk may go by the rule for a Job that ended with its VM up."""
    if files == "no_store":
        job.store.is_available = False
    else:
        saved_at = datetime.now(timezone.utc).isoformat()
        await job.db.merge_snapshot_context(
            job.owner,
            {
                "status": "available",
                "source_type": "vm",
                "phase_number": None,
                "size_compressed_bytes": 4096,
                "checksum_sha256": "of the archive",
                "created_at": saved_at,
            },
        )
        mark = {
            "version": 1,
            "saved_at": saved_at,
            "claim": claim_digest(await job.context()),
            "others": writers_digest(await _others(job)),
            "began_at": time.time(),
        }
        await _unchecked(
            job.db,
            "UPDATE jobs SET context=jsonb_set(context,'{vm,final_save}',$2::jsonb) "
            "WHERE id=$1",
            UUID(job.owner),
            json.dumps(mark),
        )
    assert (
        job_disk_decision(
            await job.context(),
            store_configured=files != "no_store",
            others=await _others(job),
        )
        == "purge"
    )


async def _sweeps_of(job):
    """The clean-ups that the controller's sweep was let begin, and their ends."""
    return [
        row["outcome"]
        for row in await job.db.fetch(
            "SELECT outcome FROM vm_workspace_cleanup_admissions WHERE owner_id=$1 "
            "AND source='controller_rootdisk_delete' AND parent_admission_id IS NULL",
            UUID(job.owner),
        )
    ]


async def _ended_asleep(db, monkeypatch, tmp_path, end="cancel", files="no_store"):
    job = await job_while(db, monkeypatch, "asleep", review=end == "approve")
    await job.has_worked()
    await job.ends(end, tmp_path)
    await job.goes_on(passes=2)
    assert (await job.operation())["phase"] == "superseded"
    assert job.controller.disk_present and not job.controller.vm_present
    await _its_files_are(job, files)
    return job


async def _is_refused(job, monkeypatch, caplog):
    """The sweep comes by and is told that the disk stays."""
    with caplog.at_level(logging.INFO):
        await Sweep(job, monkeypatch)._gc_rootdisks()

    assert job.controller.disk_present
    assert await _sweeps_of(job) == []
    [line] = [r.getMessage() for r in caplog.records if "rootdisk GC" in r.getMessage()]
    assert job.owner in line and STAYS in line


FILES = pytest.mark.parametrize("files", ["no_store", "saved"])


@FILES
@pytest.mark.parametrize("end", ["cancel", "approve"])
async def test_it_leaves_the_disk_of_a_job_that_ended_asleep(
    db, monkeypatch, tmp_path, caplog, end, files
):
    """Without a store it holds the only copy of the files."""
    job = await _ended_asleep(db, monkeypatch, tmp_path, end, files)

    await _is_refused(job, monkeypatch, caplog)

    # A person's Delete takes it, as before.
    assert await job.click() == ("deleted", "")
    assert not job.controller.disk_present


async def test_it_leaves_the_disk_while_the_sleep_is_not_closed_yet(
    db, monkeypatch, tmp_path, caplog
):
    """The orchestrator was down since the VM went: nobody closed the sleep."""
    job = await job_while(db, monkeypatch, "releasing")
    await job.has_worked()
    await job.ends("cancel", tmp_path)
    assert (await job.operation())["closed_at"] is None
    job.controller.vm_present = False
    await _its_files_are(job, "no_store")

    await _is_refused(job, monkeypatch, caplog)


@FILES
async def test_the_orchestrators_own_sweep_is_refused_too(
    db, monkeypatch, tmp_path, files
):
    """It does not list such a disk. Whoever asks under its name gets a no."""
    job = await _ended_asleep(db, monkeypatch, tmp_path, files=files)

    permit = await VMWorkspaceRecoveryStore(db).acquire_cleanup_permit(
        owner_kind="job",
        owner_id=UUID(job.owner),
        pvc_uid=UUID(job.identity["pvc_uid"]),
        request_id=uuid4(),
        source="lifecycle_vm_kept_disk",
        intent_digest="sha256:sweep",
        ended_owner_only=True,
        purges_job_disk=True,
        store_configured=files != "no_store",
    )

    assert (permit.allowed, permit.reason) == (False, STAYS)


async def test_it_takes_the_disk_when_another_vm_was_begun_since(
    db, monkeypatch, tmp_path
):
    """Then the Job did not end in that sleep, and its files count as for any other."""
    job = await _ended_asleep(db, monkeypatch, tmp_path)
    await _unchecked(
        db,
        "UPDATE jobs SET context=jsonb_set(context,'{vm,provision_generation}',"
        "to_jsonb($2::text)) WHERE id=$1",
        UUID(job.owner),
        str(uuid4()),
    )

    await Sweep(job, monkeypatch)._gc_rootdisks()

    assert not job.controller.disk_present
    assert await _sweeps_of(job) == ["deleted"]


async def test_one_that_an_older_version_let_begin_comes_to_its_end(
    db, monkeypatch, tmp_path
):
    """Its disk may be half gone, and open it holds every Resume and Delete."""
    job = await _ended_asleep(db, monkeypatch, tmp_path)
    sweep = Sweep(job, monkeypatch)
    sweep.stops_before_the_delete = True
    with monkeypatch.context() as older:
        older.setattr(
            VMWorkspaceRecoveryStore,
            "_only_a_delete_takes_the_disk",
            AsyncMock(return_value=False),
        )
        await sweep._gc_rootdisks()
    assert await _sweeps_of(job) == [None] and job.controller.disk_present

    sweep.stops_before_the_delete = False
    await sweep._gc_rootdisks()

    assert not job.controller.disk_present
    assert await _sweeps_of(job) == ["deleted"]
