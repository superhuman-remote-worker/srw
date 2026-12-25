"""The copies of the archive of a Job, one for each disk that is gone.

How many of them stay, and what SRW says that they hold. Real: the code that puts a
copy aside, and the snapshot service. Faked: the bucket, and the Job's row, which is a
dict here. With PostgreSQL: ``test_missing_vm_disk_real_postgres``.
"""

from __future__ import annotations

import asyncio
import copy
import threading
from contextlib import asynccontextmanager, nullcontext
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from orchestrator.services import snapshot_service, vm_kept_disk
from orchestrator.services.job_vm_final_save import writers_digest
from orchestrator.services.vm_provisioner import VMProvisioner
from orchestrator.services.vm_rootdisk_use import of_the_vm_before
from tests.test_snapshot_service import FakeS3, _write_tar

AT = "2026-12-25T08:00:00+00:00"
BEGAN = datetime.fromisoformat(AT).timestamp() - 60
NOBODY = {"claims": [], "running": False, "access_until": None}
CHILD = [["child", {"version": 1}]]


class Waiting:
    """A Job that waits again and again. Each of its disks goes with its VM."""

    def __init__(self, monkeypatch, tmp_path):
        self.id, self.context, self.others = str(uuid4()), {}, NOBODY
        self.tmp_path, self.now = tmp_path, datetime.now(timezone.utc)
        self.service = snapshot_service.SnapshotService()
        self.service._available, self.service._bucket = True, "bucket"
        self.service._db, self.s3 = self, FakeS3()
        self.service._s3 = self.s3
        monkeypatch.setattr(snapshot_service, "snapshot_service", self.service)
        monkeypatch.setattr(vm_kept_disk, "note_kept_copy", AsyncMock())
        monkeypatch.setattr(vm_kept_disk, "COPY_PAUSE_S", 0)

    # The database.

    async def get_job(self, _id):
        return {"id": self.id, "context": copy.deepcopy(self.context)}

    async def merge_snapshot_context(self, _id, updates):
        self.context["snapshot"] = {**self.context.get("snapshot", {}), **updates}
        return True

    @asynccontextmanager
    async def acquire(self):
        yield SimpleNamespace(
            fetchval=AsyncMock(return_value=self.others),
            fetchrow=AsyncMock(return_value=None),
            transaction=nullcontext,
        )

    # What happens.

    async def works_and_waits(self, disk, *, asks=True):
        """It gets a VM on this disk, which is saved and goes. Then its next VM is
        asked for."""
        self.now += timedelta(minutes=5)
        self.context["vm"] = {
            "provision_generation": str(uuid4()),
            "vm_uid": str(uuid4()),
            "status": "ready",
            "rootdisk_pvc_uid": disk,
            "ssh_verified_at": self.now.isoformat(),
            "provisioned_at": self.now.timestamp(),
            **of_the_vm_before(self.context.get("vm")),
        }
        self.now += timedelta(minutes=5)
        files = f"files of {disk}".encode()
        manifest = {
            "size_compressed_bytes": len(files),
            "source_type": "vm",
            "created_at": self.now.isoformat(),
        }
        archive = _write_tar(self.tmp_path, "env.tar.zst", files)
        assert await self.service.upload_snapshot(self.id, archive, manifest)
        self.context["vm"]["status"] = "deleted"
        if asks:
            made = vm_kept_disk.copy_is_being_made(self, self.id, self.context)
            assert not await made
            await self.is_tidy()

    async def is_tidy(self):
        await asyncio.gather(*getattr(self.service, "_tidying", ()))

    @property
    def kept(self):
        """The disks with a copy, each with its own files."""
        start, end = f"jobs/{self.id}/history/volume-", "/manifest.json"
        disks = {
            key[len(start) : -len(end)]
            for key in self.s3.store
            if key.startswith(start) and key.endswith(end)
        }
        for disk in disks:
            files = self.s3.store[f"{start}{disk}/env.tar.zst"]
            assert files == f"files of {disk}".encode()
        assert sum(key.startswith(start) for key in self.s3.store) == 2 * len(disks)
        return disks


@pytest.fixture
def job(monkeypatch, tmp_path):
    return Waiting(monkeypatch, tmp_path)


# --- how many stay ------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_three_newest_copies_stay(job):
    seen = []
    for number in range(6):
        await job.works_and_waits(f"disk-{number}")
        seen.append(len(job.kept))

    assert seen == [1, 2, 3, 3, 3, 3]
    assert job.kept == {"disk-3", "disk-4", "disk-5"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "named",
    [
        {"workspace_restore": {"held": True, "vm_disk": "disk-0"}},
        {"workspace_restore": {"source": "git", "saved_copy": "disk-0"}},
        {"last_vm": {"rootdisk_pvc_uid": "disk-0"}},
    ],
    ids=["held", "notice", "record"],
)
async def test_a_copy_that_the_job_still_names_stays(job, named):
    for number in range(6):
        await job.works_and_waits(f"disk-{number}")
        job.context |= named

    assert job.kept == {"disk-0", "disk-3", "disk-4", "disk-5"}


@pytest.mark.asyncio
async def test_nothing_goes_before_the_new_copy_is_there(job, monkeypatch):
    for number in range(3):
        await job.works_and_waits(f"disk-{number}")
    before = job.kept

    def down(*_args, **_how):
        raise OSError("no answer")

    with monkeypatch.context() as patch:
        patch.setattr(job.s3, "copy", down)
        disk = job.context["vm"]["rootdisk_pvc_uid"]
        assert not await job.service.keep_archive_of_volume(
            job.id,
            f"not-{disk}",
            checksum_sha256=job.context["snapshot"]["checksum_sha256"],
        )
    await job.is_tidy()

    assert len(before) == 3 and job.kept == before


@pytest.mark.asyncio
async def test_a_removal_that_failed_is_tried_again_with_the_next_copy(
    job, monkeypatch, caplog
):
    for number in range(3):
        await job.works_and_waits(f"disk-{number}")

    def down(*_args, **_how):
        raise OSError("no answer")

    with monkeypatch.context() as patch:
        patch.setattr(job.s3, "delete_object", down)
        await job.works_and_waits("disk-3")
    assert len(job.kept) == 4
    [line] = [r.getMessage() for r in caplog.records if "older copies" in r.message]
    assert job.id in line

    await job.works_and_waits("disk-4")

    assert job.kept == {"disk-2", "disk-3", "disk-4"}


@pytest.mark.asyncio
async def test_nobody_waits_for_the_removal(job, monkeypatch):
    for number in range(3):
        await job.works_and_waits(f"disk-{number}")
    answers, works = threading.Event(), job.s3.delete_object

    def silent(**how):
        if "/history/volume-" in how["Key"]:
            answers.wait(30)
        return works(**how)

    monkeypatch.setattr(job.s3, "delete_object", silent)
    monkeypatch.setattr(job, "is_tidy", AsyncMock())
    try:
        await asyncio.wait_for(job.works_and_waits("disk-3"), 10)
        assert "disk-3" in job.kept
    finally:
        answers.set()
    await Waiting.is_tidy(job)
    assert job.kept == {"disk-1", "disk-2", "disk-3"}


@pytest.mark.asyncio
async def test_half_a_copy_does_not_push_a_whole_one_out(job):
    """The manifest is written last. A stop in between leaves the archive alone."""
    for number in range(3):
        await job.works_and_waits(f"disk-{number}")
    half = f"jobs/{job.id}/history/volume-half/env.tar.zst"
    job.s3._write(half, b"files")

    await job.works_and_waits("disk-3")

    assert half in job.s3.store
    del job.s3.store[half]
    assert job.kept == {"disk-1", "disk-2", "disk-3"}


@pytest.fixture
def being_made(job, monkeypatch):
    """A copy of ``disk-0`` whose archive is read, and not yet written."""
    began, ends, ended = asyncio.Event(), threading.Event(), threading.Event()

    async def start():
        await job.works_and_waits("disk-0", asks=False)
        loop = asyncio.get_running_loop()

        def slow(source, _bucket, key, **_how):
            files = job.s3.store[source["Key"]]
            loop.call_soon_threadsafe(began.set)
            ends.wait(30)
            job.s3._write(key, files)

        monkeypatch.setattr(job.s3, "copy", slow)
        asked = asyncio.create_task(
            vm_kept_disk.keep_saved_copy(
                job, job.id, copy.deepcopy(job.context), "disk-0", wait_s=None
            )
        )
        asked.add_done_callback(lambda _asked: ended.set())
        await asyncio.wait_for(began.wait(), 10)
        return asked

    yield SimpleNamespace(start=start, ends=ends, ended=ended)
    ends.set()


@pytest.mark.asyncio
@pytest.mark.parametrize("deleted", ["job", "snapshot"])
async def test_a_copy_that_ends_after_a_delete_does_not_stay(
    job, monkeypatch, being_made, deleted
):
    """The Delete does not wait for it, and later nobody looks there any more."""
    asked = await being_made.start()

    assert await asyncio.wait_for(job.service.delete_snapshot(job.id), 10)
    assert not job.s3.store
    if deleted == "job":
        monkeypatch.setattr(job, "get_job", AsyncMock(return_value=None))
    being_made.ends.set()

    assert await asked is None
    await job.is_tidy()
    assert not job.s3.store


@pytest.mark.asyncio
async def test_a_copy_that_ends_during_a_delete_does_not_stay(
    job, monkeypatch, being_made
):
    """After the Delete has listed what there is, before the archive is gone."""
    asked, works = await being_made.start(), job.s3.delete_objects

    def slow(**how):
        being_made.ends.set()
        assert being_made.ended.wait(10)
        return works(**how)

    monkeypatch.setattr(job.s3, "delete_objects", slow)

    assert await job.service.delete_snapshot(job.id)

    assert asked.done()
    await job.is_tidy()
    assert not job.s3.store


@pytest.mark.asyncio
async def test_a_delete_that_failed_halfway_leaves_no_copy_named_that_is_gone(
    job, monkeypatch
):
    monkeypatch.setattr(vm_kept_disk, "COPY_PAUSE_S", 300)
    await job.works_and_waits("disk-0")
    assert job.kept == {"disk-0"}
    works = job.s3.delete_objects

    def refuses_the_archive(Bucket, Delete):
        copies = [o for o in Delete["Objects"] if "/history/" in o["Key"]]
        works(Bucket=Bucket, Delete={"Objects": copies})
        return {"Errors": [{"Key": "env.tar.zst", "Code": "AccessDenied"}]}

    monkeypatch.setattr(job.s3, "delete_objects", refuses_the_archive)
    assert not await job.service.delete_snapshot(job.id)
    assert job.kept == set()

    context = copy.deepcopy(job.context)
    assert await vm_kept_disk.keep_saved_copy(job, job.id, context, "disk-0")

    assert job.kept == {"disk-0"}


# --- what it holds ------------------------------------------------------------


def _saved(others=NOBODY, **more):
    """A VM on disk A, saved after the last thing that the Job did in it."""
    return {
        "provision_generation": "g1",
        "vm_uid": "u1",
        "rootdisk_pvc_uid": "A",
        "rootdisk": "kept",
        "status": "deleted",
        "ssh_verified_at": AT,
        "provisioned_at": BEGAN - 600,
        "final_save": {
            "version": 1,
            "claim": None,
            "began_at": BEGAN,
            "saved_at": AT,
            "others": writers_digest(others),
        },
        **more,
    }


def _archive():
    return {
        "status": "available",
        "source_type": "vm",
        "created_at": AT,
        "checksum_sha256": "c",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("before", "now", "has"),
    [
        (NOBODY, NOBODY, "whole"),
        # A person had it open before the save began, or a child has worked there.
        (NOBODY, {**NOBODY, "access_until": BEGAN - 1}, "whole"),
        ({**NOBODY, "claims": CHILD}, {**NOBODY, "claims": CHILD}, "whole"),
        (NOBODY, {**NOBODY, "access_until": BEGAN + 3600}, "older"),
        (NOBODY, {**NOBODY, "claims": CHILD}, "older"),
        (NOBODY, {**NOBODY, "running": True}, "older"),
    ],
    ids=["nobody", "person before", "child before", "person", "child", "running"],
)
async def test_what_somebody_else_wrote_after_the_save_is_missing(
    job, monkeypatch, before, now, has
):
    monkeypatch.setattr(
        job.service, "keep_archive_of_volume", AsyncMock(return_value=True)
    )
    job.context = {"vm": _saved(before), "snapshot": _archive()}
    job.others = now

    assert await vm_kept_disk.keep_saved_copy(job, job.id, job.context, "A") == has


@pytest.mark.asyncio
@pytest.mark.parametrize("aside", [False, True])
async def test_a_vm_that_never_ran_takes_nothing_away_from_the_copy(
    job, monkeypatch, aside
):
    """It was made on the same disk. ``aside``: a Resume has put the record of the
    one before it aside, so its own begins empty."""
    monkeypatch.setattr(
        job.service, "keep_archive_of_volume", AsyncMock(return_value=True)
    )
    first = _saved()
    fresh = VMProvisioner._fresh_provision_ctx()
    if aside:
        vm = {**fresh, **of_the_vm_before(None, first)}
    else:
        vm = {**first, **fresh, **of_the_vm_before(first)}
        vm.pop("final_save")
    vm |= {"vm_uid": "u2", "rootdisk_pvc_uid": "A", "status": "deleted"}
    job.context = {"vm": vm, "snapshot": _archive()} | (
        {"last_vm": first} if aside else {}
    )

    assert await vm_kept_disk.keep_saved_copy(job, job.id, job.context, "A") == "whole"
