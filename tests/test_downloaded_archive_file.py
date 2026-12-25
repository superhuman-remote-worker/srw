"""The local file of an archive on its way from the store into a workspace.

A download that fails removes its file. The image has Python 3.11, where
``NamedTemporaryFile`` removes it once more and raises: the caller then got a
FileNotFoundError in place of the store's error, of its own cancellation or of a
plain False. The tests run on 3.12, which does not raise, so they make it raise.
"""

import asyncio
import contextlib
import os
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from botocore.exceptions import EndpointConnectionError

from orchestrator.services.ide_session import IdeSessionService
from orchestrator.services.snapshot_service import (
    SnapshotService,
    SnapshotStoreUnreachable,
    downloaded_archive_file,
)
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService


@pytest.fixture(autouse=True)
def as_on_python_3_11(monkeypatch):
    real = tempfile.NamedTemporaryFile

    @contextlib.contextmanager
    def removes_it_once_more(**options):
        with real(**options) as file:
            try:
                yield file
            finally:
                os.unlink(file.name)

    monkeypatch.setattr(tempfile, "NamedTemporaryFile", removes_it_once_more)


@pytest.fixture(autouse=True)
def folder(monkeypatch, tmp_path):
    monkeypatch.setenv("SNAPSHOT_TMPDIR", str(tmp_path))
    return tmp_path


class BreaksOff:
    def read(self, _size):
        raise EndpointConnectionError(endpoint_url="http://store")


class NeverEnds:
    def read(self, _size):
        time.sleep(0.01)
        return b"x"


def snapshots_from(body):
    service = SnapshotService()
    service._available = True
    service._bucket = "test-bucket"
    service._s3 = SimpleNamespace(get_object=lambda **_: {"Body": body})
    service.get_manifest = AsyncMock(return_value=None)
    return service


def restore_of(body, **options):
    service = object.__new__(WorkspaceSuspensionService)
    service._snapshot_service = snapshots_from(body)
    return service._extract_snapshot("job", "10.0.0.1", **options)


@pytest.mark.asyncio
async def test_a_store_that_breaks_off_is_named(folder):
    with pytest.raises(SnapshotStoreUnreachable):
        await restore_of(BreaksOff(), raise_store_unreachable=True)
    assert os.listdir(folder) == []


@pytest.mark.asyncio
async def test_a_failed_download_is_an_answer(folder):
    assert await restore_of(BreaksOff()) is False
    assert os.listdir(folder) == []


@pytest.mark.asyncio
async def test_a_restore_that_runs_out_of_time_says_so(folder):
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await restore_of(NeverEnds(), raise_store_unreachable=True)
    assert os.listdir(folder) == []


@pytest.mark.asyncio
async def test_a_restore_that_srw_stops_ends_as_cancelled(folder):
    """Else the restore counts a try that nobody made."""
    restore = asyncio.create_task(restore_of(NeverEnds(), raise_store_unreachable=True))
    await asyncio.sleep(0.05)
    restore.cancel()
    with pytest.raises(asyncio.CancelledError):
        await restore
    assert os.listdir(folder) == []


@pytest.mark.asyncio
async def test_an_ide_without_its_snapshot_is_told_and_can_start_from_git(folder):
    """False is what makes ``_restore_session`` go on with the repository."""
    service = IdeSessionService()
    service._snapshot_service = snapshots_from(BreaksOff())
    service._set_session_context = AsyncMock()

    assert await service._extract_snapshot_to_k8s_pod("job", "10.0.0.1") is False

    service._set_session_context.assert_awaited_once_with(
        "job", {"status": "failed", "error": "Failed to download snapshot"}
    )
    assert os.listdir(folder) == []


@pytest.mark.asyncio
async def test_the_ide_of_a_vm_gets_an_answer_too(folder):
    service = IdeSessionService()
    service._snapshot_service = snapshots_from(BreaksOff())
    vm = SimpleNamespace(host="10.0.0.1", port=22, ssh_host_key_fingerprint="SHA256:vm")

    assert not await service._extract_snapshot_to_vm(
        "job",
        vm.host,
        vm.port,
        expected_host_key_fingerprint=vm.ssh_host_key_fingerprint,
        mutation_authority=AsyncMock(return_value=vm),
    )
    assert os.listdir(folder) == []


@pytest.mark.parametrize("removed", [True, False])
def test_the_file_is_there_for_the_block_and_gone_after_it(folder, removed):
    with downloaded_archive_file() as path:
        assert os.path.dirname(path) == str(folder) and os.path.getsize(path) == 0
        assert os.stat(path).st_mode & 0o777 == 0o600
        if removed:
            os.unlink(path)
    assert os.listdir(folder) == []
