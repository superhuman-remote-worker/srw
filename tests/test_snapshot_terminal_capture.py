from __future__ import annotations

import asyncio
import base64
import contextvars
import hashlib
import io
import logging
import os
import shutil
import subprocess
import tempfile
import threading
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from botocore.exceptions import ClientError

from orchestrator.services.snapshot_service import (
    CAPTURE_STOPPED_ERROR,
    CHECKOUT_TOKEN_STRIP_FAILED_STATUS,
    CREDENTIAL_EXCLUDE_PATTERNS,
    SNAPSHOT_LIMIT_FACTOR,
    SnapshotService,
    SnapshotStoreUnreachable,
    _may_record_failure,
    _read_stream_tail,
    _snapshot_tar_pipeline,
    _tool_error_lines,
    snapshot_tmp_dir,
)
from shared.runtime.services.cloud_mount import UNSENT_FILES_DIR


def _capture_process(*, stdout: list[bytes], returncode: int) -> MagicMock:
    process = MagicMock()
    process.stdout.read = AsyncMock(side_effect=[*stdout, b""])
    process.stderr.read = AsyncMock(side_effect=[b"producer failed", b""])
    process.wait = AsyncMock(return_value=returncode)
    process.returncode = returncode
    return process


def _host_key_scan_process() -> tuple[MagicMock, str]:
    key = b"terminal-workspace-host-key"
    encoded = base64.b64encode(key).decode("ascii")
    fingerprint = "SHA256:" + base64.b64encode(hashlib.sha256(key).digest()).decode(
        "ascii"
    ).rstrip("=")
    process = MagicMock()
    process.stdout.read = AsyncMock(
        side_effect=[f"10.0.0.5 ssh-ed25519 {encoded}\n".encode(), b""]
    )
    process.stderr.read = AsyncMock(side_effect=[b""])
    process.wait = AsyncMock(return_value=0)
    process.returncode = 0
    return process, fingerprint


def _blocked_process() -> MagicMock:
    """An SSH child that never sends a byte."""

    async def _blocked_read(_size):
        await asyncio.sleep(3600)

    process = MagicMock()
    process.returncode = None
    process.stdout.read = AsyncMock(side_effect=_blocked_read)
    process.stderr.read = AsyncMock(side_effect=[b""])
    process.wait = AsyncMock(return_value=0)
    process.terminate = MagicMock()
    process.kill = MagicMock()
    return process


# An earlier capture's record, as its success write left it.
EARLIER_SNAPSHOT = {
    "status": "available",
    "source_type": "pod",
    "created_at": "2026-12-01T10:00:00+00:00",
    "size_compressed_bytes": 4096,
    "phase_number": None,
    "checksum_sha256": "a" * 64,
}


class _SnapshotRecord:
    """One job's or Session's snapshot record, written the way PostgresDB
    writes it: the begin, and every write without a token, merges; a keyed
    write lands only over ``capturing`` under its own token, and drops the
    token, the start and its ``drop_keys`` before it merges. The statements
    themselves are proven on PostgreSQL in
    ``tests/test_snapshot_capture_token_real_postgres.py``."""

    def __init__(self, record: dict | None = None) -> None:
        self.record = dict(record or {})
        # Every write in order: kind ("merge" or "finish"), table, token,
        # the updates and whether it landed.
        self.writes: list[SimpleNamespace] = []

    async def get_job(self, job_id):
        return {"id": job_id, "context": {"snapshot": dict(self.record)}}

    async def get_thread(self, thread_id):
        return {"id": thread_id, "metadata": {"snapshot": dict(self.record)}}

    def _merge(self, table: str, updates: dict) -> bool:
        self.writes.append(
            SimpleNamespace(
                kind="merge",
                table=table,
                token=None,
                updates=dict(updates),
                landed=True,
            )
        )
        self.record.update(updates)
        return True

    def _finish(
        self, table: str, capture_token: str, updates: dict, drop_keys: tuple
    ) -> bool:
        landed = (
            self.record.get("status") == "capturing"
            and self.record.get("capture_token") == capture_token
        )
        self.writes.append(
            SimpleNamespace(
                kind="finish",
                table=table,
                token=capture_token,
                updates=dict(updates),
                landed=landed,
            )
        )
        if landed:
            for key in ("capture_token", "capture_started_at", *drop_keys):
                self.record.pop(key, None)
            self.record.update(updates)
        return landed

    async def merge_snapshot_context(self, job_id, updates):
        return self._merge("jobs", updates)

    async def merge_thread_snapshot_context(self, thread_id, updates):
        return self._merge("threads", updates)

    async def finish_snapshot_capture(
        self, job_id, *, capture_token, updates, drop_keys=()
    ):
        return self._finish("jobs", capture_token, updates, drop_keys)

    async def finish_thread_snapshot_capture(
        self, thread_id, *, capture_token, updates, drop_keys=()
    ):
        return self._finish("threads", capture_token, updates, drop_keys)

    def begin(self) -> dict:
        """The capture's begin: its first write, a merge."""
        first = self.writes[0]
        assert first.kind == "merge"
        return first.updates


def _token_of(begin: dict) -> str:
    """The begin's shape; answers the capture's token."""
    assert set(begin) == {"status", "capture_token", "capture_started_at"}
    assert begin["status"] == "capturing"
    token = begin["capture_token"]
    assert isinstance(token, str) and len(token) == 32
    int(token, 16)
    started = datetime.fromisoformat(begin["capture_started_at"])
    assert started.utcoffset() == timedelta(0)
    return token


def _handed_back(record: dict) -> dict:
    """The record without its failure time, which must be a UTC time."""
    record = dict(record)
    failed_at = datetime.fromisoformat(record.pop("last_capture_failed_at"))
    assert failed_at.utcoffset() == timedelta(0)
    return record


def _store() -> MagicMock:
    """An S3 client whose staged upload has the size of ``b"archive"``."""
    s3 = MagicMock()
    s3.head_object.return_value = {"ContentLength": len(b"archive")}
    return s3


async def _capture_into(
    record: _SnapshotRecord, *, process=None, authority=None, s3=None, **asked
) -> tuple[bool, SnapshotService]:
    """One non-strict Pod capture of job ``job-token`` with the real upload:
    the SSH child ``process`` (one that sends ``b"archive"`` by default), the
    store ``s3`` and the snapshot record ``record``."""
    service = SnapshotService()
    service._available = True
    service._bucket = "snapshots"
    service._s3 = s3 if s3 is not None else _store()
    service._db = record
    service._prune_history = AsyncMock()
    if process is None:
        process = _capture_process(stdout=[b"archive"], returncode=0)
    with (
        patch.object(
            SnapshotService, "_collect_environment_info", AsyncMock(return_value={})
        ),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ),
    ):
        captured = await service.capture_vm_snapshot(
            "job-token",
            "10.0.0.5",
            22,
            source_type="pod",
            capture_authority=authority,
            **asked,
        )
    return captured, service


@pytest.mark.asyncio
async def test_capture_revalidates_authority_before_context_and_ssh() -> None:
    service = SnapshotService()
    service._available = True
    service._snapshot_is_available = AsyncMock(return_value=False)
    service._set_snapshot_context = AsyncMock()
    service._record_capture_failure = AsyncMock(return_value=True)
    service.upload_snapshot = AsyncMock(return_value=True)
    authority = AsyncMock(side_effect=[True, True, False])
    create = AsyncMock(side_effect=AssertionError("lost authority must precede SSH"))

    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=create,
    ):
        captured = await service.capture_vm_snapshot(
            job_id="job-authority",
            ssh_host="10.0.0.5",
            ssh_port=22,
            capture_authority=authority,
        )

    assert captured is False
    assert authority.await_count == 3
    service._set_snapshot_context.assert_awaited_once()
    (entity_id, begin), kwargs = service._set_snapshot_context.await_args
    assert (entity_id, kwargs) == ("job-authority", {"entity_type": "jobs"})
    token = _token_of(begin)
    # The authority said no before the SSH read: the capture hands its record
    # back under its own token, without asking the authority again.
    service._record_capture_failure.assert_awaited_once_with(
        "job-authority",
        CAPTURE_STOPPED_ERROR,
        entity_type="jobs",
        previously_available=False,
        capture_token=token,
    )
    create.assert_not_awaited()
    service.upload_snapshot.assert_not_awaited()


async def _capture_ending_with_status_2(
    capture_authority,
    *,
    previously_available: bool = False,
    record: _SnapshotRecord | None = None,
) -> tuple[bool, SnapshotService]:
    """A non-strict capture whose SSH child sends a partial archive and ends
    with status 2, on the snapshot record ``record`` (an earlier snapshot's
    when ``previously_available``); ``_record_capture_failure`` is the real
    method under a mock that records its awaits."""
    service = SnapshotService()
    service._available = True
    if record is None:
        record = _SnapshotRecord(EARLIER_SNAPSHOT if previously_available else None)
    service._db = record
    service._record_capture_failure = AsyncMock(wraps=service._record_capture_failure)
    service.upload_snapshot = AsyncMock(return_value=True)
    failed = _capture_process(stdout=[b"partial"], returncode=2)
    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=AsyncMock(return_value=failed),
    ):
        captured = await service.capture_vm_snapshot(
            job_id="job-status-2",
            ssh_host="10.0.0.5",
            ssh_port=22,
            capture_authority=capture_authority,
        )
    return captured, service


@pytest.mark.asyncio
async def test_a_capture_that_lost_its_authority_without_an_earlier_snapshot_reads_capture_failed(
    caplog,
) -> None:
    from orchestrator.services import snapshot_service

    # Three asks before the spawn (the start, before "capturing", before the
    # SSH read); the fourth is the failure write's, after the child ended.
    authority = AsyncMock(side_effect=[True, True, True, False])

    with caplog.at_level("INFO", logger=snapshot_service.logger.name):
        captured, service = await _capture_ending_with_status_2(authority)

    assert captured is False
    token = _token_of(service._db.begin())
    # The authority chose the text, not whether to write: the capture hands
    # its record back instead of leaving "capturing".
    service._record_capture_failure.assert_awaited_once_with(
        "job-status-2",
        CAPTURE_STOPPED_ERROR,
        entity_type="jobs",
        previously_available=False,
        capture_token=token,
    )
    assert service._db.record == {
        "status": "capture_failed",
        "error": CAPTURE_STOPPED_ERROR,
    }
    assert authority.await_count == 4
    stopped = [
        record
        for record in caplog.records
        if "the capture is no longer the authority" in record.getMessage()
    ]
    assert [(r.levelname, r.getMessage()) for r in stopped] == [
        (
            "INFO",
            "Snapshot failure of job job-status-2: the capture is no longer "
            "the authority",
        )
    ]


@pytest.mark.asyncio
async def test_a_capture_that_keeps_its_authority_records_its_failure() -> None:
    authority = AsyncMock(return_value=True)

    captured, service = await _capture_ending_with_status_2(authority)

    assert captured is False
    service._record_capture_failure.assert_awaited_once_with(
        "job-status-2",
        "SSH tar/zstd failed (rc=2)",
        entity_type="jobs",
        previously_available=False,
        capture_token=_token_of(service._db.begin()),
    )
    assert service._db.record == {
        "status": "capture_failed",
        "error": "SSH tar/zstd failed (rc=2)",
    }
    assert authority.await_count == 4


@pytest.mark.asyncio
async def test_a_capture_without_an_authority_records_its_failure_as_before() -> None:
    captured, service = await _capture_ending_with_status_2(None)

    assert captured is False
    service._record_capture_failure.assert_awaited_once_with(
        "job-status-2",
        "SSH tar/zstd failed (rc=2)",
        entity_type="jobs",
        previously_available=False,
        capture_token=_token_of(service._db.begin()),
    )
    assert service._db.record == {
        "status": "capture_failed",
        "error": "SSH tar/zstd failed (rc=2)",
    }


@pytest.mark.asyncio
async def test_a_capture_that_lost_its_authority_hands_an_earlier_snapshot_back() -> (
    None
):
    # Nobody took the record over: the earlier snapshot is available again,
    # rather than hidden behind a "capturing" that no capture will finish.
    authority = AsyncMock(side_effect=[True, True, True, False])

    captured, service = await _capture_ending_with_status_2(
        authority, previously_available=True
    )

    assert captured is False
    service._record_capture_failure.assert_awaited_once_with(
        "job-status-2",
        CAPTURE_STOPPED_ERROR,
        entity_type="jobs",
        previously_available=True,
        capture_token=_token_of(service._db.begin()),
    )
    assert _handed_back(service._db.record) == {
        **EARLIER_SNAPSHOT,
        "last_capture_error": CAPTURE_STOPPED_ERROR,
    }
    assert authority.await_count == 4


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "took_over",
    [
        # Another capture's begin: a new token.
        {
            "status": "capturing",
            "capture_token": "f" * 32,
            "capture_started_at": "2026-12-09T08:00:00+00:00",
        },
        # A delete's merge: it leaves this capture's token in place.
        {"status": "deleted"},
    ],
    ids=["another_capture", "delete"],
)
async def test_a_capture_that_lost_its_authority_leaves_the_record_of_the_action_that_took_over(
    took_over,
) -> None:
    record = _SnapshotRecord(EARLIER_SNAPSHOT)
    taken_over: dict = {}
    asks = 0

    async def authority() -> bool:
        nonlocal asks
        asks += 1
        if asks < 4:
            return True
        # The fourth ask is the failure write's: the action that took over
        # wrote its record first.
        await record.merge_snapshot_context("job-status-2", took_over)
        taken_over.update(record.record)
        return False

    captured, service = await _capture_ending_with_status_2(authority, record=record)

    assert captured is False
    service._record_capture_failure.assert_awaited_once()
    assert [w.landed for w in record.writes if w.kind == "finish"] == [False]
    # Not "available" over a delete, nor a failure over the other capture.
    assert record.record == taken_over
    assert "last_capture_error" not in record.record
    assert "error" not in record.record


@pytest.mark.asyncio
async def test_a_capture_whose_authority_cannot_be_asked_warns_and_hands_the_record_back(
    caplog,
) -> None:
    from orchestrator.services import snapshot_service

    broke = RuntimeError("authority read broke")
    authority = AsyncMock(side_effect=[True, True, True, broke])

    with caplog.at_level("INFO", logger=snapshot_service.logger.name):
        captured, service = await _capture_ending_with_status_2(authority)

    assert captured is False
    service._record_capture_failure.assert_awaited_once_with(
        "job-status-2",
        CAPTURE_STOPPED_ERROR,
        entity_type="jobs",
        previously_available=False,
        capture_token=_token_of(service._db.begin()),
    )
    assert service._db.record == {
        "status": "capture_failed",
        "error": CAPTURE_STOPPED_ERROR,
    }
    not_asked = [r for r in caplog.records if "could not be asked" in r.getMessage()]
    assert [(r.levelname, r.getMessage()) for r in not_asked] == [
        (
            "WARNING",
            "Snapshot failure of job job-status-2: its capture's authority "
            "could not be asked",
        )
    ]
    assert not_asked[0].exc_info is not None
    assert not_asked[0].exc_info[1] is broke
    assert not [
        r for r in caplog.records if "no longer the authority" in r.getMessage()
    ]


@pytest.mark.asyncio
async def test_a_strict_refusal_that_lost_its_authority_records_no_failure() -> None:
    service = SnapshotService()
    service._available = True
    service._set_snapshot_context = AsyncMock()
    service.upload_snapshot = AsyncMock(return_value=True)
    create = AsyncMock(side_effect=AssertionError("strict pin precedes SSH"))
    # True at the start; False when the refusal's failure write asks.
    authority = AsyncMock(side_effect=[True, False])

    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=create,
    ):
        captured = await service.capture_vm_snapshot(
            job_id="terminal-thread",
            ssh_host="10.0.0.5",
            ssh_port=30022,
            source_type="pod",
            entity_type="threads",
            expected_host_key_fingerprint=None,
            strict_terminal=True,
            capture_authority=authority,
        )

    assert captured is False
    service._set_snapshot_context.assert_not_awaited()
    assert authority.await_count == 2
    # The refusal comes before any file or process: nothing to clean up.
    create.assert_not_awaited()
    service.upload_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_authority_that_raises_forbids_the_failure_write() -> None:
    async def may_record(authority) -> bool:
        return await _may_record_failure(
            authority, entity_type="threads", entity_id="thread-1"
        )

    assert await may_record(None) is True
    assert await may_record(AsyncMock(return_value=True)) is True
    assert await may_record(AsyncMock(return_value=False)) is False
    assert await may_record(AsyncMock(side_effect=RuntimeError("read broke"))) is False
    with pytest.raises(asyncio.CancelledError):
        await may_record(AsyncMock(side_effect=asyncio.CancelledError()))


@pytest.mark.asyncio
async def test_environment_probes_revalidate_before_each_ssh_connection() -> None:
    service = SnapshotService()
    authority = AsyncMock(side_effect=[True, False])
    process = MagicMock(returncode=0)
    spawn = AsyncMock(return_value=process)

    with (
        patch(
            "orchestrator.services.snapshot_service.create_owned_subprocess_exec",
            new=spawn,
        ),
        patch(
            "orchestrator.services.snapshot_service.communicate_bounded",
            new=AsyncMock(return_value=(b"package==1\n", b"")),
        ),
    ):
        info = await service._collect_environment_info(
            "10.0.0.5",
            22,
            capture_authority=authority,
        )

    assert info == {"pip_freeze": ["package==1"]}
    assert authority.await_count == 2
    assert spawn.await_count == 1


def test_orchestrator_runtime_images_include_snapshot_validator() -> None:
    repository = Path(__file__).resolve().parents[1]
    for relative_path in (
        "docker/Dockerfile.orchestrator",
        "docker/Dockerfile.orchestrator.dev",
    ):
        dockerfile = (repository / relative_path).read_text(encoding="utf-8")
        runtime_stage = dockerfile.rsplit("FROM python:3.11-slim", 1)[1]
        runtime_packages = runtime_stage.split(
            "RUN apt-get update && apt-get install -y --no-install-recommends", 1
        )[1].split("&& rm -rf /var/lib/apt/lists/*", 1)[0]

        assert "\n    zstd \\" in runtime_packages, (
            f"{relative_path} must install zstd in its runtime stage"
        )


@pytest.mark.asyncio
async def test_strict_capture_rejects_partial_archive_from_failed_tar() -> None:
    service = SnapshotService()
    service._available = True
    service._db = _SnapshotRecord()
    service.upload_snapshot = AsyncMock(return_value=True)
    failed = _capture_process(stdout=[b"partial-zstd-output"], returncode=23)
    scan, fingerprint = _host_key_scan_process()

    with (
        patch.object(
            SnapshotService, "_collect_environment_info", AsyncMock(return_value={})
        ),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(side_effect=[scan, failed]),
        ),
    ):
        captured = await service.capture_vm_snapshot(
            job_id="terminal-thread",
            ssh_host="10.0.0.5",
            ssh_port=30022,
            source_type="pod",
            entity_type="threads",
            expected_host_key_fingerprint=fingerprint,
            strict_terminal=True,
        )

    assert captured is False
    service.upload_snapshot.assert_not_awaited()
    assert failed.stderr.read.await_count == 2


@pytest.mark.asyncio
async def test_strict_archive_validation_preserves_validator_stderr() -> None:
    service = SnapshotService()
    service._available = True
    service._db = _SnapshotRecord()
    service.upload_snapshot = AsyncMock(return_value=True)
    capture = _capture_process(stdout=[b"complete-archive"], returncode=0)
    verify = MagicMock()
    verify.stderr.read = AsyncMock(
        side_effect=[b"bash: line 1: zstd: command not found\n", b""]
    )
    verify.wait = AsyncMock(return_value=127)
    verify.returncode = 127
    scan, fingerprint = _host_key_scan_process()
    create = AsyncMock(side_effect=[scan, capture, verify])

    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=create,
    ):
        captured = await service.capture_vm_snapshot(
            job_id="terminal-thread",
            ssh_host="10.0.0.5",
            ssh_port=30022,
            source_type="pod",
            entity_type="threads",
            expected_host_key_fingerprint=fingerprint,
            strict_terminal=True,
        )

    assert captured is False
    service.upload_snapshot.assert_not_awaited()
    validator_command = create.await_args_list[2].args[-1]
    assert "zstd -t --" in validator_command
    assert ">/dev/null 2>&1" not in validator_command
    # The Session's record, written under the capture's token.
    assert service._db.record == {
        "status": "capture_failed",
        "error": (
            "terminal snapshot archive validation failed: "
            "bash: line 1: zstd: command not found\n"
        ),
    }
    assert [(w.kind, w.table, w.landed) for w in service._db.writes] == [
        ("merge", "threads", True),
        ("finish", "threads", True),
    ]


@pytest.mark.asyncio
async def test_strict_capture_uses_pipefail_keeps_git_and_stamps_digest() -> None:
    service = SnapshotService()
    service._available = True
    service._db = _SnapshotRecord()
    service.upload_snapshot = AsyncMock(return_value=True)
    capture = _capture_process(stdout=[b"complete-archive"], returncode=0)
    verify = MagicMock()
    verify.stderr.read = AsyncMock(side_effect=[b""])
    verify.wait = AsyncMock(return_value=0)
    verify.returncode = 0
    scan, fingerprint = _host_key_scan_process()
    create = AsyncMock(side_effect=[scan, capture, verify])

    with (
        patch.object(
            SnapshotService, "_collect_environment_info", AsyncMock(return_value={})
        ),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=create,
        ),
    ):
        captured = await service.capture_vm_snapshot(
            job_id="terminal-thread",
            ssh_host="10.0.0.5",
            ssh_port=30022,
            source_type="pod",
            entity_type="threads",
            expected_host_key_fingerprint=fingerprint,
            strict_terminal=True,
        )

    assert captured is True
    ssh_command = create.await_args_list[1].args[-1]
    assert "bash -o pipefail" in ssh_command
    assert "--exclude=.git/objects" not in ssh_command
    assert "--exclude=*/repos/*" not in ssh_command
    assert "/usr/local/" not in ssh_command
    for pattern in CREDENTIAL_EXCLUDE_PATTERNS:
        assert f"{pattern} " in ssh_command
    manifest = service.upload_snapshot.await_args.kwargs["manifest"]
    assert manifest["strict_terminal"] is True
    assert manifest["captured_paths"] == ["/home/agent-host/"]
    assert (
        manifest["sha256_compressed"] == hashlib.sha256(b"complete-archive").hexdigest()
    )


def test_strict_archive_round_trip_preserves_git_objects_and_repo_state(
    tmp_path: Path,
) -> None:
    # Production roots live under /home; the pipeline intentionally excludes
    # /tmp, so create this fixture under the repository instead of pytest's
    # default /tmp base.
    with tempfile.TemporaryDirectory(
        prefix="snapshot-roundtrip-", dir=Path.home()
    ) as root:
        source = Path(root) / "workspace"
        git_object = source / ".git" / "objects" / "aa" / "object"
        repo_file = source / "repos" / "project" / "state.txt"
        git_object.parent.mkdir(parents=True)
        repo_file.parent.mkdir(parents=True)
        git_object.write_bytes(b"durable-git-object")
        repo_file.write_text("undo-authority", encoding="utf-8")
        archive = tmp_path / "workspace.tar.zst"

        command = _snapshot_tar_pipeline([str(source)], strict_terminal=True)
        with archive.open("wb") as output:
            completed = subprocess.run(
                ["bash", "-c", command],
                stdout=output,
                stderr=subprocess.PIPE,
                check=False,
            )
        assert completed.returncode == 0, completed.stderr.decode(errors="replace")

        restored = tmp_path / "restored"
        restored.mkdir()
        extracted = subprocess.run(
            [
                "bash",
                "-o",
                "pipefail",
                "-c",
                f"zstd -dc -- {archive} | tar -xf - -C {restored}",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        assert extracted.returncode == 0, extracted.stderr.decode(errors="replace")
        restored_git = next(restored.rglob(".git/objects/aa/object"))
        restored_repo = next(restored.rglob("repos/project/state.txt"))
        assert restored_git.read_bytes() == b"durable-git-object"
        assert restored_repo.read_text(encoding="utf-8") == "undo-authority"


def _git(*args: str, cwd: Path) -> subprocess.CompletedProcess:
    """Real Git, untouched by this machine's own Git configuration."""
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(cwd),
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "LC_ALL": "C",
    }
    return subprocess.run(
        [
            "git",
            "-c",
            "user.name=SRW test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "init.defaultBranch=main",
            *args,
        ],
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )


@pytest.mark.skipif(
    not all(shutil.which(tool) for tool in ("tar", "zstd", "git")),
    reason="needs tar, zstd and git",
)
def test_strict_round_trip_keeps_uncommitted_and_ignored_files(tmp_path: Path) -> None:
    """A strict job-end archive gives back the working tree as the job left
    it: uncommitted changes, ignored files and the checkouts under ``repos/``,
    with a repository Git can read."""
    # The pipeline excludes /tmp/*, so the fixture lives under the home folder.
    with tempfile.TemporaryDirectory(
        prefix="snapshot-worktree-", dir=Path.home()
    ) as root:
        home = Path(root) / "agent-host"
        workspace = home / "workspace"
        workspace.mkdir(parents=True)
        files = {
            "committed.txt": b"committed and unchanged\n",
            "notes.txt": b"changed after the last commit\n",
            "build/output.log": b"ignored build output\n",
            "repos/x/state.txt": b"a checkout's own file\n",
        }
        assert _git("init", "-q", cwd=workspace).returncode == 0
        (workspace / ".gitignore").write_text("build/\nrepos/\n", encoding="utf-8")
        (workspace / "committed.txt").write_bytes(files["committed.txt"])
        (workspace / "notes.txt").write_bytes(b"as committed\n")
        assert _git("add", ".", cwd=workspace).returncode == 0
        assert _git("commit", "-q", "-m", "base", cwd=workspace).returncode == 0
        (workspace / "notes.txt").write_bytes(files["notes.txt"])
        (workspace / "build").mkdir()
        (workspace / "build" / "output.log").write_bytes(files["build/output.log"])
        checkout = workspace / "repos" / "x"
        checkout.mkdir(parents=True)
        assert _git("init", "-q", cwd=checkout).returncode == 0
        (checkout / "state.txt").write_bytes(files["repos/x/state.txt"])
        assert _git("add", "state.txt", cwd=checkout).returncode == 0
        assert _git("commit", "-q", "-m", "checkout", cwd=checkout).returncode == 0
        archive = tmp_path / "workspace.tar.zst"

        command = _snapshot_tar_pipeline([str(home)], strict_terminal=True)
        with archive.open("wb") as output:
            completed = subprocess.run(
                ["bash", "-c", command],
                stdout=output,
                stderr=subprocess.PIPE,
                check=False,
            )
        assert completed.returncode == 0, completed.stderr.decode(errors="replace")

        restored = tmp_path / "restored"
        restored.mkdir()
        extracted = subprocess.run(
            [
                "bash",
                "-o",
                "pipefail",
                "-c",
                f"zstd -dc -- {archive} | tar -xf - -C {restored}",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        assert extracted.returncode == 0, extracted.stderr.decode(errors="replace")

    restored_workspace = next(
        path.parent
        for path in restored.rglob("workspace/.git")
        if path.parent.name == "workspace"
    )
    for name, content in files.items():
        assert (restored_workspace / name).read_bytes() == content, name
    assert (restored_workspace / "repos" / "x" / ".git").is_dir()

    status = _git("status", "--porcelain", cwd=restored_workspace)
    assert status.returncode == 0, status.stderr.decode(errors="replace")
    assert status.stdout.decode().splitlines() == [" M notes.txt"]
    fsck = _git("fsck", cwd=restored_workspace)
    assert fsck.returncode == 0, fsck.stderr.decode(errors="replace")
    checkout_fsck = _git("fsck", cwd=restored_workspace / "repos" / "x")
    assert checkout_fsck.returncode == 0, checkout_fsck.stderr.decode(errors="replace")


def test_strict_archive_omits_connector_credentials_and_keeps_user_ssh(
    tmp_path: Path,
) -> None:
    """The sole durable copy of an emptyDir home holds no connector credential.

    Env connector files, the managed ssh-agent namespace and legacy external
    repository keys are rewritten on every attach; the user's own ``~/.ssh``
    content must survive the terminal snapshot.
    """
    with tempfile.TemporaryDirectory(
        prefix="snapshot-credentials-", dir=Path.home()
    ) as root:
        home = Path(root) / "agent-host"
        fixture = {
            ".srw-credentials/0123abcd.sh": "export C0=env-secret\n",
            ".srw-credentials/0123abcd.json": "{}",
            ".ssh/srw-managed/config.d/srw-repo-x.conf": "Host srw-repo-x\n",
            ".ssh/srw-managed/agents/srw-repo-x.state": "pid=1\n",
            ".ssh/srw-managed/known_hosts": "gitea ssh-ed25519 AAAA\n",
            ".ssh/repo_github": "legacy-private-key\n",
            ".ssh/config": "Include ~/.ssh/srw-managed/config.d/*.conf\n",
            ".ssh/id_ed25519": "user-private-key\n",
            ".ssh/known_hosts": "example ssh-ed25519 AAAA\n",
            ".ssh/repository-notes": "user file with a similar name\n",
            "workspace/repos/project/state.txt": "undo-authority",
            ".cache/srw/rclone/t1/workspace/rclone.conf": "pass = obscured\n",
            ".cache/srw/rclone/t1/workspace/bearer.token": "bearer\n",
            ".cache/srw/rclone/t1/workspace/bearer.token.new.0a1b": "bearer\n",
            ".cache/srw/rclone/t1/workspace/.bearer.token.Xy12AbCd": "bearer\n",
            ".cache/srw/rclone/t1/workspace/bearer-helper.sh": "exec cat token\n",
            ".cache/srw/rclone/t1/workspace/vfs-cache/vfs/r/notes.md": "cached\n",
            # Files of a retired cloud folder that were never uploaded.
            f"{UNSENT_FILES_DIR}/docs-20261223T200000Z/a/draft.odt": "only here\n",
        }
        for relative, content in fixture.items():
            path = home / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
        archive = tmp_path / "home.tar.zst"

        command = _snapshot_tar_pipeline([str(home)], strict_terminal=True)
        with archive.open("wb") as output:
            completed = subprocess.run(
                ["bash", "-c", command],
                stdout=output,
                stderr=subprocess.PIPE,
                check=False,
            )
        assert completed.returncode == 0, completed.stderr.decode(errors="replace")

    listing = subprocess.run(
        ["bash", "-o", "pipefail", "-c", f"zstd -dc -- {archive} | tar -tf -"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    assert not [m for m in listing if "/.srw-credentials" in m]
    assert not [m for m in listing if "/.ssh/srw-managed" in m]
    assert not [m for m in listing if "/.ssh/repo_" in m]
    assert not [m for m in listing if m.endswith("/rclone.conf")]
    assert not [m for m in listing if "bearer.token" in m]
    for kept in (
        ".cache/srw/rclone/t1/workspace/bearer-helper.sh",
        ".cache/srw/rclone/t1/workspace/vfs-cache/vfs/r/notes.md",
        f"{UNSENT_FILES_DIR}/docs-20261223T200000Z/a/draft.odt",
        ".ssh/config",
        ".ssh/id_ed25519",
        ".ssh/known_hosts",
        ".ssh/repository-notes",
        "workspace/repos/project/state.txt",
    ):
        assert any(m.endswith(f"agent-host/{kept}") for m in listing), kept


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "manifest",
    [
        None,
        {},
        {"strict_terminal": False},
        {"strict_terminal": True},
        {"strict_terminal": True, "sha256_compressed": "0" * 63},
        {"strict_terminal": True, "sha256_compressed": "G" * 64},
    ],
)
async def test_strict_download_rejects_manifest_downgrade(
    tmp_path: Path, manifest: object
) -> None:
    payload = b"strict-snapshot"
    destination = tmp_path / "snapshot.tar.zst"
    service = SnapshotService()
    service._available = True
    service._bucket = "snapshots"
    service._s3 = MagicMock()
    service._s3.get_object.return_value = {"Body": io.BytesIO(payload)}
    service.get_manifest = AsyncMock(return_value=manifest)

    restored = await service.download_snapshot(
        "thread-id",
        str(destination),
        entity_type="threads",
        require_strict_terminal=True,
    )

    assert restored is False


@pytest.mark.asyncio
async def test_strict_download_accepts_only_matching_digest(tmp_path: Path) -> None:
    payload = b"strict-snapshot"
    destination = tmp_path / "snapshot.tar.zst"
    service = SnapshotService()
    service._available = True
    service._bucket = "snapshots"
    service._s3 = MagicMock()
    service._s3.get_object.return_value = {"Body": io.BytesIO(payload)}
    service.get_manifest = AsyncMock(
        return_value={
            "strict_terminal": True,
            "sha256_compressed": hashlib.sha256(payload).hexdigest(),
        }
    )

    assert await service.download_snapshot(
        "thread-id",
        str(destination),
        entity_type="threads",
        require_strict_terminal=True,
    )


@pytest.mark.asyncio
async def test_cancelled_capture_kills_and_reaps_child() -> None:
    service = SnapshotService()
    service._available = True
    service._db = _SnapshotRecord()
    process = MagicMock()
    process.returncode = None
    process.stdout.read = AsyncMock(side_effect=asyncio.CancelledError)
    process.stderr.read = AsyncMock(side_effect=[b""])
    process.wait = AsyncMock(return_value=0)
    process.kill = MagicMock()
    process.terminate = MagicMock()
    scan, fingerprint = _host_key_scan_process()

    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=AsyncMock(side_effect=[scan, process]),
    ):
        with pytest.raises(asyncio.CancelledError):
            await service.capture_vm_snapshot(
                job_id="terminal-thread",
                ssh_host="10.0.0.5",
                ssh_port=30022,
                source_type="pod",
                entity_type="threads",
                expected_host_key_fingerprint=fingerprint,
                strict_terminal=True,
            )

    process.terminate.assert_called_once_with()
    process.kill.assert_not_called()
    assert process.wait.await_count >= 1


@pytest.mark.asyncio
async def test_strict_capture_timeout_kills_and_reaps_child(monkeypatch) -> None:
    async def _blocked_read(_size):
        await asyncio.sleep(3600)

    service = SnapshotService()
    service._available = True
    service._db = _SnapshotRecord()
    process = MagicMock()
    process.returncode = None
    process.stdout.read = AsyncMock(side_effect=_blocked_read)
    process.stderr.read = AsyncMock(side_effect=[b""])
    process.wait = AsyncMock(return_value=0)
    process.kill = MagicMock()
    process.terminate = MagicMock()
    scan, fingerprint = _host_key_scan_process()
    monkeypatch.setenv("STATELESS_TERMINAL_SNAPSHOT_TIMEOUT_S", "0.01")

    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=AsyncMock(side_effect=[scan, process]),
    ):
        captured = await service.capture_vm_snapshot(
            job_id="terminal-thread",
            ssh_host="10.0.0.5",
            ssh_port=30022,
            source_type="pod",
            entity_type="threads",
            expected_host_key_fingerprint=fingerprint,
            strict_terminal=True,
        )

    assert captured is False
    process.terminate.assert_called_once_with()
    process.kill.assert_not_called()
    assert process.wait.await_count >= 1


@pytest.mark.asyncio
@pytest.mark.parametrize(("factor", "captured"), ((1.0, False), (20.0, True)))
async def test_a_background_end_may_read_for_longer(
    monkeypatch, factor, captured
) -> None:
    chunks = [b"complete-archive", b""]

    async def slow_read(_size):
        await asyncio.sleep(0.2)
        return chunks.pop(0)

    service = SnapshotService()
    service._available = True
    service._db = _SnapshotRecord()
    service.upload_snapshot = AsyncMock(return_value=True)
    capture = _capture_process(stdout=[], returncode=0)
    capture.stdout.read = AsyncMock(side_effect=slow_read)
    verify = _capture_process(stdout=[], returncode=0)
    scan, fingerprint = _host_key_scan_process()
    monkeypatch.setenv("STATELESS_TERMINAL_SNAPSHOT_TIMEOUT_S", "0.1")
    # The attempt sets it in its own task, whose context ends with it.
    raised = contextvars.copy_context()
    raised.run(SNAPSHOT_LIMIT_FACTOR.set, factor)

    with (
        patch.object(
            SnapshotService, "_collect_environment_info", AsyncMock(return_value={})
        ),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(side_effect=[scan, capture, verify]),
        ),
    ):
        attempt = asyncio.get_running_loop().create_task(
            service.capture_vm_snapshot(
                job_id="terminal-thread",
                ssh_host="10.0.0.5",
                ssh_port=30022,
                source_type="pod",
                entity_type="threads",
                expected_host_key_fingerprint=fingerprint,
                strict_terminal=True,
            ),
            context=raised,
        )
        assert await attempt is captured

    assert service.upload_snapshot.await_count == int(captured)


@pytest.mark.asyncio
async def test_regular_capture_has_timeout_and_reaps_child(monkeypatch) -> None:
    async def _blocked_read(_size):
        await asyncio.sleep(3600)

    service = SnapshotService()
    service._available = True
    service._db = _SnapshotRecord()
    process = MagicMock()
    process.returncode = None
    process.stdout.read = AsyncMock(side_effect=_blocked_read)
    process.stderr.read = AsyncMock(side_effect=[b""])
    process.wait = AsyncMock(return_value=0)
    process.terminate = MagicMock()
    process.kill = MagicMock()
    monkeypatch.setenv("SNAPSHOT_CAPTURE_TIMEOUT_S", "0.01")

    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=AsyncMock(return_value=process),
    ):
        captured = await service.capture_vm_snapshot(
            job_id="ordinary-job",
            ssh_host="10.0.0.5",
            ssh_port=22,
        )

    assert captured is False
    process.terminate.assert_called_once_with()
    process.kill.assert_not_called()
    assert process.wait.await_count >= 1


@pytest.mark.asyncio
async def test_capture_stderr_tail_is_bounded() -> None:
    stream = MagicMock()
    stream.read = AsyncMock(side_effect=[b"a" * 40000, b"b" * 40000, b"c" * 40000, b""])

    tail = await _read_stream_tail(stream, limit=65536)

    assert len(tail) == 65536
    assert tail == (b"b" * 25536) + (b"c" * 40000)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fingerprint",
    [
        None,
        "",
        "SHA256:",
        "md5:abc",
        "SHA256:bad value",
        "SHA256:" + ("A" * 42),
        "SHA256:" + ("A" * 42) + "=",
        "SHA256:" + ("A" * 42) + "_",
    ],
)
async def test_strict_capture_refuses_missing_or_malformed_pin_before_ssh(
    fingerprint,
) -> None:
    service = SnapshotService()
    service._available = True
    service.upload_snapshot = AsyncMock(return_value=True)
    create = AsyncMock(side_effect=AssertionError("strict pin precedes SSH"))

    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=create,
    ):
        captured = await service.capture_vm_snapshot(
            job_id="terminal-thread",
            ssh_host="10.0.0.5",
            ssh_port=30022,
            source_type="pod",
            entity_type="threads",
            expected_host_key_fingerprint=fingerprint,
            strict_terminal=True,
        )

    assert captured is False
    create.assert_not_awaited()
    service.upload_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_available_upload_snapshot_promotes_history_and_canonical(
    tmp_path: Path,
) -> None:
    archive = tmp_path / "env.tar.zst"
    archive.write_bytes(b"archive")
    service = SnapshotService()
    service._available = True
    service._bucket = "snapshots"
    service._s3 = MagicMock()

    uploaded = await service.upload_snapshot(
        job_id="job-id",
        tar_path=str(archive),
        manifest={"version": 1},
    )

    assert uploaded is True
    assert service._s3.upload_file.call_count == 1
    copied_keys = [call.args[2] for call in service._s3.copy.call_args_list]
    assert len(copied_keys) == 2
    assert any(
        "/history/" in key and key.endswith("/env.tar.zst") for key in copied_keys
    )
    assert "jobs/job-id/env.tar.zst" in copied_keys
    manifest_keys = [
        call.kwargs["Key"] for call in service._s3.put_object.call_args_list
    ]
    assert len(manifest_keys) == 2
    assert any(
        "/history/" in key and key.endswith("/manifest.json") for key in manifest_keys
    )
    assert "jobs/job-id/manifest.json" in manifest_keys


@pytest.mark.asyncio
async def test_cancelled_s3_upload_joins_blocking_writer_before_return(
    tmp_path: Path,
) -> None:
    archive = tmp_path / "env.tar.zst"
    archive.write_bytes(b"archive")
    entered = threading.Event()
    release = threading.Event()

    def _blocked_upload(*_args, **_kwargs):
        entered.set()
        assert release.wait(timeout=5)
        raise RuntimeError("writer failed after caller cancellation")

    service = SnapshotService()
    service._available = True
    service._bucket = "snapshots"
    service._s3 = MagicMock()
    service._s3.upload_file.side_effect = _blocked_upload

    uploading = asyncio.create_task(
        service.upload_snapshot(
            job_id="thread-id",
            tar_path=str(archive),
            manifest={"version": 1},
            entity_type="threads",
        )
    )
    deadline = asyncio.get_running_loop().time() + 2
    while not entered.is_set():
        assert asyncio.get_running_loop().time() < deadline
        await asyncio.sleep(0.01)

    uploading.cancel()
    await asyncio.sleep(0.02)
    assert not uploading.done()
    service._s3.put_object.assert_not_called()

    release.set()
    with pytest.raises(asyncio.CancelledError):
        await uploading

    service._s3.upload_file.assert_called_once()
    service._s3.put_object.assert_not_called()


@pytest.mark.asyncio
async def test_cancelled_snapshot_delete_joins_blocking_delete_before_return() -> None:
    entered = threading.Event()
    release = threading.Event()

    def _blocked_delete(*_args, **_kwargs):
        entered.set()
        assert release.wait(timeout=5)

    service = SnapshotService()
    service._available = True
    service._bucket = "snapshots"
    service._s3 = MagicMock()
    paginator = service._s3.get_paginator.return_value
    paginator.paginate.return_value = [
        {"Contents": [{"Key": "threads/thread-id/env.tar.zst"}]}
    ]
    service._s3.delete_objects.side_effect = _blocked_delete
    service._set_snapshot_context = AsyncMock()

    deleting = asyncio.create_task(
        service.delete_snapshot("thread-id", entity_type="threads")
    )
    deadline = asyncio.get_running_loop().time() + 2
    while not entered.is_set():
        assert asyncio.get_running_loop().time() < deadline
        await asyncio.sleep(0.01)

    deleting.cancel()
    await asyncio.sleep(0.02)
    assert not deleting.done()
    service._set_snapshot_context.assert_not_awaited()

    release.set()
    with pytest.raises(asyncio.CancelledError):
        await deleting

    service._s3.delete_objects.assert_called_once()
    service._set_snapshot_context.assert_not_awaited()


@pytest.mark.asyncio
async def test_cancelled_snapshot_delete_joins_initial_prefix_list() -> None:
    entered = threading.Event()
    release = threading.Event()

    class _BlockedPages:
        def __iter__(self):
            entered.set()
            assert release.wait(timeout=5)
            return iter([])

    service = SnapshotService()
    service._available = True
    service._bucket = "snapshots"
    service._s3 = MagicMock()
    paginator = service._s3.get_paginator.return_value
    paginator.paginate.return_value = _BlockedPages()

    deleting = asyncio.create_task(
        service.delete_snapshot("thread-id", entity_type="threads")
    )
    deadline = asyncio.get_running_loop().time() + 2
    while not entered.is_set():
        assert asyncio.get_running_loop().time() < deadline
        await asyncio.sleep(0.01)

    deleting.cancel()
    await asyncio.sleep(0.02)
    assert not deleting.done()
    service._s3.delete_objects.assert_not_called()

    release.set()
    with pytest.raises(asyncio.CancelledError):
        await deleting

    service._s3.delete_objects.assert_not_called()


@pytest.mark.asyncio
async def test_snapshot_delete_rejects_partial_s3_batch_failure() -> None:
    service = SnapshotService()
    service._available = True
    service._bucket = "snapshots"
    service._s3 = MagicMock()
    paginator = service._s3.get_paginator.return_value
    paginator.paginate.return_value = [
        {"Contents": [{"Key": "threads/thread-id/env.tar.zst"}]}
    ]
    service._s3.delete_objects.return_value = {
        "Deleted": [],
        "Errors": [{"Key": "threads/thread-id/env.tar.zst", "Code": "AccessDenied"}],
    }
    service._set_snapshot_context = AsyncMock()

    assert await service.delete_snapshot("thread-id", entity_type="threads") is False
    service._set_snapshot_context.assert_not_awaited()


@pytest.mark.asyncio
async def test_snapshot_delete_requires_empty_prefix_after_batch() -> None:
    service = SnapshotService()
    service._available = True
    service._bucket = "snapshots"
    service._s3 = MagicMock()
    paginator = service._s3.get_paginator.return_value
    paginator.paginate.side_effect = [
        [{"Contents": [{"Key": "threads/thread-id/env.tar.zst"}]}],
        [{"Contents": [{"Key": "threads/thread-id/env.tar.zst"}]}],
        [{"Contents": [{"Key": "threads/thread-id/env.tar.zst"}]}],
    ]
    service._s3.delete_objects.return_value = {"Deleted": []}
    service._set_snapshot_context = AsyncMock()

    assert await service.delete_snapshot("thread-id", entity_type="threads") is False
    service._set_snapshot_context.assert_not_awaited()


@pytest.mark.asyncio
async def test_failed_recapture_keeps_an_available_snapshot() -> None:
    """A retried terminal teardown re-captures against a VM that is already
    going away. That failure must not downgrade the snapshot the first attempt
    uploaded — the artifact is still in S3 and restorable."""
    service = SnapshotService()
    service._available = True
    service._db = _SnapshotRecord({"status": "available", "checksum_sha256": "abc"})
    service.upload_snapshot = AsyncMock(return_value=True)
    failed = _capture_process(stdout=[], returncode=255)

    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=AsyncMock(return_value=failed),
    ):
        captured = await service.capture_vm_snapshot(
            job_id="job-recapture",
            ssh_host="10.42.0.47",
            ssh_port=22,
            source_type="vm",
        )

    assert captured is False
    service.upload_snapshot.assert_not_awaited()
    for write in service._db.writes:
        assert write.updates.get("status") != "capture_failed"
    # "capturing" is written before the SSH step; the failure must hand the
    # earlier snapshot back by restoring "available", not leave "capturing".
    assert _handed_back(service._db.record) == {
        "status": "available",
        "checksum_sha256": "abc",
        "last_capture_error": "SSH tar/zstd failed (rc=255)",
    }


class _GoneRecord(_SnapshotRecord):
    """A record whose row is gone: no merge lands (``PostgresDB`` answers
    False)."""

    def _merge(self, table: str, updates: dict) -> bool:
        self.writes.append(
            SimpleNamespace(
                kind="merge",
                table=table,
                token=None,
                updates=dict(updates),
                landed=False,
            )
        )
        return False


@pytest.mark.asyncio
@pytest.mark.parametrize("previously_available", [False, True])
async def test_a_failure_write_without_a_token_reports_what_it_wrote(
    previously_available, caplog
) -> None:
    caplog.set_level(logging.WARNING)
    gone = SnapshotService()
    gone._db = _GoneRecord()

    assert (
        await gone._record_capture_failure(
            "job-gone", "boom", previously_available=previously_available
        )
        is False
    )
    assert [write.landed for write in gone._db.writes] == [False]
    # Nothing was written, so nothing says an earlier snapshot was kept.
    assert "keeping it" not in caplog.text

    landed = SnapshotService()
    landed._db = _SnapshotRecord()
    assert (
        await landed._record_capture_failure(
            "job-here", "boom", previously_available=previously_available
        )
        is True
    )
    assert [write.landed for write in landed._db.writes] == [True]


@pytest.mark.asyncio
async def test_a_capture_over_the_size_limit_keeps_an_available_snapshot(
    monkeypatch,
) -> None:
    from orchestrator.services import snapshot_service

    monkeypatch.setattr(snapshot_service, "_snapshot_archive_max_bytes", lambda: 4)
    record = _SnapshotRecord(EARLIER_SNAPSHOT)

    captured, _ = await _capture_into(record)

    assert captured is False
    assert _handed_back(record.record) == {
        **EARLIER_SNAPSHOT,
        "last_capture_error": "Snapshot exceeds size limit",
    }


@pytest.mark.asyncio
async def test_a_capture_that_times_out_keeps_an_available_snapshot(
    monkeypatch,
) -> None:
    monkeypatch.setenv("SNAPSHOT_CAPTURE_TIMEOUT_S", "0.01")
    record = _SnapshotRecord(EARLIER_SNAPSHOT)

    captured, _ = await _capture_into(record, process=_blocked_process())

    assert captured is False
    # The timeout carries no text of its own; the record says what happened.
    assert _handed_back(record.record) == {
        **EARLIER_SNAPSHOT,
        "last_capture_error": "The snapshot did not finish in time.",
    }


@pytest.mark.asyncio
async def test_an_upload_failure_keeps_an_available_snapshot() -> None:
    record = _SnapshotRecord(EARLIER_SNAPSHOT)
    s3 = _store()
    s3.upload_file.side_effect = OSError("staging upload broke")

    captured, _ = await _capture_into(record, s3=s3)

    assert captured is False
    # The store's canonical archive was never touched.
    s3.copy.assert_not_called()
    assert _handed_back(record.record) == {
        **EARLIER_SNAPSHOT,
        "last_capture_error": "staging upload broke",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("asks", "canonical_replaced"),
    [(4, False), (5, False), (6, True)],
    ids=["before_the_staging_upload", "before_the_promotion", "before_the_record"],
)
async def test_an_upload_whose_publication_authority_says_no_hands_the_record_back(
    asks, canonical_replaced
) -> None:
    # Three asks in the capture before its SSH read; the upload asks at its
    # start, before it promotes the staged archive and before the record.
    record = _SnapshotRecord(EARLIER_SNAPSHOT)
    authority = AsyncMock(side_effect=[True] * (asks - 1) + [False])
    s3 = _store()

    captured, _ = await _capture_into(record, authority=authority, s3=s3)

    assert captured is False
    assert authority.await_count == asks
    if canonical_replaced:
        assert "jobs/job-token/env.tar.zst" in [
            call.args[2] for call in s3.copy.call_args_list
        ]
        # The store's canonical archive is this capture's now: the earlier
        # snapshot's checksum no longer names it, so it is not handed back.
        assert record.record == {
            **EARLIER_SNAPSHOT,
            "status": "capture_failed",
            "error": CAPTURE_STOPPED_ERROR,
        }
    else:
        s3.copy.assert_not_called()
        assert _handed_back(record.record) == {
            **EARLIER_SNAPSHOT,
            "last_capture_error": CAPTURE_STOPPED_ERROR,
        }


@pytest.mark.asyncio
async def test_a_success_clears_the_errors_of_an_earlier_try() -> None:
    record = _SnapshotRecord(
        {
            **EARLIER_SNAPSHOT,
            "error": "SSH tar/zstd failed (rc=2)",
            "last_capture_error": "Snapshot exceeds size limit",
            "last_capture_failed_at": "2026-12-01T11:00:00+00:00",
        }
    )

    captured, _ = await _capture_into(record)

    assert captured is True
    created_at = datetime.fromisoformat(record.record.pop("created_at"))
    assert created_at.utcoffset() == timedelta(0)
    assert record.record == {
        "status": "available",
        "source_type": "pod",
        "size_compressed_bytes": len(b"archive"),
        "phase_number": None,
        "checksum_sha256": hashlib.sha256(b"archive").hexdigest(),
    }


@pytest.mark.asyncio
async def test_a_success_whose_record_another_capture_took_over_reports_no_snapshot(
    caplog,
) -> None:
    from orchestrator.services import snapshot_service

    record = _SnapshotRecord(EARLIER_SNAPSHOT)
    other = {
        "status": "capturing",
        "capture_token": "f" * 32,
        "capture_started_at": "2026-12-09T08:00:00+00:00",
    }
    s3 = _store()

    def staged_while_another_capture_began(*_args, **_kwargs):
        record.record.update(other)

    s3.upload_file.side_effect = staged_while_another_capture_began

    with caplog.at_level("INFO", logger=snapshot_service.logger.name):
        captured, _ = await _capture_into(record, s3=s3)

    # The upload went through, but the record is the other capture's: this
    # capture reports no snapshot and leaves the record as it is.
    assert captured is False
    assert [(w.kind, w.landed) for w in record.writes] == [
        ("merge", True),
        ("finish", False),
    ]
    assert record.record == {**EARLIER_SNAPSHOT, **other}
    not_reported = [r for r in caplog.records if "not reported" in r.getMessage()]
    assert [(r.levelname, r.getMessage()) for r in not_reported] == [
        (
            "INFO",
            "Snapshot of job job-token uploaded but not reported: its record "
            "could not be written as this capture's",
        )
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "outcome",
    [
        "uploaded",
        "archive_failed",
        "too_large",
        "timed_out",
        "upload_failed",
        "stopped_before_the_read",
        "stopped_at_the_upload",
    ],
)
async def test_every_outcome_write_names_the_capture_token(
    outcome, monkeypatch
) -> None:
    from orchestrator.services import snapshot_service

    record = _SnapshotRecord(EARLIER_SNAPSHOT)
    process = None
    authority = None
    s3 = _store()
    if outcome == "archive_failed":
        process = _capture_process(stdout=[b"partial"], returncode=2)
    elif outcome == "too_large":
        monkeypatch.setattr(snapshot_service, "_snapshot_archive_max_bytes", lambda: 4)
    elif outcome == "timed_out":
        monkeypatch.setenv("SNAPSHOT_CAPTURE_TIMEOUT_S", "0.01")
        process = _blocked_process()
    elif outcome == "upload_failed":
        s3.upload_file.side_effect = OSError("staging upload broke")
    elif outcome == "stopped_before_the_read":
        authority = AsyncMock(side_effect=[True, True, False])
    elif outcome == "stopped_at_the_upload":
        authority = AsyncMock(side_effect=[True, True, True, False])

    captured, _ = await _capture_into(
        record, process=process, authority=authority, s3=s3
    )

    assert captured is (outcome == "uploaded")
    begin, *outcomes = record.writes
    token = _token_of(begin.updates)
    # One outcome, written under the begin's token, and it landed: the
    # record is this capture's no longer.
    assert [(w.kind, w.token, w.landed) for w in outcomes] == [("finish", token, True)]
    assert "capture_token" not in record.record
    assert "capture_started_at" not in record.record
    assert record.record["status"] == "available"


@pytest.mark.asyncio
@pytest.mark.parametrize("begin", ["raises", "answers_false", "no_database"])
async def test_a_capture_whose_begin_did_not_land_does_not_run(begin, caplog) -> None:
    from orchestrator.services import snapshot_service

    record = _SnapshotRecord(EARLIER_SNAPSHOT)
    if begin == "raises":
        record.merge_snapshot_context = AsyncMock(
            side_effect=ConnectionError("database gone")
        )
    elif begin == "answers_false":
        record.merge_snapshot_context = AsyncMock(return_value=False)
    service = SnapshotService()
    service._available = True
    service._bucket = "snapshots"
    service._s3 = _store()
    service._db = None if begin == "no_database" else record
    create = AsyncMock(side_effect=AssertionError("no SSH read without the begin"))

    with (
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=create,
        ),
        caplog.at_level("WARNING", logger=snapshot_service.logger.name),
    ):
        captured = await service.capture_vm_snapshot(
            "job-token", "10.0.0.5", 22, source_type="pod"
        )

    assert captured is False
    create.assert_not_awaited()
    # The store is untouched and nothing else is written: the record keeps
    # the earlier snapshot, which the store still holds.
    service._s3.upload_file.assert_not_called()
    service._s3.copy.assert_not_called()
    service._s3.put_object.assert_not_called()
    assert record.writes == []
    assert record.record == EARLIER_SNAPSHOT
    if begin != "no_database":
        record.merge_snapshot_context.assert_awaited_once()
    not_started = [r for r in caplog.records if "not started" in r.getMessage()]
    assert [(r.levelname, r.getMessage()) for r in not_started] == [
        (
            "WARNING",
            "Snapshot of job job-token not started: its record could not be "
            "marked as capturing",
        )
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("broken_key", "broken_call"),
    [
        ("jobs/job-token/env.tar.zst", "copy"),
        ("jobs/job-token/manifest.json", "put_object"),
    ],
    ids=["canonical_copy", "canonical_manifest"],
)
async def test_an_upload_failure_at_or_after_the_canonical_copy_reads_capture_failed(
    broken_key, broken_call
) -> None:
    record = _SnapshotRecord(EARLIER_SNAPSHOT)
    s3 = _store()

    def copy(_source, _bucket, key):
        if broken_call == "copy" and key == broken_key:
            raise OSError("canonical write broke")

    def put_object(**kwargs):
        if broken_call == "put_object" and kwargs["Key"] == broken_key:
            raise OSError("canonical write broke")

    s3.copy.side_effect = copy
    s3.put_object.side_effect = put_object

    captured, _ = await _capture_into(record, s3=s3)

    assert captured is False
    # The canonical object may hold this capture's archive now: the earlier
    # snapshot's checksum is not handed back over it.
    assert record.record == {
        **EARLIER_SNAPSHOT,
        "status": "capture_failed",
        "error": "canonical write broke",
    }
    assert [(w.kind, w.landed) for w in record.writes] == [
        ("merge", True),
        ("finish", True),
    ]


@pytest.mark.asyncio
async def test_an_upload_size_mismatch_keeps_an_available_snapshot() -> None:
    record = _SnapshotRecord(EARLIER_SNAPSHOT)
    s3 = _store()
    s3.head_object.return_value = {"ContentLength": 3}

    captured, _ = await _capture_into(record, s3=s3)

    assert captured is False
    # Nothing was promoted: the canonical archive is still the earlier one.
    s3.copy.assert_not_called()
    assert _handed_back(record.record) == {
        **EARLIER_SNAPSHOT,
        "last_capture_error": "post-upload size mismatch (s3=3 manifest=7)",
    }
    assert [(w.kind, w.landed) for w in record.writes] == [
        ("merge", True),
        ("finish", True),
    ]


@pytest.mark.parametrize("auth_type", ["basic", "keycloak_client_credentials"])
def test_every_mount_start_rewrites_the_excluded_rclone_files(auth_type) -> None:
    """A home restored without rclone.conf and bearer.token still mounts.

    The snapshot excludes both files; every mount start recreates the state
    directory, writes the bearer token (Keycloak auth) and creates the rclone
    config before rclone first reads either.
    """
    from types import SimpleNamespace

    from shared.runtime.services.cloud_mount import RcloneMountManager

    home = "/home/agent-host"
    backend = SimpleNamespace(
        resolve_home_path=lambda relative: f"{home}/{relative}",
        claim_resource_fenced=False,
        root=f"{home}/workspace",
    )
    auth = (
        {"type": "basic", "password": "reader-secret"}
        if auth_type == "basic"
        else {
            "type": auth_type,
            "issuer": "https://auth.example.test/realms/srw",
            "client_id": "srw-agent",
            "client_secret": "client-secret",
        }
    )
    mount = {
        "mount_id": "m1",
        "workspace_name": "workspace",
        "target_path": "/cloud/workspace",
        "source": {
            "type": "webdav",
            "config": {"url": "https://cloud.example.test/dav", "user": "reader"},
        },
        "auth": auth,
    }
    manager = RcloneMountManager(
        thread_id="t1",
        cloud_cfg={"driver": "rclone", "mounts": [mount]},
        workspace_backend=backend,
        workspace_root=Path(f"{home}/workspace"),
    )
    state = manager._state_for_mount(mount, 0)
    script = manager._mount_script(
        mount, state, initial_token=None if auth_type == "basic" else "bearer"
    )

    # The layout the snapshot fixtures above exclude.
    assert state.config_path == f"{home}/.cache/srw/rclone/t1/workspace/rclone.conf"
    assert state.token_path == f"{home}/.cache/srw/rclone/t1/workspace/bearer.token"
    mkdir = script.index(f"mkdir -p {state.state_dir} ")
    create = script.index(f"rclone --config {state.config_path} config create")
    first_read = script.index(f"rclone --config {state.config_path} cat")
    assert mkdir < create < first_read
    if auth_type != "basic":
        token = script.index(f"cat > {state.token_path} <<")
        assert mkdir < token < create


def test_strict_pipeline_reports_the_file_tar_could_not_read() -> None:
    command = _snapshot_tar_pipeline(["/nonexistent-srw-path"], strict_terminal=True)
    completed = subprocess.run(
        ["bash", "-c", command], capture_output=True, check=False, timeout=30
    )
    # The capture accepts a strict archive only when the pipeline as a whole
    # exits 0 (pipefail); tar's text now reaches the SSH stderr tail.
    assert completed.returncode != 0
    assert b"nonexistent-srw-path" in completed.stderr


def test_non_strict_pipeline_is_unchanged() -> None:
    command = _snapshot_tar_pipeline(["/home/agent-host/"], strict_terminal=False)
    assert "2>/dev/null | zstd -1 -T0" in command
    assert "--exclude=.git/objects" in command
    assert not command.startswith("bash")


def test_snapshot_tmp_dir(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.delenv("SNAPSHOT_TMPDIR", raising=False)
    assert snapshot_tmp_dir() is None
    monkeypatch.setenv("SNAPSHOT_TMPDIR", str(tmp_path))
    assert snapshot_tmp_dir() == str(tmp_path)
    monkeypatch.setenv("SNAPSHOT_TMPDIR", str(tmp_path / "missing"))
    assert snapshot_tmp_dir() is None


@pytest.mark.asyncio
async def test_capture_archive_is_written_under_the_snapshot_tmp_dir(
    monkeypatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("SNAPSHOT_TMPDIR", str(tmp_path))
    service = SnapshotService()
    service._available = True
    service._snapshot_is_available = AsyncMock(return_value=False)
    service._set_snapshot_context = AsyncMock()
    calls: list[dict] = []
    real = tempfile.NamedTemporaryFile

    def recorder(*args, **kwargs):
        calls.append(kwargs)
        return real(*args, **kwargs)

    failed = _capture_process(stdout=[], returncode=255)
    with (
        patch("tempfile.NamedTemporaryFile", new=recorder),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=failed),
        ),
    ):
        await service.capture_vm_snapshot(
            job_id="job-tmpdir", ssh_host="10.0.0.5", ssh_port=22, source_type="vm"
        )

    assert calls and calls[0]["dir"] == str(tmp_path)


def test_tool_error_lines_keep_only_tar_and_zstd() -> None:
    tail = (
        b"Warning: Permanently added '10.42.0.7' (ED25519) to known hosts.\n"
        b"ssh: connect to host 10.42.0.7 port 22: Connection refused\n"
        b"tar: /home/agent-host/x: Cannot open: Permission denied\n"
        b"  zstd: error 70 : Write error\n"
    )
    assert _tool_error_lines(tail) == (
        "tar: /home/agent-host/x: Cannot open: Permission denied\n"
        "  zstd: error 70 : Write error"
    )


def test_tool_error_lines_edge_cases() -> None:
    assert _tool_error_lines(b"ssh: nope\nWarning: x\n") == ""
    many = b"".join(b"tar: file%05d: Cannot open\n" % i for i in range(300))
    out = _tool_error_lines(many)
    expected = "\n".join(line for line in many.decode().splitlines()).encode()[-2048:]
    assert out.encode() == expected
    assert len(out.encode()) == 2048
    assert _tool_error_lines(b"tar: a\x00b\n") == "tar: ab"


async def _failed_capture(*, strict: bool, stderr: bytes) -> dict:
    """The snapshot record a failed capture leaves."""
    service = SnapshotService()
    service._available = True
    service._db = _SnapshotRecord()
    failed = _capture_process(stdout=[b"partial"], returncode=2)
    failed.stderr.read = AsyncMock(side_effect=[stderr, b""])
    scan, fingerprint = _host_key_scan_process()
    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=AsyncMock(side_effect=[scan, failed] if strict else [failed]),
    ):
        kwargs = (
            dict(
                source_type="pod",
                entity_type="threads",
                expected_host_key_fingerprint=fingerprint,
                strict_terminal=True,
            )
            if strict
            else dict(source_type="vm")
        )
        captured = await service.capture_vm_snapshot(
            job_id="terminal-thread", ssh_host="10.0.0.5", ssh_port=22, **kwargs
        )
    assert captured is False
    return service._db.record


_MIXED_STDERR = (
    b"ssh: connect to host 10.0.0.5 port 22: Connection reset\n"
    b"tar: /home/agent-host/secret: Cannot open: EACCES\n"
)


@pytest.mark.asyncio
async def test_strict_capture_failure_stores_tars_lines_and_no_ssh_line() -> None:
    stored = await _failed_capture(strict=True, stderr=_MIXED_STDERR)
    assert stored["status"] == "capture_failed"
    assert stored["error"] == (
        "SSH tar/zstd failed (rc=2): tar: /home/agent-host/secret: Cannot open: EACCES"
    )
    assert "ssh:" not in stored["error"]


@pytest.mark.asyncio
async def test_strict_capture_failure_without_tool_lines_keeps_old_text() -> None:
    stored = await _failed_capture(strict=True, stderr=b"ssh: broken\n")
    assert stored["error"] == "SSH tar/zstd failed (rc=2)"


@pytest.mark.asyncio
async def test_non_strict_capture_failure_stores_the_old_text() -> None:
    stored = await _failed_capture(strict=False, stderr=_MIXED_STDERR)
    assert stored["error"] == "SSH tar/zstd failed (rc=2)"


@pytest.mark.asyncio
async def test_a_failed_strip_fails_the_strict_capture_before_any_upload(
    caplog,
) -> None:
    from orchestrator.services import snapshot_service

    service = SnapshotService()
    service._available = True
    service._db = _SnapshotRecord()
    service.upload_snapshot = AsyncMock(return_value=True)
    scan, fingerprint = _host_key_scan_process()
    remote: list[subprocess.CompletedProcess] = []

    def spawn(*argv: str, **_kwargs) -> MagicMock:
        if argv[0] == "ssh-keyscan":
            return scan
        # The remote command, run by a local shell, with a strip that fails.
        remote.append(
            subprocess.run(
                ["bash", "-c", argv[-1]], capture_output=True, check=False, timeout=30
            )
        )
        return _capture_process(
            stdout=[remote[-1].stdout] if remote[-1].stdout else [],
            returncode=remote[-1].returncode,
        )

    with (
        patch(
            "orchestrator.services.snapshot_service.strip_checkout_tokens_command",
            return_value="false",
        ),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(side_effect=spawn),
        ),
        caplog.at_level("ERROR", logger=snapshot_service.logger.name),
    ):
        captured = await service.capture_vm_snapshot(
            job_id="terminal-thread",
            ssh_host="10.0.0.5",
            ssh_port=30022,
            source_type="pod",
            entity_type="threads",
            expected_host_key_fingerprint=fingerprint,
            strict_terminal=True,
        )

    # The shell left before tar wrote a byte, with the strip's own status.
    assert [(run.returncode, run.stdout) for run in remote] == [
        (CHECKOUT_TOKEN_STRIP_FAILED_STATUS, b"")
    ]
    assert captured is False
    service.upload_snapshot.assert_not_awaited()
    # Through the keyed failure write, with the strip's own text.
    assert service._db.writes[-1].kind == "finish"
    stored = service._db.record
    assert stored == {
        "status": "capture_failed",
        "error": (
            f"Repository token strip failed (rc={CHECKOUT_TOKEN_STRIP_FAILED_STATUS}): "
            "the Git configuration of a clone under workspace/repos could not be "
            "read or rewritten"
        ),
    }
    assert "tar/zstd" not in stored["error"]
    # The orchestrator's log names the strip too.
    assert any(
        "Repository token strip failed" in record.getMessage()
        for record in caplog.records
    )


def test_unusable_snapshot_tmp_dir_warns_once(monkeypatch, tmp_path, caplog) -> None:
    from orchestrator.services import snapshot_service

    monkeypatch.setattr(snapshot_service, "_warned_tmp_dirs", set())
    missing = str(tmp_path / "missing")
    monkeypatch.setenv("SNAPSHOT_TMPDIR", missing)
    with caplog.at_level("WARNING", logger=snapshot_service.logger.name):
        assert snapshot_tmp_dir() is None
        assert snapshot_tmp_dir() is None
    warnings = [r for r in caplog.records if missing in r.getMessage()]
    assert len(warnings) == 1
    caplog.clear()
    monkeypatch.delenv("SNAPSHOT_TMPDIR")
    with caplog.at_level("WARNING", logger=snapshot_service.logger.name):
        assert snapshot_tmp_dir() is None
    monkeypatch.setenv("SNAPSHOT_TMPDIR", "")
    assert snapshot_tmp_dir() is None
    assert caplog.records == []


async def _plain_capture(**capture_kwargs) -> tuple[str, dict, AsyncMock]:
    """One non-strict capture with a faked SSH child and a faked upload: the
    remote command, the manifest handed to the upload, and the mock of the
    environment collection."""

    service = SnapshotService()
    service._available = True
    service._snapshot_is_available = AsyncMock(return_value=False)
    service._set_snapshot_context = AsyncMock()
    service.upload_snapshot = AsyncMock(return_value=True)
    create = AsyncMock(return_value=_capture_process(stdout=[b"archive"], returncode=0))
    environment = AsyncMock(return_value={})
    with (
        patch.object(SnapshotService, "_collect_environment_info", environment),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=create,
        ),
    ):
        captured = await service.capture_vm_snapshot(
            "plain-capture", "10.0.0.5", 22, **capture_kwargs
        )
    assert captured is True
    manifest = service.upload_snapshot.await_args.kwargs["manifest"]
    return create.await_args.args[-1], manifest, environment


@pytest.mark.asyncio
async def test_a_non_strict_pod_capture_archives_the_home_folder_only() -> None:
    ssh_command, manifest, environment = await _plain_capture(source_type="pod")

    assert " /home/agent-host/ " in ssh_command
    assert "/usr/local/" not in ssh_command
    # The mode is unchanged: only the include list narrows.
    assert "--exclude=.git/objects" in ssh_command
    assert "--exclude=*/repos/*" in ssh_command
    assert manifest["captured_paths"] == ["/home/agent-host/"]
    assert manifest["source_type"] == "pod"
    assert "strict_terminal" not in manifest
    environment.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_vm_capture_still_archives_usr_local() -> None:
    ssh_command, manifest, _ = await _plain_capture()

    assert " /home/agent-host/ /usr/local/ " in ssh_command
    assert manifest["captured_paths"] == ["/home/agent-host/", "/usr/local/"]
    assert manifest["source_type"] == "vm"


@pytest.mark.asyncio
async def test_a_docker_capture_still_archives_usr_local() -> None:
    ssh_command, manifest, _ = await _plain_capture(source_type="container")

    assert " /home/agent-host/ /usr/local/ " in ssh_command
    assert manifest["captured_paths"] == ["/home/agent-host/", "/usr/local/"]
    assert manifest["source_type"] == "container"


class _WatchedArchive:
    """The capture's archive file with an observable ``write``; it also
    records the thread that opened it and the thread that closed it."""

    def __init__(self, real, on_write) -> None:
        self._real = real
        self._on_write = on_write
        self.errors: list[BaseException] = []
        self.mode = ""
        self.opened_by = threading.get_ident()
        self.closed_by: list[int] = []

    def close(self):
        self.closed_by.append(threading.get_ident())
        return self._real.close()

    def __enter__(self):
        self._real.__enter__()
        return self

    def __exit__(self, *exc):
        self.closed_by.append(threading.get_ident())
        return self._real.__exit__(*exc)

    def write(self, data):
        self._on_write()
        try:
            return self._real.write(data)
        except BaseException as exc:
            self.errors.append(exc)
            raise

    def __getattr__(self, name):
        return getattr(self._real, name)


def _watched_open(on_write, opened: list):
    """A stand-in for the module's ``open`` that watches every file opened
    for writing and appends ``(path, file)`` to ``opened``."""

    def opener(path, mode="r", *args, **kwargs):
        if "w" not in mode and "+" not in mode and "a" not in mode:
            return open(path, mode, *args, **kwargs)
        watched = _WatchedArchive(open(path, mode, *args, **kwargs), on_write)
        watched.mode = mode
        opened.append((str(path), watched))
        return watched

    return opener


def _capture_service(record: _SnapshotRecord | None = None) -> SnapshotService:
    """A capture whose upload is a mock; with ``record``, the capture writes
    that snapshot record, without one its writes are mocks."""
    service = SnapshotService()
    service._available = True
    if record is None:
        service._snapshot_is_available = AsyncMock(return_value=False)
        service._set_snapshot_context = AsyncMock()
    else:
        service._db = record
    service.upload_snapshot = AsyncMock(return_value=True)
    return service


@pytest.mark.asyncio
async def test_the_archive_is_not_written_on_the_event_loop_thread() -> None:
    loop_thread = threading.get_ident()
    writers: list[int] = []
    opened: list = []
    stored: list[bytes] = []
    service = _capture_service()

    async def upload(**kwargs):
        stored.append(Path(kwargs["tar_path"]).read_bytes())
        return True

    service.upload_snapshot = AsyncMock(side_effect=upload)
    chunks = [b"first-", b"second-", b"third"]
    with (
        patch.object(
            SnapshotService, "_collect_environment_info", AsyncMock(return_value={})
        ),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=_capture_process(stdout=chunks, returncode=0)),
        ),
        patch(
            "orchestrator.services.snapshot_service.open",
            new=_watched_open(lambda: writers.append(threading.get_ident()), opened),
            create=True,
        ),
    ):
        captured = await service.capture_vm_snapshot(
            "job-thread", "10.0.0.5", 22, source_type="pod"
        )

    assert captured is True
    assert len(writers) == len(chunks)
    assert loop_thread not in writers
    assert stored == [b"first-second-third"]
    # The open and the close are file work too. On ext4 the close of a file
    # that was truncated on open starts its writeback in the closing thread,
    # so the archive is opened without truncating and closed off the loop.
    assert len(opened) == 1
    _, archive = opened[0]
    assert archive.opened_by != loop_thread
    assert archive.closed_by and loop_thread not in archive.closed_by
    assert "w" not in archive.mode


@pytest.mark.asyncio
async def test_a_capture_over_the_size_limit_closes_its_archive_off_the_loop(
    monkeypatch,
) -> None:
    from orchestrator.services import snapshot_service

    loop_thread = threading.get_ident()
    opened: list = []
    service = _capture_service()
    monkeypatch.setattr(snapshot_service, "_snapshot_archive_max_bytes", lambda: 4)
    with (
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(
                return_value=_capture_process(stdout=[b"four", b"more"], returncode=0)
            ),
        ),
        patch(
            "orchestrator.services.snapshot_service.open",
            new=_watched_open(lambda: None, opened),
            create=True,
        ),
    ):
        captured = await service.capture_vm_snapshot(
            "job-too-large", "10.0.0.5", 22, source_type="pod"
        )

    assert captured is False
    path, archive = opened[0]
    assert archive.closed_by and loop_thread not in archive.closed_by
    assert not Path(path).exists()


@pytest.mark.asyncio
async def test_a_capture_over_the_size_limit_that_lost_its_authority_hands_the_record_back(
    monkeypatch,
) -> None:
    from orchestrator.services import snapshot_service

    opened: list = []
    service = _capture_service(_SnapshotRecord())
    monkeypatch.setattr(snapshot_service, "_snapshot_archive_max_bytes", lambda: 4)
    # Three asks before the spawn; the fourth is the size limit's failure write.
    authority = AsyncMock(side_effect=[True, True, True, False])
    with (
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(
                return_value=_capture_process(stdout=[b"four", b"more"], returncode=0)
            ),
        ),
        patch(
            "orchestrator.services.snapshot_service.open",
            new=_watched_open(lambda: None, opened),
            create=True,
        ),
    ):
        captured = await service.capture_vm_snapshot(
            "job-too-large",
            "10.0.0.5",
            22,
            source_type="pod",
            capture_authority=authority,
        )

    assert captured is False
    _token_of(service._db.begin())
    assert service._db.record == {
        "status": "capture_failed",
        "error": CAPTURE_STOPPED_ERROR,
    }
    assert authority.await_count == 4
    path, archive = opened[0]
    assert archive.closed_by
    assert not Path(path).exists()
    service.upload_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_second_cancellation_during_the_cleanup_still_removes_the_archive() -> (
    None
):
    reaping = asyncio.Event()
    reaped = asyncio.Event()
    opened: list = []

    async def blocked_read(_size):
        await asyncio.sleep(3600)

    async def slow_wait():
        reaping.set()
        await reaped.wait()
        return 0

    process = MagicMock()
    process.returncode = None
    process.stdout.read = AsyncMock(side_effect=blocked_read)
    process.stderr.read = AsyncMock(side_effect=[b""])
    process.wait = AsyncMock(side_effect=slow_wait)
    process.kill = MagicMock()
    process.terminate = MagicMock()
    service = _capture_service()

    with (
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ),
        patch(
            "orchestrator.services.snapshot_service.open",
            new=_watched_open(lambda: None, opened),
            create=True,
        ),
    ):
        task = asyncio.create_task(
            service.capture_vm_snapshot("job-twice", "10.0.0.5", 22, source_type="pod")
        )
        try:
            while not opened:
                await asyncio.sleep(0.01)
            path, _ = opened[0]
            task.cancel()
            await asyncio.wait_for(reaping.wait(), timeout=5)
            # The capture is reaping its child. Cancel it once more.
            task.cancel()
            await asyncio.sleep(0.05)
            assert not task.done()
            assert Path(path).exists()
        finally:
            reaped.set()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert not Path(path).exists()


@pytest.mark.asyncio
async def test_a_capture_file_whose_creation_fails_is_removed(tmp_path: Path) -> None:
    from orchestrator.services import snapshot_service

    path = tmp_path / "created-then-failed"

    def creator(created: list[str]) -> str:
        path.write_bytes(b"")
        created.append(str(path))
        raise OSError(28, "No space left on device")

    with pytest.raises(OSError):
        await snapshot_service._new_capture_file(creator)

    assert not path.exists()


@pytest.mark.asyncio
async def test_a_blocked_archive_write_does_not_stop_the_event_loop() -> None:
    release = threading.Event()
    state = {"blocked": False, "released_by_the_loop": None}

    def on_write() -> None:
        if state["blocked"]:
            return
        state["blocked"] = True
        # Only a running event loop can set this. On the loop's own thread
        # the wait would end by its timeout.
        state["released_by_the_loop"] = release.wait(timeout=3)

    async def other_work() -> None:
        while not state["blocked"]:
            await asyncio.sleep(0.01)
        release.set()

    service = _capture_service()
    with (
        patch.object(
            SnapshotService, "_collect_environment_info", AsyncMock(return_value={})
        ),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(
                return_value=_capture_process(stdout=[b"one", b"two"], returncode=0)
            ),
        ),
        patch(
            "orchestrator.services.snapshot_service.open",
            new=_watched_open(on_write, []),
            create=True,
        ),
    ):
        captured, _ = await asyncio.wait_for(
            asyncio.gather(
                service.capture_vm_snapshot(
                    "job-blocked", "10.0.0.5", 22, source_type="pod"
                ),
                other_work(),
            ),
            timeout=5,
        )

    assert captured is True
    assert state["released_by_the_loop"] is True


@pytest.mark.asyncio
async def test_a_cancelled_capture_waits_for_its_write_and_removes_the_archive() -> (
    None
):
    entered = threading.Event()
    release = threading.Event()
    opened: list = []

    def on_write() -> None:
        entered.set()
        release.wait(timeout=5)

    process = MagicMock()
    process.returncode = None
    process.stdout.read = AsyncMock(side_effect=[b"chunk", b""])
    process.stderr.read = AsyncMock(side_effect=[b""])
    process.wait = AsyncMock(return_value=0)
    process.kill = MagicMock()
    process.terminate = MagicMock()
    service = _capture_service()

    with (
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ),
        patch(
            "orchestrator.services.snapshot_service.open",
            new=_watched_open(on_write, opened),
            create=True,
        ),
    ):
        task = asyncio.create_task(
            service.capture_vm_snapshot("job-cancel", "10.0.0.5", 22, source_type="pod")
        )
        try:
            while not entered.is_set():
                await asyncio.sleep(0.01)
            task.cancel()
            await asyncio.sleep(0.05)
            # The write is still running in its thread: the capture waits for
            # it, and the archive is not removed under it.
            assert not task.done()
            path, archive = opened[0]
            assert Path(path).exists()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert archive.errors == []
    assert not Path(path).exists()
    process.terminate.assert_called_once_with()
    process.kill.assert_not_called()
    assert process.wait.await_count >= 1


@pytest.mark.asyncio
async def test_the_known_hosts_file_is_written_off_the_event_loop() -> None:
    loop_thread = threading.get_ident()
    calls: list[tuple[str, int]] = []
    real = tempfile.NamedTemporaryFile

    def recorder(*args, **kwargs):
        calls.append((kwargs.get("prefix", ""), threading.get_ident()))
        return real(*args, **kwargs)

    scan, fingerprint = _host_key_scan_process()
    capture = _capture_process(stdout=[b"archive"], returncode=0)
    service = _capture_service()
    with (
        patch("tempfile.NamedTemporaryFile", new=recorder),
        patch.object(
            SnapshotService, "_collect_environment_info", AsyncMock(return_value={})
        ),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(side_effect=[scan, capture]),
        ),
    ):
        captured = await service.capture_vm_snapshot(
            "job-known-hosts",
            "10.0.0.5",
            22,
            source_type="pod",
            expected_host_key_fingerprint=fingerprint,
        )

    assert captured is True
    prefixes = [prefix for prefix, _ in calls]
    assert any(p.startswith("snapshot_known_hosts_") for p in prefixes), prefixes
    assert any(p.startswith("snapshot_job-know") for p in prefixes), prefixes
    assert all(thread != loop_thread for _, thread in calls), calls


@pytest.mark.asyncio
async def test_a_capture_file_created_under_a_cancellation_is_removed(
    tmp_path: Path,
) -> None:
    from orchestrator.services import snapshot_service

    entered = threading.Event()
    release = threading.Event()
    path = tmp_path / "created-under-cancellation"

    def creator(created: list[str], content: bytes) -> str:
        path.write_bytes(content)
        created.append(str(path))
        entered.set()
        release.wait(timeout=5)
        return str(path)

    task = asyncio.create_task(snapshot_service._new_capture_file(creator, b"x"))
    try:
        while not entered.is_set():
            await asyncio.sleep(0.01)
        task.cancel()
        await asyncio.sleep(0.05)
        # The creation is still running: nothing is removed under it.
        assert not task.done()
        assert path.exists()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    # The caller never learned the path, so the file is gone again.
    assert not path.exists()


@pytest.mark.asyncio
async def test_an_archive_opened_under_a_cancellation_is_closed_again(
    tmp_path: Path,
) -> None:
    from orchestrator.services import snapshot_service

    entered = threading.Event()
    release = threading.Event()
    opened: list = []
    path = tmp_path / "archive"
    path.write_bytes(b"")

    def slow_open(*args, **kwargs):
        handle = open(*args, **kwargs)
        opened.append(handle)
        entered.set()
        release.wait(timeout=5)
        return handle

    with patch(
        "orchestrator.services.snapshot_service.open", new=slow_open, create=True
    ):
        task = asyncio.create_task(snapshot_service._open_capture_file(str(path)))
        try:
            while not entered.is_set():
                await asyncio.sleep(0.01)
            task.cancel()
            await asyncio.sleep(0.05)
            assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert len(opened) == 1 and opened[0].closed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("factor", "at_least", "at_most"), ((1.0, 120, 120), (12.0, 3500, 3600))
)
async def test_the_check_of_the_archive_has_what_is_left_of_the_attempt(
    monkeypatch, factor, at_least, at_most
) -> None:
    """An archive that took half an hour to read is not checked in two minutes;
    a short limit leaves the check the two minutes it always had."""
    service = SnapshotService()
    service._available = True
    service._db = _SnapshotRecord()
    service.upload_snapshot = AsyncMock(return_value=True)
    capture = _capture_process(stdout=[b"complete-archive", b""], returncode=0)
    verify = _capture_process(stdout=[], returncode=0)
    scan, fingerprint = _host_key_scan_process()
    monkeypatch.setenv(
        "STATELESS_TERMINAL_SNAPSHOT_TIMEOUT_S", "60" if factor == 1.0 else "300"
    )
    raised = contextvars.copy_context()
    raised.run(SNAPSHOT_LIMIT_FACTOR.set, factor)
    limits = []
    wait_for = asyncio.wait_for

    async def recording(awaitable, timeout):
        limits.append(timeout)
        return await wait_for(awaitable, timeout)

    with (
        patch.object(
            SnapshotService, "_collect_environment_info", AsyncMock(return_value={})
        ),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=AsyncMock(side_effect=[scan, capture, verify]),
        ),
        patch("orchestrator.services.snapshot_service.asyncio.wait_for", recording),
    ):
        attempt = asyncio.get_running_loop().create_task(
            service.capture_vm_snapshot(
                job_id="terminal-thread",
                ssh_host="10.0.0.5",
                ssh_port=30022,
                source_type="pod",
                entity_type="threads",
                expected_host_key_fingerprint=fingerprint,
                strict_terminal=True,
            ),
            context=raised,
        )
        assert await attempt is True

    # The check is the last thing that is waited for with a limit.
    assert at_least <= limits[-1] <= at_most


def _asked_store(answer=None):
    service = SnapshotService()
    service._available = True
    service._bucket = "snapshots"
    # The data client may wait for minutes; the question goes to the other one.
    service._s3 = None
    service._s3_check = MagicMock()
    service._s3_check.head_object.side_effect = answer
    return service


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("answer", "stored"),
    (
        (None, True),
        (ClientError({"Error": {"Code": "404"}}, "HeadObject"), False),
        (ClientError({"Error": {"Code": "403"}}, "HeadObject"), None),
        (ConnectionError("no route to host"), None),
    ),
)
async def test_the_question_for_a_terminal_snapshot_is_one_small_request(
    answer, stored
):
    service = _asked_store(answer)
    generation = str(uuid.uuid4())

    async def ask():
        return await service.terminal_snapshot_is_stored(
            "thread-1", entity_type="threads", terminal_generation=generation
        )

    if stored is None:
        with pytest.raises(type(answer)):
            await ask()
    else:
        assert await ask() is stored

    # Its manifest: the last object that a capture writes.
    service._s3_check.head_object.assert_called_once_with(
        Bucket="snapshots",
        Key=f"threads/thread-1/history/completion-{generation}/manifest.json",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("configured", (True, False))
async def test_only_a_store_that_is_not_configured_has_no_terminal_snapshot_unasked(
    configured,
):
    service = _asked_store()
    service._available = False
    service._store_settings = {"endpoint": "http://store"} if configured else None

    async def ask():
        return await service.terminal_snapshot_is_stored(
            "thread-1", entity_type="threads", terminal_generation=str(uuid.uuid4())
        )

    if configured:
        with pytest.raises(SnapshotStoreUnreachable):
            await ask()
    else:
        assert await ask() is False
    service._s3_check.head_object.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("archive", "manifest", "size", "stored"),
    (
        (4096, True, 4096, True),
        # A record of long ago names no size.
        (4096, True, None, True),
        (4095, True, 4096, False),
        (None, True, 4096, False),
        (4096, False, 4096, False),
        (ConnectionError("no route to host"), True, 4096, None),
    ),
)
async def test_whether_the_current_snapshot_is_stored(archive, manifest, size, stored):
    def answer(*, Bucket, Key):
        assert Bucket == "snapshots"
        there = {"jobs/job-1/env.tar.zst": archive, "jobs/job-1/manifest.json": 9}[Key]
        if isinstance(there, Exception):
            raise there
        if there is None or (Key.endswith("manifest.json") and not manifest):
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ContentLength": there}

    service = _asked_store(answer)

    if stored is None:
        with pytest.raises(ConnectionError):
            await service.snapshot_is_stored("job-1", size=size)
    else:
        assert await service.snapshot_is_stored("job-1", size=size) is stored


@pytest.mark.asyncio
@pytest.mark.parametrize("fails", (None, "tar", "upload", "authority"))
async def test_a_snapshot_beside_the_current_one_changes_nothing_of_it(fails) -> None:
    """The current snapshot of a Job is of its VM; this one is of the container
    that the Job had before."""
    record = _SnapshotRecord(EARLIER_SNAPSHOT)
    s3 = _store()
    if fails == "upload":
        s3.upload_file.side_effect = OSError("staging upload broke")

    captured, _ = await _capture_into(
        record,
        s3=s3,
        process=_capture_process(stdout=[], returncode=255) if fails == "tar" else None,
        authority=AsyncMock(side_effect=[True, True, True, False, False, False])
        if fails == "authority"
        else None,
        history_only=True,
    )

    assert captured is (fails is None)
    assert record.writes == []
    assert record.record == EARLIER_SNAPSHOT
    written = [call.args[2] for call in s3.copy.call_args_list]
    written += [call.kwargs["Key"] for call in s3.put_object.call_args_list]
    assert len(written) == (2 if fails is None else 0)
    assert all(key.startswith("jobs/job-token/history/") for key in written)


@pytest.mark.asyncio
@pytest.mark.parametrize("fails", (None, "limit", "tar", "upload", "authority"))
async def test_a_capture_reports_what_it_did(monkeypatch, fails) -> None:
    from orchestrator.services import snapshot_service

    s3, report = _store(), snapshot_service.CaptureReport()
    if fails == "limit":
        monkeypatch.setattr(snapshot_service, "_snapshot_archive_max_bytes", lambda: 4)
    if fails == "upload":
        s3.upload_file.side_effect = OSError("the bucket is full")

    captured, _ = await _capture_into(
        _SnapshotRecord({}),
        s3=s3,
        process=_capture_process(stdout=[], returncode=255) if fails == "tar" else None,
        authority=AsyncMock(side_effect=[True, True, True, False, False, False])
        if fails == "authority"
        else None,
        history_only=True,
        report=report,
    )

    assert captured is (fails is None)
    assert (
        report.error
        == {
            None: None,
            "limit": "Snapshot exceeds size limit",
            "tar": "SSH tar/zstd failed (rc=255)",
            "upload": "the bucket is full",
            "authority": snapshot_service.CAPTURE_STOPPED_ERROR,
        }[fails]
    )
    assert report.over_limit_bytes == (4 if fails == "limit" else None)
    assert report.store_refused is (fails == "upload")
    assert (report.generation or "").startswith("container-") is (fails is None)
