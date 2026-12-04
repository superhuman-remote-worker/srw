"""A Session's workspace is measured before its idle release, and a release
past its point of no return that does not finish is reported.

The measurement is a read-only ``du`` over the strict capture's own SSH
channel (its key, its pinned host key, its connection options) and over
exactly what the capture's ``tar`` reads (the same include directory and the
same exclude patterns). A measurement that fails is not a refusal. Nothing
here runs a command anywhere: every subprocess is a fake.
"""

import asyncio
import shlex
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from orchestrator.services.container_idle_release import (
    PastMarkWatch,
    TooLargeMemo,
)
from orchestrator.services.snapshot_service import (
    STRICT_POD_CAPTURE_DIRS,
    SnapshotService,
    _snapshot_exclude_patterns,
    _snapshot_tar_pipeline,
    parse_home_size,
    snapshot_home_size_command,
)
from tests.test_snapshot_terminal_capture import _host_key_scan_process


def _du_process(*, stdout: bytes, returncode: int) -> MagicMock:
    process = MagicMock()
    process.stdout.read = AsyncMock(side_effect=[stdout, b""])
    process.stderr.read = AsyncMock(side_effect=[b""])
    process.wait = AsyncMock(return_value=returncode)
    process.returncode = returncode
    return process


# --- the command -------------------------------------------------------------


def test_the_size_command_reads_exactly_what_the_strict_capture_archives():
    command = snapshot_home_size_command()
    tar = _snapshot_tar_pipeline(list(STRICT_POD_CAPTURE_DIRS), strict_terminal=True)
    excludes = _snapshot_exclude_patterns(strict_terminal=True)

    assert command.startswith("du -sb ")
    assert STRICT_POD_CAPTURE_DIRS == ("/home/agent-host/",)
    assert command.endswith(" /home/agent-host/")
    # One list of excluded paths for both: every pattern the capture's tar
    # is given is given to du, quoted so no shell expands it.
    for pattern in excludes:
        assert pattern in tar
        assert f" {shlex.quote(pattern)} " in command
    assert shlex.split(command) == ["du", "-sb", *excludes, *STRICT_POD_CAPTURE_DIRS]
    assert command.count("--exclude=") == len(excludes)
    # The strict capture keeps the Git object store and repositories; so
    # does the measurement.
    assert "--exclude=.git/objects" not in command
    assert "--exclude=*/repos/*" not in command
    assert "--exclude=.srw-credentials" in command


@pytest.mark.parametrize(
    ("output", "size"),
    [
        (b"123456\t/home/agent-host/\n", 123456),
        (b"0\t/home/agent-host/\n", 0),
        (
            b"du: cannot read directory 'x': Permission denied\n42\t/home/agent-host/\n",
            42,
        ),
        (b"", None),
        (b"not a number\t/home/agent-host/\n", None),
        (b"-5\t/home/agent-host/\n", None),
    ],
)
def test_the_size_is_parsed_from_du(output, size):
    assert parse_home_size(output) == size


# --- the measurement ---------------------------------------------------------


def _service() -> SnapshotService:
    service = SnapshotService()
    service._available = True
    return service


@pytest.mark.asyncio
async def test_the_measurement_runs_on_the_captures_pinned_channel():
    scan, fingerprint = _host_key_scan_process()
    du = _du_process(stdout=b"987654321\t/home/agent-host/\n", returncode=0)
    create = AsyncMock(side_effect=[scan, du])

    with (
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=create,
        ),
        patch(
            "orchestrator.services.snapshot_service.resolve_ssh_key_path",
            return_value="/keys/workspace",
        ),
    ):
        size = await _service().measure_strict_home_bytes(
            "10.0.0.5", 30022, expected_host_key_fingerprint=fingerprint
        )

    assert size == 987654321
    keyscan, ssh = (call.args for call in create.await_args_list)
    assert keyscan == ("ssh-keyscan", "-T", "10", "-p", "30022", "10.0.0.5")
    assert ssh[:5] == (
        "ssh",
        "-i",
        "/keys/workspace",
        "-o",
        "StrictHostKeyChecking=yes",
    )
    assert ssh[5] == "-o" and ssh[6].startswith("UserKnownHostsFile=")
    assert ssh[6] != "UserKnownHostsFile=/dev/null"
    assert ssh[7:] == (
        "-o",
        "ConnectTimeout=10",
        "-p",
        "30022",
        "agent-host@10.0.0.5",
        snapshot_home_size_command(),
    )


@pytest.mark.asyncio
async def test_the_capture_runs_on_the_same_channel():
    """The capture builds its SSH command with the same pinned options."""
    scan, fingerprint = _host_key_scan_process()
    capture = MagicMock()
    capture.stdout.read = AsyncMock(side_effect=[b"archive", b""])
    capture.stderr.read = AsyncMock(side_effect=[b""])
    capture.wait = AsyncMock(return_value=0)
    capture.returncode = 0
    verify = MagicMock()
    verify.stderr.read = AsyncMock(side_effect=[b""])
    verify.wait = AsyncMock(return_value=0)
    verify.returncode = 0
    create = AsyncMock(side_effect=[scan, capture, verify])
    service = _service()
    service.upload_snapshot = AsyncMock(return_value=True)

    with (
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=create,
        ),
        patch(
            "orchestrator.services.snapshot_service.resolve_ssh_key_path",
            return_value="/keys/workspace",
        ),
    ):
        assert await service.capture_vm_snapshot(
            job_id="terminal-thread",
            ssh_host="10.0.0.5",
            ssh_port=30022,
            source_type="pod",
            entity_type="threads",
            expected_host_key_fingerprint=fingerprint,
            strict_terminal=True,
        )

    ssh = create.await_args_list[1].args
    assert ssh[:5] == (
        "ssh",
        "-i",
        "/keys/workspace",
        "-o",
        "StrictHostKeyChecking=yes",
    )
    assert ssh[7:-1] == (
        "-o",
        "ConnectTimeout=10",
        "-p",
        "30022",
        "agent-host@10.0.0.5",
    )
    assert ssh[-1] == _snapshot_tar_pipeline(
        list(STRICT_POD_CAPTURE_DIRS), strict_terminal=True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure", ["host_key", "ssh", "garbage", "timeout", "no_pin", "spawn"]
)
async def test_a_measurement_that_fails_answers_none(failure):
    scan, fingerprint = _host_key_scan_process()
    expected = fingerprint
    if failure == "host_key":
        expected = "SHA256:" + "Z" * 43
    if failure == "no_pin":
        expected = None
    du = _du_process(
        stdout=b"" if failure == "ssh" else b"oops\n",
        returncode=255 if failure == "ssh" else 0,
    )
    if failure == "timeout":

        async def never(*_args):
            await asyncio.sleep(10)

        du.stdout.read = AsyncMock(side_effect=never)
        du.wait = AsyncMock(side_effect=never)
        du.returncode = None
    effects = [scan, du]
    if failure == "spawn":
        effects = [scan, OSError("no ssh")]
    create = AsyncMock(side_effect=effects)

    with (
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=create,
        ),
        patch(
            "orchestrator.services.snapshot_service.stop_and_reap",
            new=AsyncMock(),
        ),
    ):
        size = await _service().measure_strict_home_bytes(
            "10.0.0.5",
            30022,
            expected_host_key_fingerprint=expected,
            timeout_s=0.2,
        )

    assert size is None
    if failure == "no_pin":
        create.assert_not_awaited()
    if failure == "host_key":
        # The pin failed: no command reached the Pod.
        assert create.await_count == 1


# --- the memo of Sessions too large to be released ---------------------------


def test_the_memo_skips_only_the_same_idle_period():
    memo = TooLargeMemo(capacity=2)
    memo.remember("t1", "since-1")

    assert memo.still_too_large("t1", "since-1") is True
    assert memo.still_too_large("t1", "since-2") is False
    assert memo.still_too_large("t2", "since-1") is False
    assert memo.still_too_large("t1", None) is False
    memo.forget("t1")
    assert memo.still_too_large("t1", "since-1") is False


def test_the_memo_is_bounded():
    memo = TooLargeMemo(capacity=2)
    for thread_id in ("t1", "t2", "t3"):
        memo.remember(thread_id, "since")

    assert len(memo) == 2
    assert memo.still_too_large("t1", "since") is False
    assert memo.still_too_large("t3", "since") is True


# --- a release past its mark that does not finish ---------------------------


def test_a_release_past_its_mark_warns_after_the_wait_then_hourly():
    watch = PastMarkWatch(capacity=8)
    wait = 900.0

    assert watch.unfinished("t1", 7, now=0.0, wait_seconds=wait) is None
    assert watch.unfinished("t1", 7, now=899.0, wait_seconds=wait) is None
    assert watch.unfinished("t1", 7, now=901.0, wait_seconds=wait) == 901.0
    assert watch.unfinished("t1", 7, now=1000.0, wait_seconds=wait) is None
    assert watch.unfinished("t1", 7, now=901.0 + 3599.0, wait_seconds=wait) is None
    assert watch.unfinished("t1", 7, now=901.0 + 3600.0, wait_seconds=wait) == 4501.0
    # A finished release starts nothing over; a new release (another token)
    # is watched from its own first pass.
    watch.forget("t1")
    assert watch.unfinished("t1", 7, now=5000.0, wait_seconds=wait) is None
    assert watch.unfinished("t1", 8, now=5000.0 + 901.0, wait_seconds=wait) is None
    assert watch.unfinished("t1", 8, now=5000.0 + 1802.0, wait_seconds=wait) == 901.0


def test_the_watch_is_bounded():
    watch = PastMarkWatch(capacity=2)
    for thread_id in ("t1", "t2", "t3"):
        watch.unfinished(thread_id, 1, now=0.0, wait_seconds=60.0)

    assert len(watch) == 2
