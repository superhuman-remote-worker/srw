"""A Session's workspace is measured before its idle release, and a release
past its point of no return that does not finish is reported.

The measurement is a read-only ``du`` over the strict capture's own SSH
channel (its key, its pinned host key, its connection options) and over
exactly what the capture's ``tar`` reads (the same include directory and the
same exclude patterns), followed by a ``find`` that names the first entry
the capture could not read. A measurement that fails is not a refusal.
Nothing here runs a command in a Pod: every SSH subprocess is a fake. One
test runs the real GNU ``tar`` and ``find`` on its own ``tmp_path`` only.
"""

import asyncio
import inspect
import os
import shlex
import shutil
import subprocess
import unicodedata
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from orchestrator.services.container_idle_release import (
    TOO_LARGE,
    UNREADABLE,
    FitRefusalMemo,
    PastMarkWatch,
)
from orchestrator.services.snapshot_service import (
    POD_CAPTURE_DIRS,
    UNREADABLE_SECTION_MARKER,
    HomeMeasurement,
    SnapshotService,
    _home_measurement_script,
    _snapshot_exclude_patterns,
    _snapshot_tar_command,
    _snapshot_tar_pipeline,
    home_unreadable_check_command,
    parse_home_measurement,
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
    tar = _snapshot_tar_pipeline(list(POD_CAPTURE_DIRS), strict_terminal=True)
    excludes = _snapshot_exclude_patterns(strict_terminal=True)

    # One shell in the Pod, bounded by the Pod's own timeout, in the C locale.
    # ``du`` and ``find`` share it: 50 seconds, as long as ``du`` alone had.
    words = shlex.split(command)
    inner = words[5]
    assert words[:6] == ["LC_ALL=C", "timeout", "50", "sh", "-c", inner]
    assert len(words) == 6
    # The caller's bound also covers the host-key scan and the connect, so
    # it is longer than the Pod's own.
    measure = inspect.signature(SnapshotService.measure_strict_home)
    assert measure.parameters["timeout_s"].default == 60.0
    du_part, find_part = inner.split(f"; echo {UNREADABLE_SECTION_MARKER}; ")
    assert POD_CAPTURE_DIRS == ("/home/agent-host/",)
    # One list of excluded paths for both: every pattern the capture's tar
    # is given is given to du, quoted so no shell expands it.
    for pattern in excludes:
        assert pattern in tar
        assert f" {shlex.quote(pattern)} " in du_part
    # Both tools' error text is thrown away: one line per entry du cannot
    # read would pass the caller's 64 KiB bound on the error output.
    assert shlex.split(du_part) == [
        "du",
        "-sb",
        *excludes,
        *POD_CAPTURE_DIRS,
        "2>/dev/null",
    ]
    assert du_part.count("--exclude=") == len(excludes)
    # The strict capture keeps the Git object store and repositories; so
    # does the measurement.
    assert "--exclude=.git/objects" not in du_part
    assert "--exclude=*/repos/*" not in du_part
    assert "--exclude=.srw-credentials" in du_part
    # After the marker: the check for an entry the capture cannot read, over
    # the same include directory.
    assert find_part == (
        home_unreadable_check_command(POD_CAPTURE_DIRS) + " 2>/dev/null"
    )
    assert shlex.split(find_part)[-1] == "2>/dev/null"
    assert shlex.split(find_part)[:-1] == [
        "find",
        *POD_CAPTURE_DIRS,
        "(",
        "-name",
        "__pycache__",
        "-o",
        "-name",
        "lost+found",
        "-o",
        "-name",
        ".srw-credentials",
        "-o",
        "-path",
        "*/.ssh/srw-managed",
        ")",
        "-prune",
        "-o",
        "!",
        "-type",
        "l",
        "(",
        "!",
        "-readable",
        "-o",
        "-type",
        "d",
        "!",
        "-executable",
        ")",
        "-print",
        "-quit",
        "-o",
        "-name",
        "node_modules",
        "-prune",
    ]


def test_the_capture_builds_its_tar_part_through_the_tar_command():
    for strict in (True, False):
        tar = _snapshot_tar_command(list(POD_CAPTURE_DIRS), strict_terminal=strict)
        assert tar.startswith("tar ")
        assert tar.endswith(" /home/agent-host/")
    # The capture's archive command is the one it was: tar's error text kept
    # and the whole pipeline under pipefail for a strict capture.
    assert _snapshot_tar_pipeline(
        list(POD_CAPTURE_DIRS), strict_terminal=True
    ) == "bash -o pipefail -c " + shlex.quote(
        _snapshot_tar_command(list(POD_CAPTURE_DIRS), strict_terminal=True)
        + " | zstd -1 -T0"
    )
    assert _snapshot_tar_pipeline(list(POD_CAPTURE_DIRS), strict_terminal=False) == (
        _snapshot_tar_command(list(POD_CAPTURE_DIRS), strict_terminal=False)
        + " 2>/dev/null | zstd -1 -T0"
    )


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


@pytest.mark.parametrize(
    ("output", "measurement"),
    [
        (b"42\t/home/agent-host/\n--srw-unreadable--\n", HomeMeasurement(42, None)),
        (
            b"42\t/home/agent-host/\n--srw-unreadable--\n/home/agent-host/x\n",
            HomeMeasurement(42, "/home/agent-host/x"),
        ),
        # The first line after the marker that is not empty.
        (
            b"42\t/home/agent-host/\n--srw-unreadable--\n\n/home/agent-host/y\n",
            HomeMeasurement(42, "/home/agent-host/y"),
        ),
        (b"42\t/home/agent-host/\n", None),
        (b"--srw-unreadable--\n/home/agent-host/x\n", None),
        (b"oops\n--srw-unreadable--\n", None),
        (b"", None),
    ],
    ids=[
        "none",
        "one",
        "first_non_empty",
        "no_marker",
        "no_size",
        "garbage_size",
        "nothing",
    ],
)
def test_the_measurement_is_parsed_with_its_unreadable_section(output, measurement):
    assert parse_home_measurement(output) == measurement


def test_the_unreadable_example_has_no_control_character_and_is_bounded():
    name = b"/home/agent-host/\x1b[31mred\x07\r"
    parsed = parse_home_measurement(
        b"7\t/home/agent-host/\n--srw-unreadable--\n" + name + b"\n"
    )

    assert parsed == HomeMeasurement(7, "/home/agent-host/[31mred")
    assert not [
        ch for ch in parsed.unreadable_example if unicodedata.category(ch) == "Cc"
    ]

    long = b"/home/agent-host/" + b"a" * 500
    parsed = parse_home_measurement(
        b"7\t/home/agent-host/\n--srw-unreadable--\n" + long + b"\n"
    )
    assert parsed.unreadable_example == long.decode()[:200]


def test_the_unreadable_example_has_no_format_or_separator_character():
    """Bidi controls, invisible characters and line or paragraph separators in
    a file name would spoof or break the operator's WARNING line."""
    name = "/home/agent-host/‮evil​ x y⁦z".encode()
    parsed = parse_home_measurement(
        b"7\t/home/agent-host/\n--srw-unreadable--\n" + name + b"\n"
    )

    assert parsed == HomeMeasurement(7, "/home/agent-host/evilxyz")


# --- the measurement ---------------------------------------------------------


def _service() -> SnapshotService:
    service = SnapshotService()
    service._available = True
    return service


@pytest.mark.asyncio
async def test_the_measurement_runs_on_the_captures_pinned_channel():
    scan, fingerprint = _host_key_scan_process()
    du = _du_process(
        stdout=b"987654321\t/home/agent-host/\n--srw-unreadable--\n", returncode=0
    )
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
        measurement = await _service().measure_strict_home(
            "10.0.0.5", 30022, expected_host_key_fingerprint=fingerprint
        )

    assert measurement == HomeMeasurement(987654321, None)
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
    service._db = AsyncMock(get_thread=AsyncMock(return_value=None))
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
    # The archive follows the checkout token strip (tests/test_snapshot_service.py).
    assert ssh[-1].endswith(
        "; " + _snapshot_tar_pipeline(list(POD_CAPTURE_DIRS), strict_terminal=True)
    )


@pytest.mark.asyncio
async def test_a_vanished_file_is_not_unreadable():
    """A file that vanished while ``du`` or ``find`` walked the home folder
    makes the command exit 1 and prints nothing after the marker."""
    scan, fingerprint = _host_key_scan_process()
    measured = _du_process(
        stdout=b"4096\t/home/agent-host/\n--srw-unreadable--\n", returncode=1
    )
    create = AsyncMock(side_effect=[scan, measured])

    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=create,
    ):
        measurement = await _service().measure_strict_home(
            "10.0.0.5", 30022, expected_host_key_fingerprint=fingerprint
        )

    assert measurement == HomeMeasurement(4096, None)
    assert measurement.unreadable_example is None


@pytest.mark.asyncio
async def test_the_measurement_names_the_entry_the_capture_cannot_read():
    scan, fingerprint = _host_key_scan_process()
    measured = _du_process(
        stdout=b"4096\t/home/agent-host/\n--srw-unreadable--\n/home/agent-host/root-owned\n",
        returncode=0,
    )
    create = AsyncMock(side_effect=[scan, measured])

    with patch(
        "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
        new=create,
    ):
        measurement = await _service().measure_strict_home(
            "10.0.0.5", 30022, expected_host_key_fingerprint=fingerprint
        )

    assert measurement == HomeMeasurement(4096, "/home/agent-host/root-owned")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    ["host_key", "ssh", "garbage", "timeout", "no_pin", "spawn", "pod_timeout"],
)
async def test_a_measurement_that_fails_answers_none(failure):
    scan, fingerprint = _host_key_scan_process()
    expected = fingerprint
    if failure == "host_key":
        expected = "SHA256:" + "Z" * 43
    if failure == "no_pin":
        expected = None
    stdout, returncode = b"oops\n", 0
    if failure == "ssh":
        stdout, returncode = b"", 255
    if failure == "pod_timeout":
        # The Pod's own ``timeout`` stopped the walk (exit 124): what was
        # printed before it is not an answer.
        stdout, returncode = b"42\t/home/agent-host/\n--srw-unreadable--\n", 124
    du = _du_process(stdout=stdout, returncode=returncode)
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
        measurement = await _service().measure_strict_home(
            "10.0.0.5",
            30022,
            expected_host_key_fingerprint=expected,
            timeout_s=0.2,
        )

    assert measurement is None
    if failure == "no_pin":
        create.assert_not_awaited()
    if failure == "host_key":
        # The pin failed: no command reached the Pod.
        assert create.await_count == 1


# --- the memo of Sessions whose release the measurement refused ---------------


def test_the_memo_skips_only_the_same_idle_period():
    memo = FitRefusalMemo(capacity=2)
    memo.remember("t1", "since-1", UNREADABLE)

    assert memo.refused("t1", "since-1") == "unreadable"
    assert memo.refused("t1", "since-2") is None
    assert memo.refused("t2", "since-1") is None
    assert memo.refused("t1", None) is None
    # A later measurement in a new idle period replaces the reason.
    memo.remember("t1", "since-2", TOO_LARGE)
    assert memo.refused("t1", "since-2") == "too_large"
    assert memo.refused("t1", "since-1") is None
    memo.forget("t1")
    assert memo.refused("t1", "since-2") is None
    # Without a wait to measure in, nothing is remembered for it.
    memo.remember("t2", None, UNREADABLE)
    assert memo.refused("t2", None) is None


def test_the_memo_is_bounded():
    memo = FitRefusalMemo(capacity=2)
    for thread_id in ("t1", "t2", "t3"):
        memo.remember(thread_id, "since", TOO_LARGE)

    assert len(memo) == 2
    assert memo.refused("t1", "since") is None
    assert memo.refused("t3", "since") == "too_large"


# --- the unreadable check against the capture's real tar ---------------------

# Each case is one entry in a home folder that also holds one readable file:
# its relative path, its kind and the mode it is given. A directory case
# holds one readable file, as a real directory does; the entries of the
# excluded-name cases are inside the excluded directory, or are it.
_UNREADABLE_CASES = {
    "file_000": ("secret.txt", "file", 0o000),
    "dir_000": ("locked", "dir", 0o000),
    "dir_0600": ("listable", "dir", 0o600),
    "dir_0300": ("writeonly", "dir", 0o300),
    "symlink_to_000_file": ("link", "symlink_to_000_file", None),
    "dangling_symlink": ("dangling", "dangling_symlink", None),
    "file_000_in___pycache__": ("__pycache__/m.cpython-312.pyc", "file", 0o000),
    "file_000_in_lost+found": ("lost+found/#123", "file", 0o000),
    "file_000_in_.srw-credentials": (".srw-credentials/c.sh", "file", 0o000),
    "file_000_in_.ssh/srw-managed": (".ssh/srw-managed/known_hosts", "file", 0o000),
    "file_000_in_node_modules": ("proj/node_modules/m/index.js", "file", 0o000),
    "dir_000___pycache__": ("__pycache__", "dir", 0o000),
    "dir_000_lost+found": ("lost+found", "dir", 0o000),
    "dir_000_.srw-credentials": (".srw-credentials", "dir", 0o000),
    "dir_000_.ssh/srw-managed": (".ssh/srw-managed", "dir", 0o000),
    "dir_000_node_modules": ("proj/node_modules", "dir", 0o000),
    "file_000_pyc": ("x.pyc", "file", 0o000),
}
# tar fails on each of these, and the check names exactly that entry.
_FLAGGED = {
    "file_000": "home/secret.txt",
    "dir_000": "home/locked",
    "dir_0600": "home/listable",
    "dir_0300": "home/writeonly",
    "dir_000_node_modules": "home/proj/node_modules",
}
# tar reads each of these, and the check names nothing.
_NOT_FLAGGED = {
    "symlink_to_000_file",
    "dangling_symlink",
    "file_000_in___pycache__",
    "file_000_in_lost+found",
    "file_000_in_.srw-credentials",
    "file_000_in_.ssh/srw-managed",
    "file_000_in_node_modules",
    "dir_000___pycache__",
    "dir_000_lost+found",
    "dir_000_.srw-credentials",
    "dir_000_.ssh/srw-managed",
}


def _tool_environment() -> dict[str, str]:
    """This process's environment without exported shell functions, in the C
    locale as the Pod's measurement runs, so ``bash -c`` runs the tools on
    PATH."""
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("BASH_FUNC_")
    }
    environment["LC_ALL"] = "C"
    return environment


def _gnu_tool_missing(name: str, banner: str) -> str | None:
    """Why the tool a ``bash -c`` runs is not usable here; None when it is."""
    if shutil.which(name) is None:
        return f"{name} is not installed"
    version = subprocess.run(
        ["bash", "-c", f"{name} --version"],
        capture_output=True,
        text=True,
        env=_tool_environment(),
        check=False,
    )
    first = (version.stdout.splitlines() or [""])[0]
    if version.returncode != 0 or banner not in first:
        return (
            f"{name} on PATH is not {banner} ({first!r}), as the workspace image ships"
        )
    return None


def _skip_unless_real_tools(*tools: tuple[str, str]) -> None:
    """Skip, naming the reason, as root or without the GNU tools (name and
    version banner) the workspace image ships."""
    if os.geteuid() == 0:
        pytest.skip("root reads every entry: the check needs an unprivileged user")
    for name, banner in tools:
        missing = _gnu_tool_missing(name, banner)
        if missing:
            pytest.skip(missing)


def _build_case(case_dir: Path, relative: str, kind: str, mode: int | None) -> list:
    """The case's tree under ``case_dir/home``; answers the ``(path, mode)``
    pairs to set, in order (inner entries first)."""
    home = case_dir / "home"
    home.mkdir()
    (home / "readme.txt").write_text("readable\n", encoding="utf-8")
    entry = home / relative
    entry.parent.mkdir(parents=True, exist_ok=True)
    if kind == "file":
        entry.write_text("content\n", encoding="utf-8")
        return [(entry, mode)]
    if kind == "dir":
        entry.mkdir(exist_ok=True)
        (entry / "inside.txt").write_text("content\n", encoding="utf-8")
        return [(entry, mode)]
    if kind == "symlink_to_000_file":
        # The target is outside the home folder: the link is the case's entry.
        target = case_dir / "outside" / "secret.txt"
        target.parent.mkdir()
        target.write_text("content\n", encoding="utf-8")
        entry.symlink_to(target)
        return [(target, 0o000)]
    assert kind == "dangling_symlink"
    entry.symlink_to(home / "missing")
    return []


def test_the_unreadable_check_flags_everything_tar_fails_on(tmp_path):
    """Every entry the strict capture's ``tar`` fails on is named by the
    check (it may name more: an excluded glob such as ``*.pyc`` is not
    pruned). An unreadable entry under an excluded name never stops a
    release; an unreadable ``node_modules`` directory does, as tar opens it.

    Both tools run on ``home/`` relative to the case's directory: the
    capture's own excludes drop ``/tmp/*``, and ``tmp_path`` lives there.
    """
    _skip_unless_real_tools(("tar", "GNU tar"), ("find", "GNU findutils"))

    tar = _snapshot_tar_command(["home/"], strict_terminal=True)
    check = home_unreadable_check_command(["home/"])
    results = {}
    for index, (case, (relative, kind, mode)) in enumerate(_UNREADABLE_CASES.items()):
        case_dir = tmp_path / f"case_{index}"
        case_dir.mkdir()
        changed: list[tuple[Path, int]] = []
        try:
            for path, new_mode in _build_case(case_dir, relative, kind, mode):
                changed.append((path, path.stat().st_mode & 0o7777))
                path.chmod(new_mode)
            archive = case_dir / "archive.tar"
            archived = subprocess.run(
                [
                    "bash",
                    "-o",
                    "pipefail",
                    "-c",
                    f"{tar} > {shlex.quote(str(archive))}",
                ],
                cwd=case_dir,
                capture_output=True,
                text=True,
                env=_tool_environment(),
                check=False,
                timeout=60,
            )
            checked = subprocess.run(
                ["bash", "-c", check],
                cwd=case_dir,
                capture_output=True,
                text=True,
                env=_tool_environment(),
                check=False,
                timeout=60,
            )
        finally:
            for path, original in reversed(changed):
                path.chmod(original)
        results[case] = (
            archived.returncode,
            archived.stderr.strip(),
            checked.stdout.strip(),
            checked.returncode,
        )

    for case, (tar_exit, tar_error, flagged, find_exit) in results.items():
        # The measurement accepts find's own statuses only.
        assert find_exit in (0, 1), (case, find_exit)
        if tar_exit != 0:
            assert flagged, (case, tar_exit, tar_error)
    for case, path in _FLAGGED.items():
        tar_exit, tar_error, flagged, _ = results[case]
        assert tar_exit != 0, (case, tar_error)
        assert flagged == path, (case, flagged)
    for case in _NOT_FLAGGED:
        tar_exit, tar_error, flagged, _ = results[case]
        assert tar_exit == 0, (case, tar_error)
        assert flagged == "", (case, flagged)


def test_many_unreadable_entries_still_give_a_measurement(tmp_path):
    """A home with 1,200 entries the capture cannot read still gives a
    measurement that names one of them.

    One 0600 directory holds 1,200 files: ``du`` writes one error line for
    each, more than the caller's 64 KiB bound on the error output. The
    measurement's own script (``_home_measurement_script``) runs over
    ``home/`` relative to ``tmp_path``, as the check above runs.
    """
    _skip_unless_real_tools(
        ("tar", "GNU tar"), ("du", "GNU coreutils"), ("find", "GNU findutils")
    )
    home = tmp_path / "home"
    listable = home / "listable"
    listable.mkdir(parents=True)
    (home / "readme.txt").write_text("readable\n", encoding="utf-8")
    for index in range(1200):
        (listable / f"entry-{index:04d}-the-capture-cannot-stat.txt").write_text(
            "content\n", encoding="utf-8"
        )
    original = listable.stat().st_mode & 0o7777

    def run(*argv: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            list(argv),
            cwd=tmp_path,
            capture_output=True,
            env=_tool_environment(),
            check=False,
            timeout=60,
        )

    try:
        listable.chmod(0o600)
        measured = run("sh", "-c", _home_measurement_script(["home/"]))
        du_alone = run(
            "sh",
            "-c",
            shlex.join(
                [
                    "du",
                    "-sb",
                    *_snapshot_exclude_patterns(strict_terminal=True),
                    "home/",
                ]
            ),
        )
        archive = shlex.quote(str(tmp_path / "archive.tar"))
        archived = run(
            "bash",
            "-o",
            "pipefail",
            "-c",
            f"{_snapshot_tar_command(['home/'], strict_terminal=True)} > {archive}",
        )
    finally:
        listable.chmod(original)

    # The capture fails on this home, and du alone writes more error text
    # than the caller reads.
    assert archived.returncode != 0
    assert len(du_alone.stderr) > 64 * 1024
    # The measurement's script writes none, and its output stays small.
    assert measured.returncode in (0, 1)
    assert measured.stderr == b""
    assert len(measured.stdout) < 1024
    measurement = parse_home_measurement(measured.stdout)
    assert measurement is not None
    assert type(measurement.size_bytes) is int
    assert measurement.unreadable_example == "home/listable"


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
