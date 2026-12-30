"""Snapshot Service — S3-backed environment snapshot management.

Captures, stores, and retrieves agent VM/pod environment snapshots in
S3-compatible object storage (MinIO, AWS S3, etc.). Snapshots enable
on-demand IDE sessions and environment-aware job resume.

Architecture:
  - Each entity's snapshots live under ``s3://<bucket>/<entity_type>/<uuid>/``
    (``entity_type`` is ``jobs`` or ``threads``)
  - Phase-boundary snapshots are stored per-phase under ``phases/phase_<n>/``
  - The top-level ``manifest.json`` + ``env.tar.zst`` always point to the latest
  - ``history/<ts>/`` holds the last ``SNAPSHOT_KEEP_GENERATIONS`` prior
    canonical generations (§C3 no-clobber: the canonical write is staged,
    verified, then promoted — never overwritten in place)
  - ``history/container-<ts>/`` holds the container of a Job that went on in a
    VM. It is not pruned
  - ``history/volume-<claim uid>/`` holds what was on a Job's volume that is
    gone. The newest ``KEPT_VOLUME_COPIES`` stay, and those that the Job names

Selection logic:
  - S3_ENDPOINT configured → S3 features enabled
  - No S3_ENDPOINT → gracefully disabled (all methods return None/False)
"""

import asyncio
import base64
import contextlib
import hashlib
import json
import logging
import os
import shlex
import tempfile
import threading
import unicodedata
import uuid
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable, Optional

from orchestrator.services import resolve_ssh_key_path
from orchestrator.services.blocking_effect import (
    joined_async_call,
    joined_blocking_call,
)
from orchestrator.services.managed_repository_process_retirement import (
    strip_checkout_tokens_command,
)
from orchestrator.services.snapshot_retention import (
    SYSTEM_SETTING_KEY,
    settings_from_row,
    unreadable_periods,
)
from orchestrator.services.subprocess_effect import (
    SubprocessOutputLimit,
    communicate_bounded,
    create_owned_subprocess_exec,
    stop_and_reap,
)

logger = logging.getLogger(__name__)

SnapshotCaptureAuthority = Callable[[], Awaitable[bool]]


@dataclass(slots=True)
class CaptureReport:
    """What one capture did, for a caller to whom its yes or no is not enough."""

    #: The generation under ``history/`` that a ``history_only`` capture stored.
    generation: str | None = None
    #: The archive is of an earlier try of the same command: nothing was read now.
    was_there_already: bool = False
    #: Why it failed, in the words of the snapshot's record.
    error: str | None = None
    #: The largest archive that is stored, when this one was larger.
    over_limit_bytes: int | None = None
    #: The archive was good, and the store did not take it.
    store_refused: bool = False


# The error a capture's record keeps when the capture stopped because its
# authority said no: another action took over the workspace. Shown by
# GET /api/jobs/{id}/snapshot.
CAPTURE_STOPPED_ERROR = (
    "The snapshot was not finished: another action took over the workspace."
)
# The error of a capture or upload that timed out: the timeout itself carries
# no text.
CAPTURE_TIMED_OUT_ERROR = "The snapshot did not finish in time."

# How much longer than configured the snapshot of an End may take. Only the
# background End raises it, for its own attempt (``stale_agent_detector``): a
# home folder that is too large for the usual limit gets through at some point.
SNAPSHOT_LIMIT_FACTOR: ContextVar[float] = ContextVar(
    "snapshot_limit_factor", default=1.0
)
SNAPSHOT_LIMIT_CEILING_S = 3600.0


def snapshot_limit_seconds(name: str) -> float:
    """The limit in the environment variable ``name``, 300 without one; a
    raised one ends at an hour, or at the configured limit if that is longer."""
    try:
        configured = max(0.01, float(os.environ.get(name, "300")))
    except ValueError:
        configured = 300.0
    return min(
        configured * SNAPSHOT_LIMIT_FACTOR.get(),
        max(configured, SNAPSHOT_LIMIT_CEILING_S),
    )


def _failure_text(exc: BaseException) -> str:
    """The text a failed capture's record keeps for ``exc``."""
    text = str(exc)
    if not text and isinstance(exc, TimeoutError):
        return CAPTURE_TIMED_OUT_ERROR
    return text


async def _may_record_failure(
    authority: SnapshotCaptureAuthority | None,
    *,
    entity_type: str,
    entity_id: str,
) -> bool:
    """Whether a capture or upload may still write its own failure.

    It chooses the text, not whether to write: a capture that lost its
    authority (a cancel's teardown took over, for example) hands its record
    back with ``CAPTURE_STOPPED_ERROR`` instead of its own failure. That
    write carries the capture's token, so it never lands on the record of
    the one that took over (``SnapshotService._finish_capture``). An upload
    without a token writes nothing when this answers False. Without an
    authority the answer is True. An authority that answers False answers
    False (one INFO line); one that raises answers False too (one WARNING
    with the exception); a cancellation propagates.
    """
    if authority is None:
        return True
    try:
        still_authority = bool(await authority())
    except Exception:
        logger.warning(
            "Snapshot failure of %s %s: its capture's authority could not be asked",
            entity_type.rstrip("s"),
            entity_id,
            exc_info=True,
        )
        return False
    if not still_authority:
        logger.info(
            "Snapshot failure of %s %s: the capture is no longer the authority",
            entity_type.rstrip("s"),
            entity_id,
        )
    return still_authority


# Waits between re-probes of a store that failed its startup probe; the last
# one repeats until the store answers.
SNAPSHOT_REPROBE_DELAYS_S = (5, 10, 20, 40, 60)

# The object the write probe (``SnapshotService.store_accepts_writes``) puts
# and deletes again. No sweep lists this prefix.
STORE_WRITE_PROBE_KEY = "probes/idle-release-write-check"

# The client of the idle release's store checks (the read check and the write
# probe): a store that drops packets fails a check in seconds, not minutes.
# Every other store call keeps the data client, whose large uploads and
# copies may wait longer for an answer.
STORE_CHECK_CONNECT_TIMEOUT_S = 5
STORE_CHECK_READ_TIMEOUT_S = 10
STORE_CHECK_TOTAL_ATTEMPTS = 2  # one retry

#: How many copies of volumes that are gone a Job has at most, besides those it names.
KEPT_VOLUME_COPIES = 3

DEFAULT_BLOB_READ_MAX_BYTES = 64 * 1024 * 1024
MAX_SNAPSHOT_MANIFEST_BYTES = 16 * 1024 * 1024
_BLOB_STREAM_CHUNK_BYTES = 1024 * 1024


def _sha256_file(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _snapshot_archive_max_bytes() -> int:
    try:
        gibibytes = int(os.environ.get("SNAPSHOT_MAX_SIZE_GB", "10"))
    except (TypeError, ValueError):
        gibibytes = 10
    return max(1, min(100, gibibytes)) * 1024 * 1024 * 1024


def _valid_ssh_sha256_fingerprint(value: object) -> bool:
    encoded = value[len("SHA256:") :] if isinstance(value, str) else ""
    return bool(
        isinstance(value, str)
        and value.startswith("SHA256:")
        and len(encoded) == 43
        and all(
            char in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
            for char in encoded
        )
    )


def _terminal_generation_name(value: object) -> str:
    """Return the fixed S3 generation name for one completion command.

    Terminal workspace capture is replayed by a durable command.  A random or
    wall-clock history name would turn every replay into another snapshot, so
    this key accepts only a canonical UUID and is deliberately command-shaped.
    """

    if isinstance(value, bool) or not isinstance(value, str):
        raise ValueError("terminal snapshot generation is invalid")
    try:
        parsed = uuid.UUID(value)
    except (TypeError, ValueError) as exc:
        raise ValueError("terminal snapshot generation is invalid") from exc
    if str(parsed) != value:
        raise ValueError("terminal snapshot generation is invalid")
    return f"completion-{value}"


def _snapshot_object_missing(exc: BaseException) -> bool:
    if not isinstance(exc, ClientError):
        return False
    code = str(exc.response.get("Error", {}).get("Code", ""))
    return code in {"404", "NoSuchKey", "NotFound"}


async def _read_stream_tail(stream: Any, *, limit: int = 64 * 1024) -> bytes:
    """Drain a subprocess pipe without unbounded buffering, retaining its tail."""

    tail = bytearray()
    while True:
        chunk = await stream.read(16 * 1024)
        if not chunk:
            break
        tail.extend(chunk)
        if len(tail) > limit:
            del tail[: len(tail) - limit]
    return bytes(tail)


async def _joined_blocking_call(func, /, *args, **kwargs):
    """Run a blocking effect and never let cancellation orphan its thread.

    ``asyncio.to_thread`` cannot stop the underlying call. If terminal
    retirement releases its lifecycle lock while a cancelled S3 PUT is still
    running, that stale writer can overwrite a successor snapshot. Shield the
    worker, remember cancellation, and propagate it only after the effect has
    reached a real terminal result.
    """

    return await joined_blocking_call(func, *args, **kwargs)


# Credentials materialized in the workspace home: env connector files and
# credential-file connector contents (both under ``.srw-credentials``; a
# credential file's target path holds only a symlink into it, which a
# snapshot keeps without the bytes), the managed-repository ssh-agent
# namespace, the legacy external-repository key files, and each cloud
# mount's rclone config (obscured, reversible password) and bearer token
# files. Every attach or mount start writes them again from the dispatch
# payload, so no restore needs them, and a snapshot must never become a
# second copy of them. The rest of ``.ssh/``, the mount's helper script and
# its VFS cache stay. GNU tar matches these unanchored, after any ``/`` of
# the member name, and ``*`` also matches ``/``.
CREDENTIAL_EXCLUDE_PATTERNS = (
    "--exclude=.srw-credentials",
    "--exclude=.ssh/srw-managed",
    # The legacy key-file naming also excludes a user's own ~/.ssh/repo_* files.
    "--exclude=.ssh/repo_*",
    "--exclude=.cache/srw/rclone/*/rclone.conf",
    "--exclude=.cache/srw/rclone/*/bearer.token*",
    "--exclude=.cache/srw/rclone/*/.bearer.token.*",
)


_warned_tmp_dirs: set[str] = set()


def snapshot_tmp_dir() -> str | None:
    """The directory for archive temp files: ``SNAPSHOT_TMPDIR`` when it names
    a writable directory, else ``None`` (the system default, with no bound).

    A set but unusable value logs one warning per process and value.
    """

    path = os.environ.get("SNAPSHOT_TMPDIR", "").strip()
    if not path:
        return None
    if os.path.isdir(path) and os.access(path, os.W_OK | os.X_OK):
        return path
    if path not in _warned_tmp_dirs:
        _warned_tmp_dirs.add(path)
        logger.warning(
            "SNAPSHOT_TMPDIR %r is not a writable directory; snapshot archives "
            "use the system temp directory, which has no size bound",
            path,
        )
    return None


@contextlib.contextmanager
def downloaded_archive_file(prefix: str = "restore_") -> Iterator[str]:
    """The path of an empty file for an archive on its way. It is gone after the block.

    A copy that fails removes its file. ``NamedTemporaryFile`` of Python 3.11
    then removes it once more, and its FileNotFoundError takes the place of the real
    error, of a cancellation or of the caller's answer.
    """

    handle, path = tempfile.mkstemp(
        suffix=".tar.zst", prefix=prefix, dir=snapshot_tmp_dir()
    )
    os.close(handle)
    try:
        yield path
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(path)


def _tool_error_lines(stderr_tail: bytes, *, limit: int = 2048) -> str:
    """The lines of an SSH stderr tail that tar or zstd wrote, last ``limit`` bytes.

    ssh's own lines (hosts, addresses, host-key warnings) are dropped: the
    result is stored where job members can read it.
    """

    lines = [
        line
        for line in stderr_tail.decode(errors="replace").splitlines()
        if line.lstrip().startswith(("tar:", "zstd:"))
    ]
    joined = "\n".join(lines).encode()[-limit:]
    return joined.decode(errors="replace").replace("\x00", "")


#: The status a strict Pod capture's remote command exits with when the
#: checkout token strip failed: the shell leaves before ``tar`` starts. No
#: archive stage exits with it (tar exits 0, 1 or 2; zstd 1; bash 126, 127
#: or 128 + a signal; ssh 255), so a stored ``rc=4`` names the strip. The
#: job quiesce exits 4 for its own strip too.
CHECKOUT_TOKEN_STRIP_FAILED_STATUS = 4


# What a capture of a Pod archives, in every mode: its home folder only.
# A Pod's image provides /usr/local as root-owned content, and no restore
# into a Pod can write it, so archiving it only costs time and space. The
# home folder holds all the state a shell, files, tasks, Git/undo and caches
# need. A VM's snapshot and a Docker capture keep /usr/local.
POD_CAPTURE_DIRS = ("/home/agent-host/",)


def _snapshot_exclude_patterns(*, strict_terminal: bool) -> list[str]:
    """The paths a snapshot's ``tar`` leaves out, as its ``--exclude`` options.

    One list for the archive pipeline and for the measurement of what a
    strict capture would archive (:func:`snapshot_home_size_command`). A
    strict capture keeps Git object databases and repositories.
    """

    exclude_patterns = [
        "--exclude=/var/cache/*",
        "--exclude=/tmp/*",
        "--exclude=*.pyc",
        "--exclude=__pycache__",
        "--exclude=node_modules/.cache",
        "--exclude=*/lost+found",
        "--exclude=*/node_modules/*",
        *CREDENTIAL_EXCLUDE_PATTERNS,
    ]
    # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
    # Git. The S3 snapshot is the primary way a workspace is saved and
    # restored; this path stays until Git restore is reviewed again. See
    # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
    if not strict_terminal:
        exclude_patterns.extend(
            [
                "--exclude=.git/objects",
                "--exclude=*/repos/*",
            ]
        )
    return exclude_patterns


# The line of a home measurement's output that ends the size and begins the
# unreadable-entry section.
UNREADABLE_SECTION_MARKER = "--srw-unreadable--"
# The most characters of an unreadable entry's path a measurement keeps.
_UNREADABLE_EXAMPLE_MAX_CHARS = 200


@dataclass(frozen=True, slots=True)
class HomeMeasurement:
    """What a strict capture of a Pod's home folder would archive."""

    size_bytes: int
    unreadable_example: str | None  # the first entry find flagged; None: none


def home_unreadable_check_command(include_dirs: Sequence[str]) -> str:
    """A read-only ``find`` that prints the first entry a strict capture's
    ``tar`` could not read under ``include_dirs``, and prints nothing when
    there is none.

    The capture runs as the Pod's unprivileged user, as this check does. It
    fails on a file it cannot open and on a directory it cannot list or
    enter. The prune before the test drops what the capture's exact-name
    excludes drop with everything under them (``__pycache__``,
    ``lost+found``, ``.srw-credentials``, ``.ssh/srw-managed``); the prune
    after it drops only the contents of ``node_modules`` (the capture
    excludes ``*/node_modules/*`` but opens the directory itself). A
    symbolic link is never tested: the capture archives the link and does
    not follow it. The capture's other excludes are globs and are not
    pruned, so an unreadable entry one of them drops is still named.
    """

    return shlex.join(
        [
            "find",
            *include_dirs,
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
    )


def snapshot_home_size_command() -> str:
    """A read-only command that prints the uncompressed size of exactly what
    a strict capture of a stateless Pod archives, in bytes, then
    :data:`UNREADABLE_SECTION_MARKER`, then the first entry the capture could
    not read (:func:`home_unreadable_check_command`), if there is one.

    ``du -sb`` over the capture's include directory with the capture's own
    exclude patterns (GNU ``du`` matches ``--exclude`` as GNU ``tar`` does:
    unanchored, ``*`` also matching ``/``). Each pattern is quoted so no
    shell expands it. The archive is compressed, so a size above the
    archive limit is a conservative refusal. The Pod's own ``timeout`` stops
    both after 50 seconds (exit 124), also when the caller stopped waiting
    first: a walk nobody reads does not go on in the Pod.
    """

    return "LC_ALL=C timeout 50 sh -c " + shlex.quote(
        _home_measurement_script(POD_CAPTURE_DIRS)
    )


def _home_measurement_script(include_dirs: Sequence[str]) -> str:
    """The shell script of :func:`snapshot_home_size_command` over
    ``include_dirs``: ``du``, the marker, then ``find``.

    Both tools' error text is thrown away: ``du`` writes one line for every
    entry it cannot read, and a home with hundreds of them would pass the
    caller's bound on the error output, so the measurement would answer
    None and the release would go on. The script's status stays ``find``'s.
    """

    excludes = _snapshot_exclude_patterns(strict_terminal=True)
    du = "du -sb " + " ".join(shlex.quote(part) for part in (*excludes, *include_dirs))
    find = home_unreadable_check_command(include_dirs)
    return f"{du} 2>/dev/null; echo {UNREADABLE_SECTION_MARKER}; {find} 2>/dev/null"


def parse_home_size(output: bytes) -> int | None:
    """The byte count ``du -sb`` printed last, or None when there is none.

    ``du`` prints its total even when it could not read some entry (its
    status is then 1); such a total is a lower bound, which is enough for a
    refusal above a limit.
    """

    for line in reversed(output.decode(errors="replace").splitlines()):
        first = line.split("\t", 1)[0].strip()
        if first.isdigit():
            return int(first)
        if line.strip():
            return None
    return None


def parse_home_measurement(output: bytes) -> HomeMeasurement | None:
    """The size and the first unreadable entry that
    :func:`snapshot_home_size_command` printed, or None when it printed no
    marker line or no size before it.

    The entry is the first line after the marker that is not empty, without
    control, format, surrogate and line or paragraph separator characters and
    cut to 200 characters (it is logged); None when there is no such line.
    """

    lines = output.split(b"\n")
    marker = UNREADABLE_SECTION_MARKER.encode()
    if marker not in lines:
        return None
    index = lines.index(marker)
    size = parse_home_size(b"\n".join(lines[:index]))
    if size is None:
        return None
    for line in lines[index + 1 :]:
        example = "".join(
            ch
            for ch in line.decode(errors="replace")
            if unicodedata.category(ch) not in {"Cc", "Cf", "Cs", "Zl", "Zp"}
        )
        if example:
            return HomeMeasurement(size, example[:_UNREADABLE_EXAMPLE_MAX_CHARS])
    return HomeMeasurement(size, None)


# The capture's own files. Creating, writing and removing a file can block
# for as long as the disk is busy, so each of these runs in a worker thread
# (``_joined_blocking_call``) and never on the event loop.


def _create_archive_file(created: list[str], job_id: str) -> str:
    """Create the capture's empty archive file; its path is also appended to
    ``created``."""

    with tempfile.NamedTemporaryFile(
        suffix=".tar.zst",
        delete=False,
        prefix=f"snapshot_{job_id[:8]}_",
        dir=snapshot_tmp_dir(),
    ) as tmp:
        created.append(tmp.name)
        return tmp.name


def _write_known_hosts_file(created: list[str], lines: list[bytes]) -> str:
    """Write a known_hosts file of ``lines``; its path is also appended to
    ``created``."""

    with tempfile.NamedTemporaryFile(
        mode="wb",
        delete=False,
        prefix="snapshot_known_hosts_",
        dir=snapshot_tmp_dir(),
    ) as known_hosts:
        created.append(known_hosts.name)
        known_hosts.write(b"\n".join(lines) + b"\n")
        return known_hosts.name


def _remove_files(paths: tuple[str | None, ...]) -> None:
    """Remove each named file that exists."""

    for path in paths:
        if not path:
            continue
        try:
            os.unlink(path)
        except OSError:
            pass


async def _new_capture_file(creator: Callable[..., str], *args: Any) -> str:
    """Create one of the capture's files in a worker thread and return its
    path. A cancellation that arrives meanwhile, or a creation that fails
    after it made the file, removes the file again: the caller never learns
    its path, so nobody else could."""

    created: list[str] = []
    try:
        return await _joined_blocking_call(creator, created, *args)
    except BaseException:
        await _joined_blocking_call(_remove_files, tuple(created))
        raise


async def _open_capture_file(path: str) -> Any:
    """Open one of the capture's files for writing, without truncating it, in
    a worker thread. A cancellation that arrives meanwhile closes the file
    again: the caller never gets the handle."""

    handles: list[Any] = []

    def _open() -> Any:
        handle = open(path, "r+b")
        handles.append(handle)
        return handle

    try:
        return await _joined_blocking_call(_open)
    except BaseException:
        for handle in handles:
            await _joined_blocking_call(handle.close)
        raise


async def _pinned_known_hosts(
    ssh_host: str, ssh_port: int, expected_host_key_fingerprint: str
) -> str:
    """A known_hosts file holding only the scanned host keys that match the
    expected fingerprint; the caller removes it. Raises ``RuntimeError`` when
    no scanned key matches (the host's identity changed)."""

    scan_process = await create_owned_subprocess_exec(
        "ssh-keyscan",
        "-T",
        "10",
        "-p",
        str(ssh_port),
        ssh_host,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        scanned, _ = await communicate_bounded(
            scan_process,
            timeout=15,
            stdout_limit=1024 * 1024,
            stderr_limit=64 * 1024,
        )
    except SubprocessOutputLimit as exc:
        raise RuntimeError("workspace SSH host-key scan exceeded output limit") from exc
    finally:
        if scan_process.returncode is None:
            await joined_async_call(stop_and_reap(scan_process))
    matching_lines: list[bytes] = []
    for line in scanned.splitlines():
        fields = line.split()
        if len(fields) < 3 or line.lstrip().startswith(b"#"):
            continue
        try:
            key_bytes = base64.b64decode(fields[2], validate=True)
        except (ValueError, TypeError):
            continue
        observed = "SHA256:" + base64.b64encode(
            hashlib.sha256(key_bytes).digest()
        ).decode("ascii").rstrip("=")
        if observed == expected_host_key_fingerprint:
            matching_lines.append(line)
    if not matching_lines:
        raise RuntimeError("workspace SSH host identity changed before snapshot")
    return await _new_capture_file(_write_known_hosts_file, matching_lines)


def _workspace_ssh_command(
    *,
    key_path: str | None,
    host_key_options: list[str],
    ssh_host: str,
    ssh_port: int,
    remote_command: str,
) -> list[str]:
    """The capture's SSH command to the workspace's ``agent-host`` user."""

    return [
        "ssh",
        *(["-i", key_path] if key_path else []),
        *host_key_options,
        "-o",
        "ConnectTimeout=10",
        "-p",
        str(ssh_port),
        f"agent-host@{ssh_host}",
        remote_command,
    ]


def _snapshot_tar_command(include_dirs: list[str], *, strict_terminal: bool) -> str:
    """The ``tar`` of a workspace snapshot, writing its archive to stdout.

    A strict capture sorts by name; both keep extended attributes and ACLs.
    """

    exclude_patterns = _snapshot_exclude_patterns(strict_terminal=strict_terminal)
    stable_order = "--sort=name " if strict_terminal else ""
    return (
        f"tar {stable_order}--xattrs --xattrs-include='*' --acls -cf - "
        f"{' '.join(exclude_patterns)} {' '.join(shlex.quote(path) for path in include_dirs)}"
    )


def _snapshot_tar_pipeline(include_dirs: list[str], *, strict_terminal: bool) -> str:
    """Build the remote archive pipeline used by workspace snapshots.

    Terminal stateless snapshots are the only copy of an emptyDir workspace.
    They therefore retain Git object databases/repositories and run the whole
    tar-to-zstd pipeline under ``pipefail`` so a truncated producer can never
    be mistaken for a valid archive merely because zstd emitted some bytes.
    """

    # Strict capture keeps tar's own error text: the capture stores its tail.
    stderr_sink = "" if strict_terminal else "2>/dev/null "
    pipeline = (
        f"{_snapshot_tar_command(include_dirs, strict_terminal=strict_terminal)} "
        f"{stderr_sink}| zstd -1 -T0"
    )
    return (
        f"bash -o pipefail -c {shlex.quote(pipeline)}" if strict_terminal else pipeline
    )


try:
    import boto3
    from botocore.config import Config as BotoConfig
    from botocore import exceptions as _botocore_errors
    from botocore.exceptions import ClientError

    BOTO3_AVAILABLE = True
    # The S3 client's connection and time-out errors, one by one: a base class
    # such as HTTPClientError would also name a malformed request unreachable.
    _BOTO_STORE_UNREACHABLE: tuple[type[BaseException], ...] = (
        _botocore_errors.EndpointConnectionError,
        _botocore_errors.ConnectTimeoutError,
        _botocore_errors.ProxyConnectionError,
        _botocore_errors.ReadTimeoutError,
        _botocore_errors.ConnectionClosedError,
        _botocore_errors.ResponseStreamingError,
        _botocore_errors.IncompleteReadError,
        _botocore_errors.SSLError,
    )
except ImportError:
    BOTO3_AVAILABLE = False
    boto3 = None  # type: ignore[assignment]
    BotoConfig = None  # type: ignore[misc,assignment]
    ClientError = Exception  # type: ignore[misc,assignment]
    _BOTO_STORE_UNREACHABLE = ()


class SnapshotStoreUnreachable(RuntimeError):
    """The snapshot store could not be reached.

    Raised only to a caller that asks for it (``raise_unreachable=True``);
    the S3 client's own exception is its ``__cause__``.
    """


def snapshot_store_unreachable(exc: BaseException) -> bool:
    """Whether ``exc`` says the snapshot store could not be reached.

    True for the S3 client's connection and time-out errors, named one by
    one: botocore's ``EndpointConnectionError``, ``ConnectTimeoutError``,
    ``ProxyConnectionError``, ``ReadTimeoutError``, ``ConnectionClosedError``,
    ``ResponseStreamingError``, ``IncompleteReadError`` (a body cut short) and
    ``SSLError`` (the store cannot be used); Python's ``ConnectionError`` (a
    reset or a refused connection) and ``TimeoutError``; and
    :class:`SnapshotStoreUnreachable`. A missing object or a refusal of the
    store (``ClientError``: no such key, access denied, no such bucket, a 5xx)
    is not one, nor is any other client error (``HTTPClientError`` itself, a
    malformed request).
    """
    return isinstance(
        exc,
        (SnapshotStoreUnreachable, ConnectionError, TimeoutError)
        + _BOTO_STORE_UNREACHABLE,
    )


def _store_refused_read(exc: BaseException) -> bool:
    """Whether ``exc``, raised by a read of the store, is a refused read: any
    error but a missing object (:func:`_snapshot_object_missing`), such as
    access denied, no such bucket, a 5xx or missing credentials. A missing
    object is an answer; a refused read is not."""
    return not _snapshot_object_missing(exc)


def _refuse_a_store_check_that_may_not_raise(
    store_check: bool, raise_unreachable: bool
) -> None:
    """A store check must hear that the store does not answer: one without
    ``raise_unreachable`` would read a time-out as a missing object."""
    if store_check and not raise_unreachable:
        raise ValueError("store_check=True needs raise_unreachable=True")


class SnapshotService:
    """S3-backed snapshot management for agent environments.

    All methods are async-safe (blocking S3 calls run in thread pool).
    Gracefully degrades when S3 is not configured or unavailable.
    """

    def __init__(self) -> None:
        self._s3: Any = None
        # The idle release's store-check client (see _check_client).
        self._s3_check: Any = None
        self._db: Any = None
        self._bucket: str = ""
        self._available: bool = False
        # The store's configuration, kept after a failed probe so the
        # re-probe can build the client again; None when S3 is unconfigured.
        self._store_settings: Optional[dict[str, str]] = None
        self._reprobe_failures: int = 0
        self._tidying: set[asyncio.Task[None]] = set()

    @property
    def is_available(self) -> bool:
        """True if S3 is configured and reachable."""
        return self._available

    @property
    def needs_reprobe(self) -> bool:
        """A configured store that has not answered its probe yet.

        A fresh ``helm install --wait`` probes before the Garage bootstrap
        hook grants the key, so the first answer is a 403;
        :func:`snapshot_gc_sweeper` probes again until the store answers.
        """
        return self._store_settings is not None and not self._available

    # =========================================================================
    # Lifecycle
    # =========================================================================

    async def connect(self, db: Any) -> None:
        """Initialize the S3 client and ensure the bucket exists.

        Args:
            db: PostgresDB instance for job context updates.
        """
        self._db = db

        endpoint = os.environ.get("S3_ENDPOINT", "")
        if not endpoint or not BOTO3_AVAILABLE:
            # Warning, not info: everything downstream of this degrades
            # silently. Name the casualties so an operator reading startup logs
            # can tell this apart from a healthy deployment.
            self._store_settings = None
            reason = (
                "boto3 not installed" if not BOTO3_AVAILABLE else "S3_ENDPOINT not set"
            )
            logger.warning(
                "Snapshot service disabled (%s) — workspace snapshots will not "
                "capture, the virtual workspace tier is unwired, and Canvas "
                "presentations will NOT survive their workspace. Set "
                "s3.endpoint, or leave garage.enabled unset to run the bundled "
                "object store.",
                reason,
            )
            return

        self._bucket = os.environ.get("S3_BUCKET", "srw-snapshots")
        self._store_settings = {
            "endpoint": endpoint,
            "access_key": os.environ.get("SNAPSHOT_S3_ACCESS_KEY_ID", ""),
            "secret_key": os.environ.get("SNAPSHOT_S3_SECRET_ACCESS_KEY", ""),
            "region": os.environ.get("S3_REGION", "us-east-1"),
        }
        self._reprobe_failures = 0
        self._s3 = None
        self._s3_check = None
        self._available = False

        try:
            await self._probe_store()
            logger.info(
                "Snapshot service ready: endpoint=%s bucket=%s",
                endpoint,
                self._bucket,
            )
        except Exception as e:
            logger.warning(
                "Snapshot service: S3 connection failed — disabled until the "
                "store answers (re-probed in the background): %s",
                e,
            )

    async def _probe_store(self, *, in_background: bool = False) -> None:
        """Ensure the bucket, then publish the data client and the store-check
        client; raises. The start of the orchestrator waits for it, so the
        store-check client asks: a store that never answers would hold the data
        client for minutes. Only ``in_background`` the data client creates a
        missing bucket, because a slow store can need longer for that."""
        settings = self._store_settings or {}
        store = {
            "endpoint_url": settings["endpoint"],
            "aws_access_key_id": settings["access_key"],
            "aws_secret_access_key": settings["secret_key"],
            "region_name": settings["region"],
        }
        # Building a client sends nothing to the store.
        check_client = boto3.client(
            "s3",
            **store,
            config=BotoConfig(
                signature_version="s3v4",
                connect_timeout=STORE_CHECK_CONNECT_TIMEOUT_S,
                read_timeout=STORE_CHECK_READ_TIMEOUT_S,
                retries={
                    "total_max_attempts": STORE_CHECK_TOTAL_ATTEMPTS,
                    "mode": "standard",
                },
            ),
        )
        client = boto3.client(
            "s3",
            **store,
            config=BotoConfig(
                signature_version="s3v4",
                retries={"max_attempts": 3, "mode": "standard"},
            ),
        )
        # Ensure bucket exists (auto-create for dev)
        creator = {"creator": client} if in_background else {}
        await _joined_blocking_call(self._ensure_bucket, check_client, **creator)
        # The clients first: a reader that sees is_available uses them at once.
        self._s3_check = check_client
        self._s3 = client
        self._available = True

    def _check_client(self) -> Any:
        """The client of the idle release's store checks, which gives up
        after seconds; the data client where none was built."""
        return self._s3_check if self._s3_check is not None else self._s3

    async def reprobe(self) -> bool:
        """Probe a configured store that failed its probe; True once it answers.

        Logs the recovery once, the first failure and every tenth after it
        as a warning (a permanently refused key would otherwise log once a
        minute forever), the rest at debug.
        """
        if self._available:
            return True
        if self._store_settings is None:
            return False
        try:
            await self._probe_store(in_background=True)
        except Exception as e:
            self._reprobe_failures += 1
            level = (
                logging.WARNING if self._reprobe_failures % 10 == 1 else logging.DEBUG
            )
            logger.log(
                level,
                "Snapshot service: S3 re-probe %d failed — still disabled: %s",
                self._reprobe_failures,
                e,
            )
            return False
        logger.info(
            "Snapshot service ready on re-probe %d: endpoint=%s bucket=%s",
            self._reprobe_failures + 1,
            self._store_settings["endpoint"],
            self._bucket,
        )
        self._reprobe_failures = 0
        return True

    def _ensure_bucket(self, client: Any = None, *, creator: Any = None) -> None:
        """Create the bucket if it doesn't exist, with ``creator`` if there is
        one (synchronous, run in thread)."""
        s3 = client if client is not None else self._s3
        try:
            s3.head_bucket(Bucket=self._bucket)
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code in ("404", "NoSuchBucket"):
                (creator or s3).create_bucket(Bucket=self._bucket)
                logger.info("Created S3 bucket: %s", self._bucket)
            else:
                raise

    # =========================================================================
    # Upload / Capture
    # =========================================================================

    async def upload_snapshot(
        self,
        job_id: str,
        tar_path: str,
        manifest: dict[str, Any],
        phase_number: Optional[int] = None,
        entity_type: str = "jobs",
        terminal_generation: Optional[str] = None,
        publication_authority: Optional[SnapshotCaptureAuthority] = None,
        capture_token: Optional[str] = None,
        previously_available: bool = False,
        history_only: bool = False,
        keep_generation: bool = True,
        report: Optional[CaptureReport] = None,
    ) -> bool:
        """Upload a snapshot tarball + manifest to S3.

        The canonical write is staged (§C3, no-clobber): the tarball lands
        at a unique ``env.tar.zst.staging-<uuid>`` key first and is
        verified there (the §C2 size check); only a verified upload is
        promoted onto the canonical ``env.tar.zst`` and a new
        ``history/<ts>/`` generation (pruned to
        ``SNAPSHOT_KEEP_GENERATIONS``). A bad or truncated capture is
        therefore never able to overwrite the last known-good canonical
        archive in place — see
        knowledge-base/knowledge/features/workspace_durability_tiering.md §C3.

        With ``capture_token`` (the capture that wrote ``capturing``), every
        outcome is written under that token (``_finish_capture``): the
        success drops the errors of an earlier try, a failure is a keyed
        ``_record_capture_failure``, and so is every exit where the
        publication authority says no (``CAPTURE_STOPPED_ERROR``). A success
        whose keyed write is refused returns False: the record is no longer
        this capture's. ``previously_available`` is what the capture saw
        before its ``capturing``; the earlier snapshot is handed back only
        while the canonical archive has not been replaced.

        ``history_only``: only the ``history/`` generation is written. The
        canonical archive and the entity's record stay as they are.
        Without ``keep_generation`` only the canonical archive is written, for
        a caller that reads it back and calls :meth:`keep_archive_of_volume`
        before it gives up the files. ``report`` is filled in.

        Args:
            job_id: Job or thread UUID.
            tar_path: Local path to the env.tar.zst file.
            manifest: Manifest dict (will be serialized to JSON).
            phase_number: If set, store under phases/phase_<n>/ as well.
            entity_type: S3 prefix namespace ("jobs" or "threads").

        Returns:
            True if upload succeeded.
        """
        # Set immediately before the canonical archive is overwritten: from
        # then on the earlier snapshot's record no longer names it.
        canonical_replaced = False

        async def record_failure(error: Optional[str]) -> bool:
            """End the upload as failed: ``error`` while the upload still
            holds its authority, ``CAPTURE_STOPPED_ERROR`` once it does not
            (``None``: the authority just said no). Without a token a lost
            authority writes nothing, as before."""
            if error is not None and not await _may_record_failure(
                publication_authority, entity_type=entity_type, entity_id=job_id
            ):
                error = None
            if report is not None:
                report.error = CAPTURE_STOPPED_ERROR if error is None else error
                report.store_refused = error is not None
            if history_only:
                return False
            if error is not None or capture_token is not None:
                await self._record_capture_failure(
                    job_id,
                    CAPTURE_STOPPED_ERROR if error is None else error,
                    entity_type=entity_type,
                    previously_available=previously_available
                    and not canonical_replaced,
                    capture_token=capture_token,
                )
            return False

        if not self._available:
            return await record_failure(None)
        if publication_authority is not None and not await publication_authority():
            return await record_failure(None)

        prefix = f"{entity_type}/{job_id}"
        phase_prefix = (
            f"{prefix}/phases/phase_{phase_number}"
            if phase_number is not None
            else None
        )

        try:
            # Compute checksum
            sha256 = await _joined_blocking_call(self._compute_sha256, tar_path)
            manifest["checksum_sha256"] = sha256

            manifest_bytes = json.dumps(manifest, indent=2).encode()

            # Upload tarball + manifest to phase-specific prefix
            if phase_prefix:
                if (
                    publication_authority is not None
                    and not await publication_authority()
                ):
                    return await record_failure(None)
                await _joined_blocking_call(
                    self._s3.upload_file,
                    tar_path,
                    self._bucket,
                    f"{phase_prefix}/env.tar.zst",
                )
                await _joined_blocking_call(
                    self._s3.put_object,
                    Bucket=self._bucket,
                    Key=f"{phase_prefix}/manifest.json",
                    Body=manifest_bytes,
                    ContentType="application/json",
                )

            # §C3 no-clobber: upload the tarball to a UNIQUE STAGING key
            # first, verify it there, and only promote a verified upload
            # onto canonical. Nothing below this point writes to
            # `{prefix}/env.tar.zst` until the staged bytes are already
            # known-good — a truncated/partial multipart upload can no
            # longer clobber the last good archive the way a direct
            # canonical write followed by a post-hoc check could.
            staging_uuid = uuid.uuid4().hex
            staging_key = f"{prefix}/env.tar.zst.staging-{staging_uuid}"
            canonical_key = f"{prefix}/env.tar.zst"

            try:
                # The staging upload itself is INSIDE this guarded block:
                # if it raises after having created a partial object
                # (e.g. an aborted multipart upload that still left
                # something HEAD-able), `finally` below still deletes
                # `staging_key` — no leaked scaffolding on that path
                # either.
                await _joined_blocking_call(
                    self._s3.upload_file,
                    tar_path,
                    self._bucket,
                    staging_key,
                )

                # Verify the STAGING object (§C2's check), before any
                # canonical write. "When present": some manifests omit
                # size_compressed_bytes, and there's nothing to compare
                # against in that case, so the check is skipped rather
                # than failing closed on absence.
                expected_size = manifest.get("size_compressed_bytes")
                if expected_size:
                    head = await _joined_blocking_call(
                        self._s3.head_object,
                        Bucket=self._bucket,
                        Key=staging_key,
                    )
                    actual_size = head["ContentLength"]
                    if actual_size != expected_size:
                        logger.error(
                            "Snapshot upload size mismatch for %s %s: s3=%s manifest=%s",
                            entity_type.rstrip("s"),
                            job_id,
                            actual_size,
                            expected_size,
                        )
                        # Canonical is untouched — nothing above this
                        # point ever wrote to it. `finally` below deletes
                        # the bad staging object.
                        return await record_failure(
                            "post-upload size mismatch "
                            f"(s3={actual_size} manifest={expected_size})"
                        )

                # The SSH read and staging upload are external awaits. Re-prove
                # the exact runtime immediately before the first durable
                # canonical/history publication.
                if (
                    publication_authority is not None
                    and not await publication_authority()
                ):
                    return await record_failure(None)

                # Promote (size-safe copy). Use the MANAGED `s3.copy` —
                # never `copy_object`: that's a single-part CopyObject API
                # call capped at 5 GB, and snapshots can reach
                # SNAPSHOT_MAX_SIZE_GB (default 10 GB). `.copy()` is
                # backed by boto3's TransferManager, which switches to a
                # multipart copy automatically above its threshold. The
                # staged bytes are already verified by this point, so
                # every write below only ever replaces its destination
                # with an equally-good object — S3 PUT/COPY is atomic at
                # the destination key, so a failure here (raised
                # exception) leaves whatever was already there, never a
                # half-written object.
                #
                # Order matters: history FIRST, canonical LAST. Canonical
                # is the object every reader (restore, verify_snapshot)
                # trusts, so it must be the last thing touched — a
                # failure anywhere in the history write (steps 1-2) then
                # leaves canonical entirely untouched (previous good
                # intact), instead of a half-promoted canonical whose tar
                # was already replaced but whose manifest wasn't. The
                # canonical tar+manifest pair still can't be updated as a
                # single atomic unit (separate S3 objects — no
                # cross-object transactions), so a failure between steps
                # 3 and 4 remains possible; that residual one-op gap is
                # fail-safe (verify_snapshot's deep hash catches a
                # tar/manifest mismatch) and recoverable from the
                # history/<ts>/ generation just written, or without one
                # (``keep_generation``) from the files, which its caller
                # still has.
                ts = (
                    _terminal_generation_name(terminal_generation)
                    if terminal_generation is not None
                    else ("container-" if history_only else "")
                    + self._history_generation_stamp(manifest, staging_uuid)
                )
                history_prefix = f"{prefix}/history/{ts}"
                copy_source = {"Bucket": self._bucket, "Key": staging_key}

                if keep_generation or history_only:
                    await _joined_blocking_call(
                        self._s3.copy,
                        copy_source,
                        self._bucket,
                        f"{history_prefix}/env.tar.zst",
                    )
                    await _joined_blocking_call(
                        self._s3.put_object,
                        Bucket=self._bucket,
                        Key=f"{history_prefix}/manifest.json",
                        Body=manifest_bytes,
                        ContentType="application/json",
                    )
                if not history_only:
                    canonical_replaced = True
                    await _joined_blocking_call(
                        self._s3.copy, copy_source, self._bucket, canonical_key
                    )
                    await _joined_blocking_call(
                        self._s3.put_object,
                        Bucket=self._bucket,
                        Key=f"{prefix}/manifest.json",
                        Body=manifest_bytes,
                        ContentType="application/json",
                    )
            finally:
                # Staging is single-use scaffolding: gone whether promote
                # succeeded or failed. On the failure path this also
                # completes the no-clobber guarantee — no `.staging-`
                # object is left behind masquerading as a real generation.
                await self._delete_staging_best_effort(staging_key)

            # Prune history to the newest SNAPSHOT_KEEP_GENERATIONS.
            # Best-effort: a prune hiccup must never undo an
            # already-durable promote — the new snapshot (canonical + its
            # own history generation) is safe regardless of whether old
            # generations get swept this round or the next.
            if terminal_generation is None and (keep_generation or history_only):
                try:
                    await self._prune_history(
                        prefix,
                        self._keep_generations(),
                        spare=await self._container_generation(job_id, entity_type)
                        if history_only
                        else None,
                    )
                except Exception:
                    logger.exception(
                        "History prune failed for %s %s (canonical + new "
                        "generation are unaffected)",
                        entity_type.rstrip("s"),
                        job_id,
                    )

            # Never project success onto the owner after its exact runtime
            # authority changed during S3 settlement.
            if publication_authority is not None and not await publication_authority():
                return await record_failure(None)

            if history_only:
                logger.info("Snapshot stored as %s", history_prefix)
                if report is not None:
                    report.generation = ts
                return True

            # Update entity context
            outcome = {
                "status": "available",
                "source_type": manifest.get("source_type", "vm"),
                "created_at": manifest.get(
                    "created_at", datetime.now(timezone.utc).isoformat()
                ),
                "size_compressed_bytes": manifest.get("size_compressed_bytes", 0),
                "phase_number": phase_number,
                "checksum_sha256": sha256,
            }
            if capture_token is None:
                await self._set_snapshot_context(
                    job_id, outcome, entity_type=entity_type
                )
            elif not await self._finish_capture(
                job_id,
                outcome,
                entity_type=entity_type,
                capture_token=capture_token,
                drop_keys=("error", "last_capture_error", "last_capture_failed_at"),
            ):
                logger.info(
                    "Snapshot of %s %s uploaded but not reported: its record "
                    "could not be written as this capture's",
                    entity_type.rstrip("s"),
                    job_id,
                )
                return False

            logger.info(
                "Snapshot uploaded: %s=%s phase=%s size=%s",
                entity_type.rstrip("s"),
                job_id,
                phase_number,
                manifest.get("size_compressed_bytes", "?"),
            )
            return True

        except Exception as e:
            logger.error(
                "Snapshot upload failed for %s %s: %s",
                entity_type.rstrip("s"),
                job_id,
                e,
            )
            return await record_failure(_failure_text(e))

    # =========================================================================
    # Content-addressed blobs (Phase 3, D7 — cited cloud-document snapshots)
    # =========================================================================

    def _object_exists(self, key: str) -> bool:
        """True if an object exists at ``key`` (synchronous, run in a thread)."""
        try:
            self._s3.head_object(Bucket=self._bucket, Key=key)
            return True
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            if code in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    async def save_blob(
        self,
        data: bytes,
        *,
        prefix: str = "citations",
        content_type: str = "application/octet-stream",
    ) -> Optional[str]:
        """Store raw bytes content-addressed under ``<prefix>/<sha[:2]>/<sha>``.

        Used to snapshot the original bytes of a cited cloud document so the
        citation has a durable "view the original" backup (the agent has no S3
        credentials, so it reaches this via an orchestrator endpoint). Returns
        the object key, or ``None`` when the store is unavailable or the write
        fails. Idempotent: identical bytes hash to the same key, and an existing
        object is not re-uploaded (a cheap HEAD precedes the PUT).
        """
        if not self._available or not data:
            return None
        sha = hashlib.sha256(data).hexdigest()
        key = f"{prefix}/{sha[:2]}/{sha}"
        try:
            if not await _joined_blocking_call(self._object_exists, key):
                await _joined_blocking_call(
                    self._s3.put_object,
                    Bucket=self._bucket,
                    Key=key,
                    Body=data,
                    ContentType=content_type or "application/octet-stream",
                )
            return key
        except Exception as e:
            logger.error("save_blob failed (key=%s): %s", key, e)
            return None

    async def put_blob(
        self,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> bool:
        """Store raw bytes at an explicit ``key``.

        Unlike ``save_blob`` (content-addressed, dedup-by-hash), callers pick
        the key — used by the job log archive, where the key encodes
        pod + timestamp and is stamped onto job/thread rows for retrieval.
        """
        if not self._available or not data:
            return False
        try:
            await _joined_blocking_call(
                self._s3.put_object,
                Bucket=self._bucket,
                Key=key,
                Body=data,
                ContentType=content_type or "application/octet-stream",
            )
            return True
        except Exception as e:
            logger.error("put_blob failed (key=%s): %s", key, e)
            return False

    async def get_blob(
        self,
        key: str,
        *,
        max_bytes: int = DEFAULT_BLOB_READ_MAX_BYTES,
        raise_unreachable: bool = False,
        store_check: bool = False,
    ) -> Optional[bytes]:
        """Fetch the raw bytes for a blob ``key``; ``None`` if missing/unavailable.

        With ``raise_unreachable`` a store that cannot be reached
        (:func:`snapshot_store_unreachable`) raises
        :class:`SnapshotStoreUnreachable` instead, and a refused read (any
        other error of the read but a missing object: access denied, no such
        bucket, a 5xx, missing credentials) raises that error as it is,
        unlogged: the caller says what it was. A missing object is still
        ``None``.

        With ``store_check`` the read runs on the store-check client
        (:meth:`_check_client`), which gives up after seconds. It needs
        ``raise_unreachable``, so that a time-out is never read as a missing
        object; without it, ``ValueError``.
        """
        _refuse_a_store_check_that_may_not_raise(store_check, raise_unreachable)
        if not self._available or not key:
            return None
        client = self._check_client() if store_check else self._s3
        try:
            resp = await _joined_blocking_call(
                client.get_object, Bucket=self._bucket, Key=key
            )
            body = resp["Body"]

            def _read() -> bytes:
                result = bytearray()
                try:
                    while True:
                        chunk = body.read(_BLOB_STREAM_CHUNK_BYTES)
                        if not chunk:
                            return bytes(result)
                        result.extend(chunk)
                        if len(result) > max_bytes:
                            raise ValueError("S3 object exceeds byte-read cap")
                finally:
                    close = getattr(body, "close", None)
                    if callable(close):
                        close()

            return await _joined_blocking_call(_read)
        except Exception as e:
            if raise_unreachable and snapshot_store_unreachable(e):
                raise SnapshotStoreUnreachable(
                    f"snapshot store unreachable reading {key}"
                ) from e
            if raise_unreachable and _store_refused_read(e):
                raise
            logger.debug("get_blob miss (key=%s): %s", key, e)
            return None

    async def upload_blob_file(self, key: str, local_path: str) -> bool:
        """Upload a local file to an arbitrary bucket key (staging tars).

        Unlike ``save_blob``, this targets an explicit ``key`` rather than a
        content-addressed one — callers (e.g. cloud_staging.stage) need a
        deterministic, overwritable location.
        """
        if not self._available:
            return False
        try:
            await _joined_blocking_call(
                self._s3.upload_file, local_path, self._bucket, key
            )
            return True
        except Exception as e:
            logger.error(f"S3 upload_blob_file failed for {key}: {e}")
            return False

    async def download_blob_file(
        self,
        key: str,
        local_path: str,
        *,
        max_bytes: int,
        raise_unreachable: bool = False,
        raise_refused: bool = False,
    ) -> bool:
        """Stream one S3 object to disk with a hard cap and owned cleanup.

        With ``raise_unreachable`` a store that cannot be reached
        (:func:`snapshot_store_unreachable`) raises
        :class:`SnapshotStoreUnreachable` instead of returning False; the
        partial file is removed either way. A cancelled download ends with its
        next megabyte: it does not go on to the end of a file that a slow store
        still sends.

        With ``raise_refused`` False means that the object is missing or too large.
        Everything else is raised: a read that the store refused, a disk of our own
        that is full.
        """

        if not self._available or not key or max_bytes <= 0:
            return False
        nobody_waits = threading.Event()

        def _download() -> bool:
            try:
                response = self._s3.get_object(Bucket=self._bucket, Key=key)
            except ClientError as exc:
                if raise_refused and _store_refused_read(exc):
                    raise
                return False
            body = response["Body"]
            total = 0
            try:
                with open(local_path, "wb") as output:
                    while not nobody_waits.is_set():
                        chunk = body.read(_BLOB_STREAM_CHUNK_BYTES)
                        if not chunk:
                            return True
                        total += len(chunk)
                        if total > max_bytes:
                            raise ValueError("S3 object exceeds download cap")
                        output.write(chunk)
                return False
            finally:
                close = getattr(body, "close", None)
                if callable(close):
                    close()

        download = asyncio.create_task(_joined_blocking_call(_download))
        try:
            try:
                return bool(await asyncio.shield(download))
            except asyncio.CancelledError:
                nobody_waits.set()
                with contextlib.suppress(BaseException):
                    await download
                raise
        except BaseException as exc:
            if not isinstance(exc, asyncio.CancelledError):
                logger.warning(
                    "S3 download failed for %s to %s: %s", key, local_path, exc
                )
            try:
                os.unlink(local_path)
            except FileNotFoundError:
                pass
            if isinstance(exc, asyncio.CancelledError):
                raise
            if raise_unreachable and snapshot_store_unreachable(exc):
                raise SnapshotStoreUnreachable(
                    f"snapshot store unreachable reading {key}"
                ) from exc
            if raise_refused and not isinstance(exc, ValueError):
                raise
            return False

    async def delete_blob(self, key: str) -> bool:
        """Delete the object at an arbitrary bucket ``key``."""
        if not self._available:
            return False
        try:
            await _joined_blocking_call(
                self._s3.delete_object, Bucket=self._bucket, Key=key
            )
            return True
        except Exception as e:
            logger.error(f"S3 delete_blob failed for {key}: {e}")
            return False

    async def store_accepts_writes(self, *, must_delete: bool = True) -> bool:
        """Whether the store accepts a write: one small object is put at
        :data:`STORE_WRITE_PROBE_KEY` and deleted again, both on the
        store-check client (:meth:`_check_client`), which gives up after
        seconds.

        False when the store is not available, and on any error of either
        call (a store that answers reads but refuses writes, one that cannot
        be reached or does not answer in time); a cancellation is raised.
        With ``must_delete=False`` a refused delete does not count: a job's
        last snapshot can be stored by a key that may not delete.
        Logs nothing: the caller says what it means.
        """
        if not self._available:
            return False
        client = self._check_client()
        try:
            await _joined_blocking_call(
                client.put_object,
                Bucket=self._bucket,
                Key=STORE_WRITE_PROBE_KEY,
                Body=b"srw",
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            return False
        try:
            await _joined_blocking_call(
                client.delete_object, Bucket=self._bucket, Key=STORE_WRITE_PROBE_KEY
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            return not must_delete
        return True

    async def capture_vm_snapshot(
        self,
        job_id: str,
        ssh_host: str,
        ssh_port: int,
        phase_number: Optional[int] = None,
        source_type: str = "vm",
        agent_config: str = "worker_base",
        entity_type: str = "jobs",
        work_marker: Optional[int] = None,
        expected_host_key_fingerprint: Optional[str] = None,
        strict_terminal: bool = False,
        terminal_generation: Optional[str] = None,
        terminal_created_at: Optional[str] = None,
        expected_runtime_incarnation: Optional[str] = None,
        capture_authority: Optional[SnapshotCaptureAuthority] = None,
        history_only: bool = False,
        keep_generation: bool = True,
        report: Optional[CaptureReport] = None,
    ) -> bool:
        """Capture a VM environment snapshot via SSH tar and upload to S3.

        SSHs into the VM, tars key directories with zstd compression,
        streams to a local temp file, then uploads to S3.

        Args:
            job_id: Job or thread UUID.
            ssh_host: VM SSH host.
            ssh_port: VM SSH port.
            phase_number: Current phase number (for per-phase storage).
            source_type: "vm" or "pod".
            agent_config: Agent config name for manifest.
            entity_type: S3 prefix namespace ("jobs" or "threads").
            history_only: Store it beside the entity's current snapshot, which
                is of something else. Nothing is written to its record.
            keep_generation: As in :meth:`upload_snapshot`.
            report: Filled in with what this capture did.

        Returns:
            True if capture + upload succeeded.
        """
        if not self._available:
            return False
        if capture_authority is not None and not await capture_authority():
            return False

        if terminal_generation is not None:
            try:
                _terminal_generation_name(terminal_generation)
            except ValueError as exc:
                logger.error("Terminal snapshot refused: %s", exc)
                return False
            if (
                not strict_terminal
                or source_type != "pod"
                or not isinstance(terminal_created_at, str)
                or not terminal_created_at
                or not isinstance(expected_runtime_incarnation, str)
                or not expected_runtime_incarnation
            ):
                logger.error(
                    "Command-keyed terminal snapshot refused without strict "
                    "runtime identity for %s %s",
                    entity_type.rstrip("s"),
                    job_id,
                )
                return False
            reconciled, _ = await self.reconcile_terminal_snapshot_generation(
                job_id,
                terminal_generation=terminal_generation,
                entity_type=entity_type,
                expected_runtime_incarnation=expected_runtime_incarnation,
                expected_host_key_fingerprint=expected_host_key_fingerprint,
                history_only=history_only,
            )
            if reconciled:
                if report is not None:
                    report.was_there_already = True
                return True

        if strict_terminal and not _valid_ssh_sha256_fingerprint(
            expected_host_key_fingerprint
        ):
            logger.error(
                "Strict terminal snapshot refused without an exact SSH host key "
                "fingerprint for %s %s",
                entity_type.rstrip("s"),
                job_id,
            )
            if not history_only and await _may_record_failure(
                capture_authority, entity_type=entity_type, entity_id=job_id
            ):
                await self._set_snapshot_context(
                    job_id,
                    {
                        "status": "capture_failed",
                        "error": "strict snapshot host identity is unavailable",
                    },
                    entity_type=entity_type,
                )
            return False

        from orchestrator.services.ssh_helpers import orchestrator_can_reach

        if not orchestrator_can_reach(ssh_host):
            # Tailnet target (VM workspace) — SSH from the orchestrator would
            # black-hole. Skip visibly instead of hanging on a doomed connect;
            # snapshots are not supported on the VM backend (see knowledge-base/knowledge/issues/
            # vm_ssh_readiness_probe_unroutable_from_orchestrator.md).
            logger.info(
                "Skipping snapshot capture for %s %s (%s:%d): orchestrator "
                "has no route to tailnet targets",
                entity_type,
                job_id,
                ssh_host,
                ssh_port,
            )
            if not history_only:
                await self._set_snapshot_context(
                    job_id,
                    {
                        "status": "capture_skipped",
                        "error": "unroutable tailnet target from orchestrator",
                    },
                    entity_type=entity_type,
                )
            return False

        if (
            entity_type == "jobs"
            and source_type == "vm"
            and not history_only
            and self._db is not None
        ):
            # This archive replaces the one before, which may be all that is left of
            # another disk.
            from orchestrator.services.vm_kept_disk import copy_is_being_made

            await copy_is_being_made(self._db, job_id, before_a_save=True)

        # Remembered before "capturing" overwrites it: a re-capture that
        # fails or stops hands an existing snapshot back rather than bury it
        # under an error or under a "capturing" nobody finishes.
        had_available_snapshot = await self._snapshot_is_available(job_id, entity_type)
        if capture_authority is not None and not await capture_authority():
            return False
        # Every outcome below is written under this capture's own token
        # (_finish_capture): only over its own "capturing", so a capture
        # that lost its authority hands its record back without writing over
        # the one that took over (a later capture replaces the token, a
        # delete or the retention sweep the status). Each exit that reports a
        # failure ends with a keyed _record_capture_failure; its text is the
        # failure while the capture holds its authority, CAPTURE_STOPPED_ERROR
        # once it does not (_may_record_failure). The start is for people
        # reading the database. A capture that crashes or is cancelled writes
        # nothing and leaves "capturing" until the next capture. A begin that
        # did not land stops the capture before the SSH read: its outcome
        # could not be written, and the store must not change under a record
        # that still names the earlier archive.
        capture_token = None if history_only else uuid.uuid4().hex

        async def record_failure(error: str) -> None:
            if report is not None:
                report.error = error
            if not history_only:
                await self._record_capture_failure(
                    job_id,
                    error,
                    entity_type=entity_type,
                    previously_available=had_available_snapshot,
                    capture_token=capture_token,
                )

        if not history_only and not await self._set_snapshot_context(
            job_id,
            {
                "status": "capturing",
                "capture_token": capture_token,
                "capture_started_at": datetime.now(timezone.utc).isoformat(),
            },
            entity_type=entity_type,
        ):
            logger.warning(
                "Snapshot of %s %s not started: its record could not be marked "
                "as capturing",
                entity_type.rstrip("s"),
                job_id,
            )
            return False

        tar_path = None
        known_hosts_path = None
        process: asyncio.subprocess.Process | None = None
        verify_process: asyncio.subprocess.Process | None = None
        stderr_task: asyncio.Task[bytes] | None = None
        verify_stderr_task: asyncio.Task[bytes] | None = None
        try:
            # Create temp file for the tarball
            tar_path = await _new_capture_file(_create_archive_file, job_id)

            # Directories to capture (exclude patterns handled by tar)
            include_dirs = [
                "/home/agent-host/",
                "/usr/local/",
            ]
            if source_type == "pod":
                include_dirs = list(POD_CAPTURE_DIRS)
            exclude_patterns = [
                # System/build caches
                "--exclude=/var/cache/*",
                "--exclude=/tmp/*",
                "--exclude=*.pyc",
                "--exclude=__pycache__",
                "--exclude=node_modules/.cache",
                "--exclude=.git/objects",
                # An ext4-formatted PVC mounts a root-owned 0700 ``lost+found``
                # at its volume root — which, for a session/job workspace, IS
                # ``/home/agent-host``. The capture tar runs as the unprivileged
                # ``agent-host`` SSH user and cannot open that directory, so
                # WITHOUT this exclude the whole ``tar`` exits rc>=2 and the C1b
                # accept gate (correctly) rejects the archive — breaking EVERY
                # PVC-backed capture, so idle-suspend can never complete.
                # ``lost+found`` is an fsck artifact, never workspace data.
                # Confirmed on the dev cluster:
                # ``tar: /home/agent-host/lost+found: Cannot open: Permission
                # denied`` was the sole cause of a real capture rc=2. See
                # knowledge-base/knowledge/features/workspace_durability_tiering.md §C1.
                "--exclude=*/lost+found",
                # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
                # Git. The S3 snapshot is the primary way a workspace is saved and
                # restored; this path stays until Git restore is reviewed again. See
                # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
                # Workspace content re-cloned/regenerated on restore
                "--exclude=*/repos/*",
                "--exclude=*/node_modules/*",
                *CREDENTIAL_EXCLUDE_PATTERNS,
            ]
            if strict_terminal:
                # This is the sole durable copy of an emptyDir workspace.
                # Retain Git objects and repository state; the cache and
                # lost+found exclusions remain safe.
                exclude_patterns = [
                    pattern
                    for pattern in exclude_patterns
                    if pattern not in {"--exclude=.git/objects", "--exclude=*/repos/*"}
                ]
            # Build SSH tar command. --xattrs/--acls so fuse-overlayfs opaque-dir
            # xattrs + whiteouts survive capture/restore (protected cloud mode,
            # design §11.3). The capture roots already EXCLUDE the merged overlay
            # mount (it lives at /cloud/merged, outside /home/agent-host) and
            # INCLUDE the upperdir at /home/agent-host/.overlay/upper.
            pipeline = (
                'tar --xattrs --xattrs-include="*" --acls -cf - '
                f"{' '.join(exclude_patterns)} {' '.join(include_dirs)} 2>/dev/null "
                "| zstd -1 -T0"
            )
            # A shell pipeline's exit code is only the LAST stage's (zstd) —
            # a failing/truncated tar upstream would be masked and a partial
            # archive accepted as good. bash -c makes PIPESTATUS available
            # (pipefail alone can't distinguish tar rc==1 from rc>=2) so both
            # stage codes collapse to one honest code: 0 = clean, 1 = tar
            # warned ("file changed as we read it" — routine on a live
            # workspace, NOT a failure), 2 = fatal (truncated tar or any
            # zstd failure). The -c body is single-quoted, so
            # --xattrs-include uses \"*\" (double quotes still block glob
            # expansion — tar still receives the literal '*'). The exclude/
            # include lists must never contain a single quote — the
            # command-shape test asserts this by counting quotes in the
            # final command.
            # PIPESTATUS must be snapshotted into an array in ONE command
            # before anything reads it: a bare assignment (e.g.
            # `__t=${PIPESTATUS[0]}`) is itself a simple command and
            # immediately resets PIPESTATUS to its own exit status, so a
            # second assignment reading PIPESTATUS[1] would see it already
            # clobbered (silently re-masking every zstd failure). Capturing
            # `"${PIPESTATUS[@]}"` into `__ps` first avoids that.
            if strict_terminal:
                tar_cmd = _snapshot_tar_pipeline(include_dirs, strict_terminal=True)
                if source_type == "pod":
                    # A strict capture keeps repos/, where a token-in-URL
                    # clone holds its token in .git/config: strip it first.
                    # Three captures reach here without the job quiesce: a
                    # Session's End, on both lanes, a Session's idle release
                    # and, with completion commands on (S36), the end of a job
                    # without a volume. Every other end of a job and its idle
                    # release ran it, and this strip finds nothing. A failed
                    # strip exits before tar starts, and the capture fails as
                    # for a failed archive.
                    tar_cmd = (
                        f"{strip_checkout_tokens_command()} "
                        f"|| exit {CHECKOUT_TOKEN_STRIP_FAILED_STATUS}; {tar_cmd}"
                    )
            else:
                tar_cmd = (
                    "bash -c '" + pipeline + "; "
                    '__ps=("${PIPESTATUS[@]}"); __t=${__ps[0]}; __z=${__ps[1]}; '
                    'if [ "$__z" -ne 0 ] || [ "$__t" -ge 2 ]; then exit 2; '
                    'elif [ "$__t" -eq 1 ]; then exit 1; else exit 0; fi\''
                )
            key_path = resolve_ssh_key_path()
            if not key_path:
                logger.warning(
                    "No SSH key available for snapshot capture (%s %s)",
                    entity_type.rstrip("s"),
                    job_id,
                )
            host_key_options = [
                "-o",
                "StrictHostKeyChecking=no",
                "-o",
                "UserKnownHostsFile=/dev/null",
            ]
            if expected_host_key_fingerprint is not None:
                known_hosts_path = await _pinned_known_hosts(
                    ssh_host, ssh_port, expected_host_key_fingerprint
                )
                host_key_options = [
                    "-o",
                    "StrictHostKeyChecking=yes",
                    "-o",
                    f"UserKnownHostsFile={known_hosts_path}",
                ]
            ssh_cmd = _workspace_ssh_command(
                key_path=key_path,
                host_key_options=host_key_options,
                ssh_host=ssh_host,
                ssh_port=ssh_port,
                remote_command=tar_cmd,
            )

            # Run SSH tar → local file
            max_size = _snapshot_archive_max_bytes()
            if capture_authority is not None and not await capture_authority():
                await record_failure(CAPTURE_STOPPED_ERROR)
                return False
            process = await create_owned_subprocess_exec(
                *ssh_cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stderr_task = asyncio.create_task(_read_stream_tail(process.stderr))
            capture_timeout_s = snapshot_limit_seconds(
                "STATELESS_TERMINAL_SNAPSHOT_TIMEOUT_S"
                if strict_terminal
                else "SNAPSHOT_CAPTURE_TIMEOUT_S"
            )
            capture_deadline = asyncio.get_running_loop().time() + capture_timeout_s

            total_bytes = 0
            # The archive file is opened, written, flushed and closed in
            # worker threads. It is opened without truncating: on ext4 the
            # close of a file that was truncated on open starts the writeback
            # of its pages in the closing thread.
            f = await _open_capture_file(tar_path)
            try:
                while True:
                    read = process.stdout.read(1024 * 1024)  # 1 MB chunks
                    remaining = capture_deadline - asyncio.get_running_loop().time()
                    if remaining <= 0:
                        raise asyncio.TimeoutError
                    chunk = await asyncio.wait_for(read, timeout=remaining)
                    if not chunk:
                        break
                    total_bytes += len(chunk)
                    if total_bytes > max_size:
                        logger.warning(
                            "Snapshot too large for %s %s (>%s GB), aborting",
                            entity_type.rstrip("s"),
                            job_id,
                            os.environ.get("SNAPSHOT_MAX_SIZE_GB", "10"),
                        )
                        stopped = not await _may_record_failure(
                            capture_authority,
                            entity_type=entity_type,
                            entity_id=job_id,
                        )
                        if report is not None and not stopped:
                            report.over_limit_bytes = max_size
                        await record_failure(
                            CAPTURE_STOPPED_ERROR
                            if stopped
                            else "Snapshot exceeds size limit"
                        )
                        return False
                    # In a worker thread: a write to a busy disk can block for
                    # seconds, and on the event loop that would stop every
                    # request, the health probe included. A cancellation is
                    # let through only once the write has returned, so the
                    # file is never closed or removed under it.
                    await _joined_blocking_call(f.write, chunk)
                await _joined_blocking_call(f.flush)
            finally:
                await _joined_blocking_call(f.close)

            remaining = capture_deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise asyncio.TimeoutError
            await asyncio.wait_for(process.wait(), timeout=remaining)
            remaining = capture_deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise asyncio.TimeoutError
            stderr_tail = await asyncio.wait_for(stderr_task, timeout=remaining)

            # Honest accept gate: tar rc==1 ("file changed as we read it") is
            # a routine warning on a live workspace, not a failure, though the
            # archive may not match the files that changed — only
            # rc>=2 (fatal tar error or any zstd failure, per the PIPESTATUS
            # discrimination above) or a totally empty stream mean the
            # archive is not trustworthy.
            if (
                (strict_terminal and process.returncode != 0)
                or (not strict_terminal and process.returncode >= 2)
                or total_bytes == 0
            ):
                stderr = stderr_tail.decode(errors="replace")
                failure = f"SSH tar/zstd failed (rc={process.returncode})"
                if (
                    strict_terminal
                    and source_type == "pod"
                    and process.returncode == CHECKOUT_TOKEN_STRIP_FAILED_STATUS
                ):
                    failure = (
                        "Repository token strip failed "
                        f"(rc={CHECKOUT_TOKEN_STRIP_FAILED_STATUS}): the Git "
                        "configuration of a clone under workspace/repos could "
                        "not be read or rewritten"
                    )
                logger.error(
                    "Snapshot capture failed for %s %s (rc=%d, bytes=%d): %s: %s",
                    entity_type.rstrip("s"),
                    job_id,
                    process.returncode,
                    total_bytes,
                    failure,
                    stderr[:500],
                )
                # Strict mode only: tar's and zstd's own lines, never ssh's.
                tool_text = _tool_error_lines(stderr_tail) if strict_terminal else ""
                if tool_text:
                    failure = f"{failure}: {tool_text}"
                stopped = not await _may_record_failure(
                    capture_authority, entity_type=entity_type, entity_id=job_id
                )
                await record_failure(CAPTURE_STOPPED_ERROR if stopped else failure)
                return False
            if strict_terminal:
                if total_bytes == 0:
                    raise RuntimeError("terminal snapshot archive is empty")
                verify_process = await create_owned_subprocess_exec(
                    "bash",
                    "-o",
                    "pipefail",
                    "-c",
                    f"zstd -t -- {shlex.quote(tar_path)} >/dev/null && "
                    f"zstd -dc -- {shlex.quote(tar_path)} | tar -tf - >/dev/null",
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.PIPE,
                )
                verify_stderr_task = asyncio.create_task(
                    _read_stream_tail(verify_process.stderr)
                )
                # What the reading left of the limit; a short limit was never
                # one for the check.
                await asyncio.wait_for(
                    verify_process.wait(),
                    timeout=max(
                        120.0, capture_deadline - asyncio.get_running_loop().time()
                    ),
                )
                verify_stderr = await verify_stderr_task
                if verify_process.returncode != 0:
                    raise RuntimeError(
                        "terminal snapshot archive validation failed: "
                        + verify_stderr.decode(errors="replace")[:300]
                    )
            elif process.returncode == 1:
                logger.warning(
                    "Snapshot capture for %s %s: tar reported files changed "
                    "during read (rc=1), accepting the archive; a changed "
                    "file may be stored half old, half new",
                    entity_type.rstrip("s"),
                    job_id,
                )

            # Collect package manifests via SSH
            env_info = (
                {}
                if strict_terminal
                else await self._collect_environment_info(
                    ssh_host,
                    ssh_port,
                    known_hosts_path=known_hosts_path,
                    capture_authority=capture_authority,
                )
            )

            # Build manifest
            manifest: dict[str, Any] = {
                "version": 1,
                "job_id": job_id,
                "source_type": source_type,
                "created_at": (
                    terminal_created_at
                    if terminal_generation is not None
                    else datetime.now(timezone.utc).isoformat()
                ),
                "agent_config": agent_config,
                "compression": "zstd",
                "size_compressed_bytes": total_bytes,
                "capture_method": "ssh_tar",
                "captured_paths": include_dirs,
                "environment": env_info,
                "restore": {
                    "min_cpu": 2,
                    "min_memory": "4Gi",
                    "disk_size": "20G",
                    "estimated_boot_seconds": 25,
                },
            }

            if phase_number is not None:
                manifest["phase_number"] = phase_number
            if strict_terminal:
                manifest["strict_terminal"] = True
                manifest["sha256_compressed"] = await _joined_blocking_call(
                    _sha256_file, tar_path
                )
            if terminal_generation is not None:
                manifest.update(
                    {
                        "terminal_generation": terminal_generation,
                        "runtime_incarnation": expected_runtime_incarnation,
                        "ssh_host_key_fingerprint": expected_host_key_fingerprint,
                    }
                )

            # Upload to S3
            uploaded = await self.upload_snapshot(
                job_id=job_id,
                tar_path=tar_path,
                manifest=manifest,
                phase_number=phase_number,
                entity_type=entity_type,
                terminal_generation=terminal_generation,
                publication_authority=capture_authority,
                capture_token=capture_token,
                previously_available=had_available_snapshot,
                **({"history_only": True} if history_only else {}),
                **({} if keep_generation else {"keep_generation": False}),
                **({} if report is None else {"report": report}),
            )
            # Record the work-marker (turn count at capture) into the workspace
            # context so the lifecycle reaper's is_dirty can tell whether new
            # work has happened since this snapshot. Written under
            # workspace_container — the same key is_dirty reads.
            if uploaded and work_marker is not None and self._db is not None:
                marker = {"last_snapshot_turns": work_marker}
                try:
                    if entity_type == "threads":
                        await self._db.merge_thread_workspace_context(job_id, marker)
                    else:
                        await self._db.merge_workspace_container_context(job_id, marker)
                except Exception:
                    logger.exception("Failed to stamp work-marker for %s", job_id)
            return uploaded

        except Exception as e:
            logger.error(
                "Snapshot capture failed for %s %s: %s",
                entity_type.rstrip("s"),
                job_id,
                e,
                exc_info=True,
            )
            stopped = not await _may_record_failure(
                capture_authority, entity_type=entity_type, entity_id=job_id
            )
            await record_failure(CAPTURE_STOPPED_ERROR if stopped else _failure_text(e))
            return False
        finally:

            async def _cleanup_processes() -> None:
                # Readers stay active until their producers are terminal so a
                # full pipe cannot deadlock cleanup. Reap every started child
                # before the lifecycle owner can release its authority lock.
                for child in (process, verify_process):
                    if child is not None and child.returncode is None:
                        await stop_and_reap(child)
                tasks = tuple(
                    task
                    for task in (stderr_task, verify_stderr_task)
                    if task is not None and not task.done()
                )
                for task in tasks:
                    task.cancel()
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)

            try:
                await joined_async_call(_cleanup_processes())
            finally:
                # Remove the temp files after the children are reaped, also
                # when a second cancellation ended the reaping, and in one
                # worker call so that neither file is left behind.
                await _joined_blocking_call(_remove_files, (tar_path, known_hosts_path))

    async def measure_strict_home(
        self,
        ssh_host: str,
        ssh_port: int,
        *,
        expected_host_key_fingerprint: Optional[str],
        timeout_s: float = 60.0,
    ) -> HomeMeasurement | None:
        """The uncompressed size of what a strict capture of this Pod would
        archive and the first entry it could not read, or None when it could
        not be measured.

        Read-only: ``du`` and ``find`` (:func:`snapshot_home_size_command`)
        over the strict capture's own channel, with its key, its connection
        options and its pinned host key (a measurement without an exact
        expected fingerprint is not made). Bounded by ``timeout_s`` in all,
        and in the Pod by its own ``timeout``. Any failure, a timeout
        included, answers None: a caller must not read it as "too large" or
        "unreadable".
        """
        if not _valid_ssh_sha256_fingerprint(expected_host_key_fingerprint):
            return None
        from orchestrator.services.ssh_helpers import orchestrator_can_reach

        if not orchestrator_can_reach(ssh_host):
            return None
        known_hosts_path: str | None = None
        process: asyncio.subprocess.Process | None = None
        try:
            async with asyncio.timeout(timeout_s):
                known_hosts_path = await _pinned_known_hosts(
                    ssh_host, ssh_port, str(expected_host_key_fingerprint)
                )
                process = await create_owned_subprocess_exec(
                    *_workspace_ssh_command(
                        key_path=resolve_ssh_key_path(),
                        host_key_options=[
                            "-o",
                            "StrictHostKeyChecking=yes",
                            "-o",
                            f"UserKnownHostsFile={known_hosts_path}",
                        ],
                        ssh_host=ssh_host,
                        ssh_port=ssh_port,
                        remote_command=snapshot_home_size_command(),
                    ),
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, _ = await communicate_bounded(
                    process,
                    timeout=timeout_s,
                    stdout_limit=64 * 1024,
                    stderr_limit=64 * 1024,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.info(
                "Workspace at %s:%d could not be measured: %s",
                ssh_host,
                ssh_port,
                type(exc).__name__,
            )
            return None
        finally:
            if process is not None and process.returncode is None:
                await joined_async_call(stop_and_reap(process))
            if known_hosts_path:
                try:
                    os.unlink(known_hosts_path)
                except OSError:
                    pass
        # The status is find's: 0, or 1 when the walk met an error (an entry
        # that vanished, for one; du's total is then a lower bound); 124 is
        # the Pod's timeout, and anything else is ssh's or a shell's failure.
        if process.returncode not in (0, 1):
            return None
        return parse_home_measurement(stdout)

    async def _collect_environment_info(
        self,
        ssh_host: str,
        ssh_port: int,
        *,
        known_hosts_path: str | None = None,
        capture_authority: Optional[SnapshotCaptureAuthority] = None,
    ) -> dict[str, Any]:
        """Collect package manifests from the VM via SSH.

        Returns a dict suitable for the manifest's ``environment`` key.
        Non-fatal: returns partial info on failure.
        """
        info: dict[str, Any] = {}

        commands = {
            "pip_freeze": "pip freeze 2>/dev/null",
            "node_version": "node --version 2>/dev/null",
            "python_version": "python3 --version 2>/dev/null | awk '{print $2}'",
        }

        key_path = resolve_ssh_key_path()
        host_key_options = (
            [
                "-o",
                "StrictHostKeyChecking=yes",
                "-o",
                f"UserKnownHostsFile={known_hosts_path}",
            ]
            if known_hosts_path
            else [
                "-o",
                "StrictHostKeyChecking=no",
                "-o",
                "UserKnownHostsFile=/dev/null",
            ]
        )
        for key, cmd in commands.items():
            proc: asyncio.subprocess.Process | None = None
            try:
                # The package probes are separate SSH connections after the
                # archive stream. Re-prove the same durable VM claim before
                # each one; a post-publication check alone would still permit
                # reading a same-address successor into the local manifest.
                if capture_authority is not None and not await capture_authority():
                    return info
                proc = await create_owned_subprocess_exec(
                    "ssh",
                    *(["-i", key_path] if key_path else []),
                    *host_key_options,
                    "-o",
                    "ConnectTimeout=5",
                    "-p",
                    str(ssh_port),
                    f"agent-host@{ssh_host}",
                    cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, _ = await communicate_bounded(
                    proc,
                    timeout=15,
                    stdout_limit=8 * 1024 * 1024,
                    stderr_limit=64 * 1024,
                )
                output = stdout.decode(errors="replace").strip()
                if output:
                    if key == "pip_freeze":
                        info[key] = output.splitlines()
                    else:
                        info[key] = output
            except Exception:
                pass
            finally:
                if proc is not None and proc.returncode is None:
                    await joined_async_call(stop_and_reap(proc))

        return info

    # =========================================================================
    # Download / Retrieve
    # =========================================================================

    async def get_manifest(
        self,
        job_id: str,
        phase_number: Optional[int] = None,
        entity_type: str = "jobs",
        *,
        raise_unreachable: bool = False,
        store_check: bool = False,
    ) -> Optional[dict[str, Any]]:
        """Retrieve the manifest for a snapshot.

        Args:
            job_id: Job or thread UUID.
            phase_number: If set, get the phase-specific manifest.
            entity_type: S3 prefix namespace ("jobs" or "threads").
            raise_unreachable: A store that cannot be reached raises
                :class:`SnapshotStoreUnreachable` instead of giving None,
                and a refused read (any other error of the read but a
                missing object) raises that error as it is, unlogged: a
                refused read is not an answer (ruling W4-25). A missing
                manifest is still None.
            store_check: The idle release's store check: the read runs on
                the store-check client, which gives up after seconds. Needs
                ``raise_unreachable``; without it, ``ValueError``.

        Returns:
            Parsed manifest dict, or None if not found.
        """
        # Before the try below, which reads a ValueError as a bad manifest.
        _refuse_a_store_check_that_may_not_raise(store_check, raise_unreachable)
        if not self._available:
            return None

        if phase_number is not None:
            key = f"{entity_type}/{job_id}/phases/phase_{phase_number}/manifest.json"
        else:
            key = f"{entity_type}/{job_id}/manifest.json"

        try:
            body = await self.get_blob(
                key,
                max_bytes=MAX_SNAPSHOT_MANIFEST_BYTES,
                raise_unreachable=raise_unreachable,
                store_check=store_check,
            )
            if body is None:
                return None
            parsed = json.loads(body)
            return parsed if isinstance(parsed, dict) else None
        except ClientError as e:
            if _snapshot_object_missing(e):
                return None
            if raise_unreachable:
                raise
            logger.error("Failed to get manifest for job %s: %s", job_id, e)
            return None
        except (TypeError, ValueError):
            logger.warning("Snapshot manifest is malformed for %s", job_id)
            return None

    async def terminal_snapshot_is_stored(
        self, owner_id: str, *, entity_type: str, terminal_generation: str
    ) -> bool:
        """Whether the store has the manifest of exactly this terminal snapshot,
        the last object of its history pair. One small request on the
        store-check client, no proof that the archive is good. A store that is
        not configured has none; one that gives no answer raises."""
        name = _terminal_generation_name(terminal_generation)
        key = f"{entity_type}/{owner_id}/history/{name}/manifest.json"
        return await self._ask_for_object(key) is not None

    async def snapshot_is_stored(
        self,
        owner_id: str,
        *,
        size: int | None,
        entity_type: str = "jobs",
        generation: str | None = None,
    ) -> bool:
        """Whether the store has the current snapshot, or the one named
        ``generation`` under ``history/``: its manifest and its archive, this
        with ``size`` bytes if that is known. Two small requests on the
        store-check client, no proof that the archive is good. A store that
        is not configured has none; one that gives no answer raises."""
        prefix = f"{entity_type}/{owner_id}"
        if generation is not None:
            prefix = f"{prefix}/history/{generation}"
        archive = await self._ask_for_object(f"{prefix}/env.tar.zst")
        return (
            archive is not None
            and (not size or archive.get("ContentLength") == size)
            and await self._ask_for_object(f"{prefix}/manifest.json") is not None
        )

    async def _ask_for_object(self, key: str) -> dict[str, Any] | None:
        """The head of one object, or None when the store does not have it."""
        if self.needs_reprobe:
            raise SnapshotStoreUnreachable("the store has not answered its probe")
        if not self._available:
            return None
        try:
            return await _joined_blocking_call(
                self._check_client().head_object, Bucket=self._bucket, Key=key
            )
        except ClientError as exc:
            if _snapshot_object_missing(exc):
                return None
            raise

    async def find_terminal_snapshot_generation(
        self,
        job_id: str,
        *,
        terminal_generation: str,
        entity_type: str = "jobs",
        expected_runtime_incarnation: str,
        expected_host_key_fingerprint: object,
    ) -> tuple[bytes | None, str]:
        """The manifest of one command-keyed strict snapshot, and how it stands.

        For a request that a person waits for: nothing of the archive is read.
        The manifest is written after the archive. It must name the exact
        completion command/runtime/SSH key, and the archive must have its size.
        That proves which archive it is, not that its bytes are whole: whoever
        unpacks it proves that (:meth:`reconcile_terminal_snapshot_generation`).
        """

        if not self._available:
            return None, "unavailable"
        try:
            generation_name = _terminal_generation_name(terminal_generation)
        except ValueError:
            return None, "invalid generation"
        if (
            not isinstance(expected_runtime_incarnation, str)
            or not expected_runtime_incarnation
            or not _valid_ssh_sha256_fingerprint(expected_host_key_fingerprint)
        ):
            return None, "invalid runtime identity"

        prefix = f"{entity_type}/{job_id}"
        history_prefix = f"{prefix}/history/{generation_name}"
        archive_key = f"{history_prefix}/env.tar.zst"
        manifest_key = f"{history_prefix}/manifest.json"

        archive_head: dict[str, Any] | None = None
        manifest_bytes: bytes | None = None
        try:
            archive_head = await _joined_blocking_call(
                self._s3.head_object, Bucket=self._bucket, Key=archive_key
            )
        except ClientError as exc:
            if not _snapshot_object_missing(exc):
                return None, f"probe error: {exc}"
        except Exception as exc:
            return None, f"probe error: {exc}"
        try:
            manifest_bytes = await self.get_blob(
                manifest_key, max_bytes=MAX_SNAPSHOT_MANIFEST_BYTES
            )
        except ClientError as exc:
            if not _snapshot_object_missing(exc):
                return None, f"probe error: {exc}"
        except Exception as exc:
            return None, f"probe error: {exc}"

        if archive_head is None and manifest_bytes is None:
            return None, "missing"
        if archive_head is None or manifest_bytes is None:
            return None, "partial"
        try:
            manifest = json.loads(manifest_bytes)
        except (TypeError, ValueError):
            return None, "partial: malformed manifest"
        if not isinstance(manifest, dict):
            return None, "partial: malformed manifest"

        digest = manifest.get("sha256_compressed")
        checksum = manifest.get("checksum_sha256")
        size = manifest.get("size_compressed_bytes")
        if (
            manifest.get("strict_terminal") is not True
            or manifest.get("terminal_generation") != terminal_generation
            or manifest.get("runtime_incarnation") != expected_runtime_incarnation
            or manifest.get("ssh_host_key_fingerprint") != expected_host_key_fingerprint
            or not isinstance(digest, str)
            or len(digest) != 64
            or any(char not in "0123456789abcdef" for char in digest)
            or checksum != digest
            or isinstance(size, bool)
            or not isinstance(size, int)
            or size <= 0
            or size > _snapshot_archive_max_bytes()
            or archive_head.get("ContentLength") != size
        ):
            return None, "partial: identity or integrity metadata mismatch"
        return manifest_bytes, "complete"

    async def reconcile_terminal_snapshot_generation(
        self,
        job_id: str,
        *,
        terminal_generation: str,
        entity_type: str = "jobs",
        expected_runtime_incarnation: str,
        expected_host_key_fingerprint: object,
        history_only: bool = False,
    ) -> tuple[bool, str]:
        """Prove one command-keyed strict snapshot and repair its canonical alias.

        The history pair is the durable idempotency record.  Both objects must
        exist, the manifest must name the exact completion command/runtime/SSH
        key, and the archived bytes must match its digest.  A one-object crash
        residue is reported as ``partial`` so the finalizer retries capture; a
        complete pair is safely copied over the ordinary canonical read keys,
        unless it is ``history_only``.
        """

        manifest_bytes, answer = await self.find_terminal_snapshot_generation(
            job_id,
            terminal_generation=terminal_generation,
            entity_type=entity_type,
            expected_runtime_incarnation=expected_runtime_incarnation,
            expected_host_key_fingerprint=expected_host_key_fingerprint,
        )
        if manifest_bytes is None:
            return False, answer
        manifest = json.loads(manifest_bytes)
        digest = manifest["sha256_compressed"]
        prefix = f"{entity_type}/{job_id}"
        archive_key = (
            f"{prefix}/history/{_terminal_generation_name(terminal_generation)}"
            "/env.tar.zst"
        )
        try:
            observed_digest = await _joined_blocking_call(
                self._streaming_sha256_from_s3, archive_key
            )
        except Exception as exc:
            return False, f"probe error: {exc}"
        if observed_digest != digest:
            return False, "partial: sha256 mismatch"
        if history_only:
            return True, "complete"

        # History is authoritative.  Repair a crash between history promotion
        # and the two ordinary canonical writes before teardown is authorized.
        try:
            await _joined_blocking_call(
                self._s3.copy,
                {"Bucket": self._bucket, "Key": archive_key},
                self._bucket,
                f"{prefix}/env.tar.zst",
            )
            await _joined_blocking_call(
                self._s3.put_object,
                Bucket=self._bucket,
                Key=f"{prefix}/manifest.json",
                Body=manifest_bytes,
                ContentType="application/json",
            )
        except Exception as exc:
            return False, f"canonical repair error: {exc}"
        await self._set_snapshot_context(
            job_id,
            {
                "status": "available",
                "source_type": "pod",
                "created_at": manifest.get("created_at"),
                "size_compressed_bytes": manifest["size_compressed_bytes"],
                "phase_number": None,
                "checksum_sha256": digest,
            },
            entity_type=entity_type,
        )
        return True, "complete"

    async def download_snapshot(
        self,
        job_id: str,
        dest_path: str,
        phase_number: Optional[int] = None,
        entity_type: str = "jobs",
        require_strict_terminal: bool = False,
        *,
        raise_unreachable: bool = False,
        raise_refused: bool = False,
    ) -> bool:
        """Download a snapshot tarball from S3.

        Args:
            job_id: Job or thread UUID.
            dest_path: Local path to write the tarball.
            phase_number: If set, download the phase-specific snapshot.
            entity_type: S3 prefix namespace ("jobs" or "threads").
            raise_unreachable: A store that cannot be reached, for the
                manifest or the archive, raises
                :class:`SnapshotStoreUnreachable` instead of giving False.
            raise_refused: False is only given for an archive that is missing or
                broken; any other error is raised as it is. Needs
                ``raise_unreachable``. The restore of a job does not ask for it:
                it counts a refused read as a failed try (ruling W4-27).

        Returns:
            True if download succeeded.
        """
        if not self._available:
            return False

        if phase_number is not None:
            key = f"{entity_type}/{job_id}/phases/phase_{phase_number}/env.tar.zst"
        else:
            key = f"{entity_type}/{job_id}/env.tar.zst"

        succeeded = False
        try:
            manifest = await self.get_manifest(
                job_id,
                phase_number=phase_number,
                entity_type=entity_type,
                raise_unreachable=raise_unreachable,
            )
            archive_cap = _snapshot_archive_max_bytes()
            expected_size = (
                manifest.get("size_compressed_bytes")
                if isinstance(manifest, dict)
                else None
            )
            if expected_size is not None and (
                isinstance(expected_size, bool)
                or not isinstance(expected_size, int)
                or not 0 < expected_size <= archive_cap
            ):
                logger.error(
                    "Snapshot size metadata is invalid for %s %s",
                    entity_type.rstrip("s"),
                    job_id,
                )
                return False
            if not await self.download_blob_file(
                key,
                dest_path,
                max_bytes=archive_cap,
                raise_unreachable=raise_unreachable,
                raise_refused=raise_refused,
            ):
                return False
            actual_size = await _joined_blocking_call(os.path.getsize, dest_path)
            if expected_size is not None and actual_size != expected_size:
                logger.error(
                    "Snapshot size mismatch for %s %s",
                    entity_type.rstrip("s"),
                    job_id,
                )
                return False
            manifest_is_strict = bool(
                isinstance(manifest, dict) and manifest.get("strict_terminal") is True
            )
            if require_strict_terminal and not manifest_is_strict:
                logger.error(
                    "Strict terminal snapshot manifest missing for %s %s",
                    entity_type.rstrip("s"),
                    job_id,
                )
                return False
            expected_digest = (
                manifest.get("sha256_compressed") if manifest_is_strict else None
            )
            if require_strict_terminal and (
                not isinstance(expected_digest, str)
                or len(expected_digest) != 64
                or any(c not in "0123456789abcdef" for c in expected_digest)
            ):
                logger.error(
                    "Strict terminal snapshot checksum is missing or malformed for %s %s",
                    entity_type.rstrip("s"),
                    job_id,
                )
                return False
            if expected_digest is not None:
                if (
                    not isinstance(expected_digest, str)
                    or len(expected_digest) != 64
                    or await _joined_blocking_call(_sha256_file, dest_path)
                    != expected_digest
                ):
                    logger.error(
                        "Strict snapshot checksum mismatch for %s %s",
                        entity_type.rstrip("s"),
                        job_id,
                    )
                    return False
            succeeded = True
            return True
        except ClientError as e:
            if raise_refused:
                raise
            logger.error("Failed to download snapshot for job %s: %s", job_id, e)
            return False
        finally:
            if not succeeded:
                try:
                    os.unlink(dest_path)
                except FileNotFoundError:
                    pass

    async def list_phase_snapshots(self, job_id: str) -> list[dict[str, Any]]:
        """List all phase snapshots for a job.

        Returns:
            List of manifest dicts, sorted by phase number.
        """
        if not self._available:
            return []

        prefix = f"jobs/{job_id}/phases/"
        manifests = []

        try:
            paginator = self._s3.get_paginator("list_objects_v2")
            pages = paginator.paginate(Bucket=self._bucket, Prefix=prefix)

            for page in await _joined_blocking_call(lambda: list(pages)):
                for obj in page.get("Contents", []):
                    if obj["Key"].endswith("manifest.json"):
                        try:
                            manifest = await self.get_manifest(
                                job_id,
                                phase_number=int(
                                    obj["Key"].split("/phase_")[1].split("/")[0]
                                ),
                            )
                            if manifest:
                                manifests.append(manifest)
                        except (ValueError, IndexError):
                            pass

        except ClientError as e:
            logger.error("Failed to list phase snapshots for job %s: %s", job_id, e)

        return sorted(manifests, key=lambda m: m.get("phase_number", 0))

    # =========================================================================
    # Verify (C2 — reclaim gate)
    # =========================================================================

    async def verify_snapshot(
        self,
        job_id: str,
        *,
        entity_type: str = "jobs",
        deep: Optional[bool] = None,
        expected_checksum_sha256: Optional[str] = None,
    ) -> tuple[bool, str]:
        """Confirm a snapshot is durably and correctly stored in S3.

        The single gate a later task (C4) calls before the irreversible
        ``delete_workspace_pvc`` — FAIL-SAFE by design: anything
        unverifiable (no manifest, missing object, size mismatch, deep
        verify with no stored checksum, hash mismatch) returns
        ``(False, reason)``; only an all-good result returns
        ``(True, "ok")``. A buggy ``True`` here would let a caller destroy
        the only remaining copy of unrecoverable data.

        Two checks:
          - size (always, cheap): ``HeadObject`` content-length vs.
            ``manifest.size_compressed_bytes`` (skipped if the manifest
            doesn't carry a size).
          - hash (when ``deep``, default from ``SNAPSHOT_VERIFY_DEEP``): a
            streamed re-hash of the S3 object compared against
            ``manifest.checksum_sha256`` — this is the only integrity
            oracle. Never compare the object's ``ETag``: these archives are
            multipart-uploaded, so the ETag is
            ``md5(concat(part-md5s))-N``, not the object's hash.

        Args:
            job_id: Job or thread UUID.
            entity_type: S3 prefix namespace ("jobs" or "threads").
            deep: Force the hash re-check on/off. ``None`` (default) reads
                ``SNAPSHOT_VERIFY_DEEP`` (default ``"true"``).
            expected_checksum_sha256: The checksum the caller is about to
                record for this snapshot. When given, a manifest that names
                no checksum or another one is refused (``"checksum
                mismatch"``) before the object is read, so a ``True`` is
                about the archive with that checksum. ``None`` (default)
                checks only the archive against its own manifest.

        Returns:
            ``(ok, reason)`` — ``reason`` is always a short human-readable
            string, e.g. ``"ok"``, ``"no manifest"``, ``"object missing"``.

        Never raises: this is the gate a caller uses to authorize an
        irreversible PVC delete, so it must own every failure itself
        (manifest lookup errors, and any S3/network error during the deep
        re-hash — e.g. a TOCTOU delete between the HEAD and the GET, or a
        transient 5xx/timeout/reset) rather than let it escape to a
        possibly-unguarded caller. Any such exception is treated as
        unverifiable, same as every other failure branch here.
        """
        if not self._available:
            return False, "s3 unavailable"

        try:
            manifest = await self.get_manifest(job_id, entity_type=entity_type)
        except Exception as e:
            return False, f"verify error: {e}"
        if not manifest:
            return False, "no manifest"

        want_sha = manifest.get("checksum_sha256")
        if expected_checksum_sha256 is not None:
            if not want_sha:
                return False, "checksum mismatch (no checksum in manifest)"
            if want_sha != expected_checksum_sha256:
                return False, "checksum mismatch (manifest names another checksum)"
        want_size = manifest.get("size_compressed_bytes")
        key = f"{entity_type}/{job_id}/env.tar.zst"

        try:
            head = await _joined_blocking_call(
                self._s3.head_object, Bucket=self._bucket, Key=key
            )
        except ClientError:
            return False, "object missing"
        except Exception as e:
            # ClientError only covers service-error responses (NoSuchKey/
            # 404/5xx) — BotoCoreError (EndpointConnectionError,
            # ConnectTimeoutError, ReadTimeoutError, ConnectionClosedError)
            # and a bubbled ConnectionResetError are plain Exceptions, not
            # ClientErrors, and must be owned here too. Order matters:
            # ClientError above keeps NoSuchKey's precise "object missing"
            # reason; this is the catch-all for everything else.
            return False, f"verify error: {e}"

        if want_size and head["ContentLength"] != want_size:
            return False, (
                f"size mismatch (s3={head['ContentLength']} manifest={want_size})"
            )

        if deep is None:
            deep = os.environ.get("SNAPSHOT_VERIFY_DEEP", "true").strip().lower() in (
                "true",
                "1",
                "yes",
                "on",
            )

        if deep:
            if not want_sha:
                # FAIL-SAFE: no stored checksum to compare against means
                # this snapshot can't be proven intact — never treat
                # "nothing to check" as "checked and fine".
                return False, "no checksum in manifest (unverifiable)"
            try:
                got = await _joined_blocking_call(self._streaming_sha256_from_s3, key)
            except Exception as e:
                # Covers both a TOCTOU ClientError (object vanished between
                # the HEAD above and this GET) and any other transient S3
                # failure — either way, unverifiable, never a raise.
                return False, f"verify error: {e}"
            if got != want_sha:
                return False, "sha256 mismatch"

        return True, "ok"

    async def keep_archive_of_volume(
        self, job_id: str, pvc_uid: str, *, checksum_sha256: str
    ) -> bool:
        """Copy the Job's own archive to ``history/volume-<pvc_uid>/``, inside
        the store, for a caller that has read it back as ``checksum_sha256`` and
        gives up the volume, or the disk of a VM. The next end of the Job
        replaces its own archive, and only this copy still has the files that
        were on that volume. Each volume has one, and no number of later archives
        pushes it out, but newer copies do (:meth:`_remove_older_copies`). It is
        made once, however often it is asked for. False: it is not there, or the
        store does not answer (:meth:`_check_client`). Never raises."""
        if not self._available:
            return False
        prefix = f"jobs/{job_id}"
        generation = f"volume-{pvc_uid}"
        kept = f"{prefix}/history/{generation}"

        async def manifest_of(archive: str) -> bytes | None:
            return await self.get_blob(
                f"{archive}/manifest.json",
                max_bytes=MAX_SNAPSHOT_MANIFEST_BYTES,
                raise_unreachable=True,
                store_check=True,
            )

        try:
            manifest_bytes, there = [await manifest_of(of) for of in (prefix, kept)]
            manifest = json.loads(manifest_bytes or b"null")
            if (
                not isinstance(manifest, dict)
                or manifest.get("checksum_sha256") != checksum_sha256
            ):
                return False

            async def is_stored() -> bool:
                return await self.snapshot_is_stored(
                    job_id,
                    size=manifest.get("size_compressed_bytes"),
                    generation=generation,
                )

            # The manifest is written last: with it the archive is complete.
            if there == manifest_bytes and await is_stored():
                return True
            # As in upload_snapshot: the managed copy, for more than 5 GB.
            await _joined_blocking_call(
                self._s3.copy,
                {"Bucket": self._bucket, "Key": f"{prefix}/env.tar.zst"},
                self._bucket,
                f"{kept}/env.tar.zst",
            )
            await _joined_blocking_call(
                self._s3.put_object,
                Bucket=self._bucket,
                Key=f"{kept}/manifest.json",
                Body=manifest_bytes,
                ContentType="application/json",
            )
            if not await is_stored():
                return False
            if await manifest_of(prefix) is None:
                # The Job or its snapshot was deleted meanwhile. That waits for no
                # copy, and nothing else would ever find this one.
                await self._remove_copy(kept, ("manifest.json", "env.tar.zst"))
                return False
        except Exception as e:
            logger.info("The archive %s could not be kept: %s", kept, e)
            return False
        # Whoever asked for the copy does not wait for this.
        tidying = asyncio.create_task(self._remove_older_copies(job_id))
        self._tidying.add(tidying)
        tidying.add_done_callback(self._tidying.discard)
        return True

    async def _remove_older_copies(self, job_id: str) -> None:
        """Of the ``volume-`` copies of a Job, keep the newest ``KEPT_VOLUME_COPIES``
        and every one whose volume is named in the Job's row, whatever its age: the
        page or the agent may speak of it. Never raises. What stays because of an
        error is tried again after the next copy."""
        history = f"jobs/{job_id}/history/"
        try:
            copies: dict[str, dict[str, datetime]] = {}
            stored = await self._objects_under(f"{history}volume-")
            for key, stored_at in stored.items():
                generation, name = key[len(history) :].split("/", 1)
                copies.setdefault(generation, {})[name] = stored_at
            # The manifest is written last: without one it is half a copy.
            whole = [
                objects["manifest.json"]
                for objects in copies.values()
                if {"manifest.json", "env.tar.zst"} <= objects.keys()
            ]
            if len(whole) <= KEPT_VOLUME_COPIES:
                return
            oldest_to_keep = sorted(whole, reverse=True)[KEPT_VOLUME_COPIES - 1]
            job = await self._db.get_job(job_id)
            if job is None:
                return
            names = json.dumps(job.get("context"), default=str)
            for generation, objects in copies.items():
                if (
                    max(objects.values()) >= oldest_to_keep
                    or generation.removeprefix("volume-") in names
                ):
                    continue
                # The manifest first: what is left then is half a copy.
                await self._remove_copy(
                    f"{history}{generation}", sorted(objects, reverse=True)
                )
        except Exception:
            logger.warning(
                "The older copies of the volumes of job %s could not be removed. It "
                "is tried again after its next copy",
                job_id,
                exc_info=True,
            )

    async def _remove_copy(self, kept: str, names: Iterable[str]) -> None:
        for name in names:
            await _joined_blocking_call(
                self._s3.delete_object, Bucket=self._bucket, Key=f"{kept}/{name}"
            )
        logger.info("Removed the copy %s", kept)

    async def verified_history_checksum(
        self, owner_id: str, generation: str, *, entity_type: str = "jobs"
    ) -> str | None:
        """The checksum of the archive ``history/<generation>/`` after it was
        read back as a whole, or None when it is not there, not complete, not
        what its manifest says, or when the store gives no answer. Never
        raises: like :meth:`verify_snapshot` it stands before the delete of a
        volume."""
        if not self._available:
            return None
        prefix = f"{entity_type}/{owner_id}/history/{generation}"
        try:
            manifest = json.loads(
                await self.get_blob(
                    f"{prefix}/manifest.json", max_bytes=MAX_SNAPSHOT_MANIFEST_BYTES
                )
                or b"null"
            )
            checksum = (
                manifest.get("checksum_sha256") if isinstance(manifest, dict) else None
            )
            if not checksum:
                return None
            stored = await _joined_blocking_call(
                self._streaming_sha256_from_s3, f"{prefix}/env.tar.zst"
            )
        except Exception as e:
            logger.info("The archive %s could not be read back: %s", prefix, e)
            return None
        return checksum if stored == checksum else None

    # =========================================================================
    # Delete / GC
    # =========================================================================

    async def delete_snapshot(self, job_id: str, entity_type: str = "jobs") -> bool:
        """Delete all snapshots for an entity from S3.

        Returns:
            True if deletion succeeded (or nothing to delete).
        """
        if not self._available:
            return False

        prefix = f"{entity_type}/{job_id}/"

        try:
            if entity_type == "jobs" and self._db is not None:
                from orchestrator.services.vm_kept_disk import forget_copies

                # First: nobody may be told of a copy that is gone.
                await forget_copies(self._db, job_id)

            # S3-compatible stores provide strongly consistent LIST after
            # DELETE. Prove the terminal prefix is empty before allowing its
            # ownership row/tombstone to disappear. The second list can find a
            # copy that was still being made (keep_archive_of_volume): it goes too.
            deleted = 0
            for tries_left in (2, 1, 0):
                keys = list(await self._objects_under(prefix))
                if not keys:
                    break
                if not tries_left:
                    logger.error(
                        "Snapshot prefix remained non-empty after delete for %s %s",
                        entity_type.rstrip("s"),
                        job_id,
                    )
                    return False
                # Delete in batches of 1000 (S3 limit)
                for i in range(0, len(keys), 1000):
                    answer = await _joined_blocking_call(
                        self._s3.delete_objects,
                        Bucket=self._bucket,
                        Delete={
                            "Objects": [{"Key": key} for key in keys[i : i + 1000]]
                        },
                    )
                    if not isinstance(answer, dict) or answer.get("Errors"):
                        logger.error(
                            "Snapshot prefix delete reported per-object failures "
                            "for %s %s",
                            entity_type.rstrip("s"),
                            job_id,
                        )
                        return False
                deleted += len(keys)
            if not deleted:
                return True

            # Clear snapshot context
            await self._set_snapshot_context(
                job_id, {"status": "deleted"}, entity_type=entity_type
            )

            logger.info(
                "Deleted %d snapshot objects for %s %s",
                deleted,
                entity_type.rstrip("s"),
                job_id,
            )
            return True

        except ClientError as e:
            logger.error(
                "Failed to delete snapshot for %s %s: %s",
                entity_type.rstrip("s"),
                job_id,
                e,
            )
            return False

    async def get_snapshot_status(self, job_id: str) -> dict[str, Any]:
        """Get snapshot status for a job, combining DB context and S3.

        Returns:
            Dict with status, source_type, created_at, size, pinned, etc.
        """
        if not self._db:
            return {"status": "unavailable"}

        try:
            job = await self._db.get_job(job_id)
            if not job:
                return {"status": "unavailable"}

            ctx = job.get("context") or {}
            if isinstance(ctx, str):
                ctx = json.loads(ctx)

            snapshot_ctx = ctx.get("snapshot", {})
            status = snapshot_ctx.get("status", "none")

            if status in ("available", "capturing"):
                # Enrich with manifest data from S3 if available
                manifest = await self.get_manifest(job_id)
                if manifest:
                    return {
                        "status": status,
                        "source_type": manifest.get("source_type", "unknown"),
                        "created_at": manifest.get("created_at"),
                        "size_compressed_bytes": manifest.get("size_compressed_bytes"),
                        "pinned": snapshot_ctx.get("pinned", False),
                        "phase_number": snapshot_ctx.get("phase_number"),
                        "checksum_sha256": manifest.get("checksum_sha256"),
                        "environment_summary": {
                            "python_packages": len(
                                manifest.get("environment", {}).get("pip_freeze", [])
                            ),
                            "python_version": manifest.get("environment", {}).get(
                                "python_version"
                            ),
                            "node_version": manifest.get("environment", {}).get(
                                "node_version"
                            ),
                        },
                    }

            return {
                "status": status if status != "none" else "unavailable",
                "error": snapshot_ctx.get("error"),
            }

        except Exception as e:
            logger.error("Failed to get snapshot status for job %s: %s", job_id, e)
            return {"status": "unavailable", "error": str(e)}

    # =========================================================================
    # Pin
    # =========================================================================

    async def toggle_pin(self, job_id: str) -> bool:
        """Toggle pin state on a snapshot. Returns new pinned value."""
        if not self._db:
            return False

        job = await self._db.get_job(job_id)
        if not job:
            return False

        ctx = job.get("context") or {}
        if isinstance(ctx, str):
            ctx = json.loads(ctx)

        current = ctx.get("snapshot", {}).get("pinned", False)
        new_value = not current
        await self._set_snapshot_context(job_id, {"pinned": new_value})
        return new_value

    # =========================================================================
    # Garbage Collection
    # =========================================================================

    async def run_gc(self) -> dict[str, int]:
        """Run snapshot garbage collection.

        1. Read for how many days an admin wants archives kept
        2. List the archives of Jobs and of Sessions in S3
        3. Claim each one that is older than its period in its owner's row
           (counted from the end; that of an unfinished Job and a pinned one
           stay)
        4. Move the claimed ones to gc/pending_delete/
        5. Purge items in pending_delete/ older than 7 days

        In doubt an archive stays. Without a readable setting nothing is moved,
        only purged.

        Returns:
            Dict with counts: soft_deleted, purged, errors.
        """
        if not self._available or not self._db:
            return {"soft_deleted": 0, "purged": 0, "errors": 0}

        grace_days = 7
        now = datetime.now(timezone.utc)
        stats = {"soft_deleted": 0, "purged": 0, "errors": 0}

        try:
            # Phase 1: Soft-delete expired snapshots
            try:
                row = await self._db.get_system_setting(SYSTEM_SETTING_KEY)
                retention = settings_from_row(row)
            except Exception:
                # Never the default instead: the admin may have said "for ever".
                logger.exception(
                    "Snapshot GC could not read how long snapshots are kept; "
                    "nothing is removed in this pass"
                )
                stats["errors"] += 1
            else:
                if unreadable := unreadable_periods(row):
                    logger.warning(
                        "Snapshot GC cannot read %s as it was saved: nothing is "
                        "removed by it until it is saved again",
                        ", ".join(unreadable),
                    )
                await self._gc_soft_delete(now, retention, stats)

            # Phase 2: Purge items past the grace period
            await self._gc_purge(now, grace_days, stats)

        except Exception:
            logger.exception("Error during snapshot GC")
            stats["errors"] += 1

        if stats["soft_deleted"] or stats["purged"]:
            logger.info(
                "Snapshot GC complete: soft_deleted=%d, purged=%d, errors=%d",
                stats["soft_deleted"],
                stats["purged"],
                stats["errors"],
            )

        return stats

    async def _gc_soft_delete(
        self, now: datetime, retention: Mapping[str, int], stats: dict[str, int]
    ) -> None:
        """Move expired snapshots to gc/pending_delete/ (0 days: keep them)."""
        for entity_type, days in (
            ("jobs", retention["ended_job_days"]),
            ("threads", retention["ended_session_days"]),
        ):
            if days <= 0:
                continue
            try:
                stored = await self._objects_under(f"{entity_type}/")
            except ClientError as e:
                logger.error("GC listing failed: %s", e)
                stats["errors"] += 1
                continue
            cutoff = now - timedelta(days=days)
            found: dict[str, list[str]] = {}
            for key, stored_at in stored.items():
                # Only <kind>/<id>/manifest.json with its archive beside it, not
                # those of phases/ and history/
                parts = key.split("/")
                if (
                    len(parts) != 3
                    or parts[2] != "manifest.json"
                    or f"{entity_type}/{parts[1]}/env.tar.zst" not in stored
                ):
                    continue
                try:
                    outcome = await self._gc_expire_snapshot(
                        parts[1],
                        entity_type=entity_type,
                        stored_at=stored_at,
                        now=now,
                        cutoff=cutoff,
                    )
                    found.setdefault(outcome, []).append(parts[1])
                except Exception as e:
                    logger.warning(
                        "GC error for %s %s: %s", entity_type.rstrip("s"), parts[1], e
                    )
                    stats["errors"] += 1
            stats["soft_deleted"] += len(found.get("removed", []))
            if ownerless := found.get("ownerless"):
                logger.warning(
                    "Archives under %s/ that are older than the period but stay, "
                    "because this database has no such Session: %d",
                    entity_type,
                    len(ownerless),
                )
            if staying := found.get("stays"):
                # One of them can carry a claim whose move never came, and the
                # period is longer now or the work went on. Not a claim younger
                # than this pass: that is another replica's, which moves it.
                try:
                    await self._db.unmark_snapshots_expired(
                        staying, entity_type=entity_type, expired_before=now
                    )
                except Exception as e:
                    logger.warning("GC could not take back old claims: %s", e)
                    stats["errors"] += 1

    async def _gc_expire_snapshot(
        self,
        entity_id: str,
        *,
        entity_type: str,
        stored_at: datetime | None,
        now: datetime,
        cutoff: datetime,
    ) -> str:
        """Move one snapshot to gc/pending_delete/ if it may go.

        Its own age counts first: ended work whose last snapshot was removed can
        have a new one. ``stored_at`` is when the store got the manifest: an End
        that took weeks finishes with an archive that carries its first day.

        Returns:
            "removed"; "stays" if it is too young or its row does not allow it;
            "ownerless", "unclear" or "unfinished", which also leave it there.
        """
        manifest = await self.get_manifest(entity_id, entity_type=entity_type)
        created_at = (manifest or {}).get("created_at")
        if not created_at or not stored_at:
            return "unclear"
        made_at = datetime.fromisoformat(created_at)
        if max(made_at, stored_at) > cutoff:
            return "stays"

        if entity_type == "threads":
            if not await self._db.get_thread(entity_id):
                return "ownerless"
        elif not await self._db.get_job(entity_id):
            moved = await self._soft_delete_snapshot(
                entity_id, entity_type=entity_type, made_at=made_at
            )
            return "removed" if moved else "unfinished"

        async def claim() -> bool:
            return await self._db.mark_snapshot_expired(
                entity_id, entity_type=entity_type, cutoff=cutoff, expired_at=now
            )

        async def give_back() -> None:
            await self._db.unmark_snapshots_expired(
                [entity_id], entity_type=entity_type, expired_at=now
            )

        # The row says the snapshot is gone before the first object moves, and
        # the row alone decides whether it may go.
        if not await claim():
            return "stays"
        moved = await self._soft_delete_snapshot(
            entity_id,
            entity_type=entity_type,
            made_at=made_at,
            still_expired=claim,
            give_back=give_back,
        )
        return "removed" if moved else "unfinished"

    async def _gc_purge(
        self, now: datetime, grace_days: int, stats: dict[str, int]
    ) -> None:
        """Purge items in gc/pending_delete/ past the grace period."""
        cutoff = now - timedelta(days=grace_days)

        try:
            paginator = self._s3.get_paginator("list_objects_v2")
            pages = paginator.paginate(Bucket=self._bucket, Prefix="gc/pending_delete/")

            objects_to_purge = []
            for page in await _joined_blocking_call(lambda: list(pages)):
                for obj in page.get("Contents", []):
                    if (
                        obj.get("LastModified")
                        and obj["LastModified"].replace(tzinfo=timezone.utc) < cutoff
                    ):
                        objects_to_purge.append({"Key": obj["Key"]})

            if not objects_to_purge:
                return

            for i in range(0, len(objects_to_purge), 1000):
                batch = objects_to_purge[i : i + 1000]
                await _joined_blocking_call(
                    self._s3.delete_objects,
                    Bucket=self._bucket,
                    Delete={"Objects": batch},
                )

            stats["purged"] += len(objects_to_purge)

        except ClientError as e:
            logger.error("GC purge failed: %s", e)
            stats["errors"] += 1

    async def _objects_under(self, prefix: str) -> dict[str, datetime | None]:
        """The keys under ``prefix`` and when the store got each object."""
        paginator = self._s3.get_paginator("list_objects_v2")
        pages = paginator.paginate(Bucket=self._bucket, Prefix=prefix)
        return {
            obj["Key"]: obj.get("LastModified")
            for page in await _joined_blocking_call(lambda: list(pages))
            for obj in page.get("Contents", [])
        }

    async def _soft_delete_snapshot(
        self,
        entity_id: str,
        *,
        entity_type: str,
        made_at: datetime,
        still_expired: Callable[[], Awaitable[bool]] | None = None,
        give_back: Callable[[], Awaitable[None]] | None = None,
    ) -> bool:
        """Move an entity's snapshots to gc/pending_delete/; True once all are
        there, in a folder named after ``made_at``: an archive that was removed
        earlier keeps its own days.

        ``still_expired`` is asked before anything is deleted. A move can take
        minutes, and work that was resumed meanwhile may have stored a new
        snapshot under the same names: then the rest stays. ``give_back`` is
        called whenever the move ends and the archive is still in its place.
        """
        src_prefix = f"{entity_type}/{entity_id}/"
        # Those of Jobs were there first, without their kind in the name.
        dst_prefix = (
            "gc/pending_delete/"
            + (f"{entity_id}/" if entity_type == "jobs" else src_prefix)
            + f"{made_at.astimezone(timezone.utc):%Y%m%dT%H%M%S.%fZ}/"
        )
        # The archive and its manifest go last and in one request: the next pass
        # finds an interrupted move by them, and until then nothing is lost.
        archive = [f"{src_prefix}env.tar.zst", f"{src_prefix}manifest.json"]
        in_place = True

        try:
            keys = await self._objects_under(src_prefix)
            for group in [*([key] for key in keys if key not in archive), archive]:
                for src_key in group:
                    # The managed copy: copy_object fails above 5 GiB.
                    await _joined_blocking_call(
                        self._s3.copy,
                        {"Bucket": self._bucket, "Key": src_key},
                        self._bucket,
                        src_key.replace(src_prefix, dst_prefix, 1),
                    )
                if still_expired is not None and not await still_expired():
                    logger.info(
                        "Soft-delete of %s %s stopped: its row does not allow it "
                        "any more",
                        entity_type.rstrip("s"),
                        entity_id,
                    )
                    return False
                in_place = group is not archive
                answer = await _joined_blocking_call(
                    self._s3.delete_objects,
                    Bucket=self._bucket,
                    Delete={"Objects": [{"Key": key} for key in group]},
                )
                if answer.get("Errors"):
                    raise RuntimeError(f"the store kept {answer['Errors']}")

            logger.info(
                "Soft-deleted snapshot for %s %s", entity_type.rstrip("s"), entity_id
            )
            return True

        except ClientError as e:
            if _snapshot_object_missing(e):
                # Another replica moves it too and was faster. The record is as
                # much its own, so it is not given back here.
                in_place = False
                logger.info(
                    "Soft-delete of %s %s stopped: somebody else moved it first",
                    entity_type.rstrip("s"),
                    entity_id,
                )
                return False
            logger.error(
                "Soft-delete failed for %s %s: %s",
                entity_type.rstrip("s"),
                entity_id,
                e,
            )
            raise
        finally:
            if in_place and give_back is not None:
                try:
                    await give_back()
                except Exception as e:
                    logger.warning(
                        "Snapshot of %s %s is still there, but its record says it "
                        "was removed: %s",
                        entity_type.rstrip("s"),
                        entity_id,
                        e,
                    )

    # =========================================================================
    # Storage Stats
    # =========================================================================

    async def get_storage_stats(self) -> dict[str, Any]:
        """Get aggregate snapshot storage statistics.

        Returns:
            Dict with total_snapshots, total_size_bytes, gc_pending_count, etc.
        """
        if not self._available:
            return {"available": False}

        stats: dict[str, Any] = {
            "available": True,
            "total_snapshots": 0,
            "total_size_bytes": 0,
            "gc_pending_count": 0,
            "gc_pending_size_bytes": 0,
        }

        try:
            paginator = self._s3.get_paginator("list_objects_v2")

            # Count active snapshots. §C3: history/ generations are prior
            # rollback copies of the SAME snapshot, not additional ones —
            # excluded here so they don't inflate the count, but their
            # bytes still consume real storage (counted unconditionally
            # below).
            pages = paginator.paginate(Bucket=self._bucket, Prefix="jobs/")
            for page in await _joined_blocking_call(lambda: list(pages)):
                for obj in page.get("Contents", []):
                    if (
                        obj["Key"].endswith("/manifest.json")
                        and "/phases/" not in obj["Key"]
                        and "/history/" not in obj["Key"]
                    ):
                        stats["total_snapshots"] += 1
                    stats["total_size_bytes"] += obj.get("Size", 0)

            # Count GC pending
            pages = paginator.paginate(Bucket=self._bucket, Prefix="gc/pending_delete/")
            for page in await _joined_blocking_call(lambda: list(pages)):
                for obj in page.get("Contents", []):
                    stats["gc_pending_count"] += 1
                    stats["gc_pending_size_bytes"] += obj.get("Size", 0)

        except ClientError as e:
            logger.error("Failed to get storage stats: %s", e)
            stats["error"] = str(e)

        return stats

    # =========================================================================
    # Helpers
    # =========================================================================

    async def _snapshot_is_available(self, entity_id: str, entity_type: str) -> bool:
        """True when the entity already carries an ``available`` snapshot."""
        try:
            if entity_type == "threads":
                row = await self._db.get_thread(entity_id)
                container = (row or {}).get("metadata")
            else:
                row = await self._db.get_job(entity_id)
                container = (row or {}).get("context")
            if isinstance(container, str):
                container = json.loads(container)
            snapshot = (container or {}).get("snapshot") or {}
            return snapshot.get("status") == "available"
        except Exception:
            logger.debug(
                "Could not read snapshot context for %s %s",
                entity_type.rstrip("s"),
                entity_id,
                exc_info=True,
            )
            return False

    async def _record_capture_failure(
        self,
        entity_id: str,
        error: str,
        *,
        entity_type: str = "jobs",
        previously_available: bool = False,
        capture_token: str | None = None,
    ) -> bool:
        """Stamp a capture failure without downgrading a snapshot that exists.

        A retried terminal teardown re-captures against a VM that is already
        going away. The first attempt's archive is still in S3 and restorable,
        so a later failure must not flip it to ``capture_failed`` — that would
        hide a good snapshot behind an error while keeping its checksum.
        ``previously_available`` is the state observed before this capture
        wrote ``capturing`` over it (and only while the canonical archive is
        still that snapshot's); the manifest fields survive the write, so
        restoring ``available`` hands the earlier snapshot back intact.

        With ``capture_token`` the write lands only over this capture's own
        ``capturing`` (``_finish_capture``): a capture that lost its
        authority hands its record back, and never writes ``available`` over
        the record of whoever took over (a delete, for example). Without a
        token it is the merge, as before.

        Returns whether the record was written: the merge's answer without a
        token (``_set_snapshot_context``, which logs its own errors), the
        keyed write's answer with one.
        """
        if previously_available:
            updates = {
                "status": "available",
                "last_capture_error": error,
                "last_capture_failed_at": datetime.now(timezone.utc).isoformat(),
            }
        else:
            updates = {"status": "capture_failed", "error": error}
        if capture_token is None:
            written = await self._set_snapshot_context(
                entity_id, updates, entity_type=entity_type
            )
        else:
            written = await self._finish_capture(
                entity_id,
                updates,
                entity_type=entity_type,
                capture_token=capture_token,
            )
        if written and previously_available:
            logger.warning(
                "Snapshot re-capture failed for %s %s but an earlier snapshot "
                "is available; keeping it: %s",
                entity_type.rstrip("s"),
                entity_id,
                error,
            )
        return written

    async def _finish_capture(
        self,
        entity_id: str,
        updates: dict,
        *,
        entity_type: str,
        capture_token: str,
        drop_keys: tuple[str, ...] = (),
    ) -> bool:
        """Write a capture's outcome over its own ``capturing`` record only.

        It lands only while the record still reads ``capturing`` under
        ``capture_token``; the token, the capture's start and ``drop_keys``
        go. False when the record is no longer this capture's, and (with a
        log line) when the database could not be written.
        """
        if not self._db:
            return False
        try:
            if entity_type == "threads":
                finished = await self._db.finish_thread_snapshot_capture(
                    entity_id,
                    capture_token=capture_token,
                    updates=updates,
                    drop_keys=drop_keys,
                )
            else:
                finished = await self._db.finish_snapshot_capture(
                    entity_id,
                    capture_token=capture_token,
                    updates=updates,
                    drop_keys=drop_keys,
                )
        except Exception:
            logger.exception(
                "Failed to write the capture outcome to the snapshot record of %s %s",
                entity_type.rstrip("s"),
                entity_id,
            )
            return False
        return finished is True

    async def _set_snapshot_context(
        self, entity_id: str, updates: dict, entity_type: str = "jobs"
    ) -> bool:
        """Atomically merge updates into the entity's snapshot context key.

        Returns whether the merge landed: False without a database, when the
        row is not there, and (with a log line) when the database could not
        be written.
        """
        if not self._db:
            return False

        try:
            if entity_type == "threads":
                merged = await self._db.merge_thread_snapshot_context(
                    entity_id, updates
                )
            else:
                merged = await self._db.merge_snapshot_context(entity_id, updates)
        except Exception:
            logger.exception(
                "Failed to update snapshot context for %s %s",
                entity_type.rstrip("s"),
                entity_id,
            )
            return False
        return bool(merged)

    @staticmethod
    def _compute_sha256(file_path: str) -> str:
        """Compute SHA-256 hash of a file (synchronous, run in thread)."""
        sha256 = hashlib.sha256()
        with open(file_path, "rb") as f:
            for chunk in iter(lambda: f.read(1024 * 1024), b""):
                sha256.update(chunk)
        return sha256.hexdigest()

    def _streaming_sha256_from_s3(self, key: str) -> str:
        """SHA-256 of an S3 object, streamed in 1 MB chunks (O(1) memory).

        Synchronous (run via the joined blocking-effect helper) — mirrors
        ``_compute_sha256`` but reads the S3 object body instead of a local
        file, so a possibly multi-GB object is never buffered in memory at
        once. Backs ``verify_snapshot``'s deep check; never use the
        object's ``ETag`` in its place — these archives are
        multipart-uploaded, so the ETag is ``md5(concat(part-md5s))-N``,
        not the object's hash.
        """
        h = hashlib.sha256()
        resp = self._s3.get_object(Bucket=self._bucket, Key=key)
        body = resp["Body"]
        for chunk in iter(lambda: body.read(1024 * 1024), b""):
            h.update(chunk)
        return h.hexdigest()

    @staticmethod
    def _keep_generations() -> int:
        """``SNAPSHOT_KEEP_GENERATIONS`` (default 3), read once per upload
        and clamped to at least 1 — 0 or negative would prune away the
        generation the same upload just promoted.
        """
        return max(1, int(os.environ.get("SNAPSHOT_KEEP_GENERATIONS", "3")))

    @staticmethod
    def _history_generation_stamp(manifest: dict[str, Any], unique_suffix: str) -> str:
        """Build a lexically-sortable, filesystem-safe ``history/`` generation id.

        Derived from the manifest's ``created_at`` (falling back to "now"
        when absent) with ``:``/``+`` sanitized out — S3 keys tolerate
        both characters, but ``:`` reads awkwardly in tooling and ``+``
        gets URL-decoded to a space by some clients/proxies. A short
        unique suffix (the staging upload's own uuid) is always appended
        so two generations can never collide even when ``created_at``
        repeats (clock resolution) or is absent from the manifest
        entirely.
        """
        created_at = (
            manifest.get("created_at") or datetime.now(timezone.utc).isoformat()
        )
        sanitized = str(created_at).replace(":", "-").replace("+", "_")
        return f"{sanitized}-{unique_suffix[:8]}"

    async def _delete_staging_best_effort(self, key: str) -> None:
        """Delete a staging object, swallowing failures.

        Called from a ``finally`` around the verify/promote block in
        ``upload_snapshot`` — a stray ``.staging-*`` object is inert
        clutter (no other code path ever reads it), so a delete failure
        here must never shadow the upload's real success/failure outcome.
        """
        try:
            await _joined_blocking_call(
                self._s3.delete_object, Bucket=self._bucket, Key=key
            )
        except Exception:
            logger.warning("Failed to delete staging object %s (non-fatal)", key)

    async def _container_generation(
        self, entity_id: str, entity_type: str
    ) -> str | None:
        """The generation that holds the container a Job had before its VM, by
        the Job's record. It was read back; a newer one need not be good."""
        if entity_type != "jobs" or self._db is None:
            return None
        context = (await self._db.get_job(entity_id) or {}).get("context") or {}
        if isinstance(context, str):
            context = json.loads(context)
        return (context.get("container_snapshot") or {}).get("generation")

    async def _prune_history(
        self, prefix: str, keep: int, *, spare: str | None = None
    ) -> None:
        """Delete all but the newest ``keep`` generations under
        ``{prefix}/history/``, and never ``spare``.

        Each generation is named ``<ts>`` (see
        ``_history_generation_stamp``) and holds exactly ``env.tar.zst`` +
        ``manifest.json``. Generation ids sort lexically oldest-first, so
        the newest ``keep`` are simply the tail of a plain sort. Called
        only after a successful promote; the caller treats this as
        best-effort — a prune failure must never undo an already-durable
        capture.

        ``container-`` generations hold the container that a Job had before its
        VM, and nothing else does. They are counted on their own, so that the
        newest one always stays. ``completion-`` and ``volume-`` generations all
        stay: later archives do not replace them (:meth:`_remove_older_copies`).
        They go with the others when the owner's period is over.
        """
        history_prefix = f"{prefix}/history/"
        paginator = self._s3.get_paginator("list_objects_v2")
        pages = paginator.paginate(Bucket=self._bucket, Prefix=history_prefix)

        generations: dict[bool, set[str]] = {False: set(), True: set()}
        for page in await _joined_blocking_call(lambda: list(pages)):
            for obj in page.get("Contents", []):
                rest = obj["Key"][len(history_prefix) :]
                generation = rest.split("/", 1)[0]
                if generation and not generation.startswith(("completion-", "volume-")):
                    generations[generation.startswith("container-")].add(generation)

        stale = [
            generation
            for group in generations.values()
            for generation in sorted(group, reverse=True)[keep:]
            if generation != spare
        ]
        for generation in stale:
            for name in ("env.tar.zst", "manifest.json"):
                key = f"{history_prefix}{generation}/{name}"
                try:
                    await _joined_blocking_call(
                        self._s3.delete_object, Bucket=self._bucket, Key=key
                    )
                except Exception:
                    logger.warning("Failed to prune history object %s", key)


# Module-level singleton
snapshot_service = SnapshotService()


async def snapshot_gc_sweeper(
    shutdown_event: asyncio.Event, *, snapshots: SnapshotService
) -> None:
    """Background task that runs snapshot garbage collection daily.

    Applies retention policies, soft-deletes expired snapshots, and
    purges items past the 7-day grace period.

    It is also the store's re-probe: while a configured store has not
    answered (a fresh install probes before the Garage key grant exists),
    it probes again after 5, 10, 20, 40 and then every 60 s, so workspace
    suspension and every other ``is_available`` reader come up without a
    restart. Every replica runs it; availability is per-process state.
    """
    logger.info("Snapshot GC sweeper started")
    gc_interval = 24 * 3600  # 24 hours
    reprobe_attempt = 0

    while not shutdown_event.is_set():
        if snapshots.needs_reprobe:
            if not await snapshots.reprobe():
                delay = SNAPSHOT_REPROBE_DELAYS_S[
                    min(reprobe_attempt, len(SNAPSHOT_REPROBE_DELAYS_S) - 1)
                ]
                reprobe_attempt += 1
                try:
                    await asyncio.wait_for(shutdown_event.wait(), timeout=delay)
                    break
                except asyncio.TimeoutError:
                    continue
        try:
            if snapshots.is_available:
                stats = await snapshots.run_gc()
                if stats.get("soft_deleted") or stats.get("purged"):
                    logger.info("Snapshot GC: %s", stats)
        except Exception as e:
            logger.error("Error in snapshot GC sweeper: %s", e)

        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=gc_interval)
            break
        except asyncio.TimeoutError:
            pass

    logger.info("Snapshot GC sweeper stopped")
