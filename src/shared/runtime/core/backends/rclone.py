"""rclone-subprocess :class:`ObjectStore` — the production virtual-tier transport.

Chosen for provider continuity with ``RcloneMountSpec``
(``knowledge-base/knowledge/features/no_workspace_agent_mode.md`` §5): the same ``{type, config}``
remote descriptor that drives FUSE mounts on full workspaces describes the
explicit-op remote here, so S3, WebDAV, Drive, etc. all work from one spec.

This is a fixed-destination typed client in the agent pod (§3.1) — it shells
out to ``rclone`` but only ever against the one remote it was constructed for.
The remote is configured via ``RCLONE_CONFIG_<NAME>_<KEY>`` environment
variables passed to each child process, so credentials never appear in
``argv`` (no ``ps`` leak) and no config file is written to disk.

Object keys map to rclone paths as ``<name>:<root>/<key>`` where ``root`` is
the bucket (or bucket/subpath) from the spec and ``key`` is the full,
prefix-inclusive key the backend hands us. The agent image pins upstream
rclone (docker/Dockerfile.agent, ≥ 1.75.1): ``rcat --size``, the WebDAV vendors
a cloud folder needs and the Nextcloud fixes of 1.75.1 all postdate the
distribution package.

The same remote descriptor also describes a user's cloud folder on the
``virtual`` tier (``features/cloud_folders_on_virtual_sessions.md``). For those
the optional seam operations are answered natively here: ``stat`` and
``list_dir`` through ``lsjson`` (one call each), ``put_if_match`` through the
seam's stat-then-write default, since rclone sends no ``If-Match``. The version
token is rclone's modification time with the size: it changes on every write
the remote records, which is what the read-modify-write tools need, and is
replaced by an ETag once a native WebDAV store exists.
"""

import codecs
import json
import logging
import os
import re
import selectors
import shutil
import subprocess
import tempfile
import threading
import time
from typing import Any, Callable, Dict, List, Mapping, Optional, Protocol, Sequence

from shared.runtime.core.backends.object_store import (
    ObjectInfo,
    ObjectStat,
    ObjectStore,
    ObjectStoreError,
)

logger = logging.getLogger(__name__)

# Default per-operation subprocess timeouts (seconds).
_DEFAULT_TRANSFER_TIMEOUT = 300  # get/put — may move large objects
_DEFAULT_META_TIMEOUT = 60  # head/list/delete/copy — metadata ops
_MAX_STAT_OUTPUT_BYTES = 64 * 1024
# Parallel transfers of one batch download (rclone's default is 4; the batch
# is small files, where the round trip, not the bandwidth, is the cost).
_DOWNLOAD_TRANSFERS = 16

# rclone signals "the thing isn't there" with various wordings across backends;
# we only need to tell a missing object apart from a real transport error.
_NOT_FOUND_RE = re.compile(
    r"not found|doesn't exist|does not exist|no such|not exist", re.IGNORECASE
)

_DEFAULT_REMOTE_NAME = "srw"
# The remote refused the credential: with a live one, the next spawn carries
# a fresh bearer and the operation is tried once more.
_UNAUTHORIZED_RE = re.compile(r"\b401\b|unauthorized", re.IGNORECASE)


class RcloneSizeLimitExceeded(ObjectStoreError):
    """A bounded rclone read observed more bytes than its caller permits."""

    def __init__(self, limit: int, observed: int):
        super().__init__(f"rclone object exceeded the {limit}-byte read limit")
        self.limit = limit
        self.observed = observed


class RcloneListingLimitExceeded(ObjectStoreError):
    """A listing exceeded its caller's byte or entry budget."""


class LiveRemoteCredential(Protocol):
    """A credential the store reads at every spawn instead of keeping it in
    its environment overlay: the short-lived bearer a Virtual Session's
    executor fetches per call for a cloud folder of the ``oauth_token`` auth
    kind (``agent.core.backends.cloud_token``). ``config()`` is the rclone
    options to add for this spawn; ``rejected()`` is told when the remote
    refused them (a 401), so the next spawn fetches afresh."""

    def config(self) -> Mapping[str, str]: ...

    def rejected(self) -> None: ...


def _env_key(remote_name: str, option: str) -> str:
    """rclone env-var name for one remote option (e.g. RCLONE_CONFIG_SRW_TYPE)."""
    safe = re.sub(r"[^A-Za-z0-9]", "_", option).upper()
    return f"RCLONE_CONFIG_{remote_name.upper()}_{safe}"


class RcloneObjectStore(ObjectStore):
    """ObjectStore backed by ``rclone`` subprocess calls against one remote.

    Args:
        remote_type: rclone backend type (``s3``, ``webdav``, ...).
        config: rclone config key/values for that backend (access_key_id,
            secret_access_key, endpoint, provider, region, ...). Passed via
            env so secrets stay out of argv. Obscure passwords upstream if the
            backend requires it (S3 access keys are plain).
        root: Base path within the remote — the bucket, or ``bucket/subpath``.
        remote_name: Internal rclone remote alias (cosmetic; default ``srw``).
        transfer_timeout / meta_timeout: Per-op subprocess timeouts.
        rclone_bin: rclone executable name/path.
        strict_missing_errors: Only accept missing-path exit codes on listings
            and tree deletion; do not infer absence from provider error text.
        live_credential: A credential read at every spawn (a per-call bearer),
            merged over ``config`` for the child process only; None keeps the
            remote static.
    """

    def __init__(
        self,
        remote_type: str,
        config: Optional[Dict[str, Any]] = None,
        root: str = "",
        *,
        remote_name: str = _DEFAULT_REMOTE_NAME,
        transfer_timeout: int = _DEFAULT_TRANSFER_TIMEOUT,
        meta_timeout: int = _DEFAULT_META_TIMEOUT,
        rclone_bin: str = "rclone",
        live_credential: Optional[LiveRemoteCredential] = None,
        strict_missing_errors: bool = False,
    ):
        if not remote_type:
            raise ValueError("RcloneObjectStore requires a remote_type")
        self._strict_missing_errors = strict_missing_errors
        self._type = remote_type
        self._config = dict(config or {})
        self._root = root.strip("/")
        self._remote_name = remote_name
        self._live_credential = live_credential
        self._transfer_timeout = transfer_timeout
        self._meta_timeout = meta_timeout
        self._rclone_bin = rclone_bin

        # verb -> (count, seconds). Diagnostic only; see drain_op_stats.
        self.op_stats: Dict[str, tuple] = {}
        self._op_stats_lock = threading.Lock()
        # Child-process environment: parent env is inherited at call time; here
        # we only assemble the remote-defining overlay so secrets are scoped to
        # the rclone children, never the agent's own environment.
        self._env_overlay: Dict[str, str] = {
            _env_key(remote_name, "type"): remote_type,
        }
        for key, value in self._config.items():
            self._env_overlay[_env_key(remote_name, key)] = str(value)

    # =========================================================================
    # Path mapping
    # =========================================================================

    def _remote_path(self, key: str) -> str:
        """Object key -> ``<name>:<root>/<key>`` rclone address."""
        base = f"{self._root}/" if self._root else ""
        return f"{self._remote_name}:{base}{key}"

    # =========================================================================
    # Subprocess plumbing
    # =========================================================================

    def _spawn_env(self) -> Dict[str, str]:
        """The child's environment: the parent's, the remote's overlay and,
        with a live credential, its options for this spawn."""
        env = os.environ.copy()
        env.update(self._env_overlay)
        if self._live_credential is not None:
            for key, value in self._live_credential.config().items():
                env[_env_key(self._remote_name, key)] = str(value)
        return env

    def _run(
        self,
        args: List[str],
        *,
        input_bytes: Optional[bytes] = None,
        timeout: Optional[int] = None,
    ) -> subprocess.CompletedProcess:
        proc = self._run_once(args, input_bytes=input_bytes, timeout=timeout)
        if (
            self._live_credential is not None
            and proc.returncode != 0
            and _UNAUTHORIZED_RE.search(self._stderr(proc))
        ):
            # The remote refused the bearer: fetch afresh and try once more.
            self._live_credential.rejected()
            proc = self._run_once(args, input_bytes=input_bytes, timeout=timeout)
        return proc

    def _run_once(
        self,
        args: List[str],
        *,
        input_bytes: Optional[bytes] = None,
        timeout: Optional[int] = None,
    ) -> subprocess.CompletedProcess:
        import time as _t

        env = self._spawn_env()
        _t0 = _t.perf_counter()
        try:
            return subprocess.run(
                [self._rclone_bin, *args],
                input=input_bytes,
                capture_output=True,
                env=env,
                timeout=timeout or self._meta_timeout,
            )
        except FileNotFoundError as exc:
            raise ObjectStoreError(
                f"rclone binary '{self._rclone_bin}' not found on PATH"
            ) from exc
        except subprocess.TimeoutExpired as exc:
            raise ObjectStoreError(f"rclone {args[0]} timed out") from exc
        finally:
            # Every op here is a process spawn against an object store. Their
            # count is the whole performance story of the virtual tier, so
            # keep a running tally the session can log per phase.
            # A store is shared by a session and its children, whose tools run
            # on several threads at once, so the update holds a lock.
            verb = args[0] if args else "?"
            elapsed = _t.perf_counter() - _t0
            with self._op_stats_lock:
                count, total = self.op_stats.get(verb, (0, 0.0))
                self.op_stats[verb] = (count + 1, total + elapsed)

    def drain_op_stats(self) -> str:
        """Human-readable op tally since the last drain, then reset."""
        with self._op_stats_lock:
            stats, self.op_stats = self.op_stats, {}
        if not stats:
            return "none"
        parts = [
            f"{verb}x{count}={total:.2f}s"
            for verb, (count, total) in sorted(stats.items(), key=lambda kv: -kv[1][1])
        ]
        n = sum(c for c, _ in stats.values())
        secs = sum(t for _, t in stats.values())
        return f"{n} ops {secs:.2f}s [{' '.join(parts)}]"

    @staticmethod
    def _stderr(proc: subprocess.CompletedProcess) -> str:
        return (proc.stderr or b"").decode("utf-8", "replace")

    def _is_not_found(self, proc: subprocess.CompletedProcess) -> bool:
        return bool(_NOT_FOUND_RE.search(self._stderr(proc)))

    def _missing_listing(self, proc: subprocess.CompletedProcess) -> bool:
        # An error mentioning a missing bucket or remote is not an empty
        # workspace. Strict readers accept only rclone's missing-path codes.
        return proc.returncode in (3, 4) or (
            not self._strict_missing_errors and self._is_not_found(proc)
        )

    def _run_cancellable_stat(
        self,
        key: str,
        *,
        cancelled: Callable[[], bool],
        deadline: float,
    ) -> subprocess.CompletedProcess:
        """Read one metadata response without hiding cancellation or a child."""

        args = [self._rclone_bin, "lsjson", "--stat", self._remote_path(key)]
        env = self._spawn_env()
        if cancelled():
            raise ObjectStoreError("rclone lsjson cancelled")
        started = time.perf_counter()
        try:
            proc = subprocess.Popen(
                args,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                env=env,
                bufsize=0,
            )
        except FileNotFoundError as exc:
            raise ObjectStoreError(
                f"rclone binary '{self._rclone_bin}' not found on PATH"
            ) from exc
        selector: selectors.BaseSelector | None = None
        try:
            assert proc.stdout is not None
            selector = selectors.DefaultSelector()
            selector.register(proc.stdout, selectors.EVENT_READ)
            output = bytearray()
            stat_deadline = min(deadline, time.monotonic() + self._meta_timeout)
            while selector.get_map() or proc.poll() is None:
                if cancelled():
                    raise ObjectStoreError("rclone lsjson cancelled")
                remaining = stat_deadline - time.monotonic()
                if remaining <= 0:
                    raise ObjectStoreError("rclone lsjson timed out")
                if not selector.get_map():
                    time.sleep(min(remaining, 0.25))
                    continue
                for event, _ in selector.select(min(remaining, 0.25)):
                    chunk = os.read(
                        event.fileobj.fileno(),
                        min(4096, _MAX_STAT_OUTPUT_BYTES + 1 - len(output)),
                    )
                    if not chunk:
                        selector.unregister(event.fileobj)
                        continue
                    output.extend(chunk)
                    if len(output) > _MAX_STAT_OUTPUT_BYTES:
                        raise ObjectStoreError("rclone lsjson stat output too large")
            if cancelled():
                raise ObjectStoreError("rclone lsjson cancelled")
            return subprocess.CompletedProcess(
                args=args,
                returncode=proc.returncode,
                stdout=bytes(output),
                stderr=b"",
            )
        finally:
            if selector is not None:
                selector.close()
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            if proc.stdout is not None:
                proc.stdout.close()
            elapsed = time.perf_counter() - started
            with self._op_stats_lock:
                count, total = self.op_stats.get("lsjson", (0, 0.0))
                self.op_stats["lsjson"] = (count + 1, total + elapsed)

    def _exact_file_size(
        self,
        key: str,
        *,
        cancelled: Callable[[], bool] | None = None,
        deadline: float | None = None,
    ) -> int | None:
        """Return one exact file's size, or None for no file at this key."""

        if cancelled is None:
            proc = self._run(["lsjson", "--stat", self._remote_path(key)])
        else:
            if deadline is None:
                raise ValueError("cancellable stat requires a transfer deadline")
            proc = self._run_cancellable_stat(
                key, cancelled=cancelled, deadline=deadline
            )
        if proc.returncode in (3, 4):
            return None
        if proc.returncode != 0:
            raise ObjectStoreError(f"rclone lsjson stat failed for {key}")
        try:
            info = json.loads(proc.stdout.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise ObjectStoreError(f"rclone lsjson stat was invalid for {key}") from exc
        if not isinstance(info, dict) or type(info.get("IsDir")) is not bool:
            raise ObjectStoreError(f"rclone lsjson stat was invalid for {key}")
        if info["IsDir"]:
            return None
        size = info.get("Size")
        if type(size) is not int or size < 0:
            raise ObjectStoreError(f"rclone lsjson file size was invalid for {key}")
        return size

    # =========================================================================
    # ObjectStore interface
    # =========================================================================

    def get(self, key: str) -> bytes:
        size = self._exact_file_size(key)
        if size is None:
            raise FileNotFoundError(key)
        proc = self._run(
            ["cat", self._remote_path(key)], timeout=self._transfer_timeout
        )
        if proc.returncode == 0:
            if not proc.stdout:
                after = self._exact_file_size(key)
                if after is None:
                    raise FileNotFoundError(key)
                if size != 0 or after != 0:
                    raise ObjectStoreError(
                        f"rclone cat returned unexpected empty file {key}"
                    )
            return proc.stdout
        if proc.returncode in (3, 4):
            raise FileNotFoundError(key)
        raise ObjectStoreError(f"rclone cat failed for {key}")

    def get_bounded(
        self,
        key: str,
        max_bytes: int,
        *,
        cancelled: Callable[[], bool] | None = None,
    ) -> bytes:
        """Incrementally read at most ``max_bytes + 1`` bytes from ``rclone``.

        This deliberately avoids ``subprocess.run(capture_output=True)`` so a
        stale metadata size cannot make a caller retain an unbounded object.
        The subprocess is terminated and reaped on overflow, timeout, or
        caller failure.
        """

        if max_bytes < 0:
            raise ValueError("max_bytes must not be negative")
        deadline = time.monotonic() + self._transfer_timeout
        size = self._exact_file_size(
            key,
            cancelled=cancelled if cancelled is not None else lambda: False,
            deadline=deadline,
        )
        if size is None:
            raise FileNotFoundError(key)
        if size > max_bytes:
            raise RcloneSizeLimitExceeded(max_bytes, size)
        env = self._spawn_env()
        try:
            proc = subprocess.Popen(
                [self._rclone_bin, "cat", self._remote_path(key)],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                env=env,
                bufsize=0,
            )
        except FileNotFoundError as exc:
            raise ObjectStoreError(
                f"rclone binary '{self._rclone_bin}' not found on PATH"
            ) from exc

        selector: selectors.BaseSelector | None = None
        try:
            assert proc.stdout is not None
            selector = selectors.DefaultSelector()
            selector.register(proc.stdout, selectors.EVENT_READ)
            data = bytearray()
            while True:
                if cancelled is not None and cancelled():
                    raise ObjectStoreError("rclone cat cancelled")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ObjectStoreError("rclone cat timed out")
                events = selector.select(min(remaining, 0.25))
                if cancelled is not None and cancelled():
                    raise ObjectStoreError("rclone cat cancelled")
                if not events:
                    if proc.poll() is None:
                        continue
                    chunk = os.read(
                        proc.stdout.fileno(), max(1, max_bytes + 1 - len(data))
                    )
                    if not chunk:
                        break
                else:
                    chunk = os.read(
                        proc.stdout.fileno(), max(1, max_bytes + 1 - len(data))
                    )
                    if not chunk:
                        break
                data.extend(chunk)
                if len(data) > max_bytes:
                    raise RcloneSizeLimitExceeded(max_bytes, len(data))

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ObjectStoreError("rclone cat timed out")
            try:
                return_code = proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired as exc:
                raise ObjectStoreError("rclone cat timed out") from exc
            if return_code in (3, 4):
                raise FileNotFoundError(key)
            if return_code != 0:
                raise ObjectStoreError(f"rclone cat failed for {key}")
            if not data:
                after = self._exact_file_size(
                    key,
                    cancelled=cancelled if cancelled is not None else lambda: False,
                    deadline=deadline,
                )
                if after is None:
                    raise FileNotFoundError(key)
                if size != 0 or after != 0:
                    raise ObjectStoreError(
                        f"rclone cat returned unexpected empty file {key}"
                    )
            return bytes(data)
        finally:
            if selector is not None:
                selector.close()
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            if proc.stdout is not None:
                proc.stdout.close()

    def put(self, key: str, data: bytes) -> None:
        if not isinstance(data, (bytes, bytearray)):
            raise TypeError(
                f"ObjectStore.put requires bytes, got {type(data).__name__}"
            )
        # The size is always known here (the data is in memory). Telling
        # rclone lets a remote without streaming uploads (WebDAV, Nextcloud
        # included) take one PUT with a Content-Length instead of a buffered
        # or chunked upload.
        proc = self._run(
            ["rcat", "--size", str(len(data)), self._remote_path(key)],
            input_bytes=bytes(data),
            timeout=self._transfer_timeout,
        )
        if proc.returncode != 0:
            raise ObjectStoreError(
                f"rclone rcat failed for {key}: {self._stderr(proc)}"
            )

    def head(self, key: str) -> Optional[int]:
        return self._exact_file_size(key)

    @staticmethod
    def _stat_from_entry(key: str, entry: Any) -> ObjectStat:
        """One ``lsjson`` entry as an :class:`ObjectStat`, validated."""
        if not isinstance(entry, dict) or type(entry.get("IsDir")) is not bool:
            raise ObjectStoreError(f"rclone lsjson entry was invalid for {key}")
        if entry["IsDir"]:
            return ObjectStat(key=key, size=0, is_dir=True)
        size = entry.get("Size")
        if type(size) is not int or size < 0:
            raise ObjectStoreError(f"rclone lsjson file size was invalid for {key}")
        mtime = entry.get("ModTime")
        if not isinstance(mtime, str) or not mtime:
            mtime = None
        version = f"{mtime}:{size}" if mtime is not None else None
        return ObjectStat(key=key, size=size, version=version, mtime=mtime)

    def stat(self, key: str) -> Optional[ObjectStat]:
        """One object or folder of the remote, in one ``lsjson --stat`` call."""
        proc = self._run(["lsjson", "--stat", self._remote_path(key)])
        if proc.returncode in (3, 4):
            return None
        if proc.returncode != 0:
            raise ObjectStoreError(f"rclone lsjson stat failed for {key}")
        try:
            entry = json.loads(proc.stdout.decode("utf-8"))
        except (ValueError, UnicodeDecodeError) as exc:
            raise ObjectStoreError(f"rclone lsjson stat was invalid for {key}") from exc
        return self._stat_from_entry(key, entry)

    def list_dir(self, prefix: str) -> List[ObjectStat]:
        """The entries directly under ``prefix`` in one ``lsjson`` call:
        files with their version token, folders as ``is_dir`` entries. A
        prefix the remote does not have lists as empty."""
        # ModTime feeds the version token; MimeType is never read, and on S3
        # each one costs a HEAD per entry.
        proc = self._run(["lsjson", "--no-mimetype", self._remote_path(prefix)])
        if proc.returncode != 0:
            if self._missing_listing(proc):
                return []
            raise ObjectStoreError(
                f"rclone lsjson failed for {prefix}: {self._stderr(proc)}"
            )
        try:
            entries = json.loads(proc.stdout.decode("utf-8") or "[]")
        except (ValueError, UnicodeDecodeError) as exc:
            raise ObjectStoreError(
                f"rclone lsjson returned unparseable JSON for {prefix}"
            ) from exc
        if not isinstance(entries, list):
            raise ObjectStoreError(f"rclone lsjson returned no list for {prefix}")
        results = []
        for entry in entries:
            name = entry.get("Path") if isinstance(entry, dict) else None
            if not isinstance(name, str) or not name:
                raise ObjectStoreError(f"rclone lsjson entry was invalid for {prefix}")
            results.append(self._stat_from_entry(prefix + name, entry))
        return sorted(results, key=lambda info: info.key)

    def list(self, prefix: str) -> List[ObjectInfo]:
        proc = self._run(
            [
                "lsjson",
                "--recursive",
                "--files-only",
                "--no-modtime",
                # Nothing here reads MimeType, and on S3 each one costs a HEAD
                # per listed object.
                "--no-mimetype",
                self._remote_path(prefix),
            ]
        )
        if proc.returncode != 0:
            if self._missing_listing(proc):
                return []
            raise ObjectStoreError(
                f"rclone lsjson failed for {prefix}: {self._stderr(proc)}"
            )
        try:
            entries = json.loads(proc.stdout.decode("utf-8") or "[]")
        except (ValueError, UnicodeDecodeError) as exc:
            raise ObjectStoreError(
                f"rclone lsjson returned unparseable JSON for {prefix}"
            ) from exc
        results = [
            # Path is relative to the listed prefix; rebuild the full key.
            ObjectInfo(key=prefix + entry["Path"], size=int(entry.get("Size", 0)))
            for entry in entries
            if not entry.get("IsDir", False)
        ]
        return sorted(results, key=lambda info: info.key)

    def list_bounded(
        self, prefix: str, max_bytes: int, max_entries: int
    ) -> List[ObjectInfo]:
        """List descendants with bounded output and incremental JSON parsing."""
        if max_bytes < 0 or max_entries < 0:
            raise ValueError("listing limits must not be negative")
        args = [
            self._rclone_bin,
            "lsjson",
            "--recursive",
            "--files-only",
            "--no-modtime",
            "--no-mimetype",
            self._remote_path(prefix),
        ]
        try:
            proc = subprocess.Popen(
                args,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                env=self._spawn_env(),
                bufsize=0,
            )
        except FileNotFoundError as exc:
            raise ObjectStoreError("rclone binary not found") from exc
        selector = selectors.DefaultSelector()
        try:
            assert proc.stdout is not None
            selector.register(proc.stdout, selectors.EVENT_READ)
            deadline = time.monotonic() + self._meta_timeout
            utf8 = codecs.getincrementaldecoder("utf-8")()
            decoder = json.JSONDecoder()
            pending = ""
            state = "start"
            total_bytes = count = 0
            results = []
            while selector.get_map() or proc.poll() is None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ObjectStoreError("rclone lsjson timed out")
                if not selector.get_map():
                    time.sleep(min(remaining, 0.25))
                    continue
                for event, _ in selector.select(min(remaining, 0.25)):
                    chunk = os.read(
                        event.fileobj.fileno(), min(65536, max_bytes + 1 - total_bytes)
                    )
                    if not chunk:
                        selector.unregister(event.fileobj)
                    total_bytes += len(chunk)
                    if total_bytes > max_bytes:
                        raise RcloneListingLimitExceeded("Listing byte limit exceeded")
                    pending += utf8.decode(chunk, final=not chunk)
                    while pending.strip():
                        pending = pending.lstrip()
                        if state == "start" and pending[0] == "[":
                            pending, state = pending[1:], "first"
                        elif state in {"first", "comma"} and pending[0] == "]":
                            pending, state = pending[1:], "done"
                        elif state == "comma" and pending[0] == ",":
                            pending, state = pending[1:], "entry"
                        elif state in {"first", "entry"}:
                            try:
                                entry, end = decoder.raw_decode(pending)
                            except ValueError:
                                if chunk:
                                    break
                                raise ObjectStoreError(
                                    "Invalid rclone listing JSON"
                                ) from None
                            count += 1
                            if count > max_entries:
                                raise RcloneListingLimitExceeded(
                                    "Listing entry limit exceeded"
                                )
                            name = (
                                entry.get("Path") if isinstance(entry, dict) else None
                            )
                            if not isinstance(name, str) or not name:
                                raise ObjectStoreError("Invalid rclone listing entry")
                            info = self._stat_from_entry(prefix + name, entry)
                            if not info.is_dir:
                                results.append(ObjectInfo(info.key, info.size))
                            pending, state = pending[end:], "comma"
                        else:
                            raise ObjectStoreError("Invalid rclone listing JSON")
            if proc.returncode in (3, 4):
                return []
            if proc.returncode != 0:
                raise ObjectStoreError("rclone lsjson failed")
            if state != "done" or pending.strip():
                raise ObjectStoreError("Invalid rclone listing JSON")
            return sorted(results, key=lambda info: info.key)
        except UnicodeDecodeError as exc:
            raise ObjectStoreError("Invalid rclone listing encoding") from exc
        finally:
            selector.close()
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            if proc.stdout is not None:
                proc.stdout.close()

    def delete(self, key: str) -> bool:
        proc = self._run(["deletefile", self._remote_path(key)])
        if proc.returncode == 0:
            return True
        if self._is_not_found(proc):
            return False
        raise ObjectStoreError(
            f"rclone deletefile failed for {key}: {self._stderr(proc)}"
        )

    def copy(self, src: str, dst: str) -> None:
        # Server-side where the backend supports it (S3 CopyObject); rclone
        # falls back to download+upload otherwise.
        proc = self._run(
            ["copyto", self._remote_path(src), self._remote_path(dst)],
            timeout=self._transfer_timeout,
        )
        if proc.returncode != 0:
            if self._is_not_found(proc):
                raise FileNotFoundError(src)
            raise ObjectStoreError(
                f"rclone copyto failed {src} -> {dst}: {self._stderr(proc)}"
            )

    def mkdir(self, prefix: str) -> None:
        """Create a real folder on a remote that has them (WebDAV ``MKCOL``);
        a no-op on a bucket, where rclone has nothing to create."""
        proc = self._run(["mkdir", self._remote_path(prefix.rstrip("/"))])
        if proc.returncode != 0:
            raise ObjectStoreError(
                f"rclone mkdir failed for {prefix}: {self._stderr(proc)}"
            )

    def rmdir(self, prefix: str) -> None:
        """Remove an empty folder; one that is not there is left alone."""
        proc = self._run(["rmdir", self._remote_path(prefix.rstrip("/"))])
        if proc.returncode != 0 and not self._is_not_found(proc):
            raise ObjectStoreError(
                f"rclone rmdir failed for {prefix}: {self._stderr(proc)}"
            )

    def delete_tree(self, prefix: str) -> int:
        """Remove the folder ``prefix`` with everything in it (``purge``:
        recursive and, where the remote offers it, one server-side call).
        Returns how many files were under it, counted before the purge."""
        count = len(self.list(prefix))
        proc = self._run(
            ["purge", self._remote_path(prefix.rstrip("/"))],
            timeout=self._transfer_timeout,
        )
        if proc.returncode != 0 and not self._missing_listing(proc):
            raise ObjectStoreError(
                f"rclone purge failed for {prefix}: {self._stderr(proc)}"
            )
        return count

    def download_files(self, prefix: str, names: Sequence[str], dest_dir: str) -> None:
        """Every ``prefix + name`` to ``dest_dir/name`` in ONE ``rclone copy``.

        Reading a file through :meth:`head` and :meth:`get` is three process
        spawns; here the whole batch is one, with rclone's own parallel
        transfers. The names go in a ``--files-from-raw`` list beside the
        destination (never in argv, and read without comment or whitespace
        handling). A file rclone could not fetch is simply not there
        afterwards, and a failed run keeps what it did transfer: the caller
        checks what arrived.
        """
        if not names:
            return
        fd, listing = tempfile.mkstemp(
            prefix="srw-files-", dir=os.path.dirname(os.path.abspath(dest_dir))
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
                handle.write("\n".join(names) + "\n")
            proc = self._run(
                [
                    "copy",
                    self._remote_path(prefix.rstrip("/")),
                    dest_dir,
                    "--files-from-raw",
                    listing,
                    "--transfers",
                    str(_DOWNLOAD_TRANSFERS),
                    "--checkers",
                    str(_DOWNLOAD_TRANSFERS),
                ],
                timeout=self._transfer_timeout,
            )
        finally:
            try:
                os.unlink(listing)
            except OSError:
                pass
        if proc.returncode != 0:
            logger.warning(
                "rclone copy of %d file(s) from %s ended with status %d",
                len(names),
                prefix,
                proc.returncode,
            )

    # =========================================================================
    # Lifecycle
    # =========================================================================

    def connect(self) -> None:
        # Light check: the binary must exist. Remote reachability/credentials
        # surface on the first real operation rather than blocking startup.
        if shutil.which(self._rclone_bin) is None:
            raise ObjectStoreError(
                f"rclone binary '{self._rclone_bin}' not found on PATH; the "
                "virtual workspace tier requires rclone in the agent image"
            )

    def close(self) -> None:
        pass


def object_store_from_spec(spec: Dict[str, Any]) -> ObjectStore:
    """Build an :class:`ObjectStore` from a dispatch mount/object-store spec.

    Accepts either a §4 mount dict (with a nested ``rclone_spec``) or a bare
    rclone spec ``{type, config, root}``. The dev-only type ``memory`` returns
    an :class:`InMemoryObjectStore` (handy for local smoke tests without a real
    remote; non-durable, so never a real deployment target).

    Raises:
        ValueError: If no remote type can be determined.
    """
    spec = spec or {}
    rspec = spec.get("rclone_spec") or spec
    remote_type = rspec.get("type")
    if not remote_type:
        raise ValueError(
            "object_store_from_spec: spec has no rclone remote 'type' "
            "(expected {type, config, root} or {rclone_spec: {...}})"
        )

    if remote_type == "memory":
        from shared.runtime.core.backends.object_store import InMemoryObjectStore

        return InMemoryObjectStore()

    config = rspec.get("config") or {}
    # Bucket/root may live on the rclone spec (`root`) or the outer mount
    # (`root`/`bucket`), mirroring cloud_mount's `source.root`.
    root = rspec.get("root") or spec.get("root") or spec.get("bucket") or ""
    return RcloneObjectStore(remote_type=remote_type, config=config, root=root)


def rclone_remote_name(label: str, *, fallback: str = "cloud") -> str:
    """An rclone remote alias for ``label`` that is safe in an environment
    variable name (``RCLONE_CONFIG_<NAME>_<KEY>``): letters and digits kept,
    everything else an underscore, never empty and never the workspace's own
    alias (:data:`_DEFAULT_REMOTE_NAME`)."""
    safe = re.sub(r"[^A-Za-z0-9]+", "_", str(label or "")).strip("_").lower()
    if not safe or safe == _DEFAULT_REMOTE_NAME:
        safe = f"{fallback}_{safe}" if safe else fallback
    return safe


def cloud_object_store_from_spec(
    entry: Dict[str, Any],
    *,
    remote_name: str,
    live_credential: Optional[LiveRemoteCredential] = None,
) -> ObjectStore:
    """Build the store for one cloud folder entry of ``workspace.mounts``
    (``features/cloud_folders_on_virtual_sessions.md`` § The remote
    descriptor) under its own rclone alias, so several remotes in one
    process never share an ``RCLONE_CONFIG_<NAME>_*`` namespace.

    The entry carries ``rclone_spec`` = ``{type, config, root}`` with a
    static credential folded in the way rclone wants it, or none when
    ``live_credential`` supplies a per-call bearer (the ``oauth_token`` auth
    kind); ``memory`` builds an in-memory store for tests and local smoke
    runs.
    """
    rspec = (entry or {}).get("rclone_spec") or {}
    remote_type = rspec.get("type")
    if not remote_type:
        raise ValueError(
            f"cloud folder entry {entry.get('name')!r} has no rclone remote type"
        )
    if remote_type == "memory":
        from shared.runtime.core.backends.object_store import InMemoryObjectStore

        return InMemoryObjectStore()
    return RcloneObjectStore(
        remote_type=remote_type,
        config=rspec.get("config") or {},
        root=rspec.get("root") or "",
        remote_name=remote_name,
        live_credential=live_credential,
    )
