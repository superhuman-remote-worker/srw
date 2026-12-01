"""Cross-backend workspace seeding — copy every file from one backend to another.

Used by the workspace-tier upgrade (``workspace_tier_upgrade.md`` §4.2 S3a for
sessions, §4.3 W1 for worker jobs): when a lite (``virtual``) session/job
upgrades to a real ``sandbox`` container, the agent copies the object-store
prefix down into the freshly provisioned pod while BOTH backends are live. It
is a pure in-process copy — the agent already holds the object-store
credentials (lite internal creds never leave the agent process), so no
orchestrator transfer is involved.
"""

from __future__ import annotations

import logging
import os
import posixpath
import shlex
import shutil
import tarfile
import tempfile
import time
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Mapping

from agent.core.backends.overlay import unwrap_backend

if TYPE_CHECKING:
    from shared.runtime.core.workspace_backend import WorkspaceBackend

logger = logging.getLogger(__name__)


# The largest file the lite-workspace copy reads: the per-file cap on uploads
# into a virtual workspace (``MAX_FILE_SIZE`` in
# src/orchestrator/services/thread_uploads.py ~:95; the agent package can't
# import orchestrator code). A bigger object (one the agent wrote) is skipped
# with a warning instead of failing every retry; the old prefix keeps it.
VIRTUAL_UPLOAD_MAX_FILE_BYTES = 100 * 1024 * 1024

# How many skipped file names a workspace upgrade's ``.complete`` names
# (``skipped_files``); the log names every one.
SKIPPED_FILES_REPORTED = 20

# The batch copy of a workspace upgrade. Reading one file from the object
# store is three process spawns and writing it over SFTP several round trips
# (measured on k3d, 2026-11-27: 105 files in 25 s, 240 ms a file), so the
# small files travel together: one store transfer into a staging directory on
# the agent, one tar stream into the workspace, one listing to verify. The
# staging directory is the agent's temp space (memory-backed on a stateless
# executor), which is what the bounds are for: a bigger file is read and
# written on its own, as before, and never staged.
BATCH_FILE_MAX_BYTES = 4 * 1024 * 1024
BATCH_TOTAL_MAX_BYTES = 64 * 1024 * 1024
BATCH_MAX_FILES = 2000
# Below this a batch saves nothing over copying the files one by one.
BATCH_MIN_FILES = 4

# --------------------------------------------------------------------------
# Seeded-content sentinel
#
# "Does this workspace still hold the content that was seeded for its job?"
# used to be answered by probing for a real ``task_brief.md``. Virtual
# directories removed that file's last writer (it is served, not written), so
# the probe would answer "unseeded" forever — silently rewinding same-pod
# resumes to the last phase boundary and letting a git-less resume fall through
# to initialize()'s ``rm -rf``.
#
# A dedicated marker replaces it: purpose-named, not agent-facing (so it adds
# no agent surface), and unaffected by Slice 2.
# See knowledge-base/knowledge/features/virtual_directories.md.
# --------------------------------------------------------------------------

SEEDED_MARKER = ".srw_seeded"

# Workspaces seeded before SEEDED_MARKER existed carry a real task_brief.md
# instead. Accepting it as evidence degrades toward the SAFE branch — no wipe,
# no silent rewind — for workspaces already in flight when this shipped.
_LEGACY_SEEDED_SENTINEL = "task_brief.md"

# Fixed body, deliberately: a timestamp would re-dirty the file on every boot
# and churn the workspace repo.
_SEEDED_MARKER_BODY = (
    "Superhuman Remote Worker seeded this workspace.\n"
    "Framework marker — do not edit or delete: it tells a resumed job that\n"
    "this workspace already holds its seeded content.\n"
)


def mark_workspace_seeded(backend: Any) -> bool:
    """Record that this workspace holds real seeded content. Never raises.

    Written on the fresh-init path only — exactly where the old ``task_brief.md``
    sentinel was written — so the marker means "this workspace was seeded for
    this job", not "this process booted".

    Returns:
        True when the marker was written by this call.
    """
    real = unwrap_backend(backend)
    try:
        if real.exists(SEEDED_MARKER):
            return False
        real.write_file(SEEDED_MARKER, _SEEDED_MARKER_BODY)
        logger.debug("Wrote seeded-workspace marker %s", SEEDED_MARKER)
        return True
    except Exception as e:  # a missing marker degrades safely; never block boot
        logger.warning("Could not write seeded-workspace marker: %s", e)
        return False


def workspace_is_seeded(backend: Any) -> bool:
    """True when this workspace still holds the content seeded for its job.

    Always probes the REAL backend: virtual files always "exist", so probing
    through the overlay would report every freshly wiped pod as seeded and skip
    the re-seed.

    A probe failure counts as "not found" for that name — the same fail-safe the
    call sites used before — but the legacy sentinel is still consulted, so a
    transient error on one name cannot on its own condemn a seeded workspace.
    """
    real = unwrap_backend(backend)
    for name in (SEEDED_MARKER, _LEGACY_SEEDED_SENTINEL):
        try:
            if real.exists(name):
                return True
        except Exception as e:
            logger.warning("Seeded-content probe for %r failed: %s", name, e)
    return False


def reseed_missing_files(
    backend: "WorkspaceBackend", seed_files: Dict[str, str]
) -> List[str]:
    """Idempotently (re)write agent-authored seed files that are absent.

    A sandbox pod is provisioned WITH its git clone (instructions.md, tools/),
    then the agent writes files on top (task_brief.md, bound skills). If the pod
    is torn down and re-provisioned mid-run, the clone comes back but the
    agent-written files do not, so the agent reconnects onto a workspace missing
    them (knowledge-base/knowledge/issues/reviewing_parent_pod_reaped_under_critic.md Issue 4). This
    restores exactly the agent-authored files that are currently absent.

    Write-if-absent, never clobber: a file that survived the re-provision may
    have been edited by the agent since seeding, so it is left untouched.

    Args:
        backend: The (re)connected workspace backend to write into.
        seed_files: Mapping of workspace-relative path → original content.

    Returns:
        The paths that were (re)written (absent → restored), in input order.
    """
    written: List[str] = []
    for path, content in seed_files.items():
        try:
            if backend.exists(path):
                continue
            parent = posixpath.dirname(path)
            if parent:
                backend.mkdir(parent)
            backend.write_file(path, content)
            written.append(path)
        except Exception:
            # One un-writable seed file must not abort the rest; the agent still
            # detects+reports a genuinely un-seedable workspace (BLOCKER.md).
            logger.exception("Re-seed: failed to restore %r (continuing)", path)
    if written:
        logger.info(
            "Re-seeded %d missing agent-authored file(s): %s", len(written), written
        )
    return written


def seed_workspace(
    src: "WorkspaceBackend",
    dst: "WorkspaceBackend",
    *,
    exclude: "Callable[[str], bool] | None" = None,
    max_file_bytes: int | None = None,
    oversized: "List[str] | None" = None,
) -> int:
    """Copy every file from ``src`` into ``dst``, preserving relative paths.

    Walks the source recursively (``agent.walk()``), reads each file as bytes,
    creates the parent directory in the destination, and writes the bytes.
    Between a virtual source and a remote workspace the small files go in
    batches first (``_copy_small_files_in_batches``); every other file, and
    every other pair of backends, takes the file-by-file path.

    Verify-before-return: after copying, every source file must exist in the
    destination. A mismatch raises ``RuntimeError`` so the caller can refuse to
    swap onto a half-seeded workspace (the upgrade then fails cleanly instead of
    silently losing files). Using the same relative path for both the write and
    the existence check makes the verification robust to per-backend path
    formatting.

    Args:
        src: Source backend (e.g. the live ``VirtualWorkspaceBackend``).
        dst: Destination backend (e.g. the freshly connected ``RemoteBackend``).
        exclude: Paths for which ``exclude(rel)`` is true are neither copied
            nor verified — the stateless upgrade leaves cloud-synced roots to
            the first pull.
        max_file_bytes: When set, a file the source refuses to read because it
            is larger than this is skipped with a warning (and not verified)
            instead of failing the copy. Any other read error still raises.
        oversized: When given, each file skipped for its size is appended
            to it (an unreadable entry, such as a mount point, is not).

    Returns:
        The number of files written.

    Raises:
        RuntimeError: If any source file is missing from the destination after
            the copy.
    """
    files = src.walk()
    if exclude is not None:
        files = [rel for rel in files if not exclude(rel)]
    # The small files first, in batches: one transfer out of the source and
    # one stream into the destination each. Whatever a batch did not deliver
    # (a big file, a backend without the batch operations, a failed batch) is
    # copied below, file by file, with the checks that path always had.
    batched = _copy_small_files_in_batches(src, dst, files)
    written = len(batched)
    skipped: list[str] = []
    for rel in files:
        if rel in batched:
            continue
        try:
            data = src.read_file(rel, binary=True)
        except (OSError, FileNotFoundError) as e:
            # walk() can surface entries that aren't readable as regular files:
            # mount points (notably the OpenCloud `cloud/` rclone mount, which
            # stats as a non-dir over SFTP), symlinks, sockets, FIFOs. Skip them
            # instead of failing the whole upgrade — one un-copyable mount must
            # not abort a VM/sandbox swap. The cloud mount in particular is a
            # live rclone mount (not copyable); it is re-established separately
            # by the upgrade handler, which re-runs _setup_cloud_mount against
            # the new backend (knowledge-base/knowledge/issues/workspace_upgrade_drops_cloud_mount.md).
            logger.warning("Seed: skipping unreadable entry %r: %s", rel, e)
            skipped.append(rel)
            continue
        except ValueError:
            size = _size_over_limit(src, rel, max_file_bytes)
            if size is None:
                raise
            logger.warning(
                "Seed: skipping %r: %d bytes is over the %d-byte copy limit",
                rel,
                size,
                max_file_bytes,
            )
            skipped.append(rel)
            if oversized is not None:
                oversized.append(rel)
            continue
        parent = posixpath.dirname(rel)
        if parent:
            dst.mkdir(parent)
        dst.write_file(rel, data)
        written += 1

    # Verify only the files we actually attempted to copy (skipped entries are
    # expected to be absent in the destination). A batch verified its own
    # files against one listing of the destination.
    expected = [rel for rel in files if rel not in skipped]
    missing = [rel for rel in expected if rel not in batched and not dst.exists(rel)]
    if missing:
        raise RuntimeError(
            f"Workspace seed incomplete: {len(missing)} of {len(expected)} file(s) "
            f"missing in destination (e.g. {missing[:3]})"
        )

    logger.info(
        "Seeded %d file(s) (%d in batches, skipped %d unreadable or oversized) "
        "from %s to %s",
        written,
        len(batched),
        len(skipped),
        type(src).__name__,
        type(dst).__name__,
    )
    return written


def _batch_safe(rel: str) -> bool:
    """Whether ``rel`` can go through a batch as it is: a plain relative path
    that means the same to the store's file list, the local staging directory,
    the archive and the destination's listing."""
    if not rel or rel.startswith("/") or len(rel) > 1024:
        return False
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in rel):
        return False
    return all(part not in ("", ".", "..") for part in rel.split("/"))


def _plan_batches(sizes: Mapping[str, int], files: "List[str]") -> "List[List[str]]":
    """Split the small files of ``files`` into batches within the size and
    count bounds; a file over :data:`BATCH_FILE_MAX_BYTES` is in none."""
    batches: list[list[str]] = []
    current: list[str] = []
    current_bytes = 0
    for rel in files:
        size = sizes.get(rel)
        if (
            type(size) is not int
            or not 0 <= size <= BATCH_FILE_MAX_BYTES
            or not _batch_safe(rel)
        ):
            continue
        if current and (
            current_bytes + size > BATCH_TOTAL_MAX_BYTES
            or len(current) >= BATCH_MAX_FILES
        ):
            batches.append(current)
            current, current_bytes = [], 0
        current.append(rel)
        current_bytes += size
    if current:
        batches.append(current)
    return batches


def _copy_small_files_in_batches(
    src: "WorkspaceBackend", dst: "WorkspaceBackend", files: "List[str]"
) -> "set[str]":
    """Copy the small files of ``files`` in batches; return the paths that
    are verified to be in ``dst``.

    Needs a source that exports many files in one store transfer
    (``export_files``, ``file_sizes``: the virtual backend) and a destination
    that unpacks one archive stream (``extract_tar``, ``exec_command``: a
    remote workspace). Never raises: without those, or when a batch fails, the
    files it did not deliver are left to the caller's file-by-file copy.
    """
    export = getattr(src, "export_files", None)
    file_sizes = getattr(src, "file_sizes", None)
    extract = getattr(dst, "extract_tar", None)
    run = getattr(dst, "exec_command", None)
    if not all(callable(op) for op in (export, file_sizes, extract, run)):
        return set()
    if len(files) < BATCH_MIN_FILES:
        return set()
    done: set[str] = set()
    try:
        sizes = file_sizes()
        for batch in _plan_batches(sizes, files):
            if len(batch) < BATCH_MIN_FILES:
                continue
            done |= _copy_one_batch(export, extract, run, dst, batch, sizes)
    except Exception:
        logger.warning(
            "Seed: a batch copy failed after %d file(s); the rest is copied "
            "file by file",
            len(done),
            exc_info=True,
        )
    return done


def _copy_one_batch(
    export: Callable[..., None],
    extract: Callable[..., None],
    run: Callable[..., str],
    dst: "WorkspaceBackend",
    batch: "List[str]",
    sizes: Mapping[str, int],
) -> "set[str]":
    """One batch: store → local staging → one tar stream → one listing."""
    staging = tempfile.mkdtemp(prefix="srw-upgrade-copy-")
    try:
        export(batch, staging)
        arrived: list[tuple[str, str]] = []
        for rel in batch:
            local = os.path.join(staging, *rel.split("/"))
            if (
                os.path.isfile(local)
                and not os.path.islink(local)
                and os.path.getsize(local) == sizes[rel]
            ):
                arrived.append((rel, local))
        if not arrived:
            return set()
        now = int(time.time())

        def write_archive(sink: Any) -> None:
            with tarfile.open(
                fileobj=sink, mode="w|", format=tarfile.PAX_FORMAT
            ) as archive:
                for rel, local in arrived:
                    info = tarfile.TarInfo(rel)
                    info.size = sizes[rel]
                    # What SFTP's create asks for; the remote umask decides.
                    info.mode = 0o666
                    info.mtime = now
                    with open(local, "rb") as handle:
                        archive.addfile(info, handle)

        extract(write_archive)
        present = _destination_files(run, dst, [rel for rel, _ in arrived])
        return {rel for rel, _ in arrived if rel in present}
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def _destination_files(
    run: Callable[..., str], dst: "WorkspaceBackend", rels: "List[str]"
) -> "set[str]":
    """Which regular files exist in the destination under the top-level names
    of ``rels``: one listing instead of one existence check a file."""
    tops = sorted({rel.split("/", 1)[0] for rel in rels})
    command = "cd {root} && find {tops} -type f -print0".format(
        root=shlex.quote(dst.root),
        tops=" ".join(shlex.quote(f"./{top}") for top in tops),
    )
    listing = run(command, timeout=120)
    return {
        entry[2:] if entry.startswith("./") else entry
        for entry in listing.split("\0")
        if entry
    }


def _size_over_limit(
    src: "WorkspaceBackend", rel: str, limit: int | None
) -> int | None:
    """``rel``'s size when it is over ``limit``; None otherwise or unknown."""
    if limit is None:
        return None
    try:
        size = int(src.stat(rel))
    except Exception:
        return None
    return size if size > limit else None


def upgrade_seed_source(backend: Any) -> Any:
    """The source a workspace upgrade's hot-swap seed reads (C2).

    A live ``virtual`` backend reads at most ``DEFAULT_MAX_READ_BYTES`` (50
    MiB) a file, while uploads into it allow
    :data:`VIRTUAL_UPLOAD_MAX_FILE_BYTES`: the seed reads through a sibling
    over the same store and prefix with the upload ceiling, so every file a
    user could upload is copied. Any other backend is returned as it is.
    """
    from agent.core.backends.virtual import VirtualWorkspaceBackend

    real = unwrap_backend(backend)
    if isinstance(real, VirtualWorkspaceBackend):
        return real.with_max_read_bytes(VIRTUAL_UPLOAD_MAX_FILE_BYTES)
    return backend


def reported_skipped_files(names: "List[str]") -> "List[str]":
    """The skipped file names a ``.complete`` frame or receipt carries."""
    return list(names[:SKIPPED_FILES_REPORTED])


def seed_from_lite_workspace(
    workspace: Mapping[str, Any],
    *,
    owner_id: str,
    destination: "WorkspaceBackend",
    exclude: "Callable[[str], bool] | None" = None,
    oversized: "List[str] | None" = None,
) -> int:
    """Copy an old lite workspace (``virtual`` mounts or ``none``) into ``destination``.

    Shared by the stateless container upgrade (C1) and the VM upgrade's
    recovery copy (C2). ``none`` has nothing durable to copy. A file over
    :data:`VIRTUAL_UPLOAD_MAX_FILE_BYTES` is skipped with a warning (and
    appended to ``oversized`` when given); the old prefix keeps it.
    """
    from types import SimpleNamespace

    from agent.core.backends.factory import create_lite_backend

    backend = workspace.get("backend")
    if backend == "none":
        return 0
    if backend != "virtual":
        raise ValueError(f"cannot seed from a {backend!r} workspace")
    # The workspace prefix only: a Session's cloud folders (the entries after
    # the first mount) are bound again by the Container as mounts, never
    # copied into its PVC (features/cloud_folders_on_virtual_sessions.md).
    source = create_lite_backend(
        SimpleNamespace(backend="virtual", mounts=list(workspace.get("mounts") or [])),
        job_id=owner_id,
        max_read_bytes=VIRTUAL_UPLOAD_MAX_FILE_BYTES,
        cloud_folders=False,
    )
    # This reader is the copy's own and nothing writes the old prefix during
    # an upgrade, so one listing answers the walk and every size.
    source.begin_read_cache()
    try:
        return seed_workspace(
            source,
            destination,
            exclude=exclude,
            max_file_bytes=VIRTUAL_UPLOAD_MAX_FILE_BYTES,
            oversized=oversized,
        )
    finally:
        source.end_read_cache()
