"""Deletes the files uploaded for jobs that no job uses.

``POST /api/uploads`` (``orchestrator.uploads``) keeps each upload in its own
directory on the orchestrator's volume, and a job refers to it by id. Only a
``DELETE`` ever removed one, so an upload whose job was never created, or was
deleted since, stayed for good. This sweep removes an upload when nothing has
used it for ``UPLOAD_RETENTION_DAYS`` days (default 7, 0 = never).

What counts as use:

* A stored job names it: ``jobs.context`` carries the three ids of a job's
  documents, config and instructions. The status does not matter, because an
  old job can be resumed and then reads its config upload again.
* Work that is defined but has not run names it: automations, manifests,
  benches, sessions. None of them has a field for an upload today, so they are
  read as text; an id in a brief or in free data counts.
* A job was submitted with it a moment ago: the admission touches the upload
  (``authorize_upload_reference``), so one between its check and its row is
  young again.

A session's own attachments are not here. They go into the session's workspace
(``services.thread_uploads``) and end with it.

Anything else in the directory, such as a name ``upload_files`` never gave, is
left alone. If the references cannot be read, nothing is deleted in that pass.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

from orchestrator import uploads
from orchestrator.services.env_int import env_int

logger = logging.getLogger(__name__)

_DAY_S = 24 * 60 * 60

# One pass over the text for all ids, however many uploads are old enough.
_REFERENCED_IDS_SQL = """
SELECT DISTINCT found[1] AS upload_id
FROM (
    SELECT context::text AS body FROM jobs
    UNION ALL SELECT config_override::text FROM jobs
    UNION ALL SELECT to_jsonb(automations)::text FROM automations
    UNION ALL SELECT to_jsonb(bench_runs)::text FROM bench_runs
    UNION ALL SELECT document::text FROM srw_resources
    UNION ALL SELECT document::text FROM srw_execution_specs
    UNION ALL SELECT metadata::text FROM threads
    UNION ALL SELECT request::text FROM scheduled_jobs
) AS stored, regexp_matches(stored.body, $1, 'g') AS found
"""


@dataclass(frozen=True)
class UploadSweep:
    """What one pass did."""

    deleted: int = 0
    freed_bytes: int = 0
    in_use: int = 0


def _entries(upload: Path) -> list[os.stat_result]:
    """The directory and its files (an upload is flat), without following a link."""
    return [upload.lstat(), *(entry.lstat() for entry in upload.iterdir())]


def _is_unused_since(upload: Path, cutoff: float) -> bool:
    try:
        return max(entry.st_mtime for entry in _entries(upload)) < cutoff
    except OSError:
        return False


def _old_uploads(root: Path, cutoff: float) -> list[Path]:
    """The uploads in ``root`` that nothing touched since ``cutoff``."""
    if not root.is_dir():
        return []
    return [
        entry
        for entry in sorted(root.iterdir())
        if uploads.is_upload_id(entry.name)
        and entry.is_dir()
        and not entry.is_symlink()
        and _is_unused_since(entry, cutoff)
    ]


def _delete(unused: Iterable[Path], cutoff: float) -> tuple[int, int]:
    deleted = freed = 0
    for upload in unused:
        # Asked again: a job may have been submitted with it since the listing.
        if not _is_unused_since(upload, cutoff):
            continue
        try:
            size = sum(entry.st_size for entry in _entries(upload)[1:])
            # Without its metadata an upload is not served and no job can take
            # it, so a delete that stops half way leaves nothing broken in use.
            (upload / "metadata.json").unlink(missing_ok=True)
            shutil.rmtree(upload)
        except OSError as exc:
            logger.warning("Could not delete the unused upload %s: %s", upload, exc)
            continue
        deleted += 1
        freed += size
        logger.info("Deleted the unused upload %s (%d bytes)", upload.name, size)
    return deleted, freed


async def delete_unused_uploads(store: Any, *, retention_days: int) -> UploadSweep:
    """Delete every upload nothing has used for ``retention_days`` days."""
    cutoff = time.time() - retention_days * _DAY_S
    old = await asyncio.to_thread(_old_uploads, uploads.UPLOADS_DIR, cutoff)
    if not old:
        return UploadSweep()
    rows = await store.fetch(_REFERENCED_IDS_SQL, uploads.UPLOAD_ID_PATTERN)
    referenced = {row["upload_id"] for row in rows}
    unused = [upload for upload in old if upload.name not in referenced]
    deleted, freed = await asyncio.to_thread(_delete, unused, cutoff)
    return UploadSweep(deleted, freed, in_use=len(old) - len(unused))


async def upload_retention_loop(shutdown_event: asyncio.Event, *, store: Any) -> None:
    """Run the sweep once a day; with 0 days, wait for the shutdown instead."""
    days = env_int("UPLOAD_RETENTION_DAYS", 7)
    if days <= 0:
        logger.info("Unused uploads are kept (UPLOAD_RETENTION_DAYS=%d)", days)
        await shutdown_event.wait()
        return
    logger.info("Upload sweep started (unused uploads kept for %d days)", days)
    while not shutdown_event.is_set():
        try:
            sweep = await delete_unused_uploads(store, retention_days=days)
            if sweep.deleted or sweep.in_use:
                logger.info(
                    "Upload sweep: deleted %d unused uploads, freed %.1f MB; "
                    "%d older ones are in use",
                    sweep.deleted,
                    sweep.freed_bytes / 1_000_000,
                    sweep.in_use,
                )
        except Exception as exc:
            logger.warning("Upload sweep failed, nothing was deleted: %s", exc)
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=_DAY_S)
        except asyncio.TimeoutError:
            pass
