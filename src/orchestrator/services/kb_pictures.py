"""Pictures in the file index. Count paths for people, claim blobs for work."""

from __future__ import annotations

import asyncpg

from shared.url_safety import is_outside

_PICTURE = r"\.(jpe?g|png|gif|webp)$"
_SUFFIXES = (".jpg", ".jpeg", ".png", ".gif", ".webp")
_CLAIM_SECONDS = 600


def unsupported(kind: str) -> str:
    return f"This format cannot be searched yet ({kind})"


def file_state(path, version, rows, enabled):
    name = path.lower()
    if name.endswith((".heic", ".svg")):
        return {
            "embedding": "failed",
            "error": unsupported(name.rsplit(".", 1)[1].upper()),
        }
    if not name.endswith(_SUFFIXES):
        return None
    row = rows.get((path, version))
    if row and not enabled:
        return {"embedding": "off", "error": None}
    if row and row["ready"]:
        return {"embedding": "ready", "error": None}
    return {
        "embedding": "failed" if row and row["final"] else "pending",
        "error": row["embed_error"] if row else None,
    }


async def file_rows(db, kb_id, stamp):
    try:
        rows = await db.fetch(
            """SELECT f.path, f.blob_sha, v.embedding IS NOT NULL AS ready,
                  v.final, v.embed_error
             FROM knowledge_files f LEFT JOIN knowledge_file_vectors v
               ON v.kb_id=f.kb_id AND v.blob_sha=f.blob_sha AND v.part=0 AND v.stamp=$2
            WHERE f.kb_id=$1 AND f.path ~* $3""",
            kb_id,
            stamp,
            _PICTURE,
        )
    except asyncpg.UndefinedTableError:
        return {}
    return {(r["path"], r["blob_sha"]): r for r in rows}


async def counts(db, kb_id, service):
    """Count picture paths for one base or, in Admin, across all bases."""
    from orchestrator.services.knowledge_index import picture_stamp

    try:
        row = await db.fetchrow(
            r"""WITH files AS (
               SELECT f.path ~* $3 AS supported, f.path ~* '\.(heic|svg)$' AS unsupported,
                      v.embedding IS NOT NULL AS ready, coalesce(v.final, false) AS failed
                 FROM knowledge_files f LEFT JOIN knowledge_file_vectors v
                   ON v.kb_id=f.kb_id AND v.blob_sha=f.blob_sha AND v.part=0 AND v.stamp=$2
                WHERE ($1::uuid IS NULL OR f.kb_id=$1)
           )
           SELECT count(*) AS total,
                  count(*) FILTER (WHERE supported OR unsupported) AS pictures,
                  count(*) FILTER (WHERE supported AND ready) AS ready,
                  count(*) FILTER (WHERE supported AND NOT ready AND NOT failed) AS pending,
                  count(*) FILTER (WHERE unsupported OR (supported AND failed)) AS failed
             FROM files""",
            kb_id,
            picture_stamp(service) if service else None,
            _PICTURE,
        )
    except asyncpg.UndefinedTableError:
        # During an upgrade Git and the notes are still available.
        return dict(total=0, pictures=0, ready=0, pending=0, failed=0)
    return {**row, "pending": row["pending"] if service else 0}


async def summary(db, kb_id, service):
    return {
        **await counts(db, kb_id, service),
        "embedding": "on" if service else "off",
        "model": service.display_label if service else None,
        "outside": await is_outside(service.base_url) if service else None,
    }


async def prune(db, stamp: str | None) -> None:
    """Keep the previous model until every picture in that base is settled."""
    await db.execute(
        """WITH pictures AS (
               SELECT DISTINCT kb_id, blob_sha FROM knowledge_files WHERE path ~* $1
           ), pending AS (
               SELECT DISTINCT p.kb_id FROM pictures p
               LEFT JOIN knowledge_file_vectors v
                 ON v.kb_id=p.kb_id AND v.blob_sha=p.blob_sha AND v.part=0 AND v.stamp=$2
               WHERE v.embedding IS NULL AND NOT coalesce(v.final, false)
           )
           DELETE FROM knowledge_file_vectors v WHERE v.part=0 AND NOT EXISTS (
               SELECT FROM pictures p LEFT JOIN pending USING (kb_id)
                WHERE p.kb_id=v.kb_id AND p.blob_sha=v.blob_sha
                  AND ($2 IS NULL OR v.stamp=$2 OR pending.kb_id IS NOT NULL)
           )""",
        _PICTURE,
        stamp,
    )


async def claim(db, stamp: str):
    """Make missing queue rows. The primary key also arbitrates concurrent inserts."""
    await db.execute(
        """INSERT INTO knowledge_file_vectors (kb_id, blob_sha, stamp)
           SELECT DISTINCT f.kb_id, f.blob_sha, $1::text
             FROM knowledge_files f
            WHERE f.path ~* $2 AND NOT EXISTS (
                SELECT FROM knowledge_file_vectors v
                 WHERE v.kb_id=f.kb_id AND v.blob_sha=f.blob_sha AND v.part=0 AND v.stamp=$1
            )
            ORDER BY 1, 2 ON CONFLICT DO NOTHING""",
        stamp,
        _PICTURE,
    )
    return await db.fetch(
        """WITH pictures AS (
               SELECT DISTINCT ON (kb_id, blob_sha) kb_id, blob_sha, path, size, changed_at
                 FROM knowledge_files WHERE path ~* $2
                ORDER BY kb_id, blob_sha, changed_at DESC NULLS LAST, path
           ), due AS (
               SELECT p.* FROM pictures p
                 JOIN knowledge_file_vectors v USING (kb_id, blob_sha)
                WHERE v.stamp=$1 AND v.part=0 AND v.embedding IS NULL AND NOT v.final
                  AND (v.embed_after IS NULL OR v.embed_after <= now())
                ORDER BY p.changed_at DESC NULLS LAST, p.kb_id, p.path
                LIMIT 4 FOR UPDATE OF v SKIP LOCKED
           ), claimed AS (
               UPDATE knowledge_file_vectors v
                  SET embed_after=clock_timestamp()+make_interval(secs => $3)
                 FROM due d
                WHERE v.kb_id=d.kb_id AND v.blob_sha=d.blob_sha AND v.stamp=$1 AND v.part=0
               RETURNING d.*, v.stamp, v.embed_after, v.embed_attempts, v.embed_error
           ) SELECT claimed.*, w.files_commit
               FROM claimed JOIN kb_index_watermark w USING (kb_id)
              ORDER BY changed_at DESC NULLS LAST, kb_id, path""",
        stamp,
        _PICTURE,
        _CLAIM_SECONDS,
    )


# A slow request cannot finish, defer or release another worker's claim.
_CLAIM = """kb_id=$1 AND blob_sha=$2 AND stamp=$3 AND part=0
             AND embed_after=$4 AND embed_after>clock_timestamp()"""


def key(row):
    return row["kb_id"], row["blob_sha"], row["stamp"], row["embed_after"]


async def release(db, rows) -> None:
    if rows:
        async with db.acquire() as conn:
            await conn.executemany(
                f"UPDATE knowledge_file_vectors SET embed_after=NULL WHERE {_CLAIM}",
                [key(row) for row in rows],
            )


async def finish(db, row, *, vector=None, error=None, attempts=0, delay=None):
    await db.execute(
        f"""UPDATE knowledge_file_vectors v
               SET embedding=$5::halfvec, dimensions=$6, embed_error=$7,
                   embed_attempts=$8, final=$9,
                   embed_after=clock_timestamp()+$10::float8 * interval '1 second'
             WHERE {_CLAIM}
               AND EXISTS (SELECT FROM knowledge_files f
                            WHERE f.kb_id=v.kb_id AND f.blob_sha=v.blob_sha AND f.path ~* $11)""",
        *key(row),
        vector,
        len(vector) if vector else None,
        error,
        attempts,
        error is not None and delay is None,
        delay,
        _PICTURE,
    )


async def current(db, row):
    return await db.fetchval(
        f"""SELECT EXISTS (
               SELECT FROM knowledge_file_vectors v WHERE {_CLAIM}
                 AND EXISTS (SELECT FROM knowledge_files f WHERE f.kb_id=v.kb_id
                             AND f.blob_sha=v.blob_sha AND f.path ~* $5))""",
        *key(row),
        _PICTURE,
    )


async def worked(db, stamp: str) -> bool:
    return await db.fetchval(
        """SELECT EXISTS (SELECT FROM knowledge_file_vectors
             WHERE stamp=$1 AND part=0 AND embedding IS NOT NULL)""",
        stamp,
    )


async def other_failures(db, row, error):
    return await db.fetchval(
        """SELECT EXISTS (SELECT FROM knowledge_file_vectors
             WHERE stamp=$1 AND part=0 AND NOT final AND embed_error=$2
               AND (kb_id, blob_sha) <> ($3::uuid, $4::text))""",
        row["stamp"],
        error,
        row["kb_id"],
        row["blob_sha"],
    )
