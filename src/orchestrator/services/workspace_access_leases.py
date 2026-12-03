"""Access leases: open IDE / SSH connections that keep a workspace's Pod.

Every "now" here is the database clock (``clock_timestamp()``), so the store
and any SQL check in another module agree. Every statement that asks whether
a lease is live, here or in another module, takes the condition from
``live_access_lease_sql``.
"""

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

ACCESS_LEASE_TTL_SECONDS = 120

_OWNER_TABLES = {"job": "jobs", "thread": "threads"}
_ACCESS_KINDS = frozenset({"ide", "ssh", "sftp"})


def live_access_lease_sql(alias: str = "", *, now: str = "clock_timestamp()") -> str:
    """The SQL condition "this lease is live": not closed and not yet expired.

    ``alias`` prefixes the columns (``""`` or ``"l."``). ``now`` is the time
    compared with: the database clock, or a column that holds one reading of
    it for the whole statement (``"c.now"``). Both are SQL written in code,
    never input.
    """
    return f"{alias}closed_at IS NULL AND {alias}expires_at > {now}"


@dataclass(frozen=True, slots=True)
class AccessState:
    live: bool
    last_access_at: datetime | None


async def acquire_access_lease(
    pool,
    *,
    owner_kind: str,
    owner_id: str,
    access_kind: str,
    holder: str,
    runtime_incarnation: str | None,
) -> str:
    """Open or re-open the lease of one holder; return its id.

    Takes the owner's row lock first, so it is ordered against the release
    record and the settle, which take the same lock.
    """
    table = _OWNER_TABLES.get(owner_kind)
    if table is None:
        raise ValueError(f"unknown owner_kind: {owner_kind!r}")
    if access_kind not in _ACCESS_KINDS:
        raise ValueError(f"unknown access_kind: {access_kind!r}")
    owner_uuid = UUID(str(owner_id))
    incarnation = UUID(str(runtime_incarnation)) if runtime_incarnation else None
    async with pool.acquire() as conn, conn.transaction():
        locked = await conn.fetchval(
            f"SELECT id FROM {table} WHERE id = $1 FOR UPDATE", owner_uuid
        )
        if locked is None:
            raise LookupError(f"{owner_kind} {owner_id} does not exist")
        lease_id = await conn.fetchval(
            """
            INSERT INTO workspace_access_leases
                (owner_kind, owner_id, access_kind, holder, runtime_incarnation,
                 acquired_at, renewed_at, expires_at)
            VALUES ($1, $2, $3, $4, $5, clock_timestamp(), clock_timestamp(),
                    clock_timestamp() + make_interval(secs => $6))
            ON CONFLICT (owner_kind, owner_id, access_kind, holder) DO UPDATE
               SET expires_at = clock_timestamp() + make_interval(secs => $6),
                   renewed_at = clock_timestamp(),
                   closed_at = NULL,
                   runtime_incarnation = EXCLUDED.runtime_incarnation
            RETURNING id
            """,
            owner_kind,
            owner_uuid,
            access_kind,
            holder,
            incarnation,
            float(ACCESS_LEASE_TTL_SECONDS),
        )
    return str(lease_id)


async def renew_access_lease(pool, lease_id: str) -> bool:
    """Extend a live lease; False when it is closed, expired or unknown.

    Takes no owner lock.
    """
    async with pool.acquire() as conn:
        renewed = await conn.fetchval(
            f"""
            UPDATE workspace_access_leases
               SET expires_at = clock_timestamp() + make_interval(secs => $2),
                   renewed_at = clock_timestamp()
             WHERE id = $1 AND {live_access_lease_sql()}
            RETURNING id
            """,
            UUID(str(lease_id)),
            float(ACCESS_LEASE_TTL_SECONDS),
        )
    return renewed is not None


async def close_access_lease(pool, lease_id: str) -> None:
    """Record the close time once; a second close keeps the first time."""
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE workspace_access_leases SET closed_at = clock_timestamp() "
            "WHERE id = $1 AND closed_at IS NULL",
            UUID(str(lease_id)),
        )


async def read_access_state_on_conn(
    conn, *, owner_kind: str, owner_id: str
) -> AccessState:
    """Live flag and last-access time over all of one owner's leases."""
    row = await conn.fetchrow(
        f"""
        SELECT COALESCE(bool_or({live_access_lease_sql()}), false) AS live,
               max(COALESCE(closed_at, expires_at)) AS last_access_at
          FROM workspace_access_leases
         WHERE owner_kind = $1 AND owner_id = $2
        """,
        owner_kind,
        UUID(str(owner_id)),
    )
    return AccessState(live=bool(row["live"]), last_access_at=row["last_access_at"])


async def prune_access_leases(pool, *, older_than_hours: int = 24) -> int:
    """Delete leases that ended (or expired) long ago; a live lease stays."""
    async with pool.acquire() as conn:
        deleted = await conn.fetch(
            f"""
            DELETE FROM workspace_access_leases
             WHERE COALESCE(closed_at, expires_at)
                   < clock_timestamp() - make_interval(hours => $1)
               AND NOT ({live_access_lease_sql()})
            RETURNING id
            """,
            int(older_than_hours),
        )
    return len(deleted)
