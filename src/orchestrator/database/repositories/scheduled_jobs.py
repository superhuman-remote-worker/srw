"""The rows of jobs that are planned for later (``scheduled_jobs``).

``orchestrator.services.scheduled_jobs`` holds the rules; this module holds the
statements. Every statement is one short transaction of its own: a job is never
started while one of them is open.

**Has it started?** The answer is in ``job_create_keys``, not in ``state``. The
key ``scheduled:<id>`` is written by the transaction that inserts the job, so
it is there exactly when the job is, also when the process died before it could
write ``started`` here.

**An officer's line.** A row with an ``automation_id`` is a run of that
officer's worker: one it planned itself, or one asked for from outside while it
was busy. Those that are due form a line, the earliest first. The officer's pass
(``services.officer_loop``) starts them one after another on the worker row's
lock; the loop of ``services.scheduled_jobs`` leaves them alone.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

PLANNED = "planned"
STARTED = "started"
FAILED = "failed"
CANCELLED = "cancelled"
STATES = (PLANNED, STARTED, FAILED, CANCELLED)

#: How long one replica has a row for itself. An admission that takes longer
#: goes on; the key makes sure that the two together create one job.
CLAIM = timedelta(minutes=5)

KEY_PREFIX = "scheduled:"

_NOT_STARTED = f"""NOT EXISTS (
    SELECT 1 FROM job_create_keys k
     WHERE k.caller_id = s.user_id
       AND k.idempotency_key = '{KEY_PREFIX}' || s.id::text)"""
_FREE = "(s.claimed_until IS NULL OR s.claimed_until < now())"
#: What a view of a row says beside the row itself.
_SHOWN = """SELECT s.*, u.display_name AS user_name, p.name AS project_name,
       a.officer, a.enabled AS officer_on, a.max_fires_per_day AS officer_limit,
       (a.fires_today_date = CURRENT_DATE
        AND a.fires_today_count >= a.max_fires_per_day) AS officer_at_limit,
       m.name AS memory_name
  FROM scheduled_jobs s
  JOIN users u ON u.id = s.user_id
  LEFT JOIN projects p ON p.id = s.project_id
  LEFT JOIN automations a ON a.id = s.automation_id
  LEFT JOIN agent_memories m ON m.deleted_at IS NULL
   AND m.id::text = COALESCE(a.memory_id::text, s.request->>'memory')"""


def create_key(scheduled_id: Any) -> str:
    """The idempotency key of the one job this row may start."""
    return f"{KEY_PREFIX}{scheduled_id}"


def _row(record: Any) -> dict[str, Any] | None:
    if record is None:
        return None
    row = dict(record)
    if isinstance(row.get("request"), str):
        row["request"] = json.loads(row["request"])
    return row


async def insert(db: Any, values: Mapping[str, Any]) -> dict[str, Any] | None:
    """Store one planned job. ``None`` when its idempotency key is in use."""
    columns = {**values, "request": json.dumps(values["request"])}
    names = list(columns)
    places = ", ".join(f"${i}" for i in range(1, len(names) + 1))
    return _row(
        await db.fetchrow(
            f"INSERT INTO scheduled_jobs ({', '.join(names)}) VALUES ({places}) "
            "ON CONFLICT (user_id, idempotency_key) DO NOTHING RETURNING *",
            *columns.values(),
        )
    )


async def get(db: Any, scheduled_id: Any) -> dict[str, Any] | None:
    return _row(await db.fetchrow(f"{_SHOWN} WHERE s.id = $1", UUID(str(scheduled_id))))


async def by_key(db: Any, user_id: Any, key: str) -> dict[str, Any] | None:
    return _row(
        await db.fetchrow(
            "SELECT * FROM scheduled_jobs WHERE user_id = $1 AND idempotency_key = $2",
            UUID(str(user_id)),
            key,
        )
    )


async def list_visible(
    db: Any,
    *,
    states: Sequence[str],
    user_id: Any | None,
    project_ids: Sequence[Any] | None,
    project_id: Any | None = None,
    limit: int,
) -> list[dict[str, Any]]:
    """Rows of ``user_id`` or in ``project_ids``, the next one first. With
    neither (``None``) every row: an administrator's view."""
    rows = await db.fetch(
        f"""{_SHOWN}
            WHERE s.state = ANY($1::text[])
              AND (($2::uuid IS NULL AND $3::uuid[] IS NULL)
                   OR s.user_id = $2 OR s.project_id = ANY($3::uuid[]))
              AND ($4::uuid IS NULL OR s.project_id = $4)
            ORDER BY s.start_at, s.id
            LIMIT $5""",
        list(states),
        UUID(str(user_id)) if user_id else None,
        [UUID(str(p)) for p in project_ids] if project_ids is not None else None,
        UUID(str(project_id)) if project_id else None,
        limit,
    )
    return [_row(row) for row in rows]


async def claim_due(db: Any, limit: int) -> list[dict[str, Any]]:
    """Take up to ``limit`` due rows, an officer's left out. ``attempts`` is the
    token of the claim."""
    rows = await db.fetch(
        """UPDATE scheduled_jobs s
              SET claimed_until = now() + $2::interval,
                  attempts = s.attempts + 1,
                  first_try_at = COALESCE(s.first_try_at, now()),
                  updated_at = now()
            WHERE s.id IN (
                SELECT d.id FROM scheduled_jobs d
                 WHERE d.state = 'planned' AND d.next_try_at <= now()
                   AND d.automation_id IS NULL
                   AND (d.claimed_until IS NULL OR d.claimed_until < now())
                 ORDER BY d.next_try_at, d.id
                 LIMIT $1 FOR UPDATE SKIP LOCKED)
        RETURNING s.*""",
        limit,
        CLAIM,
    )
    return [_row(row) for row in rows]


async def confirm_claim(conn: Any, row: Mapping[str, Any]) -> bool:
    """In the transaction that inserts the job: is the row still this try's?

    A try can outlast its claim. The row can then be changed, cancelled or taken
    by another replica, and this one must not start it any more. An UPDATE and
    not a lock: whoever waits for the row looks at the new claim afterwards.
    """
    return bool(
        await conn.fetchval(
            """UPDATE scheduled_jobs SET claimed_until = now() + $3::interval
                WHERE id = $1 AND attempts = $2 AND state = 'planned'
            RETURNING true""",
            row["id"],
            row["attempts"],
            CLAIM,
        )
    )


async def started_job(db: Any, row: Mapping[str, Any]) -> UUID | None:
    """The job an earlier try of this row created, if one got through."""
    return await db.fetchval(
        "SELECT job_id FROM job_create_keys "
        "WHERE caller_id = $1 AND idempotency_key = $2",
        row["user_id"],
        create_key(row["id"]),
    )


async def settle_started(db: Any, row: Mapping[str, Any], job_id: Any) -> None:
    """The job exists, so this is true whatever the row says by now. The job
    holds the request from here on."""
    await db.execute(
        """UPDATE scheduled_jobs
              SET state = 'started', request = '{}'::jsonb, status_text = NULL,
                  job_id = (SELECT id FROM jobs WHERE id = $2),
                  claimed_until = NULL, settled_at = now(), updated_at = now()
            WHERE id = $1 AND state <> 'started'""",
        row["id"],
        UUID(str(job_id)),
    )


async def settle_failed(db: Any, row: Mapping[str, Any], reason: str) -> bool:
    """Not started, and it will not be tried again. ``False`` when another
    replica has the row by now."""
    return bool(
        await db.fetchval(
            """UPDATE scheduled_jobs
                  SET state = 'failed', status_text = $3, claimed_until = NULL,
                      settled_at = now(), updated_at = now()
                WHERE id = $1 AND attempts = $2 AND state = 'planned'
            RETURNING true""",
            row["id"],
            row["attempts"],
            reason,
        )
    )


async def try_again(
    db: Any, row: Mapping[str, Any], *, reason: str, after: timedelta, noticed: bool
) -> datetime | None:
    """Give the row back for a later try. The time of that try, ``None`` when
    another replica has the row by now."""
    return await db.fetchval(
        """UPDATE scheduled_jobs
              SET status_text = $3, claimed_until = NULL,
                  next_try_at = now() + $4::interval,
                  delay_notice_at = CASE WHEN $5 THEN now() ELSE delay_notice_at END,
                  updated_at = now()
            WHERE id = $1 AND attempts = $2 AND state = 'planned'
        RETURNING next_try_at""",
        row["id"],
        row["attempts"],
        reason,
        after,
        noticed,
    )


async def change(
    db: Any, scheduled_id: Any, *, description: str | None, start: Any | None
) -> dict[str, Any] | None:
    """Change a job that has not started. ``None`` when it is starting or has.

    A new time (``start``, a ``shared.start_time.PlannedStart``) also plans one
    again whose start was refused. The row counts one more attempt, so a try
    that outlasted its claim has lost it (:func:`confirm_claim`).
    """
    states = "('planned', 'failed')" if start is not None else "('planned')"
    return _row(
        await db.fetchrow(
            f"""UPDATE scheduled_jobs s
                   SET request = CASE WHEN $2::text IS NULL THEN s.request
                           ELSE s.request || jsonb_build_object('description', $2::text)
                           END,
                       attempts = s.attempts + 1, claimed_until = NULL,
                       updated_at = now(),
                       state = 'planned', settled_at = NULL,
                       start_at = COALESCE($3, s.start_at),
                       timezone = COALESCE($4, s.timezone),
                       start_local = CASE WHEN $3::timestamptz IS NULL
                                          THEN s.start_local ELSE $5 END,
                       next_try_at = COALESCE($3, s.next_try_at),
                       first_try_at = CASE WHEN $3::timestamptz IS NULL
                                           THEN s.first_try_at END,
                       delay_notice_at = CASE WHEN $3::timestamptz IS NULL
                                              THEN s.delay_notice_at END,
                       status_text = CASE WHEN $3::timestamptz IS NULL
                                          THEN s.status_text END
                 WHERE s.id = $1 AND s.state IN {states}
                   AND {_FREE} AND {_NOT_STARTED}
             RETURNING *""",
            UUID(str(scheduled_id)),
            description,
            start.start_at if start is not None else None,
            start.timezone if start is not None else None,
            start.start_local if start is not None else None,
        )
    )


async def cancel(db: Any, scheduled_id: Any) -> dict[str, Any] | None:
    """Cancel a planned job, or clear away one whose start was refused.
    ``None`` when it is starting or has."""
    return _row(
        await db.fetchrow(
            f"""UPDATE scheduled_jobs s
                   SET state = 'cancelled', request = '{{}}'::jsonb,
                       claimed_until = NULL, settled_at = now(), updated_at = now()
                 WHERE s.id = $1 AND s.state IN ('planned', 'failed')
                   AND {_FREE} AND {_NOT_STARTED}
             RETURNING *""",
            UUID(str(scheduled_id)),
        )
    )


async def with_clock_time(db: Any) -> list[dict[str, Any]]:
    """Untried rows that were planned for a clock time, for a new look at the
    zone's rules."""
    return [
        dict(row)
        for row in await db.fetch(
            "SELECT id, start_at, start_local, timezone FROM scheduled_jobs "
            "WHERE state = 'planned' AND start_local IS NOT NULL "
            "AND first_try_at IS NULL"
        )
    ]


async def move_start(db: Any, scheduled_id: Any, old: datetime, new: datetime) -> None:
    await db.execute(
        "UPDATE scheduled_jobs SET start_at = $3, next_try_at = $3, updated_at = now() "
        "WHERE id = $1 AND start_at = $2 AND state = 'planned' "
        "AND first_try_at IS NULL",
        scheduled_id,
        old,
        new,
    )


async def next_in_line(conn: Any, automation_id: Any) -> dict[str, Any] | None:
    """The due run of this officer whose turn it is, locked. The caller holds the
    worker row, so a change or a cancel is what it may wait for."""
    return _row(
        await conn.fetchrow(
            """SELECT * FROM scheduled_jobs
                WHERE automation_id = $1 AND state = 'planned' AND start_at <= now()
                ORDER BY start_at, created_at, id
                LIMIT 1 FOR UPDATE""",
            UUID(str(automation_id)),
        )
    )


async def waiting_in_line(conn: Any, automation_id: Any) -> int:
    """How many runs of this officer are due and have not started."""
    return await conn.fetchval(
        "SELECT count(*) FROM scheduled_jobs "
        "WHERE automation_id = $1 AND state = 'planned' AND start_at <= now()",
        UUID(str(automation_id)),
    )


async def bare_run_waits(conn: Any, automation_id: Any) -> bool:
    """Whether a run without a text of its own is due already. One of those does
    what a second one would do."""
    return await conn.fetchval(
        "SELECT EXISTS (SELECT 1 FROM scheduled_jobs WHERE automation_id = $1 "
        "AND state = 'planned' AND start_at <= now() "
        "AND request->>'description' IS NULL)",
        UUID(str(automation_id)),
    )


async def is_chained(
    conn: Any, *, user_id: Any, job_id: Any | None, thread_id: Any | None
) -> bool:
    """Whether the job or session that plans was itself set off by a planned job.

    A job: one of the jobs it comes from was. A session: a job planned there has
    reported back to it, and no person has written since. For a line of jobs
    that begins in a session, that counts at the time it began.
    """
    sessions: list[tuple[UUID, datetime | None]] = []
    if thread_id:
        sessions.append((UUID(str(thread_id)), None))
    if job_id is not None:
        line = await conn.fetchrow(
            f"""WITH RECURSIVE line AS (
                    SELECT id, creator_job_id, parent_job_id,
                           created_by_thread_id, created_at
                      FROM jobs WHERE id = $1
                    UNION
                    SELECT j.id, j.creator_job_id, j.parent_job_id,
                           j.created_by_thread_id, j.created_at
                      FROM jobs j
                      JOIN line l ON j.id IN (l.creator_job_id, l.parent_job_id))
                SELECT EXISTS (
                           SELECT 1 FROM line l
                             JOIN job_create_keys k
                               ON k.job_id IN (l.id, l.creator_job_id, l.parent_job_id)
                            WHERE k.caller_id = $2
                              AND k.idempotency_key LIKE '{KEY_PREFIX}%') AS planned,
                       ARRAY(SELECT created_by_thread_id FROM line
                              WHERE created_by_thread_id IS NOT NULL
                              ORDER BY id) AS threads,
                       ARRAY(SELECT created_at FROM line
                              WHERE created_by_thread_id IS NOT NULL
                              ORDER BY id) AS began""",
            UUID(str(job_id)),
            UUID(str(user_id)),
        )
        if line["planned"]:
            return True
        sessions += zip(line["threads"], line["began"])
    if not sessions:
        return False
    # A report is an ``event`` that names the job by the start of its id
    # (``services.session_wake``). One that nobody has taken up yet, because a
    # turn is still running, has set off nothing.
    return await conn.fetchval(
        f"""SELECT EXISTS (
                SELECT 1
                  FROM unnest($1::uuid[], $2::timestamptz[]) AS given(thread_id, at)
                 CROSS JOIN LATERAL (
                       SELECT COALESCE(given.at, clock_timestamp()) AS at) AS begin
                  JOIN scheduled_jobs s ON s.planned_by_thread_id = given.thread_id
                  JOIN job_create_keys k ON k.caller_id = s.user_id
                   AND k.idempotency_key = '{KEY_PREFIX}' || s.id::text
                  JOIN thread_messages report ON report.thread_id = given.thread_id
                   AND report.role = 'event' AND report.created_at <= begin.at
                   AND position(left(k.job_id::text, 8) IN report.content) > 0
                  LEFT JOIN thread_input_deliveries d ON d.message_id = report.id
                 WHERE (d.message_id IS NULL OR d.admitted_at <= begin.at)
                   AND NOT EXISTS (
                       SELECT 1 FROM thread_messages said
                        WHERE said.thread_id = given.thread_id
                          AND said.role IN ('human', 'correction')
                          AND said.rewound_at IS NULL
                          AND said.created_at > report.created_at
                          AND said.created_at <= begin.at))""",
        [thread for thread, _ in sessions],
        [began for _, began in sessions],
    )
