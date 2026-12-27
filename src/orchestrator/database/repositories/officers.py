"""The officer loop's store: the two automations of an officer and the jobs
they fire.

An officer of a project is a pair of rows in ``automations`` with the same
``project_id`` and ``officer`` name: ``officer_role = 'wake'`` (a scheduled
check) and ``officer_role = 'worker'``. ``orchestrator.services.officer_loop``
holds the rules; this module holds the statements. Every function takes the
caller's connection, because the loop's reads and writes for one officer are
one transaction on the wake row's lock.

knowledge-base/knowledge/features/officer_wake_gate_and_worker.md §2.4.

**Literals, in step with the index.** :data:`UNFINISHED_STATUSES` is the
status list of the partial unique index ``uq_jobs_unfinished_officer_worker``
(migration ``0607_jobs_unfinished_officer_worker_uniq.notx.sql``) and of its
replay step 0605. The list is written into the statements as literals, never
as a bind parameter, so the planner can use the index. A change to the list
needs a new index migration (``tests/test_officer_loop.py`` compares the
texts).

**What is trusted.** A job is an officer's by ``jobs.automation_id`` and
``jobs.officer_role``, which only ``PostgresDB.create_job`` writes, from
``services.automations.create_job_from_automation``. No statement here reads
``jobs.context`` to decide whose a job is.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import datetime
from typing import Any
from uuid import UUID

from shared.operator_pause_hold import joined_queued_feedback

ROLE_WAKE = "wake"
ROLE_WORKER = "worker"

#: The statuses in which a job can still run. ``pending_review`` is left out
#: on purpose: a person will look at that job, and the officer does not wait
#: for it.
UNFINISHED_STATUSES: tuple[str, ...] = (
    "created",
    "processing",
    "paused",
    "reviewing",
    "waiting",
    "waiting_for_reply",
)
_UNFINISHED_SQL = "(" + ", ".join(f"'{status}'" for status in UNFINISHED_STATUSES) + ")"

#: On the wake row's ``officer_state``: the id of the last wake job the loop
#: has read (acted on).
STATE_LAST_READ_WAKE_JOB = "last_read_wake_job_id"
#: On the worker row's ``officer_state``: one run asked for from outside
#: while a worker job was unfinished, ``{prompt, fired_by, at}``.
STATE_WAITING_TRIGGER = "waiting"
# References only; reply bodies stay in message_log.
STATE_PENDING_REPLIES = "pending_replies"

#: The JSONB columns of an ``automations`` row, decoded for every reader.
AUTOMATION_JSON_COLUMNS: tuple[str, ...] = (
    "config_override",
    "event_filter",
    "job_shape",
    "officer_settings",
    "officer_state",
)


def decode_automation_row(row: Any) -> dict[str, Any] | None:
    """An ``automations`` record as a dict with its JSONB columns decoded;
    None for no row. ``PostgresDB._automation_row_to_dict`` is this function."""
    if row is None:
        return None
    out = dict(row)
    for column in AUTOMATION_JSON_COLUMNS:
        value = out.get(column)
        if isinstance(value, str):
            try:
                out[column] = json.loads(value)
            except (TypeError, ValueError):
                pass
    return out


def officer_state(row: Mapping[str, Any] | None) -> dict[str, Any]:
    """The row's ``officer_state`` as a dict (empty for none)."""
    state = (row or {}).get("officer_state")
    return dict(state) if isinstance(state, Mapping) else {}


async def officers_with_work(conn: Any, now: datetime | None = None) -> list[str]:
    """The wake automations the loop has something to do for: the last wake
    check has not been read, or a run from outside waits and the worker is
    switched on, or the worker may need attention. Include held officers
    with overdue jobs. An officer at rest costs one statement per pass."""
    rows = await conn.fetch(
        f"""
        SELECT wake.id
          FROM automations wake
          LEFT JOIN automations worker
            ON worker.project_id = wake.project_id
           AND worker.officer = wake.officer
           AND worker.officer_role = '{ROLE_WORKER}'
          LEFT JOIN jobs latest ON latest.id = worker.last_job_id
         WHERE wake.officer_role = '{ROLE_WAKE}'
           AND (
                (wake.last_job_id IS NOT NULL
                 AND wake.last_job_id::text IS DISTINCT FROM
                     wake.officer_state->>'{STATE_LAST_READ_WAKE_JOB}')
                OR (wake.enabled AND worker.enabled AND wake.last_job_id IS NOT NULL
                    AND NOT (wake.officer_state ? 'wake_health'))
                OR (worker.enabled
                    AND worker.officer_state ? '{STATE_WAITING_TRIGGER}')
                OR (worker.enabled
                    AND jsonb_array_length(COALESCE(
                        worker.officer_state->'{STATE_PENDING_REPLIES}', '[]'::jsonb)) > 0)
                OR (wake.enabled AND worker.enabled AND EXISTS (
                    SELECT 1 FROM jsonb_each_text(jsonb_build_object(
                        'checks', wake.officer_state->'wake_health'->>'check_job',
                        'fires', wake.officer_state->'wake_health'->>'fire_slot'
                    )) alert(problem, streak)
                    WHERE alert.streak IS NOT NULL AND NOT EXISTS (
                        SELECT 1 FROM notifications n
                        WHERE n.recipient_kind = 'user' AND n.recipient_id = wake.owner_id
                          AND n.dedup_key = 'officer_wake_failing:' || wake.id::text
                              || ':' || alert.problem || ':' || alert.streak
                    )
                ))
                OR (latest.status = 'failed' AND (
                    SELECT count(*) = 3 AND bool_and(recent.status = 'failed')
                    FROM (
                        SELECT j.status FROM jobs j
                        WHERE j.automation_id = worker.id AND j.officer_role = 'worker'
                          AND j.status NOT IN {_UNFINISHED_SQL}
                        ORDER BY j.created_at DESC, j.id DESC LIMIT 3
                    ) recent
                ))
                OR EXISTS (
                    SELECT 1 FROM jobs j
                     WHERE j.automation_id = worker.id AND j.officer_role = 'worker'
                       AND j.status IN {_UNFINISHED_SQL}
                       AND j.created_at <= COALESCE($1::timestamptz, now())
                           - make_interval(hours => COALESCE(
                                 (worker.officer_settings->>'still_running_hours')::int, 24))
                       AND NOT EXISTS (
                           SELECT 1 FROM notifications n
                            WHERE n.recipient_kind = 'user' AND n.recipient_id = worker.owner_id
                              AND n.dedup_key = 'officer_still_running:' || j.id::text)
                )
           )
         ORDER BY wake.id
        """,
        now,
    )
    return [str(row["id"]) for row in rows]


async def set_wake_health(conn: Any, wake_id: Any, health: Mapping[str, Any]) -> None:
    """Merge only this state key; the caller holds the wake row lock."""
    await conn.execute(
        """UPDATE automations SET officer_state = officer_state
               || jsonb_build_object('wake_health', $2::jsonb) WHERE id = $1""",
        UUID(str(wake_id)),
        json.dumps(health),
    )


async def last_ended_wake_jobs(conn: Any, wake_id: Any, count: int) -> list[str]:
    """The newest ended wake checks, newest first. Ids only: what a job
    answered is read through ``get_job``, because the outcomes it declares
    are in its execution record and not on the jobs row."""
    rows = await conn.fetch(
        f"""SELECT id FROM jobs
             WHERE automation_id = $1 AND officer_role = 'wake'
               AND status NOT IN {_UNFINISHED_SQL}
             ORDER BY created_at DESC, id DESC LIMIT $2""",
        UUID(str(wake_id)),
        count,
    )
    return [str(row["id"]) for row in rows]


async def pending_wake_alerts(
    conn: Any, wake: Mapping[str, Any]
) -> list[tuple[str, str]]:
    """Read the current state after this pass's writes; retry failed notices."""
    rows = await conn.fetch(
        """SELECT alert.problem, alert.streak FROM automations wake,
                LATERAL jsonb_each_text(jsonb_build_object(
                    'checks', wake.officer_state->'wake_health'->>'check_job',
                    'fires', wake.officer_state->'wake_health'->>'fire_slot'
                )) alert(problem, streak)
            WHERE wake.id = $1 AND wake.enabled
              AND EXISTS (SELECT 1 FROM automations worker
                   WHERE worker.project_id = wake.project_id
                     AND worker.officer = wake.officer
                     AND worker.officer_role = 'worker' AND worker.enabled)
              AND alert.streak IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM notifications n
                 WHERE n.recipient_kind = 'user' AND n.recipient_id = wake.owner_id
                   AND n.dedup_key = 'officer_wake_failing:' || wake.id::text
                       || ':' || alert.problem || ':' || alert.streak
            )""",
        UUID(str(wake["id"])),
    )
    return [(row["problem"], row["streak"]) for row in rows]


async def worker_alerts(
    conn: Any, worker: Mapping[str, Any], now: datetime, hours: int
) -> tuple[UUID | None, UUID | None]:
    """Recheck under the row lock. Return the overdue job and the third
    failure since the last non-failure. A streak can cross several ticks
    or pass three jobs while the scheduler is down. Its key stays stable.
    """
    row = await conn.fetchrow(
        f"""
        WITH last_break AS (
            SELECT created_at, id FROM jobs
             WHERE automation_id = $1 AND officer_role = 'worker'
               AND status NOT IN {_UNFINISHED_SQL} AND status <> 'failed'
             ORDER BY created_at DESC, id DESC LIMIT 1
        ), third_failure AS (
            SELECT j.id FROM jobs j
             WHERE j.automation_id = $1 AND j.officer_role = 'worker'
               AND j.status = 'failed'
               AND (j.created_at, j.id) > (
                   COALESCE((SELECT created_at FROM last_break), '-infinity'::timestamptz),
                   COALESCE((SELECT id FROM last_break), '00000000-0000-0000-0000-000000000000'::uuid))
             ORDER BY j.created_at, j.id OFFSET 2 LIMIT 1
        )
        SELECT (
            SELECT j.id FROM jobs j
             WHERE j.automation_id = $1 AND j.officer_role = 'worker'
               AND j.status IN {_UNFINISHED_SQL}
               AND j.created_at <= $2::timestamptz - make_interval(hours => $3)
               AND NOT EXISTS (
                   SELECT 1 FROM notifications n
                    WHERE n.recipient_kind = 'user' AND n.recipient_id = $4
                      AND n.dedup_key = 'officer_still_running:' || j.id::text)
        ) AS overdue, (
            SELECT f.id FROM third_failure f
             WHERE NOT EXISTS (
                 SELECT 1 FROM notifications n
                  WHERE n.recipient_kind = 'user' AND n.recipient_id = $4
                    AND n.dedup_key = 'officer_failing:' || f.id::text)
        ) AS failing
        """,
        worker["id"],
        now,
        hours,
        worker["owner_id"],
    )
    return row["overdue"], row["failing"]


async def lock_wake_automation(
    conn: Any, automation_id: str | UUID
) -> dict[str, Any] | None:
    """An officer's wake row, locked for this transaction; None when it is
    gone, is not a wake row, or another replica holds it (``SKIP LOCKED``:
    that replica is doing this officer's pass or firing its check)."""
    return decode_automation_row(
        await conn.fetchrow(
            f"""
            SELECT * FROM automations
             WHERE id = $1 AND officer_role = '{ROLE_WAKE}'
               FOR UPDATE SKIP LOCKED
            """,
            UUID(str(automation_id)),
        )
    )


async def lock_worker_automation(
    conn: Any, *, project_id: Any, officer: str
) -> dict[str, Any] | None:
    """The officer's worker row, locked. Lock order: wake row, then worker
    row. Run now and the worker's own schedule lock the worker row only, so
    the order cannot cycle."""
    return decode_automation_row(
        await conn.fetchrow(
            f"""
            SELECT * FROM automations
             WHERE project_id = $1 AND officer = $2
               AND officer_role = '{ROLE_WORKER}'
               FOR UPDATE
            """,
            UUID(str(project_id)),
            officer,
        )
    )


async def lock_automation(
    conn: Any, automation_id: str | UUID
) -> dict[str, Any] | None:
    """One automation row, locked (Run now on an officer's row)."""
    return decode_automation_row(
        await conn.fetchrow(
            "SELECT * FROM automations WHERE id = $1 FOR UPDATE",
            UUID(str(automation_id)),
        )
    )


async def unfinished_worker_job(conn: Any, automation_id: str | UUID) -> UUID | None:
    """The worker automation's unfinished job, if it has one. The predicate
    repeats the unique index's, so this is one probe of that index."""
    return await conn.fetchval(
        f"""
        SELECT id FROM jobs
         WHERE automation_id = $1
           AND officer_role = '{ROLE_WORKER}'
           AND status IN {_UNFINISHED_SQL}
         LIMIT 1
        """,
        UUID(str(automation_id)),
    )


async def job_status(conn: Any, job_id: str | UUID) -> str | None:
    """A job's status; None when the job is gone."""
    return await conn.fetchval(
        "SELECT status FROM jobs WHERE id = $1", UUID(str(job_id))
    )


async def mark_wake_job_read(
    conn: Any, wake_automation_id: str | UUID, job_id: str | UUID
) -> None:
    """Record that the loop has acted on this wake job."""
    await conn.execute(
        f"""
        UPDATE automations
           SET officer_state = officer_state
                   || jsonb_build_object('{STATE_LAST_READ_WAKE_JOB}', $2::text),
               updated_at = now()
         WHERE id = $1
        """,
        UUID(str(wake_automation_id)),
        str(job_id),
    )


async def set_waiting_trigger(
    conn: Any, worker_automation_id: str | UUID, waiting: Mapping[str, Any]
) -> None:
    """Keep one run asked for from outside until the running job has ended."""
    await conn.execute(
        f"""
        UPDATE automations
           SET officer_state = officer_state
                   || jsonb_build_object('{STATE_WAITING_TRIGGER}', $2::jsonb),
               updated_at = now()
         WHERE id = $1
        """,
        UUID(str(worker_automation_id)),
        json.dumps(dict(waiting)),
    )


async def clear_waiting_trigger(conn: Any, worker_automation_id: str | UUID) -> None:
    await conn.execute(
        f"""
        UPDATE automations
           SET officer_state = officer_state - '{STATE_WAITING_TRIGGER}',
               updated_at = now()
         WHERE id = $1
        """,
        UUID(str(worker_automation_id)),
    )


async def set_pending_replies(conn: Any, worker_id: Any, replies: list[dict]) -> None:
    """Replace the queue under the worker row lock, preserving other state."""
    await conn.execute(
        f"""UPDATE automations
               SET officer_state = officer_state - '{STATE_PENDING_REPLIES}'
                   || $2::jsonb, updated_at = now()
             WHERE id = $1""",
        UUID(str(worker_id)),
        json.dumps({STATE_PENDING_REPLIES: replies} if replies else {}),
    )


async def lock_reply_job(conn: Any, job_id: str) -> Any:
    """Serialize carry-over with delivery acknowledgements and job deletion."""
    # Completion and resume controls also take queue before job, even when
    # the pinned lane has no queue row.
    await conn.fetchrow(
        "SELECT unit_id FROM run_queue WHERE unit_id = $1 FOR UPDATE", UUID(job_id)
    )
    return await conn.fetchrow(
        "SELECT status, context FROM jobs WHERE id = $1 FOR UPDATE", UUID(job_id)
    )


async def reply_feedback_started(conn: Any, ref: Mapping[str, Any]) -> bool:
    """Resume feedback counts as read once a later start is confirmed.

    Feedback has no consumed_replies acknowledgement on the pinned lane.
    Missing start records conservatively leave the answer unread.
    """
    return bool(
        await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM run_record_starts "
            "WHERE job_id = $1 AND started_at > $2::timestamptz "
            "AND ((lane = 'pinned' AND start_kind = 'resume' "
            "AND agent->>'ownership_confirmed' = 'true') "
            "OR (lane = 'stateless' AND start_kind = 'batch')))",
            UUID(ref["job_id"]),
            datetime.fromisoformat(ref["resume_after"]),
        )
    )


async def settle_earlier_feedback(
    conn: Any, pending: list[dict], job_id: str, queued: str
) -> list[dict]:
    """The queue after a new answer became the job's resume feedback.

    Earlier feedback of the same job that a start has read is dropped. What
    the new feedback replaced is marked: a later start does not deliver it.
    """
    settled = []
    for ref in pending:
        if ref.get("job_id") == job_id and ref.get("resume_feedback"):
            if not ref.get("overwritten"):
                if await reply_feedback_started(conn, ref):
                    continue
                text = await conn.fetchval(
                    "SELECT message FROM message_log WHERE id = $1",
                    UUID(ref["message_id"]),
                )
                if text and joined_queued_feedback(queued, text) != queued:
                    ref = {**ref, "overwritten": True}
        settled.append(ref)
    return settled


async def reply_messages(conn: Any, ref: Mapping[str, Any]) -> Any:
    """Read both messages, keeping deletions behind the handoff transaction.

    ``earlier`` holds the thread's last three messages before the answer,
    newest first: a person can answer an older one.
    """
    return await conn.fetchrow(
        "SELECT reply.message, original.subject, "
        "ARRAY(SELECT sent.message FROM message_log sent "
        "WHERE sent.job_id = $3 AND sent.thread_id = $4 "
        "AND sent.direction = 'outbound' AND sent.created_at <= reply.created_at "
        "ORDER BY sent.created_at DESC, sent.id DESC LIMIT 3) AS earlier "
        "FROM message_log reply JOIN message_log original ON original.id = $2 "
        "WHERE reply.id = $1 AND reply.job_id = $3 AND original.job_id = $3 "
        "AND reply.thread_id = $4 AND original.thread_id = $4 "
        "AND reply.direction = 'inbound' AND original.direction = 'outbound' "
        "FOR SHARE OF reply, original",
        UUID(ref["message_id"]),
        UUID(ref["outbound_id"]),
        UUID(ref["job_id"]),
        ref["thread_id"],
    )


async def remove_reply_delivery(conn: Any, ref: Mapping[str, Any]) -> None:
    """A later resume of the source job must not read a carried answer again."""
    if ref.get("resume_feedback"):
        # Do not erase other feedback appended behind a pause hold.
        await conn.execute(
            "UPDATE jobs SET context = context - ARRAY['queued_feedback', "
            "'queued_feedback_reason', 'queued_feedback_delivery_id']::text[] "
            "WHERE id = $1 AND context->>'queued_feedback_delivery_id' "
            "IS NOT DISTINCT FROM $2::text "
            "AND context->>'queued_feedback' = "
            "(SELECT message FROM message_log WHERE id = $3)",
            UUID(ref["job_id"]),
            ref.get("delivery_id"),
            UUID(ref["message_id"]),
        )
        return
    for key in ("queued_replies", "pending_guidance"):
        await conn.execute(
            "UPDATE jobs SET context = jsonb_set(COALESCE(context, '{}'::jsonb), "
            "ARRAY[$2::text], COALESCE((SELECT jsonb_agg(e) FROM jsonb_array_elements("
            "COALESCE(context->$2::text, '[]'::jsonb)) e WHERE e->>'id' IS DISTINCT FROM $3), '[]'::jsonb)) "
            "WHERE id = $1",
            UUID(ref["job_id"]),
            key,
            ref["delivery_id"],
        )


async def project_archived(conn: Any, project_id: Any) -> bool:
    return bool(
        await conn.fetchval(
            "SELECT lower(status) = 'archived' FROM projects WHERE id = $1",
            UUID(str(project_id)),
        )
    )


async def set_last_status(
    conn: Any, automation_id: str | UUID, text: str | None
) -> None:
    """Why the officer did not run, where the Automations page shows it."""
    await conn.execute(
        """
        UPDATE automations
           SET last_status = $2, updated_at = now()
         WHERE id = $1
        """,
        UUID(str(automation_id)),
        text,
    )


# --------------------------------------------------------------------------
# Setting an officer up: its two rows, written together
# --------------------------------------------------------------------------

#: The columns an officer's set-up writes on each of its two rows. A fixed
#: list: the statements below are built from it, never from a caller's keys.
OFFICER_ROW_COLUMNS: tuple[str, ...] = (
    "name",
    "description",
    "trigger_type",
    "cron_expr",
    "timezone",
    "catchup_window_seconds",
    "enabled",
    "expert",
    "expert_id",
    "prompt",
    "config_override",
    "autonomy",
    "priority",
    "max_chain_depth",
    "max_fires_per_day",
    "next_run_at",
    "job_shape",
    "officer_settings",
    "memory_id",
)
_JSON_ROW_COLUMNS = frozenset({"config_override", "job_shape", "officer_settings"})
_UUID_ROW_COLUMNS = frozenset({"expert_id", "memory_id"})


def _row_value(column: str, value: Any) -> Any:
    if column in _JSON_ROW_COLUMNS:
        return json.dumps(value or {})
    if column in _UUID_ROW_COLUMNS:
        return UUID(str(value)) if value else None
    return value


def _placeholder(column: str, position: int) -> str:
    return f"${position}::jsonb" if column in _JSON_ROW_COLUMNS else f"${position}"


async def officer_rows(
    conn: Any, project_id: Any, name: str | None = None
) -> list[dict[str, Any]]:
    """The officer rows of a project (one officer's with ``name``), ordered
    by officer and role: each officer's wake row comes before its worker."""
    rows = await conn.fetch(
        """
        SELECT a.*, j.status AS last_job_status, j.created_at AS last_job_created_at,
               j.freeze_data->>'outcome' AS last_outcome, m.name AS memory_name
          FROM automations a
          LEFT JOIN jobs j ON j.id = a.last_job_id AND j.automation_id = a.id
          LEFT JOIN agent_memories m ON m.id = a.memory_id AND m.deleted_at IS NULL
         WHERE a.project_id = $1 AND a.officer IS NOT NULL
           AND ($2::text IS NULL OR a.officer = $2)
         ORDER BY a.officer, a.officer_role
        """,
        UUID(str(project_id)),
        name,
    )
    return [decode_automation_row(row) for row in rows]


async def lock_officer_rows(
    conn: Any, project_id: Any, name: str
) -> dict[str, dict[str, Any]]:
    """One officer's rows by role, locked, wake before worker (the loop's
    lock order)."""
    rows = await conn.fetch(
        """
        SELECT * FROM automations
         WHERE project_id = $1 AND officer = $2
         ORDER BY officer_role
           FOR UPDATE
        """,
        UUID(str(project_id)),
        name,
    )
    return {row["officer_role"]: decode_automation_row(row) for row in rows}


async def insert_officer_row(
    conn: Any,
    *,
    owner_id: Any,
    project_id: Any,
    officer: str,
    role: str,
    fields: Mapping[str, Any],
) -> dict[str, Any]:
    columns = [column for column in OFFICER_ROW_COLUMNS if column in fields]
    names = ["owner_id", "project_id", "officer", "officer_role", *columns]
    values = [
        UUID(str(owner_id)),
        UUID(str(project_id)),
        officer,
        role,
        *(_row_value(column, fields[column]) for column in columns),
    ]
    placeholders = ["$1", "$2", "$3", "$4"] + [
        _placeholder(column, position) for position, column in enumerate(columns, 5)
    ]
    row = await conn.fetchrow(
        f"INSERT INTO automations ({', '.join(names)}) "
        f"VALUES ({', '.join(placeholders)}) RETURNING *",
        *values,
    )
    return decode_automation_row(row)


async def update_officer_row(
    conn: Any, automation_id: Any, fields: Mapping[str, Any]
) -> dict[str, Any]:
    columns = [column for column in OFFICER_ROW_COLUMNS if column in fields]
    sets = [
        f"{column} = {_placeholder(column, position)}"
        for position, column in enumerate(columns, 2)
    ]
    row = await conn.fetchrow(
        f"UPDATE automations SET {', '.join([*sets, 'updated_at = now()'])} "
        "WHERE id = $1 RETURNING *",
        UUID(str(automation_id)),
        *(_row_value(column, fields[column]) for column in columns),
    )
    return decode_automation_row(row)


async def delete_officer_rows(
    conn: Any, project_id: Any, name: str, *, delete_memory: bool = False
) -> int:
    """Remove both rows of an officer. Their jobs stay, as for any deleted
    automation, and so does its memory unless ``delete_memory`` says
    otherwise and nothing else has it. Returns the number of rows removed."""
    from orchestrator.database.repositories import agent_memories

    await lock_officer_rows(conn, project_id, name)
    deleted = await conn.fetch(
        "DELETE FROM automations WHERE project_id = $1 AND officer = $2 "
        "RETURNING memory_id",
        UUID(str(project_id)),
        name,
    )
    if delete_memory:
        for memory_id in {row["memory_id"] for row in deleted if row["memory_id"]}:
            if not await conn.fetchval(
                "SELECT true FROM automations WHERE memory_id = $1 LIMIT 1", memory_id
            ):
                await agent_memories.delete_memory(conn, memory_id)
    return len(deleted)


__all__ = [
    "AUTOMATION_JSON_COLUMNS",
    "OFFICER_ROW_COLUMNS",
    "ROLE_WAKE",
    "ROLE_WORKER",
    "STATE_LAST_READ_WAKE_JOB",
    "STATE_PENDING_REPLIES",
    "STATE_WAITING_TRIGGER",
    "UNFINISHED_STATUSES",
    "clear_waiting_trigger",
    "decode_automation_row",
    "delete_officer_rows",
    "insert_officer_row",
    "job_status",
    "lock_automation",
    "lock_officer_rows",
    "lock_wake_automation",
    "lock_worker_automation",
    "mark_wake_job_read",
    "officer_rows",
    "officer_state",
    "officers_with_work",
    "set_last_status",
    "set_pending_replies",
    "set_waiting_trigger",
    "unfinished_worker_job",
    "update_officer_row",
]
