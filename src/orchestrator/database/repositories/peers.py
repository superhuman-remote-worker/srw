"""The running agents of one project, as another running agent may see them.

knowledge-base/knowledge/features/agent_to_agent_messages.md §4.1, §4.2. This
module only reads; who may see which of the rows, and how they are worded, is
decided in ``orchestrator.services.peers``.

**Who takes part** is the tool list the run was frozen with
(``srw_execution_specs.resolved``): an agent without ``list_peers`` is on
nobody's list. PostgreSQL unpacks the whole stored document to read it, so the
candidates are chosen first (``MATERIALIZED``) and only theirs is opened.

**Whether a session runs** is the chat's own rule, read through
:func:`.legion_sessions.fetch_sessions`, never ``threads.status`` alone.
**Whether somebody talks to a job** is :func:`~orchestrator.services.\
workspace_sleep_gate.live_talk_sql`: a call can be active while its job is
still ``created``, and the job works on after the caller hung up.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Sequence
from uuid import UUID

from orchestrator.database.repositories.legion import (
    PAUSED_SUDO,
    PAUSED_SYSTEM,
    job_rank_sql,
    paused_kind_sql,
    sql_list,
    text_id,
)
from orchestrator.services.workspace_sleep_gate import live_talk_sql

LIST_TOOL = "list_peers"
MESSAGE_TOOL = "message_peer"

#: Job statuses in which a job is at work, or will go on by itself.
RUNNING_JOB_STATUSES = (
    "processing",
    "reviewing",
    "waiting",
    "waiting_for_reply",
    "created",
    "paused",
)
#: Work of the system about another job, never an agent of its own.
HIDDEN_JOB_ORIGINS = ("bench", "lifecycle")
#: How many of a kind are looked at for the tool. Far above what a project
#: runs at a time; it only bounds the cost.
CANDIDATES = 100

_AGENT_PATH = "spec,execution,expert,inline,runtime,config,resolved,agent"


@dataclass(frozen=True)
class Peer:
    """One running session or job, as facts. Texts in it (names, titles, the
    place a page gave itself) were written by people and agents.

    ``can_be_written``: it has :data:`MESSAGE_TOOL`, so it can answer.
    ``automation_id``: what started the job, or whom a talk with an officer is
    held with. ``talked_to``: the job has or had a talk, whoever is on it now.
    ``on_call``: somebody talks to it now; ``line`` and ``call_since`` are
    that talk's."""

    kind: str
    id: str
    user_id: str | None
    status: str
    title: str | None
    memory_id: str | None
    memory_name: str | None
    expert: str | None
    config_name: str | None
    created_at: datetime | None
    automation_id: str | None = None
    officer: str | None = None
    officer_role: str | None = None
    paused_kind: str | None = None
    talked_to: bool = False
    on_call: bool = False
    transport: str | None = None
    line: str | None = None
    call_since: datetime | None = None
    started_by_session: str | None = None
    started_by_job: str | None = None
    can_be_written: bool = False


def _has_tool_sql(spec: str, tool: str = LIST_TOOL) -> str:
    """The run's stored tool list names this tool, in any group."""
    return (
        f"COALESCE(jsonb_path_exists({spec}.resolved #> '{{{_AGENT_PATH},tools}}', "
        f"'$.*[*] ? (@ == \"{tool}\")'), false)"
    )


def _jobs_sql(where: str, *, taking_part: bool) -> str:
    return f"""
        WITH candidates AS MATERIALIZED (
            SELECT j.id, j.user_id, j.status, j.title, j.memory_id, j.config_name,
                   j.created_at, j.automation_id, j.officer_role,
                   j.created_by_thread_id, j.creator_job_id,
                   CASE WHEN j.status = 'paused' THEN {paused_kind_sql("j")} END
                       AS paused_kind,
                   {live_talk_sql("j.id")} AS on_call,
                   EXISTS (SELECT 1 FROM live_sessions any_talk
                            WHERE any_talk.job_id = j.id) AS talked_to
              FROM jobs j
             WHERE {where}
             ORDER BY on_call DESC, {job_rank_sql("j")}, j.created_at DESC, j.id
             LIMIT {CANDIDATES}
        )
        SELECT c.*, m.name AS memory_name, a.officer,
               spec.resolved #>> '{{{_AGENT_PATH},display_name}}' AS expert,
               {_has_tool_sql("spec", MESSAGE_TOOL)} AS can_be_written,
               talk.transport, talk.since AS call_since,
               COALESCE(talk.place, talk.connector, a.name) AS line
          FROM candidates c
          LEFT JOIN srw_execution_specs spec
            ON spec.work_kind = 'Job' AND spec.work_id = c.id
          LEFT JOIN agent_memories m
            ON m.id = c.memory_id AND m.user_id IS NULL AND m.deleted_at IS NULL
          LEFT JOIN automations a ON a.id = c.automation_id
          LEFT JOIN LATERAL (
                SELECT l.transport, COALESCE(l.accepted_at, l.created_at) AS since,
                       NULLIF(l.metadata->>'place', '') AS place, d.name AS connector
                  FROM live_sessions l
                  LEFT JOIN datasources d ON d.id = l.connector_id
                 WHERE l.job_id = c.id AND l.status IN ('ringing', 'active')
                 ORDER BY l.created_at DESC, l.id DESC
                 LIMIT 1
               ) talk ON c.on_call
         WHERE {_has_tool_sql("spec") if taking_part else "true"}
         ORDER BY c.on_call DESC, {job_rank_sql("c")}, c.created_at DESC, c.id
    """


def _job(row: Any) -> Peer:
    return Peer(
        kind="job",
        id=str(row["id"]),
        user_id=text_id(row["user_id"]),
        status=row["status"],
        title=row["title"],
        memory_id=text_id(row["memory_id"]),
        memory_name=row["memory_name"],
        expert=row["expert"],
        config_name=row["config_name"],
        created_at=row["created_at"],
        automation_id=text_id(row["automation_id"]),
        officer=row["officer"],
        officer_role=row["officer_role"],
        paused_kind=row["paused_kind"],
        talked_to=bool(row["talked_to"]),
        on_call=bool(row["on_call"]),
        transport=row["transport"],
        line=row["line"],
        call_since=row["call_since"],
        started_by_session=text_id(row["created_by_thread_id"]),
        started_by_job=text_id(row["creator_job_id"]),
        can_be_written=row["can_be_written"],
    )


async def fetch_job(conn: Any, job_id: str) -> Peer | None:
    """One job, whatever its state and tools: the asking one."""
    row = await conn.fetchrow(_jobs_sql("j.id = $1", taking_part=False), UUID(job_id))
    return _job(row) if row else None


async def fetch_jobs(
    conn: Any, project_id: str, *, without: str | None = None
) -> list[Peer]:
    """The project's jobs that run now and take part: those somebody talks to
    first, then by how much they need attention, newest first. Left out are
    sub-jobs, an officer's wake checks and what the system starts for itself."""
    paused = paused_kind_sql("j")
    where = f"""j.project_id = $1 AND j.id IS DISTINCT FROM $2
               AND j.parent_job_id IS NULL
               AND j.status IN {sql_list(RUNNING_JOB_STATUSES)}
               AND j.origin NOT IN {sql_list(HIDDEN_JOB_ORIGINS)}
               AND j.officer_role IS DISTINCT FROM 'wake'
               AND (j.status <> 'paused'
                    OR {paused} IN ('{PAUSED_SYSTEM}', '{PAUSED_SUDO}'))"""
    rows = await conn.fetch(
        _jobs_sql(where, taking_part=True),
        UUID(project_id),
        UUID(without) if without else None,
    )
    return [_job(row) for row in rows]


async def fetch_sessions(
    conn: Any, ids: Sequence[str], *, taking_part: bool = True
) -> dict[str, Peer]:
    """Name, title and memory of these sessions, by ID, without those that do
    not take part."""
    rows = await conn.fetch(
        f"""
        WITH candidates AS MATERIALIZED (
            SELECT t.id, t.user_id, t.status, t.title, t.memory_id, t.config_name,
                   t.created_at,
                   t.metadata #>> '{{officer_talk,automation_id}}' AS automation_id
              FROM threads t
             WHERE t.id = ANY($1::uuid[]) AND t.kind = 'session'
        )
        SELECT c.*, m.name AS memory_name, a.officer,
               spec.resolved #>> '{{{_AGENT_PATH},display_name}}' AS expert,
               {_has_tool_sql("spec", MESSAGE_TOOL)} AS can_be_written
          FROM candidates c
          LEFT JOIN srw_execution_specs spec
            ON spec.work_kind = 'Session' AND spec.work_id = c.id
          LEFT JOIN agent_memories m
            ON m.id = c.memory_id AND m.user_id IS NULL AND m.deleted_at IS NULL
          LEFT JOIN automations a ON a.id::text = c.automation_id
         WHERE {_has_tool_sql("spec") if taking_part else "true"}
        """,
        [UUID(value) for value in ids],
    )
    return {
        str(row["id"]): Peer(
            kind="session",
            id=str(row["id"]),
            user_id=text_id(row["user_id"]),
            status=row["status"],
            title=row["title"],
            memory_id=text_id(row["memory_id"]),
            memory_name=row["memory_name"],
            expert=row["expert"],
            config_name=row["config_name"],
            created_at=row["created_at"],
            automation_id=row["automation_id"],
            officer=row["officer"],
            can_be_written=row["can_be_written"],
        )
        for row in rows
    }


__all__ = [
    "CANDIDATES",
    "HIDDEN_JOB_ORIGINS",
    "LIST_TOOL",
    "Peer",
    "RUNNING_JOB_STATUSES",
    "fetch_job",
    "fetch_jobs",
    "fetch_sessions",
]
