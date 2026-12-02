"""The release record of a waiting job's workspace, kept on the job's row.

Before the release reads anything from a job's Pod it writes a record under
``jobs.context.idle_release``: the wait, the idle episode and its revision,
the Pod and the host key the release was decided for. Every later step goes
on only while the record, the job's status and the idle revision are what
they were (:func:`idle_release_authority`). A release ends one of two ways,
dropped (:func:`abandon_idle_release`) or released
(:func:`finish_idle_release`), and either way the attempt is kept under
``jobs.context.last_idle_release``. A record in phase ``released`` is history:
it is not an open release, and the next :func:`record_idle_release` replaces
it.

Every time here is the database's clock (``clock_timestamp()``), read in the
transaction that uses it. Writes touch only these two keys of ``context``.
The idle episode and ``workspace_idle_revision`` move only through
:func:`shared.workspace_idle_store.apply_idle_transition_on_conn`, and only
when a finished release ends its own Pod's episode. Nothing here reads the
switch, talks to a Pod or deletes anything.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

from orchestrator.services.workspace_access_leases import read_access_state_on_conn
from shared.container_idle_wait import (
    container_job_runtime_identity,
    container_job_wait_kind,
)
from shared.workspace_idle_policy import IdlePolicyError, evaluate_idle, read_episode
from shared.workspace_idle_store import apply_idle_transition_on_conn

logger = logging.getLogger(__name__)

IDLE_RELEASE_KEY = "idle_release"
LAST_IDLE_RELEASE_KEY = "last_idle_release"
IDLE_RELEASE_PHASES = (
    "recorded",
    "quiesced",
    "captured",
    "verified",
    "settling",
    "released",
)
IDLE_RELEASE_STALE_SECONDS = 900

_REASON_MAX_CHARS = 200
_DURATION_KEYS = ("quiesce", "capture", "verify", "settle")
_SNAPSHOT_KEYS = ("checksum_sha256", "size_compressed_bytes", "created_at")


@dataclass(frozen=True, slots=True)
class IdleReleaseRecord:
    release_id: str
    phase: str
    wait_status: str  # the owner status the release was recorded under
    episode_id: str
    episode_revision: int
    runtime_incarnation: str  # Pod UID
    workspace_generation: str
    ssh_host_key_fingerprint: str
    recorded_at: str  # ISO 8601, UTC


_RECORD_FIELDS = frozenset(field.name for field in fields(IdleReleaseRecord))


def _decoded(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


def _job_uuid(job_id: Any) -> UUID:
    return UUID(str(job_id))


def _wait(wait_seconds: Any) -> timedelta:
    if type(wait_seconds) is not int or wait_seconds < 1:
        raise ValueError(f"wait_seconds must be a positive int: {wait_seconds!r}")
    return timedelta(seconds=wait_seconds)


def _iso_utc(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).isoformat()


def _stored_time(value: Any) -> datetime | None:
    """A time this module wrote, or None when it is missing or unreadable."""
    if not isinstance(value, str):
        return None
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return None
    return moment if moment.utcoffset() is not None else None


def _record_is_open(context: dict) -> bool:
    """A record is present whose phase is not ``released``."""
    if IDLE_RELEASE_KEY not in context:
        return False
    record = context[IDLE_RELEASE_KEY]
    return not isinstance(record, dict) or record.get("phase") != "released"


def _durations(durations_ms: Any) -> dict[str, int]:
    if not isinstance(durations_ms, dict):
        return {}
    return {
        key: durations_ms[key]
        for key in _DURATION_KEYS
        if type(durations_ms.get(key)) is int
    }


async def _locked_release(
    conn, job_uuid: UUID, release_id: str
) -> tuple[dict, Any] | None:
    """The job's record and idle columns under the row lock.

    ``(record, row)``, or ``None`` when the stored record is not
    ``release_id``'s.
    """
    row = await conn.fetchrow(
        "SELECT context->'idle_release' AS record,workspace_idle_revision,"
        "workspace_idle_episode FROM jobs WHERE id=$1 FOR UPDATE",
        job_uuid,
    )
    record = _decoded(row["record"]) if row is not None else None
    if not isinstance(record, dict) or record.get("release_id") != str(release_id):
        return None
    return record, row


async def _shared_child_exists(conn, job_uuid: UUID, pod_name: Any) -> bool:
    """A child job that is not finished runs on this job's Pod.

    The question ``WorkspaceInstanceManager._live_shared_child_exists`` asks.
    """
    if not isinstance(pod_name, str) or not pod_name:
        return False
    return bool(
        await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM jobs WHERE parent_job_id=$1 "
            "AND status NOT IN ('completed','failed','cancelled') "
            "AND context->'workspace_container'->>'pod_name'=$2)",
            job_uuid,
            pod_name,
        )
    )


async def record_idle_release(
    pool, *, job_id: str, wait_seconds: int
) -> IdleReleaseRecord | str:
    """Write a new release record, or return why the job is not eligible.

    One transaction under the job's row lock. The checks run in a fixed
    order and the first one that applies is returned: ``not_waiting``,
    ``release_open``, ``restore_open``, ``runtime_changed`` (no ready Pod or
    no ``SHA256:`` host key), ``episode_missing`` (no episode, or one that
    times another kind of wait), ``runtime_changed`` (the episode names
    another Pod), ``shared_child``, ``access_lease``, ``backoff`` (a release
    was dropped less than ``wait_seconds`` ago), ``warm`` (the wait or the
    last access is younger than ``wait_seconds``). It does not read the
    switch; the caller does.
    """
    wait = _wait(wait_seconds)
    job_uuid = _job_uuid(job_id)
    async with pool.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            "SELECT id,status,assigned_agent_id,context,"
            "workspace_idle_revision,workspace_idle_episode "
            "FROM jobs WHERE id=$1 FOR UPDATE",
            job_uuid,
        )
        if row is None:
            return "not_waiting"
        now = await conn.fetchval("SELECT clock_timestamp()")
        context = _decoded(row["context"])
        if not isinstance(context, dict):
            context = {}

        wait_kind = container_job_wait_kind(
            status=row["status"],
            assigned_agent_id=row["assigned_agent_id"],
            context=context,
        )
        if wait_kind is None:
            return "not_waiting"
        if _record_is_open(context):
            return "release_open"

        workspace = context.get("workspace_container")
        workspace = workspace if isinstance(workspace, dict) else {}
        restore = context.get("workspace_restore")
        if workspace.get("_snapshot_restore_required") is True or (
            isinstance(restore, dict) and restore.get("held") is True
        ):
            return "restore_open"

        identity = container_job_runtime_identity(row["id"], context)
        binding = context.get("_workspace_binding")
        fingerprint = (
            binding.get("ssh_host_key_fingerprint")
            if isinstance(binding, dict)
            else None
        )
        if identity is None or not (
            isinstance(fingerprint, str) and fingerprint.startswith("SHA256:")
        ):
            return "runtime_changed"

        revision = row["workspace_idle_revision"]
        try:
            episode = read_episode(
                _decoded(row["workspace_idle_episode"]), revision=revision
            )
        except IdlePolicyError:
            episode = None
        if episode is None or episode.wait_kind != wait_kind:
            return "episode_missing"
        if episode.runtime_identity != identity:
            return "runtime_changed"

        if await _shared_child_exists(conn, job_uuid, workspace.get("pod_name")):
            return "shared_child"

        # On the connection that holds the row lock: acquire_access_lease
        # takes the same lock first, so a lease is either seen here or
        # written after this record.
        access = await read_access_state_on_conn(
            conn, owner_kind="job", owner_id=str(job_uuid)
        )
        if access.live:
            return "access_lease"

        last = context.get(LAST_IDLE_RELEASE_KEY)
        if isinstance(last, dict) and last.get("outcome") == "abandoned":
            dropped_at = _stored_time(last.get("finished_at"))
            if dropped_at is not None and now < dropped_at + wait:
                return "backoff"

        decision = evaluate_idle(
            episode,
            now=now,
            runtime=identity,
            human_wait_current=True,
            supported=True,
            enabled=True,
            warm_seconds=wait_seconds,
        )
        if decision.state != "eligible":
            return "warm"
        if access.last_access_at is not None and now < access.last_access_at + wait:
            return "warm"

        record = IdleReleaseRecord(
            release_id=str(uuid4()),
            phase="recorded",
            wait_status=row["status"],
            episode_id=episode.episode_id,
            episode_revision=revision,
            runtime_incarnation=identity.runtime_uid,
            workspace_generation=identity.runtime_generation,
            ssh_host_key_fingerprint=fingerprint,
            recorded_at=_iso_utc(now),
        )
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{idle_release}',$2::jsonb) "
            "WHERE id=$1",
            job_uuid,
            json.dumps(asdict(record)),
        )
        return record


async def idle_release_authority(pool, *, job_id: str, release_id: str) -> bool:
    """Whether the release ``release_id`` may still go on; one statement.

    True only while the stored record is this release, the idle revision is
    the record's, the job's status is the one it was recorded under, no agent
    is assigned and no access lease is live. For the steps before the settle
    only: a finished release ends the episode, which moves the revision.
    """
    try:
        job_uuid = _job_uuid(job_id)
    except ValueError:
        return False
    async with pool.acquire() as conn:
        return bool(
            await conn.fetchval(
                """
                SELECT EXISTS (
                    SELECT 1 FROM jobs j
                     WHERE j.id = $1
                       AND j.context->'idle_release'->>'release_id' = $2
                       AND j.context->'idle_release'->'episode_revision'
                           = to_jsonb(j.workspace_idle_revision)
                       AND j.status::text = j.context->'idle_release'->>'wait_status'
                       AND j.assigned_agent_id IS NULL
                       AND NOT EXISTS (
                           SELECT 1 FROM workspace_access_leases l
                            WHERE l.owner_kind = 'job' AND l.owner_id = j.id
                              AND l.closed_at IS NULL
                              AND l.expires_at > clock_timestamp()
                       )
                )
                """,
                job_uuid,
                str(release_id),
            )
        )


async def advance_idle_release(
    pool,
    *,
    job_id: str,
    release_id: str,
    phase: str,
    detail: dict | None = None,
) -> bool:
    """Move the record to a later phase, adding ``detail``'s keys to it.

    Writes only when the stored record is ``release_id``'s and ``phase``
    comes after its stored phase. Returns whether the row changed. A
    release reaches ``released`` only through :func:`finish_idle_release`,
    and ``detail`` may not replace a field of the record.
    """
    if phase not in IDLE_RELEASE_PHASES or phase == "released":
        raise ValueError(f"not a phase a release can advance to: {phase!r}")
    detail = dict(detail or {})
    clashing = sorted(_RECORD_FIELDS.intersection(detail))
    if clashing:
        raise ValueError(f"detail may not replace record fields: {clashing}")
    detail["phase"] = phase
    job_uuid = _job_uuid(job_id)
    async with pool.acquire() as conn:
        changed = await conn.fetchval(
            """
            UPDATE jobs
               SET context = jsonb_set(
                       context, '{idle_release}', (context->'idle_release') || $3::jsonb)
             WHERE id = $1
               AND jsonb_typeof(context->'idle_release') = 'object'
               AND context->'idle_release'->>'release_id' = $2
               AND array_position($4::text[], context->'idle_release'->>'phase')
                   < array_position($4::text[], $5::text)
            RETURNING id
            """,
            job_uuid,
            str(release_id),
            json.dumps(detail),
            list(IDLE_RELEASE_PHASES),
            phase,
        )
    return changed is not None


async def abandon_idle_release(
    pool,
    *,
    job_id: str,
    release_id: str,
    reason: str,
    durations_ms: dict[str, int],
) -> None:
    """Drop the release: move the record to ``last_idle_release``.

    The stored record gains ``outcome="abandoned"``, ``reason`` (at most
    200 characters), ``finished_at`` and ``durations_ms``. Nothing happens
    when the stored record is not ``release_id``'s. Also works once the job
    has ended.
    """
    job_uuid = _job_uuid(job_id)
    async with pool.acquire() as conn, conn.transaction():
        locked = await _locked_release(conn, job_uuid, release_id)
        if locked is None:
            return
        record, _ = locked
        now = await conn.fetchval("SELECT clock_timestamp()")
        last = {
            **record,
            "outcome": "abandoned",
            "reason": str(reason)[:_REASON_MAX_CHARS],
            "finished_at": _iso_utc(now),
            "durations_ms": _durations(durations_ms),
        }
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(context - 'idle_release',"
            "'{last_idle_release}',$2::jsonb) WHERE id=$1",
            job_uuid,
            json.dumps(last),
        )


async def finish_idle_release(
    pool,
    *,
    job_id: str,
    release_id: str,
    snapshot: dict,
    durations_ms: dict[str, int],
) -> None:
    """Mark the release done and end the idle episode of its Pod.

    In one transaction: the record gets ``phase="released"`` and
    ``snapshot``; the same document with ``outcome="released"``,
    ``finished_at`` and ``durations_ms`` becomes ``last_idle_release``. An
    open ``kubernetes`` episode on the record's own Pod ends through
    :func:`apply_idle_transition_on_conn`; no episode, or the episode of
    another Pod, is left as it is. Nothing happens when the stored record is
    not ``release_id``'s.
    """
    job_uuid = _job_uuid(job_id)
    snapshot = snapshot if isinstance(snapshot, dict) else {}
    async with pool.acquire() as conn, conn.transaction():
        locked = await _locked_release(conn, job_uuid, release_id)
        if locked is None:
            return
        record, idle = locked
        await _end_the_released_pods_episode(
            conn,
            job_uuid,
            revision=idle["workspace_idle_revision"],
            document=_decoded(idle["workspace_idle_episode"]),
            pod_uid=record.get("runtime_incarnation"),
        )
        now = await conn.fetchval("SELECT clock_timestamp()")
        released = {
            **record,
            "phase": "released",
            "snapshot": {key: snapshot.get(key) for key in _SNAPSHOT_KEYS},
        }
        last = {
            **released,
            "outcome": "released",
            "reason": "ok",
            "finished_at": _iso_utc(now),
            "durations_ms": _durations(durations_ms),
        }
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(jsonb_set(context,"
            "'{idle_release}',$2::jsonb),'{last_idle_release}',$3::jsonb) "
            "WHERE id=$1",
            job_uuid,
            json.dumps(released),
            json.dumps(last),
        )


async def _end_the_released_pods_episode(
    conn, job_uuid: UUID, *, revision: int, document: Any, pod_uid: Any
) -> None:
    """End the open episode if it times the released Pod; else leave it.

    The episode is ended on its own runtime identity, as
    ``reconcile_container_job_wait_on_conn`` does. A late finish after a wake
    must not end the clock of a new wait on another Pod.
    """
    try:
        episode = read_episode(document, revision=revision)
    except IdlePolicyError as exc:
        logger.warning(
            "Idle episode of released job %s left as it is: %s", job_uuid, exc
        )
        return
    if (
        episode is None
        or episode.runtime_identity.backend != "kubernetes"
        or episode.runtime_identity.runtime_uid != pod_uid
    ):
        return
    try:
        await apply_idle_transition_on_conn(
            conn,
            runtime=episode.runtime_identity,
            event="exit",
            expected_revision=revision,
            expected_episode_id=episode.episode_id,
        )
    except IdlePolicyError as exc:
        # Refused before any write; the Pod is gone, so the release still
        # finishes and the tick ends the episode once the Pod is not ready.
        logger.warning(
            "Idle episode of released job %s left as it is: %s", job_uuid, exc
        )


async def due_idle_release_job_ids(
    pool, *, job_ids: list[str], wait_seconds: int
) -> list[str]:
    """Which of ``job_ids`` get a release turn, in the order to offer them.

    First the jobs holding an open record (phase other than ``released``),
    oldest record first, so an interrupted release is finished or dropped.
    Then the jobs whose ``kubernetes`` episode was entered at least
    ``wait_seconds`` ago, oldest first, leaving out a job with a live access
    lease and one whose last release was dropped less than ``wait_seconds``
    ago. One read-only statement without locks; ids that are not UUIDs are
    left out, and without a valid id there is no query. A pre-filter only:
    :func:`record_idle_release` stays the authority. The ids are returned as
    the caller gave them.
    """
    wait = _wait(wait_seconds)
    given: dict[UUID, str] = {}
    for job_id in job_ids:
        try:
            given.setdefault(_job_uuid(job_id), job_id)
        except ValueError:
            continue
    if not given:
        return []
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT j.id,
                   j.context ? 'idle_release' AS has_record,
                   j.context->'idle_release'->>'phase' AS record_phase,
                   j.context->'idle_release'->>'recorded_at' AS recorded_at,
                   j.workspace_idle_episode#>>'{runtime_identity,backend}'
                       AS episode_backend,
                   j.workspace_idle_episode->>'entered_at' AS entered_at,
                   j.context->'last_idle_release'->>'outcome' AS last_outcome,
                   j.context->'last_idle_release'->>'finished_at' AS last_finished_at,
                   EXISTS (
                       SELECT 1 FROM workspace_access_leases l
                        WHERE l.owner_kind = 'job' AND l.owner_id = j.id
                          AND l.closed_at IS NULL AND l.expires_at > c.now
                   ) AS lease_live,
                   c.now
              FROM jobs j CROSS JOIN (SELECT clock_timestamp() AS now) c
             WHERE j.id = ANY($1::uuid[])
               AND (j.context ? 'idle_release'
                    OR j.workspace_idle_episode IS NOT NULL)
            """,
            list(given),
        )
    latest = datetime.max.replace(tzinfo=timezone.utc)
    open_records: list[tuple[datetime, str, str]] = []
    due: list[tuple[datetime, str, str]] = []
    for row in rows:
        job_id = given[row["id"]]
        if row["has_record"] and row["record_phase"] != "released":
            recorded_at = _stored_time(row["recorded_at"]) or latest
            open_records.append((recorded_at, str(row["id"]), job_id))
            continue
        if row["episode_backend"] != "kubernetes":
            continue
        entered_at = _stored_time(row["entered_at"])
        now = row["now"]
        if entered_at is None or now < entered_at + wait or row["lease_live"]:
            continue
        if row["last_outcome"] == "abandoned":
            dropped_at = _stored_time(row["last_finished_at"])
            if dropped_at is not None and now < dropped_at + wait:
                continue
        due.append((entered_at, str(row["id"]), job_id))
    return [job_id for *_, job_id in sorted(open_records) + sorted(due)]


__all__ = [
    "IDLE_RELEASE_KEY",
    "IDLE_RELEASE_PHASES",
    "IDLE_RELEASE_STALE_SECONDS",
    "LAST_IDLE_RELEASE_KEY",
    "IdleReleaseRecord",
    "abandon_idle_release",
    "advance_idle_release",
    "due_idle_release_job_ids",
    "finish_idle_release",
    "idle_release_authority",
    "record_idle_release",
]
