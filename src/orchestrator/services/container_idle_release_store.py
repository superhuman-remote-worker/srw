"""The release record of a waiting job's workspace, kept on the job's row.

Before the release reads anything from a job's Pod it writes a record under
``jobs.context.idle_release``: the wait, the idle episode and its revision,
the Pod (its UID) the release was decided for, the volume claim that Pod was
made on, if any, and the host key the job's binding named then, which nothing
connects with (:class:`IdleReleaseRecord`).
Every later step goes on only while the record, the job's status and the
idle revision are what they were (:func:`idle_release_authority`). A release
ends one of two ways, dropped (:func:`abandon_idle_release`) or released
(:func:`finish_idle_release`), and either way the attempt is kept under
``jobs.context.last_idle_release``. A record in phase ``released`` is history:
it is not an open release, and the next :func:`record_idle_release` replaces
it.

Every time here is the database's clock (``clock_timestamp()``), read in the
transaction that uses it. Writes touch only these two keys of ``context``,
except that a drop which may have stopped the processes of the workspace the
agent works in (the job's current Pod, not a VM-tier job's leftover
container) also arms the agent's "kept" notice in ``context.workspace_restore``
(:mod:`orchestrator.services.job_workspace_restore_record`), unless a
"restored" notice is still pending there. The idle episode
and ``workspace_idle_revision`` move only through
:func:`shared.workspace_idle_store.apply_idle_transition_on_conn`, and only
when a finished release ends its own Pod's episode. Nothing here reads the
switch, talks to a Pod or deletes anything.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timedelta, timezone
from typing import Any, Literal
from uuid import UUID, uuid4

from orchestrator.services.job_workspace_restore_record import (
    record_kept_after_release_on_conn,
)
from orchestrator.services.job_workspace_runtime import job_needs_vm
from orchestrator.services.workspace_access_leases import live_access_lease_sql
from orchestrator.services.workspace_sleep_gate import (
    UnfinishedWork,
    job_sleep_decision,
    read_job_sleep_facts_on_conn,
    shared_child_sql,
    unfinished_work_columns_sql,
    unfinished_work_in_row,
)
from shared.container_idle_wait import (
    container_job_runtime_identity,
    container_job_wait_kind,
)
from shared.workspace_disk import volume_uid_from_backing
from shared.workspace_idle_policy import IdlePolicyError, read_episode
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
# The phases of a release whose files stay on a volume: nothing is captured, so
# nothing is verified.
_PHASES_ON_A_VOLUME = ("recorded", "quiesced", "settling", "released")
IDLE_RELEASE_STALE_SECONDS = 900

_REASON_MAX_CHARS = 200
_DURATION_KEYS = ("quiesce", "capture", "verify", "settle")
_SNAPSHOT_KEYS = ("checksum_sha256", "size_compressed_bytes", "created_at")
# The name of the Pod of the job ``j``.
_POD_NAME_SQL = "j.context->'workspace_container'->>'pod_name'"
# Workspace statuses an admitted settle writes for the record's Pod.
_SETTLE_ADMITTED_STATUSES = ("retiring_process_zero", "suspended")


@dataclass(frozen=True, slots=True)
class IdleReleaseRecord:
    """One release of a job's workspace, as stored under ``idle_release``.

    ``ssh_host_key_fingerprint`` is the key the job's binding named when the
    release was recorded. It is kept so that stored records keep parsing;
    nothing connects with it. The release pins the key that its own
    attestation of the record's Pod reads.

    ``pvc_uid`` is the volume claim the Pod keeps its files on; None for a
    Pod whose home folder goes with it. It decides what the release does:
    with a claim nothing is captured or verified, and ``settling`` follows
    ``quiesced``.
    """

    release_id: str
    phase: str
    wait_status: str  # the owner status the release was recorded under
    episode_id: str
    episode_revision: int
    runtime_incarnation: str  # Pod UID
    workspace_generation: str
    ssh_host_key_fingerprint: str
    recorded_at: str  # ISO 8601, UTC
    pvc_uid: str | None = None  # the volume claim of the Pod


_RECORD_FIELDS = tuple(field.name for field in fields(IdleReleaseRecord))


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


def idle_release_from_context(context: dict) -> IdleReleaseRecord | None:
    """The job's stored release record, in whatever phase.

    None when ``context`` holds no ``idle_release``, or a value that does not
    parse as a record (not an object, a field missing or of the wrong type,
    an unknown phase, an unreadable ``recorded_at``). Only ``pvc_uid`` may be
    missing: records of a Pod without a volume, and those written before the
    field existed, have none. Such a value counts as no open release: the
    pre-filter does not offer the job for it and :func:`record_idle_release`
    replaces it.
    """
    if not isinstance(context, dict):
        return None
    document = context.get(IDLE_RELEASE_KEY)
    if not isinstance(document, dict):
        return None
    values = {}
    for name in _RECORD_FIELDS:
        value = document.get(name)
        if name == "pvc_uid" and value is None:
            pass
        elif name == "episode_revision":
            if type(value) is not int:
                return None
        elif not isinstance(value, str) or not value:
            return None
        values[name] = value
    if (
        values["phase"] not in IDLE_RELEASE_PHASES
        or _stored_time(values["recorded_at"]) is None
    ):
        return None
    return IdleReleaseRecord(**values)


def open_release_of_current_pod(context: dict) -> IdleReleaseRecord | None:
    """The job's open release record when it names its current Pod.

    ``context`` is the job's decoded context. None without a Kubernetes
    ``workspace_container``, for a workspace record whose status is
    ``deleted``, without a record that parses, for a record in phase
    ``released``, and for a record of another Pod: its
    ``runtime_incarnation`` is not the workspace's ``_runtime_incarnation``
    (a restore made a new Pod after the release deleted the one it names).
    A ``deleted`` record keeps the UID of the Pod the job's end deleted: a
    release left open then (one an orchestrator restart cut off) names a Pod
    that went with the job, so it holds nothing, and once the job has a new
    Pod it is a record of another Pod.
    ``orchestrator.services.job_workspace_wake.job_workspace_needs_wake`` and
    the wake's ``_settle_open_release`` both ask this, so a record holds a job
    that has not ended exactly when the wake settles it; the job API asks it
    before it shows a release (``container_lifecycle_view``), and
    :func:`abandon_idle_release` before it arms the "kept" notice.
    """
    workspace = context.get("workspace_container")
    if not isinstance(workspace, dict) or workspace.get("provisioner") != "k8s":
        return None
    if workspace.get("status") == "deleted":
        return None
    record = idle_release_from_context(context)
    if record is None or record.phase == "released":
        return None
    if workspace.get("_runtime_incarnation") != record.runtime_incarnation:
        return None
    return record


def idle_release_snapshot(context: dict) -> dict:
    """The snapshot stored on the job's release record; empty when none.

    Written from phase ``verified`` on: ``checksum_sha256``,
    ``size_compressed_bytes`` and ``created_at``.
    """
    if idle_release_from_context(context) is None:
        return {}
    snapshot = context[IDLE_RELEASE_KEY].get("snapshot")
    return dict(snapshot) if isinstance(snapshot, dict) else {}


def released_files_are_kept(context: dict) -> bool:
    """What the job's stored release leaves its files to is still there.

    A release on a volume left them there (``pvc_uid``). Any other left them
    to the archive it verified, and the job's snapshot record still has to be
    ``available`` and name that archive: another capture may have replaced it
    after the verify.
    """
    record = idle_release_from_context(context)
    if record is None:
        return False
    if record.pvc_uid is not None:
        return True
    snapshot = context.get("snapshot")
    verified = idle_release_snapshot(context).get("checksum_sha256")
    return (
        isinstance(snapshot, dict)
        and snapshot.get("status") == "available"
        and isinstance(verified, str)
        and bool(verified)
        and snapshot.get("checksum_sha256") == verified
    )


async def job_volume_claim_on_conn(
    conn, *, job_id: UUID, runtime_incarnation: str, context: dict
) -> str | None:
    """The UID of the volume claim the job's Pod ``runtime_incarnation`` keeps
    its files on, as the job's records name it; None for a Pod without one.

    The claim the Pod's own creation recorded, else the one of the job's
    binding. Only a fresh creation writes the binding: after a person let a
    job go on without its lost volume, the binding still names the lost one.
    A wake asks for the claim by the same record
    (``PostgresDB.get_job_workspace_claim``).
    """
    recorded = await conn.fetchval(
        "SELECT pvc_uid::text FROM managed_repository_workspace_creation_reservations "
        "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container' "
        "AND runtime_incarnation=$2 AND pvc_uid IS NOT NULL "
        "ORDER BY reservation_generation DESC LIMIT 1",
        job_id,
        UUID(runtime_incarnation),
    )
    if recorded is not None:
        return recorded
    binding = context.get("_workspace_binding")
    return (
        volume_uid_from_backing(binding.get("backing_id"))
        if isinstance(binding, dict)
        else None
    )


def idle_release_settle_admitted(context: dict) -> bool:
    """The database admitted the settle of the job's stored release.

    The record is ``settling`` and ``workspace_container`` names its Pod as
    ``retiring_process_zero`` or ``suspended``. Such a release can no longer
    be dropped (:func:`abandon_idle_release` refuses it): the Pod is being
    or has been deleted.
    """
    record = idle_release_from_context(context)
    return record is not None and _settle_admitted(
        record, context.get("workspace_container")
    )


def _record_is_open(context: dict) -> bool:
    """A record is stored whose phase is not ``released``."""
    record = idle_release_from_context(context)
    return record is not None and record.phase != "released"


def _settle_admitted(record: IdleReleaseRecord, workspace: Any) -> bool:
    """The database admitted this release's settle; it cannot be undone.

    The record is ``settling`` and the job's workspace record names the
    record's Pod with a status the admitted settle writes: the Pod is being
    deleted (``retiring_process_zero``) or is gone (``suspended``).
    """
    return (
        record.phase == "settling"
        and isinstance(workspace, dict)
        and workspace.get("_runtime_incarnation") == record.runtime_incarnation
        and workspace.get("status") in _SETTLE_ADMITTED_STATUSES
    )


def _processes_may_have_been_stopped(phase: str, reason: str) -> bool:
    """A dropped release may have stopped the workspace's processes.

    From phase ``quiesced`` on the quiesce stopped them. A ``recorded``
    release may have too when it was dropped for a quiesce reason, or as
    ``interrupted`` (the orchestrator stopped during the quiesce): the
    quiesce program keeps running in the workspace after the orchestrator
    gives up. A ``quiesce_refused`` drop stopped nothing.
    """
    if phase != "recorded" or reason == "interrupted":
        return True
    return reason.startswith("quiesce_") and reason != "quiesce_refused"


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
) -> tuple[IdleReleaseRecord, dict, Any, dict] | None:
    """The job's record, its stored document, the row and its decoded
    context, under the row lock.

    The row has ``config_override`` beside the context, which
    :func:`job_needs_vm` reads for a job without a stamped contract.
    ``None`` when the stored record does not parse or is not
    ``release_id``'s.
    """
    row = await conn.fetchrow(
        "SELECT context,config_override,"
        "workspace_idle_revision,workspace_idle_episode "
        "FROM jobs WHERE id=$1 FOR UPDATE",
        job_uuid,
    )
    if row is None:
        return None
    context = _decoded(row["context"])
    record = idle_release_from_context(context)
    if record is None or record.release_id != str(release_id):
        return None
    return record, context[IDLE_RELEASE_KEY], row, context


#: What :func:`record_idle_release` calls the gate's reasons.
_ANSWER_OF_REASON = {
    "runtime_changed": "runtime_changed",
    "completion_hold": "completion_open",
    "talk_hold": "live_talk",
    "dependent_hold": "shared_child",
    "activity_lease": "access_lease",
}


async def record_idle_release(
    pool, *, job_id: str, wait_seconds: int
) -> IdleReleaseRecord | str:
    """Write a new release record, or return why the job is not eligible.

    One transaction under the job's row lock. The checks run in a fixed
    order and the first one that applies is returned: ``not_waiting``,
    ``release_open``, ``restore_open``, ``runtime_changed`` (no ready Pod or
    no ``SHA256:`` host key), ``episode_missing`` (no episode, or one that
    times another kind of wait), ``runtime_changed`` (the episode names
    another Pod), ``completion_open`` (unfinished execution work,
    :mod:`~orchestrator.services.workspace_sleep_gate`), ``live_talk`` (a call
    with the job is running), ``shared_child``,
    ``access_lease``, ``backoff`` (a release was dropped less than
    ``wait_seconds`` ago), ``warm`` (the wait or the last access is younger
    than ``wait_seconds``). An episode that begins in the future (the
    database's clock went back) answers ``backoff`` or ``warm`` even when one
    of the four before them holds the job. Whether the job may sleep is the
    gate's answer; ``release_open``, ``backoff`` and the host key are only this
    release's. It does not read the switch; the caller does.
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
        facts = await read_job_sleep_facts_on_conn(conn, row)
        context = _decoded(row["context"])
        if not isinstance(context, dict):
            context = {}

        if facts.wait_kind is None:
            return "not_waiting"
        if _record_is_open(context):
            return "release_open"
        if facts.restore_open:
            return "restore_open"

        identity = facts.runtime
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
        episode = facts.episode
        if episode is None or episode.wait_kind != facts.wait_kind:
            return "episode_missing"

        decision = job_sleep_decision(facts, wait_seconds=wait_seconds)
        if decision.reason == "completion_hold":
            logger.info(
                "Idle release of job %s waits for unfinished work: %s",
                job_uuid,
                facts.open_work,
            )
        if decision.reason in _ANSWER_OF_REASON:
            return _ANSWER_OF_REASON[decision.reason]

        last = context.get(LAST_IDLE_RELEASE_KEY)
        if isinstance(last, dict) and last.get("outcome") == "abandoned":
            dropped_at = _stored_time(last.get("finished_at"))
            if dropped_at is not None and facts.now < dropped_at + wait:
                return "backoff"
        if decision.state != "eligible":
            return "warm"

        record = IdleReleaseRecord(
            release_id=str(uuid4()),
            phase="recorded",
            wait_status=row["status"],
            episode_id=episode.episode_id,
            episode_revision=episode.revision,
            runtime_incarnation=identity.runtime_uid,
            workspace_generation=identity.runtime_generation,
            ssh_host_key_fingerprint=fingerprint,
            recorded_at=_iso_utc(facts.now),
            pvc_uid=await job_volume_claim_on_conn(
                conn,
                job_id=job_uuid,
                runtime_incarnation=identity.runtime_uid,
                context=context,
            ),
        )
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{idle_release}',$2::jsonb) "
            "WHERE id=$1",
            job_uuid,
            json.dumps(asdict(record)),
        )
        return record


async def idle_release_age_seconds(
    pool, *, job_id: str, release_id: str
) -> float | None:
    """How long ago the release ``release_id`` was recorded, in seconds.

    On the database's clock, the one ``recorded_at`` was written with, read
    in one statement. None when the job's stored record is not that
    release's or its ``recorded_at`` cannot be read.
    """
    try:
        job_uuid = _job_uuid(job_id)
    except ValueError:
        return None
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT clock_timestamp() AS now,"
            "context->'idle_release'->>'release_id' AS release_id,"
            "context->'idle_release'->>'recorded_at' AS recorded_at "
            "FROM jobs WHERE id=$1",
            job_uuid,
        )
    if row is None or row["release_id"] != str(release_id):
        return None
    recorded_at = _stored_time(row["recorded_at"])
    if recorded_at is None:
        return None
    return (row["now"] - recorded_at).total_seconds()


async def idle_release_authority(pool, *, job_id: str, release_id: str) -> bool:
    """Whether the release ``release_id`` may still go on.

    One statement reads the job's row, whether a lease is live, the job's
    unfinished execution work and whether a child runs on its Pod; the answer
    is True only while, on that row:
    the stored record is this release and not yet ``released``, the idle
    revision is the record's, the job's status is the one it was recorded
    under, no agent is assigned, no access lease is live, the job still waits
    for a person (``container_job_wait_kind``), its ready Pod is the record's
    (``container_job_runtime_identity``), none of its execution work is
    unfinished and no child that is not finished runs on the Pod
    (:mod:`~orchestrator.services.workspace_sleep_gate`). For the steps before
    the settle only: a finished release ends the episode, which moves the
    revision.
    """
    as_recorded, open_work = await _release_standing(
        pool, job_id=job_id, release_id=release_id
    )
    return as_recorded and open_work is None


async def idle_release_stopped_by_open_work(
    pool, *, job_id: str, release_id: str
) -> UnfinishedWork | Literal["shared_child"] | None:
    """The open work that alone ends the release's authority: unfinished
    execution work of the job itself or, when there is none, a
    ``shared_child``, which works on the job's Pod.

    None while the release may go on, and when anything else that
    :func:`idle_release_authority` checks has changed: then somebody acted,
    and work that is open now came with that.
    """
    as_recorded, open_work = await _release_standing(
        pool, job_id=job_id, release_id=release_id
    )
    return open_work if as_recorded else None


async def _release_standing(
    pool, *, job_id: str, release_id: str
) -> tuple[bool, UnfinishedWork | Literal["shared_child"] | None]:
    """Whether the job is as release ``release_id`` recorded it, and the open
    work that needs its Pod; both from one statement."""
    try:
        job_uuid = _job_uuid(job_id)
    except ValueError:
        return False, None
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            f"""
            SELECT j.id, j.status, j.assigned_agent_id, j.context,
                   j.workspace_idle_revision,
                   EXISTS (
                       SELECT 1 FROM workspace_access_leases l
                        WHERE l.owner_kind = 'job' AND l.owner_id = j.id
                          AND {live_access_lease_sql("l.")}
                   ) AS lease_live,
                   {shared_child_sql("j.id", _POD_NAME_SQL)} AS shared_child,
                   {unfinished_work_columns_sql("j.id")}
              FROM jobs j
             WHERE j.id = $1
            """,
            job_uuid,
        )
    if row is None:
        return False, None
    context = _decoded(row["context"])
    if not isinstance(context, dict):
        return False, None
    open_work = unfinished_work_in_row(row, context)
    if open_work is None and row["shared_child"]:
        open_work = "shared_child"
    return _is_as_recorded(row, context, release_id), open_work


def _is_as_recorded(row: Any, context: dict, release_id: str) -> bool:
    """The job still waits as the open release ``release_id`` recorded it."""
    record = idle_release_from_context(context)
    if (
        record is None
        or record.release_id != str(release_id)
        or record.phase == "released"
        or row["workspace_idle_revision"] != record.episode_revision
        or row["status"] != record.wait_status
        or row["assigned_agent_id"] is not None
        or row["lease_live"]
    ):
        return False
    if (
        container_job_wait_kind(
            status=row["status"],
            assigned_agent_id=row["assigned_agent_id"],
            context=context,
        )
        is None
    ):
        return False
    identity = container_job_runtime_identity(row["id"], context)
    return identity is not None and identity.runtime_uid == record.runtime_incarnation


async def advance_idle_release(
    pool,
    *,
    job_id: str,
    release_id: str,
    phase: str,
    detail: dict | None = None,
) -> bool:
    """Move the record to the next phase, adding ``detail``'s keys to it.

    Writes only when the stored record is ``release_id``'s and ``phase`` is
    the one that directly follows its stored phase: no phase can be skipped,
    so a record in ``settling`` went through ``verified``. Only a record that
    names a volume claim (``pvc_uid``) has no ``captured`` and ``verified``:
    ``settling`` follows ``quiesced`` there. Returns whether the row changed.
    ``verified`` needs ``detail["snapshot"]["checksum_sha256"]`` (the
    verified snapshot's SHA-256), which the settle's database fence compares
    with the job's current snapshot; no other phase takes a ``snapshot``, so
    that checksum cannot be replaced later. A release reaches ``released``
    only through :func:`finish_idle_release`, and ``detail`` may not replace
    a field of the record.
    """
    if phase not in IDLE_RELEASE_PHASES or phase == "released":
        raise ValueError(f"not a phase a release can advance to: {phase!r}")
    detail = dict(detail or {})
    clashing = [name for name in _RECORD_FIELDS if name in detail]
    if clashing:
        raise ValueError(f"detail may not replace record fields: {clashing}")
    if phase != "verified" and "snapshot" in detail:
        raise ValueError("only verified takes the snapshot")
    if phase == "verified":
        snapshot = detail.get("snapshot")
        checksum = (
            snapshot.get("checksum_sha256") if isinstance(snapshot, dict) else None
        )
        if not isinstance(checksum, str) or not checksum:
            raise ValueError("verified needs the snapshot's checksum_sha256")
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
               AND context->'idle_release'->>'phase' = CASE
                   WHEN jsonb_typeof(context->'idle_release'->'pvc_uid') = 'string'
                   THEN $4::text ELSE $5::text END
            RETURNING id
            """,
            job_uuid,
            str(release_id),
            json.dumps(detail),
            _phase_before(phase, _PHASES_ON_A_VOLUME),
            _phase_before(phase, IDLE_RELEASE_PHASES),
        )
    return changed is not None


def _phase_before(phase: str, order: tuple[str, ...]) -> str | None:
    """The phase ``phase`` directly follows in ``order``; None for the first
    one and for a phase that ``order`` does not have, which nothing equals."""
    place = order.index(phase) if phase in order else 0
    return order[place - 1] if place else None


async def abandon_idle_release(
    pool,
    *,
    job_id: str,
    release_id: str,
    reason: str,
    durations_ms: dict[str, int],
) -> bool:
    """Drop the release: move the record to ``last_idle_release``.

    The stored record gains ``outcome="abandoned"``, ``reason`` (at most
    200 characters), ``finished_at`` and ``durations_ms``. Returns whether
    the record moved. Under the row lock it writes nothing and returns False
    when the stored record is not ``release_id``'s, is already
    ``released``, or is ``settling`` with its settle admitted by the
    database (the job's workspace record names the record's Pod as
    ``retiring_process_zero`` or ``suspended``): a release whose Pod is
    being or has been deleted can no longer be dropped. Also works once the
    job has ended.

    When the drop may have stopped the workspace's processes (phase
    ``quiesced`` or later, the reason ``interrupted``, or a ``quiesce_``
    reason other than ``quiesce_refused``), the same transaction arms the
    agent's "kept" notice (:func:`record_kept_after_release_on_conn`), but
    only about the workspace the agent works in: the record names the job's
    current Pod (:func:`open_release_of_current_pod`, on the row read under
    the lock) and the job's contract does not assign the VM tier
    (:func:`job_needs_vm`; the container a VM-tier job ran in before its
    upgrade is not where its agent works). A record of another Pod (the job
    was restored into a new one), of a Pod that is being or was deleted (its
    workspace record is ``retiring_process_zero``, ``suspended`` or
    ``deleted``) or of a VM-tier job's leftover container is dropped the same
    way and arms nothing. A "restored" notice
    the agent was not told yet is left as it is (ruling S37): that restore
    lost files, so "Its files are unchanged" would be false.
    """
    job_uuid = _job_uuid(job_id)
    async with pool.acquire() as conn, conn.transaction():
        locked = await _locked_release(conn, job_uuid, release_id)
        if locked is None:
            return False
        record, document, row, context = locked
        if record.phase == "released" or _settle_admitted(
            record, context.get("workspace_container")
        ):
            return False
        now = await conn.fetchval("SELECT clock_timestamp()")
        last = {
            **document,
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
        if (
            _processes_may_have_been_stopped(record.phase, str(reason))
            and open_release_of_current_pod(context) is not None
            and context["workspace_container"].get("status")
            not in _SETTLE_ADMITTED_STATUSES
            and not job_needs_vm(
                {"config_override": row["config_override"], "context": context}
            )
        ):
            await record_kept_after_release_on_conn(conn, job_id=str(job_uuid))
        return True


async def finish_idle_release(
    pool,
    *,
    job_id: str,
    release_id: str,
    snapshot: dict,
    durations_ms: dict[str, int],
    archive_replaced: bool = False,
) -> None:
    """Mark the release done and end the idle episode of its Pod.

    In one transaction: the record gets ``phase="released"`` and
    ``snapshot``; the same document with ``outcome="released"``,
    ``finished_at`` and ``durations_ms`` becomes ``last_idle_release``. An
    open ``kubernetes`` episode on the record's own Pod ends through
    :func:`apply_idle_transition_on_conn`; no episode, or the episode of
    another Pod, is left as it is. ``snapshot``'s keys replace the stored
    ones; a stored key it does not pass (the snapshot written at
    ``verified``) is kept. Nothing happens when the stored record is not
    ``release_id``'s or is already ``released``.

    ``archive_replaced``: another capture replaced the archive this release
    verified (:func:`released_files_are_kept` is False). The Pod is gone, so
    the release is still over, with the reason ``snapshot_changed``, but its
    record is removed instead of kept as ``released``: a wake must not ask the
    store for a checksum that no longer exists.
    """
    job_uuid = _job_uuid(job_id)
    snapshot = snapshot if isinstance(snapshot, dict) else {}
    async with pool.acquire() as conn, conn.transaction():
        locked = await _locked_release(conn, job_uuid, release_id)
        if locked is None:
            return
        record, document, row, _context = locked
        if record.phase == "released":
            return
        await _end_the_released_pods_episode(
            conn,
            job_uuid,
            revision=row["workspace_idle_revision"],
            document=_decoded(row["workspace_idle_episode"]),
            pod_uid=record.runtime_incarnation,
        )
        now = await conn.fetchval("SELECT clock_timestamp()")
        stored_snapshot = document.get("snapshot")
        released = {
            **document,
            "phase": "released",
            "snapshot": {
                **(stored_snapshot if isinstance(stored_snapshot, dict) else {}),
                **{key: snapshot[key] for key in _SNAPSHOT_KEYS if key in snapshot},
            },
        }
        last = {
            **released,
            "outcome": "released",
            "reason": "snapshot_changed" if archive_replaced else "ok",
            "finished_at": _iso_utc(now),
            "durations_ms": _durations(durations_ms),
        }
        if archive_replaced:
            await conn.execute(
                "UPDATE jobs SET context=jsonb_set(context - 'idle_release',"
                "'{last_idle_release}',$2::jsonb) WHERE id=$1",
                job_uuid,
                json.dumps(last),
            )
            return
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
    pool,
    *,
    job_ids: list[str],
    wait_seconds: int,
    unfinished: dict[str, str] | None = None,
) -> list[str]:
    """Which of ``job_ids`` get a release turn, in the order to offer them.

    A job is due when its ``kubernetes`` episode was entered at least
    ``wait_seconds`` ago, leaving out a job with a live access lease, one
    whose last access (``max(COALESCE(closed_at, expires_at))`` over its
    leases) is less than ``wait_seconds`` ago, and one whose last release
    was dropped less than ``wait_seconds`` ago. The ids come in four groups:

    1. the jobs holding an open record (one that parses and whose phase is
       not ``released``), oldest record first, whatever their leases, so an
       interrupted release is finished or dropped; but one whose settle is
       admitted (:func:`idle_release_settle_admitted`) comes after group 3:
       only its Pod's end is left to wait for, and a Pod that stays would
       take a turn at every pass;
    2. the due jobs not tried in their current episode, oldest episode
       first;
    3. the due jobs whose release was dropped in their current episode (a
       ``last_idle_release`` that was abandoned at or after the episode was
       entered), least recently dropped first, so a job whose release keeps
       being dropped never holds back one not yet tried, and such jobs take
       their turns in rotation;
    4. the due jobs of groups 2 and 3 that have unfinished execution work
       (:mod:`~orchestrator.services.workspace_sleep_gate`), in the same
       order. :func:`record_idle_release` refuses them without a write, so
       nothing else would move them back. They are still offered, and
       :func:`record_idle_release` logs them, when a turn is left. For the
       other case ``unfinished`` receives each of them with the kind of its
       work, so that the caller can name them.

    Ties go by id; every time is the database's clock. One read-only
    statement without locks; ids that are not UUIDs are left out, and
    without a valid id there is no query. A pre-filter only:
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
            f"""
            SELECT j.id,
                   j.workspace_idle_episode#>>'{{runtime_identity,backend}}'
                       AS episode_backend,
                   j.workspace_idle_episode->>'entered_at' AS entered_at,
                   j.context->'last_idle_release'->>'outcome' AS last_outcome,
                   j.context->'last_idle_release'->>'finished_at' AS last_finished_at,
                   leases.live AS lease_live,
                   leases.last_access_at,
                   c.now,
                   j.context,
                   {unfinished_work_columns_sql("j.id")}
              FROM jobs j
             CROSS JOIN (SELECT clock_timestamp() AS now) c
             CROSS JOIN LATERAL (
                   SELECT COALESCE(bool_or({live_access_lease_sql("l.", now="c.now")}),
                                   false) AS live,
                          max(COALESCE(l.closed_at, l.expires_at)) AS last_access_at
                     FROM workspace_access_leases l
                    WHERE l.owner_kind = 'job' AND l.owner_id = j.id
                   ) leases
             WHERE j.id = ANY($1::uuid[])
               AND (j.context ? 'idle_release'
                    OR j.workspace_idle_episode IS NOT NULL)
            """,
            list(given),
        )
    open_records: list[tuple[datetime, str, str]] = []
    settling: list[tuple[datetime, str, str]] = []
    due: list[tuple[bool, datetime, str, str]] = []
    blocked: list[tuple[bool, datetime, str, str]] = []
    for row in rows:
        job_id = given[row["id"]]
        context = _decoded(row["context"]) or {}
        record = idle_release_from_context(context)
        if record is not None and record.phase != "released":
            recorded_at = _stored_time(record.recorded_at)
            group = settling if idle_release_settle_admitted(context) else open_records
            group.append((recorded_at, str(row["id"]), job_id))
            continue
        if row["episode_backend"] != "kubernetes":
            continue
        entered_at = _stored_time(row["entered_at"])
        now = row["now"]
        if entered_at is None or now < entered_at + wait or row["lease_live"]:
            continue
        last_access_at = row["last_access_at"]
        if last_access_at is not None and now < last_access_at + wait:
            continue
        tried_at = None
        if row["last_outcome"] == "abandoned":
            dropped_at = _stored_time(row["last_finished_at"])
            if dropped_at is not None and now < dropped_at + wait:
                continue
            if dropped_at is not None and dropped_at >= entered_at:
                tried_at = dropped_at
        work = unfinished_work_in_row(row, context)
        if work is not None and unfinished is not None:
            unfinished[job_id] = work
        group = due if work is None else blocked
        group.append(
            (tried_at is not None, tried_at or entered_at, str(row["id"]), job_id)
        )
    turns = (*sorted(open_records), *sorted(due), *sorted(settling), *sorted(blocked))
    return [job_id for *_, job_id in turns]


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
    "idle_release_age_seconds",
    "idle_release_authority",
    "idle_release_from_context",
    "idle_release_settle_admitted",
    "idle_release_snapshot",
    "idle_release_stopped_by_open_work",
    "job_volume_claim_on_conn",
    "open_release_of_current_pod",
    "record_idle_release",
    "released_files_are_kept",
]
