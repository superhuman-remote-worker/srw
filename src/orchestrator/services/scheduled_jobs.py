"""Jobs that start once at a set time.

A planned job is a stored job request with a time. When the time comes it goes
through the same admission as a job somebody starts by hand, as the person who
planned it, and from then on it is an ordinary job. What the person chose is
stored as sent; what SRW fills in (settings, model defaults, rights,
credentials) is decided at the start.

**One job.** The start uses the idempotency key ``scheduled:<id>``, which the
job's own INSERT claims. Two replicas, a crash after the INSERT or an expired
claim therefore give one job, and the next look finds it.

**No open transaction during a start.** A row is claimed, committed, and only
then started.

**As itself.** An agent can plan its own next run (``services.own_runs``). For an
officer that is a row of its line, which ``services.officer_loop`` starts; the
loop here leaves those alone.

Design: knowledge-base/knowledge/features/one_time_runs.md.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from fastapi import HTTPException
from pydantic import ValidationError

from orchestrator.database.network_tiers import (
    admit_network_tier,
    effective_network_tier,
)
from orchestrator.database.repositories import scheduled_jobs as rows
from orchestrator.database.repositories.job_creators import lock_creator
from orchestrator.schemas.job_create import JobCreate
from orchestrator.security.config_redaction import redact_public_config_override
from orchestrator.services import officer_line
from orchestrator.services.datasource_policy_errors import (
    DatasourcePolicyConflictError,
)
from orchestrator.services.job_admission import (
    JobAdmissionActor,
    JobAdmissionCheck,
    JobAdmissionOrigin,
)
from orchestrator.services.job_admission_creation import PlannedWork
from orchestrator.services.job_admission_scope import _INTERNAL_JOB_SCOPE_DENIED
from orchestrator.services.job_create_keys import request_body
from orchestrator.services.own_runs import OwnRun
from orchestrator.services.person_timezone import person_timezone
from orchestrator.services.workspace_defaults_resolution import network_http_error
from shared.network_tiers import (
    Creator,
    InvalidNetworkSettings,
    NetworkTierRefused,
    network_settings,
)
from shared.start_time import (
    REFUSAL_PREFIX,
    PlannedStart,
    StartTimeError,
    read_start,
    resolve_local,
    say_planned,
    say_time,
    tell_job,
)

logger = logging.getLogger(__name__)

TICK_SECONDS = 30
#: Starts at the same time per replica. One that hangs holds up no other.
MAX_AT_ONCE = 5
#: Time after the first try → the wait before the next one.
_WAITS = (
    (timedelta(seconds=30), timedelta(minutes=1)),
    (timedelta(minutes=2), timedelta(minutes=2)),
    (timedelta(minutes=5), timedelta(minutes=5)),
    (timedelta(minutes=15), timedelta(minutes=15)),
)
_LONGEST_WAIT = timedelta(minutes=30)
#: After this long the person is told that the start is delayed.
DELAY_NOTICE_AFTER = timedelta(minutes=15)
GIVE_UP_AFTER = timedelta(hours=24)

CHAIN_REFUSED = (
    f"{REFUSAL_PREFIX}this work was itself started by a planned job. To plan the "
    "next one, an administrator has to give the permission for unattended work."
)
CHAIN_REFUSED_AT_START = (
    "It was planned by work that a planned job had started, and the permission for "
    "unattended work that this needs is gone. An administrator can give it."
)
OWN_NEXT_RUN = (
    "It is your own next run, with your memory and your settings. It does one "
    "thing at a time: if a run is still at work then, this one starts after it."
)
OFFICERS_NEXT_RUN = (
    "It is a run of the officer itself, after any run that is still at work then. "
    "It tells the project's people what they need to know and does not report back "
    "to this session."
)
AS_YOU = "It starts as you: with your memory, your expert and your connectors."
#: Told to a job that an agent planned as itself.
TOLD_ITSELF = (
    "You planned this job yourself, in an earlier {work}, and it has the memory you "
    "had there. The task above is your own note from then. Look first whether it "
    "has been dealt with since."
)
SCOPE_GONE = (
    "The project or the session it was planned in is no longer open to the person "
    "who planned it."
)


@dataclass(frozen=True)
class ScheduledJobsDependencies:
    """What the application gives this module.

    ``check`` is ``job_admission.check_job`` for the request at hand, ``admit``
    the same admission for a stored one, as a user and with what was settled
    when it was planned; with ``check_only`` it creates nothing.
    """

    store: Any
    admit: Callable[..., Awaitable[Any]]
    notices: Any
    #: These two need a request, so the loop has none.
    check: Callable[..., Awaitable[JobAdmissionCheck]] | None = None
    own_run: Callable[..., Awaitable[OwnRun]] | None = None


def _now() -> datetime:
    return datetime.now(timezone.utc)


# -- Planning ----------------------------------------------------------------


@dataclass(frozen=True)
class StartRequest:
    """When to start, as the caller wrote it."""

    start_at: str | None = None
    start_in: str | None = None
    timezone: str | None = None

    def read(self, *, default_timezone: str | None, now: datetime) -> PlannedStart:
        try:
            return read_start(
                start_at=self.start_at,
                start_in=self.start_in,
                timezone=self.timezone,
                default_timezone=default_timezone,
                now=now,
            )
        except StartTimeError as exc:
            raise HTTPException(422, str(exc)) from None

    @property
    def given(self) -> bool:
        return bool(self.start_at or self.start_in or self.timezone)


def _refuse_what_cannot_wait(command: JobCreate) -> None:
    execution = command.execution
    if command.live_session or (execution is not None and execution.session):
        reason = "a live job joins a session that is open now."
    elif command.ticket:
        reason = "a job for an officer's ticket starts at once or not at all."
    elif command.parent_job_id:
        reason = "a sub-job belongs to the job that is running now."
    elif command.idempotency_key:
        reason = "the idempotency_key belongs next to the start time."
    else:
        return
    raise HTTPException(422, f"{REFUSAL_PREFIX}{reason}")


@dataclass(frozen=True)
class _Planner:
    """The session or job that plans, or neither: a person."""

    origin: str = "user"
    thread_id: UUID | None = None
    job_id: UUID | None = None
    ceiling: str | None = None
    chained: bool = False


async def _planner(
    conn: Any, command: JobCreate, actor: JobAdmissionActor, check: JobAdmissionCheck
) -> _Planner:
    default = network_settings().default
    if command.thread_id:
        thread_id = UUID(str(command.thread_id))
        return _Planner(
            "session",
            thread_id=thread_id,
            ceiling=await effective_network_tier(
                conn, thread_id, "thread", default=default
            ),
            chained=await rows.is_chained(
                conn, user_id=check.user_id, job_id=None, thread_id=thread_id
            ),
        )
    if not actor.creator_grant_id:
        return _Planner()
    creator = await lock_creator(
        conn,
        UUID(str(actor.creator_grant_id)),
        UUID(str(check.project_id)),
        UUID(str(check.user_id)),
    )
    if creator is None:
        raise HTTPException(403, "The job that plans is no longer authorized")
    return _Planner(
        "officer" if creator["officer_role"] == "worker" else "job",
        job_id=creator["id"],
        ceiling=await effective_network_tier(
            conn, creator["id"], "job", default=default
        ),
        chained=await rows.is_chained(
            conn, user_id=check.user_id, job_id=creator["id"], thread_id=None
        ),
    )


async def _look_at_planner(
    command: JobCreate,
    actor: JobAdmissionActor,
    check: JobAdmissionCheck,
    dependencies: ScheduledJobsDependencies,
) -> _Planner:
    """Who plans, and whether the job may have the network it asks for."""
    store = dependencies.store
    try:
        async with store.acquire() as conn, conn.transaction():
            planner = await _planner(conn, command, actor, check)
            await admit_network_tier(
                conn,
                work="job",
                settings=network_settings(),
                project_id=UUID(check.project_id) if check.project_id else None,
                creator_job_id=planner.job_id,
                created_by_thread_id=planner.thread_id,
                requested=command.network_tier,
                caller_is_admin=bool((check.principal or {}).get("is_admin")),
                workspace_backend=check.workspace_backend,
            )
    except (NetworkTierRefused, InvalidNetworkSettings) as exc:
        raise network_http_error(exc) from None
    # The grant is read on a connection of its own, so not inside the block.
    if planner.chained and not await store.user_can_run_unattended_operations(
        check.principal or {"id": check.user_id}, check.project_id
    ):
        raise HTTPException(403, CHAIN_REFUSED)
    return planner


def _digest(body: Mapping[str, Any], start: StartRequest) -> str:
    said = json.dumps(
        [body, start.start_at, start.start_in, start.timezone],
        sort_keys=True,
        separators=(",", ":"),
    )
    return "sha256:" + hashlib.sha256(said.encode()).hexdigest()


def _same_request(row: Mapping[str, Any], digest: str) -> dict[str, Any]:
    if row["request_digest"] != digest:
        raise HTTPException(
            409,
            {
                "code": "idempotency_key_reused",
                "message": (
                    "This idempotency key was used for a different planned job. "
                    "Use a new key for a new one."
                ),
            },
        )
    return dict(row)


async def plan(
    command: JobCreate,
    start: StartRequest,
    *,
    actor: JobAdmissionActor,
    origin: JobAdmissionOrigin,
    idempotency_key: str | None,
    dependencies: ScheduledJobsDependencies,
    as_me: bool = False,
) -> dict[str, Any]:
    """Check a job request as if it started now, and store it with its time.

    ``command`` comes from an authenticated caller and is cleaned
    (``routers.job_lifecycle.clean_job_request``). ``as_me``: the agent that asks
    plans its own next run, and ``command`` says only what that run is for.
    Returns the stored row with ``message``, the sentence that says when it will
    run.
    """
    assert dependencies.check is not None
    _refuse_what_cannot_wait(command)
    store = dependencies.store
    # As sent: the check below fills the command in.
    body = request_body(command)
    digest = _digest({**body, "as_me": True} if as_me else body, start)
    caller = (actor.principal or {}).get("id") or actor.forwarded_user_id
    if idempotency_key and caller:
        earlier = await rows.by_key(store, caller, idempotency_key)
        if earlier is not None:
            return _with_message(_same_request(earlier, digest), _now())

    own = None
    if as_me:
        assert dependencies.own_run is not None
        own = await dependencies.own_run(command, actor=actor, origin=origin)
        command = own.command
        body = request_body(command)
        actor = replace(actor, own_memory=own.memory_id)
    if own is not None and own.automation_id is not None:
        # The officer's settings are its automation's; there is no job request
        # to check, and who asks has been.
        check = JobAdmissionCheck(
            user_id=own.scope.user_id,
            principal=own.scope.principal,
            project_id=own.scope.project_id,
            workspace_backend=None,
        )
    else:
        check = await dependencies.check(
            command=command.model_copy(deep=True), actor=actor, origin=origin
        )
    if check.user_id is None:
        raise HTTPException(422, f"{REFUSAL_PREFIX}the job needs an owner.")
    if check.memory_id is not None:
        # The one it names today. By then the name may be somebody else's.
        body["memory"] = check.memory_id
    now = _now()
    planned = start.read(
        default_timezone=await person_timezone(store, check.user_id), now=now
    )
    planner = await _look_at_planner(command, actor, check, dependencies)
    # Columns of the row; the start puts them back.
    for column in ("thread_id", "project_id"):
        body.pop(column, None)
    values = {
        "user_id": UUID(check.user_id),
        "project_id": UUID(check.project_id) if check.project_id else None,
        "request": body,
        "start_at": planned.start_at,
        "timezone": planned.timezone,
        "start_local": planned.start_local,
        "planned_by_thread_id": planner.thread_id,
        "planned_by_job_id": planner.job_id,
        "origin": planner.origin,
        "network_ceiling": planner.ceiling,
        "chained": planner.chained,
        "next_try_at": planned.start_at,
        "idempotency_key": idempotency_key,
        "request_digest": digest,
    }
    if own is not None and own.automation_id is not None:
        values["automation_id"] = own.automation_id
    row = await rows.insert(store, values)
    if row is None:
        # The same request, sent twice at the same time.
        earlier = await rows.by_key(store, check.user_id, str(idempotency_key))
        return _with_message(_same_request(earlier or {}, digest), now)
    message = say_planned(planned, now)
    if own is not None:
        message = f"{message} {_who_starts(row)}"
    return {**row, "message": message}


def _who_starts(row: Mapping[str, Any]) -> str:
    if row["automation_id"] is None:
        return AS_YOU
    return OFFICERS_NEXT_RUN if row["origin"] == "session" else OWN_NEXT_RUN


def _planned_start(row: Mapping[str, Any]) -> PlannedStart:
    return PlannedStart(
        start_at=row["start_at"],
        timezone=row["timezone"],
        start_local=row["start_local"],
    )


def _with_message(row: dict[str, Any], now: datetime) -> dict[str, Any]:
    if row["state"] == rows.PLANNED:
        row["message"] = say_planned(_planned_start(row), now)
    elif row["state"] == rows.STARTED:
        row["message"] = _already_started(row["job_id"])
    elif row["state"] == rows.CANCELLED:
        row["message"] = "It was cancelled and will not run."
    else:
        row["message"] = f"It could not start: {row['status_text']}"
    return row


def _already_started(job_id: Any) -> str:
    if job_id is None:
        return "It already started. Its job has been deleted since."
    return f"It already started, as job {job_id}."


# -- Changing ----------------------------------------------------------------


async def _why_not(
    scheduled_id: Any, dependencies: ScheduledJobsDependencies
) -> HTTPException:
    """Why a change came too late."""
    store = dependencies.store
    row = await rows.get(store, scheduled_id)
    if row is None:
        return HTTPException(404, f"Planned job '{scheduled_id}' not found")
    job_id = row["job_id"] or await rows.started_job(store, row)
    if row["state"] == rows.STARTED or job_id is not None:
        code, message = "already_started", _already_started(job_id)
    elif row["state"] == rows.CANCELLED:
        code, message = "cancelled", "It was cancelled."
    elif row["state"] == rows.FAILED:
        code, message = "failed", "Its start was refused. Give it a new time."
    else:
        code, message = "starting_now", "It is starting now. Look again in a moment."
    return HTTPException(
        409,
        {
            "code": code,
            "message": message,
            **({"job_id": str(job_id)} if job_id else {}),
        },
    )


async def change(
    row: Mapping[str, Any],
    *,
    start: StartRequest,
    description: str | None,
    dependencies: ScheduledJobsDependencies,
) -> dict[str, Any]:
    """Give a job that has not started another time or another task."""
    now = _now()
    planned = None
    if start.given:
        zone = row["timezone"]
        if zone == "UTC" and row["start_local"] is None:
            # Planned with a delay, and nobody ever said a zone.
            zone = await person_timezone(dependencies.store, row["user_id"])
        planned = start.read(default_timezone=zone, now=now)
    if planned is not None and row["state"] == rows.FAILED:
        said = {} if description is None else {"description": description}
        await _check_again({**row, "request": {**row["request"], **said}}, dependencies)
    changed = await rows.change(
        dependencies.store, row["id"], description=description, start=planned
    )
    if changed is None:
        raise await _why_not(row["id"], dependencies)
    if planned is not None:
        await _settle_notices(row, dependencies)
        return {**row, **changed, "message": say_planned(planned, now)}
    return _with_message({**row, **changed}, now)


async def _check_again(
    row: Mapping[str, Any], dependencies: ScheduledJobsDependencies
) -> None:
    """Refuse to plan a refused one again while its start would still be refused."""
    if row["automation_id"] is not None:
        store = dependencies.store
        worker = await store.get_automation(str(row["automation_id"]))
        why = await officer_line.why_not(store, row, (worker or {}).get("owner_id"))
        if why is not None:
            raise HTTPException(409, f"{REFUSAL_PREFIX}{why}")
        return
    try:
        await _start(row, dependencies, check_only=True)
    except (HTTPException, ValidationError) as exc:
        why = refusal(exc)
        if why is None:
            raise
        status = exc.status_code if isinstance(exc, HTTPException) else 422
        raise HTTPException(status, f"{REFUSAL_PREFIX}{why}") from exc


async def cancel(
    row: Mapping[str, Any], *, dependencies: ScheduledJobsDependencies
) -> dict[str, Any]:
    """Cancel it, or clear away one whose start was refused."""
    if row["state"] == rows.CANCELLED:
        return dict(row)
    cancelled = await rows.cancel(dependencies.store, row["id"])
    if cancelled is None:
        raise await _why_not(row["id"], dependencies)
    await _settle_notices(row, dependencies)
    return {**row, **cancelled}


# -- Showing -----------------------------------------------------------------


def _expert(request: Mapping[str, Any]) -> str | None:
    """The expert's name or id as the person chose it, ``None`` for the default."""
    expert = request.get("expert")
    if isinstance(expert, Mapping):
        inline = expert.get("inline") or {}
        return str(inline.get("displayName") or inline.get("name") or "inline")
    return expert or request.get("expert_id") or request.get("config_name")


def present(row: Mapping[str, Any], *, full: bool = False) -> dict[str, Any]:
    """The row as the API shows it. ``full`` adds the stored request."""
    request = row["request"]
    shown = {
        key: str(row[key]) if row[key] is not None else None
        for key in (
            "id",
            "user_id",
            "project_id",
            "planned_by_thread_id",
            "planned_by_job_id",
            "automation_id",
            "job_id",
        )
    }
    shown |= {
        key: row[key].isoformat() if row[key] is not None else None
        for key in ("start_at", "start_local", "next_try_at", "created_at")
    }
    shown |= {
        "state": row["state"],
        "timezone": row["timezone"],
        "status_text": row["status_text"],
        "description": request.get("description"),
        "expert": _expert(request),
        # A try is under way, or the first one did not get through.
        "starting": _is_claimed(row),
        "delayed": row["state"] == rows.PLANNED
        and row["next_try_at"] > row["start_at"],
        "waits_for": None,
    }
    if (
        row["automation_id"] is not None
        and row["state"] == rows.PLANNED
        and row["start_at"] <= _now()
    ):
        shown["waits_for"], shown["status_text"] = officer_line.why_it_waits(row)
        shown["delayed"] = True
    shown |= {
        key: row[key]
        for key in ("user_name", "project_name", "officer", "memory_name", "message")
        if row.get(key) is not None
    }
    if full:
        shown["request"] = redact_public_config_override(request)
    return shown


def _is_claimed(row: Mapping[str, Any]) -> bool:
    return (
        row["state"] == rows.PLANNED
        and row["claimed_until"] is not None
        and row["claimed_until"] > _now()
    )


# -- Starting ----------------------------------------------------------------


def _stored_command(row: Mapping[str, Any], now: datetime) -> JobCreate:
    """The request again, with what the row knows and what the job is told."""
    request = dict(row["request"])
    told = tell_job(row["start_at"], row["timezone"], now)
    if request.get("memory") and row["origin"] != "user":
        work = "session" if row["origin"] == "session" else "job"
        told = f"{told} {TOLD_ITSELF.format(work=work)}"
    kickoff = request.get("kickoff_message")
    return JobCreate.model_validate(
        {
            **request,
            "kickoff_message": f"{kickoff}\n\n{told}" if kickoff else told,
            "project_id": str(row["project_id"]) if row["project_id"] else None,
            # A session that is gone by now leaves the job to its owner.
            "thread_id": (
                str(row["planned_by_thread_id"])
                if row["planned_by_thread_id"]
                else None
            ),
            "idempotency_key": rows.create_key(row["id"]),
        }
    )


def _settled_then(row: Mapping[str, Any]) -> PlannedWork:
    creator = None
    if row["network_ceiling"]:
        kind = "session" if row["origin"] == "session" else "job"
        creator = Creator(kind, row["network_ceiling"])

    async def confirm(conn: Any) -> None:
        if not await rows.confirm_claim(conn, row):
            raise HTTPException(
                409, "It was changed or cancelled while its start was on the way."
            )

    return PlannedWork(origin=row["origin"], creator=creator, confirm=confirm)


async def _start(
    row: Mapping[str, Any],
    dependencies: ScheduledJobsDependencies,
    *,
    check_only: bool = False,
) -> Any:
    if row["chained"]:
        store = dependencies.store
        owner = await store.get_user(str(row["user_id"])) or {"id": row["user_id"]}
        project = str(row["project_id"]) if row["project_id"] else None
        if not await store.user_can_run_unattended_operations(owner, project):
            raise HTTPException(403, CHAIN_REFUSED_AT_START)
    command = _stored_command(row, _now())
    who = {"user_id": str(row["user_id"]), "planned": _settled_then(row)}
    if check_only:
        # Nothing is created, so there is nothing to look up by its key.
        command.idempotency_key = None
        await dependencies.admit(command=command, check_only=True, **who)
        return None
    job = await dependencies.admit(command=command, **who)
    return job["id"]


def _detail_text(detail: Any) -> str:
    if isinstance(detail, Mapping):
        detail = detail.get("message") or detail.get("detail") or detail
    return detail if isinstance(detail, str) else json.dumps(detail, default=str)


def refusal(exc: Exception) -> str | None:
    """Why the start was refused, or ``None`` for trouble that may pass.

    A refusal is an answer that a person has to act on, so trying again would
    give the same one. Everything else is tried again: an outage, a full
    database, an error of ours that the next version may not have.
    """
    if isinstance(exc, ValidationError):
        first = exc.errors()[0]
        return f"The stored request no longer fits: {first['msg']}"
    if not isinstance(exc, HTTPException) or exc.status_code >= 500:
        return None
    cause = exc.__cause__
    if exc.status_code in (408, 425, 429) or isinstance(
        cause, DatasourcePolicyConflictError
    ):
        return None
    text = _detail_text(exc.detail)
    if text != _INTERNAL_JOB_SCOPE_DENIED:
        return text
    # The scope check answers every error with the same denial, also when it
    # could not read the session or its projects.
    if isinstance(cause, Exception) and refusal(cause) is None:
        return None
    return SCOPE_GONE


def wait_after(tried_for: timedelta) -> timedelta:
    """How long to wait, given the time since the first try."""
    for limit, wait in _WAITS:
        if tried_for < limit:
            return wait
    return _LONGEST_WAIT


async def start_claimed(
    row: Mapping[str, Any], dependencies: ScheduledJobsDependencies
) -> None:
    """Start the job of a claimed row, or write down why it did not start."""
    store = dependencies.store
    job_id = await rows.started_job(store, row)
    if job_id is None:
        try:
            job_id = await _start(row, dependencies)
        except Exception as exc:
            # It may be there all the same: only its answer was lost, or the
            # other replica created it.
            job_id = await rows.started_job(store, row)
            if job_id is None:
                await _settle_trouble(row, exc, dependencies)
                return
    await rows.settle_started(store, row, job_id)
    logger.info("Planned job %s started as job %s", row["id"], job_id)
    if row["delay_notice_at"] is not None:
        await _settle_notices(row, dependencies)


async def _settle_trouble(
    row: Mapping[str, Any], exc: Exception, dependencies: ScheduledJobsDependencies
) -> None:
    store, reason = dependencies.store, refusal(exc)
    tried_for = _now() - row["first_try_at"]
    if reason is None and tried_for >= GIVE_UP_AFTER:
        reason = "SRW could not start it for a day because of a problem of its own."
    if reason is not None:
        logger.info("Planned job %s refused: %s", row["id"], reason)
        if await rows.settle_failed(store, row, reason):
            await _settle_notices(row, dependencies)
            await _notify(
                dependencies.notices.record_scheduled_job_failed, row, reason=reason
            )
        return
    logger.warning("Planned job %s did not start yet", row["id"], exc_info=exc)
    late = tried_for >= DELAY_NOTICE_AFTER and row["delay_notice_at"] is None
    next_try = await rows.try_again(
        store,
        row,
        reason="SRW could not start it because of a problem of its own.",
        after=wait_after(tried_for),
        noticed=late,
    )
    if late and next_try is not None:
        await _notify(
            dependencies.notices.record_scheduled_job_delayed,
            row,
            next_try=say_time(next_try, row["timezone"]),
        )


async def _notify(record: Callable[..., Awaitable[Any]], row, **said: Any) -> None:
    try:
        await record(
            user_id=str(row["user_id"]),
            scheduled_id=str(row["id"]),
            project_id=str(row["project_id"]) if row["project_id"] else None,
            description=str(row["request"].get("description") or ""),
            planned_for=say_time(row["start_at"], row["timezone"]),
            attempt=row["attempts"],
            **said,
        )
    except Exception:
        logger.exception("Notice about planned job %s not recorded", row["id"])


async def _settle_notices(
    row: Mapping[str, Any], dependencies: ScheduledJobsDependencies
) -> None:
    await dependencies.notices.resolve_source(
        "scheduled_job", str(row["id"]), resolved_by="scheduled_jobs"
    )


async def rework_start_times(store: Any) -> int:
    """Work the instants out again: a country may have changed its clock rules
    since the jobs were planned. Returns how many moved."""
    moved = 0
    for row in await rows.with_clock_time(store):
        start_at = resolve_local(row["start_local"], row["timezone"])
        if start_at != row["start_at"]:
            await rows.move_start(store, row["id"], row["start_at"], start_at)
            moved += 1
    return moved


async def _start_safely(
    row: Mapping[str, Any], dependencies: ScheduledJobsDependencies
) -> None:
    try:
        await start_claimed(row, dependencies)
    except Exception:
        # Not even written down (the database is away): the claim expires and
        # another try finds out what became of this one.
        logger.exception("Planned job %s: the start could not be settled", row["id"])


async def scheduled_jobs_loop(
    shutdown_event: asyncio.Event, dependencies: ScheduledJobsDependencies
) -> None:
    """Start what is due, on every replica, until the shutdown."""
    try:
        moved = await rework_start_times(dependencies.store)
        logger.info("Planned jobs: loop started, %d start times moved", moved)
    except Exception:
        logger.exception("Planned jobs: start times not looked at again")
    running: set[asyncio.Task[None]] = set()
    stop = asyncio.create_task(shutdown_event.wait())
    try:
        while not shutdown_event.is_set():
            free = MAX_AT_ONCE - len(running)
            if free:
                try:
                    for row in await rows.claim_due(dependencies.store, free):
                        running.add(
                            asyncio.create_task(_start_safely(row, dependencies))
                        )
                except Exception:
                    logger.exception("Planned jobs: looking for due ones failed")
            done, _ = await asyncio.wait(
                {stop, *running},
                timeout=TICK_SECONDS,
                return_when=asyncio.FIRST_COMPLETED,
            )
            running -= done
        if running:
            await asyncio.wait(running, timeout=TICK_SECONDS)
    finally:
        stop.cancel()
        for task in running:
            task.cancel()


__all__ = [
    "ScheduledJobsDependencies",
    "StartRequest",
    "cancel",
    "change",
    "plan",
    "present",
    "refusal",
    "rework_start_times",
    "scheduled_jobs_loop",
    "start_claimed",
    "wait_after",
]
