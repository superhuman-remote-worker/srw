"""A run that an agent plans as itself, for later.

An agent says ``as_me`` and names nobody: who it is follows from the credential
it asks with. So a text it has read cannot talk it into starting as somebody else.

* **An officer**, or a talk with one: the officer's own next run. It keeps its
  instructions, model, connectors, hold and daily limit, and waits for its turn
  (``services.officer_line``).
* **Any other job or session with a memory**: a job with the same memory, expert,
  settings and connectors. What was chosen for the planner is stored now; what
  SRW fills in is worked out at the start, as for every planned job.
* **Without a memory** there is no self to be: refused, with the way out.

knowledge-base/knowledge/features/one_time_runs.md §2.10.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from fastapi import HTTPException

from orchestrator.database.repositories.job_creators import lock_creator
from orchestrator.schemas.job_create import JobCreate
from orchestrator.security.config_redaction import redact_config_override
from orchestrator.services import officer_line
from orchestrator.services.dispatch_credentials import clear_section_route
from orchestrator.services.job_admission_scope import (
    JobAdmissionActor,
    JobAdmissionOrigin,
    JobAdmissionScope,
)
from orchestrator.services.stateless_workspace_gate import thread_metadata_object
from shared.connectors.platform import project_memory_key
from shared.hidden_credentials import take_out_hidden_values
from shared.start_time import REFUSAL_PREFIX

FOR_AGENTS = (
    "as_me is for a running agent that plans its own next run. To plan a job with "
    "a memory, name the memory in the request."
)
NO_MEMORY = (
    "you were started without a memory, so there is no self to start again. Leave "
    "as_me out: the job then knows only what you write in the description."
)
WAKE_CHECK = "a wake check plans nothing; it says whether the officer is needed."
OFFICER_GONE = "this officer does not exist any more."
INLINE_EXPERT = (
    "your expert was written for this work alone and is not saved, so it cannot be "
    "started again. Leave as_me out."
)
OTHER_PROJECT = "a run as yourself belongs to your own project."

#: What the planner may say about its own next run: what it is for.
_ITS_OWN_WORDS = {
    "description",
    "instructions",
    "kickoff_message",
    "project_id",
    "thread_id",
    "user_id",
    "wake_on_complete",
    # Every tool call sends it; the connectors are the planner's either way.
    "use_datasource_defaults",
}
#: Settings of the work that is running and not of whoever does it.
_SETTINGS_OF_THIS_WORK = ("officer", "workspace", "network", "interactive")
_BASE_CONFIGS = ("worker_base", "session_base")


@dataclass(frozen=True)
class OwnRun:
    """What starts: a run of the officer ``automation_id``, or a job as
    ``command`` asks for it, with the memory the planner has."""

    scope: JobAdmissionScope
    command: JobCreate
    memory_id: str | None = None
    automation_id: UUID | None = None


@dataclass(frozen=True)
class OwnRunDependencies:
    store: Any
    #: ``prepare_job_admission_scope`` for the request at hand.
    scope: Callable[..., Awaitable[JobAdmissionScope]]
    #: The connectors a session or a job has now.
    connectors_of: Callable[..., Awaitable[list[str]]]
    #: Without those a job cannot attach.
    for_jobs: Callable[[list[str], str], Awaitable[list[str]]]


def _refused(why: str, status: int = 422) -> HTTPException:
    return HTTPException(status, f"{REFUSAL_PREFIX}{why}")


def _refuse_other_choices(command: JobCreate) -> None:
    named = sorted(
        name
        for name in command.model_fields_set - _ITS_OWN_WORDS
        if getattr(command, name) is not None
    )
    if named:
        raise _refused(
            "as_me starts you as you are now, so leave out " + ", ".join(named) + "."
        )


def _object(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    return dict(value) if isinstance(value, Mapping) else {}


@dataclass(frozen=True)
class _Planner:
    """The running session or job, read from its row."""

    project_id: str | None
    memory_id: str | None
    config_name: str | None
    expert_id: str | None
    expert_source: str | None
    settings: dict[str, Any] = field(default_factory=dict)
    workspace_sources: dict[str, Any] = field(default_factory=dict)
    officer: str | None = None
    thread_id: str | None = None
    job_id: str | None = None

    @classmethod
    def of_session(cls, row: Mapping[str, Any]) -> _Planner:
        meta = thread_metadata_object(row)
        return cls(
            project_id=_text(row.get("project_id")),
            memory_id=_text(row.get("memory_id")),
            config_name=row.get("config_name"),
            expert_id=_text(meta.get("expert_id")),
            expert_source=meta.get("expert_selection_source"),
            settings=_object(meta.get("config_override")),
            workspace_sources=_object(meta.get("workspace_sources")),
            officer=_text(_object(meta.get("officer_talk")).get("automation_id")),
            thread_id=str(row["id"]),
        )

    @classmethod
    def of_job(cls, row: Mapping[str, Any]) -> _Planner:
        context = _object(row.get("context"))
        return cls(
            project_id=_text(row.get("project_id")),
            memory_id=_text(row.get("memory_id")),
            config_name=row.get("config_name"),
            expert_id=_text(row.get("expert_id")),
            expert_source=_object(context.get("expert_selection")).get("source"),
            settings=_object(row.get("config_override")),
            workspace_sources=_object(context.get("workspace_sources")),
            job_id=str(row["id"]),
        )

    def chosen(self) -> dict[str, Any]:
        """The expert and the settings of this work, as a job request."""
        chosen: dict[str, Any] = {}
        if self.expert_id:
            chosen["expert"] = self.expert_id
        elif self.config_name and self.config_name not in _BASE_CONFIGS:
            chosen["expert"] = self.config_name.removeprefix("experts/")
        settings = _without_routes(redact_config_override(self.settings))
        settings, _ = take_out_hidden_values(settings)
        settings = {
            key: value
            for key, value in settings.items()
            if key not in _SETTINGS_OF_THIS_WORK
        }
        backend = _object(self.settings.get("workspace")).get("backend")
        if backend and self.workspace_sources.get("tier") == "explicit":
            # Somebody chose it. Otherwise the next run gets its default too.
            settings["workspace"] = {"backend": backend}
        if settings:
            chosen["config_override"] = settings
        return chosen


def _without_routes(value: Any) -> Any:
    """A model that was changed in a running session is stored with the route SRW
    looked up for it (``base_url``, also when empty). The next run looks it up
    again, and a job request may not name one."""
    if isinstance(value, list):
        return [_without_routes(item) for item in value]
    if not isinstance(value, dict):
        return value
    section = {key: _without_routes(item) for key, item in value.items()}
    if "base_url" in section:
        model = section.get("model")
        clear_section_route(section)
        section.pop("model_max_context_tokens", None)
        if model:
            section["model"] = model
    return section


def _text(value: Any) -> str | None:
    return str(value) if value else None


async def _planner(
    command: JobCreate,
    actor: JobAdmissionActor,
    scope: JobAdmissionScope,
    store: Any,
) -> _Planner:
    if command.thread_id:
        row = await store.get_thread(str(command.thread_id))
        if row is None:
            raise _refused("this session does not exist any more.", 404)
        return _Planner.of_session(row)
    async with store.acquire() as conn, conn.transaction():
        creator = await lock_creator(
            conn,
            UUID(str(actor.creator_grant_id)),
            UUID(str(scope.project_id)),
            UUID(str(scope.user_id)),
        )
    row = await store.get_job(str(creator["id"])) if creator is not None else None
    if row is None:
        raise HTTPException(403, "The job that plans is no longer authorized")
    if creator["officer_role"] == "wake":
        raise _refused(WAKE_CHECK, 403)
    planner = _Planner.of_job(row)
    if creator["officer_role"] == "worker":
        if creator["automation_id"] is None:
            raise _refused(OFFICER_GONE, 404)
        return _Planner(
            **{**planner.__dict__, "officer": str(creator["automation_id"])}
        )
    return planner


def _note(command: JobCreate) -> str:
    """An officer's run has one text."""
    said = (command.description, command.instructions, command.kickoff_message)
    return "\n\n".join(text for text in said if text)


async def own_run(
    command: JobCreate,
    *,
    actor: JobAdmissionActor,
    origin: JobAdmissionOrigin,
    dependencies: OwnRunDependencies,
) -> OwnRun:
    """Who asks, and what its next run is."""
    store = dependencies.store
    # Only there do the session and the job come from the credential.
    if origin != "internal_rest" or not (command.thread_id or actor.creator_grant_id):
        raise _refused(FOR_AGENTS)
    _refuse_other_choices(command)
    scope = await dependencies.scope(
        command=command.model_copy(deep=True), actor=actor, origin=origin
    )
    planner = await _planner(command, actor, scope, store)
    if str(scope.project_id or "") != str(planner.project_id or ""):
        raise _refused(OTHER_PROJECT)

    if planner.officer is not None:
        worker = await store.get_automation(planner.officer)
        if (
            worker is None
            or worker.get("officer_role") != "worker"
            or str(worker["project_id"]) != planner.project_id
        ):
            raise _refused(OFFICER_GONE, 404)
        why = await officer_line.why_not(
            store,
            {
                "user_id": scope.user_id,
                "project_id": planner.project_id,
                "origin": "session" if planner.thread_id else "officer",
                "chained": False,
            },
            worker["owner_id"],
        )
        if why is not None:
            raise HTTPException(403, why)
        return OwnRun(
            scope,
            JobCreate(
                description=_note(command),
                project_id=planner.project_id,
                thread_id=command.thread_id,
            ),
            automation_id=worker["id"],
        )

    if planner.memory_id is None:
        raise _refused(NO_MEMORY)
    if planner.expert_source == "inline":
        raise _refused(INLINE_EXPERT)
    connectors = await dependencies.for_jobs(
        await dependencies.connectors_of(
            thread_id=planner.thread_id, parent_job_id=planner.job_id
        ),
        "job",
    )
    # The memory brings its own connector along (memory_connectors.attach).
    memories = await store.get_datasource_by_managed_key(
        project_memory_key(planner.project_id)
    )
    connectors = [
        found
        for found in connectors
        if memories is None or found != str(memories["id"])
    ]
    said = command.model_dump(
        mode="json",
        exclude_unset=True,
        exclude_none=True,
        exclude={"use_datasource_defaults", "user_id"},
    )
    return OwnRun(
        scope,
        JobCreate.model_validate(
            {
                **said,
                **planner.chosen(),
                "project_id": planner.project_id,
                "memory": planner.memory_id,
                "datasource_ids": connectors,
            }
        ),
        memory_id=planner.memory_id,
    )


__all__ = ["OwnRun", "OwnRunDependencies", "own_run"]
