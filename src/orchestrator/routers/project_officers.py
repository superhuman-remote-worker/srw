"""``/api/projects/{id}/officers`` — the officers of a project.

An officer is two ordinary automations of the project, a wake check and a
worker (``orchestrator.services.officer_loop``). They stay visible and
editable under ``/api/automations``; these routes are the thin surface that
treats the pair as one thing: set up or change both in one transaction,
hold and release both, remove both.

Design: knowledge-base/knowledge/features/officer_wake_gate_and_worker.md
§2.6. Reading is for every member of the project. Setting up, changing,
holding and removing an officer is for the project's owner or an
administrator; setting one up also needs the ``unattended_operations``
grant, because an officer starts work that nobody clicked.

The older ``/api/projects/{id}/officer`` routes (singular: the standing
officer session) are a different surface and are removed with it.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Literal

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status

from pydantic import BaseModel

import shared.personal_memory as lines
from orchestrator.services import (
    memories,
    officer_memory,
    officer_setup,
    personal_memory,
    project_memories,
    run_memories,
)
from orchestrator.routers.project_memories import require_memory_manager
from orchestrator.services.officer_setup import OfficerSpec
from orchestrator.services.project_provisioning import ProjectProvisioningDependencies

router = APIRouter(prefix="/api/projects", tags=["Officers"])

UNATTENDED_GRANT_REQUIRED = (
    "Setting up an officer requires the unattended_operations capability "
    "grant: an officer starts work on its own. Ask an administrator to grant "
    "it under Settings → Grants."
)
NO_SUCH_OFFICER = "This project has no officer of that name"


@dataclass
class ProjectOfficersDependencies:
    """Collaborators for one officer request, resolved per invocation."""

    store: Any
    memory: personal_memory.PersonalMemoryDependencies
    create_thread: Callable[..., Awaitable[dict[str, Any]]]
    require_project_member: Callable[..., Awaitable[Any]]
    require_project_owner: Callable[
        ..., Awaitable[tuple[dict[str, Any], dict[str, Any]]]
    ]
    provisioning: ProjectProvisioningDependencies | None = None


def get_project_officers_dependencies(request: Request) -> ProjectOfficersDependencies:
    """Resolve collaborators only from the application handling this request."""
    return request.app.state.project_officers_dependencies_factory()


@router.get("/{project_id}/officers")
async def list_project_officers(
    project_id: str,
    request: Request,
    *,
    include_permissions: bool = False,
    dependencies: ProjectOfficersDependencies = Depends(
        get_project_officers_dependencies
    ),
) -> list[dict[str, Any]] | dict[str, Any]:
    """List pairs, optionally with the actions available in this project and view."""
    user, project = await dependencies.require_project_member(
        request, dependencies.store, project_id
    )
    officers = await officer_setup.list_officers(dependencies.store, project_id)
    if not include_permissions:
        return officers
    permissions = await officer_setup.permissions(dependencies.store, user, project)
    return {"officers": officers, "permissions": permissions}


@router.get("/{project_id}/officers/{name}")
async def get_project_officer(
    project_id: str,
    name: str,
    request: Request,
    *,
    dependencies: ProjectOfficersDependencies = Depends(
        get_project_officers_dependencies
    ),
) -> dict[str, Any]:
    await dependencies.require_project_member(request, dependencies.store, project_id)
    officer = await officer_setup.get_officer(dependencies.store, project_id, name)
    if officer is None:
        raise HTTPException(status_code=404, detail=NO_SUCH_OFFICER)
    return officer


@router.post("/{project_id}/officers/{name}/talk")
async def talk_to_officer(
    project_id: str,
    name: str,
    request: Request,
    *,
    dependencies: ProjectOfficersDependencies = Depends(
        get_project_officers_dependencies
    ),
) -> dict[str, Any]:
    """Start an interactive session as the member, applying ordinary session policy."""
    user, _project = await dependencies.require_project_member(
        request, dependencies.store, project_id, allow_archived=False
    )
    officer = await officer_setup.get_officer(dependencies.store, project_id, name)
    if officer is None:
        raise HTTPException(404, NO_SUCH_OFFICER)
    role = await run_memories.role_in_project(
        dependencies.store, str(user["id"]), project_id
    )
    return await dependencies.create_thread(
        officer_setup.talk_request(officer, with_memory=role is not None),
        request,
        user=user,
    )


@router.put("/{project_id}/officers/{name}")
async def put_project_officer(
    project_id: str,
    name: str,
    body: OfficerSpec,
    request: Request,
    *,
    dependencies: ProjectOfficersDependencies = Depends(
        get_project_officers_dependencies
    ),
) -> dict[str, Any]:
    """Set up an officer, or change it: both automations in one transaction.

    The body describes the officer; everything in it is optional, and what
    is left out gets the default (a check every fifteen minutes with the
    ``centurion-wake`` expert and no workspace; a worker that runs on demand
    with a virtual workspace). An officer that exists keeps its owner, its
    run counts and what its loop remembers.
    """
    caller, _project = await dependencies.require_project_owner(
        request, dependencies.store, project_id, allow_archived=False
    )
    if not await dependencies.store.user_can_run_unattended_operations(
        caller, project_id
    ):
        raise HTTPException(status_code=403, detail=UNATTENDED_GRANT_REQUIRED)
    return await officer_setup.apply_officer(
        dependencies.store,
        project_id=project_id,
        name=name,
        spec=body,
        caller=caller,
        provisioning=dependencies.provisioning,
        create_only=request.headers.get("if-none-match") == "*",
    )


@router.delete(
    "/{project_id}/officers/{name}",
    status_code=status.HTTP_204_NO_CONTENT,
    response_model=None,
)
async def delete_project_officer(
    project_id: str,
    name: str,
    request: Request,
    *,
    memory: Literal["keep", "delete"] = "keep",
    dependencies: ProjectOfficersDependencies = Depends(
        get_project_officers_dependencies
    ),
) -> Response:
    """Remove the officer: both automations. Their jobs stay, as for any
    automation that is deleted, and so does its memory, for another officer or
    a session to go on with. ``memory=delete`` deletes it too, unless
    something else has it."""
    user, _project = await dependencies.require_project_owner(
        request, dependencies.store, project_id
    )
    if memory == "delete":
        # Asked for by itself, this is the delete of a memory, with its rules.
        await require_memory_manager(dependencies.store, user, project_id)
    if not await officer_setup.delete_officer(
        dependencies.store,
        project_id,
        name,
        delete_memory=memory == "delete",
        provisioning=dependencies.provisioning,
        memory_dependencies=dependencies.memory,
    ):
        raise HTTPException(status_code=404, detail=NO_SUCH_OFFICER)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


async def _set_hold(
    project_id: str,
    name: str,
    request: Request,
    dependencies: ProjectOfficersDependencies,
    *,
    held: bool,
) -> dict[str, Any]:
    await dependencies.require_project_owner(
        request, dependencies.store, project_id, allow_archived=held
    )
    officer = await officer_setup.hold_officer(
        dependencies.store, project_id, name, held=held
    )
    if officer is None:
        raise HTTPException(status_code=404, detail=NO_SUCH_OFFICER)
    return officer


@router.post("/{project_id}/officers/{name}/hold")
async def hold_project_officer(
    project_id: str,
    name: str,
    request: Request,
    *,
    dependencies: ProjectOfficersDependencies = Depends(
        get_project_officers_dependencies
    ),
) -> dict[str, Any]:
    """Pause both automations. A job that is running runs on to its end;
    nothing new starts, and Run now on either half is refused."""
    return await _set_hold(project_id, name, request, dependencies, held=True)


@router.post("/{project_id}/officers/{name}/release")
async def release_project_officer(
    project_id: str,
    name: str,
    request: Request,
    *,
    dependencies: ProjectOfficersDependencies = Depends(
        get_project_officers_dependencies
    ),
) -> dict[str, Any]:
    """Switch both automations on again."""
    return await _set_hold(project_id, name, request, dependencies, held=False)


class OfficerMemoryEdits(BaseModel):
    operations: list[dict[str, Any]]
    base_blob: str | None = None


async def _officer_memory(
    project_id: str,
    name: str,
    request: Request,
    dependencies: ProjectOfficersDependencies,
    *,
    writing: bool = False,
) -> memories.Access:
    user, _ = await dependencies.require_project_member(
        request, dependencies.store, project_id, allow_archived=not writing
    )
    if user.get("auth_method") == "mcp":
        raise HTTPException(403, "Use an officer's own runtime to access its memory.")
    role = await run_memories.role_in_project(
        dependencies.store, str(user["id"]), project_id
    )
    if role is None or (writing and role not in run_memories.WRITING_ROLES):
        raise HTTPException(403, "You can only read this officer's memory.")
    return await officer_memory.access_by_officer(
        dependencies.memory, project_id, name, writable=writing
    )


@router.get("/{project_id}/officers/{name}/memory")
async def read_officer_note(
    project_id: str,
    name: str,
    request: Request,
    *,
    dependencies: ProjectOfficersDependencies = Depends(
        get_project_officers_dependencies
    ),
) -> dict[str, Any]:
    """The memory this officer has. Members may read it
    (``GET …/memories/{memory}`` is the same memory by its own name)."""
    access = await _officer_memory(project_id, name, request, dependencies)
    return officer_memory.view(
        name, access, await memories.open_page(access, dependencies.memory)
    )


@router.post("/{project_id}/officers/{name}/memory/edits")
async def edit_officer_note(
    project_id: str,
    name: str,
    body: OfficerMemoryEdits,
    request: Request,
    *,
    dependencies: ProjectOfficersDependencies = Depends(
        get_project_officers_dependencies
    ),
) -> dict[str, Any]:
    """Owners and editors of the project may save line edits in one commit."""
    access = await _officer_memory(
        project_id, name, request, dependencies, writing=True
    )
    try:
        saved = await project_memories.answered(
            lambda: memories.edit(
                access,
                lines.operations_from(body.operations),
                writer="user",
                deps=dependencies.memory,
                base_blob=body.base_blob,
                check_base="base_blob" in body.model_fields_set,
            )
        )
    except memories.StaleBase as stale:
        raise HTTPException(
            409,
            {
                "code": "stale",
                "message": "The officer's memory changed. Refresh before editing.",
                "note": officer_memory.view(name, access, stale.note),
            },
        ) from stale
    return {**officer_memory.view(name, access, saved.note), "result": saved.text}
