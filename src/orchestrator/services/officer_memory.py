"""Resolve a memory subject from current server facts on every read and edit."""

from __future__ import annotations

from fastapi import HTTPException

from orchestrator.database.repositories import officer_memory as store
from orchestrator.services.personal_memory import OfficerSubject


async def access(db, user_id, project_id, *, worker=False):
    """Check current membership and unattended authority, including revocation."""
    user = await db.get_user(str(user_id))
    if not user or not user.get("is_approved"):
        return None
    role = (
        "owner"
        if user.get("is_admin")
        else await db.get_user_role_in_project(str(project_id), str(user_id))
    )
    if worker and (
        role not in ("owner", "editor")
        or not await db.user_can_run_unattended_operations(user, str(project_id))
    ):
        return None
    return role


async def for_talk(db, thread_id, user_id, project_id):
    if not (project_id and thread_id and user_id):
        return None
    binding = await store.talk_binding(db, thread_id, project_id, user_id)
    if not binding:
        return None
    role = await access(db, user_id, project_id)
    if not role:
        return None
    return OfficerSubject(
        str(binding["worker_id"]), str(project_id), binding["officer"], role == "owner"
    )


async def subject_for_actor(db, actor, *, writing=False) -> OfficerSubject:
    subject = None
    if actor.caller_kind == "human":
        subject = await for_talk(db, actor.thread_id, actor.user_id, actor.project_id)
    elif actor.caller_kind == "worker":
        binding = await store.job_binding(db, actor)
        if binding and await access(db, actor.user_id, actor.project_id, worker=True):
            subject = OfficerSubject(
                str(binding["worker_id"]),
                actor.project_id,
                binding["officer"],
                binding["officer_role"] == "worker",
                str(binding["job_id"]),
            )
    if subject is None or (writing and not subject.writable):
        raise HTTPException(
            403, "This runtime cannot access the officer's memory for this action."
        )
    return subject


async def for_member(db, user, project_id, name, *, writing=False):
    """The public routes accept a person's credentials only."""
    from orchestrator.database.repositories import officers

    if user.get("auth_method") == "mcp":
        raise HTTPException(403, "Use an officer's own runtime to access its memory.")
    async with db.acquire() as conn:
        pair = await officers.officer_rows(conn, project_id, name)
    worker = next((row for row in pair if row["officer_role"] == "worker"), None)
    if worker is None:
        raise HTTPException(404, "This officer has no worker.")
    return OfficerSubject(str(worker["id"]), str(project_id), name, writing)


def view(subject, note):
    import shared.personal_memory as lines

    used, characters = lines.usage(note.content)
    return {
        "officer": subject.name,
        "source": subject.path,
        "available": note.available,
        "reason": note.reason,
        "reason_text": "The officer's project needs a reachable managed knowledge repository."
        if not note.available
        else None,
        "content": note.content,
        "blob": note.blob,
        "used": {"lines": used, "characters": characters},
        "limits": {
            "lines": lines.MAX_LINES,
            "characters": lines.MAX_CHARS,
            "line_characters": lines.LINE_CHARS,
        },
        "last_writer": note.last_writer,
        "updated_at": note.updated_at.isoformat() if note.updated_at else None,
    }


async def edit(subject, body, deps):
    import shared.personal_memory as lines
    from orchestrator.services import personal_memory as memory

    try:
        saved = await memory.edit(
            subject,
            lines.operations_from(body.operations),
            writer="user",
            deps=deps,
            base_blob=body.base_blob,
            check_base="base_blob" in body.model_fields_set,
        )
    except lines.Refused as exc:
        raise HTTPException(422, {"code": exc.case, "message": exc.text}) from exc
    except memory.StaleBase as exc:
        raise HTTPException(
            409,
            {
                "code": "stale",
                "message": "The officer's memory changed. Refresh before editing.",
                "note": view(subject, exc.note),
            },
        ) from exc
    except memory.MemoryUnavailable as exc:
        raise HTTPException(409, "The officer's memory is unavailable.") from exc
    except memory.NotSaved as exc:
        raise HTTPException(503, "The repository did not confirm the save.") from exc
    return {**view(subject, saved.note), "result": saved.text}
