"""Managed officer vaults, and removal of the files of deleted memories.

The project transaction only records work. Git runs after commit, with a
leader retrying missed or unconfirmed work. Never use an officer name or a
caller-provided repository to decide which file to remove.
"""

from __future__ import annotations

import asyncio
import logging
from uuid import UUID

from fastapi import HTTPException

from orchestrator.database.repositories import officer_memory as tasks
from orchestrator.services import default_project_knowledge, kb_reindex, memories
from orchestrator.services.memories import CALL_TIMEOUT, commit_message
from orchestrator.services.project_provisioning import ProjectProvisioningDependencies

logger = logging.getLogger(__name__)


def managed(ref):
    return bool(
        ref
        and ref.role == "knowledge"
        and ref.forge == "gitea"
        and ref.is_managed
        and ref.repository_id
    )


async def prepare(dependencies: ProjectProvisioningDependencies, project_id: str):
    """Check inside the authorized edit. Do not mask an older source of notes."""
    ref = await kb_reindex.resolve_kb_repo(dependencies.store, project_id)
    if managed(ref):
        return
    if ref is not None:
        raise HTTPException(
            409,
            "Officer memory needs a managed knowledge repository. This project already uses a different vault.",
        )
    if not dependencies.forge.is_initialized:
        raise HTTPException(
            503,
            "The managed knowledge repository service is unavailable. Retry officer setup later.",
        )
    try:
        legacy = await default_project_knowledge.project_has_unadopted_legacy_rows(
            dependencies.knowledge_index.vector_db, project_id
        )
    except Exception as exc:
        raise HTTPException(
            503,
            "Cannot check this project's existing notes. Retry officer setup later.",
        ) from exc
    if legacy:
        raise HTTPException(
            409,
            "Adopt this project's existing notes into a managed knowledge repository before setting up an officer.",
        )
    from orchestrator.services.project_provisioning import create_knowledge_connector

    db = dependencies.store
    owner = await tasks.vault_owner(db, UUID(project_id))
    if not owner:
        raise HTTPException(
            409, "Assign a project owner before setting up the knowledge vault."
        )
    existing = await db.get_native_project_kb_datasource_ref(project_id)
    if existing is None:
        await create_knowledge_connector(
            db, await db.get_project(project_id), str(owner)
        )
    elif not await tasks.vault_pending(db, project_id):
        raise HTTPException(
            409,
            "Repair this project's existing knowledge connector before setting up an officer.",
        )
    await tasks.request_vault(db, project_id)
    return True


async def _provision(deps, project_id):
    db = deps.store
    # The reserved connector belongs to the project. Removing the last
    # officer during a forge outage must not strand that connector.
    reserved = await db.get_native_project_kb_datasource_ref(str(project_id))
    if not reserved:
        # The project or the connector was deliberately removed.
        return True
    owner = await tasks.vault_owner(db, project_id)
    if not owner:
        return False
    await default_project_knowledge.ensure_project_knowledge(
        str(project_id),
        str(owner),
        dependencies=deps,
        reserved_connector=reserved,
    )
    return managed(await kb_reindex.resolve_kb_repo(db, str(project_id)))


async def _remove(deps, task):
    project_id = str(task["project_id"])
    ref = await kb_reindex.resolve_kb_repo(deps.store, project_id)
    if not managed(ref) or UUID(ref.repository_id) != task["repository_id"]:
        return False
    if not deps.forge.is_initialized and not await deps.forge.ensure_initialized():
        return False
    # Only officers removed before memories had rows of their own come here.
    path = f"memory/officers/{task['id']}/MEMORY.md"
    name = ref.name or ref.repo
    state = await deps.forge.read_text_file(
        name, path, ref=task["branch"], timeout=CALL_TIMEOUT
    )
    if state.status == "missing":
        return True
    if state.status not in ("found", "unreadable") or not state.blob_sha:
        return False
    result = await deps.forge.commit_text_file(
        name,
        task["branch"],
        path,
        None,
        message=commit_message("system", "remove"),
        blob_sha=state.blob_sha,
        timeout=CALL_TIMEOUT,
    )
    # On a lost response the next read sees a missing file.
    return result.status == "committed"


async def drain(
    dependencies: ProjectProvisioningDependencies, *, project_id=None, limit=8
):
    """Best effort after commit. A failed side effect must not undo the API result."""
    for _ in range(limit):
        try:
            task = await tasks.claim(dependencies.store, project_id)
        except Exception:
            logger.exception("Could not claim officer storage work")
            return
        if task is None:
            return
        try:
            done = (
                await _provision(dependencies, task["project_id"])
                if task["repository_id"] is None
                else await _remove(dependencies, task)
            )
            if done:
                await tasks.finish(dependencies.store, task)
            else:
                logger.warning("Officer storage task %s awaits retry", task["id"])
        except Exception:
            logger.exception("Officer storage task %s will be retried", task["id"])


async def officer_storage_loop(
    stop: asyncio.Event, *, dependencies: ProjectProvisioningDependencies
):
    while not stop.is_set():
        await drain(dependencies)
        await memories.clear_deleted_files(
            memories.MemoryDependencies(
                store=dependencies.store, forge=dependencies.forge
            )
        )
        try:
            await asyncio.wait_for(stop.wait(), timeout=30)
        except TimeoutError:
            pass
