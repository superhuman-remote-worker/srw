"""Provisioning and drift repair for a project's cloud, group and vault state.

Everything here is *optional* tier work hung off the two primary write paths
(``create_project`` and the project read page): a Keycloak group, a main-cloud
Space, the knowledge repository, and the ``kb`` connector that fronts it. None
of it may fail a project that has already been written — which is why every
remote effect below logs and degrades rather than raising, and why the one
place that still refuses (``MainCloudRouter.for_owner``) is caught by its
caller instead of being weakened.

The mutable pieces — the per-project heal locks and the background-repair
bookkeeping — live on :class:`ProjectRepairState`, one instance per
application, rather than as module globals a second app instance would share.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Coroutine
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlparse
from uuid import uuid4

from fastapi import HTTPException

from orchestrator.schemas.projects import ExternalKnowledgeBase
from orchestrator.services import project_cloud_connectors
from orchestrator.services.project_status import project_is_deleting
from orchestrator.services.cloud import (
    CloudBackendError,
    CloudBackendErrorKind,
    FeatureNotAvailable,
)
from orchestrator.services.cloud.config import main_cloud_selected
from orchestrator.services.cloud.identity import (
    resolve_user_identity_cached,
    with_cached_identity,
)
from orchestrator.services.connector_creation import require_connector_creation
from orchestrator.services.datasource_config import (
    validate_kb_repository_auth,
    validate_kb_repository_url,
)
from orchestrator.services.knowledge_index import (
    KnowledgeIndexDependencies,
    purge_kb_datasource_index,
)
from orchestrator.services.managed_repository_authority import (
    ManagedRepositoryAuthorityError,
    create_managed_repository,
)

BG_REPAIR_COOLDOWN_S = 3600.0


@dataclass
class ProjectRepairState:
    """The mutable bookkeeping the repair paths need, owned by one app.

    Per-project locks prevent concurrent heal attempts from creating duplicate
    Spaces (ensure_project_folder is not idempotent — each call makes a new
    drive).

    Fire-and-forget repair tasks spawned off the project-GET read path (see
    knowledge-base/knowledge/issues/project_page_open_blocks_on_cloud_heal.md part 1). The task set
    holds strong references (bare create_task results are GC-able); the
    last-fired map throttles per key so page views don't hammer Keycloak/the
    cloud backend. Both are bounded by the number of live projects/users.
    """

    heal_locks: dict[str, asyncio.Lock] = field(default_factory=dict)
    bg_repair_tasks: set[asyncio.Task] = field(default_factory=set)
    bg_repair_last: dict[str, float] = field(default_factory=dict)
    #: When a failure of (repair, cause) was last logged as a warning.
    bg_repair_warned: dict[tuple[str, str], float] = field(default_factory=dict)
    bg_repair_cooldown_s: float = BG_REPAIR_COOLDOWN_S

    async def drain(self) -> None:
        """Cancel and await every in-flight background repair (R1.B12).

        The application calls this at shutdown, before its stores close. A
        repair is re-derived from drift on a later project read, so a cancelled
        one leaves nothing to hand over. The task set is left empty and usable;
        the heal locks and the per-key throttle are bookkeeping, not tasks, and
        are left as they are. The calling task is never cancelled.
        """
        current = asyncio.current_task()
        drained = [task for task in self.bg_repair_tasks if task is not current]
        pending = [task for task in drained if not task.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        for task in drained:
            self.bg_repair_tasks.discard(task)


@dataclass(frozen=True)
class ProjectProvisioningDependencies:
    """Per-invocation collaborators for project provisioning and repair.

    ``store``, ``forge``, ``keycloak_groups`` and ``main_cloud_router`` are all
    rebound during the application's ``lifespan``; they arrive here as values
    resolved by the factory that built this dataclass, never captured at
    import.
    """

    store: Any
    forge: Any
    keycloak_groups: Any
    main_cloud_router: Any
    logger: Any
    repair: ProjectRepairState
    knowledge_index: KnowledgeIndexDependencies


def fire_background_repair(
    key: str,
    coro: Coroutine[Any, Any, Any],
    *,
    dependencies: ProjectProvisioningDependencies,
) -> bool:
    """Run ``coro`` as a fire-and-forget task, at most once per cooldown per key.

    Returns True if the task was scheduled, False if throttled (the coroutine
    is closed so it never warns "never awaited"). Nobody awaits the task, so
    an error it raises ends here, as a warning (:func:`_warn_repair_failed`).
    """
    repair = dependencies.repair
    now = time.monotonic()
    last = repair.bg_repair_last.get(key)
    if last is not None and now - last < repair.bg_repair_cooldown_s:
        coro.close()
        return False
    repair.bg_repair_last[key] = now
    task = asyncio.create_task(coro)
    repair.bg_repair_tasks.add(task)

    def done(finished: asyncio.Task[Any]) -> None:
        repair.bg_repair_tasks.discard(finished)
        if not finished.cancelled() and (error := finished.exception()) is not None:
            _warn_repair_failed(key, error, dependencies=dependencies)

    task.add_done_callback(done)
    return True


def _warn_repair_failed(
    key: str,
    error: BaseException,
    *,
    dependencies: ProjectProvisioningDependencies,
) -> None:
    """Log a failed background repair, once per cooldown for the same cause.

    A cloud that is down fails the repair of every user or project opened
    meanwhile. The first failure is the warning; the others are debug lines.
    Only an error that is not the cloud's own answer keeps its traceback.
    """
    repair = dependencies.repair
    from_cloud = isinstance(error, CloudBackendError)
    cause = f"{error.backend}:{error.kind}" if from_cloud else type(error).__name__
    warned_key = (key.partition(":")[0], cause)
    now = time.monotonic()
    last = repair.bg_repair_warned.get(warned_key)
    if last is not None and now - last < repair.bg_repair_cooldown_s:
        dependencies.logger.debug("Background repair %s failed: %s", key, error)
        return
    repair.bg_repair_warned[warned_key] = now
    dependencies.logger.warning(
        "Background repair %s failed: %s",
        key,
        error,
        exc_info=None if from_cloud else error,
    )


async def sync_project_member_to_groups(
    project_id_str: str,
    group_name: str,
    user: dict[str, Any],
    backend: Any,
    *,
    dependencies: ProjectProvisioningDependencies,
) -> None:
    """Add one member to the Keycloak group and the main cloud's group.

    Both writes are needed: Keycloak carries the `groups` token claim (durable
    across OpenCloud re-logins), the direct backend add makes the Space visible
    in the user's currently-active OpenCloud session without waiting for them
    to re-authenticate. On Nextcloud the direct add is the only writer: its
    logins no longer provision groups.

    A member without a cloud account gets one first (``ensure_user``), so a
    member who has never signed in to the cloud is in the group at once. A
    cloud refusal is logged as a warning, never raised: the member add stands,
    and the drift repair, which runs this again, retries.
    """
    if dependencies.keycloak_groups.is_initialized and user.get("keycloak_sub"):
        await dependencies.keycloak_groups.add_user_to_project_group(
            user["keycloak_sub"], project_id_str
        )
    if not backend.is_initialized:
        return

    async def ensure_account() -> Any:
        return await backend.ensure_user(
            sub=user.get("keycloak_sub") or "",
            issuer=getattr(backend, "_keycloak_issuer", "") or "",
            email=user.get("email"),
            display_name=user.get("display_name"),
            preferred_username=user.get("preferred_username"),
        )

    async def add_to_group(account: Any) -> bool:
        await backend.add_user_to_group(account, group_name)
        return True

    try:
        # Only an SSO identity gets an account up front: it is what the
        # member's login will bring. A row without one is only looked up.
        added = await with_cached_identity(
            dependencies.store,
            user,
            backend,
            add_to_group,
            lookup=ensure_account if user.get("keycloak_sub") else None,
        )
    except Exception:
        dependencies.logger.warning(
            "Project %s: member %s was not added to the cloud group %s; the "
            "next drift repair retries",
            project_id_str,
            user.get("id"),
            group_name,
            exc_info=True,
        )
        return
    if not added:
        dependencies.logger.warning(
            "Project %s: member %s is not in the cloud group %s: they have no "
            "cloud account and none was created",
            project_id_str,
            user.get("id"),
            group_name,
        )


async def remove_project_member_from_backend_group(
    project: dict[str, Any],
    user: dict[str, Any],
    *,
    dependencies: ProjectProvisioningDependencies,
) -> bool:
    """Remove a removed member from the project's main-cloud group, best
    effort; whether the cloud confirmed it.

    The counterpart of :func:`sync_project_member_to_groups`' direct add: the
    group (``project-<id>``) carries the folder's permissions in the cloud
    itself, so a member left in it keeps reaching the folder with any
    credential to their own account ("My cloud", a full-account app
    password), whatever SRW's membership says. Keycloak's group removal does
    not reach Nextcloud's group, which was added directly. A failure is
    logged, never raised: the SRW removal stands.
    """
    project_id = str(project.get("id") or "")
    if project.get("is_default") or not project.get("main_cloud_backend"):
        return False
    backend = dependencies.main_cloud_router.for_project_optional(project)
    if backend is None or not backend.is_initialized:
        dependencies.logger.warning(
            "Project %s: removed member %s stays in the main cloud's project "
            "group: no reachable backend for its installation",
            project_id,
            user.get("id"),
        )
        return False
    group_name = f"project-{project_id}"
    try:
        resolved = await resolve_user_identity_cached(dependencies.store, user, backend)
        if not resolved:
            return False
        await backend.remove_user_from_group(resolved, group_name)
    except Exception:
        dependencies.logger.warning(
            "Project %s: could not remove member %s from the main cloud's "
            "group %s; they may still reach the folder through their own "
            "cloud account",
            project_id,
            user.get("id"),
            group_name,
            exc_info=True,
        )
        return False
    return True


#: The project's cloud folder error when the main cloud is configured but
#: its installation authority is not established, so no cloud effect may run
#: (external_nextcloud_gives_srw_no_installation_proof). The heal that runs
#: when the project is opened creates the folder, and clears this, once it is.
MAIN_CLOUD_UNAVAILABLE = "main_cloud_unavailable"


async def record_project_folder_error(
    project: dict[str, Any],
    error: str | None,
    *,
    dependencies: ProjectProvisioningDependencies,
) -> None:
    """Store why the project has no main-cloud folder, or clear it (``None``).

    ``error`` is a ``CloudBackendErrorKind`` value or
    :data:`MAIN_CLOUD_UNAVAILABLE`, a closed set the project page turns into
    its own text, never the cloud's words. Unchanged values are not written.
    Never raises: the record is where a failure surfaces, not a reason to
    fail provisioning.
    """
    if project.get("main_cloud_folder_error") == error:
        return
    try:
        await dependencies.store.set_project_main_cloud_folder_error(
            str(project["id"]), error
        )
    except Exception:
        dependencies.logger.warning(
            "Project %s: could not record its cloud folder error %r",
            project.get("id"),
            error,
            exc_info=True,
        )
        return
    project["main_cloud_folder_error"] = error


async def ensure_project_cloud_resources(
    project: dict[str, Any],
    *,
    dependencies: ProjectProvisioningDependencies,
) -> dict[str, Any]:
    """Ensure a project has its Keycloak group, main-cloud Space and cloud
    folder connector — and that every current member is in both groups.

    Two conditional steps, and the connector:

    * **Folder creation** runs only when `main_cloud_folder_handle` is missing
      (protected by a per-project lock because `ensure_project_folder` is not
      idempotent — each call creates a new Space). A failure is recorded as
      the row's `main_cloud_folder_error` for the project page, and cleared
      by the create that succeeds.
    * **The cloud folder connector** (``project_cloud_connectors``) is
      created once the project has a folder in the active installation, and
      repointed when its folder handle was repaired.
    * **Member sync** runs unconditionally (the Keycloak and LibreGraph adds
      are idempotent). This repairs the common case where the Space already
      exists but the user was never added to the groups — e.g. project created
      while Keycloak admin auth was broken, or a Space adopted out-of-band.
      Primary membership writes happen at mutation time (add_project_member);
      this is pure drift repair, which is why get_project runs it as a
      throttled background task rather than on the request path (it costs
      several external HTTP round-trips — see
      knowledge-base/knowledge/issues/project_page_open_blocks_on_cloud_heal.md).

    Default projects skip both: their cloud is the owner's own root, the
    user-root connector ("My cloud", linked to the default project; main
    cloud slice 4), so a separate project Space + `project-<id>` group would
    be dead state. The cloud_storage_url branch in `get_project` resolves to
    the user's home browser URL for default projects.

    Returns the (possibly updated) project dict.
    """
    if project.get("is_default"):
        return project

    store = dependencies.store
    logger = dependencies.logger
    keycloak_groups = dependencies.keycloak_groups

    project_id_str = str(project["id"])
    project_name = project["name"]
    # A heal fired by a page open must not give a deleted project, or one
    # whose delete was decided, its group or folder back: the teardown is
    # removing them (services.project_deletion).
    current = await store.get_project(project_id_str)
    if current is None or project_is_deleting(current):
        return project
    group_name = f"project-{project_id_str}"
    if project.get("main_cloud_backend"):
        backend = dependencies.main_cloud_router.for_project_optional(project)
        if backend is None:
            # Every step below is a remote effect (ensure_group,
            # ensure_project_folder, LibreGraph member adds) and this row's
            # installation authority is unresolvable — a pre-0186 row, or an
            # instance this replica has not cached. Guessing an installation is
            # exactly what we must not do, and this helper is drift repair, not
            # a primary write path (add_project_member owns those). So skip,
            # loudly. Stamping the row (backfill) is what re-enables it.
            logger.warning(
                "Project %s: skipping cloud resource heal — no resolvable "
                "backend instance for provider %r (row needs a "
                "main_cloud_backend_instance_id backfill).",
                project_id_str,
                project.get("main_cloud_backend"),
            )
            return project
    else:
        try:
            backend = dependencies.main_cloud_router.for_owner()
        except FeatureNotAvailable as e:
            # No active backend instance is bound — an installation with no
            # main cloud configured at all. `for_owner` is right to refuse
            # rather than guess an installation, but this helper is optional
            # provisioning, not a primary write: `create_project` has already
            # committed the project and its owner membership by the time it
            # gets here, and the only caller that treats a raise as fatal is
            # its blanket 500. Degrade exactly as the `for_project_optional`
            # branch above does, and as every remote effect below already
            # does. A cloudless installation gets a project without cloud
            # resources, which is the whole point of the optional tier. Its
            # fallback backend (a development OpenCloud at localhost) still
            # reports itself configured, so the deployment's own choice
            # decides (``main_cloud_selected``).
            if (
                not main_cloud_selected()
                or not dependencies.main_cloud_router.active.is_configured
            ):
                logger.info(
                    "Project %s: skipping cloud resource provisioning — no "
                    "main cloud is configured (%s).",
                    project_id_str,
                    e,
                )
                return project
            # A configured cloud whose installation is not proven: the
            # project page says so (the admin's Main cloud page says why),
            # and the heal on the next open creates the folder once it is.
            logger.warning(
                "Project %s: no cloud folder — the main cloud's installation "
                "authority is not established (%s); retried when the project "
                "is opened.",
                project_id_str,
                e,
            )
            await record_project_folder_error(
                project, MAIN_CLOUD_UNAVAILABLE, dependencies=dependencies
            )
            return project

    handle_str = project.get("main_cloud_folder_handle")
    legacy_folder_id = project.get("nextcloud_folder_id")
    needs_folder = not (handle_str or legacy_folder_id)

    if needs_folder and backend.is_initialized:
        lock = dependencies.repair.heal_locks.setdefault(project_id_str, asyncio.Lock())
        async with lock:
            fresh = await store.get_project(project_id_str)
            if fresh is None or project_is_deleting(fresh):
                return project
            project = fresh
            if not (
                project.get("main_cloud_folder_handle")
                or project.get("nextcloud_folder_id")
            ):
                try:
                    if keycloak_groups.is_initialized:
                        await keycloak_groups.ensure_project_group(
                            project_id_str, project_name
                        )
                    await backend.ensure_group(group_name)
                    folder_handle = await backend.ensure_project_folder(
                        project_name=project_name,
                        group_id=group_name,
                        project_id=project_id_str,
                    )
                    legacy_id = backend.legacy_folder_id(folder_handle)
                    await store.update_project(
                        project_id_str,
                        main_cloud_backend=backend.backend_id,
                        main_cloud_backend_instance_id=(backend.backend_instance_id),
                        main_cloud_folder_handle=folder_handle.to_db(),
                        nextcloud_folder_id=legacy_id,
                    )
                    project["main_cloud_backend"] = backend.backend_id
                    project["main_cloud_backend_instance_id"] = (
                        backend.backend_instance_id
                    )
                    project["main_cloud_folder_handle"] = folder_handle.to_db()
                    project["nextcloud_folder_id"] = legacy_id
                    await record_project_folder_error(
                        project, None, dependencies=dependencies
                    )

                    # The project working folder is intentionally NOT attached
                    # as a `webdav` datasource: job/session workspaces get the
                    # folder cloned in (Mode-A baseline for jobs, the `projects/`
                    # sync mount for sessions), so attaching it here would
                    # double-expose the same files through the webdav_* tools.
                    # webdav_* tools are reserved for clouds that are NOT cloned
                    # (the personal home cloud + externally-attached WebDAV).
                    # See knowledge-base/knowledge/issues/main_cloud.md (Issue 1 / Issue 8).
                except Exception as e:
                    logger.warning(
                        f"Failed to create cloud resources for project "
                        f"{project_id_str}: {e}"
                    )
                    # The project stands without a folder, and its page says
                    # why (connector drivers decision 23: a folder that does
                    # not come up never blocks, and its error reaches the
                    # user).
                    await record_project_folder_error(
                        project,
                        e.kind.value
                        if isinstance(e, CloudBackendError)
                        else CloudBackendErrorKind.UNKNOWN.value,
                        dependencies=dependencies,
                    )

    # The folder's own connector, once the folder exists; repointed when the
    # project's folder handle was repaired. Never raises.
    await project_cloud_connectors.ensure_project_cloud_connector(
        store,
        project,
        active_instance_id=dependencies.main_cloud_router.active_instance_id,
        log=logger,
    )

    # Member sync — always runs when this helper does. Idempotent add in both
    # Keycloak and the backend; essential for self-healing projects whose
    # Space exists but whose members were never added to the groups. Callers
    # keep it off latency-sensitive paths (fire_background_repair).
    if keycloak_groups.is_initialized or backend.is_initialized:
        try:
            if keycloak_groups.is_initialized:
                await keycloak_groups.ensure_project_group(project_id_str, project_name)
            members = await store.get_project_members(project_id_str)
            if members:
                users = await asyncio.gather(
                    *[store.get_user(str(m["user_id"])) for m in members],
                    return_exceptions=False,
                )
                await asyncio.gather(
                    *[
                        sync_project_member_to_groups(
                            project_id_str,
                            group_name,
                            u,
                            backend,
                            dependencies=dependencies,
                        )
                        for u in users
                        if u
                    ],
                    return_exceptions=True,
                )
        except Exception as e:
            logger.debug(f"Member sync failed for project {project_id_str}: {e}")

    return project


async def _unfinished_knowledge_repository_id(
    repo_name: str,
    project_id: str,
    *,
    dependencies: ProjectProvisioningDependencies,
) -> str | None:
    """The repository id an earlier, unfinished vault creation reserved.

    A creation that failed (Gitea unavailable) or was interrupted leaves its
    durable intent ``pending`` (``created`` when only the repository row was
    lost). That is retryable by design, but the intent is keyed on the
    authority id the attempt generated: a retry under a fresh id is refused as
    another scope's, so one Gitea hiccup would keep the project vault-less for
    good. Reusing the id resumes the same intent and marker; a repository the
    earlier attempt did create is re-adopted by that marker. Best-effort: a
    failed read only gives up the resume.
    """
    try:
        intent = await dependencies.store.get_managed_repository_creation_intent(
            repo_name, repository_owner=str(dependencies.forge.repository_owner)
        )
    except Exception as exc:
        dependencies.logger.debug(
            "No resumable creation intent read for '%s': %s", repo_name, exc
        )
        return None
    if not isinstance(intent, dict):
        return None
    if (
        intent.get("authority_kind") != "project_repository"
        or str(intent.get("project_id")) != project_id
        or intent.get("access_mode") != "none"
        or not intent.get("authority_id")
    ):
        return None
    return str(intent["authority_id"])


async def provision_project_knowledge_repo(
    project: dict[str, Any],
    owner_id: str | None,
    *,
    reserved_connector: dict[str, Any] | None = None,
    dependencies: ProjectProvisioningDependencies,
) -> dict[str, Any] | None:
    """Create the project's knowledge repo and attach it as its own KB.

    Two artifacts, in this order:

    * ``project-<id8>-knowledge`` registered with role ``knowledge`` — the
      vault ``resolve_kb_repo`` prefers from now on, and the repo the
      materialisation endpoint commits notes into.
    * a ``kb`` datasource linked to the project — the design's
      "default-attached datasource" (§6). It is a **management surface**:
      something to see, list and unlink in the cockpit. It is *not* an index
      of its own. Its notes are indexed under ``kb_id = project_id`` by the
      native sweep, which is why the row carries the ``native_project_id``
      marker: without it the external sweep would index the same vault a
      second time under this row's UUID and every note would come back twice
      in search (§8, criterion 5).

    ``connection_url`` is deliberately left null. Managed URLs are now
    credential-free, but the connector is not repository transport authority;
    a second copy of "where the vault lives" is exactly the divergence §10
    warns about. ``project_repositories`` remains the one authoritative answer.

    A retry after an unfinished creation resumes that creation's intent rather
    than colliding with it (:func:`_unfinished_knowledge_repository_id`).

    Returns the created datasource row, or None when Gitea refused the repo.
    """
    store = dependencies.store
    logger = dependencies.logger

    project_id = str(project["id"])
    id8 = project_id[:8]
    repo_name = f"project-{id8}-knowledge"
    repository_id = await _unfinished_knowledge_repository_id(
        repo_name, project_id, dependencies=dependencies
    ) or str(uuid4())

    try:
        repo_url, _creation_intent = await create_managed_repository(
            store,
            dependencies.forge,
            repo_name=repo_name,
            authority_kind="project_repository",
            authority_id=repository_id,
            project_id=project_id,
            access_mode="none",
        )
    except ManagedRepositoryAuthorityError:
        logger.warning(
            "Gitea did not create knowledge repo '%s'; project %s has no "
            "file-backed vault until provisioning is retried",
            repo_name,
            project_id,
        )
        return None

    await store.add_project_repository(
        project_id=project_id,
        repository_id=repository_id,
        name=repo_name,
        repo_url=repo_url,
        role="knowledge",
        description="Project knowledge vault (OKF notes under knowledge/)",
        is_managed=True,
    )
    if owner_id:
        try:
            creator = await store.get_user(owner_id)
            if creator and creator.get("email"):
                await dependencies.forge.grant_user_repo_access(
                    creator["email"], repo_name, sub=creator.get("keycloak_sub")
                )
        except Exception as e:
            logger.warning(
                f"Failed to grant Gitea access for project creator on "
                f"knowledge repo: {e}"
            )

    # Manifest officer setup reserves the connector in the same revision as
    # the officer, so attaching the vault cannot invalidate the apply result.
    datasource = reserved_connector or await create_knowledge_connector(
        store, project, owner_id
    )
    logger.info(
        "Provisioned knowledge repo '%s' + KB connector %s for project %s",
        repo_name,
        datasource["id"],
        project_id,
    )
    return datasource


async def create_knowledge_connector(store, project, owner_id):
    """The native vault's project link, independent of forge provisioning."""
    from orchestrator.services.kb_datasources import NATIVE_PROJECT_CONFIG_KEY

    project_id = str(project["id"])
    id8 = project_id[:8]
    repo_name = f"project-{id8}-knowledge"
    from orchestrator.services.memory_connectors import ensure_memory_connector

    # The project's memories lie in the same repository, with a connector of
    # their own.
    await ensure_memory_connector(store, project, owner_id=owner_id)
    # Names are unique per (name, type, owner), so the id8 keeps two projects
    # with the same title from colliding on their KB connectors.
    return await store.create_datasource(
        name=f"{project['name']} Knowledge ({id8})",
        ds_type="kb",
        connection_url=None,
        description=(
            f"This project's knowledge base, stored in `{repo_name}`. "
            "Notes written with kb_write land here."
        ),
        config={"root_path": "knowledge", NATIVE_PROJECT_CONFIG_KEY: project_id},
        created_by=owner_id,
        read_only=True,
        scope_mode="projects",
        auto_attach=True,
        project_ids=[project_id],
    )


@dataclass(frozen=True, repr=False)
class KbVaultPlan:
    """A validated live-vault target, ready to provision.

    It carries the PAT, so it stays local to the provisioning call: never
    logged, never returned (hence the suppressed repr). ``datasource_id`` set
    means an existing connector is being adopted in place instead of a new row
    being created for the same repository.
    """

    repo_url: str
    branch: str
    forge: str
    owner: str
    repo: str
    credentials: dict[str, str]
    explicit_forge: bool
    datasource_id: str | None = None
    policy_revision: int = 0


def kb_vault_plan(
    repo_url: str | None,
    branch: str,
    credentials: dict[str, str],
    forge_override: str | None,
    *,
    datasource_id: str | None = None,
    policy_revision: int = 0,
) -> KbVaultPlan:
    """Validate a writable-vault target's URL, transport auth and forge."""
    from shared.runtime.services.forge import ForgeError, parse_owner_repo

    validated_url = validate_kb_repository_url(repo_url)
    validate_kb_repository_auth(validated_url, credentials)

    host = (urlparse(validated_url).hostname or "").lower().rstrip(".")
    explicit = forge_override is not None
    forge = forge_override or (
        "github" if host in {"github.com", "www.github.com"} else ""
    )
    if forge != "github":
        raise HTTPException(
            status_code=400,
            detail=(
                "External writable project KBs currently support GitHub only; "
                "set forge='github' for GitHub Enterprise"
            ),
        )
    try:
        owner, repo = parse_owner_repo(validated_url)
    except ForgeError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return KbVaultPlan(
        repo_url=validated_url,
        branch=branch,
        forge=forge,
        owner=owner,
        repo=repo,
        credentials=credentials,
        explicit_forge=explicit,
        datasource_id=datasource_id,
        policy_revision=policy_revision,
    )


async def plan_kb_vault_from_connector(
    datasource_id: str,
    caller: dict[str, Any] | None,
    project_id: str | None,
    *,
    dependencies: ProjectProvisioningDependencies,
) -> KbVaultPlan:
    """Check that an existing ``kb`` connector can become a project's vault.

    Adoption converts the row (see ``adopt_kb_connector_as_vault``), so every
    reason it must not be converted is checked here, before anything is
    created.
    """
    from orchestrator.services.kb_datasources import native_kb_project_id

    store = dependencies.store

    datasource = await store.get_datasource(datasource_id)
    if not datasource:
        raise HTTPException(
            status_code=404, detail=f"Connector '{datasource_id}' not found"
        )
    if str(datasource.get("type") or "") != "kb":
        raise HTTPException(
            status_code=400,
            detail=(
                "Only an OKF Knowledge Base connector can back a project knowledge base"
            ),
        )
    is_owner = str(datasource.get("created_by") or "") == str(
        (caller or {}).get("id") or ""
    )
    if not ((caller or {}).get("is_admin") or is_owner):
        raise HTTPException(
            status_code=403,
            detail="Not authorized to use this connector as a knowledge base",
        )
    if native_kb_project_id(datasource):
        raise HTTPException(
            status_code=409,
            detail="This connector is already a project's knowledge base",
        )
    if datasource.get("is_global"):
        # Adoption takes the row private and drops the index every other user
        # was reading. Same reasoning as the project-link check below.
        raise HTTPException(
            status_code=409,
            detail=(
                "This connector is published to everyone; unpublish it before "
                "using it as a project knowledge base"
            ),
        )
    linked = await store.list_datasource_projects(datasource_id)
    others = sorted(
        {str(value) for value in (linked or [])}
        - ({str(project_id)} if project_id else set())
    )
    if others:
        # Adoption narrows the connector to exactly one project. Doing that
        # silently would revoke every other project's reader access — and
        # their agents would keep listing a KB whose index no longer exists.
        raise HTTPException(
            status_code=409,
            detail=(
                "This connector is shared with other projects; unlink it from "
                "them before using it as a project knowledge base"
            ),
        )

    config = datasource.get("config") or {}
    if not isinstance(config, dict):
        config = {}
    root_path = str(config.get("root_path") or "").strip().strip("/")
    if root_path not in ("", "knowledge"):
        # kb_materialize commits every note to ``knowledge/<slug>.md``; any
        # other root would read a different folder than the agent writes.
        raise HTTPException(
            status_code=400,
            detail=(
                f"A project knowledge base is written to 'knowledge/', but this "
                f"connector reads '{root_path}/'. Set its note root to "
                "'knowledge' first."
            ),
        )

    credentials = datasource.get("credentials") or {}
    if isinstance(credentials, str):
        try:
            credentials = json.loads(credentials)
        except (json.JSONDecodeError, ValueError):
            credentials = {}
    token = (
        str(credentials.get("token") or "").strip()
        if isinstance(credentials, dict)
        else ""
    )
    if not token:
        # Reads clone over git; writes go through the GitHub contents API,
        # which has no SSH equivalent. An SSH-only connector would index fine
        # and fail on every single note write.
        raise HTTPException(
            status_code=400,
            detail=(
                "A writable project knowledge base needs a token credential; "
                "this connector has none (an SSH key cannot write notes)"
            ),
        )

    return kb_vault_plan(
        datasource.get("connection_url"),
        str(datasource.get("default_branch") or "main"),
        {"auth_method": "token", "token": token},
        str(config.get("forge") or "") or None,
        datasource_id=str(datasource["id"]),
        policy_revision=int(datasource.get("policy_revision") or 0),
    )


async def plan_external_kb_vault(
    external_kb: ExternalKnowledgeBase,
    *,
    caller: dict[str, Any] | None = None,
    project_id: str | None = None,
    dependencies: ProjectProvisioningDependencies,
) -> KbVaultPlan:
    """Resolve either request mode into one validated plan.

    Callers run this *before* creating anything, so a rejected vault cannot
    leave a half-created project behind.
    """
    if external_kb.datasource_id:
        return await plan_kb_vault_from_connector(
            external_kb.datasource_id,
            caller,
            project_id,
            dependencies=dependencies,
        )
    # An address and a token become a connector of their own; the branch above
    # takes one the caller already has.
    await require_connector_creation(caller, dependencies.store)
    return kb_vault_plan(
        external_kb.repo_url,
        external_kb.branch,
        {
            "auth_method": "token",
            "token": (
                external_kb.token.get_secret_value().strip()
                if external_kb.token
                else ""
            ),
        },
        external_kb.forge,
    )


async def adopt_kb_connector_as_vault(
    plan: KbVaultPlan,
    project_id: str,
    config: dict[str, Any],
    *,
    dependencies: ProjectProvisioningDependencies,
) -> dict[str, Any]:
    """Convert an existing connector into this project's vault row, in place.

    Copying it into a second row would leave two connectors on one repository:
    the copy indexed under the project id and the original still swept under
    its own UUID, so every note would answer a search twice — the one failure
    in knowledge-base/knowledge/features/knowledge_base_repo_separation.md that corrupts search
    rather than merely failing it.

    Scope narrows to the adopting project because the row stops being an
    external source the moment the marker lands: anyone else still holding a
    link would bind a KB whose index no longer exists.
    """
    updated = await dependencies.store.update_datasource_with_policy(
        str(plan.datasource_id),
        expected_policy_revision=plan.policy_revision,
        scope_mode="projects",
        auto_attach=True,
        project_ids=[project_id],
        config=config,
    )
    if updated is None:
        raise RuntimeError("Knowledge connector disappeared during adoption")
    return updated


async def provision_external_project_knowledge_repo(
    project: dict[str, Any],
    owner_id: str | None,
    plan: KbVaultPlan,
    *,
    dependencies: ProjectProvisioningDependencies,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Attach an existing GitHub repo and store its PAT on the native KB row."""
    from orchestrator.services.kb_datasources import NATIVE_PROJECT_CONFIG_KEY

    store = dependencies.store
    logger = dependencies.logger

    repo_url = plan.repo_url
    branch = plan.branch
    forge = plan.forge
    repo_name = plan.repo
    credentials = plan.credentials
    project_id = str(project["id"])
    id8 = project_id[:8]
    datasource_ref = await store.get_native_project_kb_datasource_ref(project_id)
    if (
        plan.datasource_id
        and datasource_ref
        and str(datasource_ref.get("id") or "") != str(plan.datasource_id)
    ):
        # Two rows marked native to one project would make the credential
        # lookup (oldest wins) resolve to a different repository than the one
        # the vault reads and writes.
        raise HTTPException(
            status_code=409,
            detail=(
                "This project already has a knowledge connector; remove it "
                "before attaching another"
            ),
        )
    repo_row = await store.add_project_repository(
        project_id=project_id,
        name=repo_name,
        repo_url=repo_url,
        role="knowledge",
        description="External project knowledge vault (OKF notes under knowledge/)",
        is_managed=False,
        branch=branch,
    )
    config = {"root_path": "knowledge", NATIVE_PROJECT_CONFIG_KEY: project_id}
    if plan.explicit_forge:
        config["forge"] = forge

    try:
        if plan.datasource_id:
            datasource = await adopt_kb_connector_as_vault(
                plan, project_id, config, dependencies=dependencies
            )
        elif datasource_ref and datasource_ref.get("id"):
            datasource_id = str(datasource_ref["id"])
            updated = await store.update_datasource(
                datasource_id,
                credentials=credentials,
                config=config,
            )
            if not updated:
                raise RuntimeError("Native project KB datasource update failed")
            datasource = await store.get_datasource(datasource_id)
            if datasource is None:
                raise RuntimeError("Native project KB datasource disappeared")
        else:
            datasource = await store.create_datasource(
                name=f"{project['name']} Knowledge ({id8})",
                ds_type="kb",
                connection_url=None,
                description=(
                    f"This project's knowledge base, stored in `{repo_name}`. "
                    "Notes written with kb_write land here."
                ),
                credentials=credentials,
                config=config,
                created_by=owner_id,
                read_only=True,
                scope_mode="projects",
                auto_attach=True,
                project_ids=[project_id],
            )
    except Exception:
        repo_id = repo_row.get("id") if isinstance(repo_row, dict) else None
        if repo_id:
            try:
                await store.remove_project_repository(str(repo_id))
            except Exception:
                logger.exception(
                    "Failed to roll back external KB repository row for project %s",
                    project_id,
                )
        raise

    if plan.datasource_id:
        # The marker is stored, so the sweep has already let go of this row.
        # Whatever it indexed under its own UUID is now unreachable weight that
        # would double every search hit if the row were ever detached again —
        # disposable cleanup, never a reason to fail a provisioned project.
        try:
            await purge_kb_datasource_index(
                str(plan.datasource_id), dependencies=dependencies.knowledge_index
            )
        except Exception:
            logger.exception(
                "Failed to purge the external index of adopted KB connector %s",
                plan.datasource_id,
            )

    logger.info(
        "Attached external %s knowledge repo '%s' + KB connector %s to project %s",
        forge,
        repo_name,
        datasource["id"],
        project_id,
    )
    return repo_row, datasource


async def provision_default_project_knowledge(
    user: dict,
    project: dict,
    *,
    dependencies: ProjectProvisioningDependencies,
) -> None:
    """Create the dedicated knowledge vault for a user's default project."""
    try:
        if dependencies.forge.is_initialized and project:
            await provision_project_knowledge_repo(
                project, str(user["id"]), dependencies=dependencies
            )
    except Exception as e:
        dependencies.logger.warning(
            f"Failed to provision default-project knowledge for user {user['id']}: {e}"
        )
