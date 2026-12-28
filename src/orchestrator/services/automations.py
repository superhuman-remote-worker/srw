"""Job-creation helper for automations.

Translates an automation row (one of the templates stored in the
``automations`` table) into an actual job by calling ``db.create_job()``
— the same DB write that the cockpit's ``POST /api/jobs`` handler issues.
Once the job lands in the table the existing dispatcher picks it up like
any other job; nothing in the agent, workspace, or job-detail view needs
to know the job came from an automation.

The reverse link is ``jobs.context->>'automation_id'``, set here on the
new job. ``automations.last_job_id`` is the forward link, written by
``db.advance_automation_after_fire`` in the cron dispatcher.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from collections.abc import Mapping
from typing import Any
from uuid import UUID

from fastapi import HTTPException

from orchestrator.security.access import project_is_archived

from orchestrator.services.agent_pod_entrypoint import (
    InvalidConfigNameError,
    validate_config_name,
)
from orchestrator.services.datasource_policy import default_datasource_selection
from orchestrator.services.transient_errors import is_outage
from orchestrator.services.default_experts import (
    ExpertSelectionError,
    resolve_root_expert,
)
from shared.network_tiers import NetworkTierRefused
from shared.runtime.core.loader import canonical_config_name, deep_merge

logger = logging.getLogger(__name__)


class AutomationWorkspaceRefused(HTTPException):
    """The workspace defaults chain refused this fire (Slice A2b, spec §7).

    Still an HTTPException, so Run now answers with the refusal. The cron tick
    records it as the automation's last status and advances the schedule
    instead of re-claiming the row on every tick.
    """


#: ``last_status`` of a cron fire that raised an error nobody chose. The
#: owner cannot act on a traceback, so the text says where one is.
FIRE_FAILED_STATUS = (
    "Not run: an internal error stopped this run ({error}). "
    "The orchestrator log has the details."
)

#: The connector policy answers with one generic sentence for every cause
#: (an owner who left the project, an owner who is no longer approved, a
#: default connector that is gone). The automation's owner needs the causes.
OWNER_CONNECTORS_UNAVAILABLE = (
    "Not run: the automation's owner cannot use their connectors in this "
    "project. Check that the owner is still an approved member of the project "
    "and that their default connectors still exist."
)


def classify_fire_error(exc: BaseException) -> tuple[str, str]:
    """Sort an error of :func:`create_job_from_automation` for its two callers.

    Returns ``(kind, text)``:

    * ``("retry", text)``: transient, nothing is recorded. The cron tick rolls
      back and claims the row again on its next pass (a bounded number of
      times, see ``cron_dispatcher.MAX_FIRE_RETRIES``). ``text`` is set when
      there is something to tell a person who clicked Run now.
    * ``("refused", reason)``: the fire cannot run as the automation is set up
      now, and the owner or an administrator can change that. The cron tick
      records the reason as the automation's last status and moves on to the
      next slot; Run now answers 409 with it.
    * ``("failed", reason)``: anything else. The cron tick records it the same
      way, because a row that raises on every tick would otherwise hold up
      every other cron automation of the installation; Run now lets it
      surface as the server error it is.
    """
    from orchestrator.database.repositories.agent_memories import MemoryNotInProject
    from orchestrator.services.datasource_policy import DatasourceUnavailableError
    from orchestrator.services.datasource_policy_errors import (
        DatasourceMaterializationAuthorizationError,
        DatasourcePolicyConflictError,
    )
    from orchestrator.services.manifest_workspace_selection import (
        WorkspaceSelectionRace,
    )

    if isinstance(exc, WorkspaceSelectionRace):
        return "retry", ""
    if isinstance(exc, DatasourcePolicyConflictError):
        # A connector's policy changed between the selection and the insert.
        return "retry", str(exc)
    if is_outage(exc):
        # ``create_job_from_automation`` works on pooled connections of its
        # own, so the cron tick's claim connection is healthy: recorded as a
        # failure, the run would be lost.
        return "retry", ""
    if isinstance(exc, MemoryNotInProject):
        return "refused", "Its memory was deleted; give it another one, or none."
    if isinstance(
        exc, (DatasourceUnavailableError, DatasourceMaterializationAuthorizationError)
    ):
        # The second is the first one's race: the owner lost approval or the
        # project between the policy check and the insert.
        return "refused", OWNER_CONNECTORS_UNAVAILABLE
    if isinstance(exc, ExpertSelectionError):
        return "refused", f"Not run: {exc}"
    if isinstance(exc, NetworkTierRefused):
        # The automation's network, or its project's default, is one this
        # fire may not have now (narrowed project, unrendered policy, VM).
        return "refused", f"Not run: {exc}"
    if isinstance(exc, HTTPException) and 400 <= exc.status_code < 500:
        detail = exc.detail if isinstance(exc.detail, str) else str(exc.detail)
        return "refused", detail
    return "failed", FIRE_FAILED_STATUS.format(error=type(exc).__name__)


def _experts_db_enabled() -> bool:
    return os.getenv("EXPERTS_DB_ENABLED", "true").lower().strip() in {
        "true",
        "1",
        "yes",
    }


def _uuid_text(value: Any) -> str | None:
    if not value:
        return None
    try:
        return str(UUID(str(value)))
    except (TypeError, ValueError, AttributeError):
        return None


def _workspace_backend(config_override: dict[str, Any]) -> str | None:
    """Return the explicitly selected workspace tier, if the template has one."""
    workspace = config_override.get("workspace")
    if not isinstance(workspace, dict):
        return None
    backend = workspace.get("backend")
    return str(backend) if backend else None


async def _resolve_worker_selection(
    db: Any,
    *,
    owner_id: str,
    project_id: str | None,
    explicit_expert_id: str | None = None,
    caller_is_admin: bool = True,
):
    owner = await db.get_user(owner_id)
    return await resolve_root_expert(
        db,
        expert_type="worker",
        user_id=owner_id,
        project_id=project_id,
        explicit_expert_id=explicit_expert_id,
        is_admin=bool((owner or {}).get("is_admin")) and caller_is_admin,
    )


async def validate_automation_expert_selection(
    db: Any,
    *,
    owner_id: str,
    project_id: str | None,
    expert: str,
    expert_id: str | None,
    caller_is_admin: bool,
) -> str:
    """Validate and normalize an automation's persisted expert source.

    Bundled experts live in ``expert``. A DB-backed worker expert must use
    ``expert_id`` while ``expert`` stays at the structural ``worker_base``.
    The visibility check runs as the automation owner because that is the
    identity used when a future scheduled fire creates its job — bounded by
    the storing request's own ``caller_is_admin``, which is already narrowed
    (a PAT without the ``admin`` scope, the view-as shadow), so a request
    cannot pin an expert only the owner's unrestricted admin flag could see.

    The bundled selector also gets the pod entrypoint's allow-list here: this
    is the write boundary for a value that is copied into ``jobs.config_name``
    by every future scheduled fire, long after the request that stored it.
    """
    try:
        validate_config_name(expert)
    except InvalidConfigNameError as exc:
        raise ExpertSelectionError(str(exc)) from exc
    config_name = canonical_config_name(expert)
    if not expert_id:
        return config_name
    if config_name != "worker_base":
        raise ExpertSelectionError(
            "expert_id cannot be combined with a bundled worker expert; "
            "select one expert source"
        )
    normalized_id = _uuid_text(expert_id)
    if not normalized_id:
        raise ExpertSelectionError("Expert is unavailable")
    if not _experts_db_enabled():
        raise ExpertSelectionError("Database-backed experts are unavailable")
    await _resolve_worker_selection(
        db,
        owner_id=owner_id,
        project_id=project_id,
        explicit_expert_id=normalized_id,
        caller_is_admin=caller_is_admin,
    )
    return config_name


async def _select_shape_workspace(
    db: Any,
    owner_id: str,
    project_id: Any,
    workspace: Any,
    config_override: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """The workspace the automation names (``job_shape.workspace``; None is
    no workspace), selected as its owner the way a job request's is."""
    from orchestrator.services.manifest_workspace_selection import (
        select_execution_workspace,
    )
    from shared.runtime.core.workspace_selection import bind_execution_workspace

    user = await db.get_user(str(owner_id))
    if not user:
        raise HTTPException(409, "The execution owner is unavailable.")
    config, selection = await select_execution_workspace(
        db,
        user,
        project_id=str(project_id) if project_id else None,
        role="worker",
        workspace=workspace,
        supplied=True,
        config_override=config_override,
    )
    return bind_execution_workspace(config_override or {}, config), selection


async def _shape_connectors(
    db: Any,
    connectors: Mapping[str, Any],
    owner_id: str,
    project_id: Any,
    workspace_backend: str | None,
) -> tuple[list[str], dict[str, int]]:
    """The connectors the automation names, by alias, as ids the owner may
    attach to a job of this project now, with their policy snapshot."""
    from orchestrator.schemas.execution_selection import ExecutionSelection
    from orchestrator.services.connector_refs import resolve_execution_connectors
    from orchestrator.services.datasource_policy import (
        authorize_datasource_selection,
    )

    project = str(project_id) if project_id else None
    requested = await resolve_execution_connectors(
        db,
        ExecutionSelection(connectors=dict(connectors)),
        owner_id=owner_id,
        project_id=project,
    )
    return await authorize_datasource_selection(
        db,
        await db.get_user(owner_id),
        owner_id,
        requested,
        [project] if project else [],
        workspace_backend,
        execution_kind="job",
    )


#: The job origin of an officer's scheduled check (``KNOWN_JOB_ORIGINS``).
WAKE_CHECK_ORIGIN = "wake_check"


async def create_job_from_automation(
    db: Any,
    automation: dict[str, Any],
    *,
    trigger_kind: str = "cron",
    extra_context: Mapping[str, Any] | None = None,
    conn: Any = None,
) -> dict[str, Any] | None:
    """Materialize a job from an automation template.

    Copies ``expert`` → ``config_name``, ``prompt`` → ``description``,
    and stamps ``context.automation_id`` / ``context.automation_name``
    so the cockpit "Runs" view (``list_automation_runs``) can join back.

    ``autonomy`` is injected into ``config_override`` because the jobs
    schema has no top-level autonomy column — dispatch reads it from
    ``config_override['autonomy']`` (src/orchestrator/main.py:933-935).

    Args:
        db: PostgresDB instance.
        automation: A row from ``automations`` (the dict returned by
            ``db.fetch_next_due_cron_automation`` or ``db.get_automation``).
        trigger_kind: "cron" today; v0.5 will pass "event" so the context
            tag can disambiguate. Stored as ``context.automation_trigger``.
        conn: The caller's connection when it already holds a transaction.
            Every read and write of the fire then runs on it. Borrowing a
            second one from the pool while holding the first hangs the whole
            process as soon as as many callers do so at once as the pool has
            free connections.

    Returns:
        The created job dict (as ``db.create_job`` returns it), with at
        minimum ``id``, ``status``, and the template-derived fields — or
        ``None`` when the automation's project is archived and the fire was
        skipped.

    Archived projects (§4.3 of
    knowledge-base/knowledge/features/project_and_job_list_filtering.md): this
    is the seam, not ``_resolve_automation_or_404``, because that guard runs
    only for non-owner, non-admin callers — the common case (cron, and the
    owner's own "Run now") bypasses it entirely. Skip and log rather than
    raise: a cron tick has no HTTP caller to receive a 409, and
    auto-disabling the automation would silently destroy the owner's
    configuration. The cron dispatcher turns ``None`` into a schedule
    advance; the ``run-now`` endpoint turns it into the 409 its caller can
    actually act on.
    """
    if conn is not None:
        async with db.using_connection(conn):
            return await _create_job_from_automation(
                db,
                automation,
                trigger_kind=trigger_kind,
                extra_context=extra_context,
                conn=conn,
            )
    return await _create_job_from_automation(
        db, automation, trigger_kind=trigger_kind, extra_context=extra_context
    )


async def _create_job_from_automation(
    db: Any,
    automation: dict[str, Any],
    *,
    trigger_kind: str,
    extra_context: Mapping[str, Any] | None,
    conn: Any = None,
) -> dict[str, Any] | None:
    """The body of :func:`create_job_from_automation`."""
    project_id_for_gate = automation.get("project_id")
    if project_id_for_gate:
        project = await db.get_project(str(project_id_for_gate))
        if project_is_archived(project):
            logger.info(
                "Automation %s skipped (%s): project %s is archived — "
                "the automation stays enabled; unarchive to resume firing",
                automation.get("id"),
                trigger_kind,
                project_id_for_gate,
            )
            return None

    # config_override starts as a copy of the automation's template; we
    # then layer the autonomy choice on top. Templates that explicitly
    # set autonomy via config_override take precedence (callers can
    # override per-automation defaults that way).
    config_override = dict(automation.get("config_override") or {})
    if "autonomy" not in config_override and automation.get("autonomy"):
        config_override["autonomy"] = automation["autonomy"]

    # Context tags drive the run-history join and give downstream code
    # (audit log, cockpit job-detail badge) the breadcrumb back to the
    # automation that fired the job.
    automation_id = str(automation["id"])
    context = {
        # What the caller adds about this one fire (who started it by hand,
        # that its prompt came with the request). Written first, so it can
        # never replace the three keys that tie the job to its automation.
        **dict(extra_context or {}),
        "automation_id": automation_id,
        "automation_name": automation.get("name") or "",
        "automation_trigger": trigger_kind,
    }

    project_id = automation.get("project_id")

    # DB-backed selections use the explicit UUID column and remain pinned.
    # `worker_base` without a UUID resolves the owner's effective default at
    # fire time. Legacy expert-name rows remain live name references, while
    # bundled names fall through to config_name when no DB row matches.
    expert_id = None
    stored_expert = str(automation.get("expert") or "worker_base")
    config_name = canonical_config_name(stored_expert)
    pinned_expert_id = _uuid_text(automation.get("expert_id"))
    legacy_uuid_id = _uuid_text(stored_expert) if not pinned_expert_id else None

    if (pinned_expert_id or legacy_uuid_id) and not _experts_db_enabled():
        raise ExpertSelectionError("Database-backed experts are unavailable")

    if _experts_db_enabled():
        from shared.runtime.core.expert_resolution import pick_expert_by_name

        owner_id = str(automation["owner_id"])
        pids = [str(project_id)] if project_id else []
        try:
            selection = None
            if pinned_expert_id or legacy_uuid_id:
                selection = await _resolve_worker_selection(
                    db,
                    owner_id=owner_id,
                    project_id=str(project_id) if project_id else None,
                    explicit_expert_id=pinned_expert_id or legacy_uuid_id,
                )
            elif config_name == "worker_base":
                selection = await _resolve_worker_selection(
                    db,
                    owner_id=owner_id,
                    project_id=str(project_id) if project_id else None,
                )

            if selection:
                expert_id = str(selection.expert["id"])
                config_name = "worker_base"
                context["expert_selection"] = {
                    "source": selection.source,
                    "expert_id": expert_id,
                }
                if selection.project_override:
                    # Project expert settings sit below the automation's own
                    # per-run override, matching the normal root-job path.
                    config_override = deep_merge(
                        selection.project_override, config_override
                    )
            else:
                async with db.transaction_scope():
                    candidates = await db.list_experts_visible(
                        user_id=owner_id, project_ids=pids, expert_type="worker"
                    )
                    matches = [c for c in candidates if c["name"] == stored_expert]
                    winner = pick_expert_by_name(matches, owner_id, set(pids))
                    if winner:
                        selection = await _resolve_worker_selection(
                            db,
                            owner_id=owner_id,
                            project_id=str(project_id) if project_id else None,
                            explicit_expert_id=str(winner["id"]),
                        )
                        expert_id = str(selection.expert["id"])
                        config_name = "worker_base"
                        context["expert_selection"] = {
                            "source": "legacy_name",
                            "expert_id": expert_id,
                        }
                        if selection.project_override:
                            config_override = deep_merge(
                                selection.project_override, config_override
                            )
        except Exception as e:
            # Explicit IDs and the unpinned default contract must fail loud.
            # Only a legacy name may safely fall through to a bundled config.
            if pinned_expert_id or legacy_uuid_id or config_name == "worker_base":
                raise
            logger.warning(
                "Automation expert resolution failed (using config_name): %s", e
            )

    owner_id = str(automation["owner_id"])
    target_project_ids = [str(project_id)] if project_id else []
    from orchestrator.services.manifest_workspace_selection import (
        WorkspaceSelectionRace,
        select_project_workspace_default,
    )

    # The automation's own job shape: its workspace and its connectors, for
    # every trigger type (a live automation's fire builds a job request from
    # the same shape, services/live/inbound.py). Without a shape the job gets
    # the project's workspace default and the owner's connector defaults.
    shape = automation.get("job_shape") or {}
    try:
        if "workspace" in shape:
            (
                config_override,
                workspace_selection,
            ) = await _select_shape_workspace(
                db, owner_id, project_id, shape["workspace"], config_override
            )
        else:
            (
                config_override,
                workspace_selection,
            ) = await select_project_workspace_default(
                db,
                owner_id,
                project_id,
                config_override,
            )
    except WorkspaceSelectionRace:
        raise  # transient: the tick rolls back and re-claims the row
    except HTTPException as exc:
        raise AutomationWorkspaceRefused(exc.status_code, exc.detail) from exc
    workspace_backend = _workspace_backend(config_override)

    # Automations intentionally store no connector selection in v1. Resolve
    # the owner's live defaults for every fire (cron and Run now), after the
    # effective project and workspace tier are known. The policy service also
    # verifies that the stored owner remains approved and a member of every
    # target project. Let that denial propagate: creating no job is safer than
    # running an unattended automation with a reduced or over-broad contract.
    shape_connectors = (shape.get("execution") or {}).get("connectors")
    if shape_connectors is not None:
        # Named connectors are the whole selection, as on a job request:
        # resolved and authorized as the owner at every fire, so a connector
        # the owner lost since the automation was saved refuses the fire.
        datasource_ids, datasource_policy_revisions = await _shape_connectors(
            db, shape_connectors, owner_id, project_id, workspace_backend
        )
        selection_origin = "explicit"
    else:
        (
            datasource_ids,
            datasource_policy_revisions,
        ) = await default_datasource_selection(
            db,
            owner_id,
            target_project_ids,
            workspace_backend,
            execution_kind="job",
            unattended=True,
        )
        selection_origin = "default"
    # The automation's own network, checked again now as its owner: a project
    # narrowed since it was saved refuses a wider one.
    network_choice = {}
    requested_network = (automation.get("job_shape") or {}).get("network_tier")
    if requested_network is not None:
        owner = await db.get_user(owner_id)
        network_choice = {
            "requested_network_tier": requested_network,
            "caller_is_admin": bool((owner or {}).get("is_admin")),
        }

    # Two facts only this function writes on a job (migration 0600): which
    # automation fired it, and its role when that automation is one half of an
    # officer. A wake check gets an origin of its own, so job lists can hide
    # the 96 a day apart from other automation jobs.
    officer_role = automation.get("officer_role") or None

    # Who the job is: the memory this automation has, if it has one.
    memory_id = _uuid_text(automation.get("memory_id"))
    from orchestrator.services.memory_connectors import attach as attach_memory

    datasource_ids, datasource_policy_revisions, _ = await attach_memory(
        db,
        memory_id,
        project_id=str(project_id) if project_id else None,
        datasource_ids=datasource_ids,
        policy_revisions=datasource_policy_revisions,
    )

    job = await db.create_job(
        **network_choice,
        **(
            {"workspace_selection": workspace_selection}
            if workspace_selection is not None
            else {}
        ),
        # A caller that holds a transaction (the officer loop) gets the
        # INSERT inside it, so "this job exists" and what the caller records
        # about it land together or not at all.
        **({"conn": conn} if conn is not None else {}),
        automation_id=automation_id,
        officer_role=officer_role,
        **({"memory_id": memory_id} if memory_id else {}),
        origin=WAKE_CHECK_ORIGIN if officer_role == "wake" else "automation",
        description=automation["prompt"],
        config_name=config_name,
        config_override=config_override,
        context=context,
        user_id=owner_id,
        project_id=str(project_id) if project_id else None,
        priority=int(automation.get("priority", 5)),
        expert_id=expert_id,
        datasource_ids=datasource_ids,
        datasource_selection_provenance={
            "origin": selection_origin,
            "creation_path": "automation",
            "trigger_kind": trigger_kind,
            "effective_work_owner_id": owner_id,
            "target_project_ids": target_project_ids,
            "datasource_ids": datasource_ids,
            "policy_revisions": datasource_policy_revisions,
            "resolved_at": datetime.now(timezone.utc).isoformat(),
        },
        datasource_policy_revisions=datasource_policy_revisions,
        authority_user_id=owner_id,
        authority_project_ids=target_project_ids,
    )

    logger.info(
        "Automation %s fired (%s) → job %s (datasource_defaults=%s)",
        automation_id,
        trigger_kind,
        job.get("id"),
        len(datasource_ids),
    )
    return job


__all__ = [
    "AutomationWorkspaceRefused",
    "FIRE_FAILED_STATUS",
    "OWNER_CONNECTORS_UNAVAILABLE",
    "classify_fire_error",
    "create_job_from_automation",
    "validate_automation_expert_selection",
]
