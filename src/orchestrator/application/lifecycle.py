"""Application startup and shutdown (R1.B11 phases).

``lifespan`` runs the two preflight refusals, then ``start_application``
(``open_stores`` → ``bind_services`` → ``start_background_tasks``), yields, and
runs ``stop_application``. A failed startup runs the ordinary shutdown and
re-raises; a failed background task does not stop the rest of shutdown.
Late-bound collaborators (usage ledger, metering bootstrap, persistent thread
recycler, shutdown event) are assigned on the application's resources here.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI

from orchestrator import graph_routes
from orchestrator.application import (
    background_tasks as background_tasks_composition,
    catalogue as catalogue_composition,
    jobs as jobs_composition,
    preparation as preparation_composition,
    workflows as workflows_composition,
    workspace as workspace_composition,
)
from orchestrator.application.resources import ApplicationResources, bound
from orchestrator.services import (
    agent_provisioner as agent_provisioner_module,
    canvas_office,
    cloud_outbox_connectors,
    cloud_user_root,
    container_provisioner as container_provisioner_module,
    default_experts,
    docker_provisioner as docker_provisioner_module,
    email,
    ide_proxy,
    ide_session,
    imap_poller as imap_poller_module,
    inbound_reply as inbound_reply_service,
    job_dispatcher,
    job_workspace_runtime,
    nats_bridge as nats_bridge_module,
    notification_actions as notification_action_service,
    notification_service as notification_service_module,
    officer_paging as officer_paging_service,
    orchestrator_identity,
    persistent_provisioner as persistent_provisioner_module,
    memory_connectors,
    project_cloud_connectors,
    readiness as readiness_service,
    session_wake,
    sitrep as sitrep_service,
    snapshot_service as snapshot_service_module,
    startup_backfills,
    sudo_gate as sudo_gate_module,
    virtual_workspace,
    vm_provisioner as vm_provisioner_module,
    workspace_suspension,
)
from orchestrator.services.application_tasks import ApplicationTaskSet
from orchestrator.services.cloud import instance_registry
from orchestrator.services.cloud.reload import fire_reload
from orchestrator.services.cloud_pricing import CloudCostEstimator
from orchestrator.services.infrastructure_metering import bootstrap
from orchestrator.services.job_workspace_wake import WakeDependencies
from orchestrator.services.persistent_recycler import PersistentThreadRecycler
from orchestrator.services.usage_ledger import UsageLedger, UsageRates
from orchestrator.services.usage_rollup import UsageRollup

logger = logging.getLogger(__name__)


def bind_officer_wake_metering(resources: ApplicationResources) -> None:
    """Bind this application's store to its usage ledger for Officer wakes.

    The daily-ceiling brake runs inside the session-wake drain, which every
    caller reaches with only the store. The provider reads this
    application's ``usage_ledger`` per check, so a ledger built later in startup
    (or never, without the audit tier) is seen (R1.B10 per-store binding).
    """
    session_wake.bind_officer_wake_metering(
        resources.postgres_db, lambda: resources.usage_ledger
    )


def bind_default_job_lane(resources: ApplicationResources) -> None:
    """Bind the lane resolver of job admission to the store, for the Jobs that
    reach ``create_job`` without a lane."""

    def default_job_lane(backend: str) -> str | None:
        return job_workspace_runtime.resolve_requested_job_execution_lane(
            None,
            default_stateless=resources.settings.stateless_worker_default_enabled,
            needs_vm=backend == "vm",
            needs_sandbox=backend == "sandbox",
            dependencies=preparation_composition.job_workspace_runtime_dependencies(
                resources
            ),
        )

    resources.postgres_db.default_job_lane = default_job_lane


async def open_stores(resources: ApplicationResources) -> tuple[bool, Any]:
    """Connect the databases, run migrations and seeds, build the usage ledger
    and the metering bootstrap, and run the startup backfills.

    Returns whether the audit tier is ready and the metering schema
    capabilities; the background tasks need both.
    """

    # Connect to databases
    await resources.postgres_db.connect()
    await resources.vector_db.connect()
    if os.getenv("COLLABORA_ENABLED", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }:
        if await canvas_office.warm_collabora_discovery():
            logger.info("Collabora discovery cache warmed")
        else:
            logger.warning(
                "Collabora is enabled but discovery is unavailable; "
                "Office Canvas capability remains dark"
            )

    # Audit DB is the non-load-bearing observability tier: a connect failure
    # must NOT abort startup (unlike the control-plane + vector DBs above).
    # Log loudly, then degrade — product flow survives the audit store's outage.
    audit_ready = False
    if resources.audit_db is None:
        logger.info(
            "Audit DB disabled (AUDIT_POSTGRES_* unset) — Postgres audit store "
            "inactive; audit writes and reads no-op until it is configured."
        )
    else:
        try:
            await resources.audit_db.connect()
            audit_ready = True
        except Exception:
            logger.exception(
                "Audit DB connect failed — continuing without the audit store. "
                "Check AUDIT_POSTGRES_* and the srw-auditdb server."
            )

    # Audit reads are served by the Postgres AuditStore (audit_reader is bound to
    # it at construction). Connect its read pool when the tier is present; a
    # connect failure leaves is_available=False -> the endpoints' degraded shapes,
    # never fatal (non-load-bearing tier).
    if resources.audit_db is not None:
        await resources.audit_store.connect()
        logger.info("Audit reads served by Postgres AuditStore")

    # Apply pending migrations on each DB. Each PostgresDB instance is
    # bound to its migrations directory at construction time; the runner
    # serializes via pg_advisory_xact_lock and refuses to proceed on
    # checksum drift or a dirty row from a prior failure (see
    # knowledge-base/knowledge/db_migration.md §Operational runbook for repair steps).
    await resources.postgres_db.apply_migrations()
    from orchestrator.services.manifest_experts import (
        installed_srw_image,
        migrate_stored_experts,
        seed_bundled_expert_manifests,
    )

    from orchestrator.services.manifest_approved_images import (
        ApprovedImagesConfigurationError,
        validate_approved_images,
    )

    resources.postgres_db.manifest_runtime_image = installed_srw_image()
    # The approved harness images, read by dispatch to tell a custom-image pod
    # from a default one. An invalid list approves nothing; admission reports
    # the same error to whoever submits an approved image.
    try:
        resources.postgres_db.manifest_approved_images = validate_approved_images(
            os.environ.get("MANIFEST_APPROVED_IMAGES", "[]")
        )
    except ApprovedImagesConfigurationError as exc:
        logger.warning("%s No harness image is approved.", exc)
        resources.postgres_db.manifest_approved_images = ()
    # The datasource write-through describes a row's Connector with the
    # application's own drivers (manifest_connectors).
    resources.postgres_db.connector_drivers = resources.connector_drivers
    bind_default_job_lane(resources)
    resources.postgres_db.manifest_skills_provider = (
        lambda *args, **kwargs: catalogue_composition.expert_catalog_service(
            resources
        ).gather_in_scope_skills(*args, **kwargs)
    )
    resources.postgres_db.manifest_skill_refs_provider = (
        lambda *args, **kwargs: catalogue_composition.expert_catalog_service(
            resources
        ).prefetch_skill_refs(*args, **kwargs)
    )
    await migrate_stored_experts(resources.postgres_db)
    managed_defaults = await default_experts.seed_managed_default_experts(
        resources.postgres_db, catalogue_composition.get_config_dir()
    )
    await seed_bundled_expert_manifests(
        resources.postgres_db, catalogue_composition.get_config_dir()
    )
    from orchestrator.services.builtin_workspace_templates import (
        reconcile_builtin_workspace_templates_at_startup,
    )

    await reconcile_builtin_workspace_templates_at_startup(resources.postgres_db)
    from orchestrator.services.workspace_defaults_backfill import (
        backfill_workspace_defaults,
    )
    from orchestrator.services.workspace_defaults_resolution import (
        check_installation_workspace_defaults,
    )

    try:
        moved = await backfill_workspace_defaults(resources.postgres_db)
        logger.info("Workspace defaults backfill: %s", moved)
    except Exception:
        logger.exception(
            "Workspace defaults backfill failed; it retries at the next start"
        )
    await check_installation_workspace_defaults(resources.postgres_db)
    from orchestrator.services.manifest_connectors import migrate_stored_connectors

    # Connectors before the Projects that will reference them (slice D3c).
    await migrate_stored_connectors(resources.postgres_db)
    from orchestrator.services.manifest_projects import migrate_projects

    await migrate_projects(resources.postgres_db)
    from orchestrator.services.project_connectors import heal_project_connectors

    # Project manifests list their links as Connector refs; older ones still
    # hold inline datasource children or drifted (slice D3c). Never fatal.
    try:
        await heal_project_connectors(resources.postgres_db)
    except Exception:
        logger.exception(
            "Project connector entries were not healed; it retries at the next start"
        )
    from orchestrator.services.manifest_phase_prompt_retirement import (
        retire_manifest_phase_prompts,
    )

    # Migration 0567 strips the retired strategic/tactical expert prompts from
    # the experts rows; this strips current Expert and Project manifests the
    # same way, as new revisions. Idempotent and never fatal.
    try:
        retired = await retire_manifest_phase_prompts(resources.postgres_db)
        if any(retired.values()):
            logger.info("Retired expert phase prompts: %s", retired)
    except Exception:
        logger.exception(
            "Retired expert phase prompts were not removed from manifests; "
            "it retries at the next start"
        )
    from orchestrator.services.expert_phases_backfill import (
        backfill_existing_phases,
    )

    # Before the `phases` setting every job planned in phases. Once per
    # installation, write `phases: true` on the stored Experts and automations
    # that do not state it, so nothing an operator set up changes by itself.
    # Never fatal: without its marker row the pass runs again at the next start.
    try:
        marked = await backfill_existing_phases(resources.postgres_db)
        if marked is not None:
            logger.info("Phases backfill: %s", marked)
    except Exception:
        logger.exception(
            "Experts and automations from before the phases setting were not "
            "marked; it retries at the next start"
        )
    resources.postgres_db.manifests_ready = True
    logger.info(
        "Managed expert defaults ready: worker=%s session=%s",
        managed_defaults.get("worker"),
        managed_defaults.get("session"),
    )
    await resources.vector_db.apply_migrations()
    if resources.audit_db is not None and audit_ready:
        try:
            await resources.audit_db.apply_migrations()
        except Exception:
            logger.exception(
                "Audit DB migrations failed — disabling audit store for this "
                "process (non-load-bearing)."
            )
            audit_ready = False
    logger.info("Database migrations applied")

    # Promote the legacy Tavily secret before any bundled SearXNG seed. This
    # preserves Tavily as primary on upgrades and leaves SearXNG available for
    # the optional fallback slot.
    try:
        from orchestrator.seed.llm_config import ensure_tavily_search_endpoint

        if await ensure_tavily_search_endpoint(resources.postgres_db):
            logger.info("Tavily search provider registered from TAVILY_API_KEY")
    except Exception:
        logger.warning("ensure_tavily_search_endpoint failed at startup", exc_info=True)

    # Auto-wire the ElevenLabs TTS provider when ELEVENLABS_API_KEY is present,
    # so the read-aloud voice provider appears with no manual Admin step (same
    # pattern as the codex proxy). Best-effort: never blocks startup.
    try:
        from orchestrator.seed.llm_config import ensure_elevenlabs_tts_endpoint

        if await ensure_elevenlabs_tts_endpoint(resources.postgres_db):
            logger.info("ElevenLabs TTS provider registered from ELEVENLABS_API_KEY")
    except Exception:
        logger.warning(
            "ensure_elevenlabs_tts_endpoint failed at startup", exc_info=True
        )

    # Usage-metering ledger (Slice 4). Writes go to the auditdb usage_events
    # table (None → no-op when the audit tier is absent); rates resolve against
    # the app-DB usage_rates table created by the migration above. Built here so
    # both pools + the schema are ready. Emitters (compute / LLM materialization)
    # and /api/usage read this singleton.
    audit_usage_pool = (
        resources.audit_db.pool
        if (resources.audit_db is not None and audit_ready)
        else None
    )
    canonical_usage_rates = UsageRates(resources.postgres_db.pool)
    resources.usage_ledger = UsageLedger(
        audit_usage_pool,
        canonical_usage_rates,
    )
    bind_officer_wake_metering(resources)

    # Pin a default for each required capability that has catalog rows but no
    # pin (bare-metal init.py rows, installs upgraded with rows never pinned).
    # A model that also reads pictures gets four metered test requests.
    await readiness_service.try_auto_pin_required_defaults(
        resources.postgres_db, usage_ledger=resources.usage_ledger
    )

    # Rollup over the ledger (Phase 6 / D-1): aggregates the auditdb usage_events
    # firehose into the app-DB usage_daily mirror (+ rollup_state watermark) and
    # serves /api/usage from it for closed days, raw for the open tail. Same
    # availability posture as the ledger (needs both pools).
    resources.usage_rollup = UsageRollup(
        resources.audit_db.pool
        if (resources.audit_db is not None and audit_ready)
        else None,
        resources.postgres_db.pool,
        resources.usage_ledger,
    )
    resources.usage_cloud_estimator = CloudCostEstimator(resources.postgres_db.pool)

    # Infrastructure metering paths are independently gated and additionally
    # schema-probed. Both DBs are probed after migrations because app/audit
    # migration order must never be inferred from one process's startup order.
    # Heal the rolling current+2 partition window before the one-shot probe. If
    # a pod first restarts after a UTC month boundary, waiting for the later
    # maintenance task would otherwise freeze Slice 0 unavailable until another
    # restart even though maintenance successfully creates the missing leaf.
    # Infrastructure metering: which paths this process runs is decided once
    # here, after both databases migrated (R1.B11 moved the bootstrap to its
    # domain; this module keeps the state the reporting routes read).
    metering = await bootstrap.bootstrap_infrastructure_metering(
        app_pool=resources.postgres_db.pool,
        audit_usage_pool=audit_usage_pool,
        usage_ledger=resources.usage_ledger,
        canonical_usage_rates=canonical_usage_rates,
        lifecycle_identity_authenticated=lambda: (
            nats_bridge_module.nats_bridge.lifecycle_identity_authenticated
        ),
    )
    metering_capabilities = metering.capabilities
    resources.metering = metering

    # Idempotent data backfills (R1.B11: moved to services/startup_backfills).
    await startup_backfills.run_startup_backfills(
        resources.postgres_db, main_cloud_router=resources.main_cloud_router
    )
    return audit_ready, metering_capabilities


async def establish_main_cloud_authority(
    resources: ApplicationResources, legacy_overlay: Any
) -> None:
    """Adopt the main cloud's installation authority and run the backfills
    that need it; raises when the installation can't be proven (the cloud is
    not answering yet, or Helm describes another one). Safe to run again
    after a failure: each step is idempotent on every replica."""
    await instance_registry.initialize_main_cloud_instance_authority(
        resources.postgres_db,
        resources.main_cloud_router,
        replace_installation=(
            resources.settings.main_cloud_replace_installation or None
        ),
        notify=lambda instance_id: fire_reload(resources.postgres_db, instance_id),
        legacy_overlay=legacy_overlay,
    )
    await instance_registry.preload_retained_main_cloud_instances(
        resources.postgres_db, resources.main_cloud_router
    )
    # agent-service's app password (bundled Nextcloud performance WP1b),
    # adopted from the store or minted once per installation, before the
    # first agent payload hands its credentials out. Never raises.
    await instance_registry.adopt_main_cloud_service_credentials(
        resources.main_cloud_router
    )
    # Every project folder of the now-authoritative active installation
    # has its own connector (main cloud slice 3). Idempotent on every
    # replica (the key is unique); a failure only defers it.
    try:
        await project_cloud_connectors.backfill_project_cloud_connectors(
            resources.postgres_db,
            active_instance_id=resources.main_cloud_router.active_instance_id,
        )
    except Exception:
        logger.error(
            "Project cloud folder connectors backfill failed; it retries "
            "at the next start",
            exc_info=True,
        )
    # Every project has its memory connector. Idempotent on every replica;
    # one that is missing is made when a memory is picked.
    try:
        await memory_connectors.backfill_memory_connectors(resources.postgres_db)
    except Exception:
        logger.error(
            "Memory connectors backfill failed; it retries at the next start",
            exc_info=True,
        )
    # Every approved user has their own session outbox (main cloud slice
    # 6.1), idempotently on every replica (the key is unique).
    try:
        await cloud_outbox_connectors.backfill_cloud_outbox_connectors(
            resources.postgres_db,
            active_instance_id=resources.main_cloud_router.active_instance_id,
        )
    except Exception:
        logger.error(
            "Session outbox connectors backfill failed; it retries at the next start",
            exc_info=True,
        )
    # Every approved user whose main cloud has user roots has their own
    # "My cloud" (main cloud slice 4), re-pointed when the installation
    # changed; idempotently on every replica (the key is unique).
    try:
        await cloud_user_root.backfill_user_root_connectors(
            resources.postgres_db, resources.main_cloud_router
        )
        # "Connect your cloud" flows a restart interrupted are polled again.
        await cloud_user_root.resume_pending_connects(
            resources.postgres_db,
            resources.main_cloud_router,
            resources.cloud_root_connect_flows,
        )
    except Exception:
        logger.error(
            "User cloud root connectors backfill failed; it retries at the next start",
            exc_info=True,
        )
    if legacy_overlay is not None:
        try:
            await resources.postgres_db.delete_system_setting("main_cloud")
            logger.warning(
                "Removed the legacy main_cloud settings row (backend %s); "
                "the main cloud is configured by Helm only",
                instance_registry.legacy_overlay_summary(legacy_overlay)["backend_id"],
            )
        except Exception:
            logger.warning(
                "Failed to remove inert legacy main_cloud setting",
                exc_info=True,
            )


async def bind_services(resources: ApplicationResources) -> None:
    """Bind clients, provisioners and notification services to the stores."""

    # Wire the model registry's catalog lookup to the DB. The registry lives
    # in src/core/ and must not import orchestrator/, so the hook is injected
    # here (and unset on shutdown below). custom/system lookups were retired
    # along with user_llm_endpoint_models — the catalog covers both scopes.
    from shared.runtime.core.model_registry import register_catalog_lookup

    register_catalog_lookup(resources.postgres_db.resolve_catalog_model)

    # Share the selected audit reader + the app DB with graph_routes.
    graph_routes.set_audit_reader(resources.audit_reader)
    graph_routes.set_postgres_db(resources.postgres_db)

    # Initialize Gitea workspace delivery (graceful if unavailable)
    await resources.gitea_client.ensure_initialized()

    # Configure Gitea OIDC auth source (graceful if unconfigured)
    await resources.gitea_client.ensure_oidc_configured()

    # Initialize Keycloak group sync (graceful if unavailable)
    await resources.keycloak_groups.ensure_initialized()

    # Adopt the exact durable backend installation before any main-cloud
    # effect. The configuration is Helm's alone (main_cloud_as_connectors.md,
    # "Configuration: Helm only"): the first boot adopts what Helm describes,
    # later boots reconcile the active instance with it (instance_registry),
    # and the immutable instance snapshot + singleton CAS pointer stay the
    # sole routing authority. A legacy ``system_settings.main_cloud`` overlay
    # row (one-time input before 0186) is no configuration: it is removed once
    # an instance is active, and until then it only stops a first boot from
    # adopting a Helm description of another cloud (instance_registry).
    # Every protected session has its protected folder recorded (main cloud
    # slice 5): one an older orchestrator created while this one rolled out
    # is copied from its thread_mounts row under the same id. Idempotent on
    # every replica; when the count stays 0 for a release, the thread_mounts
    # fallback can go.
    try:
        copied = await resources.postgres_db.backfill_thread_protected_sources()
        logger.info(
            "Protected session folders backfill: %d copied from thread_mounts",
            copied,
        )
    except Exception:
        logger.error(
            "Protected session folders backfill failed; it retries at the next start",
            exc_info=True,
        )
    # What an orchestrator of the version before still saved to the two old
    # memory tables while this one was starting. Goes with those tables.
    try:
        await resources.postgres_db.copy_older_memory_rows()
    except Exception:
        logger.error(
            "Older memory rows not copied; tried again at the next start", exc_info=True
        )
    try:
        _legacy_overlay = await resources.postgres_db.get_system_setting("main_cloud")
    except Exception as _e:
        logger.warning("Legacy main cloud overlay read failed at startup: %s", _e)
        _legacy_overlay = None
    try:
        await establish_main_cloud_authority(resources, _legacy_overlay)
    except Exception as _e:
        # Main cloud is optional for the rest of the orchestrator, but an
        # unbound env adapter must never become a fallback routing authority.
        # It remains uninitialized and every cloud effect fails closed until
        # the authority is established: the cloud may still be starting (a
        # rollout recreates it together with this pod), so a background task
        # keeps trying (background_tasks, ``main_cloud_authority_retry``).
        logger.error(
            "Main cloud installation authority is unavailable; cloud effects "
            "remain disabled until it is established (retried in the "
            "background): %s",
            _e,
        )
        # The admin Main cloud page reports why until a retry succeeds.
        resources.main_cloud_authority_unavailable = (
            instance_registry.authority_unavailable_reason(_e)
        )

        async def _retry_authority(overlay: Any = _legacy_overlay) -> None:
            try:
                await establish_main_cloud_authority(resources, overlay)
            except Exception as exc:
                resources.main_cloud_authority_unavailable = (
                    instance_registry.authority_unavailable_reason(exc)
                )
                raise
            resources.main_cloud_authority_unavailable = None

        resources.main_cloud_authority_retry = _retry_authority

    # Issue 5: warn loudly if the *active* backend's required secrets are not
    # present in the env — it is silently running on built-in DEV credentials
    # and will fail at the first cloud call. Non-fatal (graceful-degradation
    # convention + local/dev stacks legitimately set their own secrets), but no
    # longer silent: this catches a Helm-misconfigured deployment that booted
    # straight into it.
    try:
        from orchestrator.services.cloud.config import (
            missing_secret_envs,
            warn_main_cloud_missing_secret_config,
        )

        _active_id = resources.main_cloud_router.active.backend_id
        _missing_secrets = missing_secret_envs(_active_id)
        warn_main_cloud_missing_secret_config(_missing_secrets, logger=logger)
    except Exception as _e:
        logger.debug("Main cloud secret presence check skipped at startup: %s", _e)

    # Sudo gate: DB-connect UNCONDITIONALLY — vm_upgrade approval requests are
    # pure DB rows (NULL reply subject) and their REST decision surface must
    # work without NATS. The NATS bridge below re-connects the gate WITH the
    # NATS handle when available (live sudo_command daemon requests need it).
    # Pre-fix, no NATS meant every /api/sudo/* endpoint 404'd and the
    # vm_upgrade freeze never even created its approval row.
    sudo_gate_module.sudo_gate.connect(db=resources.postgres_db)

    # Initialize NATS bridge for VM lifecycle (graceful if unavailable)
    await nats_bridge_module.nats_bridge.connect(
        db=resources.postgres_db,
        on_vm_ready=bound(
            job_dispatcher.trigger_dispatch,
            jobs_composition.job_dispatch_dependencies,
            resources,
        ),
    )

    # Initialize S3 snapshot service (graceful if S3 not configured)
    await snapshot_service_module.snapshot_service.connect(db=resources.postgres_db)

    # One loud, early signal when either object-store seam is unconfigured,
    # replacing the scattered late failures (virtual-session dispatch, snapshot
    # no-ops). Fail-closed (raise, crash-loop) when OBJECT_STORE_REQUIRED is
    # set; warn-only otherwise. knowledge-history/done/s3_object_store_bundled_fallback.md.
    _store_warning = virtual_workspace.check_object_store_config()
    if _store_warning:
        logger.warning(_store_warning)

    # Initialize VM provisioner (uses NATS if available, else direct K8s)
    vm_provisioner_module.vm_provisioner.connect(
        db=resources.postgres_db,
        snapshot_service=snapshot_service_module.snapshot_service,
    )

    # Initialize container provisioner for workspace containers (direct K8s)
    container_provisioner_module.container_provisioner.connect(
        db=resources.postgres_db,
        snapshot_service=snapshot_service_module.snapshot_service,
        cloud_mount_planner=workspace_composition.cloud_mount_planner(resources),
        cloud_mount_grant_waiter=workspace_composition.cloud_mount_grant_waiter(
            resources
        ),
        extract_snapshot=(
            workspace_suspension.workspace_suspension_service._extract_snapshot
        ),
    )

    # Initialize Docker Compose provisioner (static workspace pool, used when k8s unavailable)
    docker_provisioner_module.docker_provisioner.connect(
        db=resources.postgres_db,
        snapshot_service=snapshot_service_module.snapshot_service,
    )

    # Log deployment mode.
    # Priority: K8s in-cluster → Docker Compose → K8s via kubeconfig.
    # A local kubeconfig should not shadow Docker Compose when running outside the cluster.
    if (
        container_provisioner_module.container_provisioner.is_available
        and container_provisioner_module.container_provisioner.in_cluster
    ):
        logger.info(
            "Deployment mode: KUBERNETES (in-cluster) — dynamic provisioning via k8s API"
        )
    elif docker_provisioner_module.docker_provisioner.is_available:
        logger.info(
            "Deployment mode: DOCKER COMPOSE — static workspace pool (%s)",
            ",".join(docker_provisioner_module.docker_provisioner.workspace_hosts),
        )
        if container_provisioner_module.container_provisioner.is_available:
            logger.info(
                "Deployment mode: Kubernetes also reachable via kubeconfig "
                "but Docker Compose takes priority (not running in-cluster)"
            )
    elif container_provisioner_module.container_provisioner.is_available:
        logger.info(
            "Deployment mode: KUBERNETES (kubeconfig) — dynamic provisioning via k8s API"
        )
    else:
        logger.warning(
            "Deployment mode: NO WORKSPACE PROVISIONER — "
            "neither k8s API nor WORKSPACE_HOSTS available. "
            "Jobs requiring workspaces will fail."
        )

    # Initialize IDE session service. Opening the IDE of an unfinished job
    # wakes the job's own workspace through the dispatcher's wake: its store,
    # suspension service and preflight timeout (a background restore without
    # that bound would never be counted when it hangs).
    ide_session.ide_session_service.connect(
        db=resources.postgres_db,
        snapshot_service=snapshot_service_module.snapshot_service,
        vm_provisioner=vm_provisioner_module.vm_provisioner,
        gitea_client=resources.gitea_client,
        container_provisioner=container_provisioner_module.container_provisioner,
        wake_dependencies=WakeDependencies(
            store=resources.postgres_db,
            workspace_suspension=workspace_suspension.workspace_suspension_service,
            preflight_timeout_seconds=(
                resources.settings.dispatch_preflight_timeout_seconds
            ),
        ),
    )

    # Initialize persistent agent provisioner (legacy, kept for backward compat)
    persistent_provisioner_module.persistent_provisioner.connect(
        db=resources.postgres_db
    )

    async def _persistent_recycle_failure_page(
        project_id: str, thread_id: str, failure_class: str
    ) -> bool:
        thread = await resources.postgres_db.get_thread(thread_id)
        if not thread or str(thread.get("project_id") or "") != project_id:
            return False
        return await officer_paging_service.dispatch_officer_page(
            thread,
            thread_id,
            category="officer_runtime",
            dedup_key=(
                f"officer_recycle:{thread_id}:{failure_class}:"
                f"{datetime.now(timezone.utc).date().isoformat()}"
            ),
            subject="Officer runtime recycle requires attention",
            message_md=(
                "The dedicated Officer runtime is held while its bounded "
                f"recycle retries (`{failure_class}`). Durable Post, thread, "
                "and queued wakes remain intact."
            ),
            dependencies=workflows_composition.officer_paging_dependencies(resources),
        )

    async def _persistent_recycle_complete(project_id: str, thread_id: str) -> None:
        if project_id:
            session_wake.kick_event_drain(resources.postgres_db)

    resources.persistent_thread_recycler = PersistentThreadRecycler(
        db=resources.postgres_db,
        provisioner=persistent_provisioner_module.persistent_provisioner,
        failure_notifier=_persistent_recycle_failure_page,
        on_complete=_persistent_recycle_complete,
    )

    # Initialize unified agent provisioner (on-demand pods for jobs + sessions)
    agent_provisioner_module.agent_provisioner.connect(db=resources.postgres_db)

    # Initialize workspace suspension service (idle timeout → S3 snapshot → pod deletion)
    workspace_suspension.workspace_suspension_service.connect(
        db=resources.postgres_db,
        snapshot_service=snapshot_service_module.snapshot_service,
        container_provisioner=container_provisioner_module.container_provisioner,
        docker_provisioner=docker_provisioner_module.docker_provisioner,
        vm_provisioner=vm_provisioner_module.vm_provisioner,
        agent_provisioner=agent_provisioner_module.agent_provisioner,
    )

    # Initialize IDE proxy service. Kubernetes coordinates are freshly
    # control-plane-attested, VM browser relay is contained pending a guest
    # tunnel, and only explicit local-Docker targets may use its short cache.
    ide_proxy.ide_proxy_service.connect(
        db=resources.postgres_db,
        container_provisioner=container_provisioner_module.container_provisioner,
        vm_provisioner=vm_provisioner_module.vm_provisioner,
    )

    # Initialize notification feed (SSE broadcast for cockpit)
    from orchestrator.services.notification_feed import notification_feed

    # Initialize notification service (unified dispatcher for email + webhooks)
    notification_service_module.notification_service.connect(
        db=resources.postgres_db,
        email_service=email.email_service,
        notification_feed=notification_feed,
    )
    # The sitrep's optional sections read these three handles; bind them once
    # here rather than letting that module reach back into this one (R1.B07
    # caller closure). Every entry point still accepts explicit overrides.
    sitrep_service.bind_reporting_handles(
        sitrep_service.ReportingHandles(
            audit_reader=resources.audit_reader,
            usage_ledger=resources.usage_ledger,
            vector_db=resources.vector_db,
            completion_commands_enabled=resources.settings.completion_commands_enabled,
        )
    )
    # Unified feed: bind (category, action) handlers and source loaders.
    notification_action_service.register_notification_actions(
        dependencies=workflows_composition.notification_action_dependencies(resources)
    )

    # Initialize IMAP poller for email reply routing (graceful if unconfigured)
    async def _imap_reply_handler(
        job_id: str,
        thread_id: str,
        message: str,
        sender_email: str | None = None,
        email_message_id: str | None = None,
    ) -> str:
        """Adapter: strips the sequence number from the reply funnel's return.

        The poller outlives this request, so it carries its collaborators
        explicitly rather than looking anything up later.
        """
        strategy, _seq = await inbound_reply_service.route_inbound_reply(
            job_id,
            thread_id,
            message,
            sender_email=sender_email,
            email_message_id=email_message_id,
            dependencies=workflows_composition.inbound_reply_dependencies(resources),
        )
        return strategy

    imap_poller_module.imap_poller.connect(
        db=resources.postgres_db, reply_handler=_imap_reply_handler
    )


async def start_application(
    resources: ApplicationResources, tasks: ApplicationTaskSet
) -> None:
    """Startup, in order: stores, service binding, background tasks
    (R1.B11 split of ``lifespan``).

    The process first reads its own pod's image once, before anything can
    capture an execution snapshot that names it (``srw.io/rendered-by``); the
    read never fails startup.
    """

    await orchestrator_identity.observe_orchestrator_identity(
        local_registries=resources.settings.connector_driver_registry_private_hosts
    )
    audit_ready, metering_capabilities = await open_stores(resources)
    await bind_services(resources)
    await background_tasks_composition.start_background_tasks(
        resources,
        tasks,
        audit_ready=audit_ready,
        metering_capabilities=metering_capabilities,
    )


async def stop_application(
    resources: ApplicationResources, tasks: ApplicationTaskSet
) -> None:
    """Stop the lifecycle's tasks, drain the registries, then close clients and
    stores in order (R1.B11 split of ``lifespan``).

    The drains run after every background task has stopped and before any
    client or store closes, in this fixed order (R1.B12):

    Live session admissions drain first, before dispatch and stores.

    1. dispatch passes and preemptions (``job_dispatch_state``);
    2. job workspace restores the wake runs in the background
       (``job_workspace_wake.cancel_background_restores``, waited for a
       bounded time); a cancelled restore counts no attempt;
    3. KB datasource reindexes (``kb_datasource_tasks``);
    4. attach-abort successor provisioning (``attach_abort_successor_tasks``);
    5. stateless workspace reconciles (``stateless_workspace_ensure_registry``);
    6. late session-folder provisioning (``late_cloud_setup_tasks``);
    7. protected-cloud engages and cloud stages (``cloud_task_registry``),
       then "Connect your cloud" flows (``cloud_root_connect_flows``);
    8. background project repairs (``project_repair_state``);
    9. job naming calls (``job_naming_tasks``); a cancelled call wrote nothing
       and the job keeps its task text as its name;
    10. provider mints still running (C5,
        ``connector_minted_credentials.settle_background_mints``), waited for
        a bounded time so what a provider minted is recorded for its revoke.
    11. queued usage writes finish before the audit store closes.

    Work that provisions or awaits other work is stopped before the leaf work
    it may be waiting on. A drain that fails is logged and the next one still
    runs; like a failed background task, the first failure is re-raised only
    once every store is closed.
    """

    from orchestrator.services import connector_minted_credentials
    from orchestrator.services import job_workspace_wake
    from orchestrator.services.application_tasks import drain_task_mapping

    # Signal shutdown to background tasks and wait for each of them. A task
    # that ended with an error does not stop the rest of shutdown; it is
    # re-raised once every store is closed.
    first_failure = await tasks.stop(
        background_tasks_composition.BACKGROUND_TASK_SHUTDOWN_ORDER
    )

    # Dispatch passes and preemptions started by triggers belong to the
    # application too: stop them before any store closes. The leader loop has
    # exited above, so no new trigger can start one.
    # Initial/manual datasource reindexes are request-spawned rather than loop
    # tasks. Cancel them before closing git/vector clients; the source context
    # removes temporary repositories and auth material in its cancellation path.
    # The remaining registries hold request-spawned tasks that use the same
    # clients and stores; each is cancelled and awaited here. A drain only
    # cancels: it never writes or clears durable intent, such as the
    # attach-abort outcome row the stale-agent detector re-schedules from.
    drains = (
        ("live session admissions", lambda: resources.live_tasks.drain()),
        ("dispatch passes", lambda: resources.job_dispatch_state.drain()),
        # The lifecycle tick and the release worker stopped above; the
        # restores they or the dispatcher started in the background go next.
        (
            "background workspace restores",
            lambda: job_workspace_wake.cancel_background_restores(),
        ),
        ("KB datasource reindexes", lambda: resources.kb_datasource_tasks.drain()),
        (
            "attach-abort successors",
            lambda: drain_task_mapping(resources.attach_abort_successor_tasks),
        ),
        (
            "stateless workspace reconciles",
            lambda: resources.stateless_workspace_ensure_registry.drain(),
        ),
        (
            "late session-folder provisioning",
            lambda: drain_task_mapping(resources.late_cloud_setup_tasks),
        ),
        ("cloud engage and stage tasks", lambda: resources.cloud_task_registry.drain()),
        (
            "cloud root connect flows",
            lambda: resources.cloud_root_connect_flows.drain(),
        ),
        ("background project repairs", lambda: resources.project_repair_state.drain()),
        ("job naming calls", lambda: resources.job_naming_tasks.drain()),
        (
            "provider mints",
            lambda: connector_minted_credentials.settle_background_mints(
                timeout=connector_minted_credentials.SHUTDOWN_SETTLE_SECONDS
            ),
        ),
    )
    # Let queued usage writes finish before either database pool closes.
    if resources.usage_ledger is not None:
        drains += (("usage writes", resources.usage_ledger.drain),)
    for label, drain in drains:
        try:
            await drain()
        except Exception as exc:
            logger.error("Draining %s failed; shutdown continues", label, exc_info=exc)
            if first_failure is None:
                first_failure = exc

    # Cleanup clients
    await nats_bridge_module.nats_bridge.disconnect()
    await vm_provisioner_module.vm_provisioner.disconnect()
    await resources.gitea_client.close()

    # Unregister the registry's DB hook before disconnecting the pool so
    # any stragglers don't hit a closed connection.
    from shared.runtime.core.model_registry import register_catalog_lookup

    register_catalog_lookup(None)

    # Disconnect from databases
    await resources.vector_db.disconnect()
    if resources.audit_store is not None:
        await resources.audit_store.disconnect()
    if resources.audit_db is not None:
        await resources.audit_db.disconnect()
    await resources.postgres_db.disconnect()
    resources.completion_runtime.reset()
    resources.session_memory_runtime.reset()
    resources.memory_review_runtime = None
    if first_failure is not None:
        raise first_failure


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan handler."""
    resources: ApplicationResources = app.state.resources

    # Reordering is an execution mode of durable completion commands, never a
    # standalone legacy-path feature. The admission bit is persisted, so this
    # process flag changes only fresh commands. Reject the invalid combination
    # before opening either database so a bad rollout fails loudly and
    # side-effect free.
    if (
        resources.settings.completion_status_reorder_enabled
        and not resources.settings.completion_commands_enabled
    ):
        logger.error(
            "COMPLETION_STATUS_REORDER_ENABLED requires COMPLETION_COMMANDS_ENABLED"
        )
        sys.exit(1)

    # Hard-fail if the legacy LLM_BASE_URL env var is set. The env-var-driven
    # routing for self-hosted "Local" group models was removed in chunk 6 of
    # the models_yaml_removal work. Operators currently relying on it must
    # migrate to a helm-seeded llm_endpoints row + catalog rows referencing
    # it. ERROR + sys.exit(1) (not WARN + ignore) because the var being set
    # with no consumer is an active misconfiguration that won't self-heal —
    # the legacy code path silently fell through to api.openai.com with
    # `not-needed` (the bug captured in knowledge-base/knowledge/llm_routing_issues.md).
    # Design: knowledge-base/knowledge/features/models_yaml_removal.md.
    if os.getenv("LLM_BASE_URL"):
        logger.error(
            "LLM_BASE_URL is set but no longer honoured. Self-hosted models "
            "must now be configured via Settings → Models → Providers (system endpoint) "
            "+ Settings → Models (catalog row) or via "
            "helm.llm.seed.systemEndpoints[]. Unset LLM_BASE_URL and seed "
            "the endpoint in helm to migrate. See "
            "https://docs.superhuman-remote-worker.com/models/."
        )
        sys.exit(1)

    resources.shutdown_event = asyncio.Event()
    tasks = ApplicationTaskSet(resources.shutdown_event)
    try:
        await start_application(resources, tasks)
    except BaseException:
        # A failed startup must not leave the tasks it already started running
        # or its pools open: run the ordinary shutdown (every close is a no-op
        # for something never opened), then report the original failure.
        try:
            await stop_application(resources, tasks)
        except Exception:
            logger.exception("Cleanup after the failed startup also failed")
        raise
    yield
    await stop_application(resources, tasks)
