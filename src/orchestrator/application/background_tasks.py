"""The application's background tasks, in their fixed start order (R1.B11).

Loop bodies live in their domain modules. This module only decides which run,
under which gate, with which collaborators, and whether leadership gates them;
``BACKGROUND_TASK_SHUTDOWN_ORDER`` is the order shutdown awaits them.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import os
from datetime import timedelta
from typing import Any

from orchestrator.application import (
    completion as completion_composition,
    connectors as connectors_composition,
    controls as controls_composition,
    jobs as jobs_composition,
    account_retirement as account_retirement_composition,
    personal_memory as personal_memory_composition,
    projects as projects_composition,
    transport as transport_composition,
    workflows as workflows_composition,
    workspace as workspace_composition,
)
from orchestrator.application.resources import ApplicationResources, bound
from orchestrator.database import audit_store as audit_store_module
from orchestrator.security import auth
from orchestrator.services import (
    account_retirement,
    agent_provisioner as agent_provisioner_module,
    audit_partitions,
    audit_usage,
    cloud_pricing,
    completion_recovery as completion_recovery_operations,
    connector_bind_time,
    connector_credential_leases,
    connector_minted_credentials,
    connector_service_hosting,
    container_provisioner as container_provisioner_module,
    cron_dispatcher,
    default_project_knowledge,
    officer_storage,
    dispatch_watchdog,
    ide_session,
    ide_settings,
    imap_poller as imap_poller_module,
    infrastructure_activation_policy,
    infrastructure_metering,
    job_dispatcher,
    knowledge_graph_cleanup,
    knowledge_index as knowledge_index_operations,
    knowledge_projection as knowledge_projection_operations,
    lifecycle as instance_lifecycle,
    notification_service as notification_service_module,
    notification_steps,
    officer_watchdog as officer_watchdog_service,
    openrouter_pricing,
    peer_messages,
    persistent_provisioner as persistent_provisioner_module,
    pinned_k8s_reconciliation as pinned_k8s_reconciliation_service,
    project_loop_advance as project_loop_advance_service,
    project_loop_spawn as project_loop_spawn_service,
    project_deletion,
    project_loop_sweeper,
    retention_sweepers,
    ro_reader_reconciler,
    scheduled_jobs,
    session_attention as session_attention_operations,
    session_provisioner,
    session_wake,
    snapshot_service as snapshot_service_module,
    stale_agent_detector as stale_agent_detector_service,
    stale_verification_sweeper,
    sudo_gate as sudo_gate_module,
    upload_retention,
    usage_rollup,
    vm_provisioner as vm_provisioner_module,
    vm_readiness,
    vm_workspace_recovery_config,
    vm_workspace_recovery_store as vm_workspace_recovery_store_module,
    workspace_metering,
    workspace_suspension,
)
from orchestrator.services.application_tasks import ApplicationTaskSet
from orchestrator.services.cloud import folder_grants, instance_registry, reload
from orchestrator.services.container_idle_release import ContainerIdleReleaseService
from orchestrator.services.infrastructure_metering import bootstrap, ingestion
from orchestrator.services.job_final_save import JobFinalSaveService
from orchestrator.services.job_workspace_wake import WakeDependencies
from orchestrator.services.lifecycle import (
    AgentInstanceManager,
    PersistentAgentInstanceManager,
    VMInstanceManager,
    WorkspaceInstanceManager,
    reconciler,
)
from orchestrator.services.vm_creation_retry import VMCreationRetryService
from orchestrator.services.vm_workspace_recovery import VMWorkspaceRecoveryService
from orchestrator.services.vm_workspace_recovery_config import (
    VMWorkspaceRecoverySettings,
)

logger = logging.getLogger(__name__)

BACKGROUND_TASK_SHUTDOWN_ORDER: tuple[str, ...] = (
    "leader",
    "infrastructure_inventory_generation",
    "datasource_reconciliation",
    "stale_detector",
    "token_cleanup",
    "session_cleanup",
    "dispatcher",
    "dispatch_watchdog",
    "vm_readiness",
    "vm_creation_retry",
    "vm_workspace_recovery",
    "sudo_sweeper",
    "thread_events_prune",
    "run_queue_reaper",
    "session_submissions",
    "stateless_deletion_cost",
    "session_memory_effect",
    "memory_review",
    "memory_review_scan",
    "completion_finalizer",
    "completion_sweep_router",
    "completion_monitor",
    "chat_pool_stall_watch",
    "security_events_prune",
    "ssh_attachments_prune",
    "connector_lease_sweeper",
    "connector_minted_credential_sweeper",
    "connector_lease_exchange",
    "connector_service_reconciler",
    "connector_service_identity_revoker",
    "connector_bind_time_reconciler",
    "checkpoint_retention",
    "headless_notify",
    "attention_sleep",
    "officer_watchdog",
    "message_route_reconciler",
    "officer_backlog",
    "ide_sweeper",
    "job_creation_continuation",
    "ws_sweeper",
    "ide_settings_sweeper",
    "gc_sweeper",
    "upload_retention",
    "pinned_create_intent_reconciler",
    "pinned_create_fence_gc",
    "imap",
    "notification_steps",
    "delegation_timeout",
    "llm_outage",
    "infra_transient",
    "pool_reconciler",
    "ro_reader_reconciler",
    "cloud_folder_grant_sweep",
    "lifecycle_reconciler",
    "container_idle_release",
    "job_final_save",
    "main_cloud_authority_retry",
    "main_cloud_listen",
    "automation_cron",
    "scheduled_jobs",
    "peer_messages",
    "project_loop_sweeper",
    "stale_verification_sweeper",
    "session_wake_sweeper",
    "officer_storage",
    "default_project_knowledge_backfill",
    "kb_reindex_sweeper",
    "kb_embedder",
    "kb_picture_embedder",
    "knowledge_graph_orphan_sweep",
    "project_deletion_sweep",
    "account_retirement_sweep",
    "pricing_sync",
    "cloud_pricing_sync",
    "workspace_metering",
    "llm_usage",
    "usage_rollup",
    "infrastructure_usage_rollup",
    "infrastructure_metering_runtime",
    "audit_maintenance",
    "audit_store_connect",
    "session_lifecycle_bridge",
)


async def start_background_tasks(
    resources: ApplicationResources,
    tasks: ApplicationTaskSet,
    *,
    audit_ready: bool,
    metering_capabilities: Any,
) -> None:
    """Start the lifecycle's background tasks, in their fixed order."""

    # Start background tasks. The lifecycle's task set owns them: leader-only
    # loops go through run_when_leader, and shutdown awaits every started task
    # in _BACKGROUND_TASK_SHUTDOWN_ORDER (R1.B11).
    # Leader election (M1): this replica contends for the singleton-loop
    # leadership lock; the run_when_leader-wrapped loops below run only while
    # this replica holds it. See services/leader_election.py.
    from orchestrator.database.lock_ids import LEADER_ID
    from orchestrator.services.checkpoint_retention import run_retention_sweeper
    from orchestrator.services.datasource_reconciliation import (
        run_datasource_project_reconciler,
    )
    from orchestrator.services.leader_election import (
        get_leader_generation,
        is_leader,
        run_as_leader,
    )

    async def _strict_datasource_sync(
        project_id: str, datasource: dict[str, Any]
    ) -> None:
        # Build the dependency value inside the call: `vector_db` is rebound
        # during this same lifespan, so a value captured when the reconciler
        # was constructed would be the unconnected pool.
        await knowledge_projection_operations.sync_datasource_knowledge(
            project_id,
            datasource,
            strict=True,
            dependencies=projects_composition.knowledge_projection_dependencies(
                resources
            ),
        )

    async def _strict_datasource_delete(project_id: str, datasource_id: str) -> None:
        await knowledge_projection_operations.delete_datasource_knowledge(
            project_id,
            datasource_id,
            strict=True,
            dependencies=projects_composition.knowledge_projection_dependencies(
                resources
            ),
        )

    # Allocate the infrastructure fencing token on the exact advisory-lock
    # session, before is_leader becomes visible to any singleton loop. This
    # gives collector, cutover, publisher, and sealer one shared tenure token.
    metering_generation_callback = (
        bootstrap.allocate_metering_generation
        if metering_capabilities.slice1_inventory_ready
        else None
    )
    tasks.start(
        "leader",
        run_as_leader(
            resources.postgres_db,
            LEADER_ID,
            resources.shutdown_event,
            on_acquired=metering_generation_callback,
        ),
    )
    # Every HTTP replica must hear the owner-scoped lifecycle hint, regardless
    # of which replica accepted Resume. Do not serve requests until this
    # replica's dedicated PostgreSQL LISTEN connection is installed.
    from orchestrator.services.notification_feed import notification_feed

    tasks.start(
        "session_lifecycle_bridge",
        notification_feed.run_lifecycle_bridge(
            resources.postgres_db, resources.shutdown_event
        ),
    )
    await asyncio.wait_for(notification_feed.lifecycle_bridge_ready.wait(), timeout=10)

    async def _inventory_generation_coro(stop: asyncio.Event) -> None:
        generation = get_leader_generation()
        if generation is None:
            raise RuntimeError("metering leader generation is unavailable")
        await ingestion.run_inventory_generation_loop(
            stop,
            resources.metering.infrastructure_inventory_store,
            generation=generation,
            cleanup_interval_seconds=(
                resources.metering.infrastructure_metering_settings.cleanup_interval_seconds
            ),
            snapshot_item_retention=timedelta(
                days=(
                    resources.metering.infrastructure_metering_settings.snapshot_item_retention_days
                )
            ),
            diagnostic_retention=timedelta(
                days=resources.metering.infrastructure_metering_settings.diagnostic_retention_days
            ),
        )

    if resources.metering.infrastructure_inventory_store is not None:
        tasks.start_leader_gated(
            "infrastructure_inventory_generation",
            _inventory_generation_coro,
        )

    if resources.metering.infrastructure_metering_runtime is not None:
        tasks.start_leader_gated(
            "infrastructure_metering_runtime",
            lambda stop: infrastructure_metering.infrastructure_metering_runtime_loop(
                stop,
                resources.metering.infrastructure_metering_runtime,
                get_leader_generation,
            ),
        )
    tasks.start(
        "datasource_reconciliation",
        run_datasource_project_reconciler(
            resources.postgres_db,
            resources.shutdown_event,
            is_leader.is_set,
            sync_fn=_strict_datasource_sync,
            delete_fn=_strict_datasource_delete,
        ),
    )
    tasks.start_leader_gated(
        "stale_detector",
        functools.partial(
            stale_agent_detector_service.stale_agent_detector,
            dependencies=controls_composition.stale_agent_detector_dependencies(
                resources
            ),
        ),
    )
    tasks.start(
        "token_cleanup",
        auth.cleanup_expired_tokens(resources.postgres_db, resources.shutdown_event),
    )
    tasks.start(
        "session_cleanup",
        auth.cleanup_expired_sessions(resources.postgres_db, resources.shutdown_event),
    )
    tasks.start_leader_gated(
        "dispatcher",
        functools.partial(
            job_dispatcher.auto_assign_dispatcher,
            dependencies=jobs_composition.job_dispatch_dependencies(resources),
        ),
    )
    # Reads the dispatcher's pass timestamps on the same replica: an ERROR when
    # passes stop, and the replica ends itself when the deployment asks for it.
    tasks.start_leader_gated(
        "dispatch_watchdog",
        functools.partial(
            dispatch_watchdog.dispatch_stall_watchdog,
            state=resources.job_dispatch_state,
            may_schedule=job_dispatcher.may_schedule,
            interval=job_dispatcher.DISPATCH_INTERVAL_SECONDS,
            alarm_seconds=resources.settings.dispatch_stall_alarm_seconds,
            restart_seconds=resources.settings.dispatch_stall_restart_seconds,
            preflight_timeout=(resources.settings.dispatch_preflight_timeout_seconds),
        ),
    )
    if os.getenv("VM_MODE", "off").strip().lower() == "same-cluster":
        tasks.start_leader_gated(
            "vm_readiness",
            lambda shutdown: vm_readiness.vm_readiness_prober(
                shutdown,
                db=resources.postgres_db,
                provisioner=vm_provisioner_module.vm_provisioner,
                trigger_dispatch=bound(
                    job_dispatcher.trigger_dispatch,
                    jobs_composition.job_dispatch_dependencies,
                    resources,
                ),
            ),
        )
    vm_workspace_recovery_settings = VMWorkspaceRecoverySettings.from_env()
    if os.getenv("VM_MODE", "off").strip().lower() == "same-cluster":
        tasks.start_leader_gated(
            "vm_creation_retry",
            VMCreationRetryService(
                resources.postgres_db, vm_provisioner_module.vm_provisioner
            ).run,
            name="vm-creation-retry",
        )
    vm_workspace_recovery_store = (
        vm_workspace_recovery_store_module.VMWorkspaceRecoveryStore(
            resources.postgres_db
        )
    )
    if vm_workspace_recovery_config.automatic_reconciler_enabled():
        tasks.start_leader_gated(
            "vm_workspace_recovery",
            VMWorkspaceRecoveryService.from_settings(
                vm_workspace_recovery_store,
                vm_provisioner_module.vm_provisioner,
                settings=vm_workspace_recovery_settings,
            ).run,
            name="vm-workspace-recovery",
        )
    tasks.start(
        "sudo_sweeper",
        sudo_gate_module.sudo_expiration_sweeper(
            resources.shutdown_event,
            gate=sudo_gate_module.sudo_gate,
            # Built per tick inside the sweeper's own isolated try.
            fail_expired_vm_upgrade_jobs=lambda: (
                controls_composition.job_control_operations(
                    resources
                ).fail_expired_vm_upgrade_jobs()
            ),
        ),
    )
    tasks.start(
        "thread_events_prune",
        retention_sweepers.thread_events_prune_sweeper(
            resources.shutdown_event, store=resources.postgres_db
        ),
    )
    # Stateless-lane lease reaper (stateless_agents.md §5.2): leader-gated on
    # its OWN advisory lock (RUN_QUEUE_REAPER_ID — not run_when_leader, so the
    # sweep can survive a main-leader handover independently); per-row CAS
    # steals + turn.interrupted/turn.parked journal frames.
    from orchestrator.services.run_queue_reaper import run_queue_reaper_loop

    tasks.start(
        "run_queue_reaper",
        run_queue_reaper_loop(resources.postgres_db, resources.shutdown_event),
    )
    from orchestrator.services.session_submissions import reconcile_submissions

    tasks.start(
        "session_submissions",
        reconcile_submissions(
            transport_composition.stateless_input_dependencies(resources),
            resources.shutdown_event,
        ),
    )
    # Pod-deletion-cost reconciler (capacity_ux_and_queue_autoscaling.md §2):
    # leader-gated on its OWN advisory lock (STATELESS_DELETION_COST_ID), it
    # stamps lease-holding stateless pods expensive-to-delete so an HPA
    # scale-down removes idle executors first. Off-cluster it idles.
    from orchestrator.services.stateless_pod_deletion_cost import (
        reconciler_enabled as _deletion_cost_reconciler_enabled,
        stateless_pod_deletion_cost_loop,
    )

    if _deletion_cost_reconciler_enabled():
        tasks.start(
            "stateless_deletion_cost",
            stateless_pod_deletion_cost_loop(
                resources.postgres_db, resources.shutdown_event
            ),
            name="stateless-pod-deletion-cost",
        )
    # Stateless turn memory is its own transactional-outbox ownership domain.
    # It is always resident and never hidden behind completion-command flags or
    # advisory leadership: row leases serialize replicas and survive handover.
    tasks.start(
        "session_memory_effect",
        resources.session_memory_runtime.drain().run_drain(resources.shutdown_event),
        name="session-memory-effect-drain",
    )
    # The personal memory review (personal_memory.md §4.6) has its own
    # producer kind on the same row-leased drain loop, so every replica runs
    # it. The automatic scan of quiet sessions is the leader's; it waits while
    # personalMemory.autoReview is off.
    memory_review = personal_memory_composition.memory_review_runtime(resources)
    tasks.start(
        "memory_review",
        memory_review.run_drain(resources.shutdown_event),
        name="memory-review-drain",
    )
    tasks.start_leader_gated(
        "memory_review_scan", memory_review.run_scan, name="memory-review-scan"
    )
    # Gate-3 completion drain uses its own observable River-style lease row;
    # it must never be wrapped in the orchestrator advisory-leader helper.
    # Keep the finalizer/router module imports dark while the gate is closed.
    # Queue age is a worker-availability signal, so the monitor must remain
    # alive when fresh worker admission or Gate-3 commands are disabled.
    # Its commands-off sampler is explicitly run_queue-only.
    tasks.start(
        "completion_monitor",
        resources.completion_runtime.monitor().run(resources.shutdown_event),
        name="completion-monitor",
    )
    # Every replica ticks; the notification dedup key keeps it to one row per
    # admin per incident.
    from orchestrator.services.chat_pool_stall import ChatPoolStallWatch

    tasks.start(
        "chat_pool_stall_watch",
        ChatPoolStallWatch(
            resources.postgres_db, notification_service_module.notification_service
        ).run(resources.shutdown_event),
        name="chat-pool-stall-watch",
    )
    from shared.cloud_push_tasks import enabled as cloud_push_recovery_enabled

    if resources.settings.completion_commands_enabled or cloud_push_recovery_enabled():
        completion_finalizer = resources.completion_runtime.finalizer()

        async def cloud_push_sweep():
            from orchestrator.services.cloud_push_recovery import (
                sweep_stale_cloud_pushes,
            )

            return await sweep_stale_cloud_pushes(resources.postgres_db)

        tasks.start(
            "completion_finalizer",
            completion_finalizer.run_drain(
                resources.shutdown_event,
                drain_commands=resources.settings.completion_commands_enabled,
                background_sweep=cloud_push_sweep
                if cloud_push_recovery_enabled()
                else None,
            ),
            name="completion-finalizer-drain",
        )
    if resources.settings.completion_commands_enabled:
        tasks.start(
            "completion_sweep_router",
            resources.completion_runtime.sweep_router().run(resources.shutdown_event),
            name="completion-sweep-router",
        )
    tasks.start(
        "security_events_prune",
        retention_sweepers.security_events_prune_sweeper(
            resources.shutdown_event, store=resources.postgres_db
        ),
    )
    # Not leader-gated, matching security_events_prune_task above: a
    # delete-by-age is idempotent, so two replicas racing it is harmless —
    # the second finds nothing.
    tasks.start(
        "ssh_attachments_prune",
        retention_sweepers.ssh_attachments_prune_sweeper(
            resources.shutdown_event, store=resources.postgres_db
        ),
    )
    # Credential leases (connector drivers C2): renew the leases of live
    # executions and retire expired ones. Leader-gated: one renewer is
    # enough, and a renewal is re-derived from durable state, so a pass a
    # leadership change cancels is simply run again by the next leader.
    tasks.start_leader_gated(
        "connector_lease_sweeper",
        functools.partial(
            connector_credential_leases.connector_lease_sweeper,
            store=resources.postgres_db,
            ttl_seconds=resources.settings.connector_lease_ttl_seconds,
            interval_seconds=resources.settings.connector_lease_sweep_seconds,
        ),
    )
    # Provider-minted credentials (C5): revoke at the provider what ended
    # executions, expired credentials and connector changes left (a bound
    # Secret deleted, an installation token revoked). Leader-gated on the
    # lease sweep's cadence; it LISTENs for revoke requests only while a
    # credential may need a provider call. Off with
    # connectors.providerMinting.enabled.
    if resources.settings.connector_provider_minting_enabled:
        tasks.start_leader_gated(
            "connector_minted_credential_sweeper",
            functools.partial(
                connector_minted_credentials.connector_minted_credential_sweeper,
                store=resources.postgres_db,
                interval_seconds=connector_credential_leases.sweep_interval(
                    resources.settings.connector_lease_ttl_seconds,
                    resources.settings.connector_lease_sweep_seconds,
                ),
            ),
        )
    # The lease exchange's own port, on every replica (drivers reach it
    # through the Service). Off unless the chart sets the port.
    exchange_port = resources.settings.connector_lease_exchange_port
    if exchange_port:
        tasks.start(
            "connector_lease_exchange",
            connectors_composition.serve_connector_lease_exchange(
                resources,
                port=exchange_port,
                shutdown_event=resources.shutdown_event,
                # Service-pod hosting's start-up deny target, on the same
                # server so it never outlives or predates the exchange.
                canary_port=resources.settings.connector_lease_canary_port,
            ),
        )
    # Service-plane driver pods (connector drivers D5): start the shared pods
    # bindings need, stop idle ones, enforce the installation cap. Leader-
    # gated: one reconciler owns the namespace; every pass re-reads durable
    # state. Off unless connectors.servicePods.enabled.
    service_hosting = connectors_composition.service_hosting_settings(resources)
    if service_hosting is not None:
        tasks.start_leader_gated(
            "connector_service_reconciler",
            functools.partial(
                connector_service_hosting.connector_service_reconciler,
                build=connectors_composition.connector_service_reconciler_builder(
                    resources, service_hosting
                ),
                interval_seconds=resources.settings.connector_service_reconcile_seconds,
                # Deliveries NOTIFY on commit; the leader's loop LISTENs.
                store=resources.postgres_db,
            ),
        )
    else:
        # Hosting off (or not configured): no reconciler here keeps service
        # pods, so their identities are revoked now and while it stays off,
        # on every replica (connector drivers D5).
        tasks.start(
            "connector_service_identity_revoker",
            connector_service_hosting.connector_service_identity_revoker(
                resources.shutdown_event, store=resources.postgres_db
            ),
        )
    # Bind-time image drivers (D6): revoke the bindings of ended executions
    # and deleted connectors in a driver pod, fail binds a restart orphaned,
    # and remove what operation pods left behind. Leader-gated, like the
    # service reconciler; off where no driver pod runs.
    if service_hosting is not None:
        tasks.start_leader_gated(
            "connector_bind_time_reconciler",
            functools.partial(
                connector_bind_time.bind_time_reconciler,
                pod_runtime=connectors_composition.bind_time_pod_runtime_builder(
                    service_hosting
                ),
                interval_seconds=resources.settings.connector_service_reconcile_seconds,
            ),
        )
    # In-flight checkpoint retention: bound every live thread's LangGraph
    # checkpoints to the newest N while it runs (leader-gated), so a long job
    # can't fill the checkpointer PVC before it terminates.
    tasks.start(
        "checkpoint_retention",
        run_retention_sweeper(
            resources.postgres_db, resources.shutdown_event, is_leader.is_set
        ),
    )
    tasks.start_leader_gated(
        "headless_notify",
        functools.partial(
            session_attention_operations.thread_permission_notify_sweeper,
            dependencies=transport_composition.session_attention_dependencies(
                resources
            ),
        ),
    )
    # Leader-gated: both snapshot/teardown idle workspaces (attention-sleep) or
    # delete idle IDE VMs/pods (ide-sweeper) after a plain SELECT, with no
    # per-row claim. Under replicas:2 two unguarded copies would double-snapshot
    # to the same S3 key and race teardown against an in-flight snapshot. Gating
    # mirrors the lifecycle reconciler, which already owns the parallel idle
    # workspace-teardown path. See knowledge-base/knowledge/tests/orchestrator_ha_background_loop_sweep.md.
    tasks.start_leader_gated(
        "attention_sleep",
        functools.partial(
            session_attention_operations.attention_sleep_sweeper,
            dependencies=transport_composition.session_attention_dependencies(
                resources
            ),
        ),
    )
    # Officer (centurion) lifecycle: implicit-timer filing, overdue kicks,
    # rate-limited respawn. Leader-gated — respawn must be single-flight.
    tasks.start_leader_gated(
        "officer_watchdog",
        functools.partial(
            officer_watchdog_service.officer_watchdog,
            dependencies=workflows_composition.officer_watchdog_dependencies(resources),
        ),
    )
    # Worker-message route reconciler (officer_message_routing.md §5.2):
    # officer-SLA escalation, the total blocking timeout, and delivery repair.
    # Leader-gated — per-route CAS gives exactly-once, the gate keeps N
    # replicas from redundantly scanning and double-dispatching user emails.
    from orchestrator.services.message_route_reconciler import (
        message_route_reconciler_loop,
    )

    tasks.start_leader_gated(
        "message_route_reconciler",
        lambda ev: message_route_reconciler_loop(
            resources.postgres_db,
            ev,
            resume_job=lambda *args, **kwargs: (
                controls_composition.job_control_operations(
                    resources
                ).internal_resume_job(*args, **kwargs)
            ),
        ),
    )
    # Officer auto-pull tick (officer_backlog_pools.md §5): fill a pool's free
    # slot from its ready, categorized, unclaimed tickets. Leader-gated as an
    # optimization only — correctness is the advisory-locked claim+create
    # transaction plus uq_jobs_active_ticket_claim, because dual-leader windows
    # are real. Dormant until a century sets officer.auto_pull (ships off).
    from orchestrator.services.officer_backlog import officer_backlog_tick_loop

    tasks.start_leader_gated(
        "officer_backlog",
        lambda ev: officer_backlog_tick_loop(
            resources.postgres_db,
            resources.vector_db,
            ev,
            release_enabled=resources.settings.officer_auto_pull_release_enabled,
            provision_repo=bound(
                project_loop_spawn_service.provision_officer_ticket_repo,
                workflows_composition.project_loop_dependencies,
                resources,
            ),
            trigger_dispatch=bound(
                job_dispatcher.trigger_dispatch,
                jobs_composition.job_dispatch_dependencies,
                resources,
            ),
            enforce_grants=(
                lambda *args, **kwargs: (
                    project_loop_spawn_service.enforce_officer_ticket_grants(
                        *args,
                        **kwargs,
                        dependencies=workflows_composition.project_loop_dependencies(
                            resources
                        ),
                    )
                )
            ),
            usage_ledger=resources.usage_ledger,
            notify=session_wake.notify_officer,
        ),
    )
    tasks.start_leader_gated(
        "ide_sweeper",
        functools.partial(
            ide_session.ide_session_ttl_sweeper,
            ide_sessions=ide_session.ide_session_service,
        ),
    )
    from orchestrator.services.job_creation_continuation import (
        JobCreationContinuationRunner,
    )

    tasks.start(
        "job_creation_continuation",
        JobCreationContinuationRunner(
            db=resources.postgres_db,
            provisioner=container_provisioner_module.container_provisioner,
            shutdown_event=resources.shutdown_event,
        ).run(),
    )
    tasks.start(
        "ws_sweeper",
        session_provisioner.workspace_idle_sweeper(
            resources.shutdown_event,
            store=resources.postgres_db,
            provisioner=container_provisioner_module.container_provisioner,
            suspension=workspace_suspension.workspace_suspension_service,
            vm_idle_service_factory=functools.partial(
                workspace_composition.vm_idle_service, resources
            ),
            terminal_vm_controls_factory=functools.partial(
                controls_composition.job_mutation_operations, resources
            ),
        ),
    )
    # Leader-gated: serially SSH-dials every active workspace and captures IDE
    # profiles to per-user S3 keys — two replicas would double-dial each
    # workspace and race the signature-gated capture.
    tasks.start_leader_gated(
        "ide_settings_sweeper",
        functools.partial(
            ide_settings.code_server_settings_sweeper,
            db=resources.postgres_db,
            container_provisioner=container_provisioner_module.container_provisioner,
            snapshot_service=snapshot_service_module.snapshot_service,
            vm_provisioner=vm_provisioner_module.vm_provisioner,
        ),
    )
    tasks.start(
        "gc_sweeper",
        snapshot_service_module.snapshot_gc_sweeper(
            resources.shutdown_event, snapshots=snapshot_service_module.snapshot_service
        ),
    )
    # Leader-gated: one replica deletes from the volume they share.
    tasks.start_leader_gated(
        "upload_retention",
        functools.partial(
            upload_retention.upload_retention_loop, store=resources.postgres_db
        ),
    )
    tasks.start_leader_gated(
        "pinned_create_intent_reconciler",
        functools.partial(
            pinned_k8s_reconciliation_service.pinned_agent_create_intent_reconciler,
            dependencies=controls_composition.pinned_k8s_reconciliation_dependencies(
                resources
            ),
        ),
    )
    tasks.start_leader_gated(
        "pinned_create_fence_gc",
        functools.partial(
            pinned_k8s_reconciliation_service.pinned_k8s_create_fence_gc_sweeper,
            dependencies=controls_composition.pinned_k8s_reconciliation_dependencies(
                resources
            ),
        ),
    )
    tasks.start_leader_gated(
        "imap",
        functools.partial(
            imap_poller_module.imap_poll_loop, poller=imap_poller_module.imap_poller
        ),
    )
    # Unified feed: run the deferred channel steps ("mail after the officer's
    # window unless seen/resolved", quiet-hours deferrals, batched digests).
    tasks.start_leader_gated(
        "notification_steps",
        lambda stop: notification_steps.notification_steps_loop(
            stop,
            resources.postgres_db,
            notification_service_module.notification_service,
        ),
    )
    tasks.start_leader_gated(
        "delegation_timeout",
        functools.partial(
            completion_recovery_operations.delegation_timeout_sweeper,
            dependencies=completion_composition.completion_recovery_dependencies(
                resources
            ),
            interval_seconds=60,
        ),
    )
    # Re-dispatch worker jobs paused for a transient LLM outage once their
    # backoff timer is due (fail-loud past the give-up ceiling). Leader-gated —
    # per-row CAS + run_when_leader keep N replicas from double-dispatching.
    # knowledge-base/knowledge/features/llm_outage_pause_and_backoff_redispatch.md
    tasks.start_leader_gated(
        "llm_outage",
        functools.partial(
            completion_recovery_operations.llm_outage_redispatch_sweeper,
            dependencies=completion_composition.completion_recovery_dependencies(
                resources
            ),
            interval_seconds=float(
                (os.getenv("LLM_OUTAGE_SWEEP_SECONDS") or "").strip() or 30
            ),
        ),
    )
    tasks.start_leader_gated(
        "infra_transient",
        functools.partial(
            completion_recovery_operations.infra_transient_redispatch_sweeper,
            dependencies=completion_composition.completion_recovery_dependencies(
                resources
            ),
            interval_seconds=float(
                (os.getenv("INFRA_TRANSIENT_SWEEP_SECONDS") or "").strip() or 30
            ),
        ),
    )
    tasks.start_leader_gated(
        "pool_reconciler",
        functools.partial(
            agent_provisioner_module.agent_pool_reconciler,
            provisioner=agent_provisioner_module.agent_provisioner,
        ),
    )
    # Cleanup authority is independent of fresh protected-mode admission. A
    # feature/config disable must never strand an already durable reader or
    # pre-dispatch effect intent.
    tasks.start_leader_gated(
        "ro_reader_reconciler",
        functools.partial(
            ro_reader_reconciler.ro_reader_reconciler_loop,
            store=resources.postgres_db,
            # Read per tick: the application's router can be rebound.
            router=lambda: resources.main_cloud_router,
        ),
    )
    # Per-folder grants of the main cloud: due revokes, lost mints, and grants
    # whose connector, project, membership or installation went away. Like
    # the reader reconciler, it runs whatever admits new grants.
    tasks.start_leader_gated(
        "cloud_folder_grant_sweep",
        functools.partial(
            folder_grants.folder_grant_sweep_loop,
            store=resources.postgres_db,
            router=lambda: resources.main_cloud_router,
        ),
    )
    tasks.start(
        "automation_cron",
        cron_dispatcher.cron_dispatcher_loop(
            resources.postgres_db,
            resources.shutdown_event,
            on_job_created=bound(
                job_dispatcher.trigger_dispatch,
                jobs_composition.job_dispatch_dependencies,
                resources,
            ),
            # The loop outlives every request, so it carries the provisioning
            # adapter explicitly (R1.B07 caller closure).
            provision_repo=functools.partial(
                workflows_composition.provision_cron_job_repo, resources
            ),
            # An officer's wake check that hangs is cancelled by the pass in
            # this loop (services.officer_loop), with the application's own
            # job cancel.
            cancel_job=lambda job_id, **guard: (
                controls_composition.job_mutation_operations(resources).cancel(
                    job_id, **guard
                )
            ),
        ),
    )
    # Jobs planned for a set time. On every replica: the claim of a row and the
    # job's idempotency key keep two of them from starting one job twice.
    tasks.start(
        "scheduled_jobs",
        scheduled_jobs.scheduled_jobs_loop(
            resources.shutdown_event,
            jobs_composition.scheduled_jobs_dependencies(resources),
        ),
    )
    # Messages between running agents: closes the read ones and tells the
    # sender of one that nobody will read.
    tasks.start(
        "peer_messages",
        peer_messages.sweep_loop(resources.shutdown_event, resources.postgres_db),
    )
    # Safety-net for project self-improvement loops: recover any loop whose
    # current job went terminal without the completion hook advancing it.
    tasks.start(
        "project_loop_sweeper",
        project_loop_sweeper.project_loop_sweeper_loop(
            resources.postgres_db,
            resources.shutdown_event,
            advance_fn=(
                lambda *args, **kwargs: (
                    project_loop_advance_service.advance_project_loop(
                        *args,
                        **kwargs,
                        dependencies=workflows_composition.project_loop_dependencies(
                            resources
                        ),
                    )
                )
            ),
            **(
                {
                    "completion_commands_enabled": True,
                    "reconcile_handoff_fn": (
                        bound(
                            project_loop_advance_service.reconcile_atomic_project_loop_handoff,
                            workflows_composition.project_loop_dependencies,
                            resources,
                        )
                    ),
                }
                if resources.settings.completion_commands_enabled
                else {}
            ),
        ),
    )
    # Reap orphaned verification (critic) subjobs that would otherwise linger as
    # priority-10 dispatchable jobs and parasitically preempt real work. See
    # knowledge-history/done/preemption_before_first_checkpoint_replays_job_opening.md.
    tasks.start(
        "stale_verification_sweeper",
        stale_verification_sweeper.stale_verification_sweeper_loop(
            resources.postgres_db,
            resources.shutdown_event,
            stateless_cancel_fn=(
                resources.postgres_db.cancel_and_settle_stale_stateless_verification_subjob
            ),
            completion_commands_enabled=resources.settings.completion_commands_enabled,
        ),
    )
    # Backstop for session wakes: deliver any completion notice whose
    # opportunistic post-commit send was lost, or whose terminal path has no
    # hook at all. Deliberately NOT run_when_leader — single-firing comes from
    # the row claim, which works from every replica, and leader-gating would
    # make this a SPOF across a handover. See services/session_wake.py.
    tasks.start(
        "session_wake_sweeper",
        session_wake.session_wake_sweeper_loop(
            resources.postgres_db, resources.shutdown_event
        ),
    )

    tasks.start_leader_gated(
        "officer_storage",
        lambda stop: officer_storage.officer_storage_loop(
            stop,
            dependencies=projects_composition.project_provisioning_dependencies(
                resources
            ),
        ),
    )
    # Every approved user's default project has its knowledge vault (a bare
    # kb_write lands there): one pass per leadership tenure once the forge
    # answers, then the loop parks. Leader-gated so only one replica creates.
    # Before the KB sweep, which indexes whatever vaults this pass creates.
    tasks.start_leader_gated(
        "default_project_knowledge_backfill",
        lambda stop: default_project_knowledge.default_project_knowledge_backfill_loop(
            stop,
            dependencies=projects_composition.project_provisioning_dependencies(
                resources
            ),
        ),
    )

    # Slice-3 KB index freshness sweep: catch out-of-band vault edits (human
    # pushes, recovered partial reindexes) the post-merge trigger can't see.
    # Leader-gated: one replica compares. The store rides the vector pool; the
    # embedding service is catalog-re-resolved per tick inside the loop.
    from shared.runtime.services.knowledge_store import KnowledgeStore

    async def _kb_embedding_service() -> Any:
        return await knowledge_index_operations.build_kb_embedding_service(
            dependencies=projects_composition.knowledge_index_dependencies(resources)
        )

    def _wake_embedders():
        resources.kb_embedder.wake()
        resources.kb_picture_embedder.wake()

    def _kb_sweeper_coro(ev: asyncio.Event):
        from orchestrator.services.kb_reindex import kb_reindex_sweeper_loop

        return kb_reindex_sweeper_loop(
            resources.postgres_db,
            KnowledgeStore(db=resources.vector_db, embedding_service=None),
            resources.gitea_client,
            ev,
            embedding_service_factory=_kb_embedding_service,
            on_stored=_wake_embedders,
        )

    tasks.start_leader_gated(
        "kb_reindex_sweeper",
        _kb_sweeper_coro,
    )

    # Vectors for the notes that writes and sweeps store. Not leader-gated:
    # every replica embeds what it stored at once, and the claims in the
    # database keep two of them off the same note.
    tasks.start(
        "kb_embedder",
        resources.kb_embedder.run(
            KnowledgeStore(db=resources.vector_db, embedding_service=None),
            resources.shutdown_event,
            embedding_service_factory=_kb_embedding_service,
        ),
    )

    tasks.start(
        "kb_picture_embedder",
        resources.kb_picture_embedder.run(
            projects_composition.knowledge_index_dependencies(resources),
            resources.kb_file_budget,
            resources.shutdown_event,
        ),
    )

    # Removes the Neo4j knowledge of deleted projects that the project delete
    # could not (Neo4j unreachable, or deleted before it cleaned the graph).
    # Leader-gated: one replica sweeps.
    tasks.start_leader_gated(
        "knowledge_graph_orphan_sweep",
        functools.partial(
            knowledge_graph_cleanup.orphaned_graph_knowledge_sweep_loop,
            store=resources.postgres_db,
            graph=resources.knowledge_graph,
        ),
    )

    # Finish decided project deletes: the steps a request could not finish
    # (Gitea, Keycloak, the main cloud or the vector DB down; the request
    # gone). Leader-gated: one replica sweeps, and a lease keeps it off a
    # deletion a request is driving.
    tasks.start_leader_gated(
        "project_deletion_sweep",
        functools.partial(
            project_deletion.project_deletion_sweep_loop,
            dependencies=functools.partial(
                projects_composition.project_dependencies, resources
            ),
        ),
    )
    # Finish account retirements (personal_memory.md §4.9): each step is safe
    # to repeat, and the user row is gone after step 5, so a retirement a
    # request could not finish is only finished here.
    tasks.start_leader_gated(
        "account_retirement_sweep",
        functools.partial(
            account_retirement.account_retirement_sweep_loop,
            dependencies=functools.partial(
                account_retirement_composition.account_retirement_dependencies,
                resources,
            ),
        ),
    )

    # LLM $/token pricing sync: seed usage_rates from OpenRouter × the model
    # catalog (params_json.pricing_id) so record_events can cost the audit-
    # sourced token rows. Leader-gated (one writer per install): it follows
    # catalog changes within a minute, retries a failed fetch on a backoff,
    # refreshes prices every 6 h, and clears this replica's rate cache after
    # inserting rates. Waits for shutdown without the app pool.
    tasks.start_leader_gated(
        "pricing_sync",
        lambda stop: openrouter_pricing.llm_pricing_sync_loop(
            stop,
            resources.postgres_db.pool,
            resources.postgres_db.list_models,
            usage_rates=(
                resources.usage_ledger.rates
                if resources.usage_ledger is not None
                else None
            ),
        ),
    )

    # Public-cloud comparison prices: AWS/Azure publish machine-readable list
    # prices. Refresh change-only once per day; STACKIT's PDF-backed reference
    # card is source-labelled and seeded by app migration 0082.
    tasks.start(
        "cloud_pricing_sync",
        cloud_pricing.cloud_pricing_sync_loop(
            resources.shutdown_event, resources.postgres_db.pool
        ),
    )

    # Workspace compute metering (Slice 4b): materialize CLOSED workspace
    # intervals into the usage ledger + reconcile leaked opens. Self-disables
    # when the app pool or ledger is absent (non-load-bearing tier).
    tasks.start_leader_gated(
        "workspace_metering",
        lambda stop: workspace_metering.workspace_metering_loop(
            stop,
            resources.postgres_db,
            resources.usage_ledger,
            lambda owner_kind,
            owner_id: infrastructure_activation_policy.workspace_metering_attribution(
                owner_kind, owner_id, store=resources.postgres_db
            ),
        ),
    )

    # LLM usage materialization (Slice 4c): materialize audit llm_requests into
    # usage ledger rows. Self-disables when audit/app pools or the ledger are absent.
    # R1.B05 lane C moved the loop body beside the work it drives
    # (`services/audit_usage.py`, like the pricing and metering loops).
    # B11 still owns the scheduling; only the call shape changed.
    tasks.start(
        "llm_usage",
        audit_usage.llm_usage_poll_loop(
            resources.shutdown_event,
            audit_db=resources.audit_db,
            app_store=resources.postgres_db,
            usage_ledger=resources.usage_ledger,
            logger=logger,
        ),
    )

    # Usage rollup (Phase 6 / D-1): re-aggregate closed days from the auditdb
    # usage_events firehose into the app-DB usage_daily mirror + advance the
    # rollup_state watermark. Leader-only (the upsert is idempotent, but there's
    # no value in every replica re-aggregating); self-disables without both pools.
    tasks.start_leader_gated(
        "usage_rollup",
        lambda se: usage_rollup.usage_rollup_loop(se, resources.usage_rollup),
    )

    # Typed v2 bootstrap/dirty-day reconciliation is also leader-owned and
    # non-load-bearing. It runs while the public read gate is off so operators
    # can enable v2 only after the durable bootstrap state reports complete.
    if resources.metering.infrastructure_usage_rollup is not None:
        tasks.start_leader_gated(
            "infrastructure_usage_rollup",
            lambda se: infrastructure_metering.typed_usage_rollup_loop(
                se, resources.metering.infrastructure_usage_rollup
            ),
        )

    # Audit-store partition maintenance (creation + ANALYZE + lookahead alarms;
    # retention deferred — see services/audit_partitions.py). Only when the
    # audit DB is configured; otherwise the store is inactive and there is
    # nothing to maintain.
    if resources.audit_db is not None and audit_ready:
        tasks.start(
            "audit_maintenance",
            audit_partitions.maintenance_loop(
                resources.audit_db.pool, resources.shutdown_event
            ),
        )

    # An audit database that was down at startup: its reads come back when it
    # does, on every replica, instead of at the next orchestrator restart.
    if resources.audit_db is not None and not resources.audit_store.is_available:
        tasks.start(
            "audit_store_connect",
            audit_store_module.connect_when_reachable(
                resources.shutdown_event,
                store=resources.audit_store,
                audit_db=resources.audit_db,
            ),
        )

    # Unified instance lifecycle reconciler (drift-based draining and,
    # in future phases, crash recovery + cross-kind primitives). Runs
    # peer to agent_pool_reconciler — pool owns capacity, lifecycle
    # owns version/health.
    lifecycle_reconciler = instance_lifecycle.InstanceLifecycleReconciler()
    lifecycle_reconciler.register(
        AgentInstanceManager(
            provisioner=agent_provisioner_module.agent_provisioner,
            db=resources.postgres_db,
        )
    )
    lifecycle_reconciler.register(
        PersistentAgentInstanceManager(
            provisioner=persistent_provisioner_module.persistent_provisioner,
            db=resources.postgres_db,
            recycler=resources.persistent_thread_recycler,
            automatic_enabled=resources.settings.persistent_agent_reconciliation_enabled,
        )
    )
    # Releases the workspaces of stateless Sessions, and of waiting jobs without
    # a volume, one at a time: the workspace manager's tick queues the jobs,
    # the attention sleeper the Sessions, this service's worker runs them.
    # All read CONTAINER_IDLE_RELEASE_ENABLED each time, so the worker starts
    # whatever the switch says. The switch means "begin no new release":
    # while it is off no job is queued, and only Sessions with a release in
    # flight are, which the worker finishes (past its mark) or gives back.
    container_idle_release = ContainerIdleReleaseService(
        db=resources.postgres_db,
        provisioner=container_provisioner_module.container_provisioner,
        snapshot_service=snapshot_service_module.snapshot_service,
        suspension=workspace_suspension.workspace_suspension_service,
        session_retirement=functools.partial(
            controls_composition.thread_retirement_operations, resources
        ),
    )
    # The attention sleeper (started above) reads it through its provider.
    resources.container_idle_release = container_idle_release
    lifecycle_reconciler.register(
        WorkspaceInstanceManager(
            container_provisioner=container_provisioner_module.container_provisioner,
            suspension_service=workspace_suspension.workspace_suspension_service,
            snapshot_service=snapshot_service_module.snapshot_service,
            db=resources.postgres_db,
            completion_commands_enabled=resources.settings.completion_commands_enabled,
            completion_router=(
                resources.completion_runtime.sweep_router()
                if resources.settings.completion_commands_enabled
                else None
            ),
            idle_release=container_idle_release,
            # The tick continues restores that were started and left, through
            # the wake the dispatcher uses, with the dispatcher's store,
            # suspension service and preflight timeout.
            wake_dependencies=WakeDependencies(
                store=resources.postgres_db,
                workspace_suspension=workspace_suspension.workspace_suspension_service,
                preflight_timeout_seconds=(
                    resources.settings.dispatch_preflight_timeout_seconds
                ),
            ),
        )
    )
    lifecycle_reconciler.register(
        VMInstanceManager(
            vm_provisioner=vm_provisioner_module.vm_provisioner,
            suspension_service=workspace_suspension.workspace_suspension_service,
            snapshot_service=snapshot_service_module.snapshot_service,
            db=resources.postgres_db,
            completion_commands_enabled=resources.settings.completion_commands_enabled,
            completion_router=(
                resources.completion_runtime.sweep_router()
                if resources.settings.completion_commands_enabled
                else None
            ),
        )
    )
    # Startup reconciliation: rebuild the in-memory view from K8s
    # before the heartbeat endpoint starts accepting traffic. Phase 1b
    # logs the discovered pod set; future phases may also flag DB-row
    # divergence and reap pods that lack a registration.
    try:
        startup_pods = await lifecycle_reconciler.managers[0].list_pods()
        logger.info(
            "Lifecycle startup: discovered %d agent pod(s) from K8s",
            len(startup_pods),
        )
    except Exception:
        logger.exception("Lifecycle startup reconciliation failed (non-fatal)")
    tasks.start_leader_gated(
        "lifecycle_reconciler",
        lambda se: reconciler.lifecycle_reconciler_loop(se, lifecycle_reconciler),
    )
    # Same leadership as the tick that feeds it. On leader loss or shutdown a
    # running release is cancelled and its record stays for the next one; the
    # next term reuses this service and its queue.
    tasks.start_leader_gated("container_idle_release", container_idle_release.run)
    # Saves the volumes that ended jobs left behind unsaved, and deletes them.
    tasks.start_leader_gated(
        "job_final_save",
        JobFinalSaveService(
            db=resources.postgres_db,
            provisioner=container_provisioner_module.container_provisioner,
            snapshot_service=snapshot_service_module.snapshot_service,
        ).run,
    )

    # Main-cloud LISTEN task — reacts to pg_notify when another replica
    # activated the installation Helm describes at its startup
    # (instance_registry; the main cloud is configured by Helm only).
    async def _main_cloud_reload_callback() -> None:
        await reload._reload_from_db_and_swap(
            resources.postgres_db, resources.main_cloud_router
        )

    # The installation authority failed at startup (the cloud wasn't
    # answering yet): keep trying until cloud effects can be enabled.
    if resources.main_cloud_authority_retry is not None:
        tasks.start(
            "main_cloud_authority_retry",
            instance_registry.retry_main_cloud_authority(
                resources.main_cloud_authority_retry, tasks.shutdown_event
            ),
        )

    tasks.start(
        "main_cloud_listen",
        reload.run_listen_loop(
            resources.postgres_db, _main_cloud_reload_callback, resources.shutdown_event
        ),
    )
