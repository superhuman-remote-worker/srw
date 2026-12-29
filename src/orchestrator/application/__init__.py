"""Orchestrator application construction.

``create_app()`` is the composition root: it builds one application's
resources, binds every router's dependency factory to them, installs the HTTP
stack and registers the routers in their fixed order. ``orchestrator.main``
calls it once at import (``uvicorn orchestrator.main:app``); tests and
operator entrypoints may build their own.

Importing this package has no side effects. ``create_app()`` performs exactly
the construction ``orchestrator.main`` used to perform at import: no network
connection, no task, no migration. Startup work belongs to the lifespan
(``orchestrator.application.lifecycle``).

Dependency direction: ``orchestrator.main`` → this package → routers,
services, schemas, database, security and ``shared``. Nothing below imports
this package; the stateless-wake operator harness is the one explicit
exception, and it only builds resources (``build_application_resources``).
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Callable

from fastapi import FastAPI

from orchestrator.application import (
    completion as completion_composition,
    connectors as connectors_composition,
    http,
    lifecycle,
    projects as projects_composition,
    routes,
)
from orchestrator.application.resources import ApplicationResources
from orchestrator.application.settings import DeploymentSettings
from orchestrator.database import (
    MIGRATIONS_AUDIT_DIR,
    MIGRATIONS_VECTOR_DIR,
    AuditStore,
    PostgresDB,
)
from orchestrator.security.auth import set_provisioning_backends
from orchestrator.services import (
    connector_bind_time,
    connector_credential_leases,
    connector_driver_ca,
    connector_git_swap_delivery,
    connector_service_images,
)
from orchestrator.services import installation
from orchestrator.services import ssh_access as ssh_access_operations
from orchestrator.services.catalogue_resources import CatalogueResources
from orchestrator.services.cloud import MainCloudRouter, build_backend
from orchestrator.services.cloud.service_credentials import (
    configure_service_credential_store,
)
from orchestrator.services.cloud_task_registry import CloudTaskRegistry
from orchestrator.services.connector_drivers import builtin_connector_drivers
from orchestrator.services.expert_catalog_contracts import ExpertCatalogState
from orchestrator.services.gitea import GiteaClient
from orchestrator.services.infrastructure_metering import InfrastructureMeteringSettings
from orchestrator.services.infrastructure_metering.bootstrap import (
    InfrastructureMeteringBootstrap,
)
from orchestrator.services.job_dispatcher import JobDispatchState
from orchestrator.services.kb_changes import FeedMemory
from orchestrator.services.kb_files import FileBudget
from orchestrator.services.kb_embedder import KbEmbedder
from orchestrator.services.kb_picture_embedder import KbPictureEmbedder
from shared.commit_turns import CommitTurns
from orchestrator.services.kb_task_registry import KbDatasourceTaskRegistry
from orchestrator.services.keycloak_admin import KeycloakGroupSync
from orchestrator.services.knowledge_projection import KnowledgeGraphHandle
from orchestrator.services.project_provisioning import ProjectRepairState
from orchestrator.services.session_router import SessionRouterService
from orchestrator.services.session_tokens import SessionTokenService
from orchestrator.services.stateless_workspace_scheduler import (
    StatelessWorkspaceEnsureRegistry,
)
from orchestrator.services.thread_turn_locks import ThreadTurnLocks
from shared.db_url import build_postgres_url

logger = logging.getLogger(__name__)


def _session_ingress_annotations() -> dict:
    raw = os.environ.get("SESSION_INGRESS_ANNOTATIONS", "{}")
    try:
        annotations = json.loads(raw)
        if not isinstance(annotations, dict):
            annotations = {}
    except (ValueError, TypeError):
        logger.warning(
            "SESSION_INGRESS_ANNOTATIONS env not valid JSON: %r — falling back to {}",
            raw,
        )
        annotations = {}
    return annotations


def build_application_resources(
    settings: DeploymentSettings | None = None,
) -> ApplicationResources:
    """Construct one application's resources without connecting anything.

    Raises when the vector database credentials are missing, as the former
    module import did. The audit tier is optional: without its credentials the
    audit store stays inactive and reads degrade.
    """

    settings = (
        settings if settings is not None else DeploymentSettings.from_environment()
    )

    postgres_db = PostgresDB()
    # Vector DB — separate pgvector instance for citations, memories and the
    # knowledge index.
    vector_url = build_postgres_url("VECTOR_POSTGRES", fallback_env="VECTOR_DB_URL")
    if not vector_url:
        raise RuntimeError(
            "Vector DB credentials missing — set VECTOR_POSTGRES_USER + "
            "VECTOR_POSTGRES_PASSWORD (with VECTOR_POSTGRES_HOST/PORT/DB from "
            "ConfigMap), or fall back to VECTOR_DB_URL"
        )
    vector_db = PostgresDB(
        connection_string=vector_url,
        migrations_dir=MIGRATIONS_VECTOR_DIR,
        env_prefix="VECTOR_POSTGRES",
        default_min_connections=1,
        default_max_connections=5,
    )
    # Audit DB — the observability tier (llm_requests / agent_audit /
    # chat_history). NON-load-bearing: without credentials the orchestrator
    # runs without it (no migrations, no partition maintenance) and reads and
    # writes degrade. Skip silently, never raise.
    audit_url = build_postgres_url("AUDIT_POSTGRES", fallback_env="AUDIT_DB_URL")
    audit_db = (
        PostgresDB(
            connection_string=audit_url,
            migrations_dir=MIGRATIONS_AUDIT_DIR,
            env_prefix="AUDIT_POSTGRES",
            default_min_connections=1,
            default_max_connections=4,
        )
        if audit_url
        else None
    )
    # Audit READS are served by the Postgres AuditStore. It is null-safe:
    # is_available stays False (the read endpoints' degraded shapes, never a
    # crash) until connect() runs on a real DSN in the lifespan.
    audit_store = AuditStore(audit_url)

    # SRW's connector driver certificate authority (C3): it signs every TLS
    # driver pod's certificate, and the git swap driver is installed only
    # with it; process-wide like the lease window below.
    driver_ca = connector_driver_ca.load_driver_ca(settings.connector_driver_ca_dir)
    connector_driver_ca.configure_driver_ca(driver_ca)

    # Session router — see knowledge-base/knowledge/features/direct_session_websockets.md
    session_router = SessionRouterService(
        namespace=os.environ.get("SESSION_INGRESS_NAMESPACE", "default"),
        ingress_host=os.environ.get("SESSION_INGRESS_HOST", "api.example.com"),
        ingress_class=os.environ.get("SESSION_INGRESS_CLASS", "traefik"),
        annotations=_session_ingress_annotations(),
        tls_secret_name=os.environ.get("SESSION_INGRESS_TLS_SECRET") or None,
        single_origin=os.environ.get("SESSION_INGRESS_SINGLE_ORIGIN", "").lower()
        in {"1", "true"},
        db=postgres_db,
    )
    session_jwt_secret = os.environ.get("SESSION_JWT_SECRET", "")
    if session_jwt_secret:
        session_tokens = SessionTokenService(
            secret=session_jwt_secret,
            ttl_seconds=int(os.environ.get("SESSION_JWT_TTL_S", "60")),
        )
    else:
        # Allow boot without session_tokens (e.g. during chart install before
        # the Secret is set). GET /connection fails at runtime with a clear
        # error.
        session_tokens = None
        logger.warning(
            "SESSION_JWT_SECRET not set — direct WS session endpoints will fail"
        )

    resources = ApplicationResources(
        settings=settings,
        postgres_db=postgres_db,
        vector_db=vector_db,
        audit_db=audit_db,
        audit_store=audit_store,
        audit_reader=audit_store,
        gitea_client=GiteaClient(
            subject_directory=postgres_db.get_user_by_keycloak_sub
        ),
        keycloak_groups=KeycloakGroupSync(),
        main_cloud_router=MainCloudRouter(build_backend()),
        session_router=session_router,
        session_tokens=session_tokens,
        session_jwt_secret=session_jwt_secret,
        # Lazy Neo4j handle: nothing connects until the first ``.get()``.
        knowledge_graph=KnowledgeGraphHandle(logger=logger),
        ssh_gateway_host_key_cache=ssh_access_operations.SshGatewayHostKeyCache(
            logger=logger
        ),
        job_dispatch_state=JobDispatchState(),
        kb_datasource_tasks=KbDatasourceTaskRegistry(),
        kb_embedder=KbEmbedder(),
        kb_picture_embedder=KbPictureEmbedder(),
        kb_write_turns=CommitTurns(),
        kb_feeds=FeedMemory(),
        kb_file_budget=FileBudget(),
        cloud_task_registry=CloudTaskRegistry(),
        project_repair_state=ProjectRepairState(),
        stateless_workspace_ensure_registry=StatelessWorkspaceEnsureRegistry(),
        attach_abort_successor_tasks={},
        threads_suspending=set(),
        pending_actions_cache={},
        late_cloud_setup_tasks={},
        thread_turn_locks=ThreadTurnLocks(),
        expert_catalog_state=ExpertCatalogState(),
        catalogue_resources=CatalogueResources(
            config_dir=lambda: catalogue_config_dir()
        ),
        connector_drivers=builtin_connector_drivers(
            lease_probe=settings.connector_lease_probe_enabled,
            echo_service_image=settings.connector_echo_driver_image or None,
            managed_mcp_images=settings.connector_managed_mcp_images,
            git_swap_image=connectors_composition.git_swap_image(settings, driver_ca),
            gpt_live_sip_image=settings.connector_gpt_live_sip_image or None,
        ),
    )
    # Where main-cloud adapters keep their service accounts' app passwords
    # (bundled Nextcloud performance WP1b): process-wide, as the adapters
    # are rebuilt outside any request (the instance registry, a reload).
    configure_service_credential_store(postgres_db)
    # Credential leases (connector drivers C2): the window new leases are
    # issued with, process-wide like the provisioning backends below.
    connector_credential_leases.configure_lease_window(
        ttl_seconds=settings.connector_lease_ttl_seconds,
        sweep_seconds=settings.connector_lease_sweep_seconds,
    )
    # Service driver images (D5): the reference each service driver runs and
    # how a bind resolves it, process-wide like the lease window.
    connector_service_images.configure_service_images(
        connectors_composition.service_image_settings(resources)
    )
    # The git swap driver's per-delivery decision (C3): whether it serves a
    # token repository now, else the installation's fallback.
    connector_git_swap_delivery.configure_git_swap_delivery(
        connectors_composition.git_swap_delivery_settings(resources)
    )
    # Bind-time image drivers (D6): one pod per operation, where this
    # installation runs driver pods; process-wide like the image settings.
    connector_bind_time.configure_bind_time(
        connectors_composition.bind_time_runtime(resources)
    )
    # Provider-minted credentials (C5): where provider calls may go, and
    # the store a delivery that found nothing prepared mints on in the
    # background (never in its transaction); off when the chart says so.
    connectors_composition.configure_provider_minting(resources)
    if settings.connector_lease_probe_enabled:
        logger.warning(
            "The development lease probe driver (srw.lease-probe/v1) is "
            "installed; it is for test clusters only"
        )
    if settings.connector_echo_driver_image:
        logger.warning(
            "The development echo service driver (srw.echo-service/v1) is "
            "installed with image %s; it is for test clusters only",
            settings.connector_echo_driver_image,
        )
    if settings.connector_gpt_live_sip_image:
        logger.info(
            "The phone-line driver (srw.gpt-live-sip/v1) is installed with image %s",
            settings.connector_gpt_live_sip_image,
        )
    for name, reference in sorted(settings.connector_managed_mcp_images.items()):
        logger.info("Managed MCP server %s is installed with image %s", name, reference)
    # Every infrastructure-metering gate defaults off until startup decides
    # which paths this process runs (``lifecycle.open_stores``).
    resources.metering = InfrastructureMeteringBootstrap(
        capabilities=None,
        infrastructure_metering_settings=InfrastructureMeteringSettings(),
        infrastructure_usage_v2=None,
        infrastructure_usage_rollup=None,
        infrastructure_inventory_store=None,
        infrastructure_ingestion_service=None,
        infrastructure_workspace_cutover=None,
        infrastructure_usage_materializer=None,
        infrastructure_usage_day_sealer=None,
        infrastructure_metering_runtime=None,
        infrastructure_coverage_waivers=None,
        infrastructure_storage_assets=None,
        infrastructure_storage_mapping=None,
        infrastructure_compute_activation=None,
        infrastructure_compute_scope_diagnostics={},
        infrastructure_durable_compute_activation_keys=frozenset(),
        infrastructure_durable_reporting_policy_ready=False,
        infrastructure_storage_source_activation_ready=False,
    )
    completion_composition.install_completion_runtime(resources)
    return resources


def catalogue_config_dir():
    from orchestrator.application import catalogue as catalogue_composition

    return catalogue_composition.get_config_dir()


def _with_token_sign_in(build: Callable[[], dict]) -> Callable[[], dict]:
    """Say in the API document how a client signs in.

    The routes read the user themselves instead of declaring a FastAPI security
    dependency, so the generated document names no scheme, and the interactive
    reference had no Authorize button. The empty alternative keeps a token
    optional: some routes need none, and a signed-in browser sends its cookie.
    """

    def openapi() -> dict:
        document = build()
        document.setdefault("components", {}).setdefault("securitySchemes", {})[
            "accessToken"
        ] = {
            "type": "http",
            "scheme": "bearer",
            "description": "A personal access token (`ak_…`) from Settings → API Keys.",
        }
        document["security"] = [{"accessToken": []}, {}]
        return document

    return openapi


def create_app(*, settings: DeploymentSettings | None = None) -> FastAPI:
    """Build one orchestrator application."""

    resources = build_application_resources(settings)

    # The JIT/approval paths in ``security.auth`` run as detached tasks with no
    # request scope, so they take the optional provisioning backends through
    # named callables (R1.B02). Process-wide: the most recently built
    # application's collaborators answer. Resolved per call, so a later rebind
    # of the cloud router is visible.
    set_provisioning_backends(
        cloud_router=lambda: resources.main_cloud_router,
        forge=lambda: resources.gitea_client,
        default_project_vault=lambda user: (
            projects_composition.schedule_default_project_knowledge(resources, user)
        ),
    )

    # The reference is served under /api because /api is the one prefix every
    # exposure mode routes to the orchestrator (the API host, the cockpit
    # host with sameOriginApi, and single-origin). FastAPI's /docs default is
    # unreachable from the cockpit host and single-origin installs.
    app = FastAPI(
        title="SRW API",
        description=(
            "The orchestrator API behind the Cockpit. Authenticate with "
            "`Authorization: Bearer ak_…` (a personal access token from "
            "Settings → API Keys). Guide: "
            "https://docs.superhuman-remote-worker.com/api/\n\n"
            "To send calls from the interactive reference, choose "
            "**Authorize** and paste a token. Without one, a call that "
            "changes something answers `403 CSRF check failed` while you are "
            "signed in to the Cockpit, and `401` while you are not. While you "
            "are signed in, calls run as you, with all your rights, whatever "
            "the token's scopes are. To see what a token may do, open the "
            "reference in a private window."
        ),
        version=installation.server_version()["release_version"],
        docs_url="/api/docs",
        redoc_url="/api/redoc",
        openapi_url="/api/openapi.json",
        lifespan=lifecycle.lifespan,
        default_response_class=http.CustomJSONResponse,
    )
    app.openapi = _with_token_sign_in(app.openapi)
    app.state.resources = resources
    routes.bind_router_dependencies(app, resources)
    http.install(app)
    routes.configure_process_routers(resources)
    routes.include_routers(app)
    return app


__all__ = [
    "ApplicationResources",
    "DeploymentSettings",
    "build_application_resources",
    "create_app",
]
