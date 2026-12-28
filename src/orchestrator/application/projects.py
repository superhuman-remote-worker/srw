"""Composition for projects, datasources, knowledge and citations (R1.B03).

The knowledge index dependencies are shared by datasource CRUD, project
provisioning and the knowledge commands, so the advisory-claim ordering and
the delete-before-late-write fence have one implementation; the KB task
registry and the project repair state are the application's.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Mapping
from typing import Any

from orchestrator.application import (
    access as access_composition,
    connectors as connectors_composition,
    preparation as preparation_composition,
)
from orchestrator.application.resources import ApplicationResources, bound
from orchestrator.routers import (
    citations as citations_routes,
    datasources as datasources_routes,
    knowledge as knowledge_routes,
    knowledge_bases as knowledge_bases_routes,
    media as media_routes,
    project_officers as project_officers_routes,
    projects as projects_routes,
)
from orchestrator.security import access, auth
from orchestrator.services import (
    citations as citations_operations,
    connector_bind_time,
    connector_secrets,
    datasource_config,
    datasources as datasources_operations,
    default_project_knowledge as default_project_knowledge_operations,
    deployment_gates,
    dispatch_credentials,
    knowledge_bases as knowledge_bases_service,
    knowledge_index as knowledge_index_operations,
    knowledge_operations as knowledge_operations_module,
    knowledge_projection as knowledge_projection_operations,
    project_provisioning as project_provisioning_operations,
    projects as projects_operations,
    session_tool_policy,
    snapshot_service as snapshot_service_module,
)
from orchestrator.services.connector_drivers.matrix import HostingStatus

logger = logging.getLogger(__name__)


def knowledge_index_dependencies(
    resources: ApplicationResources,
) -> knowledge_index_operations.KnowledgeIndexDependencies:
    """Collaborators for one KB index operation.

    Shared by three consumers — datasource CRUD, project provisioning's vault
    adoption, and the knowledge reindex/materialize commands — so that the
    advisory-claim ordering and the delete-before-late-write fence have exactly
    one implementation. ``tasks`` is the single app-owned registry.
    """
    return knowledge_index_operations.KnowledgeIndexDependencies(
        store=resources.postgres_db,
        vector_db=resources.vector_db,
        gitea_client=resources.gitea_client,
        logger=logger,
        tasks=resources.kb_datasource_tasks,
        inject_system_kb_embedding_profile=bound(
            dispatch_credentials.inject_system_kb_embedding_profile,
            preparation_composition.dispatch_credential_dependencies,
            resources,
        ),
        wake_embedder=resources.kb_embedder.wake,
    )


def datasources_dependencies(
    resources: ApplicationResources,
) -> datasources_routes.DatasourcesDependencies:
    """Compose the connector CRUD adapters over the current stores."""
    hosting = connectors_composition.service_hosting_settings(resources)
    return datasources_routes.DatasourcesDependencies(
        store=resources.postgres_db,
        operations=datasources_operations.DatasourceDependencies(
            store=resources.postgres_db,
            vector_db=resources.vector_db,
            knowledge_index=knowledge_index_dependencies(resources),
            mcp_datasources_enabled=deployment_gates.mcp_datasources_enabled,
            validate_mcp_datasource=datasource_config.validate_mcp_datasource,
            connector_drivers=resources.connector_drivers,
            connector_credentials=bound(
                connector_secrets.read_connector_credentials,
                datasources_dependencies,
                resources,
            ),
            # A registered driver's Test runs its check in a driver pod (D6).
            driver_check_runner=connector_bind_time.run_check,
            catalog_host=connectors_composition.connector_service_reconciler_builder(
                resources, hosting
            )
            if hosting
            else None,
            is_protected_cloud_mode_enabled=(
                deployment_gates.is_protected_cloud_mode_enabled
            ),
        ),
        require_approved_user=auth.require_approved_user,
        require_project_member=access.require_project_member,
        require_project_owner=access.require_project_owner,
        require_datasource_access=access.require_datasource_access,
        require_datasource_owner=access.require_datasource_owner,
        require_job_access=access.require_job_access,
        service_hosting=HostingStatus(
            enabled=resources.settings.connector_service_pods_enabled,
            enforcement_verified=(
                resources.settings.connector_service_enforcement_verified
            ),
        ),
        driver_trust=connectors_composition.driver_trust_policy(resources),
    )


def project_provisioning_dependencies(
    resources: ApplicationResources,
) -> project_provisioning_operations.ProjectProvisioningDependencies:
    """Optional-tier provisioning ports: forge, Keycloak groups, main cloud.

    ``repair`` is the one long-lived value here — the per-project heal locks
    must be the *same* map across requests or two concurrent heals would each
    create a Space.
    """
    return project_provisioning_operations.ProjectProvisioningDependencies(
        store=resources.postgres_db,
        forge=resources.gitea_client,
        keycloak_groups=resources.keycloak_groups,
        main_cloud_router=resources.main_cloud_router,
        logger=logger,
        repair=resources.project_repair_state,
        knowledge_index=knowledge_index_dependencies(resources),
    )


def schedule_default_project_knowledge(
    resources: ApplicationResources, user: Mapping[str, Any]
) -> bool:
    """Schedule an admitted user's default-project vault on this application.

    The admission paths (``security.auth``'s first login, role write-through
    and approval, the OAuth bridge's JIT user) hold this, not the provisioning
    ports; the owner is read per call so a patch of it applies.
    """
    return default_project_knowledge_operations.schedule_default_project_knowledge(
        user, dependencies=project_provisioning_dependencies(resources)
    )


def project_dependencies(
    resources: ApplicationResources,
) -> projects_operations.ProjectDependencies:
    """The project operations' collaborators.

    Shared by the project routes, the manifest API's Project delete and the
    project deletion sweeper, so all three delete with the same ports.
    ``with_validated_tool_overrides`` is injected rather than duplicated: job
    create, session create and project create must keep answering identically
    about which tool categories a stored override may name.
    """
    return projects_operations.ProjectDependencies(
        store=resources.postgres_db,
        vector_db=resources.vector_db,
        forge=resources.gitea_client,
        keycloak_groups=resources.keycloak_groups,
        main_cloud_router=resources.main_cloud_router,
        logger=logger,
        provisioning=project_provisioning_dependencies(resources),
        graph=resources.knowledge_graph,
        with_validated_tool_overrides=session_tool_policy.with_validated_tool_overrides,
    )


def projects_dependencies(
    resources: ApplicationResources,
) -> projects_routes.ProjectsDependencies:
    """Compose the project lifecycle, membership and repository adapters."""
    return projects_routes.ProjectsDependencies(
        store=resources.postgres_db,
        operations=project_dependencies(resources),
        require_admin=functools.partial(access_composition.require_admin, resources),
        require_approved_user=auth.require_approved_user,
        require_project_member=access.require_project_member,
        require_project_owner=access.require_project_owner,
        require_job_access=access.require_job_access,
    )


def project_officers_dependencies(
    resources: ApplicationResources,
) -> project_officers_routes.ProjectOfficersDependencies:
    """The officers of a project (two automations each): the store and the
    two project gates, read for members and write for the owner."""
    from orchestrator.application.sessions import thread_admission_dependencies
    from orchestrator.application.personal_memory import personal_memory_dependencies
    from orchestrator.services import thread_admission

    return project_officers_routes.ProjectOfficersDependencies(
        provisioning=project_provisioning_dependencies(resources),
        memory=personal_memory_dependencies(resources),
        create_thread=functools.partial(
            thread_admission.create_thread,
            dependencies=thread_admission_dependencies(resources),
        ),
        store=resources.postgres_db,
        require_project_member=access.require_project_member,
        require_project_owner=access.require_project_owner,
    )


def knowledge_projection_dependencies(
    resources: ApplicationResources,
) -> knowledge_projection_operations.KnowledgeProjectionDependencies:
    """Ports for the connector-knowledge projection.

    ``store`` here is the **vector** pool: this projection writes only
    ``knowledge_index``, and the graph leg goes through ``graph``.
    """
    return knowledge_projection_operations.KnowledgeProjectionDependencies(
        store=resources.vector_db,
        logger=logger,
        graph=resources.knowledge_graph,
        connector_drivers=resources.connector_drivers,
    )


def knowledge_dependencies(
    resources: ApplicationResources,
) -> knowledge_routes.KnowledgeDependencies:
    """Compose the project knowledge reads and commands."""
    return knowledge_routes.KnowledgeDependencies(
        store=resources.postgres_db,
        operations=knowledge_operations_module.KnowledgeOperationDependencies(
            store=resources.postgres_db,
            vector_db=resources.vector_db,
            gitea_client=resources.gitea_client,
            logger=logger,
            graph=resources.knowledge_graph,
            knowledge_index=knowledge_index_dependencies(resources),
        ),
        require_project_member=access.require_project_member,
        # The KB write lane refuses a call the MCP server makes for a user (G2).
        require_internal_service=access.require_internal_service,
    )


def knowledge_bases_dependencies(
    resources: ApplicationResources,
) -> knowledge_bases_routes.KnowledgeBasesDependencies:
    """Compose the knowledge base API over the current stores."""
    return knowledge_bases_routes.KnowledgeBasesDependencies(
        store=resources.postgres_db,
        service=knowledge_bases_service.KnowledgeBaseDependencies(
            store=resources.postgres_db,
            vector_db=resources.vector_db,
            gitea_client=resources.gitea_client,
            logger=logger,
            knowledge_index=knowledge_index_dependencies(resources),
            turns=resources.kb_write_turns,
            file_budget=resources.kb_file_budget,
            knowledge_file_max_bytes=resources.settings.knowledge_file_max_bytes,
        ),
        feeds=resources.kb_feeds,
    )


def citations_dependencies(
    resources: ApplicationResources,
) -> citations_routes.CitationsDependencies:
    """Compose the source, citation and memory reads."""
    return citations_routes.CitationsDependencies(
        store=resources.postgres_db,
        operations=citations_operations.CitationDependencies(
            store=resources.postgres_db,
            vector_db=resources.vector_db,
            snapshot_service=snapshot_service_module.snapshot_service,
            main_cloud_router=resources.main_cloud_router,
            logger=logger,
        ),
        require_approved_user=auth.require_approved_user,
        require_job_access=access.require_job_access,
        require_project_member=access.require_project_member,
        require_internal=access.require_internal,
        user_can_access_any_job=access.user_can_access_any_job,
        user_can_access_job_or_thread=access.user_can_access_job_or_thread,
    )


def media_dependencies(
    resources: ApplicationResources,
) -> media_routes.MediaDependencies:
    """The media proxy needs only the store its approved-user gate reads."""
    return media_routes.MediaDependencies(
        store=resources.postgres_db,
        require_approved_user=auth.require_approved_user,
    )
