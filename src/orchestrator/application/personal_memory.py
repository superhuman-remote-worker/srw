"""Composition of personal memory (features/personal_memory.md).

Hands the memory service only the collaborators it names: the store, the
forge client, the installation's switch and the default-project vault ensure.
"""

from __future__ import annotations

import functools

from orchestrator.application.resources import ApplicationResources
from orchestrator.services import deployment_gates
from orchestrator.services import personal_memory as memory


def personal_memory_dependencies(
    resources: ApplicationResources,
) -> memory.PersonalMemoryDependencies:
    from orchestrator.application.projects import schedule_default_project_knowledge

    return memory.PersonalMemoryDependencies(
        store=resources.postgres_db,
        forge=resources.gitea_client,
        enabled=deployment_gates.personal_memory_enabled,
        schedule_vault=functools.partial(schedule_default_project_knowledge, resources),
    )
