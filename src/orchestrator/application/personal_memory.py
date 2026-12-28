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
        turns=resources.kb_write_turns,
    )


def memory_review_runtime(resources: ApplicationResources):
    """The review's drain and automatic scan (personal_memory.md §4.6), one
    per application. The model is resolved with the session-memory runtime's
    fresh config resolution, so the review uses the session's own model and
    the user's keys."""
    from orchestrator.services import memory_review

    if resources.memory_review_runtime is None:
        resources.memory_review_runtime = memory_review.MemoryReviewRuntime(
            memory_review.MemoryReviewDependencies(
                store=resources.postgres_db,
                memory=personal_memory_dependencies(resources),
                resolve_config=lambda *args: (
                    resources.session_memory_runtime.resolve_effect_config(*args)
                ),
                ledger=lambda: resources.usage_ledger,
                auto_review=deployment_gates.personal_memory_auto_review_enabled,
            )
        )
    return resources.memory_review_runtime
