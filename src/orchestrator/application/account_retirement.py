"""Composition of account retirement (features/personal_memory.md §4.9).

Hands the retirement only the collaborators it names: the store, the forge,
the thread End flow, the job cancel, the cloud root's revoke and the project
deletion's dependencies, the same ports their own routes use.
"""

from __future__ import annotations

from orchestrator.application.resources import ApplicationResources
from orchestrator.services import account_retirement


def account_retirement_dependencies(
    resources: ApplicationResources,
) -> account_retirement.RetirementDependencies:
    from orchestrator.application import controls as controls_composition
    from orchestrator.application import projects as projects_composition
    from orchestrator.services import cloud_user_root

    retirement = controls_composition.thread_retirement_operations(resources)
    jobs = controls_composition.job_mutation_operations(resources)
    return account_retirement.RetirementDependencies(
        store=resources.postgres_db,
        forge=resources.gitea_client,
        end_thread_flow=retirement.end_thread_flow,
        cancel_job=jobs.cancel,
        prepare_cloud_revoke=lambda user_id: cloud_user_root.retirement_revoke(
            resources.postgres_db, resources.main_cloud_router, user_id
        ),
        project_dependencies=lambda: projects_composition.project_dependencies(
            resources
        ),
    )


async def retire_account(
    resources: ApplicationResources, user_id: str, requested_by: str | None
) -> dict:
    return await account_retirement.retire_account(
        user_id,
        requested_by=requested_by,
        deps=account_retirement_dependencies(resources),
    )
