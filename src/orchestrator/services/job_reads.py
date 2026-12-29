"""Read and enrich authorized job rows without owning transport or lifecycle.

Callers perform job access or project membership checks before entering these
operations. The project read deliberately retains its distinct job_summary SQL
and bare-array result; it is not the display-root query used by the jobs list.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Any, Callable, Protocol
from uuid import UUID

from fastapi import HTTPException

from orchestrator.services import run_memories
from orchestrator.services.completion import job_outcome
from orchestrator.services.job_canceller import cancelled_by
from orchestrator.services.job_projection import (
    admission_model_notices,
    effective_phases,
    expert_template_reference,
    is_expert_id,
    job_expert_display_name,
    job_model,
    review_skipped,
)
from orchestrator.services.workspace_defaults_resolution import network_source

logger = logging.getLogger(__name__)


class JobReadConnection(Protocol):
    async def fetch(self, query: str, *args: Any) -> Sequence[Mapping[str, Any]]: ...


class JobReadStore(Protocol):
    def acquire(self) -> AbstractAsyncContextManager[JobReadConnection]: ...

    async def get_project(self, project_id: str) -> dict[str, Any] | None: ...

    async def get_user(self, user_id: str) -> dict[str, Any] | None: ...


class JobReadAuditReader(Protocol):
    @property
    def is_available(self) -> bool: ...

    async def get_audit_count(self, job_id: str) -> int: ...

    async def get_audit_counts(self, job_ids: list[str]) -> dict[str, int]: ...


@dataclass(frozen=True)
class JobReadDependencies:
    store: JobReadStore
    audit_reader: JobReadAuditReader
    redact_job: Callable[[dict[str, Any]], dict[str, Any]]
    with_cloud_review_mode: Callable[[dict[str, Any]], dict[str, Any]]
    status_filter_values: Sequence[str]
    #: A bundled Expert's display name by slug; ``None`` for an unknown slug.
    bundled_expert_name: Callable[[str], str | None] = lambda slug: None


@functools.lru_cache(maxsize=1)
def role_base_names() -> frozenset[str]:
    """The role bases' own display names ("Framework Worker Base", ...).

    An Expert definition that sets no name inherits its role base's, so a
    frozen configuration carrying one of these names no Expert.
    """
    from shared.runtime.core.loader import ROLE_ROOTS, load_role_base

    names: set[str] = set()
    for role in ROLE_ROOTS:
        try:
            name = load_role_base(role).get("display_name")
        except Exception as exc:  # a broken base must not fail a job read
            logger.warning("Could not read the %s base's name: %s", role, exc)
            continue
        if isinstance(name, str) and name:
            names.add(name)
    return frozenset(names)


async def _stored_expert_names(
    store: JobReadStore, expert_ids: Sequence[UUID | None]
) -> dict[UUID, str]:
    """``{expert id: display name}`` for the stored Experts among ``expert_ids``."""
    ids = [value for value in expert_ids if value is not None]
    if not ids:
        return {}
    async with store.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, display_name FROM experts WHERE id = ANY($1::uuid[])", ids
        )
    return {UUID(str(row["id"])): row["display_name"] for row in rows}


def _expert_id(value: Any) -> UUID | None:
    return UUID(str(value)) if is_expert_id(value) else None


async def read_job_expert_name(
    job: Mapping[str, Any], dependencies: JobReadDependencies
) -> str | None:
    """The name of the Expert one job runs as (``job_expert_display_name``)."""
    saved = _expert_id(job.get("expert_id"))
    template = _expert_id(expert_template_reference(job))
    names = await _stored_expert_names(dependencies.store, [saved, template])
    return job_expert_display_name(
        job,
        saved_name=names.get(saved) if saved else None,
        template_name=names.get(template) if template else None,
        bundled_name=dependencies.bundled_expert_name,
        base_names=role_base_names(),
    )


async def read_job(
    *,
    job_id: str,
    authorized_job: dict[str, Any],
    dependencies: JobReadDependencies,
    include_resolved_config: bool = False,
) -> dict[str, Any]:
    """Enrich the exact row returned by the caller's completed access check.

    ``resolved_config``, the job's frozen configuration, is most of the row
    (hundreds of kilobytes) and only returned on request. What a reader of a
    job needs from it are fields of their own.
    """
    job = authorized_job
    try:
        if dependencies.audit_reader.is_available:
            job["audit_count"] = await dependencies.audit_reader.get_audit_count(job_id)
        else:
            job["audit_count"] = None
        # Read from the unredacted row: the frozen configuration says whether
        # the job plans in phases, the value admission wrote is the fallback.
        phases = effective_phases(job)
        outcome = job_outcome(job)
        skipped_review = review_skipped(job)
        # Likewise what the job runs as: its Expert's name and its model.
        expert_name = await read_job_expert_name(job, dependencies)
        model, model_source = job_model(job)
        model_notices = admission_model_notices(job)
        # The network the job was admitted with, and where it came from (the
        # server-owned workspace_sources record). Both are null for a job
        # admitted before jobs had a network of their own.
        network_tier_source = network_source(job.get("context"))
        canceller = await cancelled_by(dependencies.store, job)
        memory = await run_memories.shown(dependencies.store, job.get("memory_id"))
        result = dependencies.with_cloud_review_mode(dependencies.redact_job(job))
        if not include_resolved_config:
            # Only now, so the projection always works on the complete row.
            result.pop("resolved_config", None)
        result["phases"] = phases
        # What the job ended with, for a job whose expert declares outcomes
        # (shared.declared_outcomes). Every other job's read has no such key.
        if outcome is not None:
            result["outcome"] = outcome
        result["review_skipped"] = skipped_review
        result["expert_display_name"] = expert_name
        result["model"] = model
        result["model_source"] = model_source
        result["admission_model_notices"] = model_notices
        result["network_tier"] = job.get("network_tier")
        result["network_tier_source"] = network_tier_source
        result["cancelled_by"] = canceller
        result.pop("memory_id", None)
        result["memory"] = memory
        return result
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


async def read_project_jobs(
    *,
    project_id: str,
    status: str | None,
    origins: list[str] | None = None,
    limit: int,
    dependencies: JobReadDependencies,
) -> list[dict[str, Any]]:
    """Read a project's jobs after the caller has authorized membership."""
    # Direct service-level callers in the existing test/control seam omit the
    # FastAPI-injected value and therefore receive the Query marker itself.
    # HTTP requests are always a string or None.
    status = status if isinstance(status, str) else None
    if status is not None and status not in dependencies.status_filter_values:
        raise HTTPException(
            status_code=422,
            detail=(
                f"Unknown job status/outcome: {status}. Valid values: "
                f"{', '.join(dependencies.status_filter_values)}"
            ),
        )
    try:
        async with dependencies.store.acquire() as conn:
            # The review mode reads the diff, the baseline and the checkout's
            # level (job_projection.cloud_review_mode); the summary view has
            # none of them. Whether the job plans in phases is read from the
            # value admission wrote on it, as on the jobs list (NULL: unknown).
            query = (
                "SELECT js.*, jcr.delivery_status, jcr.delivery_ref, "
                "jcr.delivery_sha, jcr.record_type AS change_record_type, "
                "j.diff_status, j.cloud_diff_baseline_commit, j.title, "
                "j.context->'cloud_checkout' AS cloud_checkout, "
                "CASE j.config_override->>'phases' WHEN 'true' THEN true "
                "WHEN 'false' THEN false END AS phases "
                "FROM job_summary js "
                "JOIN jobs j ON j.id = js.id "
                "LEFT JOIN job_change_records jcr ON jcr.job_id = js.id "
                "WHERE js.project_id = $1"
            )
            params: list = [project_id]
            if status:
                params.append(status)
                if status == "blocked_undelivered":
                    query += " AND js.completion_outcome_kind = $2"
                elif status == "cancelled":
                    query += (
                        " AND js.status = $2 AND "
                        "js.completion_outcome_kind IS DISTINCT FROM "
                        "'blocked_undelivered'"
                    )
                else:
                    query += " AND js.status = $2"
            if origins:
                params.append(origins)
                query += f" AND j.origin = ANY(${len(params)}::text[])"
            query += " ORDER BY js.created_at DESC LIMIT $" + str(len(params) + 1)
            params.append(limit)
            rows = await conn.fetch(query, *params)

        jobs = [dict(r) for r in rows]

        # cloud_review_mode: all rows share one project, so resolve its
        # cloud-folder state once (the job_summary view has no projects JOIN).
        project = await dependencies.store.get_project(project_id)
        has_cloud_folder = bool(project and project.get("main_cloud_folder_handle"))

        # Enrich with audit counts (single batched query, not N+1)
        if dependencies.audit_reader.is_available:
            counts = await dependencies.audit_reader.get_audit_counts(
                [str(job["id"]) for job in jobs]
            )
            for job in jobs:
                job["audit_count"] = counts.get(str(job["id"]), 0)
        else:
            for job in jobs:
                job["audit_count"] = None

        result = []
        for job in jobs:
            job = dependencies.redact_job(job)
            job["project_has_cloud_folder"] = has_cloud_folder
            result.append(dependencies.with_cloud_review_mode(job))
        return result
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e
