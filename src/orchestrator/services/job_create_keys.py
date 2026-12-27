"""Repeat ``POST /api/jobs`` safely: one key, one job.

A client that got no answer cannot tell "not created" from "created late".
With an ``idempotency_key`` it sends the same request again and gets the job
the first one created, also while the first one still runs.

The key is claimed by the transaction that inserts the job (``claim``, called
by ``PostgresDB.create_job``), so a key is stored exactly when its job is, and
nothing has to be cleaned up when a request dies half-way. A second request
that reaches its INSERT while the first is still open waits there: it loses
when the first commits, and creates the job itself when it rolled back.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from typing import Any, Callable, TYPE_CHECKING
from uuid import UUID, uuid4

from fastapi import HTTPException

from orchestrator.services.live.admission import CONTEXT_KEY as LIVE_CONTEXT_KEY
from orchestrator.services.live.store import LiveSessionStore

if TYPE_CHECKING:
    from orchestrator.schemas.job_create import JobCreate
    from orchestrator.services.job_admission_scope import JobAdmissionScope

#: What the answer to a creation carries: the inserted row's own columns and
#: the projections ``redact_job_config_override`` adds to every job.
_ANSWER_FIELDS = (
    "id",
    "status",
    "config_name",
    "assigned_agent_id",
    "user_id",
    "project_id",
    "parent_job_id",
    "priority",
    "branch_name",
    "repo_name",
    "created_at",
    "updated_at",
    "description",
    "creation_order",
    "worktree_path",
    "expert_id",
    "runner_kind",
    "created_by_thread_id",
    "wake_on_complete",
    "origin",
    "execution_lane",
    "network_tier",
    "creator_job_id",
    "memory_id",
    "execution_harness_adapter",
    "workspace_contract",
    "workspace_recovery",
    "vm_creation",
    "workspace_lifecycle",
    "workspace_restored_from",
    "workspace_restored_at",
    "snapshot_kept_until",
)


@dataclass(frozen=True)
class JobCreateKey:
    """One request's claim: who asks, with which key, for what."""

    caller_id: str
    key: str
    request_digest: str
    request_id: UUID


class JobCreateKeyTaken(Exception):
    """Another request with this key created its job first."""


def request_body(command: JobCreate) -> dict[str, Any]:
    """The body as sent. Taken before admission changes the command; fields the
    caller left out stay out, so a server that learns a new one still
    recognises the request."""
    return command.model_dump(
        mode="json", exclude_unset=True, exclude={"idempotency_key", "user_id"}
    )


def job_create_key(
    command: JobCreate, body: dict[str, Any], scope: JobAdmissionScope
) -> JobCreateKey:
    """The claim of this request, for the caller admission authenticated."""
    caller_id = scope.user_id or command.thread_id or command.parent_job_id
    if not caller_id:
        raise HTTPException(422, "An idempotency_key needs a known caller.")
    # A token bound to a project supplies it without the body naming it, and
    # tokens of two projects may send the same body.
    request = json.dumps(
        {"body": body, "project_id": scope.project_id},
        sort_keys=True,
        separators=(",", ":"),
    )
    return JobCreateKey(
        caller_id=str(caller_id),
        key=str(command.idempotency_key),
        request_digest="sha256:" + hashlib.sha256(request.encode()).hexdigest(),
        request_id=uuid4(),
    )


async def claim(conn: Any, key: JobCreateKey, job_id: UUID) -> None:
    """Bind the key to the job this transaction inserts."""
    claimed = await conn.fetchval(
        """INSERT INTO job_create_keys
               (caller_id, idempotency_key, request_digest, request_id, job_id)
           VALUES ($1, $2, $3, $4, $5)
           ON CONFLICT (caller_id, idempotency_key) DO NOTHING
           RETURNING job_id""",
        UUID(key.caller_id),
        key.key,
        key.request_digest,
        key.request_id,
        job_id,
    )
    if claimed is None:
        raise JobCreateKeyTaken(key.key)


async def earlier_job(
    store: Any,
    key: JobCreateKey,
    *,
    redact_result: Callable[[dict[str, Any]], dict[str, Any]],
) -> dict[str, Any] | None:
    """The answer for a key another request used, or None when none did.

    The answer has the shape of the first one and shows the job as it is now.
    """
    claimed = await store.fetchrow(
        """SELECT request_digest, request_id, job_id FROM job_create_keys
            WHERE caller_id=$1 AND idempotency_key=$2""",
        UUID(key.caller_id),
        key.key,
    )
    if claimed is None or claimed["request_id"] == key.request_id:
        return None
    if claimed["request_digest"] != key.request_digest:
        raise HTTPException(
            409,
            {
                "code": "idempotency_key_reused",
                "message": (
                    "This idempotency key was used for a different job request. "
                    "Use a new key for a new job."
                ),
            },
        )
    job = await store.get_job(str(claimed["job_id"]))
    if job is None:
        raise HTTPException(
            409,
            {
                "code": "idempotency_key_job_deleted",
                "message": (
                    "The job this idempotency key created has since been "
                    "deleted. Use a new key to start the work again."
                ),
            },
        )
    answer = redact_result(job)
    earlier = {field: answer.get(field) for field in _ANSWER_FIELDS}
    context = answer.get("context")
    if isinstance(context, str):
        context = json.loads(context)
    live = (context or {}).get(LIVE_CONTEXT_KEY)
    if live:
        session = await LiveSessionStore(store).get(live["session_id"])
        earlier[LIVE_CONTEXT_KEY] = {**live, "status": (session or {}).get("status")}
    return earlier
