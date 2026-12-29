"""Retiring an account: everything the user had goes, in an order that works.

Design: knowledge-base/knowledge/features/personal_memory.md §4.9 (WP8).

Deleting the user row alone left the forge account (with its tokens, keys and
any fork of the vault), the user's sessions as orphan threads that still hold
the note as context entries, and the personal project with its vault: a
personal project is refused deletion, and ``users.default_project_id`` keeps
it referenced. A retirement removes all of it:

1. ``begin_retirement`` writes the ``user_retirements`` row and suspends the
   user, so nothing new starts. The row carries the Keycloak subject, the
   forge login and the personal project, because the user row will be gone.
2. ``end_work``: end the user's sessions and cancel their unfinished jobs.
3. ``delete_sessions``: permanently delete the session threads (the thread
   row and its messages).
4. ``forge_account``: delete the forge account found by subject, with
   ``purge`` (what it owns goes too). The service account and forge admins
   are never deleted.
5. ``user_row``: delete the user row (``agent_memories`` cascades for their
   own notes); the cloud root's credential is revoked afterwards.
6. ``personal_project``: decide the personal project's deletion, which lifts
   the default-project refusal for this reason only, and drive it. The
   project deletion removes the managed repositories (the vault with
   ``memory/``), the grants, the index and the Keycloak group, and its own
   sweeper retries what fails.

Every step is safe to repeat. A leader-gated sweeper repeats each unfinished
row's current step until it succeeds. The project goes last on purpose: the
project deletion deletes the project row right after the repositories, which
would fail on the user's foreign key before step 5.

What stays: request bodies in the audit archive, backups, and copies of the
vault's notes in ``knowledge_note_revisions``.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Optional

from fastapi import HTTPException

from orchestrator.database.repositories.account_retirement import STEPS

logger = logging.getLogger(__name__)

LEASE_SECONDS = 600.0
FIRST_RETRY_SECONDS = 30.0
MAX_RETRY_SECONDS = 3600.0
SWEEP_SECONDS = 30.0
SWEEP_BATCH = 10


class StepPending(Exception):
    """A step that is not finished yet; the message says what is waited for."""


@dataclass(frozen=True)
class RetirementDependencies:
    store: Any
    forge: Any
    #: ``(thread_id, thread, *, permanent, force, ahead_of_permanent_delete,
    #: leave_another_claim, abandon_uploads)``: the thread End flow.
    end_thread_flow: Callable[..., Awaitable[Any]]
    #: ``(job_id, *, job)``: the job cancel operation.
    cancel_job: Callable[..., Awaitable[Any]]
    #: ``(user_id) -> revoke``: the cloud root's revoke, read before the
    #: user row is deleted (``cloud_user_root.retirement_revoke``).
    prepare_cloud_revoke: Callable[[str], Awaitable[Callable[[], Awaitable[None]]]]
    #: Builds the project deletion's dependencies.
    project_dependencies: Callable[[], Any]
    log: logging.Logger = field(default_factory=lambda: logger)


def retry_seconds(attempts: int) -> float:
    return min(FIRST_RETRY_SECONDS * 2 ** max(attempts - 1, 0), MAX_RETRY_SECONDS)


def view(row: dict[str, Any] | None) -> dict[str, Any]:
    if row is None:
        return {"status": "not_retiring"}
    done = row.get("step") == "done"
    return {
        "status": "retired" if done else "retiring",
        "step": row.get("step"),
        "attempts": int(row.get("attempts") or 0),
        "last_error": row.get("last_error"),
    }


async def _personal_project(store: Any, user: dict[str, Any]) -> Optional[str]:
    """The user's personal project: their default project, when it is one
    and they own it."""
    project_id = user.get("default_project_id")
    if not project_id:
        return None
    project = await store.get_project(str(project_id))
    if not project or not project.get("is_default"):
        return None
    if not await store.is_personal_project_owner(str(project_id), str(user["id"])):
        return None
    return str(project_id)


async def begin_retirement(
    user_id: str, *, requested_by: Optional[str], deps: RetirementDependencies
) -> dict[str, Any]:
    """Write the row and suspend the user (step 1); the row."""
    store = deps.store
    existing = await store.get_user_retirement(user_id)
    if existing is not None:
        return existing
    if requested_by and str(requested_by).lower() == str(user_id).lower():
        raise HTTPException(409, "You cannot retire your own account.")
    user = await store.get_user(user_id)
    if user is None:
        raise HTTPException(404, f"User '{user_id}' not found")
    sub = user.get("keycloak_sub")
    login = None
    if sub and getattr(deps.forge, "is_initialized", False):
        try:
            login = await deps.forge.find_user_by_subject(str(sub))
        except Exception:  # noqa: BLE001 - the forge step looks again
            login = None
    return await store.begin_user_retirement(
        user_id,
        keycloak_sub=str(sub) if sub else None,
        forge_login=login,
        personal_project_id=await _personal_project(store, user),
        requested_by=requested_by,
    )


# -- the steps -------------------------------------------------------------------


async def _end_work(row: dict[str, Any], deps: RetirementDependencies) -> None:
    store = deps.store
    user_id = str(row["user_id"])
    for thread_id in await store.retiring_user_thread_ids(user_id, live_only=True):
        thread = await store.get_thread(thread_id)
        if thread is None:
            continue
        try:
            # The permanent Delete follows: a Session whose restore Pod the
            # cluster refused is not ended through the refusal, which no
            # Delete can remove yet; its End waits for the Pod as before.
            await deps.end_thread_flow(
                thread_id,
                thread,
                permanent=False,
                force=True,
                abandon_uploads=True,
                ahead_of_permanent_delete=True,
            )
        except Exception as exc:  # noqa: BLE001 - checked again below
            deps.log.info("retirement: ending session %s: %s", thread_id, exc)
    for job in await store.retiring_user_active_jobs(user_id):
        try:
            await deps.cancel_job(str(job["id"]), job=job)
        except Exception as exc:  # noqa: BLE001 - checked again below
            deps.log.info("retirement: cancelling job %s: %s", job["id"], exc)
    live = await store.retiring_user_thread_ids(user_id, live_only=True)
    jobs = await store.retiring_user_active_jobs(user_id)
    if live or jobs:
        raise StepPending(
            f"{len(live)} session(s) and {len(jobs)} job(s) are still stopping"
        )


async def _delete_sessions(row: dict[str, Any], deps: RetirementDependencies) -> None:
    store = deps.store
    user_id = str(row["user_id"])
    for thread_id in await store.retiring_user_thread_ids(user_id, live_only=False):
        thread = await store.get_thread(thread_id)
        if thread is None:
            continue
        try:
            await deps.end_thread_flow(
                thread_id,
                thread,
                permanent=True,
                force=True,
                leave_another_claim=True,
                abandon_uploads=True,
            )
        except Exception as exc:  # noqa: BLE001 - checked again below
            deps.log.info("retirement: deleting session %s: %s", thread_id, exc)
    left = await store.retiring_user_thread_ids(user_id, live_only=False)
    if left:
        raise StepPending(f"{len(left)} session(s) are still being deleted")


async def _forge_account(row: dict[str, Any], deps: RetirementDependencies) -> None:
    forge = deps.forge
    if not getattr(forge, "is_initialized", False):
        raise StepPending("the forge is not reachable")
    login = row.get("forge_login")
    if not login and row.get("keycloak_sub"):
        login = await forge.find_user_by_subject(str(row["keycloak_sub"]))
    if not login:
        return  # the person never had a forge account
    outcome = await forge.delete_user(str(login), purge=True)
    if outcome == "protected":
        deps.log.warning(
            "retirement: forge account %s is the service account or an admin; left in place",
            login,
        )
        return
    if outcome is not True:
        raise StepPending(f"the forge did not delete account {login}")


async def _user_row(row: dict[str, Any], deps: RetirementDependencies) -> None:
    store = deps.store
    user_id = str(row["user_id"])
    if await store.get_user(user_id) is None:
        return
    revoke = await deps.prepare_cloud_revoke(user_id)
    if not await store.delete_user(user_id):
        if await store.get_user(user_id) is None:
            return
        raise StepPending(
            "the user row was refused: a workspace or stored resource of theirs "
            "is still live"
        )
    await revoke()


async def _personal_project_step(
    row: dict[str, Any], deps: RetirementDependencies
) -> None:
    from orchestrator.services import project_deletion

    project_id = row.get("personal_project_id")
    if not project_id:
        return
    project_id = str(project_id)
    store = deps.store
    if await store.get_project(project_id) is None:
        return
    deletion = await store.begin_project_deletion(
        project_id,
        requested_by=str(row["requested_by"]) if row.get("requested_by") else None,
        account_retirement=True,
    )
    # Decided: the project refuses new work, and the project deletion's own
    # sweeper finishes what this pass leaves.
    await project_deletion.drive_project_deletion(
        project_id, dependencies=deps.project_dependencies(), claimed=deletion
    )


_STEP_RUNNERS = {
    "end_work": _end_work,
    "delete_sessions": _delete_sessions,
    "forge_account": _forge_account,
    "user_row": _user_row,
    "personal_project": _personal_project_step,
}


async def drive_retirement(
    user_id: str,
    *,
    deps: RetirementDependencies,
    claimed: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run the steps from the row's current one until one is not finished.
    Without ``claimed`` this pass takes the lease itself; when another pass
    holds it, nothing is done. Returns the row as it now stands."""
    store = deps.store
    row = claimed or await store.claim_user_retirement(
        user_id, lease_seconds=LEASE_SECONDS
    )
    if row is None:
        return await store.get_user_retirement(user_id) or {}
    step = str(row["step"])
    while step != "done":
        try:
            await _STEP_RUNNERS[step](row, deps)
        except (StepPending, HTTPException) as exc:
            detail = getattr(exc, "detail", None) or str(exc)
            await store.fail_user_retirement(
                user_id,
                error=f"{step}: {detail}",
                retry_seconds=retry_seconds(int(row.get("attempts") or 1)),
            )
            break
        except Exception as exc:  # noqa: BLE001 - recorded, retried later
            deps.log.warning(
                "retirement of %s failed at %s", user_id, step, exc_info=True
            )
            await store.fail_user_retirement(
                user_id,
                error=f"{step}: {type(exc).__name__}: {exc}",
                retry_seconds=retry_seconds(int(row.get("attempts") or 1)),
            )
            break
        step = STEPS[STEPS.index(step) + 1]
        await store.set_user_retirement_step(user_id, step)
        row = {**row, "step": step}
    return await store.get_user_retirement(user_id) or {}


async def retire_account(
    user_id: str, *, requested_by: Optional[str], deps: RetirementDependencies
) -> dict[str, Any]:
    """Begin the retirement and drive it as far as it goes now."""
    row = await begin_retirement(user_id, requested_by=requested_by, deps=deps)
    if row.get("step") == "done":
        return view(row)
    return view(await drive_retirement(user_id, deps=deps))


async def sweep_retirements(*, deps: RetirementDependencies) -> int:
    """One pass over every due retirement; how many were driven."""
    driven = 0
    for user_id in await deps.store.due_user_retirements(limit=SWEEP_BATCH):
        row = await deps.store.claim_user_retirement(
            user_id, lease_seconds=LEASE_SECONDS
        )
        if row is None:
            continue
        await drive_retirement(user_id, deps=deps, claimed=row)
        driven += 1
    return driven


async def account_retirement_sweep_loop(
    shutdown_event: asyncio.Event,
    *,
    dependencies: Callable[[], RetirementDependencies],
    interval_seconds: float = SWEEP_SECONDS,
) -> None:
    """Leader-gated loop. Returns only on shutdown, because ``run_when_leader``
    re-creates a loop that returns."""
    while not shutdown_event.is_set():
        try:
            await sweep_retirements(deps=dependencies())
        except Exception as exc:  # noqa: BLE001 - the next pass runs on time
            logger.warning("Account retirement sweep failed (%s)", type(exc).__name__)
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=interval_seconds)
        except TimeoutError:
            pass
