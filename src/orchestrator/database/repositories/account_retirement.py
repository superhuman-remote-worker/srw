"""Persistence of account retirement (personal_memory.md §4.9).

One ``user_retirements`` row per account being retired (migration 0579). It
is written, and the user suspended, in one transaction before anything is
deleted, and it carries what the later steps need, because the user row will
be gone by then. A sweeper claims due rows with a lease (``next_attempt_at``)
and repeats each row's current step until it succeeds.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import Any
from uuid import UUID

STEPS = (
    "end_work",
    "delete_sessions",
    "forge_account",
    "user_row",
    "personal_project",
    "done",
)
#: Job states that still need a cancel before the account can go.
FINISHED_JOB_STATES = ("completed", "failed", "cancelled")


def _uuid(value: Any) -> UUID:
    return UUID(str(value))


class AccountRetirementRepository:
    def __init__(self, acquire: Callable[[], AbstractAsyncContextManager[Any]]):
        self.acquire = acquire

    async def begin_user_retirement(
        self,
        user_id: str,
        *,
        keycloak_sub: str | None,
        forge_login: str | None,
        personal_project_id: str | None,
        requested_by: str | None,
    ) -> dict[str, Any]:
        """Write the row and suspend the user, or return the row already
        there (a second request changes nothing)."""
        async with self.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    """
                    INSERT INTO user_retirements
                        (user_id, keycloak_sub, forge_login, personal_project_id,
                         requested_by)
                    VALUES ($1, $2, $3, $4, $5)
                    ON CONFLICT (user_id) DO NOTHING
                    """,
                    _uuid(user_id),
                    keycloak_sub,
                    forge_login,
                    _uuid(personal_project_id) if personal_project_id else None,
                    _uuid(requested_by) if requested_by else None,
                )
                await conn.execute(
                    "UPDATE users SET is_approved = false WHERE id = $1", _uuid(user_id)
                )
                row = await conn.fetchrow(
                    "SELECT * FROM user_retirements WHERE user_id = $1", _uuid(user_id)
                )
        return dict(row)

    async def get_user_retirement(self, user_id: str) -> dict[str, Any] | None:
        async with self.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM user_retirements WHERE user_id = $1", _uuid(user_id)
            )
        return dict(row) if row else None

    async def claim_user_retirement(
        self, user_id: str, *, lease_seconds: float
    ) -> dict[str, Any] | None:
        """Take the lease on an unfinished, due retirement, or None."""
        async with self.acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE user_retirements
                SET attempts = attempts + 1, updated_at = now(),
                    next_attempt_at = now() + make_interval(secs => $2)
                WHERE user_id = $1 AND completed_at IS NULL
                  AND next_attempt_at <= now()
                RETURNING *
                """,
                _uuid(user_id),
                float(lease_seconds),
            )
        return dict(row) if row else None

    async def set_user_retirement_step(self, user_id: str, step: str) -> None:
        """Record the next step; ``done`` closes the row."""
        if step not in STEPS:
            raise ValueError(f"unknown retirement step {step!r}")
        async with self.acquire() as conn:
            await conn.execute(
                """
                UPDATE user_retirements
                SET step = $2, last_error = NULL, updated_at = now(),
                    completed_at = CASE WHEN $2 = 'done' THEN now() END
                WHERE user_id = $1
                """,
                _uuid(user_id),
                step,
            )

    async def fail_user_retirement(
        self, user_id: str, *, error: str, retry_seconds: float
    ) -> None:
        """Release the lease until the backoff is due, keeping the step."""
        async with self.acquire() as conn:
            await conn.execute(
                """
                UPDATE user_retirements
                SET last_error = $2, updated_at = now(),
                    next_attempt_at = now() + make_interval(secs => $3)
                WHERE user_id = $1 AND completed_at IS NULL
                """,
                _uuid(user_id),
                str(error)[:500],
                float(retry_seconds),
            )

    async def due_user_retirements(self, *, limit: int) -> list[str]:
        async with self.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT user_id FROM user_retirements
                WHERE completed_at IS NULL AND next_attempt_at <= now()
                ORDER BY next_attempt_at LIMIT $1
                """,
                int(limit),
            )
        return [str(row["user_id"]) for row in rows]

    async def retiring_user_thread_ids(
        self, user_id: str, *, live_only: bool
    ) -> list[str]:
        """The user's session threads; with ``live_only`` those not ended."""
        async with self.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id FROM threads
                WHERE user_id = $1 AND kind = 'session'
                  AND (NOT $2 OR status <> 'ended')
                ORDER BY created_at
                """,
                _uuid(user_id),
                bool(live_only),
            )
        return [str(row["id"]) for row in rows]

    async def retiring_user_active_jobs(self, user_id: str) -> list[dict[str, Any]]:
        """The user's jobs that are not finished."""
        async with self.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM jobs
                WHERE user_id = $1 AND NOT (status = ANY($2::text[]))
                ORDER BY created_at
                """,
                _uuid(user_id),
                list(FINISHED_JOB_STATES),
            )
        return [dict(row) for row in rows]
