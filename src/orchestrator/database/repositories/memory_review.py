"""Persistence of the personal memory review (personal_memory.md §4.6, §4.11).

A review request is a ``completion_effects`` row of its own producer kind,
``memory_review``: ``producer_id`` is the request id, ``scope_id`` the session,
``effect_name`` ``memory_review``, ``effect_group`` ``personal_memory``, and
``detail`` who asked and, when done, the counts. No line text is kept here:
"Delete all" would not reach it.

The queue statements are those of the session-memory drain
(``claim_session_memory_effects`` and its siblings in ``postgres.py``) with the
producer kind, effect name and group bound as parameters, so the same drain
loop (``services/session_memory_effects.SessionMemoryEffectDrain``) leases,
retries and prunes review rows without touching the ``session_turn`` rows.

The session's watermark is ``thread_session_runtime_state.memory_reviewed_seq``
(migration 0577): the last message seq a review has read. It only moves
forward.
"""

from __future__ import annotations

import json
import math
from collections.abc import Callable, Mapping
from contextlib import AbstractAsyncContextManager
from typing import Any
from uuid import UUID

PRODUCER_KIND = "memory_review"
EFFECT_NAME = "memory_review"
EFFECT_GROUP = "personal_memory"
DETAIL_LIMIT_BYTES = 8 * 1024

# $1 kind, $2 name, $3 group: the queue's own rows only.
_OWN = """
    effect.producer_kind = $1
    AND effect.effect_name = $2
    AND effect.effect_group = $3
"""

#: What a review reads: the user's and the assistant's words, not rewound.
_SAID = """
    m.thread_id = $1::uuid
    AND m.rewound_at IS NULL
    AND m.role IN ('human', 'user', 'ai')
    AND btrim(coalesce(m.content, '')) <> ''
"""


def _uuid(value: Any, what: str) -> UUID:
    try:
        return UUID(str(value))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"memory review {what} must be a UUID") from exc


def _detail_json(detail: Mapping[str, Any]) -> str:
    text = json.dumps(
        dict(detail),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
        allow_nan=False,
    )
    if len(text.encode("utf-8")) > DETAIL_LIMIT_BYTES:
        raise ValueError("memory review detail exceeds 8 KiB")
    return text


class MemoryReviewRepository:
    """Requests, the drain's queue statements and the transcript."""

    def __init__(self, acquire: Callable[[], AbstractAsyncContextManager[Any]]):
        self.acquire = acquire
        self._own = (PRODUCER_KIND, EFFECT_NAME, EFFECT_GROUP)

    # -- requests -----------------------------------------------------------

    async def request_memory_review(
        self,
        *,
        request_id: str,
        thread_id: str,
        detail: Mapping[str, Any],
        max_attempts: int = 1,
    ) -> dict[str, Any]:
        """Insert a request, or return the one still pending for the session;
        ``created`` says which.

        A transaction-scoped advisory lock on the session serialises two
        requests that arrive together, so a session never has two pending
        reviews. An existing row with the same id (the automatic scan's ids
        are derived from the session and a message) is returned as it is.
        """
        request = _uuid(request_id, "request id")
        thread = _uuid(thread_id, "session id")
        async with self.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                    f"memory_review:{thread}",
                )
                pending = await conn.fetchrow(
                    f"""
                    SELECT effect.* FROM completion_effects AS effect
                    WHERE {_OWN} AND effect.scope_id = $4::uuid
                      AND effect.state = 'pending'
                    ORDER BY effect.created_at LIMIT 1
                    """,
                    *self._own,
                    thread,
                )
                if pending is not None:
                    return {**dict(pending), "created": False}
                row = await conn.fetchrow(
                    """
                    INSERT INTO completion_effects
                        (producer_kind, producer_id, scope_id, effect_name,
                         effect_group, max_attempts, detail)
                    VALUES ($1, $4::uuid, $5::uuid, $2, $3, $6, $7::jsonb)
                    ON CONFLICT DO NOTHING
                    RETURNING *
                    """,
                    *self._own,
                    request,
                    thread,
                    int(max_attempts),
                    _detail_json(detail),
                )
                created = row is not None
                if row is None:
                    row = await conn.fetchrow(
                        f"""
                        SELECT effect.* FROM completion_effects AS effect
                        WHERE {_OWN} AND effect.producer_id = $4::uuid
                        """,
                        *self._own,
                        request,
                    )
        return {**dict(row), "created": created}

    async def get_memory_review(self, request_id: str) -> dict[str, Any] | None:
        try:
            request = _uuid(request_id, "request id")
        except ValueError:
            return None
        async with self.acquire() as conn:
            row = await conn.fetchrow(
                f"""
                SELECT effect.* FROM completion_effects AS effect
                WHERE {_OWN} AND effect.producer_id = $4::uuid
                """,
                *self._own,
                request,
            )
        return dict(row) if row else None

    # -- the transcript and the watermark ----------------------------------

    async def memory_reviewed_seq(self, thread_id: str) -> int | None:
        async with self.acquire() as conn:
            value = await conn.fetchval(
                "SELECT memory_reviewed_seq FROM thread_session_runtime_state "
                "WHERE thread_id = $1::uuid",
                _uuid(thread_id, "session id"),
            )
        return int(value) if value is not None else None

    async def advance_memory_reviewed_seq(self, thread_id: str, seq: int) -> int:
        """Move the watermark forward to ``seq``, never back; the new value."""
        async with self.acquire() as conn:
            value = await conn.fetchval(
                """
                INSERT INTO thread_session_runtime_state (thread_id, memory_reviewed_seq)
                VALUES ($1::uuid, $2)
                ON CONFLICT (thread_id) DO UPDATE
                   SET memory_reviewed_seq = GREATEST(
                       coalesce(thread_session_runtime_state.memory_reviewed_seq, 0),
                       EXCLUDED.memory_reviewed_seq)
                RETURNING memory_reviewed_seq
                """,
                _uuid(thread_id, "session id"),
                int(seq),
            )
        return int(value)

    async def memory_review_messages(
        self, thread_id: str, *, after_seq: int | None, context: int
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """``(earlier, new)``: up to ``context`` messages already reviewed,
        for context, and every message after the watermark; each with
        ``seq``, ``role`` and ``content``, in order."""
        after = int(after_seq or 0)
        async with self.acquire() as conn:
            new = await conn.fetch(
                f"""
                SELECT m.seq, m.role, m.content FROM thread_messages m
                WHERE {_SAID} AND m.seq > $2
                ORDER BY m.seq
                """,
                _uuid(thread_id, "session id"),
                after,
            )
            earlier = await conn.fetch(
                f"""
                SELECT * FROM (
                    SELECT m.seq, m.role, m.content FROM thread_messages m
                    WHERE {_SAID} AND m.seq <= $2
                    ORDER BY m.seq DESC LIMIT $3
                ) recent ORDER BY seq
                """,
                _uuid(thread_id, "session id"),
                after,
                int(context),
            )
        return [dict(row) for row in earlier], [dict(row) for row in new]

    async def memory_review_candidates(
        self, *, quiet_seconds: float, limit: int
    ) -> list[dict[str, Any]]:
        """Human sessions with personal memory whose newest human message is
        after the watermark and whose last message is at least
        ``quiet_seconds`` old: ``thread_id`` and that message's ``seq``."""
        async with self.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT t.id AS thread_id, newest.seq
                FROM thread_session_runtime_state s
                JOIN threads t ON t.id = s.thread_id
                CROSS JOIN LATERAL (
                    SELECT max(m.seq) AS seq FROM thread_messages m
                    WHERE m.thread_id = t.id AND m.rewound_at IS NULL
                      AND m.role IN ('human', 'user')
                ) newest
                CROSS JOIN LATERAL (
                    SELECT max(m.created_at) AS at FROM thread_messages m
                    WHERE m.thread_id = t.id
                ) last
                WHERE s.personal_memory_granted IS TRUE
                  AND t.kind = 'session'
                  AND newest.seq IS NOT NULL
                  AND newest.seq > coalesce(s.memory_reviewed_seq, 0)
                  AND last.at < now() - make_interval(secs => $1::double precision)
                ORDER BY last.at
                LIMIT $2
                """,
                float(quiet_seconds),
                int(limit),
            )
        return [dict(row) for row in rows]

    # -- the drain's queue (the session drain's statements, this kind) ------

    async def claim_memory_reviews(
        self, *, claimed_by: str, limit: int, lease_seconds: float
    ) -> list[dict[str, Any]]:
        owner = _uuid(claimed_by, "owner")
        if not 1 <= int(limit) <= 1000:
            raise ValueError("memory review claim limit must be 1..1000")
        if not math.isfinite(float(lease_seconds)) or float(lease_seconds) <= 0:
            raise ValueError("memory review lease must be positive")
        async with self.acquire() as conn:
            async with conn.transaction():
                await conn.execute(
                    f"""
                    WITH exhausted AS (
                        SELECT effect.producer_id, effect.effect_name
                        FROM completion_effects AS effect
                        WHERE {_OWN}
                          AND effect.state = 'pending'
                          AND effect.attempts >= effect.max_attempts
                          AND effect.run_after <= now()
                          AND (effect.claimed_by IS NULL
                               OR effect.complete_by IS NULL
                               OR effect.complete_by <= now())
                        ORDER BY effect.run_after, effect.created_at,
                                 effect.producer_id, effect.effect_name
                        FOR UPDATE SKIP LOCKED
                        LIMIT $4
                    )
                    UPDATE completion_effects AS effect
                    SET state = 'dead', claimed_by = NULL, complete_by = NULL,
                        completed_at = now(),
                        error_code = COALESCE(effect.error_code,
                                              'attempt_budget_exhausted')
                    FROM exhausted
                    WHERE effect.producer_kind = $1
                      AND effect.producer_id = exhausted.producer_id
                      AND effect.effect_name = exhausted.effect_name
                    """,
                    *self._own,
                    int(limit),
                )
                rows = await conn.fetch(
                    f"""
                    WITH candidates AS (
                        SELECT effect.producer_id, effect.effect_name
                        FROM completion_effects AS effect
                        WHERE {_OWN}
                          AND effect.state = 'pending'
                          AND effect.attempts < effect.max_attempts
                          AND effect.run_after <= now()
                          AND (effect.claimed_by IS NULL
                               OR effect.complete_by IS NULL
                               OR effect.complete_by <= now())
                        ORDER BY effect.run_after, effect.created_at,
                                 effect.producer_id, effect.effect_name
                        FOR UPDATE SKIP LOCKED
                        LIMIT $4
                    )
                    UPDATE completion_effects AS effect
                    SET claimed_by = $5::uuid,
                        attempts = effect.attempts + 1,
                        intent_at = now(),
                        complete_by = now() + make_interval(
                            secs => $6::double precision),
                        error_code = NULL
                    FROM candidates
                    WHERE effect.producer_kind = $1
                      AND effect.producer_id = candidates.producer_id
                      AND effect.effect_name = candidates.effect_name
                    RETURNING effect.producer_id, effect.scope_id,
                              effect.effect_name, effect.effect_group,
                              effect.state, effect.attempts,
                              effect.max_attempts, effect.run_after,
                              effect.created_at, effect.intent_at,
                              effect.complete_by, effect.completed_at,
                              effect.detail, effect.error_code,
                              effect.claimed_by
                    """,
                    *self._own,
                    int(limit),
                    owner,
                    float(lease_seconds),
                )
        return [dict(row) for row in rows]

    async def renew_memory_review(
        self, *, producer_id: str, claimed_by: str, lease_seconds: float
    ) -> bool:
        async with self.acquire() as conn:
            renewed = await conn.fetchval(
                f"""
                UPDATE completion_effects AS effect
                SET complete_by = GREATEST(
                    effect.complete_by,
                    now() + make_interval(secs => $6::double precision))
                WHERE {_OWN}
                  AND effect.producer_id = $4::uuid
                  AND effect.state = 'pending'
                  AND effect.claimed_by = $5::uuid
                  AND effect.complete_by > now()
                RETURNING 1
                """,
                *self._own,
                _uuid(producer_id, "request id"),
                _uuid(claimed_by, "owner"),
                float(lease_seconds),
            )
        return renewed is not None

    async def finish_memory_review(
        self, *, producer_id: str, claimed_by: str, detail: Mapping[str, Any]
    ) -> bool:
        async with self.acquire() as conn:
            settled = await conn.fetchval(
                f"""
                UPDATE completion_effects AS effect
                SET state = 'done', claimed_by = NULL, complete_by = NULL,
                    completed_at = now(), detail = $6::jsonb, error_code = NULL
                WHERE {_OWN}
                  AND effect.producer_id = $4::uuid
                  AND effect.state = 'pending'
                  AND effect.claimed_by = $5::uuid
                  AND effect.complete_by > now()
                RETURNING 1
                """,
                *self._own,
                _uuid(producer_id, "request id"),
                _uuid(claimed_by, "owner"),
                _detail_json(detail),
            )
        return settled is not None

    async def retry_memory_review(
        self,
        *,
        producer_id: str,
        claimed_by: str,
        error_code: str,
        backoff_seconds: float,
        force_dead: bool = False,
    ) -> str | None:
        code = (
            str(error_code or "memory_review_error").strip() or "memory_review_error"
        )[:128]
        async with self.acquire() as conn:
            state = await conn.fetchval(
                f"""
                UPDATE completion_effects AS effect
                SET state = CASE WHEN $8::boolean
                                      OR effect.attempts >= effect.max_attempts
                                 THEN 'dead' ELSE 'pending' END,
                    claimed_by = NULL,
                    complete_by = NULL,
                    run_after = CASE WHEN $8::boolean
                                          OR effect.attempts >= effect.max_attempts
                                     THEN effect.run_after
                                     ELSE now() + make_interval(
                                         secs => $7::double precision) END,
                    completed_at = CASE WHEN $8::boolean
                                             OR effect.attempts >= effect.max_attempts
                                        THEN now() ELSE NULL END,
                    error_code = $6::text
                WHERE {_OWN}
                  AND effect.producer_id = $4::uuid
                  AND effect.state = 'pending'
                  AND effect.claimed_by = $5::uuid
                  AND effect.complete_by > now()
                RETURNING effect.state
                """,
                *self._own,
                _uuid(producer_id, "request id"),
                _uuid(claimed_by, "owner"),
                code,
                float(backoff_seconds),
                bool(force_dead),
            )
        return str(state) if state is not None else None

    async def prune_memory_reviews(
        self,
        *,
        batch_limit: int,
        done_retention_seconds: float,
        dead_retention_seconds: float,
    ) -> int:
        async with self.acquire() as conn:
            rows = await conn.fetch(
                f"""
                WITH doomed AS (
                    SELECT effect.ctid FROM completion_effects AS effect
                    WHERE {_OWN}
                      AND ((effect.state = 'done'
                            AND effect.created_at < now() - make_interval(
                                secs => $5::double precision))
                           OR (effect.state = 'dead'
                               AND effect.created_at < now() - make_interval(
                                   secs => $6::double precision)))
                    ORDER BY effect.created_at
                    LIMIT $4
                )
                DELETE FROM completion_effects AS effect
                USING doomed
                WHERE effect.ctid = doomed.ctid AND effect.producer_kind = $1
                RETURNING 1
                """,
                *self._own,
                int(batch_limit),
                float(done_retention_seconds),
                float(dead_retention_seconds),
            )
        return len(rows)
