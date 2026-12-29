"""Repeat a write to a knowledge base safely: one key, one change.

A client that got no answer cannot tell "not written" from "written late".
With an ``idempotency_key`` it sends the same request again and gets the first
one's result.

Git and the database share no transaction, so the row cannot say by itself
whether the commit happened. The commit can: it carries the row's id. A repeat
therefore finds one of three things: a finished row (its outcome is the
answer), a row another request still works on (it waits), or one whose request
died (it takes over, and looks for the id in the newest commits first).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Mapping, Optional
from uuid import UUID, uuid4

from orchestrator.security.knowledge_access import KnowledgeApiError
from orchestrator.services.kb_files import storage_unavailable
from shared.runtime.services.knowledge_store import json_object

#: A request is over by then, whatever happened to it.
LIFETIME = timedelta(seconds=25)
#: How long a repeat waits for the first request.
_WAIT_SECONDS = 15.0
#: How long a key is remembered.
KEPT_DAYS = 30
_LOOK_AGAIN_SECONDS = 0.25


def request_digest(request: Mapping[str, Any]) -> str:
    text = json.dumps(request, sort_keys=True, separators=(",", ":"), default=str)
    return "sha256:" + hashlib.sha256(text.encode()).hexdigest()


@dataclass(frozen=True)
class WriteRequest:
    """One write. ``id`` stands in its commit."""

    id: UUID
    #: Set when the caller sent a key.
    caller_id: Optional[UUID] = None
    key: Optional[str] = None
    #: What an earlier request with this key was about to do before it died:
    #: its commit may exist.
    planned: Optional[dict[str, Any]] = None
    #: The outcome of the earlier request, when it finished.
    finished: Optional[dict[str, Any]] = None


async def begin(
    db: Any, *, caller_id: str, key: Optional[str], digest: str
) -> WriteRequest:
    """Take the key, or find out what the request that has it did.

    Waits while that one can still be running.
    """
    if key is None:
        return WriteRequest(uuid4())
    caller = UUID(str(caller_id))
    await db.execute(
        "DELETE FROM knowledge_write_requests "
        "WHERE started_at < now() - make_interval(days => $1) "
        "AND (finished_at IS NOT NULL OR outcome IS NULL)",
        KEPT_DAYS,
    )
    began = time.monotonic()
    while time.monotonic() - began < _WAIT_SECONDS:
        row = await db.fetchrow(
            """
            INSERT INTO knowledge_write_requests
                (caller_id, idempotency_key, request_digest, request_id)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (caller_id, idempotency_key) DO NOTHING
            RETURNING request_id
            """,
            caller,
            key,
            digest,
            uuid4(),
        )
        if row is not None:
            return WriteRequest(row["request_id"], caller, key)
        row = await db.fetchrow(
            """
            SELECT request_digest, request_id, outcome, finished_at,
                   started_at < now() - $3::interval AS over, started_at
            FROM knowledge_write_requests
            WHERE caller_id = $1 AND idempotency_key = $2
            """,
            caller,
            key,
            LIFETIME,
        )
        if row is None:
            continue  # The other request was refused and gave the key back.
        if row["request_digest"] != digest:
            raise KnowledgeApiError(
                409,
                "idempotency_key_reused",
                "This idempotency key was used for another request. Use a new key "
                "for a new change",
            )
        outcome = json_object(row["outcome"])
        if row["finished_at"] is not None:
            return WriteRequest(row["request_id"], caller, key, finished=outcome)
        if row["over"]:
            taken = await db.fetchval(
                "UPDATE knowledge_write_requests SET started_at = now() "
                "WHERE caller_id = $1 AND idempotency_key = $2 AND started_at = $3 "
                "AND finished_at IS NULL RETURNING request_id",
                caller,
                key,
                row["started_at"],
            )
            if taken is not None:
                return WriteRequest(taken, caller, key, planned=outcome)
        await asyncio.sleep(_LOOK_AGAIN_SECONDS)
    raise storage_unavailable(
        "The first request with this idempotency key is still at work. Try again soon",
    )


async def note_plan(db: Any, request: WriteRequest, outcome: Mapping[str, Any]) -> None:
    """Say what the commit that follows will do."""
    if request.key is not None:
        await db.execute(
            "UPDATE knowledge_write_requests SET outcome = $2::text::jsonb "
            "WHERE request_id = $1",
            request.id,
            json.dumps(outcome),
        )


async def finish(db: Any, request: WriteRequest, outcome: Mapping[str, Any]) -> None:
    if request.key is not None:
        await db.execute(
            "UPDATE knowledge_write_requests "
            "SET outcome = $2::text::jsonb, finished_at = now() WHERE request_id = $1",
            request.id,
            json.dumps(outcome),
        )


async def give_back(db: Any, request: WriteRequest) -> None:
    """Only an unsent request can free its key. A repeat may still need the plan."""
    if request.key is not None:
        await db.execute(
            "DELETE FROM knowledge_write_requests "
            "WHERE request_id = $1 AND finished_at IS NULL AND outcome IS NULL",
            request.id,
        )
        await let_go(db, request)


async def let_go(db: Any, request: WriteRequest) -> None:
    """This request ends without knowing whether its commit landed. The next one
    with the key need not wait to find out."""
    if request.key is not None:
        await db.execute(
            "UPDATE knowledge_write_requests SET started_at = now() - $2::interval "
            "WHERE request_id = $1 AND finished_at IS NULL",
            request.id,
            LIFETIME,
        )


__all__ = [
    "LIFETIME",
    "WriteRequest",
    "begin",
    "finish",
    "give_back",
    "let_go",
    "note_plan",
    "request_digest",
]
