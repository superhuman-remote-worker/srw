"""Creating LangGraph's checkpoint tables when several agents start at once.

``AsyncPostgresSaver.setup()`` applies its migrations without a lock, and three
of them are ``CREATE INDEX CONCURRENTLY``. Two agent processes on a database
without the tables then deadlock or insert the same migration row, and the one
that loses fails its job. One transaction-level advisory lock, on a connection
of its own, lets one process at a time through; the next finds nothing to do.
"""

from __future__ import annotations

import asyncio

from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg import AsyncConnection

#: "SRW_CKPT" packed into int64, like the keys in orchestrator/database/lock_ids.py.
CHECKPOINT_SCHEMA_LOCK_ID = 0x5352575F434B5054
_TRY_LOCK_SQL = f"SELECT pg_try_advisory_xact_lock({CHECKPOINT_SCHEMA_LOCK_ID})"


async def ensure_checkpoint_schema(saver: AsyncPostgresSaver, url: str) -> None:
    """Run ``saver.setup()`` (idempotent) while no other process runs it."""

    async with await AsyncConnection.connect(
        url, autocommit=True, prepare_threshold=None
    ) as conn:
        while True:
            async with conn.transaction():
                # An index build waits for every snapshot older than its own, so
                # neither side of the lock may keep one. A waiter tries and lets
                # go instead of blocking in the statement; the holder's query has
                # no parameters, because psycopg sends one with parameters over
                # the extended protocol, whose portal keeps its snapshot until
                # the transaction ends.
                cur = await conn.execute(_TRY_LOCK_SQL)
                row = await cur.fetchone()
                if row is not None and row[0]:
                    await saver.setup()
                    return
            await asyncio.sleep(0.05)


__all__ = ["CHECKPOINT_SCHEMA_LOCK_ID", "ensure_checkpoint_schema"]
