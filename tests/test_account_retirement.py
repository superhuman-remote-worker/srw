"""Account retirement without a database (WP8, personal_memory.md §4.9).

The admin delete hands over to the retirement with the admin as requester;
the answer says retired or retiring with the step; backoff grows and caps;
the leader's sweep loop waits for shutdown instead of returning.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from orchestrator.services import account_retirement as ar
from orchestrator.services import user_administration


@pytest.mark.asyncio
async def test_the_admin_delete_is_a_retirement():
    retire = AsyncMock(return_value={"status": "retiring", "step": "forge_account"})
    deps = SimpleNamespace(retire_account=retire, store=MagicMock())
    answer = await user_administration.delete_user(
        user_id="u1", dependencies=deps, requested_by="admin-1"
    )
    assert answer == {"status": "retiring", "step": "forge_account"}
    retire.assert_awaited_once_with("u1", "admin-1")
    deps.store.delete_user.assert_not_called()


def test_the_answer_and_the_backoff():
    assert ar.view(None) == {"status": "not_retiring"}
    assert ar.view({"step": "done", "attempts": 2})["status"] == "retired"
    retiring = ar.view({"step": "user_row", "attempts": 3, "last_error": "x"})
    assert retiring == {
        "status": "retiring",
        "step": "user_row",
        "attempts": 3,
        "last_error": "x",
    }
    assert [ar.retry_seconds(n) for n in (1, 2, 3)] == [30.0, 60.0, 120.0]
    assert ar.retry_seconds(30) == ar.MAX_RETRY_SECONDS


@pytest.mark.asyncio
async def test_the_sweep_loop_waits_for_shutdown():
    store = SimpleNamespace(due_user_retirements=AsyncMock(return_value=[]))
    stop = asyncio.Event()
    task = asyncio.create_task(
        ar.account_retirement_sweep_loop(
            stop,
            dependencies=lambda: SimpleNamespace(store=store),
            interval_seconds=0.01,
        )
    )
    await asyncio.sleep(0.05)
    assert not task.done()
    stop.set()
    await asyncio.wait_for(task, 1)
    assert store.due_user_retirements.await_count >= 2
