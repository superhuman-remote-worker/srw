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


@pytest.mark.asyncio
async def test_account_retirement_ends_sessions_ahead_of_their_permanent_delete():
    thread = {"id": "t1", "status": "awaiting_user"}
    store = SimpleNamespace(
        retiring_user_thread_ids=AsyncMock(side_effect=[["t1"], []]),
        get_thread=AsyncMock(return_value=thread),
        retiring_user_active_jobs=AsyncMock(return_value=[]),
    )
    end_thread_flow = AsyncMock(return_value={"status": "ended"})
    deps = ar.RetirementDependencies(
        store=store,
        forge=None,
        end_thread_flow=end_thread_flow,
        cancel_job=AsyncMock(),
        prepare_cloud_revoke=AsyncMock(),
        project_dependencies=MagicMock(),
    )

    await ar._end_work({"user_id": "u1"}, deps)

    # The End knows the permanent Delete follows, so a Session whose restore
    # Pod the cluster refused is not ended through the refusal.
    end_thread_flow.assert_awaited_once_with(
        "t1",
        thread,
        permanent=False,
        force=True,
        abandon_uploads=True,
        ahead_of_permanent_delete=True,
    )

    end_thread_flow.reset_mock()
    store.retiring_user_thread_ids = AsyncMock(side_effect=[["t1"], []])

    await ar._delete_sessions({"user_id": "u1"}, deps)

    end_thread_flow.assert_awaited_once_with(
        "t1",
        thread,
        permanent=True,
        force=True,
        leave_another_claim=True,
        abandon_uploads=True,
    )
