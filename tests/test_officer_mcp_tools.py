"""The three officer tools as an MCP caller experiences them.

The client and formatter contracts are pinned elsewhere; what these tests
protect is the wiring an assistant depends on mid-task: the post read pulls
the tail of his log with it, a failed tail read never costs the whole answer,
and a tail request asks the server for the END of the log rather than paging
from turn one.
"""

import os
from unittest.mock import AsyncMock, patch

import pytest

os.environ.setdefault("MCP_TRANSPORT", "stdio")

from mcp_server import server as _mcp_server_mod  # noqa: E402

PROJECT_ID = "a572e4a0-d97a-4103-91fd-92a980d6717d"
THREAD_ID = "6ce5bc4c-b773-4027-b47f-55d5308c92bb"

POST = {
    "commissioned": True,
    "held": None,
    "officer": {
        "thread_id": THREAD_ID,
        "status": "active",
        "title": "Centurion — Better Resavio",
        "model": "gpt-5.6-sol",
    },
    "kit": {"build": {"count": 1, "in_flight": 1}},
    "next_wake_at": "2026-08-17T09:30:00+00:00",
    "pending_events": 0,
    "backlog": {"auto_pull": False},
}

TAIL = {
    "thread_id": THREAD_ID,
    "total": 590,
    "messages": [
        {
            "role": "event",
            "created_at": "2026-08-17T06:05:00+00:00",
            "content": "[SITREP] 2026-08-17 06:05 UTC — delta since 30m ago\nJobs (2)",
        },
        {
            "role": "ai",
            "created_at": "2026-08-17T06:11:00+00:00",
            "content": "",
            "tool_calls": [{"name": "list_project_jobs"}, {"name": "sleep"}],
        },
    ],
}


@pytest.mark.asyncio
async def test_the_post_tool_brings_the_tail_of_his_log_with_it():
    client = AsyncMock()
    client.get_project_officer.return_value = POST
    client.get_persistent_thread_messages.return_value = TAIL

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        text = await _mcp_server_mod.get_project_officer(PROJECT_ID)

    assert "Centurion — Better Resavio" in text
    assert "Recent log" in text
    assert "list_project_jobs" in text
    # The tail is a cursor read, never offset paging from the first turn.
    assert client.get_persistent_thread_messages.await_args.kwargs["before"]


@pytest.mark.asyncio
async def test_a_broken_tail_read_never_costs_the_whole_post():
    client = AsyncMock()
    client.get_project_officer.return_value = POST
    client.get_persistent_thread_messages.side_effect = RuntimeError("thread gone")

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        text = await _mcp_server_mod.get_project_officer(PROJECT_ID)

    assert "Officer —" in text
    assert "log unavailable" in text.lower()


@pytest.mark.asyncio
async def test_a_vacant_post_is_not_chased_for_a_log():
    client = AsyncMock()
    client.get_project_officer.return_value = {"commissioned": False, "officer": {}}

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        text = await _mcp_server_mod.get_project_officer(PROJECT_ID)

    assert "vacant" in text.lower()
    client.get_persistent_thread_messages.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_note_tool_reports_the_delivery_it_actually_got():
    client = AsyncMock()
    client.send_officer_note.return_value = {
        "delivered": "queued",
        "thread_id": THREAD_ID,
        "next_wake_at": "2026-08-17T09:30:00+00:00",
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        text = await _mcp_server_mod.send_officer_note(
            PROJECT_ID, "Cut the theme work."
        )

    client.send_officer_note.assert_awaited_once_with(PROJECT_ID, "Cut the theme work.")
    assert "queued" in text.lower()
    assert "2026-08-17T09:30" in text


@pytest.mark.asyncio
async def test_the_roster_tool_renders_the_fleet():
    client = AsyncMock()
    client.list_officers.return_value = {"officers": [], "total": 0}

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        text = await _mcp_server_mod.list_officers()

    assert "no officer" in text.lower()


@pytest.mark.asyncio
async def test_newest_first_reads_the_end_of_a_long_log_in_one_call():
    client = AsyncMock()
    client.get_persistent_thread_messages.return_value = TAIL

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        text = await _mcp_server_mod.get_persistent_thread_messages(
            THREAD_ID, limit=10, newest_first=True
        )

    kwargs = client.get_persistent_thread_messages.await_args.kwargs
    assert kwargs["before"]
    assert kwargs.get("offset", 0) == 0
    assert "newest" in text.lower()


# ---------------------------------------------------------------------------
# Lifecycle: an MCP-driven supervisor can start and stop the officer itself.
# On dev (2026-11-06) a GPT supervisor had no commission tool, created a
# "centurion" chat session instead and got a plain stateless chat.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_commission_sends_only_the_kit_fields_given():
    client = AsyncMock()
    client.commission_officer.return_value = {
        "status": "commissioned",
        "thread_id": THREAD_ID,
        "title": "Centurion — Better Resavio",
        "state_restored": True,
        "while_vacant": 2,
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        text = await _mcp_server_mod.commission_officer(
            PROJECT_ID,
            model="gpt-6.1-sol",
            slots={"build": {"count": 1}},
            auto_pull=False,
        )

    client.commission_officer.assert_awaited_once_with(
        PROJECT_ID,
        {
            "brain": {"model": "gpt-6.1-sol"},
            "slots": {"build": {"count": 1}},
            "auto_pull": False,
        },
    )
    assert "commissioned" in text.lower()
    assert "restored" in text
    assert "send_officer_note" in text


@pytest.mark.asyncio
async def test_commission_with_no_kit_keeps_the_saved_post():
    client = AsyncMock()
    client.commission_officer.return_value = {"thread_id": THREAD_ID}

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        await _mcp_server_mod.commission_officer(PROJECT_ID)

    client.commission_officer.assert_awaited_once_with(PROJECT_ID, {})


@pytest.mark.asyncio
async def test_a_decommission_warning_is_not_reported_as_done():
    client = AsyncMock()
    client.decommission_officer.return_value = {
        "status": "in_flight",
        "warning": "1 job(s) in flight on this post.",
        "in_flight_jobs": [
            {"job_id": "c0b6adb0-0000-0000-0000-000000000000", "status": "processing"}
        ],
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        text = await _mcp_server_mod.decommission_officer(PROJECT_ID)

    client.decommission_officer.assert_awaited_once_with(
        PROJECT_ID, force=False, reason=None
    )
    assert text.startswith("NOT decommissioned")
    assert "force=true" in text


@pytest.mark.asyncio
async def test_decommission_reports_the_vacant_post():
    client = AsyncMock()
    client.decommission_officer.return_value = {
        "status": "decommissioned",
        "thread_id": THREAD_ID,
        "in_flight_jobs": [],
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        text = await _mcp_server_mod.decommission_officer(PROJECT_ID, force=True)

    assert text.startswith("Officer decommissioned")


@pytest.mark.asyncio
async def test_hold_and_release_say_whether_he_was_told():
    client = AsyncMock()
    client.hold_officer.return_value = {
        "status": "held",
        "thread_id": THREAD_ID,
        "notified": True,
    }
    client.release_officer.return_value = {
        "status": "released",
        "thread_id": THREAD_ID,
        "notified": False,
    }

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        held = await _mcp_server_mod.hold_officer(PROJECT_ID, "deploy window")
        released = await _mcp_server_mod.release_officer(PROJECT_ID)

    client.hold_officer.assert_awaited_once_with(PROJECT_ID, "deploy window")
    assert "maintenance hold" in held and "He was told." in held
    assert released.startswith("Hold released") and "next wake" in released


@pytest.mark.asyncio
@pytest.mark.parametrize("config_name", ["centurion", "Centurion", "experts/centurion"])
async def test_a_centurion_session_is_an_ordinary_session(config_name):
    client = AsyncMock()
    client.create_persistent_thread.return_value = {"thread_id": THREAD_ID}

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        text = await _mcp_server_mod.create_persistent_thread(
            title="Centurion test", config_name=config_name, project_id=PROJECT_ID
        )

    client.create_persistent_thread.assert_awaited_once()
    assert (
        client.create_persistent_thread.await_args.kwargs["config_name"] == config_name
    )
    assert THREAD_ID in text


@pytest.mark.asyncio
async def test_an_officer_tool_error_names_the_project_not_a_job():
    import httpx

    request = httpx.Request("POST", "http://orchestrator.test/x")
    response = httpx.Response(
        409, request=request, json={"detail": {"code": "turn_in_flight"}}
    )
    client = AsyncMock()
    client.decommission_officer.side_effect = httpx.HTTPStatusError(
        "conflict", request=request, response=response
    )

    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        text = await _mcp_server_mod.decommission_officer(PROJECT_ID)

    assert f"failed for project {PROJECT_ID}" in text
    assert "turn_in_flight" in text


@pytest.mark.asyncio
async def test_named_officer_tools_show_both_automations_and_never_target_the_old_post():
    officer = {
        "name": "assistant",
        "state": "Held",
        "wake": {
            "automation_id": "wake-1",
            "enabled": False,
            "schedule": {"cron": "* * * * *", "timezone": "UTC"},
        },
        "worker": {"automation_id": "worker-1", "enabled": False},
        "waiting_run": True,
    }
    client = AsyncMock()
    client.list_project_officers.return_value = [officer]
    client.get_officer.return_value = client.set_officer_hold.return_value = officer
    with patch.object(_mcp_server_mod, "_get_client", return_value=client):
        for result in (
            await _mcp_server_mod.list_officers(PROJECT_ID),
            await _mcp_server_mod.get_officer(PROJECT_ID, "assistant"),
            await _mcp_server_mod.hold_officer(PROJECT_ID, name="assistant"),
            await _mcp_server_mod.release_officer(PROJECT_ID, name="assistant"),
        ):
            assert all(
                value in result
                for value in ("assistant", "Held", "wake-1", "worker-1", "queued")
            )
    client.hold_officer.assert_not_awaited()
    client.release_officer.assert_not_awaited()
    assert [
        call.kwargs["held"] for call in client.set_officer_hold.await_args_list
    ] == [True, False]
