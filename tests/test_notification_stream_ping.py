"""The notification stream says it is alive in a frame JavaScript can see.

An ``EventSource`` never shows a ``:`` comment to the page, so a stream that
died without a close looked the same as a quiet one.
"""

import asyncio
from types import SimpleNamespace

import pytest

from orchestrator.services import notification_api


@pytest.mark.asyncio
async def test_idle_stream_sends_a_typed_ping(monkeypatch):
    monkeypatch.setattr(notification_api, "SSE_PING_INTERVAL_SECONDS", 0.01)
    response = await notification_api.notification_sse_events(
        SimpleNamespace(), user_id="user-ping"
    )
    frames = response.body_iterator
    try:
        assert await asyncio.wait_for(anext(frames), 5) == ": open\n\n"
        assert await asyncio.wait_for(anext(frames), 5) == "event: ping\ndata: {}\n\n"
    finally:
        await frames.aclose()
