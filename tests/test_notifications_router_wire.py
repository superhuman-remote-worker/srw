"""Wire contract of the notification stream's gate.

``GET /api/notifications/events`` keeps a connection open per caller, so the
refusal has to come before the subscription: a caller who fails authentication
must get the gate's own status and never a queue.
"""

import asyncio
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from orchestrator.routers import notifications as notification_routes
from orchestrator.services import notification_feed as feed_module
from tests._mounted_router import mount_router

USER_ID = "00000000-0000-0000-0000-0000000000c1"


@pytest.fixture
def subscriptions(monkeypatch):
    """Record who subscribes; the queue ends the stream at once (``None``)."""
    subscribed: list[str] = []

    def _subscribe(user_id):
        subscribed.append(user_id)
        queue: asyncio.Queue = asyncio.Queue()
        queue.put_nowait(None)
        return queue

    monkeypatch.setattr(feed_module.notification_feed, "subscribe_sse", _subscribe)
    return subscribed


def _client():
    dependencies = SimpleNamespace(store=object(), notifier=object())
    return TestClient(
        mount_router(
            notification_routes.router,
            factories={
                "notification_api_dependencies_factory": lambda: dependencies,
            },
        )
    )


@pytest.mark.parametrize(
    ("status", "detail"),
    [(401, "Not authenticated"), (403, "Account pending approval")],
)
def test_a_refused_caller_gets_the_refusal_and_no_stream(
    monkeypatch, subscriptions, status, detail
):
    async def _refuse(request, store):
        raise HTTPException(status_code=status, detail=detail)

    monkeypatch.setattr(notification_routes, "require_approved_user", _refuse)

    response = _client().get("/api/notifications/events")

    assert response.status_code == status
    assert response.json() == {"detail": detail}
    assert subscriptions == []


def test_a_request_without_credentials_is_401(subscriptions):
    """The real gate, not a stand-in: no cookie, no bearer, no internal key."""
    response = _client().get("/api/notifications/events")

    assert response.status_code == 401
    assert subscriptions == []


def test_an_approved_user_streams_their_own_events(monkeypatch, subscriptions):
    async def _approve(request, store):
        return {"id": USER_ID, "is_approved": True}

    monkeypatch.setattr(notification_routes, "require_approved_user", _approve)

    response = _client().get("/api/notifications/events")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert response.text == ": open\n\n"
    assert subscriptions == [USER_ID]
