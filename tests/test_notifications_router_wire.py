"""Wire contract of the notification routes' gates.

``GET /api/notifications/events`` keeps a connection open per caller, so the
refusal has to come before the subscription: a caller who fails authentication
must get the gate's own status and never a queue. ``POST .../act`` runs what a
button does, so an MCP token restricted to one project acts on its work only,
and which work that is comes from the stored notification, never from the body.
"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from orchestrator.routers import notifications as notification_routes
from orchestrator.services import notification_feed as feed_module
from orchestrator.services.notification_actions import (
    NotificationActionDependencies,
    register_notification_actions,
)
from orchestrator.services.notification_api import NotificationApiDependencies
from orchestrator.services.notification_catalog import category_spec, serialize_actions
from orchestrator.services.notification_service import NotificationService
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


# --------------------------------------------------------------------------- #
# POST /api/notifications/{id}/act with an MCP token restricted to one project
# --------------------------------------------------------------------------- #

TOKEN_PROJECT = "66666666-6666-4666-8666-666666666666"
OTHER_PROJECT = "77777777-7777-4777-8777-777777777777"
JOB_ID = "11111111-1111-4111-8111-111111111111"
THREAD_ID = "22222222-2222-4222-8222-222222222222"
REQUEST_ID = "33333333-3333-4333-8333-333333333333"

#: (category, action, what the user typed, the effect it must reach). Every
#: action that changes something outside the feed.
EFFECTS = [
    ("review_queue", "approve", {}, "approve_job_internal"),
    ("review_queue", "resume", {}, "resume_job_internal"),
    ("budget_exceeded", "resume", {}, "resume_job_internal"),
    ("vm_upgrade", "approve_upgrade", {}, "apply_vm_upgrade_decision"),
    ("vm_upgrade", "resume_without_vm", {}, "apply_vm_upgrade_decision"),
    ("vm_upgrade", "deny", {"reason": "no"}, "apply_vm_upgrade_decision"),
    ("sudo_request", "approve", {}, "sudo_approve"),
    ("sudo_request", "deny", {}, "sudo_deny"),
    ("session_permission", "approve", {}, "decide_permission_request"),
    ("session_permission", "deny", {}, "decide_permission_request"),
    ("agent_message", "reply", {"message": "hi"}, "route_inbound_reply"),
    ("officer_question", "reply", {"message": "hi"}, "deliver_officer_note"),
]


def _sign_in(monkeypatch):
    """An ordinary browser sign-in of the notifications' recipient."""

    async def _approve(_request, _db):
        return {"id": USER_ID, "is_approved": True}

    monkeypatch.setattr(notification_routes, "require_approved_user", _approve)


class _ActFixture:
    """The real token resolver, notification service and action handlers; the
    operations behind the buttons are recorded, not run."""

    @pytest.fixture
    def act(self):
        def _act(
            category,
            action,
            typed,
            *,
            project_id,
            scope="user",
            sudo_for="job",
            stored=None,
            sudo_requests=None,
        ):
            done: list[str] = []
            self.calls = calls = []

            def _effect(name, answer):
                async def _run(*args, **kwargs):
                    done.append(name)
                    calls.append((args, kwargs))
                    return answer

                return _run

            store = AsyncMock()
            store.get_auth_token_by_hash.return_value = {
                "id": "t1",
                "kind": "mcp",
                "user_id": USER_ID,
                "scope": scope,
            }
            store.get_user.return_value = {"id": USER_ID, "is_approved": True}
            store.get_user_role_in_project.return_value = "owner"
            store.get_officer_thread_for_project.return_value = {"id": THREAD_ID}
            store.get_job.return_value = {"id": JOB_ID, "project_id": project_id}
            store.get_thread.return_value = {"id": THREAD_ID, "project_id": project_id}
            store.list_thread_mounts.return_value = []
            row = {
                "id": "n-1",
                "recipient_kind": "user",
                "recipient_id": USER_ID,
                "category": category,
                "severity": "normal",
                "subject": "s",
                "actions": serialize_actions(
                    category_spec(category),
                    {
                        "job_id": JOB_ID,
                        "thread_id": THREAD_ID,
                        "request_id": REQUEST_ID,
                        "project_id": project_id,
                    }
                    if stored is None
                    else stored,
                ),
            }
            store.get_notification.return_value = row
            store.stamp_notification_interacted.return_value = row
            store.resolve_notification.return_value = row

            notifier = NotificationService.__new__(NotificationService)
            notifier._db = store
            notifier._broadcast_update = MagicMock()
            notifier.resolve_source = AsyncMock()
            requests = sudo_requests or {
                REQUEST_ID: {
                    "id": REQUEST_ID,
                    "request_type": "sudo",
                    "job_id": JOB_ID if sudo_for == "job" else None,
                    "thread_id": THREAD_ID if sudo_for == "thread" else None,
                }
            }
            register_notification_actions(
                dependencies=NotificationActionDependencies(
                    store=store,
                    notifier=notifier,
                    sudo_gate=SimpleNamespace(
                        _get_request=AsyncMock(side_effect=requests.get),
                        approve_request=_effect("sudo_approve", {"status": "ok"}),
                        deny_request=_effect("sudo_deny", {"status": "ok"}),
                    ),
                    kick_officer_event_drain=MagicMock(),
                    deliver_officer_note=_effect("deliver_officer_note", "queued"),
                    route_inbound_reply=_effect("route_inbound_reply", ("guide", 1)),
                    resolve_job_notifications=AsyncMock(),
                    resume_job_internal=_effect("resume_job_internal", {}),
                    approve_job_internal=_effect("approve_job_internal", {}),
                    apply_vm_upgrade_decision=_effect("apply_vm_upgrade_decision", {}),
                    decide_permission_request=_effect("decide_permission_request", {}),
                    job_resume_request=SimpleNamespace,
                    job_approve_request=SimpleNamespace,
                )
            )
            client = TestClient(
                mount_router(
                    notification_routes.router,
                    factories={
                        "notification_api_dependencies_factory": lambda: (
                            NotificationApiDependencies(store=store, notifier=notifier)
                        ),
                    },
                )
            )
            response = client.post(
                "/api/notifications/n-1/act",
                json={"action_type": action, "params": typed},
                headers={"Authorization": "Bearer srw_token"},
            )
            return response, done, store

        return _act


class TestActWithAProjectToken(_ActFixture):
    @pytest.mark.parametrize("project_id", [OTHER_PROJECT, None])
    @pytest.mark.parametrize(("category", "action", "typed", "effect"), EFFECTS)
    def test_work_outside_its_project_is_refused(
        self, act, category, action, typed, effect, project_id
    ):
        response, done, store = act(
            category,
            action,
            typed,
            project_id=project_id,
            scope=f"project:{TOKEN_PROJECT}",
        )
        assert done == []
        assert response.status_code == 403, response.text
        assert response.json()["detail"] == "Access denied by MCP token scope"
        store.stamp_notification_interacted.assert_not_awaited()
        event = store.record_security_event.await_args.kwargs
        assert (event["resource_type"], event["resource_id"]) == ("notification", "n-1")

    @pytest.mark.parametrize(
        ("scope", "project_id"),
        [(f"project:{TOKEN_PROJECT}", TOKEN_PROJECT), ("user", OTHER_PROJECT)],
        ids=["its own project", "user token"],
    )
    @pytest.mark.parametrize(("category", "action", "typed", "effect"), EFFECTS)
    def test_work_it_may_reach_goes_on(
        self, act, category, action, typed, effect, scope, project_id
    ):
        response, done, _store = act(
            category, action, typed, project_id=project_id, scope=scope
        )
        assert response.status_code == 200, response.text
        assert done == [effect]

    @pytest.mark.parametrize(
        ("project_id", "status"), [(TOKEN_PROJECT, 200), (OTHER_PROJECT, 403)]
    )
    def test_a_sudo_request_of_a_session_follows_the_session(
        self, act, project_id, status
    ):
        response, _done, _store = act(
            "sudo_request",
            "approve",
            {},
            project_id=project_id,
            scope=f"project:{TOKEN_PROJECT}",
            sudo_for="thread",
        )
        assert response.status_code == status, response.text


OTHER_JOB = "44444444-4444-4444-8444-444444444444"
OTHER_THREAD = "55555555-5555-4555-8555-555555555555"
OTHER_REQUEST = "99999999-9999-4999-8999-999999999999"

#: Every action whose handler needs an id, with the ids its row can lack.
ID_ACTIONS = [
    ("review_queue", "approve", {}, {}),
    ("review_queue", "resume", {}, {}),
    ("budget_exceeded", "resume", {}, {}),
    ("vm_upgrade", "approve_upgrade", {}, {"job_id": JOB_ID}),
    ("vm_upgrade", "resume_without_vm", {}, {"job_id": JOB_ID}),
    ("vm_upgrade", "deny", {"reason": "no"}, {"job_id": JOB_ID}),
    ("sudo_request", "approve", {}, {"job_id": JOB_ID}),
    ("sudo_request", "deny", {}, {"job_id": JOB_ID}),
    ("officer_question", "reply", {"message": "hi"}, {"thread_id": THREAD_ID}),
]


@pytest.mark.parametrize("signed_in", [True, False], ids=["browser", "user token"])
class TestActTakesItsIdsFromTheRow(_ActFixture):
    """The body carries what the person typed. An id in it is not one: the
    recipient of a notification must not reach other people's work through it."""

    @pytest.fixture(autouse=True)
    def _caller(self, signed_in, monkeypatch):
        if signed_in:
            _sign_in(monkeypatch)

    @pytest.mark.parametrize(("category", "action", "typed", "stored"), ID_ACTIONS)
    def test_an_id_the_row_lacks_is_not_taken_from_the_body(
        self, act, category, action, typed, stored
    ):
        response, done, store = act(
            category,
            action,
            {
                **typed,
                "job_id": OTHER_JOB,
                "thread_id": OTHER_THREAD,
                "request_id": OTHER_REQUEST,
                "project_id": OTHER_PROJECT,
            },
            project_id=TOKEN_PROJECT,
            stored=stored,
            sudo_requests={
                OTHER_REQUEST: {
                    "id": OTHER_REQUEST,
                    "request_type": "vm_upgrade",
                    "job_id": OTHER_JOB,
                    "thread_id": None,
                }
            },
        )
        assert done == []
        assert response.status_code in (404, 409), response.text
        store.stamp_notification_interacted.assert_not_awaited()

    @pytest.mark.parametrize(
        ("category", "action", "typed"),
        [
            ("session_permission", "approve", {}),
            ("session_permission", "deny", {}),
            ("agent_message", "reply", {"message": "hi"}),
        ],
    )
    def test_the_operation_never_sees_an_id_of_the_body(
        self, act, category, action, typed
    ):
        act(
            category,
            action,
            {
                **typed,
                "job_id": OTHER_JOB,
                "thread_id": OTHER_THREAD,
                "request_id": OTHER_REQUEST,
            },
            project_id=TOKEN_PROJECT,
            stored={},
        )
        for foreign in (OTHER_JOB, OTHER_THREAD, OTHER_REQUEST):
            assert foreign not in repr(self.calls)

    @pytest.mark.parametrize(
        ("category", "action"),
        [("incident", "open"), ("session_wake", "open_session")],
    )
    def test_a_link_names_the_row_not_the_body(self, act, category, action):
        response, _done, _store = act(
            category,
            action,
            {"job_id": OTHER_JOB, "thread_id": OTHER_THREAD},
            project_id=TOKEN_PROJECT,
            stored={},
        )
        assert OTHER_JOB not in response.text
        assert OTHER_THREAD not in response.text

    @pytest.mark.parametrize(
        ("category", "action", "typed"),
        [row[:3] for row in EFFECTS if row[0] in ("vm_upgrade", "sudo_request")],
    )
    @pytest.mark.parametrize(
        "owner",
        [
            {"job_id": OTHER_JOB, "thread_id": None},
            {"job_id": None, "thread_id": OTHER_THREAD},
        ],
        ids=["another job", "another session"],
    )
    def test_a_request_of_other_work_is_not_decided(
        self, act, category, action, typed, owner
    ):
        response, done, _store = act(
            category,
            action,
            typed,
            project_id=TOKEN_PROJECT,
            sudo_requests={
                REQUEST_ID: {"id": REQUEST_ID, "request_type": "sudo", **owner}
            },
        )
        assert done == []
        assert response.status_code == 404, response.text

    def test_what_the_person_typed_arrives(self, act):
        response, _done, _store = act(
            "sudo_request", "deny", {"reason": "not now"}, project_id=TOKEN_PROJECT
        )
        assert response.status_code == 200, response.text
        ((args, kwargs),) = self.calls
        assert (args, kwargs["reason"]) == ((REQUEST_ID,), "not now")
