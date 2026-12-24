"""Who may read the archived model requests of a job and of a session.

A session's calls are filed under ``job_id = thread_id``. The two read routes
asked for a job of that id and answered 404 to everyone, the session's owner
and admins included.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient

from orchestrator.routers import job_audit, job_diagnostics
from orchestrator.services.job_diagnostics import (
    JobDiagnosticsDependencies as DiagnosticsOperations,
)
from tests._mounted_router import mount_router

JOB_ID = "11111111-1111-4111-8111-111111111111"
THREAD_ID = "22222222-2222-4222-8222-222222222222"
OWNER = "33333333-3333-4333-8333-333333333333"
STRANGER = "44444444-4444-4444-8444-444444444444"


def _user(user_id: str = OWNER, **extra):
    return {"id": user_id, "is_admin": False, "is_approved": True, **extra}


def _pat(*scopes: str):
    return _user(auth_method="pat", scopes=list(scopes))


def _get(user: dict, work_id: str, route: str):
    """Ask ``route`` ("list" or "one") for the requests of ``work_id``."""
    store = SimpleNamespace(
        get_job=AsyncMock(
            side_effect=lambda value: (
                {"id": JOB_ID, "user_id": OWNER, "project_id": None}
                if value == JOB_ID
                else None
            )
        ),
        get_thread=AsyncMock(
            side_effect=lambda value: (
                {"id": THREAD_ID, "user_id": OWNER} if value == THREAD_ID else None
            )
        ),
        record_security_event=AsyncMock(),
    )
    reader = SimpleNamespace(
        is_available=True,
        list_llm_requests=AsyncMock(return_value={"entries": [], "total": 0}),
        get_request=AsyncMock(return_value={"id": 7, "job_id": work_id}),
    )
    if route == "list":
        deps = job_diagnostics.JobDiagnosticsDependencies(
            store=store,
            operations=DiagnosticsOperations(
                workspace=SimpleNamespace(),
                snapshots=SimpleNamespace(),
                audit_reader=reader,
                prepare_pinned_job_mutation_target=AsyncMock(),
            ),
        )
        app = mount_router(
            job_diagnostics.router,
            factories={"job_diagnostics_dependencies_factory": lambda: deps},
        )
        path = f"/api/jobs/{work_id}/llm-requests"
    else:
        deps = job_audit.JobAuditDependencies(
            store=store, audit_reader=reader, require_admin=AsyncMock()
        )
        app = mount_router(
            job_audit.router,
            factories={"job_audit_dependencies_factory": lambda: deps},
        )
        path = "/api/requests/7"
    with patch(
        "orchestrator.security.access.require_approved_user",
        AsyncMock(return_value=user),
    ):
        return TestClient(app).get(path)


@pytest.mark.parametrize("route", ["list", "one"])
class TestSessionRequests:
    @pytest.mark.parametrize(
        "user",
        [
            _user(),
            _user(STRANGER, is_admin=True),
            _pat("jobs:read", "chat:read"),
            _pat("admin"),
        ],
        ids=["owner", "admin", "token-with-both-scopes", "admin-token"],
    )
    def test_its_owner_and_an_admin_read_them(self, route, user):
        assert _get(user, THREAD_ID, route).status_code == 200

    def test_nobody_else_does(self, route):
        assert _get(_user(STRANGER), THREAD_ID, route).status_code == 403

    def test_a_token_for_jobs_only_does_not(self, route):
        response = _get(_pat("jobs:read"), THREAD_ID, route)
        assert response.status_code == 403
        assert "chat:read" in response.json()["detail"]

    def test_a_token_bound_to_a_project_does_not(self, route):
        user = _user(auth_method="mcp", scopes=[f"project:{JOB_ID}"])
        assert _get(user, THREAD_ID, route).status_code == 403


@pytest.mark.parametrize("route", ["list", "one"])
class TestJobRequests:
    def test_a_job_needs_no_session_scope(self, route):
        assert _get(_pat("jobs:read"), JOB_ID, route).status_code == 200

    def test_a_stranger_is_refused(self, route):
        assert _get(_user(STRANGER), JOB_ID, route).status_code == 403

    def test_an_id_that_is_neither_is_not_found(self, route):
        unknown = "55555555-5555-4555-8555-555555555555"
        response = _get(_user(is_admin=True), unknown, route)
        assert response.status_code == 404
        assert response.json()["detail"] == f"Job '{unknown}' not found"
