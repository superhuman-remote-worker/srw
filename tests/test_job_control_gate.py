"""Changing a job needs more than seeing it.

A project viewer reads the project's jobs. Cancel, pause, resume, approve,
rename, reply and the other routes that change a job or its workspace need the
job's owner, an admin, or a project member with ``editor`` or above: the role
that may create a job in the project. Before this gate those routes checked
only that the caller could see the job, so a viewer could stop, restart,
approve and steer other people's jobs.

Three layers:

* the two gates themselves (``require_job_control`` and its dual-callable
  form), against a fake store;
* which routes carry them, read from ``policy/endpoint_inventory.txt`` (the
  inventory test keeps that file equal to the handlers' source);
* a guard on the rest: a writing job route that checks visibility alone has
  to be named here with the reason.

The dual-callable routes are driven over HTTP with the real gates in
``tests/test_dual_callable_delegated_access.py``.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from orchestrator.security import access

INTERNAL_KEY = "test-internal-key"
JOB_ID = "00000000-0000-0000-0000-00000000a001"
PROJECT_ID = "00000000-0000-0000-0000-00000000b001"
OTHER_PROJECT_ID = "00000000-0000-0000-0000-00000000b002"
JOB_OWNER = "00000000-0000-0000-0000-00000000c001"
VIEWER = "00000000-0000-0000-0000-00000000c002"
EDITOR = "00000000-0000-0000-0000-00000000c003"
PROJECT_OWNER = "00000000-0000-0000-0000-00000000c004"
STRANGER = "00000000-0000-0000-0000-00000000c005"
ADMIN = "00000000-0000-0000-0000-00000000c006"
ODD_ROLE = "00000000-0000-0000-0000-00000000c007"

ROLES = {
    VIEWER: "viewer",
    EDITOR: "editor",
    PROJECT_OWNER: "owner",
    # A role the rank table does not know never clears a minimum.
    ODD_ROLE: "member",
}

REFUSAL = "Project role 'editor' or higher required to change this job"


def _store(job: dict | None = None):
    row = (
        {"id": JOB_ID, "user_id": JOB_OWNER, "project_id": PROJECT_ID}
        if job is None
        else job
    )

    async def role(project_id, user_id):
        if str(project_id) == PROJECT_ID:
            return ROLES.get(str(user_id))
        return None

    return SimpleNamespace(
        get_job=AsyncMock(
            side_effect=lambda job_id: dict(row) if job_id == JOB_ID else None
        ),
        get_user_role_in_project=AsyncMock(side_effect=role),
        record_security_event=AsyncMock(),
    )


def _request(headers: dict | None = None):
    return SimpleNamespace(
        headers=headers or {},
        method="PUT",
        url=SimpleNamespace(path=f"/api/jobs/{JOB_ID}/cancel"),
        client=None,
    )


def _as(monkeypatch, user_id: str, **extra):
    user = {
        "id": user_id,
        "is_admin": user_id == ADMIN,
        "is_approved": True,
        **extra,
    }
    monkeypatch.setattr(access, "require_approved_user", AsyncMock(return_value=user))
    return user


# =============================================================================
# require_job_control
# =============================================================================


@pytest.mark.asyncio
@pytest.mark.parametrize("user_id", [JOB_OWNER, EDITOR, PROJECT_OWNER, ADMIN])
async def test_owner_editor_project_owner_and_admin_may_change_a_job(
    monkeypatch, user_id
):
    store = _store()
    _as(monkeypatch, user_id)

    user, job = await access.require_job_control(_request(), store, JOB_ID)

    assert user["id"] == user_id
    assert job["id"] == JOB_ID
    store.record_security_event.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("user_id", [VIEWER, ODD_ROLE])
async def test_a_viewer_sees_the_job_and_may_not_change_it(monkeypatch, user_id):
    store = _store()
    _as(monkeypatch, user_id)

    # Reading stays open: the same caller passes the visibility gate.
    seen, _job = await access.require_job_access(_request(), store, JOB_ID)
    assert seen["id"] == user_id

    with pytest.raises(HTTPException) as excinfo:
        await access.require_job_control(_request(), store, JOB_ID)

    assert excinfo.value.status_code == 403
    assert excinfo.value.detail == REFUSAL
    store.record_security_event.assert_awaited_once()
    event = store.record_security_event.await_args.kwargs
    assert event["event_type"] == "access_denied"
    assert event["resource_type"] == "job"
    assert event["resource_id"] == JOB_ID
    assert event["user_id"] == user_id


@pytest.mark.asyncio
async def test_a_stranger_gets_the_visibility_answer_not_the_role_answer(monkeypatch):
    """Whoever cannot see the job learns nothing about its project's roles."""
    store = _store()
    _as(monkeypatch, STRANGER)

    with pytest.raises(HTTPException) as excinfo:
        await access.require_job_control(_request(), store, JOB_ID)

    assert excinfo.value.status_code == 403
    assert excinfo.value.detail == "Not authorized to access this job"


@pytest.mark.asyncio
async def test_an_unknown_job_is_404(monkeypatch):
    store = _store()
    _as(monkeypatch, EDITOR)

    with pytest.raises(HTTPException) as excinfo:
        await access.require_job_control(_request(), store, "no-such-job")

    assert excinfo.value.status_code == 404


@pytest.mark.asyncio
async def test_a_job_without_a_project_is_its_owners_and_an_admins(monkeypatch):
    store = _store({"id": JOB_ID, "user_id": JOB_OWNER, "project_id": None})

    _as(monkeypatch, JOB_OWNER)
    await access.require_job_control(_request(), store, JOB_ID)
    _as(monkeypatch, ADMIN)
    await access.require_job_control(_request(), store, JOB_ID)

    _as(monkeypatch, EDITOR)
    with pytest.raises(HTTPException) as excinfo:
        await access.require_job_control(_request(), store, JOB_ID)
    assert excinfo.value.status_code == 403


@pytest.mark.asyncio
async def test_a_project_scoped_token_of_another_project_is_refused_first(
    monkeypatch,
):
    store = _store()
    _as(monkeypatch, EDITOR, scopes=[f"project:{OTHER_PROJECT_ID}"])

    with pytest.raises(HTTPException) as excinfo:
        await access.require_job_control(_request(), store, JOB_ID)

    assert excinfo.value.status_code == 403
    assert excinfo.value.detail == "Access denied by MCP token scope"
    store.get_user_role_in_project.assert_not_awaited()


@pytest.mark.asyncio
async def test_view_as_user_drops_the_admin_pass(monkeypatch):
    """An admin viewing as a user is judged as that user: no role, no control."""
    store = _store()
    _as(monkeypatch, ADMIN, is_admin=False, real_is_admin=True)

    with pytest.raises(HTTPException) as excinfo:
        await access.require_job_control(_request(), store, JOB_ID)

    assert excinfo.value.status_code == 403


# =============================================================================
# require_internal_or_job_control
# =============================================================================


@pytest.fixture
def internal_key(monkeypatch):
    monkeypatch.setattr(access, "_INTERNAL_KEY", INTERNAL_KEY)
    return INTERNAL_KEY


@pytest.mark.asyncio
async def test_the_bare_internal_key_is_the_agent_runtime(monkeypatch, internal_key):
    store = _store()
    resolver = AsyncMock(side_effect=AssertionError("no user is resolved"))
    monkeypatch.setattr(access, "require_approved_user", resolver)

    user, job = await access.require_internal_or_job_control(
        _request({"X-Internal-Key": internal_key}), store, JOB_ID
    )

    assert user is None
    assert job["id"] == JOB_ID


@pytest.mark.asyncio
async def test_a_bare_internal_call_for_an_unknown_job_is_404(internal_key):
    with pytest.raises(HTTPException) as excinfo:
        await access.require_internal_or_job_control(
            _request({"X-Internal-Key": internal_key}), _store(), "no-such-job"
        )
    assert excinfo.value.status_code == 404


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("user_id", "allowed"),
    [
        (JOB_OWNER, True),
        (EDITOR, True),
        (PROJECT_OWNER, True),
        (ADMIN, True),
        (VIEWER, False),
        (STRANGER, False),
    ],
)
async def test_a_delegated_call_is_judged_as_the_user_it_names(
    monkeypatch, internal_key, user_id, allowed
):
    """MCP, session and officer tool calls send the key with X-MCP-User-Id."""
    store = _store()
    _as(monkeypatch, user_id)
    request = _request({"X-Internal-Key": internal_key, "X-MCP-User-Id": user_id})

    if allowed:
        user, job = await access.require_internal_or_job_control(request, store, JOB_ID)
        # The handler keeps its internal-actor semantics.
        assert user is None
        assert job["id"] == JOB_ID
        return
    with pytest.raises(HTTPException) as excinfo:
        await access.require_internal_or_job_control(request, store, JOB_ID)
    assert excinfo.value.status_code == 403


@pytest.mark.asyncio
@pytest.mark.parametrize(("user_id", "allowed"), [(EDITOR, True), (VIEWER, False)])
async def test_a_signed_in_user_without_the_key_runs_the_same_gate(
    monkeypatch, internal_key, user_id, allowed
):
    store = _store()
    _as(monkeypatch, user_id)

    if allowed:
        user, _job = await access.require_internal_or_job_control(
            _request(), store, JOB_ID
        )
        assert user["id"] == user_id
        return
    with pytest.raises(HTTPException) as excinfo:
        await access.require_internal_or_job_control(_request(), store, JOB_ID)
    assert excinfo.value.detail == REFUSAL


def test_the_role_that_changes_a_job_is_the_role_that_creates_one():
    """``admit_job_request`` asks for the same role by name."""
    source = Path(access.__file__).parents[1] / "routers" / "job_lifecycle.py"
    assert f'min_role="{access.JOB_CONTROL_MIN_ROLE}"' in source.read_text("utf-8")


# =============================================================================
# The IDE of a job
# =============================================================================
#
# The IDE proxy (HTTP and WebSocket) and the SSH gateway ask
# ``user_can_access_ide_entity``. A job's IDE edits its workspace (on a
# running VM job the live one), so it asks what changing the job asks.


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("user_id", "allowed"),
    [
        (JOB_OWNER, True),
        (EDITOR, True),
        (PROJECT_OWNER, True),
        (ADMIN, True),
        (VIEWER, False),
        (ODD_ROLE, False),
        (STRANGER, False),
    ],
)
async def test_a_jobs_ide_is_for_who_may_change_the_job(user_id, allowed):
    user = {"id": user_id, "is_admin": user_id == ADMIN, "is_approved": True}

    assert await access.user_can_access_ide_entity(user, _store(), JOB_ID) is allowed


@pytest.mark.asyncio
async def test_a_project_scoped_token_of_another_project_gets_no_ide():
    user = {
        "id": EDITOR,
        "is_admin": False,
        "scopes": [f"project:{OTHER_PROJECT_ID}"],
    }

    assert await access.user_can_access_ide_entity(user, _store(), JOB_ID) is False


@pytest.mark.asyncio
async def test_a_sessions_ide_stays_its_owners():
    thread_id = "00000000-0000-0000-0000-00000000d001"
    store = _store()
    store.get_thread = AsyncMock(
        side_effect=lambda tid: {"id": tid, "user_id": VIEWER}
        if tid == thread_id
        else None
    )

    owner = {"id": VIEWER, "is_admin": False}
    other = {"id": EDITOR, "is_admin": False}
    assert await access.user_can_access_ide_entity(owner, store, thread_id) is True
    assert await access.user_can_access_ide_entity(other, store, thread_id) is False


# =============================================================================
# Which routes carry the gate
# =============================================================================# =============================================================================
# Which routes carry the gate
# =============================================================================

INVENTORY = Path(__file__).resolve().parents[1] / "policy" / "endpoint_inventory.txt"

#: Routes that change a job or its workspace: the job's owner, an admin, or a
#: project editor.
CONTROL_ROUTES = {
    ("PATCH", "/api/jobs/{job_id}"): "require_job_control",
    ("PUT", "/api/jobs/{job_id}/cancel"): "require_internal_or_job_control",
    ("PUT", "/api/jobs/{job_id}/pause"): "require_internal_or_job_control",
    ("POST", "/api/jobs/{job_id}/resume"): "require_internal_or_job_control",
    ("POST", "/api/jobs/{job_id}/approve"): "require_internal_or_job_control",
    (
        "POST",
        "/api/jobs/{job_id}/messages/{thread_id}/reply",
    ): "require_job_control",
    ("POST", "/api/jobs/{job_id}/workspace-recovery/retry"): "require_job_control",
    ("POST", "/api/jobs/{job_id}/upgrade-to-vm"): "require_job_control",
    ("POST", "/api/vms"): "require_job_control",
    ("DELETE", "/api/jobs/{job_id}/snapshot"): "require_job_control",
    ("PUT", "/api/jobs/{job_id}/snapshot/pin"): "require_job_control",
    ("POST", "/api/jobs/{job_id}/promote"): "require_job_control",
    # Owner 12-02: a viewer makes no change that could reach the agent or
    # another member's things. The IDE edits the job's workspace; the re-sync
    # overwrites the owner's cloud folder and re-creates its share.
    ("POST", "/api/jobs/{job_id}/ide"): "require_job_control",
    ("DELETE", "/api/jobs/{job_id}/ide"): "require_job_control",
    ("POST", "/api/jobs/{job_id}/export-to-shared-folder"): "require_job_control",
}

#: Writing job routes that check visibility at the route, each with the reason.
#: A new one has to be added here on purpose, or put behind the control gate.
VISIBILITY_ONLY_WRITES = {
    ("DELETE", "/api/jobs/{job_id}"): (
        "stricter rule in the service: the job's owner, a project owner or an admin"
    ),
    ("DELETE", "/api/vms/{job_id}"): (
        "stricter rule in the handler: the job's owner, a project owner or an admin"
    ),
    ("POST", "/api/jobs/{job_id}/accept"): (
        "role rule in the service: job_diff_review.DIFF_REVIEWER_ROLES"
    ),
    ("POST", "/api/jobs/{job_id}/reject"): (
        "role rule in the service: job_diff_review.DIFF_REVIEWER_ROLES"
    ),
    ("POST", "/api/jobs/{job_id}/ensure-workspace-access"): (
        "grants the caller read access to the job's repository: a reader's route"
    ),
    ("POST", "/api/jobs/{job_id}/review-session"): (
        "the caller's own read-only session on the delivered work; it changes "
        "nothing shared (owner 12-02: viewers keep it)"
    ),
}


def _inventory() -> dict[tuple[str, str], str]:
    rows = {}
    for line in INVENTORY.read_text("utf-8").splitlines():
        parts = line.split()
        if len(parts) < 4 or parts[0] not in {"GET", "POST", "PUT", "PATCH", "DELETE"}:
            continue
        rows[(parts[0], parts[1])] = parts[3]
    return rows


@pytest.mark.parametrize("route", sorted(CONTROL_ROUTES))
def test_a_route_that_changes_a_job_carries_the_control_gate(route):
    assert _inventory()[route] == f"gated:{CONTROL_ROUTES[route]}"


def test_no_other_writing_job_route_checks_visibility_alone():
    visibility = {"gated:require_job_access", "gated:require_internal_or_job_access"}
    found = {
        route
        for route, gate in _inventory().items()
        if route[0] != "GET"
        and route[1].startswith(("/api/jobs/", "/api/vms"))
        and gate in visibility
    }
    assert found == set(VISIBILITY_ONLY_WRITES)
