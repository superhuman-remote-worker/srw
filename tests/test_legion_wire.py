"""``GET /api/me/legion`` at the mounted boundary, and its shared fixture.

The router runs on a bare application with the production dependency shape
(``MeLegionDependencies``); the store is the in-memory one of
``tests/_legion_fakes.py``. The answer for the fixture scene is the committed
``cockpit/src/app/core/models/fixtures/legion.json``, which the Cockpit's
specs and the CLI's Go tests read as the wire contract: change it only
together with this test (regenerate with ``UPDATE_LEGION_FIXTURE=1``, and let
the fixture's diff carry the change in review).
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from unittest.mock import AsyncMock, patch
from uuid import UUID

import httpx
import pytest
from fastapi import HTTPException

from orchestrator.database.repositories.legion import LegionViewer
from orchestrator.routers import me_legion
from orchestrator.security import auth
from orchestrator.services import legion
from tests._legion_fakes import (
    CALLER,
    FIXTURE_QUERY,
    NOW,
    FakeLegionStore,
    fixture_store,
    job,
    project,
)
from tests._mounted_router import mount_router

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "cockpit/src/app/core/models/fixtures/legion.json"
UPDATE = os.environ.get("UPDATE_LEGION_FIXTURE") == "1"
P1 = "22222222-2222-4222-8222-0000000000a1"
ADMIN = {"id": CALLER, "is_admin": True, "is_approved": True}


class Gate:
    """A stand-in for ``require_approved_user`` that records its call."""

    def __init__(self, store: FakeLegionStore, user: dict | None) -> None:
        self.store = store
        self.user = user

    async def __call__(self, request, db):
        self.store.calls.append(("auth", None))
        if self.user is None:
            raise HTTPException(status_code=403, detail="synthetic refusal")
        return self.user


def application(store: FakeLegionStore, gate=None):
    def factory():
        dependencies = {
            "store": object(),
            "legion": legion.LegionDependencies(store=store, clock=lambda: NOW),
        }
        if gate is not None:
            dependencies["require_approved_user"] = gate
        return me_legion.MeLegionDependencies(**dependencies)

    return mount_router(
        me_legion.router, factories={"me_legion_dependencies_factory": factory}
    )


async def get(app, params=None, headers=None):
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://legion.test"
    ) as client:
        return await client.get("/api/me/legion", params=params, headers=headers)


@pytest.mark.asyncio
async def test_the_answer_is_the_committed_cockpit_and_cli_fixture():
    store = fixture_store()

    response = await get(application(store, Gate(store, ADMIN)), FIXTURE_QUERY)

    assert response.status_code == 200, response.text
    if UPDATE:
        FIXTURE.write_text(
            json.dumps(response.json(), indent=2, ensure_ascii=False) + "\n"
        )
    assert response.json() == json.loads(FIXTURE.read_text()), (
        "The legion's wire changed. If that is deliberate, regenerate with "
        "UPDATE_LEGION_FIXTURE=1 and update the Cockpit and the CLI with it."
    )


def test_the_fixture_exercises_every_kind_state_detail_and_colour_case():
    """What the clients build against must show every case once."""
    answer = json.loads(FIXTURE.read_text())
    units = [unit for century in answer["centuries"] for unit in century["units"]]
    officers = [c["officer"] for c in answer["centuries"] if c["officer"] is not None]

    assert {unit["kind"] for unit in units} == {"job", "automation", "session"}
    assert officers
    assert {unit["state"] for unit in units} == set(legion.WIRE_STATES)
    assert {officer["state"] for officer in officers} >= {
        "working",
        "standing_by",
        "paused",
    }
    details = {(unit["kind"], unit["detail"]) for unit in units}
    job_details = {d for _, d in legion.JOB_STATUS_STATES.values()} | {
        d for _, d in legion.PAUSED_KIND_STATES.values()
    }
    assert {("job", detail) for detail in job_details | {"workspace_held"}} <= details
    assert {
        ("automation", detail)
        for detail in {*legion.AUTOMATION_REST_DETAILS.values(), "off"}
    } <= details
    assert any(
        unit["kind"] == "automation" and unit["job_id"] is not None for unit in units
    )
    assert {
        ("session", detail)
        for detail in (
            "approval",
            "question",
            "sudo_approval",
            "parked",
            "working",
            "queued_input",
            "resting",
            "approval_expired",
        )
    } <= details
    assert {officer["detail"] for officer in officers} == {"awake", "asleep", "held"}
    workspaces = {
        unit.get("workspace") for unit in units if unit["kind"] != "automation"
    }
    assert workspaces >= {"asleep", "waking", "held", None}
    assert "releasing" in {unit.get("workspace") for unit in units}
    assert any(
        c["more"]["count"] and len(c["more"]["by_state"]) > 1
        for c in answer["centuries"]
    )
    assert any(c["owner_name"] for c in answer["centuries"])
    assert any(c["project_id"] is None for c in answer["centuries"])
    colours = [entry["color"] for entry in answer["models"].values()]
    assert any(colour["custom"] for colour in colours)
    # A preset key the admin picked: OpenAI's own default would be grey.
    assert any(
        entry["maker"] == "openai"
        and entry["color"] == {"custom": None, "default": "teal"}
        for entry in answer["models"].values()
    )
    assert any(entry["maker"] is None for entry in answer["models"].values())
    # A catalogue miss says so; every other entry is in the catalogue.
    misses = [
        model_id
        for model_id, entry in answer["models"].items()
        if entry["in_catalog"] is False
    ]
    assert misses == ["claude-opus-4-1"]
    assert all(
        entry["in_catalog"] is True
        for model_id, entry in answer["models"].items()
        if model_id not in misses
    )
    assert any(unit["model"] is None for unit in units)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "params", [None, FIXTURE_QUERY, {"project": "none"}, {"project": P1, "dots": "200"}]
)
async def test_authorization_precedes_every_store_read(params):
    store = fixture_store()

    response = await get(application(store, Gate(store, None)), params)

    assert response.status_code == 403
    assert store.read_names() == ["auth"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "params",
    [
        {"dots": "0"},
        {"dots": "201"},
        {"dots": "many"},
        {"frames": "0"},
        {"project": "Platform"},
        {"project": "None"},
        {"project": P1[:-1]},
    ],
)
async def test_query_validation_precedes_authorization(params):
    store = fixture_store()

    response = await get(application(store, Gate(store, ADMIN)), params)

    assert response.status_code == 422
    assert store.read_names() == []


@pytest.mark.asyncio
async def test_the_parameters_reach_the_read():
    store = FakeLegionStore(
        jobs=[job("j1", project=P1)], projects=[project(P1, "Platform")]
    )

    response = await get(
        application(store, Gate(store, ADMIN)),
        {"project": P1.upper(), "dots": "200", "frames": "3"},
    )

    assert response.status_code == 200
    (units_call,) = store.calls_named("units")
    assert units_call["project_ids"] == [P1]
    assert units_call["dots"] == 200
    assert response.json()["centuries"][0]["project_id"] == P1


@pytest.mark.asyncio
async def test_without_parameters_the_read_is_the_full_view():
    store = FakeLegionStore(
        jobs=[job("j1", project=P1)], projects=[project(P1, "Platform")]
    )

    response = await get(application(store, Gate(store, ADMIN)))

    assert response.status_code == 200
    assert store.calls_named("units")[0]["dots"] == legion.DOTS_DEFAULT == 13


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("headers", "all_data", "view"),
    [
        ({}, True, "all"),
        ({"X-Admin-View-As": "user"}, False, "mine"),
    ],
)
async def test_the_real_gate_narrows_an_admin_who_views_as_a_user(
    headers, all_data, view
):
    """Through the production ``require_approved_user``: the header shadows
    ``is_admin``, and the read follows the effective flag."""
    store = FakeLegionStore(
        jobs=[job("j1", project=P1)], projects=[project(P1, "Platform")]
    )
    admin = {
        "id": UUID(CALLER),
        "display_name": "Ada",
        "is_admin": True,
        "is_approved": True,
        "scopes": [],
    }

    with patch.object(auth, "get_current_user", AsyncMock(return_value=admin)):
        response = await get(application(store), headers=headers)

    assert response.status_code == 200, response.text
    assert response.json()["view"] == view
    expected = LegionViewer(user_id=CALLER, all_data=all_data, project_scope=None)
    assert store.calls_named("counts") == [expected]
    assert store.calls_named("sessions") == [expected]


@pytest.mark.asyncio
async def test_the_real_gate_refuses_an_unapproved_account_before_any_read():
    store = fixture_store()
    pending = {"id": UUID(CALLER), "is_admin": False, "is_approved": False}

    with patch.object(auth, "get_current_user", AsyncMock(return_value=pending)):
        response = await get(application(store))

    assert response.status_code == 403
    assert store.read_names() == []
