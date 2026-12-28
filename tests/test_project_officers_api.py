"""``/api/projects/{id}/officers``: who may do what, and what each route
answers (officer_wake_gate_and_worker.md §2.6). The handlers are called
directly with a fake store; the rows themselves are in
``tests/test_officer_setup_real_postgres.py``."""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException

from orchestrator.routers import project_officers as mod
from orchestrator.services import officer_setup
from orchestrator.services.officer_setup import OfficerSpec

PROJECT = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
OWNER = {"id": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", "is_admin": False}
OFFICER = {"name": "assistant", "state": "Active"}


def _deps(*, member=None, owner=None, grant=True) -> mod.ProjectOfficersDependencies:
    store = MagicMock()
    store.user_can_run_unattended_operations = AsyncMock(return_value=grant)
    store.get_user = AsyncMock(return_value={"id": "u", "is_approved": True})
    store.get_user_role_in_project = AsyncMock(return_value="owner")
    return mod.ProjectOfficersDependencies(
        store=store,
        memory=MagicMock(),
        create_thread=AsyncMock(return_value={"thread_id": "session"}),
        require_project_member=member
        or AsyncMock(return_value=(OWNER, {"id": PROJECT})),
        require_project_owner=owner or AsyncMock(return_value=(OWNER, {"id": PROJECT})),
    )


@pytest.fixture
def setup(monkeypatch) -> dict[str, AsyncMock]:
    calls = {
        "list_officers": AsyncMock(return_value=[OFFICER]),
        "get_officer": AsyncMock(return_value=OFFICER),
        "apply_officer": AsyncMock(return_value=OFFICER),
        "delete_officer": AsyncMock(return_value=True),
        "hold_officer": AsyncMock(return_value={**OFFICER, "state": "Held"}),
    }
    for name, fake in calls.items():
        monkeypatch.setattr(officer_setup, name, fake)
    return calls


class TestReading:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("role", "grant", "archived", "actions"),
        [
            ("owner", True, False, {"manage", "create", "run", "talk"}),
            ("owner", False, False, {"manage", "run", "talk"}),
            ("editor", True, False, {"run", "talk"}),
            ("viewer", True, False, {"talk"}),
            ("owner", True, True, set()),
        ],
    )
    async def test_project_specific_permissions_use_effective_authority(
        self, setup, role, grant, archived, actions
    ):
        user = {**OWNER, "real_is_admin": True}
        project = {"id": PROJECT, "status": "archived" if archived else "active"}
        deps = _deps(member=AsyncMock(return_value=(user, project)), grant=grant)
        deps.store.get_user_role_in_project = AsyncMock(return_value=role)
        data = await mod.list_project_officers(
            PROJECT, MagicMock(), include_permissions=True, dependencies=deps
        )
        assert data["officers"] == [OFFICER]
        assert {k for k, v in data["permissions"].items() if v} == actions

    @pytest.mark.asyncio
    async def test_every_member_reads_the_officers(self, setup):
        deps = _deps()

        assert await mod.list_project_officers(
            PROJECT, MagicMock(), dependencies=deps
        ) == [OFFICER]
        assert (
            await mod.get_project_officer(
                PROJECT, "assistant", MagicMock(), dependencies=deps
            )
            == OFFICER
        )

        assert deps.require_project_member.await_count == 2
        deps.require_project_owner.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_someone_outside_the_project_reads_nothing(self, setup):
        deps = _deps(member=AsyncMock(side_effect=HTTPException(404, "Not found")))

        with pytest.raises(HTTPException) as refused:
            await mod.list_project_officers(PROJECT, MagicMock(), dependencies=deps)

        assert refused.value.status_code == 404
        setup["list_officers"].assert_not_awaited()

    @pytest.mark.asyncio
    async def test_an_officer_that_is_not_there_is_404(self, setup):
        setup["get_officer"].return_value = None

        with pytest.raises(HTTPException) as missing:
            await mod.get_project_officer(
                PROJECT, "nobody", MagicMock(), dependencies=_deps()
            )

        assert missing.value.status_code == 404


class TestSettingUp:
    @pytest.mark.asyncio
    async def test_the_owner_with_the_grant_sets_an_officer_up(self, setup):
        deps = _deps()
        spec = OfficerSpec()

        answer = await mod.put_project_officer(
            PROJECT, "assistant", spec, MagicMock(), dependencies=deps
        )

        assert answer == OFFICER
        # An archived project takes no new standing work.
        assert deps.require_project_owner.await_args.kwargs == {"allow_archived": False}
        deps.store.user_can_run_unattended_operations.assert_awaited_once_with(
            OWNER, PROJECT
        )
        assert setup["apply_officer"].await_args.kwargs == {
            "project_id": PROJECT,
            "name": "assistant",
            "spec": spec,
            "caller": OWNER,
            "create_only": False,
            "provisioning": None,
        }

    @pytest.mark.asyncio
    async def test_create_only_setup(self, setup):
        request = MagicMock(headers={"if-none-match": "*"})
        await mod.put_project_officer(
            PROJECT, "assistant", OfficerSpec(), request, dependencies=_deps()
        )
        assert setup["apply_officer"].await_args.kwargs["create_only"] is True

    @pytest.mark.asyncio
    async def test_without_the_unattended_grant_nothing_is_set_up(self, setup):
        deps = _deps(grant=False)

        with pytest.raises(HTTPException) as refused:
            await mod.put_project_officer(
                PROJECT, "assistant", OfficerSpec(), MagicMock(), dependencies=deps
            )

        assert refused.value.status_code == 403
        assert "unattended_operations" in refused.value.detail
        setup["apply_officer"].assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "route",
        ["put", "delete", "hold", "release"],
    )
    async def test_a_member_who_is_not_the_owner_changes_nothing(self, setup, route):
        deps = _deps(owner=AsyncMock(side_effect=HTTPException(403, "Owner only")))
        calls: dict[str, Any] = {
            "put": lambda: mod.put_project_officer(
                PROJECT, "assistant", OfficerSpec(), MagicMock(), dependencies=deps
            ),
            "delete": lambda: mod.delete_project_officer(
                PROJECT, "assistant", MagicMock(), dependencies=deps
            ),
            "hold": lambda: mod.hold_project_officer(
                PROJECT, "assistant", MagicMock(), dependencies=deps
            ),
            "release": lambda: mod.release_project_officer(
                PROJECT, "assistant", MagicMock(), dependencies=deps
            ),
        }

        with pytest.raises(HTTPException) as refused:
            await calls[route]()

        assert refused.value.status_code == 403
        for fake in ("apply_officer", "delete_officer", "hold_officer"):
            setup[fake].assert_not_awaited()

    def test_a_body_with_an_unknown_key_is_refused(self):
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            OfficerSpec(state="Active", gate={})
        with pytest.raises(ValidationError):
            OfficerSpec(worker={"expert": "x", "unknown": "review"})
        with pytest.raises(ValidationError):
            OfficerSpec(state="Sleeping")


class TestHoldReleaseAndRemoval:
    @pytest.mark.asyncio
    async def test_hold_and_release_set_both_halves(self, setup):
        deps = _deps()

        held = await mod.hold_project_officer(
            PROJECT, "assistant", MagicMock(), dependencies=deps
        )
        await mod.release_project_officer(
            PROJECT, "assistant", MagicMock(), dependencies=deps
        )

        assert held["state"] == "Held"
        assert [call.kwargs for call in setup["hold_officer"].await_args_list] == [
            {"held": True},
            {"held": False},
        ]
        # An archived project's officer can still be held, not released.
        assert [call.kwargs for call in deps.require_project_owner.await_args_list] == [
            {"allow_archived": True},
            {"allow_archived": False},
        ]

    @pytest.mark.asyncio
    async def test_removing_answers_204_and_a_missing_officer_404(self, setup):
        response = await mod.delete_project_officer(
            PROJECT, "assistant", MagicMock(), dependencies=_deps()
        )
        assert response.status_code == 204

        setup["delete_officer"].return_value = False
        setup["hold_officer"].return_value = None
        for call in (
            mod.delete_project_officer,
            mod.hold_project_officer,
            mod.release_project_officer,
        ):
            with pytest.raises(HTTPException) as missing:
                await call(PROJECT, "nobody", MagicMock(), dependencies=_deps())
            assert missing.value.status_code == 404


@pytest.mark.asyncio
@pytest.mark.parametrize("selection", [{}, None])
async def test_talk_uses_member_authority_and_only_the_workers_session_settings(
    setup, selection
):
    deps = _deps(member=AsyncMock(return_value=(OWNER, {})))
    setup["get_officer"].return_value = {
        **OFFICER,
        "project_id": PROJECT,
        "worker": {
            "automation_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd",
            "expert_id": None,
            "expert": "general-worker",
            "connectors": selection,
            "network_tier": "no-internet",
            "config": {
                "workspace": {"backend": "virtual"},
                "llm": {"model": "chosen"},
                "tools": {"unsafe": True},
            },
            "prompt": "Never start unattended work in this session",
        },
    }
    request = MagicMock()
    assert await mod.talk_to_officer(
        PROJECT, "assistant", request, dependencies=deps
    ) == {"thread_id": "session"}
    deps.require_project_member.assert_awaited_once_with(
        request, deps.store, PROJECT, allow_archived=False
    )
    body = deps.create_thread.await_args.args[0]
    assert deps.create_thread.await_args.kwargs == {"user": OWNER}
    assert body.project_id == PROJECT and body.expert == "general-worker"
    assert body.network_tier == "no-internet" and body.model == "chosen"
    assert body.config_override == {"workspace": {"backend": "virtual"}}
    assert body.use_datasource_defaults is (selection is None)
    if selection is not None:
        assert body.execution.connectors == {}
    assert body._trusted_seed.metadata == {
        "officer_talk": {"automation_id": "dddddddd-dddd-4ddd-8ddd-dddddddddddd"}
    }
    assert "officer_talk" not in body.model_dump()
    assert "Never start" not in body._trusted_seed.opening_event


@pytest.mark.asyncio
@pytest.mark.parametrize(("officer", "status"), [(None, 404), (OFFICER, 409)])
async def test_talk_without_a_worker_starts_no_session(setup, officer, status):
    deps = _deps(member=AsyncMock(return_value=(OWNER, {})))
    setup["get_officer"].return_value = officer
    with pytest.raises(HTTPException) as exc:
        await mod.talk_to_officer(PROJECT, "assistant", MagicMock(), dependencies=deps)
    assert exc.value.status_code == status
    deps.create_thread.assert_not_awaited()


@pytest.mark.parametrize("held", [False, True])
def test_pending_answers_are_a_waiting_run(held):
    row = {
        "id": OWNER["id"],
        "owner_id": OWNER["id"],
        "project_id": PROJECT,
        "officer": "assistant",
        "officer_role": "worker",
        "enabled": not held,
        "officer_state": {"pending_replies": [{"job_id": "old"}]},
    }
    assert officer_setup.officer_view({"worker": row})["waiting_run"] is True
