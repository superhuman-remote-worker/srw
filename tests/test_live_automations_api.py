"""Live automations through the automations router (live_session_jobs.md §4.4).

The handlers are called directly with a fake store, as the other automation
boundary suites do. A live automation fires on an incoming session on its
primary connector (an alias in ``job_shape.execution.connectors`` that
resolves to a live connector), has no schedule, cannot be run now, and at
most one enabled live automation listens on one connector: a pre-check plus
the ``uq_automations_live_primary`` backstop, both a 409 naming the holder.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from orchestrator.routers import automations as mod
from orchestrator.services import connector_refs

OWNER_ID = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
AUTOMATION_ID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
HOLDER_ID = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
LINE_ID = "11111111-1111-4111-8111-111111111111"
OTHER_LINE_ID = "22222222-2222-4222-8222-222222222222"
GENERIC_ID = "33333333-3333-4333-8333-333333333333"

LINE_REF = {"ref": {"name": "reception"}}
OTHER_REF = {"ref": {"name": "night-line"}}
CONNECTORS = {"telefon": LINE_REF, "notes": {"ref": {"name": "notes"}}}
WORKSPACE = {"template": {"ref": {"name": "build-env"}}}

PROJECT_ID = "44444444-4444-4444-8444-444444444444"
OTHER_PROJECT_ID = "55555555-5555-4555-8555-555555555555"


def _connector(connector_id: str, type_: str, name: str, **policy) -> dict[str, Any]:
    """An owner's connector, available everywhere unless ``policy`` says less."""
    return {
        "id": connector_id,
        "type": type_,
        "name": name,
        "created_by": OWNER_ID,
        "scope_mode": "all",
        "project_ids": [],
        "policy_revision": 1,
        **policy,
    }


_DATASOURCES = {
    LINE_ID: _connector(LINE_ID, "gpt_live_sip", "reception"),
    OTHER_LINE_ID: _connector(OTHER_LINE_ID, "gpt_live_sip", "night"),
    GENERIC_ID: _connector(GENERIC_ID, "generic", "notes"),
}
_BY_REF = {"reception": LINE_ID, "night-line": OTHER_LINE_ID, "notes": GENERIC_ID}


def _store(
    *,
    holder: dict[str, Any] | None = None,
    line: dict[str, Any] | None = None,
    default_project_id: str | None = None,
) -> MagicMock:
    """``line`` is the policy of the connector ``LINE_ID``."""
    datasources = dict(_DATASOURCES)
    if line is not None:
        datasources[LINE_ID] = {**datasources[LINE_ID], **line}
    db = MagicMock()
    db.create_automation = AsyncMock(return_value={"id": AUTOMATION_ID})
    db.update_automation = AsyncMock(return_value={"id": AUTOMATION_ID})
    db.live_automation_for_connector = AsyncMock(return_value=holder)

    async def get_datasource(datasource_id):
        return datasources.get(str(datasource_id))

    async def get_datasource_policy_rows(datasource_ids):
        return [datasources[i] for i in datasource_ids if i in datasources]

    db.get_datasource = AsyncMock(side_effect=get_datasource)
    db.get_datasource_policy_rows = AsyncMock(side_effect=get_datasource_policy_rows)
    db.get_user = AsyncMock(
        return_value={
            "id": OWNER_ID,
            "is_admin": False,
            "is_approved": True,
            "default_project_id": default_project_id,
        }
    )
    db.user_is_member_of_projects = AsyncMock(return_value=True)
    db.get_project = AsyncMock(
        side_effect=lambda project_id: {"id": project_id, "name": "Hotel"}
    )
    return db


def _deps(db) -> mod.AutomationsDependencies:
    return mod.AutomationsDependencies(
        store=db,
        gitea_client=MagicMock(),
        main_cloud_router=MagicMock(),
        trigger_dispatch=MagicMock(),
        project_job=MagicMock(),
    )


def _live_row(**overrides) -> dict[str, Any]:
    row = {
        "id": AUTOMATION_ID,
        "owner_id": OWNER_ID,
        "project_id": None,
        "name": "Reception",
        "trigger_type": "live",
        "trigger_connector_id": LINE_ID,
        "job_shape": {
            "execution": {"connectors": dict(CONNECTORS)},
            "primary_connector": "telefon",
        },
        "expert": "receptionist",
        "expert_id": None,
        "enabled": False,
        "cron_expr": None,
        "timezone": "UTC",
    }
    row.update(overrides)
    return row


def _cron_row(**overrides) -> dict[str, Any]:
    row = {
        "id": AUTOMATION_ID,
        "owner_id": OWNER_ID,
        "project_id": None,
        "name": "Nightly",
        "trigger_type": "cron",
        "trigger_connector_id": None,
        "job_shape": {},
        "expert": "developer",
        "expert_id": None,
        "enabled": False,
        "cron_expr": "0 * * * *",
        "timezone": "UTC",
    }
    row.update(overrides)
    return row


@pytest.fixture
def env(monkeypatch):
    """The router's collaborators: an approved owner, an accepted expert, a
    connector resolver over the fixed refs, and a scheduler that must not be
    asked for a live automation."""
    caller = {"id": OWNER_ID, "is_admin": False}
    monkeypatch.setattr(mod, "require_approved_user", AsyncMock(return_value=caller))
    monkeypatch.setattr(
        mod,
        "validate_automation_expert_selection",
        AsyncMock(return_value="receptionist"),
    )
    monkeypatch.setattr(mod, "require_project_member", AsyncMock())
    resolved: list[tuple[Any, dict[str, Any]]] = []

    async def resolve(db, selection, *, owner_id, project_id, **_):
        resolved.append((selection, {"owner_id": owner_id, "project_id": project_id}))
        return [
            _BY_REF[entry.ref.name]
            for entry in selection.connectors.values()
            if entry.ref is not None and entry.ref.name in _BY_REF
        ]

    monkeypatch.setattr(connector_refs, "resolve_execution_connectors", resolve)
    # Its own tests run against PostgreSQL (test_live_voices_postgres.py).
    voice_check = AsyncMock(side_effect=lambda _db, shape, **_kw: dict(shape))
    monkeypatch.setattr(mod, "checked_live_shape", voice_check)
    next_run = MagicMock(side_effect=AssertionError("no schedule for a live row"))
    monkeypatch.setattr(mod, "compute_initial_next_run", next_run)
    return {"resolved": resolved, "next_run": next_run, "voice_check": voice_check}


def _row(monkeypatch, row: dict[str, Any]) -> None:
    monkeypatch.setattr(mod, "_resolve_automation_or_404", AsyncMock(return_value=row))


def _live_body(**overrides) -> mod.AutomationCreate:
    body = {
        "name": "Reception",
        "trigger_type": "live",
        "expert": "receptionist",
        "prompt": "Answer the line",
        "primary_connector": "telefon",
        "job_shape": {"execution": {"connectors": dict(CONNECTORS)}},
    }
    body.update(overrides)
    return mod.AutomationCreate(**body)


def _unique_violation(constraint: str) -> asyncpg.UniqueViolationError:
    exc = asyncpg.UniqueViolationError("duplicate key value")
    exc.constraint_name = constraint
    return exc


# =============================================================================
# Create
# =============================================================================


class TestCreateTriggerShape:
    @pytest.mark.asyncio
    async def test_a_live_automation_has_no_cron_expr(self, env):
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(), _live_body(cron_expr="0 * * * *"), dependencies=_deps(db)
            )
        assert caught.value.status_code == 422
        assert "cron_expr" in caught.value.detail
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_scheduled_automation_needs_a_cron_expr(self, env):
        db = _store()
        body = mod.AutomationCreate(name="n", expert="developer", prompt="p")
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(MagicMock(), body, dependencies=_deps(db))
        assert caught.value.status_code == 422
        assert "cron_expr" in caught.value.detail
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "trigger", [{"cron_expr": "0 * * * *"}, {"trigger_type": "manual"}]
    )
    async def test_only_a_live_automation_has_a_primary_connector(self, env, trigger):
        db = _store()
        body = mod.AutomationCreate(
            name="n",
            expert="developer",
            prompt="p",
            primary_connector="telefon",
            job_shape={"execution": {"connectors": {"telefon": LINE_REF}}},
            **trigger,
        )
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(MagicMock(), body, dependencies=_deps(db))
        assert caught.value.status_code == 422
        assert "live automation" in caught.value.detail
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_live_automation_names_its_primary_connector(self, env):
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(), _live_body(primary_connector=None), dependencies=_deps(db)
            )
        assert caught.value.status_code == 422
        assert "primary_connector" in caught.value.detail
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_the_primary_connector_is_a_key_of_the_shape(self, env):
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(),
                _live_body(primary_connector="fax"),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 422
        assert "'fax' is not a key of job_shape.execution.connectors" in (
            caught.value.detail
        )
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_shapeless_live_automation_has_no_primary_to_name(self, env):
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(), _live_body(job_shape=None), dependencies=_deps(db)
            )
        assert caught.value.status_code == 422
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_the_primary_must_be_a_live_connector(self, env):
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(),
                _live_body(primary_connector="notes"),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 422
        assert "not a live connector" in caught.value.detail
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_an_unresolvable_primary_is_refused(self, env):
        db = _store()
        shape = {"execution": {"connectors": {"telefon": {"ref": {"name": "gone"}}}}}
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(), _live_body(job_shape=shape), dependencies=_deps(db)
            )
        assert caught.value.status_code == 422
        db.create_automation.assert_not_called()


class TestCreateLive:
    @pytest.mark.asyncio
    async def test_a_live_automation_is_stored_on_its_connector(self, env):
        db = _store()
        result = await mod.create_automation(
            MagicMock(), _live_body(), dependencies=_deps(db)
        )
        assert result == {"id": AUTOMATION_ID, "memory": None}
        kwargs = db.create_automation.await_args.kwargs
        assert kwargs["trigger_type"] == "live"
        assert kwargs["trigger_connector_id"] == LINE_ID
        assert kwargs["job_shape"] == {
            "execution": {"connectors": CONNECTORS},
            "primary_connector": "telefon",
        }
        assert kwargs["cron_expr"] is None
        assert kwargs["next_run_at"] is None
        assert kwargs["owner_id"] == OWNER_ID
        # Only the primary alias is resolved, in the owner's scope.
        (selection, scope), *_ = env["resolved"]
        assert list(selection.connectors) == ["telefon"]
        assert scope == {"owner_id": OWNER_ID, "project_id": None}
        env["next_run"].assert_not_called()
        db.live_automation_for_connector.assert_awaited_once_with(
            LINE_ID, exclude_id=None
        )

    @pytest.mark.asyncio
    async def test_the_workspace_tri_state_is_kept(self, env):
        db = _store()
        await mod.create_automation(
            MagicMock(),
            _live_body(
                job_shape={
                    "execution": {"connectors": CONNECTORS},
                    "workspace": None,
                }
            ),
            dependencies=_deps(db),
        )
        shape = db.create_automation.await_args.kwargs["job_shape"]
        assert "workspace" in shape and shape["workspace"] is None

        await mod.create_automation(
            MagicMock(),
            _live_body(
                job_shape={
                    "execution": {"connectors": CONNECTORS},
                    "workspace": WORKSPACE,
                }
            ),
            dependencies=_deps(db),
        )
        assert db.create_automation.await_args.kwargs["job_shape"]["workspace"] == (
            WORKSPACE
        )

        await mod.create_automation(MagicMock(), _live_body(), dependencies=_deps(db))
        assert "workspace" not in db.create_automation.await_args.kwargs["job_shape"]

    @pytest.mark.asyncio
    async def test_a_second_enabled_live_automation_is_409_naming_the_holder(self, env):
        db = _store(holder={"id": HOLDER_ID, "name": "Front desk"})
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(), _live_body(), dependencies=_deps(db)
            )
        assert caught.value.status_code == 409
        detail = caught.value.detail
        assert detail["code"] == "live_connector_taken"
        assert detail["automation_id"] == HOLDER_ID
        assert detail["automation_name"] == "Front desk"
        assert "Front desk" in detail["message"]
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_disabled_live_automation_skips_the_pre_check(self, env):
        db = _store(holder={"id": HOLDER_ID, "name": "Front desk"})
        await mod.create_automation(
            MagicMock(), _live_body(enabled=False), dependencies=_deps(db)
        )
        db.live_automation_for_connector.assert_not_called()
        kwargs = db.create_automation.await_args.kwargs
        assert kwargs["enabled"] is False and kwargs["trigger_connector_id"] == LINE_ID

    @pytest.mark.asyncio
    async def test_the_unique_index_backstop_is_409_naming_the_holder(self, env):
        """Two saves racing past the pre-check: the partial unique index
        refuses the second, and the answer names the one that won."""
        db = _store()
        db.live_automation_for_connector = AsyncMock(
            side_effect=[None, {"id": HOLDER_ID, "name": "Front desk"}]
        )
        db.create_automation = AsyncMock(
            side_effect=_unique_violation("uq_automations_live_primary")
        )
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(), _live_body(), dependencies=_deps(db)
            )
        assert caught.value.status_code == 409
        assert caught.value.detail["code"] == "live_connector_taken"
        assert caught.value.detail["automation_id"] == HOLDER_ID
        assert isinstance(caught.value.__cause__, asyncpg.UniqueViolationError)

    @pytest.mark.asyncio
    async def test_another_unique_violation_is_not_mapped(self, env):
        db = _store()
        db.create_automation = AsyncMock(
            side_effect=_unique_violation("automations_pkey")
        )
        with pytest.raises(asyncpg.UniqueViolationError):
            await mod.create_automation(
                MagicMock(), _live_body(), dependencies=_deps(db)
            )


class TestJobShapeModel:
    def test_execution_holds_connectors_only(self):
        with pytest.raises(ValidationError, match="connectors only"):
            mod.AutomationJobShape(
                execution={"connectors": {}, "session": {"connector": "x", "id": "y"}}
            )

    def test_execution_connectors_are_validated_selections(self):
        with pytest.raises(ValidationError):
            mod.AutomationJobShape(execution={"connectors": {"telefon": {"bogus": 1}}})

    def test_the_workspace_is_a_manifest_binding_or_null(self):
        assert mod.AutomationJobShape(workspace=WORKSPACE).workspace == WORKSPACE
        assert mod.AutomationJobShape(workspace=None).workspace is None
        with pytest.raises(ValidationError, match="workspace must be null"):
            mod.AutomationJobShape(workspace={"bogus": True})

    def test_stored_keeps_workspace_only_when_sent(self):
        assert mod.AutomationJobShape().stored(None) == {}
        assert mod.AutomationJobShape(workspace=None).stored("telefon") == {
            "workspace": None,
            "primary_connector": "telefon",
        }


# =============================================================================
# Run now and resume
# =============================================================================


class TestRunNowAndResume:
    @pytest.mark.asyncio
    async def test_a_live_automation_cannot_run_now(self, env, monkeypatch):
        _row(monkeypatch, _live_row(enabled=True))
        create_job = AsyncMock()
        monkeypatch.setattr(mod, "create_job_from_automation", create_job)
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.run_now(MagicMock(), AUTOMATION_ID, dependencies=_deps(db))
        assert caught.value.status_code == 409
        create_job.assert_not_called()

    @pytest.mark.asyncio
    async def test_resume_of_a_live_automation_has_no_schedule(self, env, monkeypatch):
        _row(monkeypatch, _live_row())
        db = _store()
        result = await mod.resume_automation(
            MagicMock(), AUTOMATION_ID, dependencies=_deps(db)
        )
        assert result == {"id": AUTOMATION_ID, "memory": None}
        db.update_automation.assert_awaited_once_with(AUTOMATION_ID, enabled=True)
        db.live_automation_for_connector.assert_awaited_once_with(
            LINE_ID, exclude_id=AUTOMATION_ID
        )
        env["next_run"].assert_not_called()

    @pytest.mark.asyncio
    async def test_resume_with_another_holder_is_409(self, env, monkeypatch):
        _row(monkeypatch, _live_row())
        db = _store(holder={"id": HOLDER_ID, "name": "Front desk"})
        with pytest.raises(HTTPException) as caught:
            await mod.resume_automation(
                MagicMock(), AUTOMATION_ID, dependencies=_deps(db)
            )
        assert caught.value.status_code == 409
        assert caught.value.detail["automation_id"] == HOLDER_ID
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_resume_backstop_maps_the_unique_index(self, env, monkeypatch):
        _row(monkeypatch, _live_row())
        db = _store()
        db.live_automation_for_connector = AsyncMock(
            side_effect=[None, {"id": HOLDER_ID, "name": "Front desk"}]
        )
        db.update_automation = AsyncMock(
            side_effect=_unique_violation("uq_automations_live_primary")
        )
        with pytest.raises(HTTPException) as caught:
            await mod.resume_automation(
                MagicMock(), AUTOMATION_ID, dependencies=_deps(db)
            )
        assert caught.value.status_code == 409
        assert caught.value.detail["automation_name"] == "Front desk"

    @pytest.mark.asyncio
    async def test_resume_of_a_cron_automation_still_computes_next_run(
        self, env, monkeypatch
    ):
        _row(monkeypatch, _cron_row())
        next_run = MagicMock(return_value="next")
        monkeypatch.setattr(mod, "compute_initial_next_run", next_run)
        db = _store()
        await mod.resume_automation(MagicMock(), AUTOMATION_ID, dependencies=_deps(db))
        next_run.assert_called_once_with("0 * * * *", "UTC")
        db.update_automation.assert_awaited_once_with(
            AUTOMATION_ID, enabled=True, next_run_at="next"
        )
        db.live_automation_for_connector.assert_not_called()


# =============================================================================
# PATCH
# =============================================================================


class TestPatch:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "change",
        [
            {"cron_expr": "0 * * * *"},
            {"timezone": "Europe/Berlin"},
            {"catchup_window_seconds": 60},
        ],
    )
    async def test_a_live_automation_has_no_schedule_fields(
        self, env, monkeypatch, change
    ):
        _row(monkeypatch, _live_row())
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(**change),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 422
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("trigger", ["cron", "manual"])
    async def test_only_a_live_automation_gets_a_primary_connector(
        self, env, monkeypatch, trigger
    ):
        _row(monkeypatch, _cron_row(trigger_type=trigger))
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(primary_connector="telefon"),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 422
        assert "live automation" in caught.value.detail
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_enabling_with_another_holder_is_409(self, env, monkeypatch):
        _row(monkeypatch, _live_row())
        db = _store(holder={"id": HOLDER_ID, "name": "Front desk"})
        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(enabled=True),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 409
        assert caught.value.detail["code"] == "live_connector_taken"
        assert "Front desk" in caught.value.detail["message"]
        db.live_automation_for_connector.assert_awaited_once_with(
            LINE_ID, exclude_id=AUTOMATION_ID
        )
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_enabling_alone_computes_no_schedule(self, env, monkeypatch):
        _row(monkeypatch, _live_row())
        db = _store()
        await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(enabled=True),
            dependencies=_deps(db),
        )
        db.update_automation.assert_awaited_once_with(AUTOMATION_ID, enabled=True)
        env["next_run"].assert_not_called()

    @pytest.mark.asyncio
    async def test_pausing_a_live_automation_skips_the_holder_check(
        self, env, monkeypatch
    ):
        _row(monkeypatch, _live_row(enabled=True))
        db = _store(holder={"id": HOLDER_ID, "name": "Front desk"})
        await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(enabled=False),
            dependencies=_deps(db),
        )
        db.live_automation_for_connector.assert_not_called()
        db.update_automation.assert_awaited_once_with(AUTOMATION_ID, enabled=False)
        env["next_run"].assert_not_called()

    @pytest.mark.asyncio
    async def test_patching_the_primary_re_resolves_its_connector(
        self, env, monkeypatch
    ):
        row = _live_row(
            job_shape={
                "execution": {
                    "connectors": {"telefon": LINE_REF, "nacht": OTHER_REF},
                },
                "workspace": None,
                "primary_connector": "telefon",
            }
        )
        _row(monkeypatch, row)
        db = _store()
        await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(primary_connector="nacht"),
            dependencies=_deps(db),
        )
        args, kwargs = db.update_automation.await_args
        assert args == (AUTOMATION_ID,)
        assert kwargs["trigger_connector_id"] == OTHER_LINE_ID
        assert kwargs["job_shape"] == {
            "execution": {"connectors": {"telefon": LINE_REF, "nacht": OTHER_REF}},
            "workspace": None,
            "primary_connector": "nacht",
        }
        assert "primary_connector" not in kwargs
        env["next_run"].assert_not_called()

    @pytest.mark.asyncio
    async def test_patching_the_shape_keeps_the_stored_primary(self, env, monkeypatch):
        _row(monkeypatch, _live_row())
        db = _store()
        await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(
                job_shape={
                    "execution": {"connectors": {"telefon": LINE_REF}},
                    "workspace": WORKSPACE,
                }
            ),
            dependencies=_deps(db),
        )
        kwargs = db.update_automation.await_args.kwargs
        assert kwargs["job_shape"] == {
            "execution": {"connectors": {"telefon": LINE_REF}},
            "workspace": WORKSPACE,
            "primary_connector": "telefon",
        }
        assert kwargs["trigger_connector_id"] == LINE_ID

    @pytest.mark.asyncio
    async def test_a_shape_that_drops_the_primary_alias_is_refused(
        self, env, monkeypatch
    ):
        _row(monkeypatch, _live_row())
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(
                    job_shape={"execution": {"connectors": {"nacht": OTHER_REF}}}
                ),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 422
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_moving_an_enabled_automation_onto_a_held_line_is_409(
        self, env, monkeypatch
    ):
        _row(
            monkeypatch,
            _live_row(
                enabled=True,
                job_shape={
                    "execution": {
                        "connectors": {"telefon": LINE_REF, "nacht": OTHER_REF}
                    },
                    "primary_connector": "telefon",
                },
            ),
        )
        db = _store(holder={"id": HOLDER_ID, "name": "Night desk"})
        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(primary_connector="nacht"),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 409
        db.live_automation_for_connector.assert_awaited_once_with(
            OTHER_LINE_ID, exclude_id=AUTOMATION_ID
        )
        db.update_automation.assert_not_called()


# =============================================================================
# The line must be one the automation's jobs may use
# =============================================================================

ONLY_ANOTHER_PROJECT = {"scope_mode": "projects", "project_ids": [OTHER_PROJECT_ID]}
THIS_PROJECT_TOO = {
    "scope_mode": "projects",
    "project_ids": [OTHER_PROJECT_ID, PROJECT_ID],
}


class TestTheLineIsAvailableInTheProject:
    """Every call is admitted as a job of the automation's project, so a line
    that project cannot use would refuse every call. Saving it enabled and
    enabling it say so; a disabled automation answers no call and is not asked."""

    @staticmethod
    def _assert_names_the_line(caught) -> None:
        assert caught.value.status_code == 422
        assert "'reception'" in caught.value.detail
        assert "'Hotel'" in caught.value.detail

    @pytest.mark.asyncio
    async def test_create_refuses_a_line_of_another_project(self, env):
        db = _store(line=ONLY_ANOTHER_PROJECT)
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(), _live_body(project_id=PROJECT_ID), dependencies=_deps(db)
            )
        self._assert_names_the_line(caught)
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_disabled_automation_is_created_on_any_line(self, env):
        db = _store(line=ONLY_ANOTHER_PROJECT)
        await mod.create_automation(
            MagicMock(),
            _live_body(project_id=PROJECT_ID, enabled=False),
            dependencies=_deps(db),
        )
        db.create_automation.assert_called_once()

    @pytest.mark.asyncio
    async def test_create_takes_a_line_the_project_can_use(self, env):
        db = _store(line=THIS_PROJECT_TOO)
        await mod.create_automation(
            MagicMock(), _live_body(project_id=PROJECT_ID), dependencies=_deps(db)
        )
        db.create_automation.assert_called_once()

    @pytest.mark.asyncio
    async def test_without_a_project_the_owners_default_project_counts(self, env):
        """Its jobs run there: a job request without a project does."""
        db = _store(line=THIS_PROJECT_TOO, default_project_id=PROJECT_ID)
        await mod.create_automation(MagicMock(), _live_body(), dependencies=_deps(db))
        db.create_automation.assert_called_once()
        assert env["resolved"][0][1]["project_id"] == PROJECT_ID

        db = _store(line=ONLY_ANOTHER_PROJECT, default_project_id=PROJECT_ID)
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(), _live_body(), dependencies=_deps(db)
            )
        self._assert_names_the_line(caught)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "stored, change",
        [(True, {}), (True, {"enabled": True}), (False, {"enabled": True})],
    )
    async def test_a_patched_line_is_checked(self, env, monkeypatch, stored, change):
        _row(monkeypatch, _live_row(project_id=PROJECT_ID, enabled=stored))
        db = _store(line=ONLY_ANOTHER_PROJECT)
        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(
                    job_shape={"execution": {"connectors": {"telefon": LINE_REF}}},
                    **change,
                ),
                dependencies=_deps(db),
            )
        self._assert_names_the_line(caught)
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "stored, change",
        [
            (True, {"enabled": False}),
            (False, {"enabled": False, "name": "Desk"}),
            (False, {"name": "Desk"}),
        ],
    )
    async def test_the_editor_saves_it_disabled(self, env, monkeypatch, stored, change):
        """The Cockpit's editor sends a live automation's whole shape with
        every save, also to switch it off or to rename it."""
        _row(monkeypatch, _live_row(project_id=PROJECT_ID, enabled=stored))
        db = _store(line=ONLY_ANOTHER_PROJECT)
        await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(
                job_shape={"execution": {"connectors": {"telefon": LINE_REF}}},
                primary_connector="telefon",
                **change,
            ),
            dependencies=_deps(db),
        )
        kwargs = db.update_automation.await_args.kwargs
        assert kwargs["trigger_connector_id"] == LINE_ID
        assert {key: kwargs[key] for key in change} == change

    @pytest.mark.asyncio
    async def test_enabling_checks_the_stored_line(self, env, monkeypatch):
        """The connector's projects may have changed since the save."""
        _row(monkeypatch, _live_row(project_id=PROJECT_ID))
        db = _store(line=ONLY_ANOTHER_PROJECT)
        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(enabled=True),
                dependencies=_deps(db),
            )
        self._assert_names_the_line(caught)
        with pytest.raises(HTTPException) as caught:
            await mod.resume_automation(
                MagicMock(), AUTOMATION_ID, dependencies=_deps(db)
            )
        self._assert_names_the_line(caught)
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("change", [{"enabled": False}, {"name": "Desk"}])
    async def test_pausing_or_renaming_it_asks_nothing(self, env, monkeypatch, change):
        _row(monkeypatch, _live_row(project_id=PROJECT_ID, enabled=True))
        db = _store(line=ONLY_ANOTHER_PROJECT)
        await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(**change),
            dependencies=_deps(db),
        )
        db.update_automation.assert_awaited_once_with(AUTOMATION_ID, **change)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("policy", [{}, ONLY_ANOTHER_PROJECT])
    async def test_another_users_line_is_refused_without_its_name(self, env, policy):
        db = _store(line={"created_by": HOLDER_ID, **policy})
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(), _live_body(project_id=PROJECT_ID), dependencies=_deps(db)
            )
        assert caught.value.status_code == 403
        assert caught.value.detail == (
            "One or more selected connectors are unavailable"
        )
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_an_owner_who_left_the_project_is_refused(self, env, monkeypatch):
        _row(monkeypatch, _live_row(project_id=PROJECT_ID))
        db = _store(line=THIS_PROJECT_TOO)
        db.user_is_member_of_projects = AsyncMock(return_value=False)
        with pytest.raises(HTTPException) as caught:
            await mod.resume_automation(
                MagicMock(), AUTOMATION_ID, dependencies=_deps(db)
            )
        assert caught.value.status_code == 403
        db.update_automation.assert_not_called()


# =============================================================================
# Phases (config_override.phases)
# =============================================================================


def _cron_body(**overrides) -> mod.AutomationCreate:
    # Paused, so the create computes no schedule (the env fixture refuses it).
    body = {
        "name": "Nightly",
        "expert": "developer",
        "prompt": "Rename one heading",
        "cron_expr": "0 * * * *",
        "enabled": False,
    }
    body.update(overrides)
    return mod.AutomationCreate(**body)


class TestPhases:
    """Whether an automation's jobs plan in phases is the ``phases`` key of its
    ``config_override``. The value is checked on save, since a fire never
    crosses ``POST /api/jobs``; a live automation's jobs start inside a live
    session, and such a job always plans in phases."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("phases", [True, False])
    async def test_a_scheduled_automation_stores_either_value(self, env, phases):
        db = _store()
        await mod.create_automation(
            MagicMock(),
            _cron_body(config_override={"phases": phases, "autonomy": "full"}),
            dependencies=_deps(db),
        )
        stored = db.create_automation.await_args.kwargs["config_override"]
        assert stored == {"phases": phases, "autonomy": "full"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("value", "phases"), [("on", True), ("Off", False)])
    async def test_a_text_value_is_stored_as_a_boolean(self, env, value, phases):
        db = _store()
        await mod.create_automation(
            MagicMock(),
            _cron_body(config_override={"phases": value}),
            dependencies=_deps(db),
        )
        stored = db.create_automation.await_args.kwargs["config_override"]
        assert stored == {"phases": phases}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", ["light", "agent", 1, [True]])
    async def test_an_unknown_value_is_refused(self, env, value):
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(),
                _cron_body(config_override={"phases": value}),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 422
        assert "phases" in caught.value.detail
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "body", [_cron_body, _live_body], ids=["scheduled", "live"]
    )
    async def test_an_empty_value_is_dropped_so_the_jobs_follow_their_expert(
        self, env, body
    ):
        db = _store()
        await mod.create_automation(
            MagicMock(),
            body(config_override={"phases": None}),
            dependencies=_deps(db),
        )
        stored = db.create_automation.await_args.kwargs["config_override"]
        # Stored as null it would delete the expert's own `phases: true` when
        # the job's configuration is merged (a null override clears the key).
        assert "phases" not in stored

    @pytest.mark.asyncio
    async def test_a_live_automation_refuses_phases_false(self, env):
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(),
                _live_body(config_override={"phases": False}),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 422
        assert "live session" in caught.value.detail
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_live_automation_takes_phases_true(self, env):
        db = _store()
        await mod.create_automation(
            MagicMock(),
            _live_body(config_override={"phases": True}),
            dependencies=_deps(db),
        )
        stored = db.create_automation.await_args.kwargs["config_override"]
        assert stored == {"phases": True}

    @pytest.mark.asyncio
    async def test_patching_a_live_automation_to_phases_false_is_refused(
        self, env, monkeypatch
    ):
        _row(monkeypatch, _live_row())
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(config_override={"phases": False}),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 422
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_patching_a_scheduled_automation_checks_the_value(
        self, env, monkeypatch
    ):
        _row(monkeypatch, _cron_row())
        db = _store()
        await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(config_override={"phases": "off"}),
            dependencies=_deps(db),
        )
        db.update_automation.assert_awaited_once_with(
            AUTOMATION_ID, config_override={"phases": False}
        )
        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(config_override={"phases": "batch"}),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 422
        assert db.update_automation.await_count == 1


class TestManualTrigger:
    """The third trigger type: no schedule. Such an automation runs when
    someone, or the officer loop, starts it (officer_wake_gate_and_worker.md
    §2.2). It lives here because it shares this suite's store and scheduler
    stand-ins: like a live automation, it must never ask for a next run."""

    def _body(self, **overrides) -> mod.AutomationCreate:
        fields: dict[str, Any] = {
            "name": "Worker",
            "trigger_type": "manual",
            "expert": "developer",
            "prompt": "Look at what is there.",
        }
        fields.update(overrides)
        return mod.AutomationCreate(**fields)

    @pytest.mark.asyncio
    async def test_it_is_stored_without_a_schedule(self, env):
        db = _store()

        await mod.create_automation(MagicMock(), self._body(), dependencies=_deps(db))

        stored = db.create_automation.await_args.kwargs
        assert stored["trigger_type"] == "manual"
        assert stored["cron_expr"] is None
        assert stored["next_run_at"] is None
        env["next_run"].assert_not_called()

    @pytest.mark.asyncio
    async def test_it_takes_no_cron_expr(self, env):
        db = _store()
        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(),
                self._body(cron_expr="0 * * * *"),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 422
        assert "on demand" in caught.value.detail
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "fields", [{"cron_expr": "0 * * * *"}, {"catchup_window_seconds": 60}]
    )
    async def test_a_patch_cannot_give_it_a_schedule(self, env, monkeypatch, fields):
        db = _store()
        _row(monkeypatch, _cron_row(trigger_type="manual", cron_expr=None))
        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(**fields),
                dependencies=_deps(db),
            )
        assert caught.value.status_code == 422
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_enabling_it_plans_no_next_run(self, env, monkeypatch):
        db = _store()
        _row(monkeypatch, _cron_row(trigger_type="manual", cron_expr=None))

        await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(enabled=True),
            dependencies=_deps(db),
        )

        assert db.update_automation.await_args.kwargs == {
            "enabled": True,
            "next_run_at": None,
        }
        env["next_run"].assert_not_called()

    @pytest.mark.asyncio
    async def test_resume_plans_no_next_run(self, env, monkeypatch):
        db = _store()
        _row(monkeypatch, _cron_row(trigger_type="manual", cron_expr=None))

        await mod.resume_automation(MagicMock(), AUTOMATION_ID, dependencies=_deps(db))

        assert db.update_automation.await_args.kwargs == {
            "enabled": True,
            "next_run_at": None,
        }
        env["next_run"].assert_not_called()

    def test_another_trigger_type_is_still_refused(self):
        with pytest.raises(ValidationError):
            self._body(trigger_type="event")


class TestSwitchingBetweenAScheduleAndOnDemand:
    """A PATCH can give an automation a schedule or take it away. That is how
    an officer's worker gets a schedule of its own without being re-created."""

    async def _patch(self, monkeypatch, row, **fields):
        db = _store()
        _row(monkeypatch, row)
        result = mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(**fields),
            dependencies=_deps(db),
        )
        return db, result

    @pytest.mark.asyncio
    async def test_an_on_demand_automation_gets_a_schedule(self, env, monkeypatch):
        planned = MagicMock(return_value="NEXT")
        monkeypatch.setattr(mod, "compute_initial_next_run", planned)
        db, result = await self._patch(
            monkeypatch,
            _cron_row(trigger_type="manual", cron_expr=None, enabled=True),
            trigger_type="cron",
            cron_expr="0 7 * * *",
        )
        await result

        assert db.update_automation.await_args.kwargs == {
            "trigger_type": "cron",
            "cron_expr": "0 7 * * *",
            "next_run_at": "NEXT",
        }
        planned.assert_called_once_with("0 7 * * *", "UTC")

    @pytest.mark.asyncio
    async def test_a_schedule_needs_its_cron_expr(self, env, monkeypatch):
        db, result = await self._patch(
            monkeypatch,
            _cron_row(trigger_type="manual", cron_expr=None),
            trigger_type="cron",
        )
        with pytest.raises(HTTPException) as caught:
            await result
        assert caught.value.status_code == 422
        assert "cron_expr" in caught.value.detail
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_scheduled_automation_becomes_on_demand(self, env, monkeypatch):
        db, result = await self._patch(
            monkeypatch, _cron_row(enabled=True), trigger_type="manual"
        )
        await result

        assert db.update_automation.await_args.kwargs == {
            "trigger_type": "manual",
            "cron_expr": None,
            "next_run_at": None,
        }
        env["next_run"].assert_not_called()

    @pytest.mark.asyncio
    async def test_on_demand_takes_no_cron_expr_in_the_same_request(
        self, env, monkeypatch
    ):
        db, result = await self._patch(
            monkeypatch, _cron_row(), trigger_type="manual", cron_expr="0 7 * * *"
        )
        with pytest.raises(HTTPException) as caught:
            await result
        assert caught.value.status_code == 422
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_an_officers_wake_check_keeps_its_schedule(self, env, monkeypatch):
        db, result = await self._patch(
            monkeypatch,
            _cron_row(officer="assistant", officer_role="wake"),
            trigger_type="manual",
        )
        with pytest.raises(HTTPException) as caught:
            await result
        assert caught.value.status_code == 422
        assert "wake check" in caught.value.detail
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_the_same_trigger_type_changes_nothing(self, env, monkeypatch):
        db, result = await self._patch(
            monkeypatch, _cron_row(), trigger_type="cron", name="Renamed"
        )
        await result

        assert db.update_automation.await_args.kwargs == {"name": "Renamed"}

    @pytest.mark.asyncio
    async def test_a_live_automation_stays_live(self, env, monkeypatch):
        db, result = await self._patch(
            monkeypatch,
            _cron_row(trigger_type="live", cron_expr=None),
            trigger_type="manual",
        )
        with pytest.raises(HTTPException) as caught:
            await result
        assert caught.value.status_code == 422
        db.update_automation.assert_not_called()

    def test_a_patch_cannot_make_an_automation_live(self):
        with pytest.raises(ValidationError):
            mod.AutomationUpdate(trigger_type="live")


class TestJobShapeOnEveryTrigger:
    """A scheduled or on-demand automation names its own connectors and
    workspace, as a live one always could (officer_wake_gate_and_worker.md
    §2.2). What it names is the fired job's whole selection; an automation
    without a shape keeps its owner's defaults."""

    SHAPE = {"execution": {"connectors": {"notes": {"ref": {"name": "notes"}}}}}

    def _create(self, **fields) -> mod.AutomationCreate:
        base: dict[str, Any] = {"name": "n", "expert": "developer", "prompt": "p"}
        return mod.AutomationCreate(**{**base, **fields})

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "trigger", [{"cron_expr": "0 * * * *"}, {"trigger_type": "manual"}]
    )
    async def test_its_connectors_and_workspace_are_stored(
        self, env, monkeypatch, trigger
    ):
        monkeypatch.setattr(mod, "compute_initial_next_run", MagicMock())
        db = _store()

        await mod.create_automation(
            MagicMock(),
            self._create(job_shape={**self.SHAPE, "workspace": WORKSPACE}, **trigger),
            dependencies=_deps(db),
        )

        stored = db.create_automation.await_args.kwargs
        assert stored["job_shape"] == {**self.SHAPE, "workspace": WORKSPACE}
        assert stored["trigger_connector_id"] is None
        # Checked now, as the owner: a wrong name is a 422 at save.
        ((selection, scope),) = env["resolved"]
        assert set(selection.connectors) == {"notes"}
        assert scope == {"owner_id": OWNER_ID, "project_id": None}

    @pytest.mark.asyncio
    async def test_no_workspace_is_a_choice_it_can_make(self, env):
        db = _store()

        await mod.create_automation(
            MagicMock(),
            self._create(trigger_type="manual", job_shape={"workspace": None}),
            dependencies=_deps(db),
        )

        assert db.create_automation.await_args.kwargs["job_shape"] == {
            "workspace": None
        }
        assert env["resolved"] == []

    @pytest.mark.asyncio
    async def test_without_a_shape_nothing_is_stored_or_resolved(self, env):
        db = _store()

        await mod.create_automation(
            MagicMock(), self._create(trigger_type="manual"), dependencies=_deps(db)
        )

        assert db.create_automation.await_args.kwargs["job_shape"] == {}
        assert env["resolved"] == []

    @pytest.mark.asyncio
    async def test_a_connector_the_owner_cannot_name_is_refused_at_save(
        self, env, monkeypatch
    ):
        refuse = AsyncMock(side_effect=HTTPException(422, "Unknown connector 'x'"))
        monkeypatch.setattr(connector_refs, "resolve_execution_connectors", refuse)
        db = _store()

        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(),
                self._create(trigger_type="manual", job_shape=self.SHAPE),
                dependencies=_deps(db),
            )

        assert caught.value.status_code == 422
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_the_workspace_is_selected_once(self, env):
        db = _store()

        with pytest.raises(HTTPException) as caught:
            await mod.create_automation(
                MagicMock(),
                self._create(
                    trigger_type="manual",
                    job_shape={"workspace": WORKSPACE},
                    config_override={"workspace": {"backend": "virtual"}},
                ),
                dependencies=_deps(db),
            )

        assert caught.value.status_code == 422
        assert "once" in caught.value.detail
        db.create_automation.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("trigger", ["cron", "manual"])
    async def test_a_patch_gives_it_a_shape(self, env, monkeypatch, trigger):
        _row(monkeypatch, _cron_row(trigger_type=trigger))
        db = _store()

        await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(job_shape=self.SHAPE),
            dependencies=_deps(db),
        )

        assert db.update_automation.await_args.kwargs == {"job_shape": self.SHAPE}
        ((selection, scope),) = env["resolved"]
        assert set(selection.connectors) == {"notes"}
        assert scope["owner_id"] == OWNER_ID

    @pytest.mark.asyncio
    async def test_a_null_shape_takes_it_back_to_the_defaults(self, env, monkeypatch):
        _row(monkeypatch, _cron_row(trigger_type="manual", job_shape=self.SHAPE))
        db = _store()

        await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(job_shape=None),
            dependencies=_deps(db),
        )

        assert db.update_automation.await_args.kwargs == {"job_shape": {}}

    @pytest.mark.asyncio
    async def test_a_patched_override_cannot_select_the_workspace_a_second_time(
        self, env, monkeypatch
    ):
        _row(
            monkeypatch,
            _cron_row(trigger_type="manual", job_shape={"workspace": WORKSPACE}),
        )
        db = _store()

        with pytest.raises(HTTPException) as caught:
            await mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(
                    config_override={"workspace": {"backend": "virtual"}}
                ),
                dependencies=_deps(db),
            )

        assert caught.value.status_code == 422
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_patch_that_touches_neither_resolves_nothing(
        self, env, monkeypatch
    ):
        _row(monkeypatch, _cron_row(trigger_type="manual", job_shape=self.SHAPE))
        db = _store()

        await mod.update_automation(
            MagicMock(),
            AUTOMATION_ID,
            mod.AutomationUpdate(name="Renamed"),
            dependencies=_deps(db),
        )

        assert env["resolved"] == []
        assert db.update_automation.await_args.kwargs == {"name": "Renamed"}


class TestAnOfficersRowsOnTheseRoutes:
    """An officer's two automations stay ordinary rows here, with two rules
    of the officer's own (officer_wake_gate_and_worker.md §2.6): they are
    changed by the project's owner or an administrator, as on the officer's
    routes, and one half cannot be deleted without the other."""

    PROJECT = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"

    def _officer_row(self, monkeypatch, **overrides):
        row = _cron_row(
            project_id=self.PROJECT,
            officer="assistant",
            officer_role="wake",
            enabled=True,
            **overrides,
        )
        _row(monkeypatch, row)
        return row

    def _calls(self, db):
        deps = _deps(db)
        return {
            "patch": lambda: mod.update_automation(
                MagicMock(),
                AUTOMATION_ID,
                mod.AutomationUpdate(name="Renamed"),
                dependencies=deps,
            ),
            "pause": lambda: mod.pause_automation(
                MagicMock(), AUTOMATION_ID, dependencies=deps
            ),
            "resume": lambda: mod.resume_automation(
                MagicMock(), AUTOMATION_ID, dependencies=deps
            ),
        }

    @pytest.mark.asyncio
    async def test_project_editor_can_supply_a_worker_prompt(self, env, monkeypatch):
        db = _store()
        row = _cron_row(
            owner_id="aaaaaaaa-1234-4321-8000-0123456789ab",
            project_id=self.PROJECT,
            trigger_type="manual",
            officer="assistant",
            officer_role="worker",
            prompt="Stored prompt",
            enabled=True,
        )
        db.get_automation = AsyncMock(return_value=row)
        queue = AsyncMock(return_value=None)
        monkeypatch.setattr(mod, "_fire_officer_automation_now", queue)
        request = MagicMock()
        body = mod.AutomationRunNow(prompt="Check the morning mail")
        result = await mod.run_now(request, AUTOMATION_ID, body, dependencies=_deps(db))
        assert result.status_code == 202
        mod.require_project_member.assert_awaited_once_with(
            request, db, self.PROJECT, min_role="editor"
        )
        queue.assert_awaited_once_with(
            db,
            AUTOMATION_ID,
            prompt=body.prompt,
            fire_context={
                "automation_fired_by": OWNER_ID,
                "automation_prompt_source": "request",
            },
        )
        assert row["prompt"] == "Stored prompt"
        mod.require_project_member.side_effect = HTTPException(403, "Viewer")
        with pytest.raises(HTTPException) as denied:
            await mod.run_now(request, AUTOMATION_ID, body, dependencies=_deps(db))
        assert denied.value.status_code == 403
        assert queue.await_count == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("route", ["patch", "pause", "resume"])
    async def test_an_editor_does_not_change_an_officers_row(
        self, env, monkeypatch, route
    ):
        self._officer_row(monkeypatch)
        gate = AsyncMock(side_effect=HTTPException(403, "Owner only"))
        monkeypatch.setattr(mod, "require_project_member", gate)
        monkeypatch.setattr(mod, "compute_initial_next_run", MagicMock())
        db = _store()

        with pytest.raises(HTTPException) as refused:
            await self._calls(db)[route]()

        assert refused.value.status_code == 403
        assert gate.await_args.kwargs == {"min_role": "owner"}
        assert gate.await_args.args[2] == self.PROJECT
        db.update_automation.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("route", ["patch", "pause", "resume"])
    async def test_the_projects_owner_and_an_administrator_do(
        self, env, monkeypatch, route
    ):
        self._officer_row(monkeypatch)
        monkeypatch.setattr(mod, "compute_initial_next_run", MagicMock())
        # Publication and rollback are exercised against PostgreSQL.
        edit = MagicMock()
        monkeypatch.setattr(mod.manifest_officers, "officer_edit", edit)
        # The owner passes the project gate.
        db = _store()
        await self._calls(db)[route]()
        db.update_automation.assert_awaited_once()
        mod.require_project_member.assert_awaited()
        edit.assert_called_once_with(db, self.PROJECT, "assistant")
        # An administrator is not asked.
        admin = {"id": OWNER_ID, "is_admin": True}
        monkeypatch.setattr(mod, "require_approved_user", AsyncMock(return_value=admin))
        gate = AsyncMock(side_effect=AssertionError("not asked for an admin"))
        monkeypatch.setattr(mod, "require_project_member", gate)
        db = _store()
        await self._calls(db)[route]()
        db.update_automation.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_an_ordinary_automation_keeps_the_editor_rule(self, env, monkeypatch):
        _row(monkeypatch, _cron_row(project_id=self.PROJECT))
        gate = AsyncMock(side_effect=AssertionError("no owner gate for this row"))
        monkeypatch.setattr(mod, "require_project_member", gate)
        db = _store()

        await mod.pause_automation(MagicMock(), AUTOMATION_ID, dependencies=_deps(db))

        db.update_automation.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_one_half_is_not_deleted_without_the_other(self, env, monkeypatch):
        self._officer_row(monkeypatch)
        db = _store()
        db.delete_automation = AsyncMock()

        with pytest.raises(HTTPException) as refused:
            await mod.delete_automation(
                MagicMock(), AUTOMATION_ID, dependencies=_deps(db)
            )

        assert refused.value.status_code == 409
        assert (
            f"/api/projects/{self.PROJECT}/officers/assistant" in refused.value.detail
        )
        db.delete_automation.assert_not_awaited()


@pytest.mark.asyncio
async def test_project_scope_precedes_automation_owner_and_admin(monkeypatch):
    user = {"id": OWNER_ID, "is_admin": True, "scopes": [f"project:{LINE_ID}"]}
    db = MagicMock()
    db.get_automation = AsyncMock(
        return_value={"project_id": OTHER_LINE_ID, "owner_id": OWNER_ID}
    )
    with pytest.raises(HTTPException) as error:
        await mod._resolve_automation_or_404(db, AUTOMATION_ID, user, MagicMock())
    assert error.value.status_code == 404
    monkeypatch.setattr(mod, "require_approved_user", AsyncMock(return_value=user))
    monkeypatch.setattr(mod, "require_project_member", AsyncMock())
    db.list_automations = AsyncMock(return_value=[])
    await mod.list_automations(MagicMock(), None, dependencies=MagicMock(store=db))
    db.list_automations.assert_awaited_once_with(project_id=LINE_ID)
