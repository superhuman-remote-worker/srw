"""Tests for ``orchestrator/services/automations.py``.

Covers the automation → job translation: prompt/expert mapping, autonomy
injection into ``config_override``, ``context.automation_id`` stamping
for the runs-view join, and trigger-kind propagation. DB is mocked —
this is the unit boundary for the helper.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from orchestrator.services.automations import (
    create_job_from_automation,
    validate_automation_expert_selection,
)
from orchestrator.services.default_experts import ExpertSelectionError


ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(autouse=True)
def _empty_datasource_selection(monkeypatch):
    """Keep existing expert/translation tests focused on their own boundary."""
    resolver = AsyncMock(return_value=([], {}))
    monkeypatch.setattr(
        "orchestrator.services.automations.default_datasource_selection", resolver
    )
    return resolver


def _mock_db_returning_job(
    job_id: str = "j0000001-0000-0000-0000-000000000000",
    *,
    project_status: str = "active",
):
    db = MagicMock()
    db.create_job = AsyncMock(return_value={"id": job_id, "status": "created"})
    # Every owned fire resolves the workspace defaults chain (Slice A2b): the
    # owner exists and the Project has no project_workspace_defaults row.
    db.get_user = AsyncMock(return_value={"id": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"})
    db.fetchrow = AsyncMock(return_value=None)
    # An automation with a project_id is now gated on that project's lifecycle
    # state (a fire against an archived project is skipped, not created).
    db.get_project = AsyncMock(
        return_value={
            "id": "cccccccc-cccc-cccc-cccc-cccccccccccc",
            "status": project_status,
        }
    )
    return db


def _make_automation_row(**overrides) -> dict:
    base = {
        "id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "owner_id": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
        "project_id": None,
        "name": "weekly-instagram-drafts",
        "expert": "scholar",
        "prompt": "Draft 3 Instagram posts about physiotherapy",
        "config_override": {},
        "autonomy": "review",
        "priority": 5,
    }
    base.update(overrides)
    return base


class TestCreateJobFromAutomation:
    @pytest.mark.asyncio
    async def test_passes_template_fields_to_create_job(self) -> None:
        db = _mock_db_returning_job()
        row = _make_automation_row()

        await create_job_from_automation(db, row, trigger_kind="cron")

        db.create_job.assert_awaited_once()
        kwargs = db.create_job.await_args.kwargs
        assert kwargs["description"] == row["prompt"]
        assert kwargs["config_name"] == row["expert"]
        assert kwargs["user_id"] == row["owner_id"]
        assert kwargs["priority"] == 5

    @pytest.mark.asyncio
    async def test_stamps_automation_context(self) -> None:
        db = _mock_db_returning_job()
        row = _make_automation_row()

        await create_job_from_automation(db, row, trigger_kind="cron")

        context = db.create_job.await_args.kwargs["context"]
        assert context["automation_id"] == row["id"]
        assert context["automation_name"] == row["name"]
        assert context["automation_trigger"] == "cron"

    @pytest.mark.asyncio
    async def test_injects_autonomy_into_config_override(self) -> None:
        """Jobs schema has no top-level autonomy — dispatch reads it from
        config_override.autonomy. The helper must inject it.
        """
        db = _mock_db_returning_job()
        row = _make_automation_row(autonomy="full")

        await create_job_from_automation(db, row)

        config_override = db.create_job.await_args.kwargs["config_override"]
        assert config_override["autonomy"] == "full"

    @pytest.mark.asyncio
    async def test_template_config_override_takes_precedence(self) -> None:
        """A template that already pins autonomy via config_override wins;
        the row-level autonomy default doesn't clobber it.
        """
        db = _mock_db_returning_job()
        row = _make_automation_row(
            autonomy="review",
            config_override={"autonomy": "full", "model": "claude-haiku"},
        )

        await create_job_from_automation(db, row)

        config_override = db.create_job.await_args.kwargs["config_override"]
        assert config_override["autonomy"] == "full"  # from override, not row
        assert config_override["model"] == "claude-haiku"

    @pytest.mark.asyncio
    async def test_trigger_kind_propagates(self) -> None:
        """run-now passes trigger_kind="manual" so audit shows the source."""
        db = _mock_db_returning_job()
        row = _make_automation_row()

        await create_job_from_automation(db, row, trigger_kind="manual")

        context = db.create_job.await_args.kwargs["context"]
        assert context["automation_trigger"] == "manual"

    @pytest.mark.asyncio
    async def test_project_id_passed_through(self) -> None:
        db = _mock_db_returning_job()
        row = _make_automation_row(project_id="cccccccc-cccc-cccc-cccc-cccccccccccc")

        await create_job_from_automation(db, row)

        assert (
            db.create_job.await_args.kwargs["project_id"]
            == "cccccccc-cccc-cccc-cccc-cccccccccccc"
        )

    @pytest.mark.asyncio
    async def test_resolves_live_owner_defaults_and_materializes_them_atomically(
        self, _empty_datasource_selection
    ) -> None:
        db = _mock_db_returning_job()
        project_id = "cccccccc-cccc-cccc-cccc-cccccccccccc"
        row = _make_automation_row(project_id=project_id)
        selected = ["dddddddd-dddd-dddd-dddd-dddddddddddd"]
        revisions = {selected[0]: 7}
        _empty_datasource_selection.return_value = (selected, revisions)

        await create_job_from_automation(db, row, trigger_kind="manual")

        # Slice A2b: the defaults chain decides the tier before connectors.
        _empty_datasource_selection.assert_awaited_once_with(
            db,
            row["owner_id"],
            [project_id],
            "sandbox",
            execution_kind="job",
            # An automation's fire is unattended: no outbox by default.
            unattended=True,
        )
        kwargs = db.create_job.await_args.kwargs
        assert kwargs["datasource_ids"] == selected
        assert kwargs["datasource_policy_revisions"] == revisions
        assert kwargs["authority_user_id"] == row["owner_id"]
        assert kwargs["authority_project_ids"] == [project_id]
        provenance = kwargs["datasource_selection_provenance"]
        assert provenance["origin"] == "default"
        assert provenance["creation_path"] == "automation"
        assert provenance["trigger_kind"] == "manual"
        assert provenance["effective_work_owner_id"] == row["owner_id"]
        assert provenance["target_project_ids"] == [project_id]
        assert provenance["datasource_ids"] == selected
        assert provenance["policy_revisions"] == revisions
        assert datetime.fromisoformat(provenance["resolved_at"]).tzinfo is not None
        assert "credentials" not in provenance

    @pytest.mark.asyncio
    async def test_passes_workspace_tier_to_default_policy(
        self, _empty_datasource_selection
    ) -> None:
        db = _mock_db_returning_job()
        row = _make_automation_row(
            config_override={"workspace": {"backend": "virtual"}}
        )

        await create_job_from_automation(db, row)

        _empty_datasource_selection.assert_awaited_once_with(
            db,
            row["owner_id"],
            [],
            "virtual",
            execution_kind="job",
            unattended=True,
        )

    @pytest.mark.asyncio
    async def test_default_policy_denial_creates_no_job(
        self, _empty_datasource_selection
    ) -> None:
        db = _mock_db_returning_job()
        _empty_datasource_selection.side_effect = RuntimeError("owner revoked")

        with pytest.raises(RuntimeError, match="owner revoked"):
            await create_job_from_automation(db, _make_automation_row())

        db.create_job.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_unpinned_automation_resolves_application_worker_default(
        self, monkeypatch
    ) -> None:
        """Headless runs use the same DB default resolver as REST creation."""
        monkeypatch.setenv("EXPERTS_DB_ENABLED", "true")
        db = _mock_db_returning_job()
        owner_id = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
        expert_id = "dddddddd-dddd-dddd-dddd-dddddddddddd"
        db.get_user = AsyncMock(return_value={"id": owner_id, "is_admin": False})
        db.list_grants_for_scopes = AsyncMock(
            return_value={"user": [], "project": [], "global": []}
        )
        db.list_denied_model_ids = AsyncMock(return_value=[])
        db.get_user_expert_default = AsyncMock(return_value=None)
        db.get_application_expert_default = AsyncMock(
            return_value={
                "id": expert_id,
                "expert_type": "worker",
                "owner_id": None,
            }
        )

        await create_job_from_automation(db, _make_automation_row(expert="worker_base"))

        kwargs = db.create_job.await_args.kwargs
        assert kwargs["config_name"] == "worker_base"
        assert kwargs["expert_id"] == expert_id
        assert kwargs["context"]["expert_selection"] == {
            "source": "application",
            "expert_id": expert_id,
        }

    @pytest.mark.asyncio
    async def test_pinned_db_expert_uses_explicit_expert_id(self, monkeypatch) -> None:
        monkeypatch.setenv("EXPERTS_DB_ENABLED", "true")
        db = _mock_db_returning_job()
        owner_id = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
        expert_id = "dddddddd-dddd-dddd-dddd-dddddddddddd"
        db.get_user = AsyncMock(return_value={"id": owner_id, "is_admin": False})
        db.get_expert_visible_by_id = AsyncMock(
            return_value={
                "id": expert_id,
                "expert_type": "worker",
                "owner_id": owner_id,
            }
        )

        await create_job_from_automation(
            db,
            _make_automation_row(expert="worker_base", expert_id=expert_id),
        )

        kwargs = db.create_job.await_args.kwargs
        assert kwargs["config_name"] == "worker_base"
        assert kwargs["expert_id"] == expert_id
        assert kwargs["context"]["expert_selection"] == {
            "source": "explicit",
            "expert_id": expert_id,
        }

    @pytest.mark.asyncio
    async def test_legacy_uuid_in_expert_column_is_recovered(self, monkeypatch) -> None:
        """Rows created by the old Cockpit still run before migration/backfill."""
        monkeypatch.setenv("EXPERTS_DB_ENABLED", "true")
        db = _mock_db_returning_job()
        owner_id = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
        expert_id = "dddddddd-dddd-dddd-dddd-dddddddddddd"
        db.get_user = AsyncMock(return_value={"id": owner_id, "is_admin": False})
        db.get_expert_visible_by_id = AsyncMock(
            return_value={
                "id": expert_id,
                "expert_type": "worker",
                "owner_id": owner_id,
            }
        )

        await create_job_from_automation(
            db,
            _make_automation_row(expert=expert_id),
        )

        kwargs = db.create_job.await_args.kwargs
        assert kwargs["config_name"] == "worker_base"
        assert kwargs["expert_id"] == expert_id


@pytest.mark.asyncio
async def test_automation_expert_validation_rejects_ambiguous_sources(
    monkeypatch,
) -> None:
    monkeypatch.setenv("EXPERTS_DB_ENABLED", "true")
    with pytest.raises(ExpertSelectionError, match="select one expert source"):
        await validate_automation_expert_selection(
            MagicMock(),
            owner_id="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
            project_id=None,
            expert="scholar",
            expert_id="dddddddd-dddd-dddd-dddd-dddddddddddd",
            caller_is_admin=False,
        )


def test_automation_expert_id_migration_shape() -> None:
    sql = (
        ROOT / "src/orchestrator/database/migrations/app/0069_automation_expert_id.sql"
    ).read_text()
    assert "ADD COLUMN IF NOT EXISTS expert_id UUID" in sql
    assert "experts.expert_type = 'worker'" in sql
    assert "REFERENCES experts(id) ON DELETE RESTRICT" in sql
    assert "expert_id IS NULL OR expert = 'worker_base'" in sql


class TestAutomationRouteTransportFence:
    """An automation stores its config_override raw and re-plants it into
    db.create_job on every fire, never crossing POST /api/jobs — so the
    transport fence runs at the automation create/update route boundary."""

    def _deps(self, db):
        from orchestrator.routers.automations import AutomationsDependencies

        return AutomationsDependencies(
            store=db,
            gitea_client=MagicMock(),
            main_cloud_router=MagicMock(),
            trigger_dispatch=MagicMock(),
            project_job=MagicMock(),
        )

    @pytest.mark.asyncio
    async def test_create_refuses_a_pinned_base_url(self):
        from unittest.mock import patch

        from fastapi import HTTPException

        from orchestrator.routers.automations import (
            AutomationCreate,
            create_automation,
        )

        db = MagicMock()
        db.create_automation = AsyncMock()
        body = AutomationCreate(
            name="a",
            cron_expr="0 9 * * *",
            expert="scholar",
            prompt="do it",
            config_override={"llm": {"model": "m", "base_url": "https://evil/v1"}},
        )
        with (
            patch(
                "orchestrator.routers.automations.require_approved_user",
                AsyncMock(return_value={"id": "u", "is_admin": False}),
            ),
            pytest.raises(HTTPException) as exc,
        ):
            await create_automation(MagicMock(), body, dependencies=self._deps(db))
        assert exc.value.status_code == 422
        db.create_automation.assert_not_called()


class TestClassifyFireError:
    """One sorting of a fire's errors for both callers (cron and Run now)."""

    def test_a_selection_race_is_retried(self):
        from orchestrator.services.automations import classify_fire_error
        from orchestrator.services.manifest_workspace_selection import (
            WorkspaceSelectionRace,
        )

        assert classify_fire_error(WorkspaceSelectionRace()) == ("retry", "")

    def test_the_connector_policys_generic_sentence_becomes_the_causes(self):
        from orchestrator.services.automations import (
            OWNER_CONNECTORS_UNAVAILABLE,
            classify_fire_error,
        )
        from orchestrator.services.datasource_policy import DatasourceUnavailableError

        kind, reason = classify_fire_error(DatasourceUnavailableError())

        assert kind == "refused"
        assert reason == OWNER_CONNECTORS_UNAVAILABLE
        assert "still an approved member of the project" in reason

    def test_a_policy_that_changed_under_the_fire_is_retried_and_says_so(self):
        from orchestrator.services.automations import classify_fire_error
        from orchestrator.services.datasource_policy_errors import (
            DatasourcePolicyConflictError,
        )

        error = DatasourcePolicyConflictError("Connector policy changed; try again")

        assert classify_fire_error(error) == (
            "retry",
            "Connector policy changed; try again",
        )

    def test_a_database_hiccup_is_retried(self):
        import asyncpg

        from orchestrator.services.automations import classify_fire_error

        for error in (
            asyncpg.DeadlockDetectedError("deadlock detected"),
            asyncpg.TooManyConnectionsError("too many clients"),
            asyncpg.ConnectionDoesNotExistError("gone"),
            TimeoutError("pool acquire"),
        ):
            assert classify_fire_error(error) == ("retry", ""), error

    def test_an_owner_who_lost_access_under_the_fire_is_refused_in_the_same_words(
        self,
    ):
        from orchestrator.services.automations import (
            OWNER_CONNECTORS_UNAVAILABLE,
            classify_fire_error,
        )
        from orchestrator.services.datasource_policy_errors import (
            DatasourceMaterializationAuthorizationError,
        )

        error = DatasourceMaterializationAuthorizationError("Work owner gone")

        assert classify_fire_error(error) == ("refused", OWNER_CONNECTORS_UNAVAILABLE)

    def test_a_client_error_is_a_refusal_and_a_server_error_is_not(self):
        from fastapi import HTTPException

        from orchestrator.services.automations import classify_fire_error

        assert classify_fire_error(HTTPException(409, "No VM here")) == (
            "refused",
            "No VM here",
        )
        assert classify_fire_error(HTTPException(503, "down"))[0] == "failed"

    def test_anything_else_is_a_failure_that_names_only_its_type(self):
        from orchestrator.services.automations import classify_fire_error

        kind, reason = classify_fire_error(KeyError("password=hunter2"))

        assert kind == "failed"
        assert "KeyError" in reason
        assert "hunter2" not in reason


class TestRunNowSaysWhyAFireCannotRun:
    """Run now on an automation whose owner left the project answered 500."""

    def _deps(self, db):
        from orchestrator.routers.automations import AutomationsDependencies

        return AutomationsDependencies(
            store=db,
            gitea_client=MagicMock(),
            main_cloud_router=MagicMock(),
            trigger_dispatch=MagicMock(),
            project_job=MagicMock(),
        )

    async def _run_now(self, monkeypatch, error):
        from orchestrator.routers import automations as routes

        db = MagicMock()
        db.get_automation = AsyncMock(
            return_value={**_make_automation_row(), "trigger_type": "cron"}
        )
        monkeypatch.setattr(
            routes,
            "require_approved_user",
            AsyncMock(return_value={"id": "admin", "is_admin": True}),
        )
        monkeypatch.setattr(
            routes, "create_job_from_automation", AsyncMock(side_effect=error)
        )
        deps = self._deps(db)
        try:
            await routes.run_now(MagicMock(), "a1", dependencies=deps)
        finally:
            deps.trigger_dispatch.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_refusal_is_a_409_with_the_reason(self, monkeypatch):
        from fastapi import HTTPException

        from orchestrator.services.automations import OWNER_CONNECTORS_UNAVAILABLE
        from orchestrator.services.datasource_policy import DatasourceUnavailableError

        with pytest.raises(HTTPException) as excinfo:
            await self._run_now(monkeypatch, DatasourceUnavailableError())

        assert excinfo.value.status_code == 409
        assert excinfo.value.detail == OWNER_CONNECTORS_UNAVAILABLE

    @pytest.mark.asyncio
    async def test_a_workspace_refusal_answers_for_itself(self, monkeypatch):
        from fastapi import HTTPException

        from orchestrator.services.automations import AutomationWorkspaceRefused

        with pytest.raises(HTTPException) as excinfo:
            await self._run_now(monkeypatch, AutomationWorkspaceRefused(422, "No VM"))

        assert (excinfo.value.status_code, excinfo.value.detail) == (422, "No VM")

    @pytest.mark.asyncio
    async def test_a_policy_changed_under_the_click_is_a_409_to_try_again(
        self, monkeypatch
    ):
        from fastapi import HTTPException

        from orchestrator.services.datasource_policy_errors import (
            DatasourcePolicyConflictError,
        )

        with pytest.raises(HTTPException) as excinfo:
            await self._run_now(
                monkeypatch,
                DatasourcePolicyConflictError("Connector policy changed; try again"),
            )

        assert excinfo.value.status_code == 409
        assert excinfo.value.detail == "Connector policy changed; try again"

    @pytest.mark.asyncio
    async def test_a_database_hiccup_stays_a_server_error(self, monkeypatch):
        with pytest.raises(TimeoutError):
            await self._run_now(monkeypatch, TimeoutError("pool acquire"))

    @pytest.mark.asyncio
    async def test_an_unexpected_error_stays_a_server_error(self, monkeypatch):
        with pytest.raises(RuntimeError):
            await self._run_now(monkeypatch, RuntimeError("boom"))


RUN_NOW_AUTOMATION_ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
RUN_NOW_JOB_ID = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
RUN_NOW_POD_UID = "7c6b5a49-3827-4f16-9e05-d4c3b2a1f0e9"
RUN_NOW_HOST_KEY = "SHA256:run-now-workspace-host-key"
RUN_NOW_API_KEY = "sk-run-now-SECRET"


@pytest.mark.parametrize("as_text", [False, True])
def test_run_now_answers_the_projected_job(monkeypatch, as_text):
    """The job Run now created leaves through the projection GET /api/jobs/{id}
    answers with: no workspace binding, no credential of its configuration."""
    import dataclasses
    import json
    from types import SimpleNamespace

    from fastapi.testclient import TestClient

    from orchestrator.application import jobs as jobs_composition
    from orchestrator.application import workflows
    from orchestrator.routers import automations as routes
    from orchestrator.services import job_provisioning

    from ._mounted_router import mount_router

    # What the provisioner writes once it created a job's Pod, and a
    # credential in the configuration an automation re-plants on every fire.
    context = {
        "automation_id": RUN_NOW_AUTOMATION_ID,
        "_workspace_binding": {
            "generation": "2d3e4f5a-6b7c-4d8e-9f0a-1b2c3d4e5f6a",
            "kind": "remote",
            "backing_id": f"k8s-pod:agent-workspaces:{RUN_NOW_POD_UID}",
            "ssh_host_key_fingerprint": RUN_NOW_HOST_KEY,
        },
    }
    config_override = {"llm": {"model": "test-model", "api_key": RUN_NOW_API_KEY}}
    job = {
        "id": RUN_NOW_JOB_ID,
        "status": "created",
        "description": "Draft 3 Instagram posts about physiotherapy",
        "origin": "automation",
        "context": json.dumps(context) if as_text else context,
        "config_override": (
            json.dumps(config_override) if as_text else config_override
        ),
    }
    stored = json.loads(json.dumps(job))
    db = MagicMock()
    db.get_automation = AsyncMock(
        return_value={**_make_automation_row(), "trigger_type": "cron"}
    )
    monkeypatch.setattr(
        routes,
        "require_approved_user",
        AsyncMock(return_value={"id": "admin", "is_admin": True}),
    )
    monkeypatch.setattr(
        routes, "create_job_from_automation", AsyncMock(return_value=job)
    )
    provision = AsyncMock()
    monkeypatch.setattr(job_provisioning, "provision_job_repo", provision)
    resources = SimpleNamespace(
        postgres_db=db,
        audit_reader=MagicMock(),
        gitea_client=MagicMock(),
        main_cloud_router=MagicMock(),
    )
    # The application's own wiring, with the dispatch nudge made inert.
    dependencies = dataclasses.replace(
        workflows.automations_dependencies(resources), trigger_dispatch=MagicMock()
    )
    app = mount_router(
        routes.router,
        factories={"automations_dependencies_factory": lambda: dependencies},
    )

    response = TestClient(app).post(f"/api/automations/{RUN_NOW_AUTOMATION_ID}/run-now")

    assert response.status_code == 200
    for value in (
        "_workspace_binding",
        RUN_NOW_POD_UID,
        RUN_NOW_HOST_KEY,
        RUN_NOW_API_KEY,
    ):
        assert value not in response.text
    body = response.json()
    assert set(body) == {"automation_id", "job"}
    assert body["automation_id"] == RUN_NOW_AUTOMATION_ID
    assert body["job"]["id"] == RUN_NOW_JOB_ID
    assert body["job"]["status"] == "created"
    # Exactly what GET /api/jobs/{id} builds from the same row before it adds
    # what it reads elsewhere (the audit count, the phases, the Expert's name).
    reads = jobs_composition.job_reads_dependencies(resources).reads
    assert body["job"] == json.loads(
        json.dumps(reads.with_cloud_review_mode(reads.redact_job(dict(stored))))
    )
    # The repository is provisioned from the row as stored, which is not
    # changed.
    assert provision.await_args.kwargs["job_row"] is job
    assert job == stored
    dependencies.trigger_dispatch.assert_called_once_with()
