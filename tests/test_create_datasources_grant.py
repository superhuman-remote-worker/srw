"""The ``create_datasources`` grant: who may create connectors.

Three layers: the answer (`PostgresDB.user_can_create_datasource`), the refusal
both services share (`connector_creation.require_connector_creation`), and the
places a person's request makes a new connector: ``POST /api/datasources``
(the Cockpit, the API and the MCP tool) and a project's knowledge repository
given as an address with a token. What SRW makes for itself, and every change
to an existing connector, never asks.

The row that lets everybody create connectors at first, and the resolution
against real rows, are in test_create_datasources_grant_real_postgres.py.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator.database.postgres import PostgresDB
from orchestrator.routers.datasources import (
    DatasourcesDependencies,
    create_datasource,
    delete_datasource,
    update_datasource,
)
from orchestrator.schemas.datasources import DatasourceCreate, DatasourceUpdate
from orchestrator.schemas.projects import ExternalKnowledgeBase
from orchestrator.services import (
    datasource_config,
    memory_connectors,
    project_provisioning,
)
from orchestrator.services.connector_creation import require_connector_creation
from orchestrator.services.connector_drivers import builtin_connector_drivers
from orchestrator.services.datasources import DatasourceDependencies
from orchestrator.services.kb_task_registry import KbDatasourceTaskRegistry
from orchestrator.services.knowledge_index import KnowledgeIndexDependencies
from shared.runtime.core.capability_grants import CATALOG

pytestmark = pytest.mark.asyncio

KEY = "create_datasources"
REFUSAL = (
    "Creating connectors requires the 'create_datasources' capability grant. "
    "Ask an administrator to grant it (Settings → Grants)."
)
PROJECT_ID = "22222222-2222-2222-2222-222222222222"


def _rows(**scopes) -> dict[str, list[dict]]:
    """Grant rows as ``list_grants_for_scopes`` returns them: one value for
    this key per named scope."""
    return {
        scope: ([{"key": KEY, "value_json": scopes[scope]}] if scope in scopes else [])
        for scope in ("user", "project", "global")
    }


def _store(rows=None, *, error: Exception | None = None) -> PostgresDB:
    """The real store without a pool: only the read of the rows is faked."""
    db = PostgresDB.__new__(PostgresDB)
    db.list_grants_for_scopes = AsyncMock(return_value=rows, side_effect=error)
    return db


class TestTheCatalogEntry:
    async def test_the_built_in_answer_is_no_and_says_how_to_limit_it(self):
        spec = CATALOG[KEY]
        assert (spec["type"], spec["default"], spec["restrict_only"]) == (
            "bool",
            False,
            True,
        )
        # Shown on the Grants page: "Deny" at Global looks right there and
        # shuts out the people allowed one by one, too.
        assert "Inherit" in spec["description"]
        assert "Deny" in spec["description"]


class TestUserCanCreateDatasource:
    USER = {"id": "u1", "is_admin": False}

    @pytest.mark.parametrize(
        ("rows", "expected"),
        [
            (_rows(), False),
            (_rows(**{"global": True}), True),
            (_rows(user=True), True),
            (_rows(project=True), True),
            (_rows(**{"global": True}, user=False), False),
            (_rows(**{"global": True}, project=False), False),
            (_rows(**{"global": False}), False),
            # Restrict-only: a Global Deny cannot be lifted below it.
            (_rows(**{"global": False}, user=True), False),
            (_rows(**{"global": False}, project=True), False),
        ],
    )
    async def test_the_rows_decide(self, rows, expected):
        db = _store(rows)
        assert await db.user_can_create_datasource(self.USER, []) is expected

    async def test_the_projects_are_passed_on(self):
        db = _store(_rows(project=True))
        await db.user_can_create_datasource(self.USER, [PROJECT_ID])
        db.list_grants_for_scopes.assert_awaited_once_with(
            user_id="u1", project_ids=[PROJECT_ID]
        )

    async def test_an_admin_passes_without_a_read(self):
        db = _store(_rows(**{"global": False}))
        admin = {"id": "u1", "is_admin": True}
        assert await db.user_can_create_datasource(admin, []) is True
        db.list_grants_for_scopes.assert_not_awaited()

    async def test_a_failed_read_is_a_no(self):
        db = _store(error=RuntimeError("db down"))
        assert await db.user_can_create_datasource(self.USER, []) is False


class TestRequireConnectorCreation:
    def _db(self, **over):
        db = MagicMock()
        db.list_member_project_ids = AsyncMock(return_value=[PROJECT_ID])
        db.user_can_create_datasource = AsyncMock(return_value=True)
        for name, value in over.items():
            setattr(db, name, value)
        return db

    async def test_it_asks_with_the_projects_the_person_sees(self):
        db = self._db()
        user = {"id": "u1", "is_admin": False}
        await require_connector_creation(user, db)
        db.user_can_create_datasource.assert_awaited_once_with(user, [PROJECT_ID])

    async def test_a_token_of_one_project_counts_that_project_only(self):
        other = str(uuid4())
        db = self._db(
            list_member_project_ids=AsyncMock(
                return_value=[UUID(PROJECT_ID), UUID(other)]
            )
        )
        user = {"id": "u1", "is_admin": False, "scopes": [f"project:{PROJECT_ID}"]}
        await require_connector_creation(user, db)
        db.user_can_create_datasource.assert_awaited_once_with(user, [PROJECT_ID])

    async def test_the_refusal_is_plain_text_that_names_the_way_out(self):
        db = self._db(user_can_create_datasource=AsyncMock(return_value=False))
        with pytest.raises(HTTPException) as refused:
            await require_connector_creation({"id": "u1"}, db)
        assert refused.value.status_code == 403
        assert refused.value.detail == REFUSAL

    async def test_nobody_is_refused(self):
        db = self._db()
        with pytest.raises(HTTPException) as refused:
            await require_connector_creation(None, db)
        assert refused.value.status_code == 403
        db.user_can_create_datasource.assert_not_awaited()

    async def test_a_failed_read_of_the_projects_is_a_no(self):
        # A Deny on one of them would go unseen.
        db = self._db(
            list_member_project_ids=AsyncMock(side_effect=RuntimeError("db down"))
        )
        with pytest.raises(HTTPException) as refused:
            await require_connector_creation({"id": "u1"}, db)
        assert refused.value.status_code == 403
        assert refused.value.detail == REFUSAL


def _route_deps(user: dict, db) -> DatasourcesDependencies:
    """The connector router's collaborators, as the application composes them."""
    return DatasourcesDependencies(
        store=db,
        operations=DatasourceDependencies(
            store=db,
            vector_db=MagicMock(),
            knowledge_index=KnowledgeIndexDependencies(
                store=db,
                vector_db=MagicMock(),
                gitea_client=MagicMock(),
                logger=MagicMock(),
                tasks=KbDatasourceTaskRegistry(),
                inject_system_kb_embedding_profile=AsyncMock(return_value=None),
            ),
            mcp_datasources_enabled=lambda: True,
            validate_mcp_datasource=datasource_config.validate_mcp_datasource,
            connector_drivers=builtin_connector_drivers(),
        ),
        require_approved_user=AsyncMock(return_value=user),
        require_datasource_owner=AsyncMock(
            return_value=(user, _connector_row(user["id"]))
        ),
    )


def _connector_row(owner, **over) -> dict:
    row = {
        "id": "11111111-1111-1111-1111-111111111111",
        "name": "Mine",
        "description": None,
        "type": "repository",
        "connection_url": "https://github.com/me/mine",
        "credentials": {},
        "config": {},
        "job_id": None,
        "cli_hint": None,
        "default_branch": None,
        "created_by": owner,
        "is_global": False,
        "read_only": None,
        "scope_mode": "all",
        "auto_attach": False,
        "policy_revision": 1,
        "created_at": "2026-12-30T00:00:00Z",
        "updated_at": "2026-12-30T00:00:00Z",
    }
    row.update(over)
    return row


def _body(**over) -> DatasourceCreate:
    fields = {
        "name": "Mine",
        "type": "repository",
        "connection_url": "https://github.com/me/mine",
    }
    fields.update(over)
    return DatasourceCreate(**fields)


class TestCreateOverTheApi:
    async def test_without_the_right_nothing_is_stored(
        self, user_a, fake_db, fake_request
    ):
        fake_db.user_can_create_datasource = AsyncMock(return_value=False)
        fake_db.create_datasource = AsyncMock()
        with pytest.raises(HTTPException) as refused:
            await create_datasource(
                _body(), fake_request, dependencies=_route_deps(user_a, fake_db)
            )
        assert refused.value.status_code == 403
        assert refused.value.detail == REFUSAL
        fake_db.create_datasource.assert_not_awaited()

    async def test_with_the_right_it_is_stored(self, user_a, fake_db, fake_request):
        fake_db.user_can_create_datasource = AsyncMock(return_value=True)
        fake_db.create_datasource = AsyncMock(return_value=_connector_row(user_a["id"]))
        await create_datasource(
            _body(), fake_request, dependencies=_route_deps(user_a, fake_db)
        )
        fake_db.create_datasource.assert_awaited_once()

    async def test_the_type_and_the_sign_in_come_first(
        self, user_a, fake_db, fake_request
    ):
        fake_db.user_can_create_datasource = AsyncMock(return_value=False)
        deps = _route_deps(user_a, fake_db)
        with pytest.raises(HTTPException) as refused:
            await create_datasource(
                _body(type="no-such-type"), fake_request, dependencies=deps
            )
        assert refused.value.status_code == 400

        deps.require_approved_user.side_effect = HTTPException(401, "Not signed in")
        with pytest.raises(HTTPException) as refused:
            await create_datasource(_body(), fake_request, dependencies=deps)
        assert refused.value.status_code == 401
        fake_db.user_can_create_datasource.assert_not_awaited()

    async def test_the_right_is_asked_before_the_right_to_publish(
        self, user_a, fake_db, fake_request
    ):
        fake_db.user_can_create_datasource = AsyncMock(return_value=False)
        fake_db.user_can_publish_datasource = AsyncMock(return_value=False)
        with pytest.raises(HTTPException) as refused:
            await create_datasource(
                _body(is_global=True),
                fake_request,
                dependencies=_route_deps(user_a, fake_db),
            )
        assert refused.value.detail == REFUSAL
        fake_db.user_can_publish_datasource.assert_not_awaited()


class TestAConnectorOneAlreadyHas:
    """Changing and deleting never ask for the right."""

    async def test_it_can_be_changed_without_the_right(
        self, user_a, fake_db, fake_request
    ):
        fake_db.user_can_create_datasource = AsyncMock(return_value=False)
        fake_db.update_datasource = AsyncMock(return_value=True)
        fake_db.get_datasource = AsyncMock(
            return_value=_connector_row(user_a["id"], name="Renamed")
        )
        fake_db.list_datasource_projects = AsyncMock(return_value=[])
        changed = await update_datasource(
            fake_request,
            "11111111-1111-1111-1111-111111111111",
            DatasourceUpdate(name="Renamed"),
            dependencies=_route_deps(user_a, fake_db),
        )
        assert changed["name"] == "Renamed"
        fake_db.user_can_create_datasource.assert_not_awaited()

    async def test_it_can_be_deleted_without_the_right(
        self, user_a, fake_db, fake_request
    ):
        fake_db.user_can_create_datasource = AsyncMock(return_value=False)
        fake_db.delete_datasource = AsyncMock(return_value=True)
        await delete_datasource(
            fake_request,
            "11111111-1111-1111-1111-111111111111",
            dependencies=_route_deps(user_a, fake_db),
        )
        fake_db.delete_datasource.assert_awaited_once()
        fake_db.user_can_create_datasource.assert_not_awaited()


def _provisioning(store) -> project_provisioning.ProjectProvisioningDependencies:
    return project_provisioning.ProjectProvisioningDependencies(
        store=store,
        forge=MagicMock(is_initialized=False),
        keycloak_groups=MagicMock(),
        main_cloud_router=MagicMock(),
        logger=MagicMock(),
        repair=project_provisioning.ProjectRepairState(),
        knowledge_index=MagicMock(),
    )


class TestAProjectsKnowledgeRepository:
    WITH_TOKEN = ExternalKnowledgeBase(
        repo_url="https://github.com/acme/vault.git", token="ghp_inline"
    )

    async def test_an_address_with_a_token_needs_the_right(self, user_a, fake_db):
        fake_db.user_can_create_datasource = AsyncMock(return_value=False)
        with pytest.raises(HTTPException) as refused:
            await project_provisioning.plan_external_kb_vault(
                self.WITH_TOKEN, caller=user_a, dependencies=_provisioning(fake_db)
            )
        assert refused.value.status_code == 403
        assert refused.value.detail == REFUSAL

    async def test_with_the_right_it_is_planned(self, user_a, fake_db):
        fake_db.user_can_create_datasource = AsyncMock(return_value=True)
        plan = await project_provisioning.plan_external_kb_vault(
            self.WITH_TOKEN, caller=user_a, dependencies=_provisioning(fake_db)
        )
        assert plan.datasource_id is None

    async def test_a_connector_one_already_has_does_not(self, user_a, fake_db):
        connector_id = str(uuid4())
        fake_db.user_can_create_datasource = AsyncMock(return_value=False)
        fake_db.get_datasource = AsyncMock(
            return_value=_connector_row(
                user_a["id"],
                id=connector_id,
                type="kb",
                credentials={"token": "ghp_live"},
                config={"root_path": "knowledge"},
            )
        )
        fake_db.list_datasource_projects = AsyncMock(return_value=[])
        plan = await project_provisioning.plan_external_kb_vault(
            ExternalKnowledgeBase(datasource_id=connector_id),
            caller=user_a,
            dependencies=_provisioning(fake_db),
        )
        assert plan.datasource_id == connector_id
        fake_db.user_can_create_datasource.assert_not_awaited()


class TestWhatSrwMakesItself:
    async def test_a_new_projects_own_connectors_never_ask(self):
        """Its knowledge base and its memories, for an owner without the right."""
        store = MagicMock()
        store.user_can_create_datasource = AsyncMock(return_value=False)
        store.connector_drivers = builtin_connector_drivers()
        store.get_datasource_by_managed_key = AsyncMock(return_value=None)
        store.create_datasource = AsyncMock(
            side_effect=lambda **kwargs: {"id": uuid4(), "type": kwargs["ds_type"]}
        )
        await project_provisioning.create_knowledge_connector(
            store, {"id": PROJECT_ID, "name": "Atlas"}, str(uuid4())
        )
        made = [call.kwargs["ds_type"] for call in store.create_datasource.mock_calls]
        assert made == [memory_connectors.MEMORY_TYPE, "kb"]
        store.user_can_create_datasource.assert_not_awaited()
