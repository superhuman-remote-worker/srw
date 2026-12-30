"""R1.B06 lane B — the session create funnel and the session list.

``create_thread`` is the only path that raises a session, so its refusals are
the contract this file characterizes: every branch that returns something other
than a created thread, in the order it is reached, plus the two ordering
properties an extraction could plausibly have broken (scope is authorized
before any account work; Gitea/cloud setup is awaited before an agent is
assigned).
"""

from __future__ import annotations

import asyncio
import contextlib
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import HTTPException
from pydantic import ValidationError

from orchestrator.database.postgres import (
    DatasourceMaterializationAuthorizationError,
    DatasourcePolicyConflictError,
)
from orchestrator.routers import thread_admission as admission_router
from orchestrator.schemas.thread_admission import (
    ThreadCreateRequest,
    TrustedThreadSeed,
)
from orchestrator.schemas.agent_child_threads import AgentThreadCreateRequest
from orchestrator.services import thread_admission as ta
from orchestrator.services.default_experts import ExpertSelection

THREAD = "11111111-1111-4111-8111-111111111111"
GENERATION = "22222222-2222-4222-8222-222222222222"
PROJECT = "33333333-3333-4333-8333-333333333333"
OTHER_PROJECT = "44444444-4444-4444-8444-444444444444"
USER = {"id": "55555555-5555-4555-8555-555555555555", "is_admin": False}
ONE_PROJECT_DETAIL = (
    "A Session can belong to one project at most. Pick one project, or none."
)


@pytest.fixture(autouse=True)
def _container_sessions(monkeypatch):
    """Slice A2b: an unpinned Session's tier comes from the defaults chain,
    not the account preference. These flows exercise container Sessions, so
    the installation supplies that tier."""
    monkeypatch.setenv("WORKSPACE_DEFAULTS", '{"sessions": "container"}')
    monkeypatch.delenv("WORKSPACE_BUILTIN_TEMPLATES", raising=False)


def _created_thread(**over: Any) -> dict[str, Any]:
    row = {
        "id": THREAD,
        "runtime_generation": GENERATION,
        "runtime_retirement_token": None,
        "status": "created",
        "metadata": {},
        "agent_id": None,
        "runtime_attach_token": None,
    }
    row.update(over)
    return row


def _lock():
    @contextlib.asynccontextmanager
    async def _scope(_thread_id: str):
        yield None

    return _scope


def _unavailable_provisioner() -> SimpleNamespace:
    return SimpleNamespace(is_available=False, in_cluster=False)


def _deps(**over: Any) -> ta.ThreadAdmissionDependencies:
    store_over = over.pop("store", {})
    store = SimpleNamespace(
        fetchrow=AsyncMock(return_value=None),
        get_user_settings=AsyncMock(return_value={}),
        get_thread=AsyncMock(return_value=_created_thread()),
        create_thread=AsyncMock(return_value=THREAD),
        get_officer_thread_for_project=AsyncMock(return_value=None),
        register_project_officer_thread=AsyncMock(return_value={}),
        decommission_project_officer=AsyncMock(),
        list_thread_mounts=AsyncMock(return_value=[]),
        list_threads=AsyncMock(return_value={"threads": [], "next_cursor": None}),
        merge_thread_workspace_context=AsyncMock(),
        bind_thread_managed_repository=AsyncMock(return_value=True),
        update_thread_main_cloud=AsyncMock(),
        thread_advisory_lock=_lock(),
        # The policy reads behind an omitted connector list (the session's
        # own connectors): an approved member with none.
        get_user=AsyncMock(return_value={"id": USER["id"], "is_approved": True}),
        user_is_member_of_projects=AsyncMock(return_value=True),
        list_default_datasource_candidates=AsyncMock(return_value=[]),
        # The selection's connectors with access levels (main cloud slice 5):
        # none, unless a test attaches the project's cloud folder.
        resolve_datasources_for_thread=AsyncMock(return_value=[]),
        get_user_project_roles=AsyncMock(return_value={}),
        # A protected folder's project (its frozen source's target), and
        # the protected session's folder the engage reads back.
        get_project=AsyncMock(return_value={"id": PROJECT, "name": "Atlas"}),
        list_protected_selection_rows=AsyncMock(return_value=[]),
    )
    for key, value in store_over.items():
        setattr(store, key, value)

    fields: dict[str, Any] = dict(
        store=store,
        gitea_client=SimpleNamespace(is_initialized=False, is_configured=False),
        main_cloud_router=SimpleNamespace(
            active_instance_id=None, for_owner=MagicMock()
        ),
        agent_provisioner=_unavailable_provisioner(),
        container_provisioner=_unavailable_provisioner(),
        docker_provisioner=_unavailable_provisioner(),
        persistent_provisioner=_unavailable_provisioner(),
        vm_provisioner=SimpleNamespace(is_available=True),
        enforce_readiness_gate=AsyncMock(),
        require_approved_user=AsyncMock(return_value=USER),
        is_experts_db_enabled=MagicMock(return_value=False),
        user_experts_enabled=AsyncMock(return_value=False),
        datasource_defaults_on_omission=MagicMock(return_value=False),
        is_protected_cloud_mode_enabled=MagicMock(return_value=True),
        authorize_thread_project_ids=AsyncMock(side_effect=lambda _u, ids: list(ids)),
        authorize_thread_datasource_selection=AsyncMock(
            side_effect=lambda _u, ids, **_kw: (list(ids), {})
        ),
        resolve_session_account_defaults=AsyncMock(
            return_value={"workspace": {"backend": "sandbox"}}
        ),
        prefetch_roster_refs=AsyncMock(return_value=None),
        resolve_thread_execution_lane=MagicMock(return_value="pinned"),
        enforce_session_create_grants=AsyncMock(),
        check_vm_permission=AsyncMock(),
        resolve_cloud_session_url=MagicMock(return_value=None),
        validated_post_owned_officer_create_fragment=MagicMock(return_value=None),
        enforce_officer_auto_pull_release=MagicMock(),
        can_manage_project_officer=AsyncMock(return_value=True),
        find_open_conference_thread=AsyncMock(return_value=None),
        inherit_conference_brain=MagicMock(return_value=[]),
        hold_officer_for_conference=AsyncMock(),
        provision_commissioned_officer=AsyncMock(),
        end_thread_flow=AsyncMock(return_value={}),
        schedule_stateless_workspace_ensure=MagicMock(),
        schedule_protected_engage=MagicMock(),
        record_protected_error=AsyncMock(),
        find_idle_persistent_agent=AsyncMock(return_value=None),
        send_session_attach=AsyncMock(return_value=True),
        provision_or_assign=AsyncMock(),
        redact_thread_metadata=MagicMock(side_effect=lambda t: t),
        bundled_expert_exists=MagicMock(return_value=True),
        srw_image=MagicMock(return_value="installed:1"),
    )
    fields.update(over)
    return ta.ThreadAdmissionDependencies(**fields)


async def _plan(body: ThreadCreateRequest, deps: ta.ThreadAdmissionDependencies):
    return await ta.resolve_thread_creation_plan(body, USER, dependencies=deps)


#: The project's own cloud folder connector (main cloud slice 3).
FOLDER = "66666666-6666-4666-8666-666666666666"


def _folder_row() -> dict[str, Any]:
    return {
        "id": FOLDER,
        "name": "Atlas cloud folder",
        "type": "cloud_folder",
        "managed_key": f"project-cloud:{PROJECT}",
        "created_by": USER["id"],
        "is_global": False,
        "read_only": None,
        "project_read_only": None,
        "project_access": None,
        "config": {
            "folder_kind": "project",
            "project_id": PROJECT,
            "backend_id": "nextcloud",
            "backend_instance_id": GENERATION,
            "folder_handle": (
                '{"backend": "nextcloud", "native_id": "7", '
                '"vendor_meta": {"mountpoint": "Atlas"}}'
            ),
        },
    }


def _protected_body(**fields: Any) -> ThreadCreateRequest:
    """The legacy alias, on a session of the project with its folder."""
    return ThreadCreateRequest(
        project_id=PROJECT, datasource_ids=[FOLDER], protected_cloud=True, **fields
    )


def _folder_deps(**over: Any) -> ta.ThreadAdmissionDependencies:
    store = over.pop("store", {})
    store.setdefault(
        "resolve_datasources_for_thread", AsyncMock(return_value=[_folder_row()])
    )
    return _deps(store=store, **over)


# =============================================================================
# The pure override rebuild
# =============================================================================


class TestConfigOverrideRebuild:
    def test_top_level_fields_land_in_the_llm_block(self):
        override, ignored = ta.build_session_config_override(
            ThreadCreateRequest(model="m", temperature=0.3, reasoning_level="high"),
            user_id=USER["id"],
            dependencies=_deps(),
        )
        assert override["llm"] == {
            "model": "m",
            "temperature": 0.3,
            "reasoning_level": "high",
        }
        assert ignored == []

    def test_a_bad_reasoning_level_is_a_400_not_a_silent_drop(self):
        with pytest.raises(HTTPException) as exc:
            ta.build_session_config_override(
                ThreadCreateRequest(reasoning_level="ludicrous"),
                user_id=USER["id"],
                dependencies=_deps(),
            )
        assert exc.value.status_code == 400

    def test_nested_llm_keys_are_bridged_and_top_level_still_wins(self):
        override, _ = ta.build_session_config_override(
            ThreadCreateRequest(
                model="top",
                config_override={"llm": {"model": "nested", "reasoning_level": "max"}},
            ),
            user_id=USER["id"],
            dependencies=_deps(),
        )
        assert override["llm"]["model"] == "top"
        assert override["llm"]["reasoning_level"] == "max"

    def test_the_delegation_gate_is_carried_with_the_tool_names(self):
        override, _ = ta.build_session_config_override(
            ThreadCreateRequest(
                config_override={
                    "delegation": {"enabled": True},
                    "tools": {"delegation": ["delegate_agent"]},
                }
            ),
            user_id=USER["id"],
            dependencies=_deps(),
        )
        assert override["delegation"]["enabled"] is True
        assert override["tools"]["delegation"] == ["delegate_agent"]

    def test_permission_mode_reaches_the_agent_through_the_override(self):
        override, _ = ta.build_session_config_override(
            ThreadCreateRequest(permission_mode="autonomous"),
            user_id=USER["id"],
            dependencies=_deps(),
        )
        assert override["interactive"]["permission_mode"] == "autonomous"

    @pytest.mark.parametrize("mode", ["read_only", "auto_accept", "autonomous", None])
    def test_valid_permission_modes_and_none_are_accepted(self, mode):
        assert ThreadCreateRequest(permission_mode=mode).permission_mode == mode

    def test_unknown_permission_mode_is_rejected_naming_the_allowed_values(self):
        with pytest.raises(ValidationError) as exc:
            ThreadCreateRequest(permission_mode="default")
        text = str(exc.value)
        for allowed in ("read_only", "auto_accept", "autonomous"):
            assert allowed in text

    @pytest.mark.parametrize("mode", ["read_only", "auto_accept", "autonomous"])
    def test_child_thread_schema_accepts_valid_permission_modes(self, mode):
        assert AgentThreadCreateRequest(permission_mode=mode).permission_mode == mode

    def test_child_thread_schema_rejects_unknown_permission_mode(self):
        with pytest.raises(ValidationError) as exc:
            AgentThreadCreateRequest(permission_mode="default")
        text = str(exc.value)
        for allowed in ("read_only", "auto_accept", "autonomous"):
            assert allowed in text

    def test_the_workspace_tier_is_honored_at_create(self):
        override, _ = ta.build_session_config_override(
            ThreadCreateRequest(config_override={"workspace": {"backend": "virtual"}}),
            user_id=USER["id"],
            dependencies=_deps(),
        )
        assert override["workspace"]["backend"] == "virtual"

    @pytest.mark.parametrize("key", ["container", "sandbox"])
    def test_workspace_container_or_sandbox_is_refused_at_create(self, key):
        """Container image/resources come only from the selected
        WorkspaceTemplate; a caller-authored ``workspace.container`` (the old
        side door) or ``workspace.sandbox`` (the template's rendered form) is
        refused here, at the New Session create boundary."""
        with pytest.raises(HTTPException) as exc:
            ta.build_session_config_override(
                ThreadCreateRequest(
                    config_override={
                        "workspace": {key: {"image": "registry.example/x:1"}}
                    }
                ),
                user_id=USER["id"],
                dependencies=_deps(),
            )
        assert exc.value.status_code == 422
        assert (
            "are no longer supported. Put the image and resources in a "
            "WorkspaceTemplate" in exc.value.detail
        )

    def test_an_unknown_nested_key_is_reported_rather_than_dropped_silently(self):
        override, ignored = ta.build_session_config_override(
            ThreadCreateRequest(config_override={"memory": {"enabled": False}}),
            user_id=USER["id"],
            dependencies=_deps(),
        )
        assert "memory" not in override
        assert ignored == ["memory.enabled"]

    def test_the_trusted_post_fragment_is_never_reported_as_an_ignored_key(self):
        body = ThreadCreateRequest(config_override={"officer": {"enabled": True}})
        object.__setattr__(body, "_officer_post_config_snapshot", {"auto_pull": True})
        deps = _deps(
            validated_post_owned_officer_create_fragment=MagicMock(
                return_value={"auto_pull": True}
            )
        )
        override, ignored = ta.build_session_config_override(
            body, user_id=USER["id"], dependencies=deps
        )
        assert override["officer"]["auto_pull"] is True
        assert ignored == []


# =============================================================================
# Connector selection origin
# =============================================================================


class TestDatasourceSelection:
    @pytest.mark.asyncio
    async def test_an_explicit_empty_array_is_authoritative(self):
        deps = _deps()
        ids, revisions, provenance = await ta.select_thread_datasources(
            ThreadCreateRequest(datasource_ids=[]),
            USER,
            thread_backend="sandbox",
            effective_project_ids=[],
            dependencies=deps,
        )
        assert ids == [] and revisions == {}
        assert provenance["origin"] == "explicit"
        deps.authorize_thread_datasource_selection.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_omission_without_the_gate_selects_the_sessions_own(
        self, monkeypatch
    ):
        from orchestrator.services import datasource_policy

        resolver = AsyncMock(return_value=(["kb", "cloud"], {"kb": 1, "cloud": 3}))
        monkeypatch.setattr(datasource_policy, "default_datasource_selection", resolver)
        deps = _deps()
        ids, revisions, provenance = await ta.select_thread_datasources(
            ThreadCreateRequest(),
            USER,
            thread_backend="sandbox",
            effective_project_ids=[PROJECT],
            dependencies=deps,
        )
        assert ids == ["kb", "cloud"] and revisions == {"kb": 1, "cloud": 3}
        assert provenance["origin"] == "native_default"
        resolver.assert_awaited_once_with(
            deps.store,
            USER["id"],
            [PROJECT],
            "sandbox",
            execution_kind="session",
            native_only=True,
        )
        deps.authorize_thread_datasource_selection.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_defaults_are_resolved_when_the_caller_asks(self, monkeypatch):
        from orchestrator.services import datasource_policy

        resolver = AsyncMock(return_value=(["d1"], {"d1": 2}))
        monkeypatch.setattr(datasource_policy, "default_datasource_selection", resolver)
        deps = _deps()
        ids, revisions, provenance = await ta.select_thread_datasources(
            ThreadCreateRequest(use_datasource_defaults=True),
            USER,
            thread_backend="sandbox",
            effective_project_ids=[PROJECT],
            dependencies=deps,
        )
        assert ids == ["d1"] and revisions == {"d1": 2}
        assert provenance["origin"] == "default"
        assert provenance["creation_path"] == "persistent_thread_rest"
        resolver.assert_awaited_once_with(
            deps.store,
            USER["id"],
            [PROJECT],
            "sandbox",
            execution_kind="session",
            native_only=False,
        )

    @pytest.mark.asyncio
    async def test_an_unavailable_default_is_the_generic_403(self, monkeypatch):
        from orchestrator.services import datasource_policy
        from orchestrator.services.datasource_policy import DatasourceUnavailableError

        async def _boom(*_a, **_kw):
            raise DatasourceUnavailableError()

        monkeypatch.setattr(datasource_policy, "default_datasource_selection", _boom)
        with pytest.raises(HTTPException) as exc:
            await ta.select_thread_datasources(
                ThreadCreateRequest(use_datasource_defaults=True),
                USER,
                thread_backend="sandbox",
                effective_project_ids=[],
                dependencies=_deps(),
            )
        assert exc.value.status_code == 403
        assert exc.value.detail == "One or more selected connectors are unavailable"


# =============================================================================
# Admission decisions and refusals
# =============================================================================


class TestCreationPlan:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("entrypoint", ["preview", "create"])
    async def test_projectless_background_officer_is_refused_before_insert(
        self, monkeypatch, entrypoint
    ):
        deps = _deps()
        monkeypatch.setattr(
            admission_router, "get_thread_admission_dependencies", lambda _request: deps
        )
        body = ThreadCreateRequest(config_override={"officer": {"enabled": True}})

        with pytest.raises(HTTPException) as exc:
            if entrypoint == "preview":
                await admission_router.preview_thread_creation(body, MagicMock())
            else:
                await admission_router.create_thread(body, MagicMock())

        assert exc.value.status_code == 400
        assert "exactly one project" in exc.value.detail
        deps.store.create_thread.assert_not_awaited()
        deps.provision_or_assign.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("source", ["account", "expert"])
    async def test_inherited_background_officer_requires_one_project(
        self, monkeypatch, source
    ):
        deps = _deps()
        if source == "account":
            deps.resolve_session_account_defaults.return_value = {
                "workspace": {"backend": "sandbox"},
                "officer": {"enabled": True},
            }
        else:
            monkeypatch.setattr(
                ta,
                "resolve_root_expert",
                AsyncMock(
                    return_value=ExpertSelection(
                        expert={
                            "id": "expert-1",
                            "config": {"officer": {"enabled": True}},
                        },
                        source="application",
                    )
                ),
            )
            deps.is_experts_db_enabled.return_value = True
            deps.user_experts_enabled.return_value = True

        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(), deps)

        assert exc.value.status_code == 400
        assert "exactly one project" in exc.value.detail

    @pytest.mark.asyncio
    async def test_disabled_inherited_officer_stays_ordinary(self):
        deps = _deps(
            resolve_session_account_defaults=AsyncMock(
                return_value={"officer": {"enabled": True}}
            )
        )
        body = ThreadCreateRequest(config_override={"officer": {"enabled": False}})

        plan = await _plan(body, deps)

        assert plan.effective_project_ids == []
        assert plan.officer_requested is False

    @pytest.mark.asyncio
    async def test_a_legacy_primary_cannot_smuggle_a_second_project_into_an_officer(
        self,
    ):
        body = ThreadCreateRequest(
            project_id=PROJECT,
            project_ids=[PROJECT, OTHER_PROJECT],
            config_override={"officer": {"enabled": True}},
        )
        object.__setattr__(body, "_officer_post_config_snapshot", {})
        deps = _deps()

        with pytest.raises(HTTPException) as exc:
            await _plan(body, deps)

        assert exc.value.status_code == 422
        assert exc.value.detail == ONE_PROJECT_DETAIL
        deps.store.create_thread.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("entrypoint", ["preview", "create"])
    @pytest.mark.parametrize(
        "projects",
        [
            {"project_ids": [PROJECT, OTHER_PROJECT]},
            {"project_id": PROJECT, "project_ids": [OTHER_PROJECT]},
        ],
        ids=["two_project_ids", "project_id_plus_another"],
    )
    async def test_two_projects_are_refused_before_any_account_work(
        self, monkeypatch, entrypoint, projects
    ):
        deps = _deps()
        monkeypatch.setattr(
            admission_router, "get_thread_admission_dependencies", lambda _request: deps
        )
        body = ThreadCreateRequest(**projects)

        with pytest.raises(HTTPException) as exc:
            if entrypoint == "preview":
                await admission_router.preview_thread_creation(body, MagicMock())
            else:
                await admission_router.create_thread(body, MagicMock())

        assert exc.value.status_code == 422
        assert exc.value.detail == ONE_PROJECT_DETAIL
        deps.authorize_thread_project_ids.assert_not_awaited()
        deps.store.get_user_settings.assert_not_awaited()
        deps.resolve_session_account_defaults.assert_not_awaited()
        deps.store.create_thread.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_one_project_is_the_primary_and_writes_no_mount_row(self):
        """A one-project Session gets that project as threads.project_id: the
        server adds no personal project beside it. Its cloud folders are its
        connectors, so no thread_mounts row is written (main cloud slice 8):
        this store has no writer to call."""
        body = ThreadCreateRequest(project_ids=[OTHER_PROJECT])
        deps = _deps()

        plan = await _plan(body, deps)
        await ta.commit_thread_creation(plan, body, USER, dependencies=deps)

        assert plan.effective_project_ids == [OTHER_PROJECT]
        assert plan.primary_project_id == OTHER_PROJECT
        assert plan.create_kwargs["project_id"] == OTHER_PROJECT
        assert not hasattr(deps, "build_thread_mount_rows")
        assert not hasattr(deps.store, "replace_thread_mounts")

    @pytest.mark.asyncio
    async def test_scope_is_authorized_before_any_account_work(self):
        deps = _deps(
            authorize_thread_project_ids=AsyncMock(
                side_effect=HTTPException(status_code=403, detail="nope")
            )
        )
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(project_ids=[PROJECT]), deps)
        assert exc.value.status_code == 403
        deps.store.get_user_settings.assert_not_awaited()
        deps.resolve_session_account_defaults.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_expert_id_cannot_be_combined_with_a_bundled_config_name(self):
        with pytest.raises(HTTPException) as exc:
            await _plan(
                ThreadCreateRequest(expert_id="e-1", config_name="scholar"), _deps()
            )
        assert exc.value.status_code == 400
        assert "select one expert source" in exc.value.detail

    @pytest.mark.asyncio
    async def test_expert_selection_error_is_422(self, monkeypatch):
        from orchestrator.services.default_experts import ExpertSelectionError

        monkeypatch.setattr(
            ta, "resolve_root_expert", AsyncMock(side_effect=ExpertSelectionError("x"))
        )
        deps = _deps(
            is_experts_db_enabled=MagicMock(return_value=True),
            user_experts_enabled=AsyncMock(return_value=True),
        )
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(), deps)
        assert exc.value.status_code == 422

    @pytest.mark.asyncio
    async def test_no_default_expert_is_503(self, monkeypatch):
        from orchestrator.services.default_experts import DefaultExpertUnavailable

        monkeypatch.setattr(
            ta,
            "resolve_root_expert",
            AsyncMock(side_effect=DefaultExpertUnavailable("none seeded")),
        )
        deps = _deps(
            is_experts_db_enabled=MagicMock(return_value=True),
            user_experts_enabled=AsyncMock(return_value=True),
        )
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(), deps)
        assert exc.value.status_code == 503

    @pytest.mark.asyncio
    async def test_a_plain_session_resolves_to_sandbox_on_the_pinned_lane(self):
        plan = await _plan(ThreadCreateRequest(title="t"), _deps())
        assert plan.thread_backend == "sandbox"
        assert plan.execution_lane == "pinned"
        assert plan.lite_session is False and plan.vm_session is False
        assert plan.create_kwargs["config_name"] == "session_base"
        assert plan.create_kwargs["permission_mode"] == "read_only"

    @pytest.mark.asyncio
    async def test_a_new_session_follows_the_connector_rule_from_birth(self):
        """Main cloud slice 3: its cloud folders are its attached connectors,
        so it never converts and End rebuilds that rule."""
        plan = await _plan(ThreadCreateRequest(), _deps())
        metadata = plan.create_kwargs["initial_metadata"]
        assert metadata["cloud_mount_rule"] == "connectors"

    @pytest.mark.asyncio
    async def test_protected_cloud_requires_the_container_tier(self):
        body = _protected_body(config_override={"workspace": {"backend": "virtual"}})
        with pytest.raises(HTTPException) as exc:
            await _plan(body, _folder_deps())
        assert exc.value.status_code == 422
        assert exc.value.detail["code"] == "protected_cloud_unsupported_workspace"

    @pytest.mark.asyncio
    async def test_protected_cloud_is_refused_for_the_officer_runtime(self):
        body = _protected_body(config_override={"officer": {"enabled": True}})
        # A commission reaches the connector selection, where a protected
        # folder is known (main cloud slice 5).
        body._officer_post_config_snapshot = {}
        with pytest.raises(HTTPException) as exc:
            await _plan(body, _folder_deps())
        assert exc.value.status_code == 422
        assert exc.value.detail["code"] == "protected_cloud_unsupported_session_class"

    @pytest.mark.asyncio
    async def test_protected_cloud_stays_pinned_even_when_stateless_is_admitted(self):
        deps = _folder_deps(
            resolve_thread_execution_lane=MagicMock(return_value="stateless")
        )
        plan = await _plan(_protected_body(), deps)
        assert plan.execution_lane == "pinned"
        assert plan.create_kwargs["initial_metadata"]["protected_cloud"] is True
        assert plan.create_kwargs["initial_metadata"]["datasource_access"] == {
            FOLDER: "protected"
        }

    @pytest.mark.asyncio
    async def test_a_hand_rolled_post_owned_key_is_refused_at_the_request_boundary(
        self,
    ):
        body = ThreadCreateRequest(
            config_override={"officer": {"enabled": True, "auto_pull": True}}
        )
        with pytest.raises(HTTPException) as exc:
            await _plan(body, _deps())
        assert exc.value.status_code == 400
        assert "auto_pull" in exc.value.detail

    @pytest.mark.asyncio
    async def test_an_inherited_post_owned_key_is_refused_on_the_resolved_config(
        self, monkeypatch
    ):
        """An expert/account/project default must not bypass the Post either."""

        def _fake_resolve(*, capture, **_kw):
            capture["merged_fragment"] = {
                "officer": {"enabled": True, "auto_pull": True},
                "workspace": {"backend": "sandbox"},
            }

        monkeypatch.setattr(ta, "resolve_config", _fake_resolve)
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(), _deps())
        assert exc.value.status_code == 400
        assert "durable Officer" in exc.value.detail

    @pytest.mark.asyncio
    async def test_an_inherited_auto_pull_is_release_fenced(self, monkeypatch):
        def _fake_resolve(*, capture, **_kw):
            capture["merged_fragment"] = {
                "officer": {"enabled": True, "auto_pull": True},
                "workspace": {"backend": "sandbox"},
            }

        monkeypatch.setattr(ta, "resolve_config", _fake_resolve)
        deps = _deps(
            enforce_officer_auto_pull_release=MagicMock(
                side_effect=HTTPException(status_code=409, detail="not released")
            )
        )
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(), deps)
        assert exc.value.status_code == 409
        deps.enforce_officer_auto_pull_release.assert_called_once_with(True)

    @pytest.mark.asyncio
    async def test_single_project_server_owned_commission_keeps_post_authority(self):
        body = ThreadCreateRequest(
            project_id=PROJECT, config_override={"officer": {"enabled": True}}
        )
        object.__setattr__(body, "_officer_post_config_snapshot", {})
        deps = _deps()

        plan = await _plan(body, deps)

        assert plan.effective_project_ids == [PROJECT]
        assert plan.officer_requested is True
        assert plan.explicit_officer_commission is True
        deps.can_manage_project_officer.assert_awaited_once_with(USER, PROJECT)

    @pytest.mark.asyncio
    async def test_a_conference_needs_exactly_one_project(self):
        body = ThreadCreateRequest(config_override={"officer": {"conference": True}})
        with pytest.raises(HTTPException) as exc:
            await _plan(body, _deps())
        assert exc.value.status_code == 400
        assert "project-scoped" in exc.value.detail

    @pytest.mark.asyncio
    async def test_a_conference_re_checks_the_owner_role_at_the_server(self):
        body = ThreadCreateRequest(
            project_id=PROJECT, config_override={"officer": {"conference": True}}
        )
        deps = _deps(can_manage_project_officer=AsyncMock(return_value=False))
        with pytest.raises(HTTPException) as exc:
            await _plan(body, deps)
        assert exc.value.status_code == 403
        assert "conference" in exc.value.detail

    @pytest.mark.asyncio
    async def test_a_second_open_conference_is_409(self):
        body = ThreadCreateRequest(
            project_id=PROJECT, config_override={"officer": {"conference": True}}
        )
        deps = _deps(
            find_open_conference_thread=AsyncMock(return_value={"id": "other"})
        )
        with pytest.raises(HTTPException) as exc:
            await _plan(body, deps)
        assert exc.value.status_code == 409
        assert "conference_open" in exc.value.detail

    @pytest.mark.asyncio
    async def test_a_conference_inherits_the_standing_officers_brain(self):
        body = ThreadCreateRequest(
            project_id=PROJECT, config_override={"officer": {"conference": True}}
        )
        deps = _deps(inherit_conference_brain=MagicMock(return_value=["model"]))
        plan = await _plan(body, deps)
        deps.inherit_conference_brain.assert_called_once()
        assert plan.config_override["officer"]["conference"] is True

    @pytest.mark.asyncio
    async def test_an_officer_create_needs_the_owner_role(self):
        body = ThreadCreateRequest(
            project_id=PROJECT, config_override={"officer": {"enabled": True}}
        )
        deps = _deps(can_manage_project_officer=AsyncMock(return_value=False))
        with pytest.raises(HTTPException) as exc:
            await _plan(body, deps)
        assert exc.value.status_code == 403
        assert "Project owner" in exc.value.detail

    @pytest.mark.asyncio
    async def test_standing_officer_create_directs_owners_to_the_officers_tab(self):
        body = ThreadCreateRequest(
            project_id=PROJECT, config_override={"officer": {"enabled": True}}
        )
        with pytest.raises(HTTPException) as exc:
            await _plan(body, _deps())
        assert exc.value.status_code == 400
        assert "Officers tab" in exc.value.detail

    @pytest.mark.asyncio
    async def test_a_held_post_refuses_a_second_officer(self):
        body = ThreadCreateRequest(
            project_id=PROJECT, config_override={"officer": {"enabled": True}}
        )
        object.__setattr__(body, "_officer_post_config_snapshot", {})
        deps = _deps(
            validated_post_owned_officer_create_fragment=MagicMock(return_value={}),
            store={
                "get_officer_thread_for_project": AsyncMock(return_value={"id": "x"})
            },
        )
        with pytest.raises(HTTPException) as exc:
            await _plan(body, deps)
        assert exc.value.status_code == 409
        assert "already commissioned" in exc.value.detail

    @pytest.mark.asyncio
    async def test_a_vm_session_without_a_provisioner_is_503(self):
        body = ThreadCreateRequest(config_override={"workspace": {"backend": "vm"}})
        deps = _deps(vm_provisioner=SimpleNamespace(is_available=False))
        with pytest.raises(HTTPException) as exc:
            await _plan(body, deps)
        assert exc.value.status_code == 503
        deps.check_vm_permission.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_grants_are_enforced_on_the_resolved_config_before_the_insert(self):
        deps = _deps(
            enforce_session_create_grants=AsyncMock(
                side_effect=HTTPException(status_code=422, detail="grant denied")
            )
        )
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(), deps)
        assert exc.value.status_code == 422
        deps.store.create_thread.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_stateless_k8s_thread_commits_its_create_nonce(self):
        deps = _deps(
            resolve_thread_execution_lane=MagicMock(return_value="stateless"),
            container_provisioner=SimpleNamespace(is_available=True, in_cluster=True),
        )
        plan = await _plan(ThreadCreateRequest(), deps)
        creation = plan.create_kwargs["initial_metadata"]["workspace_container"]
        assert creation["provisioner"] == "k8s"
        assert creation["_runtime_creation"]["mode"] == "create"
        assert creation["_runtime_creation"]["attempted"] is False

    @pytest.mark.asyncio
    async def test_an_unsupported_trusted_seed_is_refused(self):
        body = ThreadCreateRequest()
        object.__setattr__(
            body,
            "_trusted_seed",
            TrustedThreadSeed(metadata={"anything_else": 1}, opening_event="e"),
        )
        with pytest.raises(RuntimeError, match="Unsupported trusted thread seed"):
            await _plan(body, _deps())

    @pytest.mark.asyncio
    async def test_a_review_seed_is_committed_with_the_opening_event(self):
        body = ThreadCreateRequest()
        object.__setattr__(
            body,
            "_trusted_seed",
            TrustedThreadSeed(
                metadata={"review_delivery": {"job": "j"}}, opening_event="hello"
            ),
        )
        plan = await _plan(body, _deps())
        assert plan.create_kwargs["initial_event"] == "hello"
        assert plan.create_kwargs["initial_metadata"]["review_delivery"] == {"job": "j"}


# =============================================================================
# Expert selection: the unified `expert` field and inline experts (creation UI
# slice S2)
# =============================================================================

DB_EXPERT = "66666666-6666-4666-8666-666666666666"


def _inline(**private: Any) -> dict[str, Any]:
    return {
        "inline": {
            "runtime": {
                "adapter": "srw/v1",
                "config": {
                    "config": {"interactive": {"permission_mode": "auto_accept"}},
                    "prompts": {"persona": "A terse pair programmer."},
                    **private,
                },
            }
        }
    }


def _experts_on(monkeypatch, **over: Any) -> tuple[Any, AsyncMock]:
    resolver = AsyncMock(
        return_value=ExpertSelection(
            expert={"id": DB_EXPERT, "config": {}}, source="explicit"
        )
    )
    monkeypatch.setattr(ta, "resolve_root_expert", resolver)
    deps = _deps(
        is_experts_db_enabled=MagicMock(return_value=True),
        user_experts_enabled=AsyncMock(return_value=True),
        **over,
    )
    return deps, resolver


class TestExpertSelection:
    @pytest.mark.asyncio
    async def test_an_inline_expert_is_frozen_without_identity_or_default(
        self, monkeypatch
    ):
        deps, resolver = _experts_on(monkeypatch)
        plan = await _plan(
            ThreadCreateRequest(expert=_inline(), expert_based_on="assistant"), deps
        )

        resolver.assert_not_awaited()
        assert plan.config_name == "session_base"
        assert plan.create_kwargs["config_name"] == "session_base"
        row = plan.create_kwargs["expert_row"]
        assert row["expert_type"] == "session"
        assert row["prompts"] == {"persona": "A terse pair programmer."}
        assert "id" not in row and "manifest_uid" not in row
        metadata = plan.create_kwargs["initial_metadata"]
        assert "expert_id" not in metadata
        assert metadata["expert_selection_source"] == "inline"
        assert metadata["expert_based_on"] == "assistant"
        # The create-time policy resolve read the inline definition: its
        # permission mode reaches the materialized thread column.
        assert plan.effective_create_config["interactive"]["permission_mode"] == (
            "auto_accept"
        )
        assert plan.create_kwargs["permission_mode"] == "auto_accept"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "selector",
        [{"expert_id": DB_EXPERT}, {"config_name": "scholar"}],
        ids=["expert_id", "config_name"],
    )
    async def test_an_inline_expert_cannot_be_combined_with_a_selector(
        self, monkeypatch, selector
    ):
        deps, resolver = _experts_on(monkeypatch)
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(expert=_inline(), **selector), deps)
        assert exc.value.status_code == 400
        assert "inline expert" in exc.value.detail
        resolver.assert_not_awaited()
        deps.resolve_session_account_defaults.assert_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "change,status,fragment",
        [
            ({"image": "example.invalid/other:1"}, 422, "installed harness"),
            ({"config": {"prompts": {"system": "x"}}}, 422, "Unknown prompt keys"),
            (
                {"config": {"config": {"llm": {"base_url": "https://evil"}}}},
                422,
                "credential",
            ),
        ],
    )
    async def test_inline_gates_refuse_before_the_policy_resolve(
        self, monkeypatch, change, status, fragment
    ):
        deps, resolver = _experts_on(monkeypatch)
        expert = _inline()
        runtime = expert["inline"]["runtime"]
        if "config" in change:
            runtime["config"].update(change["config"])
        else:
            runtime.update(change)
        resolve = MagicMock(side_effect=AssertionError("resolved an unvetted expert"))
        monkeypatch.setattr(ta, "resolve_config", resolve)
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(expert=expert), deps)
        assert exc.value.status_code == status
        assert fragment in str(exc.value.detail)
        resolve.assert_not_called()
        deps.store.create_thread.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_an_inline_expert_on_an_approved_image_is_told_to_save_it(
        self, monkeypatch
    ):
        approved = "example.invalid/h@sha256:" + "b" * 64
        deps, _resolver = _experts_on(
            monkeypatch,
            store={"manifest_approved_images": ({"name": "cc", "image": approved},)},
        )
        expert = _inline()
        expert["inline"]["runtime"]["image"] = approved
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(expert=expert), deps)
        assert exc.value.status_code == 422
        assert exc.value.detail == (
            "Inline Experts run the installed harness; save the Expert as a "
            "manifest resource to run an approved harness image."
        )
        deps.store.create_thread.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_uuid_expert_selects_the_db_expert(self, monkeypatch):
        deps, resolver = _experts_on(monkeypatch)
        plan = await _plan(
            ThreadCreateRequest(expert=DB_EXPERT, expert_based_on="ignored"), deps
        )
        assert resolver.await_args.kwargs["explicit_expert_id"] == DB_EXPERT
        metadata = plan.create_kwargs["initial_metadata"]
        assert metadata["expert_id"] == DB_EXPERT
        assert "expert_based_on" not in metadata
        assert "expert_row" not in plan.create_kwargs

    @pytest.mark.asyncio
    async def test_a_bundled_expert_slug_selects_the_bundled_expert(self, monkeypatch):
        deps, resolver = _experts_on(monkeypatch)
        plan = await _plan(ThreadCreateRequest(expert="assistant"), deps)
        resolver.assert_not_awaited()
        deps.bundled_expert_exists.assert_called_once_with("assistant")
        assert plan.config_name == "assistant"
        assert "expert_row" not in plan.create_kwargs

    @pytest.mark.asyncio
    async def test_an_unknown_bundled_expert_slug_is_refused(self, monkeypatch):
        deps, _ = _experts_on(
            monkeypatch, bundled_expert_exists=MagicMock(return_value=False)
        )
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(expert="no-such-expert"), deps)
        assert exc.value.status_code == 400
        assert "Unknown expert" in exc.value.detail

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "fields",
        [
            {"expert": "assistant", "expert_id": DB_EXPERT},
            {"expert": DB_EXPERT, "config_name": "assistant"},
            {"expert": "assistant", "config_name": "scholar"},
        ],
    )
    async def test_two_experts_in_one_request_are_refused(self, monkeypatch, fields):
        deps, resolver = _experts_on(monkeypatch)
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(**fields), deps)
        assert exc.value.status_code == 400
        resolver.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_session_base_spelling_is_not_a_choice(self, monkeypatch):
        deps, resolver = _experts_on(monkeypatch)
        await _plan(
            ThreadCreateRequest(expert="session_base", expert_id=DB_EXPERT), deps
        )
        assert resolver.await_args.kwargs["explicit_expert_id"] == DB_EXPERT

    @pytest.mark.asyncio
    @pytest.mark.parametrize("approved", [True, False])
    async def test_a_saved_expert_on_a_custom_image_is_jobs_only(
        self, monkeypatch, approved
    ):
        custom = "example.invalid/h@sha256:" + "b" * 64
        deps, _ = _experts_on(
            monkeypatch,
            store={
                "manifest_approved_images": (
                    ({"name": "cc", "image": custom},) if approved else ()
                )
            },
        )
        ta.resolve_root_expert.return_value = ExpertSelection(
            expert={
                "id": DB_EXPERT,
                "harness_adapter": "srw/v1",
                "config": {},
                "manifest": {
                    "spec": {"runtime": {"adapter": "srw/v1", "image": custom}}
                },
            },
            source="explicit",
        )
        resolve = MagicMock(side_effect=AssertionError("resolved a jobs-only expert"))
        monkeypatch.setattr(ta, "resolve_config", resolve)
        with pytest.raises(HTTPException) as exc:
            await _plan(ThreadCreateRequest(expert=DB_EXPERT), deps)
        assert exc.value.status_code == 422
        assert "jobs only" in exc.value.detail
        resolve.assert_not_called()
        deps.store.create_thread.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_commit_hands_the_inline_definition_to_the_insert(self):
        deps = _deps()
        body = ThreadCreateRequest(expert=_inline())
        plan = await _plan(body, deps)
        await ta.commit_thread_creation(plan, body, USER, dependencies=deps)
        kwargs = deps.store.create_thread.await_args.kwargs
        assert kwargs["expert_row"] is plan.create_kwargs["expert_row"]
        assert "expert_id" not in kwargs["initial_metadata"]


# =============================================================================
# Commit
# =============================================================================


class TestCommit:
    @pytest.mark.asyncio
    async def test_a_row_without_a_readable_runtime_identity_is_409(self):
        deps = _deps(
            store={
                "get_thread": AsyncMock(
                    return_value=_created_thread(runtime_generation=None)
                )
            }
        )
        plan = await _plan(ThreadCreateRequest(), _deps())
        with pytest.raises(HTTPException) as exc:
            await ta.commit_thread_creation(
                plan, ThreadCreateRequest(), USER, dependencies=deps
            )
        assert exc.value.status_code == 409

    @pytest.mark.asyncio
    async def test_a_lost_officer_claim_stands_the_thread_down_through_end(self):
        body = ThreadCreateRequest(
            project_id=PROJECT, config_override={"officer": {"enabled": True}}
        )
        object.__setattr__(body, "_officer_post_config_snapshot", {})
        deps = _deps(
            validated_post_owned_officer_create_fragment=MagicMock(return_value={}),
            store={"register_project_officer_thread": AsyncMock(return_value=None)},
        )
        plan = await _plan(body, deps)
        with pytest.raises(HTTPException) as exc:
            await ta.commit_thread_creation(plan, body, USER, dependencies=deps)
        assert exc.value.status_code == 409
        assert "claimed by a concurrent officer create" in exc.value.detail
        deps.end_thread_flow.assert_awaited_once()
        assert deps.end_thread_flow.await_args.kwargs["force"] is True
        assert (
            deps.end_thread_flow.await_args.kwargs["officer_retire_reason"]
            == "commission_race_lost"
        )

    @pytest.mark.asyncio
    async def test_a_conference_holds_the_background_officer(self):
        body = ThreadCreateRequest(
            project_id=PROJECT, config_override={"officer": {"conference": True}}
        )
        deps = _deps()
        plan = await _plan(body, deps)
        await ta.commit_thread_creation(plan, body, USER, dependencies=deps)
        deps.hold_officer_for_conference.assert_awaited_once_with(PROJECT, THREAD)

    @pytest.mark.asyncio
    async def test_a_disabled_deployment_refuses_a_protected_folder(self):
        """Main cloud slice 5: protected is the folder's level, which a
        deployment with the switch off does not offer; asking for it is
        refused, never accepted without its lane."""
        deps = _folder_deps(
            is_protected_cloud_mode_enabled=MagicMock(return_value=False)
        )
        with pytest.raises(HTTPException) as exc:
            await _plan(_protected_body(), deps)
        assert exc.value.status_code == 422
        assert exc.value.detail["code"] == "connector_access_unavailable"
        assert exc.value.detail["access"] == "protected"
        deps.schedule_protected_engage.assert_not_called()


# =============================================================================
# The whole operation
# =============================================================================


class TestCreateThreadOperation:
    @pytest.mark.asyncio
    async def test_the_readiness_gate_runs_before_authentication(self):
        deps = _deps(
            enforce_readiness_gate=AsyncMock(
                side_effect=HTTPException(status_code=503, detail={"ready": False})
            )
        )
        with pytest.raises(HTTPException) as exc:
            await ta.create_thread(
                ThreadCreateRequest(), MagicMock(), dependencies=deps
            )
        assert exc.value.status_code == 503
        deps.require_approved_user.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_plain_create_returns_the_thread_id(self):
        deps = _deps()
        result = await ta.create_thread(
            ThreadCreateRequest(title="t"), MagicMock(), dependencies=deps
        )
        assert result == {"thread_id": THREAD, "status": "created"}

    @pytest.mark.asyncio
    async def test_ignored_keys_are_echoed_on_the_response(self):
        deps = _deps()
        result = await ta.create_thread(
            ThreadCreateRequest(config_override={"memory": {"enabled": False}}),
            MagicMock(),
            dependencies=deps,
        )
        assert result["ignored_config_keys"] == ["memory.enabled"]

    @pytest.mark.asyncio
    async def test_cloud_and_git_setup_complete_before_the_agent_is_assigned(self):
        order: list[str] = []

        async def _bind(*_a, **_kw):
            order.append("gitea")
            return True

        deps = _deps(
            gitea_client=SimpleNamespace(
                is_initialized=True,
                is_configured=True,
                grant_user_repo_access=AsyncMock(),
            ),
            docker_provisioner=SimpleNamespace(is_available=True, in_cluster=False),
            store={"bind_thread_managed_repository": AsyncMock(side_effect=_bind)},
            find_idle_persistent_agent=AsyncMock(
                side_effect=lambda: order.append("agent") or None
            ),
        )
        from orchestrator.services import managed_repository_authority as mra

        original_create = ta.create_managed_repository
        ta.create_managed_repository = AsyncMock(
            return_value=("https://git/x.git", {"id": "intent"})
        )
        ta.ensure_managed_repository_authority = AsyncMock(
            return_value={"clean_repo_url": "https://git/x.git"}
        )
        try:
            await ta.create_thread(
                ThreadCreateRequest(), MagicMock(), dependencies=deps
            )
            await asyncio.sleep(0)
        finally:
            ta.create_managed_repository = original_create
            ta.ensure_managed_repository_authority = (
                mra.ensure_managed_repository_authority
            )
        assert order[0] == "gitea"
        assert "agent" in order

    @pytest.mark.asyncio
    @pytest.mark.parametrize("plane", [True, False])
    async def test_a_sidecar_pod_waits_for_the_session_folder(self, monkeypatch, plane):
        """With the in-pod plane (D7) a container session's Pod fixes its
        cloud folders when created, so the session folder comes first;
        without it the two still run side by side."""
        order: list[str] = []

        async def main_cloud(*_a, **_kw):
            order.append("main_cloud")

        async def provision(*_a, **_kw):
            order.append("provision")

        monkeypatch.setattr(ta, "setup_thread_main_cloud", main_cloud)
        monkeypatch.setattr(ta, "provision_thread_workspace", provision)
        monkeypatch.setattr(ta, "setup_thread_gitea", AsyncMock())
        if plane:
            monkeypatch.setenv("CONNECTOR_IN_POD_OPENER_IMAGE", "o@sha256:" + "1" * 64)
            monkeypatch.setenv("CONNECTOR_IN_POD_RCLONE_IMAGE", "r@sha256:" + "2" * 64)
        else:
            monkeypatch.delenv("CONNECTOR_IN_POD_OPENER_IMAGE", raising=False)
        router = SimpleNamespace(
            active_instance_id="00000000-0000-4000-8000-000000000001",
            active=SimpleNamespace(static_mount_credentials=True),
            for_owner=MagicMock(),
        )
        deps = _deps(
            container_provisioner=SimpleNamespace(
                is_available=True,
                in_cluster=True,
                create_pinned_thread_workspace=AsyncMock(return_value=True),
            ),
            main_cloud_router=router,
        )
        await ta.create_thread(ThreadCreateRequest(), MagicMock(), dependencies=deps)
        assert order == (
            ["main_cloud", "provision"] if plane else ["provision", "main_cloud"]
        )
        plan = await _plan(ThreadCreateRequest(), deps)
        assert ta.sidecar_pod_planned_at_create(plan, router) is plane
        # No plan results without a main cloud, or on one whose mounts need
        # bearer tokens (OpenCloud): the session folder need not come first.
        no_cloud = SimpleNamespace(active_instance_id=None)
        assert ta.sidecar_pod_planned_at_create(plan, no_cloud) is False
        bearer = SimpleNamespace(
            active_instance_id="00000000-0000-4000-8000-000000000001",
            active=SimpleNamespace(static_mount_credentials=False),
        )
        assert ta.sidecar_pod_planned_at_create(plan, bearer) is False

    @pytest.mark.asyncio
    async def test_a_materialization_denial_is_403(self):
        deps = _deps(
            require_approved_user=AsyncMock(
                side_effect=DatasourceMaterializationAuthorizationError()
            )
        )
        with pytest.raises(HTTPException) as exc:
            await ta.create_thread(
                ThreadCreateRequest(), MagicMock(), dependencies=deps
            )
        assert exc.value.status_code == 403
        assert exc.value.detail == "Work owner is no longer authorized"

    @pytest.mark.asyncio
    async def test_a_policy_conflict_asks_the_caller_to_retry(self):
        deps = _deps(
            require_approved_user=AsyncMock(side_effect=DatasourcePolicyConflictError())
        )
        with pytest.raises(HTTPException) as exc:
            await ta.create_thread(
                ThreadCreateRequest(), MagicMock(), dependencies=deps
            )
        assert exc.value.status_code == 409
        assert "retry the request" in exc.value.detail

    @pytest.mark.asyncio
    async def test_an_unexpected_failure_becomes_a_500(self):
        deps = _deps(require_approved_user=AsyncMock(side_effect=RuntimeError("boom")))
        with pytest.raises(HTTPException) as exc:
            await ta.create_thread(
                ThreadCreateRequest(), MagicMock(), dependencies=deps
            )
        assert exc.value.status_code == 500

    @pytest.mark.asyncio
    async def test_an_http_refusal_is_never_reshaped_into_a_500(self):
        deps = _deps(
            require_approved_user=AsyncMock(
                side_effect=HTTPException(status_code=401, detail="no token")
            )
        )
        with pytest.raises(HTTPException) as exc:
            await ta.create_thread(
                ThreadCreateRequest(), MagicMock(), dependencies=deps
            )
        assert exc.value.status_code == 401


class TestWorkspaceActuation:
    @pytest.mark.asyncio
    async def test_vm_create_waits_for_the_authenticated_bound_workspace_poll(self):
        vm = {
            "image": "registry.example/dev-vm:v1",
            "cpu_cores": 12,
            "memory": "24Gi",
            "disk_size": "120Gi",
        }
        override = {"workspace": {"backend": "vm", "vm": vm}}
        deps = _deps(
            vm_provisioner=SimpleNamespace(
                is_available=True, create_thread_vm=AsyncMock(return_value=True)
            ),
            store={
                "get_thread": AsyncMock(
                    return_value=_created_thread(metadata={"config_override": override})
                )
            },
        )
        plan = await _plan(ThreadCreateRequest(config_override=override), deps)
        await ta.provision_thread_workspace(plan, THREAD, dependencies=deps)
        await asyncio.sleep(0)
        deps.vm_provisioner.create_thread_vm.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_lite_session_provisions_no_workspace_pod(self):
        deps = _deps(
            container_provisioner=SimpleNamespace(
                is_available=True,
                in_cluster=True,
                create_pinned_thread_workspace=AsyncMock(),
            )
        )
        plan = await _plan(
            ThreadCreateRequest(config_override={"workspace": {"backend": "none"}}),
            deps,
        )
        await ta.provision_thread_workspace(plan, THREAD, dependencies=deps)
        await asyncio.sleep(0)
        deps.container_provisioner.create_pinned_thread_workspace.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_stateless_thread_goes_through_the_shared_lifecycle_owner(self):
        deps = _deps(
            resolve_thread_execution_lane=MagicMock(return_value="stateless"),
            container_provisioner=SimpleNamespace(
                is_available=True,
                in_cluster=True,
                create_pinned_thread_workspace=AsyncMock(),
            ),
        )
        plan = await _plan(ThreadCreateRequest(), deps)
        await ta.provision_thread_workspace(plan, THREAD, dependencies=deps)
        await asyncio.sleep(0)
        deps.schedule_stateless_workspace_ensure.assert_called_once_with(THREAD)
        deps.container_provisioner.create_pinned_thread_workspace.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_pinned_k8s_thread_provisions_its_own_container(self):
        deps = _deps(
            container_provisioner=SimpleNamespace(
                is_available=True,
                in_cluster=True,
                create_pinned_thread_workspace=AsyncMock(return_value=True),
            )
        )
        plan = await _plan(ThreadCreateRequest(), deps)
        await ta.provision_thread_workspace(plan, THREAD, dependencies=deps)
        await asyncio.sleep(0)
        deps.container_provisioner.create_pinned_thread_workspace.assert_awaited_once_with(
            THREAD
        )


class TestListThreads:
    @pytest.mark.asyncio
    async def test_each_thread_gets_its_outbox_url_and_metadata_is_redacted(self):
        """The cloud button is the outbox folder's URL, from the thread alone:
        no mount row is read (main cloud slice 8)."""
        rows = [{"id": THREAD}, {"id": OTHER_PROJECT}]
        deps = _deps(
            store={
                "list_threads": AsyncMock(
                    return_value={"threads": rows, "next_cursor": "more"}
                )
            },
            resolve_cloud_session_url=MagicMock(return_value="https://c/x"),
            redact_thread_metadata=MagicMock(
                side_effect=lambda t: {**t, "redacted": True}
            ),
        )
        result = await ta.list_threads(MagicMock(), dependencies=deps)
        calls = deps.resolve_cloud_session_url.call_args_list
        assert [call.args[0]["id"] for call in calls] == [THREAD, OTHER_PROJECT]
        assert all(len(call.args) == 1 and not call.kwargs for call in calls)
        assert all(t["redacted"] for t in result["threads"])
        assert result["threads"][0]["cloud_session_url"] == "https://c/x"
        assert result["next_cursor"] == "more"

    @pytest.mark.asyncio
    async def test_a_store_failure_is_a_500(self):
        deps = _deps(store={"list_threads": AsyncMock(side_effect=RuntimeError("x"))})
        with pytest.raises(HTTPException) as exc:
            await ta.list_threads(MagicMock(), dependencies=deps)
        assert exc.value.status_code == 500

    @pytest.mark.parametrize(
        ("user", "everyone", "token_project"),
        [
            # An admin sees every user's sessions, like the jobs list.
            ({"id": "admin-1", "is_admin": True}, True, None),
            # A regular user, or an admin on "Only my data" (the view-as
            # header turns is_admin off), sees their own.
            ({"id": "user-1", "is_admin": False}, False, None),
            ({"id": "user-1"}, False, None),
            # A project-scoped token reaches no other user's session, and of
            # its owner's only the ones of its project.
            (
                {
                    "id": "admin-1",
                    "is_admin": True,
                    "scopes": ["project:11111111-1111-4111-8111-111111111111"],
                },
                False,
                "11111111-1111-4111-8111-111111111111",
            ),
        ],
    )
    @pytest.mark.asyncio
    async def test_only_an_unscoped_admin_gets_other_users_sessions(
        self, user, everyone, token_project
    ):
        deps = _deps()
        await ta.list_threads(
            MagicMock(), "proj-1", "active", dependencies=deps, user=user
        )
        deps.store.list_threads.assert_awaited_once_with(
            user_id=user["id"],
            project_id="proj-1",
            status="active",
            include_other_users=everyone,
            token_project_id=token_project,
            limit=50,
            cursor=None,
        )
