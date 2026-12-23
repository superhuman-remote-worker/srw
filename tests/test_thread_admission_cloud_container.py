"""A Session whose cloud folders Virtual cannot serve gets a Container, and
so does one whose Expert has shell tools.

The rule of 2026-10-21 (a Virtual Session mounts no cloud folder, so a
defaulted Virtual with a cloud connector became a Container) was narrowed on
2026-10-28 (features/cloud_folders_on_virtual_sessions.md, ruling 8): a
Virtual Session now serves a project folder and the session outbox itself,
in the ``cloud_remote`` form, so a defaulted Virtual becomes a Container only
when a selected folder's requested level is not offered on Virtual (a
``protected`` folder) or its provider has no Virtual delivery yet. The
left-out record is written only for those rows.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from orchestrator.schemas.thread_admission import ThreadCreateRequest
from orchestrator.services import thread_admission as ta
from tests.test_b06_lane_b_thread_admission import (
    FOLDER,
    PROJECT,
    USER,
    _deps,
    _folder_row,
)

KB = "99999999-9999-4999-8999-999999999999"


def _kb_row() -> dict[str, Any]:
    return {**_folder_row(), "id": KB, "type": "kb", "managed_key": None}


@pytest.fixture(autouse=True)
def virtual_by_default(monkeypatch):
    monkeypatch.setenv("WORKSPACE_DEFAULTS", '{"sessions": "virtual"}')
    monkeypatch.delenv("WORKSPACE_BUILTIN_TEMPLATES", raising=False)


def _deps_with(
    rows: list[dict[str, Any]],
    *,
    containers: bool = True,
    container_granted: bool = True,
):
    async def grants(fragment, **_kw):
        backend = (fragment.get("workspace") or {}).get("backend")
        if backend == "sandbox" and not container_granted:
            raise HTTPException(status_code=422, detail="workspace tier not granted")

    return _deps(
        store={
            "resolve_datasources_for_thread": AsyncMock(return_value=rows),
            "get_user_project_roles": AsyncMock(return_value={}),
        },
        container_provisioner=SimpleNamespace(
            is_available=containers, in_cluster=containers
        ),
        enforce_session_create_grants=AsyncMock(side_effect=grants),
    )


def _backend(plan) -> str | None:
    return (plan.config_override.get("workspace") or {}).get("backend")


async def _plan(deps, **fields: Any):
    body = ThreadCreateRequest(project_id=PROJECT, **fields)
    return await ta.resolve_thread_creation_plan(body, USER, dependencies=deps)


def _opencloud_folder_row() -> dict[str, Any]:
    """A folder on the provider :func:`_container_only_provider` narrows."""
    row = _folder_row()
    row["config"] = {**row["config"], "backend_id": "opencloud"}
    return row


def _container_only_provider(monkeypatch) -> None:
    """A provider whose folders a Container gets and Virtual does not: the
    shape of any provider without the token route (OpenCloud's own table
    until S5 of the feature, 2026-10-29). Admission reads the table through
    ``orchestrator.services.cloud.provider_capabilities`` at each call, so
    the narrowed OpenCloud table stands in for such a provider here."""
    from dataclasses import replace

    from orchestrator.services import cloud as cloud_package

    real = cloud_package.provider_capabilities

    def container_only(backend_id):
        declared = real(backend_id)
        if declared is None or str(backend_id) != "opencloud":
            return declared
        return replace(
            declared,
            capabilities=tuple(
                replace(cap, supported_backends=cap.supported_backends - {"virtual"})
                for cap in declared.capabilities
            ),
        )

    monkeypatch.setattr(cloud_package, "provider_capabilities", container_only)


@pytest.mark.asyncio
async def test_a_session_with_its_cloud_folder_stays_virtual():
    """Virtual serves the folder itself now (the cloud_remote form)."""
    plan = await _plan(_deps_with([_folder_row()]), datasource_ids=[FOLDER])

    assert _backend(plan) == "virtual"
    assert plan.selected_datasource_ids == [FOLDER]
    assert _left_out(plan) == []


@pytest.mark.asyncio
async def test_a_protected_request_for_its_cloud_folder_gets_a_container():
    """The one level Virtual cannot serve: the user's explicit safety choice."""
    plan = await _plan(
        _deps_with([_folder_row()]),
        datasource_ids=[FOLDER],
        datasource_access={FOLDER: "protected"},
    )

    assert _backend(plan) == "sandbox"
    assert plan.selected_datasource_ids == [FOLDER]


@pytest.mark.asyncio
async def test_a_provider_without_a_virtual_delivery_gets_a_container(monkeypatch):
    """A provider whose table offers the folder on a Container only (any
    provider without the token route): its folders take a Container as
    before."""
    _container_only_provider(monkeypatch)
    plan = await _plan(_deps_with([_opencloud_folder_row()]), datasource_ids=[FOLDER])

    assert _backend(plan) == "sandbox"
    assert plan.selected_datasource_ids == [FOLDER]


@pytest.mark.asyncio
async def test_a_session_without_cloud_connectors_stays_virtual():
    plan = await _plan(_deps_with([_kb_row()]), datasource_ids=[KB])

    assert _backend(plan) == "virtual"


@pytest.mark.asyncio
async def test_an_explicit_virtual_choice_is_kept(monkeypatch):
    # The user chose the tier: their choice, even for a provider Virtual
    # does not serve; the folder is selected and named at delivery.
    _container_only_provider(monkeypatch)
    plan = await _plan(
        _deps_with([_opencloud_folder_row()]),
        datasource_ids=[FOLDER],
        workspace={"template": {"inline": {"backend": "virtual"}}},
    )

    assert _backend(plan) == "virtual"
    assert plan.selected_datasource_ids == [FOLDER]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "unavailable",
    [{"containers": False}, {"container_granted": False}],
    ids=["no-container-provisioner", "container-not-granted"],
)
async def test_without_an_allowed_container_the_session_stays_virtual(
    unavailable, monkeypatch
):
    _container_only_provider(monkeypatch)
    plan = await _plan(
        _deps_with([_opencloud_folder_row()], **unavailable), datasource_ids=[FOLDER]
    )

    assert _backend(plan) == "virtual"


OUTBOX = "12121212-1212-4121-8121-121212121212"


def _outbox_row() -> dict[str, Any]:
    return {
        "id": OUTBOX,
        "name": "Session outbox",
        "type": "cloud_outbox",
        "managed_key": f"cloud-outbox:{USER['id']}",
        "created_by": USER["id"],
        "auto_attach": True,
        "scope_mode": "all",
        "policy_revision": 1,
        "project_ids": [],
        "config": {},
    }


def _defaults_deps(**over: Any):
    deps = _deps_with([_outbox_row()], **over)
    deps.store.list_default_datasource_candidates = AsyncMock(
        return_value=[_outbox_row()]
    )
    return deps


def _left_out(plan) -> list[dict[str, Any]]:
    status = plan.create_kwargs["initial_metadata"].get("cloud_mount_status") or {}
    return status.get("excluded") or []


@pytest.mark.asyncio
async def test_the_owners_default_outbox_stays_virtual():
    """The new-chat draft's case: no connector list, the defaults attach the
    owner's outbox (dev's fa2a9885 got none on Virtual); Virtual serves it
    itself now, so the Session starts in seconds, as a Virtual."""
    plan = await _plan(_defaults_deps(), use_datasource_defaults=True)

    assert _backend(plan) == "virtual"
    assert plan.selected_datasource_ids == [OUTBOX]
    assert _left_out(plan) == []


def _tier_refuses_the_outbox(deps):
    """A connector the Virtual tier itself refuses (a driver without the
    cloud_remote form): the selection drops it on Virtual."""
    deps.authorize_thread_datasource_selection.side_effect = (
        lambda _u, ids, *, workspace_backend, **_kw: (
            [] if workspace_backend == "virtual" else list(ids),
            {},
        )
    )
    deps.store.list_default_datasource_candidates = AsyncMock(
        return_value=[_outbox_row()]
    )
    return deps


def _outbox_on_opencloud(deps):
    """The owner's cloud is the provider :func:`_container_only_provider`
    narrows, whose outbox the Virtual delivery then does not serve."""
    from dataclasses import replace

    return replace(
        deps,
        main_cloud_router=SimpleNamespace(
            active_instance_id="instance-1",
            for_owner=lambda _user: SimpleNamespace(backend_id="opencloud"),
        ),
    )


@pytest.mark.asyncio
async def test_a_virtual_session_records_the_cloud_folders_it_leaves_out():
    """A connector the Virtual tier refuses, with no Container allowed: it is
    recorded as left out, so the session's cloud notice and the agent name
    it, never silent. (A folder Virtual admits but cannot bind, a provider
    gap, is named at each delivery instead, by the planner's exclusions.)"""
    plan = await _plan(
        _tier_refuses_the_outbox(_defaults_deps(container_granted=False)),
        datasource_ids=[OUTBOX],
    )

    assert _backend(plan) == "virtual"
    assert plan.selected_datasource_ids == []
    assert _left_out(plan) == [
        {
            "source_ref": OUTBOX,
            "mount_kind": "cloud_outbox",
            "reason": "mount_unsupported",
            "detail": "virtual_workspace",
            "title": "Session outbox",
        }
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("unavailable", "expected"),
    [({}, True), ({"containers": False}, False), ({"container_granted": False}, False)],
    ids=["container", "no-container-provisioner", "container-not-granted"],
)
async def test_the_new_session_form_predicts_the_container(
    unavailable, expected, monkeypatch
):
    """The form's preview asks admission's own rule for the defaults it
    submits: an outbox on a provider Virtual does not serve still takes a
    Container."""
    _container_only_provider(monkeypatch)
    deps = _outbox_on_opencloud(_defaults_deps(**unavailable))

    assert (
        await ta.cloud_folders_need_a_container(
            USER, project_id=PROJECT, dependencies=deps
        )
        is expected
    )


@pytest.mark.asyncio
async def test_the_new_session_form_predicts_virtual_for_the_default_outbox():
    deps = _defaults_deps()

    assert (
        await ta.cloud_folders_need_a_container(
            USER, project_id=PROJECT, dependencies=deps
        )
        is False
    )


@pytest.mark.asyncio
async def test_the_form_predicts_the_container_for_a_protected_level():
    deps = _deps_with([_folder_row()])
    assert (
        await ta.cloud_folders_need_a_container(
            USER,
            project_id=PROJECT,
            datasource_ids=[FOLDER],
            datasource_access={FOLDER: "protected"},
            dependencies=deps,
        )
        is True
    )
    assert (
        await ta.cloud_folders_need_a_container(
            USER,
            project_id=PROJECT,
            datasource_ids=[FOLDER],
            datasource_access={FOLDER: "read_write"},
            dependencies=deps,
        )
        is False
    )


@pytest.mark.asyncio
async def test_the_new_session_form_predicts_virtual_without_cloud_connectors():
    deps = _deps_with([_kb_row()])
    deps.store.list_default_datasource_candidates = AsyncMock(return_value=[_kb_row()])

    assert (
        await ta.cloud_folders_need_a_container(
            USER, project_id=PROJECT, dependencies=deps
        )
        is False
    )


@pytest.mark.asyncio
async def test_a_refused_project_predicts_no_container():
    deps = _defaults_deps()
    deps.authorize_thread_project_ids.side_effect = HTTPException(
        status_code=403, detail="nope"
    )

    assert (
        await ta.cloud_folders_need_a_container(
            USER, project_id=PROJECT, dependencies=deps
        )
        is False
    )


@pytest.mark.asyncio
async def test_the_form_predicts_from_the_connectors_it_submits(monkeypatch):
    """Unticked in the form, the cloud folder takes no Container; ticked, a
    folder Virtual cannot serve does, even where it isn't a default."""
    _container_only_provider(monkeypatch)
    deps = _deps_with([_opencloud_folder_row()])
    deps.store.list_default_datasource_candidates = AsyncMock(return_value=[_kb_row()])
    assert (
        await ta.cloud_folders_need_a_container(
            USER, project_id=PROJECT, datasource_ids=[FOLDER], dependencies=deps
        )
        is True
    )

    deps = _deps_with([_kb_row()])
    assert (
        await ta.cloud_folders_need_a_container(
            USER, project_id=PROJECT, datasource_ids=[KB], dependencies=deps
        )
        is False
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("unavailable", "expected"),
    [({}, True), ({"containers": False}, False), ({"container_granted": False}, False)],
    ids=["container", "no-container-provisioner", "container-not-granted"],
)
async def test_the_form_knows_whether_a_cloud_folder_can_take_a_container(
    unavailable, expected
):
    deps = _deps_with([], **unavailable)

    assert (
        await ta.cloud_folders_can_take_a_container(
            USER, project_id=PROJECT, dependencies=deps
        )
        is expected
    )


def _listing_deps(**over: Any):
    """Defaults hold the owner's outbox; the store resolves the ids asked."""
    deps = _defaults_deps(**over)
    rows = {OUTBOX: _outbox_row(), KB: _kb_row()}
    deps.store.resolve_datasources_for_thread = AsyncMock(
        side_effect=lambda datasource_ids=None, **_kw: [
            rows[cid] for cid in datasource_ids or [] if cid in rows
        ]
    )
    return deps


@pytest.mark.asyncio
async def test_a_chosen_virtual_with_a_list_records_the_defaults_it_cannot_serve(
    monkeypatch,
):
    """The cockpit always sends a list and greys out what a chosen Virtual
    can't serve: a default the Virtual tier refuses is still named as left
    out, so the notice, the agent and an upgrade know it (owner 2026-10-21).
    The owner's outbox is served on Virtual now, so it is not among them."""
    _container_only_provider(monkeypatch)
    plan = await _plan(
        _listing_deps(),
        datasource_ids=[KB],
        workspace={"template": {"inline": {"backend": "virtual"}}},
    )

    assert _backend(plan) == "virtual"
    assert plan.selected_datasource_ids == [KB]
    assert _left_out(plan) == []

    plan = await _plan(
        _outbox_on_opencloud(_listing_deps()),
        datasource_ids=[KB],
        workspace={"template": {"inline": {"backend": "virtual"}}},
    )
    assert [entry["source_ref"] for entry in _left_out(plan)] == [OUTBOX]


@pytest.mark.asyncio
async def test_a_list_beside_a_defaulted_tier_is_the_users_own_choice():
    """Unticked in the New Session form: no Container and nothing recorded."""
    plan = await _plan(_listing_deps(), datasource_ids=[KB])

    assert _backend(plan) == "virtual"
    assert plan.selected_datasource_ids == [KB]
    assert _left_out(plan) == []


# --------------------------------------------------------------------------- #
# An Expert with shell tools starts on a Container
# --------------------------------------------------------------------------- #

SHELL = {"tools": {"shell": ["run_command", "cancel_command", "shell_read"]}}


def _shell_grant_deps(*, shell_granted: bool = True, **over: Any):
    """``_deps_with`` whose grants may also refuse the shell tools."""
    from dataclasses import replace

    deps = _deps_with([], **over)
    allowed = deps.enforce_session_create_grants.side_effect

    async def grants(fragment, **kw):
        await allowed(fragment, **kw)
        sandbox = (fragment.get("workspace") or {}).get("backend") == "sandbox"
        if sandbox and (fragment.get("tools") or {}).get("shell") and not shell_granted:
            raise HTTPException(status_code=422, detail="shell_tools not granted")

    return replace(deps, enforce_session_create_grants=AsyncMock(side_effect=grants))


def _tier_source(plan) -> str | None:
    return plan.create_kwargs["workspace_selection"]["sources"]["tier"]


@pytest.mark.asyncio
async def test_a_session_whose_expert_uses_a_shell_starts_on_a_container():
    """The Assistant has shell tools: its first command used to wait for an
    upgrade in the middle of the answer."""
    plan = await _plan(_shell_grant_deps(), config_name="assistant")

    assert _backend(plan) == "sandbox"
    assert plan.thread_backend == "sandbox"
    assert _tier_source(plan) == "expert_shell"
    assert plan.effective_create_config["workspace"]["backend"] == "sandbox"


@pytest.mark.asyncio
async def test_shell_tools_ticked_for_this_session_count_too():
    plan = await _plan(_shell_grant_deps(), config_override=SHELL)

    assert _backend(plan) == "sandbox"
    assert _tier_source(plan) == "expert_shell"


@pytest.mark.asyncio
async def test_an_expert_without_a_shell_stays_virtual():
    plan = await _plan(_shell_grant_deps())

    assert _backend(plan) == "virtual"
    assert _tier_source(plan) == "installation"


@pytest.mark.asyncio
async def test_shell_tools_unticked_for_this_session_keep_it_virtual():
    plan = await _plan(
        _shell_grant_deps(),
        config_name="assistant",
        config_override={"tools": {"shell": []}},
    )

    assert _backend(plan) == "virtual"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "refused",
    [{"containers": False}, {"container_granted": False}, {"shell_granted": False}],
    ids=["no-container-provisioner", "container-not-granted", "shell-not-granted"],
)
async def test_a_shell_takes_no_container_the_user_cannot_have(refused):
    plan = await _plan(_shell_grant_deps(**refused), config_name="assistant")

    assert _backend(plan) == "virtual"
    assert _tier_source(plan) == "installation"


@pytest.mark.asyncio
async def test_a_chosen_virtual_is_kept_whatever_the_expert_uses():
    plan = await _plan(
        _shell_grant_deps(),
        config_name="assistant",
        workspace={"template": {"inline": {"backend": "virtual"}}},
    )

    assert _backend(plan) == "virtual"


@pytest.mark.asyncio
async def test_a_project_that_set_its_sessions_to_virtual_keeps_them(monkeypatch):
    from orchestrator.services import workspace_defaults_resolution as resolution
    from shared.workspace_defaults import ProjectDefaults

    async def virtual_project(*_args, **_kwargs):
        return ProjectDefaults(sessions="virtual")

    monkeypatch.setattr(resolution, "read_current_project_defaults", virtual_project)
    plan = await _plan(_shell_grant_deps(), config_name="assistant")

    assert _backend(plan) == "virtual"
    assert _tier_source(plan) == "project"


@pytest.mark.asyncio
async def test_an_installation_without_session_workspaces_keeps_none(monkeypatch):
    monkeypatch.setenv("WORKSPACE_DEFAULTS", '{"sessions": "none"}')
    plan = await _plan(_shell_grant_deps(), config_name="assistant")

    assert _backend(plan) == "none"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("config", "source", "expected"),
    [
        (SHELL, "installation", True),
        ({"tools": {"shell": []}}, "installation", False),
        (SHELL, "project", False),
        ({**SHELL, "officer": {"enabled": True}}, "installation", False),
    ],
    ids=["shell", "no-shell", "project-virtual", "officer"],
)
async def test_the_new_session_form_predicts_the_shells_container(
    config, source, expected
):
    assert (
        await ta.expert_shell_takes_a_container(
            USER,
            project_id=PROJECT,
            config={"workspace": {"backend": "virtual"}, **config},
            workspace_selection={"sources": {"tier": source}},
            dependencies=_shell_grant_deps(),
        )
        is expected
    )
