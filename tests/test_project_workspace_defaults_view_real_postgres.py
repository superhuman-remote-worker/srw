"""The Project workspace defaults API logic (Slice A2b)."""

import json
from uuid import UUID

import pytest
from fastapi import HTTPException

from shared.workspace_defaults import ProjectDefaults
from orchestrator.schemas.projects import ProjectWorkspaceDefaultsUpdate
from orchestrator.services.builtin_workspace_templates import (
    reconcile_builtin_workspace_templates,
)
from orchestrator.services.project_workspace_defaults import (
    MANAGED_BY_MANIFEST,
    read_project_defaults,
    save_settings_defaults,
)
from orchestrator.services.project_workspace_defaults_view import (
    PICK_A_VISIBLE_TEMPLATE,
    read_view,
    update_view,
)
from tests import test_manifest_native_full_schema as full_schema
from tests.test_workspace_defaults_resolution_real_postgres import (
    _active_revision,
    _manifest_project,
)

postgres_url = full_schema.postgres_url
database = full_schema.database
actor = full_schema.actor

SHARED = {"kind": "Catalog", "name": "shared"}


def template(name, backend):
    return {
        "apiVersion": "srw/v1alpha1",
        "kind": "WorkspaceTemplate",
        "metadata": {"name": name, "scope": SHARED},
        "spec": {"backend": backend},
    }


@pytest.fixture(autouse=True)
def chart(monkeypatch):
    monkeypatch.delenv("WORKSPACE_DEFAULTS", raising=False)
    monkeypatch.delenv("WORKSPACE_BUILTIN_TEMPLATES", raising=False)
    monkeypatch.delenv("WORKSPACE_NETWORK_TIERS", raising=False)
    monkeypatch.delenv("WORKSPACE_NETWORK_DEFAULT", raising=False)
    monkeypatch.setenv("VM_MODE", "same-cluster")


THREE_TIERS = json.dumps(
    {
        "no-internet": {"public": False},
        "internet-only": {"public": True},
        "home-allowed": {"public": True},
    }
)


async def _project(db, *, is_default=False) -> dict:
    row = await db.fetchrow(
        "INSERT INTO projects(name, is_default) VALUES('View', $1) RETURNING *",
        is_default,
    )
    return dict(row)


async def _catalog(db):
    await reconcile_builtin_workspace_templates(
        db, [template("container-minimal", "sandbox"), template("vm-full", "vm")]
    )


async def _member(db, project: dict, role: str, *, is_admin: bool = False) -> dict:
    """A non-admin user with `role` membership in `project`."""
    row = await db.fetchrow(
        "INSERT INTO users(display_name,is_approved,is_admin) "
        "VALUES('Member',TRUE,$1) RETURNING *",
        is_admin,
    )
    user = dict(row)
    await db.execute(
        "INSERT INTO project_members(project_id,user_id,role) VALUES($1,$2,$3)",
        project["id"],
        user["id"],
        role,
    )
    return user


async def _personal_project_owner(db, project: dict) -> dict:
    """A non-admin user whose `default_project_id` is `project`."""
    row = await db.fetchrow(
        "INSERT INTO users(display_name,is_approved,default_project_id) "
        "VALUES('Personal owner',TRUE,$1) RETURNING *",
        project["id"],
    )
    return dict(row)


@pytest.mark.asyncio
async def test_an_empty_project_shows_the_installation(database, actor):
    view = await read_view(database, await _project(database), actor)
    assert view["stored"] == {
        "jobs": None,
        "sessions": None,
        "container": None,
        "vm": None,
    }
    assert view["effective"]["jobs"] == {"mode": "container", "source": "installation"}
    assert view["effective"]["sessions"] == {
        "mode": "virtual",
        "source": "installation",
    }
    assert view["effective"]["container"] == {
        "template_name": None,
        "source": "builtin",
    }
    assert view["managed_by_manifest"] is False
    assert view["vm_available"] is True
    assert view["installation"] == {
        "jobs": "container",
        "sessions": "virtual",
        "container": None,
        "vm": None,
    }
    # The shipped chart renders two tiers; the actor is an administrator.
    every_tier = [
        {"tier": "internet-only", "allowed": True},
        {"tier": "home-allowed", "allowed": True},
    ]
    assert view["network"] == {
        "stored": None,
        "effective": {"tier": "internet-only", "source": "installation"},
        "installation": "internet-only",
        "choices": every_tier,
        "project_choices": every_tier,
    }


async def _with_network(db, project: dict, tier: str | None) -> dict:
    row = await db.fetchrow(
        "UPDATE projects SET network_tier = $2 WHERE id = $1 RETURNING *",
        project["id"],
        tier,
    )
    return dict(row)


def _choices(*allowed: bool, tiers=("no-internet", "internet-only", "home-allowed")):
    return [{"tier": tier, "allowed": ok} for tier, ok in zip(tiers, allowed)]


@pytest.mark.asyncio
async def test_a_member_may_narrow_under_the_project_and_the_installation(
    database, monkeypatch
):
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", THREE_TIERS)
    project = await _with_network(database, await _project(database), "no-internet")
    owner = await _member(database, project, "owner")
    view = await read_view(database, project, owner)
    assert view["network"] == {
        "stored": "no-internet",
        "effective": {"tier": "no-internet", "source": "project"},
        "installation": "internet-only",
        # Work in the project: no wider than the project's default.
        "choices": _choices(True, False, False),
        # The project's default: no wider than the installation's.
        "project_choices": _choices(True, True, False),
    }


@pytest.mark.asyncio
async def test_an_administrator_may_choose_any_rendered_network(
    database, actor, monkeypatch
):
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", THREE_TIERS)
    project = await _with_network(database, await _project(database), "no-internet")
    view = await read_view(database, project, actor)
    assert view["network"]["choices"] == _choices(True, True, True)
    assert view["network"]["project_choices"] == _choices(True, True, True)
    # Viewing as a user (the shadow-aware flag off): a user's choices.
    view = await read_view(database, project, {**actor, "is_admin": False})
    assert view["network"]["choices"] == _choices(True, False, False)


@pytest.mark.asyncio
async def test_the_installation_default_is_the_ceiling_of_a_project_without_one(
    database, monkeypatch
):
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", THREE_TIERS)
    monkeypatch.setenv("WORKSPACE_NETWORK_DEFAULT", "no-internet")
    project = await _project(database)
    viewer = await _member(database, project, "viewer")
    view = await read_view(database, project, viewer)
    assert view["network"]["stored"] is None
    assert view["network"]["effective"] == {
        "tier": "no-internet",
        "source": "installation",
    }
    assert view["network"]["installation"] == "no-internet"
    assert view["network"]["choices"] == _choices(True, False, False)
    assert view["network"]["project_choices"] == _choices(True, False, False)


@pytest.mark.asyncio
async def test_a_tier_the_installation_does_not_render_is_no_choice(database):
    # The shipped chart before the third tier: no no-internet policy, so it
    # is neither shown nor offered, even under a wider project default.
    project = await _with_network(database, await _project(database), "home-allowed")
    owner = await _member(database, project, "owner")
    view = await read_view(database, project, owner)
    two = ("internet-only", "home-allowed")
    assert view["network"]["choices"] == _choices(True, True, tiers=two)
    assert view["network"]["project_choices"] == _choices(True, False, tiers=two)
    assert view["network"]["effective"] == {
        "tier": "home-allowed",
        "source": "project",
    }


@pytest.mark.asyncio
async def test_put_saves_and_returns_the_view(database, actor):
    await _catalog(database)
    project = await _project(database)
    view = await update_view(
        database,
        project,
        actor,
        ProjectWorkspaceDefaultsUpdate(
            jobs="container", container={"name": "container-minimal", "scope": SHARED}
        ),
    )
    assert view["stored"]["jobs"] == "container"
    assert view["stored"]["container"] == {
        "ref": {"name": "container-minimal", "scope": SHARED}
    }
    assert view["effective"]["container"] == {
        "template_name": "container-minimal",
        "source": "project",
    }


@pytest.mark.asyncio
async def test_put_refuses_a_backend_mismatch(database, actor):
    await _catalog(database)
    with pytest.raises(HTTPException) as refused:
        await update_view(
            database,
            await _project(database),
            actor,
            ProjectWorkspaceDefaultsUpdate(
                vm={"name": "container-minimal", "scope": SHARED}
            ),
        )
    assert (refused.value.status_code, refused.value.detail) == (
        422,
        "The vm template must be a vm workspace.",
    )


@pytest.mark.asyncio
async def test_put_refuses_account_templates_outside_the_personal_project(
    database, actor
):
    account = {"kind": "Account", "name": str(actor["id"])}
    with pytest.raises(HTTPException) as refused:
        await update_view(
            database,
            await _project(database),
            actor,
            ProjectWorkspaceDefaultsUpdate(
                container={"name": "mine", "scope": account}
            ),
        )
    assert (refused.value.status_code, refused.value.detail) == (
        422,
        PICK_A_VISIBLE_TEMPLATE,
    )


@pytest.mark.asyncio
async def test_put_refuses_vm_values_when_vms_are_off(database, actor, monkeypatch):
    monkeypatch.setenv("VM_MODE", "off")
    with pytest.raises(HTTPException) as refused:
        await update_view(
            database,
            await _project(database),
            actor,
            ProjectWorkspaceDefaultsUpdate(jobs="vm"),
        )
    assert (refused.value.status_code, refused.value.detail) == (
        422,
        "VM workspaces are not available on this installation.",
    )


@pytest.mark.asyncio
async def test_put_on_a_manifest_row_is_409(database, actor):
    project_id = await _manifest_project(database, actor)
    project = dict(
        await database.fetchrow(
            "SELECT * FROM projects WHERE id=$1", UUID(str(project_id))
        )
    )
    with pytest.raises(HTTPException) as refused:
        await update_view(
            database, project, actor, ProjectWorkspaceDefaultsUpdate(jobs="none")
        )
    assert (refused.value.status_code, refused.value.detail) == (
        409,
        MANAGED_BY_MANIFEST,
    )
    assert (await read_view(database, project, actor))["managed_by_manifest"] is True


@pytest.mark.asyncio
async def test_the_view_heals_a_manifest_row_left_behind(database, actor):
    project_id = await _manifest_project(database, actor)
    project = dict(
        await database.fetchrow(
            "SELECT * FROM projects WHERE id=$1", UUID(str(project_id))
        )
    )
    await database.execute(
        "UPDATE project_workspace_defaults SET manifest_revision='sha256:stale' "
        "WHERE project_id=$1",
        project["id"],
    )
    view = await read_view(database, project, actor)
    assert view["managed_by_manifest"] is True
    assert view["stored"]["jobs"] == "container"
    assert (await read_project_defaults(database, project_id)).manifest_revision == (
        await _active_revision(database, project_id)
    )

    # Without its Project manifest the row is released, and editable again.
    await database.execute(
        "UPDATE srw_resources SET deleted_at=now() WHERE kind='Project' AND linked_id=$1",
        project["id"],
    )
    view = await read_view(database, project, actor)
    assert view["managed_by_manifest"] is False
    assert view["stored"]["jobs"] is None


@pytest.mark.asyncio
async def test_a_deleted_template_is_flagged(database, actor):
    project = await _project(database)
    gone = {"ref": {"name": "gone", "scope": SHARED}}
    await save_settings_defaults(
        database,
        project["id"],
        ProjectDefaults(container=gone),
        actor_id=str(actor["id"]),
    )
    view = await read_view(database, project, actor)
    assert view["template_problems"] == {
        "container": "This Project's container template 'gone' no longer exists."
    }


# =============================================================================
# can_edit (R19)
# =============================================================================


@pytest.mark.asyncio
async def test_a_non_admin_owner_gets_can_edit_true(database):
    project = await _project(database)
    owner = await _member(database, project, "owner")
    view = await read_view(database, project, owner)
    assert view["can_edit"] is True


@pytest.mark.asyncio
async def test_an_admin_who_isnt_a_member_gets_can_edit_true(database, actor):
    project = await _project(database)
    view = await read_view(database, project, actor)
    assert view["can_edit"] is True


@pytest.mark.asyncio
async def test_an_editor_member_gets_can_edit_false(database):
    project = await _project(database)
    editor = await _member(database, project, "editor")
    view = await read_view(database, project, editor)
    assert view["can_edit"] is False


@pytest.mark.asyncio
async def test_a_viewer_member_gets_can_edit_false(database):
    project = await _project(database)
    viewer = await _member(database, project, "viewer")
    view = await read_view(database, project, viewer)
    assert view["can_edit"] is False


@pytest.mark.asyncio
async def test_an_archived_project_gives_its_owner_can_edit_false(database):
    project = await _project(database)
    owner = await _member(database, project, "owner")
    await database.execute(
        "UPDATE projects SET status='archived' WHERE id=$1", project["id"]
    )
    project = dict(
        await database.fetchrow("SELECT * FROM projects WHERE id=$1", project["id"])
    )
    view = await read_view(database, project, owner)
    assert view["can_edit"] is False


@pytest.mark.asyncio
async def test_a_manifest_owned_row_gives_an_admin_can_edit_false(database, actor):
    project_id = await _manifest_project(database, actor)
    project = dict(
        await database.fetchrow(
            "SELECT * FROM projects WHERE id=$1", UUID(str(project_id))
        )
    )
    view = await read_view(database, project, actor)
    assert view["can_edit"] is False


# =============================================================================
# account_templates (R19)
# =============================================================================


@pytest.mark.asyncio
async def test_account_templates_true_for_the_owner_of_a_personal_project(database):
    project = await _project(database, is_default=True)
    owner = await _personal_project_owner(database, project)
    view = await read_view(database, project, owner)
    assert view["account_templates"] is True


@pytest.mark.asyncio
async def test_account_templates_false_for_an_admin_on_someone_elses_personal_project(
    database, actor
):
    project = await _project(database, is_default=True)
    await _personal_project_owner(database, project)
    view = await read_view(database, project, actor)
    assert view["account_templates"] is False


@pytest.mark.asyncio
async def test_account_templates_false_on_a_non_personal_project(database, actor):
    project = await _project(database)
    view = await read_view(database, project, actor)
    assert view["account_templates"] is False


@pytest.mark.asyncio
async def test_update_view_returns_can_edit_for_the_caller(database, actor):
    await _catalog(database)
    project = await _project(database)
    view = await update_view(
        database, project, actor, ProjectWorkspaceDefaultsUpdate(jobs="container")
    )
    assert view["can_edit"] is True
