"""Project manifest bindings for the wake and worker automations.

Manifest apply owns the desired pair. API edits publish a project revision
in the transaction that edits the rows. Neither direction copies run history,
queued prompts, ownership or scheduler state into a project document.
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from copy import deepcopy
from uuid import UUID

from fastapi import HTTPException
from pydantic import ValidationError

from orchestrator.database.repositories import officers as store
from orchestrator.database.repositories.agent_memories import require_memory
from orchestrator.security.access import require_token_scopes
from orchestrator.services.manifest_store import ManifestStore
from orchestrator.services.project_connectors import entry_datasource_id

_FIELDS = {
    "name": "name",
    "description": "description",
    "prompt": "prompt",
    "config": "config_override",
    "priority": "priority",
    "autonomy": "autonomy",
    "maxChainDepth": "max_chain_depth",
    "maxFiresPerDay": "max_fires_per_day",
    "catchupWindowSeconds": "catchup_window_seconds",
}


def _export_half(row, held):
    from orchestrator.services.automation_templates import NETWORK_TIER_KEY

    half = {
        key: row[column]
        for key, column in _FIELDS.items()
        if row.get(column) is not None
    }
    if not held and not row["enabled"]:
        half["enabled"] = False
    if row["cron_expr"]:
        half["schedule"] = {"cron": row["cron_expr"], "timezone": row["timezone"]}
    if row["expert_id"]:
        half["expertId"] = str(row["expert_id"])
    else:
        half["expertName"] = row["expert"]
    shape = row["job_shape"] or {}
    if "workspace" in shape:
        half["workspace"] = shape["workspace"]
    if NETWORK_TIER_KEY in shape:
        half["network"] = shape[NETWORK_TIER_KEY]
    if "connectors" in (shape.get("execution") or {}):
        half["connectors"] = shape["execution"]["connectors"]
    return half


def _export_pair(rows):
    held = not any(row["enabled"] for row in rows)
    settings = rows[-1]["officer_settings"] or {}
    # An officer's own memory has its name: that is what leaving it out means,
    # here and in another project the document is applied to.
    name = next((row["memory_name"] for row in rows if row.get("memory_name")), None)
    named = name is not None and name.lower() == rows[0]["officer"].lower()
    return {
        "state": "Held" if held else "Active",
        **({} if named else {"memory": name}),
        "notices": {
            "woken": settings.get("woken", True),
            "stillRunningHours": settings.get("still_running_hours", 24),
        },
        **{row["officer_role"]: _export_half(row, held) for row in rows},
    }


def _publish_pair(previous, before, rows):
    """Preserve manifest aliases and omitted defaults when editing an existing pair."""
    updated = _export_pair(rows)
    if previous is None or not before:
        return updated
    original = _export_pair(before)
    result = deepcopy(previous)
    for field in ("state", "notices"):
        if updated[field] != original[field]:
            result[field] = updated[field]
    if updated.get("memory", "") != original.get("memory", ""):
        result.pop("memory", None)
        if "memory" in updated:
            result["memory"] = updated["memory"]
    for role in ("wake", "worker"):
        old, new = original.get(role, {}), updated.get(role, {})
        if old == new:
            continue
        half = result.setdefault(role, {})
        # Replace mutually exclusive selections together, including the
        # shorthand for the virtual and workspace-free backends.
        keys = {
            key
            for key in old.keys() | new.keys()
            if key not in old or key not in new or old[key] != new[key]
        }
        if keys.intersection({"expertName", "expertId"}):
            keys.update({"expert", "expertName", "expertId"})
        if "workspace" in keys or (
            "config" in keys and half.get("workspace") in ("none", "virtual")
        ):
            keys.update({"workspace", "config"})
        for key in keys:
            if key in new:
                half[key] = new[key]
            else:
                half.pop(key, None)
        if updated["state"] == "Active" and new.get("enabled", True):
            half.pop("enabled", None)
    if original["state"] == "Held" and updated["state"] == "Active":
        for role in ("wake", "worker"):
            if updated[role].get("enabled", True) and role in result:
                result[role].pop("enabled", None)
    return result


@asynccontextmanager
async def officer_edit(db, project_id, name):
    """Serialize a direct edit with manifest apply. Keep unrelated bindings intact."""
    from orchestrator.services.manifest_projects import (
        persist_project_resource,
        save_project_edit,
    )

    async with db.transaction_scope() as conn:
        catalog = ManifestStore(db)
        await catalog.lock_catalog()
        before = await store.officer_rows(conn, project_id, name)
        yield conn
        rows = await store.officer_rows(conn, project_id, name)
        if rows == before:
            return
        resource = await catalog.by_link("Project", project_id)
        if resource is None:
            resource = await persist_project_resource(db, project_id)
        if resource is None:
            raise HTTPException(404, "Project does not exist.")
        document, resolved = (
            deepcopy(resource["document"]),
            deepcopy(resource["resolved"]),
        )
        for item in (document, resolved):
            spec = item["spec"]
            officers = spec.setdefault("officers", {})
            if rows:
                officers[name] = _publish_pair(officers.get(name), before, rows)
            else:
                officers.pop(name, None)
            if not officers:
                spec.pop("officers", None)
        await save_project_edit(db, project_id, resource, document, resolved)


async def edit_automation(db, row, automation_id, **fields):
    """The automation editor and the officer editor publish the same revision."""
    if not row.get("officer"):
        return await db.update_automation(automation_id, **fields)
    async with officer_edit(db, row["project_id"], row["officer"]) as conn:
        if "memory_id" in fields:
            # An officer is one, whichever of its halves is edited.
            memory_id = fields.pop("memory_id")
            await require_memory(conn, memory_id, row["project_id"])
            await conn.execute(
                "UPDATE automations SET memory_id = $3, updated_at = now() "
                "WHERE project_id = $1 AND officer = $2",
                UUID(str(row["project_id"])),
                row["officer"],
                UUID(str(memory_id)) if memory_id else None,
            )
        updated = await db.update_automation(automation_id, **fields)
        if updated is None:
            raise HTTPException(404, "Automation not found")
        return updated


async def _expert(db, project_id, alias, selection):
    ref = selection.get("ref", {})
    scope = ref.get("scope", {"kind": "Project", "name": project_id})
    if ref.get("revision"):
        raise HTTPException(422, "An automation cannot pin an Expert revision.")
    source = await ManifestStore(db).by_name("Expert", scope, ref.get("name", alias))
    if source:
        if scope["kind"] == "Catalog" and source.get("owner_id") is None:
            selector = (
                source["document"]["metadata"]
                .get("annotations", {})
                .get("srw.io/bundled-selector")
            )
            if selector:
                return {"expert": selector}
        if source.get("linked_id"):
            return {"expert": "worker_base", "expert_id": str(source["linked_id"])}
    raise HTTPException(422, "An officer needs an available worker Expert.")


async def _half(db, project_id, user, resources, half):
    data = {field: half[key] for key, field in _FIELDS.items() if key in half}
    if "config" in half:
        data["config"] = deepcopy(data.pop("config_override"))
    for key in ("schedule", "enabled"):
        if key in half:
            data[key] = half[key]
    if "network" in half:
        data["network_tier"] = half["network"]
    if alias := half.get("expert"):
        data.update(await _expert(db, project_id, alias, resources["experts"][alias]))
    elif "expertName" in half:
        data["expert"] = half["expertName"]
    elif "expertId" in half:
        data.update(expert="worker_base", expert_id=half["expertId"])
    if "workspace" in half:
        workspace = half["workspace"]
        if workspace in ("none", "virtual"):
            config = data.setdefault("config", {})
            if "workspace" in config and not isinstance(config["workspace"], dict):
                raise HTTPException(422, "Invalid workspace configuration.")
            if "backend" in (config.get("workspace") or {}):
                raise HTTPException(422, "Choose the officer workspace only once.")
            config.setdefault("workspace", {})["backend"] = workspace
        elif isinstance(workspace, str):
            data["workspace"] = {"template": resources["workspaces"][workspace]}
        else:
            data["workspace"] = workspace
    if "connectors" in half:
        connectors = half["connectors"]
        if isinstance(connectors, list):
            selected = {}
            for alias in connectors:
                entry = resources["connectors"][alias]
                uid = await entry_datasource_id(
                    ManifestStore(db),
                    entry,
                    project_id=project_id,
                    account_id=user["id"],
                )
                if not uid:
                    raise HTTPException(
                        422, "An officer connector must identify a datasource."
                    )
                selected[alias] = {"ref": {"uid": uid}}
            connectors = selected
        data["connectors"] = connectors
    return data


async def reconcile_officers(db, project, previous, user, request):
    """Apply after project resources and connector links exist, inside apply's transaction."""
    from orchestrator.services import officer_setup

    spec = project["document"]["spec"]
    desired = spec.get("officers", {})
    old = previous["document"]["spec"].get("officers", {}) if previous else {}
    if not desired and not old:
        return
    project_id = str(project["linked_id"])
    await require_token_scopes(
        request, db, user, "admin", resource_type="manifest", resource_id=project_id
    )
    if (
        not user.get("is_admin")
        and await db.get_user_role_in_project(project_id, str(user["id"])) != "owner"
    ):
        raise HTTPException(
            403, "Only a project owner or administrator may change officers."
        )
    if desired:
        if (
            await db.fetchval(
                "SELECT status FROM projects WHERE id=$1", UUID(project_id)
            )
            == "archived"
        ):
            raise HTTPException(
                409, "Restore the project before setting up an officer."
            )
        if not await db.user_can_run_unattended_operations(user, project_id):
            raise HTTPException(
                403, "Setting up an officer requires unattended_operations."
            )
    if previous and previous["revision"] == project["revision"]:
        # Reapplying unchanged configuration cannot re-enable a worker stopped
        # at its daily limit, or move an already scheduled wake check.
        return
    for name in sorted(old.keys() - desired.keys()):
        async with db.acquire() as conn:
            await store.delete_officer_rows(conn, project_id, name)
    previous_resources = previous["document"]["spec"]["resources"] if previous else {}
    for name, officer in desired.items():
        if old.get(name) == officer and previous_resources == spec["resources"]:
            continue
        notices = officer.get("notices", {})
        try:
            setup = officer_setup.OfficerSpec(
                state=officer.get("state", "Active"),
                notices={
                    "woken": notices.get("woken", True),
                    "still_running_hours": notices.get("stillRunningHours", 24),
                },
                **({"memory": officer["memory"]} if "memory" in officer else {}),
                **{
                    role: await _half(
                        db, project_id, user, spec["resources"], officer.get(role, {})
                    )
                    for role in ("wake", "worker")
                },
            )
        except ValidationError as exc:
            raise HTTPException(
                422, f"Invalid automation settings for officer {name}."
            ) from exc
        await officer_setup.write_officer(
            db, project_id=project_id, name=name, spec=setup, caller=user
        )
