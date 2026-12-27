"""Catalog repair and concurrent starts use the real revision and row locks."""

import asyncio
from copy import deepcopy
import json
from pathlib import Path
from uuid import uuid4

import pytest

from orchestrator.database.postgres import PostgresDB
from orchestrator.services.bundled_expert_upgrades import shipped_predecessors
from orchestrator.services.manifest_experts import (
    seed_bundled_expert_manifests,
    sync_expert_identity,
)
from orchestrator.services.manifest_store import ManifestStore
from shared.manifests import preview_documents
from shared.manifests.resolution import content_revision
from tests import test_manifest_native_full_schema as full_schema

postgres_url = full_schema.postgres_url
database = full_schema.database
CONFIG = Path(__file__).resolve().parents[1] / "config"
SCOPE = {"kind": "Catalog", "name": "shared"}
MARKER = "experts.centurion.seed.1"
SECOND_MARKER = "experts.centurion.seed.2"


async def _old(db, *, edited=False, backfilled=False, linked_id=None, version=1):
    document = next(shipped_predecessors(CONFIG, "centurion", version))
    private = document["spec"]["runtime"]["config"]
    if edited:
        private["prompts"] = {"persona": "The operator's own officer."}
    if backfilled:
        private["config"]["phases"] = True
    resolved = preview_documents([document])["resolved"][0]
    async with db.transaction_scope():
        store = ManifestStore(db)
        await store.lock_catalog()
        await store.lock_identity(document)
        row, _ = await store.save(
            document,
            resolved,
            content_revision(resolved["spec"]),
            [],
            owner_id=None,
            linked_id=linked_id,
        )
        await sync_expert_identity(db, row)
    if backfilled:
        # In its own transaction, after the row: as the backfill writes it.
        await db.execute(
            "INSERT INTO system_settings (key, value, updated_at, updated_by) "
            "VALUES ('jobs.phases_backfill', '{}'::jsonb, now(), 'test')"
        )
    return await ManifestStore(db).by_name("Expert", SCOPE, "centurion")


@pytest.mark.asyncio
async def test_two_starts_upgrade_exactly_once_and_keep_history(database):
    db = database
    old = await _old(db, backfilled=True)
    results = await asyncio.gather(
        *(seed_bundled_expert_manifests(db, CONFIG) for _ in range(2))
    )
    assert len(results) == 2
    new = await ManifestStore(db).by_id(old["id"])
    assert new["id"] == old["id"] and new["linked_id"] == old["linked_id"]
    assert new["resource_version"] == old["resource_version"] + 1
    assert "officer" not in new["document"]["spec"]["runtime"]["config"]["config"]
    assert "phases" not in new["document"]["spec"]["runtime"]["config"]["config"]
    historic = await ManifestStore(db).by_name(
        "Expert", SCOPE, "centurion", revision=old["revision"]
    )
    assert historic["resolved"] == old["resolved"]
    await seed_bundled_expert_manifests(db, CONFIG)
    assert (await ManifestStore(db).by_id(old["id"]))["resource_version"] == new[
        "resource_version"
    ]


@pytest.mark.asyncio
async def test_an_installation_with_the_first_update_gets_the_second_once(database):
    db = database
    old = await _old(db, version=2)
    await db.execute(
        "INSERT INTO system_settings (key, value, updated_at, updated_by) "
        "VALUES ($1, '{\"updated\": true}'::jsonb, now(), 'test')",
        MARKER,
    )
    await asyncio.gather(*(seed_bundled_expert_manifests(db, CONFIG) for _ in range(2)))
    new = await ManifestStore(db).by_id(old["id"])
    assert new["resource_version"] == old["resource_version"] + 1
    tools = new["document"]["spec"]["runtime"]["config"]["config"]["tools"]
    assert tools["workspace"] == ["read_file"]
    marker = await db.fetchval(
        "SELECT value FROM system_settings WHERE key=$1", SECOND_MARKER
    )
    marker = json.loads(marker) if isinstance(marker, str) else marker
    assert marker == {"updated": True}


@pytest.mark.asyncio
async def test_operator_persona_stays_and_the_marker_prevents_a_later_repair(database):
    db = database
    old = await _old(db, edited=True)
    await seed_bundled_expert_manifests(db, CONFIG)
    new = await ManifestStore(db).by_id(old["id"])
    assert new["document"] == old["document"]
    assert new["resource_version"] == old["resource_version"]
    for marker in (MARKER, SECOND_MARKER):
        assert await db.fetchval("SELECT 1 FROM system_settings WHERE key=$1", marker)


@pytest.mark.asyncio
async def test_operator_edit_committed_while_startup_waits_is_preserved(
    database, monkeypatch
):
    db = database
    old = await _old(db)
    # A separate store has no inherited transaction connection from this task.
    competitor = PostgresDB(db._connection_string)
    await competitor.connect()
    waiting = asyncio.Event()
    original_lock = ManifestStore.lock_catalog

    async def lock(store):
        if store.db is competitor:
            waiting.set()
        await original_lock(store)

    monkeypatch.setattr(ManifestStore, "lock_catalog", lock)
    try:
        async with db.transaction_scope():
            store = ManifestStore(db)
            await store.lock_catalog()
            document = deepcopy(old["document"])
            document["spec"]["runtime"]["config"]["prompts"] = {
                "persona": "Concurrent edit."
            }
            task = asyncio.create_task(
                seed_bundled_expert_manifests(competitor, CONFIG)
            )
            await asyncio.wait_for(waiting.wait(), timeout=5)
            resolved = preview_documents([document])["resolved"][0]
            await store.lock_identity(document)
            await store.save(
                document,
                resolved,
                content_revision(resolved["spec"]),
                [],
                owner_id=None,
                linked_id=old["linked_id"],
                expected_version=old["resource_version"],
            )
        await asyncio.wait_for(task, timeout=15)
        new = await ManifestStore(db).by_id(old["id"])
        assert new["document"] == document
        assert new["resource_version"] == old["resource_version"] + 1
    finally:
        await competitor.disconnect()


@pytest.mark.asyncio
async def test_standing_officer_keeps_the_old_tools(database):
    # A session names a shared Catalog expert by its selector: the Catalog row
    # has no linked expert id.
    db = database
    await _old(db)
    owner = await db.create_user("Standing officer owner")
    thread_id = uuid4()
    await db.execute(
        """INSERT INTO threads(id,user_id,config_name,metadata)
        VALUES($1,$2,'centurion',$3::jsonb)""",
        thread_id,
        owner["id"],
        json.dumps(
            {
                "unrelated": "keep",
                "config_override": {
                    "officer": {"enabled": True},
                    "llm": {"model": "owner-model"},
                },
            }
        ),
    )
    await seed_bundled_expert_manifests(db, CONFIG)
    raw = await db.fetchval("SELECT metadata FROM threads WHERE id=$1", thread_id)
    metadata = json.loads(raw) if isinstance(raw, str) else raw
    assert metadata["unrelated"] == "keep"
    override = metadata["config_override"]
    assert "reply_to_job_message" in override["tools"]["job_control"]
    assert override["llm"]["model"] == "owner-model"
    assert override["officer"]["enabled"] is True


@pytest.mark.asyncio
async def test_standing_upgrade_preserves_project_and_thread_override_paths(database):
    from orchestrator.services.config_resolver import resolve_config
    from orchestrator.services.manifest_experts import project_expert_resource

    db = database
    expert_id = await db.fetchval(
        "INSERT INTO experts(name,display_name,expert_type,managed_key,is_global) "
        "VALUES('centurion','Centurion','session','test-centurion-seed',TRUE) RETURNING id"
    )
    old = await _old(db, linked_id=expert_id)
    owner = await db.create_user("Project officer owner")
    project_id = await db.fetchval(
        "INSERT INTO projects(name) VALUES('Officer') RETURNING id"
    )
    project_override = {
        "tools": {"job_control": []},
        "officer": {"max_actions_per_wake": 23},
    }
    await db.execute(
        "INSERT INTO project_experts(project_id,expert_id,config_override) VALUES($1,$2,$3::jsonb)",
        project_id,
        expert_id,
        json.dumps(project_override),
    )
    own = {
        "officer": {"enabled": True},
        "llm": {"model": "owner-model", "temperature": None},
    }
    thread_id = uuid4()
    await db.execute(
        "INSERT INTO threads(id,user_id,project_id,config_name,metadata) VALUES($1,$2,$3,'centurion',$4::jsonb)",
        thread_id,
        owner["id"],
        project_id,
        json.dumps({"expert_id": str(expert_id), "config_override": own}),
    )
    before = resolve_config(
        base_config_name="session_base",
        expert_row=project_expert_resource({}, old),
        project_overrides=project_override,
        request_override=own,
    )
    await seed_bundled_expert_manifests(db, CONFIG)
    raw = await db.fetchval("SELECT metadata FROM threads WHERE id=$1", thread_id)
    metadata = json.loads(raw) if isinstance(raw, str) else raw
    saved = metadata["config_override"]
    assert "job_control" not in saved["tools"]
    assert "max_actions_per_wake" not in saved["officer"]
    assert saved["llm"]["temperature"] is None
    new = await ManifestStore(db).by_id(old["id"])
    after = resolve_config(
        base_config_name="session_base",
        expert_row=project_expert_resource({}, new),
        project_overrides=project_override,
        request_override=saved,
    )
    assert (
        after["agent"]["tools"]["job_control"]
        == before["agent"]["tools"]["job_control"]
        == []
    )
    assert (
        after["agent"]["tools"]["orchestrator"]
        == before["agent"]["tools"]["orchestrator"]
    )
    assert after["agent"]["officer"] == before["agent"]["officer"]
    assert after["agent"]["llm"] == before["agent"]["llm"]


@pytest.mark.asyncio
async def test_failed_upgrade_rolls_back_the_revision_and_marker(database, monkeypatch):
    db = database
    old = await _old(db)
    original_save = ManifestStore.save

    async def fail_centurion(store, document, *args, **kwargs):
        if document["metadata"]["name"] == "centurion":
            raise RuntimeError("write failed")
        return await original_save(store, document, *args, **kwargs)

    monkeypatch.setattr(ManifestStore, "save", fail_centurion)
    with pytest.raises(RuntimeError, match="write failed"):
        await seed_bundled_expert_manifests(db, CONFIG)
    assert (await ManifestStore(db).by_id(old["id"]))["revision"] == old["revision"]
    assert not await db.fetchval("SELECT 1 FROM system_settings WHERE key=$1", MARKER)


@pytest.mark.asyncio
async def test_a_fresh_catalog_gets_the_current_centurion_and_preserves_a_deletion(
    database,
):
    from shared.manifests import parse_documents

    db = database
    await seed_bundled_expert_manifests(db, CONFIG)
    row = await ManifestStore(db).by_name("Expert", SCOPE, "centurion")
    assert (
        row["document"]
        == parse_documents((CONFIG / "experts/centurion/config.yaml").read_text())[0]
    )
    await db.execute("UPDATE srw_resources SET deleted_at=now() WHERE id=$1", row["id"])
    await seed_bundled_expert_manifests(db, CONFIG)
    assert await ManifestStore(db).by_name("Expert", SCOPE, "centurion") is None
