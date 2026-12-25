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


async def _old(db, *, edited=False, backfilled=False):
    document = next(shipped_predecessors(CONFIG, "centurion", 1))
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
            document, resolved, content_revision(resolved["spec"]), [], owner_id=None
        )
        await sync_expert_identity(db, row)
        return await store.by_name("Expert", SCOPE, "centurion")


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
async def test_operator_persona_stays_and_the_marker_prevents_a_later_repair(database):
    db = database
    old = await _old(db, edited=True)
    await seed_bundled_expert_manifests(db, CONFIG)
    new = await ManifestStore(db).by_id(old["id"])
    assert new["document"] == old["document"]
    assert new["resource_version"] == old["resource_version"]
    assert await db.fetchval("SELECT 1 FROM system_settings WHERE key=$1", MARKER)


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
