"""Bundled repairs leave every operator variation owned by the operator."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from shared.manifests import parse_documents
from shared.manifests.resolution import content_revision
from shared.runtime.core.srw_manifest_config import srw_private_config
from orchestrator.services.bundled_expert_upgrades import (
    shipped_predecessors,
    upgrade_bundled_expert,
)

CONFIG = Path(__file__).resolve().parents[1] / "config"


def shipped():
    return parse_documents((CONFIG / "experts/centurion/config.yaml").read_text())[0]


def old_row(version=1):
    document = next(shipped_predecessors(CONFIG, "centurion", version))
    return {
        "id": uuid4(),
        "linked_id": uuid4(),
        "resource_version": 3,
        "document": document,
        "resolved": deepcopy(document),
        "revision": content_revision(document["spec"]),
    }


def mocks(row):
    db = AsyncMock()
    db.fetchval.return_value = None
    db.fetchrow.return_value = row
    db.fetch.return_value = []
    store = AsyncMock()
    store.save.return_value = ({"kind": "Expert"}, True)
    return db, store


@pytest.mark.asyncio
async def test_exact_old_content_is_saved_as_one_new_revision_with_the_same_identity():
    row = old_row()
    db, store = mocks(row)
    assert await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    assert "FOR UPDATE" in db.fetchrow.call_args.args[0]
    args, kwargs = store.save.call_args
    assert args[0] == shipped()
    assert kwargs["linked_id"] == row["linked_id"]
    assert kwargs["expected_version"] == 3
    assert "prompts" not in srw_private_config(args[0])
    assert db.execute.call_args.args[1] == "experts.centurion.seed.1"


@pytest.mark.parametrize(
    "edit",
    [
        "persona",
        "tools",
        "description",
        "workspace",
        "image",
        "phases",
        "layers",
        "tags",
    ],
)
@pytest.mark.asyncio
async def test_any_operator_edit_stays(edit):
    row = old_row()
    document = row["document"]
    private = document["spec"]["runtime"]["config"]
    if edit == "persona":
        private["prompts"] = {"persona": "Our own officer."}
    elif edit == "tools":
        private["config"]["tools"]["research"] = ["web_search"]
    elif edit == "description":
        document["metadata"]["annotations"]["srw.io/description"] += " Our edit."
    elif edit == "workspace":
        document["spec"]["workspacePreference"] = {"backend": "sandbox"}
    elif edit == "image":
        document["spec"]["runtime"]["image"] = "our/image:1"
    elif edit == "phases":
        private["config"]["phases"] = False
    elif edit == "layers":
        private["layers"] = [{"autonomy": "review"}]
    elif edit == "tags":
        document["metadata"]["tags"].append("ours")
    row["resolved"] = deepcopy(document)
    row["revision"] = content_revision(document["spec"])
    db, store = mocks(row)
    assert not await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    store.save.assert_not_called()
    db.fetch.assert_not_called()
    assert db.execute.call_args.args[1] == "experts.centurion.seed.1"


@pytest.mark.asyncio
async def test_a_second_start_does_not_read_or_repair_the_row():
    db, store = mocks(old_row())
    db.fetchval.return_value = 1
    assert not await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    db.fetchrow.assert_not_called()
    store.save.assert_not_called()
    db.execute.assert_not_called()


@pytest.mark.asyncio
async def test_a_failed_save_is_not_marked_done():
    db, store = mocks(old_row())
    store.save.side_effect = RuntimeError("write failed")
    with pytest.raises(RuntimeError, match="write failed"):
        await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    db.execute.assert_not_called()


@pytest.mark.parametrize("bad", ["digest", "resolved", "managed"])
@pytest.mark.asyncio
async def test_inconsistent_or_managed_content_is_left_alone(bad):
    row = old_row()
    if bad == "digest":
        row["revision"] = "broken"
    elif bad == "resolved":
        row["resolved"]["spec"]["runtime"]["config"]["config"]["autonomy"] = "review"
        row["revision"] = content_revision(row["resolved"]["spec"])
    else:
        row["managed_by"] = uuid4()
    db, store = mocks(row)
    assert not await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    store.save.assert_not_called()


@pytest.mark.asyncio
async def test_standing_sessions_keep_prior_tools_and_their_own_overrides():
    import json

    row = old_row()
    db, store = mocks(row)
    session_id = uuid4()
    override = {
        "llm": {"model": "operator-model"},
        "officer": {"enabled": True, "max_actions_per_wake": 17},
    }
    db.fetch.return_value = [
        {"id": session_id, "metadata": {"config_override": override}}
    ]
    assert await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    assert "FOR UPDATE" in db.fetch.call_args.args[0]
    saved = json.loads(db.execute.call_args_list[0].args[2])
    assert saved["officer"]["enabled"] is True
    assert saved["officer"]["max_actions_per_wake"] == 17
    assert saved["llm"]["model"] == "operator-model"
    assert "reply_to_job_message" in saved["tools"]["job_control"]
    assert (
        saved["tools"]["job_control"]
        != srw_private_config(shipped())["config"]["tools"]["job_control"]
    )


@pytest.mark.parametrize("encoded", [False, True])
@pytest.mark.asyncio
async def test_preservation_leaves_project_paths_at_their_original_priority(encoded):
    import json

    from orchestrator.services.config_resolver import resolve_config
    from orchestrator.services.manifest_experts import project_expert_resource

    row = old_row()
    db, store = mocks(row)
    project_override = {
        "tools": {"job_control": []},
        "officer": {"max_actions_per_wake": 23},
    }
    own = {
        "officer": {"enabled": True},
        "llm": {"model": "owner-model", "temperature": None},
    }
    db.fetch.return_value = [
        {
            "id": uuid4(),
            "project_id": uuid4(),
            "metadata": {"expert_id": str(row["linked_id"]), "config_override": own},
        }
    ]
    db.get_project_expert_link.return_value = {
        "config_override": json.dumps(project_override) if encoded else project_override
    }
    before = resolve_config(
        base_config_name="session_base",
        expert_row=project_expert_resource({}, row),
        project_overrides=project_override,
        request_override=own,
    )
    await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    saved = json.loads(db.execute.call_args_list[0].args[2])
    assert "job_control" not in saved["tools"]
    assert "max_actions_per_wake" not in saved["officer"]
    assert saved["llm"]["temperature"] is None
    assert (
        saved["tools"]["orchestrator"]
        == srw_private_config(row["document"])["config"]["tools"]["orchestrator"]
    )
    after = resolve_config(
        base_config_name="session_base",
        expert_row=project_expert_resource({}, {**row, "document": shipped()}),
        project_overrides=project_override,
        request_override=saved,
    )
    for group in ("job_control", "orchestrator"):
        assert after["agent"]["tools"][group] == before["agent"]["tools"][group]
    assert after["agent"]["officer"] == before["agent"]["officer"]
    assert after["agent"]["llm"] == before["agent"]["llm"]


@pytest.mark.parametrize(
    "layer", ["project_overrides", "db_overrides", "user_settings", "request_override"]
)
def test_omitting_upper_paths_preserves_each_resolver_layer(layer):
    from orchestrator.services.bundled_expert_upgrades import _without_overrides
    from orchestrator.services.config_resolver import resolve_config
    from orchestrator.services.manifest_experts import project_expert_resource
    from shared.runtime.core.loader import deep_merge

    row = old_row()
    upper = {"tools": {"job_control": []}, "llm": {"temperature": 0.17}}
    preserved = srw_private_config(row["document"])["config"]
    preserved = _without_overrides(preserved, upper)
    assert "job_control" not in preserved["tools"]
    overrides = {layer: upper}
    before = resolve_config(
        base_config_name="session_base",
        expert_row=project_expert_resource({}, row),
        **overrides,
    )
    overrides["request_override"] = (
        preserved if layer != "request_override" else deep_merge(upper, preserved)
    )
    after = resolve_config(
        base_config_name="session_base",
        expert_row=project_expert_resource({}, {**row, "document": shipped()}),
        **overrides,
    )
    for group in ("job_control", "orchestrator"):
        assert after["agent"]["tools"][group] == before["agent"]["tools"][group]
    assert after["agent"]["llm"] == before["agent"]["llm"]


def test_omitting_paths_keeps_siblings_and_honours_parent_clears_and_lists():
    from orchestrator.services.bundled_expert_upgrades import _without_overrides

    assert _without_overrides(
        {
            "tools": {"job_control": ["old"], "research": ["web_search"]},
            "llm": {"model": "old"},
        },
        {"tools": {"job_control": []}, "llm": None},
    ) == {"tools": {"research": ["web_search"]}}


@pytest.mark.asyncio
async def test_preserved_standing_session_keeps_its_legacy_persona_and_routed_tools():
    import json
    from orchestrator.services.config_resolver import resolve_config
    from orchestrator.services.manifest_experts import project_expert_resource
    from shared.runtime.core.loader import (
        get_all_tool_names,
        get_phase_system_prompt,
        load_config_from_resolved,
    )

    row = old_row()
    db, store = mocks(row)
    db.fetch.return_value = [
        {"id": uuid4(), "metadata": {"config_override": {"officer": {"enabled": True}}}}
    ]
    await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    override = json.loads(db.execute.call_args_list[0].args[2])
    current = project_expert_resource({}, {**row, "document": shipped()})
    blob = resolve_config(
        base_config_name="session_base",
        expert_row=current,
        expert_type="session",
        request_override=override,
    )
    config = load_config_from_resolved(blob)
    assert "reply_to_job_message" in get_all_tool_names(config)
    assert "<backlog_doctrine>" in get_phase_system_prompt(
        config, is_strategic=False, prompt_type="interactive"
    )


@pytest.mark.parametrize("flag", ["enabled", "conference"])
def test_freezing_standing_identity_keeps_an_operator_persona_authoritative(flag):
    from orchestrator.services.config_resolver import resolve_config
    from orchestrator.services.manifest_experts import project_expert_resource
    from shared.runtime.core.loader import (
        get_phase_system_prompt,
        load_config_from_resolved,
    )

    row = old_row()
    document = shipped()
    document["spec"]["runtime"]["config"]["prompts"] = {
        "persona": "The operator chose this identity."
    }
    expert = project_expert_resource({}, {**row, "document": document})
    blob = resolve_config(
        base_config_name="session_base",
        expert_row=expert,
        expert_type="session",
        request_override={"officer": {flag: True}},
    )
    config = load_config_from_resolved(blob)
    prompt = get_phase_system_prompt(
        config, is_strategic=False, prompt_type="interactive"
    )
    assert "The operator chose this identity." in prompt
    assert "<backlog_doctrine>" not in prompt


@pytest.mark.asyncio
async def test_imported_unedited_persona_and_automatic_phases_are_repaired():
    from orchestrator.services.manifest_experts import expert_manifest

    row = old_row()
    old_config = srw_private_config(row["document"])["config"]
    document = expert_manifest(
        {
            "name": "centurion",
            "expert_type": "session",
            "config": old_config,
            **{
                key: old_config[key]
                for key in ("display_name", "description", "icon", "color")
            },
            "tags": row["document"]["metadata"]["tags"],
        }
    )
    row["document"] = document
    private = document["spec"]["runtime"]["config"]
    private["prompts"] = {
        "persona": (CONFIG / "experts/centurion/legacy_persona.txt").read_text()
    }
    private["config"]["phases"] = True
    row["resolved"] = deepcopy(document)
    row["revision"] = content_revision(document["spec"])
    db, store = mocks(row)
    # The backfill commits the row, then its marker.
    row["updated_at"] = datetime.now(timezone.utc)
    db.fetchval.side_effect = [None, row["updated_at"] + timedelta(milliseconds=150)]
    assert await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    assert "phases" not in srw_private_config(store.save.call_args.args[0])["config"]


@pytest.mark.asyncio
@pytest.mark.parametrize("backfill", ["never ran", "ran before the edit"])
async def test_phases_an_operator_turned_on_are_an_edit(backfill):
    row = old_row()
    for view in ("document", "resolved"):
        row[view]["spec"]["runtime"]["config"]["config"]["phases"] = True
    row["revision"] = content_revision(row["document"]["spec"])
    row["updated_at"] = datetime.now(timezone.utc)
    marked_at = None if backfill == "never ran" else row["updated_at"] - timedelta(1)
    db, store = mocks(row)
    db.fetchval.side_effect = [None, marked_at]
    assert not await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    store.save.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_operator_can_replace_centurion_with_a_generic_harness():
    row = old_row()
    runtime = row["document"]["spec"]["runtime"]
    runtime.pop("adapter")
    runtime.pop("config")
    runtime["image"] = "our/harness:1"
    row["resolved"] = deepcopy(row["document"])
    row["revision"] = content_revision(row["resolved"]["spec"])
    db, store = mocks(row)
    assert not await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    store.save.assert_not_called()


@pytest.mark.asyncio
async def test_the_second_update_gives_the_updated_centurion_read_file():
    row = old_row(2)
    tools = srw_private_config(row["document"])["config"]["tools"]
    assert tools["workspace"] == []
    db, store = mocks(row)
    # The first update does not know this content and leaves it alone.
    assert not await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=1)
    assert await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=2)
    saved = srw_private_config(store.save.call_args.args[0])["config"]["tools"]
    # It writes today's content, so what later updates bring comes along.
    now = srw_private_config(shipped())["config"]["tools"]
    assert saved == {
        **tools,
        "workspace": ["read_file"],
        "job_control": now["job_control"],
    }
    assert db.execute.call_args.args[1] == "experts.centurion.seed.2"


@pytest.mark.asyncio
async def test_the_second_update_leaves_an_edited_and_a_current_centurion_alone():
    edited = old_row(2)
    for view in ("document", "resolved"):
        edited[view]["spec"]["runtime"]["config"]["config"]["tools"]["workspace"] = [
            "write_file"
        ]
    edited["revision"] = content_revision(edited["resolved"]["spec"])
    current = old_row(2)
    current["document"] = shipped()
    current["resolved"] = shipped()
    current["revision"] = content_revision(shipped()["spec"])
    for row in (edited, current):
        db, store = mocks(row)
        assert not await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=2)
        store.save.assert_not_called()
        # No standing session is touched either.
        db.fetch.assert_not_called()
        assert db.execute.call_args.args[1] == "experts.centurion.seed.2"


@pytest.mark.asyncio
async def test_the_third_update_lets_centurion_plan_a_run_of_its_own():
    row = old_row(3)
    before = srw_private_config(row["document"])["config"]["tools"]
    assert "schedule_job" not in before["job_control"]
    db, store = mocks(row)
    for version in (1, 2):
        assert not await upgrade_bundled_expert(
            db, store, CONFIG, shipped(), version=version
        )
    assert await upgrade_bundled_expert(db, store, CONFIG, shipped(), version=3)
    after = srw_private_config(store.save.call_args.args[0])["config"]["tools"]
    assert set(after["job_control"]) - set(before["job_control"]) == {"schedule_job"}
    assert {**after, "job_control": 0} == {**before, "job_control": 0}
    assert db.execute.call_args.args[1] == "experts.centurion.seed.3"


def test_every_update_has_the_content_it_replaces():
    from orchestrator.services.bundled_expert_upgrades import CENTURION_UPGRADES

    folder = CONFIG / "experts" / "centurion" / "upgrades"
    assert {int(path.stem) for path in folder.glob("*.json")} == set(CENTURION_UPGRADES)
