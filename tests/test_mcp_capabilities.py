"""Contract tests for the orchestrator-facing MCP tool surface."""

from __future__ import annotations

import ast
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from mcp_server.capabilities import TOOL_CAPABILITIES, WORKFLOW_DECISIONS
from shared.orch_surface.jobs import JOB_DESCRIPTORS

ROOT = Path(__file__).parent.parent
SERVER_PATH = ROOT / "src" / "mcp_server" / "server.py"


def _registered_tool_names() -> set[str]:
    tree = ast.parse(SERVER_PATH.read_text(encoding="utf-8"))
    handwritten = {
        node.name
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and any(
            isinstance(decorator, ast.Name) and decorator.id == "mcp_tool"
            for decorator in node.decorator_list
        )
    }
    return handwritten | {item.name for item in JOB_DESCRIPTORS}


def _source_schema() -> dict:
    """Load the real FastMCP schema in a clean interpreter.

    ``tests/test_mcp.py`` intentionally mocks FastMCP at import time, so a
    subprocess keeps this protocol contract independent of test order.
    """
    script = """
import asyncio
import json
from mcp_server.server import canonical_tool_schema

async def main():
    tools, digest = await canonical_tool_schema()
    print(json.dumps({"tools": tools, "digest": digest}, sort_keys=True))

asyncio.run(main())
"""
    env = dict(os.environ)
    env["MCP_TRANSPORT"] = "stdio"
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=ROOT,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(completed.stdout.strip().splitlines()[-1])


def _build_info(schema_artifact: Path) -> dict:
    script = """
import asyncio
import json
from mcp_server.server import _mcp_build_info

async def main():
    print(json.dumps(await _mcp_build_info(), sort_keys=True))

asyncio.run(main())
"""
    env = dict(os.environ)
    env.update(
        {
            "MCP_TRANSPORT": "stdio",
            "MCP_SCHEMA_ARTIFACT": str(schema_artifact),
            "SRW_SOURCE_REVISION": "source-test-revision",
            "SRW_RELEASE_VERSION": "test-release",
            "SRW_ARTIFACT_DIGEST": "sha256:image-test-digest",
        }
    )
    completed = subprocess.run(
        [sys.executable, "-c", script],
        cwd=ROOT,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(completed.stdout.strip().splitlines()[-1])


def test_every_registered_tool_has_exactly_one_capability_contract() -> None:
    assert _registered_tool_names() == set(TOOL_CAPABILITIES)
    # 115 existing tools, seven native manifest/resource operations, the
    # connector driver capability matrix, the three legacy officer controls and
    # the project-folder diff decision (accept_job_diff, reject_job_diff) and
    # the run record summary, get_officer and schedule_job.
    assert len(TOOL_CAPABILITIES) == 131
    assert "commission_officer" not in TOOL_CAPABILITIES


def test_capability_contract_records_required_risk_and_transport_fields() -> None:
    for name, contract in TOOL_CAPABILITIES.items():
        assert contract.name == name
        assert contract.operation.split(" ", 1)[0] in {
            "GET",
            "POST",
            "PUT",
            "PATCH",
            "DELETE",
        }
        assert contract.authorization
        assert contract.side_effects
        assert (
            contract.schema_source == "raw MCP tools/list inputSchema and outputSchema"
        )
        assert contract.coverage
        assert set(contract.annotations) == {
            "readOnlyHint",
            "destructiveHint",
            "idempotentHint",
            "openWorldHint",
        }
        if contract.read_only:
            assert not contract.destructive
            assert contract.idempotent
        elif name in ("create_job", "create_project_job", "schedule_job"):
            # Safe to repeat: the request carries an idempotency key.
            assert "idempotency key" in contract.retry_policy
        else:
            assert "single attempt" in contract.retry_policy


def test_raw_tools_list_matches_manifest_annotations_and_canonical_digest() -> None:
    document = _source_schema()
    tools = document["tools"]
    assert {tool["name"] for tool in tools} == set(TOOL_CAPABILITIES)

    for tool in tools:
        contract = TOOL_CAPABILITIES[tool["name"]]
        assert tool["annotations"] == contract.annotations
        metadata = tool["_meta"]["io.srw.capability"]
        assert metadata == contract.metadata()
        assert tool["inputSchema"]["type"] == "object"
        assert "outputSchema" in tool

    canonical = json.dumps(
        {"tools": tools},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    assert document["digest"] == f"sha256:{hashlib.sha256(canonical).hexdigest()}"


def test_health_build_info_reports_digest_provenance_and_artifact_match(
    tmp_path: Path,
) -> None:
    schema = _source_schema()
    artifact = tmp_path / "tool-schema.json"
    artifact.write_text(json.dumps(schema), encoding="utf-8")

    info = _build_info(artifact)

    assert info["tool_schema_revision"] == "24"
    assert info["tool_schema_digest"] == schema["digest"]
    assert info["schema_artifact_digest"] == schema["digest"]
    assert info["schema_artifact_status"] == "match"
    assert info["tool_count"] == 131
    assert info["source_revision"] == "source-test-revision"
    assert info["release_version"] == "test-release"
    assert info["artifact_digest"] == "sha256:image-test-digest"
    assert info["python_version"]
    assert info["fastmcp_version"]
    assert info["mcp_sdk_version"]

    artifact.write_text(
        json.dumps({"digest": schema["digest"], "tools": []}), encoding="utf-8"
    )
    assert _build_info(artifact)["schema_artifact_status"] == "mismatch"


def test_priority_job_project_and_connector_schema_drift_is_closed() -> None:
    tools = {tool["name"]: tool for tool in _source_schema()["tools"]}

    list_status = tools["list_jobs"]["inputSchema"]["properties"]["status"]
    assert "paused" in list_status["anyOf"][0]["enum"]

    job_fields = tools["create_job"]["inputSchema"]["properties"]
    assert {
        "expert_id",
        "kickoff_message",
        "priority",
        "context",
        "slot",
        "workspace",
        "phases",
        "network_tier",
    } <= set(job_fields)
    # project_id is deliberately model-visible on both lanes (explicit value
    # wins over the hidden lineage default); the rest of the lineage stays
    # server-bound.
    assert "project_id" in job_fields
    assert not {"user_id", "thread_id", "parent_job_id"} & set(job_fields)
    # datasource_ids left this descriptor with the dispatch-time attach
    # (2afbf956): its callers are dispatchers with no basis for connector
    # surgery, and an advertised array invited the empty one, which reads as
    # neutral but means "attach nothing". Omission now resolves the project's
    # auto-attach defaults server-side. Narrowing stays on the surfaces a
    # human reviews — create_project_job below, REST, cockpit.
    assert "datasource_ids" not in job_fields

    project_job_fields = tools["create_project_job"]["inputSchema"]["properties"]
    assert {
        "expert_id",
        "kickoff_message",
        "priority",
        "context",
        "required_deliverables",
        "workspace",
        "phases",
        "network_tier",
    } <= set(project_job_fields)
    # ``phases`` is an optional boolean on both creation tools: the raw MCP
    # schema types it, so a client sees true/false without prose, and an
    # omitted value (the expert's own setting) is the default.
    for fields in (job_fields, project_job_fields):
        assert {branch.get("type") for branch in fields["phases"]["anyOf"]} == {
            "boolean",
            "null",
        }
        assert fields["phases"].get("default") is None
    assert project_job_fields["datasource_ids"]["type"] == "array"
    assert "anyOf" not in project_job_fields["datasource_ids"]

    persistent_thread_schema = tools["create_persistent_thread"]["inputSchema"]
    persistent_thread_fields = persistent_thread_schema["properties"]
    assert "workspace" in persistent_thread_fields
    assert persistent_thread_fields["datasource_ids"]["type"] == "array"
    assert "anyOf" not in persistent_thread_fields["datasource_ids"]
    assert "datasource_ids" not in persistent_thread_schema.get("required", [])

    # The network is a closed vocabulary on every tool that creates work: the
    # raw schema names the three networks, in reach order, so a client sees
    # them without prose. Omitted (null) is the default.
    from shared.network_tiers import NETWORK_TIERS

    for fields in (job_fields, project_job_fields, persistent_thread_fields):
        (choice,) = [
            branch for branch in fields["network_tier"]["anyOf"] if "enum" in branch
        ]
        assert choice["enum"] == list(NETWORK_TIERS)
        assert {"type": "null"} in fields["network_tier"]["anyOf"]
        assert fields["network_tier"].get("default") is None
    # A project's default takes the same three, and "" to clear it back to
    # the installation's default.
    project_network = tools["update_project"]["inputSchema"]["properties"][
        "network_tier"
    ]
    (choice,) = [branch for branch in project_network["anyOf"] if "enum" in branch]
    assert choice["enum"] == [*NETWORK_TIERS, ""]
    assert project_network.get("default") is None

    for tool_name in ("create_project", "update_project"):
        properties = tools[tool_name]["inputSchema"]["properties"]
        assert "default_config_override" in properties

    connector = tools["create_datasource"]["inputSchema"]["properties"]
    # Every type the API accepts, from the driver specs; ``credentials`` was
    # once missing from a hand-kept copy.
    from shared.runtime.core.datasource_catalog import DATASOURCE_TYPE_IDS

    assert connector["type"]["enum"] == list(DATASOURCE_TYPE_IDS)
    assert "credentials" in connector["type"]["enum"]
    assert {
        "config",
        "is_global",
        "read_only",
        "scope_mode",
        "project_ids",
        "auto_attach",
    } <= set(connector)
    assert "job_id" not in connector
    assert connector["scope_mode"]["enum"] == ["all", "projects"]
    assert connector["project_ids"]["type"] == "array"

    connector_update = tools["update_datasource"]["inputSchema"]["properties"]
    assert {
        "config",
        "is_global",
        "read_only",
        "scope_mode",
        "project_ids",
        "auto_attach",
        "policy_revision",
    } <= set(connector_update)
    for field in ("scope_mode", "project_ids", "auto_attach", "policy_revision"):
        assert "anyOf" not in connector_update[field]

    connector_list = tools["list_datasources"]["inputSchema"]["properties"]
    assert {
        "ds_type",
        "q",
        "project_id",
        "scope_mode",
        "auto_attach",
        "visibility",
        "ownership",
        "availability",
        "limit",
        "cursor",
    } <= set(connector_list)
    assert connector_list["scope_mode"]["enum"] == ["all", "projects"]
    assert connector_list["visibility"]["enum"] == ["public", "private"]
    assert connector_list["ownership"]["enum"] == ["mine", "shared"]
    assert connector_list["availability"]["enum"] == [
        "all",
        "projects",
        "unavailable",
    ]

    connector_get = tools["get_datasource"]["inputSchema"]
    assert connector_get["required"] == ["datasource_id"]


def test_missing_rest_workflows_have_an_explicit_decision() -> None:
    expected = {
        "direct job message-thread retrieval",
        "job accept/reject review actions",
        "job export",
        "job workspace upgrade, snapshot, and IDE controls",
        "persistent-session input and interrupt",
        "persistent approvals",
        "persistent configuration and tool-group mutation",
        "persistent cloud-diff internals",
        "datasource eligibility",
        "datasource indexing status and reindex",
        "user expert and skill administration",
    }
    assert {decision.workflow for decision in WORKFLOW_DECISIONS} == expected
    for decision in WORKFLOW_DECISIONS:
        assert decision.disposition in {
            "required",
            "intentionally_excluded",
            "superseded",
        }
        assert decision.authorization
        assert decision.reason
