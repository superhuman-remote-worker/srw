"""The MCP run record summary, read from records the orchestrator's builder makes.

The record is built by ``orchestrator.services.run_record`` itself, so the
summary is held to the document's real shape: digest checked by slicing the
served bytes, long and short texts hashed alike, images by role, connectors
by the name the agent saw, model-input variants by hash, ``not_recorded`` as
the record says it. The tool is driven with a mocked client.
"""

from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch
from uuid import UUID

import httpx
import pytest

from mcp_server.run_record_summary import (
    NotARunRecord,
    record_bytes,
    summarise_run_record,
    text_hash,
)
from orchestrator.services import run_record as rr

os.environ.setdefault("MCP_TRANSPORT", "stdio")

from mcp_server import server as mcp_server_module  # noqa: E402

T0 = datetime(2026, 12, 3, 10, 0, 0, 123456, tzinfo=timezone.utc)
JOB = UUID("11111111-1111-4111-8111-111111111111")
PROJECT = UUID("33333333-3333-4333-8333-333333333333")
CONNECTOR = "55555555-5555-4555-8555-555555555555"
GATED = "66666666-6666-4666-8666-666666666666"
LONG_SYSTEM = "You are a careful worker. " * 80 + "\nCurrent date: <date>"
SHORT_SYSTEM = "You are brief.\nCurrent date: <date>"
TOOLS = [{"type": "function", "function": {"name": "read_file"}}]
AGENT_DIGEST = "sha256:" + "a1" * 32
WORKSPACE_DIGEST = "sha256:" + "b2" * 32
LOCAL_DIGEST = "sha256:" + "c3" * 32


def _sha(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def _image(role, container, digest, *, repository=None, reason=None):
    return {
        "role": role,
        "container": container,
        "requested_image": f"{repository or 'local'}:tag",
        "image_id": f"{repository}@{digest}" if repository else digest,
        "digest": digest,
        "repository": repository,
        "pullable": repository is not None,
        "registry_scope": "remote" if repository else None,
        "reason": reason,
        "source": "observed",
        "node_name": "node-1",
    }


def _start():
    return {
        "id": UUID("44444444-4444-4444-8444-444444444444"),
        "lane": "pinned",
        "start_kind": "start",
        "started_at": T0 + timedelta(minutes=1),
        "execution_id": None,
        "execution_generation": None,
        "execution_revision": None,
        "delivery_path": "flat",
        "agent": {
            "agent_id": "agent-1",
            "build_sha": "f214aba37",
            "reported_by": "agents_row",
        },
        "images": [
            _image("agent", "agent", AGENT_DIGEST, repository="ghcr.io/srw/agent"),
            _image(
                "workspace",
                "workspace",
                WORKSPACE_DIGEST,
                repository="ghcr.io/srw/workspace",
            ),
            _image(
                "workspace",
                "canary-wait",
                LOCAL_DIGEST,
                reason="reached the node without a registry digest",
            ),
        ],
        "orchestrator": {"release": "0.5.0"},
        "workspace": {"backend": "container"},
        "network": {"tier": "internet-only", "public_internet": True},
        "delivered": {"set": {}, "removed": []},
        "model_routes": [],
        "connectors": [
            {
                "connector_id": GATED,
                "name_seen": "Old shell",
                "delivered": False,
                "not_delivered": "stdio_retired",
            },
            {
                "connector_id": CONNECTOR,
                "name_seen": "Notes",
                "delivered": True,
                "not_delivered": None,
            },
        ],
        "capture_errors": [],
    }


def _variant(system, *, calls, minutes):
    return {
        "request_id": 7 + minutes,
        "status": "ok",
        "model": "deepseek-v4-flash",
        "agent_type": "universal",
        "system_message": system,
        "tools": TOOLS,
        "wire_params": {"temperature": 0.7},
        "model_kwargs": {"temperature": 0.7},
        "first_at": T0 + timedelta(minutes=minutes),
        "last_at": T0 + timedelta(minutes=minutes + 1),
        "calls": calls,
        "dates": ["2026-12-03 (Thursday, UTC)"],
    }


def _model_inputs():
    return {
        "has_rows": True,
        "main": [
            _variant(LONG_SYSTEM, calls=3, minutes=2),
            _variant(SHORT_SYSTEM, calls=1, minutes=5),
        ],
        "subagents": [],
        "returned_models": [
            {"requested": "deepseek-v4-flash", "returned": "dsv4-0928", "calls": 4}
        ],
        "finish_reasons": [{"finish_reason": "stop", "calls": 4}],
        "calls": {
            "total": 4,
            "by_call_type": {"main": {"total": 4, "ok": 4, "error": 0, "rejected": 0}},
            "by_status": {"ok": 4, "error": 0, "rejected": 0},
            "replayed": 0,
        },
        "receipts": {
            "state": "unknown",
            "complete": None,
            "pieces": [],
            "totals": None,
        },
    }


def _record(**changes) -> rr.RunRecord:
    facts = {
        "kind": "job",
        "row": {
            "id": JOB,
            "status": "completed",
            "origin": "user",
            "project_id": PROJECT,
            "created_at": T0,
            "config_name": "worker_base",
            "expert_id": None,
            "config_override": None,
            "description": "Summarise the notes.",
            "resolved_config": {"llm": {"model": "deepseek-v4-flash"}},
            "execution_id": None,
            "harness_adapter": None,
        },
        "starts": [_start()],
        "starts_recorded_from": T0 - timedelta(days=1),
        "model_inputs": _model_inputs(),
        "model_inputs_missing": None,
    }
    facts.update(changes)
    return rr.build_run_record(rr.WorkFacts(**facts))


def _not_recorded(summary):
    return {(entry["what"], entry["why"]) for entry in summary["not_recorded"]}


class TestSummary:
    def test_digest_and_texts_are_checked_against_the_served_bytes(self):
        record = _record()
        body = record.body()

        summary = summarise_run_record(body, job_id=str(JOB))

        assert record_bytes(body) == record.record_bytes
        assert summary["digest"] == record.digest
        assert summary["digest_verified"] is True
        assert summary["texts"] == len(record.texts) >= 1
        assert summary["texts_verified"] is True
        assert summary["format"] == "srw/run-record-v1"
        assert summary["full_document"] == f"GET /api/jobs/{JOB}/run-record"

    def test_work_and_each_start_are_summarised(self):
        summary = summarise_run_record(_record().body(), job_id=str(JOB))

        assert summary["work"] == {
            "kind": "job",
            "id": str(JOB),
            "status": "completed",
            "final": True,
        }
        assert summary["coverage"] == {
            "starts_recorded_from": rr.timestamp(T0 - timedelta(days=1)),
            "earlier_starts": "none",
        }
        (start,) = summary["starts"]
        assert start["id"] == "44444444-4444-4444-8444-444444444444"
        assert start["started_at"] == "2026-12-03T10:01:00.123456Z"
        assert (start["lane"], start["start_kind"], start["delivery_path"]) == (
            "pinned",
            "start",
            "flat",
        )
        assert start["agent_build_sha"] == "f214aba37"
        assert start["agent_reported_by"] == "agents_row"
        assert start["images"] == {
            "agent": [
                {
                    "container": "agent",
                    "digest": AGENT_DIGEST,
                    "repository": "ghcr.io/srw/agent",
                    "pullable": True,
                }
            ],
            "workspace": [
                {
                    "container": "workspace",
                    "digest": WORKSPACE_DIGEST,
                    "repository": "ghcr.io/srw/workspace",
                    "pullable": True,
                },
                {
                    "container": "canary-wait",
                    "digest": LOCAL_DIGEST,
                    "repository": None,
                    "pullable": False,
                    "reason": "reached the node without a registry digest",
                },
            ],
        }
        # Connectors in the record's order (by id), each with its flag.
        assert start["connectors"] == [
            {"connector_id": CONNECTOR, "name_seen": "Notes", "delivered": True},
            {
                "connector_id": GATED,
                "name_seen": "Old shell",
                "delivered": False,
                "not_delivered": "stdio_retired",
            },
        ]
        assert "capture_errors" not in start

    def test_model_input_variants_are_named_by_the_hashes_of_their_texts(self):
        record = _record()
        summary = summarise_run_record(record.body(), job_id=str(JOB))

        inputs = summary["model_inputs"]
        assert inputs["variants"] == 2
        long_variant, short_variant = inputs["main"]
        tools_text = rr.canonical_text(TOOLS)
        # A long system message is moved out by hash, a short one stays
        # inline: both read as the SHA-256 of the text.
        assert long_variant["system_message_sha256"] == _sha(LONG_SYSTEM)
        assert _sha(LONG_SYSTEM) in record.texts
        assert short_variant["system_message_sha256"] == _sha(SHORT_SYSTEM)
        assert _sha(SHORT_SYSTEM) not in record.texts
        assert long_variant["tools_sha256"] == _sha(tools_text)
        assert short_variant["tools_sha256"] == _sha(tools_text)
        assert (long_variant["calls"], long_variant["model"]) == (
            3,
            "deepseek-v4-flash",
        )
        assert long_variant["first_at"] == "2026-12-03T10:02:00.123456Z"
        assert long_variant["request_id"] == "9"
        assert inputs["returned_models"] == [
            {"requested": "deepseek-v4-flash", "returned": "dsv4-0928", "calls": 4}
        ]
        assert inputs["calls"] == 4
        assert inputs["subagents"] == 0
        assert inputs["audit_receipts"] == "unknown"

    def test_not_recorded_is_passed_on_as_the_record_states_it(self):
        summary = summarise_run_record(_record().body(), job_id=str(JOB))

        assert {
            ("connector_store_contents", "outside_srw"),
            ("model_weights_and_provider_state", "outside_srw"),
            ("mcp_server_identity", "not_reported_by_the_agent"),
            ("config_override_rows", "flat_delivery_path"),
        } <= _not_recorded(summary)

    def test_without_an_audit_store_there_are_no_model_inputs(self):
        record = _record(model_inputs=None, model_inputs_missing=rr.AUDIT_STORE_OFF)

        summary = summarise_run_record(record.body(), job_id=str(JOB))

        assert summary["model_inputs"] is None
        assert ("model_inputs", "audit_store_off") in _not_recorded(summary)
        assert summary["digest_verified"] is True

    def test_a_changed_byte_fails_the_digest_check(self):
        body = _record().body()
        tampered = body.replace(b'"status":"completed"', b'"status":"completes"')
        assert tampered != body

        summary = summarise_run_record(tampered, job_id=str(JOB))

        assert summary["digest_verified"] is False
        assert summary["texts_verified"] is True

    def test_a_changed_text_fails_the_texts_check(self):
        record = _record()
        body = record.body().replace(b"careful worker", b"careless worker", 1)

        summary = summarise_run_record(body, job_id=str(JOB))

        assert summary["digest_verified"] is True
        assert summary["texts_verified"] is False

    def test_a_body_that_is_not_a_record_is_refused(self):
        with pytest.raises(NotARunRecord):
            summarise_run_record(b"<!doctype html><html></html>", job_id=str(JOB))
        with pytest.raises(NotARunRecord):
            summarise_run_record(b'{"detail": "Not Found"}', job_id=str(JOB))

    def test_text_hash_reads_both_forms(self):
        assert text_hash({"$text": "sha256:" + "0" * 64, "bytes": 2048}) == (
            "sha256:" + "0" * 64
        )
        assert text_hash("short") == _sha("short")
        assert text_hash(None) is None


class TestTool:
    @pytest.mark.asyncio
    async def test_the_tool_returns_the_summary_as_json(self):
        record = _record()
        client = AsyncMock()
        client.get_job_run_record.return_value = record.body()

        with patch.object(mcp_server_module, "_get_client", return_value=client):
            out = await mcp_server_module.get_job_run_record(str(JOB))

        client.get_job_run_record.assert_awaited_once_with(str(JOB))
        summary = json.loads(out)
        assert summary["digest"] == record.digest
        assert summary["digest_verified"] is True
        assert summary["model_inputs"]["variants"] == 2
        # A summary, not the document: no text body travels.
        assert LONG_SYSTEM not in out

    @pytest.mark.asyncio
    async def test_an_unreadable_audit_store_says_to_try_again_later(self):
        request = httpx.Request("GET", f"http://orch/api/jobs/{JOB}/run-record")
        detail = (
            "The audit store is configured but could not be read, so no run "
            "record was served. Try again later."
        )
        client = AsyncMock()
        client.get_job_run_record.side_effect = httpx.HTTPStatusError(
            "unavailable",
            request=request,
            response=httpx.Response(503, json={"detail": detail}, request=request),
        )

        with patch.object(mcp_server_module, "_get_client", return_value=client):
            out = await mcp_server_module.get_job_run_record(str(JOB))

        assert out.startswith(f"Failed to read the run record for job {JOB}")
        assert "Try again later." in out

    @pytest.mark.asyncio
    async def test_an_older_orchestrator_is_named(self):
        client = AsyncMock()
        client.get_job_run_record.return_value = b"<!doctype html>"

        with patch.object(mcp_server_module, "_get_client", return_value=client):
            out = await mcp_server_module.get_job_run_record(str(JOB))

        assert "older than run records" in out
