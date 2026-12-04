"""The run record builder, without a database: the document's rules.

Canonical bytes (RFC 8785) with the digest beside the record, checkable by
slicing; long texts moved out by hash; deterministic values and orders;
scrubbing of every configuration part; ``not_recorded`` naming what SRW does
not know; a session's generations and which orchestrator rendered their
texts; the bulk export's cursor.
"""

from __future__ import annotations

import base64
import hashlib
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID

import pytest
import rfc8785

from orchestrator.services import run_record as rr
from orchestrator.services.manifest_store import RENDERED_BY_ANNOTATION

T0 = datetime(2026, 12, 3, 10, 0, 0, 123456, tzinfo=timezone.utc)
JOB = UUID("11111111-1111-4111-8111-111111111111")
EXECUTION = UUID("22222222-2222-4222-8222-222222222222")
PROJECT = UUID("33333333-3333-4333-8333-333333333333")
LONG = "You are a careful worker. " * 80  # > 1 KiB
BUILD_A = {
    "release": "0.5.0",
    "revision": "f214aba37",
    "image_id": "ghcr.io/srw/srw-orchestrator@sha256:" + "a1" * 32,
    "digest": "sha256:" + "a1" * 32,
    "pullable": True,
    "registry_scope": "remote",
    "reason": None,
}
BUILD_B = {**BUILD_A, "release": "0.5.1", "digest": "sha256:" + "b2" * 32}
PREFIX = len(b'{"digest":"sha256:') + 64 + len(b'","record":')


def document(*, prompts=None, rendered_by=BUILD_A, task="Summarise the notes."):
    blob = {
        "agent": {
            "llm": {
                "model": "deepseek-v4-flash",
                "base_url": "https://user:urlpass-seeded@models.example.test/v1?token=tok-seeded#frag-seeded",
                "api_key": "sk-model-seeded",
                "tls_pinned_cert": "PIN-SEEDED",
                "extra_headers": {
                    "Authorization": "Bearer hdr-seeded",
                    "Anthropic-Beta": "context-1m",
                },
            },
        },
        "prompts": prompts if prompts is not None else {"systemprompt": LONG},
        "instructions": {"todo_guide": "Keep the list short."},
        "model_family": "deepseek",
    }
    doc = {
        "apiVersion": "srw/v1alpha1",
        "kind": "Job",
        "metadata": {"name": f"job-{JOB}", "annotations": {}},
        "spec": {
            "task": {"text": task},
            "execution": {
                "expert": {
                    "inline": {
                        "runtime": {
                            "config": {
                                "format": "srw/resolved-config-v1",
                                "resolved": blob,
                            }
                        }
                    }
                },
                "connectors": {},
            },
        },
    }
    if rendered_by is not None:
        doc["metadata"]["annotations"][RENDERED_BY_ANNOTATION] = json.dumps(
            rendered_by, sort_keys=True, separators=(",", ":")
        )
    return doc


def generation(number=1, doc=None, created_at=T0):
    doc = doc or document()
    return {
        "generation": number,
        "document": doc,
        "resolved": doc,
        "dependencies": [{"uid": "expert-1", "revision": "r1"}],
        "revision": f"rev-{number}",
        "created_at": created_at,
    }


def job_row(**changes):
    row = {
        "id": JOB,
        "status": "completed",
        "origin": "user",
        "project_id": PROJECT,
        "created_at": T0,
        "config_name": "worker_base",
        "expert_id": None,
        "config_override": {"llm": {"model": "deepseek-v4-flash", "api_key": "sk"}},
        "description": "https://example.test/issue?id=7 fix this, please",
        "resolved_config": None,
        "execution_id": EXECUTION,
        "harness_adapter": "srw/v1",
    }
    row.update(changes)
    return row


def start(**changes):
    value = {
        "id": UUID("44444444-4444-4444-8444-444444444444"),
        "lane": "pinned",
        "start_kind": "start",
        "started_at": T0 + timedelta(minutes=1),
        "execution_id": EXECUTION,
        "execution_generation": 1,
        "execution_revision": "rev-1",
        "delivery_path": "snapshot",
        "agent": {"agent_id": "a", "build_sha": "abc", "reported_by": "agents_row"},
        "images": [],
        "orchestrator": {"release": "0.5.0"},
        "workspace": {"backend": "container"},
        "network": {"tier": "internet-only", "public_internet": True},
        "delivered": {"set": {}, "removed": []},
        "model_routes": [],
        "connectors": [],
        "capture_errors": [],
    }
    value.update(changes)
    return value


def model_inputs(**changes):
    value = {
        "has_rows": True,
        "main": [
            {
                "request_id": 9007199254740993,
                "status": "ok",
                "model": "deepseek-v4-flash",
                "agent_type": "universal",
                "system_message": LONG + "\nCurrent date: <date>",
                "tools": [{"type": "function", "function": {"name": "read_file"}}],
                "wire_params": {"temperature": 0.7, "max_tokens": 8192},
                "model_kwargs": {"temperature": 0.7},
                "first_at": T0 + timedelta(minutes=2),
                "last_at": T0 + timedelta(minutes=9),
                "calls": 3,
                "dates": ["2026-12-03 (Thursday, UTC)"],
            }
        ],
        "subagents": [],
        "returned_models": [
            {"requested": "deepseek-v4-flash", "returned": "dsv4-0928", "calls": 3}
        ],
        "finish_reasons": [{"finish_reason": "tool_calls", "calls": 3}],
        "calls": {
            "total": 3,
            "by_call_type": {"main": {"total": 3, "ok": 3, "error": 0, "rejected": 0}},
            "by_status": {"ok": 3, "error": 0, "rejected": 0},
            "replayed": 0,
        },
        "receipts": {
            "state": "complete",
            "complete": True,
            "pieces": [
                {
                    "audit_id": 12,
                    "timestamp": T0 + timedelta(minutes=10),
                    "agent_type": "universal",
                    "closed_at": "2026-12-03T10:10:00.000+00:00",
                    "receipt": {"complete": True},
                }
            ],
            "totals": {"rows": {}, "spooled": 0},
        },
    }
    value.update(changes)
    return value


def facts(**changes):
    value = {
        "kind": "job",
        "row": job_row(),
        "generations": [generation()],
        "starts": [start()],
        "starts_recorded_from": T0 - timedelta(days=1),
        "model_inputs": model_inputs(),
        "model_inputs_missing": None,
    }
    value.update(changes)
    return rr.WorkFacts(**value)


def not_recorded(record):
    return {(entry["what"], entry["why"]): entry for entry in record["not_recorded"]}


def texts_back(value, texts):
    """``value`` with every ``$text`` reference replaced by its body."""
    if isinstance(value, dict):
        if set(value) == {rr.TEXT_KEY, "bytes"}:
            return texts[value[rr.TEXT_KEY]]
        return {key: texts_back(item, texts) for key, item in value.items()}
    if isinstance(value, list):
        return [texts_back(item, texts) for item in value]
    return value


# --- Bytes, digest, texts ------------------------------------------------------


def test_the_body_is_the_canonical_envelope_and_the_digest_checks_by_slicing():
    record = rr.build_run_record(facts())
    body = record.body()

    assert body == rfc8785.dumps(
        {"digest": record.digest, "record": record.record, "texts": record.texts}
    )
    assert body.startswith(b'{"digest":"sha256:')
    # The record's bytes sit between the fixed prefix and the last ',"texts":'.
    sliced = body[PREFIX : body.rindex(b',"texts":')]
    assert sliced == rfc8785.dumps(record.record)
    assert "sha256:" + hashlib.sha256(sliced).hexdigest() == record.digest
    assert b"\n" not in body


def test_the_same_facts_give_the_same_bytes():
    assert rr.build_run_record(facts()).body() == rr.build_run_record(facts()).body()


def test_every_string_of_one_kib_or_more_is_kept_once_by_its_hash():
    record = rr.build_run_record(facts())
    assert record.texts
    for key, body in record.texts.items():
        data = body.encode("utf-8")
        assert len(data) >= rr.TEXT_THRESHOLD
        assert key == "sha256:" + hashlib.sha256(data).hexdigest()
    # The system prompt appears in the snapshot and in the model inputs, as
    # one text referenced twice.
    raw = record.record_bytes.decode()
    prompt_key = "sha256:" + hashlib.sha256(LONG.encode()).hexdigest()
    assert raw.count(prompt_key) == 1  # only the snapshot has it unaltered
    assert prompt_key in record.texts
    # Nothing long is left inline.
    assert all(
        len(value.encode()) < rr.TEXT_THRESHOLD for value in _strings(record.record)
    )
    # Putting the texts back gives the assembled record.
    assert texts_back(record.record, record.texts) == rr.assemble_record(facts())


def _strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _strings(item)


def test_the_threshold_counts_utf8_bytes_not_characters():
    short = "ä" * 511  # 1022 bytes
    long = "ä" * 512  # 1024 bytes
    referenced, texts = rr.externalise_texts({"a": short, "b": [long]})
    assert referenced["a"] == short
    assert referenced["b"][0] == {
        rr.TEXT_KEY: "sha256:" + hashlib.sha256(long.encode()).hexdigest(),
        "bytes": 1024,
    }
    assert list(texts.values()) == [long]


def test_the_bulk_lines_carry_the_same_record_bytes():
    record = rr.build_run_record(facts())
    line = record.record_line()
    assert line.endswith(b"\n")
    assert line[:-1] == rfc8785.dumps(
        {"type": "record", "digest": record.digest, "record": record.record}
    )
    assert record.record_bytes in line
    key, body = next(iter(record.texts.items()))
    assert rr.text_line(key, body) == (
        rfc8785.dumps({"type": "text", "sha256": key, "body": body}) + b"\n"
    )


# --- Values --------------------------------------------------------------------


def test_values_are_canonical_and_stray_types_are_refused():
    naive = datetime(2026, 12, 3, 10, 0)
    berlin = datetime(2026, 12, 3, 11, 0, tzinfo=timezone(timedelta(hours=1)))
    assert rr.json_value(naive) == "2026-12-03T10:00:00.000000Z"
    assert rr.json_value(berlin) == "2026-12-03T10:00:00.000000Z"
    assert rr.json_value(JOB) == str(JOB)
    assert rr.json_value(Decimal("1.50")) == "1.50"
    assert rr.json_value(2**53 - 1) == 2**53 - 1
    assert rr.json_value(2**53) == str(2**53)
    with pytest.raises(ValueError):
        rr.json_value(float("nan"))
    with pytest.raises(TypeError):
        rr.json_value(object())
    with pytest.raises(TypeError):
        rr.json_value({1: "x"})


def test_ids_and_times_in_the_record_are_strings_with_one_precision():
    record = rr.assemble_record(facts())
    assert record["work"] == {
        "kind": "job",
        "id": str(JOB),
        "created_at": "2026-12-03T10:00:00.123456Z",
        "status": "completed",
        "final": True,
        "origin": "user",
        "project_id": str(PROJECT),
    }
    main = record["model_inputs"]["main"][0]
    assert main["request_id"] == "9007199254740993"
    assert main["first_at"] == "2026-12-03T10:02:00.123456Z"
    assert record["model_inputs"]["receipts"]["pieces"][0]["audit_id"] == "12"
    # The tool list is one canonical text, so one hash stands for it.
    assert main["tools"] == rfc8785.dumps(model_inputs()["main"][0]["tools"]).decode()


def test_a_running_job_is_not_final_and_a_session_is_final_once_ended():
    assert not rr.assemble_record(facts(row=job_row(status="processing")))["work"][
        "final"
    ]
    session = facts(
        kind="session",
        row={**job_row(status="ended"), "kind": "session"},
    )
    assert rr.assemble_record(session)["work"]["final"]
    assert "origin" not in rr.assemble_record(session)["work"]


def test_starts_come_in_time_order_and_connectors_by_id():
    early = start(
        id=UUID("55555555-5555-4555-8555-555555555555"),
        started_at=T0,
        connectors=[
            {"connector_id": "c-2", "name": "b"},
            {"connector_id": None, "name": "implied"},
            {"connector_id": "c-1", "name": "a"},
        ],
    )
    record = rr.assemble_record(facts(starts=[start(), early]))
    assert [s["id"] for s in record["starts"]] == [
        str(early["id"]),
        "44444444-4444-4444-8444-444444444444",
    ]
    assert [c["connector_id"] for c in record["starts"][0]["connectors"]] == [
        "c-1",
        "c-2",
        None,
    ]
    assert "start_key" not in record["starts"][0]


# --- Scrubbing -----------------------------------------------------------------

SECRETS = (
    "sk-model-seeded",
    "urlpass-seeded",
    "tok-seeded",
    "hdr-seeded",
    "PIN-SEEDED",
    "frag-seeded",
)


def test_configuration_parts_never_carry_a_credential_but_keep_the_host():
    body = rr.build_run_record(facts()).body().decode()
    for secret in SECRETS:
        assert secret not in body, secret
    assert '"api_key"' not in body
    assert "https://models.example.test/v1" in body
    assert "context-1m" in body  # SRW's own route header is kept
    assert "Authorization" in body  # the caller's header is named, not shown


def test_a_task_text_is_published_as_written():
    record = rr.assemble_record(facts())
    task = "https://example.test/issue?id=7 fix this, please"
    assert record["config"]["requested"]["task"] == task
    doc = record["config"]["resolved"]["generations"][0]["document"]
    assert doc["spec"]["task"]["text"] == "Summarise the notes."
    with_link = rr.assemble_record(
        facts(generations=[generation(doc=document(task=task))])
    )
    assert (
        with_link["config"]["resolved"]["generations"][0]["document"]["spec"]["task"][
            "text"
        ]
        == task
    )


def test_an_agent_frozen_resolved_config_loses_its_keys_and_pins():
    frozen = {
        "agent": {
            "llm": {"model": "m", "base_url": "https://h.example.test/v1"},
            "auxiliary": {"api_key": "aux-secret", "model": "small"},
            "memory": {"reranker": {"api_key": "rerank-secret"}},
            "shell": {"tls_pinned_cert": "PIN2"},
        },
        "prompts": {"systemprompt": "short"},
    }
    record = rr.assemble_record(
        facts(
            row=job_row(execution_id=None, resolved_config=frozen),
            generations=[],
        )
    )
    resolved = record["config"]["resolved"]
    assert resolved["source"] == "dispatch_freeze"
    text = json.dumps(record)
    for secret in ("aux-secret", "rerank-secret", "PIN2"):
        assert secret not in text
    assert resolved["config"]["agent"]["auxiliary"] == {"model": "small"}
    assert ("config.rendered_by", "dispatch_freeze_names_no_renderer") in (
        not_recorded(record)
    )


def test_without_snapshot_or_freeze_the_resolved_configuration_is_not_recorded():
    record = rr.assemble_record(
        facts(row=job_row(execution_id=None, harness_adapter=None), generations=[])
    )
    assert record["config"]["resolved"] is None
    assert record["config"]["rendered_by"] == []
    assert ("config.resolved", "no_snapshot_and_no_dispatch_freeze") in (
        not_recorded(record)
    )


def test_a_job_manifest_is_requested_as_its_author_wrote_it():
    authored = {"apiVersion": "srw/v1alpha1", "kind": "Job", "spec": {"x": 1}}
    record = rr.assemble_record(
        facts(generations=[{**generation(), "document": authored}])
    )
    assert record["config"]["requested"]["manifest"] == authored
    assert rr.assemble_record(facts())["config"]["requested"]["manifest"] is None


# --- Generations and rendered_by -----------------------------------------------


def test_each_generation_names_its_renderer_and_where_its_texts_come_from():
    first = generation(1, document(rendered_by=BUILD_A))
    # A settings change: same texts, rendered by another orchestrator build.
    patched = generation(2, document(rendered_by=BUILD_B), T0 + timedelta(hours=1))
    # An attach that resolved again and changed a prompt.
    rerendered = generation(
        3,
        document(rendered_by=BUILD_B, prompts={"systemprompt": LONG + "!"}),
        T0 + timedelta(hours=2),
    )
    record = rr.assemble_record(
        facts(
            kind="session",
            row={**job_row(status="idle"), "kind": "session"},
            generations=[first, patched, rerendered],
        )
    )
    assert record["config"]["rendered_by"] == [
        {"generation": 1, "orchestrator": BUILD_A, "texts_from_generation": 1},
        {"generation": 2, "orchestrator": BUILD_B, "texts_from_generation": 1},
        {"generation": 3, "orchestrator": BUILD_B, "texts_from_generation": 3},
    ]
    entries = record["config"]["resolved"]["generations"]
    assert [entry["generation"] for entry in entries] == [1, 2, 3]
    assert [entry["created_at"] for entry in entries] == [
        "2026-12-03T10:00:00.123456Z",
        "2026-12-03T11:00:00.123456Z",
        "2026-12-03T12:00:00.123456Z",
    ]


def test_a_snapshot_from_before_the_annotation_says_so():
    record = rr.assemble_record(
        facts(generations=[generation(doc=document(rendered_by=None))])
    )
    assert record["config"]["rendered_by"][0]["orchestrator"] is None
    entry = not_recorded(record)[("config.rendered_by", "snapshot_without_rendered_by")]
    assert entry["refs"] == ["generation:1"]


# --- not_recorded and coverage -------------------------------------------------


def test_every_record_names_what_srw_cannot_record():
    found = not_recorded(rr.assemble_record(facts()))
    assert set(found) == {
        ("connector_store_contents", "outside_srw"),
        ("model_weights_and_provider_state", "outside_srw"),
        ("mcp_server_identity", "not_reported_by_the_agent"),
    }


def test_audit_store_off_and_no_rows_leave_model_inputs_out_by_name():
    off = rr.assemble_record(
        facts(model_inputs=None, model_inputs_missing=rr.AUDIT_STORE_OFF)
    )
    assert off["model_inputs"] is None
    assert ("model_inputs", "audit_store_off") in not_recorded(off)
    empty = rr.assemble_record(
        facts(model_inputs=None, model_inputs_missing=rr.NO_ROWS)
    )
    assert ("model_inputs", "no_rows") in not_recorded(empty)
    # Every other section is the same.
    full = rr.assemble_record(facts())
    for key in ("work", "config", "starts", "coverage"):
        assert off[key] == full[key] == empty[key]


def test_missing_tool_schemas_and_wire_parameters_are_named_per_call():
    inputs = model_inputs()
    inputs["main"][0].update(tools=None, wire_params=None)
    inputs["subagents"] = [
        {
            **inputs["main"][0],
            "request_id": 77,
            "date": "2026-12-03 (Thursday, UTC)",
            "subagent_id": "sub-1",
            "subagent_type": "researcher",
            "subagent_handle": "r1",
        }
    ]
    del inputs["subagents"][0]["dates"]
    record = rr.assemble_record(facts(model_inputs=inputs))
    found = not_recorded(record)
    assert found[("tool_schemas", "archived_without_tool_schemas")]["refs"] == [
        "9007199254740993",
        "77",
    ]
    assert ("wire_parameters", "not_captured_on_this_transport") in found
    subagent = record["model_inputs"]["subagents"][0]
    assert subagent["subagent_id"] == "sub-1" and subagent["tools"] is None
    assert subagent["date"] == "2026-12-03 (Thursday, UTC)"


def test_sessions_write_no_receipt():
    record = rr.assemble_record(
        facts(kind="session", row={**job_row(status="idle"), "kind": "session"})
    )
    assert ("audit_receipts", "sessions_write_no_receipt") in not_recorded(record)


def test_start_gaps_are_named_with_the_start_they_belong_to():
    flat = start(
        id=UUID("66666666-6666-4666-8666-666666666666"),
        delivery_path="flat",
        workspace={"backend": "vm", "vm": {"source": "golden"}},
        capture_errors=[{"part": "images", "reason": "pod_read_failed"}],
    )
    prepared_vm = start(
        workspace={"backend": "vm", "vm": {"source": "prepared"}},
        images=[{"role": "vm_disk", "source": "resolved", "digest": "sha256:x"}],
    )
    found = not_recorded(rr.assemble_record(facts(starts=[flat, prepared_vm])))
    ref = [str(flat["id"])]
    assert found[("config_override_rows", "flat_delivery_path")]["refs"] == ref
    assert found[("vm_disk_digest", "registry_or_golden_disk")]["refs"] == ref
    assert found[("start.images", "pod_read_failed")]["refs"] == ref


def test_work_from_before_starts_were_recorded_may_have_unrecorded_starts():
    before = rr.assemble_record(
        facts(starts=[], starts_recorded_from=T0 + timedelta(seconds=1))
    )
    assert before["coverage"] == {
        "starts_recorded_from": "2026-12-03T10:00:01.123456Z",
        "earlier_starts": "unknown",
    }
    assert ("earlier_starts", "before_starts_were_recorded") in not_recorded(before)
    after = rr.assemble_record(facts(starts_recorded_from=T0))
    assert after["coverage"]["earlier_starts"] == "none"
    never = rr.assemble_record(facts(starts_recorded_from=None))
    assert never["coverage"] == {
        "starts_recorded_from": None,
        "earlier_starts": "unknown",
    }


# --- The bulk cursor -----------------------------------------------------------


def test_a_cursor_round_trips_and_holds_the_first_pages_bound():
    first = rr.page_position(
        str(PROJECT), kind="job", since=None, until=None, cursor=None, now=T0
    )
    assert first.until == T0
    cursor = rr.encode_cursor(
        rr.PagePosition(
            project_id=str(PROJECT),
            kind="job",
            since=T0 - timedelta(days=2),
            until=T0,
            after=(T0 - timedelta(hours=1), JOB),
        )
    )
    assert "=" not in cursor and "+" not in cursor and "/" not in cursor
    later = rr.page_position(
        str(PROJECT),
        kind="job",
        since=None,
        until=None,
        cursor=cursor,
        now=T0 + timedelta(days=9),
    )
    assert later.until == T0
    assert later.since == T0 - timedelta(days=2)
    assert later.after == (T0 - timedelta(hours=1), JOB)


@pytest.mark.parametrize(
    "changes",
    [
        {"kind": "session"},
        {"since": T0 - timedelta(days=3)},
        {"until": T0 + timedelta(seconds=1)},
    ],
)
def test_arguments_that_differ_from_the_cursor_are_refused(changes):
    cursor = rr.encode_cursor(
        rr.PagePosition(
            project_id=str(PROJECT),
            kind="job",
            since=T0 - timedelta(days=2),
            until=T0,
        )
    )
    arguments = {"kind": "job", "since": None, "until": None, **changes}
    with pytest.raises(rr.CursorError):
        rr.page_position(str(PROJECT), cursor=cursor, now=T0, **arguments)


@pytest.mark.parametrize(
    "cursor",
    [
        "not-base64!",
        base64.urlsafe_b64encode(b'{"v":2}').decode(),
        base64.urlsafe_b64encode(b"[1,2]").decode(),
        rr.encode_cursor(
            rr.PagePosition(
                project_id="44444444-4444-4444-8444-444444444444",
                kind="job",
                since=None,
                until=T0,
            )
        ),
    ],
)
def test_a_cursor_of_something_else_is_refused(cursor):
    with pytest.raises(rr.CursorError):
        rr.page_position(
            str(PROJECT), kind="job", since=None, until=None, cursor=cursor, now=T0
        )
