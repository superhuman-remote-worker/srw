"""Safety contract and expected-value helpers of the local k3d gate for the
job run record (``scripts/k3d-run-record-gate.py``; never run here).

The gate's cluster run is the coordinator's. What these tests pin is what can
be judged without a cluster: the plan and the guards that refuse anything
outside local k3d; the values the gate computes on its own (the date-line
mask, the RFC 8785 text of a tool list, the digest by byte slice, the texts
by hash, the bulk lines, the ``imageID`` reading) against fixed fixtures; the
verdicts built on them; and the cleanup, which runs after a failed check and
always gives the audit store back.
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-run-record-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_run_record_gate", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
gate = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate
_SPEC.loader.exec_module(gate)

CONFIRMED = ["--run", "--confirm", gate.LOCAL_CONFIRMATION]
LOCAL_VIEW = {
    "contexts": [{"name": "k3d-srw", "context": {"cluster": "k3d-srw"}}],
    "clusters": [{"name": "k3d-srw", "cluster": {"server": "https://0.0.0.0:6550"}}],
}
REMOTE_VIEW = {
    "contexts": [{"name": "k3d-srw", "context": {"cluster": "main"}}],
    "clusters": [
        {"name": "main", "cluster": {"server": "https://rancher.example:6443"}}
    ],
}
NODES = {"items": [{"metadata": {"name": "k3d-srw-server-0"}}]}
DIGEST_A = "sha256:" + "a" * 64
DIGEST_B = "sha256:" + "b" * 64
IMAGE_A = f"srw-registry:5000/srw-agent@{DIGEST_A}"
IMAGE_B = f"srw-registry:5000/srw-agent@{DIGEST_B}"


def sha(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


@pytest.fixture
def no_cluster(monkeypatch):
    monkeypatch.setattr(
        subprocess, "run", lambda *a, **k: pytest.fail("must not touch the cluster")
    )


# ---------------------------------------------------------------------------
# The plan and the guards
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "argv",
    [
        ["--context", "k3d-other"],
        ["--context", "main"],
        ["--namespace", "default"],
        ["--run"],
        ["--run", "--confirm", "yes"],
        ["--confirm", gate.LOCAL_CONFIRMATION],
        [*CONFIRMED, "--gate-id", "rrg-nothex!"],
        [*CONFIRMED, "--gate-id", "ntg-0123abcd"],
        [*CONFIRMED, "--model", "bad model; rm -rf /"],
        [*CONFIRMED, "--admin-user", "Robert'); DROP"],
        [*CONFIRMED, "--echo-host", "bad host"],
        [*CONFIRMED, "--echo-port", "0"],
        [*CONFIRMED, "--cli-server", "http://api.localhost"],
        [*CONFIRMED, "--cli-server", "https://api.example.com"],
        [*CONFIRMED, "--old-job", "not-a-uuid"],
        [*CONFIRMED, "--run-timeout", "30"],
        [*CONFIRMED, "--rebuild-timeout", "10"],
        [*CONFIRMED, "--outage-timeout", "5"],
        [*CONFIRMED, "--settle-seconds", "-1"],
        ["--cleanup-only", "--confirm", gate.LOCAL_CONFIRMATION],
        ["--cleanup-only", "--gate-id", "rrg-0123abcd"],
        [*CONFIRMED, "--cleanup-only", "--gate-id", "rrg-0123abcd"],
    ],
)
def test_anything_outside_the_local_boundary_is_refused(argv, no_cluster, capsys):
    assert gate.main(argv) == 2
    assert "refused:" in capsys.readouterr().err


def test_a_confirmed_run_and_a_cleanup_by_gate_id_are_accepted():
    for argv in (
        [*CONFIRMED],
        [*CONFIRMED, "--skip-two-builds", "--audit-outage", "--skip-cockpit"],
        [*CONFIRMED, "--old-job", "11111111-1111-1111-1111-111111111111"],
        [
            "--cleanup-only",
            "--gate-id",
            "rrg-0123abcd",
            "--confirm",
            gate.LOCAL_CONFIRMATION,
        ],
    ):
        assert gate.refusal(gate.parser().parse_args(argv)) is None, argv


def test_the_model_defaults_to_the_local_router():
    assert gate.DEFAULT_MODEL == "DeepSeek-V4.1-Flash"
    assert gate.parser().parse_args([]).model == gate.DEFAULT_MODEL


def test_without_run_it_prints_the_plan_and_touches_nothing(no_cluster, capsys):
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    assert gate.LOCAL_CONFIRMATION in out and gate.DEFAULT_MODEL in out
    for step in range(1, 14):
        assert f" {step}. " in out, step
    for check in ("A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8", "A9", "A10"):
        assert check in out, check
    assert gate.MIGRATION in out and gate.ECHO_DRIVER in out
    # By default A4 asks for a rebuild by hand and the outage is not run.
    assert "PROMPT" in out and "by hand" in out
    assert "--audit-outage" in out and "is not part of this run" in out
    assert "Needs before --run" in out
    assert "--cleanup-only --gate-id" in out
    assert "srw-k3d-dev-test" not in out


def test_the_plan_follows_the_options(no_cluster, capsys):
    argv = ["--skip-two-builds", "--audit-outage", "--skip-cockpit", "--model", "m-2"]
    assert gate.main(argv) == 0
    out = capsys.readouterr().out
    assert "A4 is skipped (--skip-two-builds)" in out
    assert gate.AUDIT_STATEFULSET in out and "scaled to 0" in out
    assert "Cockpit download is skipped" in out
    assert "m-2" in out


def test_the_files_the_preflight_compares_exist_in_this_checkout():
    for path in (*gate.ORCHESTRATOR_FILES, *gate.AGENT_FILES):
        assert (ROOT / path).is_file(), path


def test_a_kube_context_that_is_not_local_k3d_is_recognised():
    nodes = ["k3d-srw-server-0"]
    assert gate.local_cluster_problem(LOCAL_VIEW, "k3d-srw", nodes) is None
    assert "rancher.example" in gate.local_cluster_problem(
        REMOTE_VIEW, "k3d-srw", nodes
    )
    assert gate.local_cluster_problem(LOCAL_VIEW, "k3d-other", nodes)
    assert gate.local_cluster_problem(LOCAL_VIEW, "k3d-srw", [])
    assert "worker-1" in gate.local_cluster_problem(
        LOCAL_VIEW, "k3d-srw", ["k3d-srw-server-0", "worker-1"]
    )


# ---------------------------------------------------------------------------
# The date line and the system message
# ---------------------------------------------------------------------------


def test_only_the_first_date_line_is_masked_and_its_text_returned():
    text = (
        "You are an agent.\n"
        "Current date: 2026-12-03 (Thursday, UTC)\n"
        "Work.\n"
        "Current date: 2026-12-04 (Friday, UTC)"
    )
    masked, date = gate.mask_date_line(text)
    assert masked == (
        "You are an agent.\nCurrent date: <date>\nWork.\n"
        "Current date: 2026-12-04 (Friday, UTC)"
    )
    assert date == "2026-12-03 (Thursday, UTC)"


def test_a_text_without_a_date_line_at_a_line_start_is_unchanged():
    for text in ("No date here.", "  Current date: indented", "x Current date: y", ""):
        assert gate.mask_date_line(text) == (text, None)
    # A session prompt has text after the line.
    assert gate.mask_date_line("Current date: 2026-12-03\nrest") == (
        "Current date: <date>\nrest",
        "2026-12-03",
    )


def test_only_an_archived_system_message_counts():
    assert gate.system_text({"role": "system", "content": "S"}) == "S"
    assert gate.system_text({"type": "SystemMessage", "content": "S"}) == "S"
    assert gate.system_text({"role": "user", "content": "U"}) is None
    assert gate.system_text(None) is None


# ---------------------------------------------------------------------------
# RFC 8785, written out again
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "value, text",
    [
        (0.0, "0"),
        (-0.0, "0"),
        (1.0, "1"),
        (-2.5, "-2.5"),
        (0.1, "0.1"),
        (4.35, "4.35"),
        (1 / 3, "0.3333333333333333"),
        (123456789.125, "123456789.125"),
        (1e20, "100000000000000000000"),
        (1e21, "1e+21"),
        (0.000001, "0.000001"),
        (1e-7, "1e-7"),
        (5e-324, "5e-324"),
        (1.7976931348623157e308, "1.7976931348623157e+308"),
        (2.5e-8, "2.5e-8"),
        (9007199254740991, "9007199254740991"),
        (9007199254740992, '"9007199254740992"'),
        (-9007199254740992, '"-9007199254740992"'),
        (True, "true"),
        (None, "null"),
    ],
)
def test_numbers_and_literals_follow_ecmascript(value, text):
    assert gate.jcs(value) == text.encode()


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_a_non_finite_number_is_refused(value):
    with pytest.raises(ValueError):
        gate.jcs(value)


def test_keys_sort_by_utf16_code_units_and_strings_escape_only_what_json_must():
    value = {"b": 1, "a": 2, "€": 3, "\U0001f600": 4, "ﬁ": 5}
    # RFC 8785 § 3.2.3: U+1F600 (D83D DE00) sorts before U+FB01.
    assert gate.jcs(value) == ('{"a":2,"b":1,"€":3,"\U0001f600":4,"ﬁ":5}'.encode())
    assert gate.jcs('\u0001\n"\\/ é') == '"\\u0001\\n\\"\\\\/ é"'.encode()
    assert gate.jcs([{"z": [], "y": {}}]) == b'[{"y":{},"z":[]}]'


def test_the_tool_list_text_is_its_canonical_json():
    tools = [
        {
            "type": "function",
            "function": {
                "name": "read_file",
                "description": "Read a file.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "path": {"type": "string"},
                        "limit": {"default": 2.0},
                    },
                    "required": ["path"],
                },
            },
        }
    ]
    assert gate.canonical_tools_text(tools) == (
        '[{"function":{"description":"Read a file.","name":"read_file",'
        '"parameters":{"properties":{"limit":{"default":2},"path":{"type":"string"}},'
        '"required":["path"],"type":"object"}},"type":"function"}]'
    )
    assert gate.tool_names(tools) == ["read_file"]
    assert gate.tool_names([{"name": "flat"}, "junk", {"function": {}}]) == ["flat"]


def test_the_canonical_form_agrees_with_the_reference_implementation():
    rfc8785 = pytest.importorskip("rfc8785")
    fixture = {
        "numbers": [0.0, 1.0, 0.1, 1e21, 1e-7, 123.456, -5.5, 1e300, 2**53 - 1],
        "strings": ["plain", "é€😀", "\u0000\u001f\u007f", 'quote " back \\ slash'],
        "keys": {"\U0001f600": 1, "ﬁ": 2, "a": 3, "A": 4, "": 5},
        "nested": [{"b": [True, False, None]}, []],
    }
    assert gate.jcs(fixture) == rfc8785.dumps(fixture)


# ---------------------------------------------------------------------------
# Texts by hash, the envelope and the bulk lines
# ---------------------------------------------------------------------------


def test_a_string_of_one_kib_or_more_is_shown_by_its_hash():
    assert gate.expected_text_value("x" * 1023) == "x" * 1023
    assert gate.expected_text_value("x" * 1024) == {
        "$text": sha(b"x" * 1024),
        "bytes": 1024,
    }
    # Bytes are UTF-8 bytes, not characters.
    assert gate.expected_text_value("é" * 512) == {
        "$text": sha(("é" * 512).encode()),
        "bytes": 1024,
    }
    assert gate.expected_text_value("é" * 511) == "é" * 511


def test_the_expected_inputs_mask_the_date_and_hash_the_canonical_tools():
    system = "You are SRW.\nCurrent date: 2026-12-03 (Thursday, UTC)\n" + "rules " * 300
    tools = [{"type": "function", "function": {"name": "job_complete"}}]
    expected = gate.expected_inputs(
        {"first": {"role": "system", "content": system}, "tools": tools}
    )
    masked = system.replace("2026-12-03 (Thursday, UTC)", "<date>")
    assert expected["system"] == {
        "$text": sha(masked.encode()),
        "bytes": len(masked.encode()),
    }
    assert expected["tools"] == (
        '[{"function":{"name":"job_complete"},"type":"function"}]'
    )
    assert expected["date"] == "2026-12-03 (Thursday, UTC)"
    assert gate.expected_inputs({"first": {"role": "user"}, "tools": None}) == {
        "system": None,
        "tools": None,
        "date": None,
    }


def test_the_variant_is_found_by_both_values():
    main = [
        {"system_message": "A", "tools": "T1"},
        {"system_message": "A", "tools": "T2"},
    ]
    assert gate.find_variant(main, "A", "T2") == 1
    assert gate.find_variant(main, "B", "T2") is None
    assert gate.find_variant([], "A", "T1") is None


LONG = "long text " * 120  # 1200 bytes: kept by hash


def _record() -> dict:
    return {
        "format": gate.FORMAT,
        "work": {"kind": "job", "id": "11111111-1111-1111-1111-111111111111"},
        "model_inputs": {
            "main": [
                {"system_message": {"$text": sha(LONG.encode()), "bytes": len(LONG)}}
            ]
        },
        "ratio": 0.5,
    }


def _envelope(record: dict, texts: dict, *, record_bytes: bytes | None = None) -> bytes:
    raw = gate.jcs(record) if record_bytes is None else record_bytes
    return (
        b'{"digest":"'
        + sha(raw).encode()
        + b'","record":'
        + raw
        + b',"texts":'
        + gate.jcs(texts)
        + b"}"
    )


def test_a_well_formed_envelope_passes_and_its_record_is_sliced_out_by_bytes():
    record, texts = _record(), {sha(LONG.encode()): LONG}
    body = _envelope(record, texts)
    problems, document = gate.envelope_problems(body)
    assert problems == []
    assert document["record"] == record
    parts = gate.split_envelope(body)
    assert parts.record_bytes == gate.jcs(record)
    assert parts.digest == sha(parts.record_bytes)
    assert parts.texts_bytes == gate.jcs(texts)


def test_a_fixed_envelope_is_checked_byte_for_byte():
    record_bytes = b'{"format":"srw/run-record-v1","work":{"id":"j1"}}'
    body = (
        b'{"digest":"'
        + sha(record_bytes).encode()
        + b'","record":'
        + record_bytes
        + b',"texts":{}}'
    )
    assert gate.envelope_problems(body)[0] == []
    assert gate.split_envelope(body).record_bytes == record_bytes


def test_a_text_that_contains_the_separator_does_not_move_the_slice():
    tricky = 'a body with ,"texts": and \\",\\"texts\\": inside ' * 30
    record = {
        "format": gate.FORMAT,
        "t": {"$text": sha(tricky.encode()), "bytes": len(tricky.encode())},
    }
    body = _envelope(record, {sha(tricky.encode()): tricky})
    assert gate.split_envelope(body).record_bytes == gate.jcs(record)
    assert gate.envelope_problems(body)[0] == []


def test_a_changed_byte_a_changed_text_or_a_missing_body_is_found():
    record, texts = _record(), {sha(LONG.encode()): LONG}
    body = _envelope(record, texts)
    tampered = body.replace(b'"ratio":0.5', b'"ratio":0.6')
    assert any("hash to" in p for p in gate.envelope_problems(tampered)[0])
    edited = _envelope(record, {sha(LONG.encode()): LONG + "!"})
    assert any(
        "does not hash to its key" in p for p in gate.envelope_problems(edited)[0]
    )
    missing = _envelope(record, {})
    assert any("has no body" in p for p in gate.envelope_problems(missing)[0])
    record["model_inputs"]["main"][0]["system_message"]["bytes"] = 5
    wrong = _envelope(record, texts)
    assert any("says 5 bytes" in p for p in gate.envelope_problems(wrong)[0])
    unused = _envelope({"format": gate.FORMAT}, texts)
    assert any("no reference uses" in p for p in gate.envelope_problems(unused)[0])


def test_bytes_that_are_not_canonical_or_not_an_envelope_fail():
    spaced = b'{"format": "srw/run-record-v1"}'
    problems, _ = gate.envelope_problems(_envelope({}, {}, record_bytes=spaced))
    assert "the record is not RFC 8785 bytes" in problems
    assert "the envelope is not RFC 8785 bytes" in problems
    problems, document = gate.envelope_problems(b'{"record":{},"digest":"x"}')
    assert document is None and "does not start" in problems[0]
    other = gate.envelope_problems(_envelope({"format": "other/v9"}, {}))[0]
    assert f"format is not {gate.FORMAT}" in other


def _bulk_page(record: dict, texts: dict) -> bytes:
    raw = gate.jcs(record)
    lines = [
        gate.jcs({"type": "text", "sha256": key, "body": body})
        for key, body in texts.items()
    ]
    lines.append(
        b'{"digest":"' + sha(raw).encode() + b'","record":' + raw + b',"type":"record"}'
    )
    return b"\n".join(lines) + b"\n"


def test_a_bulk_page_gives_each_record_line_by_work_id_with_its_digest():
    record, texts = _record(), {sha(LONG.encode()): LONG}
    problems, got_texts, records = gate.bulk_lines(_bulk_page(record, texts))
    assert problems == [] and got_texts == texts
    digest, raw = records["11111111-1111-1111-1111-111111111111"]
    assert raw == gate.jcs(record) and digest == sha(raw)
    bad = _bulk_page(record, {sha(LONG.encode()): LONG + "?"})
    assert any("does not hash" in p for p in gate.bulk_lines(bad)[0])
    forged = _bulk_page(record, texts).replace(b'"ratio":0.5', b'"ratio":0.7')
    assert any("does not hash to its digest" in p for p in gate.bulk_lines(forged)[0])


# ---------------------------------------------------------------------------
# Image IDs, pods and builds
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw, expected",
    [
        (IMAGE_A, (DIGEST_A, "srw-registry:5000/srw-agent", True)),
        (
            f"srw-registry:5000/srw-agent:tilt-aaaa@{DIGEST_A}",
            (DIGEST_A, "srw-registry:5000/srw-agent", True),
        ),
        (
            f"docker-pullable://ghcr.io/o/srw-agent@{DIGEST_B}",
            (DIGEST_B, "ghcr.io/o/srw-agent", True),
        ),
        (DIGEST_A, (DIGEST_A, None, False)),
        (f"docker://{DIGEST_A}", (DIGEST_A, None, False)),
        (" " + IMAGE_A + " ", (DIGEST_A, "srw-registry:5000/srw-agent", True)),
        ("", (None, None, False)),
        (None, (None, None, False)),
        ("srw-agent:latest", (None, None, False)),
        ("sha256:short", (None, None, False)),
    ],
)
def test_an_image_id_is_read_as_the_product_reads_it(raw, expected):
    assert gate.normalise_image_id(raw) == expected


def _pod(name, containers, *, init=(), labels=None, uid="uid-1", ready=True):
    return {
        "metadata": {"name": name, "uid": uid, "labels": labels or {}},
        "spec": {"nodeName": "k3d-srw-server-0"},
        "status": {
            "phase": "Running",
            "startTime": "2026-12-03T10:00:00Z",
            "initContainerStatuses": [{"name": n, "imageID": i} for n, i in init],
            "containerStatuses": [
                {"name": n, "imageID": i, "ready": ready} for n, i in containers
            ],
        },
    }


def test_pod_facts_keep_init_and_regular_containers_and_a_later_empty_read():
    facts = gate.pod_facts(
        _pod("ws-1", [("workspace", IMAGE_A)], init=[("canary-wait", IMAGE_B)])
    )
    assert facts["containers"] == {"canary-wait": IMAGE_B, "workspace": IMAGE_A}
    assert facts["ready"] and facts["uid"] == "uid-1"
    going = gate.pod_facts(_pod("ws-1", [("workspace", "")], ready=False))
    merged = gate.merge_pod_facts(facts, going)
    assert merged["containers"]["workspace"] == IMAGE_A and not merged["ready"]


def _entry(role, container, image_id):
    digest = gate.normalise_image_id(image_id)[0]
    return {
        "role": role,
        "container": container,
        "image_id": image_id,
        "digest": digest,
    }


def test_the_image_entries_must_equal_the_pods_image_ids():
    observed = {"canary-wait": IMAGE_B, "workspace": IMAGE_A, "late": ""}
    entries = [
        _entry("workspace", "canary-wait", IMAGE_B),
        _entry("workspace", "workspace", IMAGE_A),
        _entry("agent", "agent", IMAGE_A),
    ]
    assert gate.image_problems(observed, entries, "workspace") == []
    other = [
        _entry("workspace", "canary-wait", IMAGE_B),
        _entry("workspace", "workspace", IMAGE_B),
    ]
    assert (
        "workspace/workspace: recorded"
        in gate.image_problems(observed, other, "workspace")[0]
    )
    missing = [_entry("workspace", "workspace", IMAGE_A)]
    assert gate.image_problems(observed, missing, "workspace") == [
        "workspace/canary-wait: not in the record"
    ]
    extra = [*entries, _entry("workspace", "sidecar", IMAGE_A)]
    assert gate.image_problems(observed, extra, "workspace") == [
        "workspace/sidecar: in the record, not in the pod"
    ]
    forged = [
        _entry("workspace", "canary-wait", IMAGE_B),
        dict(entries[1], digest=DIGEST_B),
    ]
    assert "digest" in gate.image_problems(observed, forged, "workspace")[0]
    assert gate.image_problems(observed, entries, "stateless_executor") == [
        "no image entry with role stateless_executor"
    ]
    assert gate.role_digests(entries, "workspace") == {DIGEST_A, DIGEST_B}


def test_the_rebuild_is_done_only_when_every_live_executor_runs_another_image():
    old = {DIGEST_A}
    executor = {"app": gate.EXECUTOR_LABEL}
    old_pod = gate.pod_facts(_pod("ex-1", [("agent", IMAGE_A)], labels=executor))
    new_pod = gate.pod_facts(_pod("ex-2", [("agent", IMAGE_B)], labels=executor))
    assert gate.rebuild_done(old, [old_pod])[0] is False
    assert gate.rebuild_done(old, [old_pod, new_pod])[0] is False
    going = dict(old_pod, deleting=True)
    assert gate.rebuild_done(old, [going, new_pod])[0] is True
    starting = gate.pod_facts(
        _pod("ex-3", [("agent", IMAGE_B)], labels=executor, ready=False)
    )
    assert gate.rebuild_done(old, [starting])[0] is False
    assert gate.rebuild_done(old, [])[0] is False


def test_only_idle_pinned_job_pods_on_the_old_image_are_chosen():
    job = {"app": "srw-agent", "srw/purpose": "job"}
    pods = [
        gate.pod_facts(_pod("srw-agent-j-old1", [("agent", IMAGE_A)], labels=job)),
        gate.pod_facts(_pod("srw-agent-j-busy", [("agent", IMAGE_A)], labels=job)),
        gate.pod_facts(_pod("srw-agent-j-new1", [("agent", IMAGE_B)], labels=job)),
        gate.pod_facts(
            _pod(
                "srw-agent-s-sess",
                [("agent", IMAGE_A)],
                labels={**job, "srw/purpose": "session"},
            )
        ),
        dict(
            gate.pod_facts(_pod("srw-agent-j-gone", [("agent", IMAGE_A)], labels=job)),
            deleting=True,
        ),
    ]
    assert gate.idle_old_pinned_pods(pods, {DIGEST_A}, {"srw-agent-j-busy"}) == [
        "srw-agent-j-old1"
    ]


# ---------------------------------------------------------------------------
# Other verdicts
# ---------------------------------------------------------------------------


def _with_inputs() -> dict:
    return {
        "format": gate.FORMAT,
        "work": {"id": "j"},
        "starts": [{"lane": "stateless"}],
        "model_inputs": {"main": []},
        "coverage": {"earlier_starts": "none"},
        "not_recorded": [
            {"what": "connector_store_contents", "why": "outside_srw"},
            {"what": "wire_parameters", "why": "not_captured_on_this_transport"},
        ],
    }


def test_an_audit_gap_changes_the_model_inputs_and_nothing_else():
    before = _with_inputs()
    after = dict(before, model_inputs=None)
    after["not_recorded"] = [
        {"what": "connector_store_contents", "why": "outside_srw"},
        {"what": "model_inputs", "why": "no_rows"},
    ]
    assert gate.audit_gap_problems(before, after) == []
    changed = dict(after, starts=[])
    assert gate.audit_gap_problems(before, changed) == ["starts changed"]
    kept = dict(after, model_inputs={"main": []})
    assert "model_inputs is not null" in gate.audit_gap_problems(before, kept)
    unnamed = dict(after, not_recorded=after["not_recorded"][:1])
    assert "not_recorded has no {model_inputs, no_rows}" in gate.audit_gap_problems(
        before, unnamed
    )
    extra = dict(
        after,
        not_recorded=[*after["not_recorded"], {"what": "earlier_starts", "why": "x"}],
    )
    assert "not_recorded changed beyond the model inputs" in gate.audit_gap_problems(
        before, extra
    )


def test_a_seeded_secret_is_found_raw_or_json_escaped():
    seeded = {"password": "rrgpw0123", "token": "rrgtok4567", "empty": ""}
    body = b'{"url":"postgresql://host:5432/rrg","note":"rrgtok4567"}'
    assert gate.secrets_found(body, seeded) == ["token"]
    assert gate.secrets_found(b"{}", seeded) == []


def test_a_caller_header_is_shown_as_the_sha256_of_its_value():
    assert gate.header_hash("value") == sha(b"value")


def test_the_ledger_has_every_row_and_no_secret():
    report = gate.Report("rrg-0123abcd", secrets=["sekrit-admin"])
    report.check("software", "A1 PIN", True, "fine")
    report.check("readers", "A9 PIN", False, "leaked sekrit-admin here")
    report.record("builds", "A4", gate.SKIP, "--skip-two-builds")
    text = gate.ledger_markdown(report, {"commit": "abc", "left": ["nothing"]})
    assert "| A1 PIN | PASS |" in text and "| A9 PIN | FAIL |" in text
    assert "## Software" in text and "## Builds" in text
    assert "sekrit-admin" not in text and "<redacted>" in text
    assert report.failed


def test_the_orchestrator_must_have_settled_before_the_run():
    from datetime import datetime, timezone

    deployment = {
        "metadata": {"generation": 2},
        "spec": {"replicas": 1},
        "status": {
            "observedGeneration": 2,
            "replicas": 1,
            "updatedReplicas": 1,
            "readyReplicas": 1,
            "availableReplicas": 1,
        },
    }
    pod = {
        "metadata": {"name": "srw-orchestrator-1"},
        "status": {
            "phase": "Running",
            "startTime": "2026-12-03T10:00:00Z",
            "conditions": [
                {
                    "type": "Ready",
                    "status": "True",
                    "lastTransitionTime": "2026-12-03T10:00:00Z",
                }
            ],
        },
    }
    later = datetime(2026, 12, 3, 10, 5, tzinfo=timezone.utc)
    assert gate.orchestrator_settled(deployment, [pod], later, 120)[0] is True
    soon = datetime(2026, 12, 3, 10, 1, tzinfo=timezone.utc)
    assert gate.orchestrator_settled(deployment, [pod], soon, 120)[0] is False


# ---------------------------------------------------------------------------
# A run against a fake cluster: the local guard and the cleanup
# ---------------------------------------------------------------------------


class FakeClock:
    """Sleeping advances the clock: waits end at once, deadlines still pass."""

    def __init__(self):
        self.now = 1_000_000.0

    def monotonic(self):
        return self.now

    def time(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def _fake_gate(
    tmp_path, monkeypatch, *, view=LOCAL_VIEW, sql=None, kube=None, extra=()
):
    monkeypatch.setattr(
        subprocess, "run", lambda *a, **k: pytest.fail("must not touch the cluster")
    )
    monkeypatch.setattr(gate, "checkout_commit", lambda: "abc1234")
    monkeypatch.setattr(gate, "time", FakeClock())
    args = gate.parser().parse_args(
        [
            *CONFIRMED,
            "--gate-id",
            "rrg-0123abcd",
            "--ledger",
            str(tmp_path / "l.md"),
            *extra,
        ]
    )
    args.argv = [*CONFIRMED]
    g = gate.Gate(args)
    calls: dict[str, list] = {"kubectl": [], "http": [], "sql": [], "audit_sql": []}

    def kube_rc(argv, *, namespace=None, data=None, timeout=120):
        calls["kubectl"].append(list(argv))
        if kube is not None:
            answer = kube(argv)
            if answer is not None:
                return answer
        if argv[:2] == ["config", "view"]:
            return 0, json.dumps(view), ""
        if argv[:2] == ["get", "nodes"]:
            return 0, json.dumps(NODES), ""
        return 0, "", ""

    def call(token, method, path, body=None, timeout=90):
        calls["http"].append((method, path))
        return (404 if method == "GET" else 204), None

    def psql(text):
        calls["sql"].append(text)
        return sql(text) if sql else ""

    def audit_psql(text):
        calls["audit_sql"].append(text)
        return ""

    monkeypatch.setattr(g, "kube_rc", kube_rc)
    monkeypatch.setattr(g, "call", call)
    monkeypatch.setattr(g, "psql", psql)
    monkeypatch.setattr(g, "audit_psql", audit_psql)
    monkeypatch.setattr(g, "admin_token", lambda: "admin-bearer-secret")
    return g, calls


def test_a_context_that_is_not_local_stops_the_run_before_anything_is_created(
    tmp_path, monkeypatch
):
    g, calls = _fake_gate(tmp_path, monkeypatch, view=REMOTE_VIEW)
    assert g.run() == 2
    assert [c[:2] for c in calls["kubectl"]] == [["config", "view"], ["get", "nodes"]]
    assert calls["http"] == [] and calls["sql"] == []
    ledger = (tmp_path / "l.md").read_text()
    assert "| the kube context is the local k3d cluster | FAIL |" in ledger


def test_the_cleanup_removes_everything_after_a_failed_setup(
    tmp_path, monkeypatch, capsys
):
    g, calls = _fake_gate(tmp_path, monkeypatch)
    job = "22222222-2222-2222-2222-222222222222"

    def setup():
        g.admin = g.secret("admin-bearer-secret")
        g.people["M"] = {"id": "m", "token": g.secret("ak_viewer_secret_token")}
        g.projects["P"] = "11111111-1111-1111-1111-111111111111"
        g.jobs["PIN"] = job
        g.connectors["pg"] = "33333333-3333-3333-3333-333333333333"
        g.catalog_model_id = "44444444-4444-4444-4444-444444444444"
        g.endpoint_id = "55555555-5555-5555-5555-555555555555"
        g.override_row = True
        g.seeded["connector password"] = g.secret("rrgpw-seeded")
        raise gate.GateError("the database refused ak_viewer_secret_token")

    monkeypatch.setattr(g, "preflight", lambda: None)
    monkeypatch.setattr(g, "setup", setup)
    assert g.run() == 1
    http = calls["http"]
    assert ("PUT", f"/api/jobs/{job}/cancel") in http and (
        "DELETE",
        f"/api/jobs/{job}",
    ) in http
    assert ("DELETE", "/api/datasources/33333333-3333-3333-3333-333333333333") in http
    assert (
        "DELETE",
        "/api/admin/providers/models/44444444-4444-4444-4444-444444444444",
    ) in http
    assert (
        "DELETE",
        "/api/admin/providers/endpoints/55555555-5555-5555-5555-555555555555",
    ) in http
    assert ("DELETE", "/api/projects/11111111-1111-1111-1111-111111111111") in http
    sql = "\n".join(calls["sql"])
    assert "DELETE FROM config_overrides WHERE name = 'rrg-0123abcd'" in sql
    assert "revoked_at = now()" in sql and "is_approved = false" in sql
    assert "DELETE FROM auth_tokens WHERE name LIKE 'rrg-0123abcd-%'" in sql
    ledger = (tmp_path / "l.md").read_text()
    assert "| setup: infrastructure | FAIL |" in ledger
    assert "| nothing this run created is left | PASS |" in ledger
    printed = capsys.readouterr()
    for text in (ledger, printed.out, printed.err):
        assert "ak_viewer_secret_token" not in text
        assert "admin-bearer-secret" not in text
        assert "rrgpw-seeded" not in text
        assert "srw-k3d-dev-test" not in text


def test_the_override_row_is_removed_even_with_keep(tmp_path, monkeypatch):
    g, calls = _fake_gate(tmp_path, monkeypatch, extra=("--keep",))
    g.override_row = True
    g.jobs["PIN"] = "22222222-2222-2222-2222-222222222222"
    g.finish()
    assert any("DELETE FROM config_overrides" in s for s in calls["sql"])
    assert not any(method == "DELETE" for method, _path in calls["http"])


def _statefulset_kube(replicas="1", annotation=None):
    def kube(argv):
        if argv[:2] == ["get", "statefulset"] and "-o" in argv and "json" in argv:
            annotations = {gate.AUDIT_HOLD_ANNOTATION: annotation} if annotation else {}
            return 0, json.dumps({"metadata": {"annotations": annotations}}), ""
        if argv[:2] == ["get", "statefulset"]:
            return 0, replicas, ""
        if argv[:2] == ["get", "pod"]:
            return 1, "", "NotFound"
        return None

    return kube


def test_the_audit_store_is_scaled_back_when_the_outage_check_breaks(
    tmp_path, monkeypatch
):
    g, calls = _fake_gate(
        tmp_path, monkeypatch, kube=_statefulset_kube("2"), extra=("--audit-outage",)
    )
    g.admin = "admin-bearer-secret"
    g.jobs["PIN"] = "22222222-2222-2222-2222-222222222222"
    g.records["PIN"] = gate.Fetched(200, {}, b"{}")

    def broken(*_a, **_k):
        raise RuntimeError("the route broke")

    monkeypatch.setattr(g, "fetch", broken)
    assert g.section("audit", g.audit_outage) is False
    kubectl = [" ".join(c) for c in calls["kubectl"]]
    down = kubectl.index("scale statefulset srw-auditdb --replicas=0")
    up = kubectl.index("scale statefulset srw-auditdb --replicas=2")
    assert down < up
    assert any(
        c.startswith("annotate statefulset srw-auditdb --overwrite") for c in kubectl
    )
    assert f"annotate statefulset srw-auditdb {gate.AUDIT_HOLD_ANNOTATION}-" in kubectl
    # A second restore (the cleanup's) does not scale again.
    g.restore_audit()
    assert [" ".join(c) for c in calls["kubectl"]].count(
        "scale statefulset srw-auditdb --replicas=2"
    ) == 1


def test_a_cleanup_only_run_finds_an_earlier_run_by_its_gate_id(tmp_path, monkeypatch):
    answers = {
        "FROM users WHERE email": "66666666-6666-6666-6666-666666666666",
        "FROM projects WHERE name": "11111111-1111-1111-1111-111111111111|rrg-0123abcd P",
        "SELECT id FROM jobs WHERE user_id": "22222222-2222-2222-2222-222222222222",
        "description LIKE 'rrg-0123abcd A8 %'": "77777777-7777-7777-7777-777777777777",
        "FROM datasources WHERE name": "33333333-3333-3333-3333-333333333333",
        "FROM models WHERE model_id": "44444444-4444-4444-4444-444444444444",
        "FROM llm_endpoints WHERE user_id IS NULL": "55555555-5555-5555-5555-555555555555",
        "FROM config_overrides WHERE name": "1",
    }

    def sql(text):
        if text.startswith("SELECT count(*)") and "config_overrides" not in text:
            return "0"
        for needle, answer in answers.items():
            if needle in text:
                return answer
        return ""

    g, calls = _fake_gate(
        tmp_path,
        monkeypatch,
        sql=sql,
        kube=_statefulset_kube("1", annotation="rrg-0123abcd:1"),
        extra=(),
    )
    g.args.run, g.args.cleanup_only = False, True
    g.cleanup_only()
    http = calls["http"]
    assert ("DELETE", "/api/jobs/22222222-2222-2222-2222-222222222222") in http
    assert ("DELETE", "/api/jobs/77777777-7777-7777-7777-777777777777") in http
    assert ("DELETE", "/api/datasources/33333333-3333-3333-3333-333333333333") in http
    assert (
        "DELETE",
        "/api/admin/providers/models/44444444-4444-4444-4444-444444444444",
    ) in http
    assert (
        "DELETE",
        "/api/admin/providers/endpoints/55555555-5555-5555-5555-555555555555",
    ) in http
    assert ("DELETE", "/api/projects/11111111-1111-1111-1111-111111111111") in http
    assert any("DELETE FROM config_overrides" in s for s in calls["sql"])
    assert "scale statefulset srw-auditdb --replicas=1" in [
        " ".join(c) for c in calls["kubectl"]
    ]
    # Only the SQL-made A8 job may be removed by SQL.
    assert g.sql_jobs == ["77777777-7777-7777-7777-777777777777"]


# ---------------------------------------------------------------------------
# The live checks against a consistent fake: what the pods and the audit
# store showed, and a record that says the same
# ---------------------------------------------------------------------------

PIN = "aaaaaaaa-0000-0000-0000-000000000001"
SL = "aaaaaaaa-0000-0000-0000-000000000002"
PG = "bbbbbbbb-0000-0000-0000-000000000001"
PROJECT = "cccccccc-0000-0000-0000-000000000001"
DIGEST_O = "sha256:" + "c" * 64
DIGEST_W = "sha256:" + "d" * 64
IMAGE_W = f"srw-registry:5000/srw-workspace@{DIGEST_W}"
SYSTEM = (
    "You are SRW.\nCurrent date: 2026-12-03 (Thursday, UTC)\n"
    "Databases: rrg-0123abcd-pg.\n" + "Follow the rules. " * 80
)
TOOLS = [
    {
        "type": "function",
        "function": {"name": "job_complete", "description": "Finish. " * 200},
    }
]


def _externalise(value, texts):
    if isinstance(value, str) and len(value.encode()) >= gate.TEXT_THRESHOLD:
        texts[sha(value.encode())] = value
        return {"$text": sha(value.encode()), "bytes": len(value.encode())}
    if isinstance(value, dict):
        return {k: _externalise(v, texts) for k, v in value.items()}
    if isinstance(value, list):
        return [_externalise(v, texts) for v in value]
    return value


def _start(
    lane, role, pod_name, pod_uid, containers, ws_uid, ws_containers, connectors
):
    images = [_entry(role, name, image) for name, image in containers.items()]
    images += [
        _entry("workspace", name, image) for name, image in ws_containers.items()
    ]
    return {
        "lane": lane,
        "start_kind": "start" if lane == "pinned" else "batch",
        "delivery_path": "snapshot",
        "agent": {"pod_name": pod_name, "pod_uid": pod_uid},
        "images": images,
        "orchestrator": {
            "release": "development",
            "revision": "unavailable",
            "digest": DIGEST_O,
        },
        "workspace": {"pod_uid": ws_uid},
        "connectors": connectors,
        "model_routes": [],
    }


def _served(job_id, start, header_value):
    masked = gate.mask_date_line(SYSTEM)[0]
    record = {
        "format": gate.FORMAT,
        "work": {"kind": "job", "id": job_id},
        "config": {
            "requested": {
                "config_override": {
                    "llm": {
                        "extra_headers": {
                            gate.CALLER_HEADER: gate.header_hash(header_value)
                        }
                    }
                }
            },
            "rendered_by": [{"generation": 1, "orchestrator": start["orchestrator"]}],
        },
        "starts": [start],
        "model_inputs": {
            "main": [
                {
                    "request_id": "7",
                    "system_message": masked,
                    "tools": gate.canonical_tools_text(TOOLS),
                }
            ]
        },
        "coverage": {"earlier_starts": "none"},
        "not_recorded": [{"what": "connector_store_contents", "why": "outside_srw"}],
    }
    texts: dict = {}
    record = _externalise(record, texts)
    body = _envelope(record, texts)
    digest = gate.split_envelope(body).digest
    headers = {
        "etag": f'"{digest}"',
        "cache-control": "private, no-store",
        "content-disposition": f'attachment; filename="run-record-{job_id}.json"',
    }
    return gate.Fetched(200, headers, body), record, texts


def _consistent_gate(tmp_path, monkeypatch):
    g, calls = _fake_gate(tmp_path, monkeypatch)
    g.admin = "admin-bearer-secret"
    g.people["M"] = {"id": "m", "token": "ak_viewer"}
    g.projects["P"] = PROJECT
    g.jobs.update({"PIN": PIN, "SL": SL})
    g.job_lanes.update({"PIN": "pinned", "SL": "stateless"})
    g.connectors["pg"] = PG
    g.connector_names["pg"] = "rrg-0123abcd-pg"
    g.version = {"release_version": "development", "source_revision": "unavailable"}
    g.orchestrator_digests = {DIGEST_O}
    g.header_value = "rrghdr-value"
    g.seeded = {"caller header": "rrghdr-value", "connector password": "rrgpw-value"}
    agent = {"wait-for-orchestrator": IMAGE_B, "agent": IMAGE_A}
    ws = {"canary-wait": IMAGE_B, "workspace": IMAGE_W}
    job_pod = {"app": "srw-agent", "srw/purpose": "job"}
    for name, labels, containers, uid in (
        ("srw-agent-j-aaaaaaaa", job_pod, agent, "agent-uid"),
        ("srw-agent-stateless-x", {"app": gate.EXECUTOR_LABEL}, agent, "exec-uid"),
        (
            "workspace-pin",
            {"srw/job-id": PIN, "srw.io/component": "agent-workspace"},
            ws,
            "ws-pin",
        ),
        (
            "workspace-sl",
            {"srw/job-id": SL, "srw.io/component": "agent-workspace"},
            ws,
            "ws-sl",
        ),
    ):
        facts = gate.pod_facts(
            _pod(name, list(containers.items()), labels=labels, uid=uid)
        )
        g.seen[name] = facts
    g.assigned[PIN] = {"srw-agent-j-aaaaaaaa"}
    g.leased_by[SL] = {"srw-agent-stateless-x"}
    fact = {
        "connector_id": PG,
        "name_seen": "rrg-0123abcd-pg",
        "name": "rrg-0123abcd-pg",
        "delivered": True,
        "plane": "harness",
        "endpoint": "postgresql://rrg-0123abcd-pg.invalid:5432",
    }
    served = {
        "PIN": _served(
            PIN,
            _start(
                "pinned",
                "agent",
                "srw-agent-j-aaaaaaaa",
                "agent-uid",
                agent,
                "ws-pin",
                ws,
                [fact],
            ),
            "rrghdr-value",
        ),
        "SL": _served(
            SL,
            _start(
                "stateless",
                "stateless_executor",
                "srw-agent-stateless-x",
                "exec-uid",
                agent,
                "ws-sl",
                ws,
                [],
            ),
            "rrghdr-value",
        ),
    }
    for label, (fetched, _record, _texts) in served.items():
        g.records[label] = fetched
    row = {
        "id": 7,
        "status": None,
        "first": {"role": "system", "content": SYSTEM},
        "tools": TOOLS,
    }
    g.first_rows.update({"PIN": row, "SL": row})

    def page() -> bytes:
        lines = []
        for _label, (_fetched, record, texts) in served.items():
            lines.append(_bulk_page(record, texts))
        return b"".join(lines)

    def fetch(token, path, timeout=180):
        if path.startswith(f"/api/projects/{PROJECT}/run-records"):
            return gate.Fetched(200, {}, page())
        for label, job_id in (("PIN", PIN), ("SL", SL)):
            if path == f"/api/jobs/{job_id}/run-record":
                return g.records[label]
        return gate.Fetched(404, {}, b"")

    monkeypatch.setattr(g, "fetch", fetch)
    return g, calls


def test_the_live_checks_pass_on_a_record_that_says_what_the_cluster_showed(
    tmp_path, monkeypatch
):
    g, _calls = _consistent_gate(tmp_path, monkeypatch)
    for step in (g.document, g.software, g.connectors_check, g.inputs, g.readers):
        assert g.section(step.__name__, step), step.__name__
    failing = [
        (row.name, row.detail) for row in g.report.rows if row.status in gate.FAILING
    ]
    assert failing == []
    passed = {row.name for row in g.report.rows if row.status == gate.PASS}
    for needle in (
        "PIN: digest by byte slice",
        "A1 PIN: the agent image entries",
        "A1 SL: the stateless_executor image entries",
        "A1 SL: the workspace image entries",
        "A1: release and revision",
        "A1: the orchestrator digest",
        "A2 pg: delivered",
        "A2 pg: the endpoint",
        "A3 PIN",
        "A3 SL",
        "A7 PIN: every start says delivery_path snapshot",
        "A9 PIN: the admin and viewer M get identical bytes",
        "A9 PIN: none of the seeded secrets",
        "A9 PIN: the caller header",
        "the bulk export",
    ):
        assert any(name.startswith(needle) for name in passed), needle


def test_the_live_checks_fail_on_another_image_a_moved_date_or_a_leak(
    tmp_path, monkeypatch
):
    g, _calls = _consistent_gate(tmp_path, monkeypatch)
    g.seen["srw-agent-j-aaaaaaaa"]["containers"]["agent"] = IMAGE_B
    g.first_rows["SL"] = dict(
        g.first_rows["SL"],
        first={"role": "system", "content": SYSTEM.replace("Databases", "Tables")},
    )
    g.seeded["leaked"] = "rrg-0123abcd-pg"  # a value the record does hold
    for step in (g.document, g.software, g.inputs, g.readers):
        g.section(step.__name__, step)
    failed = {row.name for row in g.report.rows if row.status == gate.FAIL}
    assert any(name.startswith("A1 PIN: the agent image entries") for name in failed)
    assert any(name.startswith("A3 SL") for name in failed)
    assert any(name.startswith("A9 PIN: none of the seeded secrets") for name in failed)
    assert not any(name.startswith("A3 PIN") for name in failed)


def test_an_audit_gap_is_judged_from_the_record_served_after_the_delete(
    tmp_path, monkeypatch
):
    g, calls = _consistent_gate(tmp_path, monkeypatch)
    g.section("document", g.document)
    before = g.parsed["SL"]["record"]
    after = dict(before, model_inputs=None)
    after["not_recorded"] = [
        *before["not_recorded"],
        {"what": "model_inputs", "why": "no_rows"},
    ]
    served = gate.Fetched(200, {}, _envelope(after, {}))
    monkeypatch.setattr(g, "get_record", lambda token, job_id, attempts=6: served)
    g.section("audit", g.audit_gap)
    row = g.report.rows[-1]
    assert row.status == gate.PASS, row.detail
    assert any(
        "DELETE FROM llm_requests" in s and "DELETE FROM agent_audit" in s
        for s in calls["audit_sql"]
    )


def test_a4_compares_the_main_container_and_ignores_an_unchanged_init_container(
    tmp_path, monkeypatch
):
    # The second live run: both starts carry the same wait-for-orchestrator
    # digest, which must not count as "still on the old image".
    g, _calls = _fake_gate(tmp_path, monkeypatch)
    g.admin = "admin-bearer-secret"
    g.jobs["B_SL"] = "22222222-2222-2222-2222-222222222222"

    def start(started_at: str, main: str) -> dict:
        return {
            "started_at": started_at,
            "agent": {"pod_name": "srw-agent-stateless-y"},
            "images": [
                _entry("stateless_executor", "wait-for-orchestrator", IMAGE_B),
                _entry("stateless_executor", "agent", main),
            ],
        }

    new_image = f"srw-registry:5000/srw-agent@{DIGEST_O}"
    record = {
        "format": gate.FORMAT,
        "starts": [
            start("2026-12-03T19:11:16.005266Z", IMAGE_A),
            start("2026-12-03T19:15:07.941818Z", new_image),
        ],
    }
    body = _envelope(record, {})
    monkeypatch.setattr(g, "get_record", lambda *a, **k: gate.Fetched(200, {}, body))
    g.two_starts("B_SL", "stateless_executor", {DIGEST_A})
    rows = [row for row in g.report.rows if row.name.startswith("A4 B_SL")]
    assert [row.status for row in rows] == [gate.PASS], [r.detail for r in rows]

    record["starts"].reverse()
    body = _envelope(record, {})
    monkeypatch.setattr(g, "get_record", lambda *a, **k: gate.Fetched(200, {}, body))
    g.two_starts("B_SL", "stateless_executor", {DIGEST_A})
    assert g.report.rows[-1].status == gate.FAIL
