"""The start rows the seams write (run record WP4, ``run_record_capture``).

What one start delivered is gathered at its seam and written after the start
is confirmed: the row has every agent key, the images the attestations read,
the delivered diff against the stored snapshot, the model routes with their
catalog and endpoint rows, the connector facts, and a capture error for each
part it could not get. No credential reaches it. The executor identity a
stateless executor sends with its claim is validated like a registration and
never refuses a claim.
"""

from __future__ import annotations

import base64
import copy
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest

from orchestrator.database.repositories.run_record_starts import WRITTEN_COLUMNS
from orchestrator.services import agent_datasource_payload as payload_module
from orchestrator.services import run_record_capture as capture
from orchestrator.services import run_record_starts as starts
from orchestrator.services.container_provisioner import WorkspaceRuntimeAttestation
from shared import run_record_executor_identity as wire
from shared.image_identity import image_observation
from shared.pinned_session_identity import PinnedJobRecipient
from tests._connector_goldens import all_rows
from tests.test_connector_delivery_facts import (
    LEASE_TOKEN,
    SEEDED_SECRETS,
    _dependencies,
)

JOB_ID = "11111111-1111-4111-8111-111111111111"
THREAD_ID = "22222222-2222-4222-8222-222222222222"
AGENT_ID = "33333333-3333-4333-8333-333333333333"
GENERATION = "44444444-4444-4444-8444-444444444444"
POD_UID = "55555555-5555-4555-8555-555555555555"
EXECUTION_ID = "66666666-6666-4666-8666-666666666666"
MODEL_ROW = UUID("77777777-7777-4777-8777-777777777777")
ENDPOINT_ROW = UUID("88888888-8888-4888-8888-888888888888")
UPDATED = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
AGENT_DIGEST = "sha256:" + "a" * 64
WORKSPACE_DIGEST = "sha256:" + "b" * 64
DISK_IMAGE = "registry.example/srw-vm@sha256:" + "c" * 64

#: Values a delivered blob carries that no record may: a model key, a
#: caller-authored Authorization header, URL userinfo and a query token.
MODEL_KEY = "sk-live-model-key-never-recorded"
CALLER_AUTH = "Bearer caller-header-never-recorded"
URL_PASSWORD = "url-password-never-recorded"
QUERY_TOKEN = "query-token-never-recorded"
RECORD_SECRETS = (
    MODEL_KEY,
    CALLER_AUTH,
    URL_PASSWORD,
    QUERY_TOKEN,
    LEASE_TOKEN,
    *SEEDED_SECRETS,
)


# ---------------------------------------------------------------------------
# A store that keeps what the writer inserts and answers its reads
# ---------------------------------------------------------------------------


class _Conn:
    def __init__(self, store: "_Store") -> None:
        self.store = store

    @asynccontextmanager
    async def transaction(self):
        yield

    async def fetchval(self, query: str, *args: Any) -> Any:
        assert query.startswith("INSERT INTO run_record_starts")
        row = dict(zip(WRITTEN_COLUMNS, args))
        key = (row["job_id"], row["thread_id"], row["start_key"])
        if key in {
            (r["job_id"], r["thread_id"], r["start_key"]) for r in self.store.rows
        }:
            return None
        row["id"] = uuid4()
        self.store.rows.append(row)
        return row["id"]

    async def fetchrow(self, query: str, *args: Any) -> Any:
        self.store.reads.append(query)
        if "AS authority FROM jobs" in query:
            return {"authority": json.dumps(self.store.authority)}
        if query.startswith("SELECT image FROM agents"):
            return {"image": "ghcr.io/srw/agent:sha-1234567"}
        if "FROM agents" in query:
            return self.store.agent_row
        if "FROM run_record_starts" in query:
            return self.store.latest()
        raise AssertionError(query)

    async def fetch(self, query: str, *args: Any) -> Any:
        self.store.reads.append(query)
        assert "FROM models m" in query
        return [
            {
                "model_id": model,
                "model_row_id": MODEL_ROW,
                "model_updated_at": UPDATED,
                "endpoint_id": ENDPOINT_ROW,
                "endpoint_updated_at": UPDATED,
            }
            for model in args[0]
            if model == "deepseek-v4"
        ]


class _Store:
    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []
        self.reads: list[str] = []
        self.authority = {"version": 1, "agent_id": AGENT_ID, "lease_expires_at": "t1"}
        self.agent_row = {
            "id": AGENT_ID,
            "hostname": "dedicated-pod",
            "pod_uid": POD_UID,
            "image": "ghcr.io/srw/agent:sha-1234567",
            "metadata": json.dumps(
                {"build_sha": "1234567", "dispatch_process_generation": GENERATION}
            ),
        }

    @asynccontextmanager
    async def acquire(self):
        yield _Conn(self)

    def latest(self):
        if not self.rows:
            return None
        row = self.rows[-1]
        return {
            "id": row["id"],
            "connectors": row["connectors"],
            "capture_errors": row["capture_errors"],
        }

    def decoded(self, index: int = -1) -> dict[str, Any]:
        row = dict(self.rows[index])
        for column in ("agent", "images", "orchestrator", "workspace", "network"):
            row[column] = json.loads(row[column])
        for column in ("delivered", "model_routes", "connectors", "capture_errors"):
            row[column] = json.loads(row[column])
        return row


@pytest.fixture(autouse=True)
def _fresh_counters():
    starts.reset_counters()
    yield
    starts.reset_counters()


def _observation(role: str, container: str, digest: str):
    return image_observation(
        role=role,
        container=container,
        requested_image=f"registry.example/{container}:1",
        image_id=f"registry.example/{container}@{digest}",
        node_name="node-a",
    )


def _stored_blob() -> dict[str, Any]:
    return {
        "agent": {
            "llm": {"model": "deepseek-v4", "provider": None, "base_url": None},
            "auxiliary": {"model": "small-model"},
            "systemprompt": "You are a worker.",
        }
    }


def _delivered_blob() -> dict[str, Any]:
    blob = copy.deepcopy(_stored_blob())
    blob["agent"]["llm"].update(
        provider="openai",
        api_key=MODEL_KEY,
        base_url=f"https://user:{URL_PASSWORD}@models.example:8443/v1?key={QUERY_TOKEN}",
        extra_headers={"Authorization": CALLER_AUTH, "Anthropic-Beta": "x-1"},
    )
    blob["agent"]["auxiliary"]["api_key"] = MODEL_KEY
    blob["agent"]["network"] = {"tier": "internet-only", "public_internet": True}
    blob["agent"]["workspace"] = {"backend": "sandbox", "remote": {"host": "ws"}}
    return blob


def _connector_facts(facts: capture.StartFacts) -> None:
    """Every golden connector row, through the payload builder's sink."""
    payload = payload_module.build_datasources_payload(
        all_rows(), dependencies=_dependencies(), facts=facts.connector_sink()
    )
    facts.connector_payload = payload
    facts.lease_sink()


def _snapshot_facts() -> capture.StartFacts:
    facts = capture.StartFacts()
    capture.note_execution(
        facts,
        {"id": EXECUTION_ID, "generation": 1, "revision": "rev-1"},
        _stored_blob(),
    )
    _connector_facts(facts)
    capture.note_delivery(
        facts,
        resolved_config=_delivered_blob(),
        config_override=None,
        network={"tier": "internet-only", "public_internet": True},
    )
    return facts


def _target(observations=()) -> Any:
    return SimpleNamespace(
        agent={
            "id": AGENT_ID,
            "hostname": "agent-pod-a",
            "pod_uid": POD_UID,
            "metadata": {
                "build_sha": "1234567",
                "dispatch_process_generation": GENERATION,
                "product_provenance": {
                    "provenance_status": "declared",
                    "source_url": "https://github.com/example/srw?token=" + QUERY_TOKEN,
                },
            },
        },
        recipient=PinnedJobRecipient(
            expected_agent_id=AGENT_ID,
            expected_pod_uid=POD_UID,
            expected_process_generation=GENERATION,
            expected_job_id=JOB_ID,
        ),
        image_observations=tuple(observations),
    )


def _attestation() -> WorkspaceRuntimeAttestation:
    return WorkspaceRuntimeAttestation(
        backing_id="k8s-pvc:ns:pvc",
        workspace_generation="pvc-uid-1",
        runtime_incarnation="pod-uid-1",
        ssh_host_key_fingerprint="SHA256:host",
        host="workspace.svc",
        pod_ip="10.0.0.5",
        image_observations=(
            _observation("workspace", "network-gate", WORKSPACE_DIGEST),
            _observation("workspace", "workspace", WORKSPACE_DIGEST),
        ),
    )


# ---------------------------------------------------------------------------
# The executor identity on the claim-bundle request
# ---------------------------------------------------------------------------


PROVENANCE = {"provenance_status": "unavailable"}


def test_an_identity_round_trips_through_one_base64url_parameter():
    encoded = wire.encode_executor_identity(
        {
            "build_sha": "abc1234",
            "image": "ghcr.io/srw/agent:sha-abc1234",
            "product_provenance": PROVENANCE,
        }
    )
    assert "=" not in encoded and "+" not in encoded and "/" not in encoded
    parsed = capture.parse_executor_identity(encoded)
    assert parsed.error is None
    assert parsed.identity == {
        "build_sha": "abc1234",
        "image": "ghcr.io/srw/agent:sha-abc1234",
        "product_provenance": {
            "source_revision": None,
            "source_url": None,
            "artifact_digest": None,
            "content_digest": None,
            "release_version": None,
            "documentation_url": None,
            "provenance_status": "unavailable",
        },
    }


def _raw(value: Any) -> str:
    text = json.dumps(value) if not isinstance(value, str) else value
    return base64.urlsafe_b64encode(text.encode()).decode().rstrip("=")


@pytest.mark.parametrize(
    "raw",
    [
        "%%%not-base64%%%",
        _raw("not json at all"),
        _raw([1, 2]),
        _raw({"build_sha": "a", "password": "x"}),
        _raw({"build_sha": 7}),
        _raw({"image": "x" * (wire.MAX_TEXT + 1)}),
        _raw({"product_provenance": "declared"}),
        _raw(
            {
                "product_provenance": {
                    "provenance_status": "verified",
                    "artifact_digest": "sha256:" + "d" * 64,
                }
            }
        ),
        _raw({"product_provenance": {"provenance_status": "nonsense"}}),
        "A" * (wire.MAX_ENCODED + 1),
    ],
    ids=[
        "not-base64",
        "not-json",
        "not-an-object",
        "unknown-key",
        "non-string-sha",
        "too-long-image",
        "provenance-not-object",
        "self-verified",
        "bad-provenance",
        "too-long",
    ],
)
def test_an_invalid_identity_is_recorded_as_not_reported(raw):
    parsed = capture.parse_executor_identity(raw)
    assert parsed.identity is None
    assert parsed.error.startswith("invalid build identity in the claim request")
    part = capture.claim_agent_part(parsed, pod_name="exec-0", pod_uid=POD_UID)
    assert part["reported_by"] == capture.REPORTED_BY_NONE
    assert part["build_sha"] is None


@pytest.mark.parametrize("raw", [None, ""])
def test_an_absent_identity_is_none_with_a_reason(raw):
    parsed = capture.parse_executor_identity(raw)
    assert parsed == capture.ExecutorIdentity(
        None, "the executor sent no build identity"
    )


def test_the_executor_encodes_what_it_registers_with():
    from agent.api.orchestrator_client import executor_identity_parameter

    environ = {
        "BUILD_SHA": "abc1234",
        "AGENT_IMAGE": "ghcr.io/srw/agent:sha-abc1234",
        "SRW_COMPONENT": "agent",
    }
    parsed = capture.parse_executor_identity(executor_identity_parameter(environ))
    assert parsed.error is None
    assert parsed.identity["build_sha"] == "abc1234"
    assert parsed.identity["image"] == "ghcr.io/srw/agent:sha-abc1234"
    assert "provenance_status" in parsed.identity["product_provenance"]


@pytest.mark.asyncio
async def test_the_claim_request_carries_the_identity_beside_the_lease(monkeypatch):
    from agent.api.orchestrator_client import OrchestratorClient

    monkeypatch.setenv("BUILD_SHA", "abc1234")
    monkeypatch.setenv("AGENT_IMAGE", "ghcr.io/srw/agent:sha-abc1234")
    seen = []

    def handler(request):
        seen.append(dict(request.url.params))
        return httpx.Response(200, json={"attach": {}})

    client = OrchestratorClient("http://test", "127.0.0.1", 8000, "worker", "default")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as transport:
        client._client = transport
        await client.get_claim_bundle("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", 7)
    [params] = seen
    assert params["lease_token"] == "7"
    parsed = capture.parse_executor_identity(params[wire.PARAMETER])
    assert parsed.identity["build_sha"] == "abc1234"


@pytest.mark.asyncio
async def test_an_identity_that_cannot_be_encoded_is_left_out(monkeypatch):
    from agent.api import orchestrator_client as client_module

    monkeypatch.setattr(
        client_module.run_record_executor_identity,
        "encode_executor_identity",
        lambda _identity: (_ for _ in ()).throw(wire.ExecutorIdentityError("x")),
    )
    seen = []

    def handler(request):
        seen.append(dict(request.url.params))
        return httpx.Response(200, json={"attach": {}})

    client = client_module.OrchestratorClient(
        "http://test", "127.0.0.1", 8000, "worker", "default"
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as transport:
        client._client = transport
        await client.get_claim_bundle("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", 7)
    assert wire.PARAMETER not in seen[0]


# ---------------------------------------------------------------------------
# A pinned start's row
# ---------------------------------------------------------------------------


async def _pinned(store, facts=None, **overrides):
    values = dict(
        job={"id": JOB_ID, "harness_image": None, "context": {}},
        start_kind="start",
        target=_target([_observation("agent", "agent", AGENT_DIGEST)]),
        facts=facts if facts is not None else _snapshot_facts(),
        ownership_confirmed=True,
        workspace_authority=SimpleNamespace(attestation=_attestation()),
        workspace_backend="sandbox",
        workspace_provisioner="k8s",
    )
    values.update(overrides)
    return await capture.record_pinned_job_start(store, **values)


@pytest.mark.asyncio
async def test_a_pinned_start_row_holds_every_part_of_the_contract():
    store = _Store()
    assert await _pinned(store)
    row = store.decoded()

    assert (row["job_id"], row["thread_id"]) == (UUID(JOB_ID), None)
    assert (row["lane"], row["start_kind"]) == ("pinned", "start")
    assert row["start_key"] == starts.start_key(store.authority)
    assert (row["execution_id"], row["execution_generation"]) == (
        UUID(EXECUTION_ID),
        1,
    )
    assert (row["execution_revision"], row["delivery_path"]) == ("rev-1", "snapshot")
    assert row["agent"] == {
        "agent_id": AGENT_ID,
        "pod_name": "agent-pod-a",
        "pod_uid": POD_UID,
        "process_generation": GENERATION,
        "build_sha": "1234567",
        "image": "ghcr.io/srw/agent:sha-1234567",
        "product_provenance": {
            "provenance_status": "declared",
            # A query string is never kept, even from a provenance URL.
            "source_url": "https://github.com/example/srw",
        },
        "harness_image": None,
        "reported_by": "agents_row",
        "ownership_confirmed": True,
    }
    assert [(i["role"], i["container"], i["digest"]) for i in row["images"]] == [
        ("agent", "agent", AGENT_DIGEST),
        ("workspace", "network-gate", WORKSPACE_DIGEST),
        ("workspace", "workspace", WORKSPACE_DIGEST),
    ]
    assert row["workspace"] == {
        "backend": "sandbox",
        "provisioner": "k8s",
        "workspace_generation": "pvc-uid-1",
        "pvc_uid": "pvc-uid-1",
        "pod_uid": "pod-uid-1",
        "host_key_fingerprint": "SHA256:host",
        "vm": None,
    }
    assert row["network"] == {"tier": "internet-only", "public_internet": True}
    assert row["orchestrator"].keys() >= {"release", "revision", "image_id"}
    delivered = row["delivered"]["set"]
    assert delivered["/agent/llm/base_url"] == "https://models.example:8443/v1"
    assert delivered["/agent/llm/provider"] == "openai"
    assert delivered["/agent/llm/extra_headers"]["Anthropic-Beta"] == "x-1"
    assert delivered["/agent/llm/extra_headers"]["Authorization"].startswith("sha256:")
    assert "/agent/llm/api_key" not in delivered
    assert "/agent/systemprompt" not in delivered  # unchanged from the snapshot
    assert row["model_routes"] == [
        {
            "slot": "llm",
            "model": "deepseek-v4",
            "model_row_id": str(MODEL_ROW),
            "model_updated_at": "2026-12-01T12:00:00.000000Z",
            "endpoint_id": str(ENDPOINT_ROW),
            "endpoint_updated_at": "2026-12-01T12:00:00.000000Z",
        },
        {
            "slot": "auxiliary",
            "model": "small-model",
            "model_row_id": None,
            "model_updated_at": None,
            "endpoint_id": None,
            "endpoint_updated_at": None,
        },
    ]
    assert len(row["connectors"]) == len(all_rows())
    assert row["capture_errors"] == []


@pytest.mark.asyncio
async def test_no_seeded_secret_reaches_a_start_row():
    store = _Store()
    facts = _snapshot_facts()
    # A lease token the lease step wrote into an entry stays in the entry.
    for entry in facts.connector_payload or []:
        entry.setdefault("credentials", {})["lease_token"] = LEASE_TOKEN
    assert await _pinned(store, facts=facts)
    text = json.dumps(store.rows[-1], default=str)
    for secret in RECORD_SECRETS:
        assert secret not in text, secret
    # The endpoint host stays: it is no credential.
    assert "models.example:8443" in text


@pytest.mark.asyncio
async def test_a_lost_confirm_is_recorded_unconfirmed_under_the_process_identity():
    store = _Store()
    store.authority = {"version": 1, "agent_id": "someone-else"}
    assert await _pinned(store, ownership_confirmed=False)
    row = store.decoded()
    assert row["agent"]["ownership_confirmed"] is False
    assert row["start_key"] == starts.start_key(
        {"job_id": JOB_ID, "agent_id": AGENT_ID, "process_generation": GENERATION}
    )
    assert {
        "part": "start_key",
        "reason": ("the job's dispatch authority no longer names this agent"),
    } in row["capture_errors"]


@pytest.mark.asyncio
async def test_the_same_claim_is_recorded_once():
    store = _Store()
    assert await _pinned(store)
    assert not await _pinned(store)
    assert len(store.rows) == 1
    assert starts.counters() == {}


@pytest.mark.asyncio
async def test_a_start_without_gathered_facts_names_what_it_misses():
    store = _Store()
    assert await _pinned(
        store,
        facts=capture.StartFacts(),
        target=_target(),
        workspace_authority=None,
        workspace_backend="sandbox",
        workspace_provisioner="docker",
    )
    parts = {error["part"] for error in store.decoded()["capture_errors"]}
    assert parts >= {"delivered", "connectors", "images.agent", "images.workspace"}


@pytest.mark.asyncio
async def test_a_vm_start_records_its_prepared_disk_and_names_the_registry_path():
    store = _Store()
    vm = {
        "provision_generation": "pg-1",
        "vm_uid": "vm-1",
        "vmi_uid": "vmi-1",
        "active_pod_uid": "launcher-1",
        "rootdisk_pvc_uid": "pvc-1",
        "ssh_host_key_fingerprint": "SHA256:vm",
        "preparation": {"baseImage": DISK_IMAGE, "uid": "prep-1"},
    }
    assert await _pinned(
        store,
        job={"id": JOB_ID, "context": {"vm": vm}},
        workspace_authority=None,
        workspace_backend="vm",
        workspace_provisioner="kubevirt",
        pinned_delivery_id="99999999-9999-4999-8999-999999999999",
    )
    row = store.decoded()
    disk = row["images"][-1]
    assert (disk["role"], disk["source"], disk["digest"], disk["pullable"]) == (
        "vm_disk",
        "resolved",
        "sha256:" + "c" * 64,
        True,
    )
    assert row["workspace"]["vm"] == {
        "provision_generation": "pg-1",
        "vm_uid": "vm-1",
        "vmi_uid": "vmi-1",
        "launcher_pod_uid": "launcher-1",
        "rootdisk_pvc_uid": "pvc-1",
    }
    assert row["workspace"]["pinned_delivery_id"] == (
        "99999999-9999-4999-8999-999999999999"
    )

    del vm["preparation"]
    other = _Store()
    other.authority = store.authority
    assert await _pinned(
        other,
        job={"id": JOB_ID, "context": {"vm": vm}},
        workspace_authority=None,
        workspace_backend="vm",
    )
    assert {
        "part": "vm_disk_digest",
        "reason": "not recorded for registry/golden disks",
    } in other.decoded()["capture_errors"]
    assert all(i["role"] != "vm_disk" for i in other.decoded()["images"])


@pytest.mark.asyncio
async def test_a_flat_start_diffs_against_the_stored_override():
    store = _Store()
    facts = capture.StartFacts()
    stored = {"llm": {"model": "deepseek-v4"}}
    capture.note_delivery(
        facts,
        resolved_config=None,
        config_override={
            "llm": {"model": "deepseek-v4", "api_key": MODEL_KEY},
            "network": {"tier": "no-internet", "public_internet": False},
        },
        network={"tier": "no-internet", "public_internet": False},
        stored_override=stored,
    )
    assert await _pinned(store, facts=facts)
    row = store.decoded()
    assert row["delivery_path"] == "flat"
    assert row["delivered"] == {
        "set": {"/network": {"tier": "no-internet", "public_internet": False}},
        "removed": [],
    }
    assert row["model_routes"][0]["slot"] == "llm"


@pytest.mark.asyncio
async def test_a_re_resolved_start_keeps_the_whole_scrubbed_blob():
    store = _Store()
    facts = capture.StartFacts()
    capture.note_delivery(
        facts,
        resolved_config=_delivered_blob(),
        config_override=None,
        network={"tier": "internet-only", "public_internet": True},
    )
    assert await _pinned(store, facts=facts)
    row = store.decoded()
    assert row["delivery_path"] == "re_resolved"
    assert row["execution_id"] is None
    assert "/agent" in row["delivered"]["set"]
    assert MODEL_KEY not in json.dumps(row, default=str)


@pytest.mark.asyncio
async def test_a_part_builder_that_raises_loses_the_row_and_is_counted():
    store = _Store()

    async def broken(errors):
        raise RuntimeError("part bug")

    assert not await capture.write(
        store, lane="pinned", start_kind="start", job_id=JOB_ID, build=broken
    )
    assert store.rows == []
    assert starts.counters() == {starts.WRITE_FAILED: 1}


@pytest.mark.asyncio
async def test_a_store_that_cannot_write_is_counted_and_never_raises():
    assert not await _pinned(SimpleNamespace())
    assert starts.counters() == {starts.WRITE_FAILED: 1}


# ---------------------------------------------------------------------------
# Stateless starts
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_batch_row_names_the_executor_by_what_its_claim_said():
    store = _Store()
    identity = capture.parse_executor_identity(
        wire.encode_executor_identity(
            {
                "build_sha": "abc1234",
                "image": "ghcr.io/srw/agent:sha-abc1234",
                "product_provenance": PROVENANCE,
            }
        )
    )
    assert await capture.record_stateless_batch_start(
        store,
        job={"id": JOB_ID, "harness_image": None, "context": {}},
        lease_token=42,
        pod_name="executor-0",
        pod_uid=POD_UID,
        identity=identity,
        executor_images=(_observation("stateless_executor", "agent", AGENT_DIGEST),),
        workspace_attestation=_attestation(),
        workspace_backend="sandbox",
        facts=_snapshot_facts(),
    )
    row = store.decoded()
    assert (row["lane"], row["start_kind"]) == ("stateless", "batch")
    assert row["start_key"] == starts.start_key("42")
    assert row["agent"]["reported_by"] == "claim_request"
    assert row["agent"]["build_sha"] == "abc1234"
    assert row["agent"]["pod_name"] == "executor-0"
    assert row["agent"]["agent_id"] is None
    assert row["agent"]["ownership_confirmed"] is None
    assert row["images"][0]["role"] == "stateless_executor"
    assert row["capture_errors"] == []


@pytest.mark.asyncio
async def test_a_batch_without_an_identity_says_so():
    store = _Store()
    assert await capture.record_stateless_batch_start(
        store,
        job={"id": JOB_ID},
        lease_token=43,
        pod_name="executor-0",
        pod_uid=POD_UID,
        identity=capture.parse_executor_identity(None),
        executor_images=(),
        workspace_attestation=_attestation(),
        workspace_backend="sandbox",
        facts=_snapshot_facts(),
    )
    row = store.decoded()
    assert row["agent"]["reported_by"] == "none"
    assert {"part": "agent", "reason": "the executor sent no build identity"} in row[
        "capture_errors"
    ]


@pytest.mark.asyncio
async def test_a_turn_row_reads_the_executor_pod_once_and_survives_its_failure():
    store = _Store()
    calls = []

    async def observe():
        calls.append(1)
        return (_observation("stateless_executor", "agent", AGENT_DIGEST),)

    attach = {"workspace_generation": "wg-1", "workspace_runtime_incarnation": "wr-1"}
    assert await capture.record_stateless_session_turn(
        store,
        thread_id=THREAD_ID,
        lease_token=5,
        pod_name="executor-0",
        pod_uid=POD_UID,
        identity=None,
        observe_executor=observe,
        attach=attach,
        workspace_backend="sandbox",
        facts=_snapshot_facts(),
    )
    row = store.decoded()
    assert calls == [1]
    assert (row["lane"], row["start_kind"], row["thread_id"]) == (
        "session_stateless",
        "turn",
        UUID(THREAD_ID),
    )
    assert row["images"][0]["digest"] == AGENT_DIGEST
    assert row["workspace"]["workspace_generation"] == "wg-1"

    async def broken():
        raise RuntimeError("no kubernetes")

    assert await capture.record_stateless_session_turn(
        store,
        thread_id=THREAD_ID,
        lease_token=6,
        pod_name="executor-0",
        pod_uid=POD_UID,
        identity=None,
        observe_executor=broken,
        attach=attach,
        workspace_backend="sandbox",
        facts=_snapshot_facts(),
    )
    assert {
        "part": "images.agent",
        "reason": "executor pod read failed (RuntimeError)",
    } in store.decoded()["capture_errors"]


# ---------------------------------------------------------------------------
# Pinned sessions: attach rows and deliveries at the workspace poll
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_dedicated_attach_holds_the_process_and_defers_the_configuration():
    store = _Store()
    store.get_workspace_network_tier = None  # no network read in this fake
    assert await capture.record_dedicated_session_attach(
        store, thread_id=THREAD_ID, agent_id=AGENT_ID, attach_token="token-1"
    )
    row = store.decoded()
    assert (row["lane"], row["start_kind"]) == ("session_pinned", "attach")
    assert row["start_key"] == starts.start_key("token-1")
    assert row["agent"]["pod_name"] == "dedicated-pod"
    assert row["agent"]["build_sha"] == "1234567"
    assert row["agent"]["reported_by"] == "agents_row"
    parts = {error["part"] for error in row["capture_errors"]}
    assert parts >= {"delivered", "model_routes", "connectors", "images", "network"}


def _delivery_facts(rows) -> capture.StartFacts:
    facts = capture.StartFacts()
    facts.connector_payload = payload_module.build_datasources_payload(
        rows, dependencies=_dependencies(), facts=facts.connector_sink()
    )
    capture.note_execution(
        facts,
        {"id": EXECUTION_ID, "generation": 2, "revision": "rev-2"},
        _stored_blob(),
    )
    capture.note_delivery(
        facts,
        resolved_config=_delivered_blob(),
        config_override=None,
        network={"tier": "internet-only", "public_internet": True},
    )
    return facts


async def _deliver(store, rows, token="token-1"):
    return await capture.record_session_delivery(
        store,
        thread_id=THREAD_ID,
        attach_token=token,
        agent_id=AGENT_ID,
        payload={"workspace_generation": "wg-1"},
        workspace_backend="sandbox",
        facts=_delivery_facts(rows),
    )


@pytest.mark.asyncio
async def test_a_poll_records_a_delivery_only_when_the_connector_list_moves():
    store = _Store()
    store.get_workspace_network_tier = None
    a, b = all_rows()[:2], all_rows()[:3]
    # The dedicated attach row has no list: the first poll is its delivery.
    assert await capture.record_dedicated_session_attach(
        store, thread_id=THREAD_ID, agent_id=AGENT_ID, attach_token="token-1"
    )
    assert await _deliver(store, a)
    assert not await _deliver(store, a)  # a repeated poll is no delivery
    assert await _deliver(store, b)  # a connector attached
    assert await _deliver(store, a)  # and detached again: recorded again
    kinds = [row["start_kind"] for row in store.rows]
    assert kinds == ["attach", "delivery", "delivery", "delivery"]
    keys = [row["start_key"] for row in store.rows]
    assert len(set(keys)) == 4
    first = store.decoded(1)
    assert first["execution_generation"] == 2
    assert first["delivery_path"] == "snapshot"
    assert len(first["connectors"]) == 2


@pytest.mark.asyncio
async def test_a_poll_without_captured_connectors_writes_nothing():
    store = _Store()
    assert not await capture.record_session_delivery(
        store,
        thread_id=THREAD_ID,
        attach_token="token-1",
        agent_id=AGENT_ID,
        payload={},
        workspace_backend="sandbox",
        facts=capture.StartFacts(),
    )
    assert store.rows == []


@pytest.mark.asyncio
async def test_a_vm_session_turn_records_its_prepared_disk():
    store = _Store()
    vm = {
        "provision_generation": "pg-2",
        "vm_uid": "vm-2",
        "active_pod_uid": "launcher-2",
        "preparation": {"baseImage": DISK_IMAGE},
    }
    assert await capture.record_stateless_session_turn(
        store,
        thread_id=THREAD_ID,
        lease_token=11,
        pod_name="executor-0",
        pod_uid=POD_UID,
        identity=None,
        observe_executor=None,
        attach={"workspace_generation": "pg-2"},
        workspace_backend="vm",
        facts=_snapshot_facts(),
        vm=capture.thread_vm({"metadata": json.dumps({"vm": vm})}),
    )
    row = store.decoded()
    assert [image["role"] for image in row["images"]] == ["vm_disk"]
    assert row["workspace"]["vm"]["vm_uid"] == "vm-2"
    assert row["workspace"]["vm"]["launcher_pod_uid"] == "launcher-2"


# ---------------------------------------------------------------------------
# The one executor Pod read of a stateless session turn
# ---------------------------------------------------------------------------


class _CoreApi:
    def __init__(self, uid):
        self.uid = uid
        self.reads = []

    def read_namespaced_pod(self, *, name, namespace, **_kwargs):
        self.reads.append((name, namespace))
        return SimpleNamespace(
            metadata=SimpleNamespace(uid=self.uid),
            spec=SimpleNamespace(
                node_name="node-a",
                init_containers=[],
                containers=[SimpleNamespace(name="agent", image="r/agent:1")],
            ),
            status=SimpleNamespace(
                init_container_statuses=[],
                container_statuses=[
                    SimpleNamespace(name="agent", image_id="r/agent@sha256:" + "f" * 64)
                ],
            ),
        )


@pytest.mark.asyncio
async def test_the_executor_pod_read_returns_the_claimants_images_only():
    from orchestrator.services.stateless_claimant_attestation import (
        ExecutorPodNotObserved,
        observe_executor_pod_images,
    )

    api = _CoreApi(POD_UID)
    (observed,) = await observe_executor_pod_images(
        "executor-0",
        POD_UID,
        core_api_factory=lambda: api,
        namespace_factory=lambda: "srw",
    )
    assert (observed.role, observed.digest) == (
        "stateless_executor",
        "sha256:" + "f" * 64,
    )
    assert api.reads == [("executor-0", "srw")]

    # A Pod by that name that is another Pod now is never recorded.
    with pytest.raises(ExecutorPodNotObserved):
        await observe_executor_pod_images(
            "executor-0",
            POD_UID,
            core_api_factory=lambda: _CoreApi("another-uid"),
            namespace_factory=lambda: "srw",
        )
    with pytest.raises(ExecutorPodNotObserved):
        await observe_executor_pod_images(
            "executor-0", POD_UID, core_api_factory=lambda: None
        )


def test_a_live_jobs_voice_is_among_its_models():
    """What the voice is made of is a model the job uses, though no slot the
    dispatch writes a key into (browser_live_talk.md §4.11)."""
    facts = capture.StartFacts()
    live = {"persona": "Desk.", "engine": {"model": "gpt-live-1.1", "voice": "marin"}}
    config = {
        "llm": {"model": "deepseek-v4"},
        "subagents": {"roster": {"voice": {"driver": "live", "live": live}}},
    }
    capture.note_delivery(
        facts, resolved_config={"agent": config}, config_override=None, network=None
    )
    assert capture.model_slot_names(facts) == [
        ("llm", "deepseek-v4"),
        ("subagents.roster.voice.live.engine", "gpt-live-1.1"),
    ]
