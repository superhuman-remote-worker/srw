from __future__ import annotations

import asyncio
import hashlib
import json
import os
import socket
import subprocess

import httpx
import pytest
import pytest_asyncio
import yaml
import uvicorn

from shared.embedding_recipes import embedding_request
from tests.e2e.app.deterministic_provider.provider import (
    CHAT_MODEL_ID,
    EMBEDDING_DIMENSIONS,
    EMBEDDING_MODEL_ID,
    RERANK_MODEL_ID,
    ScenarioStore,
    create_control_app,
    create_inference_app,
)

pytestmark = pytest.mark.asyncio

CONTROL_TOKEN = "unit-control-token"
INFERENCE_KEY = "unit-inference-key"
CONTROL_HEADERS = {"Authorization": f"Bearer {CONTROL_TOKEN}"}
INFERENCE_HEADERS = {"Authorization": f"Bearer {INFERENCE_KEY}"}


@pytest.mark.parametrize("proof", ["valid", "wrong-run", "failed-command", "absent"])
async def test_workspace_command_worker_writes_once_and_requires_real_result(
    control, inference, tmp_path, proof
):
    run_id = "workspace-command-proof"
    await arm(
        control, run_id, scenario="workspace-command-worker", required_responses=0
    )
    assert (
        await control.post(f"/control/scenarios/{run_id}/close", json={})
    ).status_code == 409
    assert (
        await control.post(
            f"/control/scenarios/{run_id}/advance", json={"scenario": "reply"}
        )
    ).status_code == 422
    assert (
        await control.post(f"/control/scenarios/{run_id}/release-completion")
    ).status_code == 409
    tools = [
        {
            "type": "function",
            "function": {"name": name, "parameters": {"type": "object"}},
        }
        for name in (
            "read_file",
            "todo_complete",
            "next_phase_todos",
            "job_complete",
            "run_command",
        )
    ]
    payload = chat_request(run_id, extra={"tools": tools})
    for _ in range(7):
        response = await inference.post("/v1/chat/completions", json=payload)
        assert response.status_code == 200
    call = response.json()["choices"][0]["message"]["tool_calls"][0]["function"]
    assert call["name"] == "run_command"
    command = json.loads(call["arguments"])["command"]
    result = subprocess.run(
        ["sh", "-c", command], cwd=tmp_path, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    marker = tmp_path / ".srw-a1-gate" / run_id / "sentinel"
    expected = f"SRW_WORKSPACE_SENTINEL:{run_id}\n".encode()
    assert marker.read_bytes() == expected
    duplicate = subprocess.run(
        ["sh", "-c", command], cwd=tmp_path, capture_output=True, text=True
    )
    assert duplicate.returncode != 0
    assert "SRW_A1_SENTINEL_PASS:" not in duplicate.stdout
    assert marker.read_bytes() == expected
    output = "Exit code: 0\n--- stdout ---\n" + result.stdout
    if proof == "wrong-run":
        output = output.replace(run_id, run_id + "-other")
    elif proof == "failed-command":
        output = output.replace("Exit code: 0", "Exit code: 1")
    elif proof == "absent":
        output = "Exit code: 0\n--- stdout ---\n"
    payload["messages"].append(
        {"role": "tool", "tool_call_id": "workspace-command", "content": output}
    )
    response = await inference.post("/v1/chat/completions", json=payload)
    if proof != "valid":
        assert response.status_code == 422
        assert response.json()["error"]["type"] == "workspace_proof_missing"
        return
    assert response.status_code == 200
    for _ in range(2):
        assert (
            await inference.post("/v1/chat/completions", json=payload)
        ).status_code == 200
    completion = asyncio.create_task(
        inference.post("/v1/chat/completions", json=payload)
    )
    await asyncio.sleep(0.05)
    assert not completion.done()
    assert (await control.get(f"/control/scenarios/{run_id}")).json()[
        "worker_job_tool_steps"
    ] == 10
    assert (
        await control.post(f"/control/scenarios/{run_id}/release-completion")
    ).status_code == 200
    completed = await asyncio.wait_for(completion, timeout=5)
    assert completed.status_code == 200
    assert (
        completed.json()["choices"][0]["message"]["tool_calls"][0]["function"]["name"]
        == "job_complete"
    )
    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["worker_job_tool_steps"] == 11
    assert state["unexpected_count"] == 0
    assert (
        await control.post(f"/control/scenarios/{run_id}/close", json={})
    ).status_code == 200


@pytest.mark.parametrize(
    "scenario", ["reply", "worker-job", "retained-sentinel-worker"]
)
async def test_zero_reply_budget_is_reserved_for_workspace_command_worker(
    control, scenario
):
    body = {"scenario": scenario, "required_responses": 0}
    if scenario == "retained-sentinel-worker":
        body["sentinel_sha256"] = "a" * 64
    response = await control.post(
        "/control/scenarios/zero-reply-budget/arm",
        json=body,
    )
    assert response.status_code == 422


@pytest.fixture
def store() -> ScenarioStore:
    return ScenarioStore()


@pytest_asyncio.fixture
async def control(store: ScenarioStore):
    transport = httpx.ASGITransport(
        app=create_control_app(store, control_token=CONTROL_TOKEN)
    )
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://control.test",
        headers=CONTROL_HEADERS,
    ) as client:
        yield client


@pytest_asyncio.fixture
async def inference(store: ScenarioStore):
    transport = httpx.ASGITransport(
        app=create_inference_app(store, inference_api_key=INFERENCE_KEY)
    )
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://inference.test",
        headers=INFERENCE_HEADERS,
    ) as client:
        yield client


async def arm(
    control: httpx.AsyncClient,
    run_id: str,
    *,
    scenario: str = "reply",
    required_responses: int = 1,
    chunk_delay_ms: int | None = None,
    nonstream_delay_ms: int | None = None,
) -> dict:
    body: dict[str, object] = {
        "scenario": scenario,
        "required_responses": required_responses,
    }
    if chunk_delay_ms is not None:
        body["chunk_delay_ms"] = chunk_delay_ms
    if nonstream_delay_ms is not None:
        body["nonstream_delay_ms"] = nonstream_delay_ms
    response = await control.post(
        f"/control/scenarios/{run_id}/arm",
        json=body,
    )
    assert response.status_code == 201, response.text
    return response.json()


def chat_request(
    run_id: str,
    *,
    stream: bool = False,
    extra: dict | None = None,
) -> dict:
    payload = {
        "model": CHAT_MODEL_ID,
        "messages": [
            {"role": "system", "content": "Be helpful."},
            {"role": "user", "content": f"E2E-{run_id} verify the journey"},
        ],
        "stream": stream,
        "temperature": 0,
        "stream_options": {"include_usage": True},
    }
    payload.update(extra or {})
    return payload


def sse_payloads(response: httpx.Response) -> list[dict | str]:
    result: list[dict | str] = []
    for line in response.text.splitlines():
        if not line.startswith("data: "):
            continue
        data = line.removeprefix("data: ")
        result.append(data if data == "[DONE]" else json.loads(data))
    return result


async def test_health_model_list_and_auth_are_fail_closed(
    store: ScenarioStore,
) -> None:
    inference_app = create_inference_app(store, inference_api_key=INFERENCE_KEY)
    control_app = create_control_app(store, control_token=CONTROL_TOKEN)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=inference_app),
        base_url="http://inference.test",
    ) as anonymous_inference:
        health = await anonymous_inference.get("/health")
        assert health.status_code == 200
        assert health.json() == {"status": "ok"}
        unauthorized = await anonymous_inference.get("/v1/models")
        assert unauthorized.status_code == 401
        assert unauthorized.headers["cache-control"] == "no-store"

        models = await anonymous_inference.get("/v1/models", headers=INFERENCE_HEADERS)
        assert models.status_code == 200
        assert models.json()["object"] == "list"
        assert [model["id"] for model in models.json()["data"]] == [
            CHAT_MODEL_ID,
            EMBEDDING_MODEL_ID,
        ]

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=control_app), base_url="http://control.test"
    ) as anonymous_control:
        unauthorized = await anonymous_control.get("/control/health")
        assert unauthorized.status_code == 401
        assert unauthorized.headers["cache-control"] == "no-store"
        authorized = await anonymous_control.get(
            "/control/health", headers=CONTROL_HEADERS
        )
        assert authorized.status_code == 200


async def test_streaming_reply_has_role_chunks_finish_usage_and_done(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "stream-001"
    await arm(control, run_id)

    response = await inference.post(
        "/v1/chat/completions", json=chat_request(run_id, stream=True)
    )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")

    events = sse_payloads(response)
    assert events[-1] == "[DONE]"
    chunks = [event for event in events if isinstance(event, dict)]
    assert chunks[0]["choices"][0]["delta"]["role"] == "assistant"
    content = "".join(
        chunk["choices"][0]["delta"].get("content", "")
        for chunk in chunks
        if chunk["choices"]
    )
    assert content == f"E2E_REPLY:{run_id}"
    assert any(
        chunk["choices"] and chunk["choices"][0]["finish_reason"] == "stop"
        for chunk in chunks
    )
    usage_chunks = [chunk for chunk in chunks if chunk.get("usage")]
    assert len(usage_chunks) == 1
    assert usage_chunks[0]["choices"] == []
    assert usage_chunks[0]["usage"]["total_tokens"] == 2

    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["consumed_required_responses"] == 1
    assert state["remaining_required_responses"] == 0
    assert state["unexpected_count"] == 0
    assert state["pending_calls"] == 0
    assert state["counters"] == [
        {
            "run_id": run_id,
            "model": CHAT_MODEL_ID,
            "endpoint": "chat.completions",
            "stream": True,
            "outcome": "success",
            "count": 1,
        }
    ]


async def test_non_streaming_reply_and_exhaustion_are_accounted(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "exhaust-001"
    await arm(control, run_id)

    response = await inference.post("/v1/chat/completions", json=chat_request(run_id))
    assert response.status_code == 200
    body = response.json()
    assert body["object"] == "chat.completion"
    assert body["choices"][0]["message"] == {
        "role": "assistant",
        "content": f"E2E_REPLY:{run_id}",
    }
    assert body["choices"][0]["finish_reason"] == "stop"

    exhausted = await inference.post("/v1/chat/completions", json=chat_request(run_id))
    assert exhausted.status_code == 409
    assert exhausted.json()["error"]["type"] == "scenario_exhausted"

    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["remaining_required_responses"] == 0
    assert state["unexpected_count"] == 1
    assert {counter["outcome"] for counter in state["counters"]} == {
        "success",
        "unexpected_exhausted",
    }


async def _wait_for_pending(store: ScenarioStore, run_id: str) -> dict:
    async def pending() -> dict:
        for _ in range(100):
            state = await store.state(run_id)
            if state["pending_calls"] == 1:
                return state
            await asyncio.sleep(0.01)
        raise AssertionError("required nonstream call never became pending")

    return await asyncio.wait_for(pending(), timeout=2)


async def test_slow_nonstream_cancelled_client_keeps_response_unconsumed(
    store: ScenarioStore,
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "slow-nonstream-cancel-001"
    await arm(control, run_id, scenario="slow-nonstream", nonstream_delay_ms=15_000)
    request = asyncio.create_task(
        inference.post("/v1/chat/completions", json=chat_request(run_id))
    )
    pending = await _wait_for_pending(store, run_id)
    assert pending["reserved_required_responses"] == 1
    assert pending["remaining_required_responses"] == 0
    assert pending["consumed_required_responses"] == 0
    request.cancel()
    with pytest.raises(asyncio.CancelledError):
        await request
    for _ in range(100):
        settled = await store.state(run_id)
        if settled["pending_calls"] == 0:
            break
        await asyncio.sleep(0.01)
    assert settled["pending_calls"] == 0
    assert settled["reserved_required_responses"] == 0
    assert settled["remaining_required_responses"] == 1
    assert settled["consumed_required_responses"] == 0
    assert settled["calls"][-1]["stream"] is False
    assert settled["calls"][-1]["outcome"] == "cancelled"


async def test_slow_nonstream_releases_one_response_only_after_delay(
    store: ScenarioStore,
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "slow-nonstream-success-001"
    await arm(control, run_id, scenario="slow-nonstream", nonstream_delay_ms=15_000)
    request = asyncio.create_task(
        inference.post("/v1/chat/completions", json=chat_request(run_id))
    )
    pending = await _wait_for_pending(store, run_id)
    assert pending["reserved_required_responses"] == 1
    assert pending["consumed_required_responses"] == 0
    response = await asyncio.wait_for(request, timeout=18)
    assert response.status_code == 200
    settled = await store.state(run_id)
    assert settled["pending_calls"] == 0
    assert settled["consumed_required_responses"] == 1
    assert settled["remaining_required_responses"] == 0
    assert settled["calls"][-1]["outcome"] == "success"
    assert settled["calls"][-1]["stream"] is False
    assert settled["calls"][-1]["duration_ms"] >= 14_000


async def test_slow_nonstream_arm_bounds_and_stream_refusal(
    store: ScenarioStore,
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    for delay in (14_999, 30_001):
        response = await control.post(
            "/control/scenarios/slow-nonstream-bound-001/arm",
            json={
                "scenario": "slow-nonstream",
                "required_responses": 1,
                "nonstream_delay_ms": delay,
            },
        )
        assert response.status_code == 422
    for body in (
        {"scenario": "slow-nonstream", "required_responses": 1},
        {
            "scenario": "slow-nonstream",
            "required_responses": 2,
            "nonstream_delay_ms": 15_000,
        },
        {"scenario": "reply", "required_responses": 1, "nonstream_delay_ms": 15_000},
    ):
        response = await control.post(
            "/control/scenarios/slow-nonstream-bound-001/arm", json=body
        )
        assert response.status_code == 422
    await arm(
        control,
        "slow-nonstream-bound-001",
        scenario="slow-nonstream",
        nonstream_delay_ms=15_000,
    )
    response = await inference.post(
        "/v1/chat/completions",
        json=chat_request("slow-nonstream-bound-001", stream=True),
    )
    assert response.status_code == 422
    state = await store.state("slow-nonstream-bound-001")
    assert state["pending_calls"] == state["consumed_required_responses"] == 0
    assert state["remaining_required_responses"] == 1


async def test_slow_nonstream_real_http_socket_disconnect_is_cancelled(
    store: ScenarioStore,
    control: httpx.AsyncClient,
) -> None:
    run_id = "slow-nonstream-socket-001"
    await arm(control, run_id, scenario="slow-nonstream", nonstream_delay_ms=15_000)
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    server = uvicorn.Server(
        uvicorn.Config(
            create_inference_app(store, inference_api_key=INFERENCE_KEY),
            host="127.0.0.1",
            port=port,
            log_level="critical",
            lifespan="off",
        )
    )
    serving = asyncio.create_task(server.serve())
    writer = None
    try:
        for _ in range(100):
            if server.started:
                break
            await asyncio.sleep(0.01)
        assert server.started
        _reader, writer = await asyncio.open_connection("127.0.0.1", port)
        body = json.dumps(chat_request(run_id)).encode()
        writer.write(
            (
                f"POST /v1/chat/completions HTTP/1.1\r\n"
                f"Host: 127.0.0.1\r\n"
                f"Authorization: Bearer {INFERENCE_KEY}\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n\r\n"
            ).encode()
            + body
        )
        await writer.drain()
        pending = await _wait_for_pending(store, run_id)
        assert pending["reserved_required_responses"] == 1
        writer.close()
        await writer.wait_closed()
        for _ in range(100):
            settled = await store.state(run_id)
            if settled["pending_calls"] == 0:
                break
            await asyncio.sleep(0.01)
        assert settled["pending_calls"] == 0
        assert settled["consumed_required_responses"] == 0
        assert settled["remaining_required_responses"] == 1
        assert settled["calls"][-1]["outcome"] == "cancelled"
    finally:
        if writer is not None and not writer.is_closing():
            writer.close()
            await writer.wait_closed()
        server.should_exit = True
        server.force_exit = True
        await asyncio.wait_for(serving, timeout=3)


async def test_slow_nonstream_keeps_structured_nonrequired_calls_immediate(
    store: ScenarioStore,
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "slow-nonstream-structured-001"
    await arm(control, run_id, scenario="slow-nonstream", nonstream_delay_ms=15_000)
    structured = chat_request(
        run_id,
        extra={
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": "ConversationTitle",
                    "schema": {"type": "object"},
                },
            }
        },
    )
    for streaming in (False, True):
        structured["stream"] = streaming
        response = await asyncio.wait_for(
            inference.post("/v1/chat/completions", json=structured), timeout=2
        )
        assert response.status_code == 200
    state = await store.state(run_id)
    assert state["pending_calls"] == 0
    assert state["required_responses"] == state["remaining_required_responses"] == 1
    assert state["consumed_required_responses"] == 0
    assert [call["stream"] for call in state["calls"]] == [False, True]


async def test_concurrent_required_calls_cannot_share_one_reserved_response(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "concurrent-001"
    await arm(
        control,
        run_id,
        scenario="slow-stream",
        required_responses=1,
        chunk_delay_ms=25,
    )

    responses = await asyncio.gather(
        inference.post("/v1/chat/completions", json=chat_request(run_id, stream=True)),
        inference.post("/v1/chat/completions", json=chat_request(run_id, stream=True)),
    )

    assert sorted(response.status_code for response in responses) == [200, 409]
    rejected = next(response for response in responses if response.status_code == 409)
    assert rejected.json()["error"]["type"] == "scenario_exhausted"

    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["consumed_required_responses"] == 1
    assert state["reserved_required_responses"] == 0
    assert state["remaining_required_responses"] == 0
    assert state["pending_calls"] == 0
    assert state["unexpected_count"] == 1
    success_counters = [
        counter
        for counter in state["counters"]
        if counter["endpoint"] == "chat.completions" and counter["outcome"] == "success"
    ]
    assert len(success_counters) == 1
    assert success_counters[0]["count"] == 1


async def test_lifecycle_structured_outputs_remain_available_after_exhaustion(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "structured-001"
    await arm(control, run_id)
    assert (
        await inference.post("/v1/chat/completions", json=chat_request(run_id))
    ).status_code == 200

    title_request = chat_request(
        run_id,
        extra={
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": "ConversationTitle",
                    "strict": True,
                    "schema": {
                        "type": "object",
                        "properties": {"title": {"type": "string"}},
                        "required": ["title"],
                    },
                },
            }
        },
    )
    title_response = await inference.post("/v1/chat/completions", json=title_request)
    assert title_response.status_code == 200
    title = json.loads(title_response.json()["choices"][0]["message"]["content"])
    assert title == {"title": f"E2E-{run_id} deterministic assistant reply session"}

    memory_request = chat_request(
        run_id,
        extra={
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": "ExtractedMemories",
                    "schema": {
                        "type": "object",
                        "properties": {"memories": {"type": "array", "items": {}}},
                        "required": ["memories"],
                    },
                },
            }
        },
    )
    memory_response = await inference.post("/v1/chat/completions", json=memory_request)
    assert memory_response.status_code == 200
    content = memory_response.json()["choices"][0]["message"]["content"]
    assert json.loads(content) == {"memories": []}

    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["remaining_required_responses"] == 0
    assert state["unexpected_count"] == 0
    assert len(state["calls"]) == 3


async def test_embeddings_are_stable_and_exactly_4096_dimensions(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "embedding-001"
    await arm(control, run_id)
    request = {
        "model": EMBEDDING_MODEL_ID,
        "input": ["same input", "different input"],
        "metadata": {"e2e_run_id": run_id},
        "encoding_format": "float",
    }

    first = await inference.post("/v1/embeddings", json=request)
    second = await inference.post("/v1/embeddings", json=request)
    assert first.status_code == second.status_code == 200
    first_data = first.json()["data"]
    second_data = second.json()["data"]
    assert [item["index"] for item in first_data] == [0, 1]
    assert all(len(item["embedding"]) == EMBEDDING_DIMENSIONS for item in first_data)
    assert first_data[0]["embedding"] == second_data[0]["embedding"]
    assert first_data[0]["embedding"] != first_data[1]["embedding"]

    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["remaining_required_responses"] == 1
    assert state["unexpected_count"] == 0
    assert state["counters"][0]["count"] == 2


@pytest.mark.parametrize("model", [EMBEDDING_MODEL_ID, RERANK_MODEL_ID])
async def test_rerank_returns_every_document_in_deterministic_score_order(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
    model: str,
) -> None:
    run_id = "rerank-001"
    await arm(control, run_id)
    response = await inference.post(
        "/v1/rerank",
        json={
            "model": model,
            "query": f"E2E-{run_id} alpha beta",
            "documents": ["unrelated", "alpha", "alpha beta"],
        },
    )
    assert response.status_code == 200
    results = response.json()["results"]
    assert [result["index"] for result in results] == [2, 1, 0]
    assert all(
        results[index]["relevance_score"] >= results[index + 1]["relevance_score"]
        for index in range(len(results) - 1)
    )


async def test_manifest_publishes_inference_but_not_control() -> None:
    manifest_path = __file__.replace("test_provider.py", "kubernetes.yaml")
    with open(manifest_path, encoding="utf-8") as manifest_file:
        documents = list(yaml.safe_load_all(manifest_file))

    assert {document["kind"] for document in documents} == {"Deployment", "Service"}
    deployment = next(
        document for document in documents if document["kind"] == "Deployment"
    )
    service = next(document for document in documents if document["kind"] == "Service")
    container = deployment["spec"]["template"]["spec"]["containers"][0]
    assert {port["name"] for port in container["ports"]} == {"inference", "control"}
    assert container["ports"][1]["containerPort"] == 8001
    assert [port["name"] for port in service["spec"]["ports"]] == ["inference"]
    assert [port["port"] for port in service["spec"]["ports"]] == [8000]


async def test_error_once_is_expected_then_consumes_success(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "error-once-001"
    await arm(control, run_id, scenario="error-once")

    first = await inference.post("/v1/chat/completions", json=chat_request(run_id))
    second = await inference.post("/v1/chat/completions", json=chat_request(run_id))
    assert first.status_code == 503
    assert first.json()["error"]["type"] == "fixture_retryable_error"
    assert second.status_code == 200

    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["remaining_required_responses"] == 0
    assert state["unexpected_count"] == 0
    assert {counter["outcome"] for counter in state["counters"]} == {
        "retryable_error",
        "success",
    }


async def test_tool_call_scenario_requires_tool_result_before_final_response(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "tool-call-001"
    await arm(control, run_id, scenario="tool-call")
    request = chat_request(
        run_id,
        extra={
            "tools": [
                {
                    "type": "function",
                    "function": {
                        "name": "lookup_fixture",
                        "description": "test",
                        "parameters": {"type": "object", "properties": {}},
                    },
                }
            ]
        },
    )

    tool_call = await inference.post("/v1/chat/completions", json=request)
    assert tool_call.status_code == 200
    choice = tool_call.json()["choices"][0]
    assert choice["finish_reason"] == "tool_calls"
    assert choice["message"]["tool_calls"][0]["function"] == {
        "name": "lookup_fixture",
        "arguments": "{}",
    }
    mid_state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert mid_state["remaining_required_responses"] == 1

    request["messages"].append(
        {"role": "tool", "tool_call_id": "call_1", "content": "secret tool result"}
    )
    final = await inference.post("/v1/chat/completions", json=request)
    assert final.status_code == 200
    assert final.json()["choices"][0]["message"]["content"] == f"E2E_REPLY:{run_id}"
    final_state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert final_state["remaining_required_responses"] == 0


async def test_worker_job_scenario_completes_without_any_off_pod_tool(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    """The hermetic sibling of search-job/fetch-job.

    Those two require a live third-party provider by design. This one must
    reach `job_complete` binding only core tools, so a worker job can be
    accepted in a profile that deliberately has no research or fetch provider.
    """
    run_id = "worker-job-001"
    await arm(control, run_id, scenario="worker-job", required_responses=1)

    # Tool-phase calls deliberately do not consume a required response, so the
    # armed budget is settled by one ordinary reply, as in the sibling tests.
    incidental = await inference.post("/v1/chat/completions", json=chat_request(run_id))
    assert incidental.status_code == 200
    assert incidental.json()["choices"][0]["message"]["content"] == (
        f"E2E_REPLY:{run_id}"
    )

    def tools(*names: str) -> list[dict]:
        return [
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": "test",
                    "parameters": {"type": "object", "properties": {}},
                },
            }
            for name in names
        ]

    async def next_function(*names: str) -> dict:
        response = await inference.post(
            "/v1/chat/completions",
            json=chat_request(run_id, extra={"tools": tools(*names)}),
        )
        assert response.status_code == 200
        return response.json()["choices"][0]["message"]["tool_calls"][0]["function"]

    bound = ("read_file", "todo_complete", "next_phase_todos", "job_complete")

    guide = await next_function(*bound)
    assert guide == {
        "name": "read_file",
        "arguments": '{"path":"skills/todo-guide/SKILL.md"}',
    }
    for _ in range(4):
        assert (await next_function(*bound))["name"] == "todo_complete"

    staged = await next_function(*bound)
    assert staged["name"] == "next_phase_todos"
    assert json.loads(staged["arguments"])["phase_name"] == "Hermetic worker-job gate"

    for _ in range(2):
        assert (await next_function(*bound))["name"] == "todo_complete"

    verify = await next_function(*bound)
    assert verify == {
        "name": "read_file",
        "arguments": '{"path":"skills/verify-before-done/SKILL.md"}',
    }

    completion = await next_function(*bound)
    assert completion["name"] == "job_complete"
    assert json.loads(completion["arguments"])["summary"] == (
        f"Completed the hermetic worker gate for E2E-{run_id}."
    )

    # No step in the machine may require an off-pod tool.
    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["worker_job_tool_steps"] == 10
    assert state["remaining_required_responses"] == 0


@pytest.mark.parametrize("retained", [False, True])
@pytest.mark.parametrize("proof", ["valid", "wrong-run", "failed-command", "absent"])
@pytest.mark.parametrize("sudo_version", [False, True])
async def test_prepared_workspace_scenario_requires_successful_correlated_shell_proof(
    control, inference, tmp_path, retained, proof, sudo_version
):
    run_id = (
        "prepared-workspace-"
        + ("job-sudo-" if sudo_version else "")
        + ("reuse" if retained else "fresh")
    )
    await arm(control, run_id, scenario="prepared-workspace-job", required_responses=1)
    tools = [
        {
            "type": "function",
            "function": {"name": name, "parameters": {"type": "object"}},
        }
        for name in (
            "read_file",
            "todo_complete",
            "next_phase_todos",
            "job_complete",
            "run_command",
        )
    ]
    for _ in range(7):
        response = await inference.post(
            "/v1/chat/completions", json=chat_request(run_id, extra={"tools": tools})
        )
        assert response.status_code == 200
    function = response.json()["choices"][0]["message"]["tool_calls"][0]["function"]
    assert function["name"] == "run_command"
    arguments = json.loads(function["arguments"])
    assert arguments["command"].startswith("sudo --version ") is sudo_version

    tool = tmp_path / "srw-cache-check"
    tool.write_text("#!/bin/sh\nprintf '%s\\n' srw-prepared-tool-v1\n")
    tool.chmod(0o755)
    if sudo_version:
        sudo = tmp_path / "sudo"
        sudo.write_text('#!/bin/sh\ntest "$#" -eq 1 && test "$1" = --version\n')
        sudo.chmod(0o755)
    (tmp_path / ".srw-initialize-count").write_text("initialized\n")
    if retained:
        (tmp_path / ".srw-execution-marker").write_text("previous-job\n")
    result = subprocess.run(
        ["sh", "-c", arguments["command"]],
        cwd=tmp_path,
        env={**os.environ, "PATH": str(tmp_path) + os.pathsep + os.environ["PATH"]},
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert result.returncode == 0
    assert (tmp_path / ".srw-execution-marker").read_text() == run_id + "\n"
    output = "Exit code: 0\n--- stdout ---\n" + result.stdout
    if proof == "wrong-run":
        output = output.replace(run_id, run_id + "-different")
    elif proof == "failed-command":
        output = output.replace("Exit code: 0", "Exit code: 1")
    elif proof == "absent":
        output = "Exit code: 0\n--- stdout ---\n"
    payload = chat_request(run_id, extra={"tools": tools})
    payload["messages"].append(
        {"role": "tool", "tool_call_id": "prepared-command", "content": output}
    )
    response = await inference.post("/v1/chat/completions", json=payload)
    if proof == "valid":
        assert response.status_code == 200
        assert (
            response.json()["choices"][0]["message"]["tool_calls"][0]["function"][
                "name"
            ]
            == "todo_complete"
        )
    else:
        assert response.status_code == 422
        assert response.json()["error"]["type"] == "workspace_proof_missing"


async def test_worker_job_scenario_fails_closed_without_a_required_tool(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "worker-job-gap-001"
    await arm(control, run_id, scenario="worker-job")
    response = await inference.post(
        "/v1/chat/completions",
        json=chat_request(
            run_id,
            extra={
                "tools": [
                    {
                        "type": "function",
                        "function": {
                            "name": "todo_complete",
                            "description": "test",
                            "parameters": {"type": "object", "properties": {}},
                        },
                    }
                ]
            },
        ),
    )
    assert response.status_code == 422
    assert response.json()["error"]["type"] == "required_tool_missing"


@pytest.mark.parametrize(
    "proof", ["valid", "reset", "wrong-run", "failed-command", "absent"]
)
async def test_retained_sentinel_worker_requires_real_tool_result(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
    tmp_path,
    proof: str,
) -> None:
    run_id = "retained-sentinel-001"
    sentinel = tmp_path / ".srw-a1-gate" / run_id / "sentinel"
    sentinel.parent.mkdir(parents=True)
    sentinel.write_bytes(b"distinct uncommitted gate data\n")
    digest = hashlib.sha256(sentinel.read_bytes()).hexdigest()
    armed = await control.post(
        f"/control/scenarios/{run_id}/arm",
        json={"scenario": "retained-sentinel-worker", "sentinel_sha256": digest},
    )
    assert armed.status_code == 201
    assert (
        await control.post(f"/control/scenarios/{run_id}/release-completion")
    ).status_code == 409
    tools = [
        {
            "type": "function",
            "function": {"name": name, "parameters": {"type": "object"}},
        }
        for name in (
            "read_file",
            "todo_complete",
            "next_phase_todos",
            "job_complete",
            "run_command",
        )
    ]
    for _ in range(7):
        response = await inference.post(
            "/v1/chat/completions", json=chat_request(run_id, extra={"tools": tools})
        )
        assert response.status_code == 200
    call = response.json()["choices"][0]["message"]["tool_calls"][0]["function"]
    assert call["name"] == "run_command"
    command = json.loads(call["arguments"])["command"]
    result = subprocess.run(
        ["sh", "-c", command], cwd=tmp_path, capture_output=True, text=True
    )
    assert result.returncode == 0
    output = "Exit code: 0\n--- stdout ---\n" + result.stdout
    if proof == "wrong-run":
        output = output.replace(run_id, run_id + "-other")
    elif proof == "failed-command":
        output = output.replace("Exit code: 0", "Exit code: 1")
    elif proof == "absent":
        output = "Exit code: 0\n--- stdout ---\n"
    payload = chat_request(run_id, extra={"tools": tools})
    payload["messages"].append(
        {"role": "tool", "tool_call_id": "sentinel", "content": output}
    )
    response = await inference.post("/v1/chat/completions", json=payload)
    if proof in {"valid", "reset"}:
        assert response.status_code == 200
        assert (
            response.json()["choices"][0]["message"]["tool_calls"][0]["function"][
                "name"
            ]
            == "todo_complete"
        )
        remaining = [
            await inference.post("/v1/chat/completions", json=payload) for _ in range(2)
        ]
        waiting_completion = asyncio.create_task(
            inference.post("/v1/chat/completions", json=payload)
        )
        await asyncio.sleep(0.05)
        assert not waiting_completion.done()
        held = (await control.get(f"/control/scenarios/{run_id}")).json()
        assert held["worker_job_tool_steps"] == 10
        assert held["completion_released"] is False
        if proof == "reset":
            assert (
                await control.delete(f"/control/scenarios/{run_id}")
            ).status_code == 200
            refused = await asyncio.wait_for(waiting_completion, timeout=5)
            assert refused.status_code == 409
            assert refused.json()["error"]["type"] == "scenario_changed"
            return
        released = await control.post(f"/control/scenarios/{run_id}/release-completion")
        assert released.status_code == 200
        assert released.json()["completion_released"] is True
        remaining.append(await asyncio.wait_for(waiting_completion, timeout=5))
        assert [
            item.json()["choices"][0]["message"]["tool_calls"][0]["function"]["name"]
            for item in remaining
        ] == ["todo_complete", "read_file", "job_complete"]
        state = await control.get(f"/control/scenarios/{run_id}")
        assert state.json()["worker_job_tool_steps"] == 11
        assert state.json()["sentinel_sha256"] == digest
        assert state.json()["completion_released"] is True
    else:
        assert response.status_code == 422
        assert response.json()["error"]["type"] == "workspace_proof_missing"
        assert (
            await control.post(f"/control/scenarios/{run_id}/release-completion")
        ).status_code == 409


async def test_search_job_scenario_drives_search_completion_and_todos(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "search-job-001"
    await arm(control, run_id, scenario="search-job", required_responses=2)

    incidental = await inference.post("/v1/chat/completions", json=chat_request(run_id))
    assert incidental.status_code == 200
    assert incidental.json()["choices"][0]["message"]["content"] == (
        f"E2E_REPLY:{run_id}"
    )

    def tools(*names: str) -> list[dict]:
        return [
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": "test",
                    "parameters": {"type": "object", "properties": {}},
                },
            }
            for name in names
        ]

    async def next_function(*names: str, stream: bool = False) -> dict:
        response = await inference.post(
            "/v1/chat/completions",
            json=chat_request(
                run_id,
                stream=stream,
                extra={"tools": tools(*names)},
            ),
        )
        assert response.status_code == 200
        if not stream:
            return response.json()["choices"][0]["message"]["tool_calls"][0]["function"]
        chunks = [event for event in sse_payloads(response) if isinstance(event, dict)]
        return next(
            chunk["choices"][0]["delta"]["tool_calls"][0]["function"]
            for chunk in chunks
            if chunk["choices"] and chunk["choices"][0]["delta"].get("tool_calls")
        )

    strategic_tools = (
        "read_file",
        "todo_complete",
        "next_phase_todos",
        "job_complete",
    )
    guide = await next_function(*strategic_tools)
    assert guide == {
        "name": "read_file",
        "arguments": '{"path":"skills/todo-guide/SKILL.md"}',
    }
    for _ in range(4):
        strategic = await next_function(*strategic_tools)
        assert strategic["name"] == "todo_complete"

    staged = await next_function(*strategic_tools)
    assert staged["name"] == "next_phase_todos"
    assert json.loads(staged["arguments"]) == {
        "todos": [
            "Run one live SearXNG web search for the official documentation.",
            "Verify the search answer and close the research phase.",
        ],
        "phase_name": "SearXNG live search gate",
    }
    transition = await next_function(*strategic_tools)
    assert transition["name"] == "todo_complete"

    tactical_tools = ("read_file", "todo_complete", "web_search")
    verification = await next_function(*tactical_tools)
    assert verification == {
        "name": "read_file",
        "arguments": '{"path":"skills/verify-before-done/SKILL.md"}',
    }
    search_function = await next_function(*tactical_tools)
    assert search_function["name"] == "web_search"
    assert json.loads(search_function["arguments"]) == {
        "query": "SearXNG official documentation",
        "max_results": 3,
    }
    for _ in range(2):
        tactical = await next_function(*tactical_tools)
        assert tactical["name"] == "todo_complete"

    verification = await next_function(*strategic_tools)
    assert verification == {
        "name": "read_file",
        "arguments": '{"path":"skills/verify-before-done/SKILL.md"}',
    }
    complete_function = await next_function(*strategic_tools)
    assert complete_function["name"] == "job_complete"
    assert json.loads(complete_function["arguments"]) == {
        "summary": f"Completed the SearXNG live search gate for E2E-{run_id}.",
        "deliverables": [],
        "confidence": 1.0,
    }

    todo_function = await next_function(*strategic_tools, stream=True)
    assert todo_function == {
        "name": "todo_complete",
        "arguments": '{"completion_note":"PASS: SearXNG live search gate completed."}',
    }

    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["unexpected_count"] == 0
    assert state["pending_calls"] == 0
    assert state["remaining_required_responses"] == 1
    assert state["search_job_tool_steps"] == 14
    assert len(state["calls"]) == 15


async def test_search_job_scenario_refuses_an_expected_phase_tool_gap(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "search-job-gap-001"
    await arm(control, run_id, scenario="search-job")
    request = chat_request(
        run_id,
        extra={
            "tools": [
                {
                    "type": "function",
                    "function": {
                        "name": "job_complete",
                        "description": "test",
                        "parameters": {"type": "object", "properties": {}},
                    },
                }
            ]
        },
    )

    rejected = await inference.post("/v1/chat/completions", json=request)
    assert rejected.status_code == 422
    assert rejected.json()["error"]["type"] == "required_tool_missing"
    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["unexpected_count"] == 1
    assert state["search_job_tool_steps"] == 0


async def test_fetch_job_scenario_drives_extract_crawl_completion_and_todos(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "fetch-job-001"
    await arm(control, run_id, scenario="fetch-job", required_responses=2)

    def tools(*names: str) -> list[dict]:
        return [
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": "test",
                    "parameters": {"type": "object", "properties": {}},
                },
            }
            for name in names
        ]

    async def next_function(*names: str, stream: bool = False) -> dict:
        response = await inference.post(
            "/v1/chat/completions",
            json=chat_request(
                run_id,
                stream=stream,
                extra={"tools": tools(*names)},
            ),
        )
        assert response.status_code == 200
        if not stream:
            return response.json()["choices"][0]["message"]["tool_calls"][0]["function"]
        chunks = [event for event in sse_payloads(response) if isinstance(event, dict)]
        return next(
            chunk["choices"][0]["delta"]["tool_calls"][0]["function"]
            for chunk in chunks
            if chunk["choices"] and chunk["choices"][0]["delta"].get("tool_calls")
        )

    strategic_tools = (
        "read_file",
        "todo_complete",
        "next_phase_todos",
        "job_complete",
    )
    guide = await next_function(*strategic_tools)
    assert guide == {
        "name": "read_file",
        "arguments": '{"path":"skills/todo-guide/SKILL.md"}',
    }
    for _ in range(4):
        assert (await next_function(*strategic_tools))["name"] == "todo_complete"

    staged = await next_function(*strategic_tools)
    assert staged["name"] == "next_phase_todos"
    assert json.loads(staged["arguments"]) == {
        "todos": [
            "Extract the stable public example page through Crawl4AI.",
            "Crawl the same public origin through Crawl4AI.",
            "Verify both fetch answers and close the research phase.",
        ],
        "phase_name": "Crawl4AI live fetch gate",
    }
    assert (await next_function(*strategic_tools))["name"] == "todo_complete"

    tactical_tools = (
        "read_file",
        "todo_complete",
        "extract_webpage",
        "crawl_website",
    )
    verification = await next_function(*tactical_tools)
    assert verification == {
        "name": "read_file",
        "arguments": '{"path":"skills/verify-before-done/SKILL.md"}',
    }
    extracted = await next_function(*tactical_tools)
    assert extracted == {
        "name": "extract_webpage",
        "arguments": '{"urls":"https://example.com/"}',
    }
    assert (await next_function(*tactical_tools))["name"] == "todo_complete"
    crawled = await next_function(*tactical_tools)
    assert crawled["name"] == "crawl_website"
    assert json.loads(crawled["arguments"]) == {
        "url": "https://example.com/",
        "max_depth": 1,
        "max_breadth": 2,
        "limit": 2,
    }
    for _ in range(2):
        assert (await next_function(*tactical_tools))["name"] == "todo_complete"

    verification = await next_function(*strategic_tools)
    assert verification == {
        "name": "read_file",
        "arguments": '{"path":"skills/verify-before-done/SKILL.md"}',
    }
    complete_function = await next_function(*strategic_tools)
    assert complete_function["name"] == "job_complete"
    assert json.loads(complete_function["arguments"]) == {
        "summary": f"Completed the Crawl4AI live fetch gate for E2E-{run_id}.",
        "deliverables": [],
        "confidence": 1.0,
    }
    assert await next_function(*strategic_tools, stream=True) == {
        "name": "todo_complete",
        "arguments": '{"completion_note":"PASS: Crawl4AI live fetch gate completed."}',
    }

    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["unexpected_count"] == 0
    assert state["pending_calls"] == 0
    assert state["remaining_required_responses"] == 2
    assert state["fetch_job_tool_steps"] == 16
    assert len(state["calls"]) == 16


async def test_fetch_job_scenario_refuses_an_expected_fetch_tool_gap(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "fetch-job-gap-001"
    await arm(control, run_id, scenario="fetch-job")
    request = chat_request(
        run_id,
        extra={
            "tools": [
                {
                    "type": "function",
                    "function": {
                        "name": "job_complete",
                        "description": "test",
                        "parameters": {"type": "object", "properties": {}},
                    },
                }
            ]
        },
    )

    rejected = await inference.post("/v1/chat/completions", json=request)
    assert rejected.status_code == 422
    assert rejected.json()["error"]["type"] == "required_tool_missing"
    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["unexpected_count"] == 1
    assert state["fetch_job_tool_steps"] == 0


async def test_numbered_stream_is_ordered_and_exactly_once(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "numbered-001"
    await arm(control, run_id, scenario="numbered-stream")
    response = await inference.post(
        "/v1/chat/completions", json=chat_request(run_id, stream=True)
    )
    chunks = [event for event in sse_payloads(response) if isinstance(event, dict)]
    content_pieces = [
        chunk["choices"][0]["delta"]["content"]
        for chunk in chunks
        if chunk["choices"] and chunk["choices"][0]["delta"].get("content")
    ]
    assert content_pieces == [
        "E2E_PART:1",
        "E2E_PART:2",
        f"E2E_REPLY:{run_id}",
    ]


async def test_slow_stream_uses_the_same_complete_wire_contract(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "slow-stream-001"
    await arm(control, run_id, scenario="slow-stream", chunk_delay_ms=1)
    response = await inference.post(
        "/v1/chat/completions", json=chat_request(run_id, stream=True)
    )
    events = sse_payloads(response)
    chunks = [event for event in events if isinstance(event, dict)]
    content = "".join(
        chunk["choices"][0]["delta"].get("content", "")
        for chunk in chunks
        if chunk["choices"]
    )
    assert content == f"E2E_REPLY:{run_id}"
    assert events[-1] == "[DONE]"
    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["remaining_required_responses"] == 0
    assert state["unexpected_count"] == 0


async def test_run_isolation_ambiguous_requests_and_reset(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    await arm(control, "isolation-a")
    await arm(control, "isolation-b")

    response_a = await inference.post(
        "/v1/chat/completions", json=chat_request("isolation-a")
    )
    response_b = await inference.post(
        "/v1/chat/completions", json=chat_request("isolation-b")
    )
    assert response_a.status_code == response_b.status_code == 200
    assert (
        response_a.json()["choices"][0]["message"]["content"] == "E2E_REPLY:isolation-a"
    )
    assert (
        response_b.json()["choices"][0]["message"]["content"] == "E2E_REPLY:isolation-b"
    )

    ambiguous = await inference.post(
        "/v1/embeddings",
        json={"model": EMBEDDING_MODEL_ID, "input": "uncorrelated"},
    )
    assert ambiguous.status_code == 409
    assert ambiguous.json()["error"]["type"] == "run_correlation_required"
    overview = (await control.get("/control/scenarios")).json()
    assert overview["unscoped_unexpected_calls"] == 1

    reset = await control.delete("/control/scenarios/isolation-a")
    assert reset.status_code == 200
    assert reset.json() == {"run_id": "isolation-a", "reset": True}
    missing = await control.get("/control/scenarios/isolation-a")
    assert missing.status_code == 404
    repeated_reset = await control.delete("/control/scenarios/isolation-a")
    assert repeated_reset.status_code == 404


async def test_wrong_models_and_unknown_schemas_fail_and_are_visible(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "strict-001"
    await arm(control, run_id)
    wrong_model = chat_request(run_id)
    wrong_model["model"] = "vendor-fallback"
    rejected_model = await inference.post("/v1/chat/completions", json=wrong_model)
    assert rejected_model.status_code == 400
    assert rejected_model.json()["error"]["type"] == "unknown_model"

    unsupported_schema = chat_request(
        run_id,
        extra={
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": "UnmodelledSchema",
                    "schema": {"type": "object"},
                },
            }
        },
    )
    rejected_schema = await inference.post(
        "/v1/chat/completions", json=unsupported_schema
    )
    assert rejected_schema.status_code == 422
    assert rejected_schema.json()["error"]["type"] == "unsupported_schema"

    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["unexpected_count"] == 2
    assert {counter["outcome"] for counter in state["counters"]} == {
        "unexpected_model",
        "unexpected_schema",
    }


async def test_unknown_and_malformed_inference_calls_are_accounted_without_payloads(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "strict-routing-001"
    await arm(control, run_id)

    unknown = await inference.post(
        "/v1/not-a-provider-route",
        json={
            "model": CHAT_MODEL_ID,
            "messages": [{"role": "user", "content": f"E2E-{run_id} secret"}],
        },
    )
    assert unknown.status_code == 404
    assert unknown.json()["error"]["type"] == "unknown_route"

    missing_model = await inference.post(
        "/v1/chat/completions",
        json={
            "metadata": {"e2e_run_id": run_id},
            "messages": [{"role": "user", "content": "sensitive prompt"}],
        },
    )
    assert missing_model.status_code == 400

    invalid_json = await inference.post(
        "/v1/embeddings",
        content="this is not json and must not be retained",
        headers={"Content-Type": "application/json"},
    )
    assert invalid_json.status_code == 400

    state_text = (await control.get(f"/control/scenarios/{run_id}")).text
    assert "sensitive prompt" not in state_text
    assert "this is not json" not in state_text
    state = json.loads(state_text)
    assert state["unexpected_count"] == 3
    assert {counter["outcome"] for counter in state["counters"]} == {
        "unexpected_route",
        "unexpected_invalid_request",
        "unexpected_invalid_json",
    }
    assert all(call["model"] in {CHAT_MODEL_ID, "<invalid>"} for call in state["calls"])


async def test_unscoped_unknown_route_and_invalid_correlation_are_globally_visible(
    store: ScenarioStore,
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    unknown = await inference.get("/v1/unknown")
    assert unknown.status_code == 404

    await arm(control, "valid-run-001")
    invalid_correlation = await inference.post(
        "/v1/embeddings",
        json={
            "model": EMBEDDING_MODEL_ID,
            "input": "data",
            "metadata": {"e2e_run_id": "not valid!"},
        },
    )
    assert invalid_correlation.status_code == 400

    overview = await store.overview()
    assert overview["unscoped_unexpected_calls"] == 2


async def test_each_unscoped_rejection_has_one_sanitized_diagnostic(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    secret = "DO-NOT-RETAIN-UNSCOPED-CONTENT"

    absent = await inference.post(
        "/v1/embeddings",
        json={"model": EMBEDDING_MODEL_ID, "input": secret},
    )
    assert absent.status_code == 409
    assert absent.json()["error"]["type"] == "run_correlation_required"

    await arm(control, "unscoped-a")
    await arm(control, "unscoped-b")
    ambiguous = await inference.post(
        "/v1/embeddings",
        json={"model": EMBEDDING_MODEL_ID, "input": secret},
    )
    assert ambiguous.status_code == 409
    assert ambiguous.json()["error"]["type"] == "run_correlation_required"

    unarmed = await inference.post(
        "/v1/embeddings",
        json={
            "model": EMBEDDING_MODEL_ID,
            "input": f"E2E-unscoped-missing {secret}",
        },
    )
    assert unarmed.status_code == 409
    assert unarmed.json()["error"]["type"] == "scenario_not_armed"

    overview_text = (await control.get("/control/scenarios")).text
    assert secret not in overview_text
    overview = json.loads(overview_text)
    assert overview["unscoped_unexpected_calls"] == 3
    assert overview["unscoped_calls_truncated"] == 0
    calls = overview["unscoped_calls"]
    assert [call["sequence"] for call in calls] == [1, 2, 3]
    assert [call["correlation_id"] for call in calls] == [
        "unscoped:1",
        "unscoped:2",
        "unscoped:3",
    ]
    assert [call["outcome"] for call in calls] == [
        "run_correlation_required_no_active_scenario",
        "run_correlation_required_multiple_active_scenarios",
        "scenario_not_armed",
    ]
    assert all(call["endpoint"] == "embeddings" for call in calls)
    assert all(call["model"] == EMBEDDING_MODEL_ID for call in calls)
    assert all(call["stream"] is False for call in calls)
    assert calls[0]["correlation_run_ids"] == []
    assert calls[0]["active_run_ids"] == []
    assert calls[1]["correlation_run_ids"] == []
    assert calls[1]["active_run_ids"] == ["unscoped-a", "unscoped-b"]
    assert calls[2]["correlation_run_ids"] == ["unscoped-missing"]
    assert calls[2]["active_run_ids"] == ["unscoped-a", "unscoped-b"]
    assert all(call["observed_at"].endswith("Z") for call in calls)


async def test_reset_while_a_stream_is_pending_is_globally_visible_once(
    store: ScenarioStore,
    control: httpx.AsyncClient,
) -> None:
    run_id = "reset-pending-001"
    await arm(control, run_id, scenario="slow-stream", chunk_delay_ms=100)
    decision = await store.begin_call(
        run_id=run_id,
        endpoint="chat.completions",
        model=CHAT_MODEL_ID,
        stream=True,
        consume_required=True,
    )
    assert (await control.delete(f"/control/scenarios/{run_id}")).status_code == 200
    await store.finish_call(decision, "success")

    overview = (await control.get("/control/scenarios")).json()
    assert overview["unscoped_unexpected_calls"] == 1
    assert len(overview["unscoped_calls"]) == 1
    assert overview["unscoped_calls"][0]["outcome"] == ("scenario_reset_before_finish")


async def test_control_state_never_retains_prompts_tool_arguments_or_headers(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    run_id = "redaction-001"
    await arm(control, run_id)
    sensitive = "DO-NOT-RETAIN-THIS-SECRET"
    request = chat_request(run_id)
    request["messages"][0]["content"] = sensitive
    request["tools"] = [
        {
            "type": "function",
            "function": {
                "name": "safe_name",
                "parameters": {"type": "object"},
                "description": sensitive,
            },
        }
    ]
    response = await inference.post(
        "/v1/chat/completions",
        json=request,
        headers={"Authorization": f"Bearer {INFERENCE_KEY}", "X-Secret": sensitive},
    )
    assert response.status_code == 200

    serialized_state = (await control.get(f"/control/scenarios/{run_id}")).text
    assert sensitive not in serialized_state
    assert INFERENCE_KEY not in serialized_state
    state = json.loads(serialized_state)
    assert set(state["calls"][0]) == {
        "run_id",
        "sequence",
        "correlation_id",
        "model",
        "endpoint",
        "stream",
        "outcome",
        "duration_ms",
        "consume_required",
    }


async def test_auxiliary_schemas_are_modelled_and_an_unknown_one_is_not(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    """Every structured schema a real worker asks for is answered, and only those.

    A worker job that runs long enough compacts its context (a Markdown
    checkpoint, no ``response_format``) and may curate or converge its knowledge
    (``CurationResult`` / ``KnowledgeAssemblyResult``). Leaving those
    unmodelled made each one a 422 that the agent retried and then degraded
    around — a real behaviour change, and `unexpected_schema` noise that hides
    a genuine unexpected call. The allowlist stays an allowlist: a schema
    nobody modelled is still a rejection, never a fabricated answer.
    """

    run_id = "aux-schemas-001"
    await arm(control, run_id)

    def structured(name: str) -> dict:
        return chat_request(
            run_id,
            extra={
                "response_format": {
                    "type": "json_schema",
                    "json_schema": {"name": name, "schema": {"type": "object"}},
                }
            },
        )

    checkpoint = await inference.post(
        "/v1/chat/completions",
        json=chat_request(
            run_id,
            extra={
                "messages": [
                    {"role": "system", "content": "You are writing a checkpoint."},
                    {
                        "role": "user",
                        "content": (
                            "Here is the conversation to summarize:\n\n"
                            f"<conversation>\n[User]: E2E-{run_id} verify\n"
                            "</conversation>\n\nWrite the checkpoint now."
                        ),
                    },
                ]
            },
        ),
    )
    assert checkpoint.status_code == 200
    content = checkpoint.json()["choices"][0]["message"]["content"]
    # Compaction is text mode: the agent needs Markdown sections back, or it
    # rejects the pass and keeps the history uncompacted.
    assert content.startswith("## Objective\n")
    assert f"E2E-{run_id} deterministic conversation summary." in content

    curation = await inference.post(
        "/v1/chat/completions", json=structured("CurationResult")
    )
    assert curation.status_code == 200
    assert json.loads(curation.json()["choices"][0]["message"]["content"]) == {
        "notes_created": 0,
        "notes_updated": 0,
        "summary": f"E2E-{run_id} deterministic no-op curation.",
    }

    convergence = await inference.post(
        "/v1/chat/completions", json=structured("KnowledgeAssemblyResult")
    )
    assert convergence.status_code == 200
    assert json.loads(convergence.json()["choices"][0]["message"]["content"]) == {
        "notes_refreshed": 0,
        "notes_superseded": 0,
        "notes_merged": 0,
        "notes_archived": 0,
        "summary": f"E2E-{run_id} deterministic no-op convergence.",
    }

    unknown = await inference.post(
        "/v1/chat/completions", json=structured("NotAModelledSchema")
    )
    assert unknown.status_code == 422
    assert unknown.json()["error"]["type"] == "unsupported_schema"

    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["unexpected_count"] == 1
    assert state["pending_calls"] == 0


# ---------------------------------------------------------------------------
# Startup dimension-probe windows
# ---------------------------------------------------------------------------

# Exactly what EmbeddingService.verify_dimensions() sends through the OpenAI
# SDK (which requests base64 unless told otherwise).
PROBE_REQUEST = {
    "model": EMBEDDING_MODEL_ID,
    "input": "dimension probe",
    "encoding_format": "base64",
}


async def arm_probe_window(
    control: httpx.AsyncClient, window_id: str, expected_probes: int
) -> httpx.Response:
    return await control.post(
        f"/control/probe-windows/{window_id}/arm",
        json={"expected_probes": expected_probes},
    )


async def test_unwindowed_startup_probe_stays_a_visible_unscoped_rejection(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    response = await inference.post("/v1/embeddings", json=PROBE_REQUEST)

    assert response.status_code == 409
    overview = (await control.get("/control/scenarios")).json()
    assert overview["unscoped_unexpected_calls"] == 1
    assert overview["unscoped_calls"][0]["outcome"] == (
        "run_correlation_required_no_active_scenario"
    )
    assert overview["active_probe_window"] is None
    assert overview["probe_windows"] == []


async def test_armed_window_answers_and_accounts_every_expected_probe(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    armed = await arm_probe_window(control, "attach-dual-001", 3)
    assert armed.status_code == 201
    assert armed.json()["expected_probes"] == 3

    for request in (
        PROBE_REQUEST,
        {**PROBE_REQUEST, "input": ["dimension probe"]},
        # The model catalog's test before an embedding model becomes a default.
        embedding_request(EMBEDDING_MODEL_ID, "ping", "content", "none"),
    ):
        response = await inference.post("/v1/embeddings", json=request)
        assert response.status_code == 200
        body = response.json()
        assert body["model"] == EMBEDDING_MODEL_ID
        vector = body["data"][0]["embedding"]
        assert len(vector) == EMBEDDING_DIMENSIONS
        assert all(isinstance(value, float) for value in vector)

    state = (await control.get("/control/probe-windows/attach-dual-001")).json()
    assert state["consumed_probes"] == 3
    assert state["excess_probes"] == 0
    assert state["settled"] is True
    assert [call["outcome"] for call in state["calls"]] == ["success"] * 3
    assert [call["sequence"] for call in state["calls"]] == [1, 2, 3]
    overview = (await control.get("/control/scenarios")).json()
    assert overview["unscoped_unexpected_calls"] == 0
    assert overview["active_probe_window"] == "attach-dual-001"


async def test_excess_probe_is_refused_and_leaves_the_window_unsettled(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    await arm_probe_window(control, "attach-one-001", 1)
    assert (
        await inference.post("/v1/embeddings", json=PROBE_REQUEST)
    ).status_code == 200

    excess = await inference.post("/v1/embeddings", json=PROBE_REQUEST)

    assert excess.status_code == 409
    assert excess.json()["error"]["type"] == "probe_window_exhausted"
    state = (await control.get("/control/probe-windows/attach-one-001")).json()
    assert state["consumed_probes"] == 1
    assert state["excess_probes"] == 1
    assert state["settled"] is False
    assert state["calls"][-1]["outcome"] == "unexpected_excess_probe"


@pytest.mark.parametrize(
    "request_body",
    [
        pytest.param({**PROBE_REQUEST, "input": "memory text"}, id="other-input"),
        pytest.param({**PROBE_REQUEST, "model": "other-embedding"}, id="wrong-model"),
        pytest.param({**PROBE_REQUEST, "dimensions": 1024}, id="extra-field"),
        pytest.param(
            {**PROBE_REQUEST, "input": ["dimension probe", "dimension probe"]},
            id="batch",
        ),
        pytest.param({**PROBE_REQUEST, "encoding_format": "binary"}, id="format"),
        pytest.param(
            {**PROBE_REQUEST, "input": "E2E-other-run dimension probe"},
            id="correlated",
        ),
    ],
)
async def test_window_absorbs_only_the_exact_probe_shape(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
    request_body: dict,
) -> None:
    await arm_probe_window(control, "attach-shape-001", 1)

    response = await inference.post("/v1/embeddings", json=request_body)

    assert response.status_code in {400, 409}
    state = (await control.get("/control/probe-windows/attach-shape-001")).json()
    assert state["consumed_probes"] == 0
    assert state["calls"] == []
    overview = (await control.get("/control/scenarios")).json()
    assert overview["unscoped_unexpected_calls"] == 1


async def test_window_takes_the_probe_before_a_single_armed_scenario(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    await arm(control, "run-with-probe-001")
    await arm_probe_window(control, "attach-run-001", 1)

    assert (
        await inference.post("/v1/embeddings", json=PROBE_REQUEST)
    ).status_code == 200

    run = (await control.get("/control/scenarios/run-with-probe-001")).json()
    assert run["calls"] == []
    state = (await control.get("/control/probe-windows/attach-run-001")).json()
    assert state["consumed_probes"] == 1


async def test_windows_are_serial_unique_and_closing_keeps_the_record(
    control: httpx.AsyncClient,
    inference: httpx.AsyncClient,
) -> None:
    assert (await arm_probe_window(control, "attach-a-001", 1)).status_code == 201
    second = await arm_probe_window(control, "attach-b-001", 1)
    assert second.status_code == 409
    assert second.json()["error"]["type"] == "probe_window_active"

    closed = await control.delete("/control/probe-windows/attach-a-001")
    assert closed.status_code == 200
    assert closed.json()["closed"] is True
    assert closed.json()["settled"] is False
    reused = await arm_probe_window(control, "attach-a-001", 1)
    assert reused.status_code == 409
    assert reused.json()["error"]["type"] == "probe_window_exists"

    after_close = await inference.post("/v1/embeddings", json=PROBE_REQUEST)
    assert after_close.status_code == 409
    overview = (await control.get("/control/scenarios")).json()
    assert overview["active_probe_window"] is None
    assert [window["window_id"] for window in overview["probe_windows"]] == [
        "attach-a-001"
    ]
    assert overview["probe_windows"][0]["settled"] is False
    assert overview["unscoped_unexpected_calls"] == 1


async def test_probe_window_validation_is_fail_closed(
    control: httpx.AsyncClient,
) -> None:
    for body in ({"expected_probes": 0}, {"expected_probes": 33}, {}):
        response = await control.post(
            "/control/probe-windows/attach-bad-001/arm", json=body
        )
        assert response.status_code == 422
    invalid = await arm_probe_window(control, "bad window!", 1)
    assert invalid.status_code in {400, 404, 422}
    missing = await control.get("/control/probe-windows/attach-none-001")
    assert missing.status_code == 404


async def test_workspace_command_concurrent_streams_cannot_skip_command_proof(
    control, inference
):
    run_id = "workspace-concurrent-proof"
    await arm(
        control,
        run_id,
        scenario="workspace-command-worker",
        required_responses=0,
        chunk_delay_ms=10,
    )
    tools = [
        {
            "type": "function",
            "function": {"name": name, "parameters": {"type": "object"}},
        }
        for name in (
            "read_file",
            "todo_complete",
            "next_phase_todos",
            "job_complete",
            "run_command",
        )
    ]
    payload = chat_request(run_id, extra={"tools": tools})
    for _ in range(6):
        assert (
            await inference.post("/v1/chat/completions", json=payload)
        ).status_code == 200
    responses = await asyncio.gather(
        *[
            inference.post("/v1/chat/completions", json={**payload, "stream": True})
            for _ in range(2)
        ]
    )
    assert sorted(r.status_code for r in responses) == [200, 409]
    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["worker_job_tool_steps"] == 7
    assert state["unexpected_count"] == 1
    # Neither command was executed, so the next stage must still demand proof.
    response = await inference.post("/v1/chat/completions", json=payload)
    assert response.status_code == 422
    assert response.json()["error"]["type"] == "workspace_proof_missing"
    assert (
        await control.post(f"/control/scenarios/{run_id}/release-completion")
    ).status_code == 409
    assert (
        await control.post(f"/control/scenarios/{run_id}/close", json={})
    ).status_code == 409


async def test_workspace_command_stale_stage_cannot_reserve_after_prior_call_finishes(
    control, store
):
    from tests.e2e.app.deterministic_provider.provider import ScenarioError

    run_id = "workspace-stale-stage"
    await arm(
        control, run_id, scenario="workspace-command-worker", required_responses=0
    )
    options = dict(
        run_id=run_id,
        endpoint="chat.completions",
        model=CHAT_MODEL_ID,
        stream=False,
        consume_required=False,
        tool_phase=True,
    )
    first = await store.begin_call(**options, expected_worker_step=0)
    await store.finish_call(first, "success")
    with pytest.raises(ScenarioError) as caught:
        await store.begin_call(**options, expected_worker_step=0)
    assert caught.value.error_type == "worker_step_conflict"
    state = (await control.get(f"/control/scenarios/{run_id}")).json()
    assert state["worker_job_tool_steps"] == 1
    assert state["pending_calls"] == 0


async def test_delivery_job_writes_reads_and_declares_the_same_file(control, inference):
    run_id = "trial-001"
    await arm(control, run_id, scenario="delivery-job")
    tools = [
        {"type": "function", "function": {"name": name}}
        for name in ("write_file", "read_file", "job_complete")
    ]
    for tool in tools:
        response = await inference.post(
            "/v1/chat/completions",
            json=chat_request(run_id, extra={"tools": tools}),
        )
        assert response.status_code == 200
        call = response.json()["choices"][0]["message"]["tool_calls"][0]["function"]
        assert call["name"] == tool["function"]["name"]
        arguments = json.loads(call["arguments"])
        if call["name"] == "job_complete":
            assert arguments["deliverables"] == ["trial.txt"]
        else:
            assert arguments["path"] == "trial.txt"
            if call["name"] == "write_file":
                assert arguments["content"] == f"SRW delivery {run_id}\n"
