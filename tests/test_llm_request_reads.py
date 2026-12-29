"""What ``list_llm_requests`` and ``get_llm_request`` ask for and show."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from shared.orch_surface import formatters as fmt
from shared.orch_surface.client import AsyncCockpitClient
from shared.orch_surface.jobs import CallerCtx
from shared.orch_surface.jobs.inspection import list_llm_requests

JOB_ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"

MAIN_ROW = {
    "id": 11,
    "job_id": JOB_ID,
    "timestamp": "2026-12-01T08:00:00Z",
    "model": "main-model",
    "token_usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
    "call_type": "main",
    "iteration": 3,
    "tool_calls": [{"name": "read_file"}],
}
FAILED_AUX_ROW = {
    "id": 12,
    "job_id": JOB_ID,
    "timestamp": "2026-12-01T08:00:05Z",
    "model": "helper-model",
    "token_usage": {},
    "call_type": "memory_extraction",
    "status": "error",
    "error": {
        "type": "ValidationError",
        "message": "Structured-output validation failed\n" + "x" * 500,
    },
    "tool_calls": [],
}


async def _run(entries: list[dict[str, Any]], **arguments: Any) -> tuple[str, Any]:
    seen: list[httpx.Request] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            200,
            json={
                "entries": entries,
                "total": len(entries),
                "offset": 0,
                "limit": 20,
                "hasMore": False,
            },
        )

    client = AsyncCockpitClient(
        "http://orchestrator.test", transport=httpx.MockTransport(handler)
    )
    try:
        text = await list_llm_requests(
            client, CallerCtx(kind="mcp", user_id="user-1"), JOB_ID, **arguments
        )
    finally:
        await client.close()
    assert [request.url.path for request in seen] == [
        f"/api/jobs/{JOB_ID}/llm-requests"
    ]
    return text, dict(seen[0].url.params)


@pytest.mark.asyncio
async def test_the_filters_reach_the_route() -> None:
    _, params = await _run(
        [FAILED_AUX_ROW], call_type="memory_extraction", status="error"
    )
    assert params == {
        "limit": "20",
        "offset": "0",
        "call_type": "memory_extraction",
        "status": "error",
    }


@pytest.mark.asyncio
async def test_without_filters_none_are_sent() -> None:
    _, params = await _run([MAIN_ROW])
    assert params == {"limit": "20", "offset": "0"}


@pytest.mark.asyncio
async def test_an_empty_filtered_list_does_not_say_the_job_has_no_requests() -> None:
    filtered, _ = await _run([], status="error")
    assert filtered == f"No LLM requests of job {JOB_ID} match the filter."
    unfiltered, _ = await _run([])
    assert unfiltered == f"No LLM requests found for job {JOB_ID}."


def test_a_row_shows_its_call_type_and_a_failed_one_its_error() -> None:
    text = fmt.format_llm_requests(
        JOB_ID, {"entries": [MAIN_ROW, FAILED_AUX_ROW], "total": 2}
    )
    main, failed, error = text.splitlines()[2:]
    assert "type=main" in main
    assert "status=" not in main
    assert "type=memory_extraction status=error" in failed
    assert error.strip().startswith(
        "error: ValidationError: Structured-output validation failed xxx"
    )
    assert len(error) < 260


def test_one_request_shows_the_parameters_that_were_sent() -> None:
    text = fmt.format_llm_request(
        {
            "id": 7,
            "request": {
                "model_kwargs": {"max_tokens": 64, "reasoning_effort": "max"},
                "wire": [
                    {"params": {"reasoning_effort": "max"}, "status": 503},
                    {
                        "params": {
                            "reasoning_effort": "high",
                            "temperature": 0.0,
                            "response_format": {"schema": "x" * 5000},
                        },
                        "status": 200,
                    },
                ],
            },
        }
    )
    model, sent = text.split("=== Sent Parameters (attempt 2 of 2) ===")
    assert "  reasoning_effort: max" in model.splitlines()
    assert "  reasoning_effort: high" in sent.splitlines()
    assert "  temperature: 0.0" in sent.splitlines()
    assert len(sent) < 400


def test_a_request_without_a_wire_record_shows_its_model_parameters_only() -> None:
    text = fmt.format_llm_request(
        {
            "id": 7,
            "request": {
                "model_kwargs": {
                    "reasoning_effort": "max",
                    "thinking": {"type": "adaptive"},
                }
            },
        }
    )
    assert "  reasoning_effort: max" in text.splitlines()
    assert "  thinking: {'type': 'adaptive'}" in text.splitlines()
    assert "Sent Parameters" not in text
