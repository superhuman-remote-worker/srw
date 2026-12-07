"""MiniMax M4 config, prompts, and offline provider SDK requests."""

import json

import httpx
import pytest
import yaml
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from orchestrator.services.discovery import _capabilities_from_model_id
from orchestrator.services.family_matcher import detect_family
from shared.runtime.core import loader
from shared.runtime.core.image_tokens import estimate_image_block_tokens
from shared.runtime.core.model_registry import family_of
from shared.runtime.llm import reasoning_chat


@pytest.mark.parametrize("prefix", ["", "minimax/", "openrouter/minimax/"])
@pytest.mark.parametrize(
    "model,family",
    [
        ("MiniMax-M4", "minimax-m4"),
        ("minimax-m4", "minimax-m4"),
        ("minimax_m4", "minimax-m4"),
        ("minimax-m4:batch", "minimax-m4"),
        ("minimax-m4-20261203", "minimax-m4"),
        # A later M4.x is another model until its contract is read.
        ("minimax-m4.1-flash", "minimax"),
        ("minimax-m40", "minimax"),
        # M3 keeps its thinking toggle; M3.1 Flash still lands there.
        ("MiniMax-M3", "minimax-m3"),
        ("MiniMax-M3.1-Flash", "minimax-m3"),
        ("minimax-m2.7", "minimax"),
    ],
)
def test_detectors_agree(prefix, model, family):
    assert family_of(prefix + model) == family
    assert detect_family(prefix + model).family == family


def test_discovery_flags_m4_as_vision():
    assert "vision" in _capabilities_from_model_id("minimax/minimax-m4")
    assert "vision" in _capabilities_from_model_id("MiniMax-M4")


def _load(tmp_path, model, *, role="worker_base", **overrides):
    path = tmp_path / "config.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "$extends": role,
                "agent_id": "minimax-test",
                "display_name": "MiniMax Test",
                "llm": {"model": model, **overrides},
            }
        )
    )
    return loader.load_agent_config(str(path))


@pytest.mark.parametrize("model", ["MiniMax-M4", "openrouter/minimax/minimax-m4"])
@pytest.mark.parametrize("role", ["worker_base", "session_base"])
def test_loaded_defaults_and_prompts(tmp_path, model, role):
    config = _load(tmp_path, model, role=role)
    # MiniMax's own default; `none` and M3's thinking toggle return HTTP 400.
    assert config.llm.reasoning_level == "max"
    cap = loader.reasoning_capability(config.llm.model)
    assert cap["method"] == "effort_enum"
    assert cap["options"] == ["low", "medium", "high", "xhigh", "max"]
    assert cap["default"] == config.llm.reasoning_level
    assert "toggle_param" not in cap
    # The API fixes both and has no top_k.
    assert config.llm.temperature == 1.0
    assert config.llm.top_p == 0.95
    assert config.llm.top_k is None
    assert config.llm.multimodal is True
    assert config.llm.parallel_tool_calls is True
    assert config.llm.replay_reasoning_content is True
    assert config.llm.extra_body == {"reasoning_split": True}
    settings = loader.resolve_model_settings(config.llm.model)
    # response_format is ignored by M4; a json_schema request returns prose.
    assert settings["structured_output_method"] == "function_calling"
    # The delegation cap of the older MiniMax families was measured on them.
    assert "session_max_concurrent" not in settings
    assert config.extra["shell"]["mode"] == "persistent"
    assert config.llm.max_output_tokens == 131072
    assert config.limits.model_max_context_tokens == 1000000
    assert config.limits.context_threshold_tokens == int(1000000 * 0.8)

    # No M4 prompt fork: the default set, not the M2.7-era `minimax` one.
    resolver = loader.PromptMatrixResolver(model_family=family_of(config.llm.model))
    assert resolver.resolve_filename("systemprompt") == "systemprompt.txt"
    assert resolver.resolve_filename("persona") == "persona.txt"
    assert resolver.resolve_filename("summarization") == "summarization_prompt.txt"
    prompt = loader.get_phase_system_prompt(
        config,
        is_strategic=False,
        prompt_type="interactive" if role == "session_base" else "systemprompt",
        model=config.llm.model,
        tool_names=[],
    )
    assert "MiniMax Test" in prompt
    assert "{%" not in prompt
    assert "{expert_identity}" not in prompt


def test_explicit_settings_override_family_defaults(tmp_path):
    config = _load(
        tmp_path,
        "MiniMax-M4",
        reasoning_level="low",
        model_max_context_tokens=262144,
        max_output_tokens=32768,
    )
    assert config.llm.reasoning_level == "low"
    assert config.llm.max_output_tokens == 32768
    assert config.limits.model_max_context_tokens == 262144
    assert config.limits.context_threshold_tokens == int(262144 * 0.8)


def test_output_cap_never_passes_the_api_maximum(tmp_path):
    """Above 262,144 the API returns HTTP 400; OpenRouter lists 524,288."""
    config = _load(tmp_path, "MiniMax-M4", max_output_tokens=524288)
    assert loader._resolve_max_output_tokens(config.llm, config.limits) <= 262144


@pytest.mark.parametrize(
    "side,measured",
    # Prompt tokens MiniMax charged for a square PNG, less the text around it.
    [(512, 363), (1024, 1371), (2048, 5186)],
)
def test_image_estimate_matches_what_the_api_charged(side, measured):
    image_config = loader.resolve_model_settings("MiniMax-M4")["image_tokens"]
    block = {"type": "image_url", "image_url": {"url": _png_data_url(side)}}
    estimate = estimate_image_block_tokens(block, image_config)
    assert abs(estimate - measured) <= 0.02 * measured


def _png_data_url(side: int) -> str:
    """A PNG header is enough: the estimator reads the size from IHDR."""
    import base64
    import struct

    header = b"\x89PNG\r\n\x1a\n" + struct.pack(">I", 13) + b"IHDR"
    header += struct.pack(">IIBBBBB", side, side, 8, 2, 0, 0, 0)
    return "data:image/png;base64," + base64.b64encode(header).decode()


_TOOL = {
    "type": "function",
    "function": {
        "name": "read_note",
        "description": "Read a workspace note.",
        "parameters": {"type": "object", "properties": {}},
    },
}


def _history():
    """A tool loop whose first assistant turn came with reasoning."""
    return [
        HumanMessage(
            content=[
                {"type": "text", "text": "Check the supplied input."},
                {
                    "type": "image_url",
                    "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="},
                },
            ]
        ),
        AIMessage(
            content="",
            tool_calls=[{"name": "read_note", "args": {}, "id": "call_1"}],
            additional_kwargs={"reasoning_content": "step one reasoning"},
        ),
        ToolMessage(content="note text", tool_call_id="call_1"),
    ]


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("provider", ["openai", "openrouter"])
@pytest.mark.parametrize(
    "requested,expected",
    [
        ("minimal", "low"),
        ("low", "low"),
        ("medium", "medium"),
        ("high", "high"),
        ("xhigh", "xhigh"),
        ("max", "max"),
        # `none` returns HTTP 400: nothing is sent and MiniMax's max applies.
        ("none", None),
    ],
)
@pytest.mark.asyncio
async def test_serialized_request(
    tmp_path, monkeypatch, mode, provider, requested, expected
):
    """Exercise the real SDK through offline HTTP; no provider acceptance claim."""
    captured = []
    wire_model = "minimax/minimax-m4" if provider == "openrouter" else "MiniMax-M4"

    def respond(request):
        captured.append(json.loads(request.content))
        return httpx.Response(
            200,
            json={
                "id": "minimax-fixture",
                "object": "chat.completion",
                "created": 0,
                "model": wire_model,
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "stop",
                        "message": {
                            "role": "assistant",
                            "content": "Verified result.",
                            "reasoning_content": "fixture reasoning",
                        },
                    }
                ],
                "usage": {
                    "prompt_tokens": 10,
                    "completion_tokens": 5,
                    "total_tokens": 15,
                },
            },
        )

    original_client = reasoning_chat.ReasoningCapturingClient
    original_async_client = reasoning_chat.AsyncReasoningCapturingClient
    monkeypatch.setattr(
        reasoning_chat,
        "ReasoningCapturingClient",
        lambda **kw: original_client(**kw, transport=httpx.MockTransport(respond)),
    )
    monkeypatch.setattr(
        reasoning_chat,
        "AsyncReasoningCapturingClient",
        lambda **kw: original_async_client(
            **kw, transport=httpx.MockTransport(respond)
        ),
    )
    monkeypatch.setattr(reasoning_chat, "count_request_tokens", lambda *a, **kw: 10)
    config = _load(
        tmp_path,
        "openrouter/minimax/minimax-m4" if provider == "openrouter" else "MiniMax-M4",
        provider=provider,
        api_key="fixture-key",
        base_url="https://minimax-fixture.invalid/v1",
        reasoning_level=requested,
        max_retries=0,
        streaming=False,
    )
    llm = loader.create_llm(config.llm, limits=config.limits)
    try:
        bound = llm.bind_tools(
            [_TOOL], parallel_tool_calls=config.llm.parallel_tool_calls
        )
        messages = _history()
        response = (
            await bound.ainvoke(messages) if mode == "async" else bound.invoke(messages)
        )
        assert response.content == "Verified result."
        assert response.additional_kwargs["reasoning_content"] == "fixture reasoning"
        assert len(captured) == 1
        body = captured[0]
        assert body["model"] == wire_model
        assert body["temperature"] == 1.0
        assert body["top_p"] == 0.95
        assert "top_k" not in body
        assert "frequency_penalty" not in body
        assert "presence_penalty" not in body
        # M3's toggle: `disabled` returns HTTP 400 on M4, so no `thinking` at all.
        assert "thinking" not in body
        # `false` is refused; `true` keeps thinking out of `content`.
        assert body["reasoning_split"] is True
        assert body["tools"][0]["function"]["name"] == "read_note"
        # `auto` is the only tool choice M4 takes.
        assert "tool_choice" not in body
        assert "response_format" not in body
        assert body["parallel_tool_calls"] is True
        cap = body.get("max_tokens", body.get("max_completion_tokens"))
        assert cap == 131072
        if provider == "openrouter":
            assert body.get("reasoning") == (
                None if expected is None else {"effort": expected}
            )
            assert "reasoning_effort" not in body
        else:
            assert body.get("reasoning_effort") == expected
            assert "reasoning" not in body
        # MiniMax asks for the assistant message back with its reasoning.
        assistant = next(m for m in body["messages"] if m["role"] == "assistant")
        assert assistant["reasoning_content"] == "step one reasoning"
        assert assistant["tool_calls"][0]["function"]["name"] == "read_note"
        assert body["messages"][0]["content"][1]["type"] == "image_url"
    finally:
        llm.http_client.close()
        await llm.http_async_client.aclose()
