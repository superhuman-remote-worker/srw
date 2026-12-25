"""Request fields of a catalog row: what is refused, warned about and sent.

Design: knowledge-base/knowledge/features/browser_live_talk.md §4.12. The
requests are real HTTP requests to a server in this process, so every provider
branch is checked on what goes over the wire, not on a client's attributes.
"""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from shared.request_fields import (
    FILLED_BY_SRW,
    read_request_fields,
    request_fields_from_env,
    request_fields_from_params,
    request_fields_problem,
    request_fields_route_problem,
    request_fields_warnings,
    request_fields_wire,
    with_request_fields,
)
from shared.runtime.core.loader import (
    LLM_INHERITED_KEYS,
    LLMConfig,
    PhaseLLMOverride,
    _parse_auxiliary_config,
    _parse_llm_config,
    build_auxiliary_llm_config,
    create_llm,
    deep_merge,
    inherit_parent_llm,
)
from agent.subagents.child import overlay_live_llm

# A value that stands nowhere else in the code, so a passing test can only
# have got it from the row.
FIELDS = {"service_tier": "row-tier-7f3", "provider": {"order": ["host-41c"]}}
WIRE = request_fields_wire(FIELDS)


class _Recorder(BaseHTTPRequestHandler):
    def do_POST(self):  # noqa: N802 - the base class names it
        length = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(length) or b"{}")
        self.server.seen.append((self.path, dict(self.headers), body))
        answer = b'{"error": {"message": "recorded", "type": "invalid_request_error"}}'
        self.send_response(400)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(answer)))
        self.end_headers()
        self.wfile.write(answer)

    def log_message(self, *args):
        pass


@pytest.fixture
def provider():
    """``(base_url, seen)`` of a server that records each request."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Recorder)
    server.seen = []
    server.timeout = 5
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}/v1", server.seen
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _send(config: LLMConfig, seen: list, *, stream: bool = False) -> tuple:
    """The one request ``config``'s client sends for a user message."""
    llm = create_llm(config)
    with pytest.raises(Exception, match="recorded"):
        if stream:
            list(llm.stream("the workshop opens at nine"))
        else:
            llm.invoke("the workshop opens at nine")
    assert len(seen) == 1
    return seen[0]


def _config(base_url: str, **values) -> LLMConfig:
    return LLMConfig(
        **{
            "base_url": base_url,
            "api_key": "sk-test",
            "max_retries": 0,
            "timeout": 10,
            **values,
        }
    )


# ---------------------------------------------------------------------------
# Checking a row
# ---------------------------------------------------------------------------


class TestRefused:
    @pytest.mark.parametrize(
        "name",
        [
            "model",
            "messages",
            "input",
            "instructions",
            "stream",
            "stream_options",
            "tools",
            "tool_choice",
            "api_key",
            "api_base",
            "base_url",
        ],
    )
    def test_what_srw_fills_in_is_refused_with_its_reason(self, name):
        problem = request_fields_problem({"service_tier": "ultrafast", name: "x"})
        assert f"'{name}' can't be a request field" in problem
        assert FILLED_BY_SRW[name] in problem
        assert "service_tier" not in problem

    def test_every_bad_field_is_named_at_once(self):
        problem = request_fields_problem({"model": "a", "tools": []})
        assert "'model'" in problem and "'tools'" in problem

    def test_a_key_inside_a_field_is_refused(self):
        problem = request_fields_problem({"provider": {"hosts": [{"api_key": "s"}]}})
        assert "'provider' can't hold an api_key" in problem

    def test_spelling_does_not_get_around_it(self):
        assert request_fields_problem({" Model ": "a"})

    @pytest.mark.parametrize("value", ["fast", 3, ["service_tier"], True])
    def test_only_an_object_is_accepted(self, value):
        assert "JSON object" in request_fields_problem(value)

    @pytest.mark.parametrize("value", [None, {}, {"service_tier": "ultrafast"}])
    def test_the_rest_is_fine(self, value):
        assert request_fields_problem(value) is None


class TestWarnings:
    @pytest.mark.parametrize(
        ("name", "code"),
        [
            ("temperature", "overrides_temperature"),
            ("top_p", "overrides_top_p"),
            ("max_tokens", "overrides_length"),
            ("max_output_tokens", "overrides_length"),
            ("thinking", "overrides_thinking"),
            ("reasoning_effort", "overrides_thinking"),
        ],
    )
    def test_a_setting_with_a_place_of_its_own_warns(self, name, code):
        assert request_fields_problem({name: 1}) is None
        (warning,) = request_fields_warnings({name: 1}, has_own_price=True)
        assert (warning["code"], warning["field"]) == (code, name)
        assert "The row wins" in warning["message"]

    def test_a_row_without_a_price_of_its_own_says_so(self):
        (warning,) = request_fields_warnings({"speed": "fast"}, has_own_price=False)
        assert warning["code"] == "no_price"

    def test_a_plain_row_warns_about_nothing(self):
        assert request_fields_warnings(None, has_own_price=False) == []


class TestRoutes:
    @pytest.mark.parametrize("name", ["google", "groq", "mistral", "codex"])
    def test_a_branch_that_drops_the_fields_is_named(self, name):
        problem = request_fields_route_problem(name, capabilities=["chat"])
        assert name.capitalize() in problem

    def test_the_subscription_proxy_is_named(self):
        problem = request_fields_route_problem(
            "anthropic", via_subscription_proxy=True, capabilities=["chat"]
        )
        assert "subscription proxy" in problem

    @pytest.mark.parametrize("name", ["openai", "anthropic", "openrouter", "cortecs"])
    def test_the_built_branches_are_fine(self, name):
        assert (
            request_fields_route_problem(
                name, capabilities=["chat", "auxiliary", "vision"]
            )
            is None
        )

    @pytest.mark.parametrize(
        "capability",
        ["embedding", "rerank", "whisper", "tts", "live_voice", "image_generation"],
    )
    def test_a_use_that_is_no_chat_request_is_named(self, capability):
        problem = request_fields_route_problem("openai", capabilities=[capability])
        assert capability in problem


class TestCarrying:
    def test_the_wire_form_round_trips(self):
        fields = {"service_tier": None, "provider": {"order": ["a", "ä"]}}
        assert read_request_fields(request_fields_wire(fields)) == fields

    @pytest.mark.parametrize("empty", [None, "", {}, "{}"])
    def test_no_fields_read_as_none(self, empty):
        assert read_request_fields(empty) is None

    def test_nothing_is_carried_for_no_fields(self):
        assert request_fields_wire({}) is None
        assert request_fields_wire(None) is None

    @pytest.mark.parametrize("broken", ["{service_tier", "[1]", 7])
    def test_unreadable_fields_are_never_no_fields(self, broken):
        with pytest.raises(ValueError):
            read_request_fields(broken)

    def test_the_row_and_the_environment(self):
        assert request_fields_from_params({"request_fields": FIELDS}) == FIELDS
        assert request_fields_from_params({"pricing_id": "x"}) is None
        assert request_fields_from_params(None) is None
        assert (
            request_fields_from_env("VISION", {"VISION_REQUEST_FIELDS": WIRE}) == FIELDS
        )
        assert request_fields_from_env("VISION", {}) is None

    def test_a_merge_replaces_the_old_models_fields_whole(self):
        # What a live session does with a swapped model: the running config
        # holds the old fields as an object, the update brings the new ones.
        running = {"llm": {"request_fields": {"service_tier": "old-tier"}}}
        update = {"llm": {"request_fields": request_fields_wire({"speed": "new"})}}
        merged = deep_merge(running, update)
        assert _parse_llm_config(merged["llm"]).request_fields == {"speed": "new"}

    def test_the_row_replaces_a_field_and_does_not_mix_it(self):
        body = {"provider": {"only": ["expert-host"], "sort": "price"}, "top_k": 4}
        assert with_request_fields(body, FIELDS) == {**FIELDS, "top_k": 4}


# ---------------------------------------------------------------------------
# The loader's configs
# ---------------------------------------------------------------------------


class TestConfigs:
    def test_every_section_parses_them(self):
        cfg = _parse_llm_config(
            {
                "model": "a",
                "request_fields": WIRE,
                "summarization": {
                    "model": "b",
                    "request_fields": request_fields_wire({"speed": "s"}),
                },
            }
        )
        assert cfg.request_fields == FIELDS
        assert cfg.summarization.request_fields == {"speed": "s"}
        aux = _parse_auxiliary_config({"model": "c", "request_fields": WIRE})
        assert build_auxiliary_llm_config(aux, {}).request_fields == FIELDS

    def test_absent_is_none(self):
        assert _parse_llm_config({"model": "a"}).request_fields is None

    def test_a_summarising_model_never_gets_the_main_models_fields(self):
        cfg = _parse_llm_config(
            {
                "model": "gpt-6.2-sol-ultrafast",
                "provider": "openai",
                "request_fields": WIRE,
                "summarization": {"model": "claude-haiku-5-5", "provider": "anthropic"},
            }
        )
        assert cfg.get_phase_config("summarization").request_fields is None

    def test_a_summarising_model_gets_its_own(self):
        parent = LLMConfig(model="a", request_fields=FIELDS)
        derived = parent.with_override(
            PhaseLLMOverride(model="b", request_fields={"speed": "s"})
        )
        assert derived.request_fields == {"speed": "s"}

    def test_an_overlay_on_the_same_model_keeps_the_rows(self):
        parent = LLMConfig(model="a", request_fields=FIELDS)
        assert (
            parent.with_override(PhaseLLMOverride(temperature=0.3)).request_fields
            == FIELDS
        )

    def test_an_overlay_can_not_bring_fields_for_the_same_model(self):
        # Dispatch fills the fields of a slot that names a model. A slot
        # without one can only hold what somebody wrote there.
        parent = LLMConfig(model="a", request_fields=None)
        derived = parent.with_override(
            PhaseLLMOverride(temperature=0.3, request_fields={"speed": "mine"})
        )
        assert derived.request_fields is None

    def test_they_do_not_follow_the_model_to_another_address(self):
        parent = LLMConfig(
            model="a", base_url="https://one.example/v1", request_fields=FIELDS
        )
        derived = parent.with_override(
            PhaseLLMOverride(base_url="https://two.example/v1")
        )
        assert derived.request_fields is None

    def test_a_helper_agent_inherits_them_with_the_model(self):
        assert "request_fields" in LLM_INHERITED_KEYS
        entry: dict = {"model": "inherit"}
        inherit_parent_llm(entry, {"model": "a", "request_fields": WIRE})
        assert entry["request_fields"] == WIRE
        inherit_parent_llm(entry, {"model": "b"})
        assert "request_fields" not in entry


class TestLiveModelOfAHelper:
    """A helper agent that inherits the model takes over the parent's live one."""

    def test_the_live_rows_fields_come_along(self):
        child = LLMConfig(model="m-fast", request_fields=None)
        live = LLMConfig(model="m-fast", request_fields=WIRE)
        assert overlay_live_llm(child, live).request_fields == WIRE

    def test_a_switched_parent_takes_the_old_rows_fields_away(self):
        child = LLMConfig(model="m-fast", request_fields=WIRE)
        live = LLMConfig(model="other", request_fields=None)
        assert overlay_live_llm(child, live).request_fields is None


# ---------------------------------------------------------------------------
# The built request, per provider branch
# ---------------------------------------------------------------------------


class TestBuiltRequest:
    def test_openai_chat_completions(self, provider):
        base_url, seen = provider
        path, _, body = _send(
            _config(base_url, model="glm-5.3", request_fields=FIELDS), seen
        )
        assert path == "/v1/chat/completions"
        assert body["service_tier"] == "row-tier-7f3"
        assert body["provider"] == {"order": ["host-41c"]}

    def test_openai_responses(self, provider):
        base_url, seen = provider
        path, _, body = _send(
            _config(
                base_url,
                model="gpt-6.2-sol-ultrafast",
                served_model="gpt-6.2-sol",
                request_fields=FIELDS,
            ),
            seen,
        )
        assert path == "/v1/responses"
        assert body["model"] == "gpt-6.2-sol"
        assert body["service_tier"] == "row-tier-7f3"

    @pytest.mark.parametrize("model", ["glm-5.3", "gpt-6.2-sol"])
    def test_openai_streaming(self, provider, model):
        base_url, seen = provider
        _, _, body = _send(
            _config(base_url, model=model, request_fields=FIELDS), seen, stream=True
        )
        assert body["stream"] is True
        assert body["service_tier"] == "row-tier-7f3"

    def test_openrouter(self, provider):
        base_url, seen = provider
        _, _, body = _send(
            _config(
                base_url,
                model="openrouter/z-ai/glm-5.3-onehost",
                served_model="openrouter/z-ai/glm-5.3",
                provider="openrouter",
                request_fields=FIELDS,
            ),
            seen,
        )
        assert body["model"] == "z-ai/glm-5.3"
        assert body["provider"] == {"order": ["host-41c"]}

    def test_cortecs(self, provider):
        base_url, seen = provider
        _, _, body = _send(
            _config(
                base_url,
                model="cortecs/glm-5.4",
                provider="cortecs",
                request_fields=FIELDS,
            ),
            seen,
        )
        assert body["model"] == "glm-5.4"
        assert body["service_tier"] == "row-tier-7f3"

    @pytest.mark.parametrize("stream", [False, True])
    def test_anthropic(self, provider, stream):
        base_url, seen = provider
        path, headers, body = _send(
            _config(
                base_url,
                model="claude-opus-5-5-fast",
                served_model="claude-opus-5-5",
                provider="anthropic",
                request_fields={"speed": "fast", "metadata": {"user_id": "row-9d"}},
            ),
            seen,
            stream=stream,
        )
        assert path.startswith("/v1/messages")
        assert body["model"] == "claude-opus-5-5"
        assert body["speed"] == "fast"
        assert body["metadata"] == {"user_id": "row-9d"}
        # What the branch asked for before is still there.
        assert body["cache_control"] == {"type": "ephemeral"}
        # Fast mode of this model needs no beta header.
        assert "fast-mode" not in headers["anthropic-beta"]

    def test_anthropic_opus_5_gets_the_fast_mode_beta(self, provider):
        base_url, seen = provider
        _, headers, body = _send(
            _config(
                base_url,
                model="claude-opus-5-fast",
                served_model="claude-opus-5",
                provider="anthropic",
                request_fields={"speed": "fast"},
            ),
            seen,
        )
        assert body["speed"] == "fast"
        assert "fast-mode-2026-02-01" in headers["anthropic-beta"].split(",")

    @pytest.mark.parametrize(
        ("name", "model"),
        [
            ("google", "gemini-3.5-flash"),
            ("groq", "groq/llama-3.3-70b"),
            ("mistral", "mistral-large-latest"),
            ("codex", "codex/gpt-5.5"),
        ],
    )
    def test_a_branch_without_support_never_sends_the_model_without_them(
        self, name, model
    ):
        # Saving such a row is refused; a row that got there another way must
        # not run at another price without a word.
        config = LLMConfig(
            model=model, provider=name, api_key="k", request_fields=FIELDS
        )
        with pytest.raises(ValueError, match="does not send request fields") as error:
            create_llm(config)
        assert model in str(error.value)

    def test_the_subscription_proxy_neither(self, monkeypatch):
        monkeypatch.setenv("SUBSCRIPTION_PROXY_URL", "http://proxy.example:9/v1")
        config = LLMConfig(
            model="claude-opus-5-5",
            provider="openai",
            base_url="http://proxy.example:9/v1",
            api_key="k",
            request_fields=FIELDS,
        )
        with pytest.raises(ValueError, match="subscription proxy"):
            create_llm(config)


class TestOrder:
    """Family, then expert or job, then the row."""

    def test_the_row_wins_over_the_expert(self, provider):
        base_url, seen = provider
        _, _, body = _send(
            _config(
                base_url,
                model="glm-5.3",
                extra_body={
                    "service_tier": "expert-tier",
                    "provider": {"only": ["expert-host"]},
                    "seed": 5,
                },
                request_fields=FIELDS,
            ),
            seen,
        )
        assert body["service_tier"] == "row-tier-7f3"
        assert body["provider"] == {"order": ["host-41c"]}
        assert body["seed"] == 5

    def test_the_row_wins_over_what_srw_sets_for_the_family(self, provider):
        base_url, seen = provider
        _, _, body = _send(
            _config(
                base_url,
                model="openrouter/anthropic/claude-sonnet-5.6",
                provider="openrouter",
                prompt_cache_key="srw-job-1",
                request_fields={"cache_control": {"type": "row-kind"}},
            ),
            seen,
        )
        assert body["cache_control"] == {"type": "row-kind"}
        assert body["session_id"] == "srw-job-1"

    def test_the_row_wins_over_the_temperature(self, provider):
        base_url, seen = provider
        _, _, body = _send(
            _config(
                base_url,
                model="glm-5.3",
                temperature=0.2,
                request_fields={"temperature": 0.91},
            ),
            seen,
        )
        assert body["temperature"] == 0.91

    @pytest.mark.parametrize(
        "values",
        [
            {"model": "glm-5.3"},
            {"model": "claude-opus-5-5", "provider": "anthropic"},
            {"model": "openrouter/z-ai/glm-5.3", "provider": "openrouter"},
        ],
    )
    def test_a_row_without_fields_sends_what_it_did(self, provider, values):
        base_url, seen = provider
        _, _, body = _send(_config(base_url, **values), seen)
        assert "service_tier" not in body
        assert "speed" not in body
        assert "request_fields" not in body

    def test_the_configs_own_extra_body_is_not_touched(self, provider):
        base_url, seen = provider
        config = _config(
            base_url, model="glm-5.3", extra_body={"seed": 5}, request_fields=FIELDS
        )
        _send(config, seen)
        assert config.extra_body == {"seed": 5}
