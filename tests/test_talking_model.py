"""A voice's talking model: from its short list to the fields of a request
(shared.runtime.live.talking_model; browser_live_talk.md §4.11)."""

import pytest
from langchain_core.messages import HumanMessage

from shared.live_voice import check_engine
from shared.runtime.core.loader import (
    LLMConfig,
    create_llm,
    reasoning_capability,
    resolve_model_settings,
)
from shared.runtime.live.talking_model import (
    ANTHROPIC_BASE_URL,
    cannot_talk,
    chat_request_fields,
    note_role,
)

HOUSE = "http://llm.example:8080/v1"
OPENAI = "https://api.openai.com/v1"


def fields(model, *, thinking="off", provider="openai", base_url=HOUSE, **llm):
    return chat_request_fields(
        {"model": model, "thinking": thinking, **llm},
        provider=provider,
        base_url=base_url,
    ).fields


class TestTheThreeWords:
    """``off``, ``on`` and ``server`` in the words of each family."""

    @pytest.mark.parametrize(
        ("model", "off", "on"),
        [
            # A switch of the chat template.
            (
                "gemma-4-12b-it",
                {"chat_template_kwargs": {"enable_thinking": False}},
                {"chat_template_kwargs": {"enable_thinking": True}},
            ),
            ("minimax-m3", {"thinking": {"type": "disabled"}}, None),
            # A list with a "none" of its own.
            (
                "deepseek-v4.1-flash",
                {"reasoning_effort": "none"},
                {"reasoning_effort": "high"},
            ),
            # A list without: the lowest level, and the family's own default.
            ("qwen3.8-27b", {"reasoning_effort": "low"}, {"reasoning_effort": "xhigh"}),
            ("kimi-k3", {"reasoning_effort": "low"}, {"reasoning_effort": "max"}),
        ],
    )
    def test_each_family_gets_its_own_switch(self, model, off, on):
        sent = fields(model)
        assert {k: sent[k] for k in off} == off
        if on is not None:
            sent = fields(model, thinking="on")
            assert {k: sent[k] for k in on} == on

    @pytest.mark.parametrize(
        "model", ["gemma-4-12b-it", "minimax-m3", "qwen3.8-27b", "glm-5.3", "kimi-k3"]
    )
    @pytest.mark.parametrize("provider", ["openai", "openrouter"])
    def test_server_says_nothing_about_it(self, model, provider):
        sent = fields(model, thinking="server", provider=provider)
        assert not sent.keys() & {
            "reasoning_effort",
            "reasoning",
            "thinking",
            "chat_template_kwargs",
        }

    def test_server_keeps_what_the_family_needs_beside_it(self):
        # Without it MiniMax writes its thoughts into the answer, and the voice
        # would say them.
        assert fields("minimax-m3", thinking="server")["reasoning_split"] is True

    def test_openrouter_has_a_field_of_its_own(self):
        glm = fields("glm-5.3", provider="openrouter", base_url=None)
        assert glm["reasoning"] == {"effort": "low"}
        assert "reasoning_effort" not in glm
        gemma = fields("gemma-4-12b-it", provider="openrouter", base_url=None)
        assert gemma["reasoning"] == {"enabled": False}
        assert "chat_template_kwargs" not in gemma

    def test_a_model_without_a_switch_says_so(self):
        asked = chat_request_fields(
            {"model": "mistral-large-latest", "thinking": "off"}, base_url=HOUSE
        )
        assert asked.not_sent == ("thinking",)
        # The level of gpt-oss stands in its prompt, which no field can carry.
        asked = chat_request_fields(
            {"model": "gpt-oss-120b", "thinking": "off"}, base_url=HOUSE
        )
        assert asked.not_sent == ("thinking",)
        assert (
            chat_request_fields(
                {"model": "gemma-4-12b-it", "thinking": "off"}, base_url=HOUSE
            ).not_sent
            == ()
        )


class TestTheSettings:
    def test_a_voice_has_its_own_defaults_and_the_rest_from_the_family(self):
        asked = chat_request_fields({"model": "gemma-4-12b-it"}, base_url=HOUSE)
        assert asked.settings == {
            "model": "gemma-4-12b-it",
            "thinking": "off",
            "temperature": 0.3,
            "top_p": 0.95,
            "top_k": 64,
            "max_output_tokens": 300,
        }
        assert asked.fields == {
            "temperature": 0.3,
            "top_p": 0.95,
            "top_k": 64,
            "max_completion_tokens": 300,
            "chat_template_kwargs": {"enable_thinking": False},
        }

    def test_what_the_voice_sets_wins(self):
        sent = fields(
            "gemma-4-12b-it",
            temperature=0.71,
            top_p=0.83,
            top_k=17,
            max_output_tokens=211,
        )
        assert sent["temperature"] == 0.71 and sent["top_p"] == 0.83
        assert sent["top_k"] == 17 and sent["max_completion_tokens"] == 211

    def test_a_server_that_knows_only_the_older_name_gets_that_one(self):
        sent = fields("deepseek-v4.1-flash", max_output_tokens=211)
        assert sent["max_tokens"] == 211 and "max_completion_tokens" not in sent

    def test_the_finished_settings_send_the_same_again(self):
        # They are frozen with the job and read back before the talk.
        for model in ("gemma-4-12b-it", "glm-5.3", "qwen3.8-27b", "claude-haiku-5-5"):
            first = chat_request_fields({"model": model, "top_p": 0.4}, base_url=HOUSE)
            again = chat_request_fields(first.settings, base_url=HOUSE)
            assert again == first
            check_engine(
                {"stt": {"model": "s"}, "llm": first.settings, "tts": {"model": "t"}}
            )

    @pytest.mark.parametrize("provider", ["google", "groq"])
    def test_top_k_goes_only_where_there_is_such_a_field(self, provider):
        asked = chat_request_fields(
            {"model": "gemma-4-12b-it", "top_k": 17}, provider=provider
        )
        assert "top_k" not in asked.fields
        assert "top_k" in asked.not_sent and asked.settings["top_k"] == 17
        # Not set by anybody: nothing to say about it.
        asked = chat_request_fields({"model": "gemma-4-12b-it"}, provider=provider)
        assert "top_k" not in asked.settings and "top_k" not in asked.not_sent


class TestOpenAIsOwnModels:
    def test_luna_and_sol_work_with_thinking_off_and_without_a_temperature(self):
        asked = chat_request_fields(
            {"model": "gpt-6-luna-fast", "temperature": 0.4},
            base_url=OPENAI,
            served_model="gpt-6-luna",
        )
        assert asked.fields == {
            "reasoning_effort": "none",
            "max_completion_tokens": 300,
        }
        assert asked.not_sent == ("temperature",)

    @pytest.mark.parametrize("model", ["gpt-6-sol", "gpt-6-luna", "gpt-4.1"])
    @pytest.mark.parametrize("base_url", [None, OPENAI])
    def test_they_may_talk(self, model, base_url):
        assert cannot_talk({"model": model}, base_url=base_url) is None

    @pytest.mark.parametrize("word", ["on", "server"])
    def test_with_thinking_on_the_refusal_names_the_switch(self, word):
        reason = cannot_talk({"model": "gpt-6-luna", "thinking": word})
        assert "thinking to off" in reason

    @pytest.mark.parametrize(
        "model", ["gpt-6.2-sol", "gpt-6.1-sol", "gpt-6-astra", "gpt-5.5", "o3"]
    )
    def test_the_larger_ones_are_refused_with_the_reason(self, model):
        reason = cannot_talk({"model": model}, base_url=OPENAI)
        assert "Responses format" in reason and "GPT-6 Luna" in reason

    def test_at_another_server_only_the_families_that_need_responses(self):
        assert cannot_talk({"model": "gpt-5.5"}, base_url=HOUSE) is None
        assert "Responses" in cannot_talk({"model": "gpt-6.2-sol"}, base_url=HOUSE)
        # OpenRouter translates.
        assert (
            cannot_talk(
                {"model": "openrouter/openai/gpt-6.2-sol"}, provider="openrouter"
            )
            is None
        )
        assert "openai-responses" in cannot_talk(
            {"model": "gpt-5.5"}, provider="codex", base_url=HOUSE
        )


class TestClaude:
    """Its address in OpenAI's chat format refuses a temperature and ignores
    the thinking level (platform.claude.com, OpenAI SDK compatibility)."""

    @pytest.mark.parametrize(
        ("provider", "base_url"),
        [("anthropic", None), ("openai", ANTHROPIC_BASE_URL)],
    )
    def test_nothing_but_the_length_is_sent_and_the_rest_is_said(
        self, provider, base_url
    ):
        asked = chat_request_fields(
            {"model": "claude-haiku-5-5", "temperature": 0.3},
            provider=provider,
            base_url=base_url,
        )
        assert asked.fields == {"max_completion_tokens": 300}
        assert asked.not_sent == ("thinking", "temperature")
        assert note_role("claude-haiku-5-5", provider=provider, base_url=base_url) == (
            "user"
        )
        assert (
            cannot_talk(
                {"model": "claude-haiku-5-5"}, provider=provider, base_url=base_url
            )
            is None
        )

    def test_a_server_that_speaks_only_anthropics_format_is_refused(self):
        assert "Anthropic's own format" in cannot_talk(
            {"model": "claude-haiku-5-5"}, provider="anthropic", base_url=HOUSE
        )


def test_the_notes_role_follows_the_family():
    assert note_role("qwen3.8-27b", base_url=HOUSE) == "user"
    assert note_role("gemma-4-12b-it", base_url=HOUSE) is None


MODELS = (
    "gemma-4-12b-it",
    "gpt-oss-120b",
    "deepseek-v4.1-flash",
    "glm-5.3",
    "glm-5.2",
    "minimax-m2.7",
    "minimax-m3",
    "minimax-m4",
    "qwen3.8-27b",
    "kimi-k3",
    "grok-4.7",
    "gemini-4-argon",
    "mistral-large-latest",
    "claude-opus-5-6",
    "gpt-5.5",
    "gpt-4.1",
    "a-model-nobody-knows",
)


@pytest.mark.parametrize("word", ["off", "on", "server"])
@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize(
    ("provider", "base_url"), [("openai", HOUSE), ("openrouter", None)]
)
def test_a_voice_and_an_agent_send_the_same_request(provider, base_url, model, word):
    """One table, one way to read it: what SRW's own model client sends for
    these settings is what the gateway is told to send."""
    asked = chat_request_fields(
        {"model": model, "thinking": word, "max_output_tokens": 211},
        provider=provider,
        base_url=base_url,
    )
    family = resolve_model_settings(model)
    capability = reasoning_capability(model)
    level = {
        "off": "off",
        "on": capability.get("default") or "on",
        # What an agent says for "send nothing"; a family with a switch has no
        # such word, so there is nothing to compare with.
        "server": None,
    }[word]
    if word == "server" and (
        capability["method"] == "binary_toggle"
        or "thinking" in (family.get("extra_body") or {})
    ):
        pytest.skip("an agent of this family always says something about it")
    client = create_llm(
        LLMConfig(
            model=model,
            provider=provider,
            base_url=base_url,
            api_key="k",
            reasoning_level=level,
            max_output_tokens=211,
            temperature=family.get("temperature"),
            top_p=family.get("top_p"),
            top_k=family.get("top_k"),
            extra_body=family.get("extra_body"),
        )
    )
    payload = client._get_request_payload([HumanMessage("hello")])
    payload |= payload.pop("extra_body", None) or {}
    for own in ("model", "messages", "stream", "stream_options"):
        payload.pop(own, None)
    # Asked for beside the level so that a person can read the thinking; the
    # voice reads nobody's thinking.
    payload.pop("include_reasoning", None)
    assert asked.fields == {k: v for k, v in payload.items() if v is not None}
