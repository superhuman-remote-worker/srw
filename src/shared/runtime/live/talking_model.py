"""What a voice's talking model is asked with; browser_live_talk.md §4.11.

A voice names its talking model with a short list of settings (``thinking``,
``temperature``, ``top_p``, ``top_k``, ``max_output_tokens``). What they are
called in a request depends on the model's family and on who serves it, so they
become finished request fields here, with the family table
(``config/model_config_matrix.yaml``) as data and through the same functions the
model factories use (``loader.openai_chat_parameters``). The gateway only passes
the fields on.

Design: knowledge-base/knowledge/features/browser_live_talk.md §4.11 "The stored
settings".
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

from shared.live_voice.schema import LLM
from shared.runtime.core.loader import (
    ChatParameters,
    LLMConfig,
    _is_openrouter_claude,
    _is_responses_only,
    _should_use_reasoning_summary,
    openai_chat_parameters,
    openrouter_chat_parameters,
    reasoning_capability,
    resolve_model_settings,
)
from shared.runtime.core.transport_resolution import (
    PROVIDER_OPENAI_COMPATIBLE_BASE_URLS,
    is_openai_default_endpoint,
    same_endpoint,
)

#: Anthropic's API in OpenAI's chat format.
ANTHROPIC_BASE_URL = "https://api.anthropic.com/v1"
#: OpenAI's own models that take a tool in the chat format, and only with
#: thinking off. The others with thinking take one in the Responses format only.
_OPENAI_WITH_TOOLS = ("gpt-6-sol", "gpt-6-luna")
SAMPLING = ("temperature", "top_p", "top_k")
#: A family's own fields about thinking (GLM); ``server`` says nothing of it.
_THINKING_FIELDS = ("thinking",)


@dataclass(frozen=True)
class ChatRequest:
    """The settings of a talking model, ready to be sent."""

    #: Beside ``model``, ``messages``, ``tools`` and ``stream``.
    fields: dict[str, Any] = field(default_factory=dict)
    #: The short list with the defaults that count: what a job shows.
    settings: dict[str, Any] = field(default_factory=dict)
    #: Settings of the list that this model does not take, by name.
    not_sent: tuple[str, ...] = ()


def _served_by(provider: str, base_url: str | None) -> str:
    """Whose rules the request must follow: the row's provider, or the one an
    endpoint row's address belongs to."""
    if provider == "openai" and base_url:
        known = {
            **PROVIDER_OPENAI_COMPATIBLE_BASE_URLS,
            "anthropic": ANTHROPIC_BASE_URL,
        }
        for name in ("anthropic", "google", "groq"):
            if same_endpoint(base_url, known[name]):
                return name
    return provider


def _openais_own(model: str, provider: str, base_url: str | None) -> bool:
    """One of OpenAI's models with thinking, at OpenAI itself."""
    return (
        provider == "openai"
        and is_openai_default_endpoint(base_url)
        and _should_use_reasoning_summary(model)
    )


def cannot_talk(
    llm: Mapping[str, Any],
    *,
    provider: str = "openai",
    base_url: str | None = None,
    served_model: str | None = None,
) -> str | None:
    """Why this model cannot be a talking model as the voice asks for it, or
    ``None``. The gateway speaks OpenAI's chat format and gives the model one
    tool, to hand a question on."""
    model = str(llm["model"])
    wire = served_model or model
    responses = (
        "takes tools only in OpenAI's Responses format, which the voice gateway "
        "does not speak"
    )
    if provider == "codex":
        return f"{responses}: its catalog row says openai-responses"
    if provider == "anthropic" and base_url:
        if not same_endpoint(base_url, ANTHROPIC_BASE_URL):
            return (
                "is served in Anthropic's own format, and the voice gateway speaks "
                "OpenAI's chat format"
            )
    if _openais_own(wire, provider, base_url):
        if not wire.lower().startswith(_OPENAI_WITH_TOOLS):
            return f"{responses}. At OpenAI, GPT-6 Sol and GPT-6 Luna work"
        if llm.get("thinking", "off") != "off":
            return (
                "takes tools in OpenAI's chat format only with thinking off: set "
                "thinking to off"
            )
    elif provider != "openrouter" and _is_responses_only(model):
        return responses
    return None


def note_role(
    model: str, *, provider: str = "openai", base_url: str | None = None
) -> str | None:
    """The role of the gateway's notes in the middle of a talk where a second
    system message is refused, or moved to the front of the conversation;
    ``None`` where the gateway's own default works."""
    if _served_by(provider, base_url) == "anthropic":
        return "user"
    if resolve_model_settings(model).get("single_system_message") is True:
        return "user"
    return None


def _parameters(
    model: str, served_by: str, base_url: str | None, llm: Mapping[str, Any]
) -> ChatParameters:
    family = resolve_model_settings(model)
    thinking = llm["thinking"]
    extra = dict(family.get("extra_body") or {})
    if thinking == "server":
        extra = {k: v for k, v in extra.items() if k not in _THINKING_FIELDS}
    level = "off" if thinking == "off" else "on"
    if thinking == "on" and reasoning_capability(model).get("method") == "effort_enum":
        level = reasoning_capability(model).get("default")
    config = LLMConfig(
        model=model,
        provider=served_by,
        base_url=base_url,
        temperature=llm.get("temperature"),
        top_p=llm.get("top_p"),
        # Google's and Groq's servers have no such field.
        top_k=None if served_by in ("google", "groq") else llm.get("top_k"),
        reasoning_level=level,
        extra_body=extra or None,
    )
    build = (
        openrouter_chat_parameters
        if served_by == "openrouter"
        else openai_chat_parameters
    )
    return build(config, thinking=thinking != "server")


def _flat(parameters: ChatParameters) -> dict[str, Any]:
    named = {**parameters.sampling, "reasoning_effort": parameters.effort}
    return {k: v for k, v in named.items() if v is not None} | parameters.extra_body


def chat_request_fields(
    llm: Mapping[str, Any],
    *,
    provider: str = "openai",
    base_url: str | None = None,
    served_model: str | None = None,
) -> ChatRequest:
    """The talking model's short list (a checked ``engine.llm``) as the request
    fields its server expects.

    ``off`` is the family's switch or its lowest level, ``on`` the family's
    default level, ``server`` says nothing. What the voice does not set comes
    from the model's family, except the answer's length. ``provider`` and
    ``base_url`` are the catalog row's (``ModelMeta``); ``served_model`` the
    name its server knows it by.
    """
    model = str(llm["model"])
    family = resolve_model_settings(model)
    settings = {"model": model}
    settings |= {k: v["default"] for k, v in LLM.items() if "default" in v}
    settings |= {k: family[k] for k in SAMPLING if family.get(k) is not None}
    settings |= {k: v for k, v in llm.items() if v is not None}

    served_by = _served_by(provider, base_url)
    said = True
    if _openais_own(served_model or model, provider, base_url):
        # Checked by cannot_talk: only with thinking off, whose word is not in
        # the family's list because no other request may use it.
        sent = {"reasoning_effort": "none"}
    elif served_by == "anthropic":
        # Newer Claude models refuse any temperature and top_p, and the address
        # ignores reasoning_effort.
        sent, said = {}, False
    else:
        sent = _flat(_parameters(model, served_by, base_url, settings))
        silent = _flat(
            _parameters(model, served_by, base_url, {**settings, "thinking": "server"})
        )
        said = sent != silent
    if served_by == "openrouter":
        wire = served_model or model
        if _is_openrouter_claude(LLMConfig(model=model), wire):
            sent.setdefault("cache_control", {"type": "ephemeral"})

    not_sent = [name for name in SAMPLING if name in llm and name not in sent]
    if settings["thinking"] != "server" and not said:
        not_sent.insert(0, "thinking")
    settings = {
        name: value
        for name, value in settings.items()
        if name not in SAMPLING or name in sent or name in llm
    }
    # As the factories' client: the newer name, except for a family whose
    # servers know only the older one.
    limit = "max_tokens" if family.get("send_max_tokens") else "max_completion_tokens"
    return ChatRequest(
        fields={**sent, limit: settings["max_output_tokens"]},
        settings=settings,
        not_sent=tuple(not_sent),
    )


__all__ = [
    "ANTHROPIC_BASE_URL",
    "SAMPLING",
    "ChatRequest",
    "cannot_talk",
    "chat_request_fields",
    "note_role",
]
