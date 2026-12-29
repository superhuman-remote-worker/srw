"""Request fields of a model catalog row (``params_json.request_fields``).

Providers sell one model in several variants that differ by a field of the
request, not by the model's name: OpenAI's ``service_tier``, Anthropic's
``speed``, OpenRouter's ``provider`` (which host serves the call). An admin
gives such a variant a catalog row of its own, for example
``gpt-6.2-sol-ultrafast``, sent as ``gpt-6.2-sol`` with
``{"service_tier": "ultrafast"}`` and its own price, and everybody picks it
like any other model.

The fields travel like the row's served model id: dispatch writes them next to
the model of every slot, clears them when the model changes, and nobody but
the row sets them. They never enter ``llm.extra_body``, which belongs to the
model family and to whoever wrote the expert or the job. The order is family,
then expert or job, then the row: the row wins, because its price hangs on it.

Design: knowledge-base/knowledge/features/browser_live_talk.md §4.12.

Framework-free: the orchestrator checks and delivers the fields, the shared
model factories and the agent's own clients send them.
"""

from __future__ import annotations

import json
import os
from typing import Any, Iterable, Mapping, Optional

#: The key in ``models.params_json``, in a delivered model section
#: (``llm.request_fields``) and in the loader's model configs.
REQUEST_FIELDS_KEY = "request_fields"
#: The flat-env spelling: ``{PREFIX}_REQUEST_FIELDS``, a JSON object.
REQUEST_FIELDS_ENV_SUFFIX = "REQUEST_FIELDS"
#: The flat-env slots whose client sends the fields.
REQUEST_FIELDS_ENV_PREFIXES = ("VISION", "CITATION_LLM")

_WRITTEN_BY_SRW = "SRW writes the conversation and the instructions itself"
_READ_BY_SRW = "SRW decides itself how it reads the answer"
_TOOLS = "the tools come from the expert"
_CONNECTION = (
    "addresses and keys belong to the provider or endpoint (Settings → Models → "
    "Providers); here everyone who may read a job's configuration would see them"
)

#: What SRW fills in itself. In a row it would break the call, or put a key
#: where keys are shown, so the row is refused.
FILLED_BY_SRW: Mapping[str, str] = {
    "model": "the row's own model id (or its served model id) is what is sent",
    "messages": _WRITTEN_BY_SRW,
    "input": _WRITTEN_BY_SRW,
    "instructions": _WRITTEN_BY_SRW,
    # Anthropic's name for the instructions.
    "system": _WRITTEN_BY_SRW,
    "stream": _READ_BY_SRW,
    "stream_options": _READ_BY_SRW,
    "tools": _TOOLS,
    "tool_choice": _TOOLS,
    "api_key": _CONNECTION,
    "api_base": _CONNECTION,
    "base_url": _CONNECTION,
}

#: Settings with a place of their own, under the names the providers give
#: them: allowed, with a warning. The value is the setting's code.
OWN_SETTING: Mapping[str, str] = {
    "temperature": "temperature",
    "top_p": "top_p",
    "max_tokens": "length",
    "max_completion_tokens": "length",
    "max_output_tokens": "length",
    "thinking": "thinking",
    "enable_thinking": "thinking",
    "reasoning": "thinking",
    "reasoning_effort": "thinking",
    "output_config": "thinking",
    "chat_template_kwargs": "thinking",
}

_SETTING_LABEL = {
    "temperature": "the temperature",
    "top_p": "top_p",
    "length": "the length of the answer",
    "thinking": "the thinking level",
}

#: Provider routes whose client does not send the fields: nobody has tried
#: them there yet, so a row with fields is refused by name when it is saved.
UNSUPPORTED_ROUTES: Mapping[str, str] = {
    "google": "Google",
    "groq": "Groq",
    "mistral": "Mistral",
    "codex": "the Codex lane",
}
SUBSCRIPTION_PROXY_ROUTE = "the subscription proxy"

#: Capabilities served by a chat request, the only kind that carries the fields.
CHAT_CAPABILITIES = ("chat", "auxiliary", "vision")


# ---------------------------------------------------------------------------
# Reading and carrying
# ---------------------------------------------------------------------------


def read_request_fields(value: Any) -> Optional[dict[str, Any]]:
    """``value`` as the fields it stands for, or ``None`` for none.

    Takes an object (a catalog row) and the JSON text the fields travel as
    (:func:`request_fields_wire`). Anything else raises ``ValueError``: fields
    that can't be read must never turn into a request without them, which
    would run at another price.
    """
    if value is None or value == "":
        return None
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError as exc:
            raise ValueError(f"The request fields are not JSON: {exc}") from exc
    if not isinstance(value, Mapping):
        raise ValueError(
            f"The request fields must be a JSON object, not {type(value).__name__}."
        )
    return dict(value) or None


def request_fields_from_params(params_json: Any) -> Optional[dict[str, Any]]:
    """The request fields of a catalog row's ``params_json``."""
    if not isinstance(params_json, Mapping):
        return None
    return read_request_fields(params_json.get(REQUEST_FIELDS_KEY))


def request_fields_wire(fields: Optional[Mapping[str, Any]]) -> Optional[str]:
    """The fields as one JSON text, the form they are delivered in.

    One value, not an object: configs are merged on their way to the agent,
    and merging the new model's object into the old one's would send both.
    """
    if not fields:
        return None
    return json.dumps(dict(fields), ensure_ascii=False, separators=(",", ":"))


def request_fields_from_env(
    prefix: str, env: Optional[Mapping[str, str]] = None
) -> Optional[dict[str, Any]]:
    """The fields dispatched for the flat-env slot ``prefix``."""
    source = os.environ if env is None else env
    return read_request_fields(source.get(f"{prefix}_{REQUEST_FIELDS_ENV_SUFFIX}"))


def with_request_fields(
    body: Optional[Mapping[str, Any]], fields: Optional[Mapping[str, Any]]
) -> dict[str, Any]:
    """``body`` with the row's fields on top.

    Whole top-level fields: the row's ``provider`` replaces an expert's
    ``provider``, it is not mixed with it, so what the admin wrote is what is
    sent.
    """
    return {**(body or {}), **(fields or {})}


# ---------------------------------------------------------------------------
# Checking a row
# ---------------------------------------------------------------------------


def _names_a_key(value: Any) -> bool:
    if isinstance(value, Mapping):
        return any(
            str(key).strip().lower() == "api_key" or _names_a_key(nested)
            for key, nested in value.items()
        )
    if isinstance(value, (list, tuple)):
        return any(_names_a_key(nested) for nested in value)
    return False


def request_fields_problem(value: Any) -> Optional[str]:
    """Why ``value`` can't be the request fields of a row, or ``None``."""
    if value is None:
        return None
    if not isinstance(value, Mapping):
        return (
            "The request fields must be a JSON object, for example "
            '{"service_tier": "ultrafast"}.'
        )
    reasons = []
    for name, field in value.items():
        if (reason := FILLED_BY_SRW.get(str(name).strip().lower())) is not None:
            reasons.append(f"'{name}' can't be a request field: {reason}")
        elif _names_a_key(field):
            reasons.append(f"'{name}' can't hold an api_key: {_CONNECTION}")
    return ". ".join(reasons) + "." if reasons else None


def request_fields_route_problem(
    provider: Optional[str],
    *,
    via_subscription_proxy: bool = False,
    capabilities: Iterable[str] = (),
) -> Optional[str]:
    """Why a row on this route can't carry request fields, or ``None``.

    ``provider`` is the client factory the row runs on (``ModelMeta.provider``).
    """
    route = (
        SUBSCRIPTION_PROXY_ROUTE
        if via_subscription_proxy
        else UNSUPPORTED_ROUTES.get((provider or "").strip().lower())
    )
    if route is not None:
        return (
            f"SRW does not send request fields over {route} yet. They work with "
            "OpenAI, Anthropic, OpenRouter, Cortecs and your own OpenAI- or "
            "Anthropic-compatible endpoints."
        )
    other = [cap for cap in capabilities if cap not in CHAT_CAPABILITIES]
    if other:
        return (
            "Request fields are sent with chat, auxiliary and vision calls only; "
            f"this model is also used for {', '.join(other)}. Give that use a row "
            "of its own without request fields."
        )
    return None


def request_fields_warnings(
    fields: Optional[Mapping[str, Any]], *, has_own_price: bool
) -> list[dict[str, str]]:
    """What an admin should know about a row that was accepted.

    Each entry has a ``code``, the ``field`` it is about ('' for the row) and
    an English ``message``.
    """
    if not fields:
        return []
    out = []
    for name in fields:
        setting = OWN_SETTING.get(str(name).strip().lower())
        if setting is not None:
            out.append(
                {
                    "code": f"overrides_{setting}",
                    "field": str(name),
                    "message": (
                        f"'{name}' sets {_SETTING_LABEL[setting]}, which has a "
                        "place of its own. The row wins: what an expert, a job "
                        "or a voice sets there has no effect with this model."
                    ),
                }
            )
    if not has_own_price:
        out.append(
            {
                "code": "no_price",
                "field": "",
                "message": (
                    "This model has request fields and no price of its own, so "
                    "its calls are shown without a price."
                ),
            }
        )
    return out


__all__ = [
    "CHAT_CAPABILITIES",
    "FILLED_BY_SRW",
    "OWN_SETTING",
    "REQUEST_FIELDS_ENV_PREFIXES",
    "REQUEST_FIELDS_ENV_SUFFIX",
    "REQUEST_FIELDS_KEY",
    "SUBSCRIPTION_PROXY_ROUTE",
    "UNSUPPORTED_ROUTES",
    "read_request_fields",
    "request_fields_from_env",
    "request_fields_from_params",
    "request_fields_problem",
    "request_fields_route_problem",
    "request_fields_warnings",
    "request_fields_wire",
    "with_request_fields",
]
