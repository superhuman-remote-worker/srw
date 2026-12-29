"""Model registry — single source of truth for model routing metadata.

Resolves a model ID to a ModelMeta (provider, family, base_url, api_key_ref,
etc.) from one DB-backed source: the admin-curated ``models`` catalog table,
queried through a callable installed by ``register_catalog_lookup`` at
orchestrator startup (``origin='catalog'``). Every model that can run is a
catalog row; users' own endpoints and endpoint models were retired.

Unknown IDs raise ``UnknownModelError``. Dispatch code consumes the
ModelMeta to decide which LLM factory to invoke and whether to inject a
``base_url`` / ``api_key`` into the job's ``config_override``.

The legacy YAML fallback (``config/models.yaml`` + ``LLM_BASE_URL``
env-var inheritance for self-hosted "Local" group models) was removed in
chunk 6 of the ``models_yaml_removal`` work. Self-hosted models are now
catalog rows pointing at an explicit ``llm_endpoints`` transport — the
previous "fall through to api.openai.com with `not-needed`" silent
failure mode is structurally impossible.
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Mapping, Optional

from shared.request_fields import (
    REQUEST_FIELDS_KEY,
    read_request_fields,
    request_fields_problem,
    request_fields_route_problem,
    request_fields_wire,
)
from shared.subscription_routing import (
    LEGACY_CODEX_PROXY_ENDPOINT_LABEL,
    RoutingMetadata,
    applies_codex_context_cap,
    factory_provider_for_protocol,
    is_subscription_endpoint,
    protocol_for_factory_provider,
    routing_from_params,
)

logger = logging.getLogger(__name__)


class UnknownModelError(LookupError):
    """Raised when a model ID is not found in any registry source."""

    def __init__(self, model_id: str) -> None:
        super().__init__(
            f"Unknown model '{model_id}'. Configure it via Settings → Models "
            f"(a catalog row anchored to a system API key or a system endpoint "
            f"registered under Settings → Models → Providers)."
        )
        self.model_id = model_id


@dataclass(frozen=True)
class ModelMeta:
    """Routing + display metadata for a single model."""

    model_id: str
    provider: str
    family: str
    display_name: str
    base_url: Optional[str] = None
    api_key_ref: Optional[str] = None
    context_window: Optional[int] = None
    # Per-model output cap (Admin → Models, stored in models.params_json). Seeded
    # into dispatch the same way context_window is, then it overrides the family
    # settings.max_output_tokens before _resolve_max_output_tokens clamps to the
    # context backstop. See knowledge-base/knowledge/features/reasoning_aware_max_output_tokens.md §5.2.
    max_output_tokens: Optional[int] = None
    # What the images of one request may add up to for this model (stored in
    # models.params_json like the output cap; 0 = no limit), seeded into the
    # dispatched ``llm`` block over the family's settings.
    max_request_image_bytes: Optional[int] = None
    max_request_images: Optional[int] = None
    reasoning_level: Optional[str] = None
    origin: str = "catalog"
    endpoint_id: Optional[str] = None
    capability: str = "chat"
    # Explicit routing metadata (knowledge-base/knowledge/features/subscription_proxy.md
    # §6). ``transport_kind`` marks the endpoint as the shared subscription
    # proxy independently of its label/hostname; ``client_protocol`` is the API
    # schema SRW sends; ``subscription_sources`` is the upstream credential
    # channel provenance (many-to-many — a pooled model can be served by more
    # than one connected account).
    transport_kind: Optional[str] = None
    client_protocol: Optional[str] = None
    subscription_sources: tuple[str, ...] = ()
    # The name sent to the provider when it differs from ``model_id`` (the
    # catalog id every reference stores). ``None`` sends ``model_id``. The
    # catalog guarantees ``model_id`` is this name plus a same-family suffix.
    served_model_id: Optional[str] = None
    # The row's own request fields (``params_json.request_fields``,
    # shared.request_fields) as the row stores them; ``request_fields_wire``
    # is what dispatch writes next to the model. Not part of the hash: it is
    # an object.
    request_fields: Optional[Any] = field(default=None, hash=False)
    embedding: Optional[dict[str, Any]] = field(default=None, hash=False)

    @property
    def request_fields_wire(self) -> Optional[str]:
        """The fields as the one text a config carries, ``None`` for none.

        Raises ``ValueError`` for a stored value that is no JSON object (a row
        written past the catalog's check): the model must not run without
        them, at another price.
        """
        return request_fields_wire(read_request_fields(self.request_fields))


_FACTORY_PROVIDERS = {
    "openai",
    "anthropic",
    "google",
    "groq",
    "openrouter",
    "mistral",
    "cortecs",
    "codex",
}


def _factory_provider(yaml_provider: Optional[str]) -> str:
    """Map a provider label to the LLM factory that serves it.

    Catalog rows use the same provider slugs as the legacy YAML (``local``
    for self-hosted OpenAI-compatible endpoints — those route through the
    openai factory because the wire protocol matches; the distinction only
    matters for UI filtering and access control, not for dispatch).
    """
    if yaml_provider is None or yaml_provider == "local":
        return "openai"
    if yaml_provider in _FACTORY_PROVIDERS:
        return yaml_provider
    return "openai"


# Pre-rename label of the seeded subscription-proxy row. Kept as a module
# constant because callers (and tests) still import it; the *authority* for
# "is this the subscription proxy" is now ``llm_endpoints.transport_kind``
# (see shared.subscription_routing). The proxy's Responses path surfaces model
# reasoning via ``reasoning.summary``, which lives in the codex factory
# (``_create_codex_llm``); the generic ``openai`` (Chat Completions) factory
# forces ``use_responses_api=False`` and never requests a reasoning summary, so
# a mis-resolved row silently loses gpt-5.x reasoning.
CODEX_PROXY_ENDPOINT_LABEL = LEGACY_CODEX_PROXY_ENDPOINT_LABEL


def _endpoint_factory_provider(
    base_url: Optional[str],
    label: Optional[str] = None,
    *,
    transport_kind: Optional[str] = None,
    routing: Optional[RoutingMetadata] = None,
) -> str:
    """Pick the agent-side LLM factory for an endpoint-backed row.

    Resolution order (knowledge-base/knowledge/features/subscription_proxy.md §6):

    1. **Explicit per-model client protocol.** ``openai-responses`` → the
       ``codex`` factory, ``openai-chat`` → the generic ``openai`` factory.
       This is the only rule that can express "Claude Code over Chat
       Completions on the same endpoint as Codex over Responses".
    2. **Subscription transport with no explicit protocol.** The pre-feature
       Codex install: every model on that endpoint went through the Responses
       factory, so keep doing that. The migration backfills rule 1 onto those
       rows, and this branch is the safety net for a row created before the
       backfill (or after a schema rollback).
    3. Anything else is an ordinary OpenAI-compatible endpoint.
    """
    protocol_factory = factory_provider_for_protocol(
        routing.client_protocol if routing else None
    )
    if protocol_factory:
        return protocol_factory
    if is_subscription_endpoint(
        transport_kind=transport_kind, label=label, base_url=base_url
    ):
        return "codex"
    return "openai"


# OpenAI's Codex product surface caps context far below the models' true API
# windows — a deliberate throughput/cost limit, not a capability. gpt-5.x report
# ~1M on the raw API, but the Codex/ChatGPT-OAuth backend the system codex proxy
# speaks rejects larger inputs with ``context_too_large``. Measured live against
# srw-codex-proxy 2026-07-10: 356,590 input -> 200, 380,364 input -> 400. We
# declare this as the working window so context compaction (threshold = 80% of
# it) keeps input under the wall instead of dead-ending every turn on an
# empty/400. Applies to any model resolved onto the ``codex`` factory, regardless
# of family or catalog window. Override via ``CODEX_CONTEXT_WINDOW_CAP`` (set 0 to
# disable the day OpenAI ships 1M-for-Codex — see openai/codex#19464).
CODEX_CONTEXT_WINDOW_CAP_DEFAULT = 400_000


def _codex_context_cap() -> int:
    """Effective context ceiling for codex-proxy-routed models (env-overridable).

    Read from ``CODEX_CONTEXT_WINDOW_CAP``; ``<= 0`` disables the clamp (fall back
    to the model's own window). A malformed value falls back to the default rather
    than 0, so a typo can't silently un-cap and re-wedge sessions.
    """
    try:
        return int(
            os.getenv("CODEX_CONTEXT_WINDOW_CAP", str(CODEX_CONTEXT_WINDOW_CAP_DEFAULT))
        )
    except (TypeError, ValueError):
        return CODEX_CONTEXT_WINDOW_CAP_DEFAULT


def _family_context_window(model_id: Optional[str]) -> Optional[int]:
    """The family matrix's declared true window for ``model_id`` (None if absent).

    Deferred import: ``loader`` imports ``family_of`` from this module, so the
    dependency can only run in this direction at call time. Any failure degrades
    to None — the caller then keeps the historical NULL->cap behaviour.
    """
    if not model_id:
        return None
    try:
        from shared.runtime.core.loader import resolve_model_settings

        window = resolve_model_settings(model_id).get("model_max_context_tokens")
        return int(window) if window else None
    except Exception as e:  # pragma: no cover - defensive
        logger.debug(f"Family window lookup failed for {model_id}: {e}")
        return None


def _cap_context_window(
    provider: str,
    context_window: Optional[int],
    model_id: Optional[str] = None,
    subscription_sources: tuple[str, ...] = (),
) -> Optional[int]:
    """Clamp a Codex-sourced model's working window to the Codex surface cap.

    The clamp belongs to *OpenAI's Codex/ChatGPT-OAuth backend*, not to the
    Responses API and not to the proxy as a whole. It therefore applies to a
    route whose ``subscription_sources`` include ``codex``, and to a route with
    unknown sources that still resolved onto the ``codex`` factory — the
    pre-feature Codex install, whose behaviour must not change on upgrade.
    A Grok Build / Kimi / Claude Code / Antigravity route with known sources
    keeps its own window even though it may share the same proxy endpoint (and,
    for Grok Build, the same Responses protocol). Everything else passes
    through untouched.

    Where it does apply the cap is a **ceiling, never a floor**: the effective
    window is the admin ``context_window`` when set, else the family matrix's
    declared true window, and whichever applies is then ``min``'d with the cap.
    Only when neither is known does the cap itself stand in. Keying on the
    resolved *route*, not the family, means gpt-5.x over the real API keeps its
    full window while the same model over the subscription proxy is capped.

    The family fallback matters for models whose true window is *below* the cap.
    ``gpt-5.3-codex-spark`` is a distilled 128K model: with a NULL catalog row the
    old ``NULL -> cap`` rule handed back 400K, and because that value is injected
    at dispatch into ``llm.model_max_context_tokens`` it is truthy, so
    ``loader._apply_settings_matrix`` never reached the matrix's correct 128000.
    The 80% compaction threshold landed at 320K, compaction never fired, and the
    job hard-400'd on ``context_too_large`` (job 9a99f433, 2026-07-23).
    """
    if not applies_codex_context_cap(provider, subscription_sources):
        return context_window
    cap = _codex_context_cap()
    if cap <= 0:
        return context_window
    effective = context_window or _family_context_window(model_id)
    return min(effective, cap) if effective else cap


# Dependency injection: the orchestrator registers the DB-backed lookup at
# startup so shared code stays import-free of orchestrator/database/. In
# contexts without a DB (agent process, tests), the hook stays None and
# resolve_model() raises UnknownModelError for every id.
CatalogLookup = Callable[..., Awaitable[Optional[dict[str, Any]]]]
_catalog_lookup: Optional[CatalogLookup] = None


def lookups_registered() -> bool:
    """Whether the catalog source is installed — i.e. whether
    :func:`resolve_model` can answer at all. ``False`` before orchestrator
    startup registers it (and in unit tests that never do): a caller judging
    a stored preference must not read "no source" as "unavailable"."""
    return _catalog_lookup is not None


def register_catalog_lookup(fn: Optional[CatalogLookup]) -> None:
    """Install (or clear) the DB-backed catalog lookup callable.

    The callable takes (model_id, capability='chat') and returns either None
    or a flattened row dict from the ``models`` table joined to its transport
    (system_api_keys or llm_endpoints). Wired to
    ``postgres_db.resolve_catalog_model`` at orchestrator startup.
    """
    global _catalog_lookup
    _catalog_lookup = fn


#: DeepSeek V4.1 Flash by any of its names, after an optional provider path:
#: deepseek-flash (DeepSeek's API), deepseek-v4.1-flash (OpenRouter, Hugging
#: Face) and the retired preview deepseek-v4-flash-vision-exp, which DeepSeek
#: routes to it. ``family_matcher`` and Cockpit's detectModelFamily match the
#: same names.
_DEEPSEEK_V4_1_FLASH = (
    r"(?:^|/)deepseek-(?:flash|v4\.1-flash|v4-flash-vision-exp)(?![\w.])"
)
# The four Gemini 4 text models; group 1 names the family. gemini-4-live and
# gemini-4-live-translate (Live API only) are not matched.
_GEMINI_4 = r"(?:^|/)gemini-4-(argon|carbon|neon|hydrogen)(?![\w.])"
# MiniMax-M4, minimax/minimax-m4 and dated or batch ids; not M4.x or m40.
_MINIMAX_M4 = r"minimax[-_]?m4(?![\w.])"


def family_of(model_id: str, default: str = "default") -> str:
    """Return the family string for a model ID.

    The DB-backed catalog row carries ``family`` explicitly; this helper
    is the sync prefix-pattern fallback used by call sites that don't have
    a row in hand (settings-matrix family lookup before resolution, log
    formatting, etc.).

    The heuristic strips common provider prefixes (``openrouter/``,
    ``groq/``, ``cortecs/``, ``codex/``, ``openai/``) and pattern-matches against the
    known family names. Deliberately minimal and explicit-loss: returns
    ``default`` on any miss rather than inventing new families.
    """
    # A non-string id is a miss, not an error: the matcher below uses
    # ``re.match``, and restore paths that swallow exceptions as non-fatal
    # would otherwise drop a session's messages over a family lookup.
    if not isinstance(model_id, str):
        return default
    name = model_id.lower()
    for prefix in ("openrouter/", "groq/", "cortecs/", "codex/"):
        if name.startswith(prefix):
            name = name[len(prefix) :]
            if "/" in name:
                name = name.split("/", 1)[1]
            break
    if name.startswith("openai/"):
        name = name[len("openai/") :]

    # Opus 5.5 before Opus 5, Opus 5 before the generic Opus rule: 5.x is the
    # only Opus that takes the full effort ladder (xhigh/max), and 5.5 moved
    # the default effort, so each carries its own matrix family. 5.5 takes the
    # hyphen form (Anthropic, CLIProxyAPI) and OpenRouter's dotted form; the
    # digit guard keeps a dated Opus 5 snapshot (claude-opus-5-2026...) on 5.
    # family_matcher.detect_family orders its rules the same way.
    if re.match(r"claude-opus-5[.-]5(?!\d)", name):
        return "claude-opus-5-5"
    if name.startswith("claude-opus-5"):
        return "claude-opus-5"
    if name.startswith("claude-opus"):
        return "claude-opus"
    # Sonnet 5 and 5.5 share one family: both take the full effort ladder,
    # which 4.x Sonnet does not.
    if name.startswith("claude-sonnet-5"):
        return "claude-sonnet-5"
    if name.startswith("claude-sonnet"):
        return "claude-sonnet"
    if name.startswith("claude-haiku"):
        return "claude-haiku"
    # Fable 5 and 5.1 share one family — same context, output cap, vision and
    # effort ladder; nothing this matrix carries differs between them.
    if name.startswith("claude-fable"):
        return "claude-fable"
    if "codex-spark" in name:
        return "codex-spark"
    if "codex" in name and name.startswith(("gpt-5", "gpt-6")):
        return "codex"
    # Sol 6.1 has dedicated prompts and medium default effort. Keep dated and
    # batch IDs, while rejecting near-matches such as gpt-6.1-solstice.
    if re.match(r"gpt-6\.1-sol(?:$|[-:])", name):
        return "gpt-6.1-sol"
    # 6.2 Astra and Sol share one family (identical model-page contract).
    # Only those two tiers: another 6.2 id stays on gpt-6 until it is read.
    if re.match(r"gpt-6\.2-(?:astra|sol)(?:$|[-:])", name):
        return "gpt-6.2"
    # 6.3 Astra has its own family (6.2's contract plus audio input). Only
    # that tier: another 6.3 id stays on gpt-6 until its page is read.
    if re.match(r"gpt-6\.3-astra(?:$|[-:])", name):
        return "gpt-6.3"
    # GPT-6 (Astra) — a single flagship row today, no tier suffixes. Must sit
    # below the codex checks (which now also cover a future gpt-6 codex
    # variant) so the two resolvers agree; family_matcher.detect_family orders
    # its rules the same way.
    if name.startswith("gpt-6"):
        return "gpt-6"
    if name.startswith("gpt-5.6"):
        return "gpt-5.6"
    if name.startswith("gpt-5"):
        return "gpt-5"
    if name.startswith("gpt-4o"):
        return "gpt-4o"
    if name.startswith(("o1", "o3", "o4")):
        return "o-series"
    # V4.1 Flash takes images; V4 Pro and the earlier V4 Flash checkpoints
    # are text-only. DeepSeek's API names it deepseek-flash, OpenRouter
    # deepseek-v4.1-flash. The legacy deepseek-v4-flash stays text-only: on
    # OpenRouter it is the April checkpoint, and an image sent to a text-only
    # model fails the request.
    if re.search(_DEEPSEEK_V4_1_FLASH, name):
        return "deepseek-v4.1-flash"
    if "deepseek" in name:
        return "deepseek"
    # GLM-5.4 takes images itself and keeps 5.3's ladder. The guard keeps a
    # later glm-5.40 off it.
    if re.search(r"glm-5\.4(?!\d)", name):
        return "glm-5.4"
    # Flash has vision; the flagship is text-only. Both have a narrower
    # reasoning ladder than older GLM models, so match before generic glm.
    if "glm-5.3-flash" in name:
        return "glm-5.3-flash"
    if "glm-5.3" in name:
        return "glm-5.3"
    if "glm" in name:
        return "glm"
    # Version-specific: older Muse releases must not inherit 1.3 capabilities.
    if re.search(r"(?:^|/)muse-spark-1\.3(?:$|[-:])", name):
        return "muse-spark-1.3"
    # K3 only: K2.x rows take a `thinking` toggle and no effort field, so they
    # stay on default. The guard rejects kimi-k30 / kimi-k3.5 but keeps
    # moonshotai/kimi-k3, kimi-k3:batch and Claude Code's kimi-k3[1m].
    if re.search(r"(?:^|/)kimi-k3(?![\w.])", name):
        return "kimi-k3"
    # Grok 4.7 only; older 4.x rows take other effort ladders and windows. The
    # guard rejects grok-4.70 / grok-4.7.1 but keeps x-ai/grok-4.7 and dated ids.
    if re.search(r"(?:^|/)grok-4\.7(?![\w.])", name):
        return "grok-4.7"
    if name.startswith(
        (
            "mistral",
            "codestral",
            "magistral",
            "ministral",
            "devstral",
            "pixtral",
            "voxtral",
        )
    ):
        # Mistral 3 family + specialists. Native api.mistral.ai serves bare ids
        # (mistral-large-latest, codestral-latest); the openrouter/ prefix is
        # stripped above. All share the `mistral` matrix family.
        return "mistral"
    # Qwen3.8-27B only (the API Max/Flash rows take another effort ladder).
    # The dot keeps the older Qwen3 8B (qwen3-8b) on the generic rule.
    if re.search(r"(?:^|/)qwen3\.8-27b(?![\w.])", name):
        return "qwen3.8-27b"
    # Max and Max Prime (and dated Max snapshots); not the open 2.4T-A95B.
    if re.search(r"(?:^|/)qwen3\.8-max(?![\w.])", name):
        return "qwen3.8-max"
    if "qwen" in name or "qwq" in name:
        return "qwen"
    if "llama" in name:
        return "llama"
    # Gemini 4 Argon, Carbon, Neon and Hydrogen (and their -cyber-permissive
    # variants) each have a family named after the model: Argon and Carbon
    # take low|medium|high, Neon and Hydrogen add xhigh and default to high.
    # 3.8 Flash takes the Argon ladder. Older Gemini rows and gemini-4-live
    # stay on `gemini`. The 3.8 guard leaves Flash-Lite, TTS, image and Live
    # ids on `gemini` and accepts google/, models/ and dated or preview
    # suffixes.
    gemini_4 = re.search(_GEMINI_4, name)
    if gemini_4:
        return f"gemini-4-{gemini_4.group(1)}"
    if re.search(
        r"(?:^|/)gemini-3\.8-flash(?![\w.])(?!-(?:lite|image|tts|live))", name
    ):
        return "gemini-3.8-flash"
    if name.startswith("gemini"):
        return "gemini"
    if name.startswith("gpt-oss"):
        return "gpt-oss"
    if "gemma" in name:
        return "gemma"
    if "minimax" in name:
        # M4 always thinks and takes an effort ladder; M3 takes a thinking
        # toggle. The guard keeps a later M4.x id off the M4 family until its
        # contract is read. M3.1 Flash still lands on minimax-m3.
        if re.search(_MINIMAX_M4, name):
            return "minimax-m4"
        # M3 (MSA architecture, 1M context, native multimodal) ships its own
        # prompt/settings family and must win over the generic minimax match.
        if "m3" in name:
            return "minimax-m3"
        return "minimax"

    return default


# Routing prefixes a catalog id may carry ahead of the provider's own name;
# the agent's LLM factories strip them before sending.
_ROUTING_PREFIXES = ("openrouter/", "groq/", "mistral/", "cortecs/", "codex/")


def _without_routing_prefix(model_id: str) -> str:
    for prefix in _ROUTING_PREFIXES:
        if model_id.lower().startswith(prefix):
            return model_id[len(prefix) :]
    return model_id


def with_endpoint(
    row: Mapping[str, Any], endpoint: Optional[Mapping[str, Any]]
) -> dict[str, Any]:
    """``row`` with the ``endpoint_*`` columns the catalog read joins to it."""
    joined = dict(row)
    if row.get("provider_kind") == "endpoint":
        endpoint = endpoint or {}
        joined.update(
            endpoint_id=row.get("provider_ref"),
            endpoint_base_url=endpoint.get("base_url"),
            endpoint_label=endpoint.get("label"),
            endpoint_transport_kind=endpoint.get("transport_kind"),
        )
    return joined


def request_fields_row_problem(
    row: Mapping[str, Any], endpoint: Optional[Mapping[str, Any]] = None
) -> Optional[str]:
    """Why a catalog row can't be saved with its request fields, or ``None``.

    Both writers ask here, Admin → Models and the Helm seed: what the fields
    name, and whether the client this row runs on sends them
    (``shared.request_fields``). ``endpoint`` is the row's endpoint, for a row
    that has one.
    """
    params = row.get("params_json")
    value = params.get(REQUEST_FIELDS_KEY) if isinstance(params, Mapping) else None
    if value is None or value == {}:
        return None
    problem = request_fields_problem(value)
    if problem is not None:
        return problem
    joined = with_endpoint(row, endpoint)
    return request_fields_route_problem(
        _catalog_row_to_meta(joined).provider,
        via_subscription_proxy=bool(joined.get("endpoint_id"))
        and is_subscription_endpoint(
            transport_kind=joined.get("endpoint_transport_kind"),
            label=joined.get("endpoint_label"),
            base_url=joined.get("endpoint_base_url"),
        ),
        capabilities=row.get("capabilities") or (),
    )


def served_model_problem(
    model_id: str, served_model_id: Optional[str]
) -> Optional[str]:
    """Why catalog id ``model_id`` may not send ``served_model_id`` upstream.

    Returns ``None`` when the pair is allowed (or there is no served name).
    The id must be the served name plus a ``-suffix`` and read as the same
    family: the agent decides API behaviour from ``llm.model`` (``family_of``,
    the reasoning-summary and o-series prefix checks, tiktoken's encoding
    lookup), so an id that keeps the served name as its prefix makes every one
    of them answer as it would for the served name itself.
    """
    if not served_model_id:
        return None
    bare_id = _without_routing_prefix(model_id)
    bare_served = _without_routing_prefix(served_model_id)
    if bare_id == bare_served:
        return None
    if not bare_id.startswith(f"{bare_served}-"):
        return (
            f"model id {model_id!r} must be the served model id "
            f"{served_model_id!r} plus a suffix, e.g. {served_model_id}-api"
        )
    id_family = family_of(model_id)
    served_family = family_of(served_model_id)
    if id_family != served_family:
        return (
            f"model id {model_id!r} reads as family {id_family!r} but "
            f"{served_model_id!r} is {served_family!r}; pick a suffix that "
            f"keeps the family, e.g. {served_model_id}-api"
        )
    return None


def _params_max_output_tokens(row: dict[str, Any]) -> Optional[int]:
    """Per-model output cap from a catalog row's ``params_json`` (Admin → Models).

    Seeded into dispatch alongside ``context_window`` so it overrides the family
    ``settings.max_output_tokens`` (then clamped to the context backstop by
    ``_resolve_max_output_tokens``). Returns None for a missing, non-int, or
    non-positive value (→ fall back to the family value). Catalog rows arrive with
    ``params_json`` already parsed (``postgres._row_to_model``); an endpoint-hook
    row that left it a raw JSON string is treated as 'no override', not parsed here.
    """
    pj = row.get("params_json")
    if not isinstance(pj, dict):
        return None
    try:
        ival = int(pj.get("max_output_tokens"))
    except (TypeError, ValueError):
        return None
    return ival if ival > 0 else None


def _params_image_limit(row: dict[str, Any], key: str) -> Optional[int]:
    """An image limit from a catalog row's ``params_json``; ``0`` = no limit.

    None for a missing or malformed value (→ the family's value applies).
    """
    pj = row.get("params_json")
    value = pj.get(key) if isinstance(pj, dict) else None
    if isinstance(value, bool):
        return None
    try:
        limit = int(value)
    except (TypeError, ValueError):
        return None
    return limit if limit >= 0 else None


def _params_request_fields(row: dict[str, Any]) -> Optional[Any]:
    """The row's request fields as stored; ``None`` when it has none."""
    pj = row.get("params_json")
    return (pj.get(REQUEST_FIELDS_KEY) or None) if isinstance(pj, dict) else None


def _catalog_row_to_meta(row: dict[str, Any]) -> ModelMeta:
    """Build a ModelMeta from a ``models`` catalog row joined to its transport.

    Two shapes:
    - ``provider_kind='endpoint'`` — inherits ``base_url`` + ``api_key``
      from the joined ``llm_endpoints`` row, and its routing metadata from
      the row's own ``params_json`` plus the endpoint's ``transport_kind``.
    - ``provider_kind='system'`` — sets ``api_key_ref`` to the provider
      slug so the dispatcher resolves the key via ``system_api_keys``;
      ``base_url`` stays None so the factory uses its hardcoded default.
      Never a subscription route, so it carries no routing metadata.
    """
    provider_kind = row["provider_kind"]
    provider_ref = row["provider_ref"]
    capability = row.get("capability") or "chat"
    params = row.get("params_json")
    embedding = params.get("embedding") if isinstance(params, dict) else None
    if provider_kind == "endpoint":
        routing = routing_from_params(row.get("params_json"))
        transport_kind = row.get("endpoint_transport_kind")
        provider = _endpoint_factory_provider(
            row.get("endpoint_base_url"),
            row.get("endpoint_label"),
            transport_kind=transport_kind,
            routing=routing,
        )
        return ModelMeta(
            model_id=row["model_id"],
            provider=provider,
            family=row.get("family") or "default",
            display_name=row.get("display_label") or row["model_id"],
            base_url=row.get("endpoint_base_url"),
            api_key_ref=None,
            context_window=_cap_context_window(
                provider,
                row.get("context_window"),
                row["model_id"],
                routing.subscription_sources,
            ),
            max_output_tokens=_params_max_output_tokens(row),
            max_request_image_bytes=_params_image_limit(row, "max_request_image_bytes"),
            max_request_images=_params_image_limit(row, "max_request_images"),
            reasoning_level=row.get("reasoning_level"),
            origin="catalog",
            endpoint_id=str(row["endpoint_id"]) if row.get("endpoint_id") else None,
            capability=capability,
            transport_kind=transport_kind,
            client_protocol=routing.client_protocol
            or protocol_for_factory_provider(provider),
            subscription_sources=routing.subscription_sources,
            served_model_id=row.get("served_model_id") or None,
            request_fields=_params_request_fields(row),
            embedding=embedding,
        )
    provider = _factory_provider(provider_ref)
    return ModelMeta(
        model_id=row["model_id"],
        provider=provider,
        family=row.get("family") or "default",
        display_name=row.get("display_label") or row["model_id"],
        base_url=None,
        api_key_ref=provider_ref,
        context_window=_cap_context_window(
            provider, row.get("context_window"), row["model_id"]
        ),
        max_output_tokens=_params_max_output_tokens(row),
        max_request_image_bytes=_params_image_limit(row, "max_request_image_bytes"),
        max_request_images=_params_image_limit(row, "max_request_images"),
        reasoning_level=row.get("reasoning_level"),
        origin="catalog",
        capability=capability,
        served_model_id=row.get("served_model_id") or None,
        request_fields=_params_request_fields(row),
        embedding=embedding,
    )


#: Client protocol implied by a model's factory provider when the model
#: carries no explicit ``client_protocol`` (provider-anchored rows).
_PROVIDER_CLIENT_PROTOCOL = {
    "anthropic": "anthropic-messages",
    "codex": "openai-responses",
    "openai": "openai-chat",
    "openrouter": "openai-chat",
    "cortecs": "openai-chat",
    "local": "openai-chat",
}


def effective_client_protocol(meta: ModelMeta) -> str:
    """The API shape ``meta`` is called with: explicit, else provider-implied."""
    return (
        meta.client_protocol
        or _PROVIDER_CLIENT_PROTOCOL.get(meta.provider)
        or f"{meta.provider}-native"
    )


async def resolve_model(
    model_id: str,
    capability: str = "chat",
) -> ModelMeta:
    """Resolve a model ID to its routing metadata.

    The DB-backed catalog (``models`` table) holds admin-curated offerings
    anchored to a transport (a system API key or a system endpoint). The
    row's transport is joined inline, so the returned ModelMeta carries
    either ``base_url`` (endpoint) or ``api_key_ref`` (system provider). A
    miss raises UnknownModelError.

    Args:
        model_id: Model identifier (e.g., "claude-opus-4-6",
            "RedHatAI/gemma-4-31B-it-FP8-Dynamic").
        capability: Which capability slot to resolve ('chat', 'vision',
            'embedding', 'auxiliary', 'whisper'). Defaults to 'chat' so
            existing callers resolving chat-completion models keep working
            unchanged; non-chat resolvers pass explicitly.

    Returns:
        ModelMeta with provider/family/routing fields populated.

    Raises:
        UnknownModelError: Model ID not found in any source.
    """
    if _catalog_lookup is not None:
        row = await _catalog_lookup(model_id, capability=capability)
        if row is not None:
            return _catalog_row_to_meta(row)

    raise UnknownModelError(model_id)
