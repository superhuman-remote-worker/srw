"""Per-request credential and model-slot resolution for dispatch.

Extracted verbatim from ``orchestrator.main`` (R1.B05 lane C, census groups
``R_CREDENTIALS`` and ``R_PROVIDER``). This module owns *policy over* the
existing credential authorities, never a second copy of them:

* The deployment's provider keys arrive from
  ``store.resolve_system_api_keys`` (Admin → Providers); users and projects
  hold no provider keys.
* ``services/capability_credentials.py`` remains the resolver for
  capability-scoped rows (search / fetch / tts / transcribe);
  :func:`inject_search_credentials` selects and shapes what it returns and
  resolves it through a *function-local* import so a test patching
  ``orchestrator.services.capability_credentials.resolve_capability_credentials``
  is still reached.
* ``shared.runtime.core.model_registry.resolve_model`` remains the catalog
  resolver; it arrives as an injected callable rather than a module-level
  import so the application's late binding (and the suites that monkeypatch
  ``orchestrator.main._resolve_model``) still steer every call site here.

Three properties this module exists to keep, stated so they stay testable:

1. **A credential reaches only the section it was resolved for.** Nothing here
   writes a key into a response body, and every log statement names a model, a
   provider, a capability, an endpoint id or a failure kind — never a key, a
   token or a resolved transport secret.
2. **Resolution precedence.** A caller-pinned value wins (every provider-key
   write is ``setdefault``); an endpoint row is authoritative for its own
   transport and deliberately replaces a stale persisted one; the resolved key
   map is the last resort. Selection order for a *model* is: the section's own
   pin, then the user setting (for a capability the account page has a control
   for), then the system capability default.
3. **No model is routed by its name.** A model slot the registry cannot
   resolve gets no route and is reported (``inject_model_credentials`` returns
   the reason; the injectors raise ``ModelUnavailable``) — see
   ``knowledge-base/knowledge/features/unavailable_model_handling.md``.
   :func:`provider_of_model` is left only for the env-key capabilities
   (vision / whisper / tts / embedding / rerank) and
   :func:`dispatch_llm_provider_fallback` only for a job that names no model.

Collaborators that the application rebinds during ``lifespan`` (the store, the
logger) arrive through :class:`DispatchCredentialDependencies`, built per
invocation by a main factory — never captured at import (R1.B05 §P1).
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

from orchestrator.security.config_redaction import strip_in_flight_only_keys
from orchestrator.services.model_availability import (
    REASON_NOT_ALLOWED,
    EndpointPinUnreadable,
    ModelUnavailable,
    UnavailableModel,
    endpoint_key_unreadable,
    is_helper_slot,
    keeps_explicit_transport,
    model_slots,
    stale_account_model_reason,
    unresolved_model_reason,
)
from shared.runtime.core import model_registry
from shared.runtime.core.loader import (
    INHERIT_MODEL,
    ROSTER_INHERIT_MARKER,
    canonical_config_name,
)
from shared.runtime.core.model_registry import (
    UnknownModelError,
    effective_client_protocol,
)
from shared.runtime.core.transport_resolution import (
    CITATION_PROVIDER_ENV_KEY,
    NO_KEY_SENTINEL,
    env_endpoint_names,
    provider_base_url,
    same_endpoint,
)
from shared.request_fields import (
    REQUEST_FIELDS_ENV_PREFIXES,
    REQUEST_FIELDS_ENV_SUFFIX,
)
from shared.subscription_routing import subscription_request_headers
from shared.tls_pinning import (
    TLS_PINNED_CERT_SUFFIX,
    UNREADABLE_PIN,
    pin_applies,
    read_stored_pin,
)


@dataclass(frozen=True)
class DispatchCredentialDependencies:
    """Collaborators for one credential-injection call, resolved per invocation.

    ``store`` is the application ``PostgresDB`` (``get_user_llm_endpoint``,
    ``resolve_system_api_keys``, ``resolve_default_for_capability``).
    ``resolve_model`` is ``shared.runtime.core.model_registry.resolve_model`` as
    the application currently binds it — injected rather than imported so a
    late rebind or a monkeypatch on the application module still steers this
    module.
    """

    store: Any
    logger: Any
    resolve_model: Callable[..., Awaitable[Any]]
    # ``(user_id, project_ids) -> grants | None`` for restricted models
    # (``services.model_grants.resolve_model_grants``; ``None`` = admin). The
    # application binds it; a bundle without it checks nothing.
    resolve_model_grants: Callable[..., Awaitable[Any]] | None = None


#: The transport keys a model section carries next to its model: cleared with
#: the model when the default order replaces or drops a helper slot.
_SECTION_ROUTE_KEYS = (
    "model",
    "provider",
    "base_url",
    "api_key",
    "served_model",
    "request_fields",
    "client_protocol",
    "extra_headers",
    "tls_pinned_cert",
)


#: ``(slot prefix, endpoint id)`` of the unreadable keys this process already
#: reported. One broken key is one ERROR, not one per dispatch of every job.
_reported_unreadable_keys: set[tuple[str, str]] = set()


def clear_section_route(section: dict[str, Any]) -> None:
    """Drop a model section's model and everything routed for it."""
    for key in _SECTION_ROUTE_KEYS:
        section.pop(key, None)


def clear_env_route(env_keys: dict[str, Any], prefix: str) -> None:
    """Drop a flat-env helper's model and everything routed for it."""
    for suffix in (
        "MODEL",
        "SERVED_MODEL",
        "RECIPE",
        "DIMENSIONS",
        REQUEST_FIELDS_ENV_SUFFIX,
        "API_KEY",
        TLS_PINNED_CERT_SUFFIX,
    ):
        env_keys.pop(f"{prefix}_{suffix}", None)
    for name in env_endpoint_names(prefix):
        env_keys.pop(name, None)


# ---------------------------------------------------------------------------
# Pure helpers — no application dependency, so main imports them directly (§P4)
# ---------------------------------------------------------------------------


def provider_of_model(model: str) -> str | None:
    """Sync prefix-based provider heuristic for legacy dispatch paths.

    Catalog rows carry ``provider_ref`` explicitly; this helper exists for
    the small set of code paths that don't have a row in hand and only
    need the factory name (aux-model key injection, vision-model key
    lookup, dispatcher provider-key inference). Returns None on any miss
    so callers fall through to their config_name / env-var heuristics.

    The legacy ``resolve_builtin`` lookup that this replaced was the entry
    point for the YAML fallback path — removed in chunk 6 of the
    models_yaml_removal work.
    """
    if not model:
        return None
    name = model.lower()
    for prefix in ("openrouter/", "groq/", "cortecs/"):
        if name.startswith(prefix):
            return prefix.rstrip("/")
    if name.startswith("codex/"):
        return "codex"
    if name.startswith("openai/"):
        return "openai"
    if name.startswith(("claude-",)):
        return "anthropic"
    if name.startswith("gemini-") or name.startswith("gemma-"):
        return "google"
    if name.startswith(("gpt-", "o1", "o3", "o4", "text-embedding-")):
        return "openai"
    return None


def endpoint_tls_pin_wire(endpoint_row: Mapping[str, Any]) -> str | None:
    """The endpoint row's pinned certificate as it travels next to the row's
    base URL (``TlsPin.wire``: base64 DER on one line), or ``None``.

    ``None`` when the row has no pin, and when its base URL is not
    ``https://``: a pin applies only to TLS, and an admin may edit a pinned
    endpoint's URL to ``http://`` (an edit keeps the pin, decision 4). A stored
    pin that can't be read raises ``ValueError``: it is never treated as no
    pin. "Can't be read" is :func:`shared.tls_pinning.read_stored_pin`'s, the
    same reading the Test probe uses (``services/endpoint_tls.py``).
    """
    if not pin_applies(endpoint_row.get("base_url")):
        return None
    pin = read_stored_pin(
        endpoint_row.get("tls_pin_cert"), endpoint_row.get("tls_pin_sha256")
    )
    return pin.wire if pin is not None else None


def refused_endpoint_pin(endpoint_row: Mapping[str, Any] | None) -> str | None:
    """The pin slot of a slot whose endpoint row is refused.

    A refused row writes no base URL or key, but one may survive in a stored
    config (redaction keeps base URLs), so the pin slot still carries the
    row's pin (:func:`endpoint_tls_pin_wire`), or ``tls_pinning.UNREADABLE_PIN``
    for a pin that can't be read, which the agent refuses. ``None`` when the
    row has no pin that applies.
    """
    if not endpoint_row:
        return None
    try:
        return endpoint_tls_pin_wire(endpoint_row)
    except ValueError:
        return UNREADABLE_PIN


async def kept_url_pin(store: Any, url: str | None) -> str | None:
    """The pin a base URL no endpoint row resolved in this dispatch keeps.

    Such a URL (left in a stored block by an earlier resolution, or a
    caller's) is still a pinned endpoint's when a system endpoint on its
    origin stores a pin: it never goes out without that pin, or
    ``tls_pinning.UNREADABLE_PIN`` for one that can't be read. ``None``
    otherwise, and for a URL a pin can't apply to. Pins are stored on system
    endpoints only.
    """
    if not pin_applies(url):
        return None
    for row in await store.list_system_llm_endpoints():
        if not (row.get("tls_pin_sha256") or row.get("tls_pin_cert")):
            continue
        if same_endpoint(row.get("base_url"), url):
            pin = refused_endpoint_pin(row)
            if pin:
                return pin
    return None


def nested_model_slots(
    config_override: dict[str, Any],
) -> list[tuple[str, dict[str, Any], str]]:
    """``(label, section, capability)`` for every NESTED model slot of a
    config_override-shaped dict — the slots the top-level ``llm`` /
    ``auxiliary`` branches of the two credential injectors never look at.

    Since U1 those are ``llm.summarization``, the roster-wide
    ``subagents.llm`` and every roster entry's ``llm`` (+ its own
    ``summarization``); ``llm.strategic`` / ``llm.tactical`` stay for the
    no-blob fallback path, where a pre-U1 job override still carries them and
    the agent lifts model + transport together at its own seam (u1_plan D.5).
    Shared by ``_inject_dispatch_credentials`` (jobs) and
    :func:`inject_thread_dispatch_credentials` (sessions) so the two cannot
    drift; the walk itself is ``model_availability.model_slots``, which the
    delivery checks use too. Only mappings are returned; the callers skip a
    slot with no model and the ``inherit`` sentinel.
    """
    return [
        (slot.label, slot.section, slot.capability)
        for slot in model_slots(config_override)
        if slot.label not in ("llm", "auxiliary")
    ]


def dispatch_llm_provider_fallback(
    job: dict, config_override: dict | None
) -> str | None:
    """Legacy dispatcher provider detection, used only when the model ID
    can't be resolved through the registry.

    Mirrors the pre-registry behavior: explicit ``llm.provider`` wins,
    then the known built-in model catalog, then a config-name heuristic
    (only ``anthropic`` today), finally ``openai``.
    """
    if config_override:
        llm = config_override.get("llm", {})
        if llm.get("provider"):
            return llm["provider"].lower()
        model = llm.get("model")
        if model:
            prov = provider_of_model(model)
            if prov is not None:
                return prov

    config_name = canonical_config_name(job.get("config_name") or "worker_base")
    if config_name and "anthropic" in config_name.lower():
        return "anthropic"
    return "openai"


# ---------------------------------------------------------------------------
# Registry seeding
# ---------------------------------------------------------------------------


async def seed_registry_model_overrides(
    request_override: dict[str, Any] | None,
    *,
    user_id: str | None,
    dependencies: DispatchCredentialDependencies,
) -> dict[str, Any] | None:
    """Seed per-model registry values into the request override BEFORE
    ``resolve_config`` bakes the settings matrix.

    The blob dispatch path freezes ``limits`` (``model_max_context_tokens`` and
    its derived ``context_threshold_tokens`` = ``0.80 × base``) at resolve time,
    and the agent never re-derives them: ``load_config_from_resolved`` ->
    ``load_agent_config_from_dict`` parses the frozen blob without re-running
    ``_apply_settings_matrix``. So an admin's per-model ``context_window``
    (Admin -> Models) must land in ``llm.model_max_context_tokens`` *before*
    ``_apply_settings_matrix`` runs (``config_resolver.resolve_config``), or the
    family default wins and the cap is silently ignored. See
    ``knowledge-base/knowledge/issues/per_model_context_window_override_shadowed_in_blob_dispatch.md``.

    ``resolve_config`` is pure/synchronous (no DB), so the registry lookup
    happens here and rides the existing ``request_override`` layer: its llm keys
    enter ``explicit_llm_keys`` (the matrix won't clobber them) and deep-merge
    into ``data["llm"]`` (becoming the limits-derivation base).

    ``setdefault`` semantics: an explicit caller pin still wins; the family
    default — absent from the bare override pre-resolve — loses. Returns a copy
    with a fresh ``llm`` subdict; the input (the job's persisted
    ``config_override``) is never mutated. The legacy path does not call
    ``resolve_config`` and is unaffected — its ``_inject_dispatch_credentials``
    / :func:`inject_model_credentials` setdefault stays the injection mechanism
    there (and becomes a harmless no-op on the blob path once the value is
    baked). Carries the future per-model ``max_output_tokens`` the same way
    (``[[reasoning_aware_max_output_tokens]]``).
    """
    model_id = ((request_override or {}).get("llm") or {}).get("model")
    if not model_id:
        return request_override
    try:
        meta = await dependencies.resolve_model(model_id)
    except UnknownModelError:
        return request_override
    limits = _model_limits(meta)
    if not limits:
        return request_override  # nothing per-model to seed
    co = dict(request_override or {})
    llm = dict(co.get("llm") or {})
    for key, value in limits.items():
        llm.setdefault(key, value)
    co["llm"] = llm
    return co


def _model_limits(meta: Any) -> dict[str, int]:
    """The ``llm`` keys a catalog row's own limits set (truthy rejects None/0).

    As explicit keys they keep the settings matrix from baking the family's
    values; ``_resolve_max_output_tokens`` then clamps the output cap to the
    context backstop.
    """
    limits: dict[str, int] = {}
    if meta and meta.context_window:
        limits["model_max_context_tokens"] = meta.context_window
    if meta and meta.max_output_tokens:
        limits["max_output_tokens"] = meta.max_output_tokens
    limits.update(catalog_image_limits(meta))
    return limits


def catalog_image_limits(meta: Any) -> dict[str, int]:
    """What a catalog row lets the images of one request add up to (0 = no limit)."""
    return {
        key: value
        for key in ("max_request_image_bytes", "max_request_images")
        if isinstance(value := getattr(meta, key, None), int)
    }


async def catalog_model_limits(
    *layers: dict[str, Any] | None, expert_row: dict[str, Any] | None = None
) -> dict[str, dict[str, int]]:
    """``{model_id: limits}`` for every chat model the lower config layers name.

    The counterpart of :func:`seed_registry_model_overrides` for a run whose
    request names no model: the account default, the project link or the Expert
    does. Only ``resolve_config`` knows which layer wins and it reads no
    database, so it gets the limits of every candidate (``model_limits``) and
    applies those of the model it settles on.
    """
    candidates = list(layers)
    if expert_row:
        config = expert_row.get("config")
        candidates.append(json.loads(config) if isinstance(config, str) else config)
        candidates.extend(expert_row.get("harness_config_layers") or [])
    out: dict[str, dict[str, int]] = {}
    for slot in (slot for layer in candidates for slot in model_slots(layer)):
        model_id = slot.section.get("model")
        if slot.label not in ("llm", "llm.strategic", "llm.tactical") or not model_id:
            continue
        try:
            limits = _model_limits(await model_registry.resolve_model(model_id))
        except UnknownModelError:
            continue
        if limits:
            out[model_id] = limits
    return out


# ---------------------------------------------------------------------------
# Credential injection
# ---------------------------------------------------------------------------


async def inject_model_credentials(
    *,
    section: dict,
    model_id: str,
    user_id: str | None,
    resolved_keys: dict[str, str] | None,
    capability: str = "chat",
    allow_explicit_transport: bool = True,
    dependencies: DispatchCredentialDependencies,
) -> str | None:
    """Populate a config-override section with the right base_url + api_key
    for a given model ID. Returns ``None`` when the model is routed, else why
    it cannot run (``model_availability.REASON_*``) — the section is then left
    untouched and the caller reports it.

    For endpoint-backed catalog rows (an ``endpoint_id`` on the meta): looks
    up the endpoint row and inlines its ``base_url`` + ``api_key``. Endpoints
    are helm-seeded or managed via Admin → Providers (``llm_endpoints``). A row whose
    stored key did not decrypt is refused with
    ``model_availability.EndpointKeyUnreadable`` (and an ERROR) rather than
    sent keyless; a row registered without a key (``api_key_stored`` false)
    gets its ``base_url`` alone, as before. The row's pinned TLS certificate
    travels next to its ``base_url`` as ``tls_pinned_cert``
    (:func:`endpoint_tls_pin_wire`); one that can't be read refuses the slot
    with ``model_availability.EndpointPinUnreadable``. A refused row writes no
    base URL or key, but its pin slot still carries the row's pin, or
    ``tls_pinning.UNREADABLE_PIN`` (:func:`refused_endpoint_pin`), as the flat
    env does: a base URL kept in a stored section never goes out without its
    pin. Every other path that resolves the model writes
    ``tls_pinned_cert: None``; a model the registry can't resolve is refused
    before that and leaves the section untouched.

    For system-anchored catalog rows: injects the row's provider key from
    ``resolved_keys`` (the deployment's keys, ``resolve_system_api_keys``).

    A model the registry cannot resolve is never routed by guessing a provider
    from its name (unavailable_model_handling.md D1). The one exception is a
    route the section itself names — an explicit ``provider`` or ``base_url``
    for a model the registry does not know; a disabled catalog model is
    refused even then (``keeps_explicit_transport``).

    Endpoint-backed models use the endpoint row as the transport authority. That
    intentionally replaces stale persisted transports when a session or paused
    job is rehydrated.
    """
    meta = None
    try:
        meta = await dependencies.resolve_model(model_id, capability=capability)
    except UnknownModelError:
        meta = None

    if meta is None:
        reason = await unresolved_model_reason(dependencies.store, model_id)
        # The explicit-route exception is an admin's only (owner D8): a
        # non-admin's model that is no catalog row is refused even when the
        # section names a provider or base_url, which would otherwise run it
        # on the deployment's key (allow_explicit_transport=False).
        if not (allow_explicit_transport and keeps_explicit_transport(section, reason)):
            dependencies.logger.warning(
                "Dispatch: %s model %r cannot run (%s); no route injected.",
                capability,
                model_id,
                reason,
            )
            return reason

    transport_complete = "base_url" in section and "api_key" in section

    # Per-model context window (chat capability only — auxiliary/vision sections
    # carry their own windows and aren't derived this way). Set before the
    # endpoint/provider branches so it also reaches endpoint-backed (self-hosted)
    # models. setdefault keeps a caller-pinned value; truthy guard skips None/0.
    if capability == "chat" and meta is not None and meta.context_window:
        section.setdefault("model_max_context_tokens", meta.context_window)
    # Per-model output cap (chat slot — strategic/tactical reasoning models are
    # where output truncation bites); overrides the family value, ctx-clamped.
    if capability == "chat" and meta is not None and meta.max_output_tokens:
        section.setdefault("max_output_tokens", meta.max_output_tokens)
    if capability == "chat":
        for key, value in catalog_image_limits(meta).items():
            section.setdefault(key, value)

    # Inject the agent-side factory name so the section always routes to the
    # correct LLM factory — e.g. an OpenRouter row → _create_openrouter_llm
    # (openrouter.ai), not the OpenAI default at api.openai.com. meta.provider
    # already holds the factory name ("openai" for endpoint-backed rows).
    # This must happen for endpoint rows too: a session hot-swap deep-merges
    # the enriched override into the existing config, so leaving `provider`
    # unset keeps the PREVIOUS model's factory (e.g. minimax via openrouter →
    # gpt-5.5 endpoint row kept routing through _create_openrouter_llm).
    if meta is not None and meta.provider:
        section["provider"] = meta.provider

    # Transport headers the resolved route needs. Only the subscription proxy
    # uses this today: below v7.3.x its Claude executor decides thinking
    # visibility from the inbound Anthropic-Beta header, so a Claude-Code-served
    # model without it returns empty thinking blocks (billed, unreadable). Written on every
    # injection — including as `{}` — for the same reason `provider` is: a
    # session hot-swap deep-merges this section over the previous model's, and
    # a header left behind would describe the model that is no longer running.
    # Caller-pinned values still win.
    if meta is not None:
        _route_headers = subscription_request_headers(
            transport_kind=meta.transport_kind,
            subscription_sources=meta.subscription_sources,
        )
        _route_headers.update(section.get("extra_headers") or {})
        # `None`, not `{}`, when nothing applies: the agent-side deep_merge
        # treats None as "clear this field", so a swap away from a Claude
        # account actually drops the header instead of inheriting it. Same
        # sentinel the provider/base_url/api_key swap path uses.
        section["extra_headers"] = _route_headers or None

    # The name the provider is sent when the catalog row's differs from the
    # id. Always the catalog's, never a caller's: usage is priced under the
    # id, so a caller-chosen name could run one model at another row's rate.
    # `None` clears it on a session hot swap, like `extra_headers` above.
    section["served_model"] = meta.served_model_id if meta is not None else None
    # The row's own request fields, under the same rule: they decide the price
    # of a call, so they are the catalog's, never a caller's, and `None` clears
    # them on a swap. One text, never merged with the previous model's.
    section["request_fields"] = meta.request_fields_wire if meta is not None else None
    # The API shape the model is called with; `None` clears it on a swap.
    section["client_protocol"] = (
        effective_client_protocol(meta) if meta is not None else None
    )
    # The endpoint's pinned TLS certificate. Only the endpoint branch below
    # writes one, next to the row's base_url; `None` clears a previous model's
    # pin on a session hot swap, like `served_model` above. Never a caller's.
    section["tls_pinned_cert"] = None

    if transport_complete and not (meta is not None and meta.endpoint_id):
        return None

    if meta is not None and meta.endpoint_id:
        endpoint_row = await dependencies.store.get_user_llm_endpoint(meta.endpoint_id)
        unreadable = endpoint_key_unreadable(endpoint_row, meta.endpoint_id)
        if unreadable is not None:
            # A key is stored but did not decrypt. Sent without it, the base
            # URL earns a 401 that names nothing; refuse instead, naming the
            # endpoint. An endpoint registered without a key (no ciphertext)
            # is not this case and runs keyless below.
            dependencies.logger.error(
                "Dispatch: %s model %r refused: endpoint %r (%s) has a stored "
                "API key that did not decrypt; re-add the key in Settings → Models.",
                capability,
                model_id,
                unreadable.endpoint,
                meta.endpoint_id,
            )
            # A base URL kept in a stored section keeps the row's pin.
            section["tls_pinned_cert"] = refused_endpoint_pin(endpoint_row)
            return unreadable
        if endpoint_row:
            try:
                pin_wire = endpoint_tls_pin_wire(endpoint_row)
            except ValueError as exc:
                # Sent without its pin, the base URL would be verified against
                # the CA list instead: a pin that can't be read is never
                # treated as no pin. Refuse, naming the endpoint; a base URL
                # kept in a stored section gets the marker the agent refuses.
                section["tls_pinned_cert"] = UNREADABLE_PIN
                dependencies.logger.error(
                    "Dispatch: %s model %r refused: endpoint %r (%s) has a "
                    "pinned TLS certificate that can't be read (%s); trust its "
                    "certificate again or remove the pin in Settings → Models.",
                    capability,
                    model_id,
                    endpoint_row.get("label"),
                    meta.endpoint_id,
                    exc,
                )
                return EndpointPinUnreadable(
                    endpoint_row.get("label") or meta.endpoint_id
                )
            if endpoint_row.get("base_url"):
                section["base_url"] = endpoint_row["base_url"]
                section["tls_pinned_cert"] = pin_wire
            if endpoint_row.get("api_key"):
                section["api_key"] = endpoint_row["api_key"]
        return None

    # The provider whose stored key this section may carry: the catalog row's,
    # or — for an unresolved model with an explicit route — the provider the
    # section names itself. Never one inferred from the model name.
    provider = meta.api_key_ref if meta is not None else section.get("provider")
    # A provider-key row carries no endpoint of its own: the resolved key
    # belongs to the provider's canonical endpoint, not to a ``base_url`` the
    # caller pinned in this section. Withhold the stored key when a caller
    # base_url is present so a system/project/user credential is never sent to
    # a caller-chosen host (the exfiltration in the credential-leak review).
    if provider and resolved_keys and provider in resolved_keys:
        if "api_key" in section:
            return None
        if section.get("base_url"):
            dependencies.logger.warning(
                "Dispatch: %s model %r has a pinned base_url; withholding the "
                "resolved %s key so it is not sent to that endpoint.",
                capability,
                model_id,
                provider,
            )
            return None
        section["api_key"] = resolved_keys[provider]
    return None


def _set_embedding_facts(
    env_keys: dict[str, Any], prefix: str, meta: model_registry.ModelMeta | None
) -> None:
    if prefix in ("EMBEDDING", "KB_EMBEDDING"):
        facts = (meta.embedding if meta else None) or {}
        env_keys[f"{prefix}_DIMENSIONS"] = str(
            facts.get("dimensions")
            or os.getenv(f"{prefix}_DIMENSIONS")
            or os.getenv("EMBEDDING_DIMENSIONS")
            or 4096
        )
        # Carry the conversation wrapper with the recipe in the existing
        # dispatch field. An empty recipe still means infer it by model name.
        if facts.get("api") == "messages":
            env_keys[f"{prefix}_RECIPE"] = "messages:" + facts.get("recipe", "")
        elif facts.get("recipe"):
            env_keys[f"{prefix}_RECIPE"] = facts["recipe"]


async def inject_env_key_credentials(
    *,
    env_keys: dict,
    prefix: str,
    model_id: str,
    user_id: str | None,
    resolved_keys: dict[str, str] | None,
    capability: str = "chat",
    dependencies: DispatchCredentialDependencies,
) -> None:
    """Populate ``env_keys`` with ``{PREFIX}_MODEL/_BASE_URL/_API_KEY``.

    ``{PREFIX}_MODEL`` stays the catalog id (sessions persist it and resolve it
    again on resume); ``{PREFIX}_SERVED_MODEL`` carries the name the provider
    is sent, and is absent when that is the id itself. For the slots whose
    client sends a chat request, ``{PREFIX}_REQUEST_FIELDS`` carries the row's
    request fields under the same rule.

    Sibling of :func:`inject_model_credentials` for capabilities that travel as
    flat env vars (vision, whisper, tts, ...) rather than structured config
    sections. Endpoint-backed catalog rows (an endpoint_id on the meta)
    contribute the inline base_url+api_key from the
    endpoint row, which overwrites any pre-set endpoint name (a row the store
    marks ``api_key_stored=False`` gets ``NO_KEY_SENTINEL`` as its key; one whose
    stored key did not decrypt is refused); built-ins and
    system-anchored catalog rows resolve the api_key via
    ``resolved_keys[provider]`` (setdefault) together with the provider's own
    OpenAI-compatible base URL (``transport_resolution.provider_base_url``).
    The key is withheld when an endpoint name for the prefix is already set to
    another host, or when the provider has no such API; such a kept URL that
    is a pinned endpoint's keeps that endpoint's pin (:func:`kept_url_pin`).

    ``{PREFIX}_TLS_PINNED_CERT`` is popped on entry and written only by the
    endpoint branch, next to the row's base URL (:func:`endpoint_tls_pin_wire`):
    a caller's BYO pair and a provider-key row never carry a pin. A row whose
    pin can't be read gets no base URL or key, like one whose key did not
    decrypt, and its pin is ``tls_pinning.UNREADABLE_PIN``. A row whose key
    did not decrypt still writes its pin (or that marker). Either way a base
    URL that survived in a stored override never goes out without its pin;
    ``TlsPin.from_env`` refuses the marker.
    """
    pin_name = f"{prefix}_{TLS_PINNED_CERT_SUFFIX}"
    env_keys.pop(pin_name, None)
    env_keys.setdefault(f"{prefix}_MODEL", model_id)

    if prefix in ("EMBEDDING", "KB_EMBEDDING"):
        env_keys.pop(f"{prefix}_DIMENSIONS", None)
        env_keys.pop(f"{prefix}_RECIPE", None)

    # A project can explicitly choose OpenRouter with its own provider key.
    # Materialize the pair before the catalog can add a different endpoint
    # or secret. Never copy a provider key to a caller-supplied foreign URL.
    if (
        prefix == "EMBEDDING"
        and str(env_keys.get("EMBEDDING_PROVIDER") or "").lower() == "openrouter"
        and env_keys.get("OPENROUTER_API_KEY")
        and not env_keys.get("EMBEDDING_API_KEY")
    ):
        url = env_keys.get("EMBEDDING_BASE_URL")
        canonical = provider_base_url("openrouter")
        if not url or same_endpoint(url, canonical):
            env_keys["EMBEDDING_BASE_URL"] = url or canonical
            env_keys["EMBEDDING_API_KEY"] = env_keys["OPENROUTER_API_KEY"]
            # A catalog model keeps its length and recipe on this route too.
            with suppress(UnknownModelError):
                _set_embedding_facts(
                    env_keys,
                    prefix,
                    await dependencies.resolve_model(model_id, capability=capability),
                )

    # A complete caller-supplied pair (an endpoint name AND its key, e.g. a
    # project owner's BYO EMBEDDING_BASE_URL + EMBEDDING_API_KEY) involves no
    # stored credential: leave it intact rather than overwrite half of it with
    # a catalog row that belongs to a different model.
    if env_keys.get(f"{prefix}_API_KEY") and any(
        env_keys.get(name) for name in env_endpoint_names(prefix)
    ):
        env_keys.pop(f"{prefix}_SERVED_MODEL", None)
        env_keys.pop(f"{prefix}_{REQUEST_FIELDS_ENV_SUFFIX}", None)
        return

    meta = None
    try:
        meta = await dependencies.resolve_model(model_id, capability=capability)
    except UnknownModelError:
        meta = None
    # Set or dropped on every resolution, like the section's `served_model`: a
    # reused block (a resumed session) must not keep a previous row's name.
    # The agent clears the process copy before each export for the same reason.
    if meta is not None and meta.served_model_id:
        env_keys[f"{prefix}_SERVED_MODEL"] = meta.served_model_id
    else:
        env_keys.pop(f"{prefix}_SERVED_MODEL", None)
    # The row's request fields, set or dropped the same way, for the clients
    # that send a chat request.
    env_keys.pop(f"{prefix}_{REQUEST_FIELDS_ENV_SUFFIX}", None)
    fields = meta.request_fields_wire if meta is not None else None
    if fields and prefix in REQUEST_FIELDS_ENV_PREFIXES:
        env_keys[f"{prefix}_{REQUEST_FIELDS_ENV_SUFFIX}"] = fields
    elif fields:
        # Saving such a row is refused (request_fields_route_problem).
        dependencies.logger.warning(
            "Dispatch: model %r has request fields, which %s calls do not "
            "send; give this use a catalog row without them.",
            model_id,
            prefix,
        )
    if prefix == "CITATION_LLM":
        # The flat citation client speaks OpenAI chat unless told otherwise; a
        # row on the Anthropic shape names its client the way a model section's
        # ``provider`` does.
        if meta is not None and meta.provider == "anthropic":
            env_keys[CITATION_PROVIDER_ENV_KEY] = "anthropic"
        else:
            env_keys.pop(CITATION_PROVIDER_ENV_KEY, None)

    if meta is not None and meta.endpoint_id:
        endpoint_row = await dependencies.store.get_user_llm_endpoint(meta.endpoint_id)
        if endpoint_row:
            base_url = endpoint_row.get("base_url")
            api_key = endpoint_row.get("api_key")
            if base_url and not api_key and endpoint_row.get("api_key_stored") is False:
                # Registered without a key (a local TEI / vLLM over HTTP): the
                # store says no ciphertext exists, so this is not a failed
                # decrypt. Send the keyless sentinel the agent's clients already
                # know — the citation client refuses a custom host with no key
                # of its own — so every flat-env slot reaches the endpoint.
                api_key = NO_KEY_SENTINEL
            # A pinned endpoint's base URL never travels without its pin. A
            # refusal below writes no base URL or key from the row, but one may
            # survive from a stored override (redaction keeps base URLs), so
            # the pin slot still carries the row's pin, or, for a pin that
            # can't be read, the marker the agent refuses. Popping the URL
            # instead would send the client to its default host.
            try:
                pin_wire = endpoint_tls_pin_wire(endpoint_row)
                pin_error = None
            except ValueError as exc:
                pin_wire, pin_error = UNREADABLE_PIN, exc
            slot = (prefix, str(meta.endpoint_id))
            if base_url and not api_key:
                # The endpoint is configured but its stored key didn't decrypt
                # (get_user_llm_endpoint -> _decrypt_stored already logged the
                # cause) or is empty. Surface it loudly and do NOT emit a
                # half-credential (base_url without api_key) that silently
                # degrades the agent to a keyless 'local' provider — the failure
                # mode in knowledge-history/done/embedding_key_missing_silently_disables_memory_and_kb.md.
                if pin_wire:
                    env_keys[pin_name] = pin_wire
                reported = slot in _reported_unreadable_keys
                _reported_unreadable_keys.add(slot)
                dependencies.logger.log(
                    logging.INFO if reported else logging.ERROR,
                    "Dispatch: %s endpoint %s resolved a base_url but no usable "
                    "api_key (decrypt failed or empty) — not injecting "
                    "%s_BASE_URL/_API_KEY; re-add the key in Settings → Models.",
                    prefix,
                    meta.endpoint_id,
                    prefix,
                )
                return
            _reported_unreadable_keys.discard(slot)
            if pin_error is not None:
                # A pin that can't be read is never treated as no pin: like a
                # key that did not decrypt, the slot gets no transport from
                # the row, and its pin slot carries the marker.
                env_keys[pin_name] = UNREADABLE_PIN
                dependencies.logger.error(
                    "Dispatch: %s endpoint %s has a pinned TLS certificate that "
                    "can't be read (%s) — not injecting %s_BASE_URL/_API_KEY; "
                    "trust its certificate again or remove the pin in Settings → "
                    "Models.",
                    prefix,
                    meta.endpoint_id,
                    pin_error,
                    prefix,
                )
                return
            # The endpoint row is authoritative for its own transport, exactly
            # like the model-section branch: overwrite, never setdefault, so a
            # pre-set endpoint name (under any alias a reader consults) cannot
            # survive next to this row's key. Its pin travels with it.
            if base_url:
                names = env_endpoint_names(prefix)
                for alias in names[1:]:
                    env_keys.pop(alias, None)
                env_keys[names[0]] = base_url
                if pin_wire:
                    env_keys[pin_name] = pin_wire
            if api_key:
                env_keys[f"{prefix}_API_KEY"] = api_key
            _set_embedding_facts(env_keys, prefix, meta)
        return

    _set_embedding_facts(env_keys, prefix, meta)
    provider = meta.api_key_ref if meta is not None else provider_of_model(model_id)
    # Same contract as the model-section injector: a provider-key row has no
    # endpoint of its own, so the resolved key belongs to the provider's
    # canonical endpoint. Unlike a chat section, a flat-env client does not
    # know that endpoint and defaults to api.openai.com, so the canonical URL
    # is written next to the key. An endpoint name already set to another host
    # (the endpoint-backed branch above returned for real endpoint rows)
    # withholds the key so a stored credential is not sent to that host; one
    # set to the provider's own API is this branch's own earlier write, kept
    # through redaction and re-injected on resume.
    if provider and resolved_keys and provider in resolved_keys:
        names = env_endpoint_names(prefix)
        canonical = provider_base_url(provider)
        foreign = [
            name
            for name in names
            if env_keys.get(name) and not same_endpoint(env_keys[name], canonical)
        ]
        if foreign:
            dependencies.logger.warning(
                "Dispatch: %s model %r has a pinned endpoint (%s); withholding "
                "the resolved %s key so it is not sent to that endpoint.",
                prefix,
                model_id,
                ", ".join(foreign),
                provider,
            )
            # The URL the agent will call stays; when it is a pinned
            # endpoint's (an earlier resolution's), it keeps that pin.
            kept = next(env_keys[name] for name in names if env_keys.get(name))
            if kept_pin := await kept_url_pin(dependencies.store, kept):
                env_keys[pin_name] = kept_pin
        elif canonical is None:
            dependencies.logger.error(
                "Dispatch: %s model %r routes on the %s provider key, but that "
                "provider has no OpenAI-compatible API for this capability; "
                "withholding the key so it is not sent to api.openai.com. Pick "
                "another model, or add it under an endpoint in Settings → Models.",
                prefix,
                model_id,
                provider,
            )
        else:
            if not env_keys.get(names[0]):
                env_keys[names[0]] = canonical
            env_keys.setdefault(f"{prefix}_API_KEY", resolved_keys[provider])


def set_vector_availability(env_keys: dict[str, Any]) -> None:
    """Describe the selected roles on every delivery, including a resume.

    A missing model disables a feature. A selected model whose credentials
    or endpoint failed to resolve remains selected so normal transport checks
    still report it. KBs always use the system indexer's own model.
    """
    for prefix in ("EMBEDDING", "RERANK", "KB_EMBEDDING"):
        env_keys[f"SRW_{prefix}_AVAILABLE"] = (
            "1" if env_keys.get(f"{prefix}_MODEL") else "0"
        )


def settle_embedding_transport(env_keys: dict[str, Any]) -> None:
    """Let the selected embedding model's endpoint decide where requests go.

    With ``EMBEDDING_PROVIDER=openrouter`` the agent calls OpenRouter and
    ignores ``EMBEDDING_BASE_URL``. Stored sessions still carry that name from
    an account setting that is gone, and a reused agent process may hold it,
    so it is overwritten as soon as an endpoint is known. A model served by
    OpenRouter brings OpenRouter's URL as its endpoint.

    Keep a project's own explicit OpenRouter route. An unresolved embedding
    endpoint must never borrow a general chat key via an old provider name.
    Provider-key catalog models already received their canonical URL and key
    in inject_env_key_credentials.
    """
    provider = str(env_keys.get("EMBEDDING_PROVIDER") or "").lower()
    if provider not in ("", "openrouter"):
        return
    if provider and env_keys.get("OPENROUTER_API_KEY"):
        return
    if env_keys.get("EMBEDDING_BASE_URL"):
        env_keys["EMBEDDING_PROVIDER"] = "local"


async def inject_search_credentials(
    config_override: dict[str, Any],
    *,
    user_id: str | None,
    resolved_keys: dict[str, str],
    dependencies: DispatchCredentialDependencies,
    grants: Any = None,
) -> dict[str, Any]:
    """Inject catalog-resolved search/fetch adapters into research config.

    Transport credentials stay in the per-dispatch override and are stripped
    before persistence by ``redact_config_override``. Adapter selection comes
    only from parsed ``params_json`` returned by the shared capability resolver.

    The rows are the installation's defaults. An account has no control for
    them, so a value it may still have stored is not read.
    """

    # Function-local on purpose: the shared resolver is the authority
    # (``services/capability_credentials.py``) and the suites steer it by
    # patching the attribute on THAT module. A module-level ``from ... import``
    # here would bind the original at import time and silently defeat the patch.
    from orchestrator.services.capability_credentials import (
        resolve_capability_credentials,
    )

    # Restricted models: the run's grants (``None``, an admin's run or a
    # caller that resolved none, allows every model — the default order is
    # then the system's).
    _grants = grants
    research = config_override.setdefault("research", {})
    resolved: dict[str, Any] = {}
    for capability in ("search", "fetch"):
        creds = await resolve_capability_credentials(
            capability=capability,
            user_settings={},
            user_id=user_id,
            resolved_keys=resolved_keys,
            postgres_db=dependencies.store,
            grants=_grants,
        )
        if creds is None:
            research.pop(capability, None)
            continue
        ops_value = creds.params.get("ops")
        ops = (
            [str(op) for op in ops_value if isinstance(op, str)]
            if isinstance(ops_value, list)
            else []
        )
        if not creds.provider or not ops:
            research.pop(capability, None)
            dependencies.logger.warning(
                "Dispatch: %s model %r has no valid params_json.provider/ops; "
                "web tools for that capability are disabled",
                capability,
                creds.model,
            )
            continue

        if creds.tls_pin is not None:
            # The search and fetch adapters build their own clients and do not
            # verify a pinned certificate; sending them with normal CA trust
            # would let a server that now presents a publicly valid
            # certificate pass for the pinned one. Fail closed.
            research.pop(capability, None)
            dependencies.logger.error(
                "Dispatch: %s model %r is on an endpoint with a pinned TLS "
                "certificate; search/fetch adapters don't support pinned "
                "certificates yet, so %s is disabled for it",
                capability,
                creds.model,
                capability,
            )
            continue

        resolved[capability] = creds
        research[capability] = {
            "provider": creds.provider,
            "base_url": creds.base_url,
            "api_key": creds.api_key,
            "ops": ops,
        }
        dependencies.logger.info(
            "Dispatch: injected %s provider %s (%s)",
            capability,
            creds.provider,
            creds.model,
        )

    primary = resolved.get("search")
    fallback = await resolve_capability_credentials(
        capability="search",
        setting_key="default_search_fallback_model",
        user_settings={},
        user_id=user_id,
        resolved_keys=resolved_keys,
        postgres_db=dependencies.store,
        grants=_grants,
    )
    fallback_ops_value = fallback.params.get("ops") if fallback is not None else None
    fallback_ops = (
        [str(op) for op in fallback_ops_value if isinstance(op, str)]
        if isinstance(fallback_ops_value, list)
        else []
    )
    different_row = bool(
        primary is not None
        and fallback is not None
        and primary.catalog_id
        and fallback.catalog_id
        and primary.catalog_id != fallback.catalog_id
    )
    if (
        primary is None
        or fallback is None
        or not different_row
        or not fallback.provider
        or "search" not in fallback_ops
    ):
        research.pop("search_fallback", None)
    elif fallback.tls_pin is not None:
        research.pop("search_fallback", None)
        dependencies.logger.error(
            "Dispatch: search fallback model %r is on an endpoint with a pinned "
            "TLS certificate; search/fetch adapters don't support pinned "
            "certificates yet, so the fallback is disabled",
            fallback.model,
        )
    else:
        research["search_fallback"] = {
            "provider": fallback.provider,
            "base_url": fallback.base_url,
            "api_key": fallback.api_key,
            "ops": fallback_ops,
        }
        dependencies.logger.info(
            "Dispatch: injected search fallback provider %s (%s)",
            fallback.provider,
            fallback.model,
        )

    if not research:
        config_override.pop("research", None)
    return config_override


#: Image adapters the agent's generate_image tool implements.
IMAGE_ADAPTERS = ("openai-images", "gemini")
#: Default image operations when a catalog row names none.
DEFAULT_IMAGE_OPS = ("generate", "edit")
#: Provider ids of system-anchored rows mapped to their image adapter.
_IMAGE_ADAPTER_BY_PROVIDER = {
    "openai": "openai-images",
    "openai-images": "openai-images",
    "google": "gemini",
    "gemini": "gemini",
}


def image_adapter_for(provider: str | None) -> str | None:
    """The generate_image adapter a catalog provider id maps to, or None."""
    if not provider:
        return None
    return _IMAGE_ADAPTER_BY_PROVIDER.get(provider.strip().lower())


async def _image_generation_settings(
    dependencies: DispatchCredentialDependencies,
) -> dict[str, int]:
    """The installation's image settings; defaults when unreadable."""
    from shared.image_generation import SYSTEM_SETTING_KEY, normalize_settings

    try:
        row = await dependencies.store.get_system_setting(SYSTEM_SETTING_KEY)
    except Exception:
        row = None
    return normalize_settings(row.get("value") if isinstance(row, dict) else None)


async def inject_image_credentials(
    config_override: dict[str, Any],
    *,
    user_settings: dict[str, Any],
    user_id: str | None,
    resolved_keys: dict[str, str],
    dependencies: DispatchCredentialDependencies,
    grants: Any = None,
) -> dict[str, Any]:
    """Inject the pinned ``image_generation`` row as the top-level ``image`` section.

    The agent's ``generate_image`` tool is built only when this section exists
    (the ``research.*`` pattern). The capability is pin-only: without an admin
    or user pin nothing resolves and the section is removed, so the tool never
    appears by accident (image_generation decision D1, 2026-11-17). The key
    stays in the per-dispatch override and is stripped before persistence by
    ``redact_config_override`` (name-based: ``api_key``).
    """

    # Function-local on purpose: tests patch the resolver on its owner module.
    from orchestrator.services.capability_credentials import (
        resolve_capability_credentials,
    )
    from shared.subscription_routing import SUBSCRIPTION_PROXY_TRANSPORT

    creds = await resolve_capability_credentials(
        capability="image_generation",
        user_settings=user_settings,
        user_id=user_id,
        resolved_keys=resolved_keys,
        postgres_db=dependencies.store,
        grants=grants,
    )
    if creds is None:
        config_override.pop("image", None)
        return config_override
    adapter = image_adapter_for(creds.provider)
    if adapter is None:
        config_override.pop("image", None)
        dependencies.logger.warning(
            "Dispatch: image model %r names no supported image adapter "
            "(params_json.provider=%r; expected one of %s); generate_image is "
            "disabled",
            creds.model,
            creds.provider,
            ", ".join(IMAGE_ADAPTERS),
        )
        return config_override
    ops_value = creds.params.get("ops")
    ops = (
        [str(op) for op in ops_value if isinstance(op, str)]
        if isinstance(ops_value, list) and ops_value
        else list(DEFAULT_IMAGE_OPS)
    )
    subscription = (
        creds.transport_kind == SUBSCRIPTION_PROXY_TRANSPORT
        or str(creds.params.get("billing") or "").lower() == "subscription"
    )
    section: dict[str, Any] = {
        "provider": adapter,
        "base_url": creds.base_url,
        "api_key": creds.api_key,
        "model": creds.wire_model,
        "catalog_model": creds.model,
        "ops": ops,
        "billing": "subscription" if subscription else "api",
        # The endpoint row's pinned certificate, in flight only (stripped by
        # redaction like the key); written after the entry strip, so a planted
        # value never survives. ``None`` unpinned or for a non-https URL.
        "tls_pinned_cert": (
            creds.tls_pin.wire
            if creds.tls_pin is not None and pin_applies(creds.base_url)
            else None
        ),
    }
    defaults = creds.params.get("image_defaults")
    if isinstance(defaults, dict):
        section["defaults"] = dict(defaults)
    # The installation's cap on paid images per job or Session (D1). The
    # proxy lane is not counted; its quota is checked per call (D3).
    section["max_paid_images"] = (await _image_generation_settings(dependencies))[
        "max_paid_images"
    ]
    config_override["image"] = section
    dependencies.logger.info(
        "Dispatch: injected image provider %s (%s, %s)",
        adapter,
        creds.model,
        section["billing"],
    )
    return config_override


async def inject_system_kb_embedding_profile(
    env_keys: dict[str, Any],
    *,
    model_id: str | None = None,
    capability: str = "embedding",
    dependencies: DispatchCredentialDependencies,
) -> str | None:
    """Inject the stable, system-owned embedding profile for knowledge bases.

    The OKF datasource indexer runs in the orchestrator and therefore embeds
    every repository with the admin-curated *system* embedding model. Agent
    memory may instead use a user's embedding preference. Shipping the system
    profile under a separate prefix lets KnowledgeStore query with the exact
    model/transport used by the indexer without changing RecallStore semantics.

    ``KB_EMBEDDING_*`` is intentionally authoritative: callers cannot pin a
    different profile in ``config_override``, and persisted non-secret values
    are refreshed after an administrator changes the system default.
    """
    prefix = "KB_EMBEDDING_"
    for key in [key for key in env_keys if key.startswith(prefix)]:
        del env_keys[key]

    if model_id is None:
        model_id = await dependencies.store.resolve_default_for_capability(capability)
    if not model_id and capability == "media_embedding":
        return None
    if not model_id:
        # Dev/compose compatibility: the central indexer historically used the
        # orchestrator's EMBEDDING_* environment when no catalog pin existed.
        # Materialize that *effective* profile into KB_* too; otherwise the
        # indexer would use this env model while an agent fell back to its
        # per-user model and filtered every indexed chunk out.
        # A general chat key alone must never opt into paid embedding calls.
        if not (os.getenv("EMBEDDING_MODEL") or "").strip():
            return None
        from shared.runtime.services.embedding_service import EmbeddingService

        provider = os.getenv("EMBEDDING_PROVIDER", "local").lower()
        fallback_key = (
            os.getenv("OPENROUTER_API_KEY")
            if provider == "openrouter"
            else os.getenv("EMBEDDING_API_KEY") or os.getenv("OPENAI_API_KEY")
        )
        # The SDK rejects missing credentials during construction, before the
        # old fallback.api_key guard could run. A fresh install has no provider
        # yet: leave the KB sweep idle without constructing a broken client.
        if not fallback_key:
            return None
        fallback = EmbeddingService()
        if not fallback.api_key:
            return None
        if recipe := os.getenv("EMBEDDING_RECIPE"):
            env_keys["KB_EMBEDDING_RECIPE"] = recipe
        # No KB_EMBEDDING_TLS_PINNED_CERT: this profile has no endpoint row,
        # so no pin (the wipe on entry removed any earlier one).
        env_keys.update(
            {
                "KB_EMBEDDING_PROVIDER": fallback.provider,
                "KB_EMBEDDING_MODEL": fallback.model,
                "KB_EMBEDDING_BASE_URL": fallback.base_url,
                "KB_EMBEDDING_API_KEY": fallback.api_key,
                "KB_EMBEDDING_DIMENSIONS": os.getenv("KB_EMBEDDING_DIMENSIONS")
                or str(fallback.expected_dimensions),
            }
        )
        return fallback.model

    # Built-in/catalog transports use system_api_keys. Do not reuse the job's
    # already-resolved key map here: it includes project/user overrides and
    # would recreate the same per-user profile skew this path prevents.
    system_keys = await dependencies.store.resolve_system_api_keys()
    await inject_env_key_credentials(
        env_keys=env_keys,
        prefix="KB_EMBEDDING",
        model_id=model_id,
        user_id=None,
        resolved_keys=system_keys,
        capability=capability,
        dependencies=dependencies,
    )

    try:
        meta = await dependencies.resolve_model(model_id, capability=capability)
    except UnknownModelError:
        meta = None
    if capability == "media_embedding" and meta is None:
        env_keys.pop("KB_EMBEDDING_API_KEY", None)
        return None
    env_keys["KB_EMBEDDING_PROVIDER"] = (
        meta.provider if meta is not None and meta.provider else "local"
    )
    if meta is not None:
        # Non-secret registry identity travels with the transport so central
        # indexing and agent-side query filtering derive the same vector stamp.
        # Prefer the concrete endpoint UUID; provider-key catalog rows fall
        # back to their registry/key-reference identity (never the key value).
        profile_anchor = meta.endpoint_id or meta.api_key_ref or meta.model_id
        env_keys["KB_EMBEDDING_PROFILE_ID"] = f"{meta.origin}:{profile_anchor}"
    return model_id


async def inject_thread_dispatch_credentials(
    config_override: dict[str, Any],
    *,
    user_id: str | None,
    project_id: str | None = None,
    project_ids: list[str] | None = None,
    user_settings: dict[str, Any] | None = None,
    include_kb_profile: bool = False,
    strict: bool = True,
    notices: list[dict[str, Any]] | None = None,
    dependencies: DispatchCredentialDependencies,
) -> dict[str, Any]:
    """Resolve + inject LLM / auxiliary / embedding credentials into a thread's
    ``config_override`` IN PLACE (creating sections as needed). Returns the dict.

    Raises :class:`ModelUnavailable` naming every model slot whose model cannot
    run (a slot inheriting its parent's model excepted) once all slots are
    injected. ``strict=False`` only logs them: for the flat fallback copies the
    attach paths build next to the resolved blob, which is checked strictly
    where it is delivered (``inject_blob_credentials``).

    The persistent-session sibling of the worker-job ``_inject_dispatch_credentials``.
    Secrets travel **in-flight only** — at thread create, and re-injected at session
    attach/resume (the agent workspace endpoint + the resume dispatcher) — and are
    stripped via ``redact_config_override`` before persistence, so
    ``threads.metadata.config_override`` never stores plaintext keys.

    Re-injection-safe: endpoint-backed model transports are refreshed from the
    endpoint row, while provider-key models keep caller-supplied transports.
    :func:`inject_env_key_credentials` is ``setdefault``-based, so running this on
    a stripped copy repopulates the removed secrets without clobbering surviving
    model choices.
    """
    user_settings = user_settings or {}
    # Every pin in the dispatched config comes from an endpoint row: drop any
    # the override brought before an injector runs (the image injector last
    # among them), so a slot no injector touches cannot carry one.
    strip_in_flight_only_keys(config_override)

    # Drop None-valued keys in the model sections before injecting. A prior
    # hot-swap persists explicit ``provider/base_url/api_key = None`` sentinels
    # (they make the live agent's deep_merge CLEAR the previous model's
    # transport); in a stored copy those Nones would block the setdefault-based
    # injection below. Treat them as absent so the transport is repopulated.
    for _sect_name in ("llm", "auxiliary"):
        _sect = config_override.get(_sect_name)
        if isinstance(_sect, dict):
            for _k in [_k for _k, _v in _sect.items() if _v is None]:
                del _sect[_k]

    resolved_keys = await dependencies.store.resolve_system_api_keys()

    # Restricted models (restricted_models.md): the session's grants, over
    # every project it has (a legacy multi-project session counts any one of
    # them), whatever the user_experts switch says (D9). ``None`` is an
    # admin's session, which keeps the explicit-route exception (D8).
    from orchestrator.services.model_grants import allowed_default, fallback_notice
    from shared.runtime.core.model_access import model_allowed

    grants: Any = None
    if dependencies.resolve_model_grants is not None:
        scope = [str(p) for p in (project_ids or []) if p]
        if not scope and project_id:
            scope = [str(project_id)]
        grants = await dependencies.resolve_model_grants(user_id, scope)
    explicit_routes_ok = grants is None
    transport_kwargs: dict[str, Any] = (
        {} if explicit_routes_ok else {"allow_explicit_transport": False}
    )
    if notices is None:
        notices = []

    # Chat model. Fall back to the system default chat pin so the agent never
    # boots on its YAML default (which has no transport → api.openai.com 401).
    llm_section = config_override.get("llm") or {}
    if not llm_section.get("model"):
        system_chat_model = await allowed_default(
            dependencies.store, "chat", grants, notices=notices, slot="llm"
        )
        if system_chat_model:
            llm_section["model"] = system_chat_model
            dependencies.logger.info(
                "Thread dispatch: injected system default chat model: %s",
                system_chat_model,
            )
    unavailable: list[UnavailableModel] = []
    if llm_section.get("model") and not model_allowed(llm_section["model"], grants):
        # Layer 3: the chat model is refused, never routed.
        unavailable.append(
            UnavailableModel(
                slot="llm", model=str(llm_section["model"]), reason=REASON_NOT_ALLOWED
            )
        )
        config_override["llm"] = llm_section
    elif llm_section.get("model"):
        reason = await inject_model_credentials(
            section=llm_section,
            model_id=llm_section["model"],
            user_id=user_id,
            resolved_keys=resolved_keys,
            dependencies=dependencies,
            **transport_kwargs,
        )
        if reason:
            unavailable.append(
                UnavailableModel(slot="llm", model=llm_section["model"], reason=reason)
            )
        config_override["llm"] = llm_section

    # Auxiliary slot (title generation, memory extraction, knowledge curation).
    aux_section = config_override.get("auxiliary") or {}
    if aux_section.get("model") and not model_allowed(aux_section["model"], grants):
        # Layer 2: a helper slot falls back, never refuses.
        notices.append(
            fallback_notice(
                slot="auxiliary",
                skipped=str(aux_section["model"]),
                used=None,
                source="dispatch",
                reason=REASON_NOT_ALLOWED,
            )
        )
        clear_section_route(aux_section)
    if not aux_section.get("model"):
        aux_model = user_settings.get("default_auxiliary_model")
        if aux_model and (
            not model_allowed(str(aux_model), grants)
            or await stale_account_model_reason(
                str(aux_model),
                user_id=user_id,
                capability="auxiliary",
                store=dependencies.store,
            )
            is not None
        ):
            # A stale account preference falls back to the system default
            # (unavailable_model_handling.md D2).
            dependencies.logger.warning(
                "Thread dispatch: account default_auxiliary_model %r cannot "
                "run; using the system default",
                aux_model,
            )
            aux_model = None
        if not aux_model:
            aux_model = await allowed_default(
                dependencies.store, "auxiliary", grants, notices=notices
            )
        if aux_model:
            aux_section["model"] = aux_model
            dependencies.logger.info(
                "Thread dispatch: injected auxiliary model: %s", aux_model
            )
        elif grants is not None:
            # Nothing allowed: the agent reuses its summarization model.
            aux_section["model"] = ""
            config_override["auxiliary"] = aux_section
    if aux_section.get("model"):
        reason = await inject_model_credentials(
            section=aux_section,
            model_id=aux_section["model"],
            user_id=user_id,
            resolved_keys=resolved_keys,
            capability="auxiliary",
            dependencies=dependencies,
            **transport_kwargs,
        )
        if reason:
            unavailable.append(
                UnavailableModel(
                    slot="auxiliary", model=aux_section["model"], reason=reason
                )
            )
        config_override["auxiliary"] = aux_section

    # Nested model slots (U1): `llm.summarization`, the roster-wide
    # `subagents.llm` and every roster entry's `llm` — the same slots and the
    # same helper as the job injector, so a session's roster children reach
    # their endpoints too. None sentinels are stripped per slot for the same
    # reason as the top-level sections above; an inheriting entry carries its
    # parent's model NAME and is routed by it, the bare `inherit` sentinel is
    # not a model.
    for _label, _section, _capability in nested_model_slots(config_override):
        for _k in [_k for _k, _v in _section.items() if _v is None]:
            del _section[_k]
        _model = _section.get("model")
        if not _model or _model == INHERIT_MODEL:
            continue
        if not _section.get(ROSTER_INHERIT_MARKER) and not model_allowed(
            str(_model), grants
        ):
            if not is_helper_slot(_label):
                unavailable.append(
                    UnavailableModel(
                        slot=_label, model=str(_model), reason=REASON_NOT_ALLOWED
                    )
                )
                continue
            # A summarization model falls back to the main model.
            notices.append(
                fallback_notice(
                    slot=_label,
                    skipped=str(_model),
                    used=None,
                    source="dispatch",
                    reason=REASON_NOT_ALLOWED,
                )
            )
            clear_section_route(_section)
            continue
        reason = await inject_model_credentials(
            section=_section,
            model_id=_model,
            user_id=user_id,
            resolved_keys=resolved_keys,
            capability=_capability,
            dependencies=dependencies,
            **transport_kwargs,
        )
        # An inheriting roster entry runs on its parent's live LLM
        # (overlay_live_llm), so its copied model name is never refused.
        if reason and not _section.get(ROSTER_INHERIT_MARKER):
            unavailable.append(
                UnavailableModel(slot=_label, model=str(_model), reason=reason)
            )
        dependencies.logger.info(
            "Thread dispatch: injected credentials for %s: %s", _label, _model
        )

    # Embedding capability travels as flat env vars. Source the model from the
    # (possibly stripped) persisted block first so re-injection on resume is
    # stable, then user settings, then the system default. Unconditionally call
    # the env-key injector when a model is known: it is setdefault-based, so it
    # re-adds the stripped EMBEDDING_API_KEY without clobbering surviving
    # EMBEDDING_MODEL / EMBEDDING_BASE_URL.
    env_keys_block = config_override.setdefault("env_keys", {})
    embedding_model = env_keys_block.get("EMBEDDING_MODEL") or user_settings.get(
        "default_embedding_model"
    )
    if not embedding_model:
        embedding_model = await dependencies.store.resolve_default_for_capability(
            "embedding"
        )
    if embedding_model:
        await inject_env_key_credentials(
            env_keys=env_keys_block,
            prefix="EMBEDDING",
            model_id=embedding_model,
            user_id=user_id,
            resolved_keys=resolved_keys,
            capability="embedding",
            dependencies=dependencies,
        )
    settle_embedding_transport(env_keys_block)
    # The memory reranker travels the same way (RERANK_MODEL / _BASE_URL /
    # _API_KEY): the persisted block first so re-injection on resume is
    # stable, then the admin default for the ``rerank`` capability.
    rerank_model = env_keys_block.get("RERANK_MODEL")
    if not rerank_model:
        rerank_model = await dependencies.store.resolve_default_for_capability("rerank")
    if rerank_model:
        await inject_env_key_credentials(
            env_keys=env_keys_block,
            prefix="RERANK",
            model_id=rerank_model,
            user_id=user_id,
            resolved_keys=resolved_keys,
            capability="rerank",
            dependencies=dependencies,
        )
    # What read_file needs beyond the chat model: speech-to-text for audio
    # (WHISPER_*) and, for a text-only chat model, a describer for images and
    # pages (VISION_*). Resolved like the job dispatch: the persisted block, then
    # the user's pin, then the admin default for the capability.
    for kind, prefix in (("whisper", "WHISPER"), ("vision", "VISION")):
        helper_model = env_keys_block.get(f"{prefix}_MODEL") or user_settings.get(
            f"default_{kind}_model"
        )
        if helper_model and not model_allowed(str(helper_model), grants):
            notices.append(
                fallback_notice(
                    slot=kind,
                    skipped=str(helper_model),
                    used=None,
                    source="dispatch",
                    reason=REASON_NOT_ALLOWED,
                )
            )
            clear_env_route(env_keys_block, prefix)
            helper_model = None
        if not helper_model:
            helper_model = await allowed_default(
                dependencies.store, kind, grants, notices=notices
            )
        if helper_model:
            await inject_env_key_credentials(
                env_keys=env_keys_block,
                prefix=prefix,
                model_id=helper_model,
                user_id=user_id,
                resolved_keys=resolved_keys,
                capability=kind,
                dependencies=dependencies,
            )
    if include_kb_profile:
        await inject_system_kb_embedding_profile(
            env_keys_block, dependencies=dependencies
        )
    else:
        for key in [key for key in env_keys_block if key.startswith("KB_EMBEDDING_")]:
            del env_keys_block[key]
    set_vector_availability(env_keys_block)

    await inject_search_credentials(
        config_override,
        user_id=user_id,
        resolved_keys=resolved_keys,
        dependencies=dependencies,
        grants=grants,
    )
    await inject_image_credentials(
        config_override,
        user_settings=user_settings,
        user_id=user_id,
        resolved_keys=resolved_keys,
        dependencies=dependencies,
        grants=grants,
    )

    if unavailable:
        if strict:
            raise ModelUnavailable(unavailable)
        dependencies.logger.warning(
            "Thread dispatch: unavailable model slot(s) in a fallback copy: %s",
            [entry.as_dict() for entry in unavailable],
        )
    return config_override


__all__ = [
    "DispatchCredentialDependencies",
    "clear_env_route",
    "clear_section_route",
    "dispatch_llm_provider_fallback",
    "endpoint_tls_pin_wire",
    "inject_env_key_credentials",
    "inject_image_credentials",
    "inject_model_credentials",
    "inject_search_credentials",
    "inject_system_kb_embedding_profile",
    "inject_thread_dispatch_credentials",
    "nested_model_slots",
    "provider_of_model",
    "seed_registry_model_overrides",
    "set_vector_availability",
    "settle_embedding_transport",
]
