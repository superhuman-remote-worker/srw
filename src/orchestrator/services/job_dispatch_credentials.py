"""Compose a worker job's credential-complete configuration override.

Extracted verbatim from ``orchestrator.main`` (R1.B05 lane J, census group
``R_DISPATCH``). This module owns the *composition* only: the individual
injectors — model slots, env-key slots, search credentials, the system KB
embedding profile, the provider fallback and the nested roster slot walk — are
lane C's and arrive as injected callables. Provider keys are the deployment's
(``system_api_keys``); capability rows resolve through
``services.capability_credentials``.

Two properties this composition must keep:

* **Order.** The top-level model branch runs before the nested slot loop, the
  user-preference block before the system defaults, and the search credentials
  last. Each later block uses ``setdefault`` against what an earlier one wrote,
  so reordering silently changes which credential wins.
* **Names, never values.** Every log line here names a provider, a model, a
  capability or an env-key *name*. No branch logs a key, and none is added.

The KB embedding profile is the one block that is *removed* when not requested:
``include_kb_profile=False`` deletes every ``KB_EMBEDDING_*`` key, so a
re-dispatch cannot leave a previous scope's profile behind.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Protocol

from orchestrator.security.config_redaction import strip_in_flight_only_keys
from orchestrator.services.dispatch_credentials import (
    catalog_image_limits,
    clear_env_route,
    clear_section_route,
    endpoint_tls_pin_wire,
    refused_endpoint_pin,
)
from orchestrator.services.live.dispatch import live_session_config
from orchestrator.services.model_availability import (
    REASON_NOT_ALLOWED,
    EndpointPinUnreadable,
    ModelUnavailable,
    UnavailableModel,
    endpoint_key_unreadable,
    is_helper_slot,
    keeps_explicit_transport,
    stale_account_model_reason,
    unresolved_model_reason,
)
from orchestrator.services.model_grants import allowed_default, fallback_notice
from shared.runtime.core.loader import INHERIT_MODEL, ROSTER_INHERIT_MARKER
from shared.runtime.core.model_access import EXEMPT_CAPABILITIES, model_allowed
from shared.runtime.core.model_registry import (
    UnknownModelError,
    effective_client_protocol,
)
from shared.runtime.core.transport_resolution import env_endpoint_names
from shared.subscription_routing import subscription_request_headers
from shared.tls_pinning import TLS_PINNED_CERT_SUFFIX, UNREADABLE_PIN


class DispatchCredentialStore(Protocol):
    async def resolve_system_api_keys(self) -> dict[str, Any]: ...

    async def get_user_settings(self, user_id: str) -> dict[str, Any] | None: ...

    async def get_user_llm_endpoint(
        self, endpoint_id: str
    ) -> dict[str, Any] | None: ...

    async def resolve_default_for_capability(self, capability: str) -> str | None: ...


@dataclass(frozen=True)
class DispatchCredentialDependencies:
    """Per-invocation collaborators for worker credential composition."""

    store: DispatchCredentialStore
    logger: logging.Logger
    resolve_model: Callable[..., Awaitable[Any]]
    inject_model_credentials: Callable[..., Awaitable[Any]]
    inject_env_key_credentials: Callable[..., Awaitable[Any]]
    inject_search_credentials: Callable[..., Awaitable[Any]]
    inject_system_kb_embedding_profile: Callable[
        [dict[str, Any]], Awaitable[str | None]
    ]
    dispatch_llm_provider_fallback: Callable[
        [dict[str, Any], dict[str, Any] | None], str | None
    ]
    nested_model_slots: Callable[[dict[str, Any]], list[tuple[str, Any, str]]]
    # Optional so older call sites and test doubles keep constructing the
    # bundle; the application binds it (application/preparation.py).
    inject_image_credentials: Callable[..., Awaitable[Any]] | None = None
    # ``(user_id, project_ids) -> grants | None`` for restricted models
    # (``services.model_grants.resolve_model_grants``; ``None`` = admin). The
    # application always binds it; a bundle without it checks nothing, as an
    # admin's run does.
    resolve_model_grants: Callable[..., Awaitable[dict[str, Any] | None]] | None = None


async def _usable_account_default(
    stored: str | None,
    capability: str,
    *,
    job_id: str,
    user_id: str | None,
    store: Any,
    logger: logging.Logger,
    grants: dict[str, Any] | None = None,
) -> str | None:
    """A stored account model preference, or ``None`` when it can no longer
    run and an enabled system default exists to take its place
    (unavailable_model_handling.md D2). With no system default it is kept, so
    the refusal names the model the user chose. A preference the user may no
    longer use (restricted, or off their model_selection list) is never kept:
    the caller's grant-aware default order takes over."""
    if not stored:
        return None
    if grants is not None and not model_allowed(str(stored), grants):
        logger.info(
            "Dispatch: job %s account default %s model %r is not available to "
            "its user; using the next allowed default",
            job_id,
            capability,
            stored,
        )
        return None
    reason = await stale_account_model_reason(
        str(stored), user_id=user_id, capability=capability, store=store
    )
    if reason is None:
        return stored
    if not await store.resolve_default_for_capability(capability):
        return stored
    logger.warning(
        "Dispatch: job %s account default %s model %r cannot run (%s); using "
        "the system default instead",
        job_id,
        capability,
        stored,
        reason,
    )
    return None


async def inject_dispatch_credentials(
    job: dict[str, Any],
    config_override: dict[str, Any] | None,
    *,
    include_kb_profile: bool = False,
    strict: bool = True,
    dependencies: DispatchCredentialDependencies,
) -> dict[str, Any]:
    """Resolve and inject API keys, model routing, and capability defaults.

    Mutates ``config_override`` in place (creating it if None) with everything
    the agent needs to reach its configured LLM endpoints: the deployment's
    provider keys, endpoint base_url + api_key for catalog-routed models, user-
    preference fallbacks (default chat/auxiliary/strategic/tactical models,
    autonomy, reasoning level, vision/whisper/tts), and the system-level
    default chat model when no override pinned one.

    Called from both first-dispatch (``_dispatch_job_to_agent``) and resume
    (``_resume_job_on_agent``) — without this on resume, an orphaned/paused
    job re-dispatched to a fresh agent would inherit only the bare
    creation-time config_override (no model/api_key) and the agent would
    silently fall back to ``OPENAI_API_KEY=not-needed``, producing 401s
    against the user's router.

    Returns the (mutated) ``config_override`` dict so callers can rebind
    locals when the input was None.

    Raises :class:`ModelUnavailable` naming every model slot whose model cannot
    run once all slots are injected (a roster entry inheriting its parent's
    model excepted). A model the registry cannot resolve is never routed by a
    provider guessed from its name (unavailable_model_handling.md D1).
    An endpoint's pinned TLS certificate travels next to its base URL
    (``tls_pinned_cert``, ``{PREFIX}_TLS_PINNED_CERT``), written only from the
    endpoint row; one that can't be read refuses its slot.
    ``strict=False`` only logs them: for the flat override built next to a
    delivered blob, which is not what the agent runs.
    """
    postgres_db = dependencies.store
    logger = dependencies.logger

    job_id = str(job["id"])
    user_id_str = str(job["user_id"]) if job.get("user_id") else None

    resolved_keys = await postgres_db.resolve_system_api_keys()
    user_settings: dict[str, Any] = {}
    if user_id_str:
        user_settings = await postgres_db.get_user_settings(user_id_str) or {}

    # Restricted models (restricted_models.md): the run's grants, resolved
    # whatever the user_experts switch says (D9). ``None`` is an admin's run,
    # which may use every model and keeps the explicit-route exception (D8).
    grants: dict[str, Any] | None = None
    if dependencies.resolve_model_grants is not None:
        grants = await dependencies.resolve_model_grants(
            user_id_str, [str(job["project_id"])] if job.get("project_id") else []
        )
    explicit_routes_ok = grants is None
    notices: list[dict[str, Any]] = []

    config_override = config_override or {}
    # Every pin in the dispatched config comes from an endpoint row: drop any
    # the override brought before an injector runs (the image injector last
    # among them), so a slot no injector touches cannot carry one.
    strip_in_flight_only_keys(config_override)
    llm_over = config_override.setdefault("llm", {})
    model_id = llm_over.get("model")
    meta = None
    unavailable: list[UnavailableModel] = []
    main_unavailable = False
    if model_id:
        try:
            meta = await dependencies.resolve_model(model_id)
        except UnknownModelError:
            meta = None
        if meta is None:
            reason = await unresolved_model_reason(postgres_db, model_id)
            if not (explicit_routes_ok and keeps_explicit_transport(llm_over, reason)):
                main_unavailable = True
                unavailable.append(
                    UnavailableModel(slot="llm", model=str(model_id), reason=reason)
                )
        elif not model_allowed(str(model_id), grants):
            # Layer 3: a chat slot the run's user may not use is refused,
            # never routed (restricted_models.md § Build decisions, B9).
            main_unavailable = True
            unavailable.append(
                UnavailableModel(
                    slot="llm", model=str(model_id), reason=REASON_NOT_ALLOWED
                )
            )
    # What the no-model branch below pre-set on the main section, so a model
    # chosen later (account or system default) does not inherit it as if the
    # caller had named that route.
    no_model_route: dict[str, Any] = {}
    # The endpoint row's pinned TLS certificate, written next to its base_url
    # by the endpoint branch below (a refused row's too, or the marker, for a
    # base URL a stored override kept); every other route sends `None` (see
    # the `served_model` sentinel).
    main_pin: str | None = None

    if meta is not None and meta.endpoint_id and not main_unavailable:
        # Endpoint-backed models carry their agent-side factory in meta.provider
        # (``openai`` for the OpenAI-compatible wire, ``codex`` for the Responses-
        # API Codex proxy). Inject it so the agent builds the right factory — the
        # endpoint branch otherwise leaves provider unset and the agent defaults
        # to the openai factory, which forces Chat Completions and strips gpt-5.x
        # reasoning.
        if meta.provider:
            llm_over["provider"] = meta.provider
        endpoint_row = await postgres_db.get_user_llm_endpoint(meta.endpoint_id)
        unreadable = endpoint_key_unreadable(endpoint_row, meta.endpoint_id)
        if unreadable is not None:
            # Same refusal as inject_model_credentials, which credentials every
            # other slot: a stored key that did not decrypt is never replaced
            # by sending the base URL without it.
            logger.error(
                "Dispatch: job %s main model %r refused: endpoint %r (%s) has a "
                "stored API key that did not decrypt; re-add the key in Settings → "
                "Models.",
                job_id,
                model_id,
                unreadable.endpoint,
                meta.endpoint_id,
            )
            unavailable.append(
                UnavailableModel(slot="llm", model=str(model_id), reason=unreadable)
            )
            # A base URL kept in a stored override keeps the row's pin.
            main_pin = refused_endpoint_pin(endpoint_row)
        elif endpoint_row:
            try:
                pin_wire = endpoint_tls_pin_wire(endpoint_row)
            except ValueError as exc:
                # Same refusal as inject_model_credentials: sent without its
                # pin, the base URL would be verified against the CA list
                # instead. A pin that can't be read is never treated as no pin.
                logger.error(
                    "Dispatch: job %s main model %r refused: endpoint %r (%s) "
                    "has a pinned TLS certificate that can't be read (%s); "
                    "trust its certificate again or remove the pin in Settings → "
                    "Models.",
                    job_id,
                    model_id,
                    endpoint_row.get("label"),
                    meta.endpoint_id,
                    exc,
                )
                unavailable.append(
                    UnavailableModel(
                        slot="llm",
                        model=str(model_id),
                        reason=EndpointPinUnreadable(
                            endpoint_row.get("label") or meta.endpoint_id
                        ),
                    )
                )
                # A base URL kept in a stored override gets the marker the
                # agent refuses, never "no pin".
                main_pin = UNREADABLE_PIN
            else:
                if endpoint_row.get("base_url"):
                    llm_over["base_url"] = endpoint_row["base_url"]
                    main_pin = pin_wire
                if endpoint_row.get("api_key"):
                    llm_over["api_key"] = endpoint_row["api_key"]
                logger.info(
                    f"Dispatch: routed {model_id} to {meta.origin} endpoint "
                    f"{endpoint_row.get('label') or meta.endpoint_id}"
                )
    elif resolved_keys and not main_unavailable:
        if meta is not None and meta.api_key_ref:
            provider_for_key: str | None = meta.api_key_ref
        elif model_id:
            # An unresolved model kept for its explicit route: only the
            # provider the caller named, never one inferred from the name.
            provider_for_key = llm_over.get("provider")
        else:
            provider_for_key = dependencies.dispatch_llm_provider_fallback(
                job, config_override
            )
        _before = {key: llm_over.get(key) for key in ("provider", "api_key")}
        # Route to the right agent-side LLM factory. System-anchored catalog
        # rows carry no endpoint base_url, so without an explicit provider the
        # agent's create_llm defaults to the OpenAI factory (api.openai.com)
        # and rejects e.g. an OpenRouter sk-or-v1 key. meta.provider already
        # holds the factory name (_factory_provider); fall back to the
        # key-inference result for registry misses.
        factory_provider = meta.provider if meta is not None else provider_for_key
        if factory_provider:
            llm_over.setdefault("provider", factory_provider)
        # A provider-key row has no endpoint of its own, so the resolved key
        # belongs to that provider's canonical endpoint — never to a base_url
        # the caller pinned in the override. Injecting a system/project/user
        # key next to a caller-chosen ``base_url`` would ship the deployment's
        # credential to whatever host the caller named. REST admission refuses
        # a caller transport key up front (routers/job_lifecycle), but hold the
        # sink to the same contract for a project-override base_url and the
        # resume / legacy / blob paths: skip the injection when the section
        # carries a base_url this branch did not set.
        if (
            provider_for_key
            and provider_for_key in resolved_keys
            and "api_key" not in llm_over
            and not llm_over.get("base_url")
        ):
            llm_over["api_key"] = resolved_keys[provider_for_key]
        elif (
            provider_for_key
            and provider_for_key in resolved_keys
            and "api_key" not in llm_over
        ):
            logger.warning(
                "Dispatch: job %s pinned a base_url with a provider-key model "
                "(%s); withholding the resolved %s key so a stored credential "
                "is not sent to a caller-chosen endpoint.",
                job_id,
                model_id,
                provider_for_key,
            )
        if not model_id:
            no_model_route = {
                key: llm_over[key]
                for key in ("provider", "api_key")
                if key in llm_over and _before[key] is None
            }

    # Per-model context window: drive the agent's working window from the
    # catalog/admin value. Lands in llm.model_max_context_tokens (a flat llm
    # key) so it survives the agent-side settings-matrix re-run and becomes the
    # base for the derived limits. Truthy guard rejects None and an explicit 0.
    if meta is not None and meta.context_window:
        llm_over.setdefault("model_max_context_tokens", meta.context_window)
    # Per-model output cap (params_json): flat llm key, survives the agent-side
    # settings-matrix re-run and overrides the family settings.max_output_tokens.
    if meta is not None and meta.max_output_tokens:
        llm_over.setdefault("max_output_tokens", meta.max_output_tokens)
    for key, value in catalog_image_limits(meta).items():
        llm_over.setdefault(key, value)
    # Route transport headers — same contract as the nested slots below
    # (`inject_model_credentials`), restated here because the top-level model
    # is credentialed by this branch rather than by that helper. Written on
    # every dispatch, `{}` included, so a re-dispatch after a model change
    # cannot leave the previous route's headers behind.
    if meta is not None:
        _llm_headers = subscription_request_headers(
            transport_kind=meta.transport_kind,
            subscription_sources=meta.subscription_sources,
        )
        _llm_headers.update(llm_over.get("extra_headers") or {})
        llm_over["extra_headers"] = _llm_headers or None
    # The name the provider is sent — same contract as the nested slots
    # (`inject_model_credentials`): always the catalog row's, `None` when it
    # has none, so a caller cannot pick it and a re-dispatch cannot keep it.
    llm_over["served_model"] = meta.served_model_id if meta is not None else None
    # The API shape the model is called with, for a harness that speaks only
    # one (e.g. Anthropic Messages). Same `None` sentinel as `served_model`.
    llm_over["client_protocol"] = (
        effective_client_protocol(meta) if meta is not None else None
    )
    # The endpoint's pinned TLS certificate: only the endpoint branch above
    # sets one, never a caller. Same `None` sentinel as `served_model`, so a
    # re-dispatch after a model change cannot keep the previous route's pin.
    llm_over["tls_pinned_cert"] = main_pin

    if resolved_keys:
        # The stored vision key belongs to the vision provider's own endpoint:
        # never write it next to an already-pinned VISION endpoint name.
        _env_block = config_override.get("env_keys") or {}
        if "vision" in resolved_keys and not any(
            _env_block.get(name) for name in env_endpoint_names("VISION")
        ):
            config_override.setdefault("env_keys", {})["VISION_API_KEY"] = (
                resolved_keys["vision"]
            )
        logger.info(
            f"Dispatch: injected API keys for providers: {list(resolved_keys.keys())}"
        )

    # Resolve credentials for every OTHER slot the job pinned a model on. The
    # top-level branch above only inspects `llm.model`; without this loop a
    # pinned `auxiliary`, `llm.summarization`, roster-wide `subagents.llm` or
    # roster entry `subagents.roster.<n>.llm` ships the model name with no
    # `base_url`/`api_key`, the agent's LLM factory falls back to the parent's
    # base_url, and the model's endpoint never gets hit — opaque 404s when it
    # lives behind a non-default endpoint (the 2026-05-12 tactical-pin
    # incident). A roster entry that inherits its parent's model carries the
    # parent's model NAME here (the resolver copied it), so it is routed by
    # that name exactly like the top level; the bare `inherit` sentinel is not
    # a model. The legacy `llm.strategic`/`llm.tactical` blocks are kept for
    # the no-blob fallback path only (the blob path lifts them into llm.model
    # before injection).
    _sections: list[tuple[str, Any, str]] = [
        ("auxiliary", config_override.get("auxiliary"), "auxiliary")
    ]
    _sections.extend(dependencies.nested_model_slots(config_override))
    for _section_name, _section, _capability in _sections:
        if not isinstance(_section, dict):
            continue
        _section_model = _section.get("model")
        if not _section_model or _section_model == INHERIT_MODEL:
            continue
        if not _section.get(ROSTER_INHERIT_MARKER) and not model_allowed(
            str(_section_model), grants
        ):
            if not is_helper_slot(_section_name):
                # A chat slot (a helper agent's model): refused (Layer 3).
                unavailable.append(
                    UnavailableModel(
                        slot=_section_name,
                        model=str(_section_model),
                        reason=REASON_NOT_ALLOWED,
                    )
                )
                continue
            # A helper slot falls back (Layer 2): the auxiliary model to the
            # next allowed default, a summarization model to the main model.
            replacement = None
            if _section_name == "auxiliary":
                replacement = await _usable_account_default(
                    user_settings.get("default_auxiliary_model"),
                    "auxiliary",
                    job_id=job_id,
                    user_id=user_id_str,
                    store=postgres_db,
                    logger=logger,
                    grants=grants,
                ) or await allowed_default(
                    postgres_db, "auxiliary", grants, notices=notices
                )
            clear_section_route(_section)
            # An empty auxiliary model makes the agent reuse the summarization
            # model; a summarization section without a model uses the main one.
            _section["model"] = replacement or (
                "" if _section_name == "auxiliary" else None
            )
            if _section["model"] is None:
                del _section["model"]
            notices.append(
                fallback_notice(
                    slot=_section_name,
                    skipped=str(_section_model),
                    used=replacement,
                    source="dispatch",
                    reason=REASON_NOT_ALLOWED,
                )
            )
            logger.info(
                "Dispatch: job %s %s model %r is not available to its user; using %s",
                job_id,
                _section_name,
                _section_model,
                replacement or "the main model",
            )
            _section_model = replacement
            if not _section_model:
                continue
        _reason = await dependencies.inject_model_credentials(
            section=_section,
            model_id=_section_model,
            user_id=user_id_str,
            resolved_keys=resolved_keys,
            capability=_capability,
            **({} if explicit_routes_ok else {"allow_explicit_transport": False}),
        )
        if _reason and not _section.get(ROSTER_INHERIT_MARKER):
            unavailable.append(
                UnavailableModel(
                    slot=_section_name, model=str(_section_model), reason=_reason
                )
            )
        elif "api_key" not in _section and "base_url" not in _section:
            logger.warning(
                f"Dispatch: job {job_id} pinned {_section_name} model "
                f"{_section_model!r} but no endpoint or provider key was "
                f"resolvable — the agent will fall back to the parent "
                f"base_url and almost certainly 404."
            )
        else:
            logger.info(
                f"Dispatch: injected credentials for {_section_name} "
                f"override: {_section_model}"
            )

    if job.get("user_id"):
        aux_model = await _usable_account_default(
            user_settings.get("default_auxiliary_model"),
            "auxiliary",
            job_id=job_id,
            user_id=user_id_str,
            store=postgres_db,
            logger=logger,
            grants=grants,
        )
        if not aux_model:
            aux_model = await allowed_default(
                postgres_db, "auxiliary", grants, notices=notices
            )
        if not aux_model and grants is not None:
            # Nothing allowed: the agent reuses its summarization model, never
            # the base config's placeholder.
            config_override.setdefault("auxiliary", {}).setdefault("model", "")
        if aux_model:
            aux_override = config_override.setdefault("auxiliary", {})
            if "model" not in aux_override:
                aux_override["model"] = aux_model
                _reason = await dependencies.inject_model_credentials(
                    section=aux_override,
                    model_id=aux_model,
                    user_id=user_id_str,
                    resolved_keys=resolved_keys,
                    capability="auxiliary",
                )
                if _reason:
                    unavailable.append(
                        UnavailableModel(
                            slot="auxiliary", model=str(aux_model), reason=_reason
                        )
                    )
                logger.info(f"Dispatch: injected auxiliary model override: {aux_model}")

        default_model = await _usable_account_default(
            user_settings.get("default_model"),
            "chat",
            job_id=job_id,
            user_id=user_id_str,
            store=postgres_db,
            logger=logger,
            grants=grants,
        )
        if default_model:
            llm_override = config_override.setdefault("llm", {})
            if "model" not in llm_override:
                llm_override["model"] = default_model
                for _key, _value in no_model_route.items():
                    if llm_override.get(_key) == _value:
                        del llm_override[_key]
                no_model_route = {}
                _reason = await dependencies.inject_model_credentials(
                    section=llm_override,
                    model_id=default_model,
                    user_id=user_id_str,
                    resolved_keys=resolved_keys,
                )
                if _reason:
                    unavailable.append(
                        UnavailableModel(
                            slot="llm", model=str(default_model), reason=_reason
                        )
                    )
                logger.info(f"Dispatch: injected user default_model: {default_model}")

        # Per-phase account model defaults (default_strategic_model /
        # default_tactical_model) were removed: the single top-level
        # default_model above is the only account-level model preference. They
        # silently shadowed an explicit per-loop/per-job top-level model (a phase
        # pin beats the top-level in LLMConfig.get_phase_config) and were
        # invisible/unmanageable in the UI. Explicit per-job phase pins still
        # arrive via config_override.llm.{strategic,tactical} (the request
        # override), credentialed by the inject_model_credentials calls earlier
        # in this function. See
        # knowledge-base/knowledge/issues/loop_ran_codex_spark_not_selected_model_then_hung_on_cooldown.md (Layer 1).

        default_autonomy = user_settings.get("default_autonomy")
        if default_autonomy and "autonomy" not in config_override:
            config_override["autonomy"] = default_autonomy
            logger.info(f"Dispatch: injected user default_autonomy: {default_autonomy}")

        default_reasoning = user_settings.get("default_reasoning_level")
        if default_reasoning:
            llm_override = config_override.setdefault("llm", {})
            if "reasoning_level" not in llm_override:
                llm_override["reasoning_level"] = default_reasoning
                logger.info(
                    f"Dispatch: injected user default_reasoning_level: {default_reasoning}"
                )

        for _kind, _prefix, _user_key, _capability in (
            ("vision", "VISION", "default_vision_model", "vision"),
            ("whisper", "WHISPER", "default_whisper_model", "whisper"),
            ("tts", "TTS", "default_tts_model", "tts"),
            # Memory reranker: RERANK_MODEL/_BASE_URL/_API_KEY from the `rerank`
            # catalog pin. The agent rides the embedding transport when these
            # are absent (single-router deployments), so this is additive.
            ("rerank", "RERANK", "default_rerank_model", "rerank"),
            ("citation", "CITATION_LLM", "default_citation_model", "chat"),
        ):
            # Layer 2 for the flat-env helpers (rerank is exempt, decision
            # 4): a pin the override brought, or the user's pick, that the
            # user may not use is dropped for the next allowed default.
            _checked = grants is not None and _kind not in EXEMPT_CAPABILITIES
            _block = config_override.get("env_keys") or {}
            _pinned = _block.get(f"{_prefix}_MODEL")
            if _checked and _pinned and not model_allowed(str(_pinned), grants):
                clear_env_route(_block, _prefix)
                notices.append(
                    fallback_notice(
                        slot=_kind,
                        skipped=str(_pinned),
                        used=None,
                        source="dispatch",
                        reason=REASON_NOT_ALLOWED,
                    )
                )
            _model = user_settings.get(_user_key)
            if _checked and _model and not model_allowed(str(_model), grants):
                notices.append(
                    fallback_notice(
                        slot=_kind,
                        skipped=str(_model),
                        used=None,
                        source=f"account.{_user_key}",
                        reason=REASON_NOT_ALLOWED,
                    )
                )
                _model = None
            if not _model:
                _model = await allowed_default(
                    postgres_db,
                    _kind,
                    grants if _checked else None,
                    capability=_capability,
                    notices=notices,
                )
            if not _model:
                continue
            env_keys_block = config_override.setdefault("env_keys", {})
            if f"{_prefix}_MODEL" in env_keys_block:
                # No injector runs for a slot an override already named, so
                # nothing here vouches for a pin next to it: only an endpoint
                # row's injection writes one. A backstop: the strip at this
                # function's entry already removed any pin the override brought.
                env_keys_block.pop(f"{_prefix}_{TLS_PINNED_CERT_SUFFIX}", None)
                continue
            await dependencies.inject_env_key_credentials(
                env_keys=env_keys_block,
                prefix=_prefix,
                model_id=_model,
                user_id=user_id_str,
                resolved_keys=resolved_keys,
                capability=_capability,
            )
            # The citation_engine package reads CITATION_LLM_URL (not _BASE_URL)
            # and falls back to OPENAI_API_KEY for auth. Alias the URL key here
            # so the upstream package picks up the dispatched endpoint. The pin
            # needs no alias: CITATION_LLM_TLS_PINNED_CERT serves either name.
            if _kind == "citation" and "CITATION_LLM_BASE_URL" in env_keys_block:
                env_keys_block.setdefault(
                    "CITATION_LLM_URL", env_keys_block["CITATION_LLM_BASE_URL"]
                )
            logger.info(f"Dispatch: injected {_kind} model: {_model}")

        embedding_provider = user_settings.get("embedding_provider")
        # A pinned EMBEDDING_MODEL (project/expert override) wins over the
        # preference, as on the session path: resolving a different model's
        # endpoint would pair the pin with the wrong host.
        embedding_model = (config_override.get("env_keys") or {}).get(
            "EMBEDDING_MODEL"
        ) or user_settings.get("default_embedding_model")
        if not embedding_model:
            embedding_model = await postgres_db.resolve_default_for_capability(
                "embedding"
            )
        if embedding_provider or embedding_model:
            env_keys_block = config_override.setdefault("env_keys", {})
            if embedding_provider and "EMBEDDING_PROVIDER" not in env_keys_block:
                env_keys_block["EMBEDDING_PROVIDER"] = embedding_provider
            if embedding_model:
                # Resolve endpoint base_url + api_key even when EMBEDDING_MODEL
                # was already set — inject_env_key_credentials uses setdefault,
                # so a pre-present MODEL must not suppress the _API_KEY (the bug
                # that left jobs with MODEL+BASE_URL but no key:
                # knowledge-history/done/embedding_key_missing_silently_disables_memory_and_kb.md).
                await dependencies.inject_env_key_credentials(
                    env_keys=env_keys_block,
                    prefix="EMBEDDING",
                    model_id=embedding_model,
                    user_id=user_id_str,
                    resolved_keys=resolved_keys,
                    capability="embedding",
                )
            # Safe to write unconditionally: every agent-side reader binds
            # OPENROUTER_API_KEY to OpenRouter's own host (the embedding
            # service's openrouter branch uses the canonical URL; the chat
            # factory's env fallback applies only to the canonical base_url).
            if (
                embedding_provider == "openrouter"
                and resolved_keys
                and "openrouter" in resolved_keys
            ):
                env_keys_block["OPENROUTER_API_KEY"] = resolved_keys["openrouter"]
            logger.info(
                f"Dispatch: injected embedding: "
                f"provider={embedding_provider}, model={embedding_model}"
            )

    # System-default fallback for the worker chat model. Runs after the
    # user-preference block (or whenever there's no user) so jobs that
    # arrived without an llm.model still pick up the admin-curated default
    # from the catalog instead of falling through to the agent's YAML
    # default — which has no base_url/api_key for self-hosted models and
    # silently routes to api.openai.com with "not-needed".
    llm_override_check = config_override.get("llm") or {}
    if "model" not in llm_override_check:
        system_chat_model = await allowed_default(
            postgres_db, "chat", grants, notices=notices, slot="llm"
        )
        if system_chat_model:
            llm_override = config_override.setdefault("llm", {})
            llm_override["model"] = system_chat_model
            for _key, _value in no_model_route.items():
                if llm_override.get(_key) == _value:
                    del llm_override[_key]
            no_model_route = {}
            _reason = await dependencies.inject_model_credentials(
                section=llm_override,
                model_id=system_chat_model,
                user_id=user_id_str,
                resolved_keys=resolved_keys,
            )
            if _reason:
                unavailable.append(
                    UnavailableModel(
                        slot="llm", model=str(system_chat_model), reason=_reason
                    )
                )
            logger.info(
                f"Dispatch: injected system default chat model: {system_chat_model} "
                f"(job {job_id})"
            )

    # System-default fallback for the embedding credential — same rationale as
    # the chat model above. Embedding (memory + KB) was otherwise resolved ONLY
    # inside the user-preference block, so a job whose user has no embedding
    # preference (or no user at all) silently fell back to provider 'local' with
    # no key, disabling memory + KB with no signal. Inject the admin-curated
    # system embedding here so every job gets it the same way it gets its chat
    # model. knowledge-history/done/embedding_key_missing_silently_disables_memory_and_kb.md
    _emb_env = config_override.setdefault("env_keys", {})
    if "EMBEDDING_API_KEY" not in _emb_env:
        _emb_model = _emb_env.get(
            "EMBEDDING_MODEL"
        ) or await postgres_db.resolve_default_for_capability("embedding")
        if _emb_model:
            await dependencies.inject_env_key_credentials(
                env_keys=_emb_env,
                prefix="EMBEDDING",
                model_id=_emb_model,
                user_id=user_id_str,
                resolved_keys=resolved_keys,
                capability="embedding",
            )
            if _emb_env.get("EMBEDDING_API_KEY"):
                logger.info(
                    f"Dispatch: injected system default embedding: {_emb_model} "
                    f"(job {job_id})"
                )
            else:
                logger.error(
                    f"Dispatch: system embedding model {_emb_model!r} resolved no "
                    f"usable API key for job {job_id} — memory/KB will be "
                    f"unavailable. Check the embedding endpoint (Settings → Models)."
                )

    if include_kb_profile:
        _kb_emb_model = await dependencies.inject_system_kb_embedding_profile(_emb_env)
        if _kb_emb_model:
            if _emb_env.get("KB_EMBEDDING_API_KEY"):
                logger.info(
                    "Dispatch: injected system OKF KB embedding profile: %s (job %s)",
                    _kb_emb_model,
                    job_id,
                )
            else:
                logger.error(
                    "Dispatch: system OKF KB embedding model %r resolved no usable "
                    "API key for job %s; knowledge retrieval will be unavailable.",
                    _kb_emb_model,
                    job_id,
                )
    else:
        for key in [key for key in _emb_env if key.startswith("KB_EMBEDDING_")]:
            del _emb_env[key]

    # The grants travel only when they were resolved, so a test double bound
    # without them keeps its call shape.
    _grant_kwargs = (
        {"grants": grants} if dependencies.resolve_model_grants is not None else {}
    )
    await dependencies.inject_search_credentials(
        config_override,
        user_settings=user_settings,
        user_id=user_id_str,
        resolved_keys=resolved_keys,
        **_grant_kwargs,
    )
    if dependencies.inject_image_credentials is not None:
        await dependencies.inject_image_credentials(
            config_override,
            user_settings=user_settings,
            user_id=user_id_str,
            resolved_keys=resolved_keys,
            **_grant_kwargs,
        )

    if notices and strict:
        # What the default order skipped, for the Job detail panel
        # (restricted_models.md § Build decisions: job notices).
        merge = getattr(postgres_db, "merge_job_context", None)
        if merge is not None:
            try:
                await merge(job_id, {"model_notices": notices})
            except Exception:  # noqa: BLE001 — a notice never fails a dispatch
                logger.warning(
                    "Dispatch: job %s model notices not recorded", job_id, exc_info=True
                )

    if unavailable:
        if strict:
            raise ModelUnavailable(unavailable)
        logger.warning(
            "Dispatch: job %s flat override names unavailable model slot(s): %s",
            job_id,
            [entry.as_dict() for entry in unavailable],
        )
    # A live-session job's session: ids and the pod's endpoint, no secret
    # (the pod's lease rides the connector entry; live_session_jobs §4.2).
    live_session = await live_session_config(postgres_db, job)
    if live_session is not None:
        config_override["live_session"] = live_session
    return config_override
