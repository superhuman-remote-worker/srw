"""Per-user catalog and credential resolution for capability-scoped calls."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from shared.runtime.core.model_access import model_allowed
from shared.runtime.core.model_registry import (
    UnknownModelError,
    resolve_model as _resolve_model,
)
from shared.request_fields import REQUEST_FIELDS_KEY, request_fields_from_params
from shared.tls_pinning import TlsPin, pin_applies, read_stored_pin

logger = logging.getLogger(__name__)

#: ``grants=`` default: the caller resolved no grants, so the selection is not
#: checked (an admin's request passes ``None``, which allows every model).
UNCHECKED: Any = object()


@dataclass(frozen=True, slots=True)
class CapabilityCredentials:
    """One resolved catalog row plus the transport needed to call it."""

    model: str
    base_url: str | None = None
    api_key: str | None = None
    provider: str | None = None
    params: dict[str, Any] = field(default_factory=dict)
    catalog_id: str | None = None
    # The row's ``served_model_id``: the name the provider is sent when it
    # differs from the catalog id in ``model``.
    served_model: str | None = None
    # The endpoint's ``transport_kind`` (``subscription-proxy`` for the
    # subscription proxy) and the row's ``provider_ref``: read by callers
    # that treat subscription traffic differently (image generation, D7/D10).
    transport_kind: str | None = field(default=None, compare=False)
    provider_ref: str | None = field(default=None, compare=False)
    # The endpoint row's pinned certificate, for an ``https://`` base URL.
    # Callers build their client from it (``pinned_sdk_http_client`` /
    # ``httpx_client_kwargs``); ``None`` means the row stores no pin.
    tls_pin: TlsPin | None = None

    @property
    def wire_model(self) -> str:
        """The model name to send to the provider."""
        return self.served_model or self.model

    @property
    def request_fields(self) -> dict[str, Any] | None:
        """The row's own request fields, for a caller that sends a chat request."""
        return request_fields_from_params(self.params)


def _readable_request_fields(params: dict[str, Any], *, model_id: str) -> bool:
    """Whether a chat request can carry the row's request fields.

    A row whose stored fields can't be read is not used, like one whose pin
    can't: without them the model would run at another price.
    """
    try:
        request_fields_from_params(params)
    except ValueError as exc:
        logger.error("Capability model %r not resolved: %s", model_id, exc)
        return False
    return True


def _endpoint_pin(
    base_url: Any, pem: Any, sha256: Any, *, model_id: str
) -> tuple[TlsPin | None, bool]:
    """``(pin, readable)`` for an endpoint row's stored pin.

    A pin only means something for an ``https://`` URL, so another URL gives
    ``(None, True)`` as dispatch does. A stored pin that can't be read gives
    ``(None, False)``: the caller must not use the row, because credentials
    without the pin would verify the endpoint against the CA list instead.
    """
    if not pin_applies(base_url):
        return None, True
    try:
        return read_stored_pin(pem, sha256), True
    except ValueError as exc:
        logger.error(
            "Capability model %r not resolved: its endpoint (%s) has a pinned "
            "TLS certificate that can't be read (%s); an admin must trust it "
            "again or remove the pin in Settings \u2192 Models.",
            model_id,
            base_url,
            exc,
        )
        return None, False


async def resolve_capability_credentials(
    *,
    capability: str,
    user_settings: dict[str, Any],
    user_id: str | None,
    resolved_keys: dict[str, str],
    postgres_db,
    setting_key: str | None = None,
    grants: Any = UNCHECKED,
    notices: list[dict[str, Any]] | None = None,
) -> CapabilityCredentials | None:
    """Resolve a capability selection to its parsed catalog row and transport.

    Selection is user setting, then the system capability resolver; a caller
    whose capability has no account setting (search, fetch) passes no
    ``user_settings``. Catalog
    rows are fetched through ``resolve_catalog_model`` so JSONB ``params_json``
    is normalized by ``postgres._row_to_model`` before provider selection.
    ``setting_key`` lets a second slot reuse this exact chain without inventing
    another credential mechanism.

    An endpoint row's pinned certificate comes back as ``tls_pin``. A stored
    pin that can't be read resolves to ``None`` (the model is unusable, like an
    unconfigured one), never to credentials without the pin.

    ``grants`` (restricted_models.md, Layer 2): when the caller resolved the
    principal's grants, a pick the principal may not use is skipped for the
    system default, then the first row they may use (never for a pin-only
    kind); with nothing allowed the capability is not configured (``None``).
    Each skip is appended to ``notices`` when given.
    """
    from orchestrator.services.model_grants import allowed_default

    user_key = setting_key or f"default_{capability}_model"
    default_kind = user_key.removeprefix("default_").removesuffix("_model")
    checked = grants is not UNCHECKED
    model_id = user_settings.get(user_key)
    if model_id and checked and not model_allowed(str(model_id), grants):
        logger.info(
            "Capability %s: the user's pick %r is not available to them; using "
            "the next allowed default",
            capability,
            model_id,
        )
        if notices is not None:
            notices.append(
                {
                    "slot": default_kind,
                    "skipped": str(model_id),
                    "reason": "not_allowed",
                    "used": None,
                    "source": f"account.{user_key}",
                }
            )
        model_id = None
    if not model_id:
        if checked:
            model_id = await allowed_default(
                postgres_db,
                default_kind,
                grants,
                capability=capability,
                notices=notices,
                slot=default_kind,
            )
        else:
            model_id = await postgres_db.resolve_default_for_capability(default_kind)
    if not model_id:
        return None

    row = await postgres_db.resolve_catalog_model(model_id, capability=capability)
    if row is not None:
        params_value = row.get("params_json")
        params = dict(params_value) if isinstance(params_value, dict) else {}
        configured_provider = params.get("provider")
        provider = (
            configured_provider.strip()
            if isinstance(configured_provider, str) and configured_provider.strip()
            else None
        )
        provider_ref = row.get("provider_ref")
        if provider is None and row.get("provider_kind") == "system":
            provider = str(provider_ref) if provider_ref else None

        base_url = row.get("endpoint_base_url")
        api_key = row.get("api_key")
        # A provider-anchored row runs on the deployment's key for its
        # provider. Endpoint rows carry their own key.
        if row.get("provider_kind") == "system" and provider_ref:
            api_key = resolved_keys.get(str(provider_ref), api_key)

        tls_pin, readable = _endpoint_pin(
            base_url,
            row.get("endpoint_tls_pin_cert"),
            row.get("endpoint_tls_pin_sha256"),
            model_id=str(model_id),
        )
        if not readable or not _readable_request_fields(params, model_id=str(model_id)):
            return None

        return CapabilityCredentials(
            model=str(model_id),
            base_url=str(base_url) if base_url else None,
            api_key=str(api_key) if api_key else None,
            tls_pin=tls_pin,
            provider=provider,
            params=params,
            catalog_id=str(row["catalog_id"]) if row.get("catalog_id") else None,
            served_model=row.get("served_model_id") or None,
            transport_kind=row.get("endpoint_transport_kind") or None,
            provider_ref=str(provider_ref) if provider_ref else None,
        )

    # Compatibility for a model resolved outside the DB catalog. The default
    # resolver is catalog-backed, but explicit legacy user settings can survive
    # an upgrade and should retain their previous transport behavior.
    try:
        meta = await _resolve_model(model_id, capability=capability)
    except UnknownModelError:
        meta = None

    base_url = None
    api_key = None
    provider = None
    tls_pin = None
    params = {}
    if meta is not None:
        if meta.request_fields:
            params = {REQUEST_FIELDS_KEY: meta.request_fields}
            if not _readable_request_fields(params, model_id=str(model_id)):
                return None
        provider = meta.api_key_ref or meta.provider
        if meta.endpoint_id:
            endpoint_row = await postgres_db.get_user_llm_endpoint(meta.endpoint_id)
            if endpoint_row:
                base_url = endpoint_row.get("base_url")
                api_key = endpoint_row.get("api_key")
                tls_pin, readable = _endpoint_pin(
                    base_url,
                    endpoint_row.get("tls_pin_cert"),
                    endpoint_row.get("tls_pin_sha256"),
                    model_id=str(model_id),
                )
                if not readable:
                    return None
        elif meta.api_key_ref:
            api_key = resolved_keys.get(meta.api_key_ref)

    return CapabilityCredentials(
        model=str(model_id),
        base_url=str(base_url) if base_url else None,
        api_key=str(api_key) if api_key else None,
        tls_pin=tls_pin,
        provider=provider,
        params=params,
        served_model=meta.served_model_id if meta is not None else None,
    )
