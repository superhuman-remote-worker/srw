"""Curated model offerings and family metadata without application startup.

The catalogue is read fresh. The legacy reload operation remains a no-op, and
configuration/probe collaborators are supplied by the owning application.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any, TYPE_CHECKING

from fastapi import HTTPException

from orchestrator.schemas.model_catalog import (
    ModelAccessSet,
    CatalogModelCreate,
    CatalogModelUpdate,
    VALID_CATALOG_CAPABILITIES,
    VALID_CATALOG_PROVIDER_KINDS,
)
from shared.embedding_recipes import embedding_row_problem
from shared.helm_provenance import (
    RECONCILE_MANIFEST_KEY,
    SOURCE_UI,
    annotate,
    model_identity,
)
from shared.model_makers import default_color_key, maker_of

from orchestrator.schemas.provider_catalog import (
    VALID_DEFAULT_MODEL_KINDS,
    VALID_SYSTEM_API_KEY_PROVIDERS,
)
from orchestrator.services import endpoint_tls
from orchestrator.services.openrouter_pricing import (
    ROW_PRICES_KEY,
    has_own_price,
    row_prices_problem,
)
from orchestrator.services.provider_catalog import EndpointProbe
from orchestrator.services.readiness import try_auto_pin_required_defaults
from shared.runtime.core.model_access import EXEMPT_CAPABILITIES, model_allowed
from shared.runtime.core.model_registry import (
    request_fields_row_problem,
    served_model_problem,
    with_endpoint,
)
from shared.live_voice.row import (
    ROW_KEY,
    STAGE_CAPABILITIES,
    only_for_voices,
    row_problem,
)
from shared.request_fields import (
    REQUEST_FIELDS_KEY,
    read_request_fields,
    request_fields_warnings,
)
from shared.subscription_routing import validate_routing_params
from typing import Protocol

if TYPE_CHECKING:
    from orchestrator.services.family_matcher import FamilyDetection


class ModelCatalogStore(Protocol):
    async def set_embedding_dimensions(
        self, row: dict[str, Any], dimensions: int, *, endpoint: dict[str, Any] | None
    ) -> None: ...
    async def get_system_setting(self, key: str) -> dict[str, Any] | None: ...
    async def get_system_api_key(self, provider: str) -> str | None: ...
    async def get_system_llm_endpoint(
        self, endpoint_id: str
    ) -> dict[str, Any] | None: ...
    async def list_system_llm_endpoints(self) -> list[dict[str, Any]]: ...
    async def get_default_llm_model(self, kind: str) -> str | None: ...
    async def list_models(
        self,
        *,
        capabilities: list[str] | None = None,
        provider_kind: str | None = None,
        provider_ref: str | None = None,
        enabled_only: bool = False,
    ) -> list[dict[str, Any]]: ...
    async def get_model(self, model_id: str) -> dict[str, Any] | None: ...
    async def find_model_by_model_id(self, model_id: str) -> dict[str, Any] | None: ...
    async def create_model(
        self,
        *,
        provider_kind: str,
        provider_ref: str,
        model_id: str,
        display_label: str,
        capabilities: list[str] | None = None,
        family: str,
        context_window: int | None = None,
        reasoning_level: str | None = None,
        params_json: dict[str, Any] | None = None,
        enabled: bool = True,
        notes: str | None = None,
        served_model_id: str | None = None,
    ) -> dict[str, Any] | None: ...
    async def update_model(
        self, model_id: str, **fields: Any
    ) -> dict[str, Any] | None: ...
    async def delete_model(self, model_id: str) -> bool: ...
    async def list_default_pin_capabilities(self) -> list[str]: ...
    async def list_models_by_capability_alphabetical(
        self, capability: str
    ) -> list[dict[str, Any]]: ...
    async def pin_default_llm_model_if_unset(
        self, kind: str, model: str, *, updated_by: str, source: str
    ) -> bool: ...


def _catalog_routing(row: Mapping[str, Any]):
    """Routing metadata of a catalog row (empty when it carries none)."""
    from shared.subscription_routing import routing_from_params

    return routing_from_params(row.get("params_json"))


#: ``list_available_models``' default: no grants resolved, list everything.
_UNFILTERED: Any = object()


def _jsonable_access(access: Mapping[str, Any]) -> dict[str, Any]:
    """The access read with its timestamps as ISO strings."""

    def entry(item: Mapping[str, Any]) -> dict[str, Any]:
        created = item.get("created_at")
        return {
            **dict(item),
            "created_at": created.isoformat()
            if hasattr(created, "isoformat")
            else created,
        }

    return {
        **dict(access),
        "users": [entry(u) for u in access.get("users") or []],
        "projects": [entry(p) for p in access.get("projects") or []],
    }


def _effective_client_protocol(
    row: Mapping[str, Any], endpoint: Mapping[str, Any] | None
) -> str:
    """The API shape the agent calls ``row`` with, as dispatch resolves it.

    The row is joined to its endpoint the way the registry's catalog read
    joins it, so a subscription-proxy row without a routing block reports
    the Responses shape it is really called with.
    """
    from shared.runtime.core.model_registry import (
        _catalog_row_to_meta,
        effective_client_protocol,
    )

    return effective_client_protocol(_catalog_row_to_meta(with_endpoint(row, endpoint)))


def _request_fields_shape(params_json: Any) -> dict[str, Any]:
    """The row's request fields and what an admin should know about them."""
    stored = (
        params_json.get(REQUEST_FIELDS_KEY) if isinstance(params_json, dict) else None
    )
    try:
        warnings = request_fields_warnings(
            read_request_fields(stored), has_own_price=has_own_price(params_json)
        )
    except ValueError as exc:
        # Written past the check below, for example by SQL.
        warnings = [
            {
                "code": "unreadable",
                "field": "",
                "message": f"{exc} The model does not run until they are corrected.",
            }
        ]
    return {
        "request_fields": stored or None,
        "request_fields_warnings": warnings,
    }


def _normalize_catalog_model_id(
    provider_kind: str, provider_ref: str, model_id: str
) -> str:
    """Prepend the ``openrouter/`` routing prefix for system-anchored
    OpenRouter rows.

    OpenRouter routing in the agent keys off the ``openrouter/`` model-ID
    prefix: ``_create_openrouter_llm`` strips it back to the gateway slug and
    targets ``openrouter.ai``. A system-anchored OpenRouter row whose ID lacks
    the prefix routes to the OpenAI factory default (``api.openai.com``) and
    rejects the ``sk-or-v1`` key. Mirrors the seed convention
    (``db_backed_model_catalog.md``) and ``discovery.py``'s auto-prepend.
    No-op for endpoint rows (routed by their inline base_url) and any
    non-OpenRouter provider.
    """
    if (
        provider_kind == "system"
        and provider_ref == "openrouter"
        and not model_id.lower().startswith("openrouter/")
    ):
        return f"openrouter/{model_id}"
    return model_id


def _stored_color(color: str | None) -> str | None:
    """The colour as ``models.color`` keeps it: a hex in lower case (the
    pattern already admits only a hex or a lower-case default key)."""
    return color.lower() if color is not None else None


def _provider_slug(label: str | None) -> str:
    """A model-id-safe slug of a provider name or endpoint label.

    The same shape migration 0552 used for the rows it renamed.
    """
    slug = re.sub(r"[^A-Za-z0-9]+", "-", label or "").strip("-").lower()
    return slug or "endpoint"


@dataclass(frozen=True)
class ModelCatalogService:
    store: ModelCatalogStore
    probe: EndpointProbe
    get_config_dir: Callable[[], Path]
    load_settings_matrix: Callable[[Path], dict[str, Any]]
    settings_for_family: Callable[[str, str], Any]
    family_detector: Callable[[str], FamilyDetection]
    reasoning_capability: Callable[[str], dict[str, Any]]
    usage_ledger: Any = None

    async def _provenance_context(
        self,
    ) -> tuple[dict[str, Any] | None, dict[str, dict[str, Any]]]:
        """The ``helm.reconcile`` manifest and the system endpoints by id: the
        label turns a catalog row into its manifest identity, the transport
        decides the API shape an unrouted row is called with."""
        setting = await self.store.get_system_setting(RECONCILE_MANIFEST_KEY)
        manifest = setting.get("value") if isinstance(setting, dict) else None
        if not isinstance(manifest, dict):
            manifest = None
        endpoints = {
            str(r["id"]): r for r in await self.store.list_system_llm_endpoints()
        }
        return manifest, endpoints

    def _serialize_catalog_model(
        self,
        row: dict[str, Any],
        *,
        manifest: dict[str, Any] | None = None,
        endpoints: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Shape a ``models`` row for API responses.

        Single-column source of truth: only the ``capabilities`` array is on
        the wire. Cockpit clients have been migrated to the array form.
        ``manifest`` / ``endpoints`` (see ``_provenance_context``) drive the
        Helm-managed annotation; without them a row is reported as unmanaged.
        """

        explicit_window = row.get("context_window")
        provider_ref = str(row["provider_ref"])
        endpoint = (
            (endpoints or {}).get(provider_ref)
            if row.get("provider_kind") == "endpoint"
            else None
        )
        anchor = endpoint["label"] if endpoint is not None else provider_ref
        identity = model_identity(
            row.get("provider_kind") or "system", anchor, row["model_id"]
        )
        return annotate(
            self._catalog_row_shape(row, explicit_window, endpoint=endpoint),
            manifest=manifest,
            section="models",
            identity=identity,
        )

    def _catalog_row_shape(
        self,
        row: dict[str, Any],
        explicit_window: Any,
        *,
        endpoint: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        return {
            "id": str(row["id"]),
            "provider_kind": row["provider_kind"],
            "provider_ref": row["provider_ref"],
            "model_id": row["model_id"],
            "served_model_id": row.get("served_model_id"),
            "display_label": row["display_label"],
            "capabilities": list(row.get("capabilities") or []),
            "family": row["family"],
            "context_window": explicit_window,
            # Effective window for the Admin → Models "Context" column: the explicit
            # per-model cap when set, else the family default from the config matrix
            # (bundled_settings_for_family merges default ⊕ family; unknown → 128000).
            "resolved_context_window": explicit_window
            or self.settings_for_family(row["family"], "model_max_context_tokens"),
            "context_window_source": "explicit"
            if explicit_window
            else "family_default",
            "reasoning_level": row.get("reasoning_level"),
            "params_json": row.get("params_json"),
            # Lifted out of params_json: what the row adds to every request
            # (shared.request_fields), with a warning for each setting it
            # overrides and for a missing price.
            **_request_fields_shape(row.get("params_json")),
            # Routing metadata lifted out of params_json so the Admin UI can show
            # (and an operator can reason about) the client protocol and the
            # subscription source without parsing the JSON blob.
            "client_protocol": _catalog_routing(row).client_protocol,
            # What the agent really calls the model with: the stored protocol
            # when set, else the one its provider or transport implies.
            "effective_client_protocol": _effective_client_protocol(row, endpoint),
            "subscription_sources": list(_catalog_routing(row).subscription_sources),
            "routing_needs_review": _catalog_routing(row).needs_review,
            "enabled": row.get("enabled", True),
            # Who may use it (restricted_models.md): ``everyone`` or
            # ``restricted`` to the users and projects on its list.
            "access": row.get("access") or "everyone",
            # The legion view's colour (shared.model_makers): the admin's
            # ``#rrggbb`` or default key, else null; ``default_color`` is the
            # key that applies while it is null, ``maker`` whose default it is
            # (null when not known).
            "color": row.get("color"),
            "maker": maker_of(
                row["model_id"], row.get("family"), row.get("served_model_id")
            ),
            "default_color": default_color_key(
                row["model_id"], row.get("family"), row.get("served_model_id")
            ),
            "seeded_from": row.get("seeded_from"),
            "source": row.get("source"),
            "notes": row.get("notes"),
            "created_at": row["created_at"].isoformat()
            if row.get("created_at")
            else None,
            "updated_at": row["updated_at"].isoformat()
            if row.get("updated_at")
            else None,
        }

    async def _validate_catalog_provider_ref(
        self, provider_kind: str, provider_ref: str
    ) -> None:
        """Reject catalog inserts/updates pointing at a transport that doesn't
        exist. Keeps the catalog from referencing stale rows after the admin
        deletes a provider key or system endpoint.
        """
        if provider_kind == "system":
            if provider_ref not in VALID_SYSTEM_API_KEY_PROVIDERS:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Invalid system provider '{provider_ref}'. Valid: "
                        f"{sorted(VALID_SYSTEM_API_KEY_PROVIDERS)}"
                    ),
                )
            existing = await self.store.get_system_api_key(provider_ref)
            if not existing:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"No system_api_keys row for provider '{provider_ref}'. "
                        "Configure via Settings → Models → Providers first."
                    ),
                )
        elif provider_kind == "endpoint":
            endpoint = await self.store.get_system_llm_endpoint(provider_ref)
            if endpoint is None:
                raise HTTPException(
                    status_code=400,
                    detail=f"No system endpoint with id '{provider_ref}'.",
                )
        else:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Invalid provider_kind '{provider_kind}'. Valid: "
                    f"{list(VALID_CATALOG_PROVIDER_KINDS)}"
                ),
            )

    async def _provider_description(
        self, provider_kind: str, provider_ref: str
    ) -> tuple[str, str]:
        """``(how the refusal names it, slug for a suggested id)``."""
        if provider_kind == "endpoint":
            endpoint = await self.store.get_system_llm_endpoint(provider_ref)
            label = (endpoint or {}).get("label") or provider_ref
            return f"endpoint '{label}'", _provider_slug(label)
        return f"system provider '{provider_ref}'", _provider_slug(provider_ref)

    async def _refuse_held_model_id(
        self,
        model_id: str,
        *,
        provider_kind: str,
        provider_ref: str,
        catalog_id: str | None = None,
    ) -> None:
        """409 when another catalog row already holds ``model_id``.

        A model id names one row across every provider: every reference
        (a pin, an expert's ``llm.model``, a job override) stores only the
        id, so a second row could never be reached and would silently take
        the first one's traffic. The detail names the holder and suggests a
        suffixed id that serves the same name.
        """
        holder = await self.store.find_model_by_model_id(model_id)
        if holder is None or str(holder.get("id")) == str(catalog_id):
            return
        held_by, _ = await self._provider_description(
            str(holder["provider_kind"]), str(holder["provider_ref"])
        )
        wanted, slug = await self._provider_description(provider_kind, provider_ref)
        served = holder.get("served_model_id") or model_id
        # Suggest a free id, numbered like migration 0552's renames.
        suggestion = f"{model_id}-{slug}"
        for number in range(2, 10):
            if await self.store.find_model_by_model_id(suggestion) is None:
                break
            suggestion = f"{model_id}-{slug}-{number}"
        raise HTTPException(
            status_code=409,
            detail=(
                f"Model id '{model_id}' is already in the catalog under "
                f"{held_by}. A model id names one row. To add it under "
                f"{wanted} as well, give it its own id with the same served "
                f"model id, e.g. model id '{suggestion}' and served model "
                f"id '{served}'."
            ),
        )

    @staticmethod
    def _normalized_served_model_id(
        provider_kind: str,
        provider_ref: str,
        model_id: str,
        served_model_id: str | None,
    ) -> str | None:
        """The served model id to store: stripped, with the row's routing
        prefix, and ``None`` when it is the model id itself."""
        served = (served_model_id or "").strip()
        if not served:
            return None
        served = _normalize_catalog_model_id(provider_kind, provider_ref, served)
        return None if served == model_id else served

    @staticmethod
    def _check_served_model(
        model_id: str, served_model_id: str | None, capabilities: list[str]
    ) -> None:
        """422 for a served model id the catalog cannot honour."""
        if not served_model_id:
            return
        if "live_voice" in capabilities:
            # The live voice pod reads its model from the connector config.
            raise HTTPException(
                status_code=422,
                detail="A live_voice row cannot have a served model id yet.",
            )
        problem = served_model_problem(model_id, served_model_id)
        if problem:
            raise HTTPException(status_code=422, detail=problem)

    async def _check_row_params(self, row: Mapping[str, Any]) -> None:
        """422 for request fields, a price or facts for voices in
        ``params_json`` that the row, as it would be stored, cannot have."""
        params = row.get("params_json") or {}
        problem = row_prices_problem(params.get(ROW_PRICES_KEY))
        if problem is None and params.get(REQUEST_FIELDS_KEY) is not None:
            endpoint = (
                await self.store.get_system_llm_endpoint(row["provider_ref"])
                if row["provider_kind"] == "endpoint"
                else None
            )
            problem = request_fields_row_problem(row, endpoint)
        if problem is None and params.get(ROW_KEY) is not None:
            problem = row_problem(params[ROW_KEY], row["capabilities"])
        if problem is None and "embedding" in params:
            problem = embedding_row_problem(
                params["embedding"], row.get("capabilities")
            )
        if problem:
            raise HTTPException(status_code=422, detail=problem)

    async def list_catalog_models(
        self,
        capability: str | None = None,
        provider_kind: str | None = None,
        provider_ref: str | None = None,
        enabled_only: bool = False,
    ) -> list[dict[str, Any]]:
        """List catalog rows with optional filters.

        The ``capability`` query param narrows by membership — a row matches
        iff its ``capabilities[]`` contains the requested value. Returns full
        row shape.
        """
        if capability is not None and capability not in VALID_CATALOG_CAPABILITIES:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Invalid capability '{capability}'. "
                    f"Valid: {list(VALID_CATALOG_CAPABILITIES)}"
                ),
            )
        capability_filter = [capability] if capability else None
        rows = await self.store.list_models(
            capabilities=capability_filter,
            provider_kind=provider_kind,
            provider_ref=provider_ref,
            enabled_only=enabled_only,
        )
        manifest, endpoints = await self._provenance_context()
        count_access = getattr(self.store, "count_model_access", None)
        access_counts = await count_access() if count_access is not None else {}
        out = []
        for r in rows:
            shaped = self._serialize_catalog_model(
                r, manifest=manifest, endpoints=endpoints
            )
            # How many users and projects a restricted row lists (the Access
            # dialog reads the names; the grid shows the count).
            shaped["access_count"] = access_counts.get(str(r["id"]), 0)
            out.append(shaped)
        return out

    async def _auto_pin_after_save(self, row: dict[str, Any]) -> dict[str, Any]:
        pinned = await try_auto_pin_required_defaults(
            self.store, usage_ledger=self.usage_ledger
        )
        if ("embedding", row["model_id"]) in pinned:
            # The pin may have saved a measured length after the write.
            return await self.store.get_model(str(row["id"])) or row
        return row

    async def create_catalog_model(self, body: CatalogModelCreate) -> dict[str, Any]:
        """Insert a new catalog row.

        Validates that ``provider_ref`` resolves to an existing transport before
        insert. Returns the created row; raises 409 when the model id is
        already in the catalog under any provider, 422 for a served model id
        that breaks the naming rule (``served_model_problem``).
        """
        await self._validate_catalog_provider_ref(body.provider_kind, body.provider_ref)
        model_id = _normalize_catalog_model_id(
            body.provider_kind, body.provider_ref, body.model_id
        )
        served_model_id = self._normalized_served_model_id(
            body.provider_kind, body.provider_ref, model_id, body.served_model_id
        )
        self._check_served_model(model_id, served_model_id, list(body.capabilities))
        await self._check_row_params({**body.model_dump(), "model_id": model_id})
        await self._refuse_held_model_id(
            model_id, provider_kind=body.provider_kind, provider_ref=body.provider_ref
        )
        if body.access == "restricted":
            await self._refuse_restricting(model_id, list(body.capabilities))
        try:
            row = await self.store.create_model(
                provider_kind=body.provider_kind,
                provider_ref=body.provider_ref,
                model_id=model_id,
                display_label=body.display_label,
                capabilities=body.capabilities,
                family=body.family,
                context_window=body.context_window,
                reasoning_level=body.reasoning_level,
                params_json=body.params_json,
                enabled=body.enabled,
                notes=body.notes,
                source=SOURCE_UI,
                served_model_id=served_model_id,
                access=body.access,
                color=_stored_color(body.color),
            )
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        except Exception as e:
            if "uq_model_provider" in str(e) or "uq_models_model_id" in str(e):
                # A concurrent create took the id after the check above.
                await self._refuse_held_model_id(
                    model_id,
                    provider_kind=body.provider_kind,
                    provider_ref=body.provider_ref,
                )
                raise HTTPException(
                    status_code=409,
                    detail=f"Model id '{model_id}' is already in the catalog.",
                )
            raise
        if row is None:
            raise HTTPException(
                status_code=500, detail="Catalog insert returned no row."
            )
        # The first model for a required capability becomes its default, so
        # a fresh install is ready without a separate Defaults step.
        row = await self._auto_pin_after_save(row)
        manifest, endpoints = await self._provenance_context()
        return self._serialize_catalog_model(
            row, manifest=manifest, endpoints=endpoints
        )

    async def update_catalog_model(
        self, catalog_id: str, body: CatalogModelUpdate
    ) -> dict[str, Any]:
        """Patch a catalog row. Only fields present in the body are written.

        Pass ``null`` to clear an optional column. The validator re-checks the
        transport when ``provider_kind`` or ``provider_ref`` changes.
        """
        fields = body.model_dump(exclude_unset=True)
        existing = None
        if {"model_id", "served_model_id", "capabilities"} & fields.keys():
            existing = await self.store.get_model(catalog_id)
            if existing is None:
                raise HTTPException(status_code=404, detail="Catalog row not found")
        if fields.get("params_json") is not None:
            if existing is None:
                existing = await self.store.get_model(catalog_id)
            if existing is None:
                raise HTTPException(status_code=404, detail="Catalog row not found")
            try:
                validate_routing_params(
                    fields["params_json"],
                    provider_kind=fields.get(
                        "provider_kind", existing["provider_kind"]
                    ),
                )
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc))
        if "provider_kind" in fields or "provider_ref" in fields:
            if existing is None:
                existing = await self.store.get_model(catalog_id)
            if existing is None:
                raise HTTPException(status_code=404, detail="Catalog row not found")
            new_kind = fields.get("provider_kind", existing["provider_kind"])
            new_ref = fields.get("provider_ref", existing["provider_ref"])
            await self._validate_catalog_provider_ref(new_kind, new_ref)
        # Apply the same openrouter/ prefix normalization as create when the
        # model_id is being (re)written. The effective provider_kind/ref may come
        # from this patch or fall back to the existing row.
        if "model_id" in fields:
            if existing is None:
                existing = await self.store.get_model(catalog_id)
                if existing is None:
                    raise HTTPException(status_code=404, detail="Catalog row not found")
            fields["model_id"] = _normalize_catalog_model_id(
                fields.get("provider_kind", existing["provider_kind"]),
                fields.get("provider_ref", existing["provider_ref"]),
                fields["model_id"],
            )
        if {"model_id", "served_model_id", "capabilities"} & fields.keys():
            assert existing is not None
            kind = fields.get("provider_kind", existing["provider_kind"])
            ref = fields.get("provider_ref", existing["provider_ref"])
            model_id = fields.get("model_id", existing["model_id"])
            served_model_id = self._normalized_served_model_id(
                kind,
                ref,
                model_id,
                fields.get("served_model_id", existing.get("served_model_id")),
            )
            if "served_model_id" in fields:
                fields["served_model_id"] = served_model_id
            self._check_served_model(
                model_id,
                served_model_id,
                list(fields.get("capabilities") or existing.get("capabilities") or []),
            )
            if model_id != existing["model_id"]:
                await self._refuse_held_model_id(
                    model_id,
                    provider_kind=kind,
                    provider_ref=ref,
                    catalog_id=catalog_id,
                )
        if {"params_json", "provider_kind", "provider_ref", "capabilities"} & (
            fields.keys()
        ):
            # The stored row was read for each of these but a cleared
            # params_json, which leaves nothing to check.
            await self._check_row_params({**(existing or {}), **fields})
        if {"access", "model_id", "capabilities"} & fields.keys():
            if existing is None:
                existing = await self.store.get_model(catalog_id)
                if existing is None:
                    raise HTTPException(status_code=404, detail="Catalog row not found")
            if fields.get("access", existing.get("access")) == "restricted":
                await self._refuse_restricting(
                    fields.get("model_id", existing["model_id"]),
                    list(
                        fields.get("capabilities") or existing.get("capabilities") or []
                    ),
                )
        if "color" in fields:
            fields["color"] = _stored_color(fields["color"])
        # An admin write is recorded as such; a Helm-reconciled row then shows
        # as overridden until the next `helm upgrade` re-applies it. A colour
        # alone is not: Helm never declares one, so the upgrade would not
        # revert it (as a list-only access change, set_model_access).
        if set(fields) != {"color"}:
            fields["source"] = SOURCE_UI
        try:
            row = await self.store.update_model(catalog_id, **fields)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        except Exception as e:
            if "uq_model_provider" in str(e) or "uq_models_model_id" in str(e):
                raise HTTPException(
                    status_code=409,
                    detail="Update would collide with an existing catalog row.",
                )
            raise
        if row is None:
            raise HTTPException(status_code=404, detail="Catalog row not found")
        # Enabling a row or adding a capability can give a required
        # capability its first model.
        row = await self._auto_pin_after_save(row)
        manifest, endpoints = await self._provenance_context()
        updated = self._serialize_catalog_model(
            row, manifest=manifest, endpoints=endpoints
        )
        renamed = "model_id" in fields and existing["model_id"] != row["model_id"]
        if fields.get("enabled") is False or renamed:
            warning = await self._voices_left_without(existing or row)
            if warning:
                updated["warning"] = warning
        return updated

    async def _voices_left_without(self, row: Mapping[str, Any]) -> str | None:
        """Which voices can no longer speak without this model: a live voice
        model, or one of the three a voice of its own is made of."""
        of_a_voice = {"live_voice", *STAGE_CAPABILITIES.values()}
        if not of_a_voice & set(row.get("capabilities") or []):
            return None
        from orchestrator.services.live.voice_uses import uses_of_voice_model

        uses = await uses_of_voice_model(self.store, row["model_id"])
        if not uses:
            return None
        named = ", ".join(f"{use['label']} ({use['type']})" for use in uses)
        return (
            f"These speak with {row['model_id']} and can no longer: {named}. Their "
            "live jobs will fail until another model is chosen."
        )

    async def _refuse_restricting(self, model_id: str, capabilities: list[str]) -> None:
        """A row may be (or stay) restricted only when it is a model users
        pick and no system default names it (restricted_models.md decisions 4
        and 6): an embedding or rerank row is exempt from both model settings
        (400), and a restricted model can never be a system default (409,
        naming every kind that pins it — ``builder`` too, which Admin →
        Defaults does not show)."""
        if capabilities and set(capabilities) <= set(EXEMPT_CAPABILITIES):
            raise HTTPException(
                status_code=400,
                detail=(
                    "An embedding or rerank model can't be restricted: every "
                    "user may use those"
                ),
            )
        pins = await self.store.list_default_pin_kinds_for_model(model_id)
        if pins:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "model.default_pinned",
                    "message": (
                        f"'{model_id}' is the system default for "
                        f"{', '.join(pins)}; a restricted model can't be a "
                        "system default. Choose another default first."
                    ),
                    "kinds": pins,
                },
            )

    async def get_model_access(self, catalog_id: str) -> dict[str, Any]:
        """Who may use one catalog row: the flag and the list."""
        access = await self.store.get_model_access(catalog_id)
        if access is None:
            raise HTTPException(status_code=404, detail="Catalog row not found")
        return _jsonable_access(access)

    async def set_model_access(
        self, catalog_id: str, body: ModelAccessSet, *, admin: Mapping[str, Any]
    ) -> dict[str, Any]:
        """Write the flag and the list in one transaction. Restricting is
        refused like a PATCH (embedding/rerank-only 400, pinned 409); unknown
        users or projects are refused with 400 naming them."""
        existing = await self.store.get_model(catalog_id)
        if existing is None:
            raise HTTPException(status_code=404, detail="Catalog row not found")
        if body.access == "restricted":
            await self._refuse_restricting(
                existing["model_id"], list(existing.get("capabilities") or [])
            )
        try:
            access = await self.store.set_model_access(
                catalog_id,
                access=body.access,
                user_ids=body.user_ids,
                project_ids=body.project_ids,
                granted_by=str(admin["id"]) if admin.get("id") else None,
            )
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        if access is None:
            raise HTTPException(status_code=404, detail="Catalog row not found")
        if body.access == "everyone" and existing.get("access") == "restricted":
            # An opened row may give a required capability its first default.
            await try_auto_pin_required_defaults(
                self.store, usage_ledger=self.usage_ledger
            )
        return _jsonable_access(access)

    async def delete_catalog_model(self, catalog_id: str) -> dict[str, Any]:
        """Delete a row and warn about defaults that still name it."""
        existing = await self.store.get_model(catalog_id)
        if existing is None:
            raise HTTPException(status_code=404, detail="Catalog row not found")

        referencing_kinds: list[str] = []
        for kind in sorted(VALID_DEFAULT_MODEL_KINDS):
            pin = await self.store.get_default_llm_model(kind)
            if pin == existing["model_id"]:
                referencing_kinds.append(kind)

        voices = await self._voices_left_without(existing)
        deleted = await self.store.delete_model(catalog_id)
        if not deleted:
            raise HTTPException(status_code=404, detail="Catalog row not found")
        pins = (
            f"Choose a new default for {', '.join(referencing_kinds)}. "
            "These defaults still point to the deleted model."
            if referencing_kinds
            else None
        )
        return {
            "status": "deleted",
            "id": catalog_id,
            "warning": " ".join(text for text in (pins, voices) if text) or None,
        }

    async def test_catalog_model(self, catalog_id: str) -> dict[str, Any]:
        """Check the transport, measuring the vector length for embedding rows."""
        from orchestrator.services.llm_endpoint_probe import (
            capability_to_probe,
            measure_embedding_row,
            probe_endpoint_capability,
        )

        row = await self.store.get_model(catalog_id)
        if row is None:
            raise HTTPException(status_code=404, detail="Catalog row not found")

        capability = capability_to_probe(row.get("capabilities"))
        tls = None
        endpoint = None
        if row["provider_kind"] == "endpoint":
            endpoint = await self.store.get_system_llm_endpoint(row["provider_ref"])
            if endpoint is None:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"Catalog row references missing endpoint "
                        f"'{row['provider_ref']}' — repoint or delete."
                    ),
                )
            # The endpoint's rows decide only whether Trust is offered, which
            # matters only for an https:// endpoint.
            rows = (
                await self.store.list_models(
                    provider_kind="endpoint", provider_ref=str(endpoint["id"])
                )
                if endpoint_tls.inspects(endpoint)
                else []
            )
            refusal = endpoint_tls.endpoint_trust_refusal(endpoint, rows)
            tls, may_probe = await endpoint_tls.preflight(
                endpoint,
                trustable=refusal is None,
                refusal=refusal,
            )
            if not may_probe:
                return endpoint_tls.blocked_test_response(endpoint, tls or {})

        if capability == "embedding" or "media_embedding" in (
            row.get("capabilities") or ()
        ):
            result = await measure_embedding_row(
                self.store, row, endpoint=endpoint, usage_ledger=self.usage_ledger
            )
        elif endpoint is not None:
            pin = endpoint_tls.probe_pin(endpoint)
            result = await self.probe(
                base_url=endpoint["base_url"],
                api_key=endpoint.get("api_key"),
                tls_pin=pin,
            )
            if result.status == 404 and capability is not None:
                result = await probe_endpoint_capability(
                    base_url=endpoint["base_url"],
                    api_key=endpoint.get("api_key"),
                    capability=capability,
                    model=row.get("served_model_id") or row["model_id"],
                    tls_pin=pin,
                )
        else:
            key = await self.store.get_system_api_key(row["provider_ref"])
            return {
                "ok": bool(key),
                "status": 200 if key else None,
                "error": None
                if key
                else f"No system_api_keys row for provider '{row['provider_ref']}'.",
                "probe_url": None,
                "tls": None,
            }
        return {
            "ok": result.ok,
            "status": result.status,
            "error": result.error,
            "probe_url": result.probe_url,
            "tls": tls,
        }

    async def list_families(self) -> dict[str, Any]:
        """Return the family keys defined in ``model_config_matrix.yaml`` plus each
        family's default context window.

        Powers the family dropdown on the *Admin → Models* form (so adding a family
        in the YAML doesn't require a frontend rebuild) and the context-window
        field's "family default" placeholder.
        """

        matrix = self.load_settings_matrix(self.get_config_dir())
        families = sorted(k for k in matrix.keys() if isinstance(k, str))
        defaults = {
            fam: self.settings_for_family(fam, "model_max_context_tokens")
            for fam in families
        }
        return {"families": families, "defaults": defaults}

    async def detect_family(self, model_id: str) -> dict[str, str]:
        """Suggest a family for ``model_id`` via the regex matcher.

        Pre-fills the family dropdown on the *Admin → Models* add form and the
        discovery confirmation dialog so admins don't have to memorize the
        mapping. ``source`` is ``"matched"`` for a regex hit and ``"fallback"``
        when no rule matched (the result is ``default`` — works, but quality is
        on the model). Admin can override before saving either way.
        """
        if not model_id or not model_id.strip():
            raise HTTPException(status_code=400, detail="model_id is required")
        detection = self.family_detector(model_id.strip())
        return {
            "family": detection.family,
            "source": detection.source,
        }

    async def list_available_models(
        self, project_id: str | None = None, *, grants: Any = _UNFILTERED
    ) -> dict[str, Any]:
        """List all models from the admin-curated catalog.

        Returns catalog rows grouped by provider/capability:

        - ``groups`` (chat-capability rows, grouped by provider)
        - ``auxiliary_models`` / ``vision_models`` / ``embedding_models`` /
          ``whisper_models`` / ``tts_models`` / ``search_models`` /
          ``fetch_models`` / ``rerank_models`` / ``live_voice_models`` (one
          helper list per capability)

        Every row carries ``configured: true`` because the catalog only
        contains rows whose transport (system_api_keys row or system endpoint)
        is admin-managed. The legacy strategic+tactical preset bundle was
        removed in chunk 7 of the models_yaml_removal work — the job-create
        UX picks strategic and tactical models individually now.

        ``grants`` (restricted_models.md § What users see): the caller's
        grants for the scope asked for. A chat or helper row the caller may not
        use is left out — hidden, not greyed (decision 3); embedding and rerank
        rows are always listed (decision 4). ``filtered`` says whether anything
        was left out, so the empty-catalog banner can tell "nothing for you"
        from "nothing configured". The default lists everything (an admin, or
        a caller that resolved no grants).
        """
        _ = project_id  # the scope arrives already resolved into ``grants``
        check = grants is not _UNFILTERED
        hidden = False

        # Catalog rows joined to transport (only enabled rows surface).
        catalog_rows = await self.store.list_models(enabled_only=True)
        system_endpoints = await self.store.list_system_llm_endpoints()
        endpoint_label_by_id: dict[str, str] = {
            str(e["id"]): e["label"] for e in system_endpoints
        }

        # Build (provider_kind, provider_ref) → group payload.
        groups_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        auxiliary: list[dict[str, Any]] = []
        vision: list[dict[str, Any]] = []
        embedding: list[dict[str, Any]] = []
        whisper: list[dict[str, Any]] = []
        tts: list[dict[str, Any]] = []
        search: list[dict[str, Any]] = []
        fetch: list[dict[str, Any]] = []
        rerank: list[dict[str, Any]] = []
        live_voice: list[dict[str, Any]] = []
        image_generation: list[dict[str, Any]] = []

        configured_providers: set[str] = set()

        from shared.runtime.core.loader import session_follow_up_for_family
        from shared.runtime.core.model_registry import family_of

        follow_up_by_model: dict[str, str] = {}
        for row in catalog_rows:
            kind = row["provider_kind"]
            ref = row["provider_ref"]
            # Fan-out: under the array model one row contributes to every
            # capability bucket it claims. A multimodal chat row registered as
            # ['chat','auxiliary','vision'] surfaces in the chat groups AND
            # auxiliary_models AND vision_models simultaneously — which is
            # exactly the operator intent (one physical model serves all three).
            capabilities_set = set(row.get("capabilities") or [])
            if only_for_voices(row.get("params_json")):
                # Listed where a voice is put together (services/live).
                continue
            helper_entry = {
                "id": row["model_id"],
                "label": row["display_label"],
                "configured": True,
            }
            if check and not model_allowed(row["model_id"], grants):
                # Only the exempt buckets still list it.
                if capabilities_set - set(EXEMPT_CAPABILITIES):
                    hidden = True
                if "embedding" in capabilities_set:
                    embedding.append(helper_entry)
                if "rerank" in capabilities_set:
                    rerank.append(helper_entry)
                continue
            if "auxiliary" in capabilities_set:
                auxiliary.append(helper_entry)
            if "vision" in capabilities_set:
                vision.append(helper_entry)
            if "embedding" in capabilities_set:
                embedding.append(helper_entry)
            if "whisper" in capabilities_set:
                whisper.append(helper_entry)
            if "tts" in capabilities_set:
                tts.append(helper_entry)
            if "search" in capabilities_set:
                search.append(helper_entry)
            if "fetch" in capabilities_set:
                fetch.append(helper_entry)
            if "rerank" in capabilities_set:
                rerank.append(helper_entry)
            if "live_voice" in capabilities_set:
                live_voice.append(helper_entry)
            if "image_generation" in capabilities_set:
                image_generation.append(helper_entry)
            # Chat-only path: register the row in its provider group. Embedding-/
            # whisper-/tts-only rows skip this path so the chat dropdowns don't
            # show non-chat models.
            if "chat" not in capabilities_set:
                continue
            key = (kind, ref)
            group = groups_by_key.get(key)
            if group is None:
                if kind == "system":
                    group_name = ref.title() if ref.islower() else ref
                    provider_tag = ref
                    configured_providers.add(ref)
                    group = {
                        "group": group_name,
                        "provider": provider_tag,
                        "configured": True,
                        "models": [],
                        "labels": {},
                    }
                else:  # endpoint
                    label = endpoint_label_by_id.get(ref, f"endpoint:{ref[:8]}")
                    group = {
                        "group": f"System: {label}",
                        "provider": "system",
                        "endpoint_id": ref,
                        "configured": True,
                        "models": [],
                        "labels": {},
                    }
                groups_by_key[key] = group
            group["models"].append(row["model_id"])
            mid = row["model_id"]
            follow_up_by_model[mid] = session_follow_up_for_family(
                row.get("family") or family_of(mid)
            )
            # The picker's option text; `models` stays a list of ids for the
            # API and MCP callers that read it.
            group["labels"][row["model_id"]] = row["display_label"]

        groups = list(groups_by_key.values())

        # Per-model reasoning capability (family-derived) so the Cockpit reasoning
        # control is driven by the catalog instead of hardcoded client logic. The
        # single source of truth is config/model_config_matrix.yaml's `reasoning`
        # block per family. See knowledge-base/knowledge/features/family_centered_reasoning.md.

        reasoning_by_model: dict[str, dict[str, Any]] = {}
        for group in groups:
            for mid in group["models"]:
                if mid in reasoning_by_model:
                    continue
                cap = self.reasoning_capability(mid)
                reasoning_by_model[mid] = {
                    "method": cap.get("method", "none"),
                    "default": cap.get("default"),
                    "options": list(cap.get("options") or []),
                }

        return {
            "groups": groups,
            "auxiliary_models": auxiliary,
            "vision_models": vision,
            "whisper_models": whisper,
            "tts_models": tts,
            "search_models": search,
            "fetch_models": fetch,
            "embedding_models": embedding,
            "rerank_models": rerank,
            "live_voice_models": live_voice,
            "image_generation_models": image_generation,
            "configured_providers": sorted(configured_providers),
            "filtered": hidden,
            "reasoning_by_model": reasoning_by_model,
            "follow_up_by_model": follow_up_by_model,
        }

    async def reload_model_catalog(self) -> dict[str, str]:
        """No-op kept for backward compat with cockpit clients that still POST.

        Catalog rows live in the DB and ``/api/models`` queries them fresh on
        every call — there is no cache to invalidate. The YAML fallback
        registry that this endpoint used to bounce was deleted in chunk 6;
        the legacy YAML projection cache it then bounced was deleted in
        chunk 7.
        """
        return {"status": "reloaded"}
