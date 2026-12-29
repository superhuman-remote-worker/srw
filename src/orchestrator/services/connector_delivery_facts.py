"""What a start delivered of each connector, as facts a run record can keep.

The delivered connector list is never stored: every start re-reads the live
rows and builds the wire entries in memory, and those entries carry the raw
connection URL, decrypted credentials and lease tokens. So a fact is never a
copy of a wire entry. It is built from an allowlist of fields of the
resolved row, its driver and the finished entry, inside the one builder every
lane uses (``agent_datasource_payload.build_datasources_payload_with_facts``),
and no field can hold a credential, URL userinfo, a lease token or the
``cli_hint`` text (only ``cli_hint_present``).

One fact per resolved row, delivered or not, then one per knowledge base the
start added without a selection (``implied``). Its fields, in this order:

* ``connector_id``, ``name_seen`` (the name the agent knows it by), ``name``,
  ``tool_name``, ``type``;
* ``driver``, ``plane``: the driver the agent binds the entry with (a
  repository bound through the git swap driver is the swap's; a registered
  image driver's connector names its registration's driver once its binding
  is delivered);
* ``delivered`` and ``not_delivered`` (one of :data:`NOT_DELIVERED`), ``notice``
  (what an entry says it is missing: a git swap fallback, a session's "Not
  delivered" bind notice), ``implied`` (why an unselected knowledge base was
  added);
* ``read_only`` (the level the entry binds at) and ``read_only_parts``:
  ``link`` (the project link; ``None`` without one), ``creator`` (the
  connector creator's tag) and ``job`` (a job's WebDAV override);
* ``access``: the level the agent binds the entry at, by the agent's own rule;
* ``description_seen`` and ``description_source`` (one of
  :data:`DESCRIPTION_SOURCES`; ``None`` when nothing was delivered or the row
  did not say where its description came from);
* ``endpoint`` (``scheme://host[:port]`` only), ``config`` (the Connector
  resource's config: never a secret), ``default_branch``,
  ``cli_hint_present``;
* ``policy_revision``, ``row_updated_at``, ``resource_version``,
  ``resource_revision``, ``secret_version``, ``secret_updated_at``,
  ``credential_source`` (``resource_secret`` / ``row``), as the credential
  read stamped them;
* ``images`` (the driver images a lease or a binding ran it on, each with
  ``source: "pinned"``) and ``lease_owner`` (the execution whose lease or
  binding it was, when that is not the one delivering: a child job on its
  parent's workspace).

A fact that could not be built keeps the identity fields and says why in
``capture_error``; recording never fails a start.

How a start seam assembles the list (the lease step changes entries in place,
so what it decided reaches the facts through its sink, by connector id)::

    payload, facts = build_datasources_payload_with_facts(rows, dependencies=...)
    payload = await with_implied_project_knowledge(payload, ...)
    delivery: dict[str, dict] = {}
    await deliver_connector_leases_with(db, payload, owner=owner, facts=delivery)
    connectors = finish_connector_facts(facts, payload=payload, delivery=delivery)
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any
from uuid import UUID

from orchestrator.services.implied_project_knowledge import IMPLIED_KEY
from orchestrator.services.manifest_connectors import (
    connector_config,
    connector_endpoint,
    declared_config,
)
from shared.connectors.builtin import (
    EMAIL_SPEC,
    GIT_SWAP_SPEC,
    MCP_SPEC,
    driver_spec_for_row,
    git_swap_entry,
    mcp_spec_for,
    spec_for_type,
)
from shared.connectors.contract import (
    bound_read_only,
    connector_read_only,
    effective_access,
)
from shared.connectors.platform import connector_name_for_agent
from shared.datasource_policy import email_effective_access

logger = logging.getLogger(__name__)

#: Why a selected connector reached the agent as no entry.
DEPLOYMENT_GATE_OFF = "deployment_gate_off"
STDIO_RETIRED = "stdio_retired"
OVER_PER_EXECUTION_LIMIT = "over_per_execution_limit"
DELIVERED_BY_MOUNT = "delivered_by_mount"
DELIVERED_AS_CHECKOUT = "delivered_as_checkout"
DELIVERED_AS_MEMORY = "delivered_as_memory"
NO_ENTRY = "no_entry"
#: A driver's own refusal that none of the above names (a driver added later).
RUNTIME_NOT_ALLOWED = "runtime_not_allowed"
NOT_DELIVERED: tuple[str, ...] = (
    DEPLOYMENT_GATE_OFF,
    STDIO_RETIRED,
    OVER_PER_EXECUTION_LIMIT,
    DELIVERED_BY_MOUNT,
    DELIVERED_AS_CHECKOUT,
    DELIVERED_AS_MEMORY,
    NO_ENTRY,
    RUNTIME_NOT_ALLOWED,
)

PROJECT_NOTE = "project_note"
CONNECTOR = "connector"
NONE = "none"
DESCRIPTION_SOURCES: tuple[str, ...] = (PROJECT_NOTE, CONNECTOR, NONE)

#: Row keys the resolvers and the credential read stamp for these facts;
#: ``payload_entry`` picks its keys, so none of them reaches the wire.
PROJECT_NOTE_KEY = "_project_note"
LINK_READ_ONLY_KEY = "_link_read_only"
JOB_READ_ONLY_KEY = "_job_read_only"

#: An image's source: SRW launched the driver by this digest itself.
PINNED = "pinned"

#: What the lease step may decide again for an entry it changed.
_BINDING_KEYS = ("driver", "plane", "access", "notice")
_MISSING: Any = object()


# =============================================================================
# Small pure helpers
# =============================================================================


def _iso(value: Any) -> str | None:
    if isinstance(value, datetime):
        return value.isoformat()
    return None if value is None else str(value)


def _int(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _str(value: Any) -> str | None:
    return None if value is None else str(value)


def canonical_connector_id(value: Any) -> str | None:
    """A connector id as text, lowercase and hyphenated (a payload may carry
    it in another case); ``None`` for no id."""
    if value is None or value == "":
        return None
    try:
        return str(UUID(str(value)))
    except ValueError:
        return str(value)


def parsed_credentials(row: Mapping[str, Any]) -> Any:
    """A row's credentials as the payload parses them: a JSON string becomes
    its object, an unparseable one nothing."""
    credentials = row.get("credentials") or {}
    if isinstance(credentials, str):
        try:
            return json.loads(credentials)
        except (json.JSONDecodeError, ValueError):
            return {}
    return credentials


def withheld_reason(driver: Any, row: Mapping[str, Any], gates: Any) -> str:
    """Why ``driver`` does not let ``row`` reach an agent at all
    (``runtime_allowed`` said no): the deployment gate it names is off, the
    driver delivers by mount or by a copy into the job's repository, or the
    row is a stored stdio MCP server, which is retired."""
    spec = driver.spec
    gate = spec.deployment_gate
    if gate:
        try:
            gate_on = gates.enabled(gate)
        except ValueError:
            gate_on = True
        if not gate_on:
            return DEPLOYMENT_GATE_OFF
    forms = spec.delivery_forms
    if "cloud_mount" in forms or "cloud_remote" in forms:
        return DELIVERED_BY_MOUNT
    if "cloud_checkout" in forms:
        return DELIVERED_AS_CHECKOUT
    if "memory" in forms:
        return DELIVERED_AS_MEMORY
    if row.get("type") == MCP_SPEC.legacy_type:
        credentials = parsed_credentials(row)
        if not isinstance(credentials, Mapping):
            credentials = {}
        if mcp_spec_for(credentials) is MCP_SPEC:
            return STDIO_RETIRED
    return RUNTIME_NOT_ALLOWED


# =============================================================================
# One entry, one row
# =============================================================================


def entry_binding_facts(entry: Mapping[str, Any]) -> dict[str, Any]:
    """How the agent binds one wire entry: its driver and plane, its access
    level and what the entry says it is missing.

    The agent's own rule (``agent.connectors.legacy.binding_from_legacy_entry``):
    the access is the routing spec's (the git swap driver's for a repository
    bound through it, else the type's); email's is its tier
    (``email_effective_access``, which its tools follow); the driver is the
    row's own (a remote MCP server's is ``srw.mcp-remote/v1``). An entry no
    built-in spec serves binds at no level.
    """
    routing = (
        GIT_SWAP_SPEC if git_swap_entry(entry) else spec_for_type(entry.get("type"))
    )
    named = driver_spec_for_row(entry) or routing
    if routing is None:
        access = None
    elif entry.get("type") == EMAIL_SPEC.legacy_type:
        access = email_effective_access(dict(entry))
    else:
        access = effective_access(entry, routing)
    return {
        "driver": named.name if named is not None else None,
        "plane": named.plane if named is not None else None,
        "access": access,
        "notice": _entry_notice(entry),
    }


def _entry_notice(entry: Mapping[str, Any]) -> str | None:
    """A git swap candidate's reason for its fallback (SRW's fixed text)."""
    block = entry.get("git_swap")
    if isinstance(block, Mapping):
        for key in ("unavailable", "fallback"):
            if isinstance(block.get(key), str):
                return block[key]
    return None


def _link_read_only(row: Mapping[str, Any]) -> bool | None:
    link = row.get(LINK_READ_ONLY_KEY, row.get("project_read_only"))
    return None if link is None else bool(link)


def _description_source(
    row: Mapping[str, Any], seen: Any, *, delivered: bool
) -> str | None:
    """Where the description the agent saw came from: the project's note on
    the link wins, else the connector's own (SQL's
    ``connector_description_for_agent_sql``). ``None`` when nothing was
    delivered, or a row without the note cannot tell a note from the
    connector's description."""
    if not delivered:
        return None
    note = row.get(PROJECT_NOTE_KEY, _MISSING)
    if isinstance(note, str) and note.strip():
        return PROJECT_NOTE
    if not seen:
        return NONE
    return None if note is _MISSING else CONNECTOR


def _resource_config(
    row: Mapping[str, Any], driver: Any, credentials: Any, registry: Any
) -> dict[str, Any]:
    """The row's Connector config, as the write-through stores it in the
    resource (``manifest_connectors.persist_connector_resource``): the row's
    config, its endpoint and default branch where the driver declares them,
    and what the driver says of its credentials is not secret."""
    credentials = credentials if isinstance(credentials, Mapping) else {}
    if driver is None:
        return connector_config(row, {}, declared=frozenset())
    named = None
    get = getattr(registry, "get", None)
    if callable(get):
        named = get(driver.resource_driver(credentials))
    return connector_config(
        row,
        driver.credential_config(credentials),
        declared=declared_config(named.spec if named is not None else driver.spec),
    )


def _identity(row: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "connector_id": canonical_connector_id(row.get("id")),
        "name_seen": connector_name_for_agent(row),
        "name": _str(row.get("name")),
        "tool_name": _str(row.get("tool_name")),
        "type": _str(row.get("type")),
    }


def row_fact(
    row: Mapping[str, Any],
    *,
    entry: Mapping[str, Any] | None,
    reason: str | None,
    driver: Any,
    registry: Any = None,
) -> dict[str, Any]:
    """The fact of one resolved row: delivered as ``entry``, or not for
    ``reason``.

    ``row`` is the row as the resolver and the credential read returned it
    (before the payload folds the creator's tag into its link);
    ``driver`` the installed driver of its type (``None``: forwarded as
    stored). Never raises: a fact that cannot be built keeps its identity
    and says why.
    """
    try:
        return _row_fact(
            row, entry=entry, reason=reason, driver=driver, registry=registry
        )
    except Exception as exc:
        logger.warning(
            "The delivery facts of connector %s could not be built (%s)",
            row.get("id"),
            type(exc).__name__,
        )
        return {
            **_identity(row),
            "delivered": entry is not None,
            "not_delivered": reason,
            "capture_error": type(exc).__name__,
        }


def _row_fact(
    row: Mapping[str, Any],
    *,
    entry: Mapping[str, Any] | None,
    reason: str | None,
    driver: Any,
    registry: Any,
) -> dict[str, Any]:
    credentials = parsed_credentials(row)
    delivered = entry is not None
    if delivered:
        binding = entry_binding_facts(entry)
        read_only = bool(entry.get("project_read_only"))
        seen = entry.get("description")
    else:
        # The driver the row would have been bound with; an entry it never
        # became binds at no level.
        named = driver_spec_for_row(
            {"type": row.get("type"), "credentials": credentials}
        )
        if named is None and driver is not None:
            named = driver.spec
        binding = {
            "driver": named.name if named is not None else None,
            "plane": named.plane if named is not None else None,
            "access": None,
            "notice": None,
        }
        read_only = bound_read_only(row)
        seen = None
    return {
        **_identity(row),
        "driver": binding["driver"],
        "plane": binding["plane"],
        "delivered": delivered,
        "not_delivered": None if delivered else (reason or NO_ENTRY),
        "notice": binding["notice"],
        "implied": None,
        "read_only": read_only,
        "read_only_parts": {
            "link": _link_read_only(row),
            "creator": connector_read_only(row),
            "job": bool(row.get(JOB_READ_ONLY_KEY, False)),
        },
        "access": binding["access"],
        "description_seen": _str(seen),
        "description_source": _description_source(row, seen, delivered=delivered),
        "endpoint": connector_endpoint(row.get("connection_url")),
        "config": _resource_config(row, driver, credentials, registry),
        "default_branch": _str(row.get("default_branch") or None),
        "cli_hint_present": bool(row.get("cli_hint")),
        "policy_revision": _int(row.get("policy_revision")),
        "row_updated_at": _iso(row.get("updated_at")),
        "resource_version": _int(row.get("_resource_version")),
        "resource_revision": _str(row.get("_resource_revision")),
        "secret_version": _int(row.get("_secret_version")),
        "secret_updated_at": _iso(row.get("_secret_updated_at")),
        "credential_source": _str(row.get("_credential_source")),
        "images": [],
        "lease_owner": None,
    }


def implied_fact(entry: Mapping[str, Any]) -> dict[str, Any]:
    """The fact of a knowledge base a start added without a selection
    (``implied_project_knowledge``): no row stands for it, so it is built
    from its entry, which SRW composed and which holds no credential."""
    binding = entry_binding_facts(entry)
    seen = entry.get("description")
    return {
        "connector_id": canonical_connector_id(entry.get("datasource_id")),
        "name_seen": _str(entry.get("name")),
        "name": _str(entry.get("name")),
        "tool_name": None,
        "type": _str(entry.get("type")),
        "driver": binding["driver"],
        "plane": binding["plane"],
        "delivered": True,
        "not_delivered": None,
        "notice": binding["notice"],
        "implied": _str(entry.get(IMPLIED_KEY)),
        "read_only": bool(entry.get("project_read_only")),
        "read_only_parts": None,
        "access": binding["access"],
        "description_seen": _str(seen),
        "description_source": CONNECTOR if seen else NONE,
        "endpoint": None,
        "config": connector_config(entry, {}, declared=frozenset()),
        "default_branch": None,
        "cli_hint_present": False,
        "policy_revision": None,
        "row_updated_at": None,
        "resource_version": None,
        "resource_revision": None,
        "secret_version": None,
        "secret_updated_at": None,
        "credential_source": None,
        "images": [],
        "lease_owner": None,
    }


# =============================================================================
# The lease step's sink
# =============================================================================


def delivery_record(
    facts: dict[str, dict[str, Any]], connector_id: Any, owner: Any
) -> dict[str, Any]:
    """The sink's record of one connector for the execution delivering it.

    A child job on its parent's workspace delivers under its parent's lease
    owner (``LeaseOwner.borrowed_by``); the record names the delivering
    execution and that owner apart, so its images are the child's start's,
    whoever's lease they run under.
    """
    key = canonical_connector_id(connector_id) or ""
    record = facts.setdefault(key, {})
    record.setdefault(
        "execution", {"kind": owner.kind, "id": str(owner.borrowed_by or owner.id)}
    )
    record.setdefault("lease_owner", {"kind": owner.kind, "id": str(owner.id)})
    record.setdefault("images", [])
    return record


def record_binding(
    facts: dict[str, dict[str, Any]], entry: Mapping[str, Any], owner: Any
) -> None:
    """What the lease step decided of an entry's binding (a git swap served,
    or on its fallback), from the entry as it leaves."""
    connector_id = canonical_connector_id(entry.get("datasource_id"))
    if connector_id is None:
        return
    delivery_record(facts, connector_id, owner).update(entry_binding_facts(entry))


def record_notice(
    facts: dict[str, dict[str, Any]], connector_id: Any, owner: Any, notice: str
) -> None:
    delivery_record(facts, connector_id, owner)["notice"] = notice


def service_image_fact(
    *, driver: str, digest: str, image: Any, protocol_version: str
) -> dict[str, Any]:
    """A service-plane driver's image: the digest its binding runs on, and
    the reference that digest was resolved from (``image_for_digest``;
    ``None`` when that record could not be read)."""
    return {
        "role": "service_driver",
        "driver": driver,
        "registration_id": None,
        "image_reference": _str(getattr(image, "reference", None)),
        "image_digest": digest,
        "spec_hash": _str(getattr(image, "spec_hash", None)),
        "protocol_version": _str(
            getattr(image, "protocol_version", None) or protocol_version
        ),
        "image_stale": bool(getattr(image, "stale", False)),
        "bound_at": None,
        "source": PINNED,
    }


def binding_image_fact(row: Mapping[str, Any]) -> dict[str, Any]:
    """A registered image driver's image, from the bound binding delivered
    (``connector_bind_time._LATEST``), copied because bindings are deleted
    30 days after they end."""
    registration = row.get("registration_id")
    return {
        "role": "bind_time_driver",
        "driver": _str(row.get("driver")),
        "registration_id": _str(registration),
        "image_reference": _str(row.get("image_reference")),
        "image_digest": _str(row.get("image_digest")),
        "spec_hash": _str(row.get("spec_hash")),
        "protocol_version": _str(row.get("protocol_version")),
        "image_stale": bool(row.get("image_stale")),
        "bound_at": _iso(row.get("bound_at")),
        "source": PINNED,
    }


# =============================================================================
# The list a start records
# =============================================================================


def finish_connector_facts(
    facts: Sequence[Mapping[str, Any]],
    *,
    payload: Sequence[Any] | None = None,
    delivery: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """The connector list one start records. Pure; the inputs are untouched.

    ``facts`` is what ``build_datasources_payload_with_facts`` returned,
    ``payload`` the entries as they were sent (a knowledge base
    ``with_implied_project_knowledge`` added gets its fact here) and
    ``delivery`` the sink ``deliver_connector_leases`` filled. The sink is
    merged by connector id: its images, the binding the lease step decided
    for an entry it changed (a git swap's driver, access and notice; a
    registered driver's own name), and the lease owner when the start ran on
    another execution's lease.
    """
    finished = [dict(fact) for fact in facts]
    for entry in payload or ():
        if isinstance(entry, Mapping) and entry.get(IMPLIED_KEY):
            finished.append(implied_fact(entry))
    by_id = {
        canonical_connector_id(key): value for key, value in (delivery or {}).items()
    }
    for fact in finished:
        record = by_id.get(canonical_connector_id(fact.get("connector_id")))
        if not record:
            continue
        for key in _BINDING_KEYS:
            if key in record:
                fact[key] = record[key]
        fact["images"] = [dict(image) for image in record.get("images") or ()]
        owner, execution = record.get("lease_owner"), record.get("execution")
        if owner and owner != execution:
            fact["lease_owner"] = dict(owner)
    return finished


__all__ = [
    "CONNECTOR",
    "DELIVERED_AS_CHECKOUT",
    "DELIVERED_AS_MEMORY",
    "DELIVERED_BY_MOUNT",
    "DEPLOYMENT_GATE_OFF",
    "DESCRIPTION_SOURCES",
    "JOB_READ_ONLY_KEY",
    "LINK_READ_ONLY_KEY",
    "NONE",
    "NOT_DELIVERED",
    "NO_ENTRY",
    "OVER_PER_EXECUTION_LIMIT",
    "PINNED",
    "PROJECT_NOTE",
    "PROJECT_NOTE_KEY",
    "RUNTIME_NOT_ALLOWED",
    "STDIO_RETIRED",
    "binding_image_fact",
    "canonical_connector_id",
    "delivery_record",
    "entry_binding_facts",
    "finish_connector_facts",
    "implied_fact",
    "parsed_credentials",
    "record_binding",
    "record_notice",
    "row_fact",
    "service_image_fact",
    "withheld_reason",
]
