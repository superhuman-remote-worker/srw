"""Datasource payload construction for an agent bundle (worker and session).

Extracted verbatim from ``orchestrator.main`` (R1.B05 lane J, census group
``J_assignment``). These four helpers are the *only* place a resolved connector
row is turned into something an agent receives, and both preparation paths use
them: the worker bundle (``_build_job_start_request``) and the session attach
payload (``_assemble_session_attach_payload`` / ``_resolve_thread_datasources``,
root-owned). That shared use is why they live in one module rather than being
duplicated per lane — the two boundaries previously disagreed about read-write
managed connectors, and a second copy is how that recurs.

What one row becomes is its connector driver's ``bind``
(``orchestrator.services.connector_drivers``); this module walks the rows,
applies the drivers' deployment gates and per-execution limits, and keeps
the wire format.

It is also where a connector creator's read-only tag joins the project link
(connector drivers decisions 31 and 32): every forwarded row carries the
stricter of the two as ``project_read_only``, so the drivers, the tool
categories, the credential leases and the agent all bind it at one level.
The wire key keeps its name, since agent images roll independently.

What is deliberately NOT here: connector authorization. ``datasource_policy``
remains the authority for whether a selection may be attached at all, and the
job-side reauthorization lives in ``job_datasource_selection``. This module
assumes it was handed an already-authorized, exactly-resolved set and only
decides what of it crosses the wire.

The deployment gate (``MCP_DATASOURCES_ENABLED``) arrives as an injected
callable rather than being read here, so a test that steers the gate on the
application module still steers this module.

The run record's connector facts are built here too, in the same loop as the
entries (:func:`build_datasources_payload_with_facts`), from the row, its
driver and the entry, never from a copy of the entry
(``connector_delivery_facts``).
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any, Callable

from orchestrator.services import connector_delivery_facts
from orchestrator.services.connector_credential_leases import (
    harness_credentials,
    lease_spec,
)
from orchestrator.services.connector_drivers import ConnectorDriverRegistry
from orchestrator.services.connector_drivers.base import (
    BindContext,
    DeploymentGates,
    SupportsWorkspaceSshIdentity,
    payload_entry,
)
from orchestrator.services.connector_drivers.workspace_ssh import (
    WorkspaceSshConnectorError,
)
from shared.connectors.builtin import GIT_SWAP_SPEC
from shared.connectors.contract import bound_read_only
from shared.connectors.git_swap import FALLBACK_TOKEN_IN_URL
from shared.datasource_policy import datasource_tool_categories

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class DatasourcePayloadDependencies:
    """Per-invocation collaborators for the agent datasource payload.

    ``mcp_datasources_enabled`` is a callable, not a boolean: the
    deployment gate it reads is evaluated per call by the application, so a
    monkeypatched gate is observed here too.
    """

    logger: logging.Logger
    mcp_datasources_enabled: Callable[[], bool]
    #: The application's installed connector drivers.
    connector_drivers: ConnectorDriverRegistry
    #: The deployment's default SSH host-key pins, as known_hosts
    #: text, for SSH connectors without a pin of their own. Both the
    #: ``ssh_identity`` descriptor and the delivered identity read it
    #: here, so they always agree.
    workspace_ssh_known_hosts: Callable[[], str]
    #: What a token repository gets when the git swap driver cannot serve it
    #: (``connectors.drivers.gitSwap.fallback``, C3): ``token-in-url`` (the
    #: delivery before C3) or ``refuse``. Read per call, as the gates are.
    git_swap_fallback: Callable[[], str] = lambda: FALLBACK_TOKEN_IN_URL

    def deployment_gates(self) -> DeploymentGates:
        return DeploymentGates(
            mcp_datasources_enabled=self.mcp_datasources_enabled,
        )


def forwarding_decisions(
    datasources: list[dict[str, Any]] | None,
    *,
    dependencies: DatasourcePayloadDependencies,
    log_skipped: bool = False,
) -> list[tuple[dict[str, Any], str | None]]:
    """Each resolved row, in order, with why it is not forwarded (``None``:
    it is; the reasons are ``connector_delivery_facts.NOT_DELIVERED``).

    A row whose driver does not let it reach an agent here is left out: its
    deployment gate is off, it is delivered by a mount or a copy instead of
    an entry, or it is a retired stdio MCP server. A driver that allows only
    so many connectors per execution (email: one, because the agent keys
    connections by type) keeps the first ones. A stored type no driver
    serves is forwarded as stored. The row is returned as given: the
    read-only copy is :func:`forwarded_datasources`'.
    """
    gates = dependencies.deployment_gates()
    decisions: list[tuple[dict[str, Any], str | None]] = []
    bound_per_driver: dict[str, int] = {}
    for ds in datasources or []:
        driver = dependencies.connector_drivers.for_type(ds.get("type"))
        if driver is not None:
            if not driver.runtime_allowed(ds, gates):
                reason = connector_delivery_facts.withheld_reason(driver, ds, gates)
                if (
                    log_skipped
                    and reason == connector_delivery_facts.DEPLOYMENT_GATE_OFF
                ):
                    # A selected connector the installation switched off
                    # runs nowhere; say so once per delivery. The module's
                    # logger: the injected one's lines are pinned with the
                    # payload (tests/test_connector_goldens_payload.py).
                    logger.warning(
                        "Connector %s (%s) is not delivered: this deployment has "
                        "its %s gate off",
                        ds.get("id"),
                        ds.get("type"),
                        driver.spec.deployment_gate,
                    )
                decisions.append((ds, reason))
                continue
            limit = driver.spec.max_per_execution
            if limit is not None:
                bound = bound_per_driver.get(driver.spec.name, 0)
                if bound >= limit:
                    if log_skipped:
                        ds_type = ds["type"]
                        dependencies.logger.warning(
                            "Skipping additional %s datasource %r: only %s %s "
                            "datasource per job/session is supported",
                            ds_type,
                            ds.get("name"),
                            "one" if limit == 1 else limit,
                            ds_type,
                        )
                    decisions.append(
                        (ds, connector_delivery_facts.OVER_PER_EXECUTION_LIMIT)
                    )
                    continue
                bound_per_driver[driver.spec.name] = bound + 1
        decisions.append((ds, None))
    return decisions


def _bound_copy(ds: dict[str, Any]) -> dict[str, Any]:
    """``ds`` as forwarded: a copy whose ``project_read_only`` is set when
    its creator's tag makes it read-only (:func:`bound_read_only`)."""
    if bound_read_only(ds) and not ds.get("project_read_only"):
        return {**ds, "project_read_only": True}
    return ds


def forwarded_datasources(
    datasources: list[dict[str, Any]] | None,
    *,
    dependencies: DatasourcePayloadDependencies,
    log_skipped: bool = False,
) -> list[dict[str, Any]]:
    """The resolved rows an agent receives, in order
    (:func:`forwarding_decisions`).

    Both the payload and the tool categories are built from this, so a tool
    tier is only granted for a connector that is delivered.

    A row its creator tagged read-only is forwarded as a copy whose
    ``project_read_only`` is set (:func:`bound_read_only`): a read-write or
    missing project link never lifts the tag, for whoever runs it.
    """
    return [
        _bound_copy(ds)
        for ds, reason in forwarding_decisions(
            datasources, dependencies=dependencies, log_skipped=log_skipped
        )
        if reason is None
    ]


def build_datasource_tool_override(
    datasources: list[dict[str, Any]],
    config_override: dict[str, Any] | None,
    *,
    dependencies: DatasourcePayloadDependencies,
) -> dict[str, Any]:
    """Inject/strip database tool categories based on attached datasources.

    For each known datasource type, if a datasource is attached, the corresponding
    tool category is injected. If not attached, the category is set to an empty list.
    This ensures the agent only has database tools for databases that are actually
    connected.

    Args:
        datasources: List of resolved datasource dicts (from resolve_datasources_for_job)
        config_override: Existing config override dict (may be None)

    Returns:
        Updated config override dict with tool categories adjusted
    """
    override = dict(config_override or {})
    tools_override = dict(override.get("tools", {}))
    # Shared single source of truth with the agent's session attach path
    # (they previously disagreed on read-write managed connectors). Email is
    # tier-keyed inside the shared map (EMAIL_TIER_TOOLS keyed by
    # config.access, clamped by project_read_only). The categories come from
    # the rows the agent actually receives, so a second mailbox the payload
    # leaves out cannot raise the email tier of the one it forwards, and a
    # creator's read-only tag clamps them as it clamps the payload.
    forwarded = forwarded_datasources(datasources, dependencies=dependencies)
    tools_override.update(datasource_tool_categories(forwarded))
    override["tools"] = tools_override
    return override


def apply_cloud_storage_override(
    resolved_ds: list[dict[str, Any]], job_context: dict[str, Any]
) -> None:
    """Apply a job's cloud_storage_read_only to its WebDAV datasources.

    The key is the job creator's, unchecked at admission, so it can only
    tighten: a WebDAV connector is read-only when its project link is or the
    job asks for it. A job cannot lift a read-only link the project owner set,
    nor the connector creator's read-only tag, which the payload applies
    after this (:func:`forwarded_datasources`). Mutates resolved_ds in place.

    The link as resolved and the job's own ask stay on the row beside it,
    for the delivery facts (``connector_delivery_facts``; no underscore key
    reaches the wire).
    """
    override = job_context.get("cloud_storage_read_only")
    if override is None:
        return
    for ds in resolved_ds:
        if ds["type"] == "webdav":
            ds.setdefault(
                connector_delivery_facts.LINK_READ_ONLY_KEY, ds.get("project_read_only")
            )
            ds[connector_delivery_facts.JOB_READ_ONLY_KEY] = bool(override)
            ds["project_read_only"] = bool(ds.get("project_read_only")) or bool(
                override
            )


def build_datasources_payload(
    resolved_ds: list[dict[str, Any]],
    *,
    dependencies: DatasourcePayloadDependencies,
    facts: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]] | None:
    """Build the datasources payload for sending to the agent.

    Each forwarded row's driver (:func:`forwarded_datasources`) binds it to
    the entry the agent receives (or to nothing); internal fields such as the
    row's id, job and timestamps stay behind.  Rows over a driver's
    per-execution limit are skipped with a warning.

    Args:
        resolved_ds: List of resolved datasource dicts from the database
        facts: A start's run record sink: each row's connector fact is
            appended to it, as :func:`build_datasources_payload_with_facts`
            returns them. The payload is the same with or without it.

    Returns:
        List of datasource dicts for the agent, or None if empty
    """
    return _build_payload(resolved_ds, dependencies=dependencies, facts=facts)


def build_datasources_payload_with_facts(
    resolved_ds: list[dict[str, Any]],
    *,
    dependencies: DatasourcePayloadDependencies,
) -> tuple[list[dict[str, Any]] | None, list[dict[str, Any]]]:
    """:func:`build_datasources_payload` and the run record's connector facts,
    from the same loop, so the two cannot disagree.

    The payload is exactly :func:`build_datasources_payload`'s. The facts are
    one per resolved row, in its order, delivered or not
    (``connector_delivery_facts.row_fact``); each is built from the row, its
    driver and its entry, never copied from the entry. A start finishes them
    with ``connector_delivery_facts.finish_connector_facts`` once the implied
    knowledge base and the lease step are done.
    """
    facts: list[dict[str, Any]] = []
    payload = _build_payload(resolved_ds, dependencies=dependencies, facts=facts)
    return payload, facts


def _build_payload(
    resolved_ds: list[dict[str, Any]],
    *,
    dependencies: DatasourcePayloadDependencies,
    facts: list[dict[str, Any]] | None,
) -> list[dict[str, Any]] | None:
    """The payload loop; with ``facts``, each row's fact is appended to it.
    Without, nothing of the facts runs, so the plain payload path is what it
    was."""
    if not resolved_ds:
        return None

    gates = dependencies.deployment_gates()
    ctx = BindContext(
        gates=gates,
        logger=dependencies.logger,
        default_known_hosts=dependencies.workspace_ssh_known_hosts(),
        git_swap=dependencies.connector_drivers.get(GIT_SWAP_SPEC.name),
        git_swap_fallback=dependencies.git_swap_fallback(),
    )
    drivers = dependencies.connector_drivers

    def record(
        row: dict[str, Any], entry: dict[str, Any] | None, reason: str | None
    ) -> None:
        if facts is None:
            return
        facts.append(
            connector_delivery_facts.row_fact(
                row,
                entry=entry,
                reason=reason,
                driver=drivers.for_type(row.get("type")),
                registry=drivers,
            )
        )

    payload = []
    for row, reason in forwarding_decisions(
        resolved_ds, dependencies=dependencies, log_skipped=True
    ):
        if reason is not None:
            record(row, None, reason)
            continue
        ds = _bound_copy(row)
        creds = ds.get("credentials") or {}
        if isinstance(creds, str):
            try:
                creds = json.loads(creds)
            except (json.JSONDecodeError, ValueError):
                creds = {}

        driver = drivers.for_type(ds["type"])
        if driver is None:
            # A stored type no driver serves is forwarded as stored, except
            # the upstream secret of a lease driver (connector drivers C2),
            # which never reaches an agent, installed or not.
            if lease_spec(ds) is not None:
                creds = {}
            entry = payload_entry(
                ds,
                credentials=creds,
                read_only=ds.get("project_read_only", False),
            )
            payload.append(entry)
            record(row, entry, None)
            continue
        entry = driver.bind(ds, creds, ctx=ctx)
        if entry is not None:
            spec = lease_spec(entry)
            if spec is not None:
                # A lease driver's entry never carries its upstream secret,
                # whatever its bind returned, but what its driver keeps for
                # the agent process (the git swap's forge token); the lease
                # step fills in the lease.
                entry["credentials"] = harness_credentials(entry, spec)
            payload.append(entry)
        record(
            row, entry, None if entry is not None else connector_delivery_facts.NO_ENTRY
        )

    return payload or None


def build_workspace_ssh_identities(
    resolved_ds: list[dict[str, Any]] | None,
    *,
    dependencies: DatasourcePayloadDependencies,
) -> list[dict[str, Any]] | None:
    """The hidden ``workspace_ssh_identities`` field for one delivery.

    Built only from an already-authorized, exactly-resolved connector set,
    like :func:`build_datasources_payload`: each row's driver says whether it
    holds a key for the workspace's ssh-agent. A row that cannot be delivered
    is logged by id and fixed reason code and left out; it never fails the
    delivery. ``None`` when nothing is delivered, so the field is absent from
    the wire.
    """
    default_known_hosts = dependencies.workspace_ssh_known_hosts()
    identities: list[dict[str, Any]] = []
    for ds in resolved_ds or []:
        driver = dependencies.connector_drivers.for_type(ds.get("type"))
        if not isinstance(driver, SupportsWorkspaceSshIdentity):
            continue
        try:
            identity = driver.workspace_ssh_identity(
                ds, default_known_hosts=default_known_hosts
            )
        except WorkspaceSshConnectorError as exc:
            dependencies.logger.warning(
                "SSH connector %s cannot be delivered to a workspace (%s)",
                ds.get("id"),
                exc.code,
            )
            continue
        if identity is not None:
            identities.append(identity.to_payload())
    return identities or None
