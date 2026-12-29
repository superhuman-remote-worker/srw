"""One editor's isolated, expiring MCP catalog. No execution or datasource is created."""

from __future__ import annotations

import asyncio
import json
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import datetime, timezone
from uuid import UUID, uuid4

from fastapi import HTTPException

from orchestrator.security.crypto import credential_fingerprint, encrypt
from orchestrator.services.connector_drivers.managed_mcp import ManagedMcpDriver
from orchestrator.services.connector_drivers.mcp_client import (
    McpDriver,
    mcp_headers,
    check_catalog_text,
)
from orchestrator.services.connector_egress import private_addresses_allowed
from orchestrator.services.connector_service_hosting import _CAPACITY_LOCK, _repository
from orchestrator.services.connector_service_images import (
    check_moved_image,
    resolve_driver_image,
)
from orchestrator.services.connector_service_launch import (
    ServicePodIdentity,
    build_service_launch,
)
from shared.connectors.leases import (
    DRIVER_IDENTITY_PREFIX,
    LEASE_TOKEN_PREFIX,
    mint_token,
    token_digest,
)
from shared.mcp_selection import list_catalog, mcp_tool_effect


@asynccontextmanager
async def managed_catalog(host, driver, row, editor):
    """Use the same pinned launch and capacity lock as the service reconciler."""
    if host is None:
        raise HTTPException(503, "Managed MCP discovery unavailable")
    address = await host._exchange_address()
    if host.settings.cluster_problem(address):
        raise HTTPException(503, "Managed MCP hosting unavailable")
    spec = driver.spec
    image = await resolve_driver_image(
        host.store, driver=spec.name, reference=driver.image_reference
    )
    key = uuid4()
    config = row.get("config") or {}
    async with host.store.acquire() as conn:
        private = bool(
            row.get("id")
            and not row.get("is_global")
            and await private_addresses_allowed(
                conn, str(row["id"]), private_tiers=host.settings.private_tiers
            )
        )
        if await check_moved_image(
            conn,
            spec=spec,
            connector_id=str(row.get("id") or key),
            image=image,
            draft_config=config,
        ):
            raise HTTPException(409, "Incompatible MCP server image")
    pins = await host._pin(spec, config, private_allowed=private)
    token = driver.lease_upstream(row)["credential"]
    snapshot = credential_fingerprint(
        json.dumps(
            [str(editor), str(row.get("id")), config, image.digest, token],
            sort_keys=True,
        )
    )
    identity = ServicePodIdentity(str(key), str(key), spec.name, image.digest, snapshot)
    identity_token = mint_token(DRIVER_IDENTITY_PREFIX)
    grant = mint_token(LEASE_TOKEN_PREFIX)
    plan = build_service_launch(
        identity,
        spec=spec,
        image=f"{_repository(image.reference)}@{image.digest}",
        entrypoint=image.entrypoint,
        cmd=image.cmd,
        config=config,
        credentials=None,
        identity_token=identity_token,
        pins=pins,
        policy=host.settings.launch_policy(address),
        catalog_only=True,
    )
    plan.pod["spec"]["activeDeadlineSeconds"] = 120
    async with host.store.acquire() as conn, conn.transaction():
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", _CAPACITY_LOCK
        )
        used = await conn.fetchval(
            """SELECT count(*) + (SELECT count(*) FROM mcp_catalog_grants)
                FROM connector_driver_identities
                WHERE credential_generation IS NOT NULL AND removed_at IS NULL"""
        )
        if used >= host.settings.max_installation:
            raise HTTPException(503, "Managed MCP capacity reached")
        await conn.execute(
            """INSERT INTO mcp_catalog_grants
               (id,editor_id,identity_hash,grant_hash,driver,image_digest,snapshot,credential)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8)""",
            key,
            UUID(str(editor)),
            token_digest(identity_token),
            token_digest(grant),
            spec.name,
            image.digest,
            snapshot,
            encrypt(token),
        )
    try:
        uid = await host.runtime.launch(plan)
        while True:
            state = await host.runtime.observe(identity)
            if state.lost or state.uid != uid or not uid:
                raise HTTPException(503, "Managed MCP server failed to start")
            if state.ready:
                break
            await asyncio.sleep(0.5)
        url = f"http://{identity.pod_name}.{plan.namespace}.svc.cluster.local:{spec.service.port}/mcp"
        yield url, "http", {"Authorization": f"Bearer {grant}"}
        async with host.store.acquire() as conn:
            if private and not await private_addresses_allowed(
                conn, str(row["id"]), private_tiers=host.settings.private_tiers
            ):
                raise HTTPException(403, "Managed server access changed")
    finally:
        try:
            async with host.store.acquire() as conn:
                await conn.execute("DELETE FROM mcp_catalog_grants WHERE id=$1", key)
        finally:
            # The hosting sweep also removes partial/crashed launches after expiry.
            await host.runtime.remove(identity)


async def discover(body, authorize, dependencies):
    from orchestrator.services.datasources import (
        ConnectorDraft,
        _validation_context,
        mcp_scope_project_id,
        refuse_carried_secret,
        require_scoped_datasource_mutation,
    )
    from shared.mcp_sdk import open_client

    async def authorized():
        user, saved = await authorize()
        if saved is not None:
            await require_scoped_datasource_mutation(
                user, saved, str(saved["id"]), dependencies=dependencies
            )
            if dependencies.connector_credentials:
                await dependencies.connector_credentials(
                    [saved], authorized=[str(saved["id"])]
                )
        elif mcp_scope_project_id(user):
            raise HTTPException(403, "A scoped caller needs an existing connector")
        return user, saved

    user, saved = await authorized()
    if saved and saved["type"] != body.type:
        raise HTTPException(422, "Connector type cannot change")
    driver = dependencies.connector_drivers.for_type(body.type)
    if (
        not isinstance(driver, (McpDriver, ManagedMcpDriver))
        or not driver.spec.user_creatable
    ):
        raise HTTPException(422, "Expected an installed MCP server")
    environment = dependencies.driver_environment()
    driver.require_enabled(environment.gates)
    draft = ConnectorDraft.from_body(body)
    if not saved:
        await driver.prevalidate(draft, environment)
    normalized = await driver.validate(
        draft, existing=saved, ctx=_validation_context(user, environment, dependencies)
    )
    if saved:
        refuse_carried_secret(
            driver,
            saved,
            connection_url=normalized.connection_url,
            config=normalized.config,
            credentials=normalized.credentials,
            entered=body.credentials,
        )
    row = dict(saved or {})
    for field in ("connection_url", "credentials", "config", "read_only", "is_global"):
        value = getattr(
            body if field in ("read_only", "is_global") else normalized, field
        )
        if value is not None:
            row[field] = value
    creds = row.get("credentials") or {}
    managed = isinstance(driver, ManagedMcpDriver)
    if not managed:
        environment.validate_mcp_datasource(row.get("connection_url"), creds)
    try:
        async with asyncio.timeout(110 if managed else 18), AsyncExitStack() as stack:
            if managed:
                host = (
                    dependencies.catalog_host() if dependencies.catalog_host else None
                )
                url, transport, headers = await stack.enter_async_context(
                    managed_catalog(host, driver, row, user["id"])
                )
            else:
                url, transport, headers = (
                    row["connection_url"],
                    driver._transport(creds),
                    mcp_headers(creds),
                )
            client = await open_client(
                stack, url=url, transport=transport, headers=headers
            )
            tools = await list_catalog(client, refresh=True)
            block = driver.mcp if managed else None
            access = driver.effective_access(row)
            result = []
            for tool in tools:
                hints = (
                    tool.annotations.model_dump(by_alias=True)
                    if tool.annotations
                    else {}
                )
                result.append(
                    {
                        "name": tool.name,
                        "description": (tool.description or "")[:2048],
                        "effect": mcp_tool_effect(hints, block, tool.name),
                        "blocked": bool(block and not block.allowed(tool.name, access)),
                    }
                )
            check_catalog_text(
                (
                    value
                    for tool in result
                    for value in (tool["name"], tool["description"])
                ),
                url,
                creds,
                headers,
            )
    except HTTPException:
        raise
    except Exception:
        return {"complete": False, "tools": [], "managed": managed}
    current, latest = await authorized()
    if str(current["id"]) != str(user["id"]) or latest != saved:
        raise HTTPException(409, "Connector changed. Reload and retry.")
    return {
        "complete": True,
        "tools": result,
        "managed": managed,
        "retrieved_at": datetime.now(timezone.utc).isoformat(),
    }
