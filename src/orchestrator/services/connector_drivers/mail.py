"""``srw.email/v1``: a mailbox accessed over IMAP/SMTP or Microsoft Graph.

The access level is a tier in ``config.access`` (read, read_write, draft,
send), clamped to ``read`` by a read-only project link; IMAP credentials travel with the binding. Graph's private key stays in the orchestrator.  A
mailbox is never published. Each attached mailbox enforces its own access.

Validation and the probe are ``orchestrator.services.email_datasource``;
spec: knowledge-base/knowledge/features/email_datasource.md.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any

from fastapi import HTTPException

from orchestrator.services.connector_drivers.base import (
    BindContext,
    CheckContext,
    ConnectorDraft,
    DatasourceDriver,
    NormalizedConnector,
    SecretLeaf,
    ValidationContext,
    payload_entry,
    probe_failure,
    top_level_leaves,
)
from orchestrator.services import mail_graph
from orchestrator.services.email_datasource import (
    email_dispatch_config,
    probe_email_connection,
    validate_email_config,
    validate_email_credentials,
)
from shared.connectors.builtin import EMAIL_SPEC
from shared.mail_transport import endpoint
from orchestrator.services.connector_drivers import provider_http
from shared.datasource_policy import email_effective_access


class EmailDriver(DatasourceDriver):
    def __init__(self) -> None:
        super().__init__(EMAIL_SPEC)

    @staticmethod
    def _refuse_publish(published: bool) -> None:
        # A public mailbox would hand the owner's IMAP/SMTP credentials to
        # every user's agents, so no capability can allow it.
        if published:
            raise HTTPException(
                status_code=400,
                detail="Email connectors cannot be published (is_global)",
            )

    @staticmethod
    async def _config(
        config: dict[str, Any] | None, ctx: ValidationContext
    ) -> dict[str, Any]:
        # The grant is only consulted when unattended_send is requested, so
        # the common draft-tier write skips the grant-resolution round-trip.
        wants_unattended = bool((config or {}).get("unattended_send"))
        owner_has_send_grant = (
            await ctx.can_autonomous_send() if wants_unattended else False
        )
        try:
            return validate_email_config(config, owner_has_send_grant)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @staticmethod
    def _credentials(credentials: Any, *, access: str) -> dict[str, Any]:
        # Shape check runs BEFORE encryption at rest (the store encrypts
        # transparently); the smtp block is required only for access='send'.
        try:
            return validate_email_credentials(credentials, access=access)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    async def validate(
        self,
        draft: ConnectorDraft,
        *,
        existing: Mapping[str, Any] | None,
        ctx: ValidationContext,
    ) -> NormalizedConnector:
        if existing is None:
            self._refuse_publish(bool(draft.is_global))
            config = await self._config(draft.config, ctx)
            credentials = self._credentials(
                self.stored_credentials(draft, existing), access=config["access"]
            )
            if credentials.get("backend") == "microsoft_graph":
                config.update(mail_graph.public_config(credentials))
            return NormalizedConnector(draft.connection_url, config, credentials)

        self._refuse_publish(draft.is_global is True)
        credentials = self.stored_credentials(draft, existing)
        config = draft.config
        if config is not None:
            config = await self._config(config, ctx)
        # Check the EFFECTIVE credential shape against the EFFECTIVE tier
        # (flipping access to 'send' without a stored smtp block must 400
        # here, not fail at first use). Kept credentials are checked but not
        # rewritten.
        effective_config = (
            config if config is not None else (existing.get("config") or {})
        )
        checked = self._credentials(
            credentials
            if credentials is not None
            else (existing.get("credentials") or {}),
            access=effective_config.get("access", "draft"),
        )
        if (
            checked.get("backend") == "microsoft_graph"
            or (existing.get("config") or {}).get("backend") == "microsoft_graph"
        ):
            config = {
                k: v
                for k, v in effective_config.items()
                if k not in mail_graph.PUBLIC_FIELDS
            }
            if checked.get("backend") == "microsoft_graph":
                config.update(mail_graph.public_config(checked))
        return NormalizedConnector(
            draft.connection_url,
            config,
            checked if credentials is not None else None,
        )

    def apply_test_overrides(self, row, overrides):
        # A new host requires new credentials. Never forward a stored password
        # to an endpoint supplied only in the probe request.
        current = dict(row)
        try:
            if overrides.get("config") is not None:
                current["config"] = validate_email_config(overrides["config"], True)
            if overrides.get("credentials") is not None:
                current["credentials"] = validate_email_credentials(
                    overrides["credentials"],
                    access=(current.get("config") or {}).get("access", "draft"),
                )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return current

    async def check(
        self, row: Mapping[str, Any], credentials: dict[str, Any], *, ctx: CheckContext
    ) -> dict[str, Any]:
        # The blocking imaplib/smtplib probe runs off the event loop.
        async def probe():
            config = row.get("config") or {}
            if credentials.get("backend") == "microsoft_graph":
                return await mail_graph.check(credentials, config)
            private = await provider_http.tier_allows_private(ctx.store, row.get("id"))
            checked = {}
            for kind in (
                ("imap", "smtp") if config.get("access") == "send" else ("imap",)
            ):
                server = credentials.get(kind)
                if server and server.get("host"):
                    target = endpoint(server, kind)
                    checked[kind], _ = await provider_http.checked_addresses(
                        target["host"],
                        target["port"],
                        who=kind.upper(),
                        allow_private=private,
                    )
            return await asyncio.to_thread(
                probe_email_connection, credentials, config, checked_ips=checked
            )

        try:
            return await asyncio.wait_for(probe(), timeout=10)
        except provider_http.ProviderError as exc:
            return {"status": "error", "message": str(exc)}
        except asyncio.TimeoutError:
            return {
                "status": "error",
                "message": "IMAP/SMTP connectivity test timed out after 10s",
            }
        except Exception:
            return probe_failure("IMAP/SMTP connection failed", self.type_id)

    def offered_access(self, row, ctx):
        from shared.datasource_policy import EMAIL_TIER_ORDER

        ceiling = email_effective_access(dict(row))
        return EMAIL_TIER_ORDER[: EMAIL_TIER_ORDER.index(ceiling) + 1]

    def effective_access(self, row: Mapping[str, Any]) -> str | None:
        return email_effective_access(dict(row))

    def secret_leaves(self, credentials: Mapping[str, Any]) -> list[SecretLeaf]:
        """Secret credential fields for IMAP and Microsoft Graph."""
        return top_level_leaves(
            credentials, ("password", "private_key", "client_secret")
        )

    def credential_config(self, credentials: Mapping[str, Any]) -> dict[str, Any]:
        """Public account and transport configuration for the selected provider."""
        if credentials.get("backend") == "microsoft_graph":
            return mail_graph.public_config(credentials)
        config: dict[str, Any] = {
            key: credentials[key]
            for key in ("backend", "username")
            if isinstance(credentials.get(key), str)
        }
        for block in ("imap", "smtp"):
            server = credentials.get(block)
            if isinstance(server, Mapping):
                config[block] = {
                    key: server[key]
                    for key in ("host", "port", "security")
                    if key in server
                }
        return config

    def bind(
        self, row: Mapping[str, Any], credentials: Any, *, ctx: BindContext
    ) -> dict[str, Any] | None:
        read_only = row.get("project_read_only", False)
        graph = (credentials or {}).get("backend") == "microsoft_graph"
        if graph:
            credentials = {
                "backend": "microsoft_graph",
                "username": credentials["mailbox"],
            }
        return payload_entry(
            row,
            credentials=credentials,
            read_only=read_only,
            fields={
                "config": {
                    **email_dispatch_config(
                        row.get("config"),
                        project_read_only=bool(read_only),
                        owner_can_autonomous_send=bool(
                            row.get("_owner_can_autonomous_send", False)
                        ),
                    ),
                    **(
                        {"connector_id": str(row["id"])}
                        if row.get("id")
                        and (graph or (row.get("config") or {}).get("access") == "send")
                        else {}
                    ),
                }
            },
        )
