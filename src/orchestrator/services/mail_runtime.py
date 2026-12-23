"""Re-authorize one delivery at the submission boundary and reserve it once."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException

from orchestrator.services.completion import get_autonomy_level
from orchestrator.services.runtime_actor import (
    authorize_mail_runtime,
    _thread_project_ids,
)
from orchestrator.services.system_settings import mail_disclosure_settings
from shared.connectors.builtin import EMAIL_SPEC, spec_for_row
from shared.connectors.contract import bound_read_only
from shared.mail_addresses import address, permitted
from shared.datasource_policy import email_effective_access, EMAIL_TIER_ORDER


def _object(value):
    if isinstance(value, str):
        value = json.loads(value)
    return value if isinstance(value, dict) else {}


@dataclass
class MailScope:
    run_id: str
    project_id: str | None
    connector: dict
    access: str
    choice: dict
    session: bool
    full: bool


@dataclass(frozen=True)
class MailDependencies:
    store: Any
    job_connectors: Any
    thread_connectors: Any


async def scope_for(deps, request, connector_id):
    db = deps.store
    actor = await authorize_mail_runtime(db, request)
    session = actor.caller_kind != "worker"
    if session:
        run_id = actor.thread_id
        thread = await db.get_thread(run_id)
        if not thread:
            raise HTTPException(403, "Session not available")
        meta = _object(thread.get("metadata"))
        ids = meta.get("datasource_ids") or []
        if connector_id not in ids:
            raise HTTPException(403, "Mailbox is no longer attached")
        projects = await _thread_project_ids(db, thread)
        rows = await deps.thread_connectors(thread, ids, target_project_ids=projects)
        choice = {"access": _object(meta.get("datasource_access")).get(connector_id)}
        full = False
    else:
        async with db.acquire() as conn:
            job = await conn.fetchrow(
                """SELECT j.id, j.config_override, j.resolved_config, j.config_name
                FROM officer_job_grants g JOIN jobs j ON j.id=g.job_id
                WHERE g.grant_id=$1::uuid AND j.status='processing'
                AND (g.lease_token IS NULL OR EXISTS (SELECT 1 FROM run_queue q
                WHERE q.unit_id=j.id AND q.unit_kind='worker_batch' AND q.state='leased' AND q.lease_token=g.lease_token
                AND q.leased_until>now()))""",
                actor.grant_id,
            )
        if not job:
            raise HTTPException(403, "The job no longer holds a live mail grant")
        run_id = str(job["id"])
        current = await db.get_job(run_id)
        if not current:
            raise HTTPException(403, "Job unavailable")
        rows = await deps.job_connectors(current)
        override = _object(job["config_override"])
        choice = _object(_object(override.get("mailboxes")).get(connector_id))
        full = get_autonomy_level(dict(job)) == "full"
    row = next(
        (
            r
            for r in rows
            if str(r["id"]) == connector_id and spec_for_row(r) is EMAIL_SPEC
        ),
        None,
    )
    if row is None:
        raise HTTPException(403, "Mailbox is no longer available")
    access = "read" if bound_read_only(row) else email_effective_access(row)
    requested = choice.get("access")
    if requested is not None:
        if requested not in EMAIL_TIER_ORDER:
            raise HTTPException(403, "Invalid mailbox access")
        access = min((requested, access), key=EMAIL_TIER_ORDER.index)
    return MailScope(run_id, actor.project_id, row, access, choice, session, full)


async def _check_policy(db, scope, request):
    if scope.access != "send":
        raise HTTPException(403, "Send access is required. Leave a draft.")
    config = scope.connector["config"]
    if scope.session:
        if not request.permission_call:
            raise HTTPException(
                403, "Review this message in the session before sending."
            )
        async with db.acquire() as conn:
            allowed = await conn.fetchval(
                """SELECT EXISTS (SELECT 1 FROM thread_permission_requests
                WHERE thread_id=$1::uuid AND tool_call_id=$2 AND kind='tool' AND tool_name='email_send'
                AND status='approved' AND tool_args->>'digest'=$3 AND tool_args->>'mailbox_id'=$4
                AND decided_by IS NOT NULL AND decided_by NOT IN ('system','magic_link','email'))""",
                scope.run_id,
                request.permission_call,
                request.digest,
                str(scope.connector["id"]),
            )
        if not allowed:
            raise HTTPException(403, "A fresh approval of this version is required")
        return
    if (
        not scope.connector.get("_owner_can_autonomous_send")
        or config.get("unattended_send") is not True
    ):
        raise HTTPException(
            403,
            "Unattended sending is disabled or the owner grant was revoked. Leave a draft.",
        )
    recipients = [address(a).addr_spec.lower() for a in request.recipients]
    if not recipients or not all(
        permitted(
            a,
            config.get("recipient_allowlist") or [],
            everyone=config.get("allow_all_recipients") is True,
        )
        for a in recipients
    ):
        raise HTTPException(403, "Every recipient must match the current mailbox list")
    mode = scope.choice.get("mode", "draft")
    if mode == "autonomy" and scope.full:
        return
    if mode != "contacts":
        raise HTTPException(
            403, "This job requires a draft. Approval of the job will not send it."
        )
    if request.attachments:
        raise HTTPException(
            403, "Selected contacts only allow messages without files. Leave a draft."
        )
    selected = scope.choice.get("contacts") or []
    async with db.acquire() as conn:
        for recipient in recipients:
            if not any(
                isinstance(c, dict) and c.get("address", "").lower() == recipient
                for c in selected
            ):
                raise HTTPException(403, "A recipient is outside the selected contacts")
            current = await conn.fetch(
                """SELECT ca.id, ca.contact_id, ca.address FROM project_contacts pc
                JOIN contact_addresses ca ON ca.contact_id=pc.contact_id
                WHERE pc.project_id=$1::uuid AND ca.channel='email' AND ca.opt_in_status='opted_in'
                AND lower(ca.address)=$2""",
                scope.project_id,
                recipient,
            )
            if not any(
                {
                    "contact_id": str(c["contact_id"]),
                    "address_id": str(c["id"]),
                    "address": c["address"],
                }
                in selected
                for c in current
            ):
                raise HTTPException(
                    403,
                    "Selected contact changed or left this project. Select it again.",
                )


async def graph_token(deps, request, body):
    import httpx
    from orchestrator.services import mail_graph

    scope = await scope_for(deps, request, str(body.connector_id))
    creds = scope.connector.get("credentials") or {}
    if (
        creds.get("backend") != "microsoft_graph"
        or creds.get("mailbox") != body.mailbox
    ):
        raise HTTPException(403, "Microsoft mailbox binding changed")
    async with httpx.AsyncClient(timeout=12, trust_env=False) as client:
        try:
            return await mail_graph.token(creds, client)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from exc


async def operation(deps, request, body):
    db = deps.store
    scope = await scope_for(deps, request, str(body.connector_id))
    if body.action == "settings":
        disclosure = await mail_disclosure_settings(db)
        return {
            "session": scope.session,
            "footer": disclosure["text"]
            if disclosure["enabled"] and not scope.session
            else "",
        }
    key = (scope.run_id, str(body.connector_id), body.digest)
    if body.action in {"sent", "unknown"}:
        async with db.acquire() as conn:
            state = await conn.fetchval(
                """UPDATE mail_submissions SET state=CASE WHEN state='sent' THEN state ELSE $4 END,
                    updated_at=now() WHERE run_id=$1 AND connector_id=$2 AND digest=$3 AND message_id=$5 RETURNING state""",
                *key,
                body.action,
                body.message_id,
            )
        return {"state": state}
    await _check_policy(db, scope, body)
    config = scope.connector["config"]
    if not scope.session:
        setting = await mail_disclosure_settings(db)
        if body.footer != (setting["text"] if setting["enabled"] else ""):
            raise HTTPException(
                409, "The disclosure changed. Prepare the message again."
            )
    if body.action == "prepared":
        async with db.acquire() as conn:
            saved = await conn.fetchval(
                """UPDATE mail_submissions SET graph_id=$4
                WHERE run_id=$1 AND connector_id=$2 AND digest=$3 AND message_id=$5 AND graph_id IS NULL
                AND state='submitting' RETURNING graph_id""",
                *key,
                body.graph_id,
                body.message_id,
            )
            if not saved:
                raise HTTPException(409, "Cannot confirm Microsoft draft identity")
        return {"state": "prepared"}
    if body.action == "check":
        return {"allowed": True}
    async with db.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                scope.run_id + str(body.connector_id),
            )
            existing = await conn.fetchrow(
                "SELECT state,message_id,graph_id FROM mail_submissions WHERE run_id=$1 AND connector_id=$2 AND digest=$3",
                *key,
            )
            if existing:
                return {k: v for k, v in existing.items() if v is not None}
            limit = config.get("send_limit")
            if limit:
                count = await conn.fetchval(
                    "SELECT count(*) FROM mail_submissions WHERE run_id=$1 AND connector_id=$2",
                    *key[:2],
                )
                if count >= limit:
                    raise HTTPException(409, "Mailbox send limit reached for this run")
            inserted = await conn.fetchval(
                """INSERT INTO mail_submissions
                (run_id,connector_id,digest,message_id,permission_call,recipients,subject,attachments,state)
                VALUES ($1,$2,$3,$4,$5,$6::jsonb,$7,$8::jsonb,'submitting')
                ON CONFLICT DO NOTHING RETURNING message_id""",
                *key,
                body.message_id,
                body.permission_call,
                json.dumps(body.recipients),
                body.subject,
                json.dumps([a.model_dump() for a in body.attachments]),
            )
            if not inserted:
                raise HTTPException(409, "This approval was already used")
            return {"state": "reserved", "message_id": inserted}
