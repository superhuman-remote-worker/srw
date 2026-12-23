"""One reviewed version, a durable submission reservation and Sent reconciliation."""

from contextvars import ContextVar
from contextlib import suppress
import hashlib
import json
import os

import httpx
from imap_tools.query import A, H

from agent.tools.email.attachments import enforce_size
from agent.tools.email.connection import EmailToolError
from shared.mail_addresses import address
from shared.runtime_actor import RUNTIME_ACTOR_HEADER

reviewed_call: ContextVar[str | None] = ContextVar("reviewed_mail", default=None)


def digest(value):
    return hashlib.sha256(
        json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode()
    ).hexdigest()


def preview(conn, msg, files):
    visible = {
        "mailbox_id": conn.connector_id,
        "from": str(msg["From"]),
        "to": str(msg["To"]),
        "cc": str(msg.get("Cc", "")),
        "subject": str(msg["Subject"]),
        "body": msg.get_body().get_content(),
        "in_reply_to": str(msg.get("In-Reply-To", "")),
        "references": str(msg.get("References", "")),
        "attachments": [
            {
                "name": f.name,
                "size": len(f.data),
                "sha256": hashlib.sha256(f.data).hexdigest(),
            }
            for f in files
        ],
    }
    return {**visible, "digest": digest(visible)}


def runtime_request(context, path, body):
    client = context.orchestrator_client
    token = getattr(getattr(client, "runtime_actor", None), "access_credential", None)
    if not client or not token:
        raise EmailToolError("No current mail authorization. Use email_draft instead.")
    headers = {
        RUNTIME_ACTOR_HEADER: token,
        "X-Internal-Key": os.getenv("MCP_INTERNAL_KEY", ""),
    }
    try:
        response = httpx.post(
            f"{client.orchestrator_url}/api/mail-runtime/{path}",
            json=body,
            headers=headers,
            timeout=20,
            trust_env=False,
        )
        if response.status_code in {403, 409}:
            raise EmailToolError(
                response.json().get("detail", "Mail operation refused")
            )
        response.raise_for_status()
        return response.json()
    except (httpx.HTTPError, ValueError) as exc:
        raise EmailToolError(
            "Unable to confirm mail authorization or delivery state"
        ) from exc


def _sent_copy(conn, message_id, data=None):
    if hasattr(conn, "graph"):
        return conn.graph.sent(message_id)
    with conn.connect() as mailbox:
        folder = conn.resolve_special_use(mailbox, r"\Sent") or "Sent"
        conn.select_folder(mailbox, folder, readonly=True)
        if mailbox.uids(A(header=H("Message-ID", message_id))):
            return True
        if data is not None:
            mailbox.append(data, folder, flag_set=[r"\Seen"])
            return True
        return False


def submit(context, conn, msg, files, recipients, footer, check_binding):
    version = preview(conn, msg, files)
    envelope = [address(recipient).addr_spec for recipient in recipients]
    fields = {
        "connector_id": conn.connector_id,
        "message_id": str(msg["Message-ID"]),
        "digest": version["digest"],
        "permission_call": reviewed_call.get(),
        "recipients": envelope,
        "subject": version["subject"],
        "attachments": version["attachments"],
        "footer": footer,
    }

    def operation(action):
        return runtime_request(context, "submission", {**fields, "action": action})

    operation("check")
    smtp = None
    try:
        if not hasattr(conn, "graph"):
            smtp = conn.open_smtp()
        wire = enforce_size(msg, smtp=smtp)
        refusal = check_binding()
        if refusal:
            return refusal
        reservation = operation("reserve")
        if reservation["state"] != "reserved":
            fields["message_id"] = reservation["message_id"]
            if reservation["state"] == "sent":
                return "Already sent. No duplicate submitted."
            with suppress(Exception):
                if _sent_copy(
                    conn, reservation.get("graph_id") or fields["message_id"]
                ):
                    operation("sent")
                    return "Already in Sent. No duplicate submitted."
            # A previous sender may have died after DATA. Record uncertainty
            # even if Sent was unavailable. A racing confirmed send wins.
            # Do not interrupt a Graph upload before it saves its draft id.
            if smtp is not None or reservation.get("graph_id"):
                with suppress(Exception):
                    if operation("unknown")["state"] == "sent":
                        return "Already sent. No duplicate submitted."
            return "Delivery unknown. Check Sent and the recipient before taking any action. No duplicate submitted."
        try:
            if smtp is not None:
                if getattr(smtp, "sock", None):
                    smtp.sock.settimeout(600)
                # Do not let smtplib infer delivery addresses by re-parsing
                # the rendered display names in the MIME headers.
                refused = smtp.send_message(
                    msg, from_addr=msg["From"].addresses[0].addr_spec, to_addrs=envelope
                )
                if refused:
                    raise EmailToolError("Some recipients were refused")
            else:
                draft = conn.graph.create_draft(msg, files)
                fields["graph_id"] = draft["id"]
                operation("prepared")
                conn.graph.send(draft)
            operation("sent")
        except Exception:
            with suppress(Exception):
                operation("unknown")
            return "Error: delivery unknown or partial. Check Sent. Do not retry automatically."
    finally:
        if smtp is not None:
            with suppress(Exception):
                smtp.quit()
    if smtp is not None:
        try:
            _sent_copy(conn, fields["message_id"], wire)
        except Exception:
            return "Sent. Could not confirm a Sent copy. Do not send again."
    return None
