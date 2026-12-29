"""Only revise drafts this live binding created and can still identify."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import re

from imap_tools.query import A, H

from agent.tools.email.attachments import enforce_size
from agent.tools.email.connection import EmailToolError

_CHANGED = "This draft changed or is no longer in Drafts. It was left alone."


@dataclass(frozen=True)
class Draft:
    folder: str
    validity: int
    version: str


def _check(conn, mailbox, number):
    old = conn.own_drafts.get(number)
    if not old:
        raise EmailToolError("Only a draft created by this run can be changed.")
    if getattr(conn, "graph", None):
        graph = conn.graph
        row = graph.request(
            "/messages/" + graph.identifier(number),
            params={"$select": "changeKey,isDraft,parentFolderId"},
        )
        if (
            not row.get("isDraft")
            or row["parentFolderId"] != old.folder
            or row["changeKey"] != old.version
        ):
            raise EmailToolError(_CHANGED)
    else:
        if conn.select_folder(mailbox, old.folder, readonly=False) != old.validity:
            raise EmailToolError(_CHANGED)
        status, parts = mailbox.client.uid("FETCH", number, "(FLAGS BODY.PEEK[])")
        if status != "OK" or not parts or not isinstance(parts[0], tuple):
            raise EmailToolError(_CHANGED)
        flags, wire = parts[0]
        if (
            b"\\Draft" not in flags
            or b"\\Deleted" in flags
            or hashlib.sha256(wire).hexdigest() != old.version
        ):
            raise EmailToolError(_CHANGED)
    return old


def _retire(conn, mailbox, number):
    if getattr(conn, "graph", None):
        old = _check(conn, mailbox, number)
        conn.graph.request(
            "/messages/" + conn.graph.identifier(number) + "/move",
            "POST",
            json={"destinationId": "deleteditems"},
            headers={"If-Match": 'W/"' + old.version + '"'},
        )
    else:
        trash = conn.resolve_special_use(mailbox, r"\Trash") or "Trash"
        if not any(f.name == trash for f in conn.list_folders(mailbox)):
            raise EmailToolError(
                "No Trash folder found. The old draft remains in Drafts."
            )
        _check(conn, mailbox, number)
        conn.move_uids(mailbox, [number], trash)
    del conn.own_drafts[number]


def withdraw(conn, mailbox, number):
    if not number:
        raise EmailToolError(
            "Withdrawing requires replace_draft with this run's draft number."
        )
    with conn.draft_lock:
        _retire(conn, mailbox, number)
    return f"Draft {number} moved to Trash."


def _append(conn, mailbox, folder, msg, files):
    if getattr(conn, "graph", None):
        graph = conn.graph
        row = graph.create_draft(msg, files)
        uid = graph.handle(row["id"])
        if (
            not row.get("changeKey")
            or not row.get("isDraft")
            or not row.get("parentFolderId")
        ):
            return None
        conn.own_drafts[uid] = Draft(
            row["parentFolderId"], graph.validity, row["changeKey"]
        )
        return uid
    wire = enforce_size(msg, mailbox=mailbox)
    _, responses = mailbox.append(wire, folder, dt=None, flag_set=[r"\Draft"])
    result = (
        re.search(rb"\[APPENDUID (\d+) (\d+)\]", responses[0] or b"", re.I)
        if responses
        else None
    )
    if result:
        validity = int(result[1])
        uid = result[2].decode()
    else:
        validity = conn.select_folder(mailbox, folder)
        ids = mailbox.uids(A(header=H("Message-ID", str(msg["Message-ID"]))))
        if not validity or len(ids) != 1:
            return None
        uid = str(ids[0])
    conn.own_drafts[uid] = Draft(folder, validity, hashlib.sha256(wire).hexdigest())
    return uid


def save(conn, mailbox, folder, msg, files, replace):
    with conn.draft_lock:
        if replace:
            _check(conn, mailbox, replace)
        number = _append(conn, mailbox, folder, msg, files)
        if not number:
            return "The server did not confirm a unique draft number. No previous draft was removed."
        result = f"Draft number {number}."
        if replace:
            try:
                _retire(conn, mailbox, replace)
                result += f" Draft {replace} moved to Trash."
            except Exception:
                result += " Could not safely retire the previous draft. Check Drafts and Trash before continuing."
        return result
