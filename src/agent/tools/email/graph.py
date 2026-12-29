"""Microsoft 365 mailbox adapter. Provider ids never pass through model arguments."""

from __future__ import annotations

import base64
from contextlib import contextmanager
from datetime import datetime
from email.headerregistry import Address
from secrets import randbelow
from threading import RLock
import time
from types import SimpleNamespace
from urllib.parse import quote, urlsplit, unquote

import httpx

from agent.tools.email.connection import EmailConnection, EmailToolError

_FIELDS = "id,parentFolderId,receivedDateTime,subject,from,toRecipients,ccRecipients,replyTo,internetMessageId,isRead,flag,hasAttachments,isDraft,changeKey"
_SPECIAL = {
    "inbox": "Inbox",
    "sentitems": "Sent",
    "drafts": "Drafts",
    "deleteditems": "Trash",
    "archive": "Archive",
    "junkemail": "Junk",
}


def _id(value):
    if not value or value in {".", ".."}:
        raise EmailToolError("Invalid Microsoft item identifier")
    return quote(value, safe="")


def _address(recipient):
    item = recipient["emailAddress"]
    return str(Address(display_name=item.get("name") or "", addr_spec=item["address"]))


def _envelope(uid, row):
    headers = {}
    for header in row.get("internetMessageHeaders", ()):
        headers.setdefault(header["name"].lower(), []).append(header["value"])
    sender = _address(row["from"]) if row.get("from") else ""
    if sender:
        headers["from"] = [sender]
    if row.get("internetMessageId"):
        headers["message-id"] = [row["internetMessageId"]]
    for name, key in (
        ("to", "toRecipients"),
        ("cc", "ccRecipients"),
        ("reply-to", "replyTo"),
    ):
        headers[name] = [_address(r) for r in row.get(key, ())]
    flags = []
    if row.get("isRead"):
        flags.append(r"\Seen")
    if row.get("flag", {}).get("flagStatus") == "flagged":
        flags.append(r"\Flagged")
    if row.get("isDraft"):
        flags.append(r"\Draft")
    return SimpleNamespace(
        uid=uid,
        headers=headers,
        from_=sender,
        to=headers["to"],
        cc=headers["cc"],
        reply_to=headers["reply-to"],
        subject=row.get("subject") or "",
        flags=flags,
        date_str=row.get("receivedDateTime") or "",
        attachments=[],
        text="",
        html="",
    )


class Graph:
    def __init__(self, conn, *, transport: httpx.BaseTransport | None = None):
        self.conn = conn
        self.root = "https://graph.microsoft.com/v1.0/users/" + _id(conn.username)
        self.transport = transport or httpx.HTTPTransport(trust_env=False)
        self.client = httpx.Client(
            transport=self.transport, timeout=30, trust_env=False
        )
        self.expires = 0
        self.handles = {}
        self.ids = {}
        self.validity = randbelow(2**31 - 1) + 1
        self.lock = RLock()

    def handle(self, identifier):
        with self.lock:
            if identifier not in self.handles:
                uid = str(randbelow(2**31 - 1) + 1)
                while uid in self.ids:
                    uid = str(randbelow(2**31 - 1) + 1)
                self.ids[uid] = identifier
                self.handles[identifier] = uid
            return self.handles[identifier]

    def identifier(self, uid):
        if uid not in self.ids:
            raise EmailToolError(
                "Unknown Microsoft message number. List the folder again."
            )
        return _id(self.ids[uid])

    def token(self):
        with self.lock:
            if time.monotonic() + 600 >= self.expires:
                grant = self.request_token(
                    {
                        "connector_id": self.conn.connector_id,
                        "mailbox": self.conn.username,
                    },
                )
                if grant["mailbox"] != self.conn.username:
                    raise EmailToolError("Microsoft mailbox changed")
                self.access = grant["access_token"]
                self.expires = time.monotonic() + grant["expires_in"]
            return self.access

    def request(self, path, method="GET", *, headers=None, raw=False, **kw):
        try:
            response = self.client.request(
                method,
                self.root + path,
                headers={
                    "Prefer": 'IdType="ImmutableId"',
                    "Authorization": "Bearer " + self.token(),
                    **(headers or {}),
                },
                **kw,
            )
            response.raise_for_status()
            if raw:
                return response.content
            return response.json() if response.content else {}
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 401:
                self.expires = 0
            raise EmailToolError(
                f"Microsoft mail request refused (HTTP {exc.response.status_code}). Check mailbox, access and item version."
            ) from None
        except (httpx.HTTPError, ValueError):
            raise EmailToolError("Microsoft mailbox request failed") from None

    def pages(self, path, **params):
        next_path = path
        for _ in range(1000):
            page = self.request(next_path, params=params or None)
            yield from page["value"]
            url = page.get("@odata.nextLink")
            if not url:
                return
            parsed = urlsplit(url)
            if (
                parsed.scheme != "https"
                or parsed.netloc != "graph.microsoft.com"
                or unquote(parsed.path) != unquote(urlsplit(self.root + path).path)
                or not parsed.query
            ):
                raise EmailToolError("Unexpected Microsoft pagination endpoint")
            next_path = path + "?" + parsed.query
            params = {}
        raise EmailToolError("Too many Microsoft results. Narrow the search.")

    def create_draft(self, msg, files):
        from copy import deepcopy

        # Keep the headers and body in MIME, including reply threading and disclosure.
        clean = deepcopy(msg)
        if clean.is_multipart():
            clean.set_payload([clean.get_payload()[0]])
        data = self.request(
            "/messages",
            "POST",
            headers={"Content-Type": "text/plain"},
            content=base64.b64encode(clean.as_bytes()),
        )
        target = "/messages/" + _id(data["id"]) + "/attachments"
        try:
            for file in files:
                if len(file.data) < 3_000_000:
                    self.request(
                        target,
                        "POST",
                        json={
                            "@odata.type": "#microsoft.graph.fileAttachment",
                            "name": file.name,
                            "contentBytes": base64.b64encode(file.data).decode(),
                        },
                    )
                else:
                    self.upload(target, file)
            if files:
                data = self.request(
                    "/messages/" + _id(data["id"]),
                    params={"$select": "id,changeKey,isDraft,parentFolderId"},
                )
            return data
        except EmailToolError as exc:
            raise EmailToolError(
                "An incomplete Microsoft draft may remain. Check Drafts before continuing."
            ) from exc

    def upload(self, path, file):
        url = self.request(
            path + "/createUploadSession",
            "POST",
            json={
                "AttachmentItem": {
                    "attachmentType": "file",
                    "name": file.name,
                    "size": len(file.data),
                }
            },
        )["uploadUrl"]
        parsed = urlsplit(url)
        if (
            parsed.scheme != "https"
            or parsed.hostname
            not in {"outlook.office.com", "outlook.office365.com", "outlook.live.com"}
            or parsed.username
            or parsed.port not in (443, None)
        ):
            raise EmailToolError("Unexpected Microsoft upload endpoint")
        block = 10 * 320 * 1024
        try:
            for start in range(0, len(file.data), block):
                part = file.data[start : start + block]
                # This URL is a credential. The transport skips the client's
                # INFO request log, cookies, redirect handling and auth.
                request = httpx.Request(
                    "PUT",
                    url,
                    content=part,
                    extensions={"timeout": httpx.Timeout(30).as_dict()},
                    headers={
                        "Content-Type": "application/octet-stream",
                        "Content-Range": f"bytes {start}-{start + len(part) - 1}/{len(file.data)}",
                    },
                )
                result = self.transport.handle_request(request)
                try:
                    if not result.is_success:
                        raise EmailToolError("Microsoft attachment upload refused")
                    result.read()
                finally:
                    result.close()
        except httpx.HTTPError:
            raise EmailToolError("Microsoft attachment upload failed") from None

    def send(self, draft):
        path = "/messages/" + _id(draft["id"])
        current = self.request(
            path, params={"$select": "changeKey,isDraft,parentFolderId"}
        )
        if (
            not current.get("isDraft")
            or current.get("parentFolderId") != draft["parentFolderId"]
            or current["changeKey"] != draft["changeKey"]
        ):
            raise EmailToolError("The Microsoft draft changed before sending.")
        self.request(
            path + "/send",
            "POST",
            headers={"If-Match": 'W/"' + draft["changeKey"] + '"'},
            timeout=600,
        )

    def sent(self, identifier):
        if identifier.startswith("<"):
            return False
        data = self.request(
            "/messages/" + _id(identifier),
            params={"$select": "id,isDraft,parentFolderId"},
        )
        return (
            data.get("isDraft") is False
            and data["parentFolderId"] == self.request("/mailFolders/sentitems")["id"]
        )


class GraphMailbox:
    def __init__(self, graph):
        self.api = graph
        self.folder = self
        self.folders = {}
        self.rows = {}
        self.client = SimpleNamespace(capabilities=())

    def list(self):
        if not self.folders:
            special = {}
            for key, flag in _SPECIAL.items():
                try:
                    row = self.api.request("/mailFolders/" + key)
                except EmailToolError:
                    if key in {"archive", "junkemail"}:
                        continue
                    raise
                special[row["id"]] = flag

            def walk(path, prefix=""):
                for item in self.api.pages(path, **{"$top": 100}):
                    label = item["displayName"]
                    if "/" in label or label in {".", ".."}:
                        continue
                    name = prefix + label
                    flag = special.get(item["id"])
                    if flag == "Inbox":
                        name = "INBOX"
                    if name in self.folders:
                        raise EmailToolError("Duplicate Microsoft mail folder name")
                    self.folders[name] = SimpleNamespace(
                        name=name,
                        delim="/",
                        flags=("\\" + flag,) if flag else (),
                        row=item,
                    )
                    if item.get("childFolderCount"):
                        walk(
                            "/mailFolders/" + _id(item["id"]) + "/childFolders",
                            name + "/",
                        )

            walk("/mailFolders")
        return list(self.folders.values())

    def row(self, name):
        self.list()
        if name.upper() == "INBOX":
            name = "INBOX"
        if name not in self.folders:
            raise EmailToolError("Unknown Microsoft folder. List folders again.")
        return self.folders[name].row

    def set(self, name, readonly=True):
        self.current = self.row(name)["id"]
        self.path = "/mailFolders/" + _id(self.current) + "/messages"
        self.rows = {}

    def status(self, name, fields):
        row = self.row(name)
        return {
            "MESSAGES": row.get("totalItemCount"),
            "UNSEEN": row.get("unreadItemCount"),
            "UIDVALIDITY": self.api.validity,
        }

    def get(self, uid, *, body=False):
        result = self.api.request(
            self.path + "/" + self.api.identifier(uid),
            params={
                "$select": _FIELDS
                + ",internetMessageHeaders"
                + (",body" if body else "")
            },
        )
        if result["parentFolderId"] != self.current:
            raise EmailToolError("Microsoft message moved. List the folder again.")
        return result

    def page(self, offset, limit):
        data = self.api.request(
            self.path,
            params={
                "$select": _FIELDS,
                "$top": limit,
                "$skip": offset,
                "$count": "true",
                "$orderby": "receivedDateTime desc",
            },
        )
        rows = data["value"]
        total = data.get("@odata.count", len(rows) + offset)
        return total, [_envelope(self.api.handle(row["id"]), row) for row in rows]

    def uids(self, criteria, **kwargs):
        query = criteria if isinstance(criteria, dict) else {}
        if "uid" in query:
            return [uid for uid in query["uid"] if self.get(uid)]
        params = {"$select": _FIELDS, "$top": 100, "$orderby": "receivedDateTime desc"}
        if "text" in query:
            params.pop("$orderby")
            params["$search"] = '"' + query["text"].replace('"', "") + '"'
        for row in self.api.pages(self.path, **params):
            uid = self.api.handle(row["id"])
            msg = _envelope(uid, row)
            if any(
                query.get(k, "").casefold() not in field.casefold()
                for k, field in (
                    ("from_", msg.from_),
                    ("to", ", ".join(msg.to)),
                    ("subject", msg.subject),
                )
            ):
                continue
            if "seen" in query and query["seen"] != row["isRead"]:
                continue
            if "date_gte" in query or "date_lt" in query:
                day = datetime.fromisoformat(msg.date_str.replace("Z", "+00:00")).date()
                if ("date_gte" in query and day < query["date_gte"]) or (
                    "date_lt" in query and day >= query["date_lt"]
                ):
                    continue
            self.rows[uid] = row
        return sorted(
            self.rows, key=lambda u: self.rows[u]["receivedDateTime"], reverse=True
        )

    def fetch(self, criteria, **kwargs):
        ids = criteria["uid"]
        for uid in [ids] if isinstance(ids, str) else ids:
            yield _envelope(uid, self.rows.get(uid) or self.get(uid))


class GraphConnection(EmailConnection):
    def __init__(self, credentials, config):
        super().__init__(credentials, config)
        self.graph = Graph(self)

    def close(self):
        self.graph.client.close()

    @contextmanager
    def connect(self):
        yield GraphMailbox(self.graph)

    def read_message(self, mailbox, uid, include_files):
        row = mailbox.get(uid, body=True)
        msg = _envelope(uid, row)
        body = row["body"]
        value = body["content"]
        if len(value.encode()) > 2 * 1024 * 1024:
            raise EmailToolError("Microsoft message text exceeds 2 MB")
        if body["contentType"].lower() == "html":
            msg.html = value
        else:
            msg.text = value
        if row.get("hasAttachments"):
            path = mailbox.path + "/" + self.graph.identifier(uid) + "/attachments"
            remaining = 32 * 1024 * 1024
            for file in self.graph.pages(
                path, **{"$select": "id,name,size,contentType"}
            ):
                payload = None
                if include_files:
                    if file["size"] > remaining:
                        raise EmailToolError(
                            "Microsoft message attachments exceed 32 MB"
                        )
                    payload = self.graph.request(
                        path + "/" + _id(file["id"]) + "/$value", raw=True
                    )
                    remaining -= len(payload)
                    if remaining < 0:
                        raise EmailToolError(
                            "Microsoft message attachments exceed 32 MB"
                        )
                msg.attachments.append(
                    SimpleNamespace(
                        filename=file["name"],
                        size=file["size"],
                        content_type=file["contentType"],
                        payload=payload,
                    )
                )
        return msg

    def flag_uids(self, mailbox, uids, flag, value):
        patch = (
            {"isRead": value}
            if flag == r"\Seen"
            else {"flag": {"flagStatus": "flagged" if value else "notFlagged"}}
        )
        for uid in uids:
            self.graph.request(
                mailbox.path + "/" + self.graph.identifier(uid), "PATCH", json=patch
            )

    def move_uids(self, mailbox, uids, destination):
        folder = mailbox.row(destination)["id"]
        for uid in uids:
            self.graph.request(
                mailbox.path + "/" + self.graph.identifier(uid) + "/move",
                "POST",
                json={"destinationId": folder},
            )
