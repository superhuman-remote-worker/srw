"""Fetch MIME headers first, then only the requested IMAP body sections."""

from email import policy
from email.parser import BytesParser
from types import SimpleNamespace

from imapclient.response_parser import parse_fetch_response
from imap_tools.query import A

from agent.tools.email.connection import EmailToolError

MAX_MESSAGE = 32_000_000
MAX_TEXT = 2_000_000


def _leaves(structure, prefix=""):
    if structure.is_multipart:
        for index, child in enumerate(structure[0], 1):
            yield from _leaves(child, f"{prefix}.{index}" if prefix else str(index))
    else:
        yield prefix or "1", int(structure[6])


def _fetch(client, uid, parts):
    status, data = client.uid("FETCH", uid, f"(UID {parts})")
    if status != "OK":
        raise EmailToolError("Server refused a message fetch")
    return parse_fetch_response(data).get(int(uid))


def _sections(client, uid, names):
    if not names:
        return {}
    fields = " ".join(f"BODY.PEEK[{name}]" for name in names)
    data = _fetch(client, uid, fields)
    if not data:
        raise EmailToolError("Message disappeared while reading")
    return {name: data[f"BODY[{name}]".encode()] for name in names}


def read_message(mailbox, uid: str, include_files: bool):
    info = _fetch(mailbox.client, uid, "RFC822.SIZE BODYSTRUCTURE")
    if not info:
        return None
    size = int(info[b"RFC822.SIZE"])
    if include_files and size > MAX_MESSAGE:
        raise EmailToolError(
            "Message exceeds the 32 MB download limit. Read without attachments."
        )
    leaves = list(_leaves(info[b"BODYSTRUCTURE"]))
    if len(leaves) > 200:
        raise EmailToolError("Message exceeds 200 MIME parts")
    header = next(
        iter(mailbox.fetch(A(uid=uid), mark_seen=False, headers_only=True, limit=1)),
        None,
    )
    if not header:
        return None
    mime = _sections(mailbox.client, uid, [part + ".MIME" for part, _ in leaves])
    text_bytes = 0
    selected = []
    parts = []
    for part, count in leaves:
        raw = mime[part + ".MIME"]
        parsed = BytesParser(policy=policy.default).parsebytes(raw)
        kind = parsed.get_content_type()
        name = parsed.get_filename()
        body = (
            not name
            and parsed.get_content_disposition() != "attachment"
            and kind in ("text/plain", "text/html")
        )
        if body:
            text_bytes += count
        if body or include_files:
            selected.append(part)
        parts.append((part, count, parsed, body, name, kind))
    if text_bytes > MAX_TEXT:
        raise EmailToolError("Message body exceeds 2 MB")
    payloads = _sections(mailbox.client, uid, selected)
    content = {"text/plain": [], "text/html": []}
    files = []
    for part, count, parsed, body, name, kind in parts:
        payload = b""
        if part in payloads:
            parsed.set_payload(payloads[part])
            payload = parsed.get_payload(decode=True) or b""
        if body:
            try:
                value = payload.decode(parsed.get_content_charset() or "utf-8")
            except (UnicodeDecodeError, LookupError):
                value = payload.decode("utf-8", "replace")
            content[kind].append(value)
        else:
            if not name and (kind.endswith("/xml") or kind.endswith("+xml")):
                name = "invoice.xml"
            files.append(
                SimpleNamespace(
                    filename=name or "attachment",
                    content_type=kind,
                    size=len(payload) if include_files else count,
                    payload=payload,
                )
            )
    return SimpleNamespace(
        **{
            key: getattr(header, key)
            for key in (
                "headers",
                "from_",
                "to",
                "cc",
                "subject",
                "date_str",
                "flags",
                "reply_to",
            )
        },
        text="\n".join(content["text/plain"]),
        html="\n".join(content["text/html"]),
        size=size,
        attachments=files,
    )
