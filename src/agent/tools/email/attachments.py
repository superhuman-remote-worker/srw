"""Workspace attachments and the common SMTP/IMAP/Graph MIME format."""

import mimetypes
from dataclasses import dataclass
from email import policy
from email.message import EmailMessage
from email.parser import BytesParser
from pathlib import PurePosixPath

from agent.tools.email.connection import EmailToolError
from agent.tools.workspace.files import load_workspace_file

MAX_BYTES = 18_000_000
WIRE = policy.SMTP.clone(cte_type="7bit")
_TYPES = {
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".ics": "text/calendar",
    ".eml": "message/rfc822",
}


@dataclass(frozen=True)
class Attachment:
    path: str
    data: bytes

    @property
    def name(self) -> str:
        return PurePosixPath(self.path).name

    def describe(self) -> str:
        source = " (from another mail)" if self.path.startswith("emails/") else ""
        return f"Attachment: {self.name} ({len(self.data):,} bytes){source}"

    def attach(self, msg: EmailMessage) -> None:
        kind = (
            _TYPES.get(PurePosixPath(self.name).suffix.lower())
            or mimetypes.guess_type(self.name)[0]
            or "application/octet-stream"
        )
        major, minor = kind.split("/", 1)
        if kind == "message/rfc822":
            parsed = BytesParser(policy=WIRE).parsebytes(self.data)
            if not parsed.keys() or parsed.defects:
                raise EmailToolError(f"Invalid attached message {self.name}")
            msg.add_attachment(parsed, filename=self.name)
        else:
            msg.add_attachment(
                self.data, maintype=major, subtype=minor, filename=self.name
            )
        msg.get_payload()[-1].set_param("name", self.name, header="Content-Type")


def load_attachments(context, paths: list[str] | None) -> list[Attachment]:
    result = []
    remaining = MAX_BYTES
    for path in paths or ():
        try:
            relative, data = load_workspace_file(context, path, max_bytes=remaining)
        except (OSError, ValueError) as exc:
            raise EmailToolError(
                f"Cannot attach {path!r} (18 MB total limit). {exc}"
            ) from exc
        result.append(Attachment(relative, data))
        remaining -= len(data)
    return result


def enforce_size(message: EmailMessage, *, smtp=None, mailbox=None) -> bytes:
    data = message.as_bytes(policy=WIRE)
    if not data.isascii():
        raise EmailToolError("Attachment cannot be represented as 7-bit MIME")
    limits = []
    if smtp is not None:
        limits.append(getattr(smtp, "esmtp_features", {}).get("size"))
    if mailbox is not None:
        limits.extend(
            c.split("=", 1)[1]
            for c in mailbox.client.capabilities
            if c.startswith("APPENDLIMIT=")
        )
    for value in limits:
        if str(value).isdigit() and 0 < int(value) < len(data):
            raise EmailToolError(
                f"Encoded message exceeds server limit of {value} bytes"
            )
    return data
