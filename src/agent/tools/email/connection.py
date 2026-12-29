"""Email (IMAP/SMTP) datasource connection layer.

``EmailConnection`` bundles the mailbox credentials with the resolved,
non-secret scoping config (access tier, folder allowlist, drafts folder,
recipient allowlist, unattended-send flag). It is created by the email
connection factory (``agent.connectors.connections``) and reached by the tools
via ``ToolContext.connection_for("email")``.

Connections are strictly per-operation: every tool call opens a fresh IMAP
(or SMTP) connection with an explicit socket timeout and closes it when the
operation finishes. Draft references live in the active binding. A failed
connection never leaves a shared socket for a later call.

Correctness rules enforced here (see knowledge-base/knowledge/features/email_datasource.md,
"IMAP correctness caveats"):

- Read paths open folders with EXAMINE (``readonly=True``) and fetch with
  ``mark_seen=False`` so the read tier cannot flip ``\\Seen``.
- Folder allowlist matching uses the server-reported hierarchy delimiter
  (never a hardcoded ``/``) with subtree semantics and case-insensitive INBOX.
- Special folders (Drafts/Trash/Archive/...) are resolved via RFC 6154
  SPECIAL-USE attributes from LIST, with the configured name as fallback.
- Flag changes use UID STORE alone. The library's flag() expunges the folder.
- ``move_uids`` never issues a bare EXPUNGE: server-side UID MOVE when the
  capability exists, else UID COPY + UID STORE ``\\Deleted`` + UID EXPUNGE
  scoped to exactly the moved UIDs (RFC 4315 UIDPLUS), else fail closed.
"""

import imaplib
import logging
from shared import mail_transport
from contextlib import contextmanager
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

logger = logging.getLogger(__name__)

# Explicit socket timeout for every IMAP/SMTP connection — a dead socket must
# fail fast, not wedge the tool node (cf. the search_files SSH wedge).
DEFAULT_SOCKET_TIMEOUT = 30.0

# IMAP system flags (plain strings — identical to imap_tools.MailMessageFlags,
# defined here so the module tops stay free of imap_tools imports).
SEEN_FLAG = "\\Seen"
FLAGGED_FLAG = "\\Flagged"
DELETED_FLAG = "\\Deleted"
DRAFT_FLAG = "\\Draft"

ACCESS_TIERS = ("read", "read_write", "draft", "send")

# RFC 6154 SPECIAL-USE mailbox attributes that mark well-known folders.
SPECIAL_USE_FLAGS = frozenset(
    {"\\Drafts", "\\Sent", "\\Trash", "\\Junk", "\\Archive", "\\All"}
)

# Friendly destination tokens accepted by email_move ("archive"/"trash" are
# just move destinations) mapped to the SPECIAL-USE attribute to resolve.
SPECIAL_DESTINATION_TOKENS = {
    "trash": "\\Trash",
    "archive": "\\Archive",
    "junk": "\\Junk",
    "spam": "\\Junk",
    "sent": "\\Sent",
    "drafts": "\\Drafts",
}


class EmailToolError(Exception):
    """Policy or capability refusal with an agent-readable message.

    Tools catch this and return ``f"Error: {e}"`` — never raise to the graph.
    """


def _segment_eq(a: str, b: str, first: bool) -> bool:
    """Compare one hierarchy segment; INBOX (first segment) is case-insensitive."""
    if first and a.upper() == "INBOX" and b.upper() == "INBOX":
        return True
    return a == b


def folder_name_eq(a: str, b: str) -> bool:
    """Exact folder-name equality with case-insensitive INBOX."""
    if a.upper() == "INBOX" and b.upper() == "INBOX":
        return True
    return a == b


def folder_allowed(name: str, allowlist: Sequence[str], delim: str) -> bool:
    """Check a folder name against the allowlist with subtree semantics.

    - Empty allowlist = the whole mailbox is in scope.
    - An entry allows itself and its subtree: ``AI`` allows ``AI`` and
      ``AI<delim>Processed`` for whatever hierarchy delimiter the server
      reports ('/', '.', ...).
    - INBOX is matched case-insensitively (RFC 3501); other names are
      case-sensitive.
    - Leniency: an allowlist entry written with '/' still matches on servers
      whose delimiter differs (config authors usually type '/').
    """
    if not allowlist:
        return True
    delim = delim or "/"
    name_parts = name.split(delim)
    for raw_entry in allowlist:
        entry = str(raw_entry)
        entry_parts = entry.split(delim)
        if delim != "/" and delim not in entry and "/" in entry:
            entry_parts = entry.split("/")
        if len(entry_parts) > len(name_parts):
            continue
        if all(
            _segment_eq(name_parts[i], entry_parts[i], i == 0)
            for i in range(len(entry_parts))
        ):
            return True
    return False


class EmailConnection:
    """Per-operation IMAP/SMTP connection factory plus resolved email config.

    Public attributes (the datasource-setup / tools contract):
        access: 'read' | 'read_write' | 'draft' | 'send' (default 'draft')
        folders: folder allowlist (empty = whole mailbox in scope)
        drafts_folder: fallback Drafts folder name (SPECIAL-USE wins)
        from_address: From header for compositions (defaults to username)
        recipient_allowlist: addresses or @domains permitted for new
            (non-reply) compositions
        unattended_send: direct-SMTP send permitted (default False — gated)
        username: mailbox login / identity
    """

    def __init__(self, credentials: Dict[str, Any], config: Dict[str, Any]):
        credentials = credentials or {}
        config = config or {}

        self.username: str = str(credentials.get("username") or "")
        self._password: str = str(credentials.get("password") or "")
        self._imap: Dict[str, Any] = dict(credentials.get("imap") or {})
        self._pins = dict(config.get("tls_pins") or {})
        self._smtp: Dict[str, Any] = dict(credentials.get("smtp") or {})

        access = str(config.get("access") or "draft")
        if access not in ACCESS_TIERS:
            # Fail closed to the most restrictive functional tier: an unknown
            # tier must never unlock mutations.
            logger.warning(
                "email datasource: unknown access tier %r — clamping to 'read'",
                access,
            )
            access = "read"
        self.access: str = access

        self.folders: List[str] = [
            str(f).strip() for f in (config.get("folders") or []) if str(f).strip()
        ]
        self.drafts_folder: str = str(config.get("drafts_folder") or "Drafts")
        self.from_address: str = str(config.get("from_address") or self.username)
        self.recipient_allowlist: List[str] = [
            str(a).strip()
            for a in (config.get("recipient_allowlist") or [])
            if str(a).strip()
        ]
        from threading import RLock

        self.own_drafts = {}
        self.draft_lock = RLock()
        self.connector_id = str(config.get("connector_id") or "")
        self.signature = str(config.get("signature") or "").strip()
        self.allow_all_recipients = config.get("allow_all_recipients") is True
        self.unattended_send = config.get("unattended_send") is True

    def close(self) -> None:
        """No-op — connections are per-operation and closed by ``connect()``."""

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    def _new_mailbox(self) -> Any:
        """Build and log in a fresh imap_tools MailBox (override point for tests)."""
        from imap_tools.mailbox import BaseMailBox

        if not self._imap.get("host"):
            raise EmailToolError("email connector has no IMAP host configured")
        transport = mail_transport.connect(
            "imap", self._imap, self._pins, timeout=DEFAULT_SOCKET_TIMEOUT
        )

        class VerifiedMailBox(BaseMailBox):
            def _get_mailbox_client(self):
                return transport

        mailbox = VerifiedMailBox()
        # initial_folder=None: no implicit INBOX SELECT — folder selection is
        # explicit (and readonly for read paths). The pinned imap-tools also
        # refreshes client.capabilities here, after the server authenticates us.
        try:
            mailbox.login(self.username, self._password, initial_folder=None)
        except Exception:
            mail_transport.disconnect(transport, "imap")
            raise
        return mailbox

    @contextmanager
    def connect(self) -> Iterator[Any]:
        """Yield a logged-in mailbox for one operation; always logs out."""
        mailbox = self._new_mailbox()
        try:
            yield mailbox
        finally:
            try:
                mailbox.logout()
            except Exception as e:  # noqa: BLE001 — teardown must never raise
                logger.debug("email logout failed (ignored): %s", e)

    # ------------------------------------------------------------------
    # Folder helpers (all take the live mailbox from connect())
    # ------------------------------------------------------------------

    def list_folders(self, mailbox: Any) -> List[Any]:
        """LIST the server hierarchy (FolderInfo: name, delim, flags)."""
        return list(mailbox.folder.list())

    def discover_delimiter(self, mailbox: Any) -> str:
        """Server-reported hierarchy delimiter (never assume '/')."""
        try:
            for info in self.list_folders(mailbox):
                delim = getattr(info, "delim", None)
                if delim:
                    return str(delim)
        except Exception as e:
            logger.debug("email LIST for delimiter discovery failed: %s", e)
        return "/"

    def folder_allowed(self, name: str, delim: str) -> bool:
        """Allowlist check for one folder name (subtree + INBOX-insensitive)."""
        return folder_allowed(name, self.folders, delim)

    def selectable_allowed_folders(self, mailbox: Any) -> List[Any]:
        """Allowed, selectable (non-\\Noselect) folders from LIST."""
        result = []
        for info in self.list_folders(mailbox):
            flags = tuple(getattr(info, "flags", ()) or ())
            if any(str(f).lower() == "\\noselect" for f in flags):
                continue
            if self.folder_allowed(info.name, getattr(info, "delim", "/") or "/"):
                result.append(info)
        return result

    def select_folder(
        self, mailbox: Any, folder: str, readonly: bool = True
    ) -> Optional[int]:
        """SELECT/EXAMINE a folder and return its current UIDVALIDITY.

        ``readonly=True`` issues EXAMINE — the belt to ``mark_seen=False``'s
        braces: even an accidental non-peek fetch cannot flip ``\\Seen``.
        """
        mailbox.folder.set(folder, readonly=readonly)
        try:
            status = mailbox.folder.status(folder, ["UIDVALIDITY"])
            value = status.get("UIDVALIDITY")
            return int(value) if value is not None else None
        except Exception as e:
            logger.debug("email STATUS UIDVALIDITY failed for %r: %s", folder, e)
            return None

    def read_message(self, mailbox: Any, uid: str, include_files: bool):
        from agent.tools.email.reading import read_message

        return read_message(mailbox, uid, include_files)

    def resolve_special_use(self, mailbox: Any, attribute: str) -> Optional[str]:
        """Folder name carrying a SPECIAL-USE attribute (e.g. '\\Drafts')."""
        target = attribute.lower()
        try:
            for info in self.list_folders(mailbox):
                flags = tuple(getattr(info, "flags", ()) or ())
                if any(str(f).lower() == target for f in flags):
                    return info.name
        except Exception as e:
            logger.debug("email SPECIAL-USE resolution failed: %s", e)
        return None

    def resolve_drafts_folder(self, mailbox: Any) -> str:
        """SPECIAL-USE \\Drafts folder, falling back to config.drafts_folder."""
        return self.resolve_special_use(mailbox, "\\Drafts") or self.drafts_folder

    def resolve_move_destination(
        self, mailbox: Any, destination: str
    ) -> Tuple[str, bool, bool]:
        """Resolve an email_move destination.

        Returns ``(resolved_name, is_special_use, exists_on_server)``.
        A destination naming an existing SPECIAL-USE folder, or a friendly
        token ('trash', 'archive', ...), resolves to the server's folder and
        is exempt from the folder allowlist (archive/trash are just move
        destinations per the design). Anything else must pass the allowlist.
        """
        try:
            infos = list(self.list_folders(mailbox))
        except Exception as e:
            logger.debug("email LIST for destination resolution failed: %s", e)
            return destination, False, False

        def flags(info: Any) -> set[str]:
            return {str(f).lower() for f in (getattr(info, "flags", ()) or ())}

        target = next(
            (item for item in infos if folder_name_eq(item.name, destination)), None
        )
        special = SPECIAL_DESTINATION_TOKENS.get(destination.strip().lower())
        if target is None and special:
            target = next(
                (item for item in infos if special.lower() in flags(item)), None
            )
        if target is None:
            return destination, False, False

        names = flags(target)
        if names.intersection({r"\drafts", r"\sent"}) or target.name.casefold() in {
            "drafts",
            "sent",
            self.drafts_folder.casefold(),
        }:
            raise EmailToolError(
                "Moving incoming messages into Drafts or Sent is not allowed"
            )
        is_special = bool(names.intersection({r"\archive", r"\trash", r"\junk"}))
        return target.name, is_special, True

    # ------------------------------------------------------------------
    # Mutation helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _uid_command(mailbox: Any, command: str, *args: str | bytes) -> None:
        """Check each mutation before allowing the next step of a move."""
        try:
            status, _ = mailbox.client.uid(command, *args)
        except (imaplib.IMAP4.error, OSError) as exc:
            raise EmailToolError(f"UID {command} failed ({exc})") from exc
        if status != "OK":
            raise EmailToolError(f"UID {command} failed ({status})")

    def flag_uids(
        self, mailbox: Any, uids: Sequence[str], flag: str, value: bool
    ) -> None:
        """Change one system flag without imap_tools.flag()'s bare EXPUNGE."""
        operation = "+FLAGS.SILENT" if value else "-FLAGS.SILENT"
        self._uid_command(mailbox, "STORE", ",".join(uids), operation, f"({flag})")

    def move_uids(self, mailbox: Any, uids: Sequence[str], destination: str) -> None:
        """Use UID MOVE or the UIDPLUS sequence, never the library's move fallback."""
        from imap_tools.utils import encode_folder

        uid_set = ",".join(uids)
        capabilities = {
            str(c).upper() for c in (getattr(mailbox.client, "capabilities", ()) or ())
        }
        if "MOVE" in capabilities:
            self._uid_command(mailbox, "MOVE", uid_set, encode_folder(destination))
            return
        if "UIDPLUS" in capabilities:
            self._uid_command(mailbox, "COPY", uid_set, encode_folder(destination))
            try:
                self.flag_uids(mailbox, uids, DELETED_FLAG, True)
                self._uid_command(mailbox, "EXPUNGE", uid_set)
            except EmailToolError as exc:
                raise EmailToolError(
                    f"{exc} after messages were copied to '{destination}'. "
                    "Check both folders before retrying the move."
                ) from exc
            return
        raise EmailToolError(
            "this IMAP server supports neither MOVE nor UIDPLUS, so a move "
            "cannot be performed safely (a bare EXPUNGE could destroy other "
            "deleted-flagged messages). Failing closed — no changes were made."
        )

    # ------------------------------------------------------------------
    # SMTP (send tier)
    # ------------------------------------------------------------------

    def open_smtp(self) -> Any:
        """Open and authenticate an SMTP connection (caller must quit())."""
        if not self._smtp.get("host"):
            raise EmailToolError("email connector has no SMTP server configured")
        smtp = mail_transport.connect(
            "smtp", self._smtp, self._pins, timeout=DEFAULT_SOCKET_TIMEOUT
        )
        try:
            smtp.ehlo()
            smtp.login(self.username, self._password)
        except Exception:
            mail_transport.disconnect(smtp, "smtp")
            raise
        return smtp


class Mailboxes:
    def __init__(self):
        self.accounts = {}

    @property
    def access(self) -> str:
        """Report available session capabilities. Each tool still checks its account."""
        return max(
            (conn.access for conn in self.accounts.values()),
            key=ACCESS_TIERS.index,
            default="read",
        )

    def add(self, name, conn):
        key = name.strip() or conn.username
        if key in self.accounts:
            key = f"{key} ({conn.connector_id or conn.username})"
        if not key or key in self.accounts:
            raise EmailToolError("Each mailbox needs a unique connector name")
        self.accounts[key] = conn

    def close(self):
        for conn in self.accounts.values():
            conn.close()
