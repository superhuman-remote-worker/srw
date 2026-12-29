"""Email datasource tools (IMAP/SMTP and Microsoft Graph).

Eight tools over a mailbox attached as an ``email`` datasource, tiered by
``config.access`` (read → read_write → draft → send). Dispatch-time tool
selection is the primary tier gate; the per-call checks here are the backup:
defensive tier re-check, the folder allowlist (the ONLY folder enforcement
point — IMAP has no folder-scoped credentials), the send gate, and read-path
EXAMINE/peek discipline.

Context discipline (mirrors the web_search fix, src/agent/tools/research/web.py):
message bodies are written to workspace files and only a bounded snippet is
returned, wrapped in an untrusted-content fence. Attachments are metadata-only
unless explicitly fetched, and are never inlined.

The connection object is an ``EmailConnection``
(src/agent/tools/email/connection.py) injected via
``ToolContext.connection_for("email")``.
"""

import logging
import re
from pathlib import PurePosixPath
from typing import Annotated, Any, Dict, List, Optional, Sequence, Tuple

from langchain_core.tools import tool
from pydantic import BeforeValidator

from agent.tools.context import ToolContext
from agent.tools.email.attachments import Attachment, WIRE, load_attachments
from shared.mail_addresses import address, addresses, permitted
from agent.tools.email import sending
from agent.tools.email.connection import (
    FLAGGED_FLAG,
    SEEN_FLAG,
    EmailToolError,
    folder_name_eq,
)

from shared.tool_catalog.definitions import (
    EMAIL_TOOLS_METADATA as EMAIL_TOOLS_METADATA,
)
from shared.untrusted_content import fence_untrusted
from agent.tools.workspace.files import save_workspace_file

logger = logging.getLogger(__name__)


def _uid_text(value: Any) -> Any:
    """Models sometimes echo the decimal identifier as a JSON integer."""
    if type(value) is int and 0 < value <= 0xFFFFFFFF:
        return str(value)
    return value


_UID = Annotated[str, BeforeValidator(_uid_text)]

# Snippet/inline bounds — compaction only runs at phase boundaries, so the
# tool must bound its own return string up front (web.py precedent).
MAX_SNIPPET_CHARS = 1000
MAX_INLINE_FALLBACK_CHARS = 6000
DEFAULT_PAGE_SIZE = 20
MAX_PAGE_SIZE = 50
MAX_SEARCH_RESULTS = 50

_TIER_RANK = {"read": 0, "read_write": 1, "draft": 2, "send": 3}

# SPECIAL-USE attributes excluded from all-folder search sweeps unless the
# folder is explicitly allowlisted (Gmail excludes them server-side too).
_SEARCH_SWEEP_EXCLUDED = ("\\Trash", "\\Junk", "\\All")

_ZERO_WIDTH_RE = re.compile(
    "[\\u00ad\\u061c\\u200b-\\u200f\\u202a-\\u202e\\u2060-\\u206f\\ufeff\\U000e0000-\\U000e007f]"
)
_HIDDEN_STYLE_RE = re.compile(
    r"display:\s*none|visibility:\s*hidden|font-size:\s*(?:0(?:\.\d+)?|[1-3](?:\.\d+)?(?:px|pt))\b"
    r"|opacity:\s*0(?:\.0+)?\b|(?:^|;)\s*color:\s*(?:#(?:f[0-9a-f]){3}\b|#fff\b|white|transparent|rgb\(\s*(?:(?:24\d|25[0-5])\s*,\s*){2}(?:24\d|25[0-5])\s*\))"
    r"|(?:left|top):\s*-\d{3,}",
    re.IGNORECASE,
)
_HTML_TAG_HINT_RE = re.compile(
    r"<(?:html|head|body|div|span|p|table|tr|td|img|a|style|script|font|strong|em|ul|ol|li)(?:\s[^<>]*)?/?>",
    re.IGNORECASE,
)


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


def _human_size(size_bytes: int) -> str:
    """Format bytes as human-readable size."""
    size = float(size_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024:
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{size:.1f} TB"


def _strip_zero_width(text: str) -> str:
    """Remove zero-width/invisible unicode (a hidden-content smuggling channel)."""
    return _ZERO_WIDTH_RE.sub("", text or "")


def _clean_inline(text: str, max_len: int = 200) -> str:
    """Sanitize an untrusted header value for inline display: strip
    zero-width unicode and brace chars (tool output can flow through
    str.format in prompt assembly), collapse whitespace, bound length."""
    cleaned = _strip_zero_width(str(text or ""))
    cleaned = cleaned.replace("{", "").replace("}", "")
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if len(cleaned) > max_len:
        return cleaned[:max_len].rstrip() + "..."
    return cleaned


def _truncate_snippet(content: str, max_chars: int = MAX_SNIPPET_CHARS) -> str:
    """Bound content to a compact snippet (web.py:_truncate_snippet shape)."""
    if not content:
        return ""
    text = content.strip()
    if len(text) > max_chars:
        return text[:max_chars].rstrip() + "..."
    return text


def _strip_hidden_html(html: str) -> str:
    """Visible text from HTML with hidden content removed.

    Drops script/style/head, HTML comments, elements styled invisible
    (display:none, visibility:hidden, zero font-size, zero opacity,
    white-on-white, offscreen positioning) and the ``hidden`` attribute,
    then strips zero-width unicode from the extracted text. Defense-in-depth
    per the design doc — the primary control is architectural.
    """
    try:
        from bs4 import BeautifulSoup, Comment
    except ImportError:
        text = re.sub(r"<!--.*?-->", " ", html or "", flags=re.S)
        text = re.sub(r"<[^>]+>", " ", text)
        return _strip_zero_width(re.sub(r"[ \t]+", " ", text)).strip()

    soup = BeautifulSoup(html or "", "html.parser")
    for tag in soup(["script", "style", "head", "title", "meta"]):
        tag.decompose()
    for comment in soup.find_all(string=lambda s: isinstance(s, Comment)):
        comment.extract()
    for tag in soup.find_all(style=_HIDDEN_STYLE_RE):
        tag.decompose()
    for tag in soup.find_all(attrs={"hidden": True}):
        tag.decompose()
    text = soup.get_text(separator="\n", strip=True)
    return _strip_zero_width(text)


def _looks_like_html(body: str) -> bool:
    return bool(_HTML_TAG_HINT_RE.search(body or ""))


def _html_to_text(body: str) -> str:
    """Flatten an HTML-looking body to plain text (drafts are plain-text-only)."""
    protected = re.sub(r"<([^<>\s]+@[^<>\s]+)>", r"&lt;\1&gt;", body)
    return _strip_hidden_html(protected)


def _safe_component(name: str, max_len: int = 100) -> str:
    """Sanitize a folder/uid/filename for use as one workspace path component."""
    base = str(name or "").strip().split("/")[-1].split("\\")[-1]
    safe = re.sub(r"[^\w .()-]", "_", _strip_zero_width(base)).strip("._") or "item"
    return safe[:max_len]


def _safe_folder_component(folder: str, max_len: int = 100) -> str:
    """Sanitize a full folder path (incl. hierarchy) to one path component."""
    safe = (
        re.sub(r"[^A-Za-z0-9_.-]", "_", str(folder or "").strip()).strip(".")
        or "folder"
    )
    return safe[:max_len]


def _uid_sort_key(uid: Any) -> int:
    text = str(uid)
    return int(text) if text.isdigit() else 0


def _raw_header(msg: Any, name: str) -> str:
    """First raw value of a header (for compose paths — no display cleaning)."""
    try:
        values = msg.headers.get(name.lower()) or ()
    except Exception:
        return ""
    for value in values:
        value = re.sub(r"\s+", " ", str(value)).strip()
        if value:
            return value
    return ""


def _display_header(msg: Any, name: str, max_len: int = 300) -> str:
    from email.header import decode_header, make_header

    raw = _raw_header(msg, name)
    try:
        raw = str(make_header(decode_header(raw)))
    except (ValueError, LookupError, UnicodeError):
        pass
    return _clean_inline(raw, max_len)


def _parse_date_arg(value: str, param: str) -> Any:
    import datetime as _dt

    try:
        return _dt.datetime.strptime(value.strip(), "%Y-%m-%d").date()
    except ValueError:
        raise EmailToolError(
            f"'{param}' must be a date in YYYY-MM-DD form, got {value!r}"
        ) from None


def _parse_recipients(value: Optional[Sequence[str]], param: str) -> List[str]:
    try:
        return [str(address(raw)) for raw in value or []]
    except ValueError as exc:
        raise EmailToolError(f"Invalid {param} email address. {exc}") from exc


def _reply_addresses(msg: Any, header: str, fallback: Sequence[str]) -> list[str]:
    # The convenience properties on imap_tools messages discard display
    # names, and a malformed second mailbox must never silently disappear.
    values = (getattr(msg, "headers", {}) or {}).get(header, ())
    if values:
        return [
            str(a)
            for value in values
            for a in addresses(re.sub(r"\r?\n[ \t]+", " ", value))
        ]
    return _parse_recipients(fallback, header)


def _format_envelope(msg: Any) -> str:
    date_part = ""
    date_val = getattr(msg, "date", None)
    if date_val is not None:
        try:
            date_part = date_val.strftime("%Y-%m-%d %H:%M")
        except Exception:
            date_part = str(date_val)
    if not date_part:
        date_part = _clean_inline(getattr(msg, "date_str", "") or "", 32)
    flags = ",".join(getattr(msg, "flags", ()) or ()) or "-"
    size = _human_size(int(getattr(msg, "size", 0) or 0))
    sender = _clean_inline(getattr(msg, "from_", "") or "?", 60)
    subject = _clean_inline(getattr(msg, "subject", "") or "(no subject)", 100)
    return fence_untrusted(
        f"  UID {msg.uid} | {date_part} | {sender} | {subject} | {flags} | {size}",
        origin="email",
    )


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------


def create_email_tools(context: ToolContext) -> List[Any]:
    """Create email tools with injected context.

    Builds all 8 tools regardless of tier — dispatch-time selection is the
    tool-set authority; the closures here enforce what selection cannot
    express (folder allowlist, tier re-check, uidvalidity, send gate).

    Args:
        context: ToolContext with an email connector (EmailConnection)

    Returns:
        List of LangChain tool functions
    """
    conn = context.connection_for("email")
    if not conn:
        raise ValueError("Email connector not available in context")

    from agent.tools.email.connection import Mailboxes
    from agent.tools.email.mailboxes import multiple_tools

    if isinstance(conn, Mailboxes):
        return multiple_tools(context, conn, _tools_for)
    return _tools_for(context, conn, conn, "")


def _tools_for(context, conn, binding, mailbox_path):
    graph = getattr(conn, "graph", None)
    if graph is not None:
        graph.request_token = lambda body: sending.runtime_request(
            context, "graph-token", body
        )
    workspace = context.workspace_manager

    # -- shared closure helpers ------------------------------------------

    def _imap_query(**kwargs: Any) -> Any:
        from imap_tools.query import A

        return kwargs if graph else A(**kwargs)

    def _binding_refusal() -> Optional[str]:
        """Reject a closure whose captured datasource is no longer current."""

        if context.connection_for("email") is binding:
            return None
        return (
            "Error: the email connector binding changed or was detached after "
            "this tool was loaded. Retry on the next turn so the current "
            "mailbox tools and access policy can be applied."
        )

    def _can_write_workspace() -> bool:
        if workspace is None:
            return False
        backend = getattr(workspace, "backend", None)
        return bool(getattr(backend, "supports_file_tools", True))

    def _tier_refusal(required: str) -> Optional[str]:
        binding_refusal = _binding_refusal()
        if binding_refusal:
            return binding_refusal
        have = _TIER_RANK.get(getattr(conn, "access", "read"), 0)
        if have < _TIER_RANK[required]:
            return (
                f"Error: this mailbox is attached with access tier "
                f"'{conn.access}', which does not permit this operation "
                f"(requires '{required}'). Ask the connector owner to raise "
                "the access tier if this is needed."
            )
        return None

    def _folder_refusal(mailbox: Any, folder: str) -> Optional[str]:
        if not folder or not str(folder).strip():
            return "Error: 'folder' is required. Use email_list_folders first."
        if not conn.folders:
            return None
        delim = conn.discover_delimiter(mailbox)
        if not conn.folder_allowed(folder, delim):
            scope = ", ".join(conn.folders)
            return (
                f"Error: folder '{folder}' is outside this mailbox's allowed "
                f"folders ({scope}). Use email_list_folders to see what is "
                "accessible."
            )
        return None

    def _uids_refusal(
        uids: Sequence[str],
    ) -> Tuple[Optional[str], List[str]]:
        """Validate a UID batch; returns (refusal_message_or_None, cleaned_uids)."""
        cleaned = [str(u).strip() for u in (uids or []) if str(u).strip()]
        if not cleaned:
            return ("Error: 'uids' must be a non-empty list of message UIDs.", [])
        # UID commands take a sequence set. Accept only individual IMAP UIDs,
        # never ranges or a wildcard that would widen the requested mutation.
        bad = [
            u
            for u in cleaned
            if not re.fullmatch(r"[1-9][0-9]{0,9}", u) or int(u) > 0xFFFFFFFF
        ]
        if bad:
            return (
                f"Error: invalid UID(s) {', '.join(bad)} — pass the numeric "
                "UIDs shown by email_list/email_search.",
                [],
            )
        return (None, cleaned)

    def _present(mailbox, requested):
        found = set(mailbox.uids(_imap_query(uid=requested)))
        present = list(dict.fromkeys(uid for uid in requested if uid in found))
        missing = [uid for uid in requested if uid not in found]
        if not present:
            raise EmailToolError("UIDs not found: " + ", ".join(missing))
        suffix = f" UID(s) not found: {', '.join(missing)}." if missing else ""
        return present, suffix

    def _uidvalidity_refusal(
        claimed: str, actual: Optional[int], folder: str
    ) -> Optional[str]:
        claimed_str = str(claimed).strip()
        if not claimed_str.isdigit():
            return (
                "Error: 'uidvalidity' must echo the UIDVALIDITY value shown "
                f"by email_list/email_search for '{folder}'. Re-run "
                "email_list to get fresh UIDs and UIDVALIDITY."
            )
        if actual is None:
            return (
                f"Error: could not verify UIDVALIDITY for '{folder}' — "
                "refusing the mutation to avoid acting on stale UIDs. "
                "Re-run email_list and retry."
            )
        if int(claimed_str) != actual:
            return (
                f"Error: UIDVALIDITY for '{folder}' changed "
                f"({claimed_str} -> {actual}). The folder was recreated and "
                "old UIDs are stale — re-run email_list and retry with "
                "fresh UIDs."
            )
        return None

    def _fetch_one(mailbox: Any, uid: str, headers_only: bool) -> Optional[Any]:
        messages = list(
            mailbox.fetch(
                _imap_query(uid=uid),
                mark_seen=False,
                headers_only=headers_only,
                limit=1,
            )
        )
        return messages[0] if messages else None

    def _compose_message(
        mailbox: Optional[Any],
        subject: str,
        body: str,
        to: Optional[Sequence[str]],
        cc: Optional[Sequence[str]],
        reply_to_uid: str,
        folder: str,
        reply_all: bool,
        files: list[Attachment],
        *,
        unattended: bool = False,
        reviewed: bool = False,
        footer: str = "",
    ) -> Tuple[Any, List[str], List[str], str, List[str]]:
        """Build the outgoing EmailMessage enforcing the recipient policy.

        Drafts allow thread or listed addresses. Unattended messages require
        every recipient to be listed. Session review binds the final addresses.
        Returns (msg, to_list, cc_list, subject, notes).
        Raises EmailToolError on refusal.
        """
        from email.message import EmailMessage
        from email.utils import formatdate, make_msgid

        notes: List[str] = []
        body_text = _strip_zero_width(str(body or ""))
        if not body_text.strip():
            raise EmailToolError("'body' is required")
        if _looks_like_html(body_text):
            body_text = _html_to_text(body_text)
            notes.append(
                "Note: HTML in the body was stripped — compositions are "
                "plain text only."
            )

        to_list = _parse_recipients(to, "to")
        cc_list = _parse_recipients(cc, "cc")
        in_reply_to = ""
        references = ""
        thread_addrs: set[str] = set()

        if reply_to_uid:
            if mailbox is None:
                raise EmailToolError("internal: reply compose requires a mailbox")
            uid_str = str(reply_to_uid).strip()
            if not uid_str.isdigit():
                raise EmailToolError(
                    "reply_to_uid must be a numeric UID from email_list/email_search"
                )
            if not folder or not str(folder).strip():
                raise EmailToolError(
                    "replying requires 'folder' (the folder containing the "
                    "message being replied to)"
                )
            if conn.folders:
                delim = conn.discover_delimiter(mailbox)
                if not conn.folder_allowed(folder, delim):
                    raise EmailToolError(
                        f"folder '{folder}' is outside this mailbox's allowed "
                        f"folders ({', '.join(conn.folders)})"
                    )
            conn.select_folder(mailbox, folder, readonly=True)
            source = _fetch_one(mailbox, uid_str, headers_only=True)
            if source is None:
                raise EmailToolError(
                    f"no message with UID {uid_str} in '{folder}' — re-run "
                    "email_list (UIDs may have changed)"
                )

            def key(item):
                return address(item).addr_spec.lower()

            own = {key(conn.from_address), conn.username.lower()}
            sender = _reply_addresses(
                source, "from", [source.from_] if source.from_ else []
            )
            source_to = _reply_addresses(source, "to", source.to)
            source_cc = _reply_addresses(source, "cc", source.cc)
            reply = _reply_addresses(source, "reply-to", source.reply_to) or sender
            thread_addrs = {key(a) for a in [*sender, *source_to, *source_cc, *reply]}
            if not to_list:
                to_list = [a for a in reply if key(a) not in own] or reply
            if reply_all:
                seen = own | {key(a) for a in to_list + cc_list}
                for bucket, others in ((to_list, source_to), (cc_list, source_cc)):
                    for item in others:
                        if key(item) not in seen:
                            bucket.append(item)
                            seen.add(key(item))
            source_mid = _raw_header(source, "message-id")
            source_refs = _raw_header(source, "references")
            if source_mid:
                in_reply_to = source_mid
                references = (
                    f"{source_refs} {source_mid}".strip() if source_refs else source_mid
                )
            if not str(subject or "").strip():
                source_subject = getattr(source, "subject", "") or ""
                subject = (
                    source_subject
                    if source_subject.lower().startswith("re:")
                    else f"Re: {source_subject}".strip()
                )
        else:
            if reply_all:
                raise EmailToolError("reply_all requires reply_to_uid")
            if not to_list:
                raise EmailToolError(
                    "recipients required: pass reply_to_uid (+ folder) to "
                    "reply in-thread, or 'to' addresses that match the "
                    "connector recipient allowlist"
                )

        if not to_list:
            raise EmailToolError("No valid To recipient in the original message")
        rejected = [
            addr
            for addr in [*to_list, *cc_list]
            if not reviewed
            and (unattended or address(addr).addr_spec.lower() not in thread_addrs)
            and not permitted(
                addr, conn.recipient_allowlist, everyone=conn.allow_all_recipients
            )
        ]
        if rejected:
            raise EmailToolError(
                f"Recipient(s) not permitted by the mailbox list: {', '.join(rejected)}. No mail sent."
            )

        subject = _clean_inline(subject, 300) or "(no subject)"
        sender_address = address(conn.from_address)
        msg = EmailMessage(policy=WIRE)
        msg["From"] = sender_address
        msg["To"] = [address(item) for item in to_list]
        if cc_list:
            msg["Cc"] = [address(item) for item in cc_list]
        msg["Subject"] = subject
        msg["Date"] = formatdate(localtime=True)
        msg["Message-ID"] = make_msgid(domain=sender_address.domain)
        if in_reply_to:
            msg["In-Reply-To"] = in_reply_to
            msg["References"] = references
        if unattended:
            msg["Auto-Submitted"] = "auto-generated"
            msg["X-Auto-Response-Suppress"] = "All"
        split = re.search(
            r"(?m)^(?:>|On .+ wrote:|Am .+ schrieb .+:|-----Original Message-----)",
            body_text,
        )
        current = body_text[: split.start()] if split else body_text
        quoted = body_text[split.start() :] if split else ""
        for extra in (conn.signature, footer):
            if extra and extra not in current:
                current = current.rstrip() + "\n\n" + extra
        body_text = current.rstrip() + ("\n\n" + quoted if quoted else "")
        msg.set_content(body_text, cte="quoted-printable")
        for file in files:
            file.attach(msg)
            notes.append(file.describe())
        return msg, to_list, cc_list, subject, notes

    # -- tools ------------------------------------------------------------

    @tool
    def email_list_folders() -> str:
        """List the mailbox folders this job may access, with message counts.

        Shows every folder within the datasource's folder allowlist (or the
        whole mailbox when no allowlist is set), each with total and unseen
        message counts. Start here to learn folder names and the hierarchy
        delimiter before listing or searching.

        Returns:
            Folder list with counts, or error message
        """
        binding_refusal = _binding_refusal()
        if binding_refusal:
            return binding_refusal
        try:
            with conn.connect() as mailbox:
                infos = conn.selectable_allowed_folders(mailbox)
                delim = infos[0].delim if infos else conn.discover_delimiter(mailbox)
                counts = []
                for info in infos:
                    try:
                        status = mailbox.folder.status(
                            info.name, ["MESSAGES", "UNSEEN"]
                        )
                        counts.append(
                            f"  {info.name} — {status.get('MESSAGES', '?')} "
                            f"message(s), {status.get('UNSEEN', '?')} unseen"
                        )
                    except Exception:
                        counts.append(f"  {info.name} — (counts unavailable)")
            if not counts:
                scope = ", ".join(conn.folders) or "(whole mailbox)"
                return (
                    f"No accessible folders found (allowlist: {scope}). "
                    "The allowlisted folders may not exist on the server."
                )
            scope = ", ".join(conn.folders) or "(whole mailbox)"
            header = (
                f"Email folders (access scope: {scope}; hierarchy delimiter '{delim}'):"
            )
            return "\n".join([header, *counts])
        except EmailToolError as e:
            return f"Error: {e}"
        except Exception as e:
            logger.exception("email_list_folders failed")
            return f"Error listing folders: {e}"

    @tool
    def email_list(folder: str, limit: int = DEFAULT_PAGE_SIZE, page: int = 1) -> str:
        """List message envelopes in a folder, newest first.

        Returns one line per message: UID, date, sender, subject, flags and
        size, plus the folder's UIDVALIDITY. Messages are addressed by UID —
        echo the shown uidvalidity value in email_move/email_flag calls.
        Listing never marks messages as read.

        Args:
            folder: Folder to list (e.g. "INBOX" or "AI")
            limit: Envelopes per page (default 20, max 50)
            page: 1-based page number; page 1 holds the newest messages

        Returns:
            Envelope listing with UIDVALIDITY, or error message
        """
        binding_refusal = _binding_refusal()
        if binding_refusal:
            return binding_refusal
        try:
            limit_n = max(1, min(int(limit), MAX_PAGE_SIZE))
            page_n = max(1, int(page))
            with conn.connect() as mailbox:
                refusal = _folder_refusal(mailbox, folder)
                if refusal:
                    return refusal
                uidvalidity = conn.select_folder(mailbox, folder, readonly=True)
                start = (page_n - 1) * limit_n
                if graph:
                    total, messages = mailbox.page(start, limit_n)
                else:
                    all_uids = list(mailbox.uids("ALL"))
                    total = len(all_uids)
                    ordered = sorted(all_uids, key=_uid_sort_key, reverse=True)
                    page_uids = ordered[start : start + limit_n]
                    messages = []
                    if page_uids:
                        messages = list(
                            mailbox.fetch(
                                _imap_query(uid=page_uids),
                                mark_seen=False,
                                headers_only=True,
                                bulk=True,
                            )
                        )
                        messages.sort(key=lambda m: _uid_sort_key(m.uid), reverse=True)
            pages = max(1, -(-total // limit_n))
            uv_str = uidvalidity if uidvalidity is not None else "unknown"
            lines = [
                f"Folder '{folder}' — {total} message(s), page {page_n}/{pages}, "
                f"newest first (UIDVALIDITY {uv_str})"
            ]
            if messages:
                lines.extend(_format_envelope(m) for m in messages)
            else:
                lines.append("  (no messages on this page)")
            lines.append(
                f"Read with email_read('{folder}', uid); pass "
                f"uidvalidity={uv_str} to email_move/email_flag."
            )
            return "\n".join(lines)
        except EmailToolError as e:
            return f"Error: {e}"
        except Exception as e:
            logger.exception("email_list failed for folder %s", folder)
            return f"Error listing folder '{folder}': {e}"

    @tool
    def email_search(
        query: str = "",
        from_addr: str = "",
        to_addr: str = "",
        subject: str = "",
        since: str = "",
        before: str = "",
        unseen: Optional[bool] = None,
        folder: str = "",
        limit: int = DEFAULT_PAGE_SIZE,
    ) -> str:
        """Search messages by text, sender, recipient, subject, date, or unread state.

        Searches one allowed folder, or every allowed folder when 'folder' is
        omitted. Date filters are DATE-ONLY (no time of day), compared against
        the server's received date in the server's timezone: 'since' is
        inclusive, 'before' is exclusive. Results are envelopes with UIDs,
        newest first per folder. Searching never marks messages as read.

        Args:
            query: Free-text search over message content
            from_addr: Match sender address/text
            to_addr: Match recipient address/text
            subject: Match subject text
            since: Received on/after this date, YYYY-MM-DD (inclusive)
            before: Received strictly before this date, YYYY-MM-DD (exclusive)
            unseen: True = only unread; False = only read; omit for both
            folder: Restrict to one allowed folder; omit to search all allowed
            limit: Max envelopes to return (default 20, max 50)

        Returns:
            Matching envelopes grouped by folder, or error message
        """
        binding_refusal = _binding_refusal()
        if binding_refusal:
            return binding_refusal
        try:
            limit_n = max(1, min(int(limit), MAX_SEARCH_RESULTS))
            criteria_kwargs: Dict[str, Any] = {}
            if query.strip():
                criteria_kwargs["text"] = query.strip()
            if from_addr.strip():
                criteria_kwargs["from_"] = from_addr.strip()
            if to_addr.strip():
                criteria_kwargs["to"] = to_addr.strip()
            if subject.strip():
                criteria_kwargs["subject"] = subject.strip()
            if since.strip():
                criteria_kwargs["date_gte"] = _parse_date_arg(since, "since")
            if before.strip():
                criteria_kwargs["date_lt"] = _parse_date_arg(before, "before")
            if unseen is not None:
                criteria_kwargs["seen"] = not unseen
            criteria = _imap_query(**criteria_kwargs) if criteria_kwargs else "ALL"

            with conn.connect() as mailbox:
                if folder and folder.strip():
                    refusal = _folder_refusal(mailbox, folder)
                    if refusal:
                        return refusal
                    targets = [folder]
                else:
                    targets = []
                    for info in conn.selectable_allowed_folders(mailbox):
                        flags = tuple(getattr(info, "flags", ()) or ())
                        excluded = any(str(f) in _SEARCH_SWEEP_EXCLUDED for f in flags)
                        explicitly_allowed = any(
                            folder_name_eq(info.name, entry) for entry in conn.folders
                        )
                        if excluded and not explicitly_allowed:
                            continue
                        targets.append(info.name)
                    if not targets:
                        return (
                            "No searchable folders found within the allowed "
                            "folder scope."
                        )

                shown = 0
                total_matches = 0
                blocks: List[str] = []
                for name in targets:
                    uidvalidity = conn.select_folder(mailbox, name, readonly=True)
                    try:
                        matched = list(mailbox.uids(criteria, charset="UTF-8"))
                    except Exception:
                        # Some servers BAD an explicit CHARSET — retry default.
                        matched = list(mailbox.uids(criteria))
                    total_matches += len(matched)
                    if shown >= limit_n or not matched:
                        continue
                    ordered = (
                        matched
                        if graph
                        else sorted(matched, key=_uid_sort_key, reverse=True)
                    )
                    take = ordered[: limit_n - shown]
                    messages = list(
                        mailbox.fetch(
                            _imap_query(uid=take),
                            mark_seen=False,
                            headers_only=True,
                            bulk=True,
                        )
                    )
                    messages.sort(
                        key=lambda m: m.date_str if graph else _uid_sort_key(m.uid),
                        reverse=True,
                    )
                    uv_str = uidvalidity if uidvalidity is not None else "unknown"
                    blocks.append(
                        f"Folder '{name}' (UIDVALIDITY {uv_str}) — "
                        f"{len(matched)} match(es):"
                    )
                    blocks.extend(_format_envelope(m) for m in messages)
                    shown += len(take)

            if total_matches == 0:
                return "No messages matched the search."
            header = (
                f"Search results — {total_matches} match(es), showing {shown}, "
                "newest first:"
            )
            footer = (
                "Read with email_read(folder, uid); echo the folder's "
                "UIDVALIDITY in email_move/email_flag."
            )
            return "\n".join([header, *blocks, footer])
        except EmailToolError as e:
            return f"Error: {e}"
        except Exception as e:
            logger.exception("email_search failed")
            return f"Error searching mailbox: {e}"

    @tool
    def email_read(folder: str, uid: _UID, fetch_attachments: bool = False) -> str:
        """Read one message: headers plus a bounded snippet of the body.

        The full body is saved to the workspace at
        emails/<folder>/<uid>/body.txt (raw HTML only with fetch_attachments);
        the returned snippet is bounded and the body text is treated as
        untrusted third-party content. Attachments are listed as metadata
        (name/size/type) only — set fetch_attachments=True to save them to
        emails/<folder>/<uid>/att/. Reading never marks the message as read.

        Args:
            folder: Folder containing the message
            uid: Message UID from email_list/email_search
            fetch_attachments: Save attachment files to the workspace
                (default False: metadata only)

        Returns:
            Headers (incl. Message-ID/In-Reply-To/References), fenced snippet,
            and saved-file pointers, or error message
        """
        binding_refusal = _binding_refusal()
        if binding_refusal:
            return binding_refusal
        try:
            uid_str = str(uid).strip()
            if not uid_str.isdigit():
                return (
                    "Error: 'uid' must be a numeric UID from email_list/email_search."
                )
            with conn.connect() as mailbox:
                refusal = _folder_refusal(mailbox, folder)
                if refusal:
                    return refusal
                uidvalidity = conn.select_folder(mailbox, folder, readonly=True)
                msg = conn.read_message(mailbox, uid_str, fetch_attachments)
                if msg is None:
                    return (
                        f"Error: no message with UID {uid_str} in '{folder}' — "
                        "re-run email_list (UIDs may have changed)."
                    )

            uv_str = uidvalidity if uidvalidity is not None else "unknown"
            sender = _display_header(msg, "from") or _clean_inline(
                getattr(msg, "from_", "") or "(unknown)"
            )
            header_lines = [
                f"Email — folder: {folder} | UID: {uid_str} | UIDVALIDITY: {uv_str}",
                f"From: {sender}",
                f"To: {_clean_inline(', '.join(getattr(msg, 'to', ()) or ()))}",
            ]
            reply_to = _display_header(msg, "reply-to") or _clean_inline(
                ", ".join(getattr(msg, "reply_to", ()) or ())
            )
            if reply_to and reply_to != sender:
                header_lines.append(f"Reply-To: {reply_to}")
            authentication = _display_header(msg, "authentication-results")
            if authentication:
                header_lines.append(
                    f"Authentication-Results (unverified header): {authentication}"
                )
            cc_values = getattr(msg, "cc", ()) or ()
            if cc_values:
                header_lines.append(f"Cc: {_clean_inline(', '.join(cc_values))}")
            header_lines.extend(
                [
                    f"Subject: "
                    f"{_clean_inline(getattr(msg, 'subject', '') or '(no subject)')}",
                    f"Date: {_clean_inline(getattr(msg, 'date_str', '') or '')}",
                    f"Flags: {', '.join(getattr(msg, 'flags', ()) or ()) or '(none)'}",
                    f"Size: {_human_size(int(getattr(msg, 'size', 0) or 0))}",
                    f"Message-ID: {_display_header(msg, 'message-id') or '(none)'}",
                    f"In-Reply-To: {_display_header(msg, 'in-reply-to') or '(none)'}",
                    f"References: {_display_header(msg, 'references') or '(none)'}",
                ]
            )

            text_body = getattr(msg, "text", "") or ""
            html_body = getattr(msg, "html", "") or ""
            plain = _strip_zero_width(text_body)
            html_text = _strip_hidden_html(html_body) if html_body else ""
            visible = plain if plain.strip() else html_text
            if plain.strip() and html_text and plain.split() != html_text.split():
                header_lines.append(
                    "Warning: plain text and visible HTML differ. Both versions follow."
                )
                visible = f"Plain text:\n{plain}\n\nVisible HTML:\n{html_text}"
            base = f"emails/{mailbox_path}{_safe_folder_component(folder)}/{uid_str}"
            pointers: List[str] = []
            workspace_ok = _can_write_workspace()

            def save(path, data, label, overwrite=False):
                try:
                    result = save_workspace_file(
                        context, path, data, overwrite=overwrite
                    )
                    if result.startswith("Saved:"):
                        pointers.append(f"{label} saved: {path}")
                        return
                except Exception as exc:
                    logger.warning("email_read save failed: %s", type(exc).__name__)
                pointers.append(f"{label} could not be saved to {path}")

            if workspace_ok:
                body = fence_untrusted(
                    "\n".join(header_lines) + "\n\n" + visible,
                    origin="email",
                    strip_braces=False,
                )
                save(f"{base}/body.txt", body.encode(), "Body", overwrite=True)
                if fetch_attachments and html_body:
                    save(
                        f"{base}/body.html",
                        html_body.encode(),
                        "Raw HTML",
                        overwrite=True,
                    )
            for att in getattr(msg, "attachments", ()) or ():
                name = _safe_component(getattr(att, "filename", "") or "attachment")
                size = int(getattr(att, "size", 0) or 0)
                ctype = _clean_inline(
                    getattr(att, "content_type", "") or "application/octet-stream"
                )
                if fetch_attachments and workspace_ok:
                    candidate = PurePosixPath(name)
                    path = f"{base}/att/{name}"
                    n = 2
                    while workspace.exists(path) and n <= 1000:
                        path = f"{base}/att/{candidate.stem} ({n}){candidate.suffix}"
                        n += 1
                    save(path, att.payload, "Attachment")
                else:
                    pointers.append(
                        f"Attachment: {name} ({_human_size(size)}, {ctype}) — metadata only. Use fetch_attachments=True to save it."
                    )
            if workspace_ok:
                fenced = fence_untrusted(
                    f"Snippet: {_truncate_snippet(visible)}", origin="email"
                )
            else:
                excerpt = visible[:MAX_INLINE_FALLBACK_CHARS]
                if len(visible) > MAX_INLINE_FALLBACK_CHARS:
                    excerpt += "\n... (bounded inline excerpt — no workspace)"
                fenced = fence_untrusted(
                    f"Snippet: {_truncate_snippet(visible)}\n\n"
                    f"Inline excerpt (no workspace attached):\n{excerpt}",
                    origin="email",
                )

            parts = [fence_untrusted("\n".join(header_lines), origin="email"), fenced]
            if pointers:
                parts.append(fence_untrusted("\n".join(pointers), origin="email"))
            return "\n\n".join(parts)
        except EmailToolError as e:
            return f"Error: {e}"
        except Exception as e:
            logger.exception("email_read failed for %s uid=%s", folder, uid)
            return f"Error reading message {uid} from '{folder}': {e}"

    @tool
    def email_move(
        folder: str, uids: List[_UID], destination: str, uidvalidity: _UID
    ) -> str:
        """Move messages to another folder — also how you archive or trash mail.

        Accepts a batch of UIDs from one source folder. The destination may be
        a folder name or a well-known target like "Archive" or "Trash"
        (resolved to the server's actual special-use folder). Moves are
        reversible — nothing is permanently deleted.

        Args:
            folder: Source folder containing the messages
            uids: Message UIDs to move (from email_list/email_search)
            destination: Target folder name, or "Archive"/"Trash"
            uidvalidity: The UIDVALIDITY value shown by email_list/email_search
                for the source folder (staleness guard)

        Returns:
            Confirmation, or error message
        """
        refusal = _tier_refusal("read_write")
        if refusal:
            return refusal
        try:
            uid_err, uid_list = _uids_refusal(uids)
            if uid_err:
                return uid_err
            with conn.connect() as mailbox:
                refusal = _folder_refusal(mailbox, folder)
                if refusal:
                    return refusal
                dest_name, is_special, exists = conn.resolve_move_destination(
                    mailbox, destination
                )
                if not is_special and conn.folders:
                    delim = conn.discover_delimiter(mailbox)
                    if not conn.folder_allowed(dest_name, delim):
                        scope = ", ".join(conn.folders)
                        return (
                            f"Error: destination folder '{destination}' is "
                            f"outside this mailbox's allowed folders ({scope}) "
                            "and is not a special-use target like Archive/Trash."
                        )
                if not exists:
                    return (
                        f"Error: destination folder '{destination}' was not "
                        "found on the server. Use email_list_folders to see "
                        "available folders."
                    )
                actual = conn.select_folder(mailbox, folder, readonly=False)
                uv_err = _uidvalidity_refusal(uidvalidity, actual, folder)
                if uv_err:
                    return uv_err
                uid_list, missing = _present(mailbox, uid_list)
                conn.move_uids(mailbox, uid_list, dest_name)
            return f"Moved {len(uid_list)} message(s) from '{folder}' to '{dest_name}'.{missing}"
        except EmailToolError as e:
            return f"Error: {e}"
        except Exception as e:
            logger.exception("email_move failed (%s -> %s)", folder, destination)
            return f"Error moving messages from '{folder}' to '{destination}': {e}"

    @tool
    def email_flag(
        folder: str, uids: List[_UID], flag: str, set: bool, uidvalidity: _UID
    ) -> str:
        """Mark messages read/unread, or star/unstar them.

        Use flag="seen" for read status (set=True marks read, set=False marks
        unread) and flag="flagged" for the star (set=True stars, set=False
        removes the star). Only these two flags are supported.

        Args:
            folder: Folder containing the messages
            uids: Message UIDs to update (from email_list/email_search)
            flag: "seen" (read/unread) or "flagged" (star)
            set: True to set the flag, False to clear it
            uidvalidity: The UIDVALIDITY value shown by email_list/email_search
                for the folder (staleness guard)

        Returns:
            Confirmation, or error message
        """
        refusal = _tier_refusal("read_write")
        if refusal:
            return refusal
        try:
            flag_key = str(flag or "").strip().lower().lstrip("\\")
            flag_map = {
                "seen": SEEN_FLAG,
                "read": SEEN_FLAG,
                "flagged": FLAGGED_FLAG,
                "star": FLAGGED_FLAG,
                "starred": FLAGGED_FLAG,
            }
            imap_flag = flag_map.get(flag_key)
            if imap_flag is None:
                return (
                    f"Error: unsupported flag '{flag}'. Use 'seen' to mark "
                    "read/unread or 'flagged' to star/unstar."
                )
            uid_err, uid_list = _uids_refusal(uids)
            if uid_err:
                return uid_err
            with conn.connect() as mailbox:
                refusal = _folder_refusal(mailbox, folder)
                if refusal:
                    return refusal
                actual = conn.select_folder(mailbox, folder, readonly=False)
                uv_err = _uidvalidity_refusal(uidvalidity, actual, folder)
                if uv_err:
                    return uv_err
                uid_list, missing = _present(mailbox, uid_list)
                conn.flag_uids(mailbox, uid_list, imap_flag, bool(set))
            if imap_flag == SEEN_FLAG:
                action = "read" if set else "unread"
                return f"Marked {len(uid_list)} message(s) as {action} in '{folder}'.{missing}"
            action = "Starred" if set else "Unstarred"
            return f"{action} {len(uid_list)} message(s) in '{folder}'.{missing}"
        except EmailToolError as e:
            return f"Error: {e}"
        except Exception as e:
            logger.exception("email_flag failed in %s", folder)
            return f"Error updating flags in '{folder}': {e}"

    @tool
    def email_draft(
        subject: str = "",
        body: str = "",
        to: Optional[List[str]] = None,
        cc: Optional[List[str]] = None,
        reply_to_uid: _UID = "",
        folder: str = "",
        reply_all: bool = False,
        attachments: Optional[List[str]] = None,
        replace_draft: str = "",
        withdraw: bool = False,
    ) -> str:
        """Compose a plain-text draft into the mailbox's Drafts folder.

        The draft is NOT sent — the user reviews and sends it from their own
        mail client. To reply to a message, pass reply_to_uid (+ the folder it
        lives in): recipients, the "Re:" subject, and correct threading headers
        are derived from that message automatically. New (non-reply)
        compositions require every recipient to match the datasource's
        recipient allowlist. Bodies are plain text; HTML is stripped.

        Args:
            replace_draft: Number of an unchanged draft created by this run to replace
            withdraw: Move replace_draft to Trash without creating a new draft
            subject: Subject line (defaults to "Re: <source subject>" for replies)
            body: Plain-text message body
            to: Explicit recipients (must be in-thread or allowlisted)
            cc: Explicit Cc recipients (same policy as 'to')
            reply_to_uid: UID of the message to reply to
            folder: Folder containing the reply_to_uid message
            reply_all: Include the original To and Cc recipients
            attachments: Workspace file paths, up to 18 MB combined. Signature is added automatically. Do not sign the body.

        Returns:
            Confirmation with draft location, or error message
        """
        refusal = _tier_refusal("draft")
        if refusal:
            return refusal
        try:
            from agent.tools.email import drafts

            if withdraw:
                if any(
                    (
                        subject,
                        body,
                        to,
                        cc,
                        reply_to_uid,
                        folder,
                        reply_all,
                        attachments,
                    )
                ):
                    raise EmailToolError(
                        "Withdraw takes only the draft number. Omit the new message fields."
                    )
                with conn.connect() as mailbox:
                    return drafts.withdraw(conn, mailbox, replace_draft)
            files = load_attachments(context, attachments)
            with conn.connect() as mailbox:
                msg, to_list, cc_list, final_subject, notes = _compose_message(
                    mailbox,
                    subject,
                    body,
                    to,
                    cc,
                    reply_to_uid,
                    folder,
                    reply_all,
                    files,
                )
                drafts_folder = conn.resolve_drafts_folder(mailbox)
                draft_info = drafts.save(
                    conn, mailbox, drafts_folder, msg, files, replace_draft
                )
            result = (
                f"Draft saved to '{drafts_folder}' — To: {', '.join(to_list)}"
                + (f"; Cc: {', '.join(cc_list)}" if cc_list else "")
                + f"; Subject: {final_subject}. The user can review and send "
                "it from their mail client."
            )
            result += " " + draft_info
            if notes:
                result += "\n" + "\n".join(notes)
            return result
        except EmailToolError as e:
            return f"Error: {e}"
        except Exception as e:
            logger.exception("email_draft failed")
            return f"Error creating draft: {e}"

    def _prepare_send(
        subject="",
        body="",
        to=None,
        cc=None,
        reply_to_uid="",
        folder="",
        reply_all=False,
        attachments=None,
        *,
        reviewed,
        footer,
    ):
        from contextlib import nullcontext

        files = load_attachments(context, attachments)
        with conn.connect() if reply_to_uid else nullcontext(None) as mailbox:
            composed = _compose_message(
                mailbox,
                subject,
                body,
                to,
                cc,
                reply_to_uid,
                folder,
                reply_all,
                files,
                unattended=not reviewed,
                reviewed=reviewed,
                footer=footer,
            )
        return composed, files

    def _preview(**args):
        refusal = _tier_refusal("send")
        if refusal:
            raise EmailToolError(refusal)
        composed, files = _prepare_send(**args, reviewed=True, footer="")
        return sending.preview(conn, composed[0], files)

    context.mail_preview = _preview

    @tool
    def email_send(
        subject: str = "",
        body: str = "",
        to: Optional[List[str]] = None,
        cc: Optional[List[str]] = None,
        reply_to_uid: _UID = "",
        folder: str = "",
        reply_all: bool = False,
        attachments: Optional[List[str]] = None,
    ) -> str:
        """Send a plain-text message. In chat a person must approve the exact preview.
        Jobs require an explicit mail setting and an allowed address for every
        recipient including replies. If refused, use email_draft for review.

        Args:
            subject: Subject line (defaults to "Re: <source subject>" for replies)
            body: Plain-text message body
            to: Explicit recipients for review or unattended recipient checks
            cc: Explicit Cc recipients (same policy as 'to')
            reply_to_uid: UID of the message to reply to
            folder: Folder containing the reply_to_uid message
            reply_all: Include the original To and Cc recipients
            attachments: Workspace file paths, up to 18 MB combined. Signature is added automatically. Do not sign the body.

        Returns:
            Confirmation, or error message
        """

        refusal = _tier_refusal("send")
        if refusal:
            return refusal
        try:
            reviewed = bool(context._thread_id)
            if reviewed and not sending.reviewed_call.get():
                raise EmailToolError(
                    "An explicit session review is required. Use email_draft."
                )
            if not reviewed and not conn.unattended_send:
                raise EmailToolError("Unattended sending is disabled. Use email_draft.")
            settings = sending.runtime_request(
                context,
                "submission",
                {"connector_id": conn.connector_id, "action": "settings"},
            )
            if settings["session"] != reviewed:
                raise EmailToolError("Mail runtime changed. Prepare the message again.")
            footer = settings["footer"]
            composed, files = _prepare_send(
                subject,
                body,
                to,
                cc,
                reply_to_uid,
                folder,
                reply_all,
                attachments,
                reviewed=reviewed,
                footer=footer,
            )
            msg, to_list, cc_list, final_subject, notes = composed
            result = sending.submit(
                context,
                conn,
                msg,
                files,
                to_list + cc_list,
                footer,
                lambda: _tier_refusal("send"),
            )
            if result:
                return result
            result = (
                f"Sent — To: {', '.join(to_list)}"
                + (f"; Cc: {', '.join(cc_list)}" if cc_list else "")
                + f"; Subject: {final_subject}"
            )
            if notes:
                result += "\n" + "\n".join(notes)
            return result
        except EmailToolError as e:
            return f"Error: {e}"
        except Exception as e:
            logger.exception("email_send failed")
            return f"Error sending email: {e}"

    return [
        email_list_folders,
        email_list,
        email_search,
        email_read,
        email_move,
        email_flag,
        email_draft,
        email_send,
    ]
