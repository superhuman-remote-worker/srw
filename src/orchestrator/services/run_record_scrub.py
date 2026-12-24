"""Scrub values before they enter a job run record.

The run record is one document for every reader (the owner, project members,
admins, a ``jobs:read`` token), so nothing that can carry a credential may
reach it. Two kinds of input pass through here: configuration documents (the
requested override, the frozen snapshot, an agent-written
``jobs.resolved_config``) and the ``delivered`` part of a start row (what the
dispatcher added to the snapshot for that start).

The rules, applied to every value at any depth:

* :func:`orchestrator.security.config_redaction.redact_config_override`
  first: every key named like a credential (``api_key``, ``password``,
  ``secret``, ``token``, ``private_key``, ``rclone_spec``, ``*_api_key``) and
  every in-flight pin (``tls_pinned_cert``, ``*_tls_pinned_cert``) goes.
* Wider key names go too, because a delivered blob and caller-authored
  fragments are not limited to the keys the redaction list was written for:
  any key containing ``password``, ``passwd``, ``secret``, ``credential``,
  ``private_key``, ``authorization``, ``cookie``, ``api_key`` or ``apikey``,
  a key ending ``_token`` (``access_token``, ``lease_token``; not
  ``max_tokens``), and the keys ``dsn``, ``connection_string`` and
  ``lease``. Removing a harmless key costs a line in a record; keeping a
  secret cannot be undone.
* A URL-shaped string (``scheme://…``) loses its userinfo, query and
  fragment: the model endpoint validator accepts ``user:pass@`` and
  ``?key=…`` in a ``base_url``.
* Every value of an ``extra_headers`` mapping becomes ``sha256:<hex>`` with
  the header name kept, except the headers SRW itself writes for a
  subscription route (``Anthropic-Beta``): a caller may send its own
  ``Authorization`` header there, and redaction matches key names only.

Hosts, ports, providers, model names and served model ids stay: they are not
credentials, and every reader gets the same document (owner decision D4).

Not for connector facts (``connector_delivery_facts``): those are built by
allowlist from non-secret sources, and their ``secret_version`` and
``credential_source`` fields would fall to the key rule.

Pure functions: no I/O, no logging of values.
"""

from __future__ import annotations

import hashlib
import re
from typing import Any, Iterable
from urllib.parse import urlsplit, urlunsplit

from orchestrator.security.config_redaction import redact_config_override

#: Header names (lowercase) whose values SRW writes itself and keeps in a record.
SRW_AUTHORED_HEADERS = frozenset({"anthropic-beta"})

_SECRET_KEY_PARTS = (
    "password",
    "passwd",
    "secret",
    "credential",
    "private_key",
    "authorization",
    "cookie",
    "api_key",
    "apikey",
)
_SECRET_KEY_NAMES = frozenset({"dsn", "connection_string", "lease"})
_URL = re.compile(r"^[A-Za-z][A-Za-z0-9+.\-]*://")


def is_secret_like_key(key: Any) -> bool:
    """Whether a mapping key names a value the record must never carry."""
    if not isinstance(key, str):
        return False
    k = key.lower()
    if k in _SECRET_KEY_NAMES or k.endswith("_token") or k == "token":
        return True
    return any(part in k for part in _SECRET_KEY_PARTS)


def strip_url_credentials(text: str) -> str:
    """``text`` without userinfo, query and fragment when it is a URL.

    A string that does not start with ``scheme://`` is returned unchanged; one
    that does but does not parse is replaced by its scheme and ``//`` only,
    rather than risk keeping a credential.
    """
    if not isinstance(text, str) or not _URL.match(text):
        return text
    try:
        parts = urlsplit(text)
        host = parts.hostname or ""
        if ":" in host:  # an IPv6 literal needs its brackets back
            host = f"[{host}]"
        netloc = f"{host}:{parts.port}" if parts.port is not None else host
    except ValueError:
        return text.split("://", 1)[0] + "://"
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


def _hash_value(value: Any) -> str:
    text = value if isinstance(value, str) else repr(value)
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def _scrub_headers(headers: dict) -> dict:
    scrubbed = {}
    for name, value in headers.items():
        if isinstance(name, str) and name.lower() in SRW_AUTHORED_HEADERS:
            scrubbed[name] = _scrub(value)
        else:
            scrubbed[name] = None if value is None else _hash_value(value)
    return scrubbed


def _scrub(value: Any) -> Any:
    if isinstance(value, dict):
        result = {}
        for key, nested in value.items():
            if is_secret_like_key(key):
                continue
            if (
                isinstance(key, str)
                and key.lower() == "extra_headers"
                and isinstance(nested, dict)
            ):
                result[key] = _scrub_headers(nested)
            else:
                result[key] = _scrub(nested)
        return result
    if isinstance(value, list):
        return [_scrub(nested) for nested in value]
    if isinstance(value, tuple):
        return [_scrub(nested) for nested in value]
    if isinstance(value, str):
        return strip_url_credentials(value)
    return value


def scrub_for_record(value: Any) -> Any:
    """A deep copy of ``value`` that may enter a run record (rules above).

    A catalog row's request fields stay in: a start's record says what that
    start sent, also after the row was changed.
    """
    return _scrub(redact_config_override(value, keep_request_fields=True))


def _pointer_token(key: Any) -> str:
    return str(key).replace("~", "~0").replace("/", "~1")


def _diff(
    before: Any,
    after: Any,
    pointer: str,
    changed: dict[str, Any],
    removed: list[str],
) -> None:
    if isinstance(before, dict) and isinstance(after, dict):
        for key in after:
            child = f"{pointer}/{_pointer_token(key)}"
            if key not in before:
                changed[child] = after[key]
            else:
                _diff(before[key], after[key], child, changed, removed)
        for key in before:
            if key not in after:
                removed.append(f"{pointer}/{_pointer_token(key)}")
        return
    if before != after:
        changed[pointer or "/"] = after


def delivered_changes(stored: Any, delivered: Any) -> dict[str, Any]:
    """What a start delivered beyond the stored snapshot, scrubbed.

    Both sides are scrubbed first, so the result can be stored and published.
    Returns ``{"set": {<JSON pointer>: value}, "removed": [<JSON pointer>]}``
    with RFC 6901 pointers in sorted order. Mappings are compared key by key;
    any other changed value (a list included) is set whole at its pointer.
    """
    changed: dict[str, Any] = {}
    removed: list[str] = []
    _diff(
        scrub_for_record(stored),
        scrub_for_record(delivered),
        "",
        changed,
        removed,
    )
    return {
        "set": {pointer: changed[pointer] for pointer in sorted(changed)},
        "removed": sorted(removed),
    }


def scrub_all(values: Iterable[Any]) -> list[Any]:
    """:func:`scrub_for_record` of each value, as a list."""
    return [scrub_for_record(value) for value in values]


__all__ = [
    "SRW_AUTHORED_HEADERS",
    "delivered_changes",
    "is_secret_like_key",
    "scrub_all",
    "scrub_for_record",
    "strip_url_credentials",
]
