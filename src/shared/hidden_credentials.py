"""Hide the credentials that a request header or a URL carries in a document.

A caller may send its own ``llm.extra_headers`` with a job, and a model
endpoint's URL may hold a login or a key. Both are accepted, stored whole and
delivered to the agent. Whatever leaves for a person goes through
:func:`hide_transport_credentials`: the orchestrator's reads, and the frames
the agent sends to a browser.

Pure functions: no I/O, no logging of values.
"""

from __future__ import annotations

import re
from typing import Any

URL_AUTHORITY = re.compile(r"^(\s*([A-Za-z][A-Za-z0-9+.\-]*)://)([^/?#]*)")

#: What a reader sees in place of a credential that keeps its place: a request
#: header's value, or the credential part of a URL. A key that
#: the redaction removes leaves no such mark.
HIDDEN_VALUE = "***"

# Request headers whose value is a credential (``authorization``,
# ``proxy-authorization``, ``cookie``, ``x-api-key``, ``x-auth-token``, ...).
_CREDENTIAL_HEADER = re.compile(
    r"authorization|cookie|token|secret|passw(?:or)?d|credential|api-?key"
    r"|(?:^|-)(?:key|auth)$"
)
# A query parameter that carries one (``?key=``, ``&access_token=``,
# ``&X-Amz-Signature=``).
_CREDENTIAL_QUERY_VALUE = re.compile(
    r"([?&;](?:[\w.\-]*(?:token|secret|passw(?:or)?d|pwd|key|signature|credential)s?"
    r"|sig|auth)=)([^&;#\s]+)",
    re.IGNORECASE,
)


def is_header_map(key: Any, value: Any) -> bool:
    """``extra_headers`` and its likes (``headers``, ``default_headers``)."""
    return (
        isinstance(value, dict)
        and isinstance(key, str)
        and key.lower().endswith("headers")
    )


def is_credential_header(name: Any) -> bool:
    return isinstance(name, str) and bool(
        _CREDENTIAL_HEADER.search(name.lower().replace("_", "-"))
    )


def _url_setting(value: Any) -> re.Match[str] | None:
    """The match when ``value`` is one URL, not a text that starts with one."""
    if not isinstance(value, str) or re.search(r"\s", value.strip()):
        return None
    return URL_AUTHORITY.match(value)


def _hide_url_credentials(text: str) -> str:
    match = _url_setting(text)
    if match is None:
        return text
    prefix, scheme, authority = match.groups()
    userinfo, at, host = authority.rpartition("@")
    # A lone name in an SSH URL is a login name; elsewhere it may be a token.
    if at and not (scheme.lower().endswith("ssh") and ":" not in userinfo):
        authority = f"{HIDDEN_VALUE}@{host}"
    rest = _CREDENTIAL_QUERY_VALUE.sub(
        lambda found: found.group(1) + HIDDEN_VALUE, text[match.end() :]
    )
    return f"{prefix}{authority}{rest}"


def hide_transport_credentials(value: Any) -> Any:
    """Return a copy of ``value`` with :data:`HIDDEN_VALUE` in place of every
    credential that a request header or a URL carries, at any depth.

    A caller may send its own ``llm.extra_headers`` with a job, and a model
    endpoint's URL may hold a login or a key. Both work, so the stored
    document keeps them and the agent gets them; this is for a document on its
    way to a person. The header's name, the host, the path and the other query
    parameters stay, so a reader still sees what is set.

    Never apply it to what is stored or delivered.
    """
    if isinstance(value, dict):
        return {
            k: (
                {
                    name: HIDDEN_VALUE
                    if held is not None and is_credential_header(name)
                    else hide_transport_credentials(held)
                    for name, held in v.items()
                }
                if is_header_map(k, v)
                else hide_transport_credentials(v)
            )
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [hide_transport_credentials(v) for v in value]
    if isinstance(value, str):
        return _hide_url_credentials(value)
    return value


def is_hidden_url(value: Any) -> bool:
    """A URL as :func:`hide_transport_credentials` left it."""
    if (match := _url_setting(value)) is None:
        return False
    return match.group(3).startswith(f"{HIDDEN_VALUE}@") or any(
        held == HIDDEN_VALUE
        for _, held in _CREDENTIAL_QUERY_VALUE.findall(value[match.end() :])
    )


def take_out_hidden_values(value: Any) -> tuple[Any, list[str]]:
    """``value`` without the entries that hold :data:`HIDDEN_VALUE`, and their
    paths (``llm.extra_headers.Authorization``).

    For a write: the mark is what a read showed instead of the credential, so
    it must never be stored as if it were one.
    """
    found: list[str] = []

    def clean(node: Any, label: str, headers: bool) -> Any:
        if isinstance(node, dict):
            kept = {}
            for key, held in node.items():
                name = f"{label}.{key}" if label else str(key)
                if (headers and held == HIDDEN_VALUE) or is_hidden_url(held):
                    found.append(name)
                else:
                    kept[key] = clean(held, name, is_header_map(key, held))
            return kept
        if isinstance(node, list):
            items = []
            for index, held in enumerate(node):
                name = f"{label}[{index}]"
                if is_hidden_url(held):
                    found.append(name)
                else:
                    items.append(clean(held, name, False))
            return items
        return node

    return clean(value, "", False), found
