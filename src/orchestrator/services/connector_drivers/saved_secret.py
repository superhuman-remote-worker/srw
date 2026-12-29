"""A saved credential stays with the address it was saved for.

Connector credentials are write-only: no route returns them. An edit or a
Test that keeps them while it changes the address would send them to a host
the editor chose, which reads them after all. So one rule, for every driver
and for both paths: **when the scheme, host or port of a field that says
where the secret goes changes, a saved secret is not carried over**. Save
answers 400 and names the field to enter again, Test says the same and
connects nowhere. Another path on the same host keeps the secret, and an
address the edit takes away needs none.

A driver says which fields those are (``DatasourceDriver.secret_addresses``)
and which stored values are secret (``DatasourceDriver.saved_secrets``); the
defaults cover a driver that says nothing.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from fastapi import HTTPException

from orchestrator.services.datasource_config import stored_json_object

if TYPE_CHECKING:
    from orchestrator.services.connector_drivers.base import DatasourceDriver

#: What the API's 400 and a Test result carry beside the text, so a client
#: can say it in its own words.
SECRET_REQUIRED_CODE = "connector_secret_required"
SECRET_REQUIRED_MESSAGE = (
    "The address points to another host now. Enter the credential again: a "
    "saved one is not sent to a new address."
)

_DEFAULT_PORTS = {"http": 80, "https": 443, "ws": 80, "wss": 443}
_URL = re.compile(r"\s*[A-Za-z][A-Za-z0-9+.\-]*://")
#: Characters URL parsers disagree about: such an address has no origin SRW
#: can vouch for.
_AMBIGUOUS = re.compile(r"[\s\\\x00-\x1f\x7f]")

#: Where a value sits in a stored object: object keys and list indexes.
Path = tuple[str | int, ...]


def address_origin(value: str) -> str:
    """``scheme://host:port`` of an address, to compare and never to show.

    An address without a clear host (a DSN, a list of hosts) is its own
    origin: any change of it counts as another host.
    """
    text = value.strip()
    prefix, rest = (
        ("jdbc:", text[5:]) if text.lower().startswith("jdbc:") else ("", text)
    )
    try:
        parts = urlsplit(rest)
        host, port = parts.hostname, parts.port
    except ValueError:
        return text
    if (
        not parts.scheme
        or not host
        or _AMBIGUOUS.search(text)
        or parts.netloc.count("@") > 1
    ):
        return text
    scheme = parts.scheme.lower()
    return f"{prefix}{scheme}://{host.rstrip('.')}:{port or _DEFAULT_PORTS.get(scheme, '')}"


def url_origins(value: Any, pointer: str) -> dict[str, str]:
    """The origin of every URL in a config, by JSON pointer."""
    if isinstance(value, str):
        return {pointer: address_origin(value)} if _URL.match(value) else {}
    members: Any = ()
    if isinstance(value, Mapping):
        members = value.items()
    elif isinstance(value, list):
        members = enumerate(value)
    found: dict[str, str] = {}
    for key, item in members:
        found.update(url_origins(item, f"{pointer}/{key}"))
    return found


def _at(value: Any, path: Path) -> Any:
    for part in path:
        if isinstance(value, Mapping):
            value = value.get(part)
        elif isinstance(value, list) and isinstance(part, int) and part < len(value):
            value = value[part]
        else:
            return None
    return value


def carried_secret(
    driver: DatasourceDriver,
    stored: Mapping[str, Any],
    effective: Mapping[str, Any],
    entered: Any,
) -> str | None:
    """The JSON pointer of a saved secret ``effective`` would send to an
    address ``stored`` does not have, or ``None``.

    ``stored`` is the connector as saved and ``effective`` as the edit
    leaves it (or as Test would probe it); ``entered`` is the credentials
    the caller sent.
    """
    known = set(driver.secret_addresses(stored).values())
    if not set(driver.secret_addresses(effective).values()) - known:
        return None
    saved = stored_json_object(stored.get("credentials"))
    kept = stored_json_object(effective.get("credentials"))
    for path in driver.saved_secrets(saved):
        value = _at(saved, path)
        if value in (None, "", [], {}) or _at(kept, path) != value:
            continue
        if _at(entered, path) in (None, "", [], {}):
            return "/credentials/" + "/".join(
                str(part).replace("~", "~0").replace("/", "~1") for part in path
            )
    return None


def refuse_carried_secret(
    driver: DatasourceDriver,
    stored: Mapping[str, Any],
    *,
    connection_url: str | None,
    config: Mapping[str, Any] | None,
    credentials: Mapping[str, Any] | None,
    entered: Any,
) -> None:
    """HTTP 400 when an update would carry a saved secret to another host.
    ``None`` for one of the three columns leaves the stored value, as the
    store does."""
    effective = dict(stored)
    if connection_url is not None:
        effective["connection_url"] = connection_url
    if config is not None:
        effective["config"] = config
    if credentials is not None:
        effective["credentials"] = credentials
    field = carried_secret(driver, stored, effective, entered)
    if field is not None:
        raise HTTPException(
            status_code=400,
            detail={
                "code": SECRET_REQUIRED_CODE,
                "message": SECRET_REQUIRED_MESSAGE,
                "field": field,
            },
        )


def secret_required_result(field: str) -> dict[str, Any]:
    """Test's answer for an address the saved secret does not go to."""
    return {
        "status": "error",
        "message": SECRET_REQUIRED_MESSAGE,
        "details": {"code": SECRET_REQUIRED_CODE, "field": field},
    }


__all__ = [
    "SECRET_REQUIRED_CODE",
    "SECRET_REQUIRED_MESSAGE",
    "address_origin",
    "carried_secret",
    "refuse_carried_secret",
    "secret_required_result",
    "url_origins",
]
