"""The build identity a stateless executor sends with its claim-bundle request.

knowledge-base/knowledge/features/job_run_record.md § Design 2 (stateless
lane). A pooled executor never registers an ``agents`` row, so without this the
orchestrator could not tell which build ran a batch or a session turn. The
executor sends what a registering agent sends at registration (``build_sha``,
``image`` and ``product_provenance``) as ONE query parameter,
:data:`PARAMETER`: base64url without padding of canonical JSON (sorted keys,
no spaces).

The wire rules, checked on both sides:

* an object with only the keys in :data:`KEYS`, each optional;
* ``build_sha`` and ``image``: strings of at most :data:`MAX_TEXT` characters
  (an empty string means "not set", as in a registration);
* ``product_provenance``: an object (the orchestrator validates it as
  ``ComponentProvenance``, like ``AgentRegistration`` does);
* the encoded parameter is at most :data:`MAX_ENCODED` characters.

It is never a reason to refuse a claim. An orchestrator that predates the
parameter ignores it (FastAPI drops query parameters a route does not
declare), and one that knows it records a missing or invalid value as "not
reported". An executor whose identity cannot be encoded sends none.

Standard library only: the agent and the orchestrator both import it.
"""

from __future__ import annotations

import base64
import binascii
import json
from collections.abc import Mapping
from typing import Any

#: The claim-bundle query parameter.
PARAMETER = "executor_identity"
#: The keys an identity may carry.
KEYS = ("build_sha", "image", "product_provenance")
#: The longest ``build_sha`` / ``image`` value.
MAX_TEXT = 512
#: The longest encoded parameter: well under any proxy's URL limit, well over
#: a real identity (about 600 characters with a full provenance).
MAX_ENCODED = 4096


class ExecutorIdentityError(ValueError):
    """An identity that breaks the wire rules; the message names the rule."""


def _checked(identity: Any) -> dict[str, Any]:
    if not isinstance(identity, Mapping):
        raise ExecutorIdentityError("not an object")
    unknown = sorted(str(key) for key in identity if key not in KEYS)
    if unknown:
        raise ExecutorIdentityError(f"unknown keys {unknown}")
    checked: dict[str, Any] = {}
    for key in ("build_sha", "image"):
        value = identity.get(key)
        if value is None:
            continue
        if not isinstance(value, str):
            raise ExecutorIdentityError(f"{key} is not a string")
        if len(value) > MAX_TEXT:
            raise ExecutorIdentityError(f"{key} is longer than {MAX_TEXT}")
        if value:
            checked[key] = value
    provenance = identity.get("product_provenance")
    if provenance is not None:
        if not isinstance(provenance, Mapping):
            raise ExecutorIdentityError("product_provenance is not an object")
        checked["product_provenance"] = dict(provenance)
    return checked


def encode_executor_identity(identity: Mapping[str, Any]) -> str:
    """The parameter value for ``identity``; raises :class:`ExecutorIdentityError`."""
    checked = _checked(identity)
    try:
        text = json.dumps(
            checked,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise ExecutorIdentityError("not JSON") from exc
    encoded = base64.urlsafe_b64encode(text.encode("ascii")).decode("ascii")
    encoded = encoded.rstrip("=")
    if len(encoded) > MAX_ENCODED:
        raise ExecutorIdentityError(f"longer than {MAX_ENCODED} characters")
    return encoded


def decode_executor_identity(raw: str) -> dict[str, Any]:
    """The identity in a parameter value; raises :class:`ExecutorIdentityError`.

    The result has only the keys that were set (an empty string is dropped).
    """
    if not isinstance(raw, str) or not raw:
        raise ExecutorIdentityError("empty")
    if len(raw) > MAX_ENCODED:
        raise ExecutorIdentityError(f"longer than {MAX_ENCODED} characters")
    try:
        data = base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))
        identity = json.loads(data.decode("utf-8"))
    except (binascii.Error, ValueError, UnicodeDecodeError) as exc:
        raise ExecutorIdentityError("not base64url JSON") from exc
    return _checked(identity)


__all__ = [
    "KEYS",
    "MAX_ENCODED",
    "MAX_TEXT",
    "PARAMETER",
    "ExecutorIdentityError",
    "decode_executor_identity",
    "encode_executor_identity",
]
