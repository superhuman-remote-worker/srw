"""A short summary of a job's run record, for the MCP tool ``get_job_run_record``.

The run record (``GET /api/jobs/{job_id}/run-record``) is one canonical JSON
document, ``{"digest", "record", "texts"}`` in RFC 8785 bytes. With the system
message and the tool list of every model-input variant it runs to tens of
kilobytes, more than a tool result should carry. The summary keeps what a
reader checks first and points to the REST path for the rest:

* the digest, checked against the served bytes, and every text body checked
  against its key;
* the work: kind, id, status, whether it is over;
* per start: when, lane, kind of start, delivery path, the agent's build and
  who reported it, the image digests of its pods by role, and each
  connector by the name the agent saw it under, with whether it was
  delivered;
* the model inputs: the number of distinct (system message, tool list)
  variants, each by the SHA-256 of its two texts, and the models the
  provider said answered;
* ``coverage`` and ``not_recorded`` as the record states them.

The document's rules are the orchestrator's (``services/run_record.py``) and
the public format page; this module only reads them. Pure: no I/O.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from typing import Any

TEXT_KEY = "$text"

#: The envelope's bytes up to the record: ``{"digest":"sha256:<64 hex>","record":``.
_DIGEST_OPEN = b'{"digest":"sha256:'
_RECORD_OPEN = b'","record":'
_RECORD_START = len(_DIGEST_OPEN) + 64 + len(_RECORD_OPEN)
#: The key after the record. RFC 8785 escapes every quote inside a string, so
#: the last occurrence is the envelope's own key (the texts after it are
#: ``sha256:`` keys and escaped bodies).
_TEXTS_OPEN = b',"texts":'


class NotARunRecord(ValueError):
    """The body is not a run record envelope (an older orchestrator, a proxy
    page, a truncated response)."""


def sha256_key(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def record_bytes(body: bytes) -> bytes | None:
    """The canonical bytes of ``record`` inside a served envelope, by slicing;
    ``None`` when the body does not start like one."""
    if not body.startswith(_DIGEST_OPEN):
        return None
    if body[_RECORD_START - len(_RECORD_OPEN) : _RECORD_START] != _RECORD_OPEN:
        return None
    end = body.rfind(_TEXTS_OPEN)
    if end <= _RECORD_START:
        return None
    return body[_RECORD_START:end]


def text_hash(value: Any) -> str | None:
    """The SHA-256 key of a text field: the ``$text`` key when the record
    moved the text out (1 KiB or more), else the hash of the string's UTF-8
    bytes, so both kinds read alike; ``None`` without a text."""
    if isinstance(value, Mapping) and isinstance(value.get(TEXT_KEY), str):
        return value[TEXT_KEY]
    if isinstance(value, str):
        return sha256_key(value.encode("utf-8"))
    return None


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


def _image(image: Mapping[str, Any]) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "container": image.get("container"),
        "digest": image.get("digest"),
        "repository": image.get("repository"),
        "pullable": image.get("pullable"),
    }
    if image.get("reason"):
        entry["reason"] = image.get("reason")
    return entry


def _images_by_role(images: list[Any]) -> dict[str, list[dict[str, Any]]]:
    by_role: dict[str, list[dict[str, Any]]] = {}
    for image in images:
        if isinstance(image, Mapping):
            by_role.setdefault(str(image.get("role")), []).append(_image(image))
    return by_role


def _connector(fact: Mapping[str, Any]) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "connector_id": fact.get("connector_id"),
        "name_seen": fact.get("name_seen"),
        "delivered": fact.get("delivered"),
    }
    if not fact.get("delivered") and fact.get("not_delivered"):
        entry["not_delivered"] = fact.get("not_delivered")
    if fact.get("capture_error"):
        entry["capture_error"] = fact.get("capture_error")
    return entry


def _start(start: Mapping[str, Any]) -> dict[str, Any]:
    agent = _mapping(start.get("agent"))
    entry: dict[str, Any] = {
        # ``not_recorded`` refers to a start by this id.
        "id": start.get("id"),
        "started_at": start.get("started_at"),
        "lane": start.get("lane"),
        "start_kind": start.get("start_kind"),
        "delivery_path": start.get("delivery_path"),
        "agent_build_sha": agent.get("build_sha"),
        "agent_reported_by": agent.get("reported_by"),
        "images": _images_by_role(_list(start.get("images"))),
        "connectors": [
            _connector(fact)
            for fact in _list(start.get("connectors"))
            if isinstance(fact, Mapping)
        ],
    }
    if start.get("capture_errors"):
        entry["capture_errors"] = start.get("capture_errors")
    return entry


def _variant(variant: Mapping[str, Any]) -> dict[str, Any]:
    return {
        # ``not_recorded`` refers to a model call by this id.
        "request_id": variant.get("request_id"),
        "system_message_sha256": text_hash(variant.get("system_message")),
        "tools_sha256": text_hash(variant.get("tools")),
        "model": variant.get("model"),
        "calls": variant.get("calls"),
        "first_at": variant.get("first_at"),
        "last_at": variant.get("last_at"),
    }


def _model_inputs(inputs: Any) -> dict[str, Any] | None:
    """``None`` when the record has none (``not_recorded`` says why)."""
    if not isinstance(inputs, Mapping):
        return None
    main = [v for v in _list(inputs.get("main")) if isinstance(v, Mapping)]
    calls = _mapping(inputs.get("calls"))
    receipts = _mapping(inputs.get("receipts"))
    return {
        "variants": len(main),
        "main": [_variant(variant) for variant in main],
        "subagents": len(_list(inputs.get("subagents"))),
        "returned_models": _list(inputs.get("returned_models")),
        "calls": calls.get("total"),
        "audit_receipts": receipts.get("state"),
    }


def summarise_run_record(body: bytes, *, job_id: str) -> dict[str, Any]:
    """The summary of one served run record.

    Raises :class:`NotARunRecord` when ``body`` is not a run record envelope.
    ``digest_verified`` is whether SHA-256 of the record's bytes, sliced from
    ``body``, equals ``digest``; ``texts_verified`` whether every text body
    hashes to its key. False for either means the bytes changed after the
    orchestrator built them.
    """
    try:
        envelope = json.loads(body)
    except (ValueError, UnicodeDecodeError) as exc:
        raise NotARunRecord("the response is not JSON") from exc
    if not isinstance(envelope, dict) or not isinstance(envelope.get("record"), dict):
        raise NotARunRecord("the response has no record")
    digest = envelope.get("digest")
    record = envelope["record"]
    texts = _mapping(envelope.get("texts"))
    sliced = record_bytes(body)
    work = _mapping(record.get("work"))
    return {
        "digest": digest,
        "digest_verified": sliced is not None and sha256_key(sliced) == digest,
        "texts": len(texts),
        "texts_verified": all(
            isinstance(text, str) and sha256_key(text.encode("utf-8")) == key
            for key, text in texts.items()
        ),
        "format": record.get("format"),
        "work": {
            "kind": work.get("kind"),
            "id": work.get("id"),
            "status": work.get("status"),
            "final": work.get("final"),
        },
        "coverage": record.get("coverage"),
        "starts": [
            _start(start)
            for start in _list(record.get("starts"))
            if isinstance(start, Mapping)
        ],
        "model_inputs": _model_inputs(record.get("model_inputs")),
        "not_recorded": _list(record.get("not_recorded")),
        "full_document": f"GET /api/jobs/{job_id}/run-record",
    }


__all__ = [
    "NotARunRecord",
    "record_bytes",
    "sha256_key",
    "summarise_run_record",
    "text_hash",
]
