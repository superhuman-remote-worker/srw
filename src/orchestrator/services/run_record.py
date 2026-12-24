"""A job's or session's run record: everything SRW recorded about how it ran.

One canonical JSON document per job or session, the same for every reader,
built only from facts SRW stored when it decided them, and never by
resolving anything again (no ``resolve_config``, no connector read):

* the work itself (``work``);
* the configuration as requested and as resolved, and the orchestrator build
  that rendered it (``config``);
* one entry per start, as the start row recorded it (``starts``);
* what the model received, read from the audit store (``model_inputs``);
* from when starts are recorded at all (``coverage``);
* what SRW does not know, by name (``not_recorded``).

The bytes
---------
Format ``srw/run-record-v1``, served as RFC 8785 (JSON Canonicalization
Scheme) bytes through ``rfc8785``. Every string of 1 KiB or more (UTF-8)
anywhere in the record becomes ``{"$text": "sha256:<hex>", "bytes": N}`` and
its body goes, once, into ``texts`` under that key. The served document is
the envelope::

    {"digest": "sha256:<hex of JCS(record)>", "record": {...}, "texts": {...}}

JCS sorts ``digest`` < ``record`` < ``texts``, so the record's canonical bytes
appear verbatim inside the envelope, between the fixed-length prefix
``{"digest":"sha256:<64 hex>","record":`` and the last ``,"texts":``: anyone
can check the digest by slicing bytes. Each text is checked by its own hash
(SHA-256 of its UTF-8 bytes).

Deterministic: timestamps are RFC 3339 UTC with microseconds and ``Z``; UUIDs,
Decimals and integers outside ±(2^53−1) are strings, as are bigint row ids;
arrays keep a defined order (starts by time then id, connectors by id,
model-input variants by first call). Nothing about the request or the server
(time of generation, version) is inside ``record``. A tool list is kept as
the canonical JSON text of ``request.tools``, so one hash stands for it.

Scrubbing
---------
Configuration parts pass through ``run_record_scrub.scrub_for_record``: no
credential-named key, no pin, URLs without userinfo, query or fragment,
caller-set header values hashed. A task text is published as written. Start
rows are published as stored: their writer built them by allowlist and
scrubbed ``delivered`` already; connector facts carry no secret by
construction. Model inputs are published as the audit store holds them.

Regenerated on read: a later SRW release may render the same facts
differently, which ``format`` marks. A running job's record changes
(``work.final`` is false until the job or session is over).
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import math
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import UUID

import rfc8785

from orchestrator.database.audit_store import (
    AuditReadError,
    AuditStoreOff,
    audit_read_since,
)
from orchestrator.database.repositories import run_records as rows
from orchestrator.database.repositories.run_record_starts import (
    RunRecordStartsRepository,
)
from orchestrator.services.job_liveness import TERMINAL_STATUSES
from orchestrator.services.manifest_store import (
    RENDERED_BY_ANNOTATION,
    without_rendered_by,
)
from orchestrator.services.run_record_scrub import scrub_for_record

FORMAT = "srw/run-record-v1"
#: A string this long (UTF-8 bytes) or longer is kept once, by hash.
TEXT_THRESHOLD = 1024
TEXT_KEY = "$text"
#: RFC 8785 / I-JSON: integers beyond this are not exact in every reader.
MAX_SAFE_INTEGER = 2**53 - 1
SRW_ADAPTER = "srw/v1"

#: A job is over in these; a session once it ended.
JOB_FINAL_STATUSES = TERMINAL_STATUSES
SESSION_FINAL_STATUSES = frozenset({"ended"})

#: ``coverage.earlier_starts``.
EARLIER_STARTS_UNKNOWN = "unknown"
EARLIER_STARTS_NONE = "none"

#: ``model_inputs`` is null for these, named under ``not_recorded``.
AUDIT_STORE_OFF = "audit_store_off"
NO_ROWS = "no_rows"

#: A bulk page holds at most this many records.
PAGE_LIMIT_DEFAULT = 200
PAGE_LIMIT_MAX = 500
KINDS = ("job", "session")
_CURSOR_VERSION = 1


# =============================================================================
# Canonical values
# =============================================================================


def timestamp(value: datetime) -> str:
    """RFC 3339 in UTC with microseconds and ``Z`` (a naive time is UTC, as
    everywhere in this code base)."""
    moment = (
        value.replace(tzinfo=timezone.utc)
        if value.tzinfo is None
        else value.astimezone(timezone.utc)
    )
    return moment.isoformat(timespec="microseconds").replace("+00:00", "Z")


def json_value(value: Any) -> Any:
    """``value`` with only the types RFC 8785 serialises exactly.

    Raises ``TypeError``/``ValueError`` for anything a record could not show
    faithfully (another type, a non-finite number, a non-string key), so a
    stray type is a bug found in a test rather than a guess in a document.
    """
    if isinstance(value, Enum):
        return json_value(value.value)
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return value if -MAX_SAFE_INTEGER <= value <= MAX_SAFE_INTEGER else str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("a non-finite number")
        return value
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return timestamp(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("a non-finite number")
        return str(value)
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for key, item in value.items():
            if isinstance(key, UUID):
                key = str(key)
            if not isinstance(key, str):
                raise TypeError(f"a {type(key).__name__} key")
            out[key] = json_value(item)
        return out
    if isinstance(value, (list, tuple)):
        return [json_value(item) for item in value]
    raise TypeError(f"a value of type {type(value).__name__}")


def _utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return (
        value.replace(tzinfo=timezone.utc)
        if value.tzinfo is None
        else value.astimezone(timezone.utc)
    )


def _id(value: Any) -> str | None:
    """A row id (UUID or bigint) as the string a record shows."""
    return None if value is None else str(value)


def _ts(value: Any) -> str | None:
    return timestamp(value) if isinstance(value, datetime) else value


def canonical_text(value: Any) -> str:
    """The RFC 8785 text of a JSON value (a tool list kept as one text)."""
    return rfc8785.dumps(json_value(value)).decode("utf-8")


def _sha256(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


# =============================================================================
# Facts and assembly (pure)
# =============================================================================


@dataclass(frozen=True)
class WorkFacts:
    """Everything one record is built from, as read; no I/O beyond this.

    ``kind`` is ``job`` or ``session``. ``row`` is the work row
    (``repositories.run_records.read_job`` / ``read_thread``). ``generations``
    are the snapshot's generations, oldest first, empty without a snapshot.
    ``starts`` are the start rows in ``(started_at, id)`` order.
    ``model_inputs`` is ``AuditStore.read_model_inputs_strict``'s result, or
    ``None`` with ``model_inputs_missing`` naming why (``audit_store_off``,
    ``no_rows``).
    """

    kind: str
    row: Mapping[str, Any]
    generations: Sequence[Mapping[str, Any]] = ()
    starts: Sequence[Mapping[str, Any]] = ()
    starts_recorded_from: datetime | None = None
    model_inputs: Mapping[str, Any] | None = None
    model_inputs_missing: str | None = None
    mail: Sequence[Mapping[str, Any]] = ()


@dataclass
class _NotRecorded:
    """``not_recorded`` entries, merged by ``(what, why)`` with their refs."""

    entries: dict[tuple[str, str], list[str]] = field(default_factory=dict)

    def add(self, what: str, why: str, *refs: Any) -> None:
        bucket = self.entries.setdefault((what, why), [])
        for ref in refs:
            text = str(ref)
            if text not in bucket:
                bucket.append(text)

    def render(self) -> list[dict[str, Any]]:
        out = []
        for (what, why), refs in sorted(self.entries.items()):
            entry: dict[str, Any] = {"what": what, "why": why}
            if refs:
                entry["refs"] = refs
            out.append(entry)
        return out


def _scrub_config(value: Any) -> Any:
    return None if value is None else scrub_for_record(json_value(value))


def _task_text(document: Any) -> Any:
    spec = document.get("spec") if isinstance(document, Mapping) else None
    task = spec.get("task") if isinstance(spec, Mapping) else None
    return task.get("text") if isinstance(task, Mapping) else None


def _scrub_document(document: Any) -> Any:
    """A snapshot document for the record. The task text is the user's prompt,
    published as written: the URL rule would cut a prompt that begins with a
    link at its first ``?``."""
    if not isinstance(document, Mapping):
        return _scrub_config(document)
    scrubbed = scrub_for_record(json_value(document))
    text = _task_text(document)
    if isinstance(text, str):
        task = (scrubbed.get("spec") or {}).get("task")
        if isinstance(task, dict):
            task["text"] = text
    return scrubbed


def _srw_blob(document: Any) -> Mapping[str, Any] | None:
    """The frozen configuration inside an ``srw/v1`` snapshot document."""
    node: Any = document
    for key in (
        "spec",
        "execution",
        "expert",
        "inline",
        "runtime",
        "config",
        "resolved",
    ):
        node = node.get(key) if isinstance(node, Mapping) else None
    return node if isinstance(node, Mapping) else None


def _rendered_texts(document: Any) -> Any:
    """The texts an orchestrator rendered into a snapshot: its prompts and
    instruction files. ``None`` when the document is not one SRW renders."""
    blob = _srw_blob(document)
    if blob is None:
        return None
    return {"prompts": blob.get("prompts"), "instructions": blob.get("instructions")}


def _rendered_by(document: Any) -> tuple[Any, str | None]:
    """The ``srw.io/rendered-by`` annotation, parsed; or why there is none."""
    metadata = document.get("metadata") if isinstance(document, Mapping) else None
    annotations = metadata.get("annotations") if isinstance(metadata, Mapping) else None
    raw = (
        annotations.get(RENDERED_BY_ANNOTATION)
        if isinstance(annotations, Mapping)
        else None
    )
    if raw is None:
        return None, "snapshot_without_rendered_by"
    try:
        value = json.loads(raw) if isinstance(raw, str) else raw
    except ValueError:
        return None, "rendered_by_unreadable"
    if not isinstance(value, Mapping):
        return None, "rendered_by_unreadable"
    return json_value(value), None


def _work(facts: WorkFacts) -> dict[str, Any]:
    row = facts.row
    status = row.get("status")
    if facts.kind == "job":
        return {
            "kind": "job",
            "id": _id(row["id"]),
            "created_at": _ts(row.get("created_at")),
            "status": status,
            "final": status in JOB_FINAL_STATUSES,
            "origin": row.get("origin"),
            "project_id": _id(row.get("project_id")),
        }
    return {
        "kind": row.get("kind") or "session",
        "id": _id(row["id"]),
        "created_at": _ts(row.get("created_at")),
        "status": status,
        "final": status in SESSION_FINAL_STATUSES,
        "project_id": _id(row.get("project_id")),
    }


def _config(facts: WorkFacts, missing: _NotRecorded) -> dict[str, Any]:
    row = facts.row
    generations = list(facts.generations)
    first = generations[0] if generations else None
    requested: dict[str, Any] = {
        "config_name": row.get("config_name"),
        "expert_id": _id(row.get("expert_id")),
        "config_override": _scrub_config(row.get("config_override")),
    }
    if facts.kind == "job":
        requested["task"] = row.get("description")
    requested["dependencies"] = (
        _scrub_config(first.get("dependencies")) if first is not None else None
    )
    # A Job manifest's document is what its author wrote; SRW's own
    # snapshots keep a copy of the resolved document there.
    authored = None
    if first is not None and without_rendered_by(
        first.get("document")
    ) != without_rendered_by(first.get("resolved")):
        authored = _scrub_document(first.get("document"))
    requested["manifest"] = authored

    resolved: dict[str, Any] | None
    rendered_by: list[dict[str, Any]] = []
    if generations:
        entries = []
        texts_from: int | None = None
        previous_texts: Any = None
        for index, generation in enumerate(generations):
            number = generation.get("generation")
            document = generation.get("resolved")
            texts = _rendered_texts(document)
            # A settings change patches the frozen configuration and carries
            # its texts over without rendering them again, so they were
            # rendered by the orchestrator of the generation they first
            # appeared in.
            if texts is None:
                texts_from = None
            elif index == 0 or texts != previous_texts or texts_from is None:
                texts_from = number
            previous_texts = texts
            orchestrator, why = _rendered_by(document)
            if why is not None:
                missing.add("config.rendered_by", why, f"generation:{number}")
            rendered_by.append(
                {
                    "generation": number,
                    "orchestrator": orchestrator,
                    "texts_from_generation": texts_from,
                }
            )
            entries.append(
                {
                    "generation": number,
                    "created_at": _ts(generation.get("created_at")),
                    "revision": generation.get("revision"),
                    "dependencies": _scrub_config(generation.get("dependencies")),
                    "document": _scrub_document(document),
                }
            )
        resolved = {
            "source": "snapshot",
            "execution_id": _id(row.get("execution_id")),
            "harness_adapter": row.get("harness_adapter"),
            "generations": entries,
        }
    elif facts.kind == "job" and row.get("resolved_config") is not None:
        resolved = {
            "source": "dispatch_freeze",
            "config": _scrub_config(row.get("resolved_config")),
        }
        missing.add("config.rendered_by", "dispatch_freeze_names_no_renderer")
    else:
        resolved = None
        missing.add("config.resolved", "no_snapshot_and_no_dispatch_freeze")
    return {"requested": requested, "resolved": resolved, "rendered_by": rendered_by}


def _connector_key(fact: Any) -> tuple[bool, str]:
    connector_id = fact.get("connector_id") if isinstance(fact, Mapping) else None
    return (connector_id is None, str(connector_id or ""))


def _start(start: Mapping[str, Any], missing: _NotRecorded) -> dict[str, Any]:
    start_id = _id(start["id"])
    connectors = sorted(start.get("connectors") or [], key=_connector_key)
    workspace = start.get("workspace") or {}
    images = start.get("images") or []
    if start.get("delivery_path") == "flat":
        # Only a start without a delivered snapshot can have loaded the
        # admin's DB override rows; which ones is not recorded.
        missing.add("config_override_rows", "flat_delivery_path", start_id)
    if (
        isinstance(workspace, Mapping)
        and (workspace.get("backend") == "vm" or workspace.get("vm"))
        and not any(
            isinstance(image, Mapping) and image.get("source") == "resolved"
            for image in images
        )
    ):
        # A VM disk imported from a registry tag or a golden disk has no
        # digest SRW resolved; only the prepared path has one.
        missing.add("vm_disk_digest", "registry_or_golden_disk", start_id)
    for error in start.get("capture_errors") or []:
        if isinstance(error, Mapping):
            missing.add(
                f"start.{error.get('part')}",
                str(error.get("reason") or "capture_error"),
                start_id,
            )
    return {
        "id": start_id,
        "started_at": _ts(start.get("started_at")),
        "lane": start.get("lane"),
        "start_kind": start.get("start_kind"),
        "execution_id": _id(start.get("execution_id")),
        "execution_generation": start.get("execution_generation"),
        "execution_revision": start.get("execution_revision"),
        "delivery_path": start.get("delivery_path"),
        "agent": start.get("agent") or {},
        "images": images,
        "orchestrator": start.get("orchestrator") or {},
        "workspace": workspace,
        "network": start.get("network") or {},
        "delivered": start.get("delivered") or {},
        "model_routes": start.get("model_routes") or [],
        "connectors": connectors,
        "capture_errors": start.get("capture_errors") or [],
    }


def _start_order(start: Mapping[str, Any]) -> tuple[str, str]:
    started = start.get("started_at")
    return (
        timestamp(started) if isinstance(started, datetime) else str(started or ""),
        str(start.get("id") or ""),
    )


def _input(entry: Mapping[str, Any], missing: _NotRecorded) -> dict[str, Any]:
    """One main variant or subagent's first call."""
    request_id = _id(entry.get("request_id"))
    tools = entry.get("tools")
    if tools is None:
        missing.add("tool_schemas", "archived_without_tool_schemas", request_id)
    if entry.get("wire_params") is None:
        missing.add("wire_parameters", "not_captured_on_this_transport", request_id)
    out = {
        "request_id": request_id,
        "first_at": _ts(entry.get("first_at")),
        "last_at": _ts(entry.get("last_at")),
        "calls": entry.get("calls"),
        "status": entry.get("status"),
        "model": entry.get("model"),
        "agent_type": entry.get("agent_type"),
        "system_message": entry.get("system_message"),
        "tools": None if tools is None else canonical_text(tools),
        "wire_params": entry.get("wire_params"),
        "model_kwargs": entry.get("model_kwargs"),
    }
    if "dates" in entry:
        out["dates"] = list(entry.get("dates") or [])
    if "date" in entry:
        out["date"] = entry.get("date")
    for key in ("subagent_id", "subagent_type", "subagent_handle"):
        if key in entry:
            out[key] = entry.get(key)
    return out


def _receipts(receipts: Mapping[str, Any] | None) -> Any:
    if receipts is None:
        return None
    pieces = [
        {
            "audit_id": _id(piece.get("audit_id")),
            "timestamp": _ts(piece.get("timestamp")),
            "agent_type": piece.get("agent_type"),
            "closed_at": _ts(piece.get("closed_at")),
            "receipt": piece.get("receipt"),
        }
        for piece in receipts.get("pieces") or []
    ]
    return {
        "state": receipts.get("state"),
        "complete": receipts.get("complete"),
        "pieces": pieces,
        "totals": receipts.get("totals"),
    }


def _model_inputs(facts: WorkFacts, missing: _NotRecorded) -> Any:
    if facts.model_inputs is None:
        missing.add("model_inputs", facts.model_inputs_missing or NO_ROWS)
        return None
    inputs = facts.model_inputs
    if facts.kind != "job":
        missing.add("audit_receipts", "sessions_write_no_receipt")
    return {
        "main": [_input(entry, missing) for entry in inputs.get("main") or []],
        "subagents": [
            _input(entry, missing) for entry in inputs.get("subagents") or []
        ],
        "returned_models": list(inputs.get("returned_models") or []),
        "finish_reasons": list(inputs.get("finish_reasons") or []),
        "calls": inputs.get("calls"),
        "receipts": _receipts(inputs.get("receipts")),
    }


def assemble_record(facts: WorkFacts) -> dict[str, Any]:
    """The record of one job or session, before its long texts are moved out.

    Pure: the same facts give the same value.
    """
    missing = _NotRecorded()
    # What no record of SRW's can hold, named in every one.
    missing.add("connector_store_contents", "outside_srw")
    missing.add("model_weights_and_provider_state", "outside_srw")
    missing.add("mcp_server_identity", "not_reported_by_the_agent")

    work = _work(facts)
    config = _config(facts, missing)
    starts = [
        _start(start, missing) for start in sorted(facts.starts, key=_start_order)
    ]
    model_inputs = _model_inputs(facts, missing)

    created = facts.row.get("created_at")
    created = _utc(created) if isinstance(created, datetime) else None
    recorded_from = _utc(facts.starts_recorded_from)
    # Work created before starts were recorded may have started unrecorded.
    if recorded_from is None or created is None or created < recorded_from:
        earlier = EARLIER_STARTS_UNKNOWN
        missing.add("earlier_starts", "before_starts_were_recorded")
    else:
        earlier = EARLIER_STARTS_NONE

    record = {
        "format": FORMAT,
        "work": work,
        "config": config,
        "starts": starts,
        "model_inputs": model_inputs,
        **({"mail": list(facts.mail)} if facts.mail else {}),
        "coverage": {
            "starts_recorded_from": _ts(recorded_from),
            "earlier_starts": earlier,
        },
        "not_recorded": missing.render(),
    }
    return json_value(record)


# =============================================================================
# Texts by hash, digest and bytes (pure)
# =============================================================================


def externalise_texts(record: Any) -> tuple[Any, dict[str, str]]:
    """``record`` with every string of :data:`TEXT_THRESHOLD` UTF-8 bytes or
    more replaced by a ``$text`` reference, and the bodies by key."""
    texts: dict[str, str] = {}

    def walk(value: Any) -> Any:
        if isinstance(value, str):
            data = value.encode("utf-8")
            if len(data) < TEXT_THRESHOLD:
                return value
            key = _sha256(data)
            texts[key] = value
            return {TEXT_KEY: key, "bytes": len(data)}
        if isinstance(value, dict):
            return {key: walk(item) for key, item in value.items()}
        if isinstance(value, list):
            return [walk(item) for item in value]
        return value

    return walk(record), texts


@dataclass(frozen=True)
class RunRecord:
    """A finished record: its digest, the record with text references, the
    texts, and the record's canonical bytes."""

    digest: str
    record: dict[str, Any]
    texts: dict[str, str]
    record_bytes: bytes

    @property
    def work_id(self) -> str:
        return self.record["work"]["id"]

    def body(self) -> bytes:
        """The served document: ``JCS({"digest", "record", "texts"})``.

        Written out rather than canonicalised again: JCS orders the three
        keys this way and serialises each value on its own, so these bytes
        are exactly the canonical envelope (a test holds them to it).
        """
        return b"".join(
            (
                b'{"digest":"',
                self.digest.encode("ascii"),
                b'","record":',
                self.record_bytes,
                b',"texts":',
                rfc8785.dumps(self.texts),
                b"}",
            )
        )

    def record_line(self) -> bytes:
        """The bulk export's line for this record (JCS, then a newline)."""
        return b"".join(
            (
                b'{"digest":"',
                self.digest.encode("ascii"),
                b'","record":',
                self.record_bytes,
                b',"type":"record"}\n',
            )
        )


def text_line(key: str, body: str) -> bytes:
    """The bulk export's line for one text (JCS, then a newline)."""
    return rfc8785.dumps({"type": "text", "sha256": key, "body": body}) + b"\n"


def finish(record: Mapping[str, Any]) -> RunRecord:
    """Move long texts out, canonicalise and digest an assembled record."""
    referenced, texts = externalise_texts(json_value(record))
    record_bytes = rfc8785.dumps(referenced)
    return RunRecord(
        digest=_sha256(record_bytes),
        record=referenced,
        texts=texts,
        record_bytes=record_bytes,
    )


def build_run_record(facts: WorkFacts) -> RunRecord:
    """Assemble and finish one record (pure)."""
    return finish(assemble_record(facts))


# =============================================================================
# Reading the facts
# =============================================================================


@dataclass(frozen=True)
class RunRecordReadDependencies:
    """``store`` is the application database (``PostgresDB``: ``acquire``);
    ``audit_reader`` the audit store (``is_configured``,
    ``read_model_inputs_strict``); ``now`` the clock a bulk export's first
    page fixes its upper bound with."""

    store: Any
    audit_reader: Any
    now: Callable[[], datetime] = field(
        default=lambda: datetime.now(timezone.utc), compare=False
    )


@asynccontextmanager
async def _held(conn: Any) -> AsyncIterator[Any]:
    yield conn


@asynccontextmanager
async def _read_only(store: Any) -> AsyncIterator[Any]:
    """One connection in one read-only snapshot, so a record's work row,
    snapshot and starts agree with each other."""
    async with store.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            yield conn


def audit_store_configured(audit: Any) -> bool:
    return bool(getattr(audit, "is_configured", False))


async def read_model_inputs(
    audit: Any, work_id: Any, created_at: datetime | None
) -> tuple[Mapping[str, Any] | None, str | None]:
    """What the model received, or why the record has none.

    Raises ``AuditReadError`` when a configured store cannot be read: a
    record must not bake a passing outage into a citable document.
    """
    since = audit_read_since(created_at) if isinstance(created_at, datetime) else None
    try:
        inputs = await audit.read_model_inputs_strict(work_id, since=since)
    except AuditStoreOff:
        return None, AUDIT_STORE_OFF
    if not inputs.get("has_rows"):
        return None, NO_ROWS
    return inputs, None


async def _mail_facts(conn: Any, run_id: Any) -> list[dict[str, Any]]:
    submissions = await conn.fetch(
        """SELECT connector_id, message_id, recipients, subject, attachments, state, created_at
           FROM mail_submissions WHERE run_id=$1 ORDER BY created_at, message_id""",
        run_id,
    )
    result = []
    for row in submissions:
        entry = dict(row)
        for key in ("recipients", "attachments"):
            if isinstance(entry[key], str):
                entry[key] = json.loads(entry[key])
        result.append(entry)
    return result


async def _job_facts(conn: Any, job_id: Any) -> WorkFacts | None:
    row = await rows.read_job(conn, job_id)
    if row is None:
        return None
    generations = (
        await rows.read_generations(conn, row["execution_id"])
        if row.get("execution_id") is not None
        else []
    )
    starts = RunRecordStartsRepository(lambda: _held(conn))
    return WorkFacts(
        kind="job",
        row=row,
        generations=generations,
        starts=await starts.list_job_starts(row["id"]),
        mail=await _mail_facts(conn, row["id"]),
        starts_recorded_from=await starts.starts_recorded_from(),
    )


async def _thread_facts(conn: Any, thread_id: Any) -> WorkFacts | None:
    row = await rows.read_thread(conn, thread_id)
    if row is None:
        return None
    generations = (
        await rows.read_generations(conn, row["execution_id"])
        if row.get("execution_id") is not None
        else []
    )
    starts = RunRecordStartsRepository(lambda: _held(conn))
    return WorkFacts(
        kind="session",
        row=row,
        generations=generations,
        starts=await starts.list_thread_starts(row["id"]),
        mail=await _mail_facts(conn, row["id"]),
        starts_recorded_from=await starts.starts_recorded_from(),
    )


async def _with_model_inputs(facts: WorkFacts, audit: Any) -> WorkFacts:
    inputs, why = await read_model_inputs(
        audit, facts.row["id"], facts.row.get("created_at")
    )
    return replace(facts, model_inputs=inputs, model_inputs_missing=why)


async def read_job_run_record(
    job_id: Any, *, dependencies: RunRecordReadDependencies
) -> RunRecord | None:
    """The record of one job; ``None`` when the job does not exist.

    Raises ``AuditReadError`` when the audit store is configured but cannot
    be read.
    """
    async with _read_only(dependencies.store) as conn:
        facts = await _job_facts(conn, job_id)
    if facts is None:
        return None
    facts = await _with_model_inputs(facts, dependencies.audit_reader)
    return build_run_record(facts)


async def read_thread_run_record(
    thread_id: Any, *, dependencies: RunRecordReadDependencies
) -> RunRecord | None:
    """The record of one session; ``None`` when the thread does not exist.
    Raises like :func:`read_job_run_record`."""
    async with _read_only(dependencies.store) as conn:
        facts = await _thread_facts(conn, thread_id)
    if facts is None:
        return None
    facts = await _with_model_inputs(facts, dependencies.audit_reader)
    return build_run_record(facts)


# =============================================================================
# Bulk export: one page per request, resumable by an opaque cursor
# =============================================================================


class CursorError(ValueError):
    """A cursor that is not one of this export's, or arguments that changed
    between its pages."""


@dataclass(frozen=True)
class PagePosition:
    """Where an export stands: its fixed filters and the last work sent.

    ``until`` is fixed at the first page, so work created while the export
    runs never shifts its pages; ``after`` is the ``(created_at, id)`` of the
    last work of the previous page.
    """

    project_id: str
    kind: str
    since: datetime | None
    until: datetime
    after: tuple[datetime, UUID] | None = None


def _parse_time(value: Any) -> datetime:
    if not isinstance(value, str):
        raise CursorError("not a cursor of this export")
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise CursorError("not a cursor of this export") from exc
    if moment.tzinfo is None:
        raise CursorError("not a cursor of this export")
    return moment.astimezone(timezone.utc)


def encode_cursor(position: PagePosition) -> str:
    """An opaque, URL-safe cursor (base64url of canonical JSON, no padding)."""
    data = {
        "v": _CURSOR_VERSION,
        "project_id": position.project_id,
        "kind": position.kind,
        "since": _ts(position.since),
        "until": timestamp(position.until),
        "after": (
            [timestamp(position.after[0]), str(position.after[1])]
            if position.after
            else None
        ),
    }
    return base64.urlsafe_b64encode(rfc8785.dumps(data)).decode("ascii").rstrip("=")


def decode_cursor(cursor: str) -> PagePosition:
    """The position a cursor names; ``CursorError`` for anything else."""
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        data = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
    except (binascii.Error, ValueError, UnicodeError) as exc:
        raise CursorError("not a cursor of this export") from exc
    if not isinstance(data, dict) or data.get("v") != _CURSOR_VERSION:
        raise CursorError("not a cursor of this export")
    kind = data.get("kind")
    project_id = data.get("project_id")
    if kind not in KINDS or not isinstance(project_id, str):
        raise CursorError("not a cursor of this export")
    after = data.get("after")
    if after is not None:
        if not (isinstance(after, list) and len(after) == 2):
            raise CursorError("not a cursor of this export")
        try:
            after_id = UUID(str(after[1]))
        except ValueError as exc:
            raise CursorError("not a cursor of this export") from exc
        after = (_parse_time(after[0]), after_id)
    since = data.get("since")
    return PagePosition(
        project_id=project_id,
        kind=kind,
        since=_parse_time(since) if since is not None else None,
        until=_parse_time(data.get("until")),
        after=after,
    )


def page_position(
    project_id: str,
    *,
    kind: str,
    since: datetime | None,
    until: datetime | None,
    cursor: str | None,
    now: datetime,
) -> PagePosition:
    """The position of the requested page.

    Without a cursor this is a first page: ``until`` defaults to ``now`` and
    is fixed from here on. With one, the cursor decides; an argument the
    caller repeats must equal the cursor's, else ``CursorError`` (the export
    would silently change under the caller).
    """
    if kind not in KINDS:
        raise CursorError(f"kind must be one of {', '.join(KINDS)}")
    since, until = _utc(since), _utc(until)
    if cursor is None:
        return PagePosition(
            project_id=str(project_id),
            kind=kind,
            since=since,
            until=until if until is not None else _utc(now) or now,
        )
    position = decode_cursor(cursor)
    if position.project_id != str(project_id):
        raise CursorError("the cursor belongs to another project's export")
    if position.kind != kind:
        raise CursorError("kind differs from the cursor's")
    if since is not None and since != position.since:
        raise CursorError("since differs from the cursor's")
    if until is not None and until != position.until:
        raise CursorError("until differs from the cursor's")
    return position


@dataclass(frozen=True)
class ProjectPage:
    """One page of a project's export: the works it holds, in order, and the
    cursor of the next page (``None`` on the last)."""

    position: PagePosition
    work_ids: list[UUID]
    starts: dict[UUID, list[dict[str, Any]]]
    starts_recorded_from: datetime | None
    next_cursor: str | None


async def open_project_page(
    position: PagePosition,
    *,
    limit: int,
    owner_id: Any | None,
    dependencies: RunRecordReadDependencies,
) -> ProjectPage:
    """List one page's works and their starts, in one short read.

    Reads one more work than ``limit`` to know whether a next page exists.
    ``owner_id`` narrows a session export to one user's sessions.
    """
    limit = max(1, min(int(limit), PAGE_LIMIT_MAX))
    async with _read_only(dependencies.store) as conn:
        if position.kind == "job":
            listed = await rows.list_project_jobs(
                conn,
                position.project_id,
                since=position.since,
                until=position.until,
                after=position.after,
                limit=limit + 1,
            )
        else:
            listed = await rows.list_project_sessions(
                conn,
                position.project_id,
                since=position.since,
                until=position.until,
                after=position.after,
                limit=limit + 1,
                owner_id=owner_id,
            )
        page = listed[:limit]
        repository = RunRecordStartsRepository(lambda: _held(conn))
        ids = [UUID(str(item["id"])) for item in page]
        starts = (
            await repository.list_starts_of_jobs(ids)
            if position.kind == "job"
            else await repository.list_starts_of_threads(ids)
        )
        recorded_from = await repository.starts_recorded_from()
    next_cursor = None
    if len(listed) > limit:
        last = page[-1]
        next_cursor = encode_cursor(
            PagePosition(
                project_id=position.project_id,
                kind=position.kind,
                since=position.since,
                until=position.until,
                after=(last["created_at"], UUID(str(last["id"]))),
            )
        )
    return ProjectPage(
        position=position,
        work_ids=ids,
        starts=starts,
        starts_recorded_from=recorded_from,
        next_cursor=next_cursor,
    )


async def _page_record(
    work_id: UUID,
    page: ProjectPage,
    dependencies: RunRecordReadDependencies,
) -> RunRecord | None:
    async with _read_only(dependencies.store) as conn:
        if page.position.kind == "job":
            row = await rows.read_job(conn, work_id)
        else:
            row = await rows.read_thread(conn, work_id)
        if row is None:  # deleted since the page was listed
            return None
        generations = (
            await rows.read_generations(conn, row["execution_id"])
            if row.get("execution_id") is not None
            else []
        )
        mail = await _mail_facts(conn, work_id)
    facts = WorkFacts(
        mail=mail,
        kind=page.position.kind,
        row=row,
        generations=generations,
        starts=page.starts.get(work_id, []),
        starts_recorded_from=page.starts_recorded_from,
    )
    facts = await _with_model_inputs(facts, dependencies.audit_reader)
    return build_run_record(facts)


async def iter_page_lines(
    page: ProjectPage, *, dependencies: RunRecordReadDependencies
) -> AsyncIterator[bytes]:
    """The page's NDJSON lines: before each record, the texts it references
    that this page has not sent yet, then the record itself.

    A record whose audit read fails raises ``AuditReadError`` mid-page, which
    ends the response early; the client asks for the same page again.
    """
    sent: set[str] = set()
    for work_id in page.work_ids:
        record = await _page_record(work_id, page, dependencies)
        if record is None:
            continue
        lines = []
        for key in sorted(record.texts):
            if key not in sent:
                sent.add(key)
                lines.append(text_line(key, record.texts[key]))
        lines.append(record.record_line())
        yield b"".join(lines)


__all__ = [
    "AUDIT_STORE_OFF",
    "AuditReadError",
    "CursorError",
    "EARLIER_STARTS_NONE",
    "EARLIER_STARTS_UNKNOWN",
    "FORMAT",
    "KINDS",
    "NO_ROWS",
    "PAGE_LIMIT_DEFAULT",
    "PAGE_LIMIT_MAX",
    "PagePosition",
    "ProjectPage",
    "RunRecord",
    "RunRecordReadDependencies",
    "TEXT_KEY",
    "TEXT_THRESHOLD",
    "WorkFacts",
    "assemble_record",
    "audit_store_configured",
    "build_run_record",
    "canonical_text",
    "decode_cursor",
    "encode_cursor",
    "externalise_texts",
    "finish",
    "iter_page_lines",
    "json_value",
    "open_project_page",
    "page_position",
    "read_job_run_record",
    "read_model_inputs",
    "read_thread_run_record",
    "text_line",
    "timestamp",
]
