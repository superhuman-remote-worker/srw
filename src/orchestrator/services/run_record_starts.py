"""Write one start of a job or session into the run record, never failing the start.

knowledge-base/knowledge/features/job_run_record.md § Design 2 and Principle 2.
Each seam that starts work (pinned dispatch and resume, a stateless batch's
claim, a session attach or stateless turn, a changed connector delivery)
builds a :class:`StartRecord` from what it already holds and calls
:func:`record_start` **after** the start is committed or confirmed. The
write runs in a transaction of its own, so a lost row is a coverage gap and
never a failed or delayed start.

``StartRecord`` fields are the table's written columns
(``orchestrator.database.repositories.run_record_starts.WRITTEN_COLUMNS``):

* ``lane``: ``pinned`` / ``stateless`` (a job) or ``session_pinned`` /
  ``session_stateless`` (a session); ``start_kind``: ``start``, ``resume``,
  ``batch``, ``attach``, ``turn`` or ``delivery``;
* exactly one of ``job_id`` / ``thread_id``, matching the lane;
* ``start_key``: :func:`start_key` of the claim's identity. One row per key
  and owner; a repeated key is ignored;
* ``execution_id`` / ``execution_generation`` / ``execution_revision``: the
  snapshot delivered, if any; ``delivery_path``: ``snapshot``,
  ``re_resolved``, ``flat`` or ``None``;
* the JSON parts, as plain Python values: ``agent``, ``orchestrator``,
  ``workspace``, ``network``, ``delivered`` are mappings; ``images``,
  ``model_routes``, ``connectors``, ``capture_errors`` are sequences.
  ``UUID`` becomes its string, ``datetime`` an RFC 3339 UTC string with
  microseconds, ``date`` its ISO form, ``Decimal`` its string, an ``Enum``
  its value; tuples become lists, ``UUID`` keys strings. Any other type, a
  non-finite number or another non-string key refuses the row.

The row contract (what the seams write, through
``orchestrator.services.run_record_capture``, and what the record publishes):

* **Seams and keys.** ``pinned`` ``start`` / ``resume``: written in
  ``job_control_delivery.dispatch_job_to_agent`` / ``resume_job_on_agent``
  after the agent's 2xx, the ownership confirm and the working heartbeat
  (a confirm that lost writes the row too); key = the job's
  ``context._workspace_dispatch_authority`` of that claim. ``stateless``
  ``batch``: ``unit_claim_bundle`` after the bundle-authorization
  transaction commits; key = the lease token. ``session_pinned`` ``attach``:
  after ``bind_registered_persistent_agent`` commits (a dedicated pod) and
  after the 200 of ``send_session_attach_locked`` (a pool pod); key = the
  runtime attach token. ``session_stateless`` ``turn``: after the claim is
  stamped (``_stateless_active_claim``); key = that claim's lease token.
  ``session_pinned`` ``delivery``: at a pinned session's workspace poll
  when the connector list differs from the session's last row (or that row
  has none, as a dedicated pod's attach row); key = the attach token, the
  connector-list hash and the id of the row it follows, so a list that
  returns to an earlier value is recorded again. An in-process continue
  after a phase boundary (``resume_pinned_job_in_process``) starts nothing
  and writes nothing.
* ``agent``: ``{agent_id, pod_name, pod_uid, process_generation,
  build_sha, image, product_provenance, harness_image, reported_by,
  ownership_confirmed}``, every key present, unknown = ``None``.
  ``reported_by``: ``agents_row`` (pinned: the agents row of the process the
  start was delivered to, read at the start), ``claim_request`` (stateless:
  what the executor sent with its claim, ``shared.run_record_executor_
  identity``) or ``none`` (an executor that sent nothing or something
  invalid). ``ownership_confirmed``: ``True`` / ``False`` on pinned job
  starts, ``None`` elsewhere.
* ``images``: ``ImageObservation.to_dict()`` (role, container,
  requested_image, image_id, digest, repository, pullable, registry_scope,
  reason, source, node_name) of every container of the agent, session agent
  or stateless executor pod and of the workspace pod (init containers
  included), from the attestations' own reads; a stateless turn reads its
  executor pod once for this. A VM's prepared root disk is ``{role:
  "vm_disk", source: "resolved", ...}`` from its creation receipt.
* ``orchestrator``: ``orchestrator_identity.current_orchestrator_identity()``
  of the process that delivered.
* ``workspace``: ``{backend, provisioner, workspace_generation, pvc_uid,
  pod_uid, host_key_fingerprint, vm}`` (``vm``: ``{provision_generation,
  vm_uid, vmi_uid, launcher_pod_uid, rootdisk_pvc_uid}`` or ``None``;
  ``pinned_delivery_id`` when a VM delivery intent was used): identities
  in hand, nothing secret.
* ``network``: ``{tier, public_internet}`` as delivered.
* ``delivered``: ``run_record_scrub.delivered_changes(stored, delivered)``
  of the configuration the start was built from and the one it delivered
  (``re_resolved``: the whole delivered blob, scrubbed: it is the only
  copy); never computed from the wire payload.
* ``model_routes``: ``[{slot, model, model_row_id, model_updated_at,
  endpoint_id, endpoint_updated_at}]`` per routed model slot (``llm``,
  ``llm.summarization``, ``auxiliary``, ``subagents.llm``, each roster
  entry), the catalog and endpoint rows read right after the start.
* ``connectors``: ``connector_delivery_facts.finish_connector_facts``.
* ``capture_errors``: ``[{part, reason}]`` for each part that could not be
  captured; a part that fails never fails the row, and the row never fails
  the start.

``record_start`` returns ``True`` when the row was written and ``False``
otherwise (already recorded, refused, failed or timed out after
:data:`WRITE_TIMEOUT_S`). A refused or failed row is logged as
``run_record_start_write_failed`` with its reason and counted under that name
(:func:`counters`, :func:`note_write_failed`); the orchestrator has no
metrics backend, so the log line is what alerting matches, as for the audit
partition alarms.

Readers use ``RunRecordStartsRepository`` (``list_job_starts``,
``list_thread_starts``, ``starts_recorded_from``); see its module for the
shape of a listed row.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import re
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import UUID

from orchestrator.database.repositories.run_record_starts import (
    DELIVERY_PATHS,
    JOB_LANES,
    JSON_ARRAY_COLUMNS,
    JSON_OBJECT_COLUMNS,
    LANES,
    SESSION_LANES,
    START_KINDS,
    RunRecordStartsRepository,
)

logger = logging.getLogger(__name__)

#: The counter and the stable log token of a start row that was not written.
WRITE_FAILED = "run_record_start_write_failed"
#: The longest a write may hold its seam (waiting for a pool connection
#: included); a slower one is given up and counted.
WRITE_TIMEOUT_S = 5.0

_START_KEY = re.compile(r"^[0-9a-f]{64}$")
_counters: Counter[str] = Counter()


@dataclass(frozen=True)
class StartRecord:
    """One start, as the seam that started it saw it. See the module docstring."""

    lane: str
    start_kind: str
    start_key: str
    job_id: UUID | str | None = None
    thread_id: UUID | str | None = None
    execution_id: UUID | str | None = None
    execution_generation: int | None = None
    execution_revision: str | None = None
    delivery_path: str | None = None
    agent: Mapping[str, Any] = field(default_factory=dict)
    images: Sequence[Any] = ()
    orchestrator: Mapping[str, Any] = field(default_factory=dict)
    workspace: Mapping[str, Any] = field(default_factory=dict)
    network: Mapping[str, Any] = field(default_factory=dict)
    delivered: Mapping[str, Any] = field(default_factory=dict)
    model_routes: Sequence[Any] = ()
    connectors: Sequence[Any] = ()
    capture_errors: Sequence[Any] = ()


def start_key(identity: Any) -> str:
    """SHA-256 (hex) of a claim's identity, the row's ``start_key``.

    A string is hashed as its UTF-8 bytes; a mapping or list (the pinned
    dispatch authority) as canonical JSON (sorted keys, no spaces), so the
    same authority gives the same key whatever its key order; anything else
    (a ``UUID``, an ``int`` lease token) as its ``str``. The identity itself
    is never stored: it is a dispatch authority or a token.

    Never raises. A missing or empty identity, or one that cannot be
    encoded, gives ``""``, which :func:`record_start` refuses and counts, so
    a start without an identity is a visible gap rather than a collision
    with another start.
    """
    try:
        if identity is None:
            return ""
        if isinstance(identity, str):
            text = identity
        elif isinstance(identity, (Mapping, list, tuple)):
            text = json.dumps(
                _json_safe(identity),
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
        else:
            text = str(identity)
        if not text:
            return ""
        return hashlib.sha256(text.encode("utf-8")).hexdigest()
    except Exception:
        return ""


def counters() -> dict[str, int]:
    """This process's counts since start (only :data:`WRITE_FAILED` today)."""
    return dict(_counters)


def reset_counters() -> None:
    """Zero the counts (tests)."""
    _counters.clear()


def _json_safe(value: Any) -> Any:
    """``value`` with only JSON types; raises ``TypeError``/``ValueError``
    for anything a record could not show faithfully."""
    # Before the scalars: a str or int Enum is also a str or an int.
    if isinstance(value, Enum):
        return _json_safe(value.value)
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("a non-finite number")
        return value
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        # Naive times in this code base are UTC (as the API encoder assumes);
        # one fixed precision keeps the stored text deterministic.
        moment = (
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value.astimezone(timezone.utc)
        )
        return moment.isoformat(timespec="microseconds").replace("+00:00", "Z")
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
            out[key] = _json_safe(item)
        return out
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    raise TypeError(f"a value of type {type(value).__name__}")


def json_value(value: Any) -> Any:
    """``value`` as a row stores it (the conversions above); raises
    ``TypeError``/``ValueError`` for what a row would refuse. A caller that
    compares a value with one read back from a row normalises it first."""
    return _json_safe(value)


def _uuid(value: Any) -> UUID | None:
    if value is None or isinstance(value, UUID):
        return value
    return UUID(str(value))


def _row(record: StartRecord) -> dict[str, Any]:
    """The insert's values; raises ``ValueError``/``TypeError`` naming what
    the table would refuse, before any connection is taken."""
    if not isinstance(record, StartRecord):
        raise TypeError(f"not a StartRecord: {type(record).__name__}")
    if record.lane not in LANES:
        raise ValueError(f"unknown lane {record.lane!r}")
    if record.start_kind not in START_KINDS:
        raise ValueError(f"unknown start_kind {record.start_kind!r}")
    if record.delivery_path is not None and record.delivery_path not in DELIVERY_PATHS:
        raise ValueError(f"unknown delivery_path {record.delivery_path!r}")
    if not isinstance(record.start_key, str) or not _START_KEY.match(record.start_key):
        raise ValueError("start_key is not a SHA-256 hex digest")
    job_id, thread_id = _uuid(record.job_id), _uuid(record.thread_id)
    if (job_id is None) == (thread_id is None):
        raise ValueError("exactly one of job_id and thread_id must be set")
    if job_id is not None and record.lane not in JOB_LANES:
        raise ValueError(f"lane {record.lane!r} is not a job lane")
    if thread_id is not None and record.lane not in SESSION_LANES:
        raise ValueError(f"lane {record.lane!r} is not a session lane")
    generation = record.execution_generation
    if generation is not None and (
        isinstance(generation, bool) or not isinstance(generation, int)
    ):
        raise TypeError("execution_generation is not an int")
    if generation is not None and generation <= 0:
        raise ValueError("execution_generation is not positive")
    if record.execution_revision is not None and not isinstance(
        record.execution_revision, str
    ):
        raise TypeError("execution_revision is not a string")
    row: dict[str, Any] = {
        "job_id": job_id,
        "thread_id": thread_id,
        "lane": record.lane,
        "start_kind": record.start_kind,
        "start_key": record.start_key,
        "execution_id": _uuid(record.execution_id),
        "execution_generation": generation,
        "execution_revision": record.execution_revision,
        "delivery_path": record.delivery_path,
    }
    for column in JSON_OBJECT_COLUMNS:
        value = getattr(record, column)
        if not isinstance(value, Mapping):
            raise TypeError(f"{column} is not a mapping")
        row[column] = _json_safe(value)
    for column in JSON_ARRAY_COLUMNS:
        value = getattr(record, column)
        if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
            raise TypeError(f"{column} is not a list")
        row[column] = _json_safe(value)
    return row


def note_write_failed(
    record: Any, reason: str, error: BaseException | None = None
) -> None:
    """Log and count a start row that was not written.

    For a caller that lost the row before it reached :func:`record_start`
    (a part builder that raised). ``record`` needs only the attributes
    ``job_id``, ``thread_id``, ``lane`` and ``start_kind``.
    """
    _failed(record, reason, error)


def _failed(record: Any, reason: str, error: BaseException | None) -> None:
    _counters[WRITE_FAILED] += 1
    detail = f"{type(error).__name__}: {error}"[:300] if error is not None else ""
    logger.warning(
        "%s job_id=%s thread_id=%s lane=%s start_kind=%s reason=%s detail=%s",
        WRITE_FAILED,
        getattr(record, "job_id", None),
        getattr(record, "thread_id", None),
        getattr(record, "lane", None),
        getattr(record, "start_kind", None),
        reason,
        detail,
    )


async def record_start(
    db: Any, record: StartRecord, *, timeout: float | None = WRITE_TIMEOUT_S
) -> bool:
    """Write ``record`` as one ``run_record_starts`` row; never raises.

    ``db`` is the orchestrator's ``PostgresDB`` (or anything with its
    ``acquire()``). Call it after the start's own transaction has committed:
    the row's foreign key needs the job or thread to be visible, and inside a
    ``transaction_scope`` the write would only be a savepoint of the
    caller's transaction. Returns ``True`` when the row was written; ``False``
    when this start was already recorded (not counted) or the row was
    refused, failed or took longer than ``timeout`` seconds (logged and
    counted as :data:`WRITE_FAILED`). Cancellation still propagates.
    """
    try:
        row = _row(record)
    except Exception as exc:
        _failed(record, "refused", exc)
        return False
    try:
        insert = RunRecordStartsRepository(db.acquire).insert(row)
        inserted = await (
            insert if timeout is None else asyncio.wait_for(insert, timeout)
        )
    except asyncio.TimeoutError as exc:
        _failed(record, "timeout", exc)
        return False
    except Exception as exc:
        _failed(record, "write_error", exc)
        return False
    if not inserted:
        logger.debug(
            "run record start already recorded job_id=%s thread_id=%s start_kind=%s",
            record.job_id,
            record.thread_id,
            record.start_kind,
        )
    return inserted


__all__ = [
    "StartRecord",
    "WRITE_FAILED",
    "WRITE_TIMEOUT_S",
    "counters",
    "json_value",
    "note_write_failed",
    "record_start",
    "reset_counters",
    "start_key",
]
