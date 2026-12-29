"""What one start delivered, gathered at its seam, and the row written after it.

knowledge-base/knowledge/features/job_run_record.md § Design 1–3 and
Principle 2. Every seam that starts work holds the facts of that start for a
moment: the snapshot it delivered and what it added to it, the connector
list, the network, the process it delivered to and the images the pods it
attested report. This module is how a seam keeps them and turns them into one
``run_record_starts`` row (``run_record_starts.StartRecord``, whose module
docstring states the row's contract).

The order at every seam is the same:

1. **Gather before the POST.** The seam creates a :class:`StartFacts` and
   hands it to the builder it already calls (``build_job_start_request(...,
   run_record=facts)``, ``assemble_session_attach_payload(...,
   run_record=facts)``) and to the lease delivery (``facts.lease_sink()``).
   Gathering keeps references and appends to lists; it reads nothing and
   cannot fail the build.
2. **Write after the start is committed or confirmed**, through one of the
   ``record_*`` functions here. Each finishes the parts from what was
   gathered (the diff of the delivered configuration, the connector list),
   reads the little it must (the model catalog rows, an agent row's image),
   builds the row and calls ``record_start``. A part that cannot be built is
   left empty and named in ``capture_errors``; a read is bounded by
   :data:`READ_TIMEOUT_S`; nothing raises but cancellation. So a recording
   failure is a missing part or a missing row, never a failed or delayed
   start.

The ``delivered`` diff and the model routes are computed at write time, from
the two configurations the seam held when it delivered (never from the wire
payload's credentials, never re-resolved): the diff is CPU only and the
catalog lookup is one small read, and doing both after the confirm keeps them
off the start's critical path. A catalog edit in the milliseconds between the
POST and the read would be attributed to the start; nothing else would.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

from orchestrator.services.connector_delivery_facts import finish_connector_facts
from orchestrator.services.run_record_scrub import delivered_changes, scrub_for_record
from orchestrator.services.run_record_starts import (
    StartRecord,
    json_value,
    note_write_failed,
    record_start,
    start_key,
)
from shared import run_record_executor_identity
from shared.image_identity import image_observation

logger = logging.getLogger(__name__)

#: A read a writer makes after the start (catalog rows, an agent row) never
#: holds the seam longer than this; a slow one becomes a capture error.
READ_TIMEOUT_S = 2.0

#: ``agent.reported_by``: who said which build ran the start.
REPORTED_BY_AGENTS_ROW = "agents_row"
REPORTED_BY_CLAIM_REQUEST = "claim_request"
REPORTED_BY_NONE = "none"

#: ``images[].role`` and ``source`` of a VM's prepared root disk.
ROLE_VM_DISK = "vm_disk"
SOURCE_RESOLVED = "resolved"

#: ``capture_errors[].part`` names used here (beside the column names).
PART_VM_DISK_DIGEST = "vm_disk_digest"
REASON_VM_DISK_NOT_RECORDED = "not recorded for registry/golden disks"

_AGENT_KEYS = (
    "agent_id",
    "pod_name",
    "pod_uid",
    "process_generation",
    "build_sha",
    "image",
    "product_provenance",
    "harness_image",
    "reported_by",
    "ownership_confirmed",
)


# ---------------------------------------------------------------------------
# Gathering
# ---------------------------------------------------------------------------


@dataclass
class StartFacts:
    """What one start delivered, kept by reference until its row is written.

    ``stored_config`` / ``delivered_config`` are the configuration the start
    was built from and the one it delivered: the frozen snapshot blob and the
    delivered blob (``delivery_path`` ``snapshot``), nothing and the blob the
    dispatcher resolved (``re_resolved``), or the stored override and the flat
    override sent instead of a blob (``flat``). The delivered one carries
    credentials: it is only ever read through ``delivered_changes``, which
    scrubs both sides, and the model-slot walk, which reads model names.
    """

    #: The snapshot delivered: its ``srw_execution_specs`` row, or the
    #: ``{id, generation, revision}`` a session delivery names.
    execution: Mapping[str, Any] | None = None
    delivery_path: str | None = None
    stored_config: Any = None
    delivered_config: Any = None
    network: Mapping[str, Any] | None = None
    #: ``build_datasources_payload``'s row facts (None: not captured).
    connector_rows: list[dict[str, Any]] | None = None
    #: The entries the agent got, before the lease step (implied knowledge
    #: bases are read from them).
    connector_payload: Any = None
    #: ``deliver_connector_leases``' sink, keyed by connector id.
    lease_delivery: dict[str, dict[str, Any]] | None = None
    capture_errors: list[dict[str, str]] = field(default_factory=list)

    def connector_sink(self) -> list[dict[str, Any]]:
        """A fresh list for ``build_datasources_payload(..., facts=)``."""
        self.connector_rows = []
        return self.connector_rows

    def lease_sink(self) -> dict[str, dict[str, Any]]:
        """The dict for ``deliver_connector_leases(..., facts=)``; one per
        start, so a retried delivery overwrites its own entries."""
        if self.lease_delivery is None:
            self.lease_delivery = {}
        return self.lease_delivery


def build_payload_with_facts(
    build: Callable[..., Any], rows: Any, facts: StartFacts | None
) -> Any:
    """``build(rows)``, handing it a facts sink only when a start records.

    Without ``facts`` the call is exactly what it was, so a builder that a
    caller replaced (a test double) is called as before.
    """
    if facts is None:
        return build(rows)
    return build(rows, facts=facts.connector_sink())


def lease_facts_kwargs(facts: StartFacts | None) -> dict[str, Any]:
    """``{"facts": sink}`` for a lease delivery call, ``{}`` without facts."""
    return {} if facts is None else {"facts": facts.lease_sink()}


def note_execution(
    facts: StartFacts | None, execution: Any, stored_config: Any = None
) -> None:
    """Keep the snapshot a start reads (``read_execution``'s row)."""
    if facts is None:
        return
    facts.execution = execution if isinstance(execution, Mapping) else None
    facts.stored_config = stored_config


def note_delivery(
    facts: StartFacts | None,
    *,
    resolved_config: Any,
    config_override: Any,
    network: Any,
    stored_override: Any = None,
) -> None:
    """Keep what a start delivered and which path built it.

    ``snapshot`` when the start read a snapshot (:func:`note_execution`),
    else ``re_resolved`` when it delivers a blob it resolved itself, else
    ``flat`` (the override, with ``stored_override`` as the stored side).
    """
    if facts is None:
        return
    if facts.execution is not None and resolved_config is not None:
        facts.delivery_path = "snapshot"
        facts.delivered_config = resolved_config
    elif resolved_config is not None:
        facts.delivery_path = "re_resolved"
        facts.stored_config = None
        facts.delivered_config = resolved_config
    else:
        facts.delivery_path = "flat"
        facts.stored_config = stored_override
        facts.delivered_config = config_override
    facts.network = network if isinstance(network, Mapping) else None


# ---------------------------------------------------------------------------
# Executor identity (stateless lane)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ExecutorIdentity:
    """What a stateless executor said about its build, as validated."""

    identity: Mapping[str, Any] | None
    #: Why nothing was taken from the request (absent, or invalid and why).
    error: str | None


def parse_executor_identity(raw: str | None) -> ExecutorIdentity:
    """Read the claim-bundle parameter; never raises, never refuses a claim.

    Validated like ``AgentRegistration``: the wire rules of
    ``shared.run_record_executor_identity`` and, for ``product_provenance``,
    ``ComponentProvenance`` without a self-asserted ``verified`` status.
    """
    if raw is None or raw == "":
        return ExecutorIdentity(None, "the executor sent no build identity")
    try:
        identity = run_record_executor_identity.decode_executor_identity(raw)
        provenance = identity.get("product_provenance")
        if provenance is not None:
            from shared.runtime.core.product_capabilities import (
                ComponentProvenance,
                ProvenanceStatus,
            )

            parsed = ComponentProvenance.model_validate(provenance)
            if parsed.provenance_status is ProvenanceStatus.VERIFIED:
                raise ValueError("self-asserted verified provenance")
            identity["product_provenance"] = parsed.model_dump(mode="json")
    except Exception as exc:
        return ExecutorIdentity(
            None, f"invalid build identity in the claim request ({_kind(exc)})"
        )
    return ExecutorIdentity(identity, None)


# ---------------------------------------------------------------------------
# Parts
# ---------------------------------------------------------------------------


def _kind(exc: BaseException) -> str:
    # Only the class: an exception's text can carry a URL or a value.
    return type(exc).__name__


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _mapping(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            return {}
    return dict(value) if isinstance(value, Mapping) else {}


def _provenance(value: Any) -> dict[str, Any] | None:
    provenance = _mapping(value)
    return scrub_for_record(provenance) if provenance else None


def agent_part(**values: Any) -> dict[str, Any]:
    """The ``agent`` part with every key present (unknown is ``None``)."""
    return {key: values.get(key) for key in _AGENT_KEYS}


def agent_row_part(
    agent_row: Mapping[str, Any] | None,
    *,
    agent_id: Any,
    pod_uid: Any = None,
    process_generation: Any = None,
    image: Any = None,
    harness_image: Any = None,
    ownership_confirmed: bool | None = None,
) -> dict[str, Any]:
    """The ``agent`` part of a pinned start, from the agents row read for it.

    ``build_sha`` and ``product_provenance`` were written to the row by the
    registration that minted the process generation the start was delivered
    to, so they belong to the process that accepted it.
    """
    row = agent_row or {}
    metadata = _mapping(row.get("metadata"))
    return agent_part(
        agent_id=str(agent_id) if agent_id else None,
        pod_name=_text(row.get("hostname")),
        pod_uid=_text(pod_uid) or _text(row.get("pod_uid")),
        process_generation=_text(process_generation)
        or _text(metadata.get("dispatch_process_generation")),
        build_sha=_text(metadata.get("build_sha")),
        image=_text(image) or _text(row.get("image")),
        product_provenance=_provenance(metadata.get("product_provenance")),
        harness_image=_text(harness_image),
        reported_by=REPORTED_BY_AGENTS_ROW,
        ownership_confirmed=ownership_confirmed,
    )


def claim_agent_part(
    identity: ExecutorIdentity | None,
    *,
    pod_name: Any,
    pod_uid: Any,
    harness_image: Any = None,
) -> dict[str, Any]:
    """The ``agent`` part of a stateless claim: what the executor sent."""
    sent = (identity.identity if identity is not None else None) or None
    return agent_part(
        agent_id=None,
        pod_name=_text(pod_name),
        pod_uid=_text(pod_uid),
        process_generation=None,
        build_sha=_text((sent or {}).get("build_sha")),
        image=_text((sent or {}).get("image")),
        product_provenance=_provenance((sent or {}).get("product_provenance")),
        harness_image=_text(harness_image),
        reported_by=REPORTED_BY_CLAIM_REQUEST if sent else REPORTED_BY_NONE,
        ownership_confirmed=None,
    )


def images_part(*observation_sets: Any) -> list[dict[str, Any]]:
    """``ImageObservation.to_dict()`` of every observation, in order."""
    images: list[dict[str, Any]] = []
    for observations in observation_sets:
        for observation in observations or ():
            images.append(observation.to_dict())
    return images


def vm_disk_image(vm: Mapping[str, Any] | None, errors: list[dict[str, str]]) -> list:
    """The VM root disk, when its creation receipt names a prepared image.

    The prepared path pins ``baseImage`` as ``repo@sha256:...``
    (``vm_creation_issuance.prepared_source_metadata``); the registry and
    golden paths keep a tag only, so their digest is not recorded.
    """
    if not isinstance(vm, Mapping):
        return []
    preparation = vm.get("preparation")
    base_image = (
        preparation.get("baseImage") if isinstance(preparation, Mapping) else None
    )
    if not _text(base_image):
        errors.append(
            {"part": PART_VM_DISK_DIGEST, "reason": REASON_VM_DISK_NOT_RECORDED}
        )
        return []
    return [
        image_observation(
            role=ROLE_VM_DISK,
            container=None,
            requested_image=base_image,
            image_id=base_image,
            node_name=None,
            source=SOURCE_RESOLVED,
        ).to_dict()
    ]


def workspace_part(
    *,
    backend: Any,
    provisioner: Any = None,
    attestation: Any = None,
    vm: Mapping[str, Any] | None = None,
    workspace_generation: Any = None,
    runtime_incarnation: Any = None,
    host_key_fingerprint: Any = None,
    pvc_uid: Any = None,
    pinned_delivery_id: Any = None,
) -> dict[str, Any]:
    """The ``workspace`` part: identities already in hand, nothing secret.

    ``attestation`` (``WorkspaceRuntimeAttestation``) wins over the context:
    it is what the start read from Kubernetes. A Kubernetes sandbox's
    generation is its PVC UID and its runtime incarnation its Pod UID; a
    VM's are its provision generation and launcher Pod UID.
    """
    vm_part: dict[str, Any] | None = None
    if attestation is not None:
        workspace_generation = attestation.workspace_generation
        runtime_incarnation = attestation.runtime_incarnation
        host_key_fingerprint = attestation.ssh_host_key_fingerprint
        if getattr(attestation, "vm_uid", None) or backend == "vm":
            vm_part = {
                "provision_generation": attestation.workspace_generation,
                "vm_uid": attestation.vm_uid,
                "vmi_uid": attestation.vmi_uid,
                "launcher_pod_uid": attestation.launcher_pod_uid
                or attestation.runtime_incarnation,
                "rootdisk_pvc_uid": attestation.rootdisk_pvc_uid,
            }
        elif pvc_uid is None:
            pvc_uid = attestation.workspace_generation
    if vm_part is None and backend == "vm" and isinstance(vm, Mapping):
        vm_part = {
            "provision_generation": _text(vm.get("provision_generation")),
            "vm_uid": _text(vm.get("vm_uid")),
            "vmi_uid": _text(vm.get("vmi_uid")),
            "launcher_pod_uid": _text(vm.get("active_pod_uid")),
            "rootdisk_pvc_uid": _text(vm.get("rootdisk_pvc_uid")),
        }
        host_key_fingerprint = host_key_fingerprint or _text(
            vm.get("ssh_host_key_fingerprint")
        )
    part = {
        "backend": _text(backend),
        "provisioner": _text(provisioner),
        "workspace_generation": _text(workspace_generation),
        "pvc_uid": _text(pvc_uid),
        "pod_uid": _text(runtime_incarnation) if vm_part is None else None,
        "host_key_fingerprint": _text(host_key_fingerprint),
        "vm": vm_part,
    }
    if pinned_delivery_id:
        part["pinned_delivery_id"] = str(pinned_delivery_id)
    return part


def network_part(network: Any) -> dict[str, Any]:
    """``{tier, public_internet}`` as delivered."""
    network = network if isinstance(network, Mapping) else {}
    return {
        "tier": network.get("tier"),
        "public_internet": network.get("public_internet"),
    }


def execution_columns(execution: Any) -> tuple[Any, int | None, str | None]:
    """``(execution_id, execution_generation, execution_revision)``."""
    if not isinstance(execution, Mapping):
        return None, None, None
    generation = execution.get("generation")
    if isinstance(generation, bool) or not isinstance(generation, int):
        try:
            generation = int(generation) if generation is not None else None
        except (TypeError, ValueError):
            generation = None
    revision = execution.get("revision")
    return (
        execution.get("id"),
        generation if generation and generation > 0 else None,
        revision if isinstance(revision, str) else None,
    )


def _agent_config(facts: StartFacts) -> Mapping[str, Any] | None:
    """The agent-shaped section of what was delivered (model slots live there)."""
    delivered = facts.delivered_config
    if not isinstance(delivered, Mapping):
        return None
    if facts.delivery_path == "flat":
        return delivered
    agent = delivered.get("agent")
    return agent if isinstance(agent, Mapping) else None


def model_slot_names(facts: StartFacts) -> list[tuple[str, str]]:
    """``(slot, model)`` for every model slot the start delivered."""
    from orchestrator.services.model_availability import model_slots, slot_model
    from shared.runtime.live.live_block import engine_models, live_entries

    config = _agent_config(facts)
    if config is None:
        return []
    pairs = []
    for slot in model_slots(dict(config)):
        model = slot_model(slot)
        if model:
            pairs.append((slot.label, model))
    # What a live job's voice is made of: no slot the dispatch writes a key
    # into, but a model the job uses.
    for name, live in live_entries(config):
        for model in engine_models(live):
            pairs.append((f"subagents.roster.{name}.live.engine", model))
    return pairs


_MODEL_ROUTES_SQL = """
SELECT m.model_id, m.id AS model_row_id, m.updated_at AS model_updated_at,
       e.id AS endpoint_id, e.updated_at AS endpoint_updated_at
FROM models m
LEFT JOIN llm_endpoints e
  ON m.provider_kind = 'endpoint'
 AND m.provider_ref = e.id::text
 AND e.user_id IS NULL
WHERE m.model_id = ANY($1::text[])
"""


async def _read(db: Any, query: str, *args: Any, one: bool = False) -> Any:
    """One bounded read on its own connection (``fetchrow`` when ``one``)."""

    async def run() -> Any:
        async with db.acquire() as conn:
            if one:
                return await conn.fetchrow(query, *args)
            return await conn.fetch(query, *args)

    return await asyncio.wait_for(run(), READ_TIMEOUT_S)


async def model_routes_part(
    db: Any, facts: StartFacts, errors: list[dict[str, str]]
) -> list[dict[str, Any]]:
    """One entry per routed model slot, with the catalog and endpoint rows'
    ids and ``updated_at`` (neither table keeps history), in one read."""
    pairs = model_slot_names(facts)
    if not pairs:
        return []
    rows: dict[str, Mapping[str, Any]] = {}
    try:
        fetched = await _read(
            db, _MODEL_ROUTES_SQL, sorted({model for _slot, model in pairs})
        )
        rows = {str(row["model_id"]): row for row in fetched or ()}
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        errors.append(
            {"part": "model_routes", "reason": f"catalog read failed ({_kind(exc)})"}
        )
    routes = []
    for slot, model in pairs:
        row = rows.get(model) or {}
        routes.append(
            {
                "slot": slot,
                "model": model,
                "model_row_id": row.get("model_row_id"),
                "model_updated_at": row.get("model_updated_at"),
                "endpoint_id": row.get("endpoint_id"),
                "endpoint_updated_at": row.get("endpoint_updated_at"),
            }
        )
    return routes


def delivered_part(facts: StartFacts, errors: list[dict[str, str]]) -> dict[str, Any]:
    """``delivered_changes`` of the stored and the delivered configuration.

    A ``re_resolved`` start has no stored side: what it delivered is the
    record's only copy of the blob, so the whole blob is kept (scrubbed).
    """
    if facts.delivery_path is None:
        errors.append({"part": "delivered", "reason": "not captured at this start"})
        return {}
    try:
        stored = facts.stored_config
        if (
            facts.delivery_path == "snapshot"
            and stored is None
            and isinstance(facts.execution, Mapping)
            and "resolved" in facts.execution
        ):
            # A session hands over the snapshot row it delivered; its blob
            # is read out of the row only now, after the attach.
            from orchestrator.services.manifest_execution_snapshot import (
                AUXILIARY_SOURCE_KEY,
                srw_snapshot_config,
            )

            stored = srw_snapshot_config(dict(facts.execution))[0]
            # For the server only, so its absence is not a change.
            stored = {
                **stored,
                "agent": {
                    key: value
                    for key, value in stored["agent"].items()
                    if key != AUXILIARY_SOURCE_KEY
                },
            }
        if facts.delivery_path == "snapshot" and not isinstance(stored, Mapping):
            raise ValueError("no stored snapshot blob")
        return delivered_changes(
            stored if isinstance(stored, Mapping) else {},
            facts.delivered_config if facts.delivered_config is not None else {},
        )
    except Exception as exc:
        errors.append({"part": "delivered", "reason": f"diff failed ({_kind(exc)})"})
        return {}


def connectors_part(
    facts: StartFacts, errors: list[dict[str, str]]
) -> list[dict[str, Any]]:
    """The finished connector facts of the start."""
    if facts.connector_rows is None:
        errors.append({"part": "connectors", "reason": "not captured at this start"})
        return []
    try:
        return finish_connector_facts(
            facts.connector_rows,
            payload=facts.connector_payload
            if isinstance(facts.connector_payload, Sequence)
            else None,
            delivery=facts.lease_delivery,
        )
    except Exception as exc:
        errors.append(
            {"part": "connectors", "reason": f"finishing failed ({_kind(exc)})"}
        )
        return []


def connectors_hash(connectors: Sequence[Any]) -> str:
    """SHA-256 of a connector list (non-secret facts only), as a row stores
    it: a list hashed before it is written and the same list read back from
    a row hash alike."""
    text = json.dumps(
        json_value(list(connectors)),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def orchestrator_part(errors: list[dict[str, str]]) -> dict[str, Any]:
    try:
        from orchestrator.services.orchestrator_identity import (
            current_orchestrator_identity,
        )

        return current_orchestrator_identity()
    except Exception as exc:
        errors.append(
            {"part": "orchestrator", "reason": f"identity unavailable ({_kind(exc)})"}
        )
        return {}


async def agent_image(
    db: Any,
    agent_id: Any,
    process_generation: Any,
    errors: list[dict[str, str]],
) -> str | None:
    """``agents.image`` of the exact process a start was delivered to.

    The fresh row a pinned start attests (``get_agent``) does not select
    ``image``; reading it with the process generation the agent verified
    keeps a re-registered pod's image out of this start.
    """
    try:
        row = await _read(
            db,
            "SELECT image FROM agents WHERE id = $1::uuid "
            "AND metadata->>'dispatch_process_generation' = $2",
            str(agent_id),
            str(process_generation or ""),
            one=True,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        errors.append(
            {"part": "agent.image", "reason": f"agents row read failed ({_kind(exc)})"}
        )
        return None
    if row is None:
        errors.append(
            {"part": "agent.image", "reason": "the agents row of the process is gone"}
        )
        return None
    return _text(row["image"])


async def pinned_start_identity(
    db: Any,
    *,
    job_id: Any,
    agent_id: Any,
    process_generation: Any,
    errors: list[dict[str, str]],
) -> Any:
    """The claim identity of a pinned start: the job's dispatch authority.

    ``claim_job_for_agent`` writes ``context._workspace_dispatch_authority``
    (the agent and the lease expiry of that claim) in its CAS, so it names
    exactly one claim; the dispatcher hands the delivery the row it read
    before claiming, so the marker is read here, after the confirm. When it
    no longer names this agent (a confirm that lost, or a claim that moved
    on in the meantime) the delivered process is the identity instead, and
    the record says so.
    """
    from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY

    fallback = {
        "job_id": str(job_id),
        "agent_id": str(agent_id),
        "process_generation": str(process_generation or ""),
    }
    try:
        row = await _read(
            db,
            "SELECT context->$2 AS authority FROM jobs WHERE id = $1::uuid",
            str(job_id),
            WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
            one=True,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        errors.append(
            {
                "part": "start_key",
                "reason": f"dispatch authority read failed ({_kind(exc)})",
            }
        )
        return fallback
    authority = _mapping(row["authority"]) if row is not None else {}
    if str(authority.get("agent_id") or "") != str(agent_id):
        errors.append(
            {
                "part": "start_key",
                "reason": "the job's dispatch authority no longer names this agent",
            }
        )
        return fallback
    return authority


# ---------------------------------------------------------------------------
# Writing
# ---------------------------------------------------------------------------


async def write(
    db: Any,
    *,
    lane: str,
    start_kind: str,
    job_id: Any = None,
    thread_id: Any = None,
    build: Callable[[list[dict[str, str]]], Awaitable[dict[str, Any]]],
) -> bool:
    """Build one row with ``build(errors)`` and write it; never raises.

    ``build`` returns the ``StartRecord`` fields other than the owner, lane
    and kind (``start_key`` included) and appends to ``errors`` what it could
    not capture. A failure of ``build`` itself loses the row, counted as
    ``run_record_start_write_failed`` like a failed write. Cancellation
    propagates.
    """
    errors: list[dict[str, str]] = []
    try:
        values = await build(errors)
        record = StartRecord(
            lane=lane,
            start_kind=start_kind,
            job_id=job_id,
            thread_id=thread_id,
            capture_errors=[*values.pop("capture_errors", ()), *errors],
            **values,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        note_write_failed(
            SimpleNamespace(
                job_id=job_id, thread_id=thread_id, lane=lane, start_kind=start_kind
            ),
            "build_error",
            exc,
        )
        return False
    return await record_start(db, record)


def _facts_values(facts: StartFacts, errors: list[dict[str, str]]) -> dict[str, Any]:
    execution_id, generation, revision = execution_columns(facts.execution)
    if facts.execution is None and facts.delivery_path == "snapshot":
        errors.append({"part": "execution", "reason": "snapshot row not captured"})
    return {
        "execution_id": execution_id,
        "execution_generation": generation,
        "execution_revision": revision,
        "delivery_path": facts.delivery_path,
        "network": network_part(facts.network),
        "delivered": delivered_part(facts, errors),
        "connectors": connectors_part(facts, errors),
        "capture_errors": list(facts.capture_errors),
    }


async def record_pinned_job_start(
    db: Any,
    *,
    job: Mapping[str, Any],
    start_kind: str,
    target: Any,
    facts: StartFacts | None,
    ownership_confirmed: bool,
    workspace_authority: Any = None,
    workspace_backend: Any = None,
    workspace_provisioner: Any = None,
    pinned_delivery_id: Any = None,
) -> bool:
    """The row of a pinned job's ``start`` or ``resume``, after its confirm.

    ``target`` is the ``PinnedJobMutationTarget`` the start was delivered to
    (fresh agents row, the recipient the agent verified, its Pod's images).
    ``start_key`` is the job's dispatch authority of this claim
    (:func:`pinned_start_identity`).
    """
    facts = facts if facts is not None else StartFacts()

    async def build(errors: list[dict[str, str]]) -> dict[str, Any]:
        context = _mapping(job.get("context"))
        recipient = target.recipient
        image = await agent_image(
            db,
            recipient.expected_agent_id,
            recipient.expected_process_generation,
            errors,
        )
        attestation = getattr(workspace_authority, "attestation", None)
        vm = _mapping(context.get("vm")) if workspace_backend == "vm" else None
        images = images_part(
            getattr(target, "image_observations", ()),
            getattr(attestation, "image_observations", ()),
        )
        if not getattr(target, "image_observations", ()):
            errors.append(
                {
                    "part": "images.agent",
                    "reason": "the agent pod was not read (no pod UID)",
                }
            )
        if workspace_backend == "vm":
            images.extend(vm_disk_image(vm, errors))
            errors.append(
                {
                    "part": "images.workspace",
                    "reason": "a VM workspace's launcher pod is not read at a pinned start",
                }
            )
        elif workspace_backend == "sandbox" and attestation is None:
            errors.append(
                {
                    "part": "images.workspace",
                    "reason": "the workspace pod is not read for this provisioner",
                }
            )
        values = _facts_values(facts, errors)
        values.update(
            start_key=start_key(
                await pinned_start_identity(
                    db,
                    job_id=job.get("id"),
                    agent_id=recipient.expected_agent_id,
                    process_generation=recipient.expected_process_generation,
                    errors=errors,
                )
            ),
            agent=agent_row_part(
                target.agent,
                agent_id=recipient.expected_agent_id,
                pod_uid=recipient.expected_pod_uid,
                process_generation=recipient.expected_process_generation,
                image=image,
                harness_image=job.get("harness_image"),
                ownership_confirmed=ownership_confirmed,
            ),
            images=images,
            orchestrator=orchestrator_part(errors),
            workspace=workspace_part(
                backend=workspace_backend,
                provisioner=workspace_provisioner,
                attestation=attestation,
                vm=vm,
                pinned_delivery_id=pinned_delivery_id,
            ),
            model_routes=await model_routes_part(db, facts, errors),
        )
        return values

    return await write(
        db, lane="pinned", start_kind=start_kind, job_id=job.get("id"), build=build
    )


async def record_stateless_batch_start(
    db: Any,
    *,
    job: Mapping[str, Any],
    lease_token: Any,
    pod_name: Any,
    pod_uid: Any,
    identity: ExecutorIdentity | None,
    executor_images: Sequence[Any],
    workspace_attestation: Any,
    workspace_backend: Any,
    facts: StartFacts | None,
) -> bool:
    """The row of one stateless worker batch, after its authorization commits."""
    facts = facts if facts is not None else StartFacts()

    async def build(errors: list[dict[str, str]]) -> dict[str, Any]:
        context = _mapping(job.get("context"))
        vm = _mapping(context.get("vm")) if workspace_backend == "vm" else None
        if identity is None or identity.identity is None:
            errors.append(
                {
                    "part": "agent",
                    "reason": (identity.error if identity else None)
                    or "the executor sent no build identity",
                }
            )
        images = images_part(
            executor_images,
            getattr(workspace_attestation, "image_observations", ()),
        )
        if not executor_images:
            errors.append(
                {
                    "part": "images.agent",
                    "reason": "the executor pod read returned none",
                }
            )
        if workspace_backend == "vm":
            images.extend(vm_disk_image(vm, errors))
        values = _facts_values(facts, errors)
        values.update(
            start_key=start_key(str(lease_token)),
            agent=claim_agent_part(
                identity,
                pod_name=pod_name,
                pod_uid=pod_uid,
                harness_image=job.get("harness_image"),
            ),
            images=images,
            orchestrator=orchestrator_part(errors),
            workspace=workspace_part(
                backend=workspace_backend,
                provisioner="k8s" if workspace_backend == "sandbox" else None,
                attestation=workspace_attestation,
                vm=vm,
            ),
            model_routes=await model_routes_part(db, facts, errors),
        )
        return values

    return await write(
        db, lane="stateless", start_kind="batch", job_id=job.get("id"), build=build
    )


def thread_vm(thread: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
    """A session's VM context (``metadata.vm``), when it has one."""
    vm = _mapping((thread or {}).get("metadata")).get("vm")
    return vm if isinstance(vm, Mapping) else None


def _session_workspace(
    payload: Mapping[str, Any] | None, backend: Any, vm: Mapping[str, Any] | None
) -> dict:
    payload = payload or {}
    return workspace_part(
        backend=backend,
        provisioner=payload.get("workspace_provisioner"),
        vm=vm,
        workspace_generation=payload.get("workspace_generation"),
        runtime_incarnation=payload.get("workspace_runtime_incarnation"),
        host_key_fingerprint=payload.get("workspace_ssh_host_key_fingerprint"),
    )


def _session_workspace_images(
    backend: Any, vm: Mapping[str, Any] | None, errors: list[dict[str, str]]
) -> list[dict[str, Any]]:
    """What a session start knows of its workspace's images: a VM's prepared
    disk; its workspace pod is not read on any session path."""
    if backend not in ("sandbox", "vm"):
        return []
    errors.append(
        {
            "part": "images.workspace",
            "reason": "the workspace pod is not read at a session start",
        }
    )
    return vm_disk_image(vm, errors) if backend == "vm" else []


async def record_pinned_session_attach(
    db: Any,
    *,
    thread_id: Any,
    attach_token: Any,
    target: Any,
    payload: Mapping[str, Any] | None,
    workspace_backend: Any,
    facts: StartFacts | None,
    vm: Mapping[str, Any] | None = None,
) -> bool:
    """The row of a warm-pool session attach, after the agent's 200."""
    facts = facts if facts is not None else StartFacts()

    async def build(errors: list[dict[str, str]]) -> dict[str, Any]:
        agent = getattr(target, "agent", None) or {}
        process_generation = getattr(target, "process_generation", None)
        image = await agent_image(db, agent.get("id"), process_generation, errors)
        observations = getattr(target, "image_observations", ())
        if not observations:
            errors.append(
                {
                    "part": "images.agent",
                    "reason": "the session agent pod was not read (no pod UID)",
                }
            )
        workspace_images = _session_workspace_images(workspace_backend, vm, errors)
        values = _facts_values(facts, errors)
        values.update(
            start_key=start_key(str(attach_token)),
            agent=agent_row_part(
                agent,
                agent_id=agent.get("id"),
                pod_uid=agent.get("pod_uid"),
                process_generation=process_generation,
                image=image,
            ),
            images=[*images_part(observations), *workspace_images],
            orchestrator=orchestrator_part(errors),
            workspace=_session_workspace(payload, workspace_backend, vm),
            model_routes=await model_routes_part(db, facts, errors),
        )
        return values

    return await write(
        db,
        lane="session_pinned",
        start_kind="attach",
        thread_id=thread_id,
        build=build,
    )


async def record_dedicated_session_attach(
    db: Any, *, thread_id: Any, agent_id: Any, attach_token: Any
) -> bool:
    """The row of a dedicated session pod's binding, after it commits.

    A dedicated pod registers, is bound here, and fetches its configuration
    and connectors later from its workspace poll; the first delivery there
    is recorded as a ``delivery`` row under this attach
    (:func:`record_session_delivery`). This row holds the process: its agents
    row (read now, before it can be overwritten) and the session's network.
    """

    async def build(errors: list[dict[str, str]]) -> dict[str, Any]:
        row = None
        try:
            row = await _read(
                db,
                "SELECT id, hostname, pod_uid, image, metadata FROM agents "
                "WHERE id = $1::uuid",
                str(agent_id),
                one=True,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            errors.append(
                {"part": "agent", "reason": f"agents row read failed ({_kind(exc)})"}
            )
        network: Any = None
        try:
            from orchestrator.services.manifest_execution_snapshot import (
                delivered_network,
            )

            network = await asyncio.wait_for(
                delivered_network(db, str(thread_id), "thread"), READ_TIMEOUT_S
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            errors.append(
                {"part": "network", "reason": f"network read failed ({_kind(exc)})"}
            )
        later = "delivered at the session's workspace poll (a delivery row)"
        for part in ("delivered", "model_routes", "connectors", "execution"):
            errors.append({"part": part, "reason": later})
        errors.append(
            {
                "part": "images",
                "reason": "a dedicated session pod is not read at its registration",
            }
        )
        return {
            "start_key": start_key(str(attach_token)),
            "agent": agent_row_part(
                dict(row) if row is not None else None, agent_id=agent_id
            ),
            "orchestrator": orchestrator_part(errors),
            "network": network_part(network),
        }

    return await write(
        db,
        lane="session_pinned",
        start_kind="attach",
        thread_id=thread_id,
        build=build,
    )


async def record_stateless_session_turn(
    db: Any,
    *,
    thread_id: Any,
    lease_token: Any,
    pod_name: Any,
    pod_uid: Any,
    identity: ExecutorIdentity | None,
    observe_executor: Callable[[], Awaitable[Sequence[Any]]] | None,
    attach: Mapping[str, Any] | None,
    workspace_backend: Any,
    facts: StartFacts | None,
    vm: Mapping[str, Any] | None = None,
) -> bool:
    """The row of one stateless session turn, after its claim is stamped.

    ``observe_executor`` is the one pod read of this lane: a plain read of
    the claimant's Pod for its ``imageID`` (no attestation semantics); a
    failure is a capture error.
    """
    facts = facts if facts is not None else StartFacts()

    async def build(errors: list[dict[str, str]]) -> dict[str, Any]:
        if identity is None or identity.identity is None:
            errors.append(
                {
                    "part": "agent",
                    "reason": (identity.error if identity else None)
                    or "the executor sent no build identity",
                }
            )
        executor_images: Sequence[Any] = ()
        if observe_executor is None:
            errors.append(
                {"part": "images.agent", "reason": "no executor pod reader is wired"}
            )
        else:
            try:
                executor_images = await asyncio.wait_for(
                    observe_executor(), READ_TIMEOUT_S * 2
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                errors.append(
                    {
                        "part": "images.agent",
                        "reason": f"executor pod read failed ({_kind(exc)})",
                    }
                )
        workspace_images = _session_workspace_images(workspace_backend, vm, errors)
        values = _facts_values(facts, errors)
        values.update(
            start_key=start_key(str(lease_token)),
            agent=claim_agent_part(identity, pod_name=pod_name, pod_uid=pod_uid),
            images=[*images_part(executor_images), *workspace_images],
            orchestrator=orchestrator_part(errors),
            workspace=_session_workspace(attach, workspace_backend, vm),
            model_routes=await model_routes_part(db, facts, errors),
        )
        return values

    return await write(
        db,
        lane="session_stateless",
        start_kind="turn",
        thread_id=thread_id,
        build=build,
    )


_LATEST_START_SQL = (
    "SELECT id, connectors, capture_errors FROM run_record_starts "
    "WHERE thread_id = $1::uuid ORDER BY started_at DESC, id DESC LIMIT 1"
)


def _json_list(value: Any) -> list:
    if isinstance(value, (str, bytes)):
        value = json.loads(value)
    return list(value) if isinstance(value, list) else []


async def record_session_delivery(
    db: Any,
    *,
    thread_id: Any,
    attach_token: Any,
    agent_id: Any,
    payload: Mapping[str, Any] | None,
    workspace_backend: Any,
    facts: StartFacts,
    vm: Mapping[str, Any] | None = None,
) -> bool:
    """A pinned session's workspace-poll delivery, when its connectors moved.

    The poll hands a running pinned session its configuration and connector
    list again; a live attach or detach of a connector reaches it this way,
    and a dedicated pod gets its first configuration here. A row is written
    only when the connector list differs from the session's last row, or
    that row has no list (a dedicated pod's attach row). Its key names the
    attach token, the list's hash and the row it follows, so a list that
    returns to an earlier value is recorded again, while a poll repeated
    with nothing new is not. ``False`` when nothing was written.
    """
    errors: list[dict[str, str]] = []
    connectors = connectors_part(facts, errors)
    if errors:
        # No list to compare: nothing tells this delivery from the last one.
        return False
    digest = connectors_hash(connectors)
    try:
        latest = await _read(db, _LATEST_START_SQL, str(thread_id), one=True)
        if latest is not None and not any(
            isinstance(error, Mapping) and error.get("part") == "connectors"
            for error in _json_list(latest["capture_errors"])
        ):
            if connectors_hash(_json_list(latest["connectors"])) == digest:
                return False
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        # Without the last row a delivery cannot be told from a repeat; a
        # missed delivery row is a gap, a row per poll would be noise.
        logger.warning(
            "Run record: last start of thread %s unreadable (%s)",
            thread_id,
            _kind(exc),
        )
        return False

    async def build(errors: list[dict[str, str]]) -> dict[str, Any]:
        row = None
        try:
            row = await _read(
                db,
                "SELECT id, hostname, pod_uid, image, metadata FROM agents "
                "WHERE id = $1::uuid",
                str(agent_id),
                one=True,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            errors.append(
                {"part": "agent", "reason": f"agents row read failed ({_kind(exc)})"}
            )
        errors.append(
            {"part": "images.agent", "reason": "no pod is read at a workspace poll"}
        )
        workspace_images = _session_workspace_images(workspace_backend, vm, errors)
        values = _facts_values(facts, errors)
        values.update(
            start_key=start_key(
                {
                    "attach_token": str(attach_token),
                    "connectors": digest,
                    "after": str(latest["id"]) if latest is not None else None,
                }
            ),
            connectors=connectors,
            agent=agent_row_part(
                dict(row) if row is not None else None, agent_id=agent_id
            ),
            images=workspace_images,
            orchestrator=orchestrator_part(errors),
            workspace=_session_workspace(payload, workspace_backend, vm),
            model_routes=await model_routes_part(db, facts, errors),
        )
        return values

    return await write(
        db,
        lane="session_pinned",
        start_kind="delivery",
        thread_id=thread_id,
        build=build,
    )


__all__ = [
    "ExecutorIdentity",
    "READ_TIMEOUT_S",
    "REPORTED_BY_AGENTS_ROW",
    "REPORTED_BY_CLAIM_REQUEST",
    "REPORTED_BY_NONE",
    "ROLE_VM_DISK",
    "SOURCE_RESOLVED",
    "StartFacts",
    "agent_part",
    "agent_row_part",
    "build_payload_with_facts",
    "claim_agent_part",
    "connectors_hash",
    "connectors_part",
    "delivered_part",
    "execution_columns",
    "images_part",
    "lease_facts_kwargs",
    "model_routes_part",
    "network_part",
    "note_delivery",
    "note_execution",
    "parse_executor_identity",
    "record_dedicated_session_attach",
    "record_pinned_job_start",
    "record_pinned_session_attach",
    "record_session_delivery",
    "record_stateless_batch_start",
    "record_stateless_session_turn",
    "thread_vm",
    "vm_disk_image",
    "workspace_part",
    "write",
]
