"""Owner-facing projection of persistent-thread rows (R1.B10).

A thread row carries credentials, internal lifecycle capabilities and immutable
cleanup evidence next to the fields a Cockpit renders. Every REST surface that
returns a thread row passes it through :func:`redact_thread_metadata`; replayed
history passes its stored tool calls through :func:`stamp_tool_categories`.

Both functions are pure: no database, network or application state.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any
from uuid import UUID

from orchestrator.security.access import redact_config_override
from orchestrator.security.config_redaction import strip_url_userinfo
from orchestrator.services.cloud_mount_sidecar import (
    PLAN_CONTEXT_KEY,
    PLANLESS_CONTEXT_KEY,
)
from orchestrator.services.cloud_mount_status import (
    STATUS_KEY as CLOUD_MOUNT_STATUS_KEY,
)
from orchestrator.services.container_provisioner import (
    WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY,
    WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY,
    WORKSPACE_RESTORE_REFUSALS_KEY,
    WORKSPACE_RESTORE_START_TIMEOUTS_KEY,
    WORKSPACE_RUNTIME_CREATION_KEY,
    WORKSPACE_RUNTIME_INCARNATION_KEY,
)
from orchestrator.services.job_projection import (
    public_snapshot_record,
    redact_nested_workspace_state,
    shown_error,
)
from orchestrator.services.session_workspace_view import (
    files_not_saved_view,
    projected_idle_release,
    session_container_lifecycle,
)
from orchestrator.services.session_vm_final_save import (
    VM_END_KEY,
    delete_goes_on,
    pod_files_not_saved,
    vm_files_not_saved,
)
from orchestrator.services.vm_rootdisk_use import (
    KEPT_DISK_NOT_THERE_KEY,
    ROOTDISK_FOUND_KEY,
)
from shared.hidden_credentials import hide_transport_credentials
from shared.pinned_vm_creation_retirement import REPLACED_VM_KEY
from shared.session_retirement import (
    ACTIVE_CLAIM_KEY,
    CLAIM_LOSS_HOLD_KEY,
    CLAIM_LOSS_LEDGER_KEY,
    CLAIM_LOSS_RECEIPTS_KEY,
    CLAIM_RETIREMENT_KEY,
    RESIDENT_RETIREMENT_ACK_KEY,
    SHELL_RETIREMENT_ACK_KEY,
    WORKSPACE_RETIREMENT_PENDING_KEY,
    WORKSPACE_RETIREMENT_SETTLED_KEY,
    stateless_settled_retirement_authority,
)
from shared.session_pending_memory import SESSION_PENDING_MEMORY_KEY
from shared.tool_catalog import TOOL_REGISTRY
from shared.workspace_disk import RESTORE_VOLUME_MISSING_KEY
from shared.workspace_upgrade import (
    SEED_FROM_KEY,
    VM_UPGRADE_SEED_KEY,
    VM_UPGRADE_SOURCE_KEY,
)


def redact_thread_metadata(thread: dict[str, Any]) -> dict[str, Any]:
    """Parse and strip credential fields from a thread's ``metadata`` before
    it leaves over REST.

    ``metadata`` is a JSONB column asyncpg hands back as a JSON *string*.
    This helper used to "re-serialize to the original representation", which
    meant the owner-facing thread endpoints returned metadata as a string —
    silently breaking every Cockpit consumer typed against
    ``metadata?: Record<string, unknown>`` (settings-pane config/tools
    prefill, the attached-datasource default, and the REST model/temperature
    seeding — the long-standing "model shows the config name until the
    welcome frame" oddity). The contract is now: metadata always leaves as a
    parsed OBJECT (unparseable/absent → ``{}``).
    """
    original_metadata = thread.get("metadata")
    # Read from the row as stored, before the release's records and the
    # creation records are stripped below; null for every Session without a
    # view.
    container_lifecycle = session_container_lifecycle(thread)
    raw_retirement_context = thread.get("runtime_retirement_context") or {}
    if isinstance(raw_retirement_context, str):
        try:
            raw_retirement_context = json.loads(raw_retirement_context)
        except (json.JSONDecodeError, TypeError):
            raw_retirement_context = {}
    # The token is installed before abortable turn/Officer preflight.  Only
    # the append-only authorized edge is a public `ending` state; exposing the
    # hidden preflight would make Cockpit retire control even when a non-force
    # End is about to abort as an observational no-op.
    retirement_pending = bool(
        thread.get("runtime_retirement_token") is not None
        and thread.get("runtime_retirement_authorized_at") is not None
    )
    retirement_disposition: str | None = None
    if retirement_pending and isinstance(raw_retirement_context, Mapping):
        candidate = str(raw_retirement_context.get("settle_status") or "")
        if candidate in {"ended", "suspended"}:
            retirement_disposition = candidate
    retirement_permanent = bool(
        retirement_pending and thread.get("runtime_retirement_permanent") is True
    )
    settled_permanent = False
    if (
        not retirement_pending
        and thread.get("execution_lane") == "stateless"
        and thread.get("status") == "ended"
    ):
        try:
            settled = stateless_settled_retirement_authority(original_metadata)
        except RuntimeError:
            settled = None
        settled_permanent = settled is not None and settled["permanent"] is True

    thread = redact_nested_workspace_state(
        thread,
        field="metadata",
        runtime_incarnation_key=WORKSPACE_RUNTIME_INCARNATION_KEY,
    )
    md = thread.get("metadata")
    if isinstance(md, str):
        try:
            md = json.loads(md)
        except (json.JSONDecodeError, TypeError):
            md = {}
    if not isinstance(md, dict):
        md = {}
    files_not_saved = vm_files_not_saved({**thread, "metadata": md})
    if pod_files_not_saved({**thread, "metadata": md}):
        container_lifecycle = files_not_saved_view()
    if delete_goes_on({**thread, "metadata": md}):
        # A person has deleted it while its End waited for its VM.
        retirement_pending = retirement_permanent = True
        retirement_disposition = "ended"
    thread = dict(thread)
    # The non-secret life identifier is already public on lifecycle events
    # and /connection. Expose it while starting/ended too so an owner can
    # distinguish an external Resume from a delayed pre-End status snapshot.
    try:
        thread["session_runtime_generation"] = str(
            UUID(
                str(
                    thread.get(
                        "runtime_generation", thread.get("session_runtime_generation")
                    )
                )
            )
        )
    except (ValueError, TypeError, AttributeError):
        thread["session_runtime_generation"] = None
    md = dict(md)
    if "config_override" in md:
        md["config_override"] = hide_transport_credentials(
            redact_config_override(md["config_override"])
        )
    md.pop("_workspace_binding", None)
    md.pop(VM_END_KEY, None)
    md.pop("_stateless_workspace_process_zero_observation", None)
    # The agent's pending memory set (append-only context injection WP4):
    # internal turn-to-turn state of up to 32 KiB, never an owner field.
    md.pop(SESSION_PENDING_MEMORY_KEY, None)
    workspace = md.get("workspace_container")
    # The Pod's recorded cloud mount plan names internal remotes and the
    # account they use, and the record of a Pod created without one names
    # the Pod by its UID; the owner reads cloud_mount_status instead. A
    # pending upgrade's copy source carries the old workspace binding; the
    # owner reads the projected ``workspace_upgrade`` instead. The count of refused
    # restore Pods carries the cluster's own words, and the count of restore
    # Pods given back after their start deadline names those Pods; both are
    # for people reading the database. The record of a missing volume names the
    # released Pod. A creation's record names the Pod a wake replaces, its
    # reservation and its claim; the owner reads ``container_lifecycle``. The
    # Pod's address is for the server's own connections: the agent reads it
    # from its internal workspace route, which does not use this projection.
    internal_workspace_keys = (
        PLAN_CONTEXT_KEY,
        PLANLESS_CONTEXT_KEY,
        SEED_FROM_KEY,
        WORKSPACE_RESTORE_REFUSALS_KEY,
        WORKSPACE_RESTORE_START_TIMEOUTS_KEY,
        RESTORE_VOLUME_MISSING_KEY,
        WORKSPACE_RUNTIME_CREATION_KEY,
        WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY,
        WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY,
        "pod_ip",
    )
    if isinstance(workspace, dict) and any(
        key in workspace for key in internal_workspace_keys
    ):
        md["workspace_container"] = {
            key: value
            for key, value in workspace.items()
            if key not in internal_workspace_keys
        }
    # The cloud folders' record names the Pod (its UID) or the claim its
    # states belong to, so a report of an earlier one never lands on its
    # successor's; the agent's internal routes read it from the row. The
    # owner reads the folders, their states and reasons, and what was left
    # out.
    mount_status = md.get(CLOUD_MOUNT_STATUS_KEY)
    if isinstance(mount_status, dict) and "runtime_incarnation" in mount_status:
        md[CLOUD_MOUNT_STATUS_KEY] = {
            key: value
            for key, value in mount_status.items()
            if key != "runtime_incarnation"
        }
    # C2's VM upgrade seed marker carries the same old binding in its source,
    # and so does the copy a VM upgrade's abort restores (E4). The record of
    # the VM before is only there to be put back.
    internal_vm_keys = (
        VM_UPGRADE_SEED_KEY,
        VM_UPGRADE_SOURCE_KEY,
        REPLACED_VM_KEY,
        ROOTDISK_FOUND_KEY,
        KEPT_DISK_NOT_THERE_KEY,
    )
    vm = md.get("vm")
    if isinstance(vm, dict) and any(key in vm for key in internal_vm_keys):
        md["vm"] = {
            key: value for key, value in vm.items() if key not in internal_vm_keys
        }
    # A stateless End or permanent Delete holds its marker until the exact
    # retirement settles; a retryable 503 leaves it pending until End,
    # Delete or Resume is retried.  That is `ending`, not a settled End, and
    # the retry the server accepts depends on its permanence. A pending idle
    # release is the Session's own `suspended` (asleep), not an End; the view
    # above reads the same test. Read here, before the records go below.
    if (
        not retirement_pending
        and thread.get("execution_lane") == "stateless"
        and md.get(WORKSPACE_RETIREMENT_PENDING_KEY) is True
        and projected_idle_release(thread, md) is None
    ):
        marker = md.get(CLAIM_RETIREMENT_KEY)
        retirement_pending = True
        retirement_disposition = "ended"
        retirement_permanent = bool(
            isinstance(marker, Mapping) and marker.get("permanent") is True
        )
    if not retirement_pending and settled_permanent:
        # A soft End is complete, but a subsequent permanent Delete can have
        # admitted exact disk cleanup and still own this row. Keep its card
        # closed and polling until the durable End retry deletes the owner.
        retirement_pending = True
        retirement_disposition = "ended"
        retirement_permanent = True
    # An End's and an idle release's records are for people reading the
    # database, not for the owner API: they name the Pod, its host key, its
    # storage and a refused restore's reservation. So are the executors'
    # claim records (the claimant and every lost one by Pod name and UID, the
    # hold on the queue unit, the trail of settled losses) and the IDE's
    # record; the IDE's status route says what the IDE is doing. The owner
    # reads runtime_retirement_pending, retirement_disposition,
    # retirement_permanent and container_lifecycle, all computed above.
    for internal_key in (
        WORKSPACE_RETIREMENT_PENDING_KEY,
        CLAIM_RETIREMENT_KEY,
        RESIDENT_RETIREMENT_ACK_KEY,
        SHELL_RETIREMENT_ACK_KEY,
        WORKSPACE_RETIREMENT_SETTLED_KEY,
        ACTIVE_CLAIM_KEY,
        CLAIM_LOSS_LEDGER_KEY,
        CLAIM_LOSS_HOLD_KEY,
        CLAIM_LOSS_RECEIPTS_KEY,
        "ide_session",
    ):
        md.pop(internal_key, None)
    md.pop("idle_release", None)
    md.pop("last_idle_release", None)
    # A capture's token and its start are for the capture's own writes and
    # for people reading the database.
    if "snapshot" in md:
        md["snapshot"] = public_snapshot_record(md["snapshot"])
    # A row from before managed repositories had credential-free URLs holds
    # the Git server's password in ``workspace_container.git_remote_url``.
    thread["metadata"] = strip_url_userinfo(md)
    # The page of a subagent shows why it stopped.
    if thread.get("subagent_error"):
        thread["subagent_error"] = shown_error(thread["subagent_error"])
    # These are internal capabilities or immutable physical cleanup evidence,
    # not owner API fields.  Never let a broad SELECT * list/detail response
    # leak them.  Cockpit gets only the durable, non-secret lifecycle shape.
    for internal_key in (
        "runtime_generation",
        "runtime_attach_token",
        "runtime_attach_abort_receipt",
        "runtime_authority_exposed",
        "runtime_retirement_token",
        "runtime_retirement_permanent",
        "runtime_retirement_started_at",
        "runtime_retirement_authorized_at",
        "runtime_retirement_context",
        "runtime_retirement_stage_receipt",
        "runtime_retirement_local_quiescence",
        "runtime_retirement_actuator_request",
        "runtime_retirement_external_cleanup",
    ):
        thread.pop(internal_key, None)
    thread["runtime_retirement_pending"] = retirement_pending
    thread["retirement_disposition"] = retirement_disposition
    thread["retirement_permanent"] = retirement_permanent
    thread["container_lifecycle"] = container_lifecycle
    if files_not_saved:
        thread["vm_files_not_saved"] = files_not_saved
    return thread


def stamp_tool_categories(messages: list[dict[str, Any]]) -> None:
    """Annotate replayed tool calls with their registry category, in place.

    The live SSE ``tool.started`` frame carries ``category`` (see graph.py's
    ``_get_tool_category``), but the stored ``thread_messages.tool_calls`` JSONB
    never did. Without this the cockpit's folded-chip summary buckets every
    replayed call as "other", so one turn reads
    "19× citations · 12× searches" while streaming and "38× steps" after a
    reload — same turn, same data, different answer.

    Derived at read time rather than persisted so that re-categorising a tool
    doesn't need a backfill of historical rows. Unknown tools (renamed, removed,
    or from another deployment) simply get no category and fall back to the
    cockpit's "other" bucket, which is the honest answer.
    """
    for m in messages:
        for tc in m.get("tool_calls") or []:
            category = TOOL_REGISTRY.get(tc.get("name") or "", {}).get("category")
            if category:
                tc["category"] = category


__all__ = ["redact_thread_metadata", "stamp_tool_categories"]
