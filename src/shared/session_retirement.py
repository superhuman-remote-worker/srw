"""Exact claimant-quiescence acknowledgement for stateless session End.

Public End advances the queue token immediately, but the losing executor may
still have synchronous SFTP work admitted in another thread.  It may
acknowledge quiescence only after the turn has unwound and its remote backend
has been retired locally.  This helper writes that acknowledgement under the
same ``threads -> run_queue`` lock order as session admission.
"""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, AsyncIterator
from uuid import UUID

from shared.workspace_disk import volume_uid_from_backing


CLAIM_RETIREMENT_KEY = "_stateless_claim_retirement"
WORKSPACE_RETIREMENT_PENDING_KEY = "_stateless_workspace_retirement_pending"
WORKSPACE_RETIREMENT_SETTLED_KEY = "_stateless_workspace_retirement_settled"
CLAIM_LOSS_LEDGER_KEY = "_stateless_claim_losses"
CLAIM_LOSS_HOLD_KEY = "_stateless_claim_loss_hold"
# Bounded, diagnostic-only trail of how claimant-loss debt was settled
# (Kubernetes exact-terminal proof or an operator attestation). Never
# authority: nothing reads it to decide anything.
CLAIM_LOSS_RECEIPTS_KEY = "_stateless_claim_loss_receipts"
CLAIM_LOSS_RECEIPT_LIMIT = 8
ACTIVE_CLAIM_KEY = "_stateless_active_claim"
RESIDENT_RETIREMENT_ACK_KEY = "_stateless_resident_retirement_ack"
SHELL_RETIREMENT_ACK_KEY = "_stateless_shell_retirement_ack"
STATELESS_STOP_KEYS = frozenset(
    {
        WORKSPACE_RETIREMENT_PENDING_KEY,
        CLAIM_RETIREMENT_KEY,
        CLAIM_LOSS_LEDGER_KEY,
        CLAIM_LOSS_HOLD_KEY,
    }
)


@dataclass(frozen=True, slots=True)
class ClaimantAuthority:
    """Immutable Kubernetes identity for one credential-bearing claimant."""

    pod: str
    pod_uid: str
    eviction_requested: bool = False


def _json_object(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError) as exc:
            raise RuntimeError("stateless metadata root is malformed") from exc
        if isinstance(parsed, dict):
            return dict(parsed)
    raise RuntimeError("stateless metadata root is malformed")


def stateless_stop_markers(metadata: Any) -> frozenset[str]:
    """Return every present orchestrator stop marker; malformed root refuses."""

    root = _json_object(metadata)
    return frozenset(key for key in STATELESS_STOP_KEYS if key in root)


def _exact_bool(value: Any, *, label: str) -> bool:
    if type(value) is not bool:
        raise RuntimeError(f"{label} is malformed")
    return value


def _exact_nonnegative_int(value: Any, *, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise RuntimeError(f"{label} is malformed")
    return value


def _optional_authority_text(value: Any, *, label: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise RuntimeError(f"{label} is malformed")
    return value


def initial_creation_retirement_authority(value: Any) -> dict[str, Any]:
    """Parse the exact unpublished initial creation; never a process-stop proof."""

    fields = {
        "generation",
        "reservation_id",
        "reservation_generation",
        "claim_token",
        "runtime_incarnation",
        "pvc_uid",
        "service_uid",
        "seed_configmap_uid",
        "namespace",
    }
    if not isinstance(value, dict) or set(value) != fields:
        raise RuntimeError("initial creation retirement authority is malformed")
    result = dict(value)
    for field in (
        "generation",
        "reservation_id",
        "runtime_incarnation",
        "pvc_uid",
        "service_uid",
        "seed_configmap_uid",
    ):
        raw = result[field]
        if raw is None and field in {"pvc_uid", "service_uid", "seed_configmap_uid"}:
            continue
        try:
            if not isinstance(raw, str) or str(UUID(raw)) != raw:
                raise ValueError()
        except (ValueError, TypeError, AttributeError) as exc:
            raise RuntimeError(
                "initial creation retirement identity is malformed"
            ) from exc
    for field in ("reservation_generation", "claim_token"):
        if _exact_nonnegative_int(result[field], label=field) <= 0:
            raise RuntimeError("initial creation retirement claim is malformed")
    if not isinstance(result["namespace"], str) or not result["namespace"].strip():
        raise RuntimeError("initial creation retirement namespace is malformed")
    return result


def unpublished_creation_retirement_authority(value: Any) -> dict[str, Any]:
    """Parse one creation the cluster refused before any Pod existed.

    It names only the aborted reservation: there is no runtime UID, so no
    shell, resident or process ever needs a stop proof. A Resumed Session's
    refused create also names, under ``retained``, the earlier creation whose
    PVC soft End kept and the binding that still points at it. A woken
    Session's refused restore names instead, under ``restored``, the released
    Pod it replaces, that Pod's settled suspension and the clear the wake
    wrote for it; its files wait in the snapshot.
    """

    fields = {"generation", "reservation_id", "reservation_generation", "namespace"}
    if (
        not isinstance(value, dict)
        or set(value) - {"retained", "restored"} != fields
        or {"retained", "restored"} <= set(value)
    ):
        raise RuntimeError("unpublished creation retirement authority is malformed")
    result = dict(value)
    identities = [(result, ("generation", "reservation_id"))]
    if "restored" in result:
        restored = result["restored"]
        restored_fields = ("replaces_uid", "suspension_intent_id", "clear_intent_id")
        if not isinstance(restored, dict) or set(restored) != set(restored_fields):
            raise RuntimeError("unpublished creation retirement authority is malformed")
        result["restored"] = dict(restored)
        identities.append((result["restored"], restored_fields))
    if "retained" in result:
        retained = result["retained"]
        retained_fields = (
            "predecessor_reservation_id",
            "predecessor_cleanup_id",
            "pvc_uid",
            "binding_generation",
        )
        if not isinstance(retained, dict) or set(retained) != set(retained_fields):
            raise RuntimeError(
                "unpublished creation retained storage authority is malformed"
            )
        result["retained"] = dict(retained)
        identities.append((result["retained"], retained_fields))
    for source, names in identities:
        for field in names:
            raw = source[field]
            try:
                if not isinstance(raw, str) or str(UUID(raw)) != raw:
                    raise ValueError()
            except (ValueError, TypeError, AttributeError) as exc:
                raise RuntimeError(
                    "unpublished creation retirement identity is malformed"
                ) from exc
    if (
        _exact_nonnegative_int(
            result["reservation_generation"], label="reservation_generation"
        )
        <= 0
    ):
        raise RuntimeError("unpublished creation retirement claim is malformed")
    if not isinstance(result["namespace"], str) or not result["namespace"].strip():
        raise RuntimeError("unpublished creation retirement namespace is malformed")
    return result


def retained_startup_attention_retirement_authority(value: Any) -> dict[str, Any]:
    """Parse the End of one retained G2; this never grants Ready authority.

    G2 is a start that is not Ready. Its clocks say how far it got: without
    ``startup_attention_at`` it was still open, without ``scheduled_at`` its
    Pod had no node.
    """

    fields = {
        "version",
        "generation",
        "reservation_id",
        "reservation_generation",
        "claim_token",
        "runtime_incarnation",
        "pvc_uid",
        "service_uid",
        "seed_configmap_uid",
        "namespace",
        "predecessor_reservation_id",
        "predecessor_generation",
        "predecessor_binding_generation",
        "predecessor_runtime_incarnation",
        "predecessor_cleanup_id",
        "scheduled_at",
        "startup_attention_at",
    }
    if not isinstance(value, dict) or set(value) != fields:
        raise RuntimeError("retained startup attention authority is malformed")
    result = dict(value)
    if type(result["version"]) is not int or result["version"] != 1:
        raise RuntimeError("retained startup attention version is malformed")
    for field in ("reservation_generation", "claim_token"):
        if _exact_nonnegative_int(result[field], label=field) <= 0:
            raise RuntimeError("retained startup attention claim is malformed")
    for field in (
        "generation",
        "reservation_id",
        "runtime_incarnation",
        "pvc_uid",
        "service_uid",
        "seed_configmap_uid",
        "predecessor_reservation_id",
        "predecessor_generation",
        "predecessor_binding_generation",
        "predecessor_runtime_incarnation",
        "predecessor_cleanup_id",
    ):
        raw = result[field]
        if raw is None and field == "seed_configmap_uid":
            continue
        try:
            if not isinstance(raw, str) or str(UUID(raw)) != raw:
                raise ValueError()
        except (TypeError, ValueError, AttributeError) as exc:
            raise RuntimeError(
                "retained startup attention identity is malformed"
            ) from exc
    if not isinstance(result["namespace"], str) or not result["namespace"].strip():
        raise RuntimeError("retained startup attention namespace is malformed")
    if result["scheduled_at"] is None and result["startup_attention_at"] is not None:
        raise RuntimeError("retained startup attention clock is malformed")
    for field in ("scheduled_at", "startup_attention_at"):
        raw = result[field]
        if raw is None:
            continue
        try:
            at = datetime.fromisoformat(raw)
            if at.tzinfo is None or at.utcoffset() is None:
                raise ValueError()
        except (TypeError, ValueError, AttributeError) as exc:
            raise RuntimeError("retained startup attention clock is malformed") from exc
    return result


def _retirement_ack_matches(
    root: dict[str, Any],
    marker: dict[str, Any],
    *,
    ack_key: str,
    retired_by_key: str,
) -> bool:
    """Validate one exact remote/runtime retirement acknowledgement.

    Protocol acknowledgements bind all SSH authority fields.  An observed
    exact-runtime terminal state has no live SSH endpoint to attest, but it
    still binds the immutable runtime UID and terminal queue token.  Merely
    setting a boolean flag can therefore never authorize workspace teardown.
    """

    retired_by = marker.get(retired_by_key)
    ack = root.get(ack_key)
    if retired_by not in {"protocol", "workspace_runtime_terminal"}:
        return False
    if not isinstance(ack, dict):
        return False
    try:
        ack_token = _exact_nonnegative_int(
            ack.get("terminal_token"), label=f"{ack_key} terminal token"
        )
    except RuntimeError:
        return False
    if ack_token != marker["terminal_token"]:
        return False
    if ack.get("runtime_incarnation") != marker.get("runtime_incarnation"):
        return False
    if ack.get("kind") != retired_by:
        return False
    if retired_by == "protocol":
        return (
            ack.get("workspace_generation") == marker.get("workspace_generation")
            and ack.get("endpoint_generation") == marker.get("endpoint_generation")
            and ack.get("host_key_fingerprint") == marker.get("host_key_fingerprint")
        )
    return True


def stateless_retirement_authority(
    metadata: Any,
    *,
    require_pending: bool = True,
) -> dict[str, Any] | None:
    """Parse and validate one pending terminal-retirement authority.

    Every orchestrator-owned boolean is an exact JSON boolean.  PostgreSQL's
    text-to-boolean cast accepts strings such as ``"yes"`` and ``"1"``;
    accepting those here would let malformed metadata skip claimant, resident,
    or shell retirement.  Callers must never use truthiness for these fields.
    """

    root = _json_object(metadata)
    pending_present = WORKSPACE_RETIREMENT_PENDING_KEY in root
    retirement_present = CLAIM_RETIREMENT_KEY in root
    if not pending_present:
        if retirement_present:
            raise RuntimeError(
                "stateless retirement authority exists without its marker"
            )
        if require_pending:
            return None
        return None
    if root[WORKSPACE_RETIREMENT_PENDING_KEY] is not True:
        raise RuntimeError("stateless retirement marker is malformed")
    marker = root.get(CLAIM_RETIREMENT_KEY)
    if not isinstance(marker, dict):
        raise RuntimeError("stateless retirement authority is malformed")
    marker = dict(marker)
    marker["terminal_token"] = _exact_nonnegative_int(
        marker.get("terminal_token"), label="terminal retirement token"
    )
    for field in (
        "claimant_quiesced",
        "shell_retirement_required",
        "resident_cleanup_required",
        "residents_retired",
        "remote_retired",
        "permanent",
    ):
        marker[field] = _exact_bool(
            marker.get(field), label=f"terminal retirement {field}"
        )
    marker["workspace_absence_proven"] = _exact_bool(
        marker.get("workspace_absence_proven", False),
        label="terminal retirement workspace_absence_proven",
    )
    for field in (
        "workspace_generation",
        "runtime_incarnation",
        "host_key_fingerprint",
        "endpoint_generation",
    ):
        marker[field] = _optional_authority_text(
            marker.get(field), label=f"terminal retirement {field}"
        )
    if marker["workspace_absence_proven"]:
        raise RuntimeError("terminal workspace absence proof is unsupported")
    if "initial_creation" in marker:
        initial = initial_creation_retirement_authority(marker["initial_creation"])
        if (
            initial["runtime_incarnation"] != marker["runtime_incarnation"]
            or marker["terminal_token"] <= 0
            or not marker["claimant_quiesced"]
            or not marker["shell_retirement_required"]
            or not marker["resident_cleanup_required"]
            or any(
                marker[field] is not None
                for field in (
                    "workspace_generation",
                    "endpoint_generation",
                    "host_key_fingerprint",
                )
            )
        ):
            raise RuntimeError(
                "initial creation retirement disagrees with terminal authority"
            )
    if "retained_startup_attention" in marker:
        retained = retained_startup_attention_retirement_authority(
            marker["retained_startup_attention"]
        )
        if (
            "initial_creation" in marker
            or retained["runtime_incarnation"] != marker["runtime_incarnation"]
            or marker["terminal_token"] <= 0
            or not marker["claimant_quiesced"]
            or not marker["shell_retirement_required"]
            or not marker["resident_cleanup_required"]
            or marker["endpoint_generation"] is not None
        ):
            raise RuntimeError(
                "retained startup attention disagrees with terminal authority"
            )
    if "unpublished_creation" in marker:
        unpublished = unpublished_creation_retirement_authority(
            marker["unpublished_creation"]
        )
        retained = unpublished.get("retained")
        # A woken Session's refused restore keeps the binding of the Pod it
        # replaces; the database checks that binding against ``restored``.
        restored = "restored" in unpublished
        # No Pod was ever accepted, so there is no shell or resident to retire.
        # A Resumed Session keeps the binding of the storage it resumed from.
        if (
            "initial_creation" in marker
            or "retained_startup_attention" in marker
            or marker["runtime_incarnation"] is not None
            or marker["terminal_token"] <= 0
            or not marker["claimant_quiesced"]
            or marker["shell_retirement_required"]
            or marker["resident_cleanup_required"]
            or (
                not restored
                and (
                    marker["workspace_generation"] is not None
                    if retained is None
                    else marker["workspace_generation"]
                    != retained["binding_generation"]
                )
            )
            or (
                retained is None
                and not restored
                and any(
                    marker[field] is not None
                    for field in ("endpoint_generation", "host_key_fingerprint")
                )
            )
        ):
            raise RuntimeError("unpublished creation disagrees with terminal authority")

    # Compatibility for acknowledgements written by the first S2 build: its
    # nested jsonb_set used create_if_missing=false, so PostgreSQL could commit
    # the exact ACK plus retired=true while silently omitting the new
    # ``*_retired_by`` field.  Only infer an *absent* field from the ACK's
    # explicit kind. An explicit null/malformed field remains fail-closed, and
    # the normalized copy below still takes the full protocol drift checks.
    for retired_key, retired_by_key, ack_key in (
        ("residents_retired", "residents_retired_by", RESIDENT_RETIREMENT_ACK_KEY),
        ("remote_retired", "remote_retired_by", SHELL_RETIREMENT_ACK_KEY),
    ):
        if marker[retired_key] and retired_by_key not in marker:
            ack = root.get(ack_key)
            if isinstance(ack, dict) and ack.get("kind") in {
                "protocol",
                "workspace_runtime_terminal",
            }:
                marker[retired_by_key] = ack["kind"]

    losses = unresolved_claim_losses(root)
    if marker["claimant_quiesced"] is not (not losses):
        raise RuntimeError(
            "terminal claimant proof disagrees with unresolved claimant losses"
        )
    if not marker["resident_cleanup_required"]:
        if marker["residents_retired"] is not True:
            raise RuntimeError("unneeded resident retirement is not settled")
    elif marker["residents_retired"] and not _retirement_ack_matches(
        root,
        marker,
        ack_key=RESIDENT_RETIREMENT_ACK_KEY,
        retired_by_key="residents_retired_by",
    ):
        raise RuntimeError("resident retirement acknowledgement is malformed")
    elif not marker["residents_retired"] and RESIDENT_RETIREMENT_ACK_KEY in root:
        raise RuntimeError("resident retirement acknowledgement is premature")

    if not marker["shell_retirement_required"]:
        if marker["remote_retired"] is not True:
            raise RuntimeError("unneeded shell retirement is not settled")
    elif marker["remote_retired"] and not _retirement_ack_matches(
        root,
        marker,
        ack_key=SHELL_RETIREMENT_ACK_KEY,
        retired_by_key="remote_retired_by",
    ):
        raise RuntimeError("shell retirement acknowledgement is malformed")
    elif not marker["remote_retired"] and SHELL_RETIREMENT_ACK_KEY in root:
        raise RuntimeError("shell retirement acknowledgement is premature")

    # A live SSH protocol proof is meaningful only for the exact attested
    # workspace tuple.  Refuse metadata drift after acknowledgement and before
    # snapshot/delete.
    if (
        marker.get("residents_retired_by") == "protocol"
        or marker.get("remote_retired_by") == "protocol"
    ):
        binding = root.get("_workspace_binding")
        workspace = root.get("workspace_container")
        if not isinstance(binding, dict) or not isinstance(workspace, dict):
            raise RuntimeError("terminal workspace authority is malformed")
        current_runtime = workspace.get("_runtime_incarnation")
        runtime_matches = current_runtime == marker.get("runtime_incarnation")
        runtime_is_durably_released = bool(
            current_runtime is None
            and str(workspace.get("status") or "") in {"deleted", "released"}
        )
        if (
            marker.get("endpoint_generation") != marker.get("workspace_generation")
            or binding.get("generation") != marker.get("workspace_generation")
            or workspace.get("_canvas_workspace_generation")
            != marker.get("endpoint_generation")
            or binding.get("ssh_host_key_fingerprint")
            != marker.get("host_key_fingerprint")
            or not (runtime_matches or runtime_is_durably_released)
        ):
            raise RuntimeError("terminal workspace authority changed")
    return marker


PENDING_RETIREMENT_NONE = "none"
PENDING_IDLE_RELEASE = "idle_release"
PENDING_RETIREMENT_OTHER = "other"


def is_idle_release_marker(marker: Any) -> bool:
    """The pending retirement record has an idle release's shape.

    Its disposition is ``suspended``, its terminal token an exact integer
    above zero (a release at token 0 could never be cancelled, marked or
    finished), and ``process_stage_started`` an exact boolean. Reads the
    record as stored or as parsed. :func:`classify_pending_retirement` (and
    so the SSH and IDE access module, message admission and the durable
    event delivery) and the database's own reader
    :func:`pending_idle_release_marker` decide with it; some other readers of the marker look at its disposition only.
    """
    return bool(
        isinstance(marker, dict)
        and marker.get("disposition") == "suspended"
        and type(marker.get("terminal_token")) is int
        and marker["terminal_token"] > 0
        and type(marker.get("process_stage_started")) is bool
    )


def classify_pending_retirement(metadata: Any) -> tuple[str, dict[str, Any] | None]:
    """Whether a Session's pending retirement marker is an idle release's.

    ``(PENDING_RETIREMENT_NONE, None)``: no pending marker.
    ``(PENDING_IDLE_RELEASE, marker)``: a pending idle release, with the marker
    as :func:`stateless_retirement_authority` parses it.
    ``(PENDING_RETIREMENT_OTHER, None)``: any other pending marker: End's or
    Delete's, one the parser refuses, or a metadata root that is not an object.

    The workspace's status never decides it, but the parser reads more than
    the marker: the acknowledgement records, the claim-loss ledger and, once
    a protocol acknowledgement is recorded (past the release's mark), the
    workspace's binding and record, refusing drift from the attested Pod;
    such a refusal makes the marker "other".

    The database's reader (:func:`pending_idle_release_marker`, under the
    thread's row lock) checks the shape only, not the parser, so
    it accepts a superset. That difference fails closed: where this says
    "other" and the database says "idle release", SSH answers ``ending``,
    message admission refuses, no lease is taken and nothing is cancelled,
    and the release runs to its finish.
    """
    try:
        root = _json_object(metadata)
    except RuntimeError:
        return PENDING_RETIREMENT_OTHER, None
    if (
        WORKSPACE_RETIREMENT_PENDING_KEY not in root
        and CLAIM_RETIREMENT_KEY not in root
    ):
        return PENDING_RETIREMENT_NONE, None
    try:
        marker = stateless_retirement_authority(root)
    except RuntimeError:
        return PENDING_RETIREMENT_OTHER, None
    if marker is None or not is_idle_release_marker(marker):
        return PENDING_RETIREMENT_OTHER, None
    return PENDING_IDLE_RELEASE, marker


def pending_idle_release_marker(row: Any, terminal_token: Any) -> dict[str, Any] | None:
    """The pending idle-release marker of a locked thread row at that token.

    None unless the row is a stateless thread in ``suspended`` whose pending
    retirement marker has an idle release's shape (:func:`is_idle_release_marker`,
    the check :func:`classify_pending_retirement` also makes) at that exact
    token. Decides from the marker only, never from the release's record for
    people. ``row`` carries ``status``, ``execution_lane`` and ``metadata``.

    It does not run the protocol parser that :func:`classify_pending_retirement`
    runs (its acknowledgement, claim-loss and workspace-drift checks would add
    refusals to the mark, the cancel, the wake flag and the finish that they
    do not have), so it accepts a superset of what that classifier calls an
    idle release. The difference fails closed: where the classifier says
    "other" and this says "idle release", SSH answers ``ending``, message and
    event admission refuse, no lease is taken and no connection cancels, and
    the release runs to its finish.
    """
    if row is None or type(terminal_token) is not int or terminal_token <= 0:
        return None
    if (
        str(row["execution_lane"] or "") != "stateless"
        or str(row["status"] or "") != "suspended"
    ):
        return None
    try:
        metadata = _json_object(row["metadata"])
    except RuntimeError:
        return None
    marker = metadata.get(CLAIM_RETIREMENT_KEY)
    if (
        metadata.get(WORKSPACE_RETIREMENT_PENDING_KEY) is not True
        or not is_idle_release_marker(marker)
        or marker["terminal_token"] != terminal_token
    ):
        return None
    return dict(marker)


_LOCK_IDLE_RELEASE_THREAD_SQL = (
    "SELECT status::text AS status, execution_lane, metadata "
    "FROM threads WHERE id = $1::uuid FOR UPDATE"
)


async def cancel_idle_release_on_conn(
    conn: Any, thread_id: Any, *, terminal_token: int, reason: str
) -> bool:
    """Give an idle release up before its process stage; the Session waits again.

    THE cancel statement: ``PostgresDB.cancel_stateless_thread_idle_release``
    and the durable event delivery (``shared.persistent_input_delivery``) both
    run it. It runs in the caller's transaction and takes the thread's row
    lock (a no-op for a caller that holds it).

    Before its mark the release has touched nothing of the workspace, so the
    cancel gives back exactly the state the Session would have without a
    release, whatever the workspace record says by then: it reads only the
    marker. The queue row stays ``done`` at the release's token, so input
    admission revives it as for any idle Session. False once the process
    stage has started (the point of no return), or when no such release is
    pending (End or Delete took it over).
    """
    if not isinstance(reason, str) or not reason.strip():
        raise ValueError("an idle release cancel names its reason")
    row = await conn.fetchrow(_LOCK_IDLE_RELEASE_THREAD_SQL, thread_id)
    marker = pending_idle_release_marker(row, terminal_token)
    if marker is None or marker["process_stage_started"] is not False:
        return False
    updated = await conn.fetchval(
        """
        UPDATE threads
           SET status = 'awaiting_user',
               metadata = (COALESCE(metadata, '{}'::jsonb)
                             - '_stateless_workspace_retirement_pending'
                             - '_stateless_claim_retirement'
                             - '_stateless_resident_retirement_ack'
                             - '_stateless_shell_retirement_ack'
                             - 'idle_release')
                   || jsonb_build_object(
                       'last_idle_release', jsonb_build_object(
                           'release_id',
                           metadata #> '{idle_release,release_id}',
                           'outcome', 'cancelled',
                           'reason', $2::text,
                           'finished_at', clock_timestamp(),
                           'durations_ms', '{}'::jsonb))
         WHERE id = $1::uuid
           AND execution_lane = 'stateless'
           AND status = 'suspended'
        RETURNING id
        """,
        thread_id,
        reason,
    )
    return updated is not None


async def set_idle_release_wake_on_conn(
    conn: Any, thread_id: Any, *, terminal_token: int
) -> bool:
    """Ask a release past its process stage to wake the Session at finish.

    THE wake-flag write: ``PostgresDB.set_stateless_thread_idle_release_wake``
    (message admission) and the durable event delivery both run it. It runs
    in the caller's transaction and takes the thread's row lock. The write
    repeats the marker's guards, so it never lands on a release End took
    over.
    """
    row = await conn.fetchrow(_LOCK_IDLE_RELEASE_THREAD_SQL, thread_id)
    marker = pending_idle_release_marker(row, terminal_token)
    if marker is None or marker["process_stage_started"] is not True:
        return False
    if marker.get("wake_after_release") is True:
        return True
    updated = await conn.fetchval(
        """
        UPDATE threads
           SET metadata = jsonb_set(
               metadata,
               '{_stateless_claim_retirement,wake_after_release}',
               'true'::jsonb,
               true)
         WHERE id = $1::uuid
           AND execution_lane = 'stateless'
           AND status = 'suspended'
           AND metadata #> '{_stateless_workspace_retirement_pending}'
               = 'true'::jsonb
           AND metadata #> '{_stateless_claim_retirement,terminal_token}'
               = to_jsonb($2::bigint)
           AND metadata #>> '{_stateless_claim_retirement,disposition}'
               = 'suspended'
           AND metadata #> '{_stateless_claim_retirement,process_stage_started}'
               = 'true'::jsonb
        RETURNING id
        """,
        thread_id,
        terminal_token,
    )
    return updated is not None


async def keep_input_behind_idle_release_on_conn(
    conn: Any, thread_id: Any, input_seq: int
) -> str | None:
    """Advance only the input counter of a release's fenced queue.

    THE statement that keeps an input behind an idle release past its process
    stage: message admission and the durable event delivery both run it, with
    :func:`set_idle_release_wake_on_conn`. No status write and no revive: the
    release's finish revives the queue for the kept input. The queue's state
    (``done``), or None when the Session has no fenced queue row.
    """
    return await conn.fetchval(
        """
        UPDATE run_queue
           SET input_seq = GREATEST(COALESCE(input_seq, 0), $2::bigint)
         WHERE unit_id = $1::uuid AND unit_kind = 'session_turn' AND state = 'done'
        RETURNING state
        """,
        thread_id,
        int(input_seq),
    )


def stateless_retirement_past_residents(metadata: Any) -> dict[str, Any]:
    """Return exact terminal authority whose residents are retired: the End can
    go on without a person, its shell stage included."""

    marker = stateless_retirement_authority(metadata)
    if marker is None:
        raise RuntimeError("stateless retirement authority is absent")
    if not marker["claimant_quiesced"]:
        raise RuntimeError("terminal claimant is not quiesced")
    if marker["resident_cleanup_required"] and not marker["residents_retired"]:
        raise RuntimeError("workspace residents are not retired")
    return marker


def stateless_retirement_release_authorized(metadata: Any) -> dict[str, Any]:
    """Return exact terminal authority only when external cleanup may begin."""

    marker = stateless_retirement_past_residents(metadata)
    if marker["shell_retirement_required"] and not marker["remote_retired"]:
        raise RuntimeError("workspace shell is not retired")
    return marker


def stateless_settled_retirement_authority(
    metadata: Any,
) -> dict[str, Any] | None:
    """Validate the durable no-repeat proof left by a completed soft End."""

    root = _json_object(metadata)
    if WORKSPACE_RETIREMENT_SETTLED_KEY not in root:
        return None
    if (
        WORKSPACE_RETIREMENT_PENDING_KEY in root
        or CLAIM_RETIREMENT_KEY in root
        or RESIDENT_RETIREMENT_ACK_KEY in root
        or SHELL_RETIREMENT_ACK_KEY in root
    ):
        raise RuntimeError("settled and pending retirement authority overlap")
    raw = root[WORKSPACE_RETIREMENT_SETTLED_KEY]
    if not isinstance(raw, dict):
        raise RuntimeError("settled retirement authority is malformed")
    settled = dict(raw)
    settled["terminal_token"] = _exact_nonnegative_int(
        settled.get("terminal_token"), label="settled retirement token"
    )
    settled["cleanup_complete"] = _exact_bool(
        settled.get("cleanup_complete"), label="settled cleanup proof"
    )
    settled["permanent"] = _exact_bool(
        settled.get("permanent"), label="settled permanent intent"
    )
    settled["snapshot_restore_required"] = _exact_bool(
        settled.get("snapshot_restore_required"),
        label="settled snapshot proof",
    )
    settled["workspace_absence_proven"] = _exact_bool(
        settled.get("workspace_absence_proven", False),
        label="settled workspace absence proof",
    )
    if settled["workspace_absence_proven"]:
        raise RuntimeError("settled workspace absence proof is unsupported")
    backing_id = settled.get("backing_id")
    if backing_id is not None and not isinstance(backing_id, str):
        raise RuntimeError("settled workspace backing is malformed")
    settled["runtime_incarnation"] = _optional_authority_text(
        settled.get("runtime_incarnation"),
        label="settled runtime incarnation",
    )
    if settled["cleanup_complete"] is not True:
        raise RuntimeError("settled retirement lacks cleanup proof")
    if "initial_creation" in settled:
        initial = initial_creation_retirement_authority(settled["initial_creation"])
        expected_backing = (
            f"k8s-pvc:{initial['namespace']}:{initial['pvc_uid']}"
            if initial["pvc_uid"] is not None
            else None
        )
        if (
            initial["runtime_incarnation"] != settled["runtime_incarnation"]
            or settled["terminal_token"] <= 0
            or settled["snapshot_restore_required"] is not False
            or backing_id != expected_backing
        ):
            raise RuntimeError("settled initial creation authority disagrees")
    if "retained_startup_attention" in settled:
        retained = retained_startup_attention_retirement_authority(
            settled["retained_startup_attention"]
        )
        if (
            "initial_creation" in settled
            or retained["runtime_incarnation"] != settled["runtime_incarnation"]
            or settled["terminal_token"] <= 0
            or settled["snapshot_restore_required"] is not False
            or backing_id != f"k8s-pvc:{retained['namespace']}:{retained['pvc_uid']}"
        ):
            raise RuntimeError("settled retained startup attention disagrees")
    if "unpublished_creation" in settled:
        unpublished = unpublished_creation_retirement_authority(
            settled["unpublished_creation"]
        )
        retained = unpublished.get("retained")
        restored = unpublished.get("restored")
        # A refused restore's files wait in the snapshot of the Pod it
        # replaces, or on that Pod's volume; the Session keeps the binding.
        # Which claim it was, the database checks against ``restored``.
        if restored is not None:
            volume_uid = volume_uid_from_backing(backing_id)
            expected_backing = (
                f"k8s-pod:{unpublished['namespace']}:{restored['replaces_uid']}"
                if volume_uid is None
                else f"k8s-pvc:{unpublished['namespace']}:{volume_uid}"
            )
        elif retained is not None:
            expected_backing = (
                f"k8s-pvc:{unpublished['namespace']}:{retained['pvc_uid']}"
            )
        else:
            expected_backing = None
        if (
            "initial_creation" in settled
            or "retained_startup_attention" in settled
            or settled["runtime_incarnation"] is not None
            or settled["terminal_token"] <= 0
            or settled["snapshot_restore_required"] is not (restored is not None)
            or backing_id != expected_backing
        ):
            raise RuntimeError("settled unpublished creation authority disagrees")
    return settled


def _claimant_authority(value: Any, *, label: str) -> ClaimantAuthority:
    if not isinstance(value, dict):
        raise RuntimeError(f"{label} is malformed")
    pod = str(value.get("pod") or "").strip()
    pod_uid = str(value.get("pod_uid") or "").strip()
    if not pod or not pod_uid:
        raise RuntimeError(f"{label} lacks immutable pod authority")
    return ClaimantAuthority(
        pod=pod,
        pod_uid=pod_uid,
        eviction_requested=value.get("eviction_requested_at") is not None,
    )


def active_claim_authority(metadata: Any) -> tuple[int, ClaimantAuthority] | None:
    """Return the credential-bound active claimant, if one was published."""

    root = _json_object(metadata)
    if ACTIVE_CLAIM_KEY not in root:
        return None
    raw = root[ACTIVE_CLAIM_KEY]
    authority = _claimant_authority(raw, label="stateless active claim")
    raw_token = raw.get("lease_token")
    if isinstance(raw_token, bool) or not isinstance(raw_token, int):
        raise RuntimeError("stateless active claim token is malformed")
    token = raw_token
    if token <= 0:
        raise RuntimeError("stateless active claim token is malformed")
    return token, authority


def unresolved_claim_losses(metadata: Any) -> dict[int, ClaimantAuthority]:
    """Return the exact unresolved ``lease token -> pod identity`` ledger.

    Session reaping records an entry in the same transaction that advances the
    queue token. Entries are removed only after the old claimant drains its
    local backend or its exact UID is observed with all containers terminated. Treat a
    malformed entry as unresolved but un-actionable by raising: silently
    dropping corrupt retirement authority would permit workspace teardown
    while an old SFTP operation can still be in flight.
    """

    root = _json_object(metadata)
    if CLAIM_LOSS_LEDGER_KEY not in root:
        return {}
    raw = root[CLAIM_LOSS_LEDGER_KEY]
    if not isinstance(raw, dict) or not raw:
        raise RuntimeError("stateless claim-loss ledger is malformed")
    losses: dict[int, ClaimantAuthority] = {}
    for raw_token, raw_entry in raw.items():
        try:
            token = int(raw_token)
        except (TypeError, ValueError) as exc:
            raise RuntimeError("stateless claim-loss token is malformed") from exc
        if raw_token != str(token) or token in losses:
            raise RuntimeError("stateless claim-loss token is noncanonical")
        if token <= 0 or not isinstance(raw_entry, dict):
            raise RuntimeError("stateless claim-loss entry is malformed")
        if raw_entry.get("quiesced") is not False:
            raise RuntimeError("stateless claim-loss entry lacks exact authority")
        losses[token] = _claimant_authority(
            raw_entry, label="stateless claim-loss entry"
        )
    return losses


def claim_loss_hold(metadata: dict[str, Any]) -> dict[str, Any] | None:
    if CLAIM_LOSS_HOLD_KEY not in metadata:
        return None
    raw = metadata[CLAIM_LOSS_HOLD_KEY]
    if not isinstance(raw, dict):
        raise RuntimeError("stateless claim-loss hold is malformed")
    raw_token = raw.get("lease_token")
    raw_attempts = raw.get("attempts_since_completion")
    if (
        isinstance(raw_token, bool)
        or not isinstance(raw_token, int)
        or isinstance(raw_attempts, bool)
        or not isinstance(raw_attempts, int)
    ):
        raise RuntimeError("stateless claim-loss hold is malformed")
    token = raw_token
    attempts = raw_attempts
    state = str(raw.get("intended_state") or "")
    if token <= 0 or attempts < 0 or state not in {"queued", "parked", "done"}:
        raise RuntimeError("stateless claim-loss hold is malformed")
    reason = raw.get("park_reason")
    if reason is not None and (not isinstance(reason, str) or not reason.strip()):
        raise RuntimeError("stateless claim-loss hold is malformed")
    return dict(raw)


@asynccontextmanager
async def _connection(source: Any) -> AsyncIterator[Any]:
    acquire = getattr(source, "acquire", None)
    if acquire is None:
        yield source
        return
    async with acquire() as conn:
        yield conn


async def acknowledge_session_claim_quiesced(
    db: Any,
    *,
    thread_id: UUID | str,
    previous_lease_token: int,
    leased_by: str,
    pod_uid: str,
    quiesced_by: str = "claimant",
    expected_terminal_token: int | None = None,
    receipt: dict[str, Any] | None = None,
) -> bool:
    """ACK one terminally fenced claimant after all local I/O has drained.

    A reaper records the loss before publishing its token bump, so this ACK is
    also the ordinary post-reap settlement path (not only public End).  The
    unresolved-only ledger keeps every stolen generation until an exact
    claimant/pod proof removes it; a later End cannot mistake queued/parked for
    local-I/O quiescence.

    ``receipt`` (optional evidence fields) is appended, in the same metadata
    write that removes the debt, to the bounded ``CLAIM_LOSS_RECEIPTS_KEY``
    trail, so the proof that settled a hold is durable before anything that
    depended on it (the executor Pod's retention finalizer) is released.
    """

    tid = thread_id if isinstance(thread_id, UUID) else UUID(str(thread_id))
    token = int(previous_lease_token)
    owner = str(leased_by).strip()
    owner_uid = str(pod_uid).strip()
    if token <= 0 or not owner or not owner_uid:
        return False
    async with _connection(db) as conn:
        async with conn.transaction():
            thread = await conn.fetchrow(
                """
                SELECT status::text AS status, metadata
                FROM threads
                WHERE id = $1::uuid
                  AND execution_lane = 'stateless'
                FOR UPDATE
                """,
                tid,
            )
            if thread is None:
                return False
            metadata = _json_object(thread["metadata"])
            losses = unresolved_claim_losses(metadata)
            loss = losses.get(token)
            if loss is None or loss.pod != owner or loss.pod_uid != owner_uid:
                return False
            queue = await conn.fetchrow(
                """
                SELECT state, lease_token, attempts_since_completion,
                       input_seq, consumed_seq,
                       control_input_seq, control_consumed_seq
                FROM run_queue
                WHERE unit_id = $1::uuid AND unit_kind = 'session_turn'
                FOR UPDATE
                """,
                tid,
            )
            # The thread lock is the global first lock; taking the queue lock
            # even though its token may have advanced keeps this metadata
            # settlement serialized with End and admission.
            if queue is None:
                return False

            raw_ledger = dict(metadata.get(CLAIM_LOSS_LEDGER_KEY) or {})
            raw_ledger.pop(str(token), None)
            retirement = metadata.get(CLAIM_RETIREMENT_KEY)
            retirement_pending = (
                isinstance(retirement, dict)
                and "_stateless_workspace_retirement_pending" in metadata
                and metadata.get("_stateless_workspace_retirement_pending") is True
            )
            if "_stateless_workspace_retirement_pending" in metadata and not (
                retirement_pending
            ):
                raise RuntimeError("stateless retirement marker is malformed")
            if expected_terminal_token is not None:
                parsed_retirement = stateless_retirement_authority(metadata)
                if (
                    parsed_retirement is None
                    # The thread's status is the marker's disposition: ``ended``
                    # for End, ``suspended`` for an idle release.
                    or str(thread["status"] or "")
                    != (parsed_retirement.get("disposition") or "ended")
                    or parsed_retirement["terminal_token"]
                    != int(expected_terminal_token)
                ):
                    return False
                if int(queue["lease_token"] or 0) != int(expected_terminal_token):
                    return False

            if retirement_pending:
                retirement = dict(retirement)
                all_quiesced = not raw_ledger
                retirement["claimant_quiesced"] = all_quiesced
                retirement["quiesced_by"] = quiesced_by if all_quiesced else None

            hold = claim_loss_hold(metadata)
            restore: dict[str, Any] | None = None
            if not raw_ledger and hold is not None:
                if int(hold["lease_token"]) != int(queue["lease_token"] or 0):
                    raise RuntimeError(
                        "claim-loss hold disagrees with the current queue token"
                    )
                if not retirement_pending:
                    intended_state = str(hold["intended_state"])
                    pending_human = queue["input_seq"] is not None and (
                        queue["consumed_seq"] is None
                        or int(queue["input_seq"]) > int(queue["consumed_seq"])
                    )
                    pending_control = int(queue["control_input_seq"] or 0) > int(
                        queue["control_consumed_seq"] or 0
                    )
                    if intended_state == "done" and (pending_human or pending_control):
                        intended_state = "queued"
                    restore = {**hold, "intended_state": intended_state}

            next_metadata = dict(metadata)
            if raw_ledger:
                next_metadata[CLAIM_LOSS_LEDGER_KEY] = raw_ledger
            else:
                next_metadata.pop(CLAIM_LOSS_LEDGER_KEY, None)
                next_metadata.pop(CLAIM_LOSS_HOLD_KEY, None)
            if retirement_pending:
                next_metadata[CLAIM_RETIREMENT_KEY] = retirement
            if receipt is not None:
                prior = next_metadata.get(CLAIM_LOSS_RECEIPTS_KEY)
                receipts = (
                    [item for item in prior if isinstance(item, dict)]
                    if isinstance(prior, list)
                    else []
                )
                receipts.append(
                    {
                        **receipt,
                        "lease_token": token,
                        "pod": owner,
                        "pod_uid": owner_uid,
                        "quiesced_by": quiesced_by,
                        "settled_at": datetime.now(timezone.utc).isoformat(),
                    }
                )
                next_metadata[CLAIM_LOSS_RECEIPTS_KEY] = receipts[
                    -CLAIM_LOSS_RECEIPT_LIMIT:
                ]
            updated = await conn.fetchval(
                """
                UPDATE threads
                SET metadata = $3::jsonb
                WHERE id = $1::uuid
                  AND metadata #>> ARRAY[
                      '_stateless_claim_losses', $2::text, 'pod'
                  ] = $4::text
                  AND metadata #>> ARRAY[
                      '_stateless_claim_losses', $2::text, 'pod_uid'
                  ] = $5::text
                  AND metadata #> ARRAY[
                      '_stateless_claim_losses', $2::text, 'quiesced'
                  ] = 'false'::jsonb
                RETURNING id
                """,
                tid,
                str(token),
                json.dumps(next_metadata, sort_keys=True, separators=(",", ":")),
                owner,
                owner_uid,
            )
            if updated is None:
                return False
            if restore is not None:
                # The hold's own ``claim_loss_hold`` reason goes with it: a
                # parked row gets back the reason it was parked for (a hold
                # stored before the reason was kept can only have come from
                # the steal's max-attempts park), any other state none.
                restored = await conn.fetchval(
                    """
                    UPDATE run_queue
                    SET state = $3::text,
                        attempts_since_completion = $4::integer,
                        run_after = COALESCE($5::text::timestamptz, run_after),
                        queued_at = CASE WHEN $6::text IS NULL THEN queued_at
                                         ELSE $6::text::timestamptz END,
                        park_reason = CASE WHEN $3::text = 'parked'
                                           THEN COALESCE($7::text,
                                                         'reaper_max_attempts')
                                           ELSE NULL END,
                        parked_at = CASE WHEN $3::text = 'parked'
                                         THEN parked_at ELSE NULL END
                    WHERE unit_id = $1::uuid
                      AND unit_kind = 'session_turn'
                      AND state = 'parked'
                      AND leased_by IS NULL
                      AND lease_token = $2::bigint
                    RETURNING state
                    """,
                    tid,
                    int(restore["lease_token"]),
                    str(restore["intended_state"]),
                    int(restore["attempts_since_completion"]),
                    restore.get("run_after"),
                    restore.get("queued_at"),
                    restore.get("park_reason"),
                )
                if restored is None:
                    raise RuntimeError("claim-loss settlement lost its parked hold")
            return True


async def mark_session_claim_eviction_requested(
    db: Any,
    *,
    thread_id: UUID | str,
    previous_lease_token: int,
    leased_by: str,
    pod_uid: str,
) -> bool:
    """Durably mark a graceful Pod-termination attempt before issuing it.

    Kubernetes may remove a Pod API object without proving its process stopped
    on a partitioned node.  Once an eviction was requested, a later 404 or
    same-name replacement is therefore not claimant-quiescence evidence; only
    an exact terminal-container observation or the claimant's own local ACK is.
    """

    tid = thread_id if isinstance(thread_id, UUID) else UUID(str(thread_id))
    token = int(previous_lease_token)
    owner = str(leased_by or "").strip()
    owner_uid = str(pod_uid or "").strip()
    if token <= 0 or not owner or not owner_uid:
        return False
    async with _connection(db) as conn:
        async with conn.transaction():
            thread = await conn.fetchrow(
                "SELECT metadata FROM threads WHERE id = $1::uuid "
                "AND execution_lane = 'stateless' FOR UPDATE",
                tid,
            )
            if thread is None:
                return False
            loss = unresolved_claim_losses(thread["metadata"]).get(token)
            if loss is None or loss.pod != owner or loss.pod_uid != owner_uid:
                return False
            queue = await conn.fetchrow(
                "SELECT 1 FROM run_queue WHERE unit_id = $1::uuid "
                "AND unit_kind = 'session_turn' FOR SHARE",
                tid,
            )
            if queue is None:
                return False
            if loss.eviction_requested:
                return True
            marked = await conn.fetchval(
                """
                UPDATE threads
                SET metadata = jsonb_set(
                    metadata,
                    ARRAY['_stateless_claim_losses', $2::text,
                          'eviction_requested_at'],
                    to_jsonb(now()),
                    true
                )
                WHERE id = $1::uuid
                  AND metadata #>> ARRAY[
                      '_stateless_claim_losses', $2::text, 'pod'
                  ] = $3::text
                  AND metadata #>> ARRAY[
                      '_stateless_claim_losses', $2::text, 'pod_uid'
                  ] = $4::text
                  AND NOT ((metadata #> ARRAY[
                      '_stateless_claim_losses', $2::text
                  ]) ? 'eviction_requested_at')
                RETURNING id
                """,
                tid,
                str(token),
                owner,
                owner_uid,
            )
            return marked is not None


async def update_stateless_claim_status(
    db: Any,
    *,
    thread_id: UUID | str,
    lease_token: int,
    status: str,
) -> bool:
    """Publish active/pause presence only under the exact serving lease.

    This is deliberately separate from the generic internal status route.
    Stateless thread lifecycle is orchestrator-owned; an agent may report
    presence, but it may never reopen an ended/retiring thread.
    """

    if status not in {"active", "awaiting_user"}:
        return False
    tid = thread_id if isinstance(thread_id, UUID) else UUID(str(thread_id))
    token = int(lease_token)
    if token <= 0:
        return False

    async with _connection(db) as conn:
        async with conn.transaction():
            thread = await conn.fetchrow(
                "SELECT status, execution_lane, metadata FROM threads "
                "WHERE id = $1::uuid FOR UPDATE",
                tid,
            )
            if (
                thread is None
                or str(thread["execution_lane"] or "") != "stateless"
                or str(thread["status"] or "")
                not in {"created", "active", "awaiting_user"}
            ):
                return False
            metadata = thread["metadata"]
            try:
                if stateless_stop_markers(metadata):
                    return False
            except RuntimeError:
                return False
            try:
                active = active_claim_authority(metadata)
            except RuntimeError:
                return False
            if active is None or int(active[0]) != token:
                return False
            queue = await conn.fetchrow(
                "SELECT 1 FROM run_queue WHERE unit_id = $1::uuid "
                "AND unit_kind = 'session_turn' AND state = 'leased' "
                "AND lease_token = $2::bigint FOR SHARE",
                tid,
                token,
            )
            if queue is None:
                return False
            if status == "active":
                updated = await conn.fetchval(
                    "UPDATE threads SET status = 'active', "
                    "awaiting_user_since = NULL, extend_count = 0, "
                    "last_activity = CURRENT_TIMESTAMP "
                    "WHERE id = $1::uuid AND status IN "
                    "('created', 'active', 'awaiting_user') "
                    "AND NOT (COALESCE(metadata, '{}'::jsonb) "
                    "? '_stateless_workspace_retirement_pending') "
                    "AND NOT (COALESCE(metadata, '{}'::jsonb) "
                    "? '_stateless_claim_retirement') "
                    "AND NOT (COALESCE(metadata, '{}'::jsonb) "
                    "? '_stateless_claim_losses') "
                    "AND NOT (COALESCE(metadata, '{}'::jsonb) "
                    "? '_stateless_claim_loss_hold') RETURNING id",
                    tid,
                )
            else:
                updated = await conn.fetchval(
                    "UPDATE threads SET status = 'awaiting_user', "
                    "awaiting_user_since = CASE WHEN status = 'awaiting_user' "
                    "THEN awaiting_user_since ELSE now() END, "
                    "extend_count = CASE WHEN status = 'awaiting_user' "
                    "THEN extend_count ELSE 0 END, "
                    "last_activity = CURRENT_TIMESTAMP "
                    "WHERE id = $1::uuid AND status IN "
                    "('created', 'active', 'awaiting_user') "
                    "AND NOT (COALESCE(metadata, '{}'::jsonb) "
                    "? '_stateless_workspace_retirement_pending') "
                    "AND NOT (COALESCE(metadata, '{}'::jsonb) "
                    "? '_stateless_claim_retirement') "
                    "AND NOT (COALESCE(metadata, '{}'::jsonb) "
                    "? '_stateless_claim_losses') "
                    "AND NOT (COALESCE(metadata, '{}'::jsonb) "
                    "? '_stateless_claim_loss_hold') RETURNING id",
                    tid,
                )
            return updated is not None


async def mark_stateless_claim_active(
    db: Any, *, thread_id: UUID | str, lease_token: int
) -> bool:
    """Exact-lease active transition used by stateless attach."""

    return await update_stateless_claim_status(
        db,
        thread_id=thread_id,
        lease_token=lease_token,
        status="active",
    )


__all__ = [
    "ACTIVE_CLAIM_KEY",
    "CLAIM_LOSS_HOLD_KEY",
    "CLAIM_LOSS_LEDGER_KEY",
    "CLAIM_LOSS_RECEIPTS_KEY",
    "CLAIM_LOSS_RECEIPT_LIMIT",
    "CLAIM_RETIREMENT_KEY",
    "PENDING_IDLE_RELEASE",
    "PENDING_RETIREMENT_NONE",
    "PENDING_RETIREMENT_OTHER",
    "RESIDENT_RETIREMENT_ACK_KEY",
    "SHELL_RETIREMENT_ACK_KEY",
    "STATELESS_STOP_KEYS",
    "WORKSPACE_RETIREMENT_PENDING_KEY",
    "WORKSPACE_RETIREMENT_SETTLED_KEY",
    "ClaimantAuthority",
    "active_claim_authority",
    "acknowledge_session_claim_quiesced",
    "cancel_idle_release_on_conn",
    "claim_loss_hold",
    "classify_pending_retirement",
    "is_idle_release_marker",
    "keep_input_behind_idle_release_on_conn",
    "mark_stateless_claim_active",
    "mark_session_claim_eviction_requested",
    "pending_idle_release_marker",
    "set_idle_release_wake_on_conn",
    "stateless_stop_markers",
    "stateless_retirement_authority",
    "stateless_retirement_past_residents",
    "stateless_retirement_release_authorized",
    "stateless_settled_retirement_authority",
    "unresolved_claim_losses",
    "update_stateless_claim_status",
]
