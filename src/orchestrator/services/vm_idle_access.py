"""Connection-owned VM access leases on the existing idle lifecycle ledger.

The caller authenticates the user before calling ``acquire``.  This store
serializes a fresh Ready admission with idle nomination and owner retirement;
status reads cannot create or extend authority.  A live channel must renew its
own lease ID, while a disconnected channel closes only that ID.
"""

from __future__ import annotations

import json
import asyncio
from collections.abc import Mapping
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID, uuid4


def _uuid(value: Any) -> UUID | None:
    try:
        return UUID(str(value))
    except (TypeError, ValueError, AttributeError):
        return None


def _object(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            return {}
    return value if isinstance(value, dict) else {}


def _identity(row: Mapping[str, Any]) -> tuple[UUID, UUID] | None:
    context = _object(row["context"] if row["owner_kind"] == "job" else row["metadata"])
    vm = _object(context.get("vm"))
    generation = _uuid(vm.get("provision_generation"))
    vm_uid = _uuid(vm.get("vm_uid"))
    if (
        vm.get("status") != "ready"
        or vm.get("identity_authenticated") is not True
        or _uuid(vm.get("identity_provision_generation")) != generation
        or generation is None
        or vm_uid is None
        or _uuid(vm.get("vmi_uid")) is None
        or _uuid(vm.get("active_pod_uid")) is None
        or _uuid(vm.get("rootdisk_pvc_uid")) is None
        or vm.get("_suspend_remote_io_closed") is not None
        or vm.get("retirement_cleanup_pending") is True
        or (
            row["owner_kind"] == "job"
            and any(
                key in context
                for key in (
                    "_completion_control_claim",
                    "_stateless_delete_pending",
                    "_stateless_cancel_cleanup_pending",
                )
            )
        )
    ):
        return None
    return generation, vm_uid


class VMIdleAccessLost(RuntimeError):
    """The exact in-flight IDE writer lost its bounded operation claim."""


class VMIdleAccessStore:
    """A per-connection lease, never a user-wide or presence lease."""

    def __init__(self, db: Any) -> None:
        self.db = db

    @staticmethod
    async def close_owner_access_on_conn(
        conn: Any, *, owner_kind: str, owner_id: UUID
    ) -> int:
        """Close every connection to the VM of an owner that a person ends.

        The caller holds the owner's locks and ends it in this transaction: the
        next renew of each connection is refused, and that closes it. While an
        operation of the IDE has not run out, nothing is closed and the caller
        refuses: an editor holds one as long as it is connected, and could still
        write into the VM.
        """
        closed = await conn.fetch(
            "UPDATE vm_idle_access_leases SET closed_at=clock_timestamp() "
            "WHERE owner_kind=$1 AND owner_id=$2 AND closed_at IS NULL "
            "AND NOT EXISTS(SELECT 1 FROM vm_idle_access_leases w "
            "WHERE w.owner_kind=$1 AND w.owner_id=$2 AND w.closed_at IS NULL "
            "AND w.expires_at>clock_timestamp() "
            "AND w.claimed_by LIKE '%:operation:%') RETURNING id",
            owner_kind,
            owner_id,
        )
        return len(closed)

    @staticmethod
    async def close_expired_job_access_on_conn(conn: Any, job_id: UUID) -> bool:
        """Close the access whose lease has run out, whoever left it.

        For the last audit of a Job, which asks for itself whether its VMs are gone.
        A VM that was made before its creations were recorded has no proof, and its
        lease must not hold the row for good. The caller owns the queue and Job locks
        and the transaction. False changes no row; any later Delete failure rolls
        closures back with the terminal audit.
        """
        job = await conn.fetchrow(
            "SELECT status,execution_lane,"
            "COALESCE(context,'{}'::jsonb) @> "
            "'{\"_stateless_delete_pending\": true}'::jsonb AS delete_pending "
            "FROM jobs WHERE id=$1",
            job_id,
        )
        queue = await conn.fetchrow(
            "SELECT unit_kind,state FROM run_queue WHERE unit_id=$1", job_id
        )
        owner = await conn.fetchrow(
            "SELECT live_job_id,deleted_at FROM vm_job_creation_owners WHERE job_id=$1",
            job_id,
        )
        if (
            job is None
            or job["status"] not in {"completed", "cancelled", "failed"}
            or job["execution_lane"] not in {"pinned", "stateless"}
            or (
                job["execution_lane"] == "stateless"
                and (
                    job["delete_pending"] is not True
                    or queue is None
                    or queue["unit_kind"] != "worker_batch"
                    or queue["state"] != "done"
                )
            )
            or owner is None
            or owner["live_job_id"] != job_id
            or owner["deleted_at"] is not None
        ):
            return False

        rows = await conn.fetch(
            "SELECT id,owner_kind,owner_id,kind,claimed_by,provision_generation,"
            "vm_uid,expires_at,closed_at FROM vm_idle_access_leases "
            "WHERE owner_kind='job' AND owner_id=$1 ORDER BY id FOR UPDATE",
            job_id,
        )
        cutoff = await conn.fetchval("SELECT clock_timestamp()")
        eligible = []
        for row in rows:
            if row["closed_at"] is not None:
                continue
            if row["expires_at"] > cutoff:
                return False
            eligible.append(row)

        updated = []
        for row in eligible:
            closed = await conn.fetchval(
                "UPDATE vm_idle_access_leases SET closed_at=$7 "
                "WHERE id=$1 AND owner_kind='job' AND owner_id=$2 "
                "AND claimed_by=$3 AND provision_generation=$4 "
                "AND vm_uid=$5 AND expires_at=$6 AND expires_at<=$7 "
                "AND closed_at IS NULL RETURNING id",
                row["id"],
                job_id,
                row["claimed_by"],
                row["provision_generation"],
                row["vm_uid"],
                row["expires_at"],
                cutoff,
            )
            updated.append(closed)
        if updated != [row["id"] for row in eligible]:
            raise RuntimeError("VM Job access retirement lost its locked rows")
        return True

    @asynccontextmanager
    async def ide_operation(
        self,
        tab_lease_id: str,
        *,
        owner_kind: str,
        owner_id: str,
        user_id: str,
        heartbeat_seconds: float = 30,
    ):
        """Hold an independent durable writer/WS row until transport drains."""
        lease = await self.begin_ide_operation(
            tab_lease_id,
            owner_kind=owner_kind,
            owner_id=owner_id,
            user_id=user_id,
        )
        if lease is None:
            raise VMIdleAccessLost("ide_operation_unavailable")
        active = asyncio.current_task()
        lost = asyncio.Event()

        async def heartbeat() -> None:
            while True:
                await asyncio.sleep(heartbeat_seconds)
                try:
                    valid = await self.renew(
                        str(lease["id"]),
                        owner_kind=owner_kind,
                        owner_id=owner_id,
                        kind="ide",
                        claimant=lease["claimed_by"],
                    )
                except Exception:
                    valid = False
                if not valid:
                    lost.set()
                    if active is not None:
                        active.cancel()
                    return
                try:
                    valid = await self.renew_tab_for_operation(
                        tab_lease_id,
                        operation_id=str(lease["id"]),
                        operation_claimant=lease["claimed_by"],
                        tab_claimant=lease["_tab_claimed_by"],
                        owner_kind=owner_kind,
                        owner_id=owner_id,
                    )
                except Exception:
                    valid = False
                if not valid:
                    lost.set()
                    if active is not None:
                        active.cancel()
                    return

        task = asyncio.create_task(heartbeat())
        try:
            yield lease
        except asyncio.CancelledError:
            if lost.is_set():
                raise VMIdleAccessLost("ide_operation_expired") from None
            raise
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await self.close(
                str(lease["id"]),
                owner_kind=owner_kind,
                owner_id=owner_id,
                kind="ide",
                claimant=lease["claimed_by"],
            )

    async def request(
        self,
        *,
        owner_kind: str,
        owner_id: str,
        kind: str,
        user_id: str,
        connection_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Admit a fresh authenticated connection, joining an open wake.

        Every call gets a new claimant.  In particular, an old expired tab
        cannot revive itself by repeating an access POST.
        """
        if _uuid(user_id) is None:
            return None
        claimant = f"{user_id}:{connection_id or uuid4()}"
        if connection_id is not None:
            # A signed gateway request is repeatable for one connection, but
            # replay must neither mint a second lease nor renew an old one.
            owner = self._arguments(owner_kind, owner_id, kind, claimant)
            if owner is None:
                return None
            async with self.db.acquire() as conn, conn.transaction():
                if await self._locked_owner(conn, owner_kind, owner) is None:
                    return None
                existing = await conn.fetchrow(
                    "SELECT * FROM vm_idle_access_leases WHERE owner_kind=$1 "
                    "AND owner_id=$2 AND kind=$3 AND claimed_by=$4 "
                    "ORDER BY acquired_at DESC,id DESC LIMIT 1 FOR UPDATE",
                    owner_kind,
                    owner,
                    kind,
                    claimant,
                )
                if existing is not None:
                    return (
                        dict(existing)
                        if (
                            existing["closed_at"] is None
                            and existing["expires_at"]
                            > await conn.fetchval("SELECT clock_timestamp()")
                        )
                        else None
                    )
        ready = await self.acquire(
            owner_kind=owner_kind, owner_id=owner_id, kind=kind, claimant=claimant
        )
        if ready is not None:
            return ready
        from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore

        idle = VMIdleLifecycleStore(self.db)
        if owner_kind == "job":
            wake = await idle.request_wake(
                owner_id,
                execution_requested=False,
                access_kind=kind,
                access_claimant=claimant,
            )
        elif owner_kind == "thread":
            wake = await idle.request_thread_wake(
                owner_id,
                execution_requested=False,
                access_kind=kind,
                access_claimant=claimant,
            )
        else:
            return None
        if wake is None:
            return None
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM vm_idle_access_leases WHERE owner_kind=$1 "
                "AND owner_id=$2 AND kind=$3 AND claimed_by=$4 AND wake_id=$5 "
                "AND closed_at IS NULL AND expires_at>clock_timestamp() "
                "ORDER BY acquired_at DESC,id DESC LIMIT 1",
                owner_kind,
                _uuid(owner_id),
                kind,
                claimant,
                wake["wake_id"],
            )
            return dict(row) if row else None

    @staticmethod
    def _arguments(
        owner_kind: str, owner_id: str, kind: str, claimant: str
    ) -> UUID | None:
        if (
            owner_kind not in {"job", "thread"}
            or kind not in {"ssh", "sftp", "ide"}
            or not isinstance(claimant, str)
            or not 1 <= len(claimant) <= 256
        ):
            return None
        return _uuid(owner_id)

    @staticmethod
    async def _locked_owner(
        conn: Any, owner_kind: str, owner_id: UUID
    ) -> dict[str, Any] | None:
        if owner_kind == "job":
            # The idle lifecycle uses queue -> Job -> operation everywhere.
            await conn.fetchrow(
                "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE",
                owner_id,
            )
            row = await conn.fetchrow(
                "SELECT status,execution_lane,context FROM jobs WHERE id=$1 FOR UPDATE",
                owner_id,
            )
            if (
                row is None
                or row["execution_lane"] not in {"stateless", "pinned"}
                or row["status"]
                in {
                    "completed",
                    "failed",
                    "cancelled",
                }
            ):
                return None
        else:
            row = await conn.fetchrow(
                "SELECT status,execution_lane,metadata,runtime_retirement_token "
                "FROM threads WHERE id=$1 FOR UPDATE",
                owner_id,
            )
            if (
                row is None
                or row["execution_lane"] != "pinned"
                or row["status"]
                not in {
                    "active",
                    "awaiting_user",
                    "suspended",
                    "created",
                }
                or row["runtime_retirement_token"] is not None
            ):
                return None
        return {**dict(row), "owner_kind": owner_kind}

    @staticmethod
    async def _ready_identity(
        conn: Any, owner_kind: str, owner_id: UUID, row: Mapping[str, Any]
    ) -> tuple[UUID, UUID, UUID | None] | None:
        identity = _identity(row)
        if identity is None:
            return None
        # An open release/wake owns this runtime.  request_wake inserts its
        # pending hold in that same transaction; never make an unrelated Ready
        # lease from a stale context while the operation is open.
        operation = await conn.fetchrow(
            "SELECT id FROM vm_idle_operations WHERE owner_kind=$1 AND owner_id=$2 "
            "AND closed_at IS NULL FOR UPDATE",
            owner_kind,
            owner_id,
        )
        if operation is not None:
            return None
        if await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
            "WHERE owner_kind=$1 AND owner_id=$2 AND completed_at IS NULL)",
            owner_kind,
            owner_id,
        ):
            return None
        prior = await conn.fetchrow(
            "SELECT id,phase,wake_id,wake_request_id,wake_generation,"
            "wake_ready_at,pvc_uid,closed_at "
            "FROM vm_idle_operations WHERE owner_kind=$1 AND owner_id=$2 "
            "ORDER BY admitted_at DESC,id DESC LIMIT 1 FOR UPDATE",
            owner_kind,
            owner_id,
        )
        if prior is None:
            return identity[0], identity[1], None
        context = _object(row["context"] if owner_kind == "job" else row["metadata"])
        vm = _object(context.get("vm"))
        if prior["closed_at"] is not None and (
            owner_kind == "thread"
            and await VMIdleAccessStore._retained_thread_ready(
                conn, owner_id, identity, vm
            )
            or owner_kind == "job"
            and await VMIdleAccessStore._retained_job_ready(
                conn, owner_id, identity, context, vm
            )
        ):
            # Ordinary retained Resume has its own immutable creation source.
            # A closed earlier idle wake is history, not the current runtime's
            # access authority. Never attach its wake ID to this new lease.
            return identity[0], identity[1], None
        if (
            prior["phase"] != "ready"
            or prior["wake_ready_at"] is None
            or prior["wake_generation"] != identity[0]
            or _uuid(vm.get("rootdisk_pvc_uid")) != prior["pvc_uid"]
        ):
            return None
        if vm.get("idle_wake_operation_id") != str(prior["id"]):
            # Job finish_wake removes its temporary actuator marker in the
            # same transaction that closes Ready. Access then follows the
            # immutable completed wake and its exact successful creation,
            # rather than demanding a marker the producer deliberately cleared.
            # A conflicting marker, open wake or unrelated receipt still holds.
            if (
                owner_kind != "job"
                or vm.get("idle_wake_operation_id") is not None
                or prior["closed_at"] is None
                or prior["wake_request_id"] is None
            ):
                return None
            if not await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_creation_retries "
                "WHERE owner_kind='job' AND job_id=$1 AND request_id=$2 "
                "AND provision_generation=$3 AND state='succeeded' "
                "AND observed_vm_uid=$4 AND observed_pvc_uid=$5)",
                owner_id,
                prior["wake_request_id"],
                identity[0],
                identity[1],
                prior["pvc_uid"],
            ):
                return None
        return identity[0], identity[1], prior["wake_id"]

    @staticmethod
    async def _retained_thread_ready(conn, owner_id, identity, vm) -> bool:
        resume, request, pvc, vmi, launcher = (
            _uuid(vm.get(name))
            for name in (
                "retained_resume_id",
                "creation_request_id",
                "rootdisk_pvc_uid",
                "vmi_uid",
                "active_pod_uid",
            )
        )
        if None in (resume, request, pvc, vmi, launcher):
            return False
        return bool(
            await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM threads t "
                "JOIN vm_thread_retained_resumes op ON op.thread_id=t.id "
                "JOIN vm_creation_retries source ON source.request_id=op.request_id "
                "AND source.thread_retained_resume_id=op.id "
                "WHERE t.id=$1 AND t.execution_lane='pinned' "
                "AND t.status IN ('created','active','awaiting_user') "
                "AND t.runtime_retirement_token IS NULL "
                "AND op.id=$2 AND source.request_id=$3 "
                "AND public.valid_vm_thread_retained_runtime(op,t) "
                "AND public.valid_vm_thread_retained_resume_source(source) "
                "AND source.thread_runtime_generation=t.runtime_generation "
                "AND source.thread_agent_id=t.agent_id "
                "AND source.thread_attach_token=t.runtime_attach_token "
                "AND source.controller_configuration->>'version'='3' "
                "AND source.state='succeeded' AND source.ready_at IS NOT NULL "
                "AND source.provision_generation=$4 AND op.provision_generation=$4 "
                "AND source.observed_vm_uid=$5 "
                "AND source.expected_pvc_uid=$6 AND source.observed_pvc_uid=$6 "
                "AND t.metadata->'vm'->>'retained_resume_id'=$2::uuid::text "
                "AND t.metadata->'vm'->>'creation_request_id'=$3::uuid::text "
                "AND t.metadata->'vm'->>'provision_generation'=$4::uuid::text "
                "AND t.metadata->'vm'->>'vm_uid'=$5::uuid::text "
                "AND t.metadata->'vm'->>'rootdisk_pvc_uid'=$6::uuid::text "
                "AND t.metadata->'vm'->>'vmi_uid'=$7::uuid::text "
                "AND t.metadata->'vm'->>'active_pod_uid'=$8::uuid::text)",
                owner_id,
                resume,
                request,
                identity[0],
                identity[1],
                pvc,
                vmi,
                launcher,
            )
        )

    @staticmethod
    async def _retained_job_ready(conn, owner_id, identity, context, vm) -> bool:
        resume = _uuid(context.get("_vm_job_retained_resume"))
        request, pvc, vmi, launcher = (
            _uuid(vm.get(name))
            for name in (
                "creation_request_id",
                "rootdisk_pvc_uid",
                "vmi_uid",
                "active_pod_uid",
            )
        )
        if None in (resume, request, pvc, vmi, launcher):
            return False
        return bool(
            await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM jobs j "
                "JOIN vm_job_retained_resumes op ON op.job_id=j.id "
                "JOIN vm_creation_retries source ON source.request_id=op.request_id "
                "AND source.job_retained_resume_id=op.id "
                "JOIN srw_execution_specs spec ON spec.work_kind='Job' AND spec.work_id=j.id "
                "AND spec.id=source.execution_id AND spec.revision=source.execution_revision "
                "AND spec.generation=source.execution_generation "
                "WHERE j.id=$1 AND op.id=$2 AND source.request_id=$3 "
                "AND spec.harness_adapter='srw/v1' "
                "AND source.owner_kind='job' AND source.job_id=j.id "
                "AND source.controller_configuration->>'version'='3' "
                "AND source.state='succeeded' AND source.ready_at IS NOT NULL "
                "AND source.provision_generation=$4 AND op.provision_generation=$4 "
                "AND source.observed_vm_uid=$5 "
                "AND source.expected_pvc_uid=$6 AND source.observed_pvc_uid=$6 "
                "AND public.vm_job_retained_creation_allowed(j.id,$6,"
                "public.uuid_generate_v5(public.uuid_ns_url(),'vm-create:'||source.request_id),"
                "public.vm_job_retained_creation_digest(source)) "
                "AND j.context->>'_vm_job_retained_resume'=$2::uuid::text "
                "AND j.context->'vm'->>'creation_request_id'=$3::uuid::text "
                "AND j.context->'vm'->>'provision_generation'=$4::uuid::text "
                "AND j.context->'vm'->>'vm_uid'=$5::uuid::text "
                "AND j.context->'vm'->>'rootdisk_pvc_uid'=$6::uuid::text "
                "AND j.context->'vm'->>'vmi_uid'=$7::uuid::text "
                "AND j.context->'vm'->>'active_pod_uid'=$8::uuid::text)",
                owner_id,
                resume,
                request,
                identity[0],
                identity[1],
                pvc,
                vmi,
                launcher,
            )
        )

    async def acquire(
        self, *, owner_kind: str, owner_id: str, kind: str, claimant: str
    ) -> dict[str, Any] | None:
        owner = self._arguments(owner_kind, owner_id, kind, claimant)
        if owner is None:
            return None
        async with self.db.acquire() as conn, conn.transaction():
            row = await self._locked_owner(conn, owner_kind, owner)
            if row is None:
                return None
            existing = await conn.fetchrow(
                "SELECT * FROM vm_idle_access_leases WHERE owner_kind=$1 "
                "AND owner_id=$2 AND kind=$3 AND claimed_by=$4 "
                "ORDER BY acquired_at DESC,id DESC LIMIT 1 FOR UPDATE",
                owner_kind,
                owner,
                kind,
                claimant,
            )
            if existing is not None:
                return (
                    dict(existing)
                    if (
                        existing["closed_at"] is None
                        and existing["expires_at"]
                        > await conn.fetchval("SELECT clock_timestamp()")
                    )
                    else None
                )
            identity = await self._ready_identity(conn, owner_kind, owner, row)
            if identity is None:
                return None
            lease = await conn.fetchrow(
                "INSERT INTO vm_idle_access_leases "
                "(owner_kind,owner_id,provision_generation,vm_uid,wake_id,kind,claimed_by,"
                "expires_at,max_expires_at) VALUES($1,$2,$3,$4,$5,$6,$7,"
                "clock_timestamp()+interval '2 minutes',"
                "clock_timestamp()+interval '1 hour') RETURNING *",
                owner_kind,
                owner,
                *identity,
                kind,
                claimant,
            )
            return dict(lease)

    async def renew_tab_for_operation(
        self,
        tab_lease_id: str,
        *,
        operation_id: str,
        operation_claimant: str,
        tab_claimant: str,
        owner_kind: str,
        owner_id: str,
    ) -> bool:
        """Keep this connected tab alive while its exact writer is alive.

        A deliberate tab close wins: the writer may finish draining, but this
        heartbeat cannot reopen or extend the closed tab. An expired open tab
        cannot be resurrected. Both rows share the admitted VM generation.
        """
        owner = self._arguments(owner_kind, owner_id, "ide", tab_claimant)
        tab_id, writer_id = _uuid(tab_lease_id), _uuid(operation_id)
        if owner is None or tab_id is None or writer_id is None:
            return False
        if not operation_claimant.startswith(
            f"{tab_claimant.split(':', 1)[0]}:operation:{tab_id}:"
        ):
            return False
        async with self.db.acquire() as conn, conn.transaction():
            row = await self._locked_owner(conn, owner_kind, owner)
            if row is None:
                return False
            identity = await self._ready_identity(conn, owner_kind, owner, row)
            if identity is None:
                return False
            writer = await conn.fetchrow(
                "SELECT id FROM vm_idle_access_leases WHERE id=$1 AND owner_kind=$2 "
                "AND owner_id=$3 AND kind='ide' AND claimed_by=$4 "
                "AND provision_generation=$5 AND vm_uid=$6 "
                "AND wake_id IS NOT DISTINCT FROM $7 AND closed_at IS NULL "
                "AND expires_at>clock_timestamp() AND max_expires_at>clock_timestamp() "
                "FOR UPDATE",
                writer_id,
                owner_kind,
                owner,
                operation_claimant,
                *identity,
            )
            if writer is None:
                return False
            tab = await conn.fetchrow(
                "SELECT closed_at,expires_at,max_expires_at FROM vm_idle_access_leases "
                "WHERE id=$1 AND owner_kind=$2 AND owner_id=$3 AND kind='ide' "
                "AND claimed_by=$4 AND provision_generation=$5 AND vm_uid=$6 "
                "AND wake_id IS NOT DISTINCT FROM $7 FOR UPDATE",
                tab_id,
                owner_kind,
                owner,
                tab_claimant,
                *identity,
            )
            if tab is None:
                return False
            if tab["closed_at"] is not None:
                return True
            updated = await conn.fetchrow(
                "UPDATE vm_idle_access_leases SET "
                "expires_at=LEAST(max_expires_at,clock_timestamp()+interval '2 minutes') "
                "WHERE id=$1 AND closed_at IS NULL "
                "AND expires_at>clock_timestamp() AND max_expires_at>clock_timestamp() "
                "RETURNING id",
                tab_id,
            )
            return updated is not None

    async def begin_ide_operation(
        self,
        tab_lease_id: str,
        *,
        owner_kind: str,
        owner_id: str,
        user_id: str,
    ) -> dict[str, Any] | None:
        """Reserve a distinct writer/WS lease before any upstream I/O.

        Closing a tab cannot close this row.  The exact owner row lock orders
        it with End/recycle and idle release; a foreground heartbeat keeps it
        alive for the duration of the request, up to the database one-hour cap.
        """
        owner = self._arguments(owner_kind, owner_id, "ide", f"{user_id}:x")
        tab_id = _uuid(tab_lease_id)
        if owner is None or tab_id is None or _uuid(user_id) is None:
            return None
        async with self.db.acquire() as conn, conn.transaction():
            row = await self._locked_owner(conn, owner_kind, owner)
            if row is None:
                return None
            identity = await self._ready_identity(conn, owner_kind, owner, row)
            if identity is None:
                return None
            tab = await conn.fetchrow(
                "SELECT claimed_by FROM vm_idle_access_leases WHERE id=$1 "
                "AND owner_kind=$2 AND owner_id=$3 AND kind='ide' "
                "AND claimed_by LIKE $4 AND closed_at IS NULL "
                "AND provision_generation=$5 AND vm_uid=$6 "
                "AND wake_id IS NOT DISTINCT FROM $7 "
                "AND expires_at>clock_timestamp() AND max_expires_at>clock_timestamp() "
                "FOR UPDATE",
                tab_id,
                owner_kind,
                owner,
                f"{user_id}:%",
                *identity,
            )
            if tab is None or ":operation:" in tab["claimed_by"]:
                return None
            claimant = f"{user_id}:operation:{tab_id}:{uuid4()}"
            lease = await conn.fetchrow(
                "INSERT INTO vm_idle_access_leases "
                "(owner_kind,owner_id,provision_generation,vm_uid,wake_id,kind,claimed_by,"
                "expires_at,max_expires_at) VALUES($1,$2,$3,$4,$5,'ide',$6,"
                "clock_timestamp()+interval '2 minutes',"
                "clock_timestamp()+interval '1 hour') RETURNING *",
                owner_kind,
                owner,
                *identity,
                claimant,
            )
            return {**dict(lease), "_tab_claimed_by": tab["claimed_by"]}

    async def inspect(
        self, lease_id: str, *, owner_kind: str, owner_id: str, kind: str, claimant: str
    ) -> dict[str, Any] | None:
        owner = self._arguments(owner_kind, owner_id, kind, claimant)
        lease_uuid = _uuid(lease_id)
        if owner is None or lease_uuid is None:
            return None
        async with self.db.acquire() as conn, conn.transaction():
            row = await self._locked_owner(conn, owner_kind, owner)
            if row is None:
                return None
            identity = await self._ready_identity(conn, owner_kind, owner, row)
            if identity is None:
                return None
            lease = await conn.fetchrow(
                "SELECT * FROM vm_idle_access_leases WHERE id=$1 AND owner_kind=$2 "
                "AND owner_id=$3 AND kind=$4 AND claimed_by=$5 AND closed_at IS NULL "
                "AND provision_generation=$6 AND vm_uid=$7 "
                "AND wake_id IS NOT DISTINCT FROM $8 "
                "AND expires_at>clock_timestamp() AND max_expires_at>clock_timestamp()",
                lease_uuid,
                owner_kind,
                owner,
                kind,
                claimant,
                *identity,
            )
            return dict(lease) if lease else None

    async def inspect_for_user(
        self, lease_id: str, *, owner_kind: str, owner_id: str, kind: str, user_id: str
    ) -> dict[str, Any] | None:
        """Read one current caller's lease; never extend it on a poll."""
        owner = self._arguments(owner_kind, owner_id, kind, f"{user_id}:x")
        lease_uuid = _uuid(lease_id)
        if owner is None or lease_uuid is None or _uuid(user_id) is None:
            return None
        async with self.db.acquire() as conn:
            claimant = await conn.fetchval(
                "SELECT claimed_by FROM vm_idle_access_leases WHERE id=$1 "
                "AND owner_kind=$2 AND owner_id=$3 AND kind=$4",
                lease_uuid,
                owner_kind,
                owner,
                kind,
            )
        if not isinstance(claimant, str) or not claimant.startswith(f"{user_id}:"):
            return None
        return await self.inspect(
            lease_id,
            owner_kind=owner_kind,
            owner_id=owner_id,
            kind=kind,
            claimant=claimant,
        )

    async def close_for_user(
        self, lease_id: str, *, owner_kind: str, owner_id: str, kind: str, user_id: str
    ) -> bool:
        owner = self._arguments(owner_kind, owner_id, kind, f"{user_id}:x")
        lease_uuid = _uuid(lease_id)
        if owner is None or lease_uuid is None or _uuid(user_id) is None:
            return False
        async with self.db.acquire() as conn:
            claimant = await conn.fetchval(
                "SELECT claimed_by FROM vm_idle_access_leases WHERE id=$1 "
                "AND owner_kind=$2 AND owner_id=$3 AND kind=$4",
                lease_uuid,
                owner_kind,
                owner,
                kind,
            )
        if (
            not isinstance(claimant, str)
            or not claimant.startswith(f"{user_id}:")
            or ":operation:" in claimant
        ):
            return False
        return await self.close(
            lease_id,
            owner_kind=owner_kind,
            owner_id=owner_id,
            kind=kind,
            claimant=claimant,
        )

    async def renew(
        self, lease_id: str, *, owner_kind: str, owner_id: str, kind: str, claimant: str
    ) -> bool:
        owner = self._arguments(owner_kind, owner_id, kind, claimant)
        lease_uuid = _uuid(lease_id)
        if owner is None or lease_uuid is None:
            return False
        async with self.db.acquire() as conn, conn.transaction():
            row = await self._locked_owner(conn, owner_kind, owner)
            if row is None:
                return False
            identity = await self._ready_identity(conn, owner_kind, owner, row)
            if identity is None:
                return False
            lease = await conn.fetchrow(
                "UPDATE vm_idle_access_leases SET "
                "expires_at=LEAST(max_expires_at,clock_timestamp()+interval '2 minutes') "
                "WHERE id=$1 AND owner_kind=$2 AND owner_id=$3 AND kind=$4 "
                "AND claimed_by=$5 AND provision_generation=$6 AND vm_uid=$7 "
                "AND wake_id IS NOT DISTINCT FROM $8 AND closed_at IS NULL "
                "AND expires_at>clock_timestamp() AND max_expires_at>clock_timestamp() "
                "RETURNING id",
                lease_uuid,
                owner_kind,
                owner,
                kind,
                claimant,
                *identity,
            )
            return lease is not None

    async def close(
        self, lease_id: str, *, owner_kind: str, owner_id: str, kind: str, claimant: str
    ) -> bool:
        owner = self._arguments(owner_kind, owner_id, kind, claimant)
        lease_uuid = _uuid(lease_id)
        if owner is None or lease_uuid is None:
            return False
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "UPDATE vm_idle_access_leases SET closed_at=clock_timestamp() "
                "WHERE id=$1 AND owner_kind=$2 AND owner_id=$3 AND kind=$4 "
                "AND claimed_by=$5 AND closed_at IS NULL RETURNING id",
                lease_uuid,
                owner_kind,
                owner,
                kind,
                claimant,
            )
            return row is not None
