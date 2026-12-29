"""What a Delete of a VM Job left behind as proof: which disk went, and whose."""

from __future__ import annotations

from orchestrator.services.vm_provisioner import VMTeardownIdentity
from orchestrator.services.vm_workspace_recovery_store import (
    vm_cleanup_request_identity,
)


async def only_its_own_disk_went(db, owner, pvc_uid):
    """Every VM that the Job ever had has a proof, and each proof names one finished
    clean-up: of this Job, signed for a VM of this Job, that took this disk."""
    made = await db.fetch(
        "SELECT request_id,provision_generation::text AS generation,"
        "observed_vm_uid::text AS vm_uid FROM vm_creation_retries "
        "WHERE canonical_request->>'job_id'=$1::uuid::text",
        owner,
    )
    proofs = await db.fetch(
        "SELECT p.request_id,a.owner_kind,a.owner_id,a.pvc_uid,a.source,"
        "a.intent_digest,a.completed_at,a.outcome "
        "FROM vm_job_creation_terminal_packets p "
        "JOIN vm_workspace_cleanup_admissions a ON a.id=p.cleanup_admission_id "
        "WHERE p.job_id=$1",
        owner,
    )
    assert made
    proven = {row["request_id"] for row in proofs}
    assert {vm["request_id"] for vm in made} == proven, (made, proofs)
    for purge in proofs:
        assert purge["owner_kind"] == "job" and purge["owner_id"] == owner
        assert str(purge["pvc_uid"]) == str(pvc_uid)
        assert purge["outcome"] == "completed" and purge["completed_at"] is not None
        signed = {
            vm_cleanup_request_identity(
                owner_kind="job",
                owner_id=owner,
                identity=VMTeardownIdentity(
                    provision_generation=vm["generation"],
                    vm_uid=vm["vm_uid"],
                    rootdisk_pvc_uid=str(pvc_uid),
                ),
                source=purge["source"],
                purge_disk=True,
            )[3]
            for vm in made
            if vm["vm_uid"] is not None
        }
        assert purge["intent_digest"] in signed, purge
