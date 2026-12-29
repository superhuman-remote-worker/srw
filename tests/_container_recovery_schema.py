"""Empty query dependency for tests with deliberately partial Job schemas."""


async def create_empty_container_recovery_ledger(conn):
    """Let native recovery guards parse without inventing cleanup evidence.

    PostgreSQL resolves the ledger even when a Job has no recovery marker.
    These legacy fixtures exercise unrelated Job CAS/context contracts and
    never insert a receipt. Cleanup admission and settlement tests continue
    to use the full migration chain and its constraints/triggers.
    """
    await conn.execute(
        """
        CREATE TABLE IF NOT EXISTS managed_repository_workspace_cleanup_intents (
            id uuid PRIMARY KEY,
            owner_kind text,
            owner_id uuid,
            scope text,
            runtime_incarnation uuid,
            intent_generation bigint,
            target_disposition text,
            resource_policy text,
            reclaim_shared_resources boolean,
            result_kind text,
            settled_at timestamptz
        );
        TRUNCATE managed_repository_workspace_cleanup_intents;
        -- The resume shed's in-flight creation guard reads the receipts.
        CREATE TABLE IF NOT EXISTS managed_repository_workspace_creation_reservations (
            id uuid PRIMARY KEY,
            owner_kind text,
            owner_id uuid,
            scope text,
            operation_kind text,
            settled_at timestamptz
        );
        TRUNCATE managed_repository_workspace_creation_reservations;
        CREATE OR REPLACE FUNCTION
            public.managed_repository_workspace_cleanup_projection_is_settled(
                text, uuid, text, text, text, text
            )
        RETURNS boolean LANGUAGE sql STABLE AS $$ SELECT false $$;
        """
    )


async def create_undischarged_pinned_cancel_retention_ledger(conn):
    """Model the pending policy-4 CAS dependency in partial Job schemas.

    And the empty tables where a Resume looks for the open delete of a kept disk,
    and for an agent that still works in the VM of a cancelled Job without a charge.
    ``jobs`` needs ``parent_job_id`` for that.

    The production discharge proof lives in migration 0528. These fixtures
    exercise unrelated resume/context writes and only need its conservative
    undischarged state; full-chain tests cover actual settlement/discharge.
    """
    await conn.execute(
        """
        CREATE TABLE IF NOT EXISTS vm_job_cancel_retention_authorities (
            cleanup_admission_id uuid PRIMARY KEY,
            job_id uuid NOT NULL,
            policy_version integer NOT NULL
        );
        CREATE TABLE IF NOT EXISTS vm_workspace_cleanup_admissions (
            id uuid PRIMARY KEY,
            owner_kind text NOT NULL,
            owner_id uuid NOT NULL,
            source text NOT NULL,
            parent_admission_id uuid,
            completed_at timestamptz
        );
        CREATE TABLE IF NOT EXISTS agents (
            id uuid PRIMARY KEY, status text, current_job_id uuid
        );
        CREATE TABLE IF NOT EXISTS run_queue (
            unit_id uuid, unit_kind text, state text
        );
        CREATE TABLE IF NOT EXISTS vm_job_creation_owners (job_id uuid);
        CREATE TABLE IF NOT EXISTS vm_creation_retries (job_id uuid);
        CREATE OR REPLACE FUNCTION public.vm_job_cancel_retention_discharged(uuid)
        RETURNS boolean LANGUAGE sql STABLE AS $$ SELECT false $$;
        TRUNCATE vm_job_cancel_retention_authorities;
        """
    )
