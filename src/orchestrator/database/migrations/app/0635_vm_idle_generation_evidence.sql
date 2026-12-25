-- migration:     0635_vm_idle_generation_evidence
-- description:   The audit of a Delete knows VMs that were stopped by a sleep or
--                given back, and VMs that were never made. Until now a Job or a
--                Session that had slept could not be deleted. A charge whose VM
--                never got a machine can be closed.
-- depends-on:    0615_job_expired_ide_terminal_projection.sql
-- expected:      < 5s. Function replacement only; no row backfill.
-- locks:         Function-catalog lock only; installed row triggers remain.
-- transactional: yes
BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '30s';

-- What the orchestrator signs when it admits the clean-up of one VM
-- (vm_cleanup_request_identity): this Job, generation, VM and disk, and whether
-- the disk goes. So a clean-up of another one never matches.
CREATE OR REPLACE FUNCTION public.vm_job_cleanup_intent_digest(owner uuid, generation uuid, vm uuid, pvc uuid, source text, purge boolean) RETURNS text
    LANGUAGE sql STABLE
    AS $$
    SELECT 'sha256:' || encode(sha256(convert_to(format(
        '{"owner_id":"%s","owner_kind":"job","provision_generation":"%s","purge_disk":%s,"pvc_uid":"%s","resource":"vm_workspace","source":"%s","vm_uid":"%s"}',
        owner,generation,CASE WHEN purge THEN 'true' ELSE 'false' END,pvc,source,vm
    ),'UTF8')),'hex');
$$;

-- The clean-ups that may keep a disk. KEEPS_THAT_DELETE_ACCEPTS in
-- vm_workspace_recovery_store.py is the same list.
CREATE OR REPLACE FUNCTION public.vm_job_disk_keep_sources() RETURNS text[]
    LANGUAGE sql IMMUTABLE
    AS $$
    SELECT ARRAY['dispatcher_vm_recycle','legacy_vm_recovery_release','lifecycle_vm_reap',
        'lifecycle_vm_delete','job_terminal_vm_release','public_vm_delete'];
$$;

-- The clean-ups that may purge one.
CREATE OR REPLACE FUNCTION public.vm_job_disk_purge_sources() RETURNS text[]
    LANGUAGE sql IMMUTABLE
    AS $$
    SELECT ARRAY['job_terminal_vm_release','public_vm_delete','lifecycle_vm_delete',
        'lifecycle_vm_kept_disk','completion_workspace_teardown'];
$$;

-- How the VM of one creation stopped, or NULL when that is not proven. Its disk
-- may still be there.
CREATE OR REPLACE FUNCTION public.vm_job_creation_stop_evidence(source_request uuid) RETURNS jsonb
    LANGUAGE plpgsql STABLE
    AS $$
DECLARE r public.vm_creation_retries%ROWTYPE;
        v public.vm_resource_reservations%ROWTYPE;
        o public.vm_idle_operations%ROWTYPE;
        s public.vm_resource_cleanup_stop_receipts%ROWTYPE;
        a public.vm_workspace_cleanup_admissions%ROWTYPE;
        charges bigint;
        proof jsonb;
        disk text;
BEGIN
    SELECT * INTO r FROM public.vm_creation_retries WHERE request_id=source_request;
    IF NOT FOUND OR r.owner_kind<>'job' OR r.job_id IS NULL
       OR r.state<>'succeeded' OR r.resolved_at IS NULL
       OR r.observed_vm_uid IS NULL OR r.observed_pvc_uid IS NULL
       OR r.creation_admission_id IS NULL
       OR NOT EXISTS (SELECT 1 FROM public.managed_repository_process_zero_receipts p
           WHERE p.owner_kind='job' AND p.owner_id=r.job_id AND p.scope='vm'
             AND p.provisioner='vm'
             AND p.runtime_incarnation=r.provision_generation::text)
       OR EXISTS (SELECT 1 FROM public.vm_creation_effects e
           WHERE e.request_id=r.request_id AND e.state='issued')
       OR EXISTS (SELECT 1 FROM public.vm_resource_waiters w
           WHERE w.request_id=r.request_id AND w.state<>'released')
       OR EXISTS (SELECT 1 FROM public.vm_resource_reservations held
           WHERE held.request_id=r.request_id AND held.state<>'released') THEN
        RETURN NULL;
    END IF;
    SELECT count(*) INTO charges FROM public.vm_resource_reservations held
        WHERE held.request_id=r.request_id;
    IF charges=1 THEN
        SELECT * INTO v FROM public.vm_resource_reservations WHERE request_id=r.request_id;
        proof := v.release_evidence;
        IF proof->>'kind'='exact_compute_absent' THEN
            -- It fell asleep. guard_vm_resource_release_v2 has compared the stop.
            SELECT * INTO o FROM public.vm_idle_operations
             WHERE id::text=proof->>'operation_id' AND owner_kind='job' AND owner_id=r.job_id
               AND provision_generation=r.provision_generation
               AND vm_uid=r.observed_vm_uid AND pvc_uid=r.observed_pvc_uid
               AND closed_at IS NOT NULL AND stop_verified_at IS NOT NULL
               AND proof->>'stop_evidence_digest'='sha256:'||encode(sha256(
                   convert_to(stop_evidence::text,'UTF8')),'hex');
            IF NOT FOUND THEN RETURN NULL; END IF;
            RETURN jsonb_build_object('kind','idle_operation','operation_id',o.id,
                'vm_uid',r.observed_vm_uid,'pvc_uid',r.observed_pvc_uid,'disk','retained',
                'reservation_id',v.id,'stopped_at',o.stop_verified_at);
        ELSIF proof->>'kind'='exact_cleanup_compute_absent' THEN
            SELECT * INTO s FROM public.vm_resource_cleanup_stop_receipts
             WHERE cleanup_admission_id::text=proof->>'cleanup_admission_id'
               AND reservation_id=v.id AND request_id=r.request_id AND job_id=r.job_id
               AND provision_generation=r.provision_generation
               AND vm_uid=r.observed_vm_uid AND pvc_uid=r.observed_pvc_uid
               AND proof->>'stop_evidence_digest'='sha256:'||encode(sha256(
                   convert_to(stop_evidence::text,'UTF8')),'hex');
            IF NOT FOUND THEN RETURN NULL; END IF;
            disk := s.stop_evidence->>'pvc_disposition';
        ELSIF proof->>'kind'='exact_cleanup_unbound_absent' THEN
            disk := proof->'stop_evidence'->>'pvc_disposition';
        ELSE
            RETURN NULL;
        END IF;
        IF disk IS NULL OR disk NOT IN ('retained','purged') THEN RETURN NULL; END IF;
        SELECT * INTO a FROM public.vm_workspace_cleanup_admissions c
         WHERE c.id::text=proof->>'cleanup_admission_id'
           AND c.owner_kind='job' AND c.owner_id=r.job_id AND c.pvc_uid=r.observed_pvc_uid
           AND c.parent_admission_id IS NULL
           AND c.completed_at IS NOT NULL AND c.outcome='completed'
           AND c.source=ANY(CASE WHEN disk='purged'
               THEN public.vm_job_disk_purge_sources() ELSE public.vm_job_disk_keep_sources() END)
           AND c.intent_digest=public.vm_job_cleanup_intent_digest(r.job_id,
               r.provision_generation,r.observed_vm_uid,r.observed_pvc_uid,c.source,disk='purged');
        IF NOT FOUND THEN RETURN NULL; END IF;
        RETURN jsonb_build_object('kind',CASE WHEN proof->>'kind'='exact_cleanup_unbound_absent'
                THEN 'never_had_a_machine' ELSE 'cleanup_stop' END,
            'cleanup_admission_id',a.id,'source',a.source,
            'vm_uid',r.observed_vm_uid,'pvc_uid',r.observed_pvc_uid,'disk',disk,
            'reservation_id',v.id,'stopped_at',a.completed_at);
    END IF;
    -- Recorded while quotas were off. A missing charge proves nothing: only a
    -- sleep whose stop was verified does, or the finished clean-up that gave
    -- exactly this VM back and kept its disk.
    IF charges<>0
       OR r.controller_configuration->>'version' IS DISTINCT FROM '1'
       OR COALESCE(r.controller_configuration->'resource_admission','null'::jsonb)<>'null'::jsonb
       OR EXISTS (SELECT 1 FROM public.vm_resource_waiters w
           WHERE w.request_id=r.request_id) THEN
        RETURN NULL;
    END IF;
    SELECT * INTO o FROM public.vm_idle_operations
     WHERE owner_kind='job' AND owner_id=r.job_id
       AND provision_generation=r.provision_generation
       AND vm_uid=r.observed_vm_uid AND pvc_uid=r.observed_pvc_uid
       AND closed_at IS NOT NULL AND stop_verified_at IS NOT NULL
     ORDER BY stop_verified_at,id LIMIT 1;
    IF FOUND THEN
        RETURN jsonb_build_object('kind','idle_operation','operation_id',o.id,
            'vm_uid',r.observed_vm_uid,'pvc_uid',r.observed_pvc_uid,'disk','retained',
            'reservation_id',NULL,'stopped_at',o.stop_verified_at);
    END IF;
    SELECT * INTO a FROM public.vm_workspace_cleanup_admissions c
     WHERE c.owner_kind='job' AND c.owner_id=r.job_id AND c.pvc_uid=r.observed_pvc_uid
       AND c.parent_admission_id IS NULL
       AND c.completed_at IS NOT NULL AND c.outcome='completed'
       AND c.source=ANY(public.vm_job_disk_keep_sources())
       AND c.intent_digest=public.vm_job_cleanup_intent_digest(r.job_id,
           r.provision_generation,r.observed_vm_uid,r.observed_pvc_uid,c.source,false)
     ORDER BY c.completed_at,c.id LIMIT 1;
    IF NOT FOUND THEN RETURN NULL; END IF;
    RETURN jsonb_build_object('kind','cleanup_stop','cleanup_admission_id',a.id,'source',a.source,
        'vm_uid',r.observed_vm_uid,'pvc_uid',r.observed_pvc_uid,'disk','retained',
        'reservation_id',NULL,'stopped_at',a.completed_at);
END;
$$;

-- A creation that was given up before it made a VM.
CREATE OR REPLACE FUNCTION public.vm_job_creation_was_withdrawn(source_request uuid) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT EXISTS (SELECT 1 FROM public.vm_creation_retries r
     WHERE r.request_id=source_request AND r.owner_kind='job'
       AND r.state='settled' AND r.resolved_at IS NOT NULL
       AND (r.reason='creation_never_issued' OR (r.reason='creation_disposed'
            AND public.valid_vm_creation_disposition_evidence(r)))
       AND r.observed_vm_uid IS NULL AND r.ready_at IS NULL AND r.boot_counted IS FALSE
       AND NOT EXISTS (SELECT 1 FROM public.vm_creation_effects e
           WHERE e.request_id=r.request_id
             AND (e.state='issued' OR (e.effect_kind='vm' AND e.state<>'rejected')))
       AND NOT EXISTS (SELECT 1 FROM public.vm_resource_reservations v
           WHERE v.request_id=r.request_id AND v.state<>'released')
       AND NOT EXISTS (SELECT 1 FROM public.vm_resource_waiters w
           WHERE w.request_id=r.request_id AND w.state NOT IN ('released','cancelled')));
$$;

-- The disk that it would have used, or NULL. The VM that had this disk before it
-- is proven to have stopped.
CREATE OR REPLACE FUNCTION public.vm_job_withdrawn_creation_disk(source_request uuid) RETURNS uuid
    LANGUAGE sql STABLE
    AS $$
    SELECT r.expected_pvc_uid FROM public.vm_creation_retries r
     WHERE r.request_id=source_request AND r.expected_pvc_uid IS NOT NULL
       AND public.vm_job_creation_was_withdrawn(r.request_id)
       AND EXISTS (SELECT 1 FROM public.vm_creation_retries before
           WHERE before.owner_kind='job' AND before.job_id=r.job_id
             AND before.request_id<>r.request_id AND before.observed_pvc_uid=r.expected_pvc_uid
             AND public.vm_job_creation_stop_evidence(before.request_id) IS NOT NULL);
$$;

-- A Job ended while its VM was woken, and the wake made no VM. Its record may name
-- the VM that sleeps again: there is nothing that could still run. Without a row
-- the creation was not even asked for, and none is written for an ended Job
-- (VMCreationRetryStore compares its status).
CREATE OR REPLACE FUNCTION public.vm_job_wake_made_no_vm(requested_job uuid, requested_generation text) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT EXISTS (SELECT 1 FROM public.jobs j
        JOIN public.vm_idle_operations o ON o.owner_kind='job' AND o.owner_id=j.id
        WHERE j.id=requested_job AND j.status::text IN ('completed','failed','cancelled')
          AND o.wake_generation::text=requested_generation AND o.stop_verified_at IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM public.vm_creation_retries r
              WHERE r.provision_generation=o.wake_generation
                AND (r.owner_kind<>'job' OR r.job_id IS DISTINCT FROM j.id
                     OR r.expected_pvc_uid IS DISTINCT FROM o.pvc_uid
                     OR NOT public.vm_job_creation_was_withdrawn(r.request_id))));
$$;

-- The proof for one creation whose VM stopped before its disk went: it slept, it
-- was given back, or it was never made. The disk went afterwards, with the clean-up
-- of any VM of this Job that had it.
CREATE OR REPLACE FUNCTION public.vm_job_idle_generation_packet_evidence(source_request uuid) RETURNS jsonb
    LANGUAGE plpgsql STABLE
    AS $$
DECLARE r public.vm_creation_retries%ROWTYPE;
        purge public.vm_workspace_cleanup_admissions%ROWTYPE;
        stop jsonb;
        disk uuid;
BEGIN
    SELECT * INTO r FROM public.vm_creation_retries WHERE request_id=source_request;
    IF NOT FOUND OR r.owner_kind<>'job' OR r.job_id IS NULL
       OR EXISTS (SELECT 1 FROM public.vm_idle_operations o
           WHERE o.owner_kind='job' AND o.owner_id=r.job_id AND o.closed_at IS NULL) THEN
        RETURN NULL;
    END IF;
    IF r.state='succeeded' THEN
        stop := public.vm_job_creation_stop_evidence(r.request_id);
        disk := (stop->>'pvc_uid')::uuid;
    ELSE
        disk := public.vm_job_withdrawn_creation_disk(r.request_id);
    END IF;
    IF disk IS NULL THEN RETURN NULL; END IF;
    IF stop->>'disk'='purged' THEN
        SELECT * INTO purge FROM public.vm_workspace_cleanup_admissions
         WHERE id=(stop->>'cleanup_admission_id')::uuid;
    ELSE
        -- The first one, so that a later clean-up does not change the answer.
        SELECT c.* INTO purge FROM public.vm_workspace_cleanup_admissions c
         WHERE c.owner_kind='job' AND c.owner_id=r.job_id AND c.pvc_uid=disk
           AND c.parent_admission_id IS NULL
           AND c.completed_at IS NOT NULL AND c.outcome='completed'
           AND c.completed_at>=COALESCE((stop->>'stopped_at')::timestamptz,r.resolved_at)
           AND c.source=ANY(public.vm_job_disk_purge_sources())
           AND EXISTS (SELECT 1 FROM public.vm_creation_retries g
               WHERE g.owner_kind='job' AND g.job_id=r.job_id AND g.observed_pvc_uid=disk
                 AND c.intent_digest=public.vm_job_cleanup_intent_digest(r.job_id,
                     g.provision_generation,g.observed_vm_uid,disk,c.source,true))
         ORDER BY c.completed_at,c.id LIMIT 1;
    END IF;
    IF purge.id IS NULL THEN RETURN NULL; END IF;
    RETURN jsonb_build_object(
        'kind',CASE WHEN stop IS NULL THEN 'never_issued' ELSE 'physical_stop' END,
        'job_id',r.job_id,'request_id',r.request_id,
        'provision_generation',r.provision_generation,
        'vm_uid',r.observed_vm_uid,'pvc_uid',disk,
        'execution_id',r.execution_id,'execution_revision',r.execution_revision,
        'execution_generation',r.execution_generation,
        'execution_chain',public.vm_job_execution_chain_evidence(r.execution_id),
        'stop',stop,
        'cleanup_admission_id',purge.id,'cleanup_source',purge.source,
        'cleanup_intent_digest',purge.intent_digest,
        'effect_nonces',COALESCE((SELECT jsonb_agg(e.effect_nonce ORDER BY e.effect_nonce)
            FROM public.vm_creation_effects e WHERE e.request_id=r.request_id),'[]'::jsonb),
        'reservation_ids',COALESCE((SELECT jsonb_agg(v.id ORDER BY v.id)
            FROM public.vm_resource_reservations v WHERE v.request_id=r.request_id),'[]'::jsonb),
        'process_zero_receipt_ids',COALESCE((SELECT jsonb_agg(p.id ORDER BY p.id)
            FROM public.managed_repository_process_zero_receipts p
            WHERE p.owner_kind='job' AND p.owner_id=r.job_id
              AND p.scope='vm' AND p.provisioner='vm'
              AND p.runtime_incarnation=r.provision_generation::text),'[]'::jsonb),
        'retry_reason',r.reason,'resolved_at',r.resolved_at);
END;
$$;

-- 0339's body. The new proof is asked last, so every older answer stays.

CREATE OR REPLACE FUNCTION public.vm_job_terminal_packet_evidence(source_request uuid) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE r public.vm_creation_retries%ROWTYPE;
        t public.vm_job_retained_resume_terminals%ROWTYPE;
        d public.vm_job_retained_disk_purge_authorities%ROWTYPE;
        tail jsonb;
BEGIN
    SELECT * INTO r FROM public.vm_creation_retries WHERE request_id=source_request;
    SELECT * INTO t FROM public.vm_job_retained_resume_terminals WHERE source_request_id=source_request
        AND terminal_kind IN ('never_issued','creation_disposed');
    IF t.id IS NULL THEN
        BEGIN
            tail := public.vm_job_terminal_packet_without_retained_noeffect(source_request);
        EXCEPTION WHEN check_violation THEN
            -- Its disk was purged, and then the Job went on with another VM. That
            -- purge is no longer the end of the Job, but still that of this disk.
            tail := public.vm_job_idle_generation_packet_evidence(source_request);
            IF tail IS NULL THEN RAISE; END IF;
        END;
        RETURN COALESCE(tail,public.vm_job_idle_generation_packet_evidence(source_request));
    END IF;
    SELECT authority.* INTO d FROM public.vm_job_retained_disk_purge_authorities authority
        JOIN public.vm_workspace_cleanup_admissions c ON c.id=authority.cleanup_admission_id
        WHERE authority.job_id=r.job_id AND authority.pvc_uid=r.expected_pvc_uid
          AND authority.retained_terminal_id IS NOT NULL AND c.completed_at IS NOT NULL AND c.outcome='completed';
    IF d.cleanup_admission_id IS NULL THEN RETURN NULL; END IF;
    tail := public.vm_job_retained_purge_tail(d.cleanup_admission_id);
    IF tail IS NULL OR NOT EXISTS(SELECT 1 FROM jsonb_array_elements(tail) item WHERE item->>'terminal_id'=t.id::text) THEN RETURN NULL; END IF;
    PERFORM public.validate_vm_job_retained_disk_purge(d.cleanup_admission_id,true);
    RETURN jsonb_build_object('kind','retained_noeffect','job_id',r.job_id,'request_id',r.request_id,
        'provision_generation',r.provision_generation,'cleanup_admission_id',d.cleanup_admission_id,
        'terminal_id',t.id,'terminal_evidence',t.evidence,'chain_digest',public.vm_job_retained_disk_purge_chain_digest(d.cleanup_admission_id));
END;
$$;

-- 0433's body. A kept disk may be purged whoever kept it, and next to VMs that
-- stopped without a receipt of their own.

CREATE OR REPLACE FUNCTION public.validate_vm_job_retained_disk_purge(parent_id uuid, require_receipt boolean DEFAULT false) RETURNS boolean
    LANGUAGE plpgsql
    AS $_$
DECLARE
    d public.vm_job_retained_disk_purge_authorities%ROWTYPE;
    parent public.vm_workspace_cleanup_admissions%ROWTYPE;
    owner_row public.jobs%ROWTYPE;
    retry public.vm_creation_retries%ROWTYPE;
    old_retry public.vm_creation_retries%ROWTYPE;
    old_parent public.vm_workspace_cleanup_admissions%ROWTYPE;
    old_stop public.vm_resource_cleanup_stop_receipts%ROWTYPE;
    charge public.vm_resource_reservations%ROWTYPE;
    final_charge public.vm_resource_reservations%ROWTYPE;
    link public.vm_job_retained_disk_purge_predecessors%ROWTYPE;
    receipt public.vm_job_retained_disk_purge_receipts%ROWTYPE;
    instance public.srw_workspace_instances%ROWTYPE;
    binding jsonb;
    expected_digest text;
    expected_request uuid;
    link_count bigint := 0;
    retry_count bigint := 0;
    previous_generation bigint := 0;
    previous_execution_id uuid;
    previous_execution_revision text;
    previous_execution_generation bigint;
    scope_namespace text;
    scope_cluster_id text;
    terminal_tail jsonb;
BEGIN
    -- The public path already holds owner/PVC advisory locks. These row locks
    -- also make a direct/generic completion trigger re-read the actual current
    -- owner, parent and Released workspace rather than trusting a prior API
    -- response or a stale candidate projection.
    SELECT * INTO d FROM public.vm_job_retained_disk_purge_authorities
     WHERE cleanup_admission_id=parent_id FOR SHARE;
    SELECT * INTO owner_row FROM public.jobs WHERE id=d.job_id FOR UPDATE;
    PERFORM 1 FROM public.vm_job_creation_owners
     WHERE job_id=d.job_id FOR SHARE;
    SELECT * INTO parent FROM public.vm_workspace_cleanup_admissions
     WHERE id=parent_id FOR SHARE;
    SELECT * INTO retry FROM public.vm_creation_retries
     WHERE request_id=d.final_request_id FOR SHARE;
    SELECT * INTO final_charge FROM public.vm_resource_reservations
     WHERE request_id=d.final_request_id FOR SHARE;
    terminal_tail := public.vm_job_retained_purge_tail(parent_id);
    scope_namespace := retry.controller_configuration->>'namespace';
    scope_cluster_id := final_charge.cluster_id;
    expected_request := public.uuid_generate_v5(public.uuid_ns_url(),
        'vm-workspace-cleanup:public_vm_delete:job:'||d.job_id::text||':'||
        d.provision_generation::text||':'||d.vm_uid::text||':'||d.pvc_uid::text);
    expected_digest := 'sha256:'||encode(sha256(convert_to(format(
        '{"owner_id":"%s","owner_kind":"job","provision_generation":"%s",' ||
        '"purge_disk":true,"pvc_uid":"%s","resource":"vm_workspace",' ||
        '"source":"public_vm_delete","vm_uid":"%s"}',
        d.job_id,d.provision_generation,d.pvc_uid,d.vm_uid),'UTF8')),'hex');
    IF d.cleanup_admission_id IS NULL OR parent.id IS NULL
       OR parent.owner_kind IS DISTINCT FROM 'job'
       OR parent.owner_id IS DISTINCT FROM d.job_id
       OR parent.source IS DISTINCT FROM 'public_vm_delete'
       OR parent.parent_admission_id IS NOT NULL
       OR parent.pvc_uid IS DISTINCT FROM d.pvc_uid
       OR parent.request_id IS DISTINCT FROM expected_request
       OR d.cleanup_request_id IS DISTINCT FROM expected_request
       OR parent.intent_digest IS DISTINCT FROM expected_digest
       OR d.intent_digest IS DISTINCT FROM expected_digest
       OR (parent.completed_at IS NOT NULL AND parent.outcome IS DISTINCT FROM 'completed')
       OR owner_row.id IS NULL OR owner_row.parent_job_id IS NOT NULL
       OR owner_row.status NOT IN ('completed','failed','cancelled')
       OR NOT EXISTS (SELECT 1 FROM public.vm_job_creation_owners o
           WHERE o.job_id=d.job_id AND o.live_job_id=d.job_id AND o.deleted_at IS NULL)
       OR retry.request_id IS NULL OR retry.owner_kind IS DISTINCT FROM 'job'
       OR retry.job_id IS DISTINCT FROM d.job_id
       OR retry.provision_generation IS DISTINCT FROM d.provision_generation
       OR (retry.state IS DISTINCT FROM 'succeeded' AND NOT (retry.state='settled'
           AND EXISTS (SELECT 1 FROM public.vm_job_cancel_retention_authorities a
               WHERE a.creation_request_id=retry.request_id AND a.job_id=d.job_id
                 AND a.provision_generation=d.provision_generation
                 AND a.vm_uid=d.vm_uid AND a.pvc_uid=d.pvc_uid
                 AND public.vm_cancel_late_adopted_retained_terminal(a.cleanup_admission_id))))
       OR retry.resolved_at IS NULL
       OR retry.observed_vm_uid IS DISTINCT FROM d.vm_uid
       OR retry.observed_pvc_uid IS DISTINCT FROM d.pvc_uid
       OR retry.creation_admission_id IS NULL
       OR final_charge.id IS NULL OR final_charge.state IS DISTINCT FROM 'released'
       OR scope_namespace IS NULL OR length(scope_namespace) NOT BETWEEN 1 AND 63
       OR scope_namespace !~ '^[a-z0-9]([-a-z0-9]*[a-z0-9])?$'
       OR scope_cluster_id IS NULL OR length(scope_cluster_id)=0
       OR retry.controller_configuration->'resource_admission'->>'cluster_id'
           IS DISTINCT FROM scope_cluster_id
       OR (d.retained_terminal_id IS NULL AND EXISTS(SELECT 1 FROM public.vm_job_retained_resumes typed WHERE typed.job_id=d.job_id))
       OR (d.retained_terminal_id IS NOT NULL AND terminal_tail IS NULL)
       OR (d.retained_terminal_id IS NULL AND (false
       OR owner_row.context->'vm'->>'provision_generation' IS DISTINCT FROM d.provision_generation::text
       OR owner_row.context->'vm'->>'vm_uid' IS DISTINCT FROM d.vm_uid::text
       OR owner_row.context->'vm'->>'rootdisk_pvc_uid' IS DISTINCT FROM d.pvc_uid::text
       OR EXISTS (SELECT 1 FROM public.vm_creation_retries later
           WHERE later.owner_kind='job' AND later.job_id=d.job_id
             AND (later.created_at,later.request_id)>(retry.created_at,retry.request_id))
       ))
       OR EXISTS (SELECT 1 FROM public.vm_resource_reservations held
           JOIN public.vm_creation_retries source USING (request_id)
           WHERE source.owner_kind='job' AND source.job_id=d.job_id
             AND held.state<>'released')
       OR EXISTS (SELECT 1 FROM public.vm_creation_effects effect
           JOIN public.vm_creation_retries source USING (request_id)
           WHERE source.owner_kind='job' AND source.job_id=d.job_id
             AND effect.state='issued')
       OR EXISTS (SELECT 1 FROM public.vm_resource_waiters waiter
           WHERE waiter.owner_kind='job' AND waiter.job_id=d.job_id
             AND waiter.state NOT IN ('released','cancelled'))
       OR EXISTS (SELECT 1 FROM public.vm_workspace_recoveries recovery
           WHERE recovery.resolved_at IS NULL AND
             ((recovery.owner_kind='job' AND recovery.owner_id=d.job_id)
              OR recovery.root_pvc_uid=d.pvc_uid))
       OR EXISTS (SELECT 1 FROM public.vm_workspace_recovery_retention_pins pin
           WHERE pin.pvc_uid=d.pvc_uid AND pin.released_at IS NULL)
       OR EXISTS (SELECT 1 FROM public.vm_idle_access_leases lease
           WHERE lease.owner_kind='job' AND lease.owner_id=d.job_id
             AND lease.closed_at IS NULL AND lease.expires_at>clock_timestamp())
       OR EXISTS (SELECT 1 FROM public.vm_workspace_cleanup_admissions other
           WHERE other.owner_kind='job' AND other.owner_id=d.job_id
             AND other.completed_at IS NULL AND other.id<>parent_id
             AND other.source<>'terminal_checkpoint_prune'
             AND NOT (other.source='controller_rootdisk_delete'
               AND other.parent_admission_id=parent_id
               AND other.pvc_uid=d.pvc_uid
               AND NOT require_receipt
               AND other.request_id IS NOT NULL
               AND other.intent_digest ~ '^sha256:[0-9a-f]{64}$')) THEN
        RAISE EXCEPTION 'Job retained disk purge current authority changed'
            USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_authority';
    END IF;
    IF d.binding_kind='bound' THEN
        binding := retry.canonical_request->'workspace_storage';
        IF jsonb_typeof(binding) IS DISTINCT FROM 'object'
           OR jsonb_typeof(binding->'generation') IS DISTINCT FROM 'number'
           OR (binding->>'generation') !~ '^[1-9][0-9]*$' THEN
            RAISE EXCEPTION 'Job retained disk workspace generation unproven'
                USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_binding';
        END IF;
        SELECT * INTO instance FROM public.srw_workspace_instances
         WHERE id=d.workspace_instance_id FOR UPDATE;
        IF jsonb_typeof(binding) IS DISTINCT FROM 'object'
           OR binding->>'uid' IS DISTINCT FROM d.workspace_instance_id::text
           OR binding->>'generation' IS DISTINCT FROM d.workspace_generation::text
           OR (d.workspace_generation>1 AND
               binding->>'pvc_uid' IS DISTINCT FROM d.pvc_uid::text)
           OR (binding->>'pvc_uid' IS NOT NULL AND
               binding->>'pvc_uid' IS DISTINCT FROM d.pvc_uid::text)
           OR binding->>'owner_kind' IS DISTINCT FROM 'job'
           OR binding->>'owner_id' IS DISTINCT FROM d.job_id::text
           OR instance.id IS NULL OR instance.generation IS DISTINCT FROM d.workspace_generation
           OR instance.pvc_uid IS DISTINCT FROM d.pvc_uid::text
           OR instance.status IS DISTINCT FROM 'Released'
           OR instance.execution_id IS NOT NULL OR instance.pod_uid IS NOT NULL
           OR NOT EXISTS (SELECT 1 FROM public.srw_execution_workspace_bindings b
                WHERE b.execution_id=retry.execution_id
                  AND b.instance_id=d.workspace_instance_id)
           OR EXISTS (SELECT 1 FROM public.srw_workspace_instances other
                WHERE other.id<>d.workspace_instance_id AND other.pvc_uid=d.pvc_uid::text)
           OR EXISTS (SELECT 1 FROM public.srw_workspace_instances other
                WHERE other.id=d.workspace_instance_id AND other.status<>'Released') THEN
            RAISE EXCEPTION 'Job retained disk workspace release unproven'
                USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_binding';
        END IF;
    ELSE
        IF d.binding_kind IS DISTINCT FROM 'unbound'
           OR d.workspace_instance_id IS NOT NULL OR d.workspace_generation IS NOT NULL
           OR COALESCE(retry.canonical_request->'workspace_storage','null'::jsonb)<>'null'::jsonb
           OR EXISTS (SELECT 1 FROM public.srw_workspace_instances foreign_workspace
                WHERE foreign_workspace.pvc_uid=d.pvc_uid::text)
           OR EXISTS (SELECT 1 FROM public.srw_execution_workspace_bindings b
                WHERE b.execution_id=retry.execution_id)
           OR EXISTS (SELECT 1 FROM public.vm_workspace_recovery_jobs r
                WHERE r.job_id=d.job_id AND r.resolved_at IS NULL) THEN
            RAISE EXCEPTION 'Job retained rootdisk has another owner'
                USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_unbound';
        END IF;
    END IF;

    FOR link IN SELECT p.* FROM public.vm_job_retained_disk_purge_predecessors p
        JOIN public.vm_creation_retries source ON source.request_id=p.source_request_id
        WHERE p.cleanup_admission_id=parent_id
        ORDER BY source.created_at,source.request_id
        FOR SHARE OF p
    LOOP
        link_count := link_count+1;
        SELECT * INTO old_retry FROM public.vm_creation_retries
         WHERE request_id=link.source_request_id FOR SHARE;
        SELECT * INTO old_parent FROM public.vm_workspace_cleanup_admissions
         WHERE id=link.old_cleanup_admission_id FOR SHARE;
        SELECT * INTO old_stop FROM public.vm_resource_cleanup_stop_receipts
         WHERE cleanup_admission_id=link.old_cleanup_admission_id FOR SHARE;
        SELECT * INTO charge FROM public.vm_resource_reservations
         WHERE id=link.reservation_id FOR SHARE;
        IF old_retry.request_id IS NULL OR old_retry.owner_kind IS DISTINCT FROM 'job'
           OR old_retry.job_id IS DISTINCT FROM d.job_id
           OR (old_retry.state IS DISTINCT FROM 'succeeded'
               AND NOT (old_retry.state='settled'
                   AND public.vm_cancel_late_adopted_retained_terminal(old_parent.id)))
           OR old_retry.resolved_at IS NULL
           OR old_retry.observed_pvc_uid IS DISTINCT FROM d.pvc_uid
           OR old_retry.observed_vm_uid IS DISTINCT FROM old_stop.vm_uid
           OR old_retry.creation_admission_id IS NULL
           OR old_stop.cleanup_admission_id IS NULL
           OR old_stop.request_id IS DISTINCT FROM old_retry.request_id
           OR old_stop.job_id IS DISTINCT FROM d.job_id
           OR old_stop.provision_generation IS DISTINCT FROM old_retry.provision_generation
           OR old_stop.pvc_uid IS DISTINCT FROM d.pvc_uid
           OR old_stop.reservation_id IS DISTINCT FROM link.reservation_id
           OR old_stop.intent_digest IS DISTINCT FROM old_parent.intent_digest
           OR old_stop.stop_evidence->>'pvc_disposition' IS DISTINCT FROM 'retained'
           OR old_stop.stop_evidence->>'vm_absent' IS DISTINCT FROM 'true'
           OR old_stop.stop_evidence->>'vmi_absent' IS DISTINCT FROM 'true'
           OR old_stop.stop_evidence->>'launcher_absent' IS DISTINCT FROM 'true'
           OR old_stop.stop_evidence->>'controller_authenticated' IS DISTINCT FROM 'true'
           OR old_stop.stop_evidence->>'same_generation_replacement' IS DISTINCT FROM 'false'
           OR link.stop_evidence_digest IS DISTINCT FROM
               'sha256:'||encode(sha256(convert_to(old_stop.stop_evidence::text,'UTF8')),'hex')
           OR old_parent.id IS NULL OR old_parent.owner_kind IS DISTINCT FROM 'job'
           OR old_parent.owner_id IS DISTINCT FROM d.job_id
           OR old_parent.pvc_uid IS DISTINCT FROM d.pvc_uid
           OR old_parent.parent_admission_id IS NOT NULL
           OR old_parent.completed_at IS NULL OR old_parent.outcome IS DISTINCT FROM 'completed'
           OR old_parent.source<>ALL(public.vm_job_disk_keep_sources())
           OR charge.id IS NULL OR charge.request_id IS DISTINCT FROM old_retry.request_id
           OR charge.revision IS DISTINCT FROM link.reservation_revision
           OR charge.state IS DISTINCT FROM 'released'
           OR charge.cluster_id IS DISTINCT FROM scope_cluster_id
           OR old_retry.controller_configuration->>'namespace' IS DISTINCT FROM scope_namespace
           OR old_retry.controller_configuration->'resource_admission'->>'cluster_id'
               IS DISTINCT FROM scope_cluster_id
           OR charge.vm_uid IS DISTINCT FROM old_stop.vm_uid
           OR charge.release_evidence->>'kind' IS DISTINCT FROM 'exact_cleanup_compute_absent'
           OR charge.release_evidence->>'cleanup_admission_id' IS DISTINCT FROM old_parent.id::text
           OR charge.release_evidence->>'stop_evidence_digest' IS DISTINCT FROM link.stop_evidence_digest
           OR NOT EXISTS (SELECT 1 FROM public.managed_repository_process_zero_receipts z
               WHERE z.owner_kind='job' AND z.owner_id=d.job_id
                 AND z.scope='vm' AND z.provisioner='vm'
                 AND z.runtime_incarnation=old_retry.provision_generation::text)
           OR EXISTS (SELECT 1 FROM public.vm_pre_ssh_stop_intents i
               WHERE i.job_id=d.job_id AND i.provision_generation=old_retry.provision_generation
                 AND (i.cleanup_admission_id<>old_parent.id OR
                 NOT EXISTS (SELECT 1 FROM public.vm_pre_ssh_stop_proofs proof
                     WHERE proof.cleanup_admission_id=i.cleanup_admission_id
                       AND proof.job_id=d.job_id
                       AND proof.provision_generation=old_retry.provision_generation
                       AND proof.terminal_evidence->>'vm_uid'=old_stop.vm_uid::text
                       AND proof.terminal_evidence->>'launcher_uid'=old_stop.launcher_uid::text)))
           OR EXISTS (SELECT 1 FROM public.vm_resource_recovery_successors successor
               WHERE successor.reservation_id=charge.id
                 AND (successor.owner_id<>d.job_id
                      OR successor.provision_generation<>old_retry.provision_generation
                      OR successor.vm_uid<>old_stop.vm_uid
                      OR successor.root_pvc_uid<>d.pvc_uid)) THEN
            RAISE EXCEPTION 'Job retained disk predecessor changed'
                USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_predecessor';
        END IF;
        IF d.binding_kind='bound' THEN
            binding := old_retry.canonical_request->'workspace_storage';
            IF jsonb_typeof(binding) IS DISTINCT FROM 'object'
               OR jsonb_typeof(binding->'generation') IS DISTINCT FROM 'number'
               OR (binding->>'generation') !~ '^[1-9][0-9]*$' THEN
                RAISE EXCEPTION 'Job retained disk predecessor generation unproven'
                    USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_predecessor_binding';
            END IF;
            IF jsonb_typeof(binding) IS DISTINCT FROM 'object'
               OR binding->>'uid' IS DISTINCT FROM d.workspace_instance_id::text
               OR binding->>'owner_id' IS DISTINCT FROM d.job_id::text
               OR binding->>'owner_kind' IS DISTINCT FROM 'job'
               OR (binding->>'pvc_uid' IS NOT NULL AND
                   binding->>'pvc_uid' IS DISTINCT FROM d.pvc_uid::text)
               OR ((binding->>'generation')::bigint>1 AND
                   binding->>'pvc_uid' IS DISTINCT FROM d.pvc_uid::text)
               OR (binding->>'generation')::bigint<previous_generation
               OR (binding->>'generation')::bigint>d.workspace_generation
               OR ((binding->>'generation')::bigint=previous_generation
                   AND (old_retry.execution_id IS DISTINCT FROM previous_execution_id
                     OR old_retry.execution_revision IS DISTINCT FROM previous_execution_revision
                     OR old_retry.execution_generation IS DISTINCT FROM previous_execution_generation))
               OR NOT EXISTS (SELECT 1 FROM public.srw_execution_workspace_bindings b
                    WHERE b.execution_id=old_retry.execution_id
                      AND b.instance_id=d.workspace_instance_id) THEN
                RAISE EXCEPTION 'Job retained disk predecessor binding changed'
                    USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_predecessor_binding';
            END IF;
            previous_generation := (binding->>'generation')::bigint;
            previous_execution_id := old_retry.execution_id;
            previous_execution_revision := old_retry.execution_revision;
            previous_execution_generation := old_retry.execution_generation;
        ELSE
            IF COALESCE(old_retry.canonical_request->'workspace_storage','null'::jsonb)<>'null'::jsonb THEN
                RAISE EXCEPTION 'Job retained rootdisk predecessor changed'
                    USING ERRCODE='23514';
            END IF;
        END IF;
    END LOOP;
    IF NOT EXISTS (SELECT 1 FROM public.vm_job_retained_disk_purge_predecessors final_link
        JOIN public.vm_resource_cleanup_stop_receipts final_stop
          ON final_stop.cleanup_admission_id=final_link.old_cleanup_admission_id
        WHERE final_link.cleanup_admission_id=parent_id
          AND final_link.source_request_id=d.final_request_id
          AND final_stop.vmi_uid=d.vmi_uid
          AND final_stop.launcher_uid=d.launcher_uid) THEN
        RAISE EXCEPTION 'Job retained disk final runtime identity changed'
            USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_predecessor';
    END IF;
    SELECT count(*) INTO retry_count FROM public.vm_creation_retries r
     WHERE r.owner_kind='job' AND r.job_id=d.job_id;
    IF link_count=0 OR retry_count<link_count
       OR NOT EXISTS (SELECT 1 FROM public.vm_job_retained_disk_purge_predecessors p
           WHERE p.cleanup_admission_id=parent_id AND p.source_request_id=d.final_request_id)
       OR EXISTS (SELECT 1 FROM public.vm_resource_cleanup_stop_receipts s
           WHERE s.job_id=d.job_id AND s.stop_evidence->>'pvc_disposition'='retained'
             AND NOT EXISTS (SELECT 1 FROM public.vm_job_retained_disk_purge_predecessors p
                 WHERE p.cleanup_admission_id=parent_id AND p.source_request_id=s.request_id)
             -- Nor one of another disk that was purged since.
             AND NOT (s.pvc_uid<>d.pvc_uid AND
                 public.vm_job_idle_generation_packet_evidence(s.request_id) IS NOT NULL)) THEN
        RAISE EXCEPTION 'Job retained disk predecessor chain incomplete'
            USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_chain';
    END IF;
    -- An earlier retry outside this same-PVC retained chain still needs its
    -- own already-completed ordinary purged or never-issued terminal packet.
    -- The 0326 logical predecessor guard continues to reject physical A then
    -- never-issued B; this branch does not fabricate an attestor for B.
    FOR old_retry IN SELECT r.* FROM public.vm_creation_retries r
      WHERE r.owner_kind='job' AND r.job_id=d.job_id
        AND NOT EXISTS (SELECT 1 FROM public.vm_job_retained_disk_purge_predecessors p
            WHERE p.cleanup_admission_id=parent_id AND p.source_request_id=r.request_id)
      ORDER BY r.created_at,r.request_id
    LOOP
        IF terminal_tail IS NOT NULL AND EXISTS(SELECT 1 FROM jsonb_array_elements(terminal_tail) item
            JOIN public.vm_job_retained_resume_terminals t ON t.id::text=item->>'terminal_id'
            WHERE t.source_request_id=old_retry.request_id AND t.terminal_kind IN ('never_issued','creation_disposed')) THEN
            CONTINUE;
        END IF;
        IF (old_retry.created_at,old_retry.request_id)>=(retry.created_at,retry.request_id)
           OR (COALESCE(public.vm_job_terminal_prior_packet_evidence(old_retry.request_id)->>'kind','')
              NOT IN ('never_issued','physical_stop')
              -- A VM that slept on this disk has no stop receipt, and a creation
              -- that was withdrawn made no VM. The last one is of another disk.
              AND public.vm_job_creation_stop_evidence(old_retry.request_id)->>'pvc_uid'
                  IS DISTINCT FROM d.pvc_uid::text
              AND public.vm_job_withdrawn_creation_disk(old_retry.request_id)
                  IS DISTINCT FROM d.pvc_uid
              AND public.vm_job_idle_generation_packet_evidence(old_retry.request_id) IS NULL) THEN
            RAISE EXCEPTION 'Job retained disk has unclassified retry history'
                USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_chain';
        END IF;
    END LOOP;
    SELECT * INTO receipt FROM public.vm_job_retained_disk_purge_receipts
     WHERE cleanup_admission_id=parent_id;
    IF require_receipt AND receipt.cleanup_admission_id IS NULL THEN
        RAISE EXCEPTION 'Job retained disk purge lacks signed receipt'
            USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_receipt';
    END IF;
    IF receipt.cleanup_admission_id IS NOT NULL AND (
       receipt.chain_digest IS DISTINCT FROM public.vm_job_retained_disk_purge_chain_digest(parent_id)
       OR receipt.purge_evidence IS DISTINCT FROM (jsonb_build_object(
           'version',1,'kind','vm_cleanup_physical_stop','job_id',d.job_id,
           'provision_generation',d.provision_generation,'vm_uid',d.vm_uid,
           'vmi_uid',d.vmi_uid,'launcher_uid',d.launcher_uid,'pvc_uid',d.pvc_uid,
           'vm_absent',true,'vmi_absent',true,'launcher_absent',true,
           'same_generation_replacement',false,'controller_authenticated',true,
           'pvc_disposition','purged',
           'controller_scope',jsonb_build_object(
               'version',1,'namespace',scope_namespace,'cluster_id',scope_cluster_id)) ||
           CASE WHEN d.binding_kind='bound'
               THEN jsonb_build_object('captured_workspace_storage',
                   jsonb_set(retry.canonical_request->'workspace_storage',
                       '{pvc_uid}',to_jsonb(d.pvc_uid::text),true))
               ELSE '{}'::jsonb END)) THEN
        RAISE EXCEPTION 'Job retained disk purge receipt changed'
            USING ERRCODE='23514',CONSTRAINT='vm_job_retained_purge_receipt';
    END IF;
    RETURN true;
END;
$_$;

-- 0528's body. A Delete of the Job needs no keep of the Cancel: it stops the VM
-- itself and purges the disk.

CREATE OR REPLACE FUNCTION public.check_vm_job_initial_ready_stop_parent() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.owner_kind='job' AND NEW.source='job_terminal_vm_release'
       AND NEW.parent_admission_id IS NULL AND EXISTS (
           SELECT 1 FROM public.jobs j JOIN public.vm_creation_retries r
             ON r.owner_kind='job' AND r.job_id=j.id
            AND r.provision_generation::text=j.context->'vm'->>'provision_generation'
           WHERE j.id=NEW.owner_id AND j.status='cancelled'
             AND ((j.execution_lane='stateless'
                 AND j.context->'_stateless_cancel_cleanup_pending'='true'::jsonb
                 AND j.context->'_stateless_delete_pending' IS DISTINCT FROM 'true'::jsonb)
               OR (j.execution_lane='pinned'
                 AND j.context->'_job_terminal_vm_cleanup'->>'retention_policy'='4'))
             AND r.ready_at IS NOT NULL AND r.job_retained_resume_id IS NULL
             AND NOT j.context ? '_vm_job_retained_resume'
             AND r.observed_pvc_uid=NEW.pvc_uid)
       AND NOT EXISTS(SELECT 1 FROM public.vm_job_cancel_retention_authorities a
           WHERE (a.cleanup_admission_id=NEW.id OR a.superseded_admission_id=NEW.id)
             AND a.policy_version=CASE
                 WHEN EXISTS(SELECT 1 FROM public.jobs j
                     WHERE j.id=NEW.owner_id AND j.execution_lane='pinned'
                       AND j.context->'_job_terminal_vm_cleanup'->>'retention_policy'='4')
                 THEN 4 ELSE 3 END) THEN
        RAISE EXCEPTION 'Initial Ready stop bootstrap is incomplete' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END;
$$;

-- 0327's body, for each Job that waited for its first VM and has ended. The record
-- says ``failed`` when the dispatcher gave that VM up before it asked for one.

CREATE OR REPLACE FUNCTION public.job_vm_creation_never_issued_source(requested_job uuid, requested_generation text) RETURNS boolean
    LANGUAGE sql STABLE
    AS $_$
    SELECT public.job_vm_creation_never_issued_evidence(
        requested_job, requested_generation
    ) AND EXISTS (
        SELECT 1 FROM public.jobs j
        JOIN public.vm_creation_retries r ON r.job_id=j.id
            AND r.owner_kind='job' AND r.provision_generation::text=requested_generation
        WHERE j.id=requested_job AND j.parent_job_id IS NULL
          AND j.assigned_agent_id IS NULL
          AND ((j.execution_lane='stateless' AND j.status::text='cancelled'
                AND j.context->'_stateless_cancel_cleanup_pending'='true'::jsonb)
            OR (j.execution_lane='stateless' AND j.status::text IN ('failed','cancelled')
                AND j.context->'_stateless_delete_pending'='true'::jsonb)
            OR (j.execution_lane='pinned' AND j.status::text IN ('failed','cancelled')))
          AND j.context->>'_vm_creation_pending'=r.request_id::text
          AND j.context->'vm'->>'provision_generation'=requested_generation
          AND j.context->'vm'->>'status' IN ('waiting_creation_configuration','failed')
          AND j.context->'vm'->'provision_attempts'='0'::jsonb
          AND j.context->'vm'->'identity_authenticated'='false'::jsonb
          AND j.context->'vm'->>'identity_provision_generation' IS NULL
          AND j.context->'vm'->>'vm_uid' IS NULL
          AND j.context->'vm'->>'vmi_uid' IS NULL
          AND j.context->'vm'->>'active_pod_uid' IS NULL
          AND j.context->'vm'->>'_runtime_incarnation' IS NULL
          AND j.context->'vm'->>'rootdisk_pvc_uid' IS NULL
          AND j.context->'vm'->>'cloud_init_secret_uid' IS NULL
          AND j.context->'vm'->>'ssh_host' IS NULL
          AND j.context->'vm'->>'ssh_port' IS NULL
          AND COALESCE(j.context->'vm'->'preparation_request','null'::jsonb)='null'::jsonb
          AND COALESCE(j.context->'vm'->'preparation','null'::jsonb)='null'::jsonb
          AND COALESCE(j.context->'vm'->'workspace_storage','null'::jsonb)='null'::jsonb
          AND jsonb_typeof(j.context->'vm'->'creation_preflight')='object'
          AND j.context->'vm'->'creation_preflight'->>'state'='admitted'
          AND j.context->'vm'->'creation_preflight'->>'request_id'=r.request_id::text
          AND j.context->'vm'->'creation_preflight'->>'job_id'=j.id::text
          AND COALESCE(j.context->'vm'->'creation_preflight'->'expected_pvc_uid',
              'null'::jsonb)='null'::jsonb
          AND COALESCE(j.context->'vm'->'creation_preflight'->'predecessor_cleanup_admission_id',
              'null'::jsonb)='null'::jsonb
          AND COALESCE(j.context->'vm'->'creation_preflight'->'predecessor_evidence',
              '{}'::jsonb)='{}'::jsonb
          AND j.context->'vm'->'creation_preflight'->'request'->>'entity_type'='job'
          AND j.context->'vm'->'creation_preflight'->'request'->>'job_id'=j.id::text
          AND j.context->'vm'->'creation_preflight'->'request'->>'provision_generation'=requested_generation
          AND COALESCE(j.context->'vm'->'creation_preflight'->'request'->'preparation',
              'null'::jsonb)='null'::jsonb
          AND COALESCE(j.context->'vm'->'creation_preflight'->'request'->'workspace_storage',
              'null'::jsonb)='null'::jsonb
          AND j.context->'vm'->'creation_preflight'->>'request_digest' ~ '^sha256:[0-9a-f]{64}$'
          AND j.context->'vm'->'creation_preflight'->>'execution_id'=r.execution_id::text
          AND j.context->'vm'->'creation_preflight'->>'execution_revision'=r.execution_revision
          AND j.context->'vm'->'creation_preflight'->>'execution_generation'=r.execution_generation::text
          AND jsonb_typeof(j.context->'vm'->'creation_request')='object'
          AND j.context->'vm'->'creation_request'->'version'='1'::jsonb
          AND j.context->'vm'->'creation_request'->>'provision_generation'=requested_generation
          AND j.context->'vm'->'creation_request'->'initial_request'='true'::jsonb
          AND j.context->'vm'->'creation_request'->'issuance_authority_bound'='false'::jsonb
          AND j.context->'vm'->'creation_request'->'controller_configuration_authenticated'='true'::jsonb
          AND j.context->'vm'->'creation_request'->'request'=r.canonical_request
          AND j.context->'vm'->'creation_request'->>'request_digest'=r.request_digest
          AND j.context->'vm'->'creation_request'->'controller_configuration'=r.controller_configuration
          AND j.context->'vm'->'creation_request'->>'controller_configuration_digest'=r.controller_configuration_digest
          AND public.job_vm_creation_never_issued_predecessors(j.id,requested_generation)
          AND COALESCE(j.context->'workspace_container','null'::jsonb)='null'::jsonb
          AND COALESCE(j.context->'ide_session','null'::jsonb)='null'::jsonb
          AND NOT EXISTS (SELECT 1 FROM public.srw_execution_workspace_bindings binding
              JOIN public.vm_creation_retries r ON r.execution_id=binding.execution_id
              WHERE r.job_id=j.id AND r.provision_generation::text=requested_generation)
          AND NOT EXISTS (SELECT 1 FROM public.vm_idle_operations idle
              WHERE idle.owner_kind='job' AND idle.owner_id=j.id
                AND idle.provision_generation::text=requested_generation)
          AND NOT EXISTS (SELECT 1 FROM public.vm_idle_access_leases lease
              WHERE lease.owner_kind='job' AND lease.owner_id=j.id
                AND lease.closed_at IS NULL)
          AND NOT EXISTS (SELECT 1 FROM public.vm_workspace_recoveries recovery
              WHERE recovery.owner_kind='job' AND recovery.owner_id=j.id
                AND recovery.resolved_at IS NULL)
          AND NOT EXISTS (SELECT 1 FROM public.vm_workspace_recovery_jobs recovery_job
              WHERE recovery_job.job_id=j.id AND recovery_job.resolved_at IS NULL)
          AND public.job_vm_never_issued_repository_safe(j.id)
          AND NOT EXISTS (SELECT 1 FROM public.managed_repository_workspace_creation_reservations creation
              WHERE creation.owner_kind='job' AND creation.owner_id=j.id)
          AND NOT EXISTS (SELECT 1 FROM public.managed_repository_workspace_cleanup_intents cleanup
              WHERE cleanup.owner_kind='job' AND cleanup.owner_id=j.id)
    );
$_$;

-- 0339's body, and the wake of an ended Job that made no VM.

CREATE OR REPLACE FUNCTION public.job_vm_creation_never_issued_terminal_source(requested_job uuid, requested_generation text) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT public.job_vm_unprotected_creation_never_issued_terminal_source(requested_job,requested_generation)
      OR EXISTS(SELECT 1 FROM public.vm_job_retained_resumes op
          JOIN public.vm_job_retained_resume_terminals t ON t.resume_id=op.id
          WHERE op.job_id=requested_job AND op.provision_generation::text=requested_generation
            AND t.terminal_kind IN ('source_absent','never_issued','creation_disposed')
            AND public.vm_job_retained_terminal_valid(t.id))
      OR public.vm_job_wake_made_no_vm(requested_job,requested_generation);
$$;

-- Closes the charge of a VM that was made and never got a machine, so that no
-- launcher was ever bound to it. A stop receipt needs a launcher. The charge left
-- 'reserved' before the controller was asked, so no launcher can be bound any more.
CREATE OR REPLACE FUNCTION public.valid_vm_job_unbound_release(old_row public.vm_resource_reservations, new_row public.vm_resource_reservations) RETURNS boolean
    LANGUAGE plpgsql STABLE
    AS $$
DECLARE proof jsonb := new_row.release_evidence;
        r public.vm_creation_retries%ROWTYPE;
        a public.vm_workspace_cleanup_admissions%ROWTYPE;
        disk text := new_row.release_evidence->'stop_evidence'->>'pvc_disposition';
BEGIN
    SELECT * INTO r FROM public.vm_creation_retries WHERE request_id=new_row.request_id;
    SELECT * INTO a FROM public.vm_workspace_cleanup_admissions
     WHERE id::text=proof->>'cleanup_admission_id';
    RETURN COALESCE(new_row.resource_version=2 AND old_row.state='teardown'
        AND old_row.vm_uid IS NULL AND old_row.vmi_uid IS NULL AND old_row.launcher_uid IS NULL
        AND new_row.vm_uid IS NULL AND new_row.vmi_uid IS NULL AND new_row.launcher_uid IS NULL
        AND r.owner_kind='job' AND r.state='succeeded' AND r.ready_at IS NULL
        AND r.observed_vm_uid IS NOT NULL AND r.observed_pvc_uid IS NOT NULL
        AND a.owner_kind='job' AND a.owner_id=r.job_id AND a.pvc_uid=r.observed_pvc_uid
        AND a.parent_admission_id IS NULL
        AND a.completed_at IS NOT NULL AND a.outcome='completed'
        AND a.source=ANY(CASE disk WHEN 'purged' THEN public.vm_job_disk_purge_sources()
            WHEN 'retained' THEN public.vm_job_disk_keep_sources() END)
        AND a.intent_digest=public.vm_job_cleanup_intent_digest(r.job_id,
            r.provision_generation,r.observed_vm_uid,r.observed_pvc_uid,a.source,disk='purged')
        AND proof=jsonb_build_object('kind','exact_cleanup_unbound_absent',
            'cleanup_admission_id',a.id,
            'stop_evidence',jsonb_build_object('version',1,'kind','vm_cleanup_physical_stop',
                'job_id',r.job_id,'provision_generation',r.provision_generation,
                'vm_uid',r.observed_vm_uid,'vmi_uid',NULL,'launcher_uid',NULL,
                'pvc_uid',r.observed_pvc_uid,
                'vm_absent',true,'vmi_absent',true,'launcher_absent',true,
                'same_generation_replacement',false,'controller_authenticated',true,
                'pvc_disposition',disk))
        AND EXISTS (SELECT 1 FROM public.managed_repository_process_zero_receipts p
            WHERE p.owner_kind='job' AND p.owner_id=r.job_id AND p.scope='vm'
              AND p.provisioner='vm' AND p.runtime_incarnation=r.provision_generation::text)
        AND NOT EXISTS (SELECT 1 FROM public.vm_resource_recovery_successors s
            WHERE s.reservation_id=new_row.id),false);
END;
$$;

-- 0276's and 0295's bodies with that one kind more.

CREATE OR REPLACE FUNCTION public.guard_vm_resource_reservation() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        IF OLD.state<>'released' THEN
            RAISE EXCEPTION 'Held VM resource reservation cannot be deleted' USING ERRCODE='23514';
        END IF;
        RETURN OLD;
    END IF;
    IF TG_OP='INSERT' THEN
        IF NOT EXISTS (SELECT 1 FROM public.vm_resource_inventory_snapshots s
            WHERE s.snapshot_id=NEW.snapshot_id AND s.digest=NEW.snapshot_digest) THEN
            RAISE EXCEPTION 'VM resource snapshot identity mismatch' USING ERRCODE='23503';
        END IF;
        IF NOT EXISTS (SELECT 1 FROM public.vm_resource_waiters w
            WHERE w.request_id=NEW.request_id AND w.cpu_millicores=NEW.cpu_millicores
            AND w.memory_bytes=NEW.memory_bytes AND w.kvm_devices=NEW.kvm_devices)
            OR NEW.state<>'reserved' THEN
            RAISE EXCEPTION 'VM resource reservation must preserve initial demand' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF ROW(NEW.id,NEW.request_id,NEW.revision,NEW.cluster_id,NEW.policy_digest,NEW.node_uid,NEW.node_name,
           NEW.cpu_millicores,NEW.memory_bytes,NEW.kvm_devices,NEW.snapshot_id,NEW.snapshot_digest,NEW.created_at)
       IS DISTINCT FROM
       ROW(OLD.id,OLD.request_id,OLD.revision,OLD.cluster_id,OLD.policy_digest,OLD.node_uid,OLD.node_name,
           OLD.cpu_millicores,OLD.memory_bytes,OLD.kvm_devices,OLD.snapshot_id,OLD.snapshot_digest,OLD.created_at)
       OR (OLD.vm_uid IS NOT NULL AND NEW.vm_uid IS DISTINCT FROM OLD.vm_uid)
       OR (OLD.vmi_uid IS NOT NULL AND NEW.vmi_uid IS DISTINCT FROM OLD.vmi_uid)
       OR (OLD.launcher_uid IS NOT NULL AND NEW.launcher_uid IS DISTINCT FROM OLD.launcher_uid)
       OR (OLD.state='released' AND NEW IS DISTINCT FROM OLD) THEN
        RAISE EXCEPTION 'VM resource reservation identity is immutable' USING ERRCODE='23514';
    END IF;
    IF NEW.state <> OLD.state AND NOT (
        (OLD.state='reserved' AND NEW.state IN ('active','teardown','released')) OR
        (OLD.state='active' AND NEW.state IN ('warm','teardown')) OR
        (OLD.state='warm' AND NEW.state IN ('active','teardown')) OR
        (OLD.state='teardown' AND NEW.state='released')
    ) THEN
        RAISE EXCEPTION 'Invalid VM resource reservation transition' USING ERRCODE='23514';
    END IF;
    IF NEW.state='released' AND (
        (NEW.release_evidence->>'kind') IS NULL OR
        NEW.release_evidence->>'kind' NOT IN (
            'never_vm_issued','exact_compute_absent','exact_cleanup_compute_absent',
            'exact_cleanup_unbound_absent'
        ) OR
        (NEW.release_evidence->>'kind'='never_vm_issued' AND NEW.vm_uid IS NOT NULL) OR
        (OLD.state='reserved' AND NEW.release_evidence->>'kind'<>'never_vm_issued') OR
        (NEW.release_evidence->>'kind'='exact_cleanup_unbound_absent'
         AND (NEW.resource_version<>2 OR NEW.vm_uid IS NOT NULL))
    ) THEN
        RAISE EXCEPTION 'VM resource release evidence is required' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION public.guard_vm_resource_release_v2() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    source RECORD;
    idle RECORD;
    successor RECORD;
    owner_context JSONB;
    proof JSONB;
    current_vmi UUID;
    current_launcher UUID;
    cleanup_stop RECORD;
    thread_row RECORD;
BEGIN
    IF TG_OP<>'UPDATE' OR NEW.resource_version<>2 OR NEW.state<>'released'
       OR OLD.state='released' THEN
        RETURN NEW;
    END IF;
    SELECT w.owner_kind,w.job_id,w.thread_id,w.provision_generation,retry.state AS retry_state,
           retry.observed_vm_uid,retry.observed_pvc_uid,
           retry.cancellation_disposition,retry.creation_admission_id,
           retry.canonical_request,retry.controller_configuration
      INTO source
      FROM public.vm_resource_waiters w
      JOIN public.vm_creation_retries retry ON retry.request_id=w.request_id
     WHERE w.request_id=NEW.request_id;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'VM resource release source missing' USING ERRCODE='23514';
    END IF;
    proof := NEW.release_evidence;
    IF source.owner_kind='thread' THEN
        IF proof->>'kind'='never_vm_issued' THEN
            IF OLD.state<>'reserved' OR OLD.vm_uid IS NOT NULL
               OR source.retry_state<>'cancel_requested'
               OR proof->>'request_id' IS DISTINCT FROM NEW.request_id::text
               OR proof->>'thread_id' IS DISTINCT FROM source.thread_id::text
               OR proof->>'provision_generation' IS DISTINCT FROM source.provision_generation::text
               OR NOT (
                   (source.controller_configuration->>'golden_enabled' IS NOT DISTINCT FROM 'false'
                    AND source.canonical_request->'preparation' IS NULL
                    AND NOT EXISTS(SELECT 1 FROM public.vm_creation_effects e
                        WHERE e.request_id=NEW.request_id AND e.state<>'rejected'))
                   OR (proof->>'disposition_id' IS NOT NULL
                       AND proof->>'disposition_id' IS NOT DISTINCT FROM
                           source.cancellation_disposition->>'disposition_id'
                       AND proof->>'creation_admission_id' IS NOT DISTINCT FROM
                           source.creation_admission_id::text
                       AND EXISTS(SELECT 1 FROM public.vm_creation_retries r
                           WHERE r.request_id=NEW.request_id
                             AND public.valid_vm_creation_disposition_evidence(r))
                       AND EXISTS(SELECT 1 FROM public.vm_workspace_cleanup_admissions a
                           WHERE a.id=source.creation_admission_id
                             AND a.owner_kind='thread' AND a.owner_id=source.thread_id
                             AND a.completed_at IS NOT NULL AND a.outcome='creation_disposed')
                       AND NOT EXISTS(SELECT 1 FROM public.vm_creation_effects e
                           WHERE e.request_id=NEW.request_id
                             AND e.effect_kind='vm' AND e.state<>'rejected'))
               ) THEN
                RAISE EXCEPTION 'VM thread never-issued release unproven' USING ERRCODE='23514';
            END IF;
            RETURN NEW;
        END IF;
        IF proof->>'kind'<>'exact_compute_absent' OR OLD.state<>'teardown' THEN
            RAISE EXCEPTION 'VM thread physical release unproven' USING ERRCODE='23514';
        END IF;
        SELECT * INTO idle FROM public.vm_idle_operations
         WHERE id=(proof->>'operation_id')::uuid;
        SELECT id,status,metadata,runtime_generation,agent_id,runtime_attach_token
          INTO thread_row FROM public.threads WHERE id=source.thread_id;
        SELECT successor_vmi_uid,successor_launcher_uid INTO successor
          FROM public.vm_resource_recovery_successors
         WHERE reservation_id=NEW.id ORDER BY ordinal DESC LIMIT 1;
        current_vmi := COALESCE(successor.successor_vmi_uid,OLD.vmi_uid);
        current_launcher := COALESCE(successor.successor_launcher_uid,OLD.launcher_uid);
        owner_context := thread_row.metadata->'vm';
        IF idle.id IS NULL OR thread_row.id IS NULL
           OR thread_row.status<>'suspended'
           OR thread_row.runtime_generation=(SELECT thread_runtime_generation
                  FROM public.vm_creation_retries WHERE request_id=NEW.request_id)
           OR thread_row.agent_id IS NOT NULL OR thread_row.runtime_attach_token IS NOT NULL
           OR idle.owner_kind<>'thread' OR idle.release_kind<>'pinned_thread'
           OR idle.owner_id<>source.thread_id
           OR idle.provision_generation<>source.provision_generation
           OR idle.vm_uid IS DISTINCT FROM OLD.vm_uid
           OR idle.vm_uid IS DISTINCT FROM source.observed_vm_uid
           OR idle.pvc_uid IS DISTINCT FROM source.observed_pvc_uid
           OR idle.vmi_uid IS DISTINCT FROM current_vmi
           OR idle.launcher_uid IS DISTINCT FROM current_launcher
           OR idle.phase<>'suspended' OR idle.stop_verified_at IS NULL
           OR idle.thread_agent_stop_verified_at IS NULL
           OR idle.thread_agent_stop_evidence->>'version' IS DISTINCT FROM '1'
           OR idle.thread_agent_stop_evidence->>'retirement_token'
                  IS DISTINCT FROM idle.thread_retirement_token::text
           OR idle.thread_agent_stop_evidence->>'controller_authenticated'
                  IS DISTINCT FROM 'true'
           OR idle.thread_agent_stop_evidence->'pod'
                  IS DISTINCT FROM idle.thread_agent_pod_identity
           OR idle.stop_evidence->>'version' IS DISTINCT FROM '1'
           OR idle.stop_evidence->>'kind' IS DISTINCT FROM 'vm_idle_physical_stop'
           OR owner_context->>'status' IS DISTINCT FROM 'suspended'
           OR owner_context->>'rootdisk' IS DISTINCT FROM 'kept'
           OR owner_context->>'_suspend_remote_io_closed' IS DISTINCT FROM idle.id::text
           OR owner_context->>'provision_generation' IS DISTINCT FROM idle.provision_generation::text
           OR owner_context->>'vm_uid' IS DISTINCT FROM idle.vm_uid::text
           OR owner_context->>'rootdisk_pvc_uid' IS DISTINCT FROM idle.pvc_uid::text
           OR proof->>'thread_id' IS DISTINCT FROM source.thread_id::text
           OR proof->>'provision_generation' IS DISTINCT FROM source.provision_generation::text
           OR proof->>'vm_uid' IS DISTINCT FROM idle.vm_uid::text
           OR proof->>'vmi_uid' IS DISTINCT FROM idle.vmi_uid::text
           OR proof->>'launcher_uid' IS DISTINCT FROM idle.launcher_uid::text
           OR proof->>'pvc_uid' IS DISTINCT FROM idle.pvc_uid::text
           OR proof->>'stop_evidence_digest' IS DISTINCT FROM
              ('sha256:' || encode(sha256(convert_to(idle.stop_evidence::text,'UTF8')),'hex'))
           OR idle.stop_evidence->>'operation_id' IS DISTINCT FROM idle.id::text
           OR idle.stop_evidence->>'generation' IS DISTINCT FROM idle.provision_generation::text
           OR idle.stop_evidence->>'vm_uid' IS DISTINCT FROM idle.vm_uid::text
           OR idle.stop_evidence->>'vmi_uid' IS DISTINCT FROM idle.vmi_uid::text
           OR idle.stop_evidence->>'launcher_uid' IS DISTINCT FROM idle.launcher_uid::text
           OR idle.stop_evidence->>'pvc_uid' IS DISTINCT FROM idle.pvc_uid::text
           OR idle.stop_evidence->>'vm_absent' IS DISTINCT FROM 'true'
           OR idle.stop_evidence->>'vmi_absent' IS DISTINCT FROM 'true'
           OR idle.stop_evidence->>'launcher_absent' IS DISTINCT FROM 'true'
           OR idle.stop_evidence->>'retained_pvc' IS DISTINCT FROM 'true'
           OR idle.stop_evidence->>'controller_authenticated' IS DISTINCT FROM 'true'
           OR idle.stop_evidence->>'same_generation_replacement' IS DISTINCT FROM 'false'
           OR NOT EXISTS(
               SELECT 1 FROM public.managed_repository_process_zero_receipts p
                WHERE p.owner_kind='thread' AND p.owner_id=source.thread_id
                  AND p.scope='vm' AND p.provisioner='vm'
                  AND p.runtime_incarnation=source.provision_generation::text
           ) THEN
            RAISE EXCEPTION 'VM thread physical release proof changed' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF proof->>'kind'='never_vm_issued' THEN
        IF OLD.state<>'reserved' OR OLD.vm_uid IS NOT NULL
           OR source.retry_state<>'cancel_requested'
           OR proof->>'request_id' IS DISTINCT FROM NEW.request_id::text
           OR proof->>'job_id' IS DISTINCT FROM source.job_id::text
           OR proof->>'provision_generation' IS DISTINCT FROM source.provision_generation::text
           OR (
               EXISTS (SELECT 1 FROM public.vm_creation_effects e
                       WHERE e.request_id=NEW.request_id)
               AND NOT (
                   proof->>'disposition_id' IS NOT DISTINCT FROM
                       source.cancellation_disposition->>'disposition_id'
                   AND proof->>'disposition_id' IS NOT NULL
                   AND proof->>'creation_admission_id' IS NOT DISTINCT FROM
                       source.creation_admission_id::text
                   AND EXISTS (
                       SELECT 1 FROM public.vm_creation_retries r
                        WHERE r.request_id=NEW.request_id
                          AND public.valid_vm_creation_disposition_evidence(r)
                   )
                   AND EXISTS (
                       SELECT 1 FROM public.vm_workspace_cleanup_admissions c
                        WHERE c.id=source.creation_admission_id
                          AND c.completed_at IS NOT NULL
                          AND c.outcome='creation_disposed'
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM public.vm_creation_effects e
                        WHERE e.request_id=NEW.request_id
                          AND e.effect_kind='vm' AND e.state<>'rejected'
                   )
               )
           ) THEN
            RAISE EXCEPTION 'VM resource never-issued release unproven' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF proof->>'kind'='exact_cleanup_unbound_absent' THEN
        IF NOT public.valid_vm_job_unbound_release(OLD,NEW) THEN
            RAISE EXCEPTION 'VM resource unbound release unproven' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF proof->>'kind'='exact_cleanup_compute_absent' THEN
        SELECT * INTO cleanup_stop FROM public.vm_resource_cleanup_stop_receipts
         WHERE cleanup_admission_id=(proof->>'cleanup_admission_id')::uuid;
        IF OLD.state<>'teardown' OR cleanup_stop.cleanup_admission_id IS NULL
           OR cleanup_stop.reservation_id<>NEW.id
           OR cleanup_stop.request_id<>NEW.request_id
           OR cleanup_stop.job_id<>source.job_id
           OR cleanup_stop.provision_generation<>source.provision_generation
           OR cleanup_stop.vm_uid IS DISTINCT FROM OLD.vm_uid
           OR proof->>'job_id' IS DISTINCT FROM cleanup_stop.job_id::text
           OR proof->>'provision_generation' IS DISTINCT FROM cleanup_stop.provision_generation::text
           OR proof->>'vm_uid' IS DISTINCT FROM cleanup_stop.vm_uid::text
           OR proof->>'vmi_uid' IS DISTINCT FROM cleanup_stop.vmi_uid::text
           OR proof->>'launcher_uid' IS DISTINCT FROM cleanup_stop.launcher_uid::text
           OR proof->>'pvc_uid' IS DISTINCT FROM cleanup_stop.pvc_uid::text
           OR proof->>'stop_evidence_digest' IS DISTINCT FROM
              ('sha256:' || encode(sha256(convert_to(cleanup_stop.stop_evidence::text,'UTF8')),'hex')) THEN
            RAISE EXCEPTION 'VM resource cleanup release proof changed' USING ERRCODE='23514';
        END IF;
        RETURN NEW;
    END IF;
    IF proof->>'kind'<>'exact_compute_absent' OR OLD.state<>'teardown' THEN
        RAISE EXCEPTION 'VM resource physical release unproven' USING ERRCODE='23514';
    END IF;
    SELECT * INTO idle FROM public.vm_idle_operations
     WHERE id=(proof->>'operation_id')::uuid;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'VM resource idle release missing' USING ERRCODE='23514';
    END IF;
    SELECT successor_vmi_uid,successor_launcher_uid INTO successor
      FROM public.vm_resource_recovery_successors
     WHERE reservation_id=NEW.id ORDER BY ordinal DESC LIMIT 1;
    current_vmi := COALESCE(successor.successor_vmi_uid, OLD.vmi_uid);
    current_launcher := COALESCE(successor.successor_launcher_uid, OLD.launcher_uid);
    SELECT context->'vm' INTO owner_context FROM public.jobs WHERE id=source.job_id;
    IF idle.owner_kind<>'job' OR idle.owner_id<>source.job_id
       OR idle.provision_generation<>source.provision_generation
       OR idle.vm_uid IS DISTINCT FROM OLD.vm_uid
       OR idle.vm_uid IS DISTINCT FROM source.observed_vm_uid
       OR idle.pvc_uid IS DISTINCT FROM source.observed_pvc_uid
       OR idle.vmi_uid IS DISTINCT FROM current_vmi
       OR idle.launcher_uid IS DISTINCT FROM current_launcher
       OR idle.phase<>'suspended' OR idle.stop_verified_at IS NULL
       OR idle.stop_evidence->>'version' IS DISTINCT FROM '1'
       OR idle.stop_evidence->>'kind' IS DISTINCT FROM 'vm_idle_physical_stop'
       OR owner_context->>'status' IS DISTINCT FROM 'suspended'
       OR owner_context->>'_suspend_remote_io_closed' IS DISTINCT FROM idle.id::text
       OR owner_context->>'provision_generation' IS DISTINCT FROM idle.provision_generation::text
       OR owner_context->>'vm_uid' IS DISTINCT FROM idle.vm_uid::text
       OR owner_context->>'rootdisk_pvc_uid' IS DISTINCT FROM idle.pvc_uid::text
       OR proof->>'job_id' IS DISTINCT FROM source.job_id::text
       OR proof->>'provision_generation' IS DISTINCT FROM source.provision_generation::text
       OR proof->>'vm_uid' IS DISTINCT FROM idle.vm_uid::text
       OR proof->>'vmi_uid' IS DISTINCT FROM idle.vmi_uid::text
       OR proof->>'launcher_uid' IS DISTINCT FROM idle.launcher_uid::text
       OR proof->>'pvc_uid' IS DISTINCT FROM idle.pvc_uid::text
       OR proof->>'stop_evidence_digest' IS DISTINCT FROM
          ('sha256:' || encode(sha256(convert_to(idle.stop_evidence::text,'UTF8')),'hex'))
       OR idle.stop_evidence->>'operation_id' IS DISTINCT FROM idle.id::text
       OR idle.stop_evidence->>'generation' IS DISTINCT FROM idle.provision_generation::text
       OR idle.stop_evidence->>'vm_uid' IS DISTINCT FROM idle.vm_uid::text
       OR idle.stop_evidence->>'vmi_uid' IS DISTINCT FROM idle.vmi_uid::text
       OR idle.stop_evidence->>'launcher_uid' IS DISTINCT FROM idle.launcher_uid::text
       OR idle.stop_evidence->>'pvc_uid' IS DISTINCT FROM idle.pvc_uid::text
       OR idle.stop_evidence->>'vm_absent' IS DISTINCT FROM 'true'
       OR idle.stop_evidence->>'vmi_absent' IS DISTINCT FROM 'true'
       OR idle.stop_evidence->>'launcher_absent' IS DISTINCT FROM 'true'
       OR idle.stop_evidence->>'retained_pvc' IS DISTINCT FROM 'true'
       OR idle.stop_evidence->>'controller_authenticated' IS DISTINCT FROM 'true'
       OR idle.stop_evidence->>'same_generation_replacement' IS DISTINCT FROM 'false'
       OR NOT EXISTS(
           SELECT 1 FROM public.managed_repository_process_zero_receipts p
            WHERE p.owner_kind='job' AND p.owner_id=source.job_id
              AND p.scope='vm' AND p.provisioner='vm'
              AND p.runtime_incarnation=source.provision_generation::text
       ) THEN
        RAISE EXCEPTION 'VM resource physical release proof changed' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;

-- 0575's body. The second branch is a wake whose VM never got ready: it has no
-- agent, and nobody has worked in it.

CREATE OR REPLACE FUNCTION public.valid_vm_thread_wake_cleanup_source(a public.vm_resource_thread_cleanup_authorities, source public.vm_creation_retries) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT (source.owner_kind='thread' AND source.origin='initial'
       AND source.thread_id=a.thread_id
       AND source.thread_retained_resume_id IS NULL
       AND source.thread_wake_operation_id IS NOT NULL
       AND source.thread_agent_id IS NULL AND source.thread_attach_token IS NULL
       AND source.thread_runtime_generation=a.runtime_generation
       AND source.provision_generation=a.provision_generation
       AND source.expected_pvc_uid=source.observed_pvc_uid
       AND source.observed_vm_uid=a.vm_uid AND source.observed_pvc_uid=a.pvc_uid
       AND (EXISTS (SELECT 1 FROM public.vm_idle_operations op
           WHERE op.id=source.thread_wake_operation_id
             AND op.owner_kind='thread' AND op.owner_id=a.thread_id
             AND op.release_kind='pinned_thread' AND op.retained_kind='rootdisk'
             AND op.wake_generation=source.provision_generation
             AND op.wake_request_id=source.request_id
             AND op.pvc_uid=source.expected_pvc_uid
             AND op.phase='ready' AND op.closed_at IS NOT NULL AND op.wake_ready_at IS NOT NULL
             AND op.thread_wake_ready_identity->>'generation'=source.provision_generation::text
             AND op.thread_wake_ready_identity->>'vm_uid'=source.observed_vm_uid::text
             AND op.thread_wake_ready_identity->>'pvc_uid'=source.observed_pvc_uid::text
             AND ((a.agent_id IS NULL AND a.attach_token IS NULL)
                  OR (a.agent_id IS NOT NULL AND a.attach_token IS NOT NULL
                      AND a.retirement_context->>'agent_id'=a.agent_id::text
                      AND a.retirement_context->>'runtime_attach_token'=a.attach_token::text
                      AND a.retirement_context->'agent'->>'id'=a.agent_id::text
                      AND a.retirement_context->'agent'->>'thread_id'=a.thread_id::text
                      AND a.retirement_context->'agent_pod'->>'protection_protocol'='finalizer_v1'
                      AND a.retirement_context->'agent_pod'->>'pod_name'=a.retirement_context->'agent'->>'hostname'
                      AND a.retirement_context->'agent_pod'->>'pod_uid'=a.retirement_context->'agent'->>'pod_uid'
                      AND a.retirement_context->'agent_pod'->>'pod_uid'
                          IS DISTINCT FROM op.thread_agent_pod_identity->>'pod_uid')))
            OR EXISTS (SELECT 1 FROM public.vm_idle_operations op
           WHERE op.id=source.thread_wake_operation_id
             AND op.owner_kind='thread' AND op.owner_id=a.thread_id
             AND op.release_kind='pinned_thread' AND op.retained_kind='rootdisk'
             AND op.wake_generation=source.provision_generation
             AND op.wake_request_id=source.request_id
             AND op.pvc_uid=source.expected_pvc_uid
             AND op.phase IN ('waking','wake_held','superseded')
             AND op.stop_verified_at IS NOT NULL
             AND op.thread_wake_ready_identity IS NULL AND source.ready_at IS NULL
             AND a.agent_id IS NULL AND a.attach_token IS NULL))
    ) IS TRUE;
$$;

-- The proof for a Session that slept: asleep, or on the VM of its wake. What
-- vm_thread_creation_nonquota_delete_evidence asks about the retirement, the
-- clean-up and open debts is asked here too. Only where the VM comes from is
-- another: the sleep has proven that it stopped, or the wake that it is the one.
CREATE OR REPLACE FUNCTION public.vm_thread_creation_idle_delete_evidence(owner_row public.threads) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE
    context jsonb := owner_row.runtime_retirement_context;
    vm jsonb := context->'vm';
    source public.vm_creation_retries%ROWTYPE;
    op public.vm_idle_operations%ROWTYPE;
    purge public.vm_workspace_cleanup_admissions%ROWTYPE;
    request_id uuid;
    digest text;
BEGIN
    IF owner_row.execution_lane IS DISTINCT FROM 'pinned'
       OR owner_row.runtime_retirement_token IS NULL
       OR owner_row.runtime_retirement_authorized_at IS NULL
       OR owner_row.runtime_retirement_permanent IS DISTINCT FROM true
       OR context->>'thread_id' IS DISTINCT FROM owner_row.id::text
       OR context->>'generation' IS DISTINCT FROM owner_row.runtime_generation::text
       OR context->>'settle_status' IS DISTINCT FROM 'ended'
       OR context->>'workspace_backend' IS DISTINCT FROM 'vm'
       OR jsonb_typeof(vm) IS DISTINCT FROM 'object'
       OR vm->'identity_authenticated' IS DISTINCT FROM 'true'::jsonb
       OR vm->>'identity_provision_generation' IS DISTINCT FROM vm->>'provision_generation'
       OR NULLIF(vm->>'vm_uid','') IS NULL
       OR NULLIF(vm->>'rootdisk_pvc_uid','') IS NULL
       OR owner_row.runtime_retirement_external_cleanup IS NULL
       OR owner_row.runtime_retirement_external_cleanup IS DISTINCT FROM
           public.pinned_retirement_external_cleanup_expected(context,
               owner_row.runtime_generation,owner_row.runtime_retirement_token)
       OR NOT public.pinned_retirement_external_resources_absent(owner_row.id,owner_row.metadata)
       OR NOT EXISTS (SELECT 1 FROM public.thread_runtime_retirement_outcomes o
           WHERE o.thread_id=owner_row.id AND o.runtime_generation=owner_row.runtime_generation
             AND o.retirement_token=owner_row.runtime_retirement_token
             AND o.permanent AND o.disposition='ended' AND o.outcome='deleted'
             AND o.agent_id IS NOT DISTINCT FROM owner_row.agent_id
             AND o.runtime_attach_token IS NOT DISTINCT FROM owner_row.runtime_attach_token) THEN
        RETURN NULL;
    END IF;

    PERFORM 1 FROM public.vm_thread_creation_owners
        WHERE thread_id=owner_row.id AND live_thread_id=owner_row.id FOR UPDATE;
    IF NOT FOUND THEN RETURN NULL; END IF;
    PERFORM r.request_id FROM public.vm_creation_retries r
        WHERE r.owner_kind='thread' AND r.thread_id=owner_row.id
        ORDER BY r.request_id FOR UPDATE;
    FOR request_id IN SELECT r.request_id FROM public.vm_creation_retries r
        WHERE r.owner_kind='thread' AND r.thread_id=owner_row.id ORDER BY r.request_id
    LOOP
        PERFORM public.lock_vm_thread_creation_terminal_ledger(owner_row.id,request_id);
    END LOOP;
    SELECT * INTO source FROM public.vm_creation_retries r
        WHERE r.owner_kind='thread' AND r.thread_id=owner_row.id
          AND r.provision_generation::text=vm->>'provision_generation';
    IF NOT FOUND
       OR source.state IS DISTINCT FROM 'succeeded'
       OR source.reason IS DISTINCT FROM 'creation_adopted'
       OR source.observed_vm_uid::text IS DISTINCT FROM vm->>'vm_uid'
       OR source.observed_pvc_uid::text IS DISTINCT FROM vm->>'rootdisk_pvc_uid'
       -- Recorded without a charge, or with one that is closed (all are, below).
       OR (EXISTS (SELECT 1 FROM public.vm_resource_reservations v WHERE v.request_id=source.request_id))
           IS DISTINCT FROM (source.controller_configuration->>'version'='3')
       OR (source.controller_configuration->>'version' IS DISTINCT FROM '3' AND (
           source.controller_configuration->>'version' IS DISTINCT FROM '1'
           OR COALESCE(source.controller_configuration->'resource_admission','null'::jsonb)<>'null'::jsonb))
       OR NOT EXISTS (SELECT 1 FROM public.vm_workspace_cleanup_admissions c
           WHERE c.id=source.creation_admission_id AND c.owner_kind='thread'
             AND c.owner_id=owner_row.id AND c.source='controller_vm_create'
             AND c.completed_at IS NOT NULL AND c.outcome='adopted') THEN
        RETURN NULL;
    END IF;
    -- Asleep: this very VM stopped, and the End was noted on its sleep.
    SELECT * INTO op FROM public.vm_idle_operations o
     WHERE o.owner_kind='thread' AND o.owner_id=owner_row.id AND o.release_kind='pinned_thread'
       AND o.closed_at IS NULL FOR UPDATE;
    IF FOUND THEN
        IF op.phase NOT IN ('suspended','waking','wake_held')
           OR op.stop_verified_at IS NULL OR op.thread_agent_stop_verified_at IS NULL
           OR op.thread_terminal_intent_at IS NULL
           OR op.thread_terminal_intent_generation IS DISTINCT FROM owner_row.runtime_generation
           OR op.provision_generation IS DISTINCT FROM source.provision_generation
           OR op.vm_uid IS DISTINCT FROM source.observed_vm_uid
           OR op.pvc_uid IS DISTINCT FROM source.observed_pvc_uid
           -- A wake that has begun made no VM.
           OR EXISTS (SELECT 1 FROM public.vm_creation_retries r
               WHERE r.owner_kind='thread' AND r.thread_id=owner_row.id
                 AND r.provision_generation=op.wake_generation AND r.state<>'settled') THEN
            RETURN NULL;
        END IF;
    ELSE
        -- Awake: the captured VM is the one that this sleep's wake made.
        SELECT * INTO op FROM public.vm_idle_operations o
         WHERE o.id=source.thread_wake_operation_id
           AND o.owner_kind='thread' AND o.owner_id=owner_row.id AND o.release_kind='pinned_thread'
           AND o.phase='ready' AND o.closed_at IS NOT NULL AND o.wake_ready_at IS NOT NULL
           AND o.stop_verified_at IS NOT NULL AND o.thread_agent_stop_verified_at IS NOT NULL
           AND o.wake_generation=source.provision_generation
           AND o.wake_request_id=source.request_id
           AND o.pvc_uid=source.observed_pvc_uid AND source.expected_pvc_uid=o.pvc_uid
           AND o.thread_wake_ready_identity->>'vm_uid'=source.observed_vm_uid::text;
        IF NOT FOUND THEN RETURN NULL; END IF;
    END IF;

    digest := 'sha256:' || encode(sha256(convert_to(format(
        '{"owner_id":"%s","owner_kind":"thread","provision_generation":"%s","purge_disk":true,"pvc_uid":"%s","resource":"vm_workspace","source":"pinned_thread_retirement","vm_uid":"%s"}',
        owner_row.id,source.provision_generation,source.observed_pvc_uid,source.observed_vm_uid
    ),'UTF8')),'hex');
    SELECT * INTO purge FROM public.vm_workspace_cleanup_admissions c
        WHERE c.owner_kind='thread' AND c.owner_id=owner_row.id
          AND c.pvc_uid=source.observed_pvc_uid AND c.source='pinned_thread_retirement'
          AND c.intent_digest=digest AND c.completed_at IS NOT NULL AND c.outcome='completed';
    IF NOT FOUND
       OR EXISTS (SELECT 1 FROM public.vm_creation_retries r
           WHERE r.owner_kind='thread' AND r.thread_id=owner_row.id AND r.state<>'succeeded'
             -- A wake that was withdrawn before it made a VM.
             AND NOT (r.state='settled' AND r.thread_wake_operation_id IS NOT NULL
                 AND r.reason IN ('creation_never_issued','creation_disposed')
                 AND r.observed_vm_uid IS NULL
                 AND NOT EXISTS (SELECT 1 FROM public.vm_creation_effects e
                     WHERE e.request_id=r.request_id AND e.effect_kind='vm' AND e.state<>'rejected'))
             AND NOT EXISTS (SELECT 1 FROM public.vm_thread_retained_resume_terminals t
                 WHERE t.operation_id=r.thread_retained_resume_id AND t.source_request_id=r.request_id
                   AND t.source_terminal_evidence=public.vm_thread_retained_source_snapshot(r)))
       OR EXISTS (SELECT 1 FROM public.vm_creation_effects e
           JOIN public.vm_creation_retries r USING(request_id)
           WHERE r.owner_kind='thread' AND r.thread_id=owner_row.id AND e.state='issued')
       OR EXISTS (SELECT 1 FROM public.vm_resource_reservations v
           JOIN public.vm_creation_retries r USING(request_id)
           WHERE r.owner_kind='thread' AND r.thread_id=owner_row.id AND v.state<>'released')
       OR EXISTS (SELECT 1 FROM public.vm_resource_waiters w
           WHERE w.owner_kind='thread' AND w.thread_id=owner_row.id AND w.state NOT IN ('released','cancelled'))
       OR EXISTS (SELECT 1 FROM public.vm_workspace_cleanup_admissions c
           WHERE c.owner_kind='thread' AND c.owner_id=owner_row.id AND c.completed_at IS NULL) THEN
        RETURN NULL;
    END IF;
    RETURN jsonb_build_object('version',5,'kind','idle_vm_cleanup',
        'request_id',source.request_id,'cleanup_admission_id',purge.id,
        'idle_operation_id',op.id,
        'idle_stop',jsonb_build_object('provision_generation',op.provision_generation,
            'vm_uid',op.vm_uid,'pvc_uid',op.pvc_uid,'stop_evidence',op.stop_evidence,
            'agent_stop_evidence',op.thread_agent_stop_evidence),
        'runtime_generation',owner_row.runtime_generation,'retirement_token',owner_row.runtime_retirement_token,
        'source_evidence',public.vm_thread_retained_source_snapshot(source),
        'purge_admission',to_jsonb(purge),
        'local_quiescence',owner_row.runtime_retirement_local_quiescence,
        'external_cleanup',owner_row.runtime_retirement_external_cleanup);
END;
$$;

-- 0319's body, and that one asked last.

CREATE OR REPLACE FUNCTION public.vm_thread_creation_delete_evidence(owner_row public.threads) RETURNS jsonb
    LANGUAGE plpgsql
    AS $$
DECLARE evidence jsonb;
BEGIN
    evidence := public.vm_thread_creation_quota_delete_evidence(owner_row);
    IF evidence IS NOT NULL THEN RETURN evidence; END IF;
    evidence := public.vm_thread_creation_nonquota_delete_evidence(owner_row);
    IF evidence IS NOT NULL THEN RETURN evidence; END IF;
    RETURN public.vm_thread_creation_idle_delete_evidence(owner_row);
END;
$$;

-- 0529's body. What the proof itself leaves behind does not speak against it: its
-- finished clean-up, the controller's part of that, and the disk that the failed
-- creation had reserved and gave up.

CREATE OR REPLACE FUNCTION public.pinned_vm_bound_no_vm_obligations_absent(p_thread uuid, p_runtime uuid, p_agent uuid, p_pod_uid text) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT NOT EXISTS (SELECT 1 FROM public.vm_creation_retries r
                        WHERE r.owner_kind='thread' AND r.thread_id=p_thread)
       AND NOT EXISTS (SELECT 1 FROM public.vm_resource_waiters w
                        WHERE w.owner_kind='thread' AND w.thread_id=p_thread)
       AND NOT EXISTS (SELECT 1 FROM public.vm_thread_creation_owners o
                        WHERE o.thread_id=p_thread)
       AND NOT EXISTS (SELECT 1 FROM public.vm_thread_retained_resumes r
                        WHERE r.thread_id=p_thread)
       AND NOT EXISTS (SELECT 1 FROM public.vm_idle_operations i
                        WHERE i.owner_kind='thread' AND i.owner_id=p_thread)
       AND NOT EXISTS (SELECT 1 FROM public.vm_idle_access_leases l
                        WHERE l.owner_kind='thread' AND l.owner_id=p_thread)
       AND NOT EXISTS (SELECT 1 FROM public.vm_workspace_recoveries r
                        WHERE r.owner_kind='thread' AND r.owner_id=p_thread)
       AND NOT EXISTS (SELECT 1 FROM public.vm_resource_thread_cleanup_authorities a
                        WHERE a.thread_id=p_thread)
       AND NOT EXISTS (SELECT 1 FROM public.vm_workspace_cleanup_admissions a
                        WHERE a.owner_kind='thread' AND a.owner_id=p_thread
                          AND NOT (a.completed_at IS NOT NULL AND (a.source IN
                                ('legacy_thread_vm_absence','controller_rootdisk_delete')
                              OR a.outcome='abandoned' AND a.source IN
                                ('controller_rootdisk_adopt','controller_failed_dv_recreate'))))
       AND NOT EXISTS (SELECT 1 FROM public.thread_workspace_provision_intents i
                        WHERE i.thread_id=p_thread AND
                              (i.runtime_generation=p_runtime OR i.status IN ('planned','revoking')))
       AND NOT EXISTS (SELECT 1 FROM public.thread_agent_pod_provision_intents i
                        WHERE i.thread_id=p_thread AND i.status IN ('planned','revoking'))
       AND NOT EXISTS (SELECT 1 FROM public.srw_execution_specs e
                        JOIN public.srw_execution_workspace_bindings b ON b.execution_id=e.id
                        WHERE e.work_kind='Session' AND e.work_id=p_thread)
       AND NOT EXISTS (SELECT 1 FROM public.thread_input_deliveries d
                        WHERE d.thread_id=p_thread AND d.owner_agent_id=p_agent
                          AND d.owner_pod_uid=p_pod_uid
                          AND d.state IN ('owned','queued','admitted','settled'))
       AND NOT EXISTS (SELECT 1 FROM public.thread_control_requests c
                        WHERE c.thread_id=p_thread AND c.runtime_generation=p_runtime)
       AND NOT EXISTS (SELECT 1 FROM public.thread_permission_requests p
                        WHERE p.thread_id=p_thread AND p.status='pending')
       AND NOT EXISTS (SELECT 1 FROM public.thread_interrupt_requests i
                        WHERE i.thread_id=p_thread AND
                              (i.outcome IS NULL OR (i.outcome='applied' AND
                               NOT (COALESCE(i.result,'{}'::jsonb) ? 'consumed_input_seq'))))
       AND NOT EXISTS (SELECT 1 FROM public.run_queue q
                        WHERE q.unit_id=p_thread AND (q.state<>'done' OR q.leased_by IS NOT NULL))
       AND NOT EXISTS (SELECT 1 FROM public.completion_effects e
                        WHERE (e.scope_id=p_thread OR e.producer_id=p_thread)
                          AND (e.state<>'done' OR e.claimed_by IS NOT NULL));
$$;

COMMIT;
