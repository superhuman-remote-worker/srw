-- migration:     0595_stateless_suspended_workspace_terminal_projection.sql
-- description:   A stateless Session whose workspace an idle release put to
--                sleep can reach its terminal status (End and Delete). Its
--                projection is `suspended` with the restore marker, a
--                settled `suspended` cleanup and a process-zero receipt: the
--                Pod is gone, its home folder is in S3. Becoming `ended`
--                admitted the terminal intent and then rewrote the projection
--                to `retiring_process_zero`, which the guard refuses for a
--                settled retired runtime
--                (managed_repository_retired_workspace_runtime_reactivation),
--                so End and Delete of an asleep Session failed. The thread
--                counterpart of 0592:
--                * cancel_workspace_creation_on_terminal_owner_transition:
--                  for exactly that projection of a stateless thread becoming
--                  `ended`, write `deleted` with the same UID and drop
--                  `suspended_at`; the restore marker stays, because Resume
--                  restores the Session from that snapshot. The terminal
--                  intent is admitted as before (`preserve` for End,
--                  `terminal_reclaim` for Delete).
--                * prevent_retired_workspace_runtime_rebinding: authorize
--                  exactly that move (suspended -> deleted, same UID, the
--                  rest of the envelope equal, the marker set, a thread
--                  becoming `ended`, a settled `suspended` cleanup with a
--                  receipt, an unsettled `deleted` intent for the UID). Jobs
--                  keep 0592's exception unchanged.
-- depends-on:    0594_workspace_access_leases.sql
-- expected:      < 5s. Function replacement only; no row backfill.
-- locks:         Function-catalog lock only; installed row triggers remain.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '30s';

CREATE OR REPLACE FUNCTION public.cancel_workspace_creation_on_terminal_owner_transition() RETURNS trigger
    LANGUAGE plpgsql
    AS $_$
DECLARE
    source_kind TEXT;
    source_state JSONB;
    state_key TEXT;
    reservation RECORD;
    rotated_token BIGINT;
    thread_terminal_token BIGINT;
    locked_queue_token BIGINT;
    thread_terminal_reclaim BOOLEAN := FALSE;
    desired_resource_policy TEXT;
    scope_name TEXT;
    runtime_state JSONB;
    runtime_uid TEXT;
    inserted_cleanup UUID;
BEGIN
    IF NEW.status IS NOT DISTINCT FROM OLD.status OR NOT (
        (TG_TABLE_NAME = 'jobs' AND NEW.status::TEXT IN (
            'completed', 'failed', 'cancelled'
        ))
        OR (TG_TABLE_NAME = 'threads' AND NEW.status::TEXT = 'ended')
    ) THEN
        RETURN NEW;
    END IF;

    IF TG_TABLE_NAME = 'threads' AND NEW.execution_lane = 'pinned' THEN
        RETURN NEW;
    END IF;

    source_kind := CASE WHEN TG_TABLE_NAME = 'jobs' THEN 'job' ELSE 'thread' END;
    source_state := CASE WHEN TG_TABLE_NAME = 'jobs'
        THEN COALESCE(to_jsonb(NEW) -> 'context', '{}'::JSONB)
        ELSE COALESCE(to_jsonb(NEW) -> 'metadata', '{}'::JSONB)
    END;

    -- Do not wait while the row-update already owns the owner lock: an
    -- external creator holds the matching session lock and must reacquire the
    -- owner row to persist its exact observed UID, so blocking here would
    -- deadlock.  A terminal writer instead acquires the same domain with a
    -- non-blocking transaction lock or fails atomically and retries after the
    -- bounded, joined Kubernetes mutation completes.  All token rotation and
    -- cancellation below therefore occur under the shared owner/scope guard.
    IF NOT pg_try_advisory_xact_lock(hashtextextended(
        'workspace_runtime_mutation:' || source_kind || ':'
            || NEW.id::TEXT || ':workspace_container', 0
    )) THEN
        RAISE EXCEPTION USING
            ERRCODE = '40001',
            MESSAGE = 'Workspace mutation is still in progress';
    END IF;
    IF source_kind = 'job' AND NOT pg_try_advisory_xact_lock(hashtextextended(
        'workspace_runtime_mutation:' || source_kind || ':'
            || NEW.id::TEXT || ':ide', 0
    )) THEN
        RAISE EXCEPTION USING
            ERRCODE = '40001',
            MESSAGE = 'IDE mutation is still in progress';
    END IF;
    IF source_kind = 'thread'
       AND (source_state #>> ARRAY[
           '_stateless_claim_retirement', 'permanent'
       ]) = 'true' THEN
        BEGIN
            thread_terminal_token := (
                source_state #>> ARRAY[
                    '_stateless_claim_retirement', 'terminal_token'
                ]
            )::BIGINT;
        EXCEPTION WHEN invalid_text_representation OR numeric_value_out_of_range THEN
            thread_terminal_token := NULL;
        END;
        IF thread_terminal_token IS NOT NULL AND thread_terminal_token > 0 THEN
            SELECT lease_token
              INTO locked_queue_token
              FROM public.run_queue
             WHERE unit_id = NEW.id
               AND unit_kind = 'session_turn'
               AND state = 'done'
               AND lease_token = thread_terminal_token
               AND leased_by IS NULL
             FOR UPDATE;
            thread_terminal_reclaim := locked_queue_token IS NOT NULL;
        END IF;
    END IF;

    -- A terminal owner cannot admit or continue post-create restore work.
    -- Clearing the lease under the owner-row lock makes the running claimant's
    -- next renewal fail; the settled creation receipt remains as exact-B
    -- evidence for subsequent cleanup.
    UPDATE public.managed_repository_workspace_creation_reservations
       SET restore_work_claimed_by = NULL,
           restore_work_claim_expires_at = NULL,
           restore_work_next_attempt_at = now()
     WHERE owner_kind = source_kind
       AND owner_id = NEW.id
       AND operation_kind = 'restore'
       AND result_kind = 'settled'
       AND restore_work_completed_at IS NULL;

    FOR reservation IN
        SELECT *
          FROM public.managed_repository_workspace_creation_reservations
         WHERE owner_kind = source_kind
           AND owner_id = NEW.id
           AND settled_at IS NULL
         ORDER BY scope
         FOR UPDATE
    LOOP
        desired_resource_policy := CASE
            WHEN reservation.scope = 'workspace_container'
                 AND (
                     source_kind = 'job'
                     OR (source_kind = 'thread' AND thread_terminal_reclaim)
                 )
            THEN 'terminal_reclaim'
            ELSE 'preserve'
        END;
        IF reservation.phase = 'reserved'
           AND reservation.external_mutation_started_at IS NULL THEN
            UPDATE public.managed_repository_workspace_creation_reservations
               SET cancel_requested_at = now(),
                   cancel_target_disposition = CASE
                       WHEN reservation.scope = 'ide' THEN 'deleted'
                       ELSE 'deleted'
                   END,
                   cancel_resource_policy = desired_resource_policy,
                   cancel_snapshot_restore_required = FALSE,
                   settled_at = now(),
                   phase = 'aborted',
                   result_kind = 'aborted'
             WHERE id = reservation.id;
            CONTINUE;
        END IF;

        rotated_token := nextval(
            'public.managed_repository_workspace_creation_claim_seq'
        );
        UPDATE public.managed_repository_workspace_creation_reservations
           SET cancel_requested_at = COALESCE(cancel_requested_at, now()),
               cancel_target_disposition = 'deleted',
               cancel_resource_policy = desired_resource_policy,
               cancel_suspended_at = NULL,
               cancel_snapshot_restore_required = FALSE,
               claimed_by = 'terminal-owner-transition',
               claim_token = rotated_token,
               expires_at = GREATEST(
                   now() + INTERVAL '1 millisecond',
                   created_at + INTERVAL '1 millisecond'
               ),
               attempts = attempts + 1,
               next_attempt_at = now()
         WHERE id = reservation.id;

        state_key := CASE WHEN reservation.scope = 'ide'
            THEN 'ide_session' ELSE 'workspace_container' END;
        IF reservation.runtime_incarnation IS NOT NULL
           AND source_state #>> ARRAY[
               state_key, '_runtime_incarnation'
           ] = reservation.runtime_incarnation::TEXT
           AND source_state #>> ARRAY[
               state_key, '_creation_reservation_id'
           ] = reservation.id::TEXT
           AND source_state #>> ARRAY[
               state_key, '_creation_claim_token'
           ] = reservation.claim_token::TEXT THEN
            source_state := jsonb_set(
                source_state,
                ARRAY[state_key, '_creation_claim_token'],
                to_jsonb(rotated_token::TEXT),
                FALSE
            );
        END IF;
    END LOOP;

    -- Class-A terminal state is also the durable cleanup admission point for
    -- a runtime whose creation generation already settled.  The trigger does
    -- not claim external work; it freezes the exact UID and leaves resource
    -- capture/deletion to the guarded reconciler.
    FOR scope_name, state_key IN
        SELECT * FROM (VALUES
            ('workspace_container'::TEXT, 'workspace_container'::TEXT),
            ('ide'::TEXT, 'ide_session'::TEXT)
        ) AS scopes(scope_name, state_key)
    LOOP
        IF source_kind = 'thread' AND scope_name = 'ide' THEN
            CONTINUE;
        END IF;
        runtime_state := source_state -> state_key;
        IF jsonb_typeof(runtime_state) <> 'object'
           OR (scope_name = 'workspace_container'
               AND runtime_state ->> 'provisioner' <> 'k8s')
           OR (scope_name = 'ide'
               AND runtime_state ->> 'restore_type' <> 'k8s_container') THEN
            CONTINUE;
        END IF;
        runtime_uid := runtime_state ->> '_runtime_incarnation';
        IF runtime_uid IS NULL
           OR runtime_uid !~* '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' THEN
            CONTINUE;
        END IF;
        desired_resource_policy := CASE
            WHEN source_kind = 'job' THEN 'terminal_reclaim'
            WHEN scope_name = 'workspace_container' AND thread_terminal_reclaim
                THEN 'terminal_reclaim'
            ELSE 'preserve'
        END;
        inserted_cleanup := NULL;

        -- A terminal Class-A transition must not lose to a cleanup generation
        -- admitted just before it took the owner lock.  Promote that exact
        -- live-runtime generation in place; the one-active-per-scope index
        -- then remains the serialization backstop.  Ambiguous discovery is
        -- now exact because the owner projection supplies the immutable UID.
        UPDATE public.managed_repository_workspace_cleanup_intents
           SET intent_source = 'current',
               admission_source = 'explicit',
               target_disposition = 'deleted',
               resource_policy = desired_resource_policy,
               reclaim_shared_resources = (
                   scope_name = 'workspace_container'
                   AND desired_resource_policy = 'terminal_reclaim'
               ),
               lifecycle_fingerprint = lifecycle_fingerprint
                   || jsonb_build_object(
                       'owner_status', NEW.status::TEXT,
                       'runtime_status', COALESCE(
                           runtime_state ->> 'status', ''
                       ),
                       'admitted_by', 'terminal_owner_transition'
                   ),
               terminal_queue_token = CASE
                   WHEN source_kind = 'thread' THEN locked_queue_token
                   ELSE 0
               END,
               suspended_at = NULL,
               snapshot_restore_required = FALSE,
               phase = CASE WHEN phase = 'ambiguous'
                   THEN 'prepared' ELSE phase END,
               next_attempt_at = now()
         WHERE owner_kind = source_kind
           AND owner_id = NEW.id
           AND scope = scope_name
           AND runtime_incarnation::TEXT = runtime_uid
           AND settled_at IS NULL
        RETURNING id INTO inserted_cleanup;

        IF inserted_cleanup IS NULL THEN
        INSERT INTO public.managed_repository_workspace_cleanup_intents (
            owner_kind, owner_id, thread_runtime_generation,
            scope, runtime_incarnation,
            intent_source, admission_source, target_disposition,
            resource_policy, reclaim_shared_resources,
            lifecycle_fingerprint, terminal_queue_token, pod_uid,
            capture_complete, snapshot_restore_required, phase
        ) VALUES (
            source_kind, NEW.id,
            CASE WHEN source_kind = 'thread'
                 THEN (to_jsonb(NEW) ->> 'runtime_generation')::UUID
                 ELSE NULL END,
            scope_name, runtime_uid::UUID,
            'current', 'explicit', 'deleted', desired_resource_policy,
            (scope_name = 'workspace_container'
                AND desired_resource_policy = 'terminal_reclaim'),
            jsonb_build_object(
                'owner_status', NEW.status::TEXT,
                'runtime_status', COALESCE(runtime_state ->> 'status', ''),
                'admitted_by', 'terminal_owner_transition'
            ),
            CASE WHEN source_kind = 'thread' THEN locked_queue_token ELSE 0 END,
            runtime_uid::UUID, FALSE, FALSE, 'prepared'
        ) ON CONFLICT (
            owner_kind, owner_id, scope, runtime_incarnation,
            target_disposition, resource_policy
        ) DO NOTHING
        RETURNING id INTO inserted_cleanup;
        END IF;

        -- A Job workspace an idle release put to sleep (0592) already
        -- reached process zero: its Pod is gone and its workspace is in S3.
        -- Admit its terminal storage intent above and project it `deleted`
        -- with the same UID; it never comes back, so the restore marker and
        -- the release time go. context.snapshot is not touched.
        IF source_kind = 'job'
           AND scope_name = 'workspace_container'
           AND runtime_state ->> 'status' = 'suspended'
           AND public.managed_repository_workspace_has_process_zero_receipt(
               source_kind, NEW.id, scope_name, runtime_uid
           )
           AND public.managed_repository_workspace_cleanup_projection_is_settled(
               source_kind, NEW.id, scope_name, runtime_uid,
               runtime_uid, 'suspended'
           ) THEN
            runtime_state := jsonb_set(
                runtime_state - ARRAY['_snapshot_restore_required', 'suspended_at'],
                ARRAY['status'], to_jsonb('deleted'::TEXT), TRUE
            );
            source_state := jsonb_set(
                source_state, ARRAY[state_key], runtime_state, TRUE
            );
            CONTINUE;
        END IF;

        -- A stateless Session's workspace an idle release put to sleep
        -- (0595) reached process zero the same way. Admit its terminal
        -- storage intent above and project it `deleted` with the same UID.
        -- A Session can be resumed, so the restore marker stays: it says the
        -- files are in the snapshot. Only the release time goes.
        IF source_kind = 'thread'
           AND scope_name = 'workspace_container'
           AND to_jsonb(NEW) ->> 'execution_lane' = 'stateless'
           AND NEW.status::TEXT = 'ended'
           AND runtime_state ->> 'status' = 'suspended'
           AND runtime_state -> '_snapshot_restore_required' = 'true'::JSONB
           AND public.managed_repository_workspace_has_process_zero_receipt(
               source_kind, NEW.id, scope_name, runtime_uid
           )
           AND public.managed_repository_workspace_cleanup_projection_is_settled(
               source_kind, NEW.id, scope_name, runtime_uid,
               runtime_uid, 'suspended'
           ) THEN
            runtime_state := jsonb_set(
                runtime_state - 'suspended_at',
                ARRAY['status'], to_jsonb('deleted'::TEXT), TRUE
            );
            source_state := jsonb_set(
                source_state, ARRAY[state_key], runtime_state, TRUE
            );
            CONTINUE;
        END IF;

        IF EXISTS (
            SELECT 1
              FROM public.managed_repository_workspace_cleanup_intents AS intent
             WHERE intent.owner_kind = source_kind
               AND intent.owner_id = NEW.id
               AND intent.scope = scope_name
               AND intent.runtime_incarnation::TEXT = runtime_uid
               AND intent.result_kind IS NULL
        ) AND NOT (
            -- A settled deleted Job runtime already reached process zero.
            -- Admit its new terminal storage intent above, but retain the
            -- immutable retired projection instead of reactivating its UID.
            source_kind = 'job'
            AND scope_name = 'workspace_container'
            AND runtime_state ->> 'status' = 'deleted'
            AND public.managed_repository_workspace_has_process_zero_receipt(
                source_kind, NEW.id, scope_name, runtime_uid
            )
            AND public.managed_repository_workspace_cleanup_projection_is_settled(
                source_kind, NEW.id, scope_name, runtime_uid,
                runtime_uid, 'deleted'
            )
        ) THEN
            runtime_state := jsonb_set(
                runtime_state, ARRAY['status'],
                to_jsonb('retiring_process_zero'::TEXT), TRUE
            );
            source_state := jsonb_set(
                source_state, ARRAY[state_key], runtime_state, TRUE
            );
        END IF;
    END LOOP;

    IF TG_TABLE_NAME = 'jobs' THEN
        NEW := jsonb_populate_record(
            NEW, jsonb_build_object('context', source_state)
        );
    ELSE
        NEW := jsonb_populate_record(
            NEW, jsonb_build_object('metadata', source_state)
        );
    END IF;
    RETURN NEW;
END;
$_$;

CREATE OR REPLACE FUNCTION public.prevent_retired_workspace_runtime_rebinding() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    source_kind TEXT;
    source_id UUID;
    old_state JSONB;
    new_state JSONB;
    scope_name TEXT;
    state_key TEXT;
    old_runtime TEXT;
    new_runtime TEXT;
    old_status TEXT;
    new_status TEXT;
    new_reservation TEXT;
    new_claim_token TEXT;
    old_runtime_state JSONB;
    new_runtime_state JSONB;
    old_envelope JSONB;
    new_envelope JSONB;
    old_identity_envelope JSONB;
    new_identity_envelope JSONB;
    creation_authorized BOOLEAN;
    cancelled_creation_retirement_authorized BOOLEAN;
    uidless_creation_authorized BOOLEAN;
    cleanup_projection_authorized BOOLEAN;
    restore_projection_authorized BOOLEAN;
    cancelled_creation_projection_authorized BOOLEAN;
    cancel_claim_projection_authorized BOOLEAN;
    adoption_reversal_authorized BOOLEAN;
    terminal_cancel_projection_authorized BOOLEAN;
    safe_retirement_projection BOOLEAN;
    terminal_snapshot_projection_authorized BOOLEAN;
    suspended_terminal_projection_authorized BOOLEAN;
    managed_k8s_envelope BOOLEAN;
    uidless_k8s_candidate BOOLEAN;
    initial_uidless_precreate BOOLEAN;
    uidless_precreate_progress BOOLEAN;
    matching_pending BOOLEAN;
    owner_pending BOOLEAN;
    owner_unsettled_receipt BOOLEAN;
    has_receipt BOOLEAN;
    old_settled BOOLEAN;
    new_settled BOOLEAN;
BEGIN
    IF TG_TABLE_NAME = 'threads'
       AND to_jsonb(NEW) ->> 'execution_lane' = 'pinned' THEN
        RETURN NEW;
    END IF;
    source_kind := CASE WHEN TG_TABLE_NAME = 'jobs' THEN 'job' ELSE 'thread' END;
    source_id := NEW.id;
    old_state := CASE
        WHEN TG_OP = 'INSERT' THEN '{}'::JSONB
        WHEN TG_TABLE_NAME = 'jobs'
            THEN COALESCE(to_jsonb(OLD) -> 'context', '{}'::JSONB)
        ELSE COALESCE(to_jsonb(OLD) -> 'metadata', '{}'::JSONB)
    END;
    new_state := CASE
        WHEN TG_TABLE_NAME = 'jobs'
            THEN COALESCE(to_jsonb(NEW) -> 'context', '{}'::JSONB)
        ELSE COALESCE(to_jsonb(NEW) -> 'metadata', '{}'::JSONB)
    END;

    IF source_kind = 'thread'
       AND to_jsonb(NEW) ->> 'execution_lane' = 'stateless'
       AND jsonb_typeof(new_state #> ARRAY[
           'workspace_container', '_runtime_creation'
       ]) = 'object'
       AND new_state #>> ARRAY[
           'workspace_container', '_runtime_creation', 'generation'
       ] IS DISTINCT FROM to_jsonb(NEW) ->> 'runtime_generation' THEN
        RAISE EXCEPTION USING
            ERRCODE = '23514',
            CONSTRAINT = 'stateless_workspace_runtime_generation_mismatch',
            MESSAGE = 'Stateless workspace projection must match the thread runtime generation';
    END IF;

    -- A resumed lite Session's upgrade replaces End's stamp (0558).
    IF source_kind = 'thread' AND TG_OP = 'UPDATE'
       AND public.stateless_lite_upgrade_replaces_end_stamp(
           to_jsonb(OLD), to_jsonb(NEW)
       )
    THEN
        old_state := jsonb_set(old_state, '{workspace_container}', '{}'::JSONB);
    END IF;

    FOREACH scope_name IN ARRAY ARRAY['workspace_container', 'ide'] LOOP
        IF scope_name = 'ide' AND source_kind <> 'job' THEN
            CONTINUE;
        END IF;
        state_key := CASE WHEN scope_name = 'ide' THEN 'ide_session'
                          ELSE 'workspace_container' END;
        old_runtime := old_state #>> ARRAY[state_key, '_runtime_incarnation'];
        new_runtime := new_state #>> ARRAY[state_key, '_runtime_incarnation'];
        old_status := old_state #>> ARRAY[state_key, 'status'];
        -- Restoring the UID of a settled permanent cleanup is a terminal
        -- projection, never a new runtime binding. All other fields and the
        -- current owner/queue/receipt tuple must agree before this exception.
        IF source_kind = 'thread' AND TG_OP = 'UPDATE'
           AND scope_name = 'workspace_container'
           AND to_jsonb(NEW) ->> 'status' = to_jsonb(OLD) ->> 'status'
           AND to_jsonb(NEW) ->> 'status' = 'ended'
           AND to_jsonb(NEW) ->> 'execution_lane' = to_jsonb(OLD) ->> 'execution_lane'
           AND to_jsonb(NEW) ->> 'runtime_generation' = to_jsonb(OLD) ->> 'runtime_generation'
           AND public.stateless_terminal_reclaim_projection_is_authorized(
               source_id, new_runtime, old_state, new_state
           ) THEN
            CONTINUE;
        END IF;
        new_status := new_state #>> ARRAY[state_key, 'status'];
        new_reservation := new_state #>> ARRAY[
            state_key, '_creation_reservation_id'
        ];
        new_claim_token := new_state #>> ARRAY[
            state_key, '_creation_claim_token'
        ];
        old_runtime_state := old_state -> state_key;
        new_runtime_state := new_state -> state_key;
        managed_k8s_envelope := old_runtime IS NOT NULL
            OR new_runtime IS NOT NULL
            OR old_state #>> ARRAY[state_key, '_creation_reservation_id']
                IS NOT NULL
            OR new_reservation IS NOT NULL
            OR (
                scope_name = 'workspace_container'
                AND (
                    old_state #>> ARRAY[state_key, 'provisioner'] = 'k8s'
                    OR new_state #>> ARRAY[state_key, 'provisioner'] = 'k8s'
                )
            )
            OR (
                scope_name = 'ide'
                AND (
                    old_state #>> ARRAY[state_key, 'restore_type'] =
                        'k8s_container'
                    OR new_state #>> ARRAY[state_key, 'restore_type'] =
                        'k8s_container'
                )
            );
        uidless_k8s_candidate := old_runtime IS NULL
            AND jsonb_typeof(old_runtime_state) = 'object'
            AND (
                (
                    scope_name = 'workspace_container'
                    AND (
                        old_runtime_state ->> 'provisioner' = 'k8s'
                        OR (
                            NOT (old_runtime_state ? 'provisioner')
                            AND NOT (old_runtime_state ? 'container_id')
                        )
                    )
                )
                OR (
                    scope_name = 'ide'
                    AND (
                        old_runtime_state ->> 'restore_type' = 'k8s_container'
                        OR (
                            NOT (old_runtime_state ? 'restore_type')
                            AND NOT (old_runtime_state ? 'container_id')
                        )
                    )
                )
            );
        old_envelope := public.managed_repository_workspace_authority_envelope(
            old_state, scope_name
        );
        new_envelope := public.managed_repository_workspace_authority_envelope(
            new_state, scope_name
        );
        old_identity_envelope := old_envelope - ARRAY[
            'status', '_runtime_incarnation', '_creation_reservation_id',
            '_creation_claim_token', '_snapshot_restore_required'
        ];
        new_identity_envelope := new_envelope - ARRAY[
            'status', '_runtime_incarnation', '_creation_reservation_id',
            '_creation_claim_token', '_snapshot_restore_required'
        ];
        creation_authorized := new_runtime IS NOT NULL AND
            public.managed_repository_workspace_creation_is_authorized(
                source_kind, source_id, scope_name, new_runtime,
                new_reservation, new_claim_token
            );
        cancelled_creation_retirement_authorized :=
            TG_OP = 'UPDATE' AND NEW.id = OLD.id
            AND source_kind = 'job'
            AND NEW.status::TEXT = 'cancelled' AND OLD.status::TEXT = 'cancelled'
            AND to_jsonb(NEW) ->> 'execution_lane' = 'stateless'
            AND to_jsonb(OLD) ->> 'execution_lane' = 'stateless'
            AND to_jsonb(NEW) ->> 'assigned_agent_id' IS NULL
            AND to_jsonb(OLD) ->> 'assigned_agent_id' IS NULL
            AND public.managed_repo_cancelled_creation_retirement_is_authorized_now(
                source_kind, source_id, scope_name, old_state, new_state
            );
        uidless_creation_authorized := new_runtime IS NULL AND
            public.managed_repository_workspace_uidless_creation_is_authorized(
                source_kind, source_id, scope_name,
                new_reservation, new_claim_token
            );
        cleanup_projection_authorized := old_runtime IS NOT NULL AND
            public.managed_repo_workspace_cleanup_projection_authorized_now(
                source_kind, source_id, scope_name, old_runtime,
                old_state, new_state
            );
        restore_projection_authorized := new_runtime IS NOT NULL AND
            public.managed_repo_workspace_restore_projection_authorized_now(
                source_kind, source_id, scope_name, new_runtime,
                new_reservation, new_claim_token, old_state, new_state
            );
        cancelled_creation_projection_authorized :=
            public.managed_repo_cancelled_creation_projection_authorized_now(
                source_kind, source_id, scope_name, old_state, new_state
            );
        cancel_claim_projection_authorized :=
            public.managed_repo_cancel_claim_projection_authorized_now(
                source_kind, source_id, scope_name, new_runtime,
                new_reservation, new_claim_token, old_state, new_state
            );
        terminal_cancel_projection_authorized :=
            public.managed_repo_terminal_cancel_projection_authorized_now(
                source_kind, source_id, scope_name, new_runtime,
                new_reservation, new_claim_token, old_state, new_state
            );
        adoption_reversal_authorized := old_runtime IS NOT NULL
            AND new_runtime IS NULL
            AND public.managed_repo_adoption_reversal_authorized_now(
                source_kind, source_id, scope_name, old_runtime,
                old_state, new_state
            );
        safe_retirement_projection := old_runtime IS NOT NULL
            AND new_runtime = old_runtime
            AND new_status = 'retiring_process_zero'
            AND (old_envelope - 'status') = (new_envelope - 'status');
        -- A terminal Job retires the workspace an idle release put to sleep
        -- (0592): its settled `suspended` projection becomes `deleted` with
        -- the same UID while the terminal storage intent for that UID is
        -- pending. Only the status and the dropped restore marker change.
        suspended_terminal_projection_authorized := COALESCE((
            source_kind = 'job'
            AND scope_name = 'workspace_container'
            AND old_status = 'suspended'
            AND new_status = 'deleted'
            AND old_runtime IS NOT NULL
            AND new_runtime = old_runtime
            AND new_envelope = old_envelope || jsonb_build_object(
                'status', 'deleted',
                '_snapshot_restore_required', NULL
            )
            AND NEW.status::TEXT IN ('completed', 'failed', 'cancelled')
            AND public.managed_repository_workspace_has_process_zero_receipt(
                source_kind, source_id, scope_name, old_runtime
            )
            AND public.managed_repository_workspace_cleanup_projection_is_settled(
                source_kind, source_id, scope_name, old_runtime,
                old_runtime, 'suspended'
            )
            AND EXISTS (
                SELECT 1
                  FROM public.managed_repository_workspace_cleanup_intents AS intent
                 WHERE intent.owner_kind = source_kind
                   AND intent.owner_id = source_id
                   AND intent.scope = scope_name
                   AND intent.runtime_incarnation::TEXT = old_runtime
                   AND intent.target_disposition = 'deleted'
                   AND intent.settled_at IS NULL
            )
        ), FALSE);
        -- A stateless Session becoming `ended` retires the workspace an idle
        -- release put to sleep the same way (0595). The restore marker stays
        -- (the Session can be resumed from that snapshot), so only the
        -- status changes in the envelope.
        suspended_terminal_projection_authorized :=
            suspended_terminal_projection_authorized OR COALESCE((
                source_kind = 'thread'
                AND TG_OP = 'UPDATE'
                AND to_jsonb(NEW) ->> 'execution_lane' = 'stateless'
                AND to_jsonb(OLD) ->> 'status' IS DISTINCT FROM 'ended'
                AND to_jsonb(NEW) ->> 'status' = 'ended'
                AND scope_name = 'workspace_container'
                AND old_status = 'suspended'
                AND new_status = 'deleted'
                AND old_runtime IS NOT NULL
                AND new_runtime = old_runtime
                AND old_state #> ARRAY[state_key, '_snapshot_restore_required']
                    = 'true'::JSONB
                AND new_envelope = old_envelope || jsonb_build_object(
                    'status', 'deleted'
                )
                AND public.managed_repository_workspace_has_process_zero_receipt(
                    source_kind, source_id, scope_name, old_runtime
                )
                AND public.managed_repository_workspace_cleanup_projection_is_settled(
                    source_kind, source_id, scope_name, old_runtime,
                    old_runtime, 'suspended'
                )
                AND EXISTS (
                    SELECT 1
                      FROM public.managed_repository_workspace_cleanup_intents AS intent
                     WHERE intent.owner_kind = source_kind
                       AND intent.owner_id = source_id
                       AND intent.scope = scope_name
                       AND intent.runtime_incarnation::TEXT = old_runtime
                       AND intent.target_disposition = 'deleted'
                       AND intent.settled_at IS NULL
                )
            ), FALSE);
        terminal_snapshot_projection_authorized := FALSE;
        IF source_kind = 'thread' AND scope_name = 'workspace_container'
           AND TG_OP = 'UPDATE'
           AND to_jsonb(OLD) ->> 'status' = 'ended'
           AND to_jsonb(NEW) ->> 'status' = 'ended'
           AND to_jsonb(OLD) ->> 'execution_lane' = 'stateless'
           AND to_jsonb(NEW) ->> 'execution_lane' = 'stateless'
           AND old_envelope IS DISTINCT FROM new_envelope THEN
            terminal_snapshot_projection_authorized :=
                public.stateless_terminal_snapshot_flag_projection_authorized(
                    source_id, old_state, new_state
                );
        END IF;
        initial_uidless_precreate := new_runtime IS NULL
            AND new_status IN ('pending', 'creating', 'restoring')
            AND (
                TG_OP = 'INSERT'
                OR old_runtime_state IS NULL
                OR old_runtime_state = '{}'::JSONB
            );
        uidless_precreate_progress := TG_OP = 'UPDATE'
            AND old_runtime IS NULL
            AND new_runtime IS NULL
            AND old_status IN ('pending', 'creating', 'restoring')
            AND new_status IN ('pending', 'creating', 'restoring')
            AND old_identity_envelope = new_identity_envelope;

        IF TG_OP = 'UPDATE'
           AND old_runtime IS NULL
           AND uidless_k8s_candidate
           AND jsonb_typeof(old_runtime_state) = 'object'
           AND old_runtime_state <> '{}'::JSONB
           AND (
               old_identity_envelope IS DISTINCT FROM new_identity_envelope
               OR (
                   old_status IN (
                       'failed', 'deleted', 'retiring_process_zero',
                       'expired', 'cleanup_pending', 'suspended'
                   )
                   AND new_status IN (
                       'pending', 'creating', 'created', 'restoring',
                       'ready', 'active', 'idle'
                   )
               )
           )
           AND NOT creation_authorized
           AND NOT cancelled_creation_retirement_authorized
           AND NOT uidless_creation_authorized
           AND NOT cleanup_projection_authorized
           AND NOT restore_projection_authorized
           AND NOT cancelled_creation_projection_authorized
           AND NOT cancel_claim_projection_authorized
           AND NOT terminal_cancel_projection_authorized
           AND NOT (
               scope_name = 'ide'
               AND public.vm_ide_heartbeat_cleanup_is_authorized(
                   source_kind, source_id, old_state, new_state
               )
           ) THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                CONSTRAINT = CASE WHEN scope_name = 'ide'
                    THEN 'managed_repository_uidless_ide_runtime_transition_forbidden'
                    ELSE 'managed_repository_uidless_workspace_runtime_transition_forbidden' END,
                MESSAGE = 'A non-empty UID-less Kubernetes runtime cannot be recycled without exact authority';
        END IF;

        SELECT
            EXISTS (
                SELECT 1
                  FROM public.managed_repository_workspace_cleanup_intents AS intent
                 WHERE intent.owner_kind = source_kind
                   AND intent.owner_id = source_id
                   AND intent.scope = scope_name
                   AND intent.settled_at IS NULL
            ),
            EXISTS (
                SELECT 1
                  FROM public.managed_repository_workspace_cleanup_intents AS intent
                 WHERE intent.owner_kind = source_kind
                   AND intent.owner_id = source_id
                   AND intent.scope = scope_name
                   AND intent.runtime_incarnation::TEXT = old_runtime
                   AND intent.settled_at IS NULL
            ),
            EXISTS (
                SELECT 1
                  FROM public.managed_repository_process_zero_receipts AS receipt
                 WHERE receipt.owner_kind = source_kind
                   AND receipt.owner_id = source_id
                   AND receipt.provisioner = 'k8s'
                   AND receipt.scope IN (
                       scope_name,
                       CASE WHEN scope_name = 'workspace_container'
                            AND source_kind = 'thread'
                            THEN 'stateless_workspace'
                            ELSE scope_name END
                   )
                   AND NOT EXISTS (
                       SELECT 1
                         FROM public.managed_repository_workspace_cleanup_intents AS intent
                        WHERE intent.owner_kind = source_kind
                          AND intent.owner_id = source_id
                          AND intent.scope = scope_name
                          AND intent.runtime_incarnation::TEXT =
                              receipt.runtime_incarnation
                          AND intent.result_kind IN ('settled', 'superseded')
                   )
            )
          INTO owner_pending, matching_pending, owner_unsettled_receipt;

        IF old_runtime IS NULL AND (owner_pending OR owner_unsettled_receipt)
           AND (
               new_runtime IS DISTINCT FROM old_runtime
               OR new_status IS DISTINCT FROM old_status
           ) THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                CONSTRAINT = CASE WHEN scope_name = 'ide'
                    THEN 'managed_repository_ide_cleanup_in_progress'
                    ELSE 'managed_repository_workspace_cleanup_in_progress' END,
                MESSAGE = 'A Kubernetes runtime may not change before exact cleanup settlement';
        END IF;

        IF old_runtime IS NOT NULL THEN
            has_receipt := public.managed_repository_workspace_has_process_zero_receipt(
                source_kind, source_id, scope_name, old_runtime
            );
            old_settled := public.managed_repository_workspace_cleanup_projection_is_settled(
                source_kind, source_id, scope_name, old_runtime,
                old_runtime, old_status
            );
            new_settled := public.managed_repository_workspace_cleanup_projection_is_settled(
                source_kind, source_id, scope_name, old_runtime,
                new_runtime, new_status
            );

            IF (matching_pending OR (has_receipt AND NOT old_settled))
               AND (
                   new_runtime IS DISTINCT FROM old_runtime
                   OR new_status IS DISTINCT FROM old_status
               )
               AND NOT (
                   matching_pending
                   AND new_runtime = old_runtime
                   AND new_status = 'retiring_process_zero'
               )
               -- 0592: the pending terminal storage intent for this UID is
               -- the one this `deleted` projection moves toward.
               AND NOT suspended_terminal_projection_authorized
               AND NOT new_settled THEN
                RAISE EXCEPTION USING
                    ERRCODE = '23514',
                    CONSTRAINT = CASE WHEN scope_name = 'ide'
                        THEN 'managed_repository_ide_cleanup_in_progress'
                        ELSE 'managed_repository_workspace_cleanup_in_progress' END,
                    MESSAGE = 'A Kubernetes runtime may not change before exact cleanup settlement';
            END IF;

            IF has_receipt AND old_settled
               AND new_runtime = old_runtime
               AND new_status IS DISTINCT FROM old_status
               AND NOT suspended_terminal_projection_authorized THEN
                RAISE EXCEPTION USING
                    ERRCODE = '23514',
                    CONSTRAINT = CASE WHEN scope_name = 'ide'
                        THEN 'managed_repository_retired_ide_runtime_reactivation'
                        ELSE 'managed_repository_retired_workspace_runtime_reactivation' END,
                    MESSAGE = 'A settled retired runtime may not be reactivated';
            END IF;
        END IF;

        IF new_runtime IS DISTINCT FROM old_runtime
           AND new_runtime IS NOT NULL THEN
            IF public.managed_repository_workspace_has_process_zero_receipt(
                source_kind, source_id, scope_name, new_runtime
            ) THEN
                RAISE EXCEPTION USING
                    ERRCODE = '23514',
                    CONSTRAINT = CASE WHEN scope_name = 'ide'
                        THEN 'managed_repository_retired_ide_runtime_rebind'
                        ELSE 'managed_repository_retired_workspace_runtime_rebind' END,
                    MESSAGE = 'A retired Kubernetes runtime may not be rebound';
            END IF;
            IF NOT creation_authorized
               AND NOT cancelled_creation_retirement_authorized THEN
                RAISE EXCEPTION USING
                    ERRCODE = '23514',
                    CONSTRAINT = CASE WHEN scope_name = 'ide'
                        THEN 'managed_repository_ide_creation_reservation_required'
                        ELSE 'managed_repository_workspace_creation_reservation_required' END,
                    MESSAGE = 'A new Kubernetes runtime requires exact creation reservation authority';
            END IF;
        END IF;

        IF managed_k8s_envelope
           AND old_envelope IS DISTINCT FROM new_envelope
           AND NOT creation_authorized
           AND NOT cancelled_creation_retirement_authorized
           AND NOT uidless_creation_authorized
           AND NOT cleanup_projection_authorized
           AND NOT restore_projection_authorized
           AND NOT cancelled_creation_projection_authorized
           AND NOT cancel_claim_projection_authorized
           AND NOT terminal_cancel_projection_authorized
           AND NOT safe_retirement_projection
           AND NOT terminal_snapshot_projection_authorized
           AND NOT suspended_terminal_projection_authorized
           AND NOT adoption_reversal_authorized
           AND NOT initial_uidless_precreate
           AND NOT uidless_precreate_progress THEN
            RAISE EXCEPTION USING
                ERRCODE = '23514',
                CONSTRAINT = CASE WHEN scope_name = 'ide'
                    THEN 'managed_repository_ide_authority_envelope_immutable'
                    ELSE 'managed_repository_workspace_authority_envelope_immutable' END,
                MESSAGE = 'Kubernetes runtime authority fields require exact durable authority';
        END IF;
    END LOOP;
    RETURN NEW;
END;
$$;

COMMIT;
