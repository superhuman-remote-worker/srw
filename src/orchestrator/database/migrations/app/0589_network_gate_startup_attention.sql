-- migration:     0589_network_gate_startup_attention.sql
-- description:   A container workspace runs nothing of its own until its
--                start-up check (the canary-wait init container) has seen
--                its NetworkPolicy in force. A Pod that fails the check is
--                recorded as start-up attention with one of two new reasons,
--                for job and session owners alike and never with an exit
--                code: network_policy_unenforced (the cluster did not
--                enforce the policy in time) and network_gate_unreachable
--                (the check could not reach the start-up probe on its
--                node). managed_workspace_startup_stage_shape_check_v3 is
--                the v2 shape (0550) with the two reasons, added NOT VALID;
--                v2 is dropped in the same transaction, so no row is written
--                between the two, and 0590 validates v3. Every row already
--                satisfies it: v3 only widens v2, and the new column is NULL.
--                startup_network_verified_at records when the Pod's check
--                passed (canary-wait's finish), written with its first
--                Ready; NULL for a Pod without the check, and v3 allows it
--                only once a first Ready is recorded.
-- depends-on:    0588_validate_projects_network_tier.sql
-- expected:      < 1s. A nullable column without a default (no rewrite) and
--                a NOT VALID check swap (no scan); no backfill.
-- locks:         ACCESS EXCLUSIVE on
--                managed_repository_workspace_creation_reservations for the
--                catalog-only changes, waited for at most 2 s.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE public.managed_repository_workspace_creation_reservations
    ADD COLUMN IF NOT EXISTS startup_network_verified_at TIMESTAMPTZ;

-- The 0550 shape, plus readiness/attention with network_policy_unenforced
-- and network_gate_unreachable, and the check's pass time only after a
-- first Ready.
ALTER TABLE public.managed_repository_workspace_creation_reservations
    ADD CONSTRAINT managed_workspace_startup_stage_shape_check_v3 CHECK (COALESCE(
        ((startup_protocol_version IS NULL
          AND startup_stage IS NULL AND startup_state IS NULL
          AND startup_reason_code IS NULL AND scheduled_at IS NULL
          AND startup_first_ready_at IS NULL AND ready_budget_seconds IS NULL
          AND pull_budget_seconds IS NULL AND ssh_budget_seconds IS NULL
          AND startup_attention_at IS NULL)
         OR
         (startup_protocol_version = 1
          AND owner_kind IN ('job', 'thread')
          AND scope = 'workspace_container' AND operation_kind = 'create'
          AND runtime_incarnation IS NOT NULL AND pod_uid = runtime_incarnation
          AND (
              (startup_stage = 'scheduling'
               AND startup_state IN ('observing', 'waiting_capacity')
               AND ((startup_state = 'observing'
                     AND startup_reason_code IN ('observation_pending', 'scheduling_other'))
                    OR (startup_state = 'waiting_capacity'
                        AND startup_reason_code IN
                            ('scheduler_unschedulable', 'insufficient_capacity')))
               AND scheduled_at IS NULL AND startup_first_ready_at IS NULL
               AND ready_budget_seconds IS NULL AND pull_budget_seconds IS NULL
               AND ssh_budget_seconds IS NULL AND startup_attention_at IS NULL)
              OR
              (startup_stage = 'readiness'
               AND ((startup_state = 'starting' AND startup_reason_code = 'scheduled'
                     AND startup_attention_at IS NULL)
                    OR (startup_state = 'attention'
                        AND startup_reason_code IN
                            ('invalid_image', 'invalid_configuration',
                             'pull_deadline', 'readiness_deadline', 'ssh_deadline',
                             'container_exited', 'network_policy_unenforced',
                             'network_gate_unreachable')
                        AND startup_attention_at IS NOT NULL))
               AND scheduled_at IS NOT NULL
               AND ready_budget_seconds >= 0.000001
               AND ready_budget_seconds < 31536000
               AND (pull_budget_seconds IS NULL OR
                    (pull_budget_seconds >= 0.000001
                     AND pull_budget_seconds < 31536000))
               AND ssh_budget_seconds >= 0.000001
               AND ssh_budget_seconds < 31536000
               AND (startup_first_ready_at IS NULL OR
                    (startup_first_ready_at >= scheduled_at
                     AND startup_first_ready_at <= scheduled_at +
                         make_interval(secs => GREATEST(
                             ready_budget_seconds, COALESCE(pull_budget_seconds, 0)))))))))
        AND (startup_exit_code IS NULL
             OR startup_reason_code IS NOT DISTINCT FROM 'container_exited')
        AND (startup_reason_code IS DISTINCT FROM 'container_exited'
             OR (startup_first_ready_at IS NULL AND startup_exit_code IS NOT NULL))
        AND (startup_network_verified_at IS NULL
             OR startup_first_ready_at IS NOT NULL),
        FALSE))
    NOT VALID;

ALTER TABLE public.managed_repository_workspace_creation_reservations
    DROP CONSTRAINT managed_workspace_startup_stage_shape_check_v2;

COMMENT ON COLUMN public.managed_repository_workspace_creation_reservations.startup_network_verified_at IS
    'When this Pod''s start-up check (canary-wait) saw its NetworkPolicy in force, written with the first Ready. NULL: a Pod without the check, or not Ready yet.';

COMMIT;
