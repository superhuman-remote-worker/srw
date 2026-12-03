-- migration:     0588_validate_projects_network_tier.sql
-- description:   Validate the projects_network_tier_check constraint 0586
--                added again NOT VALID. The checks on jobs.network_tier and
--                threads.network_tier stay NOT VALID on purpose (see 0586).
-- depends-on:    0587_project_network_tier_follows_the_installation.sql
-- expected:      < 1s. Scans projects (a small table); every row satisfied
--                the previous, narrower check or is NULL.
-- locks:         SHARE UPDATE EXCLUSIVE on projects when it runs on its own;
--                in the usual upgrade the runner applies 0586 to 0588 in one
--                transaction and already holds ACCESS EXCLUSIVE on projects.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE public.projects
    VALIDATE CONSTRAINT projects_network_tier_check;

COMMIT;
