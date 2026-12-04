-- migration:     0586_network_tier_per_job_and_session.sql
-- description:   The workspace network becomes a setting of each job and
--                session, and gains a third value, 'no-internet': the
--                workspace reaches the cluster's own services and nothing on
--                the internet. The project's value becomes the default a job
--                or session starts with unless it chooses otherwise (0587).
--                * projects_network_tier_check is dropped and added again
--                  under the same name with the three names, NOT VALID. One
--                  transaction: no row can be written between the DROP and
--                  the ADD. The new check only widens the old one, so every
--                  row already satisfies it; 0588 validates it.
--                * jobs.network_tier and threads.network_tier hold the
--                  network admission resolved for the job or session, written
--                  once in its INSERT. NULL for every existing row, so this
--                  migration changes nothing a job or session gets.
--                  Their checks are table-level constraints added NOT VALID
--                  and never validated: the runner applies every pending file
--                  in one transaction, so a VALIDATE in the same upgrade
--                  would scan both tables under this file's exclusive locks.
--                  Every old row is NULL and every new write is checked
--                  (0182 and 0265 leave checks on these tables unvalidated
--                  too). A CHECK written inside ADD COLUMN is not an option:
--                  PostgreSQL validates it at once, scanning the table under
--                  the exclusive lock.
-- depends-on:    0585_validate_datasource_tool_name.sql
-- expected:      < 1s. Nullable columns without a default (no rewrite) and
--                NOT VALID checks (no scan).
-- locks:         ACCESS EXCLUSIVE on projects, jobs and threads for the
--                catalog-only changes, each waited for at most 2 s.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE public.projects
    DROP CONSTRAINT IF EXISTS projects_network_tier_check;

ALTER TABLE public.projects
    ADD CONSTRAINT projects_network_tier_check
    CHECK (network_tier IN ('no-internet', 'internet-only', 'home-allowed'))
    NOT VALID;

ALTER TABLE public.jobs
    ADD COLUMN IF NOT EXISTS network_tier TEXT;

ALTER TABLE public.jobs
    ADD CONSTRAINT jobs_network_tier_check
    CHECK (network_tier IN ('no-internet', 'internet-only', 'home-allowed'))
    NOT VALID;

ALTER TABLE public.threads
    ADD COLUMN IF NOT EXISTS network_tier TEXT;

ALTER TABLE public.threads
    ADD CONSTRAINT threads_network_tier_check
    CHECK (network_tier IN ('no-internet', 'internet-only', 'home-allowed'))
    NOT VALID;

COMMENT ON COLUMN public.jobs.network_tier IS
    'Network of the job''s workspace (no-internet, internet-only or '
    'home-allowed): the value admission resolved for the job, written once in '
    'the INSERT that creates it. NULL only for jobs admitted before this '
    'column existed; those follow the project''s network and then the '
    'installation''s default.';

COMMENT ON COLUMN public.threads.network_tier IS
    'Network of the session''s workspace (no-internet, internet-only or '
    'home-allowed): the value admission resolved for the session, written once '
    'in the INSERT that creates it. NULL only for sessions admitted before '
    'this column existed; those follow the project''s network and then the '
    'installation''s default.';

COMMIT;
