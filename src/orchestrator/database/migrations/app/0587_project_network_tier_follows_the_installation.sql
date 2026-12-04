-- migration:     0587_project_network_tier_follows_the_installation.sql
-- description:   A project's network becomes optional. projects.network_tier
--                loses its default and its NOT NULL; NULL means the
--                installation's default (the Helm chart's
--                workspace.defaults.network). Projects stored as
--                'internet-only', the old column default, become NULL: every
--                installation's default is 'internet-only', so their
--                effective network does not change, and from now on they
--                follow the installation's default. A stored 'home-allowed'
--                is a choice someone made and stays.
--                squawk's ban-drop-not-null is excluded for this file in
--                .squawk.toml: the rule protects clients that assume a value,
--                and every reader of this column, in this release and in the
--                previous one, treats NULL as the installation's default.
-- depends-on:    0586_network_tier_per_job_and_session.sql
-- expected:      < 1s. DROP DEFAULT and DROP NOT NULL are catalog-only; the
--                UPDATE rewrites the projects still on 'internet-only' (a
--                small table) and moves their updated_at through the
--                table's trigger.
-- locks:         ACCESS EXCLUSIVE on projects for the two ALTERs, waited for
--                at most 2 s; row locks on the updated projects.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE public.projects
    ALTER COLUMN network_tier DROP DEFAULT;

ALTER TABLE public.projects
    ALTER COLUMN network_tier DROP NOT NULL;

UPDATE public.projects
   SET network_tier = NULL
 WHERE network_tier = 'internet-only';

COMMENT ON COLUMN public.projects.network_tier IS
    'Default network for the project''s jobs and sessions (no-internet, '
    'internet-only or home-allowed); a job or session may choose otherwise, '
    'and its own resolved value is jobs.network_tier / threads.network_tier. '
    'NULL means the installation''s default. Set through the project''s '
    'settings.';

COMMIT;
