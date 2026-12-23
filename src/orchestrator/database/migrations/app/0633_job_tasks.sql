-- migration:     0633_job_tasks.sql
-- description:   The list of steps a job keeps for itself (the `tasks` tool
--                group), one list per job, like thread_session_tasks for a
--                session. A table of its own rather than an owner column on
--                that one: the foreign key deletes the list with the job, and
--                an agent image from before this keeps writing the session
--                table in the shape it knows.
-- depends-on:    0614_validate_cortecs_provider.sql
-- expected:      < 1s. One new empty table and its primary key.
-- locks:         AccessExclusiveLock on the new table; ShareRowExclusiveLock
--                on jobs for the foreign key, held for the transaction.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout                        = '2s';
SET LOCAL statement_timeout                   = '10min';
SET LOCAL idle_in_transaction_session_timeout = '5min';
SET LOCAL timezone                            = 'UTC';

CREATE TABLE job_tasks (
    job_id       UUID        NOT NULL
        REFERENCES jobs(id) ON DELETE CASCADE,
    task_number  INTEGER     NOT NULL,
    description  TEXT        NOT NULL,
    status       TEXT        NOT NULL DEFAULT 'pending',
    priority     TEXT        NOT NULL DEFAULT 'medium',
    notes        TEXT        NOT NULL DEFAULT '',
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),

    PRIMARY KEY (job_id, task_number),
    CONSTRAINT job_tasks_number_positive
        CHECK (task_number > 0),
    CONSTRAINT job_tasks_description_nonempty
        CHECK (btrim(description) <> ''),
    CONSTRAINT job_tasks_status_value
        CHECK (status IN ('pending', 'in_progress', 'completed')),
    CONSTRAINT job_tasks_priority_value
        CHECK (priority IN ('high', 'medium', 'low')),
    CONSTRAINT job_tasks_completion_shape
        CHECK (
            (status = 'completed' AND completed_at IS NOT NULL)
            OR (status <> 'completed' AND completed_at IS NULL)
        )
);

COMMENT ON TABLE job_tasks IS
    'The job''s own list of steps, written by the agent''s task tools and read '
    'by the job view. The runtime hydrates it whenever it sets up the job''s '
    'tools; task_number is rendered as task_<N> and is allocated while the job '
    'row is locked.';

COMMIT;
