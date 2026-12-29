-- A lost SMTP acknowledgement must never authorize a second submission.
CREATE TABLE mail_submissions (
    run_id uuid NOT NULL,
    connector_id uuid NOT NULL,
    digest text NOT NULL,
    message_id text NOT NULL,
    permission_call text,
    recipients jsonb NOT NULL,
    subject text NOT NULL,
    attachments jsonb NOT NULL,
    state text NOT NULL CHECK (state IN ('submitting','sent','unknown')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, connector_id, digest),
    UNIQUE (run_id, permission_call)
);
