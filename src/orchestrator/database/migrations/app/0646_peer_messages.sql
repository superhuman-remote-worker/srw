-- migration:     0646_peer_messages.sql
-- description:   Messages between running agents of one project, and the queue
--                a job reads them from.
-- depends-on:    0645_validate_scheduled_jobs_automation.sql
-- expected:      < 1s, a new and empty table.
-- locks:         SHARE ROW EXCLUSIVE on projects for the foreign key, held for
--                the moment the empty table is created.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

-- One foreign key only, to the project. Two agents that write to each other at
-- the same moment would lock each other's rows through keys to jobs and
-- sessions. The sweep settles what is left when one of them is deleted.
CREATE TABLE peer_messages (
    id             uuid PRIMARY KEY,
    kind           text NOT NULL DEFAULT 'message',
    about_id       uuid,
    project_id     uuid NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    sender_kind    text NOT NULL,
    sender_id      uuid NOT NULL,
    sender_label   text NOT NULL,
    recipient_kind text NOT NULL,
    recipient_id   uuid NOT NULL,
    recipient_label text NOT NULL,
    body           text NOT NULL,
    state          text NOT NULL DEFAULT 'sent',
    reason         text,
    created_at     timestamptz NOT NULL DEFAULT now(),
    checked_at     timestamptz,
    settled_at     timestamptz,
    CONSTRAINT peer_messages_kind_check CHECK (kind IN ('message', 'notice')),
    CONSTRAINT peer_messages_about_check CHECK ((kind = 'notice') = (about_id IS NOT NULL)),
    CONSTRAINT peer_messages_sender_kind_check CHECK (sender_kind IN ('session', 'job')),
    CONSTRAINT peer_messages_recipient_kind_check CHECK (recipient_kind IN ('session', 'job')),
    CONSTRAINT peer_messages_state_check CHECK (state IN ('sent', 'delivered', 'not_delivered')),
    CONSTRAINT peer_messages_settled_check CHECK ((state = 'sent') = (settled_at IS NULL))
);

COMMENT ON TABLE peer_messages IS
    'Messages between running agents (list_peers / message_peer). It is the queue a job reads its messages from; a session gets them as input deliveries with the same id. A notice tells a sender that a message was not read, once.';

CREATE INDEX idx_peer_messages_waiting
    ON peer_messages (recipient_id, created_at) WHERE state = 'sent';
CREATE INDEX idx_peer_messages_pair
    ON peer_messages (sender_id, recipient_id, created_at);
CREATE INDEX idx_peer_messages_received
    ON peer_messages (recipient_id, created_at);
CREATE INDEX idx_peer_messages_settled
    ON peer_messages (settled_at) WHERE state <> 'sent';
CREATE INDEX idx_peer_messages_project
    ON peer_messages (project_id);
CREATE UNIQUE INDEX uq_peer_messages_notice
    ON peer_messages (about_id) WHERE about_id IS NOT NULL;

COMMIT;
