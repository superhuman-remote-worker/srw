-- migration:     0598_thread_events_turn_lifecycle_idx.notx.sql
-- description:   A partial covering index over the turn-lifecycle frames of
--                the session journal, for the legion read (GET
--                /api/me/legion) and the chat's own snapshot. The newest
--                lifecycle frame of a thread's current epoch (is a turn
--                open?) and its newest turn-ending frame across epochs (when
--                did the last turn end?) are each one index probe, instead of
--                a backward walk through an open turn's token frames. The
--                kind list must stay textually in step with
--                orchestrator.services.session_state_snapshot.TURN_LIFECYCLE_KINDS:
--                a change to either needs a new index migration.
-- depends-on:    0597_jobs_live_top_level_idx.notx.sql
-- expected:      short; a few rows per turn (thread_events keeps 7 days)
-- locks:         ShareUpdateExclusiveLock; writes remain available
-- transactional: NO

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_thread_events_turn_lifecycle
    ON public.thread_events (thread_id, epoch DESC, seq DESC) INCLUDE (kind, created_at)
    WHERE kind IN ('turn.started', 'turn.completed', 'turn.error',
                   'turn.interrupted', 'turn.parked', 'ready');
