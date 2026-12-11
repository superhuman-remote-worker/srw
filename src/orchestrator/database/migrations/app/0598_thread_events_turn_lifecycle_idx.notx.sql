-- migration:     0598_thread_events_turn_lifecycle_idx.notx.sql
-- description:   A partial covering index over the turn-lifecycle frames of
--                the session journal, for the legion read (GET
--                /api/me/legion). The newest lifecycle frame of a thread's
--                current epoch (is a turn open?) and its newest turn-ending
--                frame across epochs (when did the last turn end?) are each
--                one index probe, instead of a backward walk through an open
--                turn's token frames. The read is correct without the index,
--                only slower. The chat's state snapshot
--                (session_state_snapshot) reads it for its two probes that
--                name their kinds as literals; its open-turn probe binds the
--                kind list as a parameter, and PostgreSQL uses the index for
--                it only when it plans the statement for the bound values.
--                The kind list must stay textually in step with
--                orchestrator.services.session_state_snapshot.TURN_LIFECYCLE_KINDS:
--                a change to either needs a new index migration.
-- depends-on:    0597_jobs_live_top_level_idx.notx.sql
-- expected:      the index is small (a few rows per turn), but the build
--                reads all of thread_events, twice (CONCURRENTLY): one row
--                per streamed frame, kept 7 days (24 h once a session has
--                ended). On a large journal the build may not finish within
--                the 20 s SRW gives an optional index at start
--                (OPTIONAL_INDEX_STATEMENT_TIMEOUT_S, migrate.py): it is then
--                cancelled and logged as "could not be built now", and every
--                later start drops the unfinished index and tries again.
-- locks:         ShareUpdateExclusiveLock; writes remain available
-- transactional: NO
-- runbook:       When the warning comes back at every start, build the index
--                by hand: docs/troubleshooting.md, "The log says an index
--                'could not be built now'".

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_thread_events_turn_lifecycle
    ON public.thread_events (thread_id, epoch DESC, seq DESC) INCLUDE (kind, created_at)
    WHERE kind IN ('turn.started', 'turn.completed', 'turn.error',
                   'turn.interrupted', 'turn.parked', 'ready');
