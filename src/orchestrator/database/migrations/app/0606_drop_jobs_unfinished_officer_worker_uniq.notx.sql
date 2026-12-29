-- migration:     0606_drop_jobs_unfinished_officer_worker_uniq.notx.sql
-- description:   Remove any index of this name before 0607 builds the exact
--                one: an INVALID shell left by an interrupted build, or an
--                index of another shape. The reviewed clean-up step of 0607.
-- depends-on:    0605_jobs_unfinished_officer_worker_dedupe.sql
-- expected:      Usually a no-op. DROP INDEX CONCURRENTLY waits out users of
--                an existing index without blocking ordinary jobs writes.
-- locks:         ShareUpdateExclusiveLock only (CONCURRENTLY).
-- transactional: NO (.notx -- DROP INDEX CONCURRENTLY cannot run in a txn)

DROP INDEX CONCURRENTLY IF EXISTS uq_jobs_unfinished_officer_worker;
