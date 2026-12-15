-- migration:     0603_drop_automations_officer_role_uniq.notx.sql
-- description:   Remove any index of this name before 0604 builds the exact
--                one: an INVALID shell left by an interrupted build, or an
--                index of another shape. The reviewed clean-up step of 0604.
-- depends-on:    0602_automations_officer_role_dedupe.sql
-- expected:      Usually a no-op. DROP INDEX CONCURRENTLY waits out users of
--                an existing index without blocking writes to automations.
-- locks:         ShareUpdateExclusiveLock only (CONCURRENTLY).
-- transactional: NO (.notx -- DROP INDEX CONCURRENTLY cannot run in a txn)

DROP INDEX CONCURRENTLY IF EXISTS uq_automations_officer_role;
