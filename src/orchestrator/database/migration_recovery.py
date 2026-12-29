"""Explicit compatibility and recovery contracts for historical migrations.

Successful migration history normally requires a byte-exact file checksum.
A published edit can exceptionally have the same durable effects as the
original file. Such compatibility must pin the filename and both exact hashes;
it never rewrites the ledger, replays applied SQL, or accepts a failed row.

A successful row can also name a file that was published under another name.
That compatibility pins the historical filename, the canonical filename, the
canonical checksum and the exact historical checksums reviewed as the same
statement; it only keeps the historical row from counting as a missing file.
The row stays as recorded, and the canonical file is ordinary: it applies at
its own position under its own name.

A successful row can finally name an unpublished file whose effect published
migrations replaced. That contract pins the historical filename and checksum
and the exact superseding files; while those are on disk with their reviewed
bytes, the row is retained unchanged and nothing replays on its behalf.

Non-transactional DDL can commit its physical side effect before the migration
ledger is updated, or leave an unusable catalog object behind when it fails.
Most such failures still need operator judgement.  The small registry below
lists the concurrent index builds that are retried automatically: a unique
index whose cleanup, replay prerequisite and final catalog shape have all been
reviewed, and a non-unique index that only makes a query faster, whose failure
is recorded and skipped so the next run builds it again.

Keeping these contracts outside the immutable SQL files lets an already-applied
migration gain a recovery path without changing its checksum.  It also avoids
trying to infer safety by parsing arbitrary SQL.
"""

from __future__ import annotations

from dataclasses import dataclass
import re

# A registry entry's index name is the only text a generated clean-up
# statement is built from, so it must be a plain lowercase identifier.
_PLAIN_INDEX_NAME_RE = re.compile(r"[a-z_][a-z0-9_]*")


@dataclass(frozen=True)
class AppliedChecksumCompatibility:
    """One reviewed historical checksum for an exact canonical SQL file."""

    canonical_checksum: str
    historical_checksum: str


# 097b414f2 inserted only comments and a session-local pgvector input cast into
# already-applied vector 0025. Its CREATE FUNCTION bytes and durable effects are
# identical to the original from 734250425 (also shipped in 99169725a). Restore
# the original file; migrate._load_installed_pgvector already loads the library
# on cold upgrade connections. Databases that successfully applied the edited
# artifact retain their actual historical checksum, timestamps, and attribution.
# This exception is directional: only the original exact bytes are canonical.
APPLIED_CHECKSUM_COMPATIBILITIES: dict[str, AppliedChecksumCompatibility] = {
    "0025_knowledge_multi_angle_search.sql": AppliedChecksumCompatibility(
        canonical_checksum=(
            "fc9395f5ca2fd60a48932d8038e92238124ae23d7174d558d22a89a83d791ab8"
        ),
        historical_checksum=(
            "915246808c5714610aeb98faac61d96b5a2a72a81cba26677ba2d9b636325424"
        ),
    ),
}


@dataclass(frozen=True)
class RenamedAppliedMigration:
    """One reviewed successful ledger row whose exact statement has a new name."""

    canonical_filename: str
    checksum: str
    historical_checksums: tuple[str, ...]


# R3.2's claim-less retired-Pod capture (one CREATE OR REPLACE of 0224's
# capture_retired_pinned_agent_pod trigger function; no data) has carried
# three names. The local k3d development database applied it as 0286 from
# 131dd22ee (2026-09-27), and after a manual ledger repair again as 0301 from
# 50d0af34a, whose copy differed only in a rewritten two-line header comment
# (587ed9b5...). Local develop 9270a8aa1 published the original bytes as 0301.
# Upstream then took 0301-0305, so the statement is published as 0306 with the
# bytes first applied (a2d08b52...). Historical rows stay exactly as recorded
# and the canonical file applies at its own position, re-running the same
# statement once: upstream's 0286-0305 neither define that function nor write
# through its trigger, so the replay keeps its identity, owner, privileges and
# trigger binding (tests/test_claimless_retired_agent_pod_upgrade_real_postgres.py).
# Only these names and checksums are accepted; a failed row is not.
RENAMED_APPLIED_MIGRATIONS: dict[str, RenamedAppliedMigration] = {
    "0286_capture_claimless_retired_agent_pod.sql": RenamedAppliedMigration(
        canonical_filename="0306_capture_claimless_retired_agent_pod.sql",
        checksum="a2d08b52d9197d52e43da0859bf328be91c16fbb94feea31c1cdf2e1694bac2e",
        historical_checksums=(
            "a2d08b52d9197d52e43da0859bf328be91c16fbb94feea31c1cdf2e1694bac2e",
        ),
    ),
    "0301_capture_claimless_retired_agent_pod.sql": RenamedAppliedMigration(
        canonical_filename="0306_capture_claimless_retired_agent_pod.sql",
        checksum="a2d08b52d9197d52e43da0859bf328be91c16fbb94feea31c1cdf2e1694bac2e",
        historical_checksums=(
            "a2d08b52d9197d52e43da0859bf328be91c16fbb94feea31c1cdf2e1694bac2e",
            "587ed9b5edc56bd4946cf0637c679eaba1484ce5237da7f45b1873542fe838e5",
        ),
    ),
}


@dataclass(frozen=True)
class SupersededAppliedMigration:
    """One reviewed successful ledger row whose effect published files replaced."""

    checksum: str
    superseded_by: tuple[tuple[str, str], ...]


# R3.2's warm-release validator (0200's validate_thread_agent_warm_binding_protection
# with a `releasing` branch accepted at a deleted owner) was applied locally as
# 0287 (131dd22ee) and as 0302 (50d0af34a, 9270a8aa1), never published. Upstream's
# 0301 fixed the same defect with a fenced `terminal_release` state, and its text
# replacement requires 0200's `releasing` branch. 0300z restores 0200's body
# on exactly this variant before 0301 runs; replaying the R3.2 file after 0301
# would delete the `terminal_release` branch. The row is retained unchanged,
# never replayed, and accepted only while both superseding files are on disk
# with these bytes.
_R32_WARM_VALIDATOR_SUPERSEDED_BY = (
    (
        "0300z_restore_upstream_warm_binding_validator.sql",
        "6591dde15e2619e592579795cb670f111469d940143eeeed3aaf88a7155594ad",
    ),
    (
        "0301_pinned_permanent_warm_release.sql",
        "8a07a05bcf8aeb26a463d85b5a64cfd55f3c8a8f135d477b6067cef687abe9f9",
    ),
)
SUPERSEDED_APPLIED_MIGRATIONS: dict[str, SupersededAppliedMigration] = {
    "0287_permanent_retirement_releases_warm_protection.sql": (
        SupersededAppliedMigration(
            checksum="c8df370587940ecebc93c0c53a4ff48e29e1d761018fb5b78e318321f2be6d8f",
            superseded_by=_R32_WARM_VALIDATOR_SUPERSEDED_BY,
        )
    ),
    "0302_permanent_retirement_releases_warm_protection.sql": (
        SupersededAppliedMigration(
            checksum="c8df370587940ecebc93c0c53a4ff48e29e1d761018fb5b78e318321f2be6d8f",
            superseded_by=_R32_WARM_VALIDATOR_SUPERSEDED_BY,
        )
    ),
}


@dataclass(frozen=True)
class ConcurrentIndexRecovery:
    """Reviewed recovery recipe for one ``CREATE INDEX CONCURRENTLY`` file.

    ``required=False`` marks an index that only makes a query faster: when its
    build fails, the runner records the failure, logs a warning and goes on;
    the next run drops what is left of it and builds it again. A unique index
    enforces a rule, so it is always required and names its reviewed clean-up
    and replay files.

    ``key_definitions`` and ``include_columns`` are what
    ``pg_get_indexdef(index, position, true)`` prints for each key column and
    each ``INCLUDE`` column, in order.
    """

    index_name: str
    table_name: str
    access_method: str
    key_definitions: tuple[str, ...]
    predicate: str | None
    cleanup_filename: str | None = None
    replay_filename: str | None = None
    unique: bool = True
    required: bool = True
    include_columns: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if _PLAIN_INDEX_NAME_RE.fullmatch(self.index_name) is None:
            raise ValueError(
                f"index name {self.index_name!r} is not a plain lowercase identifier"
            )
        if self.unique and (
            self.cleanup_filename is None or self.replay_filename is None
        ):
            raise ValueError(
                f"unique index {self.index_name} needs its reviewed clean-up "
                "and replay files"
            )
        if not self.required and self.unique:
            raise ValueError(
                f"unique index {self.index_name} enforces a rule and must be required"
            )


# A unique index is registered with its reviewed clean-up and replay files.
# 0130 is deliberately replay-safe: it deterministically retires duplicate
# losers and asserts that none remain.  0131 is deliberately replay-safe: its
# exact DROP INDEX CONCURRENTLY removes either an INVALID shell or an unexpected
# same-name shape.  Those reviewed properties are what make 0132 recoverable.
#
# A non-unique index that only makes a query faster is registered as not
# required: a failed build is recorded and skipped, and the next run drops an
# unusable same-name index with a generated DROP INDEX CONCURRENTLY and builds
# it from the migration file again.  Every new migration that builds an index
# concurrently must be registered here; a test enforces it.
NOTX_RECOVERIES: dict[str, ConcurrentIndexRecovery] = {
    "0036_knowledge_deleted_notes_index.notx.sql": ConcurrentIndexRecovery(
        index_name="idx_knowledge_deleted_notes",
        table_name="knowledge_note_revisions",
        access_method="btree",
        key_definitions=("kb_id", "note_id", "changed_at", "id"),
        predicate="(((action)::text = 'delete'::text) AND (path IS NOT NULL))",
        unique=False,
        required=False,
    ),
    "0132_jobs_verification_uniq.notx.sql": ConcurrentIndexRecovery(
        cleanup_filename="0131_drop_jobs_verification_uniq.notx.sql",
        replay_filename="0130_jobs_verification_dedupe.sql",
        index_name="jobs_verification_uniq",
        table_name="jobs",
        access_method="btree",
        key_definitions=(
            "parent_job_id",
            "(context ->> 'verification_round'::text)",
        ),
        predicate=(
            "(((context ->> 'verification_target'::text) IS NOT NULL) "
            "AND jsonb_exists(context, 'verification_round'::text))"
        ),
    ),
    "0593_jobs_idle_episode_holders_index.notx.sql": ConcurrentIndexRecovery(
        index_name="jobs_workspace_idle_episode_holders_idx",
        table_name="jobs",
        access_method="btree",
        key_definitions=("id",),
        predicate="(workspace_idle_episode IS NOT NULL)",
        unique=False,
        required=False,
    ),
    # The legion read's live top-level jobs (GET /api/me/legion): its counts
    # and its per-project units fall back to slower plans without it. The
    # texts are the catalog's for the index the migration builds; a database
    # loaded from a schema dump prints the array casts per element instead,
    # but such a database has the migration's ledger row and is never checked.
    "0597_jobs_live_top_level_idx.notx.sql": ConcurrentIndexRecovery(
        index_name="idx_jobs_live_top_level",
        table_name="jobs",
        access_method="btree",
        key_definitions=(
            "project_id",
            "(\nCASE\n"
            "    WHEN status::text = ANY (ARRAY['pending_review'::character varying, "
            "'waiting_for_reply'::character varying]::text[]) THEN 0\n"
            "    WHEN status::text = ANY (ARRAY['processing'::character varying, "
            "'reviewing'::character varying, "
            "'waiting'::character varying]::text[]) THEN 1\n"
            "    WHEN status::text = 'created'::text THEN 2\n"
            "    ELSE 3\n"
            "END)",
            "created_at",
            "id",
        ),
        include_columns=("status", "user_id", "origin"),
        predicate=(
            "((parent_job_id IS NULL) AND ((status)::text = ANY ((ARRAY["
            "'created'::character varying, "
            "'processing'::character varying, "
            "'paused'::character varying, "
            "'pending_review'::character varying, "
            "'reviewing'::character varying, "
            "'waiting'::character varying, "
            "'waiting_for_reply'::character varying])::text[])))"
        ),
        unique=False,
        required=False,
    ),
    # The session journal's turn-lifecycle frames (the legion read's session
    # and officer probes, and the chat's snapshot): without it each probe
    # walks back through an open turn's token frames. The texts are the
    # catalog's for the index the migration builds. The key texts carry no
    # sort order, so a same-name ascending index passes; a backward scan of
    # it serves the same probes.
    "0598_thread_events_turn_lifecycle_idx.notx.sql": ConcurrentIndexRecovery(
        index_name="idx_thread_events_turn_lifecycle",
        table_name="thread_events",
        access_method="btree",
        key_definitions=("thread_id", "epoch", "seq"),
        include_columns=("kind", "created_at"),
        predicate=(
            "(kind = ANY (ARRAY['turn.started'::text, 'turn.completed'::text, "
            "'turn.error'::text, 'turn.interrupted'::text, 'turn.parked'::text, "
            "'ready'::text]))"
        ),
        unique=False,
        required=False,
    ),
    # An officer is one pair of automations: one wake row and one worker row
    # per officer name in a project. 0602 is replay-safe: it turns every later
    # row of the same officer and role back into an ordinary, switched-off
    # automation and asserts that none remains. 0603 is replay-safe: its exact
    # DROP INDEX CONCURRENTLY removes an INVALID shell or a same-name index of
    # another shape.
    "0604_automations_officer_role_uniq.notx.sql": ConcurrentIndexRecovery(
        cleanup_filename="0603_drop_automations_officer_role_uniq.notx.sql",
        replay_filename="0602_automations_officer_role_dedupe.sql",
        index_name="uq_automations_officer_role",
        table_name="automations",
        access_method="btree",
        key_definitions=("project_id", "officer", "officer_role"),
        predicate="(officer IS NOT NULL)",
    ),
    # One unfinished worker job per officer: the second fence behind the
    # officer loop's transaction. 0605 is replay-safe: it takes the role from
    # every later unfinished worker job of the same automation (the job runs
    # on, as an ordinary job) and asserts that none remains. 0606 drops an
    # INVALID shell or a same-name index of another shape. The predicate is
    # the catalog's text for the index the migration builds; its status list
    # is orchestrator.services.officer_loop.UNFINISHED_STATUSES.
    "0607_jobs_unfinished_officer_worker_uniq.notx.sql": ConcurrentIndexRecovery(
        cleanup_filename="0606_drop_jobs_unfinished_officer_worker_uniq.notx.sql",
        replay_filename="0605_jobs_unfinished_officer_worker_dedupe.sql",
        index_name="uq_jobs_unfinished_officer_worker",
        table_name="jobs",
        access_method="btree",
        key_definitions=("automation_id",),
        predicate=(
            "((officer_role = 'worker'::text) AND ((status)::text = ANY ((ARRAY["
            "'created'::character varying, "
            "'processing'::character varying, "
            "'paused'::character varying, "
            "'reviewing'::character varying, "
            "'waiting'::character varying, "
            "'waiting_for_reply'::character varying])::text[])))"
        ),
    ),
    # An automation's jobs, newest first (its run list, the officer loop's
    # reads). The key texts carry no sort order.
    "0608_jobs_automation_created_idx.notx.sql": ConcurrentIndexRecovery(
        index_name="idx_jobs_automation_created",
        table_name="jobs",
        access_method="btree",
        key_definitions=("automation_id", "created_at"),
        predicate="(automation_id IS NOT NULL)",
        unique=False,
        required=False,
    ),
    # The runs an officer still has to do, the earliest first.
    "0644_scheduled_jobs_officer_line_idx.notx.sql": ConcurrentIndexRecovery(
        index_name="idx_scheduled_jobs_officer_line",
        table_name="scheduled_jobs",
        access_method="btree",
        key_definitions=("automation_id", "start_at"),
        predicate="((state = 'planned'::text) AND (automation_id IS NOT NULL))",
        unique=False,
        required=False,
    ),
}
