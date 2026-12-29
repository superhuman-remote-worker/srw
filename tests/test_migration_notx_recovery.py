"""Real-Postgres coverage for reviewed non-transactional recovery recipes."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import sys
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio

from orchestrator.database import migrate as migrate_module
from orchestrator.database.migrate import (
    DDL,
    MAINTENANCE_GATES_ENV,
    _concurrent_index_state,
    _force_runner_session_settings,
    _is_expected_concurrent_index,
    _maintenance_gate,
    _runner_owned_transaction_sql,
    discover,
    run_migrations,
)
from orchestrator.database.migration_recovery import (
    NOTX_RECOVERIES,
    ConcurrentIndexRecovery,
)


ROOT = Path(__file__).resolve().parents[1]
APP_MIGRATIONS = ROOT / "src" / "orchestrator" / "database" / "migrations" / "app"
VECTOR_MIGRATIONS = ROOT / "src" / "orchestrator" / "database" / "migrations" / "vector"
AUDIT_MIGRATIONS = ROOT / "src" / "orchestrator" / "database" / "migrations" / "audit"
DEDUPE = APP_MIGRATIONS / "0130_jobs_verification_dedupe.sql"
DROP_INDEX = APP_MIGRATIONS / "0131_drop_jobs_verification_uniq.notx.sql"
CREATE_INDEX = APP_MIGRATIONS / "0132_jobs_verification_uniq.notx.sql"
RECOVERY_FILES = (DEDUPE, DROP_INDEX, CREATE_INDEX)
IDLE_EPISODE_INDEX = APP_MIGRATIONS / "0593_jobs_idle_episode_holders_index.notx.sql"
IDLE_EPISODE_INDEX_NAME = "jobs_workspace_idle_episode_holders_idx"
IDLE_EPISODE_COLUMN = "0592_idle_episode_column.sql"
AFTER_OPTIONAL_INDEX = "0594_after_probe.notx.sql"

PARENT_ID = UUID("10000000-0000-4000-8000-000000000001")


def _asyncpg_dsn(url: str) -> str:
    return url.replace("postgresql+psycopg2://", "postgresql://", 1)


def test_transactional_migration_corpus_is_accepted_by_runner() -> None:
    checked = 0
    for migrations_dir in (APP_MIGRATIONS, VECTOR_MIGRATIONS, AUDIT_MIGRATIONS):
        for path in discover(migrations_dir):
            if path.name.endswith(".notx.sql"):
                continue
            _runner_owned_transaction_sql(path.read_text())
            checked += 1
    assert checked > 0


@pytest.fixture(scope="module")
def recovery_pg_dsn() -> str:
    testcontainers = pytest.importorskip("testcontainers.postgres")
    container = testcontainers.PostgresContainer("postgres:15")
    try:
        container.start()
    except Exception as exc:
        pytest.skip(f"no container runtime for notx recovery test: {exc}")
    try:
        yield _asyncpg_dsn(container.get_connection_url())
    finally:
        container.stop()


@pytest_asyncio.fixture
async def recovery_db(recovery_pg_dsn: str):
    pool = await asyncpg.create_pool(recovery_pg_dsn, min_size=1, max_size=6)
    async with pool.acquire() as conn:
        await conn.execute("DROP TABLE IF EXISTS per_file_path_probe CASCADE")
        await conn.execute("DROP TABLE IF EXISTS wrapped_atomic_probe CASCADE")
        await conn.execute("DROP TABLE IF EXISTS maintenance_gate_probe CASCADE")
        await conn.execute("DROP TABLE IF EXISTS jobs CASCADE")
        await conn.execute("DROP TABLE IF EXISTS thread_events CASCADE")
        await conn.execute("DROP TABLE IF EXISTS schema_migrations CASCADE")
        await conn.execute(
            """
            CREATE TABLE jobs (
                id UUID PRIMARY KEY,
                parent_job_id UUID,
                context JSONB NOT NULL DEFAULT '{}'::jsonb,
                status TEXT NOT NULL DEFAULT 'created',
                assigned_agent_id UUID,
                created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
    try:
        yield pool
    finally:
        await pool.close()


def _stage(tmp_path: Path, files: tuple[Path, ...]) -> Path:
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir(exist_ok=True)
    for source in files:
        (migrations_dir / source.name).write_bytes(source.read_bytes())
    return migrations_dir


def _maintenance_stage(tmp_path: Path, *, include_gate: bool, suffix: str) -> Path:
    migrations_dir = tmp_path / suffix
    migrations_dir.mkdir()
    (migrations_dir / "0001_maintenance_base.sql").write_text(
        "CREATE TABLE maintenance_gate_probe (id integer PRIMARY KEY);\n"
    )
    if include_gate:
        (migrations_dir / "0002_maintenance_cutover.sql").write_text(
            "-- maintenance-gate: pinned-runtime-authority-v1\n"
            "ALTER TABLE maintenance_gate_probe ADD COLUMN fenced boolean "
            "NOT NULL DEFAULT true;\n"
        )
    return migrations_dir


def _wrapped_stage(tmp_path: Path, *, suffix: str) -> Path:
    migrations_dir = tmp_path / suffix
    migrations_dir.mkdir()
    (migrations_dir / "0001_wrapped_atomic_probe.sql").write_text(
        "-- transactional: yes\n"
        "BEGIN;\n"
        "CREATE TABLE wrapped_atomic_probe (id integer PRIMARY KEY);\n"
        "COMMIT;\n"
    )
    return migrations_dir


async def _insert_critic(
    conn: asyncpg.Connection,
    *,
    job_id: UUID,
    round_number: int,
) -> None:
    await conn.execute(
        """
        INSERT INTO jobs (id, parent_job_id, context)
        VALUES ($1, $2, $3::jsonb)
        """,
        job_id,
        PARENT_ID,
        json.dumps(
            {
                "verification_target": str(PARENT_ID),
                "verification_round": round_number,
            }
        ),
    )


async def _index_health(conn: asyncpg.Connection) -> asyncpg.Record | None:
    return await conn.fetchrow(
        """
        SELECT i.indisunique, i.indisvalid, i.indisready, i.indislive,
               pg_get_indexdef(i.indexrelid, 1, TRUE) AS first_key,
               pg_get_indexdef(i.indexrelid, 2, TRUE) AS second_key,
               pg_get_expr(i.indpred, i.indrelid) AS predicate
        FROM pg_index AS i
        WHERE i.indexrelid = to_regclass('jobs_verification_uniq')
        """
    )


@pytest.mark.asyncio
async def test_standard_retry_repairs_dirty_invalid_0132_and_new_duplicates(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    full = _stage(tmp_path, RECOVERY_FILES)
    winner = UUID("20000000-0000-4000-8000-000000000001")
    loser = UUID("20000000-0000-4000-8000-000000000002")
    async with recovery_db.acquire() as conn:
        # Inject the live race at DDL-command start: the runner has already
        # replayed 0130, but both critics land before PostgreSQL scans jobs.
        # The first ordinary run must create its own INVALID shell and dirty
        # ledger row; the test never edits migration-ledger state by hand.
        await conn.execute(
            f"""
            CREATE FUNCTION inject_verification_race() RETURNS event_trigger
            LANGUAGE plpgsql AS $$
            BEGIN
                IF current_query() LIKE
                   '%CREATE UNIQUE INDEX CONCURRENTLY jobs_verification_uniq%'
                THEN
                    INSERT INTO jobs (id, parent_job_id, context)
                    VALUES
                        ('{winner}'::uuid, '{PARENT_ID}'::uuid,
                         '{{"verification_target": "{PARENT_ID}",
                            "verification_round": 7}}'::jsonb),
                        ('{loser}'::uuid, '{PARENT_ID}'::uuid,
                         '{{"verification_target": "{PARENT_ID}",
                            "verification_round": 7}}'::jsonb);
                END IF;
            END
            $$;
            CREATE EVENT TRIGGER inject_verification_race
                ON ddl_command_start
                WHEN TAG IN ('CREATE INDEX')
                EXECUTE FUNCTION inject_verification_race();
            """
        )
        with pytest.raises(asyncpg.UniqueViolationError):
            await run_migrations(recovery_db, full)

        failed_health = await _index_health(conn)
        assert failed_health is not None
        assert failed_health["indisvalid"] is False
        failed_ledger = await conn.fetchrow(
            "SELECT checksum, success, error FROM schema_migrations "
            "WHERE filename = $1",
            CREATE_INDEX.name,
        )
        assert (
            failed_ledger["checksum"]
            == hashlib.sha256(CREATE_INDEX.read_bytes()).hexdigest()
        )
        assert failed_ledger["success"] is False
        assert "duplicated" in failed_ledger["error"]

        await conn.execute("DROP EVENT TRIGGER inject_verification_race")
        await conn.execute("DROP FUNCTION inject_verification_race()")

    await run_migrations(recovery_db, full)
    await run_migrations(recovery_db, full)

    async with recovery_db.acquire() as conn:
        health = await _index_health(conn)
        assert health is not None
        assert health["indisunique"] is True
        assert health["indisvalid"] is True
        assert health["indisready"] is True
        assert health["indislive"] is True
        assert health["first_key"] == "parent_job_id"
        assert health["second_key"] == "(context ->> 'verification_round'::text)"
        assert (
            "jsonb_exists(context, 'verification_round'::text)" in health["predicate"]
        )

        ledger = await conn.fetchrow(
            "SELECT checksum, success, error FROM schema_migrations "
            "WHERE filename = $1",
            CREATE_INDEX.name,
        )
        assert (
            ledger["checksum"] == hashlib.sha256(CREATE_INDEX.read_bytes()).hexdigest()
        )
        assert ledger["success"] is True
        assert ledger["error"] is None
        rows = await conn.fetch("SELECT id, status, context FROM jobs ORDER BY id")
        assert len(rows) == 2
        assert rows[0]["id"] == winner
        assert json.loads(rows[0]["context"])["verification_round"] == 7
        assert rows[1]["id"] == loser
        assert rows[1]["status"] == "cancelled"
        loser_context = json.loads(rows[1]["context"])
        assert "verification_round" not in loser_context
        assert loser_context["verification_dedupe"]["winner_job_id"] == str(winner)


@pytest.mark.asyncio
async def test_index_catalog_proof_ignores_public_shadow_functions(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    full = _stage(tmp_path, RECOVERY_FILES)
    await run_migrations(recovery_db, full)

    async with recovery_db.acquire() as conn:
        await conn.execute(
            "CREATE FUNCTION public.to_regclass(text) "
            "RETURNS regclass LANGUAGE sql AS 'SELECT NULL::regclass'; "
            "CREATE FUNCTION public.pg_get_indexdef(oid, integer, boolean) "
            "RETURNS text LANGUAGE sql AS 'SELECT ''shadow''::text'; "
            "CREATE FUNCTION public.pg_get_expr(pg_node_tree, oid) "
            "RETURNS text LANGUAGE sql AS 'SELECT ''shadow''::text'; "
            "CREATE FUNCTION public.generate_series(integer, integer) "
            "RETURNS SETOF integer LANGUAGE sql AS 'SELECT 99'"
        )
    try:
        async with recovery_db.acquire() as conn:
            await _force_runner_session_settings(conn)
            recovery = NOTX_RECOVERIES[CREATE_INDEX.name]
            state = await _concurrent_index_state(conn, recovery)
            assert _is_expected_concurrent_index(state, recovery)
    finally:
        async with recovery_db.acquire() as conn:
            await conn.execute(
                "DROP FUNCTION IF EXISTS public.to_regclass(text); "
                "DROP FUNCTION IF EXISTS "
                "public.pg_get_indexdef(oid, integer, boolean); "
                "DROP FUNCTION IF EXISTS public.pg_get_expr(pg_node_tree, oid); "
                "DROP FUNCTION IF EXISTS public.generate_series(integer, integer)"
            )


@pytest.mark.asyncio
async def test_standard_retry_accepts_only_exact_healthy_unledgered_index(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    through_cleanup = _stage(tmp_path, (DEDUPE, DROP_INDEX))
    await run_migrations(recovery_db, through_cleanup)

    async with recovery_db.acquire() as conn:
        await _insert_critic(conn, job_id=uuid4(), round_number=2)
        # Simulate process death after the exact DDL committed but before its
        # ledger INSERT. A blind re-execution would raise DuplicateTableError.
        await conn.execute(CREATE_INDEX.read_text())
        assert not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE filename=$1)",
            CREATE_INDEX.name,
        )

    full = _stage(tmp_path, RECOVERY_FILES)
    await run_migrations(recovery_db, full)

    async with recovery_db.acquire() as conn:
        assert await conn.fetchval(
            "SELECT success FROM schema_migrations WHERE filename=$1",
            CREATE_INDEX.name,
        )
        health = await _index_health(conn)
        assert health is not None
        assert all(
            health[name]
            for name in ("indisunique", "indisvalid", "indisready", "indislive")
        )


@pytest.mark.asyncio
async def test_valid_wrong_shape_is_rebuilt_instead_of_recorded_green(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    through_cleanup = _stage(tmp_path, (DEDUPE, DROP_INDEX))
    await run_migrations(recovery_db, through_cleanup)

    async with recovery_db.acquire() as conn:
        await conn.execute(
            "CREATE UNIQUE INDEX jobs_verification_uniq ON jobs (status)"
        )
        wrong_health = await _index_health(conn)
        assert wrong_health is not None
        assert wrong_health["indisvalid"] is True
        assert wrong_health["first_key"] == "status"

    full = _stage(tmp_path, RECOVERY_FILES)
    await run_migrations(recovery_db, full)

    async with recovery_db.acquire() as conn:
        health = await _index_health(conn)
        assert health is not None
        assert health["first_key"] == "parent_job_id"
        assert health["second_key"] == "(context ->> 'verification_round'::text)"
        assert await conn.fetchval(
            "SELECT success FROM schema_migrations WHERE filename=$1",
            CREATE_INDEX.name,
        )


@pytest.mark.asyncio
async def test_concurrent_runners_serialize_notx_operation_and_ledger(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    through_dedupe = _stage(tmp_path, (DEDUPE,))
    await run_migrations(recovery_db, through_dedupe)

    full = _stage(tmp_path, RECOVERY_FILES)
    await asyncio.gather(
        run_migrations(recovery_db, full),
        run_migrations(recovery_db, full),
    )

    async with recovery_db.acquire() as conn:
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM schema_migrations WHERE filename=$1 AND success",
                CREATE_INDEX.name,
            )
            == 1
        )
        health = await _index_health(conn)
        assert health is not None
        assert all(
            health[name]
            for name in ("indisunique", "indisvalid", "indisready", "indislive")
        )


def test_maintenance_gate_header_is_exact_and_single() -> None:
    assert (
        _maintenance_gate(
            "-- migration: 0002_cutover.sql\n"
            "-- maintenance-gate: pinned-runtime-authority-v1\n"
        )
        == "pinned-runtime-authority-v1"
    )
    for malformed in (
        "-- maintenance-gate: INVALID_NAME\n",
        "-- MAINTENANCE-GATE: pinned-runtime-authority-v1\n",
        "  -- maintenance-gate: pinned-runtime-authority-v1\n",
    ):
        with pytest.raises(RuntimeError, match="malformed maintenance gate"):
            _maintenance_gate(malformed)
    with pytest.raises(RuntimeError, match="more than one maintenance gate"):
        _maintenance_gate(
            "-- maintenance-gate: first-gate\n-- maintenance-gate: second-gate\n"
        )


def test_runner_strips_only_an_exact_outer_transaction_wrapper() -> None:
    wrapped = (
        "-- transactional: yes\n"
        "BEGIN;\n"
        "DO $body$ BEGIN; PERFORM 'COMMIT;'; END $body$;\n"
        "COMMIT;\n"
    )
    execution_sql = _runner_owned_transaction_sql(wrapped)
    assert "-- transactional: yes" in execution_sql
    assert "DO $body$ BEGIN; PERFORM 'COMMIT;'; END $body$;" in execution_sql
    assert "\nBEGIN;\n" not in execution_sql
    assert not execution_sql.rstrip().endswith("COMMIT;")
    assert _runner_owned_transaction_sql("SELECT 'BEGIN; COMMIT;';\n") == (
        "SELECT 'BEGIN; COMMIT;';\n"
    )
    with pytest.raises(RuntimeError, match="transaction control"):
        _runner_owned_transaction_sql(
            "BEGIN;\nSELECT '\\';\nCOMMIT;\n-- '\nSELECT 1;\nCOMMIT;\n"
        )
    with pytest.raises(RuntimeError, match="transaction control"):
        _runner_owned_transaction_sql(
            "BEGIN;\nSELECT prefix$tag$;\nCOMMIT;\n-- $tag$\nSELECT 1;\nCOMMIT;\n"
        )
    with pytest.raises(RuntimeError, match="transaction control"):
        _runner_owned_transaction_sql(
            "BEGIN;\nSELECT prefix·$tag$;\nCOMMIT;\n-- $tag$\nSELECT 1;\nCOMMIT;\n"
        )
    with pytest.raises(RuntimeError, match="transaction control"):
        _runner_owned_transaction_sql(
            "BEGIN;\nSELECT ·E'\\';\nCOMMIT;\n-- '\nSELECT 1;\nCOMMIT;\n"
        )
    escaped_body = _runner_owned_transaction_sql(
        "BEGIN;\nSELECT E'it\\'s; still one string';\nCOMMIT;\n"
    )
    assert "SELECT E'it\\'s; still one string';" in escaped_body
    for newline in ("\r", "\r\n"):
        commented_wrapper = newline.join(
            (
                "-- transactional: yes",
                "BEGIN;",
                "SELECT 1; -- body",
                "COMMIT;",
                "",
            )
        )
        normalized_body = _runner_owned_transaction_sql(commented_wrapper)
        assert "BEGIN;" not in normalized_body
        assert "COMMIT;" not in normalized_body
        assert "SELECT 1;" in normalized_body
    with pytest.raises(RuntimeError, match="standard_conforming_strings"):
        _runner_owned_transaction_sql(
            "BEGIN;\nSET LOCAL standard_conforming_strings = off;\nCOMMIT;\n"
        )
    with pytest.raises(RuntimeError, match="reset all runner-owned"):
        _runner_owned_transaction_sql("BEGIN;\nRESET ALL;\nCOMMIT;\n")
    with pytest.raises(RuntimeError, match="reset all runner-owned"):
        _runner_owned_transaction_sql("BEGIN;\nRESET/* separator */ALL;\nCOMMIT;\n")
    with pytest.raises(RuntimeError, match="transaction control"):
        _runner_owned_transaction_sql(
            "BEGIN;\nSELECT 1;\n"
            "PREPARE/* separator */TRANSACTION 'srw-test';\nCOMMIT;\n"
        )

    for unsafe in (
        "COMMIT;\n",
        "BEGIN; SELECT 1; ROLLBACK;\n",
        "BEGIN; COMMIT; SELECT 1;\n",
        "START TRANSACTION; SELECT 1; COMMIT;\n",
    ):
        with pytest.raises(RuntimeError, match="transaction control"):
            _runner_owned_transaction_sql(unsafe)


@pytest.mark.asyncio
async def test_wrapped_transactional_migration_dry_run_rolls_back_schema_and_ledger(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    migrations_dir = _wrapped_stage(tmp_path, suffix="wrapped-dry-run")

    await run_migrations(recovery_db, migrations_dir, dry_run=True)

    async with recovery_db.acquire() as conn:
        assert await conn.fetchval("SELECT to_regclass('wrapped_atomic_probe') IS NULL")
        assert await conn.fetchval("SELECT to_regclass('schema_migrations') IS NULL")


@pytest.mark.asyncio
async def test_failing_dry_run_leaves_preexisting_ledger_unchanged(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    migrations_dir = tmp_path / "failing-dry-run"
    migrations_dir.mkdir()
    (migrations_dir / "0001_existing_history.sql").write_text("SELECT 1;\n")
    await run_migrations(recovery_db, migrations_dir)

    async with recovery_db.acquire() as conn:
        ledger_before = await conn.fetch(
            "SELECT filename, checksum, success, error "
            "FROM public.schema_migrations ORDER BY filename"
        )

    (migrations_dir / "0002_failing_probe.sql").write_text(
        "CREATE TABLE failing_dry_run_probe (id integer PRIMARY KEY);\nSELECT 1 / 0;\n"
    )
    with pytest.raises(asyncpg.DivisionByZeroError):
        await run_migrations(recovery_db, migrations_dir, dry_run=True)

    async with recovery_db.acquire() as conn:
        assert await conn.fetchval(
            "SELECT to_regclass('public.failing_dry_run_probe') IS NULL"
        )
        assert (
            await conn.fetch(
                "SELECT filename, checksum, success, error "
                "FROM public.schema_migrations ORDER BY filename"
            )
            == ledger_before
        )


@pytest.mark.asyncio
async def test_dry_run_does_not_repair_a_missing_preexisting_ledger_index(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    migrations_dir = tmp_path / "dry-run-missing-ledger-index"
    migrations_dir.mkdir()
    (migrations_dir / "0001_probe.sql").write_text("SELECT 1;\n")
    await run_migrations(recovery_db, migrations_dir)
    async with recovery_db.acquire() as conn:
        await conn.execute("DROP INDEX public.schema_migrations_dirty_idx")
        assert await conn.fetchval(
            "SELECT pg_catalog.to_regclass"
            "('public.schema_migrations_dirty_idx') IS NULL"
        )

    await run_migrations(recovery_db, migrations_dir, dry_run=True)

    async with recovery_db.acquire() as conn:
        assert await conn.fetchval(
            "SELECT pg_catalog.to_regclass"
            "('public.schema_migrations_dirty_idx') IS NULL"
        )
        assert await conn.fetchval(
            "SELECT success FROM public.schema_migrations WHERE filename=$1",
            "0001_probe.sql",
        )


@pytest.mark.asyncio
async def test_wrapped_migration_and_ledger_roll_back_together_on_ledger_failure(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    migrations_dir = _wrapped_stage(tmp_path, suffix="wrapped-ledger-failure")
    async with recovery_db.acquire() as conn:
        await conn.execute(DDL)
        await conn.execute(
            "ALTER TABLE schema_migrations ADD CONSTRAINT reject_wrapped_probe "
            "CHECK (filename <> '0001_wrapped_atomic_probe.sql')"
        )

    with pytest.raises(asyncpg.CheckViolationError):
        await run_migrations(recovery_db, migrations_dir)

    async with recovery_db.acquire() as conn:
        assert await conn.fetchval("SELECT to_regclass('wrapped_atomic_probe') IS NULL")
        assert not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE filename=$1)",
            "0001_wrapped_atomic_probe.sql",
        )


@pytest.mark.asyncio
async def test_runner_forces_standard_strings_and_records_failure_with_pool_size_one(
    recovery_db: asyncpg.Pool,
    recovery_pg_dsn: str,
    tmp_path: Path,
) -> None:
    async with recovery_db.acquire() as conn:
        await conn.execute("DROP TABLE IF EXISTS standard_strings_probe CASCADE")
    migrations_dir = tmp_path / "standard-strings-off"
    migrations_dir.mkdir()
    filename = "0001_standard_strings_probe.sql"
    (migrations_dir / filename).write_text(
        "BEGIN;\n"
        "CREATE TABLE standard_strings_probe (id integer PRIMARY KEY);\n"
        "SELECT '\\';$x$';\n"
        "COMMIT;\n"
        "SELECT $x$$x$;\n"
        "-- $x$\n"
        "SELECT 1;\n"
        "COMMIT;\n"
    )
    # Pin the exact adversarial environment: this connection would parse the
    # ordinary string with legacy backslash escapes unless the runner forces
    # the setting to match its lexer before executing. A one-slot pool also
    # proves failure recording does not recursively acquire and deadlock.
    narrow_pool = await asyncpg.create_pool(
        recovery_pg_dsn,
        min_size=1,
        max_size=1,
        server_settings={"standard_conforming_strings": "off"},
    )
    try:
        with pytest.raises(asyncpg.PostgresError):
            await asyncio.wait_for(
                run_migrations(narrow_pool, migrations_dir), timeout=10
            )
        async with narrow_pool.acquire() as conn:
            assert await conn.fetchval(
                "SELECT to_regclass('standard_strings_probe') IS NULL"
            )
            dirty = await conn.fetchrow(
                "SELECT success, error FROM schema_migrations WHERE filename=$1",
                filename,
            )
            assert dirty is not None and dirty["success"] is False
            assert dirty["error"]
    finally:
        await narrow_pool.close()


@pytest.mark.asyncio
async def test_runner_reasserts_public_search_path_before_each_file(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    migrations_dir = tmp_path / "per-file-session-settings"
    migrations_dir.mkdir()
    (migrations_dir / "0001_change_path.sql").write_text(
        "SET SESSION search_path = pg_catalog;\n"
    )
    (migrations_dir / "0002_create_probe.sql").write_text(
        "CREATE TABLE per_file_path_probe (id integer PRIMARY KEY);\n"
    )

    await run_migrations(recovery_db, migrations_dir)

    async with recovery_db.acquire() as conn:
        assert await conn.fetchval(
            "SELECT to_regclass('public.per_file_path_probe') IS NOT NULL"
        )
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM public.schema_migrations WHERE success"
            )
            == 2
        )


@pytest.mark.asyncio
async def test_search_path_cannot_hide_restored_public_schema_from_gate(
    recovery_db: asyncpg.Pool,
    recovery_pg_dsn: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(MAINTENANCE_GATES_ENV, raising=False)
    async with recovery_db.acquire() as conn:
        assert await conn.fetchval("SELECT to_regclass('public.jobs') IS NOT NULL")
    migrations_dir = _maintenance_stage(
        tmp_path,
        include_gate=True,
        suffix="hidden-public-schema",
    )
    narrow_pool = await asyncpg.create_pool(
        recovery_pg_dsn,
        min_size=1,
        max_size=1,
        server_settings={"search_path": "pg_catalog"},
    )
    try:
        with pytest.raises(RuntimeError, match="maintenance-gated migration"):
            await run_migrations(narrow_pool, migrations_dir)
        async with narrow_pool.acquire() as conn:
            assert await conn.fetchval("SELECT to_regclass('public.jobs') IS NOT NULL")
            assert await conn.fetchval(
                "SELECT to_regclass('public.maintenance_gate_probe') IS NULL"
            )
            assert not await conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM public.schema_migrations WHERE success)"
            )
    finally:
        await narrow_pool.close()


@pytest.mark.asyncio
async def test_concurrent_runners_serialize_wrapped_schema_and_single_ledger_row(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    migrations_dir = _wrapped_stage(tmp_path, suffix="wrapped-concurrent")

    await asyncio.gather(
        run_migrations(recovery_db, migrations_dir),
        run_migrations(recovery_db, migrations_dir),
    )

    async with recovery_db.acquire() as conn:
        assert await conn.fetchval(
            "SELECT to_regclass('wrapped_atomic_probe') IS NOT NULL"
        )
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM schema_migrations WHERE filename=$1 AND success",
                "0001_wrapped_atomic_probe.sql",
            )
            == 1
        )


@pytest.mark.asyncio
async def test_runner_lock_calls_ignore_public_shadow_functions(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    migrations_dir = _wrapped_stage(tmp_path, suffix="shadowed-lock-builtins")
    async with recovery_db.acquire() as conn:
        await conn.execute(
            "CREATE FUNCTION public.pg_try_advisory_lock(bigint) "
            "RETURNS boolean LANGUAGE sql AS 'SELECT false'"
        )
        await conn.execute(
            "CREATE FUNCTION public.pg_advisory_xact_lock(bigint) "
            "RETURNS void LANGUAGE plpgsql AS $$ BEGIN "
            "RAISE EXCEPTION 'shadow lock called'; END $$"
        )
        await conn.execute(
            "CREATE FUNCTION public.pg_advisory_unlock(bigint) "
            "RETURNS boolean LANGUAGE sql AS 'SELECT false'"
        )
    try:
        await asyncio.wait_for(
            asyncio.gather(
                run_migrations(recovery_db, migrations_dir),
                run_migrations(recovery_db, migrations_dir),
            ),
            timeout=10,
        )

        async with recovery_db.acquire() as conn:
            assert await conn.fetchval(
                "SELECT to_regclass('public.wrapped_atomic_probe') IS NOT NULL"
            )
            assert (
                await conn.fetchval(
                    "SELECT count(*) FROM public.schema_migrations "
                    "WHERE filename=$1 AND success",
                    "0001_wrapped_atomic_probe.sql",
                )
                == 1
            )
    finally:
        async with recovery_db.acquire() as conn:
            await conn.execute(
                "DROP FUNCTION IF EXISTS public.pg_try_advisory_lock(bigint); "
                "DROP FUNCTION IF EXISTS public.pg_advisory_xact_lock(bigint); "
                "DROP FUNCTION IF EXISTS public.pg_advisory_unlock(bigint)"
            )


@pytest.mark.asyncio
async def test_dry_run_catalog_checks_ignore_public_to_regclass_shadow(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    migrations_dir = tmp_path / "shadowed-catalog-builtins"
    migrations_dir.mkdir()
    (migrations_dir / "0001_existing_history.sql").write_text("SELECT 1;\n")
    await run_migrations(recovery_db, migrations_dir)

    async with recovery_db.acquire() as conn:
        history_before = await conn.fetch(
            "SELECT filename, checksum, success, error "
            "FROM public.schema_migrations ORDER BY filename"
        )
        await conn.execute(
            "CREATE FUNCTION public.to_regclass(text) "
            "RETURNS regclass LANGUAGE sql AS 'SELECT NULL::regclass'"
        )
    (migrations_dir / "0002_catalog_probe.sql").write_text(
        "CREATE TABLE shadow_catalog_probe (id integer PRIMARY KEY);\n"
    )
    try:
        await run_migrations(recovery_db, migrations_dir, dry_run=True)

        async with recovery_db.acquire() as conn:
            assert await conn.fetchval(
                "SELECT pg_catalog.to_regclass('public.shadow_catalog_probe') IS NULL"
            )
            assert (
                await conn.fetch(
                    "SELECT filename, checksum, success, error "
                    "FROM public.schema_migrations ORDER BY filename"
                )
                == history_before
            )
    finally:
        async with recovery_db.acquire() as conn:
            await conn.execute("DROP FUNCTION IF EXISTS public.to_regclass(text)")


@pytest.mark.asyncio
async def test_fresh_chain_applies_maintenance_gate_without_acknowledgement(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(MAINTENANCE_GATES_ENV, raising=False)
    full = _maintenance_stage(tmp_path, include_gate=True, suffix="fresh")
    async with recovery_db.acquire() as conn:
        # A real from-zero app schema has no application relation. The module
        # fixture's synthetic jobs table belongs to the unrelated notx tests.
        await conn.execute("DROP TABLE jobs")

    await run_migrations(recovery_db, full)

    async with recovery_db.acquire() as conn:
        assert await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
            "WHERE table_name='maintenance_gate_probe' AND column_name='fenced')"
        )
        assert (
            await conn.fetchval("SELECT count(*) FROM schema_migrations WHERE success")
            == 2
        )


@pytest.mark.asyncio
async def test_schema_without_ledger_is_not_treated_as_fresh(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(MAINTENANCE_GATES_ENV, raising=False)
    full = _maintenance_stage(tmp_path, include_gate=True, suffix="restored")

    # ``jobs`` exists but schema_migrations does not: this models a restored
    # schema_current or damaged legacy ledger, not a safe from-zero install.
    with pytest.raises(RuntimeError, match="maintenance-gated migration"):
        await run_migrations(recovery_db, full)

    async with recovery_db.acquire() as conn:
        assert await conn.fetchval("SELECT to_regclass('jobs') IS NOT NULL")
        assert not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE success)"
        )


@pytest.mark.asyncio
async def test_preexisting_empty_ledger_is_not_treated_as_fresh(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(MAINTENANCE_GATES_ENV, raising=False)
    full = _maintenance_stage(tmp_path, include_gate=True, suffix="empty-ledger")
    async with recovery_db.acquire() as conn:
        await conn.execute("DROP TABLE jobs")
        await conn.execute(DDL)

    with pytest.raises(RuntimeError, match="maintenance-gated migration"):
        await run_migrations(recovery_db, full)

    async with recovery_db.acquire() as conn:
        assert not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE success)"
        )
        assert await conn.fetchval(
            "SELECT to_regclass('maintenance_gate_probe') IS NULL"
        )


@pytest.mark.asyncio
async def test_existing_chain_requires_exact_maintenance_acknowledgement(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(MAINTENANCE_GATES_ENV, raising=False)
    base = _maintenance_stage(tmp_path, include_gate=False, suffix="base")
    full = _maintenance_stage(tmp_path, include_gate=True, suffix="full")
    await run_migrations(recovery_db, base)

    with pytest.raises(
        RuntimeError,
        match="requires MIGRATION_MAINTENANCE_GATES to include "
        "'pinned-runtime-authority-v1'",
    ):
        await run_migrations(recovery_db, full)

    async with recovery_db.acquire() as conn:
        assert not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
            "WHERE table_name='maintenance_gate_probe' AND column_name='fenced')"
        )
        assert (
            await conn.fetchval("SELECT count(*) FROM schema_migrations WHERE success")
            == 1
        )
        assert not await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE NOT success)"
        )

    monkeypatch.setenv(
        MAINTENANCE_GATES_ENV,
        "unrelated-gate, pinned-runtime-authority-v1",
    )
    await run_migrations(recovery_db, full)

    async with recovery_db.acquire() as conn:
        assert await conn.fetchval(
            "SELECT EXISTS (SELECT 1 FROM information_schema.columns "
            "WHERE table_name='maintenance_gate_probe' AND column_name='fenced')"
        )


@pytest.mark.asyncio
async def test_nontransactional_maintenance_gate_is_refused(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    migrations_dir = tmp_path / "notx-gate"
    migrations_dir.mkdir()
    (migrations_dir / "0001_cutover.notx.sql").write_text(
        "-- maintenance-gate: pinned-runtime-authority-v1\nSELECT 1;\n"
    )
    with pytest.raises(RuntimeError, match="must be transactional"):
        await run_migrations(recovery_db, migrations_dir)


# A not-required index migration: 0593 builds an index that only makes a query
# faster. Its failure is recorded and skipped, and the next run builds it.


def _recovery(**overrides: Any) -> ConcurrentIndexRecovery:
    fields: dict[str, Any] = {
        "index_name": "probe_idx",
        "table_name": "jobs",
        "access_method": "btree",
        "key_definitions": ("id",),
        "predicate": None,
        "cleanup_filename": "0002_drop_probe_idx.notx.sql",
        "replay_filename": "0001_probe_replay.sql",
    }
    fields.update(overrides)
    return ConcurrentIndexRecovery(**fields)


def test_0593_is_registered_as_a_not_required_non_unique_index() -> None:
    recovery = NOTX_RECOVERIES[IDLE_EPISODE_INDEX.name]
    assert recovery.index_name == IDLE_EPISODE_INDEX_NAME
    assert recovery.table_name == "jobs"
    assert recovery.unique is False
    assert recovery.required is False
    assert recovery.cleanup_filename is None
    assert recovery.replay_filename is None

    verification = NOTX_RECOVERIES[CREATE_INDEX.name]
    assert verification.unique is True
    assert verification.required is True
    assert verification.cleanup_filename == DROP_INDEX.name
    assert verification.replay_filename == DEDUPE.name


def test_a_not_required_recovery_must_not_be_unique() -> None:
    with pytest.raises(ValueError):
        _recovery(unique=True, required=False)

    not_required = _recovery(
        unique=False,
        required=False,
        cleanup_filename=None,
        replay_filename=None,
    )
    assert not_required.required is False


def test_a_unique_recovery_needs_its_two_files() -> None:
    for missing in ("cleanup_filename", "replay_filename"):
        with pytest.raises(ValueError):
            _recovery(**{missing: None})


def test_a_recovery_refuses_an_index_name_that_is_not_a_plain_identifier() -> None:
    for name in (
        "",
        "Probe_idx",
        "1probe_idx",
        "probe-idx",
        "probe idx",
        "public.probe_idx",
        '"probe_idx"',
        "probe_idx; DROP TABLE jobs",
        "probe_idx\n",
    ):
        with pytest.raises(ValueError):
            _recovery(index_name=name)


_CONCURRENT_INDEX_RE = re.compile(
    r"CREATE\s+(UNIQUE\s+)?INDEX\s+CONCURRENTLY",
    re.IGNORECASE,
)


_SQL_COMMENT_RE = re.compile(r"--[^\r\n]*|/\*.*?\*/", re.DOTALL)


def _without_sql_comments(sql: str) -> str:
    return _SQL_COMMENT_RE.sub(" ", sql)


def _sql_statements(sql: str) -> list[str]:
    """Split comment-free SQL on semicolons, with whitespace collapsed."""
    return [
        " ".join(part.split())
        for part in _without_sql_comments(sql).split(";")
        if part.strip()
    ]


def test_every_new_concurrent_index_migration_has_a_recovery() -> None:
    # Older files predate the registry rule; every later one must be listed.
    first_registered_number = (
        (APP_MIGRATIONS, 593),
        (VECTOR_MIGRATIONS, 25),
        (AUDIT_MIGRATIONS, 0),
    )
    concurrent = []
    for migrations_dir, first_number in first_registered_number:
        for path in sorted(migrations_dir.glob("*.notx.sql")):
            if int(path.name[:4]) < first_number:
                continue
            if _CONCURRENT_INDEX_RE.search(_without_sql_comments(path.read_text())):
                concurrent.append(path.name)

    assert IDLE_EPISODE_INDEX.name in concurrent
    assert [name for name in concurrent if name not in NOTX_RECOVERIES] == []
    # The phrase inside a comment is not a build.
    assert not _CONCURRENT_INDEX_RE.search(
        _without_sql_comments(
            "-- CREATE INDEX CONCURRENTLY probe_idx ON jobs (id);\n"
            "/* CREATE UNIQUE INDEX CONCURRENTLY probe_idx ON jobs (id); */\n"
            "SELECT 1;\n"
        )
    )


def _builds_only_its_index(sql: str, recovery: ConcurrentIndexRecovery) -> bool:
    """One statement, and it builds exactly the registered index."""
    statements = _sql_statements(sql)
    return len(statements) == 1 and (
        re.fullmatch(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS "
            f"{re.escape(recovery.index_name)} "
            rf"ON (?:public\.)?{re.escape(recovery.table_name)}\b.*",
            statements[0],
            re.IGNORECASE,
        )
        is not None
    )


def test_a_not_required_index_migration_builds_only_its_index_in_one_statement() -> (
    None
):
    # The runner executes the file's bytes only when the index is absent, so
    # a second statement or another index in the file would never converge.
    not_required = {
        filename: recovery
        for filename, recovery in NOTX_RECOVERIES.items()
        if not recovery.required
    }
    assert IDLE_EPISODE_INDEX.name in not_required
    for filename, recovery in not_required.items():
        paths = [
            migrations_dir / filename
            for migrations_dir in (APP_MIGRATIONS, VECTOR_MIGRATIONS, AUDIT_MIGRATIONS)
            if (migrations_dir / filename).is_file()
        ]
        assert len(paths) == 1, filename
        assert _builds_only_its_index(paths[0].read_text(), recovery), filename

    # The check refuses what it must refuse.
    recovery = NOTX_RECOVERIES[IDLE_EPISODE_INDEX.name]
    statement = (
        f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {IDLE_EPISODE_INDEX_NAME} "
        "ON public.jobs (id) WHERE workspace_idle_episode IS NOT NULL;"
    )
    assert _builds_only_its_index(
        f"-- header; with a semicolon\n/* block; comment */\n{statement}\n",
        recovery,
    )
    for wrong in (
        f"{statement}\nCREATE TABLE second_statement_probe (id integer);",
        statement.replace(IDLE_EPISODE_INDEX_NAME, "another_idx"),
        statement.replace("public.jobs", "public.jobs_archive"),
        statement.replace(" IF NOT EXISTS", ""),
        statement.replace("CREATE INDEX", "CREATE UNIQUE INDEX"),
        f"-- {statement}\nSELECT 1;",
    ):
        assert not _builds_only_its_index(wrong, recovery), wrong


def test_a_failure_without_text_records_the_exception_type() -> None:
    assert migrate_module._failure_text(asyncio.TimeoutError()) == "TimeoutError"
    assert migrate_module._failure_text(RuntimeError("x")) == "x"


@pytest_asyncio.fixture
async def idle_episode_db(recovery_db: asyncpg.Pool):
    async with recovery_db.acquire() as conn:
        await conn.execute("DROP TABLE IF EXISTS after_optional_index_probe")
    return recovery_db


def _stage_idle_episode_chain(
    tmp_path: Path,
    *,
    with_index: bool,
    with_follower: bool = False,
) -> Path:
    """Stage the column, then the real 0593 and a later notx file when asked."""
    migrations_dir = tmp_path / "idle-episode"
    migrations_dir.mkdir(exist_ok=True)
    (migrations_dir / IDLE_EPISODE_COLUMN).write_text(
        "ALTER TABLE jobs ADD COLUMN workspace_idle_episode jsonb;\n"
    )
    if with_index:
        (migrations_dir / IDLE_EPISODE_INDEX.name).write_bytes(
            IDLE_EPISODE_INDEX.read_bytes()
        )
    if with_follower:
        (migrations_dir / AFTER_OPTIONAL_INDEX).write_text(
            "CREATE TABLE after_optional_index_probe (id integer PRIMARY KEY);\n"
        )
    return migrations_dir


def _shorten_optional_index_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(migrate_module, "OPTIONAL_INDEX_STATEMENT_TIMEOUT_S", 1.0)


async def _open_snapshot_blocker(dsn: str) -> asyncpg.Connection:
    """Hold an open snapshot: a concurrent index build waits for it to end."""
    blocker = await asyncpg.connect(dsn)
    await blocker.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    await blocker.fetchval("SELECT count(*) FROM jobs")
    return blocker


async def _idle_episode_index(conn: asyncpg.Connection) -> asyncpg.Record | None:
    return await conn.fetchrow(
        """
        SELECT i.indexrelid AS index_oid,
               i.indisunique, i.indisvalid, i.indisready, i.indislive,
               i.indnatts,
               pg_get_indexdef(i.indexrelid, 1, TRUE) AS first_key,
               pg_get_expr(i.indpred, i.indrelid) AS predicate
        FROM pg_index AS i
        WHERE i.indexrelid = to_regclass($1)
        """,
        IDLE_EPISODE_INDEX_NAME,
    )


async def _idle_episode_ledger(conn: asyncpg.Connection) -> asyncpg.Record | None:
    return await conn.fetchrow(
        "SELECT checksum, success, error FROM schema_migrations WHERE filename = $1",
        IDLE_EPISODE_INDEX.name,
    )


def _assert_built_idle_episode_index(health: asyncpg.Record | None) -> None:
    assert health is not None
    assert health["indisunique"] is False
    assert health["indisvalid"] is True
    assert health["indisready"] is True
    assert health["indislive"] is True
    assert health["indnatts"] == 1
    assert health["first_key"] == "id"
    assert health["predicate"] == "(workspace_idle_episode IS NOT NULL)"


def _assert_applied_idle_episode_ledger(ledger: asyncpg.Record | None) -> None:
    assert ledger is not None
    assert ledger["success"] is True
    assert ledger["error"] is None
    assert (
        ledger["checksum"]
        == hashlib.sha256(IDLE_EPISODE_INDEX.read_bytes()).hexdigest()
    )


@pytest.mark.asyncio
async def test_a_blocked_optional_index_build_does_not_stop_the_run(
    idle_episode_db: asyncpg.Pool,
    recovery_pg_dsn: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _shorten_optional_index_timeout(monkeypatch)
    await run_migrations(
        idle_episode_db, _stage_idle_episode_chain(tmp_path, with_index=False)
    )
    chain = _stage_idle_episode_chain(tmp_path, with_index=True, with_follower=True)

    # The orchestrator's pool gives every statement 60 seconds; this pool gives
    # it 2, so that a build the runner does not limit still ends quickly.
    short_pool = await asyncpg.create_pool(
        recovery_pg_dsn, min_size=1, max_size=4, command_timeout=2
    )
    blocker = await _open_snapshot_blocker(recovery_pg_dsn)
    try:
        caplog.set_level(logging.WARNING, logger=migrate_module.__name__)
        await run_migrations(short_pool, chain)

        assert [
            record.getMessage()
            for record in caplog.records
            if record.levelno == logging.WARNING
            and IDLE_EPISODE_INDEX_NAME in record.getMessage()
        ] == [
            f"Index {IDLE_EPISODE_INDEX_NAME} could not be built now "
            "(TimeoutError). The orchestrator starts without it and tries "
            "again at its next start."
        ]
        async with idle_episode_db.acquire() as conn:
            ledger = await _idle_episode_ledger(conn)
            assert ledger is not None
            assert ledger["success"] is False
            assert "TimeoutError" in ledger["error"]
            assert await conn.fetchval(
                "SELECT success FROM schema_migrations WHERE filename = $1",
                AFTER_OPTIONAL_INDEX,
            )
            assert await conn.fetchval(
                "SELECT to_regclass('after_optional_index_probe') IS NOT NULL"
            )

        # The next start, with the snapshot still open, on a pool without a
        # client timeout: only the runner's own limit can end the clean-up.
        await asyncio.wait_for(run_migrations(idle_episode_db, chain), timeout=15)
        async with idle_episode_db.acquire() as conn:
            ledger = await _idle_episode_ledger(conn)
            assert ledger is not None
            assert ledger["success"] is False
            assert "TimeoutError" in ledger["error"]
    finally:
        await blocker.close()
        await short_pool.close()


@pytest.mark.asyncio
async def test_the_next_run_drops_the_invalid_index_and_builds_it(
    idle_episode_db: asyncpg.Pool,
    recovery_pg_dsn: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _shorten_optional_index_timeout(monkeypatch)
    await run_migrations(
        idle_episode_db, _stage_idle_episode_chain(tmp_path, with_index=False)
    )
    chain = _stage_idle_episode_chain(tmp_path, with_index=True)

    blocker = await _open_snapshot_blocker(recovery_pg_dsn)
    try:
        # The pool has no client timeout: only the runner's own limit ends the
        # blocked build.
        await asyncio.wait_for(run_migrations(idle_episode_db, chain), timeout=15)
        async with idle_episode_db.acquire() as conn:
            health = await _idle_episode_index(conn)
            assert health is not None
            assert health["indisvalid"] is False
            ledger = await _idle_episode_ledger(conn)
            assert ledger is not None
            assert ledger["success"] is False
    finally:
        await blocker.close()

    await run_migrations(idle_episode_db, chain)

    async with idle_episode_db.acquire() as conn:
        _assert_built_idle_episode_index(await _idle_episode_index(conn))
        _assert_applied_idle_episode_ledger(await _idle_episode_ledger(conn))


@pytest.mark.asyncio
async def test_an_invalid_index_without_a_ledger_row_is_rebuilt(
    idle_episode_db: asyncpg.Pool,
    recovery_pg_dsn: str,
    tmp_path: Path,
) -> None:
    await run_migrations(
        idle_episode_db, _stage_idle_episode_chain(tmp_path, with_index=False)
    )

    blocker = await _open_snapshot_blocker(recovery_pg_dsn)
    try:
        builder = await asyncpg.connect(recovery_pg_dsn)
        try:
            await builder.execute("SET statement_timeout = '500ms'")
            with pytest.raises(asyncpg.QueryCanceledError):
                await builder.execute(IDLE_EPISODE_INDEX.read_text())
        finally:
            await builder.close()
    finally:
        await blocker.close()

    async with idle_episode_db.acquire() as conn:
        health = await _idle_episode_index(conn)
        assert health is not None
        assert health["indisvalid"] is False
        assert await _idle_episode_ledger(conn) is None

    await run_migrations(
        idle_episode_db, _stage_idle_episode_chain(tmp_path, with_index=True)
    )

    async with idle_episode_db.acquire() as conn:
        _assert_built_idle_episode_index(await _idle_episode_index(conn))
        _assert_applied_idle_episode_ledger(await _idle_episode_ledger(conn))


@pytest.mark.asyncio
async def test_a_valid_index_of_another_shape_under_the_name_is_rebuilt(
    idle_episode_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    await run_migrations(
        idle_episode_db, _stage_idle_episode_chain(tmp_path, with_index=False)
    )
    async with idle_episode_db.acquire() as conn:
        await conn.execute(f"CREATE INDEX {IDLE_EPISODE_INDEX_NAME} ON jobs (id)")
        wrong = await _idle_episode_index(conn)
        assert wrong is not None
        assert wrong["indisvalid"] is True
        assert wrong["predicate"] is None

    await run_migrations(
        idle_episode_db, _stage_idle_episode_chain(tmp_path, with_index=True)
    )

    async with idle_episode_db.acquire() as conn:
        _assert_built_idle_episode_index(await _idle_episode_index(conn))
        _assert_applied_idle_episode_ledger(await _idle_episode_ledger(conn))


@pytest.mark.asyncio
async def test_a_healthy_optional_index_without_a_ledger_row_is_recorded(
    idle_episode_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    await run_migrations(
        idle_episode_db, _stage_idle_episode_chain(tmp_path, with_index=False)
    )
    async with idle_episode_db.acquire() as conn:
        # As if the build committed and the process died before its ledger row.
        await conn.execute(IDLE_EPISODE_INDEX.read_text())
        before = await _idle_episode_index(conn)
        _assert_built_idle_episode_index(before)
        assert await _idle_episode_ledger(conn) is None

    await run_migrations(
        idle_episode_db, _stage_idle_episode_chain(tmp_path, with_index=True)
    )

    async with idle_episode_db.acquire() as conn:
        after = await _idle_episode_index(conn)
        _assert_built_idle_episode_index(after)
        assert after["index_oid"] == before["index_oid"]
        _assert_applied_idle_episode_ledger(await _idle_episode_ledger(conn))


@pytest.mark.asyncio
async def test_two_runners_build_the_optional_index_once(
    idle_episode_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    chain = _stage_idle_episode_chain(tmp_path, with_index=True)

    await asyncio.gather(
        run_migrations(idle_episode_db, chain),
        run_migrations(idle_episode_db, chain),
    )

    async with idle_episode_db.acquire() as conn:
        assert (
            await conn.fetchval(
                "SELECT count(*) FROM schema_migrations WHERE filename = $1",
                IDLE_EPISODE_INDEX.name,
            )
            == 1
        )
        _assert_applied_idle_episode_ledger(await _idle_episode_ledger(conn))
        _assert_built_idle_episode_index(await _idle_episode_index(conn))


@pytest.mark.asyncio
async def test_a_failing_unregistered_notx_migration_stops_this_run_and_the_next(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    migrations_dir = tmp_path / "unregistered-notx-failure"
    migrations_dir.mkdir()
    filename = "0001_unregistered_index_probe.notx.sql"
    assert filename not in NOTX_RECOVERIES
    (migrations_dir / filename).write_text(
        "CREATE INDEX CONCURRENTLY unregistered_probe_idx ON jobs (no_such_column);\n"
    )

    with pytest.raises(asyncpg.UndefinedColumnError):
        await run_migrations(recovery_db, migrations_dir)

    async with recovery_db.acquire() as conn:
        ledger = await conn.fetchrow(
            "SELECT success, error FROM schema_migrations WHERE filename = $1",
            filename,
        )
        assert ledger is not None
        assert ledger["success"] is False
        assert "no_such_column" in ledger["error"]

    with pytest.raises(
        RuntimeError,
        match=(rf"dirty migration '{re.escape(filename)}' .*manual repair required"),
    ):
        await run_migrations(recovery_db, migrations_dir)


@pytest.mark.asyncio
async def test_the_migrate_command_fails_while_a_migration_is_left_failed(
    idle_episode_db: asyncpg.Pool,
    recovery_pg_dsn: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """CI and the schema snapshot run the command; it must not pass a failure.

    The orchestrator's own start goes on past a failed index that is not
    required (the tests above); ``python -m orchestrator.database.migrate``
    after a real run exits non-zero while any row is still recorded as failed.
    """
    _shorten_optional_index_timeout(monkeypatch)

    async def migrate_command(migrations_dir: Path, *options: str) -> int:
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "migrate",
                "--dir",
                str(migrations_dir),
                "--database-url",
                recovery_pg_dsn,
                *options,
            ],
        )
        return await asyncio.wait_for(migrate_module._main(), timeout=15)

    assert (
        await migrate_command(_stage_idle_episode_chain(tmp_path, with_index=False))
        == 0
    )
    chain = _stage_idle_episode_chain(tmp_path, with_index=True)
    capsys.readouterr()

    blocker = await _open_snapshot_blocker(recovery_pg_dsn)
    try:
        assert await migrate_command(chain) != 0
        error_output = capsys.readouterr().err
        assert IDLE_EPISODE_INDEX.name in error_output
        assert "TimeoutError" in error_output
        # A dry run never reads the result of the non-transactional pass.
        assert await migrate_command(chain, "--dry-run") == 0
    finally:
        await blocker.close()

    assert await migrate_command(chain) == 0
    async with idle_episode_db.acquire() as conn:
        _assert_built_idle_episode_index(await _idle_episode_index(conn))
        _assert_applied_idle_episode_ledger(await _idle_episode_ledger(conn))


# --------------------------------------------------------------------------
# 0597: an optional index with INCLUDE columns
# --------------------------------------------------------------------------

LIVE_TOP_LEVEL_INDEX = APP_MIGRATIONS / "0597_jobs_live_top_level_idx.notx.sql"
LIVE_TOP_LEVEL_INDEX_NAME = "idx_jobs_live_top_level"
LIVE_TOP_LEVEL_COLUMNS = "0596_live_top_level_columns.sql"


def test_0597_is_registered_as_a_not_required_index_with_its_include_columns() -> None:
    recovery = NOTX_RECOVERIES[LIVE_TOP_LEVEL_INDEX.name]
    assert recovery.index_name == LIVE_TOP_LEVEL_INDEX_NAME
    assert recovery.table_name == "jobs"
    assert recovery.unique is False
    assert recovery.required is False
    assert recovery.cleanup_filename is None
    assert recovery.replay_filename is None
    assert recovery.include_columns == ("status", "user_id", "origin")
    assert recovery.key_definitions[0] == "project_id"
    assert recovery.key_definitions[2:] == ("created_at", "id")
    # Indexes registered before INCLUDE was supported keep none.
    assert NOTX_RECOVERIES[IDLE_EPISODE_INDEX.name].include_columns == ()
    assert NOTX_RECOVERIES[CREATE_INDEX.name].include_columns == ()


def _stage_live_top_level_chain(tmp_path: Path, *, with_index: bool) -> Path:
    """The jobs columns the index reads, with the production types (the
    catalog prints ``status``'s casts from its varchar type), then 0597."""
    migrations_dir = tmp_path / "live-top-level"
    migrations_dir.mkdir(exist_ok=True)
    (migrations_dir / LIVE_TOP_LEVEL_COLUMNS).write_text(
        "ALTER TABLE jobs ALTER COLUMN status TYPE character varying(50), "
        "ADD COLUMN project_id uuid, ADD COLUMN user_id uuid, "
        "ADD COLUMN origin text NOT NULL DEFAULT 'user';\n"
    )
    if with_index:
        (migrations_dir / LIVE_TOP_LEVEL_INDEX.name).write_bytes(
            LIVE_TOP_LEVEL_INDEX.read_bytes()
        )
    return migrations_dir


async def _live_top_level_state(conn: asyncpg.Connection) -> tuple[Any, bool, Any]:
    recovery = NOTX_RECOVERIES[LIVE_TOP_LEVEL_INDEX.name]
    state = await _concurrent_index_state(conn, recovery)
    ledger = await conn.fetchrow(
        "SELECT success, error FROM schema_migrations WHERE filename = $1",
        LIVE_TOP_LEVEL_INDEX.name,
    )
    oid = await conn.fetchval("SELECT to_regclass($1)::oid", LIVE_TOP_LEVEL_INDEX_NAME)
    return oid, _is_expected_concurrent_index(state, recovery), ledger


@pytest.mark.asyncio
async def test_the_0597_index_converges_and_a_second_run_keeps_it(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    chain = _stage_live_top_level_chain(tmp_path, with_index=True)
    await run_migrations(recovery_db, chain)
    async with recovery_db.acquire() as conn:
        oid, expected, ledger = await _live_top_level_state(conn)
    assert expected, "the registry names the shape 0597 builds"
    assert ledger["success"] is True and ledger["error"] is None

    # As if the build committed and the process died before its ledger row:
    # the next run records the healthy index instead of rebuilding it.
    async with recovery_db.acquire() as conn:
        await conn.execute(
            "DELETE FROM schema_migrations WHERE filename = $1",
            LIVE_TOP_LEVEL_INDEX.name,
        )
    await run_migrations(recovery_db, chain)
    async with recovery_db.acquire() as conn:
        again, expected, ledger = await _live_top_level_state(conn)
    assert again == oid and expected
    assert ledger["success"] is True


@pytest.mark.asyncio
async def test_a_same_name_index_without_the_include_columns_is_rebuilt(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    await run_migrations(
        recovery_db, _stage_live_top_level_chain(tmp_path, with_index=False)
    )
    statement = _sql_statements(LIVE_TOP_LEVEL_INDEX.read_text())[0]
    without_include = statement.replace(
        " INCLUDE (status, user_id, origin)", ""
    ).replace(" CONCURRENTLY", "")
    assert "INCLUDE" not in without_include
    async with recovery_db.acquire() as conn:
        await conn.execute(without_include)
        wrong, expected, _ = await _live_top_level_state(conn)
    assert wrong is not None and not expected

    await run_migrations(
        recovery_db, _stage_live_top_level_chain(tmp_path, with_index=True)
    )
    async with recovery_db.acquire() as conn:
        rebuilt, expected, ledger = await _live_top_level_state(conn)
    assert rebuilt != wrong and expected
    assert ledger["success"] is True


# --------------------------------------------------------------------------
# 0598: the session journal's turn-lifecycle index (INCLUDE, descending keys)
# --------------------------------------------------------------------------

TURN_LIFECYCLE_INDEX = APP_MIGRATIONS / "0598_thread_events_turn_lifecycle_idx.notx.sql"
TURN_LIFECYCLE_INDEX_NAME = "idx_thread_events_turn_lifecycle"
TURN_LIFECYCLE_TABLE = "0597_thread_events_table.sql"


def test_0598_is_registered_as_a_not_required_index_with_its_include_columns() -> None:
    recovery = NOTX_RECOVERIES[TURN_LIFECYCLE_INDEX.name]
    assert recovery.index_name == TURN_LIFECYCLE_INDEX_NAME
    assert recovery.table_name == "thread_events"
    assert recovery.unique is False
    assert recovery.required is False
    assert recovery.cleanup_filename is None
    assert recovery.replay_filename is None
    assert recovery.key_definitions == ("thread_id", "epoch", "seq")
    assert recovery.include_columns == ("kind", "created_at")


def _stage_turn_lifecycle_chain(tmp_path: Path, *, with_index: bool) -> Path:
    """The journal table with the production column types, then 0598."""
    migrations_dir = tmp_path / "turn-lifecycle"
    migrations_dir.mkdir(exist_ok=True)
    (migrations_dir / TURN_LIFECYCLE_TABLE).write_text(
        "CREATE TABLE thread_events (id bigint NOT NULL, thread_id uuid NOT NULL, "
        "epoch integer NOT NULL, seq bigint NOT NULL, kind text NOT NULL, "
        "payload jsonb NOT NULL, created_at timestamptz DEFAULT now() NOT NULL);\n"
    )
    if with_index:
        (migrations_dir / TURN_LIFECYCLE_INDEX.name).write_bytes(
            TURN_LIFECYCLE_INDEX.read_bytes()
        )
    return migrations_dir


async def _turn_lifecycle_state(conn: asyncpg.Connection) -> tuple[Any, bool, Any]:
    recovery = NOTX_RECOVERIES[TURN_LIFECYCLE_INDEX.name]
    state = await _concurrent_index_state(conn, recovery)
    ledger = await conn.fetchrow(
        "SELECT success, error FROM schema_migrations WHERE filename = $1",
        TURN_LIFECYCLE_INDEX.name,
    )
    oid = await conn.fetchval("SELECT to_regclass($1)::oid", TURN_LIFECYCLE_INDEX_NAME)
    return oid, _is_expected_concurrent_index(state, recovery), ledger


@pytest.mark.asyncio
async def test_the_0598_index_converges_and_a_second_run_keeps_it(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    chain = _stage_turn_lifecycle_chain(tmp_path, with_index=True)
    await run_migrations(recovery_db, chain)
    async with recovery_db.acquire() as conn:
        oid, expected, ledger = await _turn_lifecycle_state(conn)
    assert expected, "the registry names the shape 0598 builds"
    assert ledger["success"] is True and ledger["error"] is None

    async with recovery_db.acquire() as conn:
        await conn.execute(
            "DELETE FROM schema_migrations WHERE filename = $1",
            TURN_LIFECYCLE_INDEX.name,
        )
    await run_migrations(recovery_db, chain)
    async with recovery_db.acquire() as conn:
        again, expected, ledger = await _turn_lifecycle_state(conn)
    assert again == oid and expected
    assert ledger["success"] is True


@pytest.mark.asyncio
async def test_a_same_name_journal_index_without_the_include_columns_is_rebuilt(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    await run_migrations(
        recovery_db, _stage_turn_lifecycle_chain(tmp_path, with_index=False)
    )
    statement = _sql_statements(TURN_LIFECYCLE_INDEX.read_text())[0]
    without_include = statement.replace(" INCLUDE (kind, created_at)", "").replace(
        " CONCURRENTLY", ""
    )
    assert "INCLUDE" not in without_include
    async with recovery_db.acquire() as conn:
        await conn.execute(without_include)
        wrong, expected, _ = await _turn_lifecycle_state(conn)
    assert wrong is not None and not expected

    await run_migrations(
        recovery_db, _stage_turn_lifecycle_chain(tmp_path, with_index=True)
    )
    async with recovery_db.acquire() as conn:
        rebuilt, expected, ledger = await _turn_lifecycle_state(conn)
    assert rebuilt != wrong and expected
    assert ledger["success"] is True


# --------------------------------------------------------------------------
# 0602-0608: an officer's two automations and its one unfinished worker job
# --------------------------------------------------------------------------

OFFICER_ROLE_DEDUPE = APP_MIGRATIONS / "0602_automations_officer_role_dedupe.sql"
OFFICER_ROLE_DROP = APP_MIGRATIONS / "0603_drop_automations_officer_role_uniq.notx.sql"
OFFICER_ROLE_INDEX = APP_MIGRATIONS / "0604_automations_officer_role_uniq.notx.sql"
OFFICER_WORKER_DEDUPE = (
    APP_MIGRATIONS / "0605_jobs_unfinished_officer_worker_dedupe.sql"
)
OFFICER_WORKER_DROP = (
    APP_MIGRATIONS / "0606_drop_jobs_unfinished_officer_worker_uniq.notx.sql"
)
OFFICER_WORKER_INDEX = (
    APP_MIGRATIONS / "0607_jobs_unfinished_officer_worker_uniq.notx.sql"
)
AUTOMATION_JOBS_INDEX = APP_MIGRATIONS / "0608_jobs_automation_created_idx.notx.sql"
OFFICER_PROJECT = UUID("30000000-0000-4000-8000-000000000001")
OFFICER_WORKER_AUTOMATION = UUID("30000000-0000-4000-8000-0000000000a3")


def test_the_officer_indexes_are_registered_with_their_files() -> None:
    for build, cleanup, replay, table in (
        (OFFICER_ROLE_INDEX, OFFICER_ROLE_DROP, OFFICER_ROLE_DEDUPE, "automations"),
        (OFFICER_WORKER_INDEX, OFFICER_WORKER_DROP, OFFICER_WORKER_DEDUPE, "jobs"),
    ):
        recovery = NOTX_RECOVERIES[build.name]
        assert recovery.unique is True and recovery.required is True
        assert recovery.table_name == table
        assert recovery.cleanup_filename == cleanup.name
        assert recovery.replay_filename == replay.name
        # A fresh database applies the files in name order: the clean-up
        # must come before the build, or it would drop the built index.
        assert replay.name < cleanup.name < build.name
        assert cleanup.is_file() and replay.is_file() and build.is_file()
        drop = _sql_statements(cleanup.read_text())
        assert drop == [f"DROP INDEX CONCURRENTLY IF EXISTS {recovery.index_name}"]

    assert NOTX_RECOVERIES[OFFICER_ROLE_INDEX.name].key_definitions == (
        "project_id",
        "officer",
        "officer_role",
    )
    assert NOTX_RECOVERIES[OFFICER_WORKER_INDEX.name].key_definitions == (
        "automation_id",
    )
    runs = NOTX_RECOVERIES[AUTOMATION_JOBS_INDEX.name]
    assert runs.unique is False and runs.required is False
    assert runs.key_definitions == ("automation_id", "created_at")
    line = NOTX_RECOVERIES["0644_scheduled_jobs_officer_line_idx.notx.sql"]
    assert (line.unique, line.required) == (False, False)
    assert line.table_name == "scheduled_jobs"
    assert line.key_definitions == ("automation_id", "start_at")


def test_the_worker_dedupe_and_its_index_name_the_same_statuses() -> None:
    # 0605 retires what 0607 would refuse; a status in one list and not in
    # the other would leave a duplicate the build fails on, or take the role
    # from a job the index allows.
    def statuses(path: Path) -> list[tuple[str, ...]]:
        text = _without_sql_comments(path.read_text())
        return [
            tuple(re.findall(r"'([a-z_]+)'", listed))
            for listed in re.findall(r"status IN \(([^)]*)\)", text)
        ]

    in_index = statuses(OFFICER_WORKER_INDEX)
    in_dedupe = statuses(OFFICER_WORKER_DEDUPE)
    assert len(in_index) == 1 and len(in_dedupe) == 2
    assert set(in_dedupe) == set(in_index)
    assert "pending_review" not in in_index[0]


def _stage_officer_role_chain(tmp_path: Path) -> Path:
    """The automations columns the dedupe and the index read, then the trio."""
    migrations_dir = tmp_path / "officer-role"
    migrations_dir.mkdir(exist_ok=True)
    (migrations_dir / "0601_automations_table.sql").write_text(
        "DROP TABLE IF EXISTS automations CASCADE;\n"
        "CREATE TABLE automations (id uuid PRIMARY KEY, project_id uuid, "
        "name text NOT NULL, officer text, officer_role text, "
        "officer_state jsonb NOT NULL DEFAULT '{}'::jsonb, "
        "enabled boolean NOT NULL DEFAULT true, next_run_at timestamptz, "
        "last_status text, created_at timestamptz NOT NULL DEFAULT now(), "
        "updated_at timestamptz NOT NULL DEFAULT now());\n"
    )
    for source in (OFFICER_ROLE_DEDUPE, OFFICER_ROLE_DROP, OFFICER_ROLE_INDEX):
        (migrations_dir / source.name).write_bytes(source.read_bytes())
    return migrations_dir


def _stage_officer_worker_chain(tmp_path: Path) -> Path:
    """The jobs columns with the production types, then the trio and 0608."""
    migrations_dir = tmp_path / "officer-worker"
    migrations_dir.mkdir(exist_ok=True)
    (migrations_dir / "0600_jobs_automation_link.sql").write_text(
        "ALTER TABLE jobs ALTER COLUMN status TYPE character varying(50), "
        "ADD COLUMN automation_id uuid, ADD COLUMN officer_role text;\n"
    )
    for source in (
        OFFICER_WORKER_DEDUPE,
        OFFICER_WORKER_DROP,
        OFFICER_WORKER_INDEX,
        AUTOMATION_JOBS_INDEX,
    ):
        (migrations_dir / source.name).write_bytes(source.read_bytes())
    return migrations_dir


async def _race_rows_into_the_build(
    conn: asyncpg.Connection, *, index_name: str, insert_sql: str
) -> None:
    """Rows that land after the replay step and before PostgreSQL scans the
    table: the build itself fails and leaves an INVALID index behind."""
    await conn.execute(
        f"""
        CREATE FUNCTION inject_officer_race() RETURNS event_trigger
        LANGUAGE plpgsql AS $race$
        BEGIN
            IF current_query() LIKE
               '%CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS {index_name}%'
            THEN
                {insert_sql}
            END IF;
        END
        $race$;
        CREATE EVENT TRIGGER inject_officer_race
            ON ddl_command_start
            WHEN TAG IN ('CREATE INDEX')
            EXECUTE FUNCTION inject_officer_race();
        """
    )


async def _stop_the_race(conn: asyncpg.Connection) -> None:
    await conn.execute("DROP EVENT TRIGGER IF EXISTS inject_officer_race")
    await conn.execute("DROP FUNCTION IF EXISTS inject_officer_race()")


async def _built(conn: asyncpg.Connection, build: Path) -> tuple[bool, Any]:
    recovery = NOTX_RECOVERIES[build.name]
    state = await _concurrent_index_state(conn, recovery)
    ledger = await conn.fetchrow(
        "SELECT success, error FROM schema_migrations WHERE filename = $1",
        build.name,
    )
    return _is_expected_concurrent_index(state, recovery), ledger


@pytest.mark.asyncio
async def test_a_second_row_for_an_officer_role_is_retired_and_the_index_built(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    chain = _stage_officer_role_chain(tmp_path)
    first = UUID("30000000-0000-4000-8000-0000000000a1")
    second = UUID("30000000-0000-4000-8000-0000000000a2")
    worker = UUID("30000000-0000-4000-8000-0000000000a4")
    elsewhere = UUID("30000000-0000-4000-8000-0000000000a5")
    ordinary = UUID("30000000-0000-4000-8000-0000000000a6")
    other_project = UUID("30000000-0000-4000-8000-000000000002")
    async with recovery_db.acquire() as conn:
        try:
            await _race_rows_into_the_build(
                conn,
                index_name="uq_automations_officer_role",
                insert_sql=f"""
                INSERT INTO automations
                    (id, project_id, name, officer, officer_role, officer_state,
                     next_run_at, created_at)
                VALUES
                    ('{first}', '{OFFICER_PROJECT}', 'wake', 'assistant', 'wake',
                     '{{}}', now(), now() - interval '2 hours'),
                    ('{second}', '{OFFICER_PROJECT}', 'wake again', 'assistant',
                     'wake', '{{"last_wake_job": "kept"}}', now(),
                     now() - interval '1 hour'),
                    ('{worker}', '{OFFICER_PROJECT}', 'worker', 'assistant',
                     'worker', '{{}}', NULL, now()),
                    ('{elsewhere}', '{other_project}', 'wake', 'assistant', 'wake',
                     '{{}}', now(), now()),
                    ('{ordinary}', NULL, 'nightly', NULL, NULL, '{{}}', now(),
                     now());
                """,
            )
            with pytest.raises(asyncpg.UniqueViolationError):
                await run_migrations(recovery_db, chain)
            expected, ledger = await _built(conn, OFFICER_ROLE_INDEX)
            assert not expected
            assert ledger["success"] is False and "duplicated" in ledger["error"]
        finally:
            await _stop_the_race(conn)

    await run_migrations(recovery_db, chain)
    await run_migrations(recovery_db, chain)

    async with recovery_db.acquire() as conn:
        expected, ledger = await _built(conn, OFFICER_ROLE_INDEX)
        assert expected
        assert ledger["success"] is True and ledger["error"] is None
        rows = {
            row["id"]: row
            for row in await conn.fetch(
                "SELECT id, officer, officer_role, enabled, next_run_at, "
                "last_status, officer_state FROM automations"
            )
        }
        # The oldest row stays the officer's wake check; the worker, the same
        # name in another project and an ordinary automation are untouched.
        for kept, role in (
            (first, "wake"),
            (worker, "worker"),
            (elsewhere, "wake"),
            (ordinary, None),
        ):
            assert rows[kept]["officer_role"] == role, kept
            assert rows[kept]["enabled"] is True
            assert json.loads(rows[kept]["officer_state"]) == {}
        retired = rows[second]
        assert retired["officer"] is None and retired["officer_role"] is None
        assert retired["enabled"] is False and retired["next_run_at"] is None
        assert "second row" in retired["last_status"]
        assert json.loads(retired["officer_state"]) == {
            "last_wake_job": "kept",
            "officer_dedupe": {
                "migration": "0602_automations_officer_role_dedupe",
                "officer": "assistant",
                "officer_role": "wake",
                "winner_automation_id": str(first),
            },
        }
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(
                "INSERT INTO automations (id, project_id, name, officer, "
                "officer_role) VALUES ($1, $2, 'third', 'assistant', 'wake')",
                uuid4(),
                OFFICER_PROJECT,
            )
        await conn.execute("DROP TABLE automations CASCADE")


@pytest.mark.asyncio
async def test_a_second_unfinished_worker_job_loses_its_role_and_the_index_is_built(
    recovery_db: asyncpg.Pool,
    tmp_path: Path,
) -> None:
    chain = _stage_officer_worker_chain(tmp_path)
    jobs = {
        name: UUID(f"30000000-0000-4000-8000-0000000000c{number}")
        for number, name in enumerate(
            ("oldest", "later", "latest", "done", "in_review", "wake_a", "wake_b"), 1
        )
    }
    wake_automation = UUID("30000000-0000-4000-8000-0000000000a1")
    worker = OFFICER_WORKER_AUTOMATION
    async with recovery_db.acquire() as conn:
        try:
            await _race_rows_into_the_build(
                conn,
                index_name="uq_jobs_unfinished_officer_worker",
                insert_sql=f"""
                INSERT INTO jobs
                    (id, status, automation_id, officer_role, context, created_at)
                VALUES
                    ('{jobs["oldest"]}', 'processing', '{worker}', 'worker',
                     '{{"n": 1}}', now() - interval '3 hours'),
                    ('{jobs["later"]}', 'created', '{worker}', 'worker',
                     '{{"n": 2}}', now() - interval '2 hours'),
                    ('{jobs["latest"]}', 'waiting_for_reply', '{worker}', 'worker',
                     '{{"n": 3}}', now() - interval '1 hour'),
                    ('{jobs["done"]}', 'completed', '{worker}', 'worker',
                     '{{"n": 4}}', now() - interval '5 hours'),
                    ('{jobs["in_review"]}', 'pending_review', '{worker}', 'worker',
                     '{{"n": 5}}', now() - interval '4 hours'),
                    ('{jobs["wake_a"]}', 'processing', '{wake_automation}', 'wake',
                     '{{"n": 6}}', now()),
                    ('{jobs["wake_b"]}', 'processing', '{wake_automation}', 'wake',
                     '{{"n": 7}}', now());
                """,
            )
            with pytest.raises(asyncpg.UniqueViolationError):
                await run_migrations(recovery_db, chain)
            expected, ledger = await _built(conn, OFFICER_WORKER_INDEX)
            assert not expected
            assert ledger["success"] is False and "duplicated" in ledger["error"]
        finally:
            await _stop_the_race(conn)

    await run_migrations(recovery_db, chain)
    await run_migrations(recovery_db, chain)

    async with recovery_db.acquire() as conn:
        for build in (OFFICER_WORKER_INDEX, AUTOMATION_JOBS_INDEX):
            expected, ledger = await _built(conn, build)
            assert expected, build.name
            assert ledger["success"] is True and ledger["error"] is None
        rows = {
            row["id"]: row
            for row in await conn.fetch(
                "SELECT id, status, automation_id, officer_role, context FROM jobs"
            )
        }
        roles = {name: rows[job_id]["officer_role"] for name, job_id in jobs.items()}
        assert roles == {
            "oldest": "worker",
            # Still running, as ordinary jobs of the same automation.
            "later": None,
            "latest": None,
            # A finished job and one a person reviews are outside the index.
            "done": "worker",
            "in_review": "worker",
            # Wake checks are not fenced by this index.
            "wake_a": "wake",
            "wake_b": "wake",
        }
        statuses = {name: rows[job_id]["status"] for name, job_id in jobs.items()}
        assert statuses["later"] == "created"
        assert statuses["latest"] == "waiting_for_reply"
        for number, name in enumerate(jobs, 1):
            assert json.loads(rows[jobs[name]]["context"]) == {"n": number}
            assert rows[jobs[name]]["automation_id"] is not None
        with pytest.raises(asyncpg.UniqueViolationError):
            await conn.execute(
                "INSERT INTO jobs (id, status, automation_id, officer_role) "
                "VALUES ($1, 'created', $2, 'worker')",
                uuid4(),
                worker,
            )
        # Once the running job has ended, the next worker job is allowed.
        await conn.execute(
            "UPDATE jobs SET status = 'completed' WHERE id = $1", jobs["oldest"]
        )
        await conn.execute(
            "INSERT INTO jobs (id, status, automation_id, officer_role) "
            "VALUES ($1, 'created', $2, 'worker')",
            uuid4(),
            worker,
        )
