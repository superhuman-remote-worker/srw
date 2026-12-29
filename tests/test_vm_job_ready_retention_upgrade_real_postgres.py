"""0340 never retroactively converts a genuinely issued Ready True parent."""

import pytest

from orchestrator.database.migrate import run_migrations
from tests.test_vm_job_retained_resume_real_postgres import (  # noqa: F401
    _base_db,
    _db_fixture,
    _pre_ssh_db,
    _retention_db,
    db as _resume_db,
    enabled,
    pg_dsn,
    postgres_db_fixture,
    pre_ssh_schema,
    retention_schema,
    resume_schema,
    whole_schema,
)
from tests.test_vm_ready_purge_cancel_replay_real_postgres import (  # noqa: F401
    _schema_applied,
)

db = _resume_db


@pytest.mark.asyncio
async def test_issued_true_parent_survives_upgrade_and_both_retention_gate_values(
    db, monkeypatch, tmp_path
):
    from tests import test_vm_ready_purge_cancel_replay_real_postgres as historical
    from orchestrator.services.vm_job_cancel_retention import acquire_cancel_retention

    state = await historical.ready_purge(db)
    await run_migrations(
        db._pool, historical.migrations_through(tmp_path / "migrations", "0340")
    )
    for gate in ("false", "true"):
        monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", gate)
        assert (
            await acquire_cancel_retention(
                state["recovery"], job_id=state["job_id"], identity=state["identity"]
            )
            is None
        )

    async def existing(_db):
        return state

    monkeypatch.setattr(historical, "ready_purge", existing)
    # Reuse the real provisioner completed-probe, signed native settlement,
    # repeated archive and public Delete regression over the issued old row. It
    # brings the schema from 0340 to today's first.
    await historical.test_ready_purge_actual_completed_probe_allows_repeated_archive_and_public_delete(
        db, monkeypatch
    )
