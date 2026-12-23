"""Until when the saved files of a finished job are kept, as the API shows it."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from orchestrator.services.snapshot_retention import snapshot_kept_until

ENDED = datetime(2026, 9, 1, 12, 0, tzinfo=timezone.utc)
TOUCHED = datetime(2026, 9, 3, 12, 0, tzinfo=timezone.utc)


def job(status="completed", *, snapshot=None, completed_at=ENDED, updated_at=TOUCHED):
    snapshot = {
        "status": "available",
        "created_at": "2026-05-01T00:00:00+00:00",
        **(snapshot or {}),
    }
    return {
        "status": status,
        "context": {"snapshot": snapshot},
        "completed_at": completed_at,
        "updated_at": updated_at,
    }


@pytest.mark.parametrize(
    ("row", "until"),
    [
        pytest.param(job(), "2026-11-30T12:00:00+00:00", id="completed"),
        # Neither has an end of its own that survives a Resume: the last
        # change is never before the end.
        pytest.param(job("failed"), "2026-12-02T12:00:00+00:00", id="failed"),
        pytest.param(job("cancelled"), "2026-12-02T12:00:00+00:00", id="cancelled"),
        pytest.param(
            job(completed_at=None), "2026-12-02T12:00:00+00:00", id="no-completed-at"
        ),
        # A kept workspace that was saved long after the job's end.
        pytest.param(
            job(snapshot={"created_at": "2026-10-01T00:00:00+00:00"}),
            "2026-12-30T00:00:00+00:00",
            id="saved-later",
        ),
        pytest.param(job("pending_review"), None, id="not-finished"),
        pytest.param(job("paused"), None, id="paused"),
        pytest.param(job(snapshot={"pinned": True}), None, id="pinned"),
        pytest.param(job(snapshot={"status": "gc_deleted"}), None, id="gone"),
        pytest.param({"status": "completed", "context": None}, None, id="none"),
        pytest.param(job(completed_at=None, updated_at=None), None, id="no-end"),
    ],
)
def test_the_date_counts_from_the_jobs_end(row, until, monkeypatch):
    monkeypatch.delenv("SNAPSHOT_RETENTION_DAYS", raising=False)

    assert snapshot_kept_until(row) == until
    assert snapshot_kept_until({**row, "context": json.dumps(row["context"])}) == until


def test_the_setting_moves_the_date(monkeypatch):
    monkeypatch.setenv("SNAPSHOT_RETENTION_DAYS", "10")
    assert snapshot_kept_until(job()) == "2026-09-11T12:00:00+00:00"
    monkeypatch.setenv("SNAPSHOT_RETENTION_DAYS", "ninety")
    assert snapshot_kept_until(job()) is None
