"""Until when the saved files of a finished job are kept, as the API shows it."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from orchestrator.services.snapshot_retention import (
    SETTING_COLUMN,
    ended_job_days,
    snapshot_kept_until,
    snapshot_retention_start,
)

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
def test_the_date_counts_from_the_jobs_end(row, until):
    assert snapshot_kept_until(row, 90) == until
    as_text = {**row, "context": json.dumps(row["context"])}
    assert snapshot_kept_until(as_text, 90) == until


def test_an_archive_that_is_written_right_now_stays():
    assert snapshot_retention_start(job()) == ENDED
    assert snapshot_retention_start(job(snapshot={"status": "capturing"})) is None


@pytest.mark.parametrize(
    "marker",
    [
        pytest.param({"vm": {"rootdisk": "kept"}}, id="vm-disk-kept"),
        pytest.param({"final_save": {"state": "due"}}, id="volume-kept"),
        pytest.param(
            {
                "workspace_container": {"_runtime_incarnation": "pod-a"},
                "_unsaved_workspace": {"runtime_incarnation": "pod-a"},
            },
            id="workspace-kept",
        ),
    ],
)
def test_no_date_while_the_last_files_may_still_be_saved(marker):
    row = job()
    row["context"] |= marker

    assert snapshot_kept_until(row, 90) is None


def test_the_saved_setting_moves_the_date(monkeypatch):
    monkeypatch.setenv("SNAPSHOT_RETENTION_DAYS", "10")

    def until(setting):
        row = {**job(), SETTING_COLUMN: setting}
        return snapshot_kept_until(row, ended_job_days(row))

    # Nobody saved a number: the chart's. An admin's counts before it.
    assert until(None) == "2026-09-11T12:00:00+00:00"
    assert until({"value": {"ended_session_days": 5}}) == "2026-09-11T12:00:00+00:00"
    assert until({"value": {"ended_job_days": 20}}) == "2026-09-21T12:00:00+00:00"
    assert until('{"value": {"ended_job_days": 20}}') == "2026-09-21T12:00:00+00:00"
    # For ever, and in doubt too.
    assert until({"value": {"ended_job_days": 0}}) is None
    assert until({"value": {"ended_job_days": "soon"}}) is None
    monkeypatch.setenv("SNAPSHOT_RETENTION_DAYS", "ninety")
    assert until(None) is None
    # A row that was read without the setting shows no date.
    assert ended_job_days(job()) == 0
