"""The daily sweep of uploads no job uses (``services.upload_retention``)."""

from __future__ import annotations

import asyncio
import functools
import logging
import os
import secrets
import shutil
import subprocess
import time
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import yaml

from orchestrator import uploads
from orchestrator.services import upload_retention
from orchestrator.services.upload_retention import delete_unused_uploads

ROOT = Path(__file__).resolve().parents[1]
DAY = 24 * 60 * 60


@pytest.fixture
def uploads_dir(tmp_path, monkeypatch):
    target = tmp_path / "uploads"
    target.mkdir()
    monkeypatch.setattr(uploads, "UPLOADS_DIR", target)
    return target


def _age(path: Path, days: float) -> None:
    stamp = time.time() - days * DAY
    os.utime(path, (stamp, stamp), follow_symlinks=False)


def _upload(root: Path, *, days: float, kind="documents", metadata=True) -> Path:
    stamp = int((time.time() - days * DAY) * 1000)
    upload = root / f"{kind}_{stamp}_{secrets.token_hex(8)}"
    upload.mkdir()
    (upload / "report.pdf").write_bytes(b"x" * 1000)
    if metadata:
        (upload / "metadata.json").write_text('{"user_id": "u"}')
    for entry in (*upload.iterdir(), upload):
        _age(entry, days)
    return upload


def _store(*referenced: Path):
    return AsyncMock(
        fetch=AsyncMock(return_value=[{"upload_id": p.name} for p in referenced])
    )


@pytest.mark.asyncio
async def test_only_old_uploads_nothing_names_are_deleted(uploads_dir, caplog):
    unused = _upload(uploads_dir, days=8)
    unfinished = _upload(uploads_dir, days=8, metadata=False)
    in_use = _upload(uploads_dir, days=400, kind="config")
    young = _upload(uploads_dir, days=6)

    with caplog.at_level(logging.INFO, logger=upload_retention.__name__):
        sweep = await delete_unused_uploads(_store(in_use), retention_days=7)

    assert not unused.exists() and not unfinished.exists()
    assert in_use.exists() and young.exists()
    assert (sweep.deleted, sweep.in_use) == (2, 1)
    assert sweep.freed_bytes == 2000 + len('{"user_id": "u"}')
    assert unused.name in caplog.text


@pytest.mark.asyncio
async def test_a_name_the_upload_route_never_gave_stays(uploads_dir, tmp_path):
    foreign = uploads_dir / "someone-elses-folder"
    foreign.mkdir()
    (foreign / "keep.txt").write_text("keep")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("keep")
    link = uploads_dir / f"documents_{1700000000000}_{secrets.token_hex(8)}"
    link.symlink_to(outside, target_is_directory=True)
    plain = uploads_dir / f"documents_{1700000000001}_{secrets.token_hex(8)}"
    plain.write_text("a file, not an upload")
    for path in (foreign, foreign / "keep.txt", outside, link, plain):
        _age(path, 30)

    sweep = await delete_unused_uploads(_store(), retention_days=7)

    assert sweep.deleted == 0
    assert (foreign / "keep.txt").exists() and (outside / "keep.txt").exists()
    assert link.is_symlink() and plain.exists()


@pytest.mark.asyncio
async def test_a_link_inside_an_upload_never_leads_out(uploads_dir, tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("keep")
    upload = _upload(uploads_dir, days=1)
    (upload / "link").symlink_to(outside, target_is_directory=True)
    for entry in (*upload.iterdir(), upload):
        _age(entry, 30)

    assert (await delete_unused_uploads(_store(), retention_days=7)).deleted == 1
    assert (outside / "keep.txt").read_text() == "keep"


@pytest.mark.asyncio
async def test_a_job_submitted_during_the_sweep_keeps_its_upload(uploads_dir):
    """The admission checked the upload, its row is not there yet."""
    upload = _upload(uploads_dir, days=30)

    async def admission_runs(*_args):
        uploads.authorize_upload_reference({"id": "u"}, upload.name)
        return []

    store = AsyncMock(fetch=AsyncMock(side_effect=admission_runs))
    assert (await delete_unused_uploads(store, retention_days=7)).deleted == 0
    assert (upload / "report.pdf").exists()


@pytest.mark.asyncio
async def test_nothing_is_deleted_when_the_references_cannot_be_read(uploads_dir):
    upload = _upload(uploads_dir, days=30)
    store = AsyncMock(fetch=AsyncMock(side_effect=OSError("database away")))
    with pytest.raises(OSError):
        await delete_unused_uploads(store, retention_days=7)
    assert (upload / "report.pdf").exists()


@pytest.mark.asyncio
async def test_no_volume_and_no_old_upload_ask_the_database_nothing(uploads_dir):
    store = _store()
    _upload(uploads_dir, days=1)
    await delete_unused_uploads(store, retention_days=7)
    shutil.rmtree(uploads_dir)
    await delete_unused_uploads(store, retention_days=7)
    store.fetch.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("value,passes", [(None, 1), ("30", 1), ("", 1), ("0", 0)])
async def test_the_loop_follows_the_setting(monkeypatch, value, passes):
    monkeypatch.delenv("UPLOAD_RETENTION_DAYS", raising=False)
    if value is not None:
        monkeypatch.setenv("UPLOAD_RETENTION_DAYS", value)
    sweep = AsyncMock(return_value=upload_retention.UploadSweep())
    monkeypatch.setattr(upload_retention, "delete_unused_uploads", sweep)
    stop = asyncio.Event()
    loop = asyncio.create_task(
        upload_retention.upload_retention_loop(stop, store=object())
    )
    await asyncio.sleep(0.05)
    # 0 waits for the shutdown: a gated loop that returns is started again.
    assert not loop.done()
    assert sweep.await_count == passes
    if passes:
        expected = 30 if value == "30" else 7
        assert sweep.await_args.kwargs["retention_days"] == expected
    stop.set()
    await asyncio.wait_for(loop, timeout=1)


@pytest.mark.asyncio
async def test_a_failed_pass_does_not_end_the_loop(monkeypatch, caplog):
    monkeypatch.setattr(
        upload_retention,
        "delete_unused_uploads",
        AsyncMock(side_effect=RuntimeError("database away")),
    )
    stop = asyncio.Event()
    loop = asyncio.create_task(
        upload_retention.upload_retention_loop(stop, store=object())
    )
    await asyncio.sleep(0.05)
    assert not loop.done()
    assert "nothing was deleted: database away" in caplog.text
    stop.set()
    await asyncio.wait_for(loop, timeout=1)


@pytest.mark.skipif(shutil.which("helm") is None, reason="Helm is not installed")
@pytest.mark.parametrize("settings,expected", [((), "7"), (("0",), "0")])
def test_the_chart_passes_the_setting(settings, expected):
    command = ["helm", "template", "uploads-test", str(ROOT / "helm")]
    command += ["-f", str(ROOT / "helm/ci/test-values.yaml")]
    command += ["--show-only", "templates/orchestrator/deployment.yaml"]
    for value in settings:
        command += ["--set", f"orchestrator.uploadRetentionDays={value}"]
    run = functools.partial(subprocess.run, check=True, capture_output=True, text=True)
    (deployment,) = [d for d in yaml.safe_load_all(run(command).stdout) if d]
    (container,) = [
        c
        for c in deployment["spec"]["template"]["spec"]["containers"]
        if c["name"] == "orchestrator"
    ]
    env = {entry["name"]: entry.get("value") for entry in container["env"]}
    assert env["UPLOAD_RETENTION_DAYS"] == expected
