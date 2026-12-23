"""Files a cloud folder's rclone never uploaded survive every pass that
retires the folder: End, an idle release and a claim.

rclone (1.75.2 is shipped) keeps each cached file twice under its cache
directory: the bytes in ``vfs/<remote>/<path>`` and a JSON record in
``vfsMeta/<remote>/<path>``, whose ``Dirty`` is true from the first write until
the upload is through. A new rclone with the same cache directory and remote
uploads what is ``Dirty``. The records below have the shape that version writes.

The scripts run in a real shell on temporary folders; ``rclone``, the mount
table and the unmount commands are the stubs of ``test_rclone_mount_manager``.
"""

import json
import logging
import subprocess
from dataclasses import replace
from pathlib import Path

import pytest

import shared.runtime.services.cloud_mount as cloud_mount
from shared.runtime.services.cloud_mount import (
    RcloneMountManager,
    RcloneUploadsPending,
)
from tests.cloud_mount import test_rclone_mount_manager as r

REMOTE = "srw-thread-1-docs"
CREDENTIALS = (
    "rclone.conf",
    "bearer.token",
    ".bearer.token.Ab12Cd34",
    "bearer-token.sh",
)
WARNING = "were never uploaded"
# The stub of the sweep tests, which also answers for one target (``-M``).
FINDMNT = """
findmnt() {
  case " $* " in
    *" -M "*) grep -q " ${@: -1}$" "$SRW_TEST_MOUNTS" ;;
    *) cat "$SRW_TEST_MOUNTS" ;;
  esac
}
export -f findmnt
"""


def cached(base: Path, path: str, *, dirty: bool, data: bytes = b"bytes") -> Path:
    """One file of the folder ``docs`` in rclone's cache, and its record."""
    file = base / "vfs-cache/vfs" / REMOTE / path
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_bytes(data)
    record = base / "vfs-cache/vfsMeta" / REMOTE / path
    record.parent.mkdir(parents=True, exist_ok=True)
    record.write_text(
        json.dumps(
            {
                "ModTime": "2026-12-23T20:11:05.120301947+01:00",
                "ATime": "2026-12-23T20:11:05.120301947+01:00",
                "Size": len(data),
                "Rs": [{"Pos": 0, "Size": len(data)}],
                "Fingerprint": "" if dirty else f"{len(data)},2026-12-23 19:11:05",
                "Dirty": dirty,
            },
            indent="\t",
        )
        + "\n"
    )
    return file


def tree(base: Path) -> list[str]:
    return sorted(
        str(path.relative_to(base)) for path in base.rglob("*") if not path.is_dir()
    )


def both(*paths: str) -> list[str]:
    """What stays of the state directory for the unsent files ``paths``."""
    return sorted(
        f"vfs-cache/{kind}/{REMOTE}/{path}"
        for kind in ("vfs", "vfsMeta")
        for path in paths
    )


class Folder:
    """The folder ``docs`` of a Session, which nothing names any more. Its
    rclone is dead (the Pod was replaced) and its mount is stale."""

    def __init__(self, tmp_path: Path, monkeypatch) -> None:
        self.tmp_path = tmp_path
        self.monkeypatch = monkeypatch
        self.home = tmp_path / "home"
        self.workspace = tmp_path / "workspace"
        self.base = self.home / ".cache/srw/rclone/thread-12345678/docs"
        self.base.mkdir(parents=True)
        for name in CREDENTIALS + ("resident.identity", "rclone.pid", "rclone.log"):
            (self.base / name).write_text("old\n")
        self.target = str(tmp_path / "cloud-docs")
        (self.workspace / "cloud").mkdir(parents=True)
        self.link = self.workspace / "cloud/docs"
        self.link.symlink_to(self.target)
        self.env = r._sweep_env(tmp_path, [(f"{REMOTE}:", self.target)])
        with Path(self.env["BASH_ENV"]).open("a") as bash_env:
            bash_env.write(FINDMNT)
        self.terminal = r._terminal_backend(tmp_path, self.env, monkeypatch)
        self.claiming = r._TmpHomeBackend(self.home)
        self.claiming.write_home_file = self.terminal.write_home_file
        self.claiming.exec_command = self._run
        self.asking = r._LocalShellBackend(self.home, self.env)

    def _run(self, command: str, timeout: int = 30) -> str:
        return subprocess.run(
            ["bash", "-c", command],
            env=self.env,
            text=True,
            capture_output=True,
            timeout=60,
        ).stdout

    def manager(self, backend, mounts=()) -> RcloneMountManager:
        return RcloneMountManager(
            thread_id="thread-12345678",
            cloud_cfg={"driver": "rclone", "mounts": list(mounts)},
            workspace_backend=backend,
            workspace_root=self.workspace,
        )

    async def end(self, mounts=()) -> None:
        """What End and an idle release run past their mark."""
        await self.manager(self.terminal, mounts).retire_existing(require_uploads=True)

    async def delete(self) -> None:
        await self.manager(self.terminal).retire_existing(require_uploads=False)

    async def claim(self, mounts=()) -> None:
        manager = self.manager(self.claiming, mounts)
        planned = [manager._state_for_mount(m, i) for i, m in enumerate(mounts)]
        assert manager.retire_unplanned_sync(planned) is True

    async def question(self) -> bool:
        return await self.manager(self.asking).uploads_are_done()


@pytest.fixture
def folder(tmp_path, monkeypatch):
    return Folder(tmp_path, monkeypatch)


def warnings(caplog) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING and WARNING in record.getMessage()
    ]


def attached(folder: Folder) -> dict:
    """The folder ``docs`` as a claim that mounts it is given it."""
    mount = r._cloud_mount_cfg()["mounts"][0]
    mount.update({"workspace_name": "docs", "target_path": folder.target})
    return mount


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim", "delete"))
async def test_a_dead_client_leaves_its_unsent_files_and_nothing_else(
    folder, caplog, way
):
    unsent = cached(folder.base, "reports/draft.odt", dirty=True, data=b"only here")
    cached(folder.base, "new file.txt", dirty=True)
    cached(folder.base, "reports/read.pdf", dirty=False)
    cached(folder.base, "music/song.ogg", dirty=False)

    # An idle release asks first; a dead client uploads nothing it could wait for.
    assert await folder.question() is True
    await getattr(folder, way)()

    assert unsent.read_bytes() == b"only here"
    assert tree(folder.base) == both("new file.txt", "reports/draft.odt")
    assert not (folder.base / "vfs-cache/vfs" / REMOTE / "music").exists()
    # Its mount and its link are gone.
    assert (folder.tmp_path / "mounts").read_text() == ""
    assert not folder.link.is_symlink()
    (warning,) = warnings(caplog)
    assert "thread-12345678" in warning
    assert "2 file(s)" in warning and '"docs"' in warning


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim", "delete"))
async def test_without_an_unsent_file_the_directory_goes_as_before(folder, caplog, way):
    cached(folder.base, "reports/read.pdf", dirty=False)

    await getattr(folder, way)()

    assert not folder.base.exists()
    assert warnings(caplog) == []


@pytest.mark.asyncio
async def test_kept_files_hold_nothing_up_until_the_folder_is_mounted_again(
    folder, caplog
):
    unsent = cached(folder.base, "draft.odt", dirty=True, data=b"only here")
    await folder.end()
    assert len(warnings(caplog)) == 1

    # Asleep, awake without the folder, asleep and ended again.
    for _ in range(2):
        await folder.claim()
        assert await folder.question() is True
        await folder.end()
    assert unsent.read_bytes() == b"only here"
    assert tree(folder.base) == both("draft.odt")
    assert len(warnings(caplog)) == 1

    # Attached again: the claim keeps the directory, and the folder's rclone
    # starts on the cache that holds the files.
    mount = attached(folder)
    await folder.claim([mount])
    assert tree(folder.base) == both("draft.odt")
    manager = folder.manager(folder.claiming, [mount])
    state = manager._state_for_mount(mount, 0)
    assert state.state_dir == str(folder.base)
    assert state.remote_name == REMOTE
    script = manager._mount_script(mount, state)
    assert str(folder.base / "vfs-cache") in script
    # Uploaded, then detached: nothing is left to keep.
    cached(folder.base, "draft.odt", dirty=False)
    (folder.base / "rclone.conf").write_text("new\n")
    await folder.claim()
    assert not folder.base.exists()


@pytest.mark.asyncio
async def test_a_claim_keeps_what_the_client_it_stops_did_not_upload(
    tmp_path, monkeypatch, caplog
):
    manager, base, target, env, resident = r._unplanned_resident(tmp_path, "busy")
    unsent = cached(base, "draft.odt", dirty=True, data=b"only here")
    cached(base, "read.pdf", dirty=False)
    monkeypatch.setattr(cloud_mount, "_UNPLANNED_DRAIN_ROUNDS_CLAIM", 2)
    backend = r._TmpHomeBackend(tmp_path / "home")
    terminal = r._terminal_backend(tmp_path, env, monkeypatch)
    backend.write_home_file = terminal.write_home_file
    backend.exec_command = lambda command, timeout=30: subprocess.run(
        ["bash", "-c", command], env=env, text=True, capture_output=True, timeout=60
    ).stdout
    manager.workspace_backend = backend
    try:
        assert manager.retire_unplanned_sync([]) is True
        resident.wait(timeout=5)
    finally:
        r._stop(resident)

    assert unsent.read_bytes() == b"only here"
    assert tree(base) == both("draft.odt")
    assert (tmp_path / "mounts").read_text() == ""
    assert len(warnings(caplog)) == 1


@pytest.mark.asyncio
async def test_a_live_client_that_has_not_uploaded_still_refuses_the_end(
    tmp_path, monkeypatch, caplog
):
    manager, base, _target, env, resident = r._unplanned_resident(tmp_path, "busy")
    cached(base, "draft.odt", dirty=True)
    before = tree(base)
    monkeypatch.setattr(cloud_mount, "_UNPLANNED_DRAIN_ROUNDS_TERMINAL", 2)
    manager.workspace_backend = r._terminal_backend(tmp_path, env, monkeypatch)
    try:
        with pytest.raises(RcloneUploadsPending):
            await manager.retire_existing(require_uploads=True)
        assert resident.poll() is None
        assert tree(base) == before
    finally:
        r._stop(resident)
    assert warnings(caplog) == []


@pytest.mark.asyncio
async def test_a_file_written_after_the_last_answer_is_kept(
    tmp_path, monkeypatch, caplog
):
    """The client said "nothing to upload" and was stopped; a shell wrote a
    file in between."""
    manager, base, _target, env, resident = r._unplanned_resident(tmp_path, "idle")
    unsent = cached(base, "late.txt", dirty=True, data=b"late")
    manager.workspace_backend = r._terminal_backend(tmp_path, env, monkeypatch)
    try:
        await manager.retire_existing(require_uploads=True)
        resident.wait(timeout=5)
    finally:
        r._stop(resident)
    assert unsent.read_bytes() == b"late"
    assert tree(base) == both("late.txt")
    assert len(warnings(caplog)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim"))
@pytest.mark.parametrize("record", ("missing", "torn", "unreadable", "no_mark"))
async def test_a_file_whose_record_cannot_be_read_counts_as_unsent(
    folder, caplog, way, record
):
    file = cached(folder.base, "draft.odt", dirty=False, data=b"who knows")
    cached(folder.base, "read.pdf", dirty=False)
    mark = folder.base / "vfs-cache/vfsMeta" / REMOTE / "draft.odt"
    if record == "missing":
        mark.unlink()
    elif record == "torn":
        mark.write_text('{\n\t"ModTime": "2026-12-2')
    elif record == "unreadable":
        mark.chmod(0)
    else:
        mark.write_text('{"Size": 9}\n')

    await getattr(folder, way)()

    assert file.read_bytes() == b"who knows"
    assert not (folder.base / "vfs-cache/vfs" / REMOTE / "read.pdf").exists()
    assert not any((folder.base / name).exists() for name in CREDENTIALS)
    (warning,) = warnings(caplog)
    assert "1 file(s)" in warning


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim"))
async def test_the_whole_cache_stays_when_no_record_can_be_read(folder, caplog, way):
    cached(folder.base, "draft.odt", dirty=True)
    cached(folder.base, "read.pdf", dirty=False)
    with Path(folder.env["BASH_ENV"]).open("a") as bash_env:
        bash_env.write("\npython3() { return 127; }\nexport -f python3\n")

    await getattr(folder, way)()

    assert tree(folder.base) == both("draft.odt", "read.pdf")
    (warning,) = warnings(caplog)
    assert "2 file(s)" in warning


@pytest.mark.asyncio
async def test_a_changed_folder_of_the_set_keeps_its_unsent_files_at_end(
    folder, caplog
):
    """The Pod was replaced and the folder's description changed since: its
    rclone is dead and its identity names another one."""
    unsent = cached(folder.base, "draft.odt", dirty=True, data=b"only here")
    (folder.base / "resident.identity").write_text(
        f"1|{'a' * 64}|active|{'c' * 32}|4194399|residentPass_123456789012345\n"
    )

    await folder.end([attached(folder)])

    assert unsent.read_bytes() == b"only here"
    assert tree(folder.base) == both("draft.odt")
    assert len(warnings(caplog)) == 1


def test_a_planned_folder_whose_address_hangs_says_so_in_time(tmp_path, monkeypatch):
    """The wait ends by the clock, before the script's own limit kills it."""
    monkeypatch.setattr(cloud_mount, "_TERMINAL_DRAIN_SECONDS", 3)
    cfg = r._cloud_mount_cfg()
    target = tmp_path / "cloud-home"
    manager = RcloneMountManager(
        thread_id="thread-12345678",
        cloud_cfg=cfg,
        workspace_backend=r._TmpHomeBackend(tmp_path / "home"),
        workspace_root=tmp_path / "workspace",
    )
    state = replace(
        manager._state_for_mount(cfg["mounts"][0], 0), target_path=str(target)
    )
    Path(state.state_dir).mkdir(parents=True)
    resident = r._fake_rclone(state.config_path, state.target_path, state.rc_addr)
    asked = tmp_path / "asked"
    try:
        Path(state.identity_file).write_text(
            f"1|{state.resident_spec_digest}|active|{'c' * 32}|{resident.pid}|"
            "residentPass_123456789012345\n"
        )
        env = r._sweep_env(tmp_path, [])
        with Path(env["BASH_ENV"]).open("a") as bash_env:
            bash_env.write(
                f"""
rclone() {{ printf x >> {asked}; command sleep 0.4; return 1; }}
export -f rclone
"""
            )
        result = r._run_script(
            tmp_path,
            "unmount.sh",
            manager._terminal_unmount_script(state, drain=True),
            env,
        )
        # Sixty rounds would take twenty-four seconds.
        assert 0 < len(asked.read_text()) < 10
        assert result.returncode == 89
        assert r._UPLOADS_PENDING in result.stdout
        assert resident.poll() is None
    finally:
        r._stop(resident)


def test_the_wait_for_a_planned_folder_ends_well_before_its_script_is_killed():
    """A round that began at the last moment still ends in time: two calls of
    five seconds."""
    assert cloud_mount._TERMINAL_DRAIN_SECONDS + 11 < (
        cloud_mount._TERMINAL_UNMOUNT_TIMEOUT_SECONDS * 2 / 3
    )
