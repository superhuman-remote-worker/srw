"""Files a cloud folder's rclone never uploaded survive every pass that
retires the folder: End, an idle release and a claim. They are put aside in the
home folder, where no rclone finds them.

rclone (1.75.2 is shipped) keeps each cached file twice under its cache
directory: the bytes in ``vfs/<remote>/<path>`` and a JSON record in
``vfsMeta/<remote>/<path>``, whose ``Dirty`` is true from the first write until
the upload is through, and whose ``Rs`` are the ranges that are there. A new
rclone with the same cache directory and remote would send what is ``Dirty``
over whatever the cloud has by then. The records below have the shape that
version writes.

The scripts run in a real shell on temporary folders; ``rclone``, the mount
table and the unmount commands are the stubs of ``test_rclone_mount_manager``.
"""

import json
import logging
import os
import re
import subprocess
import time
from dataclasses import replace
from pathlib import Path

import pytest

import shared.runtime.services.cloud_mount as cloud_mount
from orchestrator.services import stateless_session_retirement
from shared.runtime.services.cloud_mount import RcloneMountManager
from shared.runtime.services.cloud_mount.pending_uploads import (
    LIST_PUT_ASIDE_SHELL,
    UPLOADS_LOST,
    CloudUploadsWaiting,
    folder_uploads,
    read_put_aside,
    read_uploads,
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


def cached(
    base: Path, path: str, *, dirty: bool, data: bytes = b"bytes", ranges=None
) -> Path:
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
                "Rs": [
                    {"Pos": start, "Size": size}
                    for start, size in ([(0, len(data))] if ranges is None else ranges)
                ],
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


def aside(home: Path) -> dict[str, dict[str, bytes]]:
    """What was put aside: for each directory its files."""
    root = home / "unsent-cloud-files"
    if not root.exists():
        return {}
    assert root.stat().st_mode & 0o777 == 0o700
    found = {}
    for directory in root.iterdir():
        assert directory.stat().st_mode & 0o777 == 0o700
        found[directory.name] = {
            str(path.relative_to(directory)): path.read_bytes()
            for path in directory.rglob("*")
            if not path.is_dir()
        }
    return found


NAME = re.compile(r"docs-\d{8}T\d{6}Z(-\d+)?")


def the_files(home: Path) -> dict[str, bytes]:
    """The files of the one retirement of ``docs``."""
    ((name, files),) = aside(home).items()
    assert NAME.fullmatch(name)
    return files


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
        # Like a stateless Session's: a failed script has no output.
        return subprocess.run(
            ["bash", "-c", command],
            env=self.env,
            text=True,
            capture_output=True,
            timeout=60,
            check=True,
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
        await self.manager(self.terminal, mounts).retire_existing()

    async def delete(self) -> None:
        await self.manager(self.terminal).retire_existing(
            abandon_uploads=True, put_aside=False
        )

    async def claim(self, mounts=()) -> None:
        manager = self.manager(self.claiming, mounts)
        planned = [manager._state_for_mount(m, i) for i, m in enumerate(mounts)]
        assert manager.retire_unplanned_sync(planned) is True

    async def question(self) -> bool:
        return await self.manager(self.asking).uploads_are_done()

    def shell(self, lines: str) -> None:
        """Lines every script of this workspace reads first."""
        with Path(self.env["BASH_ENV"]).open("a") as bash_env:
            bash_env.write(f"\n{lines}\n")

    def without(self, command: str, status: int = 127) -> None:
        self.shell(f"{command}() {{ return {status}; }}\nexport -f {command}")

    @property
    def gone(self) -> bool:
        """No state directory is left that a mount or a later pass could meet."""
        return list(self.base.parent.glob("docs*")) == []


@pytest.fixture
def folder(tmp_path, monkeypatch):
    folder = Folder(tmp_path, monkeypatch)
    yield folder
    # What a failed test leaves closed, pytest could not remove.
    for parent, names, _ in os.walk(folder.home):
        for name in names:
            Path(parent, name).chmod(0o700)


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
@pytest.mark.parametrize("way", ("end", "claim"))
async def test_the_unsent_files_of_a_dead_client_are_put_aside(folder, caplog, way):
    cached(folder.base, "reports/draft.odt", dirty=True, data=b"only here")
    cached(folder.base, "new file.txt", dirty=True)
    cached(folder.base, "empty.txt", dirty=True, data=b"")
    cached(folder.base, "reports/read.pdf", dirty=False)
    cached(folder.base, "music/song.ogg", dirty=False)

    # An idle release asks first; a dead client uploads nothing it could wait for.
    assert await folder.question() is True
    await getattr(folder, way)()

    assert the_files(folder.home) == {
        "reports/draft.odt": b"only here",
        "new file.txt": b"bytes",
        "empty.txt": b"",
    }
    # Its state directory, its mount and its link are gone.
    assert folder.gone
    assert (folder.tmp_path / "mounts").read_text() == ""
    assert not folder.link.is_symlink()
    (warning,) = warnings(caplog)
    assert "thread-12345678" in warning
    assert "3 file(s)" in warning and '"docs"' in warning
    (name,) = aside(folder.home)
    assert f"unsent-cloud-files/{name}" in warning
    assert "incomplete" not in warning


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "forced_end", "delete"))
async def test_the_answer_of_an_end_says_where_the_files_are_now(folder, way):
    cached(folder.base, "draft.odt", dirty=True)
    manager = folder.manager(folder.terminal)

    await manager.retire_existing(
        abandon_uploads=way != "end", put_aside=way != "delete"
    )

    entry = {"folder": "docs", "count": 1, "files": ["draft.odt"]}
    if way != "delete":
        (name,) = aside(folder.home)
        entry["kept_in"] = f"~/unsent-cloud-files/{name}"
    assert manager.lost_uploads == [entry]


def said_by(manager) -> list[dict]:
    """The folders of a list, which has the time of its look."""
    listed = manager.put_aside
    assert listed.keys() == {"listed_at", "folders"}
    assert 0 <= time.time_ns() - listed["listed_at"] < 300 * 10**9
    return listed["folders"]


def in_the_home_folder(name: str, *files: str, count: int | None = 0) -> dict:
    """What a claim or an End says of one directory that is there."""
    return {
        "folder": "docs",
        "count": len(files) if count == 0 else count,
        "files": list(files),
        "kept_in": f"~/unsent-cloud-files/{name}",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim"))
async def test_each_claim_and_end_says_what_the_home_folder_has(folder, way):
    """Whoever moved the files, and as long as the person leaves them there."""

    async def look():
        if way == "end":
            manager = folder.manager(folder.terminal)
            await manager.retire_existing()
        else:
            manager = folder.manager(folder.claiming)
            assert manager.retire_unplanned_sync([]) is True
        return manager

    first = await look()
    assert said_by(first) == []

    # One that is not uploaded, one that is, and two whose record is no help.
    folder.base.mkdir()
    cached(folder.base, "sub/draft.odt", dirty=True)
    cached(folder.base, "read.pdf", dirty=False)
    for name, record in (("broken.txt", "{"), ("none.txt", None)):
        file = cached(folder.base, name, dirty=True)
        path = Path(str(file).replace("/vfs/", "/vfsMeta/"))
        path.write_text(record) if record else path.unlink()
    manager = await look()

    (name,) = aside(folder.home)
    kept = in_the_home_folder(name, "broken.txt", "none.txt", "sub/draft.odt")
    assert said_by(manager) == [kept]
    # The next one moved nothing, and says it again.
    again = await look()
    assert (again.lost_uploads, said_by(again)) == ([], [kept])
    looks = [look.put_aside["listed_at"] for look in (first, manager, again)]
    assert looks == sorted(set(looks))

    # The person takes one file, and then the rest.
    place = folder.home / "unsent-cloud-files" / name
    (place / "none.txt").unlink()
    assert said_by(await look()) == [
        in_the_home_folder(name, "broken.txt", "sub/draft.odt")
    ]
    for file in ("broken.txt", "sub/draft.odt"):
        (place / file).unlink()
    assert said_by(await look()) == []


@pytest.mark.asyncio
async def test_only_directories_that_were_put_aside_are_said(folder):
    root = folder.home / "unsent-cloud-files"
    for place in (
        "docs-20261225T020000Z",
        "docs-20261225T010000Z-2",
        "my-docs-20261225T030000Z",
        "docs-20261225T040000Z-cache/vfs-cache/vfs",
        "notes of a person",
        "a\tb-20261225T090000Z",
    ):
        (root / place).mkdir(parents=True)
        (root / place / "a.txt").write_text("a")
    (root / "docs-20261225T050000Z").write_text("a file")
    (root / "docs-20261225T060000Z").symlink_to(folder.home)
    os.mkdir(root / "docs-20261225T070000Z")
    many = root / "docs-20261225T080000Z"
    many.mkdir()
    for number in range(120):
        (many / f"{number:03}").touch()

    manager = folder.manager(folder.claiming)
    assert manager.retire_unplanned_sync([]) is True

    assert said_by(manager) == [
        in_the_home_folder("docs-20261225T010000Z-2", "a.txt"),
        in_the_home_folder("docs-20261225T020000Z", "a.txt"),
        {
            **in_the_home_folder("my-docs-20261225T030000Z", "a.txt"),
            "folder": "my-docs",
        },
        # Which of them were not uploaded is not known.
        in_the_home_folder("docs-20261225T040000Z-cache", count=None),
        in_the_home_folder(
            "docs-20261225T080000Z", *(f"{n:03}" for n in range(100)), count=120
        ),
    ]


@pytest.mark.parametrize("files", (1, 64, 65, 66))
def test_a_long_list_says_that_it_is_cut(folder, files):
    """The newest directories have no file: they do not push the others out."""
    root = folder.home / "unsent-cloud-files"
    for number in range(files):
        place = root / f"docs-20261224T{number:06}Z"
        place.mkdir(parents=True)
        (place / "a.txt").touch()
    for number in range(70):
        (root / f"docs-20261225T{number:06}Z").mkdir()

    manager = folder.manager(folder.claiming)
    assert manager.retire_unplanned_sync([]) is True

    named = [
        in_the_home_folder(f"docs-20261224T{number:06}Z", "a.txt")
        for number in range(max(0, files - 64), files)
    ]
    others = {**in_the_home_folder("", count=None), "folder": "unsent-cloud-files"}
    assert said_by(manager) == ([others] if files > 64 else []) + named


@pytest.mark.parametrize("missing", ("date", "find", "python3", "timeout"))
@pytest.mark.parametrize("there", (False, True))
def test_a_look_never_stops_the_script(folder, missing, there):
    root = folder.home / "unsent-cloud-files"
    if there:
        root.mkdir()
    folder.without(missing)

    said = folder._run(
        f"set -eu\n{LIST_PUT_ASIDE_SHELL}_srw_list_put_aside {root}\necho went on"
    )

    assert said.splitlines()[-1] == "went on"
    # With what is left it may still be able to look.
    looks = {"python3", "timeout"} if not there else {"date", "find"}
    assert (read_put_aside(said) is None) is (missing not in looks)


@pytest.mark.parametrize("mode", (0o000, 0o100, 0o400))
@pytest.mark.parametrize("what", ("home", "all", "one"))
def test_what_cannot_be_read_is_not_gone(folder, what, mode):
    root = folder.home / "unsent-cloud-files"
    place = root / "docs-20261225T010000Z"
    place.mkdir(parents=True)
    (place / "a.txt").touch()
    script = f"{LIST_PUT_ASIDE_SHELL}_srw_list_put_aside {root}"
    closed = {"home": folder.home, "all": root, "one": place}[what]
    closed.chmod(mode)
    try:
        said = read_put_aside(folder._run(script))
    finally:
        closed.chmod(0o700)

    if (what, mode) in {("home", 0o100), ("one", 0o400)}:
        expected = [in_the_home_folder(place.name, "a.txt")]
    elif what == "one" or (what, mode) == ("all", 0o400):
        # Its name can be read.
        expected = [in_the_home_folder(place.name, count=None)]
    else:
        expected = None
    assert (said and said["folders"]) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ("no_python", "a_link", "a_delete"))
async def test_a_look_that_fails_says_nothing_of_the_home_folder(folder, why):
    """Nothing is not the same as an empty home folder."""
    (folder.home / "elsewhere").mkdir()
    if why == "a_link":
        (folder.home / "unsent-cloud-files").symlink_to("elsewhere")
    else:
        place = folder.home / "unsent-cloud-files/docs-20261225T010000Z"
        place.mkdir(parents=True)
        (place / "a.txt").write_text("a")
    if why == "no_python":
        folder.without("python3")
    manager = folder.manager(folder.terminal)

    await manager.retire_existing(
        abandon_uploads=why == "a_delete", put_aside=why != "a_delete"
    )

    assert manager.put_aside is None


def test_every_file_that_was_moved_counts():
    """The list knows only the files whose record says that they wait."""
    listed = {"folder": "docs", "count": 1, "files": ["draft.odt"]}
    moved = {"folder": "docs", "at": "unsent-cloud-files/docs-1", "files": 2}
    output = f"{UPLOADS_LOST} {json.dumps(listed)}\n__SRW_UNSENT__ {json.dumps(moved)}"
    assert cloud_mount.files_not_uploaded(output) == [
        in_the_home_folder("docs-1", "draft.odt", count=2)
    ]


def test_a_name_that_is_no_text_can_be_stored():
    """A file's name can be any bytes, and the store takes only text."""
    line = json.dumps({"folder": "docs", "count": 2, "files": ["a\udcff.txt", "b\0"]})
    assert read_uploads(f"{UPLOADS_LOST} {line}", UPLOADS_LOST) == [
        {"folder": "docs", "count": 2, "files": ["a?.txt", "b?"]}
    ]


def test_a_name_has_a_length():
    entry = folder_uploads("f" * 500, 1, ["n" * 500])
    assert entry == {"folder": "f" * 400, "count": 1, "files": ["n" * 400]}


@pytest.mark.asyncio
async def test_a_delete_puts_nothing_aside(folder, caplog):
    cached(folder.base, "draft.odt", dirty=True)

    await folder.delete()

    assert folder.gone and aside(folder.home) == {}
    assert warnings(caplog) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim", "delete"))
async def test_without_an_unsent_file_the_directory_goes_as_before(folder, caplog, way):
    cached(folder.base, "reports/read.pdf", dirty=False)

    await getattr(folder, way)()

    assert folder.gone and aside(folder.home) == {}
    assert warnings(caplog) == []


@pytest.mark.asyncio
async def test_a_second_retirement_gets_its_own_directory(folder, caplog):
    folder.shell("date() { echo 20261223T200000Z; }\nexport -f date")
    for data in (b"first", b"second"):
        cached(folder.base, "draft.odt", dirty=True, data=data)
        await folder.end()
    # Nothing of it holds up a sleep, a wake or the next End.
    assert await folder.question() is True
    await folder.claim()
    await folder.end()

    assert aside(folder.home) == {
        "docs-20261223T200000Z": {"draft.odt": b"first"},
        "docs-20261223T200000Z-2": {"draft.odt": b"second"},
    }
    assert len(warnings(caplog)) == 2


@pytest.mark.asyncio
async def test_the_folder_attached_again_starts_without_them(folder):
    cached(folder.base, "draft.odt", dirty=True, data=b"only here")
    await folder.end()

    mount = attached(folder)
    await folder.claim([mount])
    manager = folder.manager(folder.claiming, [mount])
    state = manager._state_for_mount(mount, 0)
    # The same state directory, and nothing in it that its rclone could send.
    assert state.state_dir == str(folder.base)
    assert not folder.base.exists()
    assert the_files(folder.home) == {"draft.odt": b"only here"}


@pytest.mark.asyncio
async def test_a_claim_puts_aside_what_the_client_it_stops_did_not_upload(
    tmp_path, monkeypatch, caplog
):
    manager, base, target, env, resident = r._unplanned_resident(tmp_path, "busy")
    cached(base, "draft.odt", dirty=True, data=b"only here")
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

    assert the_files(tmp_path / "home") == {"draft.odt": b"only here"}
    assert not base.exists()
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
        with pytest.raises(CloudUploadsWaiting) as waiting:
            await manager.retire_existing()
        (folder,) = waiting.value.folders
        assert (folder["folder"], folder["count"]) == ("docs", 1)
        assert resident.poll() is None
        assert tree(base) == before
    finally:
        r._stop(resident)
    assert warnings(caplog) == []


@pytest.mark.asyncio
async def test_a_file_written_after_the_last_answer_is_put_aside(
    tmp_path, monkeypatch, caplog
):
    """The client said "nothing to upload" and was stopped; a shell wrote a
    file in between."""
    manager, base, _target, env, resident = r._unplanned_resident(tmp_path, "idle")
    cached(base, "late.txt", dirty=True, data=b"late")
    manager.workspace_backend = r._terminal_backend(tmp_path, env, monkeypatch)
    try:
        await manager.retire_existing()
        resident.wait(timeout=5)
    finally:
        r._stop(resident)
    assert the_files(tmp_path / "home") == {"late.txt": b"late"}
    assert not base.exists()
    assert len(warnings(caplog)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim"))
@pytest.mark.parametrize("record", ("missing", "torn", "unreadable", "no_mark", "list"))
async def test_a_file_whose_record_cannot_be_read_counts_as_unsent(
    folder, caplog, way, record
):
    cached(folder.base, "draft.odt", dirty=False, data=b"who knows")
    cached(folder.base, "read.pdf", dirty=False)
    mark = folder.base / "vfs-cache/vfsMeta" / REMOTE / "draft.odt"
    if record == "missing":
        mark.unlink()
    elif record == "torn":
        mark.write_text('{\n\t"ModTime": "2026-12-2')
    elif record == "unreadable":
        mark.chmod(0)
    elif record == "list":
        mark.write_text("[]\n")
    else:
        mark.write_text('{"Size": 9}\n')

    await getattr(folder, way)()

    assert the_files(folder.home) == {"draft.odt": b"who knows"}
    assert folder.gone
    (warning,) = warnings(caplog)
    assert "1 file(s)" in warning


def with_a_hole(path: Path) -> None:
    with path.open("wb") as stream:
        stream.truncate(1 << 20)
        stream.seek((1 << 20) - 4096)
        stream.write(b"x" * 4096)


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim"))
async def test_a_file_that_is_there_only_in_part_says_so(folder, caplog, way):
    cached(folder.base, "whole.bin", dirty=True, data=b"0123456789")
    cached(
        folder.base,
        "in two.bin",
        dirty=True,
        data=b"0123456789",
        ranges=[(5, 5), (0, 6)],
    )
    cached(folder.base, "a/tail.bin", dirty=True, data=b"0123456789", ranges=[(4, 6)])
    cached(
        folder.base,
        "a/gap.bin",
        dirty=True,
        data=b"0123456789",
        ranges=[(0, 4), (6, 4)],
    )
    cached(folder.base, "none.bin", dirty=True, data=b"0123456789", ranges=[])
    # Killed while the file was written: rclone has the record of the first write.
    cached(folder.base, "cut.bin", dirty=True, data=b"0123456789")
    (folder.base / "vfs-cache/vfsMeta" / REMOTE / "cut.bin").write_text(
        '{"Size": 0, "Rs": null, "Fingerprint": "", "Dirty": true}'
    )
    # Without a record only the holes can tell.
    with_a_hole(cached(folder.base, "a/no record.bin", dirty=True))
    (folder.base / "vfs-cache/vfsMeta" / REMOTE / "a/no record.bin").unlink()

    await getattr(folder, way)()

    assert sorted(the_files(folder.home)) == [
        "a/gap.bin.incomplete",
        "a/no record.bin.incomplete",
        "a/tail.bin.incomplete",
        "cut.bin.incomplete",
        "in two.bin",
        "none.bin.incomplete",
        "whole.bin",
    ]
    (warning,) = warnings(caplog)
    assert "7 file(s)" in warning and ".incomplete" in warning
    for name in ("a/gap.bin", "a/no record.bin", "a/tail.bin", "cut.bin", "none.bin"):
        assert f'"{name}"' in warning
    assert "whole.bin" not in warning


def test_files_put_aside_are_named_when_another_folder_does_not_stop(folder, caplog):
    cached(folder.base, "draft.odt", dirty=True, data=b"only here")
    (folder.base.parent / "other").mkdir()
    (folder.tmp_path / "mounts").write_text("srw-thread-1-other: /cloud/other\n")
    folder.env["SRW_TEST_STUCK"] = "1"

    assert folder.manager(folder.claiming).retire_unplanned_sync([]) is False

    assert the_files(folder.home) == {"draft.odt": b"only here"}
    assert len(warnings(caplog)) == 1
    assert "exited with code 85" in caplog.text


@pytest.mark.asyncio
async def test_no_file_put_aside_takes_the_place_of_another(folder):
    cached(folder.base, "a", dirty=True, data=b"0123456789", ranges=[(0, 2)])
    cached(folder.base, "a.incomplete", dirty=True, data=b"its own")
    file = cached(folder.base, "b", dirty=True, data=b"docs")
    other = folder.base / "vfs-cache/vfs/srw-thread-1-older/b"
    other.parent.mkdir()
    other.write_bytes(file.read_bytes() + b" of another remote")

    await folder.end()

    files = the_files(folder.home)
    assert sorted(files.values()) == [
        b"0123456789",
        b"docs",
        b"docs of another remote",
        b"its own",
    ]


@pytest.mark.asyncio
async def test_a_move_that_fails_leaves_the_rest_to_the_whole_cache(folder, caplog):
    long = "n" * 250  # No room for ".incomplete".
    cached(folder.base, long, dirty=True, data=b"0123456789", ranges=[(0, 2)])
    cached(folder.base, "draft.odt", dirty=True, data=b"only here")
    cached(folder.base, "report.odt", dirty=True, data=b"this too")

    await folder.end()

    kept = aside(folder.home)
    contents = [data for files in kept.values() for data in files.values()]
    for data in (b"0123456789", b"only here", b"this too"):
        assert contents.count(data) == 1
    assert folder.gone
    # Every place is named.
    said = "\n".join(warnings(caplog))
    assert all(f'"unsent-cloud-files/{name}"' in said for name in kept)


@pytest.mark.asyncio
async def test_a_name_from_the_cloud_cannot_write_its_own_log_line(folder, caplog):
    cached(folder.base, "a\nERROR all is lost", dirty=True, data=b"12", ranges=[])
    cached(folder.base, os.fsdecode(b"\xff.txt"), dirty=True, data=b"12", ranges=[])

    await folder.end()

    (warning,) = warnings(caplog)
    assert "\n" not in warning
    warning.encode()


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim"))
@pytest.mark.parametrize("broken", ("missing", "failing"))
async def test_without_python_the_whole_cache_is_put_aside(folder, caplog, way, broken):
    cached(folder.base, "draft.odt", dirty=True)
    cached(folder.base, "read.pdf", dirty=False)
    folder.without("python3", 127 if broken == "missing" else 1)

    await getattr(folder, way)()

    ((name, files),) = aside(folder.home).items()

    assert re.fullmatch(r"docs-\d{8}T\d{6}Z-cache", name)
    assert sorted(files) == [
        f"vfs-cache/{kind}/{REMOTE}/{file}"
        for kind in ("vfs", "vfsMeta")
        for file in ("draft.odt", "read.pdf")
    ]
    assert folder.gone
    (warning,) = warnings(caplog)
    assert f"unsent-cloud-files/{name}" in warning


@pytest.mark.asyncio
async def test_an_end_that_cannot_list_the_files_still_says_where_they_are(folder):
    cached(folder.base, "draft.odt", dirty=True)
    folder.without("python3")
    manager = folder.manager(folder.terminal)

    await manager.retire_existing()

    (name,) = aside(folder.home)
    assert manager.lost_uploads == [
        {
            "folder": "docs",
            "count": None,
            "files": [],
            "kept_in": f"~/unsent-cloud-files/{name}",
        }
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim"))
@pytest.mark.parametrize("status", (127, 1))
@pytest.mark.parametrize("python", (True, False))
async def test_nothing_is_lost_when_find_is_missing_or_fails(
    folder, way, status, python
):
    cached(folder.base, "draft.odt", dirty=True, data=b"only here")
    folder.without("find", status)
    if not python:
        folder.without("python3")

    await getattr(folder, way)()

    ((_, files),) = aside(folder.home).items()
    assert b"only here" in files.values()
    assert folder.gone


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim"))
async def test_a_directory_that_cannot_be_searched_is_not_empty(folder, way):
    """What the search cannot see is put aside unseen."""
    file = cached(folder.base, "closed/draft.odt", dirty=True, data=b"only here")
    file.parent.chmod(0)
    try:
        await getattr(folder, way)()
    finally:
        for closed in folder.home.rglob("closed"):
            closed.chmod(0o700)

    ((_, files),) = aside(folder.home).items()
    assert b"only here" in files.values()
    assert folder.gone


def cannot_be_moved(folder, why):
    if why == "read_only":
        (folder.home / "unsent-cloud-files").mkdir(mode=0o500)
    elif why == "other_file_system":
        # A move would copy.
        (folder.home / "unsent-cloud-files").mkdir()
        folder.without("python3", 1)
        folder.shell("stat() { echo ${@: -1}; }\nexport -f stat")
    elif why == "a_file_is_there":
        (folder.home / "unsent-cloud-files").write_text("mine\n")
    elif why.startswith("a_link"):
        # The files would go where the warning does not say.
        elsewhere = folder.tmp_path / "elsewhere"
        elsewhere.mkdir()
        (folder.home / "unsent-cloud-files").symlink_to(elsewhere)
        if why == "a_link_without_python":
            folder.without("python3")
    elif why == "closed_cache":
        # Nobody can say that it is empty.
        (folder.base / "vfs-cache").chmod(0)
    else:
        # A full disk: no new directory, and nothing renamed into one.
        folder.without("python3", 1)
        folder.shell(
            "mkdir() { case $* in *unsent-cloud-files*) return 1 ;; esac; "
            'command mkdir "$@"; }\nexport -f mkdir'
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim"))
@pytest.mark.parametrize(
    "why",
    (
        "read_only",
        "a_file_is_there",
        "a_link",
        "a_link_without_python",
        "closed_cache",
        "other_file_system",
        "disk_full",
    ),
)
async def test_files_that_cannot_be_moved_stay_out_of_reach_and_end_goes_on(
    folder, caplog, way, why
):
    cached(folder.base, "draft.odt", dirty=True, data=b"only here")
    cannot_be_moved(folder, why)

    await getattr(folder, way)()

    # Their state directory has another name, which no mount uses, and holds
    # nothing else: no identity that would refuse the End, no credential.
    (stays,) = folder.base.parent.glob("docs*")
    assert re.fullmatch(r"docs\.unsent-\d{8}T\d{6}Z", stays.name)
    assert [path.name for path in stays.iterdir()] == ["vfs-cache"]
    (stays / "vfs-cache").chmod(0o700)
    assert (stays / "vfs-cache/vfs" / REMOTE / "draft.odt").read_bytes() == b"only here"
    (warning,) = warnings(caplog)
    assert stays.name in warning
    if why.startswith("a_link"):
        assert list((folder.tmp_path / "elsewhere").iterdir()) == []
    if why == "closed_cache":
        # It can be read again: the next pass moves the file.
        await folder.claim()
        assert the_files(folder.home) == {"draft.odt": b"only here"}
        assert folder.gone
        return

    # Said once. The next pass tries again.
    await folder.claim([attached(folder)])
    await folder.end()
    assert len(warnings(caplog)) == 1
    assert [path.name for path in folder.base.parent.glob("docs*")] == [stays.name]
    if why == "read_only":
        (folder.home / "unsent-cloud-files").chmod(0o700)
        await folder.claim()
        assert the_files(folder.home) == {"draft.odt": b"only here"}
        assert folder.gone
        assert len(warnings(caplog)) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", (0o000, 0o600))
async def test_a_state_directory_that_cannot_be_searched_is_not_empty(
    folder, caplog, mode
):
    """Not seeing a cache in it is no proof that there is none."""
    cached(folder.base, "draft.odt", dirty=True, data=b"only here")
    before = tree(folder.base)
    folder.base.chmod(mode)

    with pytest.raises(cloud_mount.RcloneMountError, match="exited with code 85"):
        await folder.end()

    (stays,) = folder.base.parent.glob("docs*")
    stays.chmod(0o700)
    assert tree(stays) == before
    (warning,) = warnings(caplog)
    assert stays.name in warning


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("end", "claim"))
async def test_a_pass_that_moved_nothing_leaves_no_empty_directories(folder, way):
    long = "n" * 250  # No room for ".incomplete".
    cached(folder.base, f"a/b/{long}", dirty=True, data=b"0123456789", ranges=[(0, 2)])

    await getattr(folder, way)()

    ((name, files),) = aside(folder.home).items()
    assert name.endswith("-cache")
    assert b"0123456789" in files.values()
    assert folder.gone


@pytest.mark.asyncio
async def test_when_not_even_a_rename_works_nothing_is_removed(folder, caplog):
    cached(folder.base, "draft.odt", dirty=True, data=b"only here")
    folder.without("python3", 1)
    # The stub of the mount table needs its own.
    folder.shell(
        'mv() { case $* in */mounts.new*) command mv "$@" ;; *) return 1 ;; esac; }\n'
        "export -f mv"
    )
    before = tree(folder.base)

    with pytest.raises(cloud_mount.RcloneMountError, match="exited with code 85"):
        await folder.end()

    assert tree(folder.base) == before
    assert '"docs" cannot be put aside' in caplog.text


@pytest.mark.asyncio
async def test_a_changed_folder_of_the_set_puts_its_unsent_files_aside_at_end(
    folder, caplog
):
    """The Pod was replaced and the folder's description changed since: its
    rclone is dead and its identity names another one."""
    cached(folder.base, "draft.odt", dirty=True, data=b"only here")
    (folder.base / "resident.identity").write_text(
        f"1|{'a' * 64}|active|{'c' * 32}|4194399|residentPass_123456789012345\n"
    )

    await folder.end([attached(folder)])

    assert the_files(folder.home) == {"draft.odt": b"only here"}
    assert folder.gone
    assert len(warnings(caplog)) == 1


@pytest.mark.asyncio
async def test_a_cloud_file_named_like_an_identity_does_not_hold_the_end_up(folder):
    """A folder that is still in the set keeps its cache (its client goes on
    with it at the next wake); a file in there is no resident."""
    mount = attached(folder)
    state = folder.manager(folder.terminal, [mount])._state_for_mount(mount, 0)
    (folder.base / "resident.identity").write_text(
        f"1|{state.resident_spec_digest}|active|{'c' * 32}|4194399|"
        "residentPass_123456789012345\n"
    )
    file = cached(folder.base, "backup/resident.identity", dirty=True)

    await folder.end([mount])

    assert file.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("identity", (True, False))
@pytest.mark.parametrize("left", ("unsent", "uncounted", "nothing"))
async def test_an_end_names_what_a_dead_client_of_the_set_had_left(
    folder, identity, left
):
    """Nothing uploads it before the next wake, and a Delete takes it along. No
    identity: an End that gave its files up has stopped the client, and its
    mount is gone, too."""
    mount = attached(folder)
    manager = folder.manager(folder.terminal, [mount])
    state = manager._state_for_mount(mount, 0)
    (folder.base / "resident.identity").write_text(
        f"1|{state.resident_spec_digest}|active|{'c' * 32}|4194399|"
        "residentPass_123456789012345\n"
    )
    if not identity:
        (folder.base / "resident.identity").unlink()
        (folder.tmp_path / "mounts").write_text("")
    cached(folder.base, "draft.odt", dirty=left != "nothing")
    if left == "uncounted":
        folder.without("python3")

    await manager.retire_existing()

    known = left == "unsent"
    entry = {
        "folder": "docs",
        "count": 1 if known else None,
        "files": ["draft.odt"] if known else [],
        # Its next client goes on with the cache.
        "waits": True,
    }
    assert manager.lost_uploads == ([] if left == "nothing" else [entry])
    # So an earlier End that named the folder is right, or not any more.
    assert manager.uploaded_folders == (["docs"] if left == "nothing" else [])


def test_the_limits_of_the_step_that_puts_aside_end_before_the_scripts():
    limit = cloud_mount._PUT_ASIDE_SECONDS
    script = cloud_mount.REMOVE_STATE_DIR_SHELL
    assert f" {limit} python3" in script
    # The shortest call that runs it: the clean-up for a Pod with sidecars.
    assert limit * 2 < stateless_session_retirement.SIDECAR_CLEANUP_TIMEOUT_SECONDS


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
        assert result.returncode == 0, result.stderr
        assert r._waiting(result) == [{"folder": "home", "count": None, "files": []}]
        assert resident.poll() is None
    finally:
        r._stop(resident)


def test_the_wait_for_a_planned_folder_ends_well_before_its_script_is_killed():
    """A round that began at the last moment still ends in time: two calls of
    five seconds."""
    assert cloud_mount._TERMINAL_DRAIN_SECONDS + 11 < (
        cloud_mount._TERMINAL_UNMOUNT_TIMEOUT_SECONDS * 2 / 3
    )
