"""S3a — cross-backend workspace seeding + WorkspaceBackend.walk().

``knowledge-base/knowledge/features/workspace_tier_upgrade.md`` §4.2 S3a / §4.3 W1: when a lite
(``virtual``) session/job upgrades to a real ``sandbox``, the agent copies the
object-store prefix down into the freshly provisioned backend via
``seed_workspace`` while both backends are live. This exercises:

  * ``VirtualWorkspaceBackend.walk()`` — the flat object-store override.
  * the base ``WorkspaceBackend.walk()`` — list_dir descent (via the
    filesystem test backend, which honors the root-relative list_dir contract).
  * ``seed_workspace`` — recursive copy + verify-before-return.
"""

import io
import logging
import subprocess
import tarfile
from pathlib import Path

import pytest

from shared.runtime.core.backends.object_store import InMemoryObjectStore  # noqa: E402
from agent.core.backends import seed as seed_module  # noqa: E402
from agent.core.backends.seed import (  # noqa: E402
    seed_from_lite_workspace,
    seed_workspace,
)
from agent.core.backends.virtual import VirtualWorkspaceBackend  # noqa: E402
from tests._fs_backend import FilesystemTestBackend  # noqa: E402


def _virtual(prefix="jobs/job-1/"):
    return VirtualWorkspaceBackend(InMemoryObjectStore(), prefix=prefix)


# ---------------------------------------------------------------------------
# walk()
# ---------------------------------------------------------------------------
class TestVirtualWalk:
    """The flat object-store override — one recursive list, markers hidden."""

    def test_walks_nested_files(self):
        b = _virtual()
        b.write_file("plan.md", "p")
        b.write_file("notes/a.md", "a")
        b.write_file("notes/sub/b.md", "b")
        assert set(b.walk()) == {"plan.md", "notes/a.md", "notes/sub/b.md"}

    def test_empty_backend_walks_to_empty_list(self):
        assert _virtual().walk() == []

    def test_skips_empty_dir_markers_and_omits_dirs(self):
        b = _virtual()
        b.write_file("a.txt", "a")
        b.mkdir("emptydir")  # drops a .keep marker, no real file
        walked = b.walk()
        assert walked == ["a.txt"]  # marker hidden, dir not itself returned

    def test_subtree_walk(self):
        b = _virtual()
        b.write_file("notes/a.md", "a")
        b.write_file("other/c.md", "c")
        assert b.walk("notes") == ["notes/a.md"]


class TestBaseWalk:
    """The default list_dir-descent walk, via the filesystem test backend."""

    def test_walks_nested_files(self, tmp_path):
        fs = FilesystemTestBackend(tmp_path)
        fs.write_file("plan.md", "p")
        fs.write_file("notes/a.md", "a")
        fs.write_file("notes/sub/b.md", "b")
        assert set(fs.walk()) == {"plan.md", "notes/a.md", "notes/sub/b.md"}

    def test_empty_backend_walks_to_empty_list(self, tmp_path):
        assert FilesystemTestBackend(tmp_path).walk() == []

    def test_agrees_with_virtual_on_same_tree(self, tmp_path):
        tree = {"plan.md": "p", "notes/a.md": "a", "notes/sub/b.md": "b"}
        v = _virtual()
        fs = FilesystemTestBackend(tmp_path)
        for rel, content in tree.items():
            v.write_file(rel, content)
            fs.write_file(rel, content)
        assert set(v.walk()) == set(fs.walk()) == set(tree)


# ---------------------------------------------------------------------------
# seed_workspace()
# ---------------------------------------------------------------------------
class TestSeedWorkspace:
    def test_copies_all_files_with_content(self, tmp_path):
        src = _virtual()
        src.write_file("plan.md", "the plan")
        src.write_file("notes/a.md", "note A")
        src.write_file("notes/sub/b.md", "note B")
        dst = FilesystemTestBackend(tmp_path)

        n = seed_workspace(src, dst)

        assert n == 3
        assert dst.read_file("plan.md") == "the plan"
        assert dst.read_file("notes/a.md") == "note A"
        assert dst.read_file("notes/sub/b.md") == "note B"

    def test_preserves_binary_content(self, tmp_path):
        src = _virtual()
        blob = b"\x00\x01\x02\xff\xfe"
        src.write_file("img.bin", blob)
        dst = FilesystemTestBackend(tmp_path)

        seed_workspace(src, dst)

        assert dst.read_file("img.bin", binary=True) == blob

    def test_empty_source_seeds_nothing(self, tmp_path):
        assert seed_workspace(_virtual(), FilesystemTestBackend(tmp_path)) == 0

    def test_creates_nested_parent_dirs(self, tmp_path):
        src = _virtual()
        src.write_file("a/b/c/deep.txt", "x")
        dst = FilesystemTestBackend(tmp_path)

        seed_workspace(src, dst)

        assert dst.is_dir("a/b/c")
        assert dst.read_file("a/b/c/deep.txt") == "x"

    def test_skips_unreadable_entries_like_cloud_mount(self, tmp_path, monkeypatch):
        # walk() can surface a mount point (the OpenCloud `cloud` rclone mount
        # stats as a non-dir over SFTP) that read_file can't read as a file. The
        # seed must SKIP it (not abort the whole upgrade), copy the real files,
        # and not list it as missing. Found live: a sandbox→vm upgrade aborted on
        # `Cannot read cloud: Failure` after the VM was already ready.
        src = _virtual()
        src.write_file("plan.md", "p")
        src.write_file("notes/a.md", "a")
        orig_walk, orig_read = src.walk, src.read_file
        monkeypatch.setattr(
            src, "walk", lambda path="": sorted([*orig_walk(path), "cloud"])
        )

        def read_or_fail(rel, binary=False):
            if rel == "cloud":
                raise OSError("Failure")
            return orig_read(rel, binary=binary)

        monkeypatch.setattr(src, "read_file", read_or_fail)
        dst = FilesystemTestBackend(tmp_path)

        n = seed_workspace(src, dst)  # must NOT raise

        assert n == 2  # the two real files copied; `cloud` skipped
        assert dst.read_file("plan.md") == "p"
        assert dst.read_file("notes/a.md") == "a"
        assert not dst.exists("cloud")

    def test_raises_when_destination_drops_writes(self, tmp_path, monkeypatch):
        # A dst whose writes vanish → verify-before-return must raise so the
        # caller never swaps onto a half-seeded workspace.
        src = _virtual()
        src.write_file("plan.md", "p")
        src.write_file("notes/a.md", "a")
        dst = FilesystemTestBackend(tmp_path)
        monkeypatch.setattr(dst, "write_file", lambda *a, **k: None)

        with pytest.raises(RuntimeError, match="seed incomplete"):
            seed_workspace(src, dst)

    def test_excluded_paths_are_neither_copied_nor_verified(self, tmp_path):
        src = _virtual()
        src.write_file("plan.md", "p")
        src.write_file("cloud/shared.md", "from the cloud")
        dst = FilesystemTestBackend(tmp_path)

        n = seed_workspace(src, dst, exclude=lambda rel: rel.startswith("cloud/"))

        assert n == 1
        assert dst.read_file("plan.md") == "p"
        assert not dst.exists("cloud/shared.md")


class TestSeedFromLiteWorkspace:
    """The shared lite-workspace copy (C1 stateless upgrade; C2 reuses it)."""

    def test_a_file_over_the_ceiling_is_skipped_and_the_copy_succeeds(
        self, tmp_path, monkeypatch, caplog
    ):
        # The old prefix keeps the skipped file (decision 4); one oversized
        # object must not fail every retry and park the Session.
        store = InMemoryObjectStore()
        old = VirtualWorkspaceBackend(store, prefix="threads/t/")
        old.write_file("plan.md", "p")
        old.write_file("big.bin", b"x" * 11)
        monkeypatch.setattr(
            "shared.runtime.core.backends.rclone.object_store_from_spec",
            lambda _spec: store,
        )
        monkeypatch.setattr(seed_module, "VIRTUAL_UPLOAD_MAX_FILE_BYTES", 10)
        dst = FilesystemTestBackend(tmp_path)

        with caplog.at_level(logging.WARNING, logger="agent.core.backends.seed"):
            n = seed_from_lite_workspace(
                {
                    "backend": "virtual",
                    "mounts": [
                        {"rclone_spec": {"type": "memory"}, "prefix": "threads/t/"}
                    ],
                },
                owner_id="t",
                destination=dst,
            )

        assert n == 1
        assert dst.read_file("plan.md") == "p"
        assert not dst.exists("big.bin")
        assert "'big.bin'" in caplog.text and "11 bytes" in caplog.text

    def test_the_files_skipped_for_size_are_named(self, tmp_path, monkeypatch):
        store = InMemoryObjectStore()
        old = VirtualWorkspaceBackend(store, prefix="threads/t/")
        old.write_file("plan.md", "p")
        old.write_file("a/big.bin", b"x" * 11)
        monkeypatch.setattr(
            "shared.runtime.core.backends.rclone.object_store_from_spec",
            lambda _spec: store,
        )
        monkeypatch.setattr(seed_module, "VIRTUAL_UPLOAD_MAX_FILE_BYTES", 10)
        oversized: list[str] = []

        n = seed_from_lite_workspace(
            {
                "backend": "virtual",
                "mounts": [{"rclone_spec": {"type": "memory"}, "prefix": "threads/t/"}],
            },
            owner_id="t",
            destination=FilesystemTestBackend(tmp_path),
            oversized=oversized,
        )

        assert (n, oversized) == (1, ["a/big.bin"])

    def test_the_ceiling_matches_the_virtual_upload_cap(self):
        assert seed_module.VIRTUAL_UPLOAD_MAX_FILE_BYTES == 100 * 1024 * 1024

    def test_other_read_errors_still_fail_the_copy(self, tmp_path, monkeypatch):
        src = _virtual()
        src.write_file("plan.md", "p")

        def refuse(path, binary=False):
            raise ValueError("Not a file: plan.md")

        monkeypatch.setattr(src, "read_file", refuse)

        with pytest.raises(ValueError, match="Not a file"):
            seed_workspace(src, FilesystemTestBackend(tmp_path), max_file_bytes=10)


class TestSeedLeavesTheCloudFoldersAlone:
    """A Virtual Session's cloud folders (the mount entries after the first)
    are never copied by the upgrade seed: the Container binds them again as
    mounts (features/cloud_folders_on_virtual_sessions.md § Agent)."""

    def test_only_the_workspace_prefix_is_copied(self, tmp_path, monkeypatch):
        store = InMemoryObjectStore()
        old = VirtualWorkspaceBackend(store, prefix="threads/t/")
        old.write_file("plan.md", "p")
        monkeypatch.setattr(
            "shared.runtime.core.backends.rclone.object_store_from_spec",
            lambda _spec: store,
        )
        cloud_store_calls: list[str] = []

        def _cloud_store(entry, *, remote_name):
            cloud_store_calls.append(remote_name)
            return InMemoryObjectStore()

        monkeypatch.setattr(
            "shared.runtime.core.backends.rclone.cloud_object_store_from_spec",
            _cloud_store,
        )
        dst = FilesystemTestBackend(tmp_path)
        n = seed_from_lite_workspace(
            {
                "backend": "virtual",
                "mounts": [
                    {"rclone_spec": {"type": "memory"}, "prefix": "threads/t/"},
                    {
                        "name": "outbox",
                        "rclone_spec": {"type": "webdav", "config": {}, "root": "s/t"},
                    },
                ],
            },
            owner_id="t",
            destination=dst,
        )
        assert n == 1 and dst.read_file("plan.md") == "p"
        assert not dst.exists("cloud") and cloud_store_calls == []


# ---------------------------------------------------------------------------
# The batch copy: one store transfer, one archive stream, one listing
# ---------------------------------------------------------------------------
class ArchiveWorkspace(FilesystemTestBackend):
    """A destination with a remote workspace's two batch operations, done on
    the local disk: ``extract_tar`` unpacks the stream it is handed and
    ``exec_command`` runs the listing in a real shell."""

    def __init__(self, workspace_path, *, drop=(), fail_extract=None):
        super().__init__(workspace_path)
        self.archives: list[list[str]] = []
        self.modes: dict[str, int] = {}
        self.commands: list[str] = []
        self.writes: list[str] = []
        self._drop = set(drop)
        self._fail_extract = fail_extract

    def extract_tar(self, write_archive, *, timeout=300):
        if self._fail_extract is not None:
            raise self._fail_extract
        buffer = io.BytesIO()
        write_archive(buffer)
        buffer.seek(0)
        names = []
        with tarfile.open(fileobj=buffer, mode="r|") as archive:
            for member in archive:
                assert member.isreg(), member.name
                names.append(member.name)
                self.modes[member.name] = member.mode
                if member.name in self._drop:
                    continue
                target = self._root_path / member.name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(archive.extractfile(member).read())
        self.archives.append(names)

    def exec_command(self, command, timeout=30):
        self.commands.append(command)
        done = subprocess.run(["sh", "-c", command], capture_output=True, timeout=30)
        return done.stdout.decode("utf-8", "replace")

    def write_file(self, path, content):
        self.writes.append(path)
        super().write_file(path, content)


def _tree(count=12):
    tree = {f"uploads/file_{i:02d}.txt": f"body {i}\n" * (i + 1) for i in range(count)}
    tree["README.md"] = "readme"
    tree["skills/charts/SKILL.md"] = "skill"
    tree["a dir/it's here.txt"] = "quoted"
    return tree


def _filled(tree, prefix="threads/t/"):
    src = VirtualWorkspaceBackend(InMemoryObjectStore(), prefix=prefix)
    for rel, content in tree.items():
        src.write_file(rel, content)
    return src


class TestSeedInBatches:
    def test_small_files_travel_in_one_archive_and_are_listed_once(self, tmp_path):
        tree = _tree()
        src = _filled(tree)
        dst = ArchiveWorkspace(tmp_path)

        n = seed_workspace(src, dst)

        assert n == len(tree)
        assert [sorted(names) for names in dst.archives] == [sorted(tree)]
        assert dst.writes == []  # nothing went file by file
        assert len(dst.commands) == 1  # one listing verifies the whole batch
        for rel, content in tree.items():
            assert dst.read_file(rel) == content
        # What SFTP's create asks for; the workspace's umask decides the rest.
        assert set(dst.modes.values()) == {0o666}

    def test_the_source_is_read_in_one_store_batch(self, tmp_path, monkeypatch):
        tree = _tree()
        src = _filled(tree)
        store = src._store
        batches = []
        real_download = store.download_files
        monkeypatch.setattr(
            store,
            "download_files",
            lambda prefix, names, dest: (
                batches.append((prefix, sorted(names))),
                real_download(prefix, names, dest),
            )[1],
        )
        heads = []
        monkeypatch.setattr(store, "head", lambda key: heads.append(key))

        seed_workspace(src, ArchiveWorkspace(tmp_path))

        assert batches == [("threads/t/", sorted(tree))]
        assert heads == []  # no per-file probe of the store

    def test_the_staging_directory_is_removed(self, tmp_path, monkeypatch):
        staged = []
        real_mkdtemp = seed_module.tempfile.mkdtemp

        def mkdtemp(**kwargs):
            staged.append(real_mkdtemp(dir=tmp_path / "tmp", **kwargs))
            return staged[-1]

        (tmp_path / "tmp").mkdir()
        (tmp_path / "ws").mkdir()
        monkeypatch.setattr(seed_module.tempfile, "mkdtemp", mkdtemp)

        seed_workspace(_filled(_tree()), ArchiveWorkspace(tmp_path / "ws"))

        assert len(staged) == 1 and not Path(staged[0]).exists()

    def test_a_big_file_is_copied_on_its_own_and_never_staged(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setattr(seed_module, "BATCH_FILE_MAX_BYTES", 500)
        tree = _tree()
        tree["big.bin"] = "x" * 501
        dst = ArchiveWorkspace(tmp_path)

        n = seed_workspace(_filled(tree), dst)

        assert n == len(tree)
        assert dst.writes == ["big.bin"]
        assert "big.bin" not in dst.archives[0]
        assert dst.read_file("big.bin") == "x" * 501

    def test_batches_stay_within_the_staging_bounds(self, tmp_path, monkeypatch):
        tree = {f"f{i:02d}.txt": "x" * 10 for i in range(20)}
        monkeypatch.setattr(seed_module, "BATCH_TOTAL_MAX_BYTES", 50)
        dst = ArchiveWorkspace(tmp_path)

        assert seed_workspace(_filled(tree), dst) == 20

        assert [len(names) for names in dst.archives] == [5, 5, 5, 5]
        assert dst.writes == []

        monkeypatch.setattr(seed_module, "BATCH_TOTAL_MAX_BYTES", 10_000)
        monkeypatch.setattr(seed_module, "BATCH_MAX_FILES", 8)
        other = ArchiveWorkspace(tmp_path / "other")
        (tmp_path / "other").mkdir()
        assert seed_workspace(_filled(tree), other) == 20
        assert [len(names) for names in other.archives] == [8, 8, 4]

    def test_a_handful_of_files_is_not_worth_a_batch(self, tmp_path):
        tree = {"a.md": "a", "b.md": "b", "c.md": "c"}
        dst = ArchiveWorkspace(tmp_path)

        assert seed_workspace(_filled(tree), dst) == 3

        assert dst.archives == [] and sorted(dst.writes) == sorted(tree)

    def test_excluded_paths_are_in_no_batch(self, tmp_path):
        tree = _tree()
        dst = ArchiveWorkspace(tmp_path)

        n = seed_workspace(
            _filled(tree), dst, exclude=lambda rel: rel.startswith("uploads/")
        )

        kept = sorted(rel for rel in tree if not rel.startswith("uploads/"))
        assert n == len(kept)
        assert not dst.exists("uploads")
        # Three files: below the batch minimum, so they went one by one.
        assert dst.archives == [] and sorted(dst.writes) == kept

    def test_a_failed_archive_falls_back_to_the_file_by_file_copy(
        self, tmp_path, caplog
    ):
        tree = _tree()
        dst = ArchiveWorkspace(
            tmp_path, fail_extract=RuntimeError("remote tar exited with status 127")
        )

        with caplog.at_level(logging.WARNING, logger="agent.core.backends.seed"):
            n = seed_workspace(_filled(tree), dst)

        assert n == len(tree)
        assert sorted(dst.writes) == sorted(tree)
        assert "file by file" in caplog.text
        for rel, content in tree.items():
            assert dst.read_file(rel) == content

    def test_a_file_the_listing_does_not_show_is_written_again(self, tmp_path):
        tree = _tree()
        dst = ArchiveWorkspace(tmp_path, drop={"uploads/file_03.txt"})

        n = seed_workspace(_filled(tree), dst)

        assert n == len(tree)
        assert dst.writes == ["uploads/file_03.txt"]
        assert dst.read_file("uploads/file_03.txt") == tree["uploads/file_03.txt"]

    def test_a_file_the_store_did_not_deliver_takes_the_checked_path(
        self, tmp_path, monkeypatch
    ):
        """The batch leaves a file it could not fetch to the file-by-file
        copy, whose read error still fails the upgrade's copy."""
        tree = _tree()
        src = _filled(tree)
        store = src._store
        real_get = store.get

        def get(key):
            if key.endswith("file_05.txt"):
                raise FileNotFoundError(key)
            return real_get(key)

        monkeypatch.setattr(store, "get", get)
        dst = ArchiveWorkspace(tmp_path)

        n = seed_workspace(src, dst)

        # The per-file path skips an unreadable entry, as it always did.
        assert n == len(tree) - 1
        assert "uploads/file_05.txt" not in dst.archives[0]
        assert not dst.exists("uploads/file_05.txt")

    @pytest.mark.parametrize(
        "rel",
        ["line\nbreak.txt", "tab\there.txt", "a/./b.txt", "a/../b.txt", "/abs.txt", ""],
    )
    def test_only_plain_relative_paths_are_batch_safe(self, rel):
        assert not seed_module._batch_safe(rel)

    @pytest.mark.parametrize(
        "rel", ["a.txt", "a dir/it's here.txt", "ünï/cødé.md", "-dash/--x.txt", ".x/.y"]
    )
    def test_ordinary_names_are_batch_safe(self, rel):
        assert seed_module._batch_safe(rel)

    def test_names_a_shell_would_trip_on_arrive_intact(self, tmp_path):
        tree = {
            "-dash/--force.txt": "1",
            "sp ace/$(touch pwned).txt": "2",
            "quo'te/semi;colon.txt": "3",
            "ünï/cødé.md": "4",
            "plain/a.txt": "5",
        }
        dst = ArchiveWorkspace(tmp_path)

        assert seed_workspace(_filled(tree), dst) == len(tree)

        assert dst.writes == []
        assert not (tmp_path / "pwned").exists()
        for rel, content in tree.items():
            assert dst.read_file(rel) == content

    def test_the_lite_copy_closes_the_listing_it_opened(self, tmp_path, monkeypatch):
        store = InMemoryObjectStore()
        old = VirtualWorkspaceBackend(store, prefix="threads/t/")
        for rel, content in _tree().items():
            old.write_file(rel, content)
        monkeypatch.setattr(
            "shared.runtime.core.backends.rclone.object_store_from_spec",
            lambda _spec: store,
        )
        listings = []
        real_list = store.list
        monkeypatch.setattr(
            store,
            "list",
            lambda prefix: (listings.append(prefix), real_list(prefix))[1],
        )
        sources = []
        real_seed = seed_module.seed_workspace

        def spy(source, destination, **kwargs):
            sources.append(source)
            return real_seed(source, destination, **kwargs)

        monkeypatch.setattr(seed_module, "seed_workspace", spy)
        dst = ArchiveWorkspace(tmp_path)

        n = seed_from_lite_workspace(
            {
                "backend": "virtual",
                "mounts": [{"rclone_spec": {"type": "memory"}, "prefix": "threads/t/"}],
            },
            owner_id="t",
            destination=dst,
        )

        assert n == len(_tree())
        # One listing answered the walk and every size.
        assert listings == ["threads/t/"]
        assert sources[0]._index is None


class TestVirtualExport:
    def test_file_sizes_lists_workspace_files_without_markers(self):
        src = _filled({"a.txt": "abc", "d/b.bin": "12345"})
        src.mkdir("empty")
        assert src.file_sizes() == {"a.txt": 3, "d/b.bin": 5}

    def test_export_files_writes_each_file_at_its_relative_path(self, tmp_path):
        src = _filled({"a.txt": "abc", "d/e/b.bin": "12345", "other.md": "x"})
        src.export_files(["a.txt", "d/e/b.bin"], str(tmp_path))
        assert (tmp_path / "a.txt").read_text() == "abc"
        assert (tmp_path / "d" / "e" / "b.bin").read_text() == "12345"
        assert not (tmp_path / "other.md").exists()

    def test_export_files_refuses_a_cloud_folder_path(self, tmp_path):
        from agent.core.backends.virtual import CloudRemote

        src = VirtualWorkspaceBackend(
            InMemoryObjectStore(),
            prefix="threads/t/",
            cloud_remotes=[
                CloudRemote(
                    name="outbox", path="cloud/outbox", store=InMemoryObjectStore()
                )
            ],
        )
        with pytest.raises(ValueError, match="Not a workspace file"):
            src.export_files(["cloud/outbox/x.txt"], str(tmp_path))


class TestRcloneDownloadFiles:
    def _store(self, monkeypatch, returncode=0):
        from shared.runtime.core.backends import rclone as rclone_module

        store = rclone_module.RcloneObjectStore(
            "s3", {"endpoint": "e"}, root="bucket/sub"
        )
        calls = []

        def run(args, *, input_bytes=None, timeout=None):
            listing = args[args.index("--files-from-raw") + 1]
            calls.append(
                {
                    "args": list(args),
                    "listing": Path(listing).read_text(encoding="utf-8"),
                    "listing_path": listing,
                    "timeout": timeout,
                }
            )
            return subprocess.CompletedProcess(args, returncode, b"", b"boom")

        monkeypatch.setattr(store, "_run", run)
        return store, calls

    def test_one_copy_with_a_raw_file_list_beside_the_destination(
        self, tmp_path, monkeypatch
    ):
        store, calls = self._store(monkeypatch)
        dest = tmp_path / "stage"
        dest.mkdir()

        store.download_files("threads/t/", ["a.txt", "d/it's # here.txt"], str(dest))

        assert len(calls) == 1
        call = calls[0]
        assert call["args"][:3] == ["copy", "srw:bucket/sub/threads/t", str(dest)]
        assert call["listing"] == "a.txt\nd/it's # here.txt\n"
        listing = Path(call["listing_path"])
        assert listing.parent == tmp_path and not listing.exists()
        assert call["timeout"] == store._transfer_timeout
        assert "--transfers" in call["args"]

    def test_nothing_to_fetch_spawns_nothing(self, tmp_path, monkeypatch):
        store, calls = self._store(monkeypatch)
        store.download_files("threads/t/", [], str(tmp_path))
        assert calls == []

    def test_a_failed_copy_is_left_to_the_caller_to_notice(
        self, tmp_path, monkeypatch, caplog
    ):
        store, calls = self._store(monkeypatch, returncode=1)
        dest = tmp_path / "stage"
        dest.mkdir()
        with caplog.at_level(
            logging.WARNING, logger="shared.runtime.core.backends.rclone"
        ):
            store.download_files("threads/t/", ["a.txt"], str(dest))
        assert "status 1" in caplog.text
        assert not Path(calls[0]["listing_path"]).exists()
