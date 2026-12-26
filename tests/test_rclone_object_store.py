"""Tests for the rclone-subprocess ObjectStore (production virtual-tier transport).

rclone is invoked as a subprocess against a single configured remote. These
tests mock subprocess.run entirely (no rclone binary, no network) and pin the
two things that matter: the exact command + credential-env we hand rclone, and
how we parse its output (lsjson --stat for head, lsjson -R for list) including
the file-vs-prefix distinction and missing-object signalling. Mirrors the
paramiko-mock approach in test_workspace_backends.py.
"""

import json
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from unittest.mock import patch

import pytest

from shared.runtime.core.backends.object_store import (  # noqa: E402
    InMemoryObjectStore,
    ObjectStat,
    ObjectStoreError,
    ObjectVersionMismatch,
)
from shared.runtime.core.backends.rclone import (  # noqa: E402
    RcloneObjectStore,
    RcloneListingLimitExceeded,
    RcloneSizeLimitExceeded,
    object_store_from_spec,
)


def _cp(returncode=0, stdout=b"", stderr=b"") -> subprocess.CompletedProcess:
    return subprocess.CompletedProcess(
        args=[], returncode=returncode, stdout=stdout, stderr=stderr
    )


@pytest.fixture
def store() -> RcloneObjectStore:
    return RcloneObjectStore(
        remote_type="s3",
        config={
            "provider": "Minio",
            "access_key_id": "AKIA",
            "secret_access_key": "shh",
            "endpoint": "http://minio.minio.svc:9000",
        },
        root="my-bucket",
    )


@pytest.fixture
def run_mock():
    with patch("shared.runtime.core.backends.rclone.subprocess.run") as m:
        yield m


def _write_listing_rclone(directory: Path) -> Path:
    executable = directory / "rclone"
    executable.write_text(
        """#!/usr/bin/env python3
import os
import sys
import time
from pathlib import Path

marker = os.environ.get('RCLONE_CONFIG_SRW_MARKER')
if marker:
    Path(marker).write_text(str(os.getpid()))
mode = os.environ.get('RCLONE_CONFIG_SRW_MODE', '')
if mode in {'bytes', 'entries'}:
    os.write(1, b'[')
    for _ in range(8):
        os.write(1, b' ' * 4096 if mode == 'bytes' else
                 b'{"Path":"file","Size":1,"IsDir":false},\\n')
    time.sleep(60)
else:
    payload = os.environ.get('RCLONE_CONFIG_SRW_PAYLOAD', '[]').encode()
    step = int(os.environ.get('RCLONE_CONFIG_SRW_CHUNK', '4096'))
    for pos in range(0, len(payload), step):
        os.write(1, payload[pos:pos + step])
    if mode == 'hang':
        os.close(1)
        time.sleep(60)
    sys.exit(int(os.environ.get('RCLONE_CONFIG_SRW_EXIT', '0')))
"""
    )
    executable.chmod(0o755)
    return executable


@pytest.mark.parametrize("mode", ["bytes", "entries"])
def test_listing_limits_stop_and_reap_an_unfinished_stream(tmp_path, mode):
    marker = tmp_path / "pid"
    store = RcloneObjectStore(
        remote_type="local",
        rclone_bin=str(_write_listing_rclone(tmp_path)),
        config={"mode": mode, "marker": str(marker)},
        meta_timeout=3,
    )
    with pytest.raises(RcloneListingLimitExceeded):
        store.list_bounded("jobs/one/", 4096, 3)
    with pytest.raises(ProcessLookupError):
        os.kill(int(marker.read_text()), 0)


def test_bounded_listing_parses_utf8_and_enforces_exact_limits(tmp_path):
    payload = json.dumps(
        [
            {"Path": "ü.txt", "Size": 4, "IsDir": False},
            {"Path": "a.txt", "Size": 0, "IsDir": False},
        ],
        ensure_ascii=False,
    )
    store = RcloneObjectStore(
        remote_type="local",
        rclone_bin=str(_write_listing_rclone(tmp_path)),
        config={"payload": payload, "chunk": 1},
    )
    size = len(payload.encode())
    assert [(entry.key, entry.size) for entry in store.list_bounded("p/", size, 2)] == [
        ("p/a.txt", 0),
        ("p/ü.txt", 4),
    ]
    with pytest.raises(RcloneListingLimitExceeded):
        store.list_bounded("p/", size - 1, 2)
    with pytest.raises(RcloneListingLimitExceeded):
        store.list_bounded("p/", size, 1)


@pytest.mark.parametrize("code", [0, 3, 4, 1])
def test_bounded_listing_empty_and_transport_exit_codes(tmp_path, code):
    store = RcloneObjectStore(
        remote_type="local",
        rclone_bin=str(_write_listing_rclone(tmp_path)),
        config={"payload": "[]" if code == 0 else "", "exit": code},
        strict_missing_errors=True,
    )
    if code == 1:
        with pytest.raises(ObjectStoreError):
            store.list_bounded("p/", 1024, 10)
    else:
        assert store.list_bounded("p/", 1024, 10) == []


@pytest.mark.parametrize(
    "payload", ["[", "[{}]", '[{"Path":"a","Size":-1,"IsDir":false}]', "[],", "[{},]"]
)
def test_bounded_listing_rejects_malformed_output(tmp_path, payload):
    store = RcloneObjectStore(
        remote_type="local",
        rclone_bin=str(_write_listing_rclone(tmp_path)),
        config={"payload": payload},
    )
    with pytest.raises(ObjectStoreError):
        store.list_bounded("p/", 1024, 10)


def test_bounded_listing_timeout_after_stdout_closed_reaps_child(tmp_path):
    marker = tmp_path / "pid"
    store = RcloneObjectStore(
        remote_type="local",
        rclone_bin=str(_write_listing_rclone(tmp_path)),
        config={"mode": "hang", "marker": str(marker)},
        meta_timeout=1,
    )
    with pytest.raises(ObjectStoreError, match="timed out"):
        store.list_bounded("p/", 1024, 10)
    with pytest.raises(ProcessLookupError):
        os.kill(int(marker.read_text()), 0)


class TestConstruction:
    def test_requires_type(self):
        with pytest.raises(ValueError, match="remote_type"):
            RcloneObjectStore(remote_type="")

    def test_env_overlay_has_type_and_config(self, store):
        env = store._env_overlay
        assert env["RCLONE_CONFIG_SRW_TYPE"] == "s3"
        assert env["RCLONE_CONFIG_SRW_ACCESS_KEY_ID"] == "AKIA"
        assert env["RCLONE_CONFIG_SRW_SECRET_ACCESS_KEY"] == "shh"
        assert env["RCLONE_CONFIG_SRW_ENDPOINT"] == "http://minio.minio.svc:9000"

    def test_remote_path_maps_key(self, store):
        assert store._remote_path("jobs/1/a.txt") == "srw:my-bucket/jobs/1/a.txt"

    def test_remote_path_without_root(self):
        s = RcloneObjectStore(remote_type="s3", root="")
        assert s._remote_path("k") == "srw:k"


class TestGet:
    def test_get_returns_stdout_bytes(self, store, run_mock):
        run_mock.side_effect = [
            _cp(stdout=b'{"IsDir":false,"Size":10}'),
            _cp(stdout=b"file bytes"),
        ]
        assert store.get("jobs/1/a.txt") == b"file bytes"
        argv = run_mock.call_args_list[1].args[0]
        assert argv == ["rclone", "cat", "srw:my-bucket/jobs/1/a.txt"]

    def test_get_passes_credential_env(self, store, run_mock):
        run_mock.side_effect = [
            _cp(stdout=b'{"IsDir":false,"Size":1}'),
            _cp(stdout=b"x"),
        ]
        store.get("k")
        env = run_mock.call_args.kwargs["env"]
        assert env["RCLONE_CONFIG_SRW_TYPE"] == "s3"
        assert env["RCLONE_CONFIG_SRW_ACCESS_KEY_ID"] == "AKIA"

    def test_get_valid_empty_ignores_noisy_success_stderr(self, store, run_mock):
        run_mock.side_effect = [
            _cp(stdout=b'{"IsDir":false,"Size":0}', stderr=b"not found in cache"),
            _cp(stdout=b"", stderr=b"not found in cache"),
            _cp(stdout=b'{"IsDir":false,"Size":0}', stderr=b"not found in cache"),
        ]
        assert store.get("empty") == b""

    def test_get_missing_raises_file_not_found(self, store, run_mock):
        run_mock.return_value = _cp(returncode=4, stderr=b"file not found")
        with pytest.raises(FileNotFoundError):
            store.get("ghost")

    def test_get_generic_error_with_missing_words_is_transport(self, store, run_mock):
        run_mock.side_effect = [
            _cp(stdout=b'{"IsDir":false,"Size":1}'),
            _cp(returncode=1, stderr=b"remote not found"),
        ]
        with pytest.raises(ObjectStoreError):
            store.get("ghost")

    def test_get_other_error_raises_object_store_error(self, store, run_mock):
        run_mock.side_effect = [
            _cp(stdout=b'{"IsDir":false,"Size":1}'),
            _cp(returncode=1, stderr=b"AccessDenied"),
        ]
        with pytest.raises(ObjectStoreError):
            store.get("k")


def _write_exact_read_rclone(directory: Path) -> Path:
    executable = directory / "fake-rclone"
    executable.write_text(
        """#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

command = sys.argv[1]
key = sys.argv[-1].split(':', 1)[-1].rsplit('/', 1)[-1]
if command == 'lsjson':
    if key == 'disappears':
        counter = Path(os.environ['RCLONE_CONFIG_SRW_COUNTER'])
        count = int(counter.read_text()) if counter.exists() else 0
        counter.write_text(str(count + 1))
        print(json.dumps({'IsDir': count > 0, 'Size': -1 if count > 0 else 0}))
    elif key == 'oversized-stat':
        sys.stdout.write('x' * 70000)
    elif key in {'missing', 'directory'}:
        print(json.dumps({'IsDir': True, 'Size': -1}))
    else:
        print(json.dumps({'IsDir': False, 'Size': 0 if key == 'empty' else 4}))
elif command == 'cat':
    if key == 'cat-missing':
        raise SystemExit(4)
    marker = os.environ.get('RCLONE_CONFIG_SRW_CAT_MARKER')
    if marker:
        Path(marker).write_text(key)
    sys.stdout.buffer.write(
        {'missing': b'', 'directory': b'child', 'empty': b'',
         'payload': b'data', 'disappears': b''}[key]
    )
else:
    raise SystemExit(2)
"""
    )
    executable.chmod(0o755)
    return executable


@pytest.mark.parametrize("reader", ["get", "get_bounded"])
@pytest.mark.parametrize(
    ("key", "expected"),
    [("missing", None), ("directory", None), ("empty", b""), ("payload", b"data")],
)
def test_exact_read_distinguishes_missing_directory_and_empty(
    tmp_path: Path, reader: str, key: str, expected: bytes | None
) -> None:
    marker = tmp_path / "cat-called"
    store = RcloneObjectStore(
        remote_type="local",
        config={"cat_marker": str(marker)},
        root="bucket",
        rclone_bin=str(_write_exact_read_rclone(tmp_path)),
        transfer_timeout=2,
        meta_timeout=2,
    )
    read = getattr(store, reader)
    if expected is None:
        with pytest.raises(FileNotFoundError):
            read(key, 16) if reader == "get_bounded" else read(key)
        assert not marker.exists()
    else:
        assert (read(key, 16) if reader == "get_bounded" else read(key)) == expected
        assert marker.read_text() == key


@pytest.mark.parametrize("reader", ["get", "get_bounded"])
def test_empty_cat_after_object_disappears_is_not_a_valid_empty_file(
    tmp_path: Path, reader: str
) -> None:
    store = RcloneObjectStore(
        remote_type="local",
        config={"counter": str(tmp_path / "stat-count")},
        rclone_bin=str(_write_exact_read_rclone(tmp_path)),
    )
    read = getattr(store, reader)
    with pytest.raises(FileNotFoundError):
        read("disappears", 16) if reader == "get_bounded" else read("disappears")
    assert (tmp_path / "stat-count").read_text() == "2"


@pytest.mark.parametrize("reader", ["get", "get_bounded"])
def test_cat_not_found_exit_after_valid_stat_is_missing(
    tmp_path: Path, reader: str
) -> None:
    store = RcloneObjectStore(
        remote_type="local", rclone_bin=str(_write_exact_read_rclone(tmp_path))
    )
    read = getattr(store, reader)
    with pytest.raises(FileNotFoundError):
        read("cat-missing", 16) if reader == "get_bounded" else read("cat-missing")


def test_bounded_stat_output_is_capped_and_zero_limit_keeps_empty(
    tmp_path: Path,
) -> None:
    store = RcloneObjectStore(
        remote_type="local", rclone_bin=str(_write_exact_read_rclone(tmp_path))
    )
    with pytest.raises(ObjectStoreError, match="stat output too large"):
        store.get_bounded("oversized-stat", 16)
    assert store.get_bounded("empty", 0) == b""
    with pytest.raises(RcloneSizeLimitExceeded):
        store.get_bounded("payload", 0)


def _write_hanging_stat_rclone(directory: Path) -> Path:
    executable = directory / "hanging-rclone"
    executable.write_text(
        """#!/usr/bin/env python3
import os
import signal
import sys
import time

started = os.environ['RCLONE_CONFIG_SRW_STARTED']
stopped = os.environ['RCLONE_CONFIG_SRW_STOPPED']
def stop(_signal, _frame):
    with open(stopped, 'w', encoding='utf-8') as handle:
        handle.write(str(os.getpid()))
    raise SystemExit(0)
signal.signal(signal.SIGTERM, stop)
with open(started, 'w', encoding='utf-8') as handle:
    handle.write(str(os.getpid()))
while True:
    time.sleep(1)
"""
    )
    executable.chmod(0o755)
    return executable


@pytest.mark.parametrize("cancel", [False, True])
def test_bounded_stat_timeout_or_cancellation_reaps_child(
    tmp_path: Path, cancel: bool
) -> None:
    started = tmp_path / "started"
    stopped = tmp_path / "stopped"
    store = RcloneObjectStore(
        remote_type="local",
        config={"started": str(started), "stopped": str(stopped)},
        rclone_bin=str(_write_hanging_stat_rclone(tmp_path)),
        meta_timeout=2,
        transfer_timeout=0.5,
    )
    cancellation = Event()
    began = time.monotonic()
    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(
            store.get_bounded, "file", 16, cancelled=cancellation.is_set
        )
        for _ in range(200):
            if started.exists():
                break
            time.sleep(0.01)
        assert started.exists()
        if cancel:
            cancellation.set()
        with pytest.raises(
            ObjectStoreError, match="cancelled" if cancel else "timed out"
        ):
            result.result(timeout=4)
    assert time.monotonic() - began < 3
    assert stopped.exists()
    pid = int(stopped.read_text())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


class TestPut:
    def test_put_pipes_data_to_rcat(self, store, run_mock):
        run_mock.return_value = _cp()
        store.put("jobs/1/a.txt", b"payload")
        argv = run_mock.call_args.args[0]
        # The size is known, so rclone can take one PUT with a Content-Length
        # on a remote without streaming uploads (WebDAV).
        assert argv == [
            "rclone",
            "rcat",
            "--size",
            "7",
            "srw:my-bucket/jobs/1/a.txt",
        ]
        assert run_mock.call_args.kwargs["input"] == b"payload"

    def test_put_rejects_non_bytes(self, store):
        with pytest.raises(TypeError):
            store.put("k", "not bytes")  # type: ignore[arg-type]

    def test_put_failure_raises(self, store, run_mock):
        run_mock.return_value = _cp(returncode=1, stderr=b"quota exceeded")
        with pytest.raises(ObjectStoreError):
            store.put("k", b"x")


class TestStat:
    """``stat``: one ``lsjson --stat`` call, a version token from the
    modification time and the size, folders as ``is_dir``."""

    def test_stat_file_carries_size_mtime_and_version(self, store, run_mock):
        run_mock.return_value = _cp(
            stdout=b'{"Path":"a.txt","Name":"a.txt","Size":42,'
            b'"ModTime":"2026-10-28T10:00:00.123456789Z","IsDir":false}'
        )
        info = store.stat("jobs/1/a.txt")
        argv = run_mock.call_args.args[0]
        assert argv == ["rclone", "lsjson", "--stat", "srw:my-bucket/jobs/1/a.txt"]
        assert info == ObjectStat(
            key="jobs/1/a.txt",
            size=42,
            is_dir=False,
            version="2026-10-28T10:00:00.123456789Z:42",
            mtime="2026-10-28T10:00:00.123456789Z",
        )

    def test_stat_without_modtime_has_no_version(self, store, run_mock):
        run_mock.return_value = _cp(stdout=b'{"Path":"a","Size":1,"IsDir":false}')
        info = store.stat("a")
        assert info.size == 1 and info.version is None and info.mtime is None

    def test_stat_directory(self, store, run_mock):
        run_mock.return_value = _cp(
            stdout=b'{"Path":"d","Size":-1,"ModTime":"2026-01-01T00:00:00Z","IsDir":true}'
        )
        assert store.stat("jobs/1/d") == ObjectStat(
            key="jobs/1/d", size=0, is_dir=True, version=None, mtime=None
        )

    def test_stat_missing_returns_none(self, store, run_mock):
        run_mock.return_value = _cp(returncode=3, stderr=b"directory not found")
        assert store.stat("ghost") is None

    def test_stat_other_error_is_transport(self, store, run_mock):
        run_mock.return_value = _cp(returncode=1, stderr=b"connection refused")
        with pytest.raises(ObjectStoreError):
            store.stat("a")

    @pytest.mark.parametrize(
        "output",
        [b"null", b'{"Size":3}', b'{"IsDir":false,"Size":"3"}', b"{not json"],
    )
    def test_stat_rejects_malformed_entries(self, store, run_mock, output):
        run_mock.return_value = _cp(stdout=output)
        with pytest.raises(ObjectStoreError):
            store.stat("a")


class TestListDir:
    """``list_dir``: one non-recursive ``lsjson`` call, folders included."""

    def test_list_dir_parses_files_and_folders(self, store, run_mock):
        run_mock.return_value = _cp(
            stdout=b'[{"Path":"b.txt","Name":"b.txt","Size":2,'
            b'"ModTime":"2026-10-28T10:00:00Z","IsDir":false},'
            b'{"Path":"sub","Name":"sub","Size":-1,'
            b'"ModTime":"2026-10-28T09:00:00Z","IsDir":true},'
            b'{"Path":"a.txt","Name":"a.txt","Size":1,'
            b'"ModTime":"2026-10-28T08:00:00Z","IsDir":false}]'
        )
        entries = store.list_dir("jobs/1/")
        argv = run_mock.call_args.args[0]
        assert argv == ["rclone", "lsjson", "--no-mimetype", "srw:my-bucket/jobs/1/"]
        assert entries == [
            ObjectStat(
                key="jobs/1/a.txt",
                size=1,
                version="2026-10-28T08:00:00Z:1",
                mtime="2026-10-28T08:00:00Z",
            ),
            ObjectStat(
                key="jobs/1/b.txt",
                size=2,
                version="2026-10-28T10:00:00Z:2",
                mtime="2026-10-28T10:00:00Z",
            ),
            ObjectStat(key="jobs/1/sub", size=0, is_dir=True),
        ]

    def test_list_dir_missing_prefix_is_empty(self, store, run_mock):
        run_mock.return_value = _cp(returncode=3, stderr=b"directory not found")
        assert store.list_dir("jobs/none/") == []

    def test_list_dir_empty_output_is_empty(self, store, run_mock):
        run_mock.return_value = _cp(stdout=b"[]")
        assert store.list_dir("jobs/1/") == []

    def test_list_dir_other_error_raises(self, store, run_mock):
        run_mock.return_value = _cp(returncode=1, stderr=b"403 Forbidden")
        with pytest.raises(ObjectStoreError):
            store.list_dir("jobs/1/")

    @pytest.mark.parametrize(
        "output", [b"{}", b'[{"Size":1,"IsDir":false}]', b'[{"Path":"","IsDir":false}]']
    )
    def test_list_dir_rejects_malformed_entries(self, store, run_mock, output):
        run_mock.return_value = _cp(stdout=output)
        with pytest.raises(ObjectStoreError):
            store.list_dir("jobs/1/")


class TestPutIfMatch:
    """``put_if_match`` over rclone is the seam's stat-then-write default."""

    def test_matching_version_writes_and_returns_the_new_stat(self, store, run_mock):
        run_mock.side_effect = [
            _cp(
                stdout=b'{"Path":"a","Size":3,"ModTime":"2026-10-28T10:00:00Z","IsDir":false}'
            ),
            _cp(),
            _cp(
                stdout=b'{"Path":"a","Size":5,"ModTime":"2026-10-28T10:00:01Z","IsDir":false}'
            ),
        ]
        after = store.put_if_match("jobs/1/a", b"hello", "2026-10-28T10:00:00Z:3")
        verbs = [call.args[0][1] for call in run_mock.call_args_list]
        assert verbs == ["lsjson", "rcat", "lsjson"]
        assert after.version == "2026-10-28T10:00:01Z:5" and after.size == 5

    def test_changed_version_refuses_before_writing(self, store, run_mock):
        run_mock.return_value = _cp(
            stdout=b'{"Path":"a","Size":4,"ModTime":"2026-10-28T11:00:00Z","IsDir":false}'
        )
        with pytest.raises(ObjectVersionMismatch) as excinfo:
            store.put_if_match("jobs/1/a", b"hello", "2026-10-28T10:00:00Z:3")
        assert excinfo.value.actual == "2026-10-28T11:00:00Z:4"
        assert [call.args[0][1] for call in run_mock.call_args_list] == ["lsjson"]

    def test_vanished_object_is_a_mismatch(self, store, run_mock):
        run_mock.return_value = _cp(returncode=3, stderr=b"not found")
        with pytest.raises(ObjectVersionMismatch) as excinfo:
            store.put_if_match("jobs/1/a", b"x", "2026-10-28T10:00:00Z:3")
        assert excinfo.value.actual is None


class TestHead:
    def test_head_file_returns_size(self, store, run_mock):
        run_mock.return_value = _cp(
            stdout=b'{"Path":"a.txt","Name":"a.txt","Size":42,"IsDir":false}'
        )
        assert store.head("jobs/1/a.txt") == 42
        argv = run_mock.call_args.args[0]
        assert argv == ["rclone", "lsjson", "--stat", "srw:my-bucket/jobs/1/a.txt"]

    def test_head_ignores_noisy_success_stderr(self, store, run_mock):
        run_mock.return_value = _cp(
            stdout=b'{"IsDir":false,"Size":0}', stderr=b"not found in cache"
        )
        assert store.head("empty") == 0

    def test_head_directory_returns_none(self, store, run_mock):
        run_mock.return_value = _cp(stdout=b'{"Path":"d","IsDir":true,"Size":-1}')
        assert store.head("d") is None

    def test_head_missing_returns_none(self, store, run_mock):
        run_mock.return_value = _cp(returncode=3, stderr=b"directory not found")
        assert store.head("ghost") is None

    def test_head_null_is_transport_error(self, store, run_mock):
        run_mock.return_value = _cp(stdout=b"null")
        with pytest.raises(ObjectStoreError):
            store.head("ghost")

    def test_head_bad_json_is_transport_error(self, store, run_mock):
        run_mock.return_value = _cp(stdout=b"not json")
        with pytest.raises(ObjectStoreError):
            store.head("k")

    @pytest.mark.parametrize("code", [1, 5, 6])
    def test_head_other_errors_are_not_missing(self, store, run_mock, code):
        run_mock.return_value = _cp(returncode=code, stderr=b"remote not found")
        with pytest.raises(ObjectStoreError):
            store.head("ghost")

    @pytest.mark.parametrize(
        "output",
        [
            b"[]",
            b"{}",
            b'{"IsDir":"false","Size":0}',
            b'{"IsDir":false}',
            b'{"IsDir":false,"Size":-1}',
            b'{"IsDir":false,"Size":true}',
        ],
    )
    def test_head_rejects_malformed_file_stat(self, store, run_mock, output):
        run_mock.return_value = _cp(stdout=output)
        with pytest.raises(ObjectStoreError):
            store.head("k")


class TestList:
    def test_list_parses_and_rebuilds_keys(self, store, run_mock):
        run_mock.return_value = _cp(
            stdout=(
                b'[{"Path":"a.txt","Size":3,"IsDir":false},'
                b'{"Path":"sub/b.txt","Size":5,"IsDir":false}]'
            )
        )
        result = store.list("jobs/1/")
        assert [(o.key, o.size) for o in result] == [
            ("jobs/1/a.txt", 3),
            ("jobs/1/sub/b.txt", 5),
        ]
        argv = run_mock.call_args.args[0]
        assert argv == [
            "rclone",
            "lsjson",
            "--recursive",
            "--files-only",
            "--no-modtime",
            "--no-mimetype",
            "srw:my-bucket/jobs/1/",
        ]

    def test_list_filters_directories(self, store, run_mock):
        run_mock.return_value = _cp(
            stdout=(
                b'[{"Path":"d","IsDir":true,"Size":-1},'
                b'{"Path":"f.txt","IsDir":false,"Size":1}]'
            )
        )
        result = store.list("p/")
        assert [o.key for o in result] == ["p/f.txt"]

    def test_list_missing_prefix_returns_empty(self, store, run_mock):
        run_mock.return_value = _cp(returncode=1, stderr=b"directory not found")
        assert store.list("ghost/") == []

    def test_list_other_error_raises(self, store, run_mock):
        run_mock.return_value = _cp(returncode=1, stderr=b"AccessDenied")
        with pytest.raises(ObjectStoreError):
            store.list("p/")

    def test_list_sorted(self, store, run_mock):
        run_mock.return_value = _cp(
            stdout=(
                b'[{"Path":"z","Size":0,"IsDir":false},'
                b'{"Path":"a","Size":0,"IsDir":false}]'
            )
        )
        assert [o.key for o in store.list("")] == ["a", "z"]


class TestDelete:
    def test_delete_success_returns_true(self, store, run_mock):
        run_mock.return_value = _cp()
        assert store.delete("jobs/1/a.txt") is True
        argv = run_mock.call_args.args[0]
        assert argv == ["rclone", "deletefile", "srw:my-bucket/jobs/1/a.txt"]

    def test_delete_missing_returns_false(self, store, run_mock):
        run_mock.return_value = _cp(returncode=1, stderr=b"object not found")
        assert store.delete("ghost") is False

    def test_delete_other_error_raises(self, store, run_mock):
        run_mock.return_value = _cp(returncode=1, stderr=b"AccessDenied")
        with pytest.raises(ObjectStoreError):
            store.delete("k")


class TestCopy:
    def test_copy_uses_copyto(self, store, run_mock):
        run_mock.return_value = _cp()
        store.copy("a.txt", "b.txt")
        argv = run_mock.call_args.args[0]
        assert argv == [
            "rclone",
            "copyto",
            "srw:my-bucket/a.txt",
            "srw:my-bucket/b.txt",
        ]

    def test_copy_missing_source_raises_file_not_found(self, store, run_mock):
        run_mock.return_value = _cp(returncode=1, stderr=b"source object not found")
        with pytest.raises(FileNotFoundError):
            store.copy("ghost", "dst")


class TestRunErrors:
    def test_binary_missing_raises_object_store_error(self, store, run_mock):
        run_mock.side_effect = FileNotFoundError()
        with pytest.raises(ObjectStoreError, match="not found on PATH"):
            store.get("k")

    def test_timeout_raises_object_store_error(self, store, run_mock):
        run_mock.side_effect = subprocess.TimeoutExpired(cmd="rclone", timeout=1)
        with pytest.raises(ObjectStoreError, match="timed out"):
            store.get("k")


class TestConnect:
    def test_connect_ok_when_binary_present(self, store):
        with patch(
            "shared.runtime.core.backends.rclone.shutil.which",
            return_value="/usr/bin/rclone",
        ):
            store.connect()  # must not raise

    def test_connect_raises_when_binary_missing(self, store):
        with patch(
            "shared.runtime.core.backends.rclone.shutil.which", return_value=None
        ):
            with pytest.raises(ObjectStoreError, match="not found on PATH"):
                store.connect()


class TestObjectStoreFromSpec:
    def test_memory_type_returns_in_memory_store(self):
        s = object_store_from_spec({"type": "memory"})
        assert isinstance(s, InMemoryObjectStore)

    def test_nested_rclone_spec(self):
        s = object_store_from_spec(
            {
                "name": "workspace",
                "prefix": "jobs/1/",
                "rclone_spec": {
                    "type": "s3",
                    "config": {"access_key_id": "K"},
                    "root": "bucket-x",
                },
            }
        )
        assert isinstance(s, RcloneObjectStore)
        assert s._type == "s3"
        assert s._root == "bucket-x"
        assert s._env_overlay["RCLONE_CONFIG_SRW_ACCESS_KEY_ID"] == "K"

    def test_bare_spec(self):
        s = object_store_from_spec({"type": "webdav", "config": {"url": "http://x"}})
        assert isinstance(s, RcloneObjectStore)
        assert s._type == "webdav"

    def test_root_from_outer_bucket_field(self):
        s = object_store_from_spec(
            {"rclone_spec": {"type": "s3"}, "bucket": "outer-bucket"}
        )
        assert s._root == "outer-bucket"

    def test_missing_type_raises(self):
        with pytest.raises(ValueError, match="type"):
            object_store_from_spec({"config": {}})


class TestDirectoryVerbs:
    """``mkdir``/``rmdir``/``purge`` for a remote with real folders."""

    def test_mkdir_argv(self, store, run_mock):
        run_mock.return_value = _cp()
        store.mkdir("sessions/t/drafts/")
        assert run_mock.call_args.args[0] == [
            "rclone",
            "mkdir",
            "srw:my-bucket/sessions/t/drafts",
        ]

    def test_mkdir_failure_is_transport(self, store, run_mock):
        run_mock.return_value = _cp(returncode=1, stderr=b"403 Forbidden")
        with pytest.raises(ObjectStoreError, match="mkdir failed"):
            store.mkdir("d/")

    def test_rmdir_argv_and_missing_is_fine(self, store, run_mock):
        run_mock.return_value = _cp(returncode=1, stderr=b"directory not found")
        store.rmdir("d/")
        assert run_mock.call_args.args[0] == ["rclone", "rmdir", "srw:my-bucket/d"]
        run_mock.return_value = _cp(returncode=1, stderr=b"directory not empty")
        with pytest.raises(ObjectStoreError, match="rmdir failed"):
            store.rmdir("d/")

    def test_delete_tree_counts_then_purges(self, store, run_mock):
        run_mock.side_effect = [
            _cp(
                stdout=b'[{"Path":"a","Size":1,"IsDir":false},{"Path":"b/c","Size":2,"IsDir":false}]'
            ),
            _cp(),
        ]
        assert store.delete_tree("d/") == 2
        argv = [c.args[0] for c in run_mock.call_args_list]
        assert argv[0][:3] == ["rclone", "lsjson", "--recursive"]
        assert argv[1] == ["rclone", "purge", "srw:my-bucket/d"]


class TestCloudStoreFromSpec:
    def test_remote_name_is_safe_for_the_environment(self):
        from shared.runtime.core.backends.rclone import rclone_remote_name

        assert rclone_remote_name("cloud_outbox") == "cloud_outbox"
        assert rclone_remote_name("cloud_My Cloud!") == "cloud_my_cloud"
        assert rclone_remote_name("") == "cloud"
        assert rclone_remote_name("srw") == "cloud_srw"  # never the workspace alias

    def test_cloud_store_uses_its_own_alias_and_root(self):
        from shared.runtime.core.backends.rclone import cloud_object_store_from_spec

        store = cloud_object_store_from_spec(
            {
                "name": "outbox",
                "rclone_spec": {
                    "type": "webdav",
                    "config": {
                        "url": "https://c/dav",
                        "vendor": "nextcloud",
                        "user": "u",
                        "pass": "p",
                    },
                    "root": "sessions/t",
                },
            },
            remote_name="cloud_outbox",
        )
        assert isinstance(store, RcloneObjectStore)
        assert store._env_overlay == {
            "RCLONE_CONFIG_CLOUD_OUTBOX_TYPE": "webdav",
            "RCLONE_CONFIG_CLOUD_OUTBOX_URL": "https://c/dav",
            "RCLONE_CONFIG_CLOUD_OUTBOX_VENDOR": "nextcloud",
            "RCLONE_CONFIG_CLOUD_OUTBOX_USER": "u",
            "RCLONE_CONFIG_CLOUD_OUTBOX_PASS": "p",
        }
        assert store._remote_path("") == "cloud_outbox:sessions/t/"
        assert isinstance(
            cloud_object_store_from_spec(
                {"name": "x", "rclone_spec": {"type": "memory"}}, remote_name="cloud_x"
            ),
            InMemoryObjectStore,
        )
        with pytest.raises(ValueError, match="no rclone remote type"):
            cloud_object_store_from_spec({"name": "x"}, remote_name="cloud_x")


class TestOpTally:
    """A store is shared by a session and its children, whose tools run on
    several threads at once: the tally must not lose counts."""

    def test_concurrent_ops_are_all_counted(self, store, run_mock):
        import threading

        run_mock.return_value = _cp(stdout=b"[]")
        barrier = threading.Barrier(8)

        def worker():
            barrier.wait()
            for _ in range(200):
                store.list("jobs/1/")

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert store.op_stats["lsjson"][0] == 1600
        assert store.drain_op_stats().startswith("1600 ops ")
        assert store.drain_op_stats() == "none"


@pytest.mark.parametrize("operation", ["list", "list_dir", "delete_tree"])
def test_strict_listing_never_turns_a_missing_remote_into_empty(operation):
    store = RcloneObjectStore(
        remote_type="s3", root="bucket", strict_missing_errors=True
    )
    with patch.object(
        store, "_run", return_value=_cp(returncode=1, stderr=b"bucket not found")
    ):
        with pytest.raises(ObjectStoreError):
            getattr(store, operation)("jobs/1/")


@pytest.mark.parametrize("operation", ["list", "list_dir"])
@pytest.mark.parametrize("code", [3, 4])
def test_strict_listing_accepts_missing_path_codes(operation, code):
    store = RcloneObjectStore(
        remote_type="s3", root="bucket", strict_missing_errors=True
    )
    with patch.object(
        store, "_run", return_value=_cp(returncode=code, stderr=b"directory not found")
    ):
        assert getattr(store, operation)("jobs/1/") == []
