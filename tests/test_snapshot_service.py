"""Tests for the C2/C3 verifiable-capture + no-clobber primitives on
``SnapshotService``:

- ``verify_snapshot`` — the fail-safe gate a later task (C4) calls before the
  irreversible ``delete_workspace_pvc``. Anything unverifiable (no manifest,
  missing object, size mismatch, deep-verify with no stored checksum, hash
  mismatch) must return ``(False, reason)``; only an all-good result returns
  ``(True, "ok")``. A buggy ``True`` here would let a caller destroy the only
  remaining copy of unrecoverable data, so every negative branch is exercised
  explicitly rather than inferred from the happy path.
- ``_streaming_sha256_from_s3`` — the O(1)-memory re-hash helper backing the
  deep check. Never buffers the whole (possibly multi-GB) object.
- The post-upload size check in ``upload_snapshot`` — a truncated/partial
  multipart upload must never advertise ``"available"``.
- §C3 no-clobber: ``upload_snapshot``'s canonical write now stages, verifies,
  then promotes (never overwriting canonical in place), keeping the last
  ``SNAPSHOT_KEEP_GENERATIONS`` generations under ``history/``. These tests
  use a dict-backed fake S3 (``FakeS3``) rather than a bare ``MagicMock`` so
  assertions can check the *actual bucket contents* after a bad upload, not
  just what was called.

See knowledge-base/knowledge/features/workspace_durability_tiering.md §C2/§C3.
"""

import asyncio
import base64
import hashlib
import json
import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import ANY, AsyncMock, MagicMock, call, patch

import pytest
from botocore.exceptions import (
    ClientError,
    ConnectionClosedError,
    ConnectTimeoutError,
    EndpointConnectionError,
    HTTPClientError,
    IncompleteReadError,
    NoCredentialsError,
    ProxyConnectionError,
    ReadTimeoutError,
    ResponseStreamingError,
    SSLError,
)

from orchestrator.services.container_idle_release import ContainerIdleReleaseService
from orchestrator.services.managed_repository_process_retirement import (
    strip_checkout_tokens_command,
)
from orchestrator.services.snapshot_retention import snapshot_retention_start
from orchestrator.services.snapshot_service import (
    CHECKOUT_TOKEN_STRIP_FAILED_STATUS,
    POD_CAPTURE_DIRS,
    SnapshotService,
    SnapshotStoreUnreachable,
    _snapshot_tar_pipeline,
    snapshot_store_unreachable,
)

# A payload bigger than one 1 MB read-chunk, so a correct streaming
# implementation is forced to call .read() more than once — a single
# `body.read()` (whole object) would silently "work" on a small fixture and
# only blow up in production on a multi-GB archive.
_BIG_BYTES = b"x" * (1024 * 1024) + b"tail-bytes-not-a-full-chunk"
_BIG_SHA = hashlib.sha256(_BIG_BYTES).hexdigest()

GOOD_MANIFEST = {
    "checksum_sha256": _BIG_SHA,
    "size_compressed_bytes": len(_BIG_BYTES),
}


def _not_found(op_name: str = "HeadObject") -> ClientError:
    return ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, op_name)


class _FakeS3Body:
    """Stand-in for boto3's ``StreamingBody``.

    ``read(n)`` is mandatory (no default) — a regression to an unbounded
    ``body.read()`` call (no size arg) raises ``TypeError`` here, failing
    loudly instead of silently "working" against a tiny test fixture. Each
    call returns at most ``n`` bytes and the stream naturally empties over
    successive calls, exactly like the real S3 object body contract that
    ``_streaming_sha256_from_s3``'s chunked-read loop depends on.
    """

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._pos = 0
        self.calls: list[int] = []

    def read(self, n: int) -> bytes:
        self.calls.append(n)
        chunk = self._data[self._pos : self._pos + n]
        self._pos += len(chunk)
        return chunk


class FakeS3:
    """Minimal in-memory S3 double, dict-backed so a test can assert on the
    actual key set a staging -> verify -> promote -> prune sequence leaves
    behind. A ``MagicMock`` only proves *what was called*; it can't prove
    *what the bucket looks like afterwards* — exactly the gap the C3
    no-clobber guarantee needs closed (a bad upload must leave canonical
    bytes untouched, not just "call head_object once").

    Covers the calls ``upload_snapshot``'s stage/verify/promote/prune path
    and the read-side methods (``download_snapshot``, ``get_manifest``,
    ``get_storage_stats``) make: ``upload_file``, ``put_object``, ``copy``,
    ``head_object``, ``get_object``, ``download_file``, ``delete_object``,
    ``delete_objects`` and the ``list_objects_v2`` paginator. Not a general
    boto3 substitute — just enough surface for this file's snapshot flows. The
    plain ``copy_object`` is missing on purpose: S3 refuses it above 5 GiB.
    """

    def __init__(self) -> None:
        self.store: dict[str, bytes] = {}
        #: ``LastModified``. A write sets it; a key a test puts into ``store``
        #: itself has none until the test gives it one.
        self.modified: dict[str, datetime] = {}
        #: The prefixes that were listed.
        self.listed: list[str] = []

    # -- writes ---------------------------------------------------------

    def _write(self, key: str, data: bytes) -> None:
        self.store[key] = data
        self.modified[key] = datetime.now(timezone.utc)

    def upload_file(self, Filename: str, Bucket: str, Key: str) -> None:
        with open(Filename, "rb") as f:
            self._write(Key, f.read())

    def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs) -> None:
        self._write(Key, bytes(Body))

    def copy(self, CopySource: dict, Bucket: str, Key: str, **kwargs) -> None:
        """Stand-in for boto3's managed, multipart-capable ``copy()``.

        Real S3 PUT/COPY is atomic at the destination key: a copy that
        raises never leaves a partial object behind, it just leaves
        whatever was already there. Raising *before* touching ``store``
        (rather than after) mirrors that — it's what lets a test simulate
        "the copy itself blew up" and still assert canonical survived.
        """
        src_key = CopySource["Key"]
        if src_key not in self.store:
            raise _not_found("CopyObject")
        self._write(Key, self.store[src_key])

    def copy_object(self, Bucket: str, CopySource: dict, Key: str, **kwargs) -> None:
        """The plain, single-part copy, as AWS S3 and Ceph answer it for an
        archive above 5 GiB. Snapshots can be larger, so nothing may use it.
        """
        raise ClientError(
            {"Error": {"Code": "EntityTooLarge", "Message": "over 5 GiB"}},
            "CopyObject",
        )

    def delete_object(self, Bucket: str, Key: str) -> None:
        self.store.pop(Key, None)
        self.modified.pop(Key, None)

    def delete_objects(self, Bucket: str, Delete: dict) -> dict:
        for obj in Delete["Objects"]:
            self.delete_object(Bucket, obj["Key"])
        return {}

    # -- reads ------------------------------------------------------------

    def head_object(self, Bucket: str, Key: str) -> dict:
        if Key not in self.store:
            raise _not_found("HeadObject")
        return {"ContentLength": len(self.store[Key])}

    def get_object(self, Bucket: str, Key: str) -> dict:
        if Key not in self.store:
            raise _not_found("GetObject")
        return {
            "Body": _FakeS3Body(self.store[Key]),
            "ContentLength": len(self.store[Key]),
        }

    def download_file(self, Bucket: str, Key: str, Filename: str) -> None:
        if Key not in self.store:
            raise _not_found("HeadObject")
        with open(Filename, "wb") as f:
            f.write(self.store[Key])

    def get_paginator(self, operation_name: str) -> "_FakeListObjectsPaginator":
        assert operation_name == "list_objects_v2"
        return _FakeListObjectsPaginator(self)


class _FakeListObjectsPaginator:
    """Stand-in for boto3's ``list_objects_v2`` paginator: a single page,
    sorted keys, mirroring only the ``Contents[].Key``/``Size`` shape the
    service code reads.
    """

    def __init__(self, fake_s3: FakeS3) -> None:
        self._fake_s3 = fake_s3

    def paginate(self, Bucket: str, Prefix: str = "") -> list:
        self._fake_s3.listed.append(Prefix)
        contents = [
            {
                "Key": key,
                "Size": len(data),
                **(
                    {"LastModified": self._fake_s3.modified[key]}
                    if key in self._fake_s3.modified
                    else {}
                ),
            }
            for key, data in sorted(self._fake_s3.store.items())
            if key.startswith(Prefix)
        ]
        return [{"Contents": contents}]


@pytest.fixture
def fake_s3() -> FakeS3:
    return FakeS3()


@pytest.fixture
def fake_svc(fake_s3) -> SnapshotService:
    """A ``SnapshotService`` wired to the dict-backed ``FakeS3`` double —
    used by the §C3 staging/promote/prune tests below, which need to
    assert on real post-upload bucket state rather than mock call args.
    """
    s = SnapshotService()
    s._available = True
    s._bucket = "test-bucket"
    s._s3 = fake_s3
    s._set_snapshot_context = AsyncMock()
    return s


def _write_tar(tmp_path, name: str, data: bytes) -> str:
    p = tmp_path / name
    p.write_bytes(data)
    return str(p)


def _history_generations(fake_s3: FakeS3, prefix: str) -> set:
    """Distinct ``<ts>`` generation ids currently under ``{prefix}/history/``."""
    history_prefix = f"{prefix}/history/"
    return {
        key[len(history_prefix) :].split("/", 1)[0]
        for key in fake_s3.store
        if key.startswith(history_prefix)
    }


def _staging_keys(fake_s3: FakeS3, prefix: str) -> list:
    return [k for k in fake_s3.store if f"{prefix}/env.tar.zst.staging-" in k]


@pytest.fixture
def svc() -> SnapshotService:
    s = SnapshotService()
    s._available = True
    s._bucket = "test-bucket"
    s._s3 = MagicMock()
    return s


@pytest.fixture(autouse=True)
def _clean_verify_deep_env(monkeypatch):
    """Every test either passes ``deep=`` explicitly or opts into the env
    default deliberately — never let an ambient ``SNAPSHOT_VERIFY_DEEP``
    leak in from the outer environment.
    """
    monkeypatch.delenv("SNAPSHOT_VERIFY_DEEP", raising=False)


@pytest.mark.asyncio
async def test_upload_revalidates_authority_before_canonical_publication(
    fake_svc, fake_s3, tmp_path
):
    archive = _write_tar(tmp_path, "authority.tar.zst", b"captured-bytes")
    authority = AsyncMock(side_effect=[True, False])

    uploaded = await fake_svc.upload_snapshot(
        job_id="job-authority",
        tar_path=archive,
        manifest={"version": 1, "size_compressed_bytes": len(b"captured-bytes")},
        publication_authority=authority,
    )

    assert uploaded is False
    assert authority.await_count == 2
    assert not _staging_keys(fake_s3, "jobs/job-authority")
    assert "jobs/job-authority/env.tar.zst" not in fake_s3.store
    assert not _history_generations(fake_s3, "jobs/job-authority")
    fake_svc._set_snapshot_context.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_upload_that_lost_its_authority_records_no_failure(
    fake_svc, fake_s3, tmp_path
):
    archive = _write_tar(tmp_path, "lost.tar.zst", b"captured-bytes")
    # True at the start; False when the failure write asks.
    authority = AsyncMock(side_effect=[True, False])
    fake_s3.upload_file = MagicMock(side_effect=OSError("staging upload broke"))

    uploaded = await fake_svc.upload_snapshot(
        job_id="job-lost-authority",
        tar_path=archive,
        manifest={"version": 1, "size_compressed_bytes": len(b"captured-bytes")},
        publication_authority=authority,
    )

    assert uploaded is False
    fake_s3.upload_file.assert_called_once()
    failure_writes = [
        call
        for call in fake_svc._set_snapshot_context.await_args_list
        if call.args[1].get("status") == "capture_failed"
    ]
    assert failure_writes == []
    assert authority.await_count == 2
    assert "jobs/job-lost-authority/env.tar.zst" not in fake_s3.store


@pytest.mark.asyncio
async def test_an_upload_size_mismatch_that_lost_its_authority_records_no_failure(
    fake_svc, fake_s3, tmp_path, caplog
):
    archive = _write_tar(tmp_path, "mismatch.tar.zst", b"captured-bytes")
    # True at the start; False when the mismatch's failure write asks.
    authority = AsyncMock(side_effect=[True, False])

    with caplog.at_level(logging.INFO, logger="orchestrator.services.snapshot_service"):
        uploaded = await fake_svc.upload_snapshot(
            job_id="job-mismatch",
            tar_path=archive,
            manifest={"version": 1, "size_compressed_bytes": 999},
            publication_authority=authority,
        )

    assert uploaded is False
    assert any(
        "Snapshot upload size mismatch for job job-mismatch" in r.getMessage()
        for r in caplog.records
    )
    fake_svc._set_snapshot_context.assert_not_awaited()
    assert authority.await_count == 2
    # The staging object was written and is deleted again; canonical and
    # history are untouched.
    assert not _staging_keys(fake_s3, "jobs/job-mismatch")
    assert "jobs/job-mismatch/env.tar.zst" not in fake_s3.store
    assert not _history_generations(fake_s3, "jobs/job-mismatch")


# =============================================================================
# _streaming_sha256_from_s3
# =============================================================================


class TestStreamingSha256FromS3:
    def test_returns_correct_hash_for_known_blob(self, svc):
        body = _FakeS3Body(_BIG_BYTES)
        svc._s3.get_object = MagicMock(return_value={"Body": body})

        got = svc._streaming_sha256_from_s3("jobs/j1/env.tar.zst")

        assert got == _BIG_SHA
        svc._s3.get_object.assert_called_once_with(
            Bucket="test-bucket", Key="jobs/j1/env.tar.zst"
        )

    def test_reads_body_in_bounded_chunks_not_all_at_once(self, svc):
        """O(1)-memory guard: repeated bounded reads, never a single
        unbounded read() of the whole object.
        """
        body = _FakeS3Body(_BIG_BYTES)
        svc._s3.get_object = MagicMock(return_value={"Body": body})

        svc._streaming_sha256_from_s3("jobs/j1/env.tar.zst")

        assert len(body.calls) >= 2, "expected multiple chunked reads"
        assert all(n == 1024 * 1024 for n in body.calls), (
            f"each read() must request a bounded 1 MB chunk, got {body.calls}"
        )


# =============================================================================
# verify_snapshot — fail-safe truth table
# =============================================================================


class TestVerifySnapshot:
    @pytest.mark.asyncio
    async def test_s3_unavailable_is_unverifiable(self, svc):
        svc._available = False
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))

        result = await svc.verify_snapshot("job-1")

        assert result == (False, "s3 unavailable")
        svc.get_manifest.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_manifest_is_unverifiable(self, svc):
        svc.get_manifest = AsyncMock(return_value=None)

        result = await svc.verify_snapshot("job-1")

        assert result == (False, "no manifest")

    @pytest.mark.asyncio
    async def test_get_manifest_raising_is_unverifiable_not_raised(self, svc):
        """``get_manifest`` wraps ``ClientError`` internally, but a
        non-ClientError (e.g. a corrupt-JSON decode error, or a transient
        connection failure) could still escape it. The gate must still
        return a verdict rather than propagate — a caller authorizing a
        PVC delete on this result must never have to handle a raise itself.
        """
        svc.get_manifest = AsyncMock(side_effect=ValueError("bad manifest json"))

        ok, reason = await svc.verify_snapshot("job-1")

        assert ok is False
        assert "verify error" in reason

    @pytest.mark.asyncio
    async def test_missing_object_is_unverifiable(self, svc):
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(side_effect=_not_found())

        result = await svc.verify_snapshot("job-1")

        assert result == (False, "object missing")

    @pytest.mark.asyncio
    async def test_head_object_connection_reset_is_unverifiable_not_raised(self, svc):
        """The HEAD's ``except ClientError`` only covers service-error
        responses (NoSuchKey/404/5xx) — a bubbled ``ConnectionResetError``
        is a plain ``Exception``, not a ``ClientError``, so it must be
        caught by a second, wider handler or it escapes the gate,
        contradicting ``verify_snapshot``'s "never raises" contract.
        """
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(
            side_effect=ConnectionResetError("connection reset by peer")
        )

        ok, reason = await svc.verify_snapshot("job-1")

        assert ok is False
        assert "verify error" in reason

    @pytest.mark.asyncio
    async def test_head_object_botocore_endpoint_error_is_unverifiable_not_raised(
        self, svc
    ):
        """Same guard, the specific family named in the review:
        ``botocore.exceptions.BotoCoreError`` (here, ``EndpointConnectionError``
        standing in for a connect/read timeout or DNS failure) is not a
        ``ClientError`` either — it must fail closed, not raise.
        """
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(
            side_effect=EndpointConnectionError(endpoint_url="https://s3.example.test")
        )

        ok, reason = await svc.verify_snapshot("job-1")

        assert ok is False
        assert "verify error" in reason

    @pytest.mark.asyncio
    async def test_size_mismatch_is_unverifiable(self, svc):
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        # Deliberately no "ETag" key at all: if the implementation ever
        # touched head["ETag"] for integrity (the multipart caveat this gate
        # must never regress on), this dict raises KeyError instead of
        # silently supplying a plausible-looking value.
        svc._s3.head_object = MagicMock(return_value={"ContentLength": 123})

        ok, reason = await svc.verify_snapshot("job-1")

        assert ok is False
        assert "size mismatch" in reason
        assert "123" in reason
        assert str(len(_BIG_BYTES)) in reason
        # Size check fails closed before any hash is attempted.
        svc._s3.get_object.assert_not_called()

    @pytest.mark.asyncio
    async def test_deep_with_no_stored_checksum_is_unverifiable(self, svc):
        """Legacy manifest (pre-checksum) — deep verify must fail closed,
        never treat "nothing to compare" as "verified".
        """
        legacy_manifest = {"size_compressed_bytes": len(_BIG_BYTES)}
        svc.get_manifest = AsyncMock(return_value=legacy_manifest)
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})

        ok, reason = await svc.verify_snapshot("job-1", deep=True)

        assert ok is False
        assert "no checksum in manifest" in reason
        svc._s3.get_object.assert_not_called()

    @pytest.mark.asyncio
    async def test_deep_hash_mismatch_is_unverifiable(self, svc):
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._s3.get_object = MagicMock(
            return_value={"Body": _FakeS3Body(b"corrupted-different-bytes")}
        )

        result = await svc.verify_snapshot("job-1", deep=True)

        assert result == (False, "sha256 mismatch")

    @pytest.mark.asyncio
    async def test_deep_verify_streaming_hash_client_error_is_unverifiable_not_raised(
        self, svc
    ):
        """TOCTOU guard: the object can vanish between the HEAD and the GET
        (e.g. a concurrent GC purge). The deep re-hash must fail closed —
        return ``(False, reason)`` — rather than let the ClientError escape
        the gate. A later task authorizes deleting a PVC on this verdict;
        an unhandled raise here would defer that safety decision to an
        unwritten caller.
        """
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._streaming_sha256_from_s3 = MagicMock(side_effect=_not_found("GetObject"))

        ok, reason = await svc.verify_snapshot("job-1", deep=True)

        assert ok is False
        assert "verify error" in reason

    @pytest.mark.asyncio
    async def test_deep_verify_streaming_hash_generic_exception_is_unverifiable_not_raised(
        self, svc
    ):
        """Same guard, non-ClientError case: any transient S3 5xx/timeout/
        connection-reset during the deep re-hash must also fail closed
        instead of raising out of the gate.
        """
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._streaming_sha256_from_s3 = MagicMock(
            side_effect=ConnectionResetError("connection reset by peer")
        )

        ok, reason = await svc.verify_snapshot("job-1", deep=True)

        assert ok is False
        assert "verify error" in reason

    @pytest.mark.asyncio
    async def test_all_good_deep_true_is_ok(self, svc):
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._s3.get_object = MagicMock(return_value={"Body": _FakeS3Body(_BIG_BYTES)})

        result = await svc.verify_snapshot("job-1", deep=True)

        assert result == (True, "ok")
        svc.get_manifest.assert_awaited_once_with("job-1", entity_type="jobs")
        svc._s3.head_object.assert_called_once_with(
            Bucket="test-bucket", Key="jobs/job-1/env.tar.zst"
        )

    @pytest.mark.asyncio
    async def test_deep_false_skips_hash_and_passes_on_size_alone(self, svc):
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._s3.get_object = MagicMock()  # must never be reached

        result = await svc.verify_snapshot("job-1", deep=False)

        assert result == (True, "ok")
        svc._s3.get_object.assert_not_called()

    @pytest.mark.asyncio
    async def test_missing_size_in_manifest_skips_size_check(self, svc):
        """``size_compressed_bytes`` absent => nothing to compare against,
        so the size check is a no-op (mirrors the "when present" guard in
        ``upload_snapshot``'s own post-upload check) and deep verify
        proceeds straight to the hash.
        """
        manifest = {"checksum_sha256": _BIG_SHA}  # no size_compressed_bytes
        svc.get_manifest = AsyncMock(return_value=manifest)
        # Deliberately mismatched — must never be consulted since want_size
        # is falsy.
        svc._s3.head_object = MagicMock(return_value={"ContentLength": 999999})
        svc._s3.get_object = MagicMock(return_value={"Body": _FakeS3Body(_BIG_BYTES)})

        result = await svc.verify_snapshot("job-1", deep=True)

        assert result == (True, "ok")

    @pytest.mark.asyncio
    async def test_default_deep_reads_env_true(self, svc, monkeypatch):
        monkeypatch.setenv("SNAPSHOT_VERIFY_DEEP", "true")
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._s3.get_object = MagicMock(return_value={"Body": _FakeS3Body(_BIG_BYTES)})

        result = await svc.verify_snapshot("job-1")  # deep omitted

        assert result == (True, "ok")
        svc._s3.get_object.assert_called_once()

    @pytest.mark.asyncio
    async def test_default_deep_reads_env_false_skips_hash(self, svc, monkeypatch):
        monkeypatch.setenv("SNAPSHOT_VERIFY_DEEP", "false")
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._s3.get_object = MagicMock()  # must never be reached

        result = await svc.verify_snapshot("job-1")  # deep omitted

        assert result == (True, "ok")
        svc._s3.get_object.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("value", ["1", "yes", "on", "YES", "On"])
    async def test_env_var_accepts_common_truthy_tokens(self, svc, monkeypatch, value):
        """An operator setting ``SNAPSHOT_VERIFY_DEEP=1`` (or ``yes``/``on``,
        any case) intends "enable" — treating it as falsy would silently
        disable deep verification and weaken a data-safety gate.
        """
        monkeypatch.setenv("SNAPSHOT_VERIFY_DEEP", value)
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._s3.get_object = MagicMock(return_value={"Body": _FakeS3Body(_BIG_BYTES)})

        result = await svc.verify_snapshot("job-1")  # deep omitted

        assert result == (True, "ok")
        svc._s3.get_object.assert_called_once()

    @pytest.mark.asyncio
    async def test_entity_type_threads_changes_object_key(self, svc):
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._s3.get_object = MagicMock(return_value={"Body": _FakeS3Body(_BIG_BYTES)})

        result = await svc.verify_snapshot("thread-1", entity_type="threads", deep=True)

        assert result == (True, "ok")
        svc.get_manifest.assert_awaited_once_with("thread-1", entity_type="threads")
        svc._s3.head_object.assert_called_once_with(
            Bucket="test-bucket", Key="threads/thread-1/env.tar.zst"
        )

    # -- tied to the checksum the caller is about to record -------------------

    @pytest.mark.asyncio
    async def test_expected_checksum_that_matches_changes_nothing(self, svc):
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._s3.get_object = MagicMock(return_value={"Body": _FakeS3Body(_BIG_BYTES)})

        result = await svc.verify_snapshot(
            "job-1", deep=True, expected_checksum_sha256=_BIG_SHA
        )

        assert result == (True, "ok")
        svc._s3.get_object.assert_called_once()

    @pytest.mark.asyncio
    async def test_expected_checksum_that_differs_is_refused_before_any_download(
        self, svc
    ):
        svc.get_manifest = AsyncMock(return_value=dict(GOOD_MANIFEST))
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._s3.get_object = MagicMock(return_value={"Body": _FakeS3Body(_BIG_BYTES)})
        svc._streaming_sha256_from_s3 = MagicMock(return_value=_BIG_SHA)

        ok, reason = await svc.verify_snapshot(
            "job-1", deep=True, expected_checksum_sha256="d" * 64
        )

        assert ok is False
        assert "checksum mismatch" in reason
        svc._s3.head_object.assert_not_called()
        svc._s3.get_object.assert_not_called()
        svc._streaming_sha256_from_s3.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("deep", [True, False])
    async def test_expected_checksum_without_one_in_the_manifest_is_refused(
        self, svc, deep
    ):
        legacy_manifest = {"size_compressed_bytes": len(_BIG_BYTES)}
        svc.get_manifest = AsyncMock(return_value=legacy_manifest)
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_BIG_BYTES)})
        svc._s3.get_object = MagicMock(return_value={"Body": _FakeS3Body(_BIG_BYTES)})

        ok, reason = await svc.verify_snapshot(
            "job-1", deep=deep, expected_checksum_sha256=_BIG_SHA
        )

        assert ok is False
        assert "checksum mismatch" in reason
        svc._s3.head_object.assert_not_called()
        svc._s3.get_object.assert_not_called()

    @pytest.mark.asyncio
    async def test_without_an_expected_checksum_any_manifest_checksum_passes(self, svc):
        # The manifest names another archive's checksum than some caller may
        # hold; without the keyword only the archive and its manifest count.
        other_bytes = b"another-archive"
        manifest = {
            "checksum_sha256": hashlib.sha256(other_bytes).hexdigest(),
            "size_compressed_bytes": len(other_bytes),
        }
        svc.get_manifest = AsyncMock(return_value=manifest)
        svc._s3.head_object = MagicMock(
            return_value={"ContentLength": len(other_bytes)}
        )
        svc._s3.get_object = MagicMock(return_value={"Body": _FakeS3Body(other_bytes)})

        result = await svc.verify_snapshot("job-1", deep=True)

        assert result == (True, "ok")
        svc._s3.get_object.assert_called_once()


# =============================================================================
# upload_snapshot — post-upload size check
# =============================================================================

_TAR_BYTES = b"fake-archive-bytes-for-testing-only"


class TestUploadSnapshotPostUploadSizeCheck:
    @pytest.fixture
    def tar_path(self, tmp_path) -> str:
        p = tmp_path / "env.tar.zst"
        p.write_bytes(_TAR_BYTES)
        return str(p)

    @pytest.fixture
    def svc(self) -> SnapshotService:
        s = SnapshotService()
        s._available = True
        s._bucket = "test-bucket"
        s._s3 = MagicMock()
        # §C3 adds a history-prune pass after every successful promote.
        # A bare, unconfigured MagicMock's paginator isn't iterable, so
        # give it an explicit empty page — these tests are about the
        # size-check gate, not pruning, and should exercise pruning as a
        # clean no-op rather than an incidentally-swallowed TypeError.
        s._s3.get_paginator.return_value.paginate.return_value = []
        s._set_snapshot_context = AsyncMock()
        return s

    @staticmethod
    def _statuses(mock_set_snapshot_context) -> list:
        return [
            call.args[1].get("status")
            for call in mock_set_snapshot_context.call_args_list
        ]

    @pytest.mark.asyncio
    async def test_size_mismatch_fails_closed_before_available(self, svc, tar_path):
        svc._s3.head_object = MagicMock(return_value={"ContentLength": 5})
        manifest = {"size_compressed_bytes": 999}  # != 5

        ok = await svc.upload_snapshot("job-1", tar_path, manifest)

        assert ok is False
        statuses = self._statuses(svc._set_snapshot_context)
        assert "capture_failed" in statuses
        assert "available" not in statuses
        # §C3: the HEAD-check now runs against the STAGING key, not
        # canonical directly, so a bad upload never touches canonical —
        # see TestUploadSnapshotNoClobber for the actual
        # canonical-survives-a-bad-upload proof against a real fake store.
        svc._s3.head_object.assert_called_once()
        called = svc._s3.head_object.call_args
        assert called.kwargs["Bucket"] == "test-bucket"
        assert called.kwargs["Key"].startswith("jobs/job-1/env.tar.zst.staging-")

    @pytest.mark.asyncio
    async def test_matching_size_proceeds_to_available(self, svc, tar_path):
        svc._s3.head_object = MagicMock(return_value={"ContentLength": len(_TAR_BYTES)})
        manifest = {"size_compressed_bytes": len(_TAR_BYTES)}

        ok = await svc.upload_snapshot("job-1", tar_path, manifest)

        assert ok is True
        statuses = self._statuses(svc._set_snapshot_context)
        assert "available" in statuses
        assert "capture_failed" not in statuses

    @pytest.mark.asyncio
    async def test_missing_size_in_manifest_skips_head_check(self, svc, tar_path):
        """No ``size_compressed_bytes`` in the manifest => nothing to
        compare against, so the post-upload check is a no-op and upload
        still succeeds (unchanged happy path for callers that don't set
        it).
        """
        svc._s3.head_object = MagicMock()
        manifest: dict = {}

        ok = await svc.upload_snapshot("job-1", tar_path, manifest)

        assert ok is True
        svc._s3.head_object.assert_not_called()


# =============================================================================
# upload_snapshot — §C3 no-clobber staging -> verify -> promote -> prune
# =============================================================================


class TestUploadSnapshotNoClobber:
    """The load-bearing C3 guarantee: a bad/truncated capture must never
    overwrite the last good canonical archive in place.
    """

    @pytest.mark.asyncio
    async def test_size_mismatch_leaves_good_canonical_untouched(
        self, fake_svc, fake_s3, tmp_path
    ):
        prefix = "jobs/job-1"
        fake_s3.store[f"{prefix}/env.tar.zst"] = b"GOOD"
        fake_s3.store[f"{prefix}/manifest.json"] = b'{"stale": "manifest"}'

        # Real bytes land in staging, but the manifest claims a size that
        # doesn't match them — simulating a truncated multipart upload
        # that the staging HEAD-check must catch before canonical is ever
        # touched.
        tar_path = _write_tar(tmp_path, "env.tar.zst", b"truncated-bytes")
        manifest = {"size_compressed_bytes": 999999}

        ok = await fake_svc.upload_snapshot("job-1", tar_path, manifest)

        assert ok is False
        # The core property: canonical is EXACTLY what it was before.
        assert fake_s3.store[f"{prefix}/env.tar.zst"] == b"GOOD"
        assert fake_s3.store[f"{prefix}/manifest.json"] == b'{"stale": "manifest"}'
        # No leftover staging object and no history generation created.
        assert _staging_keys(fake_s3, prefix) == []
        assert _history_generations(fake_s3, prefix) == set()

        statuses = [
            call.args[1].get("status")
            for call in fake_svc._set_snapshot_context.call_args_list
        ]
        assert statuses == ["capture_failed"]

    @pytest.mark.asyncio
    async def test_exception_during_history_copy_leaves_canonical_untouched(
        self, fake_svc, fake_s3, tmp_path
    ):
        """Defense in depth beyond the verify gate, and a direct regression
        guard for the history-first/canonical-last promote ordering: an
        unexpected failure raised while writing the ``history/<ts>/``
        generation (the FIRST promote step) must leave canonical
        completely untouched.

        The raise is keyed on the destination key containing ``/history/``
        — not "raise on the first call" — so this test can actually tell
        the two orderings apart. In the correct (history-first) order, the
        history copy happens first and canonical is never reached. If
        promote ever regressed to writing canonical before history,
        canonical would already hold the NEW bytes by the time this
        exception fires, and the byte-identical assertion below would
        catch that half-promoted state.
        """
        prefix = "jobs/job-1"
        fake_s3.store[f"{prefix}/env.tar.zst"] = b"GOOD"

        tar_path = _write_tar(tmp_path, "env.tar.zst", _TAR_BYTES)
        manifest = {"size_compressed_bytes": len(_TAR_BYTES)}

        real_copy = fake_s3.copy

        def _raise_on_history_copy(CopySource, Bucket, Key, **kwargs):
            if "/history/" in Key:
                raise ConnectionResetError("connection reset by peer")
            return real_copy(CopySource, Bucket, Key, **kwargs)

        fake_s3.copy = _raise_on_history_copy

        ok = await fake_svc.upload_snapshot("job-1", tar_path, manifest)

        assert ok is False
        # The core regression guard: canonical is BYTE-IDENTICAL to the
        # previously-seeded good object — never touched by the new
        # (also-good) bytes either, because the history write must fail
        # before canonical is ever reached.
        assert fake_s3.store[f"{prefix}/env.tar.zst"] == b"GOOD"
        assert _staging_keys(fake_s3, prefix) == []
        assert _history_generations(fake_s3, prefix) == set()

        statuses = [
            call.args[1].get("status")
            for call in fake_svc._set_snapshot_context.call_args_list
        ]
        assert "capture_failed" in statuses


class TestUploadSnapshotPromote:
    """Good-path promote: canonical updated, exactly one new history
    generation written, staging cleaned up.
    """

    @pytest.mark.asyncio
    async def test_good_upload_promotes_canonical_and_writes_one_generation(
        self, fake_svc, fake_s3, tmp_path
    ):
        prefix = "jobs/job-1"
        tar_path = _write_tar(tmp_path, "env.tar.zst", _TAR_BYTES)
        manifest = {
            "size_compressed_bytes": len(_TAR_BYTES),
            "created_at": "2026-01-01T00:00:00+00:00",
            "source_type": "vm",
        }

        ok = await fake_svc.upload_snapshot("job-1", tar_path, manifest)

        assert ok is True
        assert fake_s3.store[f"{prefix}/env.tar.zst"] == _TAR_BYTES

        generations = _history_generations(fake_s3, prefix)
        assert len(generations) == 1
        (generation,) = generations
        assert fake_s3.store[f"{prefix}/history/{generation}/env.tar.zst"] == _TAR_BYTES
        assert f"{prefix}/history/{generation}/manifest.json" in fake_s3.store

        assert _staging_keys(fake_s3, prefix) == []

        statuses = [
            call.args[1].get("status")
            for call in fake_svc._set_snapshot_context.call_args_list
        ]
        assert statuses == ["available"]


class TestTerminalSnapshotGeneration:
    GENERATION = "12345678-1234-4678-9abc-123456789abc"
    RUNTIME = "87654321-4321-4678-9abc-abcdefabcdef"
    FINGERPRINT = "SHA256:" + ("A" * 43)

    @staticmethod
    def _manifest(payload: bytes) -> dict:
        digest = hashlib.sha256(payload).hexdigest()
        return {
            "version": 1,
            "job_id": "job-1",
            "source_type": "pod",
            "created_at": "2026-08-13T01:02:03+00:00",
            "strict_terminal": True,
            "terminal_generation": TestTerminalSnapshotGeneration.GENERATION,
            "runtime_incarnation": TestTerminalSnapshotGeneration.RUNTIME,
            "ssh_host_key_fingerprint": TestTerminalSnapshotGeneration.FINGERPRINT,
            "size_compressed_bytes": len(payload),
            "sha256_compressed": digest,
            "checksum_sha256": digest,
        }

    @pytest.mark.asyncio
    async def test_command_key_replay_keeps_one_history_generation(
        self, fake_svc, fake_s3, tmp_path
    ):
        prefix = "jobs/job-1"
        payload = b"quiescent-terminal-archive"
        tar_path = _write_tar(tmp_path, "terminal.tar.zst", payload)

        for _ in range(2):
            assert await fake_svc.upload_snapshot(
                "job-1",
                tar_path,
                self._manifest(payload),
                terminal_generation=self.GENERATION,
            )

        assert _history_generations(fake_s3, prefix) == {
            f"completion-{self.GENERATION}"
        }

    @pytest.mark.asyncio
    async def test_complete_generation_repairs_canonical_before_success(
        self, fake_svc, fake_s3
    ):
        prefix = "jobs/job-1"
        history = f"{prefix}/history/completion-{self.GENERATION}"
        payload = b"strict-terminal"
        manifest = self._manifest(payload)
        fake_s3.store[f"{history}/env.tar.zst"] = payload
        fake_s3.store[f"{history}/manifest.json"] = json.dumps(manifest).encode()
        fake_s3.store[f"{prefix}/env.tar.zst"] = b"stale"
        fake_s3.store[f"{prefix}/manifest.json"] = b'{"stale":true}'
        fake_svc._streaming_sha256_from_s3 = MagicMock(
            return_value=hashlib.sha256(payload).hexdigest()
        )

        ok, state = await fake_svc.reconcile_terminal_snapshot_generation(
            "job-1",
            terminal_generation=self.GENERATION,
            expected_runtime_incarnation=self.RUNTIME,
            expected_host_key_fingerprint=self.FINGERPRINT,
        )

        assert (ok, state) == (True, "complete")
        assert fake_s3.store[f"{prefix}/env.tar.zst"] == payload
        assert json.loads(fake_s3.store[f"{prefix}/manifest.json"]) == manifest

    @pytest.mark.asyncio
    async def test_a_generation_beside_the_current_snapshot_is_not_promoted(
        self, fake_svc, fake_s3
    ):
        prefix = "jobs/job-1"
        history = f"{prefix}/history/completion-{self.GENERATION}"
        payload = b"of-the-container"
        current = {
            f"{prefix}/env.tar.zst": b"of-the-vm",
            f"{prefix}/manifest.json": b'{"of": "the vm"}',
        }
        fake_s3.store.update(current)
        fake_s3.store[f"{history}/env.tar.zst"] = payload
        fake_s3.store[f"{history}/manifest.json"] = json.dumps(
            self._manifest(payload)
        ).encode()
        fake_svc._streaming_sha256_from_s3 = MagicMock(
            return_value=hashlib.sha256(payload).hexdigest()
        )

        ok, state = await fake_svc.reconcile_terminal_snapshot_generation(
            "job-1",
            terminal_generation=self.GENERATION,
            expected_runtime_incarnation=self.RUNTIME,
            expected_host_key_fingerprint=self.FINGERPRINT,
            history_only=True,
        )

        assert (ok, state) == (True, "complete")
        assert {key: fake_s3.store[key] for key in current} == current

    @pytest.mark.asyncio
    async def test_a_generation_is_found_without_its_archive_being_read(
        self, fake_svc, fake_s3
    ):
        """What a person waits for may not depend on how large the archive is."""
        history = f"jobs/job-1/history/completion-{self.GENERATION}"
        payload = b"strict-terminal"
        manifest = json.dumps(self._manifest(payload)).encode()
        stored = {
            f"{history}/env.tar.zst": payload,
            f"{history}/manifest.json": manifest,
        }
        fake_s3.store.update(stored)
        fake_svc._streaming_sha256_from_s3 = MagicMock()

        async def find(**other):
            return await fake_svc.find_terminal_snapshot_generation(
                "job-1",
                **{
                    "terminal_generation": self.GENERATION,
                    "expected_runtime_incarnation": self.RUNTIME,
                    "expected_host_key_fingerprint": self.FINGERPRINT,
                    **other,
                },
            )

        assert await find() == (manifest, "complete")
        assert fake_s3.store == stored
        fake_svc._streaming_sha256_from_s3.assert_not_called()
        fake_svc._set_snapshot_context.assert_not_awaited()

        assert await find(terminal_generation=self.RUNTIME) == (None, "missing")
        another = await find(expected_runtime_incarnation="another")
        fake_s3.store[f"{history}/env.tar.zst"] = payload[:-1]
        for found, answer in (another, await find()):
            assert found is None and answer.startswith("partial")

    @pytest.mark.asyncio
    async def test_one_object_generation_is_partial_and_never_promoted(
        self, fake_svc, fake_s3
    ):
        prefix = "jobs/job-1"
        history = f"{prefix}/history/completion-{self.GENERATION}"
        fake_s3.store[f"{history}/env.tar.zst"] = b"orphaned-but-atomic"

        ok, state = await fake_svc.reconcile_terminal_snapshot_generation(
            "job-1",
            terminal_generation=self.GENERATION,
            expected_runtime_incarnation=self.RUNTIME,
            expected_host_key_fingerprint=self.FINGERPRINT,
        )

        assert (ok, state) == (False, "partial")
        assert f"{prefix}/env.tar.zst" not in fake_s3.store

    @pytest.mark.asyncio
    async def test_probe_permission_error_is_not_misclassified_as_missing(
        self, fake_svc, fake_s3
    ):
        fake_s3.head_object = MagicMock(
            side_effect=ClientError(
                {"Error": {"Code": "AccessDenied", "Message": "denied"}},
                "HeadObject",
            )
        )

        ok, state = await fake_svc.reconcile_terminal_snapshot_generation(
            "job-1",
            terminal_generation=self.GENERATION,
            expected_runtime_incarnation=self.RUNTIME,
            expected_host_key_fingerprint=self.FINGERPRINT,
        )

        assert ok is False
        assert state.startswith("probe error:")


class TestUploadSnapshotHistoryPruning:
    """SNAPSHOT_KEEP_GENERATIONS bounds how many old generations survive."""

    @pytest.mark.asyncio
    async def test_keeps_only_newest_n_generations(
        self, fake_svc, fake_s3, tmp_path, monkeypatch
    ):
        monkeypatch.setenv("SNAPSHOT_KEEP_GENERATIONS", "2")
        prefix = "jobs/job-1"

        for day in ("01", "02", "03"):
            data = f"payload-{day}".encode()
            tar_path = _write_tar(tmp_path, f"env-{day}.tar.zst", data)
            manifest = {
                "size_compressed_bytes": len(data),
                "created_at": f"2026-01-{day}T00:00:00+00:00",
            }
            ok = await fake_svc.upload_snapshot("job-1", tar_path, manifest)
            assert ok is True

        generations = _history_generations(fake_s3, prefix)
        assert len(generations) == 2
        assert not any(g.startswith("2026-01-01T") for g in generations)
        assert any(g.startswith("2026-01-02T") for g in generations)
        assert any(g.startswith("2026-01-03T") for g in generations)

        # Canonical always reflects the LAST successful promote.
        assert fake_s3.store[f"{prefix}/env.tar.zst"] == b"payload-03"
        assert _staging_keys(fake_s3, prefix) == []

    @pytest.mark.asyncio
    async def test_the_current_snapshot_alone_leaves_the_history_as_it_is(
        self, fake_svc, fake_s3, tmp_path, monkeypatch
    ):
        """What it replaces keeps its own generation, whatever the setting."""
        monkeypatch.setenv("SNAPSHOT_KEEP_GENERATIONS", "1")
        prefix = "jobs/job-1"

        for day in (1, 2, 3):
            data = f"payload-{day}".encode()
            assert await fake_svc.upload_snapshot(
                "job-1",
                _write_tar(tmp_path, f"env-{day}.tar.zst", data),
                {
                    "size_compressed_bytes": len(data),
                    "created_at": f"2026-01-0{day}T00:00:00+00:00",
                },
                keep_generation=day == 1,
            )

        [first] = _history_generations(fake_s3, prefix)
        assert first.startswith("2026-01-01T")
        assert fake_s3.store[f"{prefix}/env.tar.zst"] == b"payload-3"
        assert _staging_keys(fake_s3, prefix) == []

    @pytest.mark.asyncio
    async def test_later_saves_do_not_push_out_the_one_of_the_container(
        self, fake_svc, fake_s3, tmp_path, monkeypatch
    ):
        """There is no other copy of its files, and those of the VM do not have them."""
        monkeypatch.setenv("SNAPSHOT_KEEP_GENERATIONS", "2")
        prefix = "jobs/job-1"

        for day in range(1, 6):
            data = f"payload-{day}".encode()
            assert await fake_svc.upload_snapshot(
                "job-1",
                _write_tar(tmp_path, f"env-{day}.tar.zst", data),
                {
                    "size_compressed_bytes": len(data),
                    "created_at": f"2026-01-0{day}T00:00:00+00:00",
                },
                history_only=day == 1,
            )

        (of_the_container, *others) = sorted(
            _history_generations(fake_s3, prefix), reverse=True
        )
        assert of_the_container.startswith("container-2026-01-01T")
        assert (
            fake_s3.store[f"{prefix}/history/{of_the_container}/env.tar.zst"]
            == b"payload-1"
        )
        assert [name[:10] for name in others] == ["2026-01-05", "2026-01-04"]

    @pytest.mark.asyncio
    async def test_the_copy_of_a_volume_stays_until_the_job_is_deleted(
        self, fake_svc, fake_s3, tmp_path, monkeypatch
    ):
        """It was all there is of the files. Later archives replace the Job's own."""
        monkeypatch.setenv("SNAPSHOT_KEEP_GENERATIONS", "1")

        async def end(name):
            data = f"files of {name}".encode()
            manifest = {
                "size_compressed_bytes": len(data),
                "created_at": "2026-01-01T00:00:00+00:00",
            }
            assert await fake_svc.upload_snapshot(
                "job-1", _write_tar(tmp_path, f"{name}.tar.zst", data), manifest
            )
            return manifest["checksum_sha256"]

        for volume in ("a", "b"):
            checksum = await end(volume)
            assert await fake_svc.keep_archive_of_volume(
                "job-1", volume, checksum_sha256=checksum
            )
        for later in range(4):
            await end(f"{later}")

        history = "jobs/job-1/history"
        assert _history_generations(fake_s3, "jobs/job-1") >= {"volume-a", "volume-b"}
        assert len(_history_generations(fake_s3, "jobs/job-1")) == 3
        for volume in ("a", "b"):
            stored = fake_s3.store[f"{history}/volume-{volume}/env.tar.zst"]
            assert stored == f"files of {volume}".encode()

        assert await fake_svc.delete_snapshot("job-1")
        assert fake_s3.store == {}

    @pytest.mark.asyncio
    async def test_the_copy_of_a_volume_is_made_once(
        self, fake_svc, fake_s3, tmp_path, monkeypatch
    ):
        """The caller asks again until the volume is gone, and it can be large."""
        copies = []
        copy = fake_s3.copy

        def counted(source, bucket, key, **how):
            copies.append(key)
            copy(source, bucket, key, **how)

        async def keep(data):
            manifest = {"size_compressed_bytes": len(data)}
            assert await fake_svc.upload_snapshot(
                "job-1", _write_tar(tmp_path, "env.tar.zst", data), manifest
            )
            monkeypatch.setattr(fake_s3, "copy", counted)
            for _ in range(3):
                assert await fake_svc.keep_archive_of_volume(
                    "job-1", "a", checksum_sha256=manifest["checksum_sha256"]
                )
            monkeypatch.setattr(fake_s3, "copy", copy)

        kept = "jobs/job-1/history/volume-a/env.tar.zst"
        await keep(b"files")
        assert copies == [kept] and fake_s3.store[kept] == b"files"
        # Saved again, because somebody wrote to it after the first save.
        await keep(b"files and one more")
        assert copies == [kept] * 2 and fake_s3.store[kept] == b"files and one more"
        # Half of it was lost since.
        fake_s3.store[kept] = b"files"
        await keep(b"files and one more")
        assert copies == [kept] * 3 and fake_s3.store[kept] == b"files and one more"

    @pytest.mark.asyncio
    async def test_saves_of_the_container_do_not_pile_up(
        self, fake_svc, fake_s3, tmp_path, monkeypatch
    ):
        """They are counted on their own, whichever kind is saved last."""
        monkeypatch.setenv("SNAPSHOT_KEEP_GENERATIONS", "2")

        for day in range(1, 9):
            assert await fake_svc.upload_snapshot(
                "job-1",
                _write_tar(tmp_path, f"env-{day}.tar.zst", b"payload"),
                {
                    "size_compressed_bytes": 7,
                    "created_at": f"2026-01-0{day}T00:00:00+00:00",
                },
                history_only=day % 2 == 0,
            )

        kept = {
            name.removeprefix("container-")[:10]: name.startswith("container-")
            for name in _history_generations(fake_s3, "jobs/job-1")
        }
        assert kept == {
            "2026-01-08": True,
            "2026-01-07": False,
            "2026-01-06": True,
            "2026-01-05": False,
        }


class TestUploadSnapshotBackwardCompat:
    """Restore reads (download_snapshot / get_manifest) are untouched:
    they still resolve the canonical keys after a §C3 promote.
    """

    @pytest.mark.asyncio
    async def test_download_snapshot_and_get_manifest_read_canonical_after_upload(
        self, fake_svc, fake_s3, tmp_path
    ):
        tar_path = _write_tar(tmp_path, "env.tar.zst", _TAR_BYTES)
        manifest = {
            "size_compressed_bytes": len(_TAR_BYTES),
            "created_at": "2026-01-01T00:00:00+00:00",
            "source_type": "vm",
        }

        ok = await fake_svc.upload_snapshot("job-1", tar_path, manifest)
        assert ok is True

        dest = tmp_path / "restored.tar.zst"
        downloaded = await fake_svc.download_snapshot("job-1", str(dest))
        assert downloaded is True
        assert dest.read_bytes() == _TAR_BYTES

        got_manifest = await fake_svc.get_manifest("job-1")
        assert got_manifest is not None
        assert got_manifest["size_compressed_bytes"] == len(_TAR_BYTES)
        assert got_manifest["source_type"] == "vm"
        assert "checksum_sha256" in got_manifest


class _SlowBody:
    """What a store sends slowly: no single read of it times out."""

    PARTS = 200

    def __init__(self):
        self.reads = 0
        self.closed = False

    def read(self, _size):
        time.sleep(0.01)
        self.reads += 1
        return b"x" if self.reads < self.PARTS else b""

    def close(self):
        self.closed = True


class TestDownloadOutOfTime:
    @pytest.mark.asyncio
    async def test_a_download_that_nobody_waits_for_does_not_go_on_to_its_end(
        self, fake_svc, fake_s3, tmp_path
    ):
        """The restore that ran out of time keeps its place until the download is over,
        and at most two Jobs have one."""
        body, copy = _SlowBody(), tmp_path / "archive"
        fake_s3.get_object = lambda **_: {"Body": body}

        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await fake_svc.download_blob_file("key", str(copy), max_bytes=1 << 20)

        assert body.closed and not copy.exists()
        assert body.reads < body.PARTS

    @pytest.mark.asyncio
    async def test_a_second_cancel_changes_nothing(self, fake_svc, fake_s3, tmp_path):
        """It arrives while the cancelled download comes to its end. Nothing may go on
        writing after the caller has gone."""
        body, copy = _SlowBody(), tmp_path / "archive"
        fake_s3.get_object = lambda **_: {"Body": body}
        read = asyncio.Event()
        loop, answer = asyncio.get_running_loop(), threading.Event()

        def one_read(_size):
            loop.call_soon_threadsafe(read.set)
            answer.wait(5)
            return b"x"

        body.read = one_read
        download = asyncio.create_task(
            fake_svc.download_blob_file("key", str(copy), max_bytes=1 << 20)
        )
        await asyncio.wait_for(read.wait(), 5)
        for _ in range(2):
            download.cancel()
            await asyncio.sleep(0.01)
        assert not download.done() and not body.closed

        answer.set()
        with pytest.raises(asyncio.CancelledError):
            await download

        assert body.closed and not copy.exists()


class TestGetStorageStatsHistoryExclusion:
    """``history/`` generations must not inflate the snapshot count, but
    their bytes still consume real storage and must still be counted.
    """

    @pytest.mark.asyncio
    async def test_total_snapshots_excludes_history_but_bytes_include_it(
        self, fake_svc, fake_s3, tmp_path
    ):
        prefix = "jobs/job-1"
        tar_path = _write_tar(tmp_path, "env.tar.zst", _TAR_BYTES)
        manifest = {
            "size_compressed_bytes": len(_TAR_BYTES),
            "created_at": "2026-01-01T00:00:00+00:00",
        }

        ok = await fake_svc.upload_snapshot("job-1", tar_path, manifest)
        assert ok is True

        stats = await fake_svc.get_storage_stats()

        assert stats["total_snapshots"] == 1
        # Canonical tar + canonical manifest + history's own copies of
        # both — history bytes must still count toward storage even
        # though they're excluded from the snapshot count.
        canonical_bytes = len(fake_s3.store[f"{prefix}/env.tar.zst"])
        assert stats["total_size_bytes"] >= canonical_bytes * 2


class TestStoreReprobe:
    """A fresh ``helm install --wait`` probes before the Garage bootstrap
    hook grants the key: the first HeadBucket is a 403. The service keeps its
    configuration and comes up on a later probe without another connect().
    See the vault issue snapshot_service_startup_probe_never_retried.
    """

    @staticmethod
    def _forbidden() -> ClientError:
        return ClientError(
            {"Error": {"Code": "403", "Message": "Forbidden"}}, "HeadBucket"
        )

    @pytest.fixture
    def store(self, monkeypatch):
        from orchestrator.services import snapshot_service as module

        client = MagicMock()
        built = []

        def build(*args, **kwargs):
            built.append(kwargs["endpoint_url"])
            return client

        monkeypatch.setattr(module, "BOTO3_AVAILABLE", True)
        monkeypatch.setattr(module, "boto3", MagicMock(client=build))
        monkeypatch.setattr(module, "BotoConfig", MagicMock())
        monkeypatch.setenv("S3_ENDPOINT", "http://garage:3900")
        monkeypatch.setenv("S3_BUCKET", "srw-snapshots")
        return client, built

    @pytest.mark.asyncio
    async def test_a_403_then_200_flips_availability_without_another_connect(
        self, store
    ):
        client, built = store
        client.head_bucket.side_effect = [self._forbidden(), None]
        svc = SnapshotService()

        await svc.connect(db=None)

        assert svc.is_available is False
        assert svc.needs_reprobe is True
        assert svc._s3 is None

        assert await svc.reprobe() is True
        assert svc.is_available is True
        assert svc.needs_reprobe is False
        assert svc._s3 is client
        assert svc._s3_check is client
        # The check client and the data client, on each of the two probes.
        assert built == ["http://garage:3900"] * 4

    @pytest.mark.asyncio
    async def test_a_store_that_accepts_and_never_answers_does_not_hold_up_the_start(
        self, monkeypatch
    ):
        """``connect()`` is awaited before the orchestrator answers its startup
        probe. The real clients and a real socket."""
        from orchestrator.services import snapshot_service as module

        answers = threading.Event()

        class Store(BaseHTTPRequestHandler):
            def do_HEAD(self):
                # Not for ever, so that a client that waits ends the test too.
                answers.wait(8)
                self.send_response(200)
                self.end_headers()

            def log_message(self, *_):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Store)
        server.daemon_threads, server.block_on_close = True, False
        threading.Thread(target=server.serve_forever, daemon=True).start()
        monkeypatch.setattr(module, "STORE_CHECK_CONNECT_TIMEOUT_S", 0.3)
        monkeypatch.setattr(module, "STORE_CHECK_READ_TIMEOUT_S", 0.3)
        monkeypatch.setenv("S3_ENDPOINT", f"http://127.0.0.1:{server.server_port}")
        monkeypatch.setenv("SNAPSHOT_S3_ACCESS_KEY_ID", "key-id")
        monkeypatch.setenv("SNAPSHOT_S3_SECRET_ACCESS_KEY", "key-secret")
        svc = SnapshotService()
        try:
            started = time.monotonic()
            await svc.connect(db=None)

            assert time.monotonic() - started < 6
            assert svc.is_available is False
            assert svc.needs_reprobe is True
            answers.set()
            assert await svc.reprobe() is True
            assert svc.is_available is True
        finally:
            answers.set()
            server.shutdown()
            server.server_close()

    @pytest.mark.asyncio
    async def test_a_bucket_that_takes_long_to_create_is_created_by_the_reprobe(
        self, store, monkeypatch
    ):
        """At the start nobody waits longer than the check client does; in the
        background the data client has a minute for it."""
        from orchestrator.services import snapshot_service as module

        no_bucket = ClientError({"Error": {"Code": "404"}}, "HeadBucket")
        check, data = MagicMock(), MagicMock()
        check.head_bucket.side_effect = no_bucket
        check.create_bucket.side_effect = TimeoutError("read timed out")
        monkeypatch.setattr(module, "BotoConfig", lambda **kwargs: kwargs)

        def build(*_, config, **__):
            return check if "read_timeout" in config else data

        monkeypatch.setattr(module, "boto3", MagicMock(client=build))
        svc = SnapshotService()

        await svc.connect(db=None)

        assert svc.is_available is False
        check.create_bucket.assert_called_once_with(Bucket="srw-snapshots")
        assert data.mock_calls == []

        assert await svc.reprobe() is True
        data.create_bucket.assert_called_once_with(Bucket="srw-snapshots")
        assert check.create_bucket.call_count == 1 and check.head_bucket.call_count == 2
        data.head_bucket.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_permanent_403_keeps_failing_with_a_rate_limited_warning(
        self, store, caplog
    ):
        client, _ = store
        client.head_bucket.side_effect = self._forbidden()
        svc = SnapshotService()
        await svc.connect(db=None)
        caplog.clear()
        caplog.set_level(logging.DEBUG, logger="orchestrator.services.snapshot_service")

        results = [await svc.reprobe() for _ in range(12)]

        assert results == [False] * 12
        assert svc.is_available is False
        assert svc._s3 is None
        assert svc._s3_check is None
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert [r.getMessage().split(" failed")[0] for r in warnings] == [
            "Snapshot service: S3 re-probe 1",
            "Snapshot service: S3 re-probe 11",
        ]

    @pytest.mark.asyncio
    async def test_the_check_client_has_short_timeouts(self, store, monkeypatch):
        from orchestrator.services import snapshot_service as module

        built = []

        def build(service_name, **kwargs):
            client = MagicMock(name=f"client-{len(built)}")
            built.append((service_name, kwargs, client))
            return client

        monkeypatch.setattr(module, "boto3", MagicMock(client=build))
        # Each client's configuration, as the client is given it.
        monkeypatch.setattr(module, "BotoConfig", lambda **kwargs: kwargs)
        monkeypatch.setenv("SNAPSHOT_S3_ACCESS_KEY_ID", "key-id")
        monkeypatch.setenv("SNAPSHOT_S3_SECRET_ACCESS_KEY", "key-secret")
        monkeypatch.setenv("S3_REGION", "eu-central-1")
        svc = SnapshotService()

        await svc.connect(db=None)

        assert svc.is_available is True
        (
            (check_service, check_kwargs, check_client),
            (data_service, data_kwargs, data_client),
        ) = built
        # The data client is as it was: three retries, botocore's own waits.
        assert data_kwargs.pop("config") == {
            "signature_version": "s3v4",
            "retries": {"max_attempts": 3, "mode": "standard"},
        }
        assert check_kwargs.pop("config") == {
            "signature_version": "s3v4",
            "connect_timeout": 5,
            "read_timeout": 10,
            "retries": {"total_max_attempts": 2, "mode": "standard"},
        }
        # The same store, key and region.
        assert data_service == check_service == "s3"
        assert (
            data_kwargs
            == check_kwargs
            == {
                "endpoint_url": "http://garage:3900",
                "aws_access_key_id": "key-id",
                "aws_secret_access_key": "key-secret",
                "region_name": "eu-central-1",
            }
        )
        assert svc._s3 is data_client
        assert svc._s3_check is check_client
        # The start waits for this question.
        check_client.head_bucket.assert_called_once_with(Bucket="srw-snapshots")
        data_client.head_bucket.assert_not_called()

    @pytest.mark.asyncio
    async def test_an_unconfigured_store_is_never_reprobed(self, monkeypatch):
        monkeypatch.delenv("S3_ENDPOINT", raising=False)
        svc = SnapshotService()

        await svc.connect(db=None)

        assert svc.needs_reprobe is False
        assert await svc.reprobe() is False


def _finished_job(*, days_ago, status="completed", snapshot=None):
    ended = datetime.now(timezone.utc) - timedelta(days=days_ago)
    return {
        "status": status,
        "completed_at": ended if status == "completed" else None,
        "updated_at": ended if status != "completed" else datetime.now(timezone.utc),
        "context": {"snapshot": {"status": "available", **(snapshot or {})}},
    }


class TestGcSoftDelete:
    """The retention clean-up must not expire the snapshot of a job that is
    not finished: that snapshot may be the only copy of its workspace. A
    finished job's snapshot expires 90 days after the job's end, however old
    the snapshot is."""

    _JOB_ID = "11111111-1111-1111-1111-111111111111"

    def _seed_old_snapshot(self, fake_svc, fake_s3, job) -> None:
        created = datetime.now(timezone.utc) - timedelta(days=200)
        prefix = f"jobs/{self._JOB_ID}/"
        fake_s3.store[prefix + "manifest.json"] = json.dumps(
            {"created_at": created.isoformat()}
        ).encode()
        fake_s3.store[prefix + "env.tar.zst"] = b"archive"
        fake_s3.modified.update(dict.fromkeys(fake_s3.store, created))
        fake_svc._db = MagicMock()
        fake_svc._db.get_job = AsyncMock(return_value=job)

        async def claim(entity_id, *, entity_type, cutoff, expired_at):
            """The row's word, as the database gives it."""
            start = snapshot_retention_start(await fake_svc._db.get_job(entity_id))
            return start is not None and start <= cutoff

        fake_svc._db.mark_snapshot_expired = claim
        fake_svc._db.unmark_snapshots_expired = AsyncMock()

    async def _run_gc(self, fake_svc) -> dict:
        stats = {"soft_deleted": 0, "purged": 0, "errors": 0}
        await fake_svc._gc_soft_delete(
            datetime.now(timezone.utc),
            {"ended_job_days": 90, "ended_session_days": 0},
            stats,
        )
        return stats

    @pytest.mark.asyncio
    async def test_gc_keeps_the_snapshot_of_an_unfinished_job(self, fake_svc, fake_s3):
        self._seed_old_snapshot(
            fake_svc,
            fake_s3,
            {"status": "pending_review", "context": {}},
        )
        before = set(fake_s3.store)

        stats = await self._run_gc(fake_svc)

        assert stats["soft_deleted"] == 0
        assert stats["errors"] == 0
        assert set(fake_s3.store) == before

    @pytest.mark.asyncio
    async def test_gc_expires_the_snapshot_of_a_finished_job(self, fake_svc, fake_s3):
        self._seed_old_snapshot(fake_svc, fake_s3, _finished_job(days_ago=91))

        stats = await self._run_gc(fake_svc)

        assert stats["soft_deleted"] == 1
        moved = {key.rsplit("/", 1)[1]: data for key, data in fake_s3.store.items()}
        assert set(moved) == {"manifest.json", "env.tar.zst"}
        assert moved["env.tar.zst"] == b"archive"
        pending = f"gc/pending_delete/{self._JOB_ID}/"
        assert all(key.startswith(pending) for key in fake_s3.store)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
    async def test_an_old_snapshot_is_kept_until_90_days_after_the_jobs_end(
        self, fake_svc, fake_s3, status
    ):
        """The job waited for 110 days on its snapshot and ended 89 days ago."""
        self._seed_old_snapshot(
            fake_svc, fake_s3, _finished_job(days_ago=89, status=status)
        )
        before = set(fake_s3.store)

        assert (await self._run_gc(fake_svc))["soft_deleted"] == 0
        assert set(fake_s3.store) == before

        fake_svc._db.get_job.return_value = _finished_job(days_ago=91, status=status)
        assert (await self._run_gc(fake_svc))["soft_deleted"] == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "job",
        [
            pytest.param(
                _finished_job(days_ago=300, snapshot={"pinned": True}), id="pinned"
            ),
            pytest.param({"status": "completed", "context": {}}, id="end-not-known"),
        ],
    )
    async def test_gc_keeps_what_it_may_not_or_cannot_date(
        self, fake_svc, fake_s3, job
    ):
        self._seed_old_snapshot(fake_svc, fake_s3, job)

        assert (await self._run_gc(fake_svc))["soft_deleted"] == 0

    @pytest.mark.asyncio
    async def test_gc_keeps_an_archive_it_could_not_copy(self, fake_svc, fake_s3):
        self._seed_old_snapshot(fake_svc, fake_s3, _finished_job(days_ago=91))
        before = dict(fake_s3.store)
        fake_s3.copy = MagicMock(
            side_effect=ClientError({"Error": {"Code": "503"}}, "UploadPartCopy")
        )

        stats = await self._run_gc(fake_svc)

        assert stats["soft_deleted"] == 0
        assert stats["errors"] == 1
        assert fake_s3.store == before

    @pytest.mark.asyncio
    async def test_gc_expires_a_snapshot_whose_job_row_is_gone(self, fake_svc, fake_s3):
        self._seed_old_snapshot(fake_svc, fake_s3, None)

        stats = await self._run_gc(fake_svc)

        assert stats["soft_deleted"] == 1


def _s3_down(op_name: str) -> ClientError:
    return ClientError({"Error": {"Code": "503", "Message": "Slow Down"}}, op_name)


class TestSnapshotRetention:
    """One clean-up pass follows the periods an admin set. It claims an archive
    in its owner's row first and moves it then; everything unclear is kept."""

    JOB = "11111111-1111-4111-8111-111111111111"
    SESSION = "22222222-2222-4222-8222-222222222222"
    # As the store lists them: the manifest is not the last one.
    OBJECTS = (
        "env.tar.zst",
        "history/2025-11-01-aa/env.tar.zst",
        "history/2025-11-01-aa/manifest.json",
        "history/container-2025-11-01-bb/env.tar.zst",
        "history/container-2025-11-01-bb/manifest.json",
        "manifest.json",
        "phases/phase_1/env.tar.zst",
        "phases/phase_1/manifest.json",
    )

    @pytest.fixture(autouse=True)
    def _pass(self, fake_svc, fake_s3, monkeypatch):
        """A store whose rows all exist and allow the claim, no setting saved."""
        monkeypatch.delenv("SNAPSHOT_RETENTION_DAYS", raising=False)
        self.svc, self.s3 = fake_svc, fake_s3
        self.db = fake_svc._db = MagicMock()
        self.db.get_system_setting = AsyncMock(return_value=None)
        self.db.get_job = AsyncMock(return_value={"status": "completed"})
        self.db.get_thread = AsyncMock(return_value={"status": "ended"})
        self.db.mark_snapshot_expired = AsyncMock(return_value=True)
        self.db.unmark_snapshots_expired = AsyncMock()

    def set_periods(self, **days) -> None:
        self.db.get_system_setting.return_value = {"value": days}

    def seed(
        self, prefix: str, *, days_old: int = 400, stored_days_ago=None, **manifest
    ) -> dict:
        now = datetime.now(timezone.utc)
        created = now - timedelta(days=days_old)
        manifest = {"created_at": created.isoformat(), **manifest}
        stored = {
            f"{prefix}/{name}": (
                json.dumps(manifest).encode() if name == "manifest.json" else b"bytes"
            )
            for name in self.OBJECTS
        }
        self.s3.store.update(stored)
        put_at = now - timedelta(
            days=days_old if stored_days_ago is None else stored_days_ago
        )
        self.s3.modified.update(dict.fromkeys(stored, put_at))
        return stored

    def under(self, prefix: str) -> dict:
        return {k: v for k, v in self.s3.store.items() if k.startswith(prefix)}

    @staticmethod
    def moved(stored: dict) -> dict:
        """What the store holds of an archive once it was removed: all of it, in
        a folder named after the archive's own time."""
        (manifest,) = (
            data
            for key, data in stored.items()
            if key.count("/") == 2 and key.endswith("/manifest.json")
        )
        made_at = datetime.fromisoformat(json.loads(manifest)["created_at"])
        folder = made_at.strftime("%Y%m%dT%H%M%S.%fZ")
        moved = {}
        for key, data in stored.items():
            kind, owner, name = key.split("/", 2)
            kind = "" if kind == "jobs" else f"{kind}/"
            moved[f"gc/pending_delete/{kind}{owner}/{folder}/{name}"] = data
        return moved

    @pytest.mark.asyncio
    async def test_sessions_are_kept_until_an_admin_sets_a_period(self):
        job = self.seed(f"jobs/{self.JOB}")
        session = self.seed(f"threads/{self.SESSION}")

        stats = await self.svc.run_gc()

        # Nobody set anything: Jobs follow the chart's 90 days as before.
        assert stats == {"soft_deleted": 1, "purged": 0, "errors": 0}
        assert self.s3.store == {**self.moved(job), **session}
        assert not [p for p in self.s3.listed if p.startswith("threads/")]
        self.db.get_system_setting.assert_awaited_once_with("snapshot_retention")

        self.set_periods(ended_session_days=30)
        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 1, "purged": 0, "errors": 0}
        assert self.s3.store == {**self.moved(job), **self.moved(session)}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("answer", ["no_answer", "null"])
    async def test_an_unreadable_setting_removes_nothing(self, caplog, answer):
        kept = {
            **self.seed(f"jobs/{self.JOB}"),
            **self.seed(f"threads/{self.SESSION}"),
        }
        set_aside = "gc/pending_delete/earlier/env.tar.zst"
        self.s3.store[set_aside] = b"bytes"
        self.s3.modified[set_aside] = datetime.now(timezone.utc) - timedelta(days=8)
        if answer == "no_answer":
            self.db.get_system_setting.side_effect = RuntimeError("db down")
        else:
            self.db.get_system_setting.return_value = {"value": None}

        with caplog.at_level(logging.WARNING):
            stats = await self.svc.run_gc()

        failed = answer == "no_answer"
        assert stats == {"soft_deleted": 0, "purged": 1, "errors": int(failed)}
        assert self.s3.store == kept
        (record,) = caplog.records
        assert record.levelname == ("ERROR" if failed else "WARNING")
        self.db.mark_snapshot_expired.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("row", "unreadable"),
        [
            (None, None),
            ({"value": {}}, None),
            ({"value": {"ended_job_days": 0, "ended_session_days": 30}}, None),
            ({"value": {"ended_session_days": "30"}}, "ended_session_days"),
            ({"value": [90, 30]}, "ended_job_days, ended_session_days"),
        ],
        ids=["no_row", "empty", "two_numbers", "one_damaged", "no_object"],
    )
    async def test_a_setting_that_cannot_be_read_is_named_once(
        self, caplog, row, unreadable
    ):
        self.db.get_system_setting.return_value = row

        with caplog.at_level(logging.WARNING):
            await self.svc.run_gc()

        assert [record.getMessage() for record in caplog.records] == (
            [
                f"Snapshot GC cannot read {unreadable} as it was saved: nothing is "
                "removed by it until it is saved again"
            ]
            if unreadable
            else []
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("copies", range(len(OBJECTS)))
    async def test_an_interrupted_move_is_finished_by_the_next_pass(
        self, monkeypatch, copies
    ):
        src = f"jobs/{self.JOB}"
        stored = self.seed(src)
        copy = self.s3.copy
        done = []

        def breaks_off(CopySource, Bucket, Key, **kwargs):
            if len(done) == copies:
                raise _s3_down("CopyObject")
            done.append(Key)
            copy(CopySource, Bucket, Key, **kwargs)

        monkeypatch.setattr(self.s3, "copy", breaks_off)
        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 1}
        # The archive and its manifest stay together to the end: the next pass
        # finds it by them, and the row may say again that it is there.
        assert {f"{src}/env.tar.zst", f"{src}/manifest.json"} <= set(self.s3.store)
        assert len(self.under(src)) == max(len(self.OBJECTS) - copies, 2)
        self.db.unmark_snapshots_expired.assert_awaited_once_with(
            [self.JOB], entity_type="jobs", expired_at=self.claimed_at()
        )

        monkeypatch.setattr(self.s3, "copy", copy)
        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 1, "purged": 0, "errors": 0}
        assert self.s3.store == self.moved(stored)
        self.db.unmark_snapshots_expired.assert_awaited_once()

    def claimed_at(self) -> datetime:
        return self.db.mark_snapshot_expired.await_args.kwargs["expired_at"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("why", ["listing", "claim", "cancelled", "claim_and_undo"])
    async def test_a_move_that_does_not_happen_gives_the_record_back(
        self, monkeypatch, why
    ):
        self.set_periods(ended_session_days=30)
        kept = self.seed(f"threads/{self.SESSION}")
        copied = []
        copy = self.s3.copy

        def copying(CopySource, Bucket, Key, **kwargs):
            copy(CopySource, Bucket, Key, **kwargs)
            copied.append(Key)
            if why == "cancelled":
                raise asyncio.CancelledError

        monkeypatch.setattr(self.s3, "copy", copying)
        if why == "listing":
            paginate = _FakeListObjectsPaginator.paginate

            def fails_for_one(paginator, Bucket, Prefix=""):
                if Prefix == f"threads/{self.SESSION}/":
                    raise _s3_down("ListObjectsV2")
                return paginate(paginator, Bucket, Prefix)

            monkeypatch.setattr(_FakeListObjectsPaginator, "paginate", fails_for_one)
        elif why != "cancelled":
            self.db.mark_snapshot_expired.side_effect = [True, RuntimeError("db down")]
            if why == "claim_and_undo":
                self.db.unmark_snapshots_expired.side_effect = RuntimeError("db down")

        if why == "cancelled":
            with pytest.raises(asyncio.CancelledError):
                await self.svc.run_gc()
        else:
            stats = await self.svc.run_gc()
            assert stats == {"soft_deleted": 0, "purged": 0, "errors": 1}

        assert self.under("threads/") == kept
        assert len(copied) == (0 if why == "listing" else 1)
        self.db.unmark_snapshots_expired.assert_awaited_once_with(
            [self.SESSION], entity_type="threads", expired_at=self.claimed_at()
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("answer", ["raises", "errors"])
    async def test_the_record_stays_once_the_archive_itself_may_be_gone(
        self, monkeypatch, answer
    ):
        """The last delete was sent and nobody knows what became of it."""
        self.seed(f"jobs/{self.JOB}")
        delete = self.s3.delete_objects

        def unclear(Bucket, Delete):
            if len(Delete["Objects"]) == 1:
                return delete(Bucket, Delete)
            if answer == "raises":
                raise _s3_down("DeleteObjects")
            return {"Errors": [{"Key": Delete["Objects"][0]["Key"]}]}

        monkeypatch.setattr(self.s3, "delete_objects", unclear)
        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 1}
        self.db.unmark_snapshots_expired.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("copies", range(len(OBJECTS)))
    async def test_a_replica_that_is_faster_is_no_error(
        self, monkeypatch, caplog, copies
    ):
        """Every replica cleans up. The slower one finds an object gone and
        leaves the rest, and the record, to the other."""
        stored = self.seed(f"jobs/{self.JOB}")
        copy = self.s3.copy
        done = []

        def overtaken(CopySource, Bucket, Key, **kwargs):
            if len(done) == copies:
                for key in self.under("jobs/"):
                    self.s3.delete_object(Bucket, key)
                self.s3.store.update(self.moved(stored))
            done.append(Key)
            copy(CopySource, Bucket, Key, **kwargs)

        monkeypatch.setattr(self.s3, "copy", overtaken)
        with caplog.at_level(logging.WARNING):
            stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 0}
        assert not caplog.records
        assert self.s3.store == self.moved(stored)
        self.db.unmark_snapshots_expired.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_an_archive_removed_earlier_keeps_its_own_days(self):
        """The same Job was resumed, ended again, and a short period is over: the
        older archive is not replaced, and does not get seven more days."""
        self.set_periods(ended_job_days=1)
        earlier = self.moved(self.seed(f"jobs/{self.JOB}", days_old=6))
        await self.svc.run_gc()
        assert self.s3.store == earlier
        removed_at = datetime.now(timezone.utc) - timedelta(days=4)
        self.s3.modified = dict.fromkeys(earlier, removed_at)
        later = self.moved(self.seed(f"jobs/{self.JOB}", days_old=2))

        await self.svc.run_gc()

        assert self.s3.store == {**earlier, **later}
        assert {self.s3.modified[key] for key in earlier} == {removed_at}

    def taken_back(self) -> list:
        return self.db.unmark_snapshots_expired.await_args_list

    @pytest.mark.asyncio
    async def test_a_refused_claim_moves_nothing(self):
        """A pass that died after its claim may have left the record wrong: the
        archive stays now, so that claim is taken back."""
        self.set_periods(ended_session_days=30)
        kept = {
            **self.seed(f"jobs/{self.JOB}"),
            **self.seed(f"threads/{self.SESSION}"),
        }
        self.db.mark_snapshot_expired.return_value = False

        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 0}
        assert self.s3.store == kept
        # Only an earlier claim: another replica may just have moved it.
        before = self.claimed_at()
        assert self.taken_back() == [
            call([self.JOB], entity_type="jobs", expired_before=before),
            call([self.SESSION], entity_type="threads", expired_before=before),
        ]

    @pytest.mark.asyncio
    async def test_a_claim_that_fails_moves_nothing(self):
        kept = self.seed(f"jobs/{self.JOB}")
        self.db.mark_snapshot_expired.side_effect = RuntimeError("db down")

        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 1}
        assert self.s3.store == kept

    @pytest.mark.asyncio
    async def test_the_claim_comes_before_the_first_copy(self, monkeypatch):
        self.set_periods(ended_job_days=60, ended_session_days=30)
        self.seed(f"jobs/{self.JOB}")
        self.seed(f"threads/{self.SESSION}")
        calls = []
        copy = self.s3.copy

        async def claim(entity_id, *, entity_type, cutoff, expired_at):
            calls.append((entity_type, entity_id, (expired_at - cutoff).days))
            return True

        def copying(CopySource, Bucket, Key, **kwargs):
            calls.append("copy")
            copy(CopySource, Bucket, Key, **kwargs)

        self.db.mark_snapshot_expired.side_effect = claim
        monkeypatch.setattr(self.s3, "copy", copying)

        await self.svc.run_gc()

        first_session_call = calls.index(("threads", self.SESSION, 30))
        assert calls[:2] == [("jobs", self.JOB, 60), "copy"]
        assert calls[first_session_call + 1] == "copy"
        assert ("jobs", self.JOB, 60) not in calls[first_session_call:]
        # The row is written by the claim alone.
        self.svc._set_snapshot_context.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("copies", [1, 2])
    async def test_work_that_goes_on_during_the_move_keeps_what_is_there(
        self, monkeypatch, copies
    ):
        """Resumed and saved again while a large archive is still moved: what is
        under the old names now is the new archive."""
        src = f"jobs/{self.JOB}"
        self.seed(src)
        copy = self.s3.copy
        done, resumed = [], {}

        def copying(CopySource, Bucket, Key, **kwargs):
            copy(CopySource, Bucket, Key, **kwargs)
            done.append(Key)
            if len(done) == copies:
                resumed.update(self.seed(src, days_old=0))
                self.db.mark_snapshot_expired.return_value = False

        monkeypatch.setattr(self.s3, "copy", copying)
        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 0}
        assert self.under(src) == resumed
        # Only over this pass's own claim: what the new work wrote stays.
        self.db.unmark_snapshots_expired.assert_awaited_once_with(
            [self.JOB], entity_type="jobs", expired_at=self.claimed_at()
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("where", ["setting", "chart"])
    async def test_zero_keeps_job_archives_for_ever(self, monkeypatch, where):
        if where == "setting":
            self.set_periods(ended_job_days=0)
        else:
            monkeypatch.setenv("SNAPSHOT_RETENTION_DAYS", "0")
        kept = self.seed(f"jobs/{self.JOB}")

        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 0}
        assert self.s3.store == kept
        self.db.mark_snapshot_expired.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("manifest", "errors"),
        [
            ({"days_old": 5}, 0),
            ({"stored_days_ago": 5}, 0),
            ({"created_at": None}, 0),
            ({"created_at": ""}, 0),
            ({"created_at": "2020-01-01T00:00:00"}, 1),
            ({"created_at": "long ago"}, 1),
        ],
        ids=["young", "stored_late", "null", "empty", "no_time_zone", "no_date"],
    )
    async def test_an_archive_without_a_clear_age_is_not_claimed(
        self, manifest, errors
    ):
        """Also a new archive of a Job whose last one was removed long ago."""
        self.set_periods(ended_job_days=30, ended_session_days=30)
        kept = {
            **self.seed(f"jobs/{self.JOB}", **manifest),
            **self.seed(f"threads/{self.SESSION}", **manifest),
        }

        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 2 * errors}
        assert self.s3.store == kept
        self.db.mark_snapshot_expired.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_only_the_archives_own_manifest_starts_a_removal(self):
        """An archive under ``history/`` that no End recorded is the only copy."""
        self.set_periods(ended_session_days=30)
        kept = self.seed(f"threads/{self.SESSION}")
        del kept[f"threads/{self.SESSION}/manifest.json"]
        del self.s3.store[f"threads/{self.SESSION}/manifest.json"]

        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 0}
        assert self.s3.store == kept
        self.db.get_thread.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_an_archive_the_store_gives_no_time_for_is_kept(self):
        kept = self.seed(f"jobs/{self.JOB}")
        self.s3.modified.clear()

        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 0}
        assert self.s3.store == kept
        self.db.mark_snapshot_expired.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_manifest_without_its_archive_is_no_archive(self):
        """What is under ``history/`` may then be all there is."""
        self.set_periods(ended_session_days=30)
        kept = {
            **self.seed(f"jobs/{self.JOB}"),
            **self.seed(f"threads/{self.SESSION}"),
        }
        for prefix in (f"jobs/{self.JOB}", f"threads/{self.SESSION}"):
            del kept[f"{prefix}/env.tar.zst"], self.s3.store[f"{prefix}/env.tar.zst"]

        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 0}
        assert self.s3.store == kept
        self.db.mark_snapshot_expired.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_archives_of_sessions_without_a_row_stay(self, caplog):
        """The bucket may be shared with another installation, or the database
        restored from an older backup."""
        self.set_periods(ended_session_days=30)
        others = "33333333-3333-4333-8333-333333333333"
        kept = {
            **self.seed(f"threads/{self.SESSION}"),
            **self.seed(f"threads/{others}"),
        }
        self.db.get_thread.return_value = None

        with caplog.at_level(logging.WARNING):
            stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 0}
        assert self.s3.store == kept
        self.db.mark_snapshot_expired.assert_not_awaited()
        (record,) = caplog.records
        assert record.getMessage() == (
            "Archives under threads/ that are older than the period but stay, "
            "because this database has no such Session: 2"
        )

    @pytest.mark.asyncio
    async def test_a_claim_nobody_finished_is_taken_back_when_the_archive_may_stay(
        self,
    ):
        """The orchestrator died between the claim and the move, and the admin set
        a longer period since. One statement for all archives of a kind."""
        self.set_periods(ended_job_days=30, ended_session_days=30)
        kept = {
            **self.seed(f"jobs/{self.JOB}", days_old=20),
            **self.seed(f"threads/{self.SESSION}", stored_days_ago=20),
        }

        stats = await self.svc.run_gc()

        assert stats == {"soft_deleted": 0, "purged": 0, "errors": 0}
        assert self.s3.store == kept
        assert self.taken_back() == [
            call([self.JOB], entity_type="jobs", expired_before=ANY),
            call([self.SESSION], entity_type="threads", expired_before=ANY),
        ]


class TestStoreUnreachable:
    """A caller that asks (``raise_unreachable=True``) learns that the store
    could not be reached: the S3 client's connection and time-out errors
    raise ``SnapshotStoreUnreachable``. A missing object is an answer
    (``None``). A refused read is not an answer: any other error of the read
    (access denied, a 5xx, missing credentials) reaches a caller that asks as
    it is (ruling W4-25). A caller that does not ask sees exactly what it saw
    before: ``None`` or ``False``."""

    _JOB_ID = "11111111-2222-4333-8444-555555555555"
    _ARCHIVE = b"an archive"

    @staticmethod
    def _answers(svc, *, client=None, **by_name):
        """``get_object`` of ``client`` (the data client unless one is named)
        answers each object name with bytes or raises."""

        reads = []

        def get_object(*, Bucket, Key):
            name = Key.rsplit("/", 1)[-1]
            reads.append(name)
            answer = by_name[name]
            if isinstance(answer, Exception):
                raise answer
            body = MagicMock()
            chunks = [answer, b""]
            body.read.side_effect = lambda _size: chunks.pop(0)
            return {"Body": body}

        (client if client is not None else svc._s3).get_object.side_effect = get_object
        return reads

    def _manifest(self) -> bytes:
        return json.dumps(
            {
                "checksum_sha256": hashlib.sha256(self._ARCHIVE).hexdigest(),
                "size_compressed_bytes": len(self._ARCHIVE),
            }
        ).encode()

    @pytest.mark.parametrize(
        ("error", "unreachable"),
        [
            (EndpointConnectionError(endpoint_url="http://garage:3900"), True),
            (ConnectTimeoutError(endpoint_url="http://garage:3900"), True),
            (ProxyConnectionError(proxy_url="http://proxy:3128"), True),
            (ReadTimeoutError(endpoint_url="http://garage:3900"), True),
            (ConnectionClosedError(endpoint_url="http://garage:3900"), True),
            (ResponseStreamingError(error="connection broken"), True),
            (IncompleteReadError(actual_bytes=10, expected_bytes=4096), True),
            (SSLError(endpoint_url="https://garage:3900", error="bad cert"), True),
            (ConnectionResetError("connection reset by peer"), True),
            (ConnectionRefusedError("connection refused"), True),
            (TimeoutError("timed out"), True),
            (SnapshotStoreUnreachable("down"), True),
            (HTTPClientError(error="Invalid URL 'http//garage'"), False),
            (ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject"), False),
            (ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject"), False),
            (ClientError({"Error": {"Code": "NoSuchBucket"}}, "GetObject"), False),
            (ClientError({"Error": {"Code": "503"}}, "GetObject"), False),
            (ValueError("S3 object exceeds download cap"), False),
            (OSError(28, "No space left on device"), False),
        ],
    )
    def test_which_errors_say_the_store_cannot_be_reached(self, error, unreachable):
        assert snapshot_store_unreachable(error) is unreachable

    @pytest.mark.asyncio
    async def test_a_manifest_the_store_does_not_answer(self, svc):
        reads = self._answers(
            svc,
            **{"manifest.json": EndpointConnectionError(endpoint_url="http://g")},
        )

        assert await svc.get_manifest(self._JOB_ID) is None
        with pytest.raises(SnapshotStoreUnreachable):
            await svc.get_manifest(self._JOB_ID, raise_unreachable=True)
        assert reads == ["manifest.json", "manifest.json"]

    @staticmethod
    def _refused(code: str) -> ClientError:
        return ClientError(
            {"Error": {"Code": code, "Message": "the store's own words"}},
            "GetObject",
        )

    def _store_check(self, svc, entity_type: str):
        """The idle release's store check, asking this real snapshot service."""
        release = ContainerIdleReleaseService(
            db=None, provisioner=None, snapshot_service=svc, suspension=None
        )
        return release._store_answers(self._JOB_ID, entity_type=entity_type)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("code", ["NoSuchKey", "404", "NotFound"])
    async def test_a_missing_manifest_is_an_answer(self, svc, code):
        self._answers(svc, **{"manifest.json": self._refused(code)})

        assert await svc.get_manifest(self._JOB_ID, raise_unreachable=True) is None
        assert await self._store_check(svc, "jobs")() is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [NoCredentialsError(), HTTPClientError(error="Invalid URL 'http//garage'")],
        ids=["no-credentials", "http-client-error"],
    )
    async def test_a_read_that_fails_without_a_store_error_is_not_an_answer(
        self, svc, error
    ):
        self._answers(svc, **{"manifest.json": error})

        # A caller that does not ask sees what it saw before.
        assert await svc.get_manifest(self._JOB_ID) is None
        with pytest.raises(type(error)):
            await svc.get_manifest(self._JOB_ID, raise_unreachable=True)
        assert await self._store_check(svc, "jobs")() is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize("code", ["AccessDenied", "NoSuchBucket", "503"])
    async def test_a_manifest_read_the_store_refuses_is_not_an_answer(
        self, svc, code, caplog
    ):
        # Ruling W4-25: a store that refuses the job's read cannot take its
        # capture either, so the job is not quiesced for it.
        self._answers(svc, **{"manifest.json": self._refused(code)})

        # A caller that does not ask sees what it saw before.
        assert await svc.get_manifest(self._JOB_ID) is None

        caplog.clear()
        caplog.set_level(logging.DEBUG)
        with pytest.raises(ClientError) as raised:
            await svc.get_manifest(self._JOB_ID, raise_unreachable=True)
        assert raised.value.response["Error"]["Code"] == code
        assert await self._store_check(svc, "jobs")() is False
        # A Session's check fails at the read too; its write probe is not asked.
        assert await self._store_check(svc, "threads")() is False
        svc._s3.put_object.assert_not_called()
        # The job's check names the error's type; nothing logs the store's text.
        assert f"Snapshot store did not answer for job {self._JOB_ID}: ClientError" in [
            r.getMessage() for r in caplog.records
        ]
        assert not [
            r for r in caplog.records if "the store's own words" in r.getMessage()
        ]

    @pytest.mark.asyncio
    async def test_a_jobs_store_check_asks_the_write_probe(self, svc, caplog):
        # The store answers the job's read and refuses its write: the job is
        # not quiesced for a capture that could not be uploaded.
        self._answers(svc, **{"manifest.json": self._refused("NoSuchKey")})
        svc._s3.put_object.side_effect = ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "the store's own words"}},
            "PutObject",
        )

        with caplog.at_level(logging.WARNING):
            assert await self._store_check(svc, "jobs")() is False

        svc._s3.put_object.assert_called_once()
        svc._s3.delete_object.assert_not_called()
        assert [r.getMessage() for r in caplog.records] == [
            f"Snapshot store did not answer for job {self._JOB_ID}: write refused"
        ]

    @pytest.mark.asyncio
    async def test_a_store_check_read_uses_the_check_client(self, svc):
        svc._s3_check = MagicMock()
        checked = self._answers(
            svc, client=svc._s3_check, **{"manifest.json": self._manifest()}
        )
        read = self._answers(svc, **{"manifest.json": self._manifest()})
        manifest = json.loads(self._manifest())

        assert (
            await svc.get_manifest(
                self._JOB_ID, raise_unreachable=True, store_check=True
            )
            == manifest
        )
        assert (checked, read) == (["manifest.json"], [])
        # Every other read keeps the data client.
        assert await svc.get_manifest(self._JOB_ID, raise_unreachable=True) == manifest
        assert (checked, read) == (["manifest.json"], ["manifest.json"])
        # The idle release's check reads on the check client for a job and a
        # Session, and the write probe of each writes on it too.
        assert await self._store_check(svc, "jobs")() is True
        assert await self._store_check(svc, "threads")() is True
        assert checked == ["manifest.json"] * 3
        assert read == ["manifest.json"]
        svc._s3.put_object.assert_not_called()
        svc._s3.delete_object.assert_not_called()
        assert svc._s3_check.put_object.call_count == 2
        assert svc._s3_check.delete_object.call_count == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [
            ConnectTimeoutError(endpoint_url="http://garage:3900"),
            ReadTimeoutError(endpoint_url="http://garage:3900"),
        ],
        ids=["connect_timeout", "read_timeout"],
    )
    async def test_a_store_check_read_that_times_out_is_unreachable_not_missing(
        self, svc, error
    ):
        svc._s3_check = MagicMock()
        self._answers(svc, client=svc._s3_check, **{"manifest.json": error})
        # The data client would say the manifest is missing; it is not asked.
        read = self._answers(svc, **{"manifest.json": self._refused("NoSuchKey")})

        with pytest.raises(SnapshotStoreUnreachable) as raised:
            await svc.get_manifest(
                self._JOB_ID, raise_unreachable=True, store_check=True
            )
        assert raised.value.__cause__ is error
        assert await self._store_check(svc, "jobs")() is False
        assert await self._store_check(svc, "threads")() is False
        assert read == []
        svc._s3_check.put_object.assert_not_called()

    @pytest.mark.asyncio
    async def test_store_check_without_raise_unreachable_is_refused(self, svc):
        # A store check that may not raise would read a time-out as a
        # missing object.
        svc._s3_check = MagicMock()

        with pytest.raises(ValueError, match="raise_unreachable"):
            await svc.get_manifest(self._JOB_ID, store_check=True)
        with pytest.raises(ValueError, match="raise_unreachable"):
            await svc.get_blob(f"jobs/{self._JOB_ID}/manifest.json", store_check=True)
        svc._s3.get_object.assert_not_called()
        svc._s3_check.get_object.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "archive", ["refused", "served"], ids=["archive-refused", "archive-served"]
    )
    async def test_a_restore_whose_manifest_read_is_refused_is_false(
        self, svc, tmp_path, archive
    ):
        # The job restore asks with ``raise_unreachable``: a refused manifest
        # read is not an answer, so the download is False and the archive is
        # not read, even when the store would serve it (ruling W4-27).
        reads = self._answers(
            svc,
            **{
                "manifest.json": self._refused("AccessDenied"),
                "env.tar.zst": (
                    self._refused("AccessDenied")
                    if archive == "refused"
                    else self._ARCHIVE
                ),
            },
        )
        dest = tmp_path / "restore.tar.zst"

        assert (
            await svc.download_snapshot(self._JOB_ID, str(dest), raise_unreachable=True)
            is False
        )
        assert not dest.exists()
        assert reads == ["manifest.json"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("refused", ["manifest.json", "env.tar.zst"])
    async def test_a_refused_read_is_raised_only_to_who_asks_for_it(
        self, svc, tmp_path, refused
    ):
        """The restore of a job counts it as a failed try. The IDE must not take it
        for a missing archive."""
        answers = {"manifest.json": self._manifest(), "env.tar.zst": self._ARCHIVE}
        self._answers(svc, **{**answers, refused: self._refused("AccessDenied")})
        dest = tmp_path / "restore.tar.zst"

        assert not await svc.download_snapshot(
            self._JOB_ID, str(dest), raise_unreachable=True
        )
        with pytest.raises(ClientError):
            await svc.download_snapshot(
                self._JOB_ID, str(dest), raise_unreachable=True, raise_refused=True
            )
        assert not dest.exists()

    @pytest.mark.asyncio
    async def test_an_archive_the_store_stops_answering(self, svc, tmp_path):
        reads = self._answers(
            svc,
            **{
                "manifest.json": self._manifest(),
                "env.tar.zst": ReadTimeoutError(endpoint_url="http://g"),
            },
        )
        dest = tmp_path / "restore.tar.zst"

        assert await svc.download_snapshot(self._JOB_ID, str(dest)) is False
        assert not dest.exists()
        with pytest.raises(SnapshotStoreUnreachable):
            await svc.download_snapshot(self._JOB_ID, str(dest), raise_unreachable=True)
        assert not dest.exists()
        assert reads == ["manifest.json", "env.tar.zst"] * 2

    @pytest.mark.asyncio
    async def test_a_missing_archive_is_false(self, svc, tmp_path):
        self._answers(
            svc,
            **{
                "manifest.json": self._manifest(),
                "env.tar.zst": ClientError(
                    {"Error": {"Code": "NoSuchKey"}}, "GetObject"
                ),
            },
        )
        dest = tmp_path / "restore.tar.zst"

        assert (
            await svc.download_snapshot(self._JOB_ID, str(dest), raise_unreachable=True)
            is False
        )
        assert not dest.exists()

    @pytest.mark.asyncio
    async def test_an_archive_the_store_serves(self, svc, tmp_path):
        self._answers(
            svc,
            **{"manifest.json": self._manifest(), "env.tar.zst": self._ARCHIVE},
        )
        dest = tmp_path / "restore.tar.zst"

        assert await svc.download_snapshot(
            self._JOB_ID, str(dest), raise_unreachable=True
        )
        assert dest.read_bytes() == self._ARCHIVE


# Every strict capture of a Pod strips the repository tokens from its clones'
# remotes before the archive is read; no other capture runs the strip.


def _child(*, stdout: list[bytes], returncode: int) -> MagicMock:
    process = MagicMock()
    process.stdout.read = AsyncMock(side_effect=[*stdout, b""])
    process.stderr.read = AsyncMock(side_effect=[b""])
    process.wait = AsyncMock(return_value=returncode)
    process.returncode = returncode
    return process


async def _remote_command_of_a_capture(**capture_kwargs) -> str:
    """The remote command one successful capture sends over SSH. The host-key
    scan, the SSH child, the archive check, the environment collection and
    the upload are faked."""

    key = b"workspace-host-key"
    fingerprint = "SHA256:" + base64.b64encode(hashlib.sha256(key).digest()).decode(
        "ascii"
    ).rstrip("=")
    scanned = f"10.0.0.5 ssh-ed25519 {base64.b64encode(key).decode('ascii')}\n"
    children = {
        "ssh-keyscan": _child(stdout=[scanned.encode()], returncode=0),
        "ssh": _child(stdout=[b"archive"], returncode=0),
        "bash": _child(stdout=[], returncode=0),
    }
    create = AsyncMock(side_effect=lambda *argv, **_kwargs: children[argv[0]])
    service = SnapshotService()
    service._available = True
    service._snapshot_is_available = AsyncMock(return_value=False)
    service._set_snapshot_context = AsyncMock()
    service.upload_snapshot = AsyncMock(return_value=True)
    with (
        patch.object(
            SnapshotService, "_collect_environment_info", AsyncMock(return_value={})
        ),
        patch(
            "orchestrator.services.snapshot_service.asyncio.create_subprocess_exec",
            new=create,
        ),
    ):
        captured = await service.capture_vm_snapshot(
            job_id="capture",
            ssh_host="10.0.0.5",
            ssh_port=30022,
            expected_host_key_fingerprint=fingerprint,
            **capture_kwargs,
        )
    assert captured is True
    (ssh_call,) = [call for call in create.await_args_list if call.args[0] == "ssh"]
    return ssh_call.args[-1]


@pytest.mark.asyncio
async def test_a_strict_pod_capture_strips_checkout_tokens_before_the_archive():
    command = await _remote_command_of_a_capture(
        source_type="pod", entity_type="threads", strict_terminal=True
    )

    strip = strip_checkout_tokens_command()
    archive = _snapshot_tar_pipeline(list(POD_CAPTURE_DIRS), strict_terminal=True)
    # The strip first; when it fails the shell exits before tar starts.
    assert command == f"{strip} || exit {CHECKOUT_TOKEN_STRIP_FAILED_STATUS}; {archive}"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "capture_kwargs",
    [
        pytest.param({"source_type": "pod", "strict_terminal": False}, id="pod"),
        pytest.param({"source_type": "vm", "strict_terminal": True}, id="strict-vm"),
    ],
)
async def test_a_non_strict_or_vm_capture_runs_no_strip(capture_kwargs):
    command = await _remote_command_of_a_capture(**capture_kwargs)

    assert strip_checkout_tokens_command() not in command
    # The remote command is the archive alone.
    assert command.startswith(("bash -c 'tar ", "bash -o pipefail -c 'tar "))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("entity_type", "name"), [("jobs", "job"), ("threads", "thread")]
)
async def test_a_failed_delete_names_what_the_snapshot_belongs_to(
    entity_type, name, caplog
):
    service = SnapshotService()
    service._available = True
    service._s3 = MagicMock()
    service._s3.get_paginator.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied"}}, "ListObjectsV2"
    )

    assert await service.delete_snapshot("an-id", entity_type=entity_type) is False

    (record,) = [r for r in caplog.records if "delete snapshot" in r.getMessage()]
    assert f"for {name} an-id" in record.getMessage()
