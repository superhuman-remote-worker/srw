"""The snapshot store's write probe: one small object written and deleted again.

A store that answers reads but refuses writes (a full disk, a key that lost its
write grant) would fail a capture only after the idle release had stopped the
workspace's processes. The release asks this probe before a Session's mark and
before a job's quiesce, on the store-check client: a store that does not answer
fails it in seconds.
"""

import socket
import threading
import time

import pytest
from botocore.exceptions import (
    ClientError,
    ConnectTimeoutError,
    EndpointConnectionError,
    ReadTimeoutError,
)

from orchestrator.services import snapshot_service
from orchestrator.services.snapshot_service import (
    STORE_WRITE_PROBE_KEY,
    SnapshotService,
)

BUCKET = "srw-snapshots"


class RecordingS3:
    """An S3 client that records its calls; each may be told to raise."""

    def __init__(self, *, put_error=None, delete_error=None):
        self.calls: list[tuple[str, dict]] = []
        self.put_error = put_error
        self.delete_error = delete_error

    def put_object(self, **kwargs):
        self.calls.append(("put_object", kwargs))
        if self.put_error is not None:
            raise self.put_error
        return {"ETag": '"probe"'}

    def delete_object(self, **kwargs):
        self.calls.append(("delete_object", kwargs))
        if self.delete_error is not None:
            raise self.delete_error
        return {}


def store_with(client, *, available=True, check_client=None):
    service = SnapshotService()
    service._s3 = client
    if check_client is not None:
        service._s3_check = check_client
    service._bucket = BUCKET
    service._available = available
    return service


@pytest.mark.asyncio
async def test_the_write_probe_puts_and_deletes_its_key():
    client = RecordingS3()

    assert await store_with(client).store_accepts_writes() is True

    assert STORE_WRITE_PROBE_KEY == "probes/idle-release-write-check"
    assert client.calls == [
        (
            "put_object",
            {"Bucket": BUCKET, "Key": STORE_WRITE_PROBE_KEY, "Body": b"srw"},
        ),
        ("delete_object", {"Bucket": BUCKET, "Key": STORE_WRITE_PROBE_KEY}),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("client", "calls"),
    [
        (
            RecordingS3(
                put_error=ClientError(
                    {"Error": {"Code": "AccessDenied", "Message": "Access Denied"}},
                    "PutObject",
                )
            ),
            ["put_object"],
        ),
        (
            RecordingS3(
                put_error=EndpointConnectionError(endpoint_url="http://store:3900")
            ),
            ["put_object"],
        ),
        (
            RecordingS3(delete_error=RuntimeError("the delete failed")),
            ["put_object", "delete_object"],
        ),
        (
            RecordingS3(
                put_error=ConnectTimeoutError(endpoint_url="http://store:3900")
            ),
            ["put_object"],
        ),
        (
            RecordingS3(put_error=ReadTimeoutError(endpoint_url="http://store:3900")),
            ["put_object"],
        ),
    ],
    ids=[
        "write_refused",
        "store_unreachable",
        "delete_failed",
        "connect_timeout",
        "read_timeout",
    ],
)
async def test_a_refused_or_unreachable_write_answers_false(client, calls):
    assert await store_with(client).store_accepts_writes() is False

    assert [name for name, _kwargs in client.calls] == calls


@pytest.mark.asyncio
async def test_an_unavailable_store_answers_false():
    client = RecordingS3()

    assert await store_with(client, available=False).store_accepts_writes() is False

    assert client.calls == []


@pytest.mark.asyncio
async def test_the_write_probe_uses_the_check_client():
    refusal = AssertionError("the data client was asked")
    data = RecordingS3(put_error=refusal, delete_error=refusal)
    check = RecordingS3()

    assert await store_with(data, check_client=check).store_accepts_writes() is True

    assert data.calls == []
    assert [name for name, _kwargs in check.calls] == ["put_object", "delete_object"]


def _accept_and_say_nothing(listener, accepted, stop):
    """Accept every connection and never answer on it."""
    while not stop.is_set():
        try:
            connection, _address = listener.accept()
        except OSError:  # the accept's own short timeout
            continue
        accepted.append(connection)


@pytest.mark.asyncio
async def test_a_store_that_never_answers_fails_the_write_probe_in_seconds(
    monkeypatch,
):
    # A real botocore client against a local socket that takes the request
    # and never answers; no network beyond 127.0.0.1.
    monkeypatch.setattr(snapshot_service, "STORE_CHECK_CONNECT_TIMEOUT_S", 0.5)
    monkeypatch.setattr(snapshot_service, "STORE_CHECK_READ_TIMEOUT_S", 0.5)
    monkeypatch.setattr(snapshot_service, "STORE_CHECK_TOTAL_ATTEMPTS", 2)
    for name in (
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "http_proxy",
        "https_proxy",
        "AWS_MAX_ATTEMPTS",
        "AWS_RETRY_MODE",
    ):
        monkeypatch.delenv(name, raising=False)
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    accepted: list[socket.socket] = []
    stop = threading.Event()
    acceptor = threading.Thread(
        target=_accept_and_say_nothing, args=(listener, accepted, stop), daemon=True
    )
    try:
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        listener.settimeout(0.1)
        acceptor.start()
        service = SnapshotService()
        service._bucket = BUCKET
        service._store_settings = {
            "endpoint": f"http://127.0.0.1:{listener.getsockname()[1]}",
            "access_key": "probe-key",
            "secret_key": "probe-secret",
            "region": "us-east-1",
        }
        # The bucket is not ensured: that runs on the data client, which has
        # no short time-outs.
        monkeypatch.setattr(service, "_ensure_bucket", lambda client=None: None)
        await service._probe_store()
        # A data client that refuses at once stands in for the real one, so
        # a probe on the wrong client fails here in seconds, not minutes.
        data = RecordingS3(put_error=AssertionError("the data client was asked"))
        service._s3 = data

        started = time.monotonic()
        assert await service.store_accepts_writes() is False
        elapsed = time.monotonic() - started
    finally:
        stop.set()
        if acceptor.is_alive():
            acceptor.join(timeout=5)
        for connection in accepted:
            connection.close()
        listener.close()

    # Seconds, not minutes. It measures about 3.5 s: before each attempt's
    # 0.5 s read time-out, botocore waits a fixed 1 s for "100 Continue" on
    # the PUT, which read_timeout does not shorten; then up to 1 s of backoff.
    assert elapsed < 10
    # Two attempts in total, each on a connection of its own; the delete is
    # never sent.
    assert len(accepted) == 2
    assert data.calls == []


@pytest.mark.asyncio
async def test_a_store_whose_key_may_not_delete_still_takes_a_jobs_last_snapshot():
    client = RecordingS3(delete_error=RuntimeError("access denied"))

    assert await store_with(client).store_accepts_writes(must_delete=False) is True

    refused = RecordingS3(put_error=RuntimeError("access denied"))
    assert await store_with(refused).store_accepts_writes(must_delete=False) is False
