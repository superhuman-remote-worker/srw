"""The snapshot store's write probe: one small object written and deleted again.

A store that answers reads but refuses writes (a full disk, a key that lost its
write grant) would fail a Session's capture only after the idle release's
point of no return. The release asks this probe before its mark.
"""

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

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


def store_with(client, *, available=True):
    service = SnapshotService()
    service._s3 = client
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
    ],
    ids=["write_refused", "store_unreachable", "delete_failed"],
)
async def test_a_refused_or_unreachable_write_answers_false(client, calls):
    assert await store_with(client).store_accepts_writes() is False

    assert [name for name, _kwargs in client.calls] == calls


@pytest.mark.asyncio
async def test_an_unavailable_store_answers_false():
    client = RecordingS3()

    assert await store_with(client, available=False).store_accepts_writes() is False

    assert client.calls == []
