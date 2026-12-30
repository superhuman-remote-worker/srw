"""The Delete of a Session and the archives of its files: the store may be down."""

import asyncio
import json
import logging
from types import SimpleNamespace
from uuid import uuid4

import pytest

from orchestrator.services import session_vm_final_save as final_save

BEGUN = {"vm_end": {final_save.FINAL_SAVE_KEY: {"retirement": "t"}}}
ON_RECORD = {"snapshot": {"source_type": "vm"}}
OF_A_POD = {"snapshot": {"source_type": "pod", "status": "available"}}
ONLY_COPY = pytest.mark.parametrize(
    "saved, backing",
    [
        (ON_RECORD, "k8s-vmi:srw:uid"),
        (OF_A_POD, "k8s-pod:srw:uid"),
        # A failed agent start has taken the Pod and its binding.
        (OF_A_POD, None),
    ],
    ids=["vm", "pod", "no_pod_any_more"],
)
NO_LOSS = pytest.mark.parametrize(
    "saved, backing",
    [
        (BEGUN, "k8s-vmi:srw:uid"),
        ({"snapshot": {"source_type": "pod", "status": "capture_failed"}}, None),
        ({"snapshot": {"source_type": "container", "status": "available"}}, None),
        (OF_A_POD, "k8s-pvc:srw:uid"),
    ],
    ids=["vm_save_began", "pod_save_failed", "docker", "volume"],
)


class Snapshots:
    """A store that was there when the server started, and does not answer any more."""

    is_available = True
    needs_reprobe = False

    def __init__(self, how):
        self.how = how
        self.asked = 0
        self.answers = asyncio.Event()

    async def delete_snapshot(self, _thread_id, *, entity_type):
        assert entity_type == "threads"
        self.asked += 1
        if self.how == "raises":
            raise ConnectionError("https://store.example/?X-Amz-Signature=secret")
        await self.answers.wait()
        return True


@pytest.fixture
def deletes(monkeypatch):
    monkeypatch.setattr(final_save, "DELETE_WAITS_S", 0.01, raising=False)
    session = str(uuid4())

    async def once(snapshots, metadata, backing=None):
        # The clean-up has taken the binding off the row. Its context keeps it.
        binding = {"backing_id": backing} if backing else None
        context = json.dumps({"workspace_binding": binding})

        async def get_thread(thread_id):
            return {
                "id": thread_id,
                "metadata": metadata,
                "runtime_retirement_context": context,
            }

        store = SimpleNamespace(get_thread=get_thread)
        await asyncio.wait_for(
            final_save.delete_the_archive_of_the_end(store, snapshots, session), 2
        )

    once.session = session
    return once


@pytest.mark.asyncio
@NO_LOSS
@pytest.mark.parametrize("how", ["raises", "hangs"])
async def test_what_may_be_left_does_not_hold_the_delete(
    deletes, caplog, how, saved, backing
):
    with caplog.at_level(logging.INFO):
        await deletes(Snapshots(how), saved, backing)

    (warning,) = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert f"threads/{deletes.session}/" in warning.getMessage()
    assert "secret" not in caplog.text


@pytest.mark.asyncio
@ONLY_COPY
@pytest.mark.parametrize("how", ["raises", "hangs"])
async def test_an_archive_on_record_holds_the_delete_until_it_is_gone(
    deletes, how, saved, backing
):
    snapshots = Snapshots(how)
    for _ in range(3):
        with pytest.raises(RuntimeError, match="not deleted yet"):
            await deletes(snapshots, saved, backing)
    # What the store has not answered is not asked again beside it.
    assert snapshots.asked == (3 if how == "raises" else 1)

    snapshots.how = "answers"
    snapshots.answers.set()
    await deletes(snapshots, saved, backing)


@pytest.mark.asyncio
@NO_LOSS
async def test_what_may_be_left_is_deleted_too(deletes, caplog, saved, backing):
    snapshots = Snapshots("answers")
    snapshots.answers.set()

    await deletes(snapshots, saved, backing)

    assert snapshots.asked == 1
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


@pytest.mark.asyncio
async def test_a_session_that_never_saved_anything_asks_no_store(deletes):
    snapshots = Snapshots("hangs")
    await deletes(snapshots, {})
    assert snapshots.asked == 0
