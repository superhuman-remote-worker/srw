"""The Delete of a Session and the archives of its VM: the store may be down."""

import asyncio
import logging
from types import SimpleNamespace
from uuid import uuid4

import pytest

from orchestrator.services import session_vm_final_save as final_save

BEGUN = {"vm_end": {final_save.FINAL_SAVE_KEY: {"retirement": "t"}}}
ON_RECORD = {"snapshot": {"source_type": "vm"}}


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

    async def once(snapshots, metadata):
        async def get_thread(thread_id):
            return {"id": thread_id, "metadata": metadata}

        store = SimpleNamespace(get_thread=get_thread)
        await asyncio.wait_for(
            final_save.delete_the_archive_of_the_end(store, snapshots, session), 2
        )

    once.session = session
    return once


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["raises", "hangs"])
async def test_a_save_that_only_began_does_not_hold_the_delete(deletes, caplog, how):
    with caplog.at_level(logging.INFO):
        await deletes(Snapshots(how), BEGUN)

    (warning,) = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert f"threads/{deletes.session}/" in warning.getMessage()
    assert "secret" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["raises", "hangs"])
async def test_an_archive_on_record_holds_the_delete_until_it_is_gone(deletes, how):
    snapshots = Snapshots(how)
    for _ in range(3):
        with pytest.raises(RuntimeError, match="not deleted yet"):
            await deletes(snapshots, ON_RECORD)
    # What the store has not answered is not asked again beside it.
    assert snapshots.asked == (3 if how == "raises" else 1)

    snapshots.how = "answers"
    snapshots.answers.set()
    await deletes(snapshots, ON_RECORD)
