"""Plan file operations against tree metadata without a forge download."""

import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from orchestrator.security.knowledge_access import KnowledgeApiError, KnowledgeBase
from orchestrator.services import kb_files
from orchestrator.services.kb_changes import Files
from orchestrator.services.kb_files import MB
from orchestrator.services.kb_note_commands import _payload
from orchestrator.services.kb_note_operations import (
    Batch,
    DeleteFile,
    Guard,
    MoveFile,
    PutFile,
    make_plan,
)
from orchestrator.services.kb_note_plan import Branch, Desk
from shared.runtime.services.forge import git_blob_sha

pytestmark = pytest.mark.asyncio
A, B, C = ("knowledge/" + name for name in ("a.png", "b.png", "c.png"))
VA, VB = git_blob_sha(b"a"), git_blob_sha(b"b")


def branch(limit=25, sizes=None):
    kb = KnowledgeBase(uuid4(), "Garden", "owner")
    service = SimpleNamespace(
        knowledge_file_max_bytes=limit * MB,
        vector_db=SimpleNamespace(
            fetch=AsyncMock(return_value=[]), fetchval=AsyncMock(return_value=None)
        ),
        hold=AsyncMock(),
    )
    history = SimpleNamespace(
        kb=kb,
        dependencies=service,
        client=AsyncMock(),
        ref=SimpleNamespace(forge="github", repo="soup"),
        texts=AsyncMock(return_value={}),
    )
    desk = Desk(kb, service, True, datetime.now(timezone.utc), {})
    return desk, Branch(
        history, "head", Files({A: VA, B: VB}, frozenset(), sizes or {A: 1, B: 1})
    )


async def plan(*ops, **settings):
    desk, tree = branch(**settings)
    result = await make_plan(Batch(list(ops), True), desk, tree)
    tree.history.client.read_blob.assert_not_called()
    return result


async def test_swap_and_chain_keep_each_source_and_guard():
    swap = await plan(MoveFile(A, B, Guard(VA)), MoveFile(B, A, Guard(VB)))
    assert {c.path: (c.before.version, c.after.version) for c in swap.changes} == {
        A: (VA, VB),
        B: (VB, VA),
    }
    assert sorted(swap.moves.values()) == [(A, B), (B, A)]
    assert [(r["path"], r["previous_version"], r["version"]) for r in swap.results] == [
        (B, VA, VA),
        (A, VB, VB),
    ]
    chain = await plan(MoveFile(A, B), MoveFile(B, C))
    assert {c.path: c.after.version if c.after else None for c in chain.changes} == {
        A: None,
        B: VA,
        C: VB,
    }
    swap = await plan(MoveFile(A, C), MoveFile(B, A), MoveFile(C, B))
    assert [r["version"] for r in swap.results] == [VA, VB, VA]
    assert swap.results[0]["path"] == B
    assert swap.outcome(True)["versions"] == {}


async def test_same_bytes_and_reuse_of_an_old_path():
    same = await plan(PutFile(A, "a"), MoveFile(A, A))
    assert not same.changes and all(r["already_applied"] for r in same.results)
    put = await plan(
        MoveFile(A, C), PutFile(A, "new"), DeleteFile(B), PutFile(B, "soup")
    )
    assert [r["path"] for r in put.results] == [C, A, B, B]
    assert [r["version"] for r in put.results] == [
        VA,
        git_blob_sha(b"new"),
        None,
        git_blob_sha(b"soup"),
    ]
    assert dict(put.moves.values()) == {A: C}
    assert [r["previous_version"] for r in put.results] == [VA, None, VB, None]
    changed = await plan(MoveFile(A, C), PutFile(C, "soup", Guard(VA)))
    assert changed.results[-1]["previous_version"] == VA
    with pytest.raises(KnowledgeApiError) as caught:
        await plan(PutFile(A, "new"), PutFile(B, "old", Guard(VA)))
    assert [e["status"] for e in caught.value.detail["errors"]] == [428, 412]


async def test_github_reuses_an_existing_blob_without_downloading_it():
    desk, tree = branch()
    result = await make_plan(Batch([MoveFile(A, C)], False), desk, tree)
    added = next(c for c in result.changes if c.after)
    assert await _payload(added, tree.history, tree.head) == {
        "operation": "create",
        "path": C,
        "blob": VA,
    }
    tree.history.client.read_blob.assert_not_called()


async def test_commit_limit_counts_destinations_once():
    ops = [MoveFile(A, C), MoveFile(B, A)]
    result = await plan(*ops, sizes={A: 25 * MB, B: 25 * MB})
    assert len(result.changes) == 3
    with pytest.raises(KnowledgeApiError) as caught:
        await plan(*ops, limit=60, sizes={A: 30 * MB, B: 30 * MB + 1})
    assert (
        caught.value.status_code == 413
        and caught.value.detail["code"] == "commit_too_large"
    )
    with pytest.raises(KnowledgeApiError) as caught:
        await plan(*ops, limit=1, sizes={A: MB + 1, B: 1})
    assert caught.value.detail["errors"][0]["code"] == "file_too_large"


async def test_batch_budget_covers_raw_files_and_stream_buffers():
    result = await plan(MoveFile(A, C), MoveFile(B, A), sizes={A: 3 * MB, B: 6 * MB})
    assert result.write_cost("gitea") == kb_files.write_cost(9 * MB)
    assert result.write_cost("github") == 0
    assert kb_files.write_cost(10 * MB) == 10 * MB + 384 * 1024
    small = await plan(MoveFile(A, C), sizes={A: MB, B: 1})
    assert small.write_cost() == 0


async def test_budget_fairness_and_cancellation_before_and_after_grant():
    budget = kb_files.FileBudget()
    await budget.acquire(200 * MB)
    big = asyncio.create_task(budget.acquire(240 * MB))
    small = asyncio.create_task(budget.acquire(20 * MB))
    await asyncio.sleep(0)
    assert not big.done() and not small.done()
    budget.release(200 * MB)
    await big
    assert not small.done()
    budget.release(240 * MB)
    small.cancel()
    with pytest.raises(asyncio.CancelledError):
        await small
    assert budget.available == 256 * MB

    await budget.acquire(200 * MB)
    big = asyncio.create_task(budget.acquire(240 * MB))
    small = asyncio.create_task(budget.acquire(20 * MB))
    await asyncio.sleep(0)
    big.cancel()
    with pytest.raises(asyncio.CancelledError):
        await big
    await asyncio.wait_for(small, 1)
    budget.release(220 * MB)
    assert budget.available == budget.capacity


async def test_a_single_batch_is_capped_and_small_transfers_stay_free():
    budget = kb_files.FileBudget()
    waiting = asyncio.Event()
    with kb_files.transfer({}, waiting.wait) as transfer:
        await transfer.reserve(budget, MB)
        assert not transfer.watcher and budget.available == budget.capacity
        await transfer.reserve(budget, 180 * MB)
        await asyncio.wait_for(transfer.reserve(budget, 400 * MB), 1)
        assert budget.available == 0
    assert budget.available == budget.capacity


async def test_same_path_move_preserves_displaced_source():
    result = await plan(MoveFile(A, B), MoveFile(B, B), MoveFile(B, C))
    assert result.results[1]["already_applied"]
    assert {c.path: c.after.version for c in result.changes if c.after} == {
        B: VA,
        C: VB,
    }
    deleted = await plan(
        MoveFile(A, B), MoveFile(B, B), MoveFile(B, C), DeleteFile(C, Guard(VB))
    )
    assert deleted.results[0]["version"] == VA


async def test_link_candidates_drop_original_text_and_budget_edits():
    desk, tree = branch()
    texts = {
        f"knowledge/pot-{i}.md": "x" * 970000 + ("[A](a.png)" if i else "")
        for i in range(19)
    }
    tree.versions.update({p: git_blob_sha(t.encode()) for p, t in texts.items()})
    tree.files.update(texts)
    tree.note_paths = set(texts)
    tree.snapshot.sizes.update({p: len(t) for p, t in texts.items()})

    async def read(head, paths):
        return {p: texts[p] for p in paths}

    tree.history.texts = read
    result = await make_plan(Batch([MoveFile(A, C)], True), desk, tree)
    assert len(result.links) == 18
    for p in texts:
        assert not hasattr(tree.originals.get(p), "text")
    assert (
        max(call.args[0] for call in desk.dependencies.hold.await_args_list)
        >= 18 * 970000
    )


async def test_commit_payload_passes_raw_bytes():
    desk, tree = branch()
    result = await make_plan(Batch([PutFile(C, b"\xff")], False), desk, tree)
    payload = await _payload(result.changes[0], tree.history, tree.head)
    assert payload["content"] == b"\xff" and "content_b64" not in payload


async def test_displaced_item_does_not_own_the_path_for_a_case_change():
    with pytest.raises(KnowledgeApiError) as caught:
        await plan(MoveFile(A, B), MoveFile(B, "knowledge/B.png"))
    assert caught.value.detail["errors"][0]["code"] == "path_exists"


async def test_move_cannot_add_a_note_id_to_an_image():
    desk, tree = branch()
    path = "knowledge/image.md"
    image = "GIF89a[A](a.png)"
    tree.versions[path] = git_blob_sha(image.encode())
    tree.files.add(path)
    tree.note_paths = {path}
    tree.history.texts.return_value = {path: image}
    with pytest.raises(KnowledgeApiError) as caught:
        await make_plan(Batch([MoveFile(path, "knowledge/food.md")], True), desk, tree)
    assert caught.value.detail["errors"][0]["code"] == "invalid_text"


async def test_mixed_write_wakes_the_sweep_even_with_a_note_version():
    note = PutFile("knowledge/menu.md", "# Menu\n![Soup](a.png)")
    assert not (await plan(note)).outcome(True)["refresh"]
    assert not (await plan(note, PutFile(A, "a"))).outcome(True)["refresh"]
    for change in (
        PutFile(A, "new", Guard(VA)),
        DeleteFile(B, Guard(VB)),
        MoveFile(A, C),
    ):
        outcome = (await plan(note, change)).outcome(True)
        assert outcome["versions"] and outcome["refresh"]
