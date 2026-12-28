"""Hold the fake to the same multi-file writes as a disposable Gitea."""

from __future__ import annotations

import base64
import uuid
from dataclasses import asdict, replace

import pytest

from orchestrator.security.knowledge_access import KnowledgeBase
from orchestrator.services import kb_note_commands, kb_write_requests
from orchestrator.services.kb_note_commands import Actor, Batch, Change, Guard
from tests import _kb_api
from tests import test_knowledge_history_real_gitea as fixtures
from tests._forge_fake import ForgeFake, blob_id

postgres = _kb_api.postgres
stage = _kb_api.stage
server = fixtures.server
forge = fixtures.forge
REPO = fixtures.REPO
PIE = "knowledge/recipes/pie.md"
CAKE = "knowledge/recipes/cake.md"
TART = "knowledge/baking/tart.md"
MENU = "knowledge/menu.md"


def files_for(before, changes):
    files = []
    for path, text in changes.items():
        file = {"path": path, "operation": "create"}
        if path in before:
            file["sha"] = blob_id(before[path])
            file["operation"] = "delete" if text is None else "update"
        if text is not None:
            file["content_b64"] = base64.b64encode(text.encode()).decode()
        files.append(file)
    return files


@pytest.mark.asyncio
async def test_several_files_in_one_commit(forge):
    fake = ForgeFake()
    fake.add_repo(REPO)
    tree = {}

    async def blobs(client, ref):
        return {
            entry["path"]: entry["sha"]
            for entry in await client.list_tree(REPO, ref)
            if entry["type"] == "blob"
        }

    initial = {client: await blobs(client, "main") for client in (fake, forge)}

    async def write(message, changes, *, stale=None):
        files = files_for(tree, changes)
        if stale is not None:
            files[stale]["sha"] = blob_id("Earlier text")
        else:
            for path, text in changes.items():
                if text is None:
                    del tree[path]
                else:
                    tree[path] = text

        for client in (fake, forge):
            parent = await client.get_branch_head_sha(REPO, "main")
            answer = await client.commit_files(REPO, "main", files, message)
            head = await client.get_branch_head_sha(REPO, "main")
            if stale is not None:
                assert answer.status == "refused" and answer.commit_sha is None, answer
                assert head == parent
            else:
                assert answer.status == "committed", answer
                assert head == answer.commit_sha != parent
                latest = (await client.get_commits(REPO, sha=head))[0]
                assert latest["parents"] == [parent]
                assert latest["message"].strip() == message

            assert await blobs(client, head) == initial[client] | {
                path: blob_id(text) for path, text in tree.items()
            }

    pie = "---\nid: pie\n---\n# Pie\n"
    cake = "---\nid: cake\n---\n# Cake\n"
    await write(
        "Menu", {PIE: pie, CAKE: cake, MENU: "[[pie]]\n[Pie](recipes/pie.md)\n"}
    )
    await write(
        f'Bake\n\nSRW-Moved: ["{PIE}", "{TART}"]',
        {PIE: None, TART: pie, MENU: "[[tart]]\n[Pie](baking/tart.md)\n"},
    )
    await write("Swap", {TART: tree[CAKE], CAKE: tree[TART]})
    await write("Case", {CAKE: None, CAKE.replace("cake", "Cake"): tree[CAKE]})
    cards = {f"knowledge/cards/card-{n}.md": f"# Crème {n}\r\n" for n in range(200)}
    await write("Cards", cards)
    await write("Corrections", {path: "New\n" for path in list(cards)[:20]}, stale=17)


@pytest.mark.asyncio
async def test_move_batch_and_repeat_through_gitea(api, forge):
    repo = _kb_api.REPO
    assert await forge.create_repo(repo, intent_marker=str(uuid.uuid4()))
    api.forge = forge
    api.index = replace(api.index, gitea_client=forge)
    kb = KnowledgeBase(id=_kb_api.HOME, name="Kitchen", role="owner")
    actor = Actor(_kb_api.ANNA, "api")
    pie = "---\nid: pie\n---\n# Pie\n"
    menu = "# Menu\n[[pie]]\n[Pie](recipes/pie.md)\n"
    start = await forge.commit_files(
        repo, "main", files_for({}, {PIE: pie, MENU: menu}), "Menu"
    )
    assert start.status == "committed"
    assert (await api.sweep())["errors"] == 0

    async def check_commit(parent, answer, old, new, text):
        head = await forge.get_branch_head_sha(repo, "main")
        assert head == answer["commit"] != parent
        assert (await forge.get_commits(repo, sha=head))[0]["parents"] == [parent]
        assert (await forge.read_text_file(repo, old, ref=head)).status == "missing"
        assert (await forge.read_text_file(repo, new, ref=head)).text == pie
        assert (await forge.read_text_file(repo, MENU, ref=head)).text == text
        assert answer["links_updated"] == [
            {"id": "menu", "path": MENU, "version": blob_id(text)}
        ]

    moved = await kb_note_commands.run(
        Change("pie", path=TART), kb, actor=actor, dependencies=api.service()
    )
    assert (moved["id"], moved["moved_from"], moved["path"]) == ("pie", PIE, TART)
    menu = "# Menu\n[[tart]]\n[Pie](baking/tart.md)\n"
    await check_commit(start.commit_sha, moved, PIE, TART, menu)

    command = Batch(
        [
            Change("pie", folder="knowledge/buffet"),
            Change("menu", append="Tea", guard=Guard(blob_id(menu))),
        ],
        dry_run=False,
    )

    async def batch():
        return await kb_note_commands.run(
            command,
            kb,
            actor=actor,
            dependencies=api.service(),
            idempotency_key="buffet",
            digest=kb_write_requests.request_digest(asdict(command)),
        )

    done = await batch()
    dest = "knowledge/buffet/tart.md"
    final = "# Menu\n[[tart]]\n[Pie](buffet/tart.md)\nTea\n"
    await check_commit(moved["commit"], done, TART, dest, final)
    assert not done["pending"] and not done["repeated"]
    assert [(r["path"], r["version"], r["moved_from"]) for r in done["results"]] == [
        (dest, blob_id(pie), TART),
        (MENU, blob_id(final), None),
    ]
    assert await batch() == {**done, "repeated": True}
    assert await forge.get_branch_head_sha(repo, "main") == done["commit"]
