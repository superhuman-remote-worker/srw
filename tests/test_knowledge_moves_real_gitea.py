"""Hold the fake to the same multi-file writes as a disposable Gitea."""

from __future__ import annotations

import base64

import pytest

from tests import test_knowledge_history_real_gitea as fixtures
from tests._forge_fake import ForgeFake, blob_id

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
