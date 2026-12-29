"""Run the same byte and version checks in memory and against Gitea."""

from __future__ import annotations

import base64
import os

import pytest

from tests import test_knowledge_history_real_gitea as fixtures
from tests._forge_fake import ForgeFake, Symlink, blob_id

server = fixtures.server
forge = fixtures.forge
REPO = fixtures.REPO
EMPTY = "knowledge/empty"
BOWL = "knowledge/bowl #1.png"
MOVED = "knowledge/pics/bowl.png"
BIG = "knowledge/garden.bin"
SOUP = "knowledge/soup.md"
LINK = "knowledge/link.md"
TARGET = "../memory/x.md"
PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk"
    "+A8AAQUBAScY42YAAAAASUVORK5CYII="
)


@pytest.fixture(params=["fake", "gitea"])
def repository(request):
    if request.param == "fake":
        fake = ForgeFake()
        fake.add_repo(REPO)
        fake.push(REPO, {LINK: Symlink(TARGET), "memory/x.md": "Private\n"})
        assert fake.raw(REPO, LINK) == b"Private\n"
        return fake

    client = request.getfixturevalue("forge")
    shell = request.getfixturevalue("server")
    shell(f"""
        git clone -q "http://baker:$PASS@127.0.0.1:3000/baker/{REPO}.git" /tmp/soup
        cd /tmp/soup
        mkdir -p knowledge memory
        echo Private > memory/x.md
        ln -s {TARGET} {LINK}
        git add memory/x.md {LINK}
        git -c user.name=kitchen -c user.email=kitchen@example.invalid commit -qm link
        git push -q
    """)
    return client


def create(path, data):
    return {
        "operation": "create",
        "path": path,
        "content_b64": base64.b64encode(data).decode(),
    }


@pytest.mark.asyncio
async def test_files_at_a_commit(repository):
    client = repository

    async def read(ref, path, data, limit=None):
        return await client.read_blob(
            REPO,
            path,
            ref=ref,
            version=blob_id(data),
            max_bytes=len(data) if limit is None else limit,
        )

    async def write(files, message):
        parent = await client.get_branch_head_sha(REPO, "main")
        result = await client.commit_files(REPO, "main", files, message)
        assert result.status == "committed", result
        head = await client.get_branch_head_sha(REPO, "main")
        assert head == result.commit_sha != parent
        assert (await client.get_commits(REPO, sha=head))[0]["parents"] == [parent]
        return head

    files = {
        EMPTY: b"",
        BOWL: PNG,
        BIG: os.urandom(12 * 1024 * 1024),
        SOUP: "# Crème\r\n".encode(),
    }
    start = await write([create(p, d) for p, d in files.items()], 'Add "soup"\n')
    tree = {e["path"]: e for e in await client.list_tree(REPO, start)}
    for path, data in files.items():
        entry = tree[path]
        assert entry["mode"] == "100644"
        assert entry["size"] == len(data)
        assert entry["sha"] == blob_id(data)
        result = await read(start, path, data)
        assert result.status == "found" and result.data == data

    link = tree[LINK]
    assert (link["mode"], link["sha"]) == ("120000", blob_id(TARGET))
    result = await read(start, LINK, TARGET, 100)
    # A raw route can return the link itself or follow it. Only the former
    # matches the blob. The caller must reject mode 120000 in both cases.
    if isinstance(client, ForgeFake):
        assert result.status == "unreadable" and not result.data
    else:
        assert result.status == "found" and result.data == TARGET.encode()
    assert (await client.read_text_file(REPO, LINK, ref=start)).status == "unreadable"
    assert (await client.read_text_file(REPO, BOWL, ref=start)).status == "unreadable"
    assert await client.get_file_content(REPO, BOWL, ref=start) is None
    assert await client.get_file_content(REPO, SOUP, ref=start) == files[SOUP].decode()
    result = await read(start, BIG, files[BIG], 1024)
    assert result.status == "too_large" and not result.data
    assert result.size in (None, len(files[BIG]))
    result = await read(start, BOWL, b"wrong", 1024)
    assert result.status == "unreadable" and not result.data

    move = create(MOVED, PNG)
    delete = {"operation": "delete", "path": BOWL, "sha": blob_id(PNG)}
    stale = await client.commit_files(
        REPO, "main", [move, {**delete, "sha": blob_id(b"stale")}], "Stale"
    )
    assert stale.status == "refused"
    assert await client.get_branch_head_sha(REPO, "main") == start
    assert (await read(start, MOVED, PNG)).status == "missing"

    head = await write([move, delete], "Move bowl")
    assert (await read(head, MOVED, PNG)).data == PNG
    assert (await read(head, BOWL, PNG)).status == "missing"
    assert (await read(start, BOWL, PNG)).data == PNG
    assert (await read("1" * 40, BOWL, PNG)).status == "missing"


@pytest.mark.asyncio
async def test_push_preserves_bytes_and_follows_links_at_the_requested_commit():
    fake = ForgeFake()
    fake.add_repo(REPO)
    old = fake.push(REPO, {BOWL: PNG, SOUP: b"Soup", LINK: Symlink("soup.md")})
    assert fake.raw(REPO, BOWL) == PNG and fake.text(REPO, BOWL) is None
    assert fake.text(REPO, SOUP) == "Soup"
    assert fake.raw(REPO, LINK) == b"Soup"
    fake.push(REPO, {BOWL: None, SOUP: b"Tea"})
    assert fake.raw(REPO, BOWL) is None
    assert await fake.get_file_content(REPO, LINK, ref=old) == "Soup"
    assert await fake.get_file_content(REPO, LINK) == "Tea"
    answer = await fake.read_blob(
        REPO, LINK, ref=old, version=blob_id("soup.md"), max_bytes=20
    )
    assert answer.status == "unreadable" and not answer.data
