"""The real file sweep, picture worker, model adapter, API and usage ledger."""

import asyncio
import io
from dataclasses import replace
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from PIL import Image

from orchestrator.services import kb_picture_embedder as worker
from orchestrator.services import kb_pictures, knowledge_index
from orchestrator.services.kb_files import FileBudget, MB
from orchestrator.services.usage_ledger import UsageLedger, UsageRates
from tests._forge_fake import blob_id
from tests._kb_api import (  # noqa: F401
    BASE,
    CONNECTED,
    HOME,
    REPO,
    VECTOR_MIGRATIONS,
    WORK,
    postgres,
    stage,
)
from tests._picture_model import PictureModel

PHOTO = "knowledge/photo.png"


def picture(colour="red", size=(32, 24), fmt="PNG", mode="RGB", **kw):
    buf = io.BytesIO()
    Image.new(mode, size, colour).save(buf, fmt, **kw)
    return buf.getvalue()


@pytest_asyncio.fixture
async def desk(api):
    with PictureModel() as model:
        api.server = model
        api.budget = FileBudget()
        api.worker = worker.KbPictureEmbedder()
        api.pin = "palette"
        api.people.resolve_default_for_capability = AsyncMock(
            side_effect=lambda role: api.pin
        )
        api.people.find_model_by_model_id = AsyncMock(
            return_value={"display_label": "Palette"}
        )

        async def profile(env, *, model_id, capability):
            assert capability == "media_embedding"
            env.update(
                KB_EMBEDDING_MODEL=model_id,
                KB_EMBEDDING_API_KEY="fixture",
                KB_EMBEDDING_DIMENSIONS="48",
                KB_EMBEDDING_BASE_URL=model.base_url,
            )

        async def push(changes):
            api.forge.push(REPO, changes)
            assert (await api.sweep())["status"] in ("completed", "up-to-date")

        async def step():
            return await api.worker.round(api.index, api.budget)

        async def rows():
            return await api.pool.fetch(
                "SELECT * FROM knowledge_file_vectors ORDER BY stamp"
            )

        async def files():
            return {
                f["path"]: f.get("index")
                for f in (await api.get(BASE + "/files"))["files"]
            }

        async def retry():
            await api.pool.execute("UPDATE knowledge_file_vectors SET embed_after=NULL")
            api.worker.resume_at = 0

        api.push, api.step, api.rows, api.files, api.retry = (
            push,
            step,
            rows,
            files,
            retry,
        )
        api.index.inject_system_kb_embedding_profile.side_effect = profile
        await push({PHOTO: picture()})
        yield api
        assert api.budget.available == api.budget.capacity


@pytest.mark.asyncio
async def test_count_paths_embed_blobs_and_follow_moves(desk):
    other = "knowledge/second.JpEg"
    await desk.push(
        {
            other: picture(),
            "knowledge/c.txt": "plain",
            "knowledge/map.svg": "x",
            "knowledge/a.HEIC": "x",
        }
    )
    assert (await desk.get(f"/bases/{CONNECTED}"))["index"]["files"] is None
    assert (await desk.get(BASE))["index"]["files"] == {
        "total": 5,
        "pictures": 4,
        "ready": 0,
        "pending": 2,
        "failed": 2,
        "embedding": "on",
        "model": "Palette",
        "outside": False,
    }
    await desk.step()
    [row] = await desk.rows()
    assert row["dimensions"] == len(row["embedding"].to_list()) == 48
    files = await desk.files()
    assert files[PHOTO] == files[other] == {"embedding": "ready", "error": None}
    assert files["knowledge/c.txt"] is None
    for name, kind in (("map.svg", "SVG"), ("a.HEIC", "HEIC")):
        assert files["knowledge/" + name] == {
            "embedding": "failed",
            "error": f"This format cannot be searched yet ({kind})",
        }
    assert (await desk.get(BASE))["index"]["files"]["ready"] == 2
    desk.forge.push(REPO, {other: None, PHOTO: None, "knowledge/moved.webp": picture()})
    assert (await desk.files())["knowledge/moved.webp"]["embedding"] == "pending"
    await desk.sweep()
    await desk.sweep()
    await desk.step()
    assert len(desk.server.calls) == 1
    assert (await desk.files())["knowledge/moved.webp"]["embedding"] == "ready"
    await desk.push({"knowledge/moved.webp": None})
    desk.pin = None
    await desk.step()
    assert not await desk.rows()


@pytest.mark.asyncio
async def test_public_destination_and_disabled_counts(desk):
    with patch.object(desk.server, "base_url", "https://8.8.8.8/v1"):
        assert (await desk.get(BASE))["index"]["files"]["outside"] is True
    desk.pin = None
    assert (await desk.get(BASE))["index"]["files"] == {
        "total": 1,
        "pictures": 1,
        "ready": 0,
        "pending": 0,
        "failed": 0,
        "embedding": "off",
        "model": None,
        "outside": None,
    }
    assert not desk.server.calls


@pytest.mark.asyncio
async def test_files_are_still_readable_during_a_database_upgrade(desk):
    await desk.pool.execute("ALTER TABLE knowledge_file_vectors RENAME TO not_yet")
    try:
        await desk.step()
        assert not desk.server.calls
        assert (await desk.get(BASE))["index"]["files"]["pictures"] == 0
        assert (await desk.files())[PHOTO]["embedding"] == "pending"
    finally:
        await desk.pool.execute("ALTER TABLE not_yet RENAME TO knowledge_file_vectors")


@pytest.mark.asyncio
async def test_two_workers_newest_first_and_once_per_base(desk):
    await desk.push(
        {f"knowledge/{i}.gif": picture(size=(40 + i, 20)) for i in range(7)}
    )
    await desk.pool.execute(
        "UPDATE knowledge_files SET changed_at='2100-01-01'::timestamptz+left(right(path,5),1)::int * interval '1 minute' WHERE path LIKE '%.gif'"
    )
    stamp = knowledge_index.picture_stamp(
        await knowledge_index.build_kb_picture_service(desk.index)
    )
    rows = await kb_pictures.claim(desk.pool, stamp)
    assert [r["path"] for r in rows] == [f"knowledge/{i}.gif" for i in (6, 5, 4, 3)]
    await kb_pictures.release(desk.pool, rows)
    await asyncio.gather(
        desk.step(), worker.KbPictureEmbedder().round(desk.index, desk.budget)
    )
    sizes = [c["size"][0] for c in desk.server.calls]
    assert sorted(sizes) == [32, *range(40, 47)]
    await desk.sweep(WORK)
    with patch.object(
        worker.kb_reindex,
        "resolve_kb_repo",
        return_value=await worker.kb_reindex.resolve_kb_repo(None, str(HOME)),
    ):
        await desk.step()
        assert len(desk.server.calls) == 12
        assert sorted(c["size"][0] for c in desk.server.calls[8:]) == [40, 41, 42, 43]
        assert (
            sum(
                r["kb_id"] == WORK and r["embedding"] is not None
                for r in await desk.rows()
            )
            == 4
        )


@pytest.mark.asyncio
async def test_locked_row_does_not_hold_up_another_worker(desk):
    stamp = knowledge_index.picture_stamp(
        await knowledge_index.build_kb_picture_service(desk.index)
    )
    await kb_pictures.release(desk.pool, await kb_pictures.claim(desk.pool, stamp))
    await desk.push({"knowledge/b.jpg": picture("blue")})
    async with desk.pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT FROM knowledge_file_vectors FOR UPDATE")
        [claimed] = await asyncio.wait_for(kb_pictures.claim(desk.pool, stamp), 2)
        assert claimed["path"] == "knowledge/b.jpg"


@pytest.mark.asyncio
async def test_expired_claim_cannot_store_or_release(desk):
    stamp = knowledge_index.picture_stamp(
        await knowledge_index.build_kb_picture_service(desk.index)
    )
    [old] = await kb_pictures.claim(desk.pool, stamp)
    assert not await kb_pictures.claim(desk.pool, stamp)
    expired = await desk.pool.fetchrow(
        "UPDATE knowledge_file_vectors SET embed_after=now() RETURNING *"
    )
    await kb_pictures.finish(desk.pool, expired, vector=[1.0])
    [new] = await kb_pictures.claim(desk.pool, stamp)
    await kb_pictures.finish(desk.pool, old, vector=[1.0])
    await kb_pictures.finish(desk.pool, old, error="late")
    await kb_pictures.release(desk.pool, [old])
    [row] = await desk.rows()
    assert (
        row["embed_after"] == new["embed_after"]
        and not row["final"]
        and row["embedding"] is None
    )
    await kb_pictures.finish(desk.pool, new, vector=[1.0, 2.0])
    assert (await desk.rows())[0]["dimensions"] == 2


@pytest.mark.asyncio
async def test_model_round_trip_and_off_in_mid_request(desk):
    await desk.push({f"knowledge/{i}.gif": picture(size=(i + 2, 20)) for i in range(4)})
    await desk.step()
    assert len(desk.server.calls) == 4
    await desk.step()
    desk.pin = "new"
    desk.server.failure, desk.server.delay = "slow", 0.3
    task = asyncio.create_task(desk.step())
    async with asyncio.timeout(8):
        while len(desk.server.calls) < 6:
            await asyncio.sleep(0.01)
    desk.pin = None
    await task
    await desk.step()
    assert len(desk.server.calls) == 6
    assert (await desk.files())[PHOTO]["embedding"] == "off"
    desk.pin = "palette"
    await desk.step()
    assert len(desk.server.calls) == 6
    assert len(await desk.rows()) == 5
    desk.pin = "new"
    desk.server.failure = None
    await desk.step()
    assert len(await desk.rows()) == 10
    await desk.step()
    await desk.step()
    rows = await desk.rows()
    assert len(rows) == 5 and all(r["stamp"].startswith("new:") for r in rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("delete", [False, True])
async def test_old_request_cannot_write_after_replacement_or_deletion(desk, delete):
    desk.server.failure, desk.server.delay = "slow", 0.4
    task = asyncio.create_task(desk.step())
    async with asyncio.timeout(8):
        while not desk.server.calls:
            await asyncio.sleep(0.01)
    if delete:
        await desk.store.delete_kb_index(HOME)
    else:
        await desk.push({PHOTO: picture("green")})
    await task
    assert not any(row["embedding"] is not None for row in await desk.rows())
    await desk.step()
    rows = await desk.rows()
    if delete:
        assert not rows
    else:
        assert len(rows) == 1 and rows[0]["blob_sha"] == blob_id(picture("green"))


@pytest.mark.asyncio
async def test_budget_and_forge_give_claims_back_untried(desk):
    reads = desk.forge.reads
    desk.pin = None
    await desk.step()
    desk.pin = "palette"
    budget = desk.budget
    assert budget.try_acquire(budget.capacity)
    await desk.step()
    assert reads == desk.forge.reads
    budget.release(40 * MB)
    await desk.step()
    budget.release(budget.capacity - 40 * MB)
    assert desk.forge.reads == reads + 1
    desk.forge.down = True
    await desk.step()
    [row] = await desk.rows()
    assert row["embed_attempts"] == 0 and not row["final"] and not desk.server.calls
    desk.forge.down = False
    await desk.retry()
    normal = desk.server._embed
    available = []

    def check(body, auth):
        available.append(budget.available)
        return normal(body, auth)

    with patch.object(desk.server, "_embed", check):
        await desk.step()
    assert available == [budget.capacity]
    assert (await desk.rows())[0]["embedding"] is not None


@pytest.mark.asyncio
async def test_whole_picture_turn_transparency_and_unsupported(desk):
    exif = Image.Exif()
    exif[274] = 6
    jpg = picture("red", (2400, 1200), "JPEG", exif=exif)
    await desk.push(
        {
            PHOTO: jpg,
            "knowledge/cut.jpg": jpg[:-2],
            "knowledge/other.jpeg": b"\x00\x00\x00\x18ftypheic",
            "knowledge/moving.gif": picture(
                "red",
                fmt="GIF",
                save_all=True,
                append_images=[Image.new("RGB", (32, 24), "blue")],
            ),
            "knowledge/big.png": picture(size=(10000, 6000)),
            "knowledge/opaque.webp": picture((0, 0, 0, 0), fmt="WEBP", mode="RGBA"),
            "knowledge/lfs.jpg": "version https://git-lfs.github.com/spec/v1\n",
        }
    )
    await desk.step()
    await desk.step()
    assert len(desk.server.calls) == 3
    assert (512, 1024) in [c["size"] for c in desk.server.calls]
    assert all(c["media_type"] == "image/jpeg" for c in desk.server.calls)
    files = await desk.files()
    assert files["knowledge/big.png"]["error"] == "Too many pixels (60 million)"
    assert files["knowledge/cut.jpg"] == {
        "embedding": "failed",
        "error": "The file is damaged",
    }
    assert "HEIC" in files["knowledge/other.jpeg"]["error"]
    assert "Git LFS" in files["knowledge/lfs.jpg"]["error"]
    colours = sorted(
        tuple(round(x) for x in r["embedding"].to_list()[:3])
        for r in await desk.rows()
        if r["embedding"] is not None
    )
    assert colours == [(1, 0, 0), (1, 0, 0), (1, 1, 1)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        401,
        403,
        404,
        429,
        500,
        "wrong_length",
        "invalid",
        "multiple",
        "half_read",
        "slow",
        "refuses",
        422,
        "disconnect",
    ],
)
async def test_failure_pauses_and_releases_the_rest(desk, failure, monkeypatch):
    await desk.push(
        {f"knowledge/{i}.jpg": picture(size=(30 + i, 10)) for i in range(5)}
    )
    model = desk.server
    model.failure = failure
    if failure == "slow":
        model.delay = 0.4
        monkeypatch.setattr(worker, "REQUEST_TIMEOUT_SECONDS", 0.1)
    if failure == "disconnect":
        monkeypatch.setattr(model, "base_url", "http://127.0.0.1:1/v1")
    if failure in (401, 403, 404, 422):
        monkeypatch.setattr(
            model, "_embed", lambda *_: (failure, {"error": "secret text"})
        )
    await desk.step()
    await desk.step()
    rows = await desk.rows()
    [bad] = [row for row in rows if row["embed_attempts"]]
    assert (
        bad["embed_attempts"] == 1
        and not bad["final"]
        and "secret" not in bad["embed_error"]
    )
    assert sum(r["embed_after"] is not None for r in rows) == 1
    assert len(model.calls) <= 1
    seconds = await desk.pool.fetchval(
        "SELECT extract(epoch FROM max(embed_after)-now()) FROM knowledge_file_vectors"
    )
    assert (
        (895 if failure in ("refuses", 422) else 10)
        < seconds
        <= (900 if failure in ("refuses", 422) else 30 if failure == 500 else 15)
    )


@pytest.mark.asyncio
async def test_backoff_stops_at_fifteen_minutes_and_resets_with_a_new_model(desk):
    desk.server.failure = 429
    for delay in (15, 30, 60, 120, 240, 480, 900, 900):
        await desk.retry()
        await desk.step()
        seconds = await desk.pool.fetchval(
            "SELECT extract(epoch FROM embed_after-now()) FROM knowledge_file_vectors"
        )
        assert delay - 5 < seconds <= delay
    desk.pin = "new"
    desk.server.failure = None
    await desk.step()
    assert (await desk.files())[PHOTO]["embedding"] == "ready"


@pytest.mark.asyncio
async def test_500_only_final_when_peers_work(desk):
    desk.server.failure = 500
    for _ in range(3):
        await desk.step()
        await desk.retry()
    assert not (await desk.rows())[0]["final"]
    desk.server.failure = None
    await desk.step()
    await desk.push({"knowledge/b.jpg": picture("blue")})
    desk.server.failure = 500
    for n in range(1, 4):
        await desk.step()
        [bad] = [r for r in await desk.rows() if r["embed_error"]]
        assert bad["embed_attempts"] == n and bad["final"] == (n == 3)
        await desk.retry()
    await desk.step()
    assert len(desk.server.calls) == 7


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 413, 422])
async def test_model_refusals(desk, status, monkeypatch):
    if status != 413:
        await desk.step()
    await desk.push({"knowledge/b.jpg": picture("blue")})
    monkeypatch.setattr(desk.server, "_embed", lambda *_: (status, {"error": "secret"}))
    await desk.step()
    assert (await desk.files())["knowledge/b.jpg"] == {
        "embedding": "failed",
        "error": "The picture model refused this picture",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["ignores", "swapped"])
async def test_valid_shaped_answers_are_the_admin_probes_job(desk, failure):
    # A single solid-colour picture can legitimately yield a constant grid.
    desk.server.failure = failure
    await desk.step()
    assert len(desk.server.calls) == 1
    assert (await desk.files())[PHOTO]["embedding"] == "ready"


@pytest.mark.asyncio
async def test_usage_once_for_picture_query_refusal_and_no_tokens(desk, monkeypatch):
    async with desk.pool.acquire() as conn, conn.transaction():
        await conn.execute(
            (VECTOR_MIGRATIONS.parent / "audit/0002_usage_events.sql").read_text()
        )
    desk.index = replace(
        desk.index, usage_ledger=UsageLedger(desk.pool, UsageRates(None))
    )
    await desk.step()
    service = await knowledge_index.build_kb_picture_service(desk.index)
    assert len(await service.embed_query("red")) == 4096
    desk.server.failure = "refuses"
    await desk.push({"knowledge/no.jpg": picture("lime")})
    await desk.step()
    desk.server.failure = None
    normal = desk.server._embed

    def no_usage(*args):
        status, body = normal(*args)
        body.pop("usage")
        return status, body

    monkeypatch.setattr(desk.server, "_embed", no_usage)
    await desk.push({"knowledge/also.jpg": picture("white")})
    await desk.step()
    await service.embed_query("blue")

    def charged_refusal(*args):
        normal(*args)
        return 422, {"error": "refused", "usage": {"total_tokens": 23}}

    monkeypatch.setattr(desk.server, "_embed", charged_refusal)
    await desk.push({"knowledge/charged.jpg": picture("yellow")})
    await desk.step()
    rows = await desk.pool.fetch(
        "SELECT *, details->>'via' AS via FROM usage_events ORDER BY id"
    )
    assert len(rows) == len(desk.server.calls) == 6
    assert [r["unit"] for r in rows] == [
        "prompt-token",
        "prompt-token",
        "picture",
        "picture",
        "query",
        "prompt-token",
    ]
    assert rows[0]["project_id"] == HOME and rows[1]["via"] == "kb_picture_query"
    assert all(r["resource"] == "palette" for r in rows)
    assert [r["quantity"] for r in rows] == [1, 1, 1, 1, 1, 23]


@pytest.mark.asyncio
async def test_bell_and_shutdown_during_child(desk, monkeypatch):
    from orchestrator.application.background_tasks import BACKGROUND_TASK_SHUTDOWN_ORDER

    assert "kb_picture_embedder" in BACKGROUND_TASK_SHUTDOWN_ORDER
    worker_loop = desk.worker
    shutdown = asyncio.Event()
    spawned = asyncio.Event()
    create = asyncio.create_subprocess_exec
    children = []

    async def hang(*args, **kwargs):
        assert kwargs["env"] == {}
        child = await create(args[0], "-c", "import time; time.sleep(120)", **kwargs)
        children.append(child)
        spawned.set()
        return child

    monkeypatch.setattr(asyncio, "create_subprocess_exec", hang)
    desk.pin = None
    worker_loop.wake()
    loop = asyncio.create_task(worker_loop.run(desk.index, desk.budget, shutdown))
    try:
        async with asyncio.timeout(5):
            while desk.people.resolve_default_for_capability.await_count == 0:
                await asyncio.sleep(0.01)
            desk.pin = "palette"
            worker_loop.wake()
            await spawned.wait()
    finally:
        shutdown.set()
        await asyncio.wait_for(loop, 3)
    assert children[0].returncode == -9
    [row] = await desk.rows()
    assert not row["embed_attempts"] and not row["embed_after"]


@pytest.mark.asyncio
async def test_files_after_a_sweep_wake_an_idle_worker(desk):
    stop = asyncio.Event()
    while_idle = asyncio.Event()
    bell = desk.worker.wake
    index = replace(desk.index, wake_picture_embedder=bell)
    original = desk.worker._rest

    async def idle(*args, **kwargs):
        while_idle.set()
        await original(*args, **kwargs)

    await desk.step()
    with patch.object(desk.worker, "_rest", idle):
        loop = asyncio.create_task(desk.worker.run(index, desk.budget, stop))
        try:
            async with asyncio.timeout(8):
                await while_idle.wait()
                desk.forge.push(REPO, {PHOTO: picture("blue")})
                assert (await desk.files())[PHOTO]["embedding"] == "pending"
                await knowledge_index.reindex_project_kb(str(HOME), dependencies=index)
                while (await desk.files())[PHOTO]["embedding"] != "ready":
                    await asyncio.sleep(0.05)
        finally:
            stop.set()
            await loop
    assert len(desk.server.calls) == 2


@pytest.mark.asyncio
async def test_repeated_outage_cannot_mark_the_batch_bad(desk):
    await desk.step()
    desk.server.failure = 500
    await desk.push(
        {"knowledge/a.jpg": picture("lime"), "knowledge/b.png": picture("blue")}
    )
    for _ in range(3):
        for name in ("a.jpg", "b.png"):
            desk.worker.resume_at = 0
            await desk.pool.execute(
                """UPDATE knowledge_file_vectors v SET embed_after=NULL
                FROM knowledge_files f WHERE f.blob_sha=v.blob_sha AND f.path=$1""",
                "knowledge/" + name,
            )
            await desk.step()
    assert len(desk.server.calls) == 7
    assert not any(row["final"] for row in await desk.rows())


@pytest.mark.asyncio
async def test_photograph_has_no_metadata_and_no_upscaling():
    exif = Image.Exif()
    exif[274] = 8
    exif[270] = "private"
    data = picture(size=(100, 50), fmt="JPEG", exif=exif, icc_profile=b"private")
    result = await worker.shrink(data, FileBudget())
    with Image.open(io.BytesIO(result)) as answer:
        assert answer.size == (50, 100)
        assert answer.mode == "RGB" and answer.format == "JPEG"
        assert not answer.getexif() and "icc_profile" not in answer.info
        assert b"private" not in result


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fmt", "mode", "colour"),
    [
        ("JPEG", "L", 128),
        ("JPEG", "CMYK", (0, 255, 255, 0)),
        ("MPO", "RGB", "red"),
        ("PNG", "I;16", 32768),
    ],
)
async def test_camera_and_high_bit_depth_formats(fmt, mode, colour):
    size = (12000, 9000) if mode == "L" else (3300, 2200)
    options = (
        {"save_all": True, "append_images": [Image.new("RGB", (32, 32), "blue")]}
        if fmt == "MPO"
        else {}
    )
    data = picture(colour, size, fmt, mode, **options)
    with Image.open(io.BytesIO(await worker.shrink(data, FileBudget()))) as answer:
        assert answer.mode == "RGB" and answer.width == 1024
        expected = (128, 128, 128) if mode in ("L", "I;16") else (255, 0, 0)
        assert answer.getpixel((0, 0)) == pytest.approx(expected, abs=2)


@pytest.mark.asyncio
async def test_child_time_limit_reaps_the_process(monkeypatch):
    create = asyncio.create_subprocess_exec
    children = []

    async def hang(*args, **kwargs):
        process = await create(args[0], "-c", "import time;time.sleep(60)", **kwargs)
        children.append(process)
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", hang)
    monkeypatch.setattr(worker, "_TIMEOUT", 0.1)
    budget = FileBudget()
    with pytest.raises(worker.BadPicture, match="damaged"):
        await asyncio.wait_for(worker.shrink(picture(), budget), 3)
    assert children[0].returncode == -9 and budget.available == budget.capacity
