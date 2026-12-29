"""generate_image (image generation WP4): built only from a pinned image
section; saves files with provenance; one image or one numbered contact sheet
back to the model; paid rows reserve against the cap, subscription rows ask the
quota first; one attempt; metered as one audit row."""

from __future__ import annotations

import asyncio
import io
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from PIL import Image

from agent.core.workspace import WorkspaceManager
from agent.tools.context import ToolContext
from agent.tools.image_generation import tool as image_tool
from agent.tools.image_generation.adapters import (
    GeneratedImage,
    ImageCallResult,
    ImageProviderError,
)
from agent.tools.registry import load_tools
from tests._fs_backend import FilesystemTestBackend


def _png(color, size=(64, 48)) -> bytes:
    out = io.BytesIO()
    Image.new("RGB", size, color).save(out, format="PNG")
    return out.getvalue()


RED, BLUE = _png((220, 20, 20)), _png((20, 20, 220))

PAID = {
    "provider": "openai-images",
    "base_url": None,
    "api_key": "sk-secret",
    "model": "gpt-image-2.6-flare",
    "catalog_model": "gpt-image-2.6-flare",
    "ops": ["generate", "edit"],
    "billing": "api",
    "max_paid_images": 3,
}
PROXY = {
    **PAID,
    "model": "gpt-image-2",
    "catalog_model": "gpt-image-2",
    "billing": "subscription",
}


def _workspace(tmp_path) -> WorkspaceManager:
    root = tmp_path / "workspace"
    root.mkdir()
    workspace = WorkspaceManager(
        job_id="00000000-0000-0000-0000-0000000000aa",
        base_path=root,
        backend=FilesystemTestBackend(root),
    )
    workspace.initialize()
    return workspace


def _tool(workspace, section, *, multimodal=True, store=None):
    context = ToolContext(
        workspace_manager=workspace,
        config={"image": section, "multimodal": multimodal},
        postgres_db=store,
    )
    tools = load_tools(["generate_image"], context)
    return {t.name: t for t in tools}.get("generate_image")


def _adapter(images, usage=None, error=None):
    async def call(section, request):
        call.requests.append(request)
        if error is not None:
            raise error
        return ImageCallResult(
            images=[GeneratedImage(data, "image/png") for data in images],
            usage=usage or {"output_image_tokens": 1000},
        )

    call.requests = []
    return call


def _store(ok=True, used=1):
    store = MagicMock()
    store.reserve_image_generation = AsyncMock(return_value=(ok, used))
    store.release_image_generation = AsyncMock()
    return store


def test_no_image_section_means_no_tool(tmp_path):
    context = ToolContext(workspace_manager=_workspace(tmp_path), config={})
    assert load_tools(["generate_image"], context) == []


def test_one_image_is_saved_with_provenance_and_shown(tmp_path, monkeypatch):
    workspace = _workspace(tmp_path)
    adapter = _adapter([RED])
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", adapter)
    store = _store()
    tool = _tool(workspace, PAID, store=store)
    archived = MagicMock()
    with patch("agent.core.archiver.get_archiver", return_value=archived):
        out = asyncio.run(
            tool.ainvoke(
                {"prompt": "A red fox in snow", "path": "output/images/fox.png"}
            )
        )
    assert "output/images/fox.png" in out
    saved = (tmp_path / "workspace/output/images/fox.png").read_bytes()
    stamped = Image.open(io.BytesIO(saved))
    assert stamped.text["parameters"] == "A red fox in snow"
    assert json.loads(stamped.text["srw-provenance"])["model"] == "gpt-image-2.6-flare"
    # The pixels are untouched; only text chunks were added.
    assert stamped.tobytes() == Image.open(io.BytesIO(RED)).tobytes()
    provenance = json.loads(
        (tmp_path / "workspace/.provenance/output/images/fox.png.json").read_text()
    )
    assert provenance["prompt"] == "A red fox in snow"
    assert provenance["model"] == "gpt-image-2.6-flare"
    assert provenance["billing"] == "api"
    assert '<image_data mime_type="image/png">' in out
    assert adapter.requests[0].quality == "low"  # drafts by default
    store.reserve_image_generation.assert_awaited_once_with(
        "job", "00000000-0000-0000-0000-0000000000aa", 1, 3
    )
    kwargs = archived.archive.call_args.kwargs
    assert kwargs["call_type"] == "image_generation"
    meta = kwargs["auxiliary_metadata"]["image_generation"]
    assert meta["count"] == 1 and meta["billing"] == "api"
    assert meta["usage"] == {"output_image_tokens": 1000}
    assert "sk-secret" not in out


def test_several_images_come_back_as_one_numbered_sheet(tmp_path, monkeypatch):
    workspace = _workspace(tmp_path)
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", _adapter([RED, BLUE]))
    tool = _tool(workspace, PAID, store=_store())
    with patch("agent.core.archiver.get_archiver", return_value=None):
        out = asyncio.run(tool.ainvoke({"prompt": "Two foxes", "n": 2}))
    assert "output/images/two-foxes-1.png" in out and "two-foxes-2.png" in out
    assert out.count("<image_data") == 1  # one sheet, not two images
    assert "contact sheet" in out


def test_the_cap_refuses_before_any_provider_call(tmp_path, monkeypatch):
    workspace = _workspace(tmp_path)
    adapter = _adapter([RED])
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", adapter)
    tool = _tool(workspace, PAID, store=_store(ok=False, used=3))
    out = asyncio.run(tool.ainvoke({"prompt": "One more"}))
    assert out.startswith("Error: no image was generated")
    assert "3 of its 3 paid images" in out and "0 left" in out
    assert "have an admin raise the cap" in out
    assert adapter.requests == []


def test_a_request_larger_than_what_is_left_says_how_many_are_left(
    tmp_path, monkeypatch
):
    workspace = _workspace(tmp_path)
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", _adapter([RED]))
    tool = _tool(workspace, PAID, store=_store(ok=False, used=2))
    out = asyncio.run(tool.ainvoke({"prompt": "Two more", "n": 2}))
    assert "2 of its 3 paid images" in out and "1 left" in out
    assert "asked for 2" in out and "at most 1" in out


def test_a_refused_call_gives_the_reservation_back_and_is_not_retried(
    tmp_path, monkeypatch
):
    workspace = _workspace(tmp_path)
    adapter = _adapter([], error=ImageProviderError("auth", "HTTP 401: bad key"))
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", adapter)
    store = _store()
    tool = _tool(workspace, PAID, store=store)
    out = asyncio.run(tool.ainvoke({"prompt": "Something refused"}))
    assert "(auth)" in out
    assert len(adapter.requests) == 1
    store.release_image_generation.assert_awaited_once()


@pytest.mark.parametrize("kind", ["moderation", "timeout", "unavailable", "blocked"])
def test_a_call_that_may_have_been_billed_stays_counted(tmp_path, monkeypatch, kind):
    workspace = _workspace(tmp_path)
    adapter = _adapter([], error=ImageProviderError(kind, "it failed"))
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", adapter)
    store = _store()
    tool = _tool(workspace, PAID, store=store)
    out = asyncio.run(tool.ainvoke({"prompt": "x"}))
    assert f"({kind})" in out
    assert len(adapter.requests) == 1  # never retried
    store.release_image_generation.assert_not_awaited()


def test_not_bound_when_nobody_can_look_at_the_result(tmp_path):
    helper = MagicMock()
    helper.api_key = ""
    (tmp_path / "b").mkdir()
    with patch("agent.services.vision_helper.get_vision_helper", return_value=helper):
        assert _tool(_workspace(tmp_path), PAID, multimodal=False) is None
        helper.api_key = "sk-vision"
        assert _tool(_workspace(tmp_path / "b"), PAID, multimodal=False) is not None


def test_the_subscription_lane_asks_the_quota_and_skips_the_cap(tmp_path, monkeypatch):
    workspace = _workspace(tmp_path)
    adapter = _adapter([RED, BLUE])
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", adapter)
    store = _store()
    tool = _tool(workspace, PROXY, store=store)
    monkeypatch.setattr(
        image_tool, "_proxy_quota_verdict", AsyncMock(return_value={"allowed": True})
    )
    with patch("agent.core.archiver.get_archiver", return_value=None):
        out = asyncio.run(tool.ainvoke({"prompt": "Proxy foxes", "n": 4}))
    assert "subscription" in out
    # The backend draws one image per call: at most 2 calls of one image each.
    assert [r.n for r in adapter.requests] == [1, 1]
    assert "proxy-foxes-1.png" in out and "proxy-foxes-2.png" in out
    assert "Asked for 4, got 2 (a subscription model makes at most 2 per call)" in out
    store.reserve_image_generation.assert_not_awaited()


def test_a_full_subscription_refuses_with_the_reason(tmp_path, monkeypatch):
    workspace = _workspace(tmp_path)
    adapter = _adapter([RED])
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", adapter)
    tool = _tool(workspace, PROXY, store=_store())
    monkeypatch.setattr(
        image_tool,
        "_proxy_quota_verdict",
        AsyncMock(
            return_value={
                "allowed": False,
                "reason": "window_at_threshold",
                "threshold_percent": 80,
                "windows": [{"window": "primary", "used_percent": 91}],
            }
        ),
    )
    out = asyncio.run(tool.ainvoke({"prompt": "Proxy fox"}))
    assert "at or above the 80% image threshold" in out
    assert "primary window 91% used" in out
    assert adapter.requests == []


def test_reference_images_are_read_from_the_workspace_and_fitted(tmp_path, monkeypatch):
    workspace = _workspace(tmp_path)
    big = _png((0, 200, 0), size=(3000, 1500))
    (tmp_path / "workspace/sheet.png").write_bytes(big)
    adapter = _adapter([RED])
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", adapter)
    tool = _tool(workspace, PAID, store=_store())
    with patch("agent.core.archiver.get_archiver", return_value=None):
        asyncio.run(
            tool.ainvoke(
                {"prompt": "Same character, waving", "reference_images": ["sheet.png"]}
            )
        )
    data, mime = adapter.requests[0].references[0]
    assert max(Image.open(io.BytesIO(data)).size) == 2048
    missing = asyncio.run(
        tool.ainvoke({"prompt": "x", "reference_images": ["nope.png"]})
    )
    assert missing.startswith("Error: cannot use reference image nope.png")


def test_a_text_only_model_gets_a_description_marked_unverified(tmp_path, monkeypatch):
    workspace = _workspace(tmp_path)
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", _adapter([RED]))
    helper = MagicMock()
    helper.api_key = "sk-vision"
    helper.describe_image = AsyncMock(return_value="A red square.")
    with patch("agent.services.vision_helper.get_vision_helper", return_value=helper):
        tool = _tool(workspace, PAID, multimodal=False, store=_store())
    with (
        patch("agent.core.archiver.get_archiver", return_value=None),
        patch("agent.services.vision_helper.get_vision_helper", return_value=helper),
    ):
        out = asyncio.run(tool.ainvoke({"prompt": "Red"}))
    assert "<image_data" not in out
    assert "unverified" in out and "A red square." in out


def test_an_existing_file_is_kept_unless_overwrite(tmp_path, monkeypatch):
    workspace = _workspace(tmp_path)
    (tmp_path / "workspace/output/images").mkdir(parents=True)
    (tmp_path / "workspace/output/images/fox.png").write_bytes(BLUE)
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", _adapter([RED]))
    tool = _tool(workspace, PAID, store=_store())
    with patch("agent.core.archiver.get_archiver", return_value=None):
        out = asyncio.run(
            tool.ainvoke({"prompt": "fox", "path": "output/images/fox.png"})
        )
    assert "could not be saved" in out
    assert (tmp_path / "workspace/output/images/fox.png").read_bytes() == BLUE


@pytest.mark.parametrize(
    "path, prompt, count, expected",
    [
        ("", "A fox!", 1, ["output/images/a-fox.png"]),
        ("art/", "Fox", 2, ["art/fox-1.png", "art/fox-2.png"]),
        ("art/hero.jpg", "x", 1, ["art/hero.jpg"]),
    ],
)
def test_target_paths(path, prompt, count, expected):
    assert image_tool._target_paths(path, prompt, count, "image/png") == expected


def _proxy_tool(tmp_path, monkeypatch, adapter, *, store=None):
    monkeypatch.setitem(image_tool.ADAPTERS, "openai-images", adapter)
    monkeypatch.setattr(
        image_tool, "_proxy_quota_verdict", AsyncMock(return_value={"allowed": True})
    )
    return _tool(_workspace(tmp_path), PROXY, store=store or _store())


def test_the_subscription_gets_the_shape_in_the_prompt_and_says_what_came_back(
    tmp_path, monkeypatch
):
    tall = _png((220, 20, 20), size=(1024, 1536))
    adapter = _adapter([tall])
    tool = _proxy_tool(tmp_path, monkeypatch, adapter)
    with patch("agent.core.archiver.get_archiver", return_value=None):
        out = asyncio.run(
            tool.ainvoke(
                {"prompt": "A red fox", "size": "1024x1536", "path": "output/fox.png"}
            )
        )
    sent = adapter.requests[0]
    assert (
        sent.prompt == "A red fox\n\nImage format: vertical portrait, 2:3 aspect ratio."
    )
    assert sent.size == "1024x1536"  # still sent, in case it is ever honoured
    assert "output/fox.png (1024x1536)" in out
    assert "Warning" not in out and "Shape:" not in out  # exactly what was asked
    provenance = json.loads(
        (tmp_path / "workspace/.provenance/output/fox.png.json").read_text()
    )
    assert provenance["prompt"] == "A red fox"
    assert provenance["prompt_sent"] == sent.prompt
    assert provenance["rendered_by"].startswith("not reported")


def test_exact_pixels_the_subscription_cannot_make_are_explained(tmp_path, monkeypatch):
    wide = _png((20, 20, 220), size=(1672, 941))
    tool = _proxy_tool(tmp_path, monkeypatch, _adapter([wide]))
    with patch("agent.core.archiver.get_archiver", return_value=None):
        out = asyncio.run(tool.ainvoke({"prompt": "A train", "size": "1920x1080"}))
    assert "(1672x941)" in out
    assert "Shape: 16:9 as asked for 1920x1080" in out
    assert "resize or crop" in out


def test_a_shape_the_subscription_did_not_draw_is_a_warning(tmp_path, monkeypatch):
    wide = _png((20, 20, 220), size=(1536, 1024))
    tool = _proxy_tool(tmp_path, monkeypatch, _adapter([wide]))
    with patch("agent.core.archiver.get_archiver", return_value=None):
        out = asyncio.run(tool.ainvoke({"prompt": "A tower", "size": "portrait"}))
    assert "Warning: the subscription drew 1536x1024, not the 2:3 shape" in out


def test_a_prompt_with_its_own_shape_is_sent_as_written(tmp_path, monkeypatch):
    adapter = _adapter([RED])
    tool = _proxy_tool(tmp_path, monkeypatch, adapter)
    with patch("agent.core.archiver.get_archiver", return_value=None):
        out = asyncio.run(
            tool.ainvoke({"prompt": "A fox, 4:5 portrait", "size": "1536x1024"})
        )
    assert adapter.requests[0].prompt == "A fox, 4:5 portrait"
    assert "your prompt names its own shape" in out


def test_the_one_image_calls_run_side_by_side(tmp_path, monkeypatch):
    started: list[int] = []
    both = asyncio.Event()

    async def adapter(section, request):
        started.append(request.n)
        if len(started) == 2:
            both.set()
        # Each call waits for the other: sequential calls would time out.
        await asyncio.wait_for(both.wait(), timeout=2)
        return ImageCallResult(images=[GeneratedImage(RED, "image/png")])

    tool = _proxy_tool(tmp_path, monkeypatch, adapter)
    with patch("agent.core.archiver.get_archiver", return_value=None):
        out = asyncio.run(tool.ainvoke({"prompt": "Two foxes", "n": 2}))
    assert started == [1, 1]
    assert "two-foxes-1.png" in out and "two-foxes-2.png" in out
    assert "Asked for" not in out


def test_the_images_that_came_back_are_kept_when_one_call_fails(tmp_path, monkeypatch):
    calls = []

    async def adapter(section, request):
        calls.append(request)
        if len(calls) == 2:
            raise ImageProviderError("moderation", "HTTP 400: moderation_blocked")
        return ImageCallResult(
            images=[GeneratedImage(RED, "image/png")],
            usage={"output_image_tokens": 500},
        )

    tool = _proxy_tool(tmp_path, monkeypatch, adapter)
    archived = MagicMock()
    with patch("agent.core.archiver.get_archiver", return_value=archived):
        out = asyncio.run(tool.ainvoke({"prompt": "Two foxes", "n": 2}))
    assert "Generated 1 image(s)" in out
    assert "1 of 2 calls failed (moderation)" in out
    assert "Asked for 2, got 1" in out
    meta = archived.archive.call_args.kwargs["auxiliary_metadata"]["image_generation"]
    assert meta["count"] == 1 and meta["requested"] == 2


def test_when_every_call_fails_the_first_failure_is_the_answer(tmp_path, monkeypatch):
    adapter = _adapter(
        [], error=ImageProviderError("rate_limit", "HTTP 429: slow down")
    )
    tool = _proxy_tool(tmp_path, monkeypatch, adapter)
    out = asyncio.run(tool.ainvoke({"prompt": "Two foxes", "n": 2}))
    assert out.startswith("Error: no image was generated (rate_limit)")
    assert len(adapter.requests) == 2


def test_the_model_the_reply_names_is_reported_and_recorded(tmp_path, monkeypatch):
    async def adapter(section, request):
        return ImageCallResult(
            images=[GeneratedImage(RED, "image/png")],
            usage={"input_text_tokens": 20, "output_image_tokens": 515},
            reported={"model": "gpt-image-2-codex", "size": "auto"},
        )

    tool = _proxy_tool(tmp_path, monkeypatch, adapter)
    archived = MagicMock()
    with patch("agent.core.archiver.get_archiver", return_value=archived):
        out = asyncio.run(tool.ainvoke({"prompt": "A fox", "path": "output/fox.png"}))
    assert "The provider reports the image was drawn by gpt-image-2-codex." in out
    provenance = json.loads(
        (tmp_path / "workspace/.provenance/output/fox.png.json").read_text()
    )
    assert provenance["rendered_by"] == "gpt-image-2-codex"
    assert provenance["reported_by_provider"] == {
        "model": "gpt-image-2-codex",
        "size": "auto",
    }
    kwargs = archived.archive.call_args.kwargs
    # The audit list shows these instead of "?/?/?".
    assert kwargs["response"].usage_metadata == {
        "input_tokens": 20,
        "output_tokens": 515,
        "total_tokens": 535,
    }
    assert kwargs["auxiliary_metadata"]["image_generation"]["reported"]["model"] == (
        "gpt-image-2-codex"
    )


def test_the_description_says_what_the_subscription_ignores(tmp_path, monkeypatch):
    proxy = _proxy_tool(tmp_path, monkeypatch, _adapter([RED]))
    assert "runs on a ChatGPT subscription" in proxy.description
    assert "quality has no effect" in proxy.description
    (tmp_path / "paid").mkdir()
    paid = _tool(_workspace(tmp_path / "paid"), PAID, store=_store())
    assert "subscription" not in paid.description


def test_a_paid_model_that_changes_the_size_says_so(tmp_path, monkeypatch):
    workspace = _workspace(tmp_path)
    monkeypatch.setitem(
        image_tool.ADAPTERS,
        "openai-images",
        _adapter([_png((220, 20, 20), size=(816, 816))]),
    )
    tool = _tool(workspace, PAID, store=_store())
    with patch("agent.core.archiver.get_archiver", return_value=None):
        out = asyncio.run(tool.ainvoke({"prompt": "An icon", "size": "512x512"}))
    assert "Size: asked for 512x512, the model made 816x816" in out
    assert "Image format" not in out
