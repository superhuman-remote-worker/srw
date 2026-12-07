"""``set_canvas`` fills a page's data slot (canvas_native_visuals part 1, WP2).

The template comes from a skill, the page goes under ``output/charts/``, the
data is escaped JSON in the one slot, and a stamp lets a refill go ahead only
while the page is exactly what ``set_canvas`` wrote.
"""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from agent.api.orchestrator_client import CanvasSetResult
from agent.core.workspace import WorkspaceManager
from agent.tools.canvas import (
    _SetBrowserCanvasArguments,
    _SetFileCanvasArguments,
    _SetLiveBrowserCanvasArguments,
    _SetLiveCanvasArguments,
    create_canvas_tools,
)
from agent.tools.canvas import data_slot
from agent.tools.context import ToolContext
from agent.tools.workspace.files import create_file_tools
from tests._fs_backend import FilesystemTestBackend

ROOT = Path(__file__).resolve().parents[1]
CHARTS = ROOT / "config" / "skills" / "charts"
TEMPLATE = "skills/charts/templates/chart.html"
PAGE = "output/charts/lunch.html"

DATA: dict[str, Any] = {
    "title": "Weekday lunch fell by a quarter from June",
    "kind": "bar",
    "x": ["May", "Jun"],
    "series": [{"name": "Lunch", "values": [37.6, 27.9]}],
    "unit": "covers per day",
}


@pytest.fixture(autouse=True)
def _canvas_internal_service_auth(monkeypatch):
    monkeypatch.setenv("MCP_INTERNAL_KEY", "canvas-test-key")


class _CanvasClient:
    def __init__(self, calls: list[dict[str, Any]]):
        self.calls = calls

    async def set_thread_canvas(self, thread_id: str, payload: dict[str, Any]):
        self.calls.append(payload)
        state = {
            "canvas_id": "main",
            "source": {"type": "workspace_file", "path": payload.get("path")},
            "title": "Chart",
            "renderer": payload.get("renderer"),
            "editable": payload.get("editable"),
            "alt_text": None,
            "presentation_revision": len(self.calls),
            "source_version": "sha256:x",
            "status": "ready",
            "capabilities": {"can_edit": False},
            "updated_at": "2026-11-29T10:00:00Z",
        }
        return CanvasSetResult(state=state, changed=True)

    async def close(self):
        return None


@pytest.fixture
def sent(monkeypatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        "agent.tools.canvas._new_orchestrator_client",
        lambda config_name, *, user_id=None: _CanvasClient(calls),
    )
    return calls


@pytest.fixture
def root(tmp_path) -> Path:
    workspace = tmp_path / "ws"
    shutil.copytree(CHARTS, workspace / "skills" / "charts")
    return workspace


def _context(root: Path, snapshots: list[str] | None = None) -> ToolContext:
    manager = WorkspaceManager(
        job_id="canvas-fill", base_path=root, backend=FilesystemTestBackend(root)
    )
    context = ToolContext(
        workspace_manager=manager,
        _thread_id="thread-1",
        user_id="user-1",
        config={"agent_id": "persistent-test"},
    )
    if snapshots is not None:
        context._snapshot_callback = snapshots.append
    return context


def _set_canvas(context: ToolContext):
    return next(t for t in create_canvas_tools(context) if t.name == "set_canvas")


async def _fill(context: ToolContext, **args: Any):
    call = {"source_type": "workspace_file", "path": PAGE, **args}
    return await _set_canvas(context).ainvoke(call)


def _slot_json(page: str) -> Any:
    start = page.index("data-srw-data>") + len("data-srw-data>")
    return json.loads(page[start : page.index("</script>", start)])


# ---- the fill -------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_fill_from_the_template_writes_the_page_and_presents_it(root, sent):
    snapshots: list[str] = []
    context = _context(root, snapshots)

    result = await _fill(context, template=TEMPLATE, data=DATA)

    page = (root / PAGE).read_text(encoding="utf-8")
    assert _slot_json(page) == DATA
    assert data_slot.stamp_is_intact(page)
    assert data_slot.read_stamp(page).template == TEMPLATE
    assert sent == [
        {
            "source_type": "workspace_file",
            "path": PAGE,
            "renderer": "html-interactive",
            "editable": False,
        }
    ]
    assert result["page_written"] == PAGE
    assert result["source"] == {"type": "workspace_file", "path": PAGE}
    # The undo snapshot, and the agent's own write needs no fresh read.
    assert snapshots == [PAGE]
    assert context.recent_read_matches(PAGE, page)


@pytest.mark.asyncio
async def test_refining_the_agents_own_page_is_one_call(root, sent):
    context = _context(root)
    await _fill(context, template=TEMPLATE, data=DATA)

    refined = {**DATA, "kind": "line", "title": "Lunch by month"}
    result = await _fill(context, data=refined)

    page = (root / PAGE).read_text(encoding="utf-8")
    assert _slot_json(page) == refined
    assert data_slot.stamp_is_intact(page)
    assert result["page_written"] == PAGE
    assert len(sent) == 2


@pytest.mark.asyncio
async def test_a_refill_in_a_new_attach_works_through_the_stamp(root, sent):
    await _fill(_context(root), template=TEMPLATE, data=DATA)

    fresh = _context(root)  # a wake builds a new ToolContext: no read record
    result = await _fill(fresh, data={**DATA, "title": "Again"})

    assert result["page_written"] == PAGE
    assert _slot_json((root / PAGE).read_text())["title"] == "Again"


@pytest.mark.asyncio
async def test_a_refill_finds_the_schema_through_the_stamp(root, sent):
    context = _context(root)
    await _fill(context, template=TEMPLATE, data=DATA)
    before = (root / PAGE).read_text()

    result = await _fill(context, data={**DATA, "kind": "pie"})

    assert result.startswith("Error:")
    assert "data.kind" in result
    assert (root / PAGE).read_text() == before


@pytest.mark.asyncio
async def test_data_that_could_close_the_element_round_trips(root, sent):
    hostile = {
        **DATA,
        "title": "</script><script>alert(1)</script>",
        "summary": "<!-- & <script",
        "source": "a > b & c < d",
    }
    await _fill(_context(root), template=TEMPLATE, data=hostile)

    page = (root / PAGE).read_text(encoding="utf-8")
    slot_start = page.index("data-srw-data>") + len("data-srw-data>")
    slot = page[slot_start : page.index("</script>", slot_start)]
    for raw in ("<", ">", "&"):
        assert raw not in slot
    assert _slot_json(page) == hostile


@pytest.mark.asyncio
async def test_a_schema_error_names_its_json_path_and_writes_nothing(root, sent):
    bad = {**DATA, "series": [{"name": "Lunch", "values": [1, "two"]}]}

    result = await _fill(_context(root), template=TEMPLATE, data=bad)

    assert result.startswith("Error:")
    assert "data.series[0].values[1]" in result
    assert not (root / PAGE).exists() and sent == []


@pytest.mark.asyncio
async def test_one_value_where_the_schema_lists_them_is_written_as_a_list(root, sent):
    """Demo take 4: Opus sent ``highlight_x: "Jun 26"`` and was refused on
    camera; the chart page now draws it."""
    data = {**DATA, "highlight_x": "Jun"}

    result = await _fill(_context(root), template=TEMPLATE, data=data)

    assert result["page_written"] == PAGE
    assert _slot_json((root / PAGE).read_text())["highlight_x"] == ["Jun"]
    assert data["highlight_x"] == "Jun"  # the caller's data is not changed


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [{"at": "Jun"}, None])
async def test_a_value_that_is_no_item_of_the_list_is_still_refused(root, sent, value):
    result = await _fill(
        _context(root), template=TEMPLATE, data={**DATA, "highlight_x": value}
    )

    assert result.startswith("Error:")
    assert "data.highlight_x" in result
    assert not (root / PAGE).exists() and sent == []


def test_wrapping_follows_the_schema_into_a_single_series():
    schema = json.loads((CHARTS / "templates" / "chart.schema.json").read_text())
    data = {**DATA, "x": "Jun", "series": {"name": "Lunch", "values": 27.9}}

    wrapped = data_slot.wrap_single_values(data, schema)

    assert wrapped["x"] == ["Jun"]
    assert wrapped["series"] == [{"name": "Lunch", "values": [27.9]}]
    assert data_slot.validate_data(wrapped, schema) == []
    assert data["series"] == {"name": "Lunch", "values": 27.9}


@pytest.mark.asyncio
async def test_unequal_lengths_are_reported_with_both_paths(root, sent):
    bad = {**DATA, "series": [{"name": "Lunch", "values": [1, 2, 3]}]}

    result = await _fill(_context(root), template=TEMPLATE, data=bad)

    assert "data.series[0].values has 3 items, data.x has 2" in result
    assert not (root / PAGE).exists()


# ---- the renderer ----------------------------------------------------------


@pytest.mark.asyncio
async def test_an_explicit_renderer_is_respected(root, sent):
    await _fill(_context(root), template=TEMPLATE, data=DATA, renderer="html")
    assert sent[0]["renderer"] == "html"


@pytest.mark.asyncio
async def test_without_data_set_canvas_is_unchanged(root, sent):
    (root / "output").mkdir()
    (root / "output" / "note.md").write_text("# n\n")
    context = _context(root)

    result = await _set_canvas(context).ainvoke(
        {"source_type": "workspace_file", "path": "output/note.md"}
    )

    assert sent == [
        {
            "source_type": "workspace_file",
            "path": "output/note.md",
            "renderer": "auto",
            "editable": False,
        }
    ]
    assert "page_written" not in result


@pytest.mark.asyncio
async def test_a_fill_can_ask_for_an_editable_page(root, sent):
    await _fill(_context(root), template=TEMPLATE, data=DATA, editable=True)
    assert sent[0]["editable"] is True


# ---- what it may write -------------------------------------------------------


@pytest.mark.asyncio
async def test_a_page_changed_since_it_was_drawn_is_refused_even_after_a_read(
    root, sent
):
    context = _context(root)
    await _fill(context, template=TEMPLATE, data=DATA)
    page = root / PAGE
    edited = page.read_text().replace("<title>Chart</title>", "<title>Mine</title>")
    page.write_text(edited)  # a save on the Canvas
    read_file = next(t for t in create_file_tools(context) if t.name == "read_file")
    read_file.invoke({"path": PAGE})

    result = await _fill(context, data={**DATA, "title": "New"})

    assert result.startswith("Error:") and "was changed since it was drawn" in result
    assert page.read_text() == edited
    assert len(sent) == 1

    elsewhere = await _set_canvas(context).ainvoke(
        {
            "source_type": "workspace_file",
            "path": "output/charts/lunch-2.html",
            "template": TEMPLATE,
            "data": {**DATA, "title": "New"},
        }
    )
    assert elsewhere["page_written"] == "output/charts/lunch-2.html"


@pytest.mark.asyncio
async def test_an_edit_file_change_also_blocks_the_refill(root, sent):
    context = _context(root)
    await _fill(context, template=TEMPLATE, data=DATA)
    edit_file = next(t for t in create_file_tools(context) if t.name == "edit_file")
    out = edit_file.invoke(
        {
            "path": PAGE,
            "old_string": "<title>Chart</title>",
            "new_string": "<title>Edited</title>",
        }
    )
    assert not out.startswith("Error"), out  # no fresh read needed after the fill

    result = await _fill(context, data=DATA)
    assert "was changed since it was drawn" in result


@pytest.mark.asyncio
async def test_a_file_without_the_stamp_is_never_written(root, sent):
    page = root / PAGE
    page.parent.mkdir(parents=True)
    page.write_text("<html><body>mine</body></html>")

    for args in ({"data": DATA}, {"template": TEMPLATE, "data": DATA}):
        result = await _fill(_context(root), **args)
        assert "was not drawn by set_canvas" in result
    assert page.read_text() == "<html><body>mine</body></html>"
    assert sent == []


@pytest.mark.asyncio
async def test_a_refill_needs_a_page_or_a_template(root, sent):
    result = await _fill(_context(root), data=DATA)
    assert "There is no chart page" in result and TEMPLATE in result


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path",
    [
        "output/lunch.html",
        "charts/lunch.html",
        "output/charts/lunch.md",
        "output/charts/../lunch.html",
        "output/charts/./lunch.html",
        "/output/charts/lunch.html",
        "output//charts/lunch.html",
    ],
)
async def test_pages_outside_output_charts_are_refused_before_writing(root, sent, path):
    result = await _set_canvas(_context(root)).ainvoke(
        {
            "source_type": "workspace_file",
            "path": path,
            "template": TEMPLATE,
            "data": DATA,
        }
    )
    assert result.startswith("Error:")
    assert not (root / "output").exists()
    assert sent == []


@pytest.mark.asyncio
async def test_a_symlinked_folder_is_refused_before_writing(root, sent, tmp_path):
    target = root / "cloud" / "shared"
    target.mkdir(parents=True)
    (root / "output").mkdir()
    os.symlink(target, root / "output" / "charts")

    result = await _fill(_context(root), template=TEMPLATE, data=DATA)

    assert "symbolic link" in result
    assert list(target.iterdir()) == []
    assert sent == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("template", "reason"),
    [
        ("cloud/x/chart.html", "under skills/"),
        ("output/charts/other.html", "under skills/"),
        ("skills/charts/templates/missing.html", "not in this workspace"),
        ("skills/charts/SKILL.md", "under skills/"),
    ],
)
async def test_templates_come_only_from_skills(root, sent, template, reason):
    result = await _fill(_context(root), template=template, data=DATA)
    assert result.startswith("Error:") and reason in result
    assert not (root / PAGE).exists()


@pytest.mark.asyncio
async def test_a_page_without_one_slot_is_refused(root, sent):
    templates = root / "skills" / "charts" / "templates"
    (templates / "none.html").write_text("<html><head></head><body></body></html>")
    two = '<script type="application/json" data-srw-data>null</script>'
    (templates / "two.html").write_text(
        f"<html><head></head><body>{two}{two}</body></html>"
    )

    none = await _fill(
        _context(root), template="skills/charts/templates/none.html", data=DATA
    )
    both = await _fill(
        _context(root), template="skills/charts/templates/two.html", data=DATA
    )

    assert "no data slot" in none
    assert "more than one data slot" in both
    assert not (root / PAGE).exists()


@pytest.mark.asyncio
async def test_a_page_over_the_canvas_limit_is_refused_before_writing(root, sent):
    template = root / TEMPLATE
    padded = template.read_text().replace(
        "</style>", "/*" + "x" * data_slot.MAX_PAGE_BYTES + "*/</style>"
    )
    template.write_text(padded)

    result = await _fill(_context(root), template=TEMPLATE, data=DATA)

    assert "Aggregate the data first" in result
    assert not (root / PAGE).exists() and sent == []


@pytest.mark.asyncio
async def test_data_with_nan_is_refused(root, sent):
    bad = {**DATA, "series": [{"name": "Lunch", "values": [float("nan"), 1.0]}]}
    result = await _fill(_context(root), template=TEMPLATE, data=bad)
    assert result.startswith("Error:")
    assert not (root / PAGE).exists()


# ---- the argument models ------------------------------------------------------


@pytest.mark.parametrize(
    "model",
    [
        _SetFileCanvasArguments,
        _SetLiveCanvasArguments,
        _SetBrowserCanvasArguments,
        _SetLiveBrowserCanvasArguments,
    ],
)
def test_every_argument_model_takes_the_fields_only_with_a_file(model):
    schema = model.model_json_schema()
    assert {"template", "data"} <= set(schema["properties"])
    ok = model(source_type="workspace_file", path=PAGE, template=TEMPLATE, data=DATA)
    assert ok.data == DATA
    with pytest.raises(ValidationError, match="template needs data"):
        model(source_type="workspace_file", path=PAGE, template=TEMPLATE)


@pytest.mark.parametrize(
    ("model", "other"),
    [
        (_SetLiveCanvasArguments, {"source_type": "workspace_port", "port": 3000}),
        (
            _SetBrowserCanvasArguments,
            {"source_type": "browser", "browser_id": "current"},
        ),
        (
            _SetLiveBrowserCanvasArguments,
            {"source_type": "workspace_port", "port": 3000},
        ),
        (
            _SetLiveBrowserCanvasArguments,
            {"source_type": "browser", "browser_id": "current"},
        ),
    ],
)
def test_apps_and_the_browser_refuse_the_fields(model, other):
    for extra in ({"data": DATA}, {"template": TEMPLATE, "data": DATA}):
        with pytest.raises(ValidationError):
            model(**other, **extra)


# ---- permissions and the transport ---------------------------------------------


def test_the_fill_runs_without_asking_in_read_only_mode():
    """D6: set_canvas stays bookkeeping; the limits live in the tool."""
    from agent.api.persistent_app import _gate_needed
    from shared.tool_catalog import tool_effect

    assert tool_effect("set_canvas") == "bookkeeping"
    assert _gate_needed("read_only", "set_canvas") is False
    assert _gate_needed("read_only", "write_file") is True


@pytest.mark.asyncio
async def test_a_written_page_announces_a_file_checkpoint(monkeypatch):
    from unittest.mock import AsyncMock, MagicMock
    from types import SimpleNamespace

    import agent.api.persistent_app as pa

    monkeypatch.setattr(pa, "_tool_inflight", False)
    monkeypatch.setattr(pa, "_tool_inflight_calls", set())
    monkeypatch.setattr(
        pa, "_loop_runtime_effect_authority_current", AsyncMock(return_value=True)
    )
    broadcast = MagicMock()
    monkeypatch.setattr(pa, "_broadcast", broadcast)
    monkeypatch.setattr(pa, "_session", SimpleNamespace(turn_count=4))

    def checkpoints() -> int:
        return sum(
            1 for c in broadcast.call_args_list if c.args[0] == "file.checkpoint"
        )

    await pa._loop_on_tool_result("set_canvas", "{'canvas_id': 'main'}", "c1")
    assert checkpoints() == 0
    await pa._loop_on_tool_result(
        "set_canvas",
        "{'canvas_id': 'main', 'page_written': 'output/charts/a.html'}",
        "c2",
    )
    assert checkpoints() == 1
    await pa._loop_on_tool_result(
        "set_canvas", "Error: 'output/charts/a.html' was changed", "c3", is_error=True
    )
    assert checkpoints() == 1
