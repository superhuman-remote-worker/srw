"""The `charts` skill's Canvas page template (canvas_native_visuals WP2).

One self-contained page, one data slot, no network, house colours with
readable contrast in both themes, and accepted by the Canvas as
``html-interactive``.
"""

from __future__ import annotations

import json
import re
from html.parser import HTMLParser
from pathlib import Path

import pytest

from agent.tools.canvas import data_slot
from orchestrator.services.canvas_files import validate_canvas_bytes

ROOT = Path(__file__).resolve().parents[1]
CHARTS = ROOT / "config" / "skills" / "charts"
TEMPLATE_PATH = CHARTS / "templates" / "chart.html"
SCHEMA_PATH = CHARTS / "templates" / "chart.schema.json"
TEMPLATE = TEMPLATE_PATH.read_text(encoding="utf-8")
SCHEMA = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))

MONTHS = ["2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06"]
FIXTURES = {
    "line": {
        "title": "Dinner held up while lunch fell",
        "kind": "line",
        "x": MONTHS,
        "x_kind": "date",
        "series": [
            {
                "name": "Lunch",
                "values": [38.1, 37.2, 37.9, 38.4, 29.0, None],
                "highlight": True,
            },
            {"name": "Dinner", "values": [52, 51, 53, 54, 55, 54]},
        ],
        "unit": "covers per day",
        "locale": "de-DE",
    },
    "grouped bar": {
        "title": "Q4 beat plan in every channel",
        "kind": "bar",
        "x": ["Restaurant", "Delivery", "Catering"],
        "series": [
            {"name": "Plan", "values": [130, 50, 20]},
            {"name": "Actual", "values": [140, 60, 25], "highlight": True},
        ],
        "unit": "€ thousand",
    },
    "stacked bar": {
        "title": "Delivery grew to a quarter of revenue",
        "kind": "bar",
        "stacked": True,
        "x": ["Q1", "Q2", "Q3", "Q4"],
        "series": [
            {"name": "Restaurant", "values": [120, 135, 128, 140]},
            {"name": "Delivery", "values": [30, 42, 51, 60]},
        ],
        "highlight_x": ["Q4"],
        "source": "Accounting export",
    },
    "area": {
        "title": "Total covers per month",
        "kind": "area",
        "x": MONTHS,
        "x_kind": "date",
        "series": [{"name": "Covers", "values": [2100, 2050, 2200, 2300, 1900, 1850]}],
    },
    "table": {
        "title": "Next week's forecast",
        "kind": "table",
        "x": ["Mon", "Tue", "Wed"],
        "series": [
            {"name": "High", "values": [21, 23, 19]},
            {"name": "Low", "values": [12, 14, 11]},
        ],
        "unit": "°C",
    },
}


class _Page(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.slots = 0
        self.tags: list[tuple[str, dict[str, str | None]]] = []
        self.scripts: list[str] = []
        self.styles: list[str] = []
        self._in: str | None = None

    def handle_starttag(self, tag, attrs):
        attributes = dict(attrs)
        self.tags.append((tag, attributes))
        if tag == "script" and "data-srw-data" in attributes:
            self.slots += 1
        if tag in ("script", "style"):
            self._in = tag

    def handle_endtag(self, tag):
        if tag == self._in:
            self._in = None

    def handle_data(self, data):
        if self._in == "script":
            self.scripts.append(data)
        elif self._in == "style":
            self.styles.append(data)


def _filled(data) -> str:
    return data_slot.stamp_page(
        data_slot.fill_slot(TEMPLATE, data), "skills/charts/templates/chart.html"
    )


@pytest.mark.parametrize("name", sorted(FIXTURES))
def test_every_kind_fills_validates_and_parses(name):
    data = FIXTURES[name]
    assert data_slot.validate_data(data, data_slot.check_schema(SCHEMA, "s")) == []
    page = _filled(data)
    parser = _Page()
    parser.feed(page)
    parser.close()
    assert parser.slots == 1
    assert data_slot.stamp_is_intact(page)


@pytest.mark.parametrize("name", sorted(FIXTURES))
def test_the_canvas_accepts_the_filled_page_as_interactive_html(name):
    page = _filled(FIXTURES[name]).encode("utf-8")
    validated = validate_canvas_bytes(
        "output/charts/x.html", page, requested_renderer="html-interactive"
    )
    assert validated.renderer == "html-interactive"
    assert len(page) < data_slot.MAX_PAGE_BYTES


def test_the_page_loads_nothing_and_needs_no_eval():
    parser = _Page()
    parser.feed(TEMPLATE)
    for tag, attributes in parser.tags:
        assert tag != "link", "no external stylesheet"
        for attribute in ("src", "href", "srcset", "action", "poster"):
            value = attributes.get(attribute)
            assert value is None, f"<{tag} {attribute}> in the template"
    styles = "\n".join(parser.styles)
    assert "@import" not in styles
    assert not re.search(r"url\(\s*['\"]?(https?:|//)", styles)
    script = "\n".join(parser.scripts)
    for banned in (
        "eval(",
        "new Function",
        "Worker(",
        "fetch(",
        "XMLHttpRequest",
        "WebSocket",
        "importScripts",
        "localStorage",
        "innerHTML",
        "document.write",
        'setTimeout("',
        "import(",
    ):
        assert banned not in script, banned
    # The only URL in the page is the SVG namespace, which loads nothing.
    urls = set(re.findall(r"https?://[^\s\"')]+", TEMPLATE))
    assert urls == {"http://www.w3.org/2000/svg"}


def test_the_template_ships_with_an_empty_slot_and_a_version():
    start = TEMPLATE.index("data-srw-data>") + len("data-srw-data>")
    assert TEMPLATE[start : TEMPLATE.index("</script>", start)] == "null"
    assert (
        '<meta name="srw-chart-template" content="charts/templates/chart.html v3">'
        in TEMPLATE
    )
    assert '<meta name="color-scheme" content="light dark">' in TEMPLATE
    assert data_slot.read_stamp(TEMPLATE) is None


def test_the_page_is_keyboard_and_screen_reader_readable():
    assert 'id="plot" class="plot" tabindex="0" role="graphics-document"' in TEMPLATE
    assert 'aria-live="polite"' in TEMPLATE
    assert 'aria-pressed="true">Chart</button>' in TEMPLATE  # Chart | Table switch
    assert "<table" not in TEMPLATE  # built from data
    assert '"ArrowRight"' in TEMPLATE and '"ArrowLeft"' in TEMPLATE
    font_sizes = [int(px) for px in re.findall(r"font(?:-size)?:\s*(\d+)px", TEMPLATE)]
    assert font_sizes and min(font_sizes) >= 12


# ---- colours ---------------------------------------------------------------


def _palette(block: str) -> dict[str, str]:
    return dict(re.findall(r"--([a-z0-9-]+):\s*(#[0-9a-fA-F]{6})", block))


def _themes() -> tuple[dict[str, str], dict[str, str]]:
    style = TEMPLATE[TEMPLATE.index("<style>") : TEMPLATE.index("</style>")]
    light_block = style[style.index(":root {") : style.index("@media")]
    dark_start = style.index("@media (prefers-color-scheme: dark)")
    dark_block = style[dark_start : style.index("}\n}", dark_start)]
    return _palette(light_block), _palette(dark_block)


def _luminance(hex_colour: str) -> float:
    channels = [int(hex_colour[i : i + 2], 16) / 255 for i in (1, 3, 5)]
    linear = [
        c / 12.92 if c <= 0.03928 else ((c + 0.055) / 1.055) ** 2.4 for c in channels
    ]
    return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]


def _contrast(a: str, b: str) -> float:
    la, lb = sorted((_luminance(a), _luminance(b)), reverse=True)
    return (la + 0.05) / (lb + 0.05)


TEXT = ("ink", "muted")
# Marks: the series colours, the highlight and the edge a receded mark keeps.
# The context fill recedes by design; its edge carries the 3:1.
MARKS = ("s1", "s2", "s3", "s4", "s5", "s6", "highlight", "context-edge", "axis")


@pytest.mark.parametrize("theme", ["light", "dark"])
def test_text_and_marks_keep_their_contrast(theme):
    palette = _themes()[0 if theme == "light" else 1]
    background = palette["bg"]
    for key in TEXT:
        assert _contrast(palette[key], background) >= 4.5, (theme, key)
    for key in MARKS:
        assert _contrast(palette[key], background) >= 3.0, (theme, key)


def test_the_light_set_is_the_house_palette():
    """Drift guard, like tests/test_brand_palette.py: the Canvas page and the
    matplotlib charts in reports use the same colours. The one deviation is the
    orange, darkened from #d9822b (2.9:1 on white) to reach 3:1."""
    import ast

    source = (CHARTS / "scripts" / "chartkit.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    colours = next(
        ast.literal_eval(node.value)
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(getattr(t, "id", None) == "COLORS" for t in node.targets)
    )
    cycle = re.search(
        r"axes\.prop_cycle: cycler\('color', \[(.*?)\]\)",
        (CHARTS / "assets" / "srw.mplstyle").read_text(encoding="utf-8"),
    ).group(1)
    house_cycle = ["#" + c.strip().strip("'") for c in cycle.split(",")]
    darkened = {"#d9822b": "#c8741f"}

    light, _ = _themes()
    assert light["ink"] == colours["ink"]
    assert light["muted"] == colours["muted"]
    assert light["context"] == colours["context"]
    assert light["s1"] == colours["accent"]
    assert light["highlight"] == darkened[colours["highlight"]]
    page_cycle = [light[f"s{i}"] for i in range(1, 7)]
    assert page_cycle == [darkened.get(c, c) for c in house_cycle]


# ---- the skill ---------------------------------------------------------------


def test_use_skill_charts_without_a_shell_sends_the_agent_to_the_canvas(tmp_path):
    import shutil

    from agent.core.workspace import WorkspaceManager
    from agent.tools.context import ToolContext
    from agent.tools.workspace.skills import create_skill_tools
    from tests._fs_backend import FilesystemTestBackend

    shutil.copytree(CHARTS, tmp_path / "skills" / "charts")
    manager = WorkspaceManager(
        job_id="charts", base_path=tmp_path, backend=FilesystemTestBackend(tmp_path)
    )
    context = ToolContext(
        workspace_manager=manager,
        config={"_resolved_skills": {"menu": [{"name": "charts"}]}},
    )
    use_skill = create_skill_tools(context)[0]

    out = use_skill.invoke({"skill_name": "charts"})

    assert manager.backend.supports_shell is False
    assert "request_workspace_upgrade" not in out
    assert "[no shell here]" in out
    assert "skills/charts/templates/chart.html" in out


def test_use_skill_still_offers_an_upgrade_for_a_skill_without_a_route(tmp_path):
    from agent.core.workspace import WorkspaceManager
    from agent.tools.context import ToolContext
    from agent.tools.workspace.skills import create_skill_tools
    from tests._fs_backend import FilesystemTestBackend

    skill = tmp_path / "skills" / "word-count"
    (skill / "scripts").mkdir(parents=True)
    (skill / "scripts" / "count.py").write_text("print(1)\n")
    (skill / "SKILL.md").write_text(
        "---\nname: word-count\ndescription: d\n---\n\nBody\n"
    )
    manager = WorkspaceManager(
        job_id="wc", base_path=tmp_path, backend=FilesystemTestBackend(tmp_path)
    )
    context = ToolContext(
        workspace_manager=manager,
        config={"_resolved_skills": {"menu": [{"name": "word-count"}]}},
    )

    out = create_skill_tools(context)[0].invoke({"skill_name": "word-count"})

    assert "request_workspace_upgrade" in out


def test_the_skill_text_has_no_template_blocks_and_no_cdn():
    text = (CHARTS / "SKILL.md").read_text(encoding="utf-8")
    assert "{%" not in text
    assert "<script src" not in text and "https://cdn" not in text
    assert "PNG for chat, the canvas" not in text
    assert "skills/charts/templates/chart.html" in text


def test_set_canvas_names_every_field_of_the_chart_page():
    """A model that skips the skill still finds the fields in the tool, so its
    first call fits (seen on k3d: gpt-5-mini guessed 'categories')."""
    from agent.tools import canvas

    schema = json.loads((CHARTS / "templates" / "chart.schema.json").read_text())
    names = set(schema["properties"]) | set(
        schema["properties"]["series"]["items"]["properties"]
    )
    for name in names:
        assert re.search(rf"\b{name}\b", canvas._DATA_DESCRIPTION), name
    for kind in schema["properties"]["kind"]["enum"]:
        assert f"'{kind}'" in canvas._DATA_DESCRIPTION, kind
    # The singular name read as one value to Opus on camera (demo take 4).
    assert "highlight_x (a list of x values" in canvas._DATA_DESCRIPTION
