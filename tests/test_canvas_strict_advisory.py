"""The agent learns what strict HTML removed, SVG gets a useful refusal, and
``auto`` asks an opted-in agent to choose a renderer for a scripted page
(canvas_native_visuals part 3, WP4; D5)."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path

import httpx
import pytest

from agent.api.orchestrator_client import (
    CANVAS_STRICT_REMOVED_TAGS,
    CanvasClientError,
    CanvasSetResult,
    OrchestratorClient,
)
from orchestrator.services import canvas_files
from orchestrator.services.canvas_files import (
    MARKDOWN_FORBIDDEN_TAGS,
    STRICT_HTML_FORBIDDEN_TAGS,
    CanvasFileError,
    ValidatedCanvasFile,
    html_needs_renderer,
    strict_removed_tags,
    validate_canvas_bytes,
)
from tests.test_canvas_slice1_backend import (
    NOW,
    THREAD_ID,
    USER_ID,
    _Magic,
    _route_client,
)

ROOT = Path(__file__).resolve().parents[1]
RENDERING = ROOT / "cockpit/src/app/views/canvas/canvas-rendering.ts"
SET_URL = f"/api/internal/persistent/threads/{THREAD_ID}/canvases/main/set"
HEADERS = {"X-Internal-Key": "test-key", "X-MCP-User-Id": USER_ID}
OPT_IN = {**HEADERS, "X-SRW-Canvas-Agent": "html-needs-renderer"}
SCRIPTED = b"<!doctype html><html><head><meta charset=utf-8><style>p{}</style></head><body><svg></svg><script>1</script></body></html>"
PLAIN = b"<!doctype html><html><head><meta charset=utf-8></head><body><p>Hi</p></body></html>"


def _forbid_lists() -> list[set[str]]:
    source = RENDERING.read_text(encoding="utf-8")
    return [
        set(re.findall(r"'([a-z]+)'", block))
        for block in re.findall(r"FORBID_TAGS:\s*\[(.*?)\]", source, re.DOTALL)
    ]


def test_the_closed_lists_mirror_the_cockpits_strict_renderers():
    assert sorted(_forbid_lists(), key=len) == [
        set(MARKDOWN_FORBIDDEN_TAGS),
        set(STRICT_HTML_FORBIDDEN_TAGS),
    ]
    assert CANVAS_STRICT_REMOVED_TAGS == (
        STRICT_HTML_FORBIDDEN_TAGS | MARKDOWN_FORBIDDEN_TAGS
    ) - {"base", "meta"}


def test_the_helper_names_what_a_strict_renderer_removes():
    assert strict_removed_tags(SCRIPTED, "html") == ("script", "style", "svg")
    assert strict_removed_tags(PLAIN, "html") == ()  # meta shows nothing
    assert strict_removed_tags(b"# Chart\n<svg></svg>\n<img src=x>", "markdown") == (
        "img",
        "svg",
    )
    assert strict_removed_tags(SCRIPTED, "html-interactive") == ()
    assert strict_removed_tags(SCRIPTED, "text") == ()


def _html(data: bytes, renderer: str = "html") -> ValidatedCanvasFile:
    return ValidatedCanvasFile(
        path="output/page.html",
        data=data,
        media_type="text/html",
        renderer=renderer,
        source_version="sha256:" + hashlib.sha256(data).hexdigest(),
        last_modified=NOW,
    )


def test_d5_applies_only_to_auto_on_a_scripted_page():
    assert html_needs_renderer(_html(SCRIPTED), "auto")
    assert not html_needs_renderer(_html(PLAIN), "auto")
    assert not html_needs_renderer(_html(SCRIPTED), "html")
    assert not html_needs_renderer(
        _html(SCRIPTED, "html-interactive"), "html-interactive"
    )


# ---- the route -----------------------------------------------------------------


def test_an_opted_in_agent_is_asked_to_choose_and_nothing_is_committed(monkeypatch):
    client, service, _, _ = _route_client(monkeypatch, file=_html(SCRIPTED))

    refused = client.post(
        SET_URL,
        headers=OPT_IN,
        json={"source_type": "workspace_file", "path": "output/page.html"},
    )

    assert refused.status_code == 422
    assert refused.json()["detail"]["code"] == "canvas_html_needs_renderer"
    assert service.record is None


def test_an_older_agent_keeps_strict_html_and_gets_the_advisory(monkeypatch):
    client, service, _, _ = _route_client(monkeypatch, file=_html(SCRIPTED))

    shown = client.post(
        SET_URL,
        headers=HEADERS,
        json={"source_type": "workspace_file", "path": "output/page.html"},
    )

    assert shown.status_code == 200
    assert shown.headers["X-Canvas-Strict-Removed"] == "script,style,svg"
    assert shown.json()["renderer"] == "html"
    assert "strict" not in shown.text and "script" not in shown.text  # body unchanged
    assert service.record is not None


def test_an_explicit_html_still_strips_with_the_advisory(monkeypatch):
    client, _, _, _ = _route_client(monkeypatch, file=_html(SCRIPTED))

    shown = client.post(
        SET_URL,
        headers=OPT_IN,
        json={
            "source_type": "workspace_file",
            "path": "output/page.html",
            "renderer": "html",
        },
    )

    assert shown.status_code == 200
    assert shown.headers["X-Canvas-Strict-Removed"] == "script,style,svg"


def test_a_plain_page_and_an_interactive_page_carry_no_advisory(monkeypatch):
    for file in (_html(PLAIN), _html(SCRIPTED, "html-interactive")):
        client, _, _, _ = _route_client(monkeypatch, file=file)
        shown = client.post(
            SET_URL,
            headers=OPT_IN,
            json={"source_type": "workspace_file", "path": "output/page.html"},
        )
        assert shown.status_code == 200
        assert "X-Canvas-Strict-Removed" not in shown.headers


def test_a_repeated_presentation_is_marked_unchanged(monkeypatch):
    client, service, gateway, _ = _route_client(monkeypatch, file=_html(PLAIN))
    body = {"source_type": "workspace_file", "path": "output/page.html"}

    def unchanged(**extra) -> str | None:
        shown = client.post(SET_URL, headers=OPT_IN, json={**body, **extra})
        assert shown.status_code == 200
        assert shown.headers["X-Canvas-Mutation-Changed"] == "true"
        return shown.headers.get("X-Canvas-Unchanged")

    assert unchanged() is None  # the first time it is new
    assert unchanged() == "true"
    assert service.record.presentation_revision == 2  # the revision still moves
    assert unchanged(title="Report") is None
    assert unchanged(title="Report", editable=True) is None
    assert unchanged(title="Report", editable=True) == "true"
    gateway.file = _html(PLAIN, "html-interactive")
    assert unchanged(title="Report", editable=True) is None
    gateway.file = _html(SCRIPTED, "html-interactive")
    assert unchanged(title="Report", editable=True) is None
    assert unchanged(title="Report", editable=True) == "true"


def test_stored_presentations_are_untouched_by_d5(monkeypatch):
    """Re-materialising passes the recorded renderer, and validation itself
    never refuses: D5 lives only in a new presentation's route."""
    monkeypatch.setattr(canvas_files, "magic", _Magic)
    assert validate_canvas_bytes("output/page.html", SCRIPTED).renderer == "html"
    assert (
        validate_canvas_bytes(
            "output/page.html", SCRIPTED, requested_renderer="html"
        ).renderer
        == "html"
    )


class _SvgMagic:
    @staticmethod
    def from_buffer(data: bytes, mime: bool = False) -> str:
        del data, mime
        return "image/svg+xml"


def test_svg_gets_its_own_refusal(monkeypatch):
    for magic, path in ((_Magic, "output/chart.svg"), (_SvgMagic, "output/chart.png")):
        monkeypatch.setattr(canvas_files, "magic", magic)
        with pytest.raises(CanvasFileError) as caught:
            validate_canvas_bytes(path, b"<svg></svg>", alt_text="A chart")
        assert caught.value.code == "canvas_svg_unsupported"


# ---- the agent ------------------------------------------------------------------


def _client(handler) -> OrchestratorClient:
    client = OrchestratorClient(
        orchestrator_url="http://orchestrator.test",
        pod_ip="127.0.0.1",
        pod_port=8002,
        hostname="agent-test",
        config_name="persistent",
        user_id="user-1",
    )
    client._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return client


@pytest.mark.asyncio
async def test_the_client_opts_in_and_keeps_only_known_tag_names():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            200,
            headers={"X-Canvas-Strict-Removed": "script, style,evil text,svg"},
            json={"canvas_id": "main"},
        )

    client = _client(handler)
    try:
        result = await client.set_thread_canvas("t", {"source_type": "workspace_file"})
    finally:
        await client.close()

    assert seen[0].headers["X-SRW-Canvas-Agent"] == "html-needs-renderer"
    assert result.strict_removed == ("script", "style", "svg")


@pytest.mark.asyncio
@pytest.mark.parametrize(("value", "expected"), [("true", True), (None, False)])
async def test_the_client_reads_the_unchanged_header(value, expected):
    def handler(request: httpx.Request) -> httpx.Response:
        headers = {"X-Canvas-Unchanged": value} if value else {}
        return httpx.Response(200, headers=headers, json={"canvas_id": "main"})

    client = _client(handler)
    try:
        result = await client.set_thread_canvas("t", {"source_type": "workspace_file"})
    finally:
        await client.close()

    assert result.unchanged is expected
    assert result.changed is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("code", "says"),
    [
        (
            "canvas_html_needs_renderer",
            "renderer 'html-interactive' to run it, or 'html'",
        ),
        ("canvas_svg_unsupported", "inline in an .html page"),
    ],
)
async def test_the_new_codes_reach_the_model_as_fixed_sentences(code, says):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(422, json={"detail": {"code": code, "message": "x"}})

    client = _client(handler)
    try:
        with pytest.raises(CanvasClientError) as caught:
            await client.set_thread_canvas("t", {"source_type": "workspace_file"})
    finally:
        await client.close()
    assert caught.value.code == code and says in caught.value.message


@pytest.mark.asyncio
async def test_set_canvas_turns_the_advisory_into_one_sentence(monkeypatch):
    from agent.tools.canvas import create_canvas_tools
    from agent.tools.context import ToolContext

    monkeypatch.setenv("MCP_INTERNAL_KEY", "k")
    state = {
        "canvas_id": "main",
        "source": {"type": "workspace_file", "path": "output/page.html"},
        "renderer": "html",
        "status": "ready",
    }

    class Client:
        async def set_thread_canvas(self, thread_id, payload):
            return CanvasSetResult(
                state=state, changed=True, strict_removed=("script", "svg")
            )

        async def get_thread_canvas(self, thread_id):
            return state

        async def close(self):
            return None

    monkeypatch.setattr(
        "agent.tools.canvas._new_orchestrator_client", lambda *a, **k: Client()
    )
    tools = {
        t.name: t
        for t in create_canvas_tools(
            ToolContext(_thread_id="t", user_id="u", config={"agent_id": "a"})
        )
    }

    shown = await tools["set_canvas"].ainvoke(
        {"source_type": "workspace_file", "path": "output/page.html"}
    )
    looked = await tools["get_canvas"].ainvoke({})

    assert shown["note"] == (
        "The Canvas shows this page as strict HTML, which removed its <script>, "
        "<svg>. To show the page as written, call set_canvas again with renderer "
        "'html-interactive' (it has no network, so everything must be inline)."
    )
    assert "note" not in looked


@pytest.mark.asyncio
async def test_set_canvas_says_when_nothing_changed(monkeypatch):
    from agent.tools.canvas import create_canvas_tools
    from agent.tools.context import ToolContext

    monkeypatch.setenv("MCP_INTERNAL_KEY", "k")
    state = {
        "canvas_id": "main",
        "source": {"type": "workspace_file", "path": "output/page.html"},
        "renderer": "html",
        "status": "ready",
    }
    results = [
        CanvasSetResult(state=state, changed=True),
        CanvasSetResult(state=state, changed=True, unchanged=True),
        CanvasSetResult(
            state=state, changed=True, unchanged=True, strict_removed=("svg",)
        ),
    ]

    class Client:
        async def set_thread_canvas(self, thread_id, payload):
            return results.pop(0)

        async def close(self):
            return None

    monkeypatch.setattr(
        "agent.tools.canvas._new_orchestrator_client", lambda *a, **k: Client()
    )
    set_canvas = next(
        t
        for t in create_canvas_tools(
            ToolContext(_thread_id="t", user_id="u", config={"agent_id": "a"})
        )
        if t.name == "set_canvas"
    )
    call = {"source_type": "workspace_file", "path": "output/page.html"}
    sentence = (
        "Nothing changed: the Canvas already shows this version of "
        "output/page.html with renderer 'html'."
    )

    assert "note" not in await set_canvas.ainvoke(call)
    assert (await set_canvas.ainvoke(call))["note"] == sentence
    both = (await set_canvas.ainvoke(call))["note"]
    assert both.startswith(sentence + " The Canvas shows this page as strict HTML")
