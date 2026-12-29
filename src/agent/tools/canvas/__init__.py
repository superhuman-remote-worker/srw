"""Dynamic Canvas tools for persistent sessions.

The orchestrator owns source validation, authorization, normalization, and
durable state; these tools are thin delegated-user transport adapters plus
post-commit invalidation.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
from typing import Any, Dict, Literal

from langchain_core.tools import tool
from pydantic import BaseModel, ConfigDict, Field, model_validator

from agent.core.redaction_write_guard import (
    adds_redaction_marker,
    redaction_marker_refusal,
)
from agent.tools.canvas import data_slot
from agent.tools.context import ToolContext

from shared.tool_catalog.definitions import (
    CANVAS_TOOLS_METADATA as CANVAS_TOOLS_METADATA,
)

logger = logging.getLogger(__name__)

_LOGICAL_STATE_FIELDS = (
    "canvas_id",
    "title",
    "renderer",
    "editable",
    "alt_text",
    "presentation_revision",
    "source_version",
    "status",
    "updated_at",
)


_RENDERER_DESCRIPTION = (
    "How the Cockpit shows a file. 'auto' picks by the file; for an .html "
    "with its own scripts, styles or SVG it asks you to choose. Name "
    "'html-interactive' for a chart, a diagram or any page with its own CSS or "
    "script; it runs in a sandbox with no network, so everything must be "
    "inline. 'html' shows a page stripped of its scripts, styles and SVG. A "
    "fill with data uses 'html-interactive' by itself."
)
_TEMPLATE_DESCRIPTION = (
    "workspace_file only, with data: a page template from a skill, under "
    "skills/ (for a chart: 'skills/charts/templates/chart.html'). set_canvas "
    "copies it to path, which must be under output/charts/, fills its data "
    "slot and presents the page. Leave it out to refill the chart page "
    "set_canvas already drew at path."
)
_DATA_DESCRIPTION = (
    "workspace_file only: the JSON object for the page's data slot, in the "
    "fields the skill documents. For the charts template: title (the message "
    "as a sentence), kind ('line', 'bar', 'area' or 'table'), x (the "
    "categories or dates, in order), series ([{name, values}], one number or "
    "null per x); optional summary, stacked (true to stack bars or areas), "
    "x_kind ('category' or 'date'), highlight_x (a list of x values to stand "
    "out), unit, locale, source, and highlight (true on the series that "
    "carries the message). The page is written and shown with "
    "'html-interactive' unless renderer names another."
)


def _template_needs_data(template: str | None, data: Any) -> None:
    if template is not None and data is None:
        raise ValueError("template needs data: pass the data to fill it with")


class _NoCanvasArguments(BaseModel):
    model_config = ConfigDict(extra="forbid")


class _SetFileCanvasArguments(BaseModel):
    """The exact flat file-only schema advertised to persistent agents."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    source_type: Literal["workspace_file"] = Field(
        description="Canvas source kind. The file stage supports 'workspace_file'."
    )
    path: str = Field(
        min_length=1,
        max_length=4096,
        description="Workspace-relative path of the existing file to present.",
    )
    title: str | None = Field(
        default=None,
        min_length=1,
        max_length=200,
        description="Optional descriptive stage title; defaults to the filename.",
    )
    renderer: Literal[
        "auto", "markdown", "text", "html", "html-interactive", "image", "office"
    ] = Field(
        default="auto",
        description=_RENDERER_DESCRIPTION,
    )
    editable: bool = Field(
        default=False,
        description=(
            "Allow coordinated user saves for validated writable text, HTML, "
            "or Office sources. Office editing additionally requires the "
            "deployment's Collabora service; images and read-only workspaces "
            "are rejected."
        ),
    )
    alt_text: str | None = Field(
        default=None,
        min_length=1,
        max_length=1000,
        description=(
            "Concise meaningful alternative text; required for images and not "
            "used for Office documents."
        ),
    )
    template: str | None = Field(
        default=None,
        min_length=1,
        max_length=4096,
        description=_TEMPLATE_DESCRIPTION,
    )
    data: dict[str, Any] | None = Field(
        default=None,
        description=_DATA_DESCRIPTION,
    )

    @model_validator(mode="after")
    def _template_comes_with_data(self) -> "_SetFileCanvasArguments":
        _template_needs_data(self.template, self.data)
        return self


class _SetLiveCanvasArguments(BaseModel):
    """Flat file-or-port schema exposed only by an attested live-app backend."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    source_type: Literal["workspace_file", "workspace_port"] = Field(
        description="Present an existing workspace file or one workspace loopback port."
    )
    path: str | None = Field(
        default=None,
        min_length=1,
        max_length=4096,
        description="Workspace-relative file path; workspace_file only.",
    )
    port: int | None = Field(
        default=None,
        ge=1024,
        le=65535,
        description="Workspace loopback HTTP port; workspace_port only.",
    )
    entry_path: str | None = Field(
        default=None,
        min_length=1,
        max_length=2048,
        description="Absolute application entry path; workspace_port only, defaults to '/'.",
    )
    title: str | None = Field(
        default=None,
        min_length=1,
        max_length=200,
        description="Optional descriptive stage title.",
    )
    renderer: Literal[
        "auto", "markdown", "text", "html", "html-interactive", "image", "office"
    ] = Field(
        default="auto",
        description=_RENDERER_DESCRIPTION + " A live application requires 'auto'.",
    )
    editable: bool = Field(
        default=False,
        description=(
            "Coordinated file editing for validated writable text, HTML, or "
            "Office sources. Office requires Collabora; live applications are "
            "never source-editable."
        ),
    )
    alt_text: str | None = Field(
        default=None,
        min_length=1,
        max_length=1000,
        description=(
            "Meaningful image description; workspace_file only and unused for Office."
        ),
    )
    template: str | None = Field(
        default=None,
        min_length=1,
        max_length=4096,
        description=_TEMPLATE_DESCRIPTION,
    )
    data: dict[str, Any] | None = Field(
        default=None,
        description=_DATA_DESCRIPTION,
    )
    new_app: bool = Field(
        default=False,
        description=(
            "Rotate isolated app storage when unrelated code takes over the same port. "
            "workspace_port only."
        ),
    )

    @model_validator(mode="after")
    def _source_fields_do_not_mix(self) -> "_SetLiveCanvasArguments":
        if self.source_type == "workspace_file":
            if self.path is None:
                raise ValueError("workspace_file requires path")
            if self.port is not None or self.entry_path is not None or self.new_app:
                raise ValueError("workspace_file does not accept live-app fields")
            _template_needs_data(self.template, self.data)
            return self

        if self.port is None:
            raise ValueError("workspace_port requires port")
        if (
            self.path is not None
            or self.alt_text is not None
            or self.template is not None
            or self.data is not None
        ):
            raise ValueError(
                "workspace_port does not accept file fields (path, alt_text, "
                "template, data)"
            )
        if self.renderer != "auto" or self.editable:
            raise ValueError(
                "workspace_port requires renderer='auto' and editable=false"
            )
        return self


class _SetBrowserCanvasArguments(BaseModel):
    """Flat file-or-browser schema exposed by a browser-capable backend."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    source_type: Literal["workspace_file", "browser"] = Field(
        description="Present an existing workspace file or the current shared browser."
    )
    path: str | None = Field(
        default=None,
        min_length=1,
        max_length=4096,
        description="Workspace-relative file path; workspace_file only.",
    )
    browser_id: Literal["current"] | None = Field(
        default=None,
        description=(
            "Browser selector; browser requires 'current' and resolves it at call time."
        ),
    )
    title: str | None = Field(
        default=None,
        min_length=1,
        max_length=200,
        description="Optional descriptive stage title.",
    )
    renderer: Literal[
        "auto", "markdown", "text", "html", "html-interactive", "image", "office"
    ] = Field(
        default="auto",
        description=_RENDERER_DESCRIPTION + " The browser requires 'auto'.",
    )
    editable: bool = Field(
        default=False,
        description=(
            "Coordinated file editing for validated writable text, HTML, or "
            "Office sources. Office requires Collabora; browser presentation "
            "is never editable."
        ),
    )
    alt_text: str | None = Field(
        default=None,
        min_length=1,
        max_length=1000,
        description=(
            "Meaningful image description; workspace_file only and unused for Office."
        ),
    )
    template: str | None = Field(
        default=None,
        min_length=1,
        max_length=4096,
        description=_TEMPLATE_DESCRIPTION,
    )
    data: dict[str, Any] | None = Field(
        default=None,
        description=_DATA_DESCRIPTION,
    )

    @model_validator(mode="after")
    def _source_fields_do_not_mix(self) -> "_SetBrowserCanvasArguments":
        if self.source_type == "workspace_file":
            if self.path is None:
                raise ValueError("workspace_file requires path")
            if self.browser_id is not None:
                raise ValueError("workspace_file does not accept browser fields")
            _template_needs_data(self.template, self.data)
            return self

        if self.browser_id != "current":
            raise ValueError("browser requires browser_id='current'")
        if (
            self.path is not None
            or self.alt_text is not None
            or self.template is not None
            or self.data is not None
        ):
            raise ValueError(
                "browser does not accept file fields (path, alt_text, template, data)"
            )
        if self.renderer != "auto" or self.editable:
            raise ValueError("browser requires renderer='auto' and editable=false")
        return self


class _SetLiveBrowserCanvasArguments(BaseModel):
    """Flat schema exposed by a backend attested for apps and the browser."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    source_type: Literal["workspace_file", "workspace_port", "browser"] = Field(
        description=(
            "Present an existing file, an attested loopback port, or the current browser."
        )
    )
    path: str | None = Field(
        default=None,
        min_length=1,
        max_length=4096,
        description="Workspace-relative file path; workspace_file only.",
    )
    port: int | None = Field(
        default=None,
        ge=1024,
        le=65535,
        description="Workspace loopback HTTP port; workspace_port only.",
    )
    entry_path: str | None = Field(
        default=None,
        min_length=1,
        max_length=2048,
        description="Absolute application entry path; workspace_port only.",
    )
    browser_id: Literal["current"] | None = Field(
        default=None,
        description=(
            "Browser selector; browser requires 'current' and resolves it at call time."
        ),
    )
    title: str | None = Field(
        default=None,
        min_length=1,
        max_length=200,
        description="Optional descriptive stage title.",
    )
    renderer: Literal[
        "auto", "markdown", "text", "html", "html-interactive", "image", "office"
    ] = Field(
        default="auto",
        description=_RENDERER_DESCRIPTION
        + " A live application and the browser require 'auto'.",
    )
    editable: bool = Field(
        default=False,
        description=(
            "Coordinated editing for validated writable text, HTML, or Office "
            "files; Office requires Collabora. Applications and browser are "
            "never editable."
        ),
    )
    alt_text: str | None = Field(
        default=None,
        min_length=1,
        max_length=1000,
        description=(
            "Meaningful image description; workspace_file only and unused for Office."
        ),
    )
    template: str | None = Field(
        default=None,
        min_length=1,
        max_length=4096,
        description=_TEMPLATE_DESCRIPTION,
    )
    data: dict[str, Any] | None = Field(
        default=None,
        description=_DATA_DESCRIPTION,
    )
    new_app: bool = Field(
        default=False,
        description=(
            "Rotate isolated app storage when unrelated code takes over the same port. "
            "workspace_port only."
        ),
    )

    @model_validator(mode="after")
    def _source_fields_do_not_mix(self) -> "_SetLiveBrowserCanvasArguments":
        if self.source_type == "workspace_file":
            if self.path is None:
                raise ValueError("workspace_file requires path")
            if (
                self.port is not None
                or self.entry_path is not None
                or self.browser_id is not None
                or self.new_app
            ):
                raise ValueError("workspace_file does not accept app or browser fields")
            _template_needs_data(self.template, self.data)
            return self

        if self.source_type == "workspace_port":
            if self.port is None:
                raise ValueError("workspace_port requires port")
            if (
                self.path is not None
                or self.alt_text is not None
                or self.template is not None
                or self.data is not None
                or self.browser_id is not None
            ):
                raise ValueError(
                    "workspace_port does not accept file or browser fields"
                )
            if self.renderer != "auto" or self.editable:
                raise ValueError(
                    "workspace_port requires renderer='auto' and editable=false"
                )
            return self

        if self.browser_id != "current":
            raise ValueError("browser requires browser_id='current'")
        if (
            self.path is not None
            or self.port is not None
            or self.entry_path is not None
            or self.alt_text is not None
            or self.template is not None
            or self.data is not None
            or self.new_app
        ):
            raise ValueError("browser does not accept file or live-app fields")
        if self.renderer != "auto" or self.editable:
            raise ValueError("browser requires renderer='auto' and editable=false")
        return self


def _strict_note(renderer: Any, removed: tuple[str, ...]) -> str | None:
    """One fixed sentence from the strict-renderer advisory (part 3)."""
    if not removed:
        return None
    tags = ", ".join(f"<{name}>" for name in removed)
    if renderer == "markdown":
        return (
            f"The Canvas removed {tags} from this Markdown. For a chart or a "
            "designed page, write an .html file and present it with renderer "
            "'html-interactive'."
        )
    return (
        f"The Canvas shows this page as strict HTML, which removed its {tags}. "
        "To show the page as written, call set_canvas again with renderer "
        "'html-interactive' (it has no network, so everything must be inline)."
    )


def get_canvas_metadata() -> Dict[str, Dict[str, Any]]:
    """Return registry metadata for the Canvas category."""
    return CANVAS_TOOLS_METADATA.copy()


def _require_persistent_identity(context: ToolContext) -> tuple[str, str]:
    thread_id = str(context.thread_id or "").strip()
    user_id = str(context.user_id or "").strip()
    if not thread_id or not user_id:
        raise RuntimeError(
            "Canvas tools require a persistent session with an authenticated owner"
        )
    return thread_id, user_id


def _new_orchestrator_client(config_name: str, user_id: str):
    # Lazy import avoids src.api.__init__ -> app -> agent -> tools during registry
    # initialization. Tool invocation happens only after the runtime is built.
    from agent.api.orchestrator_client import create_orchestrator_client_from_env

    return create_orchestrator_client_from_env(
        config_name,
        user_id=user_id,
    )


def _client_for(context: ToolContext, user_id: str):
    return _new_orchestrator_client(
        str(context.config.get("agent_id") or "persistent"), user_id=user_id
    )


async def _close_client(client: Any) -> None:
    """Best-effort cleanup that never masks a request result or committed state."""
    try:
        await client.close()
    except Exception as exc:
        logger.debug("Canvas orchestrator client close failed: %s", exc)


def _event_params(state: dict[str, Any]) -> dict[str, Any]:
    source = state.get("source")
    source_type = source.get("type") if isinstance(source, dict) else None
    params: dict[str, Any] = {
        "canvas_id": state.get("canvas_id", "main"),
        "presentation_revision": state.get("presentation_revision"),
        "updated_at": state.get("updated_at"),
    }
    if source_type:
        params["source_type"] = source_type
    return params


def _logical_canvas_state(state: dict[str, Any]) -> dict[str, Any]:
    """Whitelist the model-facing logical state serialization.

    Public GET legitimately adds a Cockpit ``content_url``. Future viewer or
    proxy fields belong to the browser too, so use a positive allowlist instead
    of stripping only today's URL field.
    """
    logical = {key: state.get(key) for key in _LOGICAL_STATE_FIELDS}
    source = state.get("source")
    if source is None:
        logical["source"] = None
    elif isinstance(source, dict):
        source_type = source.get("type")
        if source_type == "workspace_file":
            allowed_source_fields = ("type", "path")
        elif source_type == "workspace_app":
            # Entry path is logical presentation metadata. Ports, origin
            # generations, route tables, manifests, and internal addresses are
            # deliberately absent from the model-facing result.
            allowed_source_fields = ("type", "entry_path")
        else:
            allowed_source_fields = ("type",)
        logical["source"] = {
            key: source[key] for key in allowed_source_fields if key in source
        }
    else:
        raise RuntimeError("Orchestrator returned an invalid Canvas source")

    capabilities = state.get("capabilities")
    logical["capabilities"] = (
        {
            key: capabilities[key]
            for key in ("can_edit", "can_pop_out", "can_take_control")
            if key in capabilities
        }
        if isinstance(capabilities, dict)
        else {}
    )
    return logical


async def _emit_after_commit(
    context: ToolContext, method: str, state: dict[str, Any]
) -> None:
    callback = context.canvas_event_callback
    if callback is None:
        return
    try:
        result = callback(method, _event_params(state))
        if inspect.isawaitable(result):
            await result
    except Exception as exc:
        # State is already committed. REST reconciliation is authoritative, so
        # event delivery failure must not tell the model the mutation failed.
        logger.warning("Canvas event callback failed after commit: %s", exc)


def _refuse_linked(backend: Any, path: str) -> None:
    checker = getattr(backend, "path_has_symlink", None)
    if checker is not None and checker(path):
        raise data_slot.PageFillRefused(
            f"'{path}' goes through a symbolic link; set_canvas does not write "
            "through links. Nothing was written."
        )


def _write_filled_page(
    context: ToolContext,
    path: str,
    template: str | None,
    data: dict[str, Any],
) -> None:
    """Write ``template`` (or the stamped page already at ``path``) filled
    with ``data`` to ``path``; raise :class:`data_slot.PageFillRefused` with
    the model-facing reason, before anything is written, when it may not.

    Runs without asking in every permission mode (canvas_native_visuals D6),
    so it writes only ``.html`` pages under ``output/charts/`` that do not
    exist yet or that are still exactly as ``set_canvas`` wrote them.
    """
    if not context.has_workspace():
        raise data_slot.PageFillRefused(
            "This session has no workspace to write the chart page into."
        )
    workspace = context.workspace_manager
    backend = workspace.backend
    data_slot.check_page_path(path)
    if template is not None:
        data_slot.check_template_path(template)
    _refuse_linked(backend, path)

    existing: str | None = None
    if workspace.exists(path):
        existing = workspace.read_file(path)
        stamp = data_slot.read_stamp(existing)
        if stamp is None:
            raise data_slot.PageFillRefused(
                f"'{path}' was not drawn by set_canvas (it has no chart-page "
                "stamp), so set_canvas will not write over it. Draw the chart "
                "under a new path, or change the file with edit_file."
            )
        if not data_slot.stamp_is_intact(existing):
            raise data_slot.PageFillRefused(
                f"'{path}' was changed since it was drawn, so set_canvas will "
                "not write over it. Draw the new chart under a new path, or "
                "change the file with edit_file."
            )
        source_template = template or stamp.template
    elif template is None:
        raise data_slot.PageFillRefused(
            f"There is no chart page at '{path}' yet. Pass template (for a "
            "chart: 'skills/charts/templates/chart.html') to draw it."
        )
    else:
        source_template = template
    data_slot.check_template_path(source_template)
    _refuse_linked(backend, source_template)

    if template is not None:
        if not workspace.exists(template):
            raise data_slot.PageFillRefused(
                f"The template '{template}' is not in this workspace. Use the "
                "path the skill names. Nothing was written."
            )
        base = workspace.read_file(template)
    else:
        base = existing or ""

    schema_path = data_slot.schema_path_for(source_template)
    if workspace.exists(schema_path):
        _refuse_linked(backend, schema_path)
        try:
            schema = json.loads(workspace.read_file(schema_path))
        except ValueError as exc:
            raise data_slot.PageFillRefused(
                f"The template's schema {schema_path} is not valid JSON."
            ) from exc
        schema = data_slot.check_schema(schema, schema_path)
        data = data_slot.wrap_single_values(data, schema)
        errors = data_slot.validate_data(data, schema)
        if errors:
            raise data_slot.PageFillRefused(
                "data does not fit the page template; nothing was written. "
                "Fix these and call set_canvas again:\n- " + "\n- ".join(errors)
            )

    page = data_slot.stamp_page(data_slot.fill_slot(base, data), source_template)
    size = len(page.encode("utf-8"))
    if size > data_slot.MAX_PAGE_BYTES:
        raise data_slot.PageFillRefused(
            f"The filled page would be {size:,} bytes, more than the Canvas "
            f"shows ({data_slot.MAX_PAGE_BYTES:,}). Aggregate the data first "
            "(fewer points, totals per period). Nothing was written."
        )
    if adds_redaction_marker(existing, page):
        raise data_slot.PageFillRefused(redaction_marker_refusal(path, "set_canvas"))

    snapshot = getattr(context, "_snapshot_callback", None)
    if snapshot:
        snapshot(path)
    workspace.write_file(path, page)
    # The agent authored every byte, so a later edit_file needs no fresh read.
    context.record_own_write(path, page)


def create_canvas_tools(context: ToolContext) -> list[Any]:
    """Create capability-scoped Canvas tools for a persistent context."""

    # Every Canvas action delegates through an agent-internal orchestrator
    # route. Some Helm modes intentionally omit the generated Secret, so fail
    # registration closed instead of advertising tools that can only return
    # authorization errors. Check presence only; never log or retain the value.
    if not os.getenv("MCP_INTERNAL_KEY", "").strip():
        raise RuntimeError("Canvas internal service authentication is unavailable")

    backend = getattr(context.workspace_manager, "backend", None)
    supports_live_apps = getattr(backend, "supports_canvas_live_apps", False)
    supports_shared_browser = getattr(backend, "supports_canvas_shared_browser", False)
    if supports_live_apps and supports_shared_browser:
        set_arguments = _SetLiveBrowserCanvasArguments
    elif supports_live_apps:
        set_arguments = _SetLiveCanvasArguments
    elif supports_shared_browser:
        set_arguments = _SetBrowserCanvasArguments
    else:
        set_arguments = _SetFileCanvasArguments

    @tool(args_schema=_NoCanvasArguments)
    async def get_canvas() -> dict[str, Any] | None:
        """See what the user's Canvas shows now: its source, renderer and
        whether the user can edit it, or nothing when it is empty.

        Call it before you replace a presentation you did not put there in
        this conversation, or when you are not sure what the user is looking
        at (after a long break, or when they may have closed or changed it).
        """
        thread_id, user_id = _require_persistent_identity(context)
        client = _client_for(context, user_id)
        try:
            state = await client.get_thread_canvas(thread_id)
        finally:
            await _close_client(client)
        return _logical_canvas_state(state) if state is not None else None

    @tool(args_schema=set_arguments)
    async def set_canvas(
        source_type: Literal["workspace_file", "workspace_port", "browser"],
        path: str | None = None,
        title: str | None = None,
        renderer: Literal[
            "auto",
            "markdown",
            "text",
            "html",
            "html-interactive",
            "image",
            "office",
        ] = "auto",
        editable: bool = False,
        alt_text: str | None = None,
        port: int | None = None,
        entry_path: str | None = None,
        browser_id: Literal["current"] | None = None,
        new_app: bool = False,
        template: str | None = None,
        data: dict[str, Any] | None = None,
    ) -> dict[str, Any] | str:
        """Show something on the user's Canvas, the pane beside the chat: a
        workspace file, or where advertised a workspace app or the shared
        browser.

        Use it for something the user should look at or work on: a document,
        an image, a page, a chart. A short answer belongs in the chat, not
        here. It replaces whatever the Canvas shows; when you are not sure
        what that is, call get_canvas first. After you change a presented
        file, call set_canvas again with the same path, or the Canvas keeps
        showing the old version.

        A chart is one call: template, the charts skill's page
        ('skills/charts/templates/chart.html'), and data, the chart's fields;
        set_canvas writes the page under output/charts/ and shows it. To
        change the chart, call again with the same path and new data, without
        template.

        ``browser_id='current'`` resolves at call time; presenting it does
        not take the control baton from a user who already holds it.
        """
        thread_id, user_id = _require_persistent_identity(context)
        page_written = False
        if source_type == "workspace_file":
            if path is None:  # Defensive for direct calls bypassing args_schema.
                raise ValueError("workspace_file requires path")
            if template is not None and data is None:
                return "Error: template needs data: pass the data to fill it with."
            if data is not None:
                try:
                    await asyncio.to_thread(
                        _write_filled_page, context, path, template, data
                    )
                except data_slot.PageFillRefused as refusal:
                    text = str(refusal)
                    return text if text.startswith("Error:") else f"Error: {text}"
                page_written = True
                # Filling a data slot is the explicit request for the page's
                # own script; ``auto`` alone never picks html-interactive.
                if renderer == "auto":
                    renderer = "html-interactive"
            payload: dict[str, Any] = {
                "source_type": source_type,
                "path": path,
                "renderer": renderer,
                "editable": editable,
            }
            if alt_text is not None:
                payload["alt_text"] = alt_text
        elif source_type == "workspace_port":
            if port is None:
                raise ValueError("workspace_port requires port")
            payload = {
                "source_type": source_type,
                "port": port,
                "entry_path": entry_path or "/",
                "renderer": "auto",
                "editable": False,
                "new_app": new_app,
            }
        else:
            if browser_id != "current":
                raise ValueError("browser requires browser_id='current'")
            payload = {
                "source_type": "browser",
                "browser_id": "current",
                "renderer": "auto",
                "editable": False,
            }
        if title is not None:
            payload["title"] = title

        client = _client_for(context, user_id)
        try:
            result = await client.set_thread_canvas(thread_id, payload)
        finally:
            await _close_client(client)
        state = _logical_canvas_state(result.state)
        if result.changed:
            await _emit_after_commit(context, "canvas.updated", state)
        if page_written:
            # Also the transport's cue that a file changed (file.checkpoint).
            state["page_written"] = path
        notes = []
        if getattr(result, "unchanged", False):
            notes.append(
                f"Nothing changed: the Canvas already shows this version of {path} "
                f"with renderer '{state.get('renderer')}'."
            )
        strict_note = _strict_note(
            state.get("renderer"), getattr(result, "strict_removed", ())
        )
        if strict_note:
            notes.append(strict_note)
        if notes:
            state["note"] = " ".join(notes)
        return state

    @tool(args_schema=_NoCanvasArguments)
    async def clear_canvas() -> dict[str, Any] | None:
        """Clear Canvas without deleting or stopping its underlying source."""
        thread_id, user_id = _require_persistent_identity(context)
        client = _client_for(context, user_id)
        try:
            result = await client.clear_thread_canvas(thread_id)
        finally:
            await _close_client(client)
        if result is None:
            return None
        state = _logical_canvas_state(result.state)
        if result.changed:
            await _emit_after_commit(context, "canvas.cleared", state)
        return state

    return [get_canvas, set_canvas, clear_canvas]


__all__ = [
    "CANVAS_TOOLS_METADATA",
    "create_canvas_tools",
    "get_canvas_metadata",
]
