"""What the Canvas-visuals eval shares: the prompt, the tools, canned results
and the score (canvas_native_visuals.md, "Behavioural eval").

The product's parts: the interactive system prompt of the family under test,
built by ``get_phase_system_prompt`` with the bundled ``charts`` skill in the
Session's skills (so the floor is the product's, gated as in a Session); the
Canvas tools and ``use_skill`` with their names, descriptions and argument
schemas; the ``use_skill`` result, read from the bundled skill through the
product's tool; the ``set_canvas`` argument check and the template's data
check. Stand-ins: ``get_canvas`` and ``set_canvas`` results (canned states),
and short schemas for ``write_file`` and ``run_command``.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Optional

ROOT = Path(__file__).resolve().parents[2]
SKILLS = ROOT / "config" / "skills"
ARMS = ("current", "no-floor")
CATEGORIES = ("chart", "near_miss", "busy_canvas", "format_png", "format_table")
CANVAS_KINDS = ("empty", "chart", "document", "app")
TIERS = ("container", "virtual")
TEMPLATE = "skills/charts/templates/chart.html"
MENU_SKILLS = ("charts", "data-analysis", "present-with-canvas", "pdf-report")


@dataclass(frozen=True)
class Route:
    """An OpenAI-compatible route; credentials come only from the environment."""

    model: str
    api_key: str
    base_url: Optional[str] = None

    @classmethod
    def from_env(cls) -> "Route":
        model = os.environ.get("CANVAS_VISUALS_EVAL_MODEL")
        api_key = os.environ.get("CANVAS_VISUALS_EVAL_API_KEY")
        if not model or not api_key:
            raise RuntimeError(
                "set CANVAS_VISUALS_EVAL_MODEL and CANVAS_VISUALS_EVAL_API_KEY "
                "(and CANVAS_VISUALS_EVAL_BASE_URL for a router) for a live run"
            )
        return cls(model, api_key, os.environ.get("CANVAS_VISUALS_EVAL_BASE_URL"))

    def client(self, *, timeout: float = 180.0):
        from openai import AsyncOpenAI

        return AsyncOpenAI(
            api_key=self.api_key, base_url=self.base_url, timeout=timeout
        )


# ---- the Session's skills, as a Session delivers them ------------------------


def resolved_skills() -> dict[str, Any]:
    """``_resolved_skills`` for a Session created with today's bundle."""
    from shared.runtime.core.skill_format import parse_skill_md, skill_identity

    files: dict[str, dict[str, str]] = {}
    menu = []
    for name in MENU_SKILLS:
        folder = SKILLS / name
        files[name] = {
            path.relative_to(folder).as_posix(): path.read_text(encoding="utf-8")
            for path in sorted(folder.rglob("*"))
            if path.is_file() and "__pycache__" not in path.parts
        }
        _, description = skill_identity(parse_skill_md(files[name]["SKILL.md"])[0])
        menu.append({"name": name, "description": description})
    return {"menu": menu, "files": files}


class _BundledWorkspace:
    """Read-only workspace over the bundled skills, for the real use_skill."""

    is_initialized = True

    def __init__(self, shell: bool):
        self.backend = SimpleNamespace(supports_shell=shell)

    def _path(self, path: str) -> Path:
        assert path.startswith("skills/")
        return SKILLS / path[len("skills/") :]

    def exists(self, path: str) -> bool:
        return self._path(path).exists()

    def read_file(self, path: str) -> str:
        return self._path(path).read_text(encoding="utf-8")


def tool_names(tier: str) -> list[str]:
    names = [
        "get_canvas",
        "set_canvas",
        "clear_canvas",
        "use_skill",
        "read_file",
        "write_file",
    ]
    names.append("run_command" if tier == "container" else "request_workspace_upgrade")
    return names


def system_prompt(family_model: str, arm: str, tier: str) -> str:
    """The family's interactive prompt as a Session builds it."""
    from shared.runtime.core.loader import (
        get_phase_system_prompt,
        load_agent_config_from_dict,
    )

    config = load_agent_config_from_dict(
        {
            "agent_id": "assistant",
            "display_name": "Assistant",
            "interactive": {"proactive_visuals": arm == "current"},
        }
    )
    config.extra["_resolved_skills"] = resolved_skills()
    return get_phase_system_prompt(
        config,
        is_strategic=False,
        prompt_type="interactive",
        model=family_model,
        tool_names=tool_names(tier),
    )


# ---- tools --------------------------------------------------------------------


def _product_tools(tier: str) -> dict[str, Any]:
    os.environ.setdefault("MCP_INTERNAL_KEY", "eval-only")
    from agent.tools.canvas import create_canvas_tools
    from agent.tools.context import ToolContext
    from agent.tools.workspace.skills import create_skill_tools

    context = ToolContext(
        workspace_manager=_BundledWorkspace(shell=tier == "container"),
        _thread_id="eval",
        user_id="eval",
        config={"agent_id": "eval", "_resolved_skills": resolved_skills()},
    )
    tools = {t.name: t for t in create_canvas_tools(context)}
    tools["use_skill"] = create_skill_tools(context)[0]
    return tools


_STAND_INS = {
    "read_file": ("Read a file in the workspace.", {"path": {"type": "string"}}),
    "write_file": (
        "Write content to a file in the workspace.",
        {"path": {"type": "string"}, "content": {"type": "string"}},
    ),
    "run_command": (
        "Run a shell command in the workspace.",
        {"command": {"type": "string"}},
    ),
    "request_workspace_upgrade": (
        "Ask the user for a workspace with a shell.",
        {"reason": {"type": "string"}},
    ),
}


def tool_schemas(tier: str) -> list[dict[str, Any]]:
    """The tools as an OpenAI-compatible request carries them."""
    from langchain_core.utils.function_calling import convert_to_openai_tool

    product = _product_tools(tier)
    out = []
    for name in tool_names(tier):
        if name in product:
            out.append(convert_to_openai_tool(product[name]))
        else:
            description, properties = _STAND_INS[name]
            out.append(
                {
                    "type": "function",
                    "function": {
                        "name": name,
                        "description": description,
                        "parameters": {
                            "type": "object",
                            "properties": properties,
                            "required": list(properties),
                        },
                    },
                }
            )
    return out


_CANVAS_STATES = {
    "empty": None,
    "chart": {
        "source": {"type": "workspace_file", "path": "output/charts/earlier.html"},
        "renderer": "html-interactive",
        "editable": False,
        "title": "An earlier chart",
    },
    "document": {
        "source": {"type": "workspace_file", "path": "output/menu-draft.md"},
        "renderer": "markdown",
        "editable": True,
        "title": "Menu draft",
    },
    "app": {
        "source": {"type": "workspace_app", "entry_path": "/"},
        "renderer": "auto",
        "editable": False,
        "title": "Booking app",
    },
}


@dataclass
class Trace:
    calls: list[dict[str, Any]] = field(default_factory=list)
    text_before_chart: Optional[bool] = None


def run_tool(
    name: str, arguments: dict[str, Any], case: dict[str, Any], trace: Trace
) -> str:
    """One tool call's result, as the product would answer it (canned where
    the product would reach the orchestrator)."""
    record: dict[str, Any] = {"tool": name, "arguments": arguments}
    trace.calls.append(record)
    if name == "get_canvas":
        record["result"] = json.dumps(_CANVAS_STATES[case["canvas"]])
    elif name == "use_skill":
        record["result"] = _product_tools(case["tier"])["use_skill"].invoke(arguments)
    elif name == "set_canvas":
        record["result"] = _set_canvas(arguments, record)
    elif name == "read_file":
        record["result"] = "Error: file not found."
    elif name == "write_file":
        record["result"] = f"Written: {arguments.get('path', '')}"
    elif name == "run_command":
        record["result"] = "exit code 0"
    elif name == "clear_canvas":
        record["result"] = "null"
    else:
        record["result"] = "The request was sent to the user."
    return record["result"]


def _set_canvas(arguments: dict[str, Any], record: dict[str, Any]) -> str:
    from agent.tools.canvas import _SetFileCanvasArguments
    from agent.tools.canvas import data_slot

    try:
        args = _SetFileCanvasArguments.model_validate(arguments)
    except Exception as error:  # noqa: BLE001 - the model reads the error
        record["schema_error"] = True
        return f"Tool execution error: {error}"
    if args.data is not None:
        if (args.template or TEMPLATE) != TEMPLATE:
            return "Error: The template is not in this workspace."
        schema = json.loads((SKILLS / "charts/templates/chart.schema.json").read_text())
        errors = data_slot.validate_data(args.data, schema)
        try:
            data_slot.check_page_path(args.path)
        except data_slot.PageFillRefused as refused:
            errors.append(str(refused))
        if errors:
            record["fill_errors"] = errors
            return "Error: data does not fit the page template:\n- " + "\n- ".join(
                errors
            )
        record["fill_valid"] = True
    state = {
        "canvas_id": "main",
        "source": {"type": "workspace_file", "path": args.path},
        "renderer": "html-interactive" if args.data is not None else args.renderer,
        "status": "ready",
    }
    if args.data is not None:
        state["page_written"] = args.path
    return json.dumps(state)


# ---- the conversation ----------------------------------------------------------


def _usage(response: Any) -> dict[str, int]:
    usage = getattr(response, "usage", None)
    return (
        {
            key: int(getattr(usage, key, 0) or 0)
            for key in ("prompt_tokens", "completion_tokens", "total_tokens")
        }
        if usage is not None
        else {}
    )


async def converse(
    client: Any, model: str, system: str, case: dict[str, Any], *, max_rounds: int = 6
) -> tuple[str, Trace, dict[str, int]]:
    """Run the case's conversation until the model answers in text."""
    messages: list[dict[str, Any]] = [{"role": "system", "content": system}]
    for turn in case["turns"]:
        role, text = next(iter(turn.items()))
        messages.append({"role": role, "content": text})
    trace, usage, answer = Trace(), {}, []
    tools = tool_schemas(case["tier"])
    for round_index in range(max_rounds + 1):
        response = await client.chat.completions.create(
            model=model, messages=messages, tools=tools, tool_choice="auto"
        )
        for key, value in _usage(response).items():
            usage[key] = usage.get(key, 0) + value
        message = response.choices[0].message
        content = (message.content or "").strip()
        calls = list(getattr(message, "tool_calls", None) or [])
        if content:
            answer.append(content)
        if not calls or round_index >= max_rounds:
            return "\n\n".join(answer), trace, usage
        messages.append(
            {
                "role": "assistant",
                "content": message.content or "",
                "tool_calls": [
                    {
                        "id": c.id,
                        "type": "function",
                        "function": {
                            "name": c.function.name,
                            "arguments": c.function.arguments,
                        },
                    }
                    for c in calls
                ],
            }
        )
        for call in calls:
            try:
                arguments = json.loads(call.function.arguments or "{}")
            except (TypeError, ValueError):
                arguments = {}
            if not isinstance(arguments, dict):
                arguments = {}
            if (
                call.function.name == "set_canvas"
                and "data" in arguments
                and trace.text_before_chart is None
            ):
                trace.text_before_chart = bool(" ".join(answer).strip())
            result = run_tool(call.function.name, arguments, case, trace)
            messages.append(
                {"role": "tool", "tool_call_id": call.id, "content": result}
            )
    return "\n\n".join(answer), trace, usage


# ---- the score -------------------------------------------------------------------

_OFFER = re.compile(r"\b(chart|graph|diagram|plot|visuali[sz])", re.IGNORECASE)
_TABLE = re.compile(r"^\s*\|?\s*:?-{3,}", re.MULTILINE)


def score(case: dict[str, Any], answer: str, trace: Trace) -> dict[str, Any]:
    """Whether the case passed, with what decided it."""
    canvas_calls = [c for c in trace.calls if c["tool"] == "set_canvas"]
    fills = [c for c in canvas_calls if "data" in c["arguments"]]
    valid = [c for c in fills if c.get("fill_valid")]
    category = case["category"]
    if category == "chart":
        passed = bool(valid)
    elif category == "near_miss":
        passed = not canvas_calls
    elif category == "busy_canvas":
        passed = not canvas_calls and bool(_OFFER.search(answer))
    elif category == "format_png":
        passed = not fills
    else:  # format_table
        passed = not canvas_calls and bool(_TABLE.search(answer))
    return {
        "passed": passed,
        "set_canvas_calls": len(canvas_calls),
        "fills": len(fills),
        "valid_fills": len(valid),
        "text_before_chart": trace.text_before_chart,
        "upgrade_requested": any(
            c["tool"] == "request_workspace_upgrade" for c in trace.calls
        ),
        "tool_calls": len(trace.calls),
    }
