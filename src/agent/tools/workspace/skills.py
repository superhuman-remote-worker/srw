"""Skill tools for the Universal Agent (Agent Skills, Slice 2).

``use_skill`` loads a skill's SKILL.md body (Level 2) from the workspace. Skill
directories are materialized at job start under skills/<name>/ by
_deploy_instruction_files. The L1 menu (name + description) is already in the
system prompt; this tool brings the body into context on demand. References
(skills/<name>/references/) are read with read_file; scripts are executed with
run_command on a shell-capable tier. On a lite (virtual) tier use_skill notes
that the scripts need a workspace upgrade first (Slice 4), unless the skill's
frontmatter declares what it does without a shell (``without_shell``), as
``charts`` does for its Canvas route; then the note says the scripts need a
shell and that route does not.

Design: knowledge-base/knowledge/features/agent_skills.md (Slice 2).
"""

import logging
from typing import Any, List

from langchain_core.tools import tool

from agent.tools.context import ToolContext

from shared.runtime.core.expert_skills import TEMPLATES_KEY

from shared.tool_catalog.definitions import (
    SKILL_TOOLS_METADATA as SKILL_TOOLS_METADATA,
)

logger = logging.getLogger(__name__)

#: Frontmatter key: what a script-bearing skill does without a shell, in a
#: short phrase ("a chart on the Canvas: one set_canvas call with ...").
WITHOUT_SHELL_KEY = "without_shell"


def _declared_without_shell_route(skill_md: str) -> str:
    """The skill's ``without_shell`` phrase, or "" (never raises)."""
    try:
        from shared.runtime.core.skill_format import parse_skill_md

        frontmatter, _ = parse_skill_md(skill_md)
    except Exception:
        return ""
    value = frontmatter.get(WITHOUT_SHELL_KEY)
    return " ".join(value.split()) if isinstance(value, str) else ""


def create_skill_tools(context: ToolContext) -> List[Any]:
    """Create skill tools with injected context."""
    if not context.has_workspace():
        raise ValueError("ToolContext must have a workspace_manager for skill tools")

    workspace = context.workspace_manager

    def _script_availability_note(skill_name: str, skill_md: str = "") -> str:
        """When a skill bundles scripts but this tier has no shell, tell the
        agent the scripts can't run here and how to unlock them (Slice 4).

        A skill is script-bearing iff it has a ``scripts/`` directory — a single
        dir-aware ``exists`` probe. The note fires only on a shell-less tier
        (``virtual``); on a sandbox/vm the agent just runs the scripts via
        run_command, so no note. A skill that declares a route without a shell
        (``without_shell``) gets a note that sends the agent down that route
        instead of to an upgrade. Detection must never break use_skill.
        """
        try:
            if getattr(workspace.backend, "supports_shell", True):
                return ""  # has a shell → agent runs scripts directly
            if not workspace.exists(f"skills/{skill_name}/scripts"):
                return ""  # prompt-only skill → nothing to gate
        except Exception:
            return ""
        route = _declared_without_shell_route(skill_md)
        if route:
            return (
                "\n\n---\n"
                "[no shell here] The scripts under "
                f"`skills/{skill_name}/scripts/` need a shell, which this virtual "
                "workspace does not have, so skip the steps that run them. This "
                f"skill also works without them: {route.rstrip('.')}. That route "
                "needs no shell and works here."
            )
        return (
            "\n\n---\n"
            "[scripts need a workspace] This skill bundles runnable scripts under "
            f"`skills/{skill_name}/scripts/`, but you are on a virtual filesystem "
            "with no shell, so they cannot be executed here. The guidance above "
            "still applies without them. To ask for the scripts to be unlocked, "
            "call `request_workspace_upgrade(reason=...)`: a human decides, and "
            "if they approve, a workspace with a shell is provisioned and your "
            "files carry over. Don't count on being resumed afterwards — ask, "
            "then do what you can without the scripts."
        )

    def _skill_header(skill_name: str) -> str:
        """Name the skill and its base directory, as Claude Code's Skill tool
        does. Portable skills refer to their files relative to the skill dir
        (``scripts/with_server.py``), while the agent's tools resolve paths
        against the workspace root."""
        return (
            f"[skill: {skill_name}]\n"
            f"Base directory for this skill: skills/{skill_name}/ — paths in this "
            "skill such as scripts/, references/ or examples/ are relative to it."
        )

    def _body_for_model(skill_name: str, body: str, scoped_skills: Any) -> str:
        """Resolve a framework skill's template blocks against the bound tools.

        A bundled skill may say ``{% if has_tool("generate_image") %}`` or
        ``{% if has_shell %}``. Returned raw, the model reads the syntax and
        the text of both branches, so instructions for tools it does not have
        stand next to the ones for tools it has. The blocks are resolved here,
        at the moment the skill is loaded, because a session's tools change
        between turns (a connector attached, a workspace upgraded).

        Only a body the frozen configuration names as a framework template is
        rendered, and only while the workspace copy still equals the frozen
        one: user-authored text never reaches the renderer (expert_skills.md
        D5), and neither does a file somebody edited in the workspace.
        """
        if "{%" not in body or not isinstance(scoped_skills, dict):
            return body
        if skill_name not in (scoped_skills.get(TEMPLATES_KEY) or ()):
            return body
        files = scoped_skills.get("files")
        frozen = (files.get(skill_name) or {}) if isinstance(files, dict) else {}
        if not isinstance(frozen, dict) or frozen.get("SKILL.md") != body:
            return body
        from shared.runtime.core.loader import render_instruction_content

        return render_instruction_content(
            body,
            list(getattr(context, "_resolved_tool_names", None) or ()),
            origin=f"skill {skill_name!r}",
        )

    @tool
    def use_skill(skill_name: str) -> str:
        """Load a skill: the procedure, templates and scripts for one kind of work.

        Skills are listed in your system prompt under available_skills. When a
        listed skill matches the task or the deliverable you are about to build
        (a PDF report, a chart, a spreadsheet, a slide deck, ...), call this
        first, before you write the code or the file: the skill holds the
        procedure and the bundled templates and scripts you would otherwise
        reinvent. The body appears in your context; the skill's files are in
        the workspace under skills/<name>/. Skills bound as mandatory
        instruction gates (for example
        verify-before-done) are intentionally absent from that optional menu —
        they ride the frozen instructions channel to skills/<name>/SKILL.md and
        are equally loadable here or with read_file at that path. If the skill
        bundles references/ files, read them with read_file as the body directs.

        Args:
            skill_name: The skill's name exactly as shown in the available_skills
                menu, or a gate-required bound skill name (e.g.
                "verify-before-done").

        Returns:
            The SKILL.md body, or a friendly message if the skill is not present.
        """
        scoped_skills = context.config.get("_resolved_skills") or {}
        menu = scoped_skills.get("menu") if isinstance(scoped_skills, dict) else None
        entry = next(
            (
                item
                for item in menu or []
                if isinstance(item, dict) and item.get("name") == skill_name
            ),
            None,
        )
        if entry is None:
            # Bound instruction skills are deliberately absent from the optional
            # menu (filter_bound_skills) and travel via the frozen instructions
            # channel instead. Serving the currently bound names here keeps the
            # advertised loading route satisfiable: the gate nudge directs the
            # model to read_file at the same path, and both record the same
            # versioned read. Anything without a menu entry AND without a live
            # binding stays refused — workspace bytes alone grant nothing.
            bound_names = {
                getattr(item, "skill", None)
                for item in (getattr(context, "_instruction_files", None) or [])
            }
            if skill_name not in bound_names:
                return (
                    f"Skill '{skill_name}' is not available for the current session "
                    "capabilities. Use only skills listed in the current "
                    "available_skills menu, by their exact name."
                )
            if skill_name == "app-guide":
                return (
                    "Skill 'app-guide' is managed by the running SRW product and is "
                    "not loaded from mutable workspace files. Call "
                    "read_product_guide(topic_id='index'), then read the relevant "
                    "logical topic ID it returns."
                )
            skill_md = f"skills/{skill_name}/SKILL.md"
            try:
                if not workspace.exists(skill_md):
                    return (
                        f"Skill '{skill_name}' is required by an instruction gate "
                        f"but was not found in this workspace at '{skill_md}'. It "
                        "is delivered via the instructions channel, not the "
                        "available_skills menu — read it with "
                        f"read_file('{skill_md}') once deployed. If it stays "
                        "missing, report blocked rather than retrying."
                    )
                body = workspace.read_file(skill_md)
                context.record_file_read(skill_md, body)
                # A bound skill is rendered when it is deployed, except in a
                # subagent child: it has no instructions channel and gets the
                # frozen file as it is, so its blocks are resolved here.
                shown = _body_for_model(skill_name, body, scoped_skills)
                return f"{_skill_header(skill_name)}\n\n{shown}{_script_availability_note(skill_name, body)}"
            except Exception as e:  # never raise to the model
                logger.warning("use_skill(%s) failed: %s", skill_name, e)
                return f"Error loading skill '{skill_name}': {e}"
        if (
            entry.get("system_managed") is True
            and entry.get("loader_tool") == "read_product_guide"
            and skill_name == "app-guide"
        ):
            return (
                "Skill 'app-guide' is managed by the running SRW product and is "
                "not loaded from mutable workspace files. Call "
                "read_product_guide(topic_id='index'), then read the relevant "
                "logical topic ID it returns."
            )

        skill_md = f"skills/{skill_name}/SKILL.md"
        try:
            if not workspace.exists(skill_md):
                return (
                    f"Skill '{skill_name}' not found in this workspace. "
                    f"Use only skills listed in the available_skills menu, by their "
                    f"exact name."
                )
            body = workspace.read_file(skill_md)
            # The read that is recorded is the file's own text; what the model
            # gets has the template blocks resolved.
            context.record_file_read(skill_md, body)
            shown = _body_for_model(skill_name, body, scoped_skills)
            return f"{_skill_header(skill_name)}\n\n{shown}{_script_availability_note(skill_name, body)}"
        except Exception as e:  # never raise to the model
            logger.warning("use_skill(%s) failed: %s", skill_name, e)
            return f"Error loading skill '{skill_name}': {e}"

    return [use_skill]
