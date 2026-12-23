"""The agent's own task list, in a session and in a job.

Unlike the phase-based todo tools, these have no phase coupling,
no minimum/maximum constraints, and no archiving.
"""

import logging
from typing import Any, Dict, List, Literal

from langchain_core.tools import tool

from agent.tools.context import ToolContext

from shared.tool_catalog.definitions import (
    SESSION_TASK_METADATA as SESSION_TASK_METADATA,
)

logger = logging.getLogger(__name__)


def get_session_task_metadata() -> Dict[str, Dict[str, Any]]:
    """Return tool metadata for registry registration."""
    return SESSION_TASK_METADATA


def create_session_task_tools(context: ToolContext) -> List[Any]:
    """Create the task list tools with injected context."""
    task_mgr = context.session_task_manager
    if not task_mgr:
        raise ValueError("ToolContext must have a session_task_manager for task tools")

    @tool
    async def task_add(
        description: str, priority: Literal["high", "medium", "low"] = "medium"
    ) -> str:
        """Add a task to your task list.

        Use this to organize your work into discrete steps the user can
        follow. The list appears in the UI as a checklist.

        Args:
            description: What needs to be done (e.g., "Refactor auth middleware")
            priority: "high", "medium", or "low" (default: "medium")

        Returns:
            Confirmation with task ID and current task list.
        """
        if not description.strip():
            return "Error: description cannot be empty."
        # Backstop for non-LLM callers; the Literal above stops the model from
        # getting here. Kept silent (rather than an error) to preserve existing
        # behaviour for anything already relying on the coercion.
        if priority not in ("high", "medium", "low"):
            priority = "medium"
        task = await task_mgr.add(description.strip(), priority)
        return f"Added {task.id}: {task.description}\n\n{task_mgr.format_for_display()}"

    @tool
    async def task_complete(task_id: str, notes: str = "") -> str:
        """Mark a task on your list as completed.

        Args:
            task_id: The task ID (e.g., "task_1")
            notes: Optional completion notes

        Returns:
            Updated task list, or error if task not found.
        """
        task = await task_mgr.complete(task_id.strip(), notes.strip())
        if not task:
            return f"Error: task '{task_id}' not found or already completed."
        return f"Completed {task.id}: {task.description}\n\n{task_mgr.format_for_display()}"

    @tool
    async def task_list() -> str:
        """List all your tasks with their status.

        Returns:
            Formatted task list showing pending, in-progress, and completed items.
        """
        return task_mgr.format_for_display()

    return [task_add, task_complete, task_list]
