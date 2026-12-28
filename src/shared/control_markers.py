"""Marks that only the framework may set in a conversation.

Text that another agent wrote (a child's report, a message of a running agent)
must not be able to look like one of them.
"""

from __future__ import annotations

import re

_BRACKET_MARKERS = (
    r"PHASE_TRANSITION|SUPERVISOR GUIDANCE|JOB_FINISHED|"
    r"MESSAGE FROM ANOTHER AGENT|MESSAGE NOT READ|phase:[^\]\n]*"
)
_TAG_MARKERS = (
    r"phase_model|expert_workflow|user_persona|available_skills|"
    r"instruction_hierarchy|subagent_report"
)
_CONTROL_MARKER_RE = re.compile(
    rf"\[(?P<bracket>{_BRACKET_MARKERS})\]|<(?P<tag>/?(?:{_TAG_MARKERS})\b[^<>\n]*)>",
    re.IGNORECASE,
)


def neutralise_control_markers(text: str) -> str:
    """Rewrite harness control markers to a visibly quoted form."""
    if not text:
        return text

    def _quote(match: re.Match) -> str:
        inner = match.group("bracket")
        if inner is None:
            inner = match.group("tag")
        return f"⟦{inner}⟧"

    return _CONTROL_MARKER_RE.sub(_quote, text)


__all__ = ["neutralise_control_markers"]
