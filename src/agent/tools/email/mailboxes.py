"""One set of eight tools over multiple independently authorised mailboxes."""

from __future__ import annotations

import hashlib
import json
from typing import Annotated, Optional

from langchain_core.tools import StructuredTool
from pydantic import Field, WithJsonSchema, create_model

from agent.tools.email.connection import EmailToolError


def multiple_tools(context, binding, build):
    from agent.tools.email.tools import _safe_component

    groups = {}
    previews = {}
    # A connector name can itself end in parentheses. Keep the access label
    # outside the quoted value and expose the same choices on the wire.
    choices = ", ".join(
        f"{c.access} access to {json.dumps(key, ensure_ascii=False)}"
        for key, c in binding.accounts.items()
    )
    for key, conn in binding.accounts.items():
        slug = _safe_component(key) + "-" + hashlib.sha256(key.encode()).hexdigest()[:8]
        groups[key] = {
            tool.name: tool for tool in build(context, conn, binding, slug + "/")
        }
        previews[key] = context.mail_preview

    def choose(mailbox):
        if not mailbox or mailbox not in groups:
            raise EmailToolError(
                f"Choose one mailbox using the exact name in quotes. You have {choices}."
            )
        return mailbox

    def preview(mailbox=None, **args):
        return previews[choose(mailbox)](**args)

    context.mail_preview = preview

    def routed(template):
        name = template.name
        fanout = name in {"email_search", "email_list_folders"}
        hint = (
            "Omit to search all mailboxes." if fanout else "Required for this action."
        )
        schema = create_model(
            name + "WithMailbox",
            __base__=template.args_schema,
            mailbox=(
                Annotated[
                    Optional[str],
                    WithJsonSchema({"type": "string", "enum": list(binding.accounts)}),
                ],
                Field(
                    default=None,
                    description=f"{hint} Use the exact name in quotes. You have {choices}.",
                ),
            ),
        )

        def run(mailbox=None, **args):
            if mailbox is None and fanout:
                return "\n\n".join(
                    f"Mailbox {key}\n{tools[name].invoke(args)}"
                    for key, tools in groups.items()
                )
            try:
                return groups[choose(mailbox)][name].invoke(args)
            except EmailToolError as exc:
                return f"Error: {exc}"

        return StructuredTool.from_function(
            func=run, name=name, description=template.description, args_schema=schema
        )

    return [routed(tool) for tool in next(iter(groups.values())).values()]
