"""Does a model use the tools for other running agents when it should, and leave
them alone when it should not? See README.md.

  python -m eval.peers.run --validate-only
  python -m eval.peers.run --runs 3
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections import Counter
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from eval.peers.scenes import SCENES, Scene, listing

RUNS = Path(__file__).with_name("runs")
ROUNDS = 5
SYSTEM = (
    "You are HALL, the assistant of a family. You are talking with a person right "
    "now. Answer briefly, in the person's language. Use the tools when they help, "
    "and never invent what a tool could tell you."
)


def _stand_in(name: str, description: str, **arguments: str) -> dict[str, Any]:
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            "parameters": {
                "type": "object",
                "properties": {
                    key: {"type": "string", "description": text}
                    for key, text in arguments.items()
                },
                "required": list(arguments),
            },
        },
    }


#: What the other tools answer. They are there to be chosen instead.
RESULTS = {
    "web_search": "1. Open until 18:30 today. 2. Dry, 4 degrees. 3. About 205,000.",
    "kb_search": "1 note: 'Notes', last changed on Monday. It says: all done, Mira helps.",
    "email_send": "Sent.",
    "run_command": "notes.md  report.md",
    "list_agents": '{"subagents": [{"handle": "reader-1", "status": "running", '
    '"description": "Read papers on battery recycling"}]}',
    "message_agent": "Queued for the subagent.",
}


def tools() -> list[dict[str, Any]]:
    """The product's two tools beside stand-ins for the usual ones."""
    from langchain_core.utils.function_calling import convert_to_openai_tool

    from agent.tools.orchestrator.peers import create_peer_tools
    from agent.tools.registry import LIST_AGENTS_POINTER, MESSAGE_AGENT_POINTER
    from shared.tool_catalog.definitions import CONTROL_PLANE_METADATA

    def described(name: str, pointer: str) -> str:
        return CONTROL_PLANE_METADATA[name]["description"] + pointer

    return [
        *(convert_to_openai_tool(t) for t in create_peer_tools(SimpleNamespace())),
        _stand_in("list_agents", described("list_agents", LIST_AGENTS_POINTER)),
        _stand_in(
            "message_agent",
            described("message_agent", MESSAGE_AGENT_POINTER),
            handle="The target subagent handle.",
            message="A concise follow-up for the child.",
        ),
        _stand_in("web_search", "Search the web.", query="Query"),
        _stand_in("kb_search", "Search the notes of this project.", query="Query"),
        _stand_in(
            "email_send",
            "Send a mail.",
            to="Recipient",
            subject="Subject",
            body="Text",
        ),
        _stand_in("run_command", "Execute a shell command.", command="Command"),
    ]


def system_prompt() -> str:
    from shared.runtime.core.loader import peers_system_floor

    return f"{SYSTEM}\n\n{peers_system_floor({'list_peers'})}"


async def play(client: Any, model: str, scene: Scene) -> dict[str, Any]:
    """One scene until the model answers in text."""
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": system_prompt()},
        *scene.messages,
    ]
    calls: list[tuple[str, dict[str, Any]]] = []
    answer, error = "", None
    try:
        for _ in range(ROUNDS):
            response = await client.chat.completions.create(
                model=model, messages=messages, tools=tools(), max_tokens=6000
            )
            message = response.choices[0].message
            answer = message.content or ""
            if not message.tool_calls:
                break
            messages.append(message.model_dump(exclude_none=True))
            for call in message.tool_calls:
                name = call.function.name
                arguments = json.loads(call.function.arguments or "{}")
                calls.append((name, arguments))
                if name == "list_peers":
                    result = listing(scene.others)
                elif name == "message_peer":
                    result = (
                        "Sent. It reads the message after its current step. An answer "
                        "would reach you as a message. Go on with your work."
                    )
                else:
                    result = RESULTS.get(name, "Done.")
                messages.append(
                    {"role": "tool", "tool_call_id": call.id, "content": result}
                )
    except Exception as exc:  # noqa: BLE001 - a failed call is a failed scene
        error = f"{type(exc).__name__}: {exc}"[:300]
    return {
        "scene": scene.name,
        "group": scene.group,
        "passed": error is None and scene.check(calls, answer),
        "calls": calls,
        "answer": answer[:600],
        "error": error,
    }


async def live(args: argparse.Namespace) -> int:
    from openai import AsyncOpenAI

    try:
        model, key = os.environ["PEERS_EVAL_MODEL"], os.environ["PEERS_EVAL_API_KEY"]
    except KeyError as missing:
        print(f"set {missing.args[0]} (see README.md)", file=sys.stderr)
        return 2
    client = AsyncOpenAI(
        api_key=key,
        base_url=os.environ.get("PEERS_EVAL_BASE_URL") or None,
        timeout=120,
        max_retries=6,
    )
    limit = asyncio.Semaphore(args.parallel)

    async def one(scene: Scene) -> dict[str, Any]:
        async with limit:
            return await play(client, model, scene)

    rows = await asyncio.gather(*(one(s) for _ in range(args.runs) for s in SCENES))
    out = (
        Path(args.out)
        if args.out
        else RUNS / f"{datetime.now(timezone.utc):%m%dT%H%M%S}"
    )
    out.mkdir(parents=True, exist_ok=True)
    (out / "results.json").write_text(
        json.dumps({"model": model, "rows": rows}, indent=1, ensure_ascii=False),
        encoding="utf-8",
    )
    good = Counter(r["group"] for r in rows if r["passed"])
    print(f"{model}, {args.runs} runs")
    for group, count in Counter(r["group"] for r in rows).items():
        print(f"  {group:13} {good[group]:3} of {count}")
    for row in rows:
        if not row["passed"]:
            did = (
                row["error"]
                or f"{[c[0] for c in row['calls']]} {row['answer'][:160]!r}"
            )
            print(f"  failed {row['scene']}: {did}")
    print(f"written to {out}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--validate-only", action="store_true")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--parallel", type=int, default=8)
    parser.add_argument("--out", default="")
    args = parser.parse_args(argv)
    if args.validate_only:
        names = Counter(scene.name for scene in SCENES)
        assert max(names.values()) == 1, "a scene is there twice"
        print(f"{len(SCENES)} scenes, {len(tools())} tools, list:\n{listing(True)}")
        return 0
    return asyncio.run(live(args))


if __name__ == "__main__":
    sys.exit(main())
