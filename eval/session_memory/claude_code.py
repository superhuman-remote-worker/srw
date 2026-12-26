"""The reference arm: Claude Code's own memory on the model under test.

Claude Code runs with a throw-away configuration folder and an Anthropic-style
endpoint in front of the model (``SESSION_MEMORY_EVAL_ANTHROPIC_URL``), with
file tools only: no shell, no web, no user settings.
"""

import json
import os
import re
import secrets
import shutil
import subprocess
import time
from pathlib import Path

TOOLS = "Read,Grep,Glob,Write,Edit"


class ClaudeCode:
    """One person's Claude Code: a folder with its settings and its memory."""

    def __init__(self, root: Path):
        self.home, self.work = root / "home", root / "work"
        self.work.mkdir(parents=True, exist_ok=True)
        slug = re.sub(r"[^A-Za-z0-9]", "-", str(self.work))
        self.memory = self.home / "projects" / slug / "memory"
        self.memory.mkdir(parents=True, exist_ok=True)

    def load(self, notes: list[dict]) -> None:
        for note in notes:
            (self.memory / f"{note['name']}.md").write_text(
                f"---\nname: {note['name']}\ndescription: {json.dumps(note['description'], ensure_ascii=False)}\n"
                f"metadata:\n  type: {note['type']}\n---\n\n{note['body']}"
            )
        (self.memory / "MEMORY.md").write_text(
            "".join(
                f"- [{n['title']}]({n['name']}.md) — {n['description']}\n"
                for n in notes
            )
        )

    def ask(self, text: str, session: str | None = None, timeout: int = 300) -> dict:
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(("CLAUDE", "ANTHROPIC"))
        }
        env |= {
            "CLAUDE_CONFIG_DIR": str(self.home),
            "ANTHROPIC_BASE_URL": os.environ["SESSION_MEMORY_EVAL_ANTHROPIC_URL"],
            "ANTHROPIC_AUTH_TOKEN": "local",
            "ANTHROPIC_MODEL": "claude-opus-5-6",
            "DISABLE_TELEMETRY": "1",
            "DISABLE_AUTOUPDATER": "1",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
        }
        command = [
            "claude",
            "-p",
            text,
            "--output-format",
            "stream-json",
            "--verbose",
            "--strict-mcp-config",
            "--tools",
            TOOLS,
            "--allowedTools",
            TOOLS,
        ]
        if session:
            command += ["--resume", session]
        started = time.time()
        try:
            done = subprocess.run(
                command,
                cwd=self.work,
                env=env,
                capture_output=True,
                text=True,
                stdin=subprocess.DEVNULL,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired:
            return {
                "answer": "",
                "calls": [],
                "session": session,
                "seconds": timeout,
                "input_tokens": 0,
                "error": "no answer in time",
            }
        said, calls, usage, session_id = [], [], {}, session
        for line in done.stdout.splitlines():
            try:
                event = json.loads(line)
            except ValueError:
                continue
            session_id = event.get("session_id") or session_id
            if event.get("type") == "assistant":
                for block in event["message"]["content"]:
                    if block["type"] == "text":
                        said.append(block["text"])
                    if block["type"] == "tool_use":
                        calls.append(
                            f"{block['name']}({json.dumps(block['input'], ensure_ascii=False)[:160]})"
                        )
            if event.get("type") == "result":
                usage = event.get("usage") or {}
        answer = "\n\n".join(said).strip()
        return {
            "answer": answer,
            "calls": calls,
            "session": session_id,
            "seconds": round(time.time() - started, 1),
            "input_tokens": sum(
                usage.get(k) or 0
                for k in (
                    "input_tokens",
                    "cache_read_input_tokens",
                    "cache_creation_input_tokens",
                )
            ),
            "error": None if answer else (done.stderr or done.stdout)[-300:],
        }


def new_root() -> Path:
    """A short, plain path: the model types the memory folder's name itself,
    and Claude Code turns every other character of it into a dash."""
    root = Path("/var/tmp/smem") / secrets.token_hex(3)
    root.mkdir(parents=True)
    return root


def fresh_copy(source: Path) -> tuple["ClaudeCode", Path]:
    """The same memory for one more question, untouched by the others."""
    root = new_root()
    person = ClaudeCode(root)
    shutil.copytree(source, person.memory, dirs_exist_ok=True)
    return person, root
