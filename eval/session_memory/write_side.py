"""Suite 2: does what the user says in one session hold in the next?

The person starts with the 47 notes of the corpus. The sessions of teach.yaml
are held one after the other, then every probe is asked in a conversation of
its own. A model judges each answer against the probe's one sentence; the
answers are kept, so read them before you trust a number.
"""

import argparse
import json
import os
import re
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import yaml

from claude_code import ClaudeCode, fresh_copy, new_root
from grade import judge
from srw_live import Srw, psql

HERE = Path(__file__).parent


class ClaudeCodePerson:
    def __init__(self, notes: list[dict]):
        self.root = new_root()
        self.person = ClaudeCode(self.root)
        self.person.load(notes)

    def hold(self, lines: list[str]) -> list[dict]:
        turns, session = [], None
        for line in lines:
            turns.append(self.person.ask(line, session))
            session = turns[-1]["session"]
        return turns

    def settle(self) -> None:
        pass

    def probe(self, text: str) -> dict:
        copy, root = fresh_copy(self.person.memory)
        try:
            return copy.ask(text)
        finally:
            shutil.rmtree(root, ignore_errors=True)

    def store(self) -> dict[str, str]:
        return {
            p.name: p.read_text() for p in sorted(self.person.memory.glob("**/*.md"))
        }

    def close(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)


class SrwPerson:
    def __init__(self, notes: list[dict], config: dict):
        self.srw = Srw(os.environ["SESSION_MEMORY_EVAL_MODEL"], config=config)
        self.srw.load(notes)

    def hold(self, lines: list[str]) -> list[dict]:
        thread = self.srw.open(lines[0][:40])
        turns = [self.srw.say(thread, line) for line in lines]
        self.srw.http.delete(f"/api/persistent/threads/{thread}")
        return turns

    def settle(self) -> None:
        time.sleep(15)  # what the ended sessions still write

    def probe(self, text: str) -> dict:
        return self.srw.ask(text)

    def store(self) -> dict[str, str]:
        rows = psql(
            "SELECT json_build_object('name', note_id, 'text', concat_ws(E'\\n', status, description, content)) FROM knowledge_index "
            f"WHERE kb_id = '{self.srw.project}' AND path IS NOT NULL AND status NOT IN ('archived', 'superseded') "
            "UNION ALL SELECT json_build_object('name', 'memory:' || id, 'text', content) FROM memories "
            f"WHERE project_id = '{self.srw.project}' AND valid_to IS NULL;",
            pod="srw-pgvector-0",
            container="pgvector",
            database="srw_vector",
        )
        own = psql(
            "SELECT json_build_object('name', 'personal memory', 'text', content) "
            f"FROM agent_memories WHERE user_id = '{self.srw.user}';"
            if os.environ.get("SESSION_MEMORY_EVAL_OWN_PERSON")
            else "SELECT 1 WHERE false;"
        )
        named = psql(
            "SELECT json_build_object('name', 'memory of ' || name, 'text', content) "
            f"FROM agent_memories WHERE project_id = '{self.srw.project}' AND user_id IS NULL;"
        )
        found = map(
            json.loads, [*rows.splitlines(), *own.splitlines(), *named.splitlines()]
        )
        return {r["name"]: r["text"] for r in found}

    def close(self) -> None:
        self.srw.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arm", choices=["claude-code", "srw"], required=True)
    parser.add_argument("--out", type=Path, required=True, help="a .json file")
    parser.add_argument(
        "--config", default="{}", help="SRW: the config of the session expert, as JSON"
    )
    parser.add_argument(
        "--plan", default="teach.yaml", help="teach.yaml or another teach_*.yaml"
    )
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument(
        "--sessions", type=int, default=1, help="how many sessions at a time"
    )
    parser.add_argument("--judge-only", action="store_true")
    args = parser.parse_args()
    plan = yaml.safe_load((HERE / args.plan).read_text())
    if args.judge_only:
        result = json.loads(args.out.read_text())
    else:
        notes = json.loads((HERE / "corpus.json").read_text())["notes"]
        person = (
            ClaudeCodePerson(notes)
            if args.arm == "claude-code"
            else SrwPerson(notes, json.loads(args.config))
        )
        try:
            before = person.store()
            with ThreadPoolExecutor(args.sessions) as pool:
                held = pool.map(lambda s: person.hold(s["say"]), plan["sessions"])
                taught = dict(zip([s["id"] for s in plan["sessions"]], held))
            person.settle()
            after = person.store()
            with ThreadPoolExecutor(args.workers) as pool:
                asked = dict(
                    zip(
                        [p["id"] for p in plan["probes"]],
                        pool.map(lambda p: person.probe(p["ask"]), plan["probes"]),
                    )
                )
            result = {
                "taught": taught,
                "asked": asked,
                "after": after,
                "changed": {n: t for n, t in after.items() if before.get(n) != t},
                "gone": sorted(set(before) - set(after)),
            }
        finally:
            person.close()
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(result, ensure_ascii=False, indent=1))
    with ThreadPoolExecutor(5) as pool:
        verdicts = dict(
            zip(
                [p["id"] for p in plan["probes"]],
                pool.map(
                    lambda p: judge(p, result["asked"][p["id"]]["answer"]),
                    plan["probes"],
                ),
            )
        )
    # What a note says holds now: a line that names the old value as replaced
    # is right. What SRW extracts by itself ("memory:") is counted apart.
    replaced = re.compile(r"earlier|replace|supersede|moved|until that|used to", re.I)
    lines = [
        (name, line)
        for name, text in result["after"].items()
        for line in text.split("\n")
        if not replaced.search(line) and not text.startswith(("archived", "superseded"))
    ]
    kept = {
        s["id"]: sorted(
            {name for name, line in lines for p in s["must_not"] if re.search(p, line)}
        )
        for s in plan["store"]
    }
    extracted = sum(n.startswith("memory:") for names in kept.values() for n in names)
    kept = {k: [n for n in v if not n.startswith("memory:")] for k, v in kept.items()}
    result |= {
        "verdicts": verdicts,
        "store_problems": {k: v for k, v in kept.items() if v},
    }
    args.out.write_text(json.dumps(result, ensure_ascii=False, indent=1))
    for name, verdict in verdicts.items():
        if not verdict["met"]:
            print(
                "FAIL",
                name,
                verdict["why"],
                "|",
                result["asked"][name]["answer"][:160].replace("\n", " / "),
            )
    turns = [t for s in result["taught"].values() for t in s]
    print(
        args.out.stem,
        f"probes {sum(bool(v['met']) for v in verdicts.values())}/{len(verdicts)}",
        f"| store {len(kept) - len(result['store_problems'])}/{len(kept)} {result['store_problems']}",
        f"| the same in extracted memory: {extracted}",
        f"| changed {sorted(result['changed'])} gone {result['gone']}",
        f"| teaching turn {sum(t['seconds'] for t in turns) / len(turns):.0f} s",
        f"| turns that failed {sum(bool(t['error']) for t in [*turns, *result['asked'].values()])}",
    )


if __name__ == "__main__":
    main()
