"""Suite 1: a filled memory, one question per fresh session."""

import argparse
import json
import os
import shutil
import signal
import sys
import threading
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import yaml

from claude_code import ClaudeCode, fresh_copy, new_root
from grade import grade
from srw_live import Srw

HERE = Path(__file__).parent


def summary(rows: list[dict]) -> str:
    kinds = defaultdict(list)
    for row in rows:
        kinds[row["kind"]].append(not row["problems"])
    total = [ok for group in kinds.values() for ok in group]
    parts = [f"{kind} {sum(v)}/{len(v)}" for kind, v in kinds.items()]
    count = len(rows) or 1
    return (
        f"{sum(total)}/{len(total)} | "
        + ", ".join(parts)
        + f" | input {sum(r['input_tokens'] for r in rows) // count} tok, "
        + f"calls {sum(len(r['calls']) for r in rows) / count:.1f}, {sum(r['seconds'] for r in rows) / count:.0f} s"
    )


def run(questions: list[dict], ask, workers: int, out: Path) -> list[dict]:
    """Ask what ``out`` does not hold yet; every answer is written at once."""
    out.parent.mkdir(parents=True, exist_ok=True)
    rows = (
        {r["id"]: r for r in map(json.loads, out.read_text().splitlines())}
        if out.exists()
        else {}
    )
    lock = threading.Lock()

    def one(question: dict) -> None:
        try:
            result = ask(question["ask"])
        except Exception as exc:  # a broken run is a row, not a lost suite
            result = {
                "answer": "",
                "calls": [],
                "seconds": 0,
                "input_tokens": 0,
                "error": f"{type(exc).__name__}: {exc}"[:300],
            }
        row = {"id": question["id"], **result}
        with lock:
            rows[row["id"]] = row
            if row["answer"]:
                with out.open("a") as file:
                    file.write(json.dumps(row, ensure_ascii=False) + "\n")

    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(one, [q for q in questions if q["id"] not in rows]))
    return regrade(questions, rows)


def regrade(questions: list[dict], rows: dict) -> list[dict]:
    asked = [q for q in questions if q["id"] in rows]
    with ThreadPoolExecutor(5) as pool:
        problems = list(pool.map(lambda q: grade(q, rows[q["id"]]["answer"]), asked))
    return [
        {**rows[q["id"]], "kind": q["kind"], "problems": p}
        for q, p in zip(asked, problems)
    ]


def claude_code_arm(notes: list[dict]):
    base = new_root()
    person = ClaudeCode(base)
    person.load(notes)

    def ask(text: str) -> dict:
        copy, root = fresh_copy(person.memory)
        try:
            return copy.ask(text)
        finally:
            shutil.rmtree(root, ignore_errors=True)

    return ask, lambda rows: shutil.rmtree(base, ignore_errors=True)


def srw_arm(notes: list[dict], config: dict):
    person = Srw(os.environ["SESSION_MEMORY_EVAL_MODEL"], config=config)
    person.load(notes)
    return person.ask, lambda rows: person.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arm", choices=["claude-code", "srw"], required=True)
    parser.add_argument(
        "--out",
        type=Path,
        required=True,
        help="a .jsonl file; answers it already holds are kept",
    )
    parser.add_argument(
        "--config", default="{}", help="SRW: the config of the session expert, as JSON"
    )
    parser.add_argument("--corpus", type=Path, default=HERE / "corpus.json")
    parser.add_argument("--questions", type=Path, default=HERE / "questions.yaml")
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--only", default="")
    parser.add_argument("--grade-only", action="store_true")
    args = parser.parse_args()
    signal.signal(
        signal.SIGTERM, lambda *_: sys.exit(143)
    )  # so that a stopped run still cleans up
    questions = [
        q for q in yaml.safe_load(args.questions.read_text()) if args.only in q["id"]
    ]
    if args.grade_only:
        rows = regrade(
            questions,
            {r["id"]: r for r in map(json.loads, args.out.read_text().splitlines())},
        )
    else:
        notes = json.loads(args.corpus.read_text())["notes"]
        ask, close = (
            claude_code_arm(notes)
            if args.arm == "claude-code"
            else srw_arm(notes, json.loads(args.config))
        )
        rows: list[dict] = []
        try:
            rows = run(
                sorted(questions, key=lambda q: -len(q["notes"])),
                ask,
                args.workers,
                args.out,
            )
        finally:
            close(rows)
    for row in rows:
        if row["problems"]:
            print(
                "FAIL",
                row["id"],
                row["problems"],
                "|",
                (row["error"] or row["answer"])[:140].replace("\n", " / "),
            )
    print(args.out.stem, summary(rows))


if __name__ == "__main__":
    main()
