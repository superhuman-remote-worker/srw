"""Run the personal memory evals (personal_memory.md §8).

    python -m eval.personal_memory.run --validate-only
    PERSONAL_MEMORY_EVAL_MODEL=gpt-5-mini PERSONAL_MEMORY_EVAL_API_KEY=... \\
        python -m eval.personal_memory.run --suite all --runs 3 --out eval/personal_memory/runs/<name>

``--validate-only`` checks both corpora without a model (ordinary CI runs it).
A live run writes ``results.json`` and ``summary.md`` to ``--out``. Each arm
runs ``--runs`` times; read a difference between two arms only when it is
larger than the spread between runs of the same arm (§8).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

from eval.personal_memory import cases as save_suite
from eval.personal_memory import identity
from eval.personal_memory import relationship

RUNS = Path(__file__).with_name("runs")


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument(
        "--suite", choices=("save", "identity", "relationship", "all"), default="all"
    )
    p.add_argument("--validate-only", action="store_true")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--out", default="")
    return p


def _rate(row: dict, key: str = "mean") -> str:
    value = row.get(key)
    return "–" if value is None else f"{value:.2f}"


def render(
    model: str, runs: int, save: dict | None, rel: dict | None, two: dict | None = None
) -> str:
    out = [f"# Personal memory evals: {model}, {runs} run(s) per arm", ""]
    for title, save in (("Save rules and probes", save), ("Two memories", two)):
        if save is None:
            continue
        out += [
            f"## {title}",
            "",
            "| Category / arm | Per run | Mean | Spread |",
            "|---|---|---|---|",
        ]
        for key in sorted(save):
            row = save[key]
            out.append(
                f"| {key} | {', '.join(f'{r:.2f}' for r in row['rates'])} | "
                f"{_rate(row)} | {_rate(row, 'spread')} |"
            )
        out.append("")
    if rel is not None:
        out += [
            "## Working relationship",
            "",
            "| Arm | Apply per run | Apply mean (spread) | Misapply-free per run | "
            "Kept | Stale | Never | Doubles | Lines |",
            "|---|---|---|---|---|---|---|---|---|",
        ]
        for arm in relationship.ARMS:
            row = rel.get(arm)
            if not row:
                continue
            out.append(
                f"| {arm} | {row['apply']} | {_rate(row, 'apply_mean')} "
                f"({_rate(row, 'apply_spread')}) | {row['misapply']} | {row['kept']} | "
                f"{row['stale']} | {row['never']} | {row['doubles']} | {row['lines']} |"
            )
        out.append("")
    return "\n".join(out)


async def _live(args: argparse.Namespace) -> int:
    from eval.personal_memory.harness import Route

    route = Route.from_env()
    client = route.client()
    out = (
        Path(args.out)
        if args.out
        else RUNS / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    )
    out.mkdir(parents=True, exist_ok=True)
    results: dict = {"model": route.model, "runs": args.runs}
    save_table = rel_table = two_table = None
    if args.suite in ("save", "all"):
        cases = save_suite.load_cases()
        results["save"] = await save_suite.run_suite(
            client, route.model, cases, runs=args.runs
        )
        save_table = save_suite.summary(results["save"], runs=args.runs)
    if args.suite in ("identity", "all"):
        results["identity"] = await identity.run_suite(
            client, route.model, identity.load_cases(), runs=args.runs
        )
        two_table = save_suite.summary(results["identity"], runs=args.runs)
    if args.suite in ("relationship", "all"):
        fixture = relationship.load_fixture()
        results["relationship"] = await relationship.run_suite(
            client, route.model, fixture, runs=args.runs
        )
        rel_table = relationship.summary(results["relationship"])
    (out / "results.json").write_text(
        json.dumps(results, indent=2, ensure_ascii=False, default=str), encoding="utf-8"
    )
    text = render(route.model, args.runs, save_table, rel_table, two_table)
    (out / "summary.md").write_text(text + "\n", encoding="utf-8")
    print(text)
    print(f"written to {out}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        if args.suite in ("save", "all"):
            cases = save_suite.load_cases()
            print(f"save suite: {len(cases)} cases valid")
        if args.suite in ("identity", "all"):
            print(f"identity suite: {len(identity.load_cases())} cases valid")
        if args.suite in ("relationship", "all"):
            fixture = relationship.load_fixture()
            print(
                f"relationship suite: {len(fixture['sessions'])} sessions, "
                f"{len(fixture['tasks'])} tasks valid"
            )
    except ValueError as error:
        print(f"invalid corpus:\n{error}", file=sys.stderr)
        return 2
    if args.validate_only:
        return 0
    if args.runs < 1:
        print("--runs is at least 1", file=sys.stderr)
        return 2
    return asyncio.run(_live(args))


if __name__ == "__main__":
    sys.exit(main())
