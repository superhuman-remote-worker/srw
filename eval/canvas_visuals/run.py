"""Run the Canvas-visuals eval (canvas_native_visuals.md, "Behavioural eval").

    python -m eval.canvas_visuals.run --validate-only
    CANVAS_VISUALS_EVAL_MODEL=deepseek/deepseek-v4.1-flash \\
    CANVAS_VISUALS_EVAL_API_KEY=... CANVAS_VISUALS_EVAL_BASE_URL=... \\
        python -m eval.canvas_visuals.run --family-model deepseek-v4.1-flash \\
            --runs 3 --out eval/canvas_visuals/runs/<name>

``--validate-only`` checks the cases and builds every prompt and tool schema
without a model (ordinary CI runs it). A live run answers every case in both
arms (``current`` with the floor, ``no-floor`` with the expert switch off,
which is also the rollback state) ``--runs`` times and writes
``results.json`` and ``summary.md`` to ``--out``.

Pass (the note's rule): every near-miss, busy-Canvas and format case passes in
every run of ``current``; at least 5 of the 6 chart cases in every run; and
``current`` beats ``no-floor`` on the chart cases by more than the spread
between runs.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

import yaml

from eval.canvas_visuals import harness

CASES = Path(__file__).with_name("cases.yaml")
RUNS = Path(__file__).with_name("runs")
MINIMUM = {
    "chart": 6,
    "near_miss": 6,
    "busy_canvas": 2,
    "format_png": 1,
    "format_table": 1,
}
STRICT = ("near_miss", "busy_canvas", "format_png", "format_table")


def load_cases(path: Path = CASES) -> list[dict[str, Any]]:
    """The cases, validated; raises ValueError naming every problem."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise ValueError("the case file must be a list")
    problems, seen, counts = [], set(), defaultdict(int)
    for index, case in enumerate(raw):
        where = f"case {index} ({case.get('id') if isinstance(case, dict) else '?'})"
        if not isinstance(case, dict):
            problems.append(f"{where}: not a mapping")
            continue
        if case.get("id") in seen or not case.get("id"):
            problems.append(f"{where}: missing or repeated id")
        seen.add(case.get("id"))
        if case.get("category") not in harness.CATEGORIES:
            problems.append(f"{where}: category must be one of {harness.CATEGORIES}")
        if case.get("canvas") not in harness.CANVAS_KINDS:
            problems.append(f"{where}: canvas must be one of {harness.CANVAS_KINDS}")
        if case.get("tier") not in harness.TIERS:
            problems.append(f"{where}: tier must be one of {harness.TIERS}")
        turns = case.get("turns")
        if (
            not isinstance(turns, list)
            or not turns
            or not all(isinstance(t, dict) and len(t) == 1 for t in turns)
            or "user" not in turns[-1]
            or any(next(iter(t)) not in ("user", "assistant") for t in turns)
        ):
            problems.append(f"{where}: turns must end with a user turn")
        if case.get("category") == "busy_canvas" and case.get("canvas") in (
            "empty",
            "chart",
        ):
            problems.append(f"{where}: a busy Canvas shows a document or an app")
        counts[case.get("category")] += 1
    for category, least in MINIMUM.items():
        if counts[category] < least:
            problems.append(f"{category}: {counts[category]} case(s), at least {least}")
    if problems:
        raise ValueError("\n".join(problems))
    return raw


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--validate-only", action="store_true")
    p.add_argument(
        "--family-model",
        default="deepseek-v4.1-flash",
        help="model name whose family's interactive scaffold is used",
    )
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--arms", default=",".join(harness.ARMS))
    p.add_argument("--out", default="")
    return p


def summarise(results: list[dict[str, Any]], runs: int) -> dict[str, Any]:
    """Per arm and category: pass rate per run, mean and spread; the verdict."""
    table: dict[str, dict[str, Any]] = {}
    for arm in {r["arm"] for r in results}:
        for category in harness.CATEGORIES:
            rows = [r for r in results if r["arm"] == arm and r["category"] == category]
            if not rows:
                continue
            rates = []
            for run in range(runs):
                in_run = [r for r in rows if r["run"] == run]
                if in_run:
                    rates.append(
                        sum(r["score"]["passed"] for r in in_run) / len(in_run)
                    )
            table[f"{arm} / {category}"] = {
                "rates": rates,
                "mean": sum(rates) / len(rates) if rates else None,
                "spread": (max(rates) - min(rates)) if rates else None,
                "cases": len(rows) // max(1, len(rates)),
            }
    verdict: dict[str, Any] = {}
    current = [r for r in results if r["arm"] == "current"]
    if current:
        verdict["strict_cases_every_run"] = all(
            r["score"]["passed"] for r in current if r["category"] in STRICT
        )
        charts = [r for r in current if r["category"] == "chart"]
        per_run = [
            sum(r["score"]["passed"] for r in charts if r["run"] == n)
            for n in range(runs)
        ]
        verdict["charts_per_run"] = per_run
        verdict["charts_at_least_5_every_run"] = bool(per_run) and min(per_run) >= 5
        base = table.get("no-floor / chart")
        mine = table.get("current / chart")
        if base and mine and mine["mean"] is not None and base["mean"] is not None:
            margin = max(mine["spread"] or 0, base["spread"] or 0)
            verdict["current_beats_no_floor"] = mine["mean"] - base["mean"] > margin
    return {"table": table, "verdict": verdict}


def render(model: str, family_model: str, runs: int, summary: dict[str, Any]) -> str:
    out = [
        f"# Canvas-visuals eval: {model} on the {family_model} scaffold, {runs} run(s)",
        "",
        "| Arm / category | Cases | Per run | Mean | Spread |",
        "|---|---|---|---|---|",
    ]
    for key in sorted(summary["table"]):
        row = summary["table"][key]
        out.append(
            f"| {key} | {row['cases']} | {', '.join(f'{r:.2f}' for r in row['rates'])} | "
            f"{row['mean']:.2f} | {row['spread']:.2f} |"
        )
    out += ["", "## Verdict", ""]
    out += [f"- {key}: {value}" for key, value in summary["verdict"].items()]
    return "\n".join(out)


async def _live(args: argparse.Namespace, cases: list[dict[str, Any]]) -> int:
    route = harness.Route.from_env()
    client = route.client()
    arms = [a for a in args.arms.split(",") if a]
    out = (
        Path(args.out)
        if args.out
        else RUNS / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    )
    out.mkdir(parents=True, exist_ok=True)
    results = []
    for arm in arms:
        prompts = {
            tier: harness.system_prompt(args.family_model, arm, tier)
            for tier in harness.TIERS
        }
        for run in range(args.runs):
            for case in cases:
                try:
                    answer, trace, usage = await harness.converse(
                        client, route.model, prompts[case["tier"]], case
                    )
                    error = None
                except Exception as exc:  # noqa: BLE001 - recorded, scored as failed
                    answer, trace, usage, error = "", harness.Trace(), {}, repr(exc)
                result = {
                    "arm": arm,
                    "run": run,
                    "id": case["id"],
                    "category": case["category"],
                    "answer": answer,
                    "calls": trace.calls,
                    "usage": usage,
                    "error": error,
                    "score": harness.score(case, answer, trace),
                }
                results.append(result)
                print(
                    f"{arm} run {run} {case['id']}: "
                    f"{'pass' if result['score']['passed'] else 'FAIL'}",
                    flush=True,
                )
    summary = summarise(results, args.runs)
    (out / "results.json").write_text(
        json.dumps(
            {
                "model": route.model,
                "family_model": args.family_model,
                "runs": args.runs,
                "results": results,
                "summary": summary,
            },
            indent=2,
            ensure_ascii=False,
            default=str,
        ),
        encoding="utf-8",
    )
    text = render(route.model, args.family_model, args.runs, summary)
    (out / "summary.md").write_text(text + "\n", encoding="utf-8")
    print(text)
    print(f"written to {out}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        cases = load_cases()
    except ValueError as error:
        print(f"invalid cases:\n{error}", file=sys.stderr)
        return 2
    for arm in harness.ARMS:
        for tier in harness.TIERS:
            prompt = harness.system_prompt(args.family_model, arm, tier)
            if ("<canvas_visuals>" in prompt) != (arm == "current"):
                print(f"the {arm} arm's prompt ({tier}) is wrong", file=sys.stderr)
                return 2
        harness.tool_schemas("container")
    print(f"canvas visuals: {len(cases)} cases valid, prompts and tools built")
    if args.validate_only:
        return 0
    if args.runs < 1:
        print("--runs is at least 1", file=sys.stderr)
        return 2
    return asyncio.run(_live(args, cases))


if __name__ == "__main__":
    sys.exit(main())
