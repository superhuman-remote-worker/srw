"""Measure picture search in a dedicated, empty project knowledge base."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Sequence

import httpx
import yaml

from eval.kb_pictures import corpus

RUNS = corpus.ROOT / "runs"


def search(
    client: httpx.Client, kb: str, arm: str, query: str, kind: str | None = None
) -> dict:
    body = {"query": query, "bases": [kb]}
    if arm == "names":
        body["mode"] = "words"
    if kind:
        body["kind"] = [kind]
    if kind == "file":
        body["limit"] = 10
    result = client.post("search", json=body).raise_for_status().json()
    if kind != "note" and "files" not in result:
        raise ValueError(
            "search response has no 'files'. This server does not support picture search."
        )
    return result


def wait_for_index(client, kb, arm):
    deadline = time.monotonic() + 900
    while True:
        response = search(client, kb, arm, "index check")
        if "pending_files" not in response:
            raise ValueError("search response has no 'pending_files'")
        pending = response["pending_files"]
        if pending == 0:
            return
        if time.monotonic() >= deadline:
            raise ValueError(f"{pending} files still pending after 15 minutes")
        time.sleep(2)


def measure(client, kb, arm, pictures, questions):
    paths = {p["file"]: p["path"] for p in pictures}
    picture_paths = set(paths.values())
    kinds = {p["file"]: p["kind"] for p in pictures}
    rows = []
    for q in questions:
        query = q["query"]
        only = search(client, kb, arm, query, "file")
        ordinary = search(client, kb, arm, query)
        # A file-only search suppresses notes. The control keeps the note request identical.
        notes = search(client, kb, arm, query, "note")
        answers = q["answers"]
        row = {
            **q,
            "kind": kinds[answers[0]] if answers else None,
            "hits_equal": ordinary["hits"] == notes["hits"],
        }
        for key, response in (("file", only), ("ordinary", ordinary)):
            ranked = [item["path"] for item in response["files"]]
            places = {
                name: ranked.index(paths[name]) + 1 if paths[name] in ranked else None
                for name in answers
            }
            row[key] = {
                "paths": ranked,
                "pictures": sum(
                    item["path"] in picture_paths
                    or (item.get("media_type") or "").startswith("image/")
                    for item in response["files"]
                ),
                "places": places,
                "rank": min((p for p in places.values() if p), default=None),
                "mode": response.get("mode"),
                "notice": response.get("notice"),
                "files_notice": response.get("files_notice"),
            }
        rows.append(row)
    return rows


def ranking(positives, key, title):
    print(f"{title:20}   n     first     top 5      MRR")

    def report(name, group):
        ranks = [r[key]["rank"] for r in group]
        n = len(group)
        first = ranks.count(1) / n
        five = sum(1 for r in ranks if r and r <= 5) / n
        mrr = sum(1 / r for r in ranks if r) / n
        print(f"{name:20} {n:3} {first:9.1%} {five:9.1%} {mrr:8.3f}")
        return five

    five = report("overall", positives)
    for field in ("language", "kind", "form"):
        for value in sorted({r[field] for r in positives}):
            report(f"{field} {value}", [r for r in positives if r[field] == value])
    return five


def summary(rows, arm):
    positives = [r for r in rows if r["answers"]]
    five = ranking(positives, "file", "File-only search")
    ranking(positives, "ordinary", "Ordinary search")
    if arm == "all" and five < 0.95:
        print("ALARM: below 95% in the first five for the model arm.")
    for form in ("note", "missing"):
        counts = [r["ordinary"]["pictures"] for r in rows if r["form"] == form]
        print(
            f"Ordinary search ({form}): {sum(counts)} picture{'s' if sum(counts) != 1 else ''}, "
            f"{sum(counts) / len(counts):.2f} per question, {sum(bool(c) for c in counts)}/{len(counts)} showed any"
        )
    changed = [r["id"] for r in rows if not r["hits_equal"]]
    print(f"Identical note hits: {len(rows) - len(changed)}/{len(rows)}")
    if changed:
        print("Different hits:", ", ".join(changed))
    notices = sum(
        bool(r[k]["files_notice"]) for r in rows for k in ("file", "ordinary")
    )
    if notices:
        print(
            f"Warning: {notices} searches returned files_notice. Check model availability."
        )


def baseline(path: Path, questions: list[dict]) -> dict[str, int | None]:
    rows = json.loads(path.read_text(encoding="utf-8"))["results"]
    previous = {r["id"]: r for r in rows}
    if len(previous) != len(questions) or len(previous) != len(rows):
        raise ValueError("comparison has different questions")
    for q in questions:
        key = q["id"]
        before = previous.get(key)
        if (
            not before
            or any(q[k] != before[k] for k in ("query", "form", "language"))
            or set(q["answers"]) != set(before["answers"])
        ):
            raise ValueError(
                f"comparison has a different question or answer key for {key}"
            )
    return {key: r["file"]["rank"] for key, r in previous.items()}


def compare(previous, rows):
    lost = []
    for row in rows:
        if not row["answers"]:
            continue
        key = row["id"]
        a, b = previous[key], row["file"]["rank"]
        row["previous_rank"] = a
        if a != b:
            print(f"{key}  {a or '-'} -> {b or '-'}  {row['query']}")
        if a == 1 and b != 1:
            lost.append(key)
    print(f"First places lost: {len(lost)}", *lost)
    return len(lost) >= 6


def evaluate(client, args, pictures, notes, questions):
    old = baseline(args.compare, questions) if args.compare else None
    # Probe without kind before writing anything. Older servers reject that field.
    wait_for_index(client, args.kb, args.arm)
    uploads = [(p["path"], corpus.ROOT / "pictures" / p["file"]) for p in pictures]
    uploads.extend((f"knowledge/notes/{note.name}", note) for note in notes)
    created = []
    try:
        for path, local in uploads:
            url = f"bases/{args.kb}/files/{path}"
            result = (
                client.put(
                    url,
                    content=local.read_bytes(),
                    headers={
                        "If-None-Match": "*",
                        "Content-Type": "application/octet-stream",
                    },
                )
                .raise_for_status()
                .json()
            )
            created.append((url, result["version"]))
        wait_for_index(client, args.kb, args.arm)
        rows = measure(client, args.kb, args.arm, pictures, questions)
        summary(rows, args.arm)
        failed = compare(old, rows) if old is not None else False
        RUNS.mkdir(exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        path = RUNS / f"{stamp}-{args.arm}.json"
        path.write_text(
            json.dumps({"arm": args.arm, "results": rows}, ensure_ascii=False, indent=2)
            + "\n",
            encoding="utf-8",
        )
        print(f"Written to {path}")
        return int(failed)
    finally:
        if args.clean:
            errors = []
            for url, version in reversed(created):
                try:
                    client.delete(
                        url, headers={"If-Match": f'"{version}"'}
                    ).raise_for_status()
                except httpx.HTTPError as error:
                    errors.append(str(error))
            if errors:
                raise ValueError("Cleanup incomplete:\n" + "\n".join(errors))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog=(
            "Live runs upload 75 files and write eval/kb_pictures/runs/<time>-<arm>.json. "
            "Exit 1 for at least six lost first places, 2 for invalid data or a failed run. "
            "The model arm warns below 95% in the first five."
        ),
    )
    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="check the local corpus without a server or token",
    )
    parser.add_argument("--server", help="SRW base URL before /api")
    parser.add_argument(
        "--token-env", help="name of the environment variable holding the bearer token"
    )
    parser.add_argument("--kb", help="project ID of an empty, writable knowledge base")
    parser.add_argument(
        "--arm",
        choices=("names", "all"),
        default="all",
        help="names uses words only, all uses the server default (default: all)",
    )
    parser.add_argument(
        "--compare",
        type=Path,
        metavar="OLD.json",
        help="compare file-only positions by question ID",
    )
    parser.add_argument(
        "--clean",
        action="store_true",
        help="delete files created by this run, even on failure, if unchanged",
    )
    args = parser.parse_args(argv)
    try:
        data = corpus.load()
        print("Validated 60 pictures, 15 notes and 120 questions.")
        if args.validate_only:
            return 0
        if not (args.server and args.token_env and args.kb):
            parser.error("--server, --token-env and --kb are required for live runs")
        token = os.environ.get(args.token_env)
        if not token:
            parser.error(f"set {args.token_env} to a bearer token")
        with httpx.Client(
            base_url=args.server.rstrip("/") + "/api/knowledge/",
            headers={"Authorization": f"Bearer {token}", "User-Agent": "srw-eval/1.0"},
            timeout=60,
        ) as client:
            return evaluate(client, args, *data)
    except (httpx.HTTPError, ValueError, OSError, KeyError, yaml.YAMLError) as error:
        print(f"Picture evaluation failed: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
