"""Write corpus.json: the notes of facts.py, with the three log notes grown.

The entries around the fixed facts are written once by a model and committed
with the corpus, so a run needs no model for it. An entry that touches a
tested fact is thrown away.
"""

import json
import os
import random
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

import httpx

from facts import LOG_TOPICS, NOTES

HERE = Path(__file__).parent
ENTRIES = {"norvik": 110, "halden": 45, "boat": 70}
BLOCKED = re.compile(
    r"cut-?over|toleran|percent|%|decimet|centimet|watermark|utc|friday|15:00|works council|"
    r"aerts|go-?live|cloud|hal-app|training|butyl|silicone|heat pump|pellet|survey|schelde|"
    r"insulation|wood fib|insur|claim|backfill|runbook|dry run|january|february|2027|spark|"
    r"fewer than|at least \d+ patients|sunniva|per-arne|mieke",
    re.I,
)


def batch(topic: str, number: int) -> list[str]:
    url, key, model = (
        os.environ[f"SESSION_MEMORY_EVAL_{k}"] for k in ("BASE_URL", "API_KEY", "MODEL")
    )
    reply = (
        httpx.post(
            f"{url}/chat/completions",
            headers={"Authorization": f"Bearer {key}"},
            timeout=60,
            json={
                "model": model,
                "temperature": 1.0,
                "max_tokens": 2500,
                "reasoning_effort": "none",
                "messages": [
                    {
                        "role": "user",
                        "content": "Write 10 work-log entries of one person, each two to four plain sentences with "
                        "concrete details (file names, small numbers, first names of made-up colleagues). "
                        f"Subject: {LOG_TOPICS[topic]}. This is part {number} of the log; pick unusual details. "
                        "No dates, no numbering, no headings. Separate the entries with a line containing only ---.",
                    }
                ],
            },
        )
        .raise_for_status()
        .json()["choices"][0]["message"]["content"]
        or ""
    )
    found = (" ".join(entry.split()) for entry in reply.split("---"))
    return [
        entry for entry in found if 80 < len(entry) < 700 and not BLOCKED.search(entry)
    ]


def entries(topic: str, count: int) -> list[str]:
    out: list[str] = []
    with ThreadPoolExecutor(4) as pool:
        for number in range(1, 200, 12):
            for found in pool.map(
                lambda n: batch(topic, n), range(number, number + 12)
            ):
                out += found
            print(topic, len(out), file=sys.stderr, flush=True)
            if len(out) >= count:
                return out[:count]
    raise SystemExit(f"{topic}: only {len(out)} usable entries")


def main() -> None:
    rng = random.Random(7)
    with ThreadPoolExecutor(2) as pool:
        logs = dict(
            zip(ENTRIES, pool.map(lambda item: entries(*item), ENTRIES.items()))
        )
    notes = []
    for note in NOTES:
        body = note["body"]
        if note.get("log"):
            start, end = date(2026, 8, 3), date(2026, 12, 23)
            days = sorted(
                (start + timedelta(days=rng.randrange((end - start).days))).isoformat()
                for _ in range(ENTRIES[note["log"]])
            )
            dated = list(zip(days, logs[note["log"]])) + list(note["facts"])
            dated.sort(key=lambda item: item[0])
            body += "\n" + "\n".join(f"- **{day}:** {text}" for day, text in dated)
        notes.append(
            {k: note[k] for k in ("name", "type", "title", "description")}
            | {"body": body.strip() + "\n"}
        )
    (HERE / "corpus.json").write_text(
        json.dumps(
            {"today": "2026-12-26", "notes": notes}, ensure_ascii=False, indent=1
        )
        + "\n"
    )
    print(len(notes), "notes,", sum(len(n["body"]) for n in notes), "characters")


if __name__ == "__main__":
    main()
