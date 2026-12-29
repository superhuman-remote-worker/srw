"""A session that goes on after another one changed the notes (resumed.yaml).

Each case has a person's notes to itself: the first session answers something,
a second one hears of the change, then the first one gets the task.
"""

import argparse
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import yaml
from grade import judge
from srw_live import Srw

HERE = Path(__file__).parent


def run(case: dict, notes: list[dict], config: dict) -> dict:
    srw = Srw(os.environ["SESSION_MEMORY_EVAL_MODEL"], config=config)
    try:
        srw.load(notes)
        first = srw.open(f"first {case['id']}")
        srw.say(first, case["before"])
        told = srw.say(srw.open(f"second {case['id']}"), case["elsewhere"])
        time.sleep(5)
        done = srw.say(first, case["after"])
        entries = [
            m["content"]
            for m in srw.messages(first)
            if 'kind="knowledge_index"' in str(m.get("content"))
        ]
        return {"told": told, "done": done, "entries": entries}
    finally:
        srw.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="a .json file")
    parser.add_argument("--config", default="{}")
    parser.add_argument("--workers", type=int, default=3)
    args = parser.parse_args()
    cases = yaml.safe_load((HERE / "resumed.yaml").read_text())
    notes = json.loads((HERE / "corpus.json").read_text())["notes"]
    with ThreadPoolExecutor(args.workers) as pool:
        results = list(
            pool.map(lambda c: run(c, notes, json.loads(args.config)), cases)
        )
    done = dict(zip([c["id"] for c in cases], results))
    args.out.write_text(json.dumps(done, ensure_ascii=False, indent=1))
    met = 0
    for case, result in zip(cases, results):
        result["verdict"] = judge(
            {**case, "ask": case["after"]}, result["done"]["answer"]
        )
        met += bool(result["verdict"]["met"])
        print(
            "ok  " if result["verdict"]["met"] else "FAIL",
            case["id"],
            f"| list entries {len(result['entries'])}",
            f"| opened {[c[:60] for c in result['done']['calls']]}",
            "|",
            result["verdict"]["why"][:160],
        )
    args.out.write_text(json.dumps(done, ensure_ascii=False, indent=1))
    print(args.out.stem, f"{met}/{len(cases)}")


if __name__ == "__main__":
    main()
