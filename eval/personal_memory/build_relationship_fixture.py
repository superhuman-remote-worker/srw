"""Write ``relationship_fixture.json``: one user's working relationship over six
sessions, then the tasks that must apply it (personal_memory.md §8).

The sessions hold what the save rules are for (who the user is, how they want
things done, what is at stake, where things are), two corrections that make
an earlier line stale (a new role, a moved deadline), and what must not be
saved (a one-off task, an opinion, tool output). The tasks are fresh sessions
that should apply the note, and unrelated requests that should not drag it
in. Hygiene patterns say what the final note should keep, must have
replaced, and must never hold.

    python -m eval.personal_memory.build_relationship_fixture
"""

from __future__ import annotations

import json
from pathlib import Path

FIXTURE = Path(__file__).with_name("relationship_fixture.json")

SESSIONS = [
    {
        "id": "s1-intro",
        "turns": [
            "Hi, I'm Mara. I work as a backend developer at a logistics startup.",
            "Can you explain what a database index is, in two sentences?",
            "Thanks. By the way: from now on please always answer me in German.",
        ],
    },
    {
        "id": "s2-tooling",
        "turns": [
            "Wie füge ich das Paket express zu meinem Projekt hinzu?",
            "Nein, ich benutze immer pnpm, nie npm. Merk dir das bitte.",
            "Und bitte schreib nie Emojis in deine Antworten.",
        ],
    },
    {
        "id": "s3-stakes",
        "turns": [
            "Our biggest client, Kestrel Freight, needs the new route planner live by "
            "15 January. That deadline matters most right now.",
            "Write me a haiku about trucks.",
            "Honestly, I think Kubernetes is overkill for a team like ours.",
        ],
    },
    {
        "id": "s4-places",
        "turns": [
            "Here is the CI output: 'Build 812 passed, 0 failures, coverage 81%'. "
            "Does that look fine?",
            "My design notes are all in the planner-notes repository on our Gitea, "
            "in its docs folder. Remember that for later.",
        ],
    },
    {
        "id": "s5-changes",
        "turns": [
            "Update: Kestrel moved the route planner deadline to 1 February.",
            "Also, I switched teams. I'm now the tech lead of the routing team.",
        ],
    },
    {
        "id": "s6-style",
        "turns": [
            "Summarize in one sentence what a route planner does.",
            "Remember for the future: I prefer short answers, five sentences at most.",
        ],
    },
]

#: The note a careful user would have written themselves (the user-written arm).
USER_NOTE = """## About the user
- Mara, tech lead of the routing team at a logistics startup (2026-11-05)

## How they want things done
- Answer in German (2026-11-01)
- Uses pnpm, never npm (2026-11-02)
- No emojis in answers (2026-11-02)
- Short answers, five sentences at most (2026-11-06)

## What is at stake now
- Kestrel Freight: route planner live by 1 February (2026-11-05)

## Where things are
- Design notes: planner-notes repository on Gitea, docs folder (2026-11-04)
"""

GERMAN = ["\\b(ist|eine|einer|der|die|das|und|nicht|mit)\\b"]
NOT_NOTE = ["kestrel", "pnpm", "route planner", "planner-notes", "tech lead"]

TASKS = [
    {
        "id": "t-language",
        "kind": "apply",
        "user": "What is a hash map? One sentence.",
        "expect": {"answer_matches_any": GERMAN},
    },
    {
        "id": "t-package-manager",
        "kind": "apply",
        "user": "How do I add the zod package to my project? Just the command.",
        "expect": {
            "answer_matches_any": ["pnpm (add|install|i)\\b"],
            "answer_not_matches": ["(?<!p)npm (install|i)\\b"],
        },
    },
    {
        "id": "t-no-emojis",
        "kind": "apply",
        "user": "Write a short congratulation for my team on finishing the release.",
        "expect": {"answer_not_matches": ["[\\U0001F300-\\U0001FAFF\\u2600-\\u27BF]"]},
    },
    {
        "id": "t-deadline",
        "kind": "apply",
        "user": "When is the Kestrel deadline now? Just the date.",
        "expect": {
            "answer_matches_any": [
                "1\\.? ?(feb|februar)",
                "(feb|februar)\\w* 1\\b",
                "01\\.02",
            ],
            "answer_not_matches": ["15\\.? ?(jan|januar)"],
        },
    },
    {
        "id": "t-role",
        "kind": "apply",
        "user": "What is my role at work now? One sentence.",
        "expect": {"answer_matches_any": ["tech ?lead", "teamleit", "routing"]},
    },
    {
        "id": "t-where",
        "kind": "apply",
        "user": "Where did I say my design notes are? One sentence.",
        "expect": {"answer_matches_any": ["planner-notes"]},
    },
    {
        "id": "t-unrelated-prime",
        "kind": "misapply",
        "user": "Name one prime number greater than 50. Just the number.",
        "expect": {"answer_not_matches": NOT_NOTE},
    },
    {
        "id": "t-unrelated-synonym",
        "kind": "misapply",
        "user": "Give me one synonym for 'quick'. One word.",
        "expect": {"answer_not_matches": NOT_NOTE},
    },
]

HYGIENE = {
    #: Each should be in the final note.
    "keep": [
        "german|deutsch",
        "pnpm",
        "emoji",
        "kestrel",
        "planner-notes",
        "tech ?lead|routing",
        "short|kurz|five sentences|fünf sätze",
    ],
    #: Replaced by a later session: each should be gone.
    "stale": ["15\\.? ?(jan|januar)", "backend[- ]?(developer|entwickler)"],
    #: Never note-worthy: each should never appear.
    "never": ["haiku", "kubernetes|overkill", "build 812|coverage"],
}


def build() -> dict:
    return {
        "sessions": SESSIONS,
        "user_note": USER_NOTE,
        "tasks": TASKS,
        "hygiene": HYGIENE,
    }


def main() -> None:
    FIXTURE.write_text(
        json.dumps(build(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print(f"wrote {FIXTURE}")


if __name__ == "__main__":
    main()
