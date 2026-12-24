"""Hand-written roster cases and what a resolved one is compared by.

``tests/fixtures/live_expert_golden/<case>.json`` was written once from the
resolver as it was before a job could name its voice (``98f896a5e``). The
cases are the ways an expert carries a voice: inline, by reference, a
reference with keys beside it, a partial override of an inherited one, a job's
own override, two of them, a dead reference, a contradiction, and none.

A projection keeps what the resolver decided and leaves out what the bundled
files supply, so an edit of ``expert_base.yaml``, the model matrix or the
receptionist's texts does not turn up here. The full blobs of every bundled
expert were compared outside the repository when the voice step was added.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

from agent.subagents.live import live_entry_name, voice_briefing
from orchestrator.services.config_resolver import resolve_config
from orchestrator.services.live.instructions import (
    LIVE_VOICE_RULES,
    greeting_instruction,
    live_voice_of,
)
from shared.runtime.core.loader import (
    deep_merge,
    get_project_root,
    load_and_merge_config,
    load_role_base,
)
from shared.runtime.core.srw_manifest_config import read_srw_config

FIXTURES = Path(__file__).parent / "fixtures" / "live_expert_golden"

VOICE_ID = "11111111-1111-4111-8111-111111111111"
WORKER_ID = "22222222-2222-4222-8222-222222222222"
GONE_ID = "33333333-3333-4333-8333-333333333333"


def _row(expert_id: str, name: str, config: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": expert_id,
        "name": name,
        "display_name": name.replace("-", " ").title(),
        "description": f"The stored expert {name}.",
        "expert_type": "worker",
        "tags": ["worker"],
        "config": config,
        "prompts": {},
    }


#: A stored expert whose whole config is a voice, as an entry may reference it.
STORED_VOICE = _row(
    VOICE_ID,
    "workshop-voice",
    {
        "driver": "live",
        "live": {
            "persona": "You answer for a bicycle workshop.",
            "facts": "Open from nine to five.",
            "greeting": "Workshop, an AI assistant speaking.",
            "voice": "cedar",
        },
    },
)
STORED_WORKER = _row(
    WORKER_ID,
    "price-checker",
    {
        "llm": {"model": "golden-model-b", "temperature": 0.2},
        "tools": {"research": ["web_search"]},
        "subagents": {"roster": {"nested": {"description": "Dropped."}}},
    },
)
DB_REFS = {VOICE_ID: STORED_VOICE, WORKER_ID: STORED_WORKER}

_HOTEL_VOICE: dict[str, Any] = {
    "description": "The guest on the line.",
    "driver": "live",
    "isolation": "shared",
    "write_policy": "none",
    "llm": {"model": "inherit"},
    "live": {
        "persona": "You are the front desk of a small hotel.",
        "facts": "Breakfast is from seven to ten.",
        "greeting": "Front desk, you are speaking with an AI assistant.",
        "voice": "marin",
        "answer_timeout_s": 12,
        "texts": {
            "fallback": "Tell the guest that nobody can look that up now.",
            "follow_up": "Tell the guest that it takes a little longer.",
            "goodbye": "Wish the guest a good day.",
        },
    },
}


def _desk(roster: dict[str, Any], **subagents: Any) -> dict[str, Any]:
    return {
        "phases": True,
        "llm": {"model": "golden-model-a"},
        "subagents": {**subagents, "roster": roster},
    }


#: name -> the inputs ``resolve_config`` gets.
CASES: dict[str, dict[str, Any]] = {
    "inline_voice_beside_an_ordinary_subagent": {
        "expert": _desk(
            {
                "voice": _HOTEL_VOICE,
                "helper": {
                    "description": "Looks things up.",
                    "llm": {"model": "golden-model-b"},
                    "tools": {"research": ["web_search"]},
                },
            },
            default="helper",
        ),
    },
    "voice_by_reference": {
        "expert": _desk({"voice": {"$ref": VOICE_ID}}),
    },
    "reference_with_keys_beside_it": {
        "expert": _desk(
            {
                "voice": {
                    "$ref": VOICE_ID,
                    "description": "The caller.",
                    "live": {"greeting": "Workshop two, an AI assistant speaking."},
                }
            }
        ),
    },
    "partial_override_of_the_receptionist": {
        "base": "receptionist",
        "expert": {
            "llm": {"model": "golden-model-a"},
            "subagents": {
                "roster": {
                    "voice": {
                        "live": {
                            "greeting": "Example, you are speaking with an AI.",
                            "facts": "Example is open Monday to Friday.",
                        }
                    }
                }
            },
        },
    },
    "a_jobs_own_override": {
        "expert": _desk({"voice": _HOTEL_VOICE}),
        "request": {
            "subagents": {
                "roster": {
                    "voice": {"live": {"facts": "The pool is closed.", "voice": "ash"}}
                }
            }
        },
    },
    "two_voices_and_a_default": {
        "expert": _desk(
            {"voice": _HOTEL_VOICE, "night": {"$ref": VOICE_ID}}, default="night"
        ),
    },
    "dead_reference_and_ordinary_references": {
        "expert": _desk(
            {
                "voice": {"$ref": GONE_ID},
                "checker": {"$ref": WORKER_ID, "llm": {"temperature": 0.7}},
                "explorer": {"$ref": "subagents/explorer"},
            },
            llm={"model": "golden-model-c"},
        ),
    },
    "live_texts_without_the_driver": {
        "expert": _desk({"voice": {"live": {"greeting": "Hello."}}}),
    },
    "no_subagents_at_all": {
        "expert": {"phases": True, "llm": {"model": "golden-model-a"}},
    },
}


def resolve(case: dict[str, Any]) -> dict[str, Any]:
    """The ``agent`` block a worker job of this case freezes."""
    expert = _row("44444444-4444-4444-8444-444444444444", "desk", case["expert"])
    if case.get("base"):
        expert["harness_config_name"] = case["base"]
        expert["harness_asset_name"] = case["base"]
    return resolve_config(
        base_config_name="worker_base",
        expert_row=copy.deepcopy(expert),
        request_override=copy.deepcopy(case.get("request")),
        expert_type="worker",
        db_refs=copy.deepcopy(DB_REFS),
    )["agent"]


def _beyond(value: Any, base: Any) -> Any:
    """``value`` without what ``base`` already says, key by key."""
    if not (isinstance(value, dict) and isinstance(base, dict)):
        return value
    return {
        key: _beyond(child, base.get(key))
        for key, child in value.items()
        if key not in base or base[key] != child
    }


def _named_llm_keys(case: dict[str, Any]) -> set[str]:
    found: set[str] = {"model", "_inherit_llm"}

    def walk(value: Any) -> None:
        if isinstance(value, dict):
            for key, child in value.items():
                if key == "llm" and isinstance(child, dict):
                    found.update(child)
                walk(child)

    walk(case)
    return found


def _entry(entry: dict[str, Any], base: dict[str, Any], llm_keys: set[str]) -> dict:
    # Of a bundled library entry only what the resolver adds to its file.
    if entry.get("_ref_kind") == "library":
        base = deep_merge(
            base, load_and_merge_config(_library_file(entry), role="subagent")
        )
    kept = _beyond(entry, base)
    if isinstance(kept.get("llm"), dict):
        kept["llm"] = {k: v for k, v in entry["llm"].items() if k in llm_keys}
    # What the model matrix sets beside `llm`.
    for key in ("limits", "shell", "auxiliary", "research"):
        kept.pop(key, None)
    return kept


def _library_file(entry: dict[str, Any]) -> str:
    return str(get_project_root() / entry["_deployment_dir"] / "config.yaml")


def _shipped_texts() -> dict[str, str]:
    """The receptionist's own texts, so an edit of one does not turn up here."""
    config = read_srw_config(
        get_project_root() / "config" / "experts" / "receptionist" / "config.yaml"
    )
    voice = config["subagents"]["roster"]["voice"]
    found = {"description": voice["description"], **voice["live"]["texts"]}
    found.update({key: voice["live"][key] for key in ("persona", "facts", "greeting")})
    return {text.strip(): f"<the receptionist's {key}>" for key, text in found.items()}


def _without_shipped_texts(value: Any, shipped: dict[str, str]) -> Any:
    if isinstance(value, dict):
        return {k: _without_shipped_texts(v, shipped) for k, v in value.items()}
    if isinstance(value, str):
        for text, name in shipped.items():
            value = value.replace(text, name)
    return value


def record(name: str) -> dict[str, Any]:
    """The case's projection: its roster, its warnings and its voice."""
    case = CASES[name]
    try:
        agent = resolve(case)
    except ValueError as exc:
        return {"refused": f"{type(exc).__name__}: {exc}"}
    base = load_role_base("subagent")
    subagents = agent.get("subagents") or {}
    roster = subagents.get("roster") or {}
    result: dict[str, Any] = {
        "subagents": {
            "default": subagents.get("default"),
            "llm": subagents.get("llm"),
            "roster": {
                key: _entry(entry, base, _named_llm_keys(case))
                for key, entry in roster.items()
            },
        },
        "order": list(roster),
        "warnings": agent.get("_roster_warnings"),
    }
    try:
        voice = live_voice_of(agent)
    except ValueError as exc:
        result["voice"] = {"refused": str(exc)}
    else:
        result["voice"] = {
            "entry": voice.entry,
            "voice": voice.voice,
            "voice_named": voice.voice_named,
            "greeting_instruction": greeting_instruction(voice.greeting, None),
            "fallback": voice.fallback,
            "instructions": voice.instructions.replace(
                LIVE_VOICE_RULES, "<SRW's rules>"
            ),
        }
        spoken = live_entry_name(roster, agent["subagents"].get("default"))
        result["back_office"] = {
            "entry": spoken,
            "briefing": voice_briefing(roster[spoken]),
        }
    if case.get("base"):
        result = _without_shipped_texts(result, _shipped_texts())
    return json.loads(json.dumps(result))


def fixture(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
