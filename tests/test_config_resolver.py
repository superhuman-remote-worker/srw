"""Tests for the orchestrator-side shared config resolver.

``resolve_config`` composes ``src/core/loader`` steps to produce the same
``serialize_resolved_config``-shaped blob the agent hydrates — used by BOTH job
dispatch and session attach. The keystone guarantee is fidelity: the base-only
resolve must be byte-identical to today's ``from_config`` fallback
(``load_agent_config`` → ``serialize_resolved_config``), so turning the flag on
without an expert changes nothing.
"""

import asyncio
import copy

import pytest

from orchestrator.security.access import redact_config_override
from orchestrator.services.config_resolver import (
    inject_blob_credentials,
    resolve_config,
)
from shared.runtime.core.loader import (
    load_agent_config,
    load_config_from_resolved,
    resolve_config_path,
    serialize_resolved_config,
)


def test_base_only_resolves_to_blob():
    # No expert, no overrides → just the bundled base, serialized.
    blob = resolve_config(
        base_config_name="persistent_defaults",
        request_override={"workspace": {"backend": "sandbox"}},
    )
    assert "agent" in blob and "prompts" in blob and "instructions" in blob
    assert blob["agent"]["agent_id"]  # base loaded + parsed
    assert "api_key" not in blob["agent"].get("llm", {})  # serialize strips it


def test_base_only_matches_load_agent_config():
    """Fidelity guard: base-only resolve == load_agent_config → serialize.

    Catches any composition drift (especially the settings-matrix
    explicit-llm-keys handling) between the orchestrator resolver and the
    agent's from_config path. The 'agent' sub-dict is deterministic (the
    timestamp lives at the blob top level, not under 'agent').
    """
    path, dep = resolve_config_path("persistent_defaults")
    cfg = load_agent_config(path, dep)
    expected = serialize_resolved_config(cfg, model=cfg.llm.model)

    blob = resolve_config(
        base_config_name="persistent_defaults",
        request_override={"workspace": {"backend": "sandbox"}},
    )

    assert blob["agent"] == expected["agent"]
    assert blob["prompts"] == expected["prompts"]
    assert blob["instructions"] == expected["instructions"]


def _expert_row(model="gemma-4-moe", persona="SENTINEL-PERSONA", instructions="do X"):
    return {
        "expert_type": "session",
        "name": "sess-helper",
        "config": {"llm": {"model": model}},
        "prompts": {"persona": persona, "instructions": instructions},
    }


def test_expert_fragment_is_base_layer_and_fenced():
    """Expert is the BASE layer; a request override wins on top; the DB persona
    is delivered and the fence marker is set (decision 7)."""
    blob = resolve_config(
        base_config_name="persistent_defaults",
        expert_row=_expert_row(),
        request_override={"llm": {"model": "user-pick"}},  # user wins over expert
        expert_type="session",
    )
    assert blob["agent"]["llm"]["model"] == "user-pick"  # request > expert
    assert blob["agent"]["_persona_source"] == "db"  # fenced (flattened to top level)
    assert blob["prompts"]["persona"] == "SENTINEL-PERSONA"  # persona delivered
    assert blob["prompts"]["instructions"] == "do X"  # instructions delivered


def test_base_defaults_replace_placeholder_below_expert():
    """base_defaults (the system/user default-model floor) replaces the bundled
    placeholder, but an expert still overrides the chat model."""
    blob = resolve_config(
        base_config_name="persistent_defaults",
        base_defaults={
            "llm": {"model": "sys-default"},
            "auxiliary": {"model": "aux-d"},
        },
    )
    assert blob["agent"]["llm"]["model"] == "sys-default"  # floor > base placeholder
    assert blob["agent"]["auxiliary"]["model"] == "aux-d"

    blob2 = resolve_config(
        base_config_name="persistent_defaults",
        base_defaults={"llm": {"model": "sys-default"}},
        expert_row=_expert_row(model="expert-model"),
    )
    assert blob2["agent"]["llm"]["model"] == "expert-model"  # expert > floor


@pytest.mark.parametrize(
    ("layers", "expected"),
    [
        pytest.param({}, "base", id="nothing above the base states a model"),
        pytest.param(
            {"base_defaults": {"llm": {"reasoning_level": "low"}}},
            "base",
            id="a default that sets other llm keys states no model",
        ),
        pytest.param(
            {"base_defaults": {"llm": {"model": "default-model"}}},
            "defaults",
            id="the account or installation default",
        ),
        pytest.param(
            {
                "base_defaults": {"llm": {"model": "default-model"}},
                "expert_row": {"expert_type": "worker", "config": {}, "prompts": {}},
            },
            "defaults",
            id="an Expert that names no model leaves the default in force",
        ),
        pytest.param(
            {
                "base_defaults": {"llm": {"model": "default-model"}},
                "expert_row": {
                    "expert_type": "worker",
                    "config": {"llm": {"model": "expert-model"}},
                    "prompts": {},
                },
            },
            "expert",
            id="the Expert's own model",
        ),
        pytest.param(
            {
                "expert_row": {
                    "expert_type": "worker",
                    "config": {},
                    "prompts": {},
                    "harness_config_layers": [{"llm": {"model": "layer-model"}}],
                },
            },
            "expert",
            id="an Expert's private layer",
        ),
        pytest.param(
            {
                "expert_row": {
                    "expert_type": "worker",
                    "config": {"llm": {"model": "expert-model"}},
                    "prompts": {},
                },
                "project_overrides": {"llm": {"model": "project-model"}},
            },
            "project",
            id="a project's settings for the Expert",
        ),
        pytest.param(
            {
                "project_overrides": {"llm": {"model": "project-model"}},
                "user_settings": {"llm": {"model": "user-model"}},
            },
            "user",
            id="the user's session settings",
        ),
        pytest.param(
            {
                "base_defaults": {"llm": {"model": "default-model"}},
                "expert_row": {
                    "expert_type": "worker",
                    "config": {"llm": {"model": "expert-model"}},
                    "prompts": {},
                },
                "request_override": {"llm": {"model": "default-model"}},
            },
            "request",
            id="the request names it, even with the value a lower layer has",
        ),
        pytest.param(
            {
                "base_defaults": {"llm": {"model": "default-model"}},
                "request_override": {"llm": {"temperature": 0.1}},
            },
            "defaults",
            id="a request that sets other llm keys states no model",
        ),
    ],
)
def test_capture_names_the_layer_whose_model_the_result_runs(layers, expected):
    cap: dict = {}
    blob = resolve_config(
        base_config_name="worker_base", expert_type="worker", capture=cap, **layers
    )
    assert cap["model_layer"] == expected
    stated = [
        layer["llm"]["model"]
        for layer in (
            layers.get("base_defaults"),
            (layers.get("expert_row") or {}).get("config"),
            *((layers.get("expert_row") or {}).get("harness_config_layers") or []),
            layers.get("project_overrides"),
            layers.get("user_settings"),
            layers.get("request_override"),
        )
        if layer and (layer.get("llm") or {}).get("model")
    ]
    if stated:
        assert blob["agent"]["llm"]["model"] == stated[-1]
    # Reported beside the policy view; the blob itself is unchanged by it.
    assert "model_layer" not in blob and "model_layer" not in blob["agent"]


def test_a_bundled_experts_own_model_is_the_experts(tmp_path, monkeypatch):
    """A bundled Expert is an overlay on its role base, so a model its own
    file names is the Expert's, above the account default."""
    import shared.runtime.core.loader as loader

    real = loader.resolve_bundled_config_path
    leaf = tmp_path / "pinned.yaml"
    leaf.write_text("$extends: worker_base\nllm:\n  model: pinned-model\n")

    def fake(name):
        return (str(leaf), None) if name == "pinned" else real(name)

    monkeypatch.setattr(
        "orchestrator.services.config_resolver.resolve_bundled_config_path", fake
    )
    cap: dict = {}
    blob = resolve_config(
        base_config_name="pinned",
        base_defaults={"llm": {"model": "default-model"}},
        expert_type="worker",
        capture=cap,
    )
    assert blob["agent"]["llm"]["model"] == "pinned-model"
    assert cap["model_layer"] == "expert"


def test_account_fallback_sits_below_bundled_expert_leaf():
    """Bundled experts are overlays too; their explicit values beat account defaults."""
    cap: dict = {}
    resolve_config(
        base_config_name="developer",
        base_defaults={"llm": {"reasoning_level": "low"}},
        capture=cap,
        expert_type="worker",
    )
    assert cap["merged_fragment"]["llm"]["reasoning_level"] == "high"


def test_canonical_expert_leaf_removal_cannot_restore_a_setting_from_its_assets():
    from pathlib import Path
    from shared.manifests import parse_documents
    from shared.runtime.core.srw_manifest_config import srw_private_config

    path = Path(__file__).resolve().parents[1] / "config/experts/developer/config.yaml"
    private = srw_private_config(parse_documents(path.read_text())[0])
    assert private["config_name"] == "worker_base"
    assert private["asset_name"] == "developer"
    assert private["config"]["llm"].pop("reasoning_level") == "high"
    row = {
        "expert_type": "worker",
        "harness_adapter": "srw/v1",
        "harness_config_name": private["config_name"],
        "harness_asset_name": private["asset_name"],
        "config": private["config"],
        "prompts": {},
    }
    capture = {}
    resolved = resolve_config(
        base_config_name="worker_base",
        expert_row=row,
        base_defaults={"llm": {"reasoning_level": "low"}},
        expert_type="worker",
        capture=capture,
    )
    assert capture["merged_fragment"]["llm"]["reasoning_level"] == "low"
    original = resolve_config(base_config_name="developer", expert_type="worker")
    assert resolved["prompts"] == original["prompts"]
    assert resolved["instructions"] == original["instructions"]


def test_expert_model_applies_when_no_request_override():
    blob = resolve_config(
        base_config_name="persistent_defaults",
        expert_row=_expert_row(model="gemma-4-moe"),
        expert_type="session",
    )
    assert blob["agent"]["llm"]["model"] == "gemma-4-moe"  # expert > base


def test_bundled_base_has_no_persona_source_marker():
    """Only DB experts are fenced — a plain base resolve carries no marker."""
    blob = resolve_config(
        base_config_name="persistent_defaults",
        request_override={"workspace": {"backend": "sandbox"}},
    )
    assert "_persona_source" not in blob["agent"]
    assert "_db_prompt_keys" not in blob["agent"]


# --- Part 2: DB-expert phase-prompt parity ----------------------------------


def test_expert_overlays_its_prompts_and_marks_db_keys():
    """A DB expert's persona/instructions/summarization are overlaid into the
    blob and each is recorded in _db_prompt_keys so the render path fences the
    untrusted text. A retired strategic/tactical prompt still on the row is
    neither overlaid nor marked."""
    row = {
        "expert_type": "session",
        "name": "sess-helper",
        "config": {"llm": {"model": "gemma-4-moe"}},
        "prompts": {
            "persona": "P",
            "instructions": "I",
            "strategic": "STRAT-SENTINEL",
            "tactical": "TAC-SENTINEL",
            "summarization": "SUMM-SENTINEL",
        },
    }
    blob = resolve_config(
        base_config_name="persistent_defaults",
        expert_row=row,
        expert_type="session",
    )
    assert blob["prompts"]["summarization"] == "SUMM-SENTINEL"
    assert "STRAT-SENTINEL" not in str(blob)
    assert "TAC-SENTINEL" not in str(blob)
    assert set(blob["agent"]["_db_prompt_keys"]) == {
        "persona",
        "instructions",
        "summarization",
    }


def test_inherited_phase_prompts_are_not_marked_db():
    """An expert overriding only persona must NOT mark strategic/tactical as
    DB-authored — those inherit the trusted disk default and stay unfenced."""
    row = {
        "expert_type": "session",
        "name": "sess-helper",
        "config": {},
        "prompts": {"persona": "only persona"},
    }
    blob = resolve_config(
        base_config_name="persistent_defaults",
        expert_row=row,
        expert_type="session",
    )
    assert blob["agent"]["_db_prompt_keys"] == ["persona"]
    # The blob still carries a (disk-resolved) strategic — just not DB-marked.
    assert "strategic" not in blob["agent"]["_db_prompt_keys"]


# --- credential delivery / strip-for-persist contract -----------------------


def test_credentials_injected_into_delivery_copy_only():
    """resolve_config returns a secret-free blob (serialize strips llm.api_key);
    delivery injects creds into a COPY — the original (persistable) blob is
    never mutated."""
    blob = resolve_config(
        base_config_name="persistent_defaults",
        request_override={"workspace": {"backend": "sandbox"}},
    )

    async def fake_injector(co):  # mirrors _inject_dispatch_credentials
        co.setdefault("llm", {})["api_key"] = "sk-secret"
        co["llm"]["base_url"] = "https://router.example"
        return co

    delivered = asyncio.run(inject_blob_credentials(blob, fake_injector))

    assert delivered["agent"]["llm"]["api_key"] == "sk-secret"
    assert delivered["agent"]["llm"]["base_url"] == "https://router.example"
    # The persistable blob stays clean.
    assert "api_key" not in blob["agent"].get("llm", {})


def test_research_credentials_reach_resolved_config_delivery_only():
    """Per-dispatch search config must survive the resolved-blob delivery seam.

    The hydrated agent reads this unknown top-level section through
    ``AgentConfig.extra``. The persistable source blob must remain untouched so
    provider credentials never enter dispatch state.
    """
    blob = resolve_config(
        base_config_name="persistent_defaults",
        request_override={"workspace": {"backend": "sandbox"}},
    )
    original_research = copy.deepcopy(blob["agent"].get("research"))

    async def fake_injector(co):
        co["research"] = {
            "search": {
                "provider": "searxng",
                "base_url": "http://searxng.svc:8080",
                "api_key": None,
                "ops": ["search"],
            }
        }
        return co

    delivered = asyncio.run(inject_blob_credentials(blob, fake_injector))

    assert delivered["agent"]["research"] == {
        "search": {
            "provider": "searxng",
            "base_url": "http://searxng.svc:8080",
            "api_key": None,
            "ops": ["search"],
        }
    }
    hydrated = load_config_from_resolved(delivered)
    assert hydrated.extra["research"] == delivered["agent"]["research"]
    assert blob["agent"].get("research") == original_research


def test_redact_strips_secrets_from_blob_for_persist():
    """The persisted copy goes through redact_config_override (the canonical
    strip), which removes api_key / *_API_KEY anywhere while keeping non-secrets."""
    blob = {
        "agent": {
            "llm": {"model": "m", "api_key": "sk-x"},
            "env_keys": {"FOO_API_KEY": "s", "FOO_MODEL": "m"},
        }
    }
    persisted = redact_config_override(blob)
    assert "api_key" not in persisted["agent"]["llm"]
    assert "FOO_API_KEY" not in persisted["agent"]["env_keys"]
    assert persisted["agent"]["env_keys"]["FOO_MODEL"] == "m"  # non-secret preserved


# --- fail-fast: transport-less pinned models (Option D) ---------------------


def test_unrouted_model_slots_flags_transportless_summarization_pin():
    """A pinned model with NO base_url / api_key / provider after injection would
    silently fall back to api.openai.com and 401/404 (eec20eeb). Flag it so
    dispatch can fail fast with an actionable error instead. Since U1 the
    model-bearing slots are llm, llm.summarization and auxiliary."""
    from orchestrator.services.config_resolver import unrouted_model_slots

    blob = {
        "agent": {
            "llm": {
                "model": "gemma",
                "base_url": "http://router/v1",  # base: routed
                "summarization": {"model": "gpt-5.5"},  # UNROUTED — no transport
            },
            "auxiliary": {"model": "aux", "base_url": "http://aux/v1"},  # routed
        }
    }
    problems = unrouted_model_slots(blob)
    assert any("summarization" in p and "gpt-5.5" in p for p in problems)
    assert not any(p.startswith("llm model") for p in problems)
    assert not any("auxiliary" in p for p in problems)

    routed = {
        "agent": {
            "llm": {
                "model": "gemma",
                "base_url": "http://router/v1",
                "summarization": {  # routed via provider + key
                    "model": "gpt-5.4-mini",
                    "provider": "openai",
                    "api_key": "sk-x",
                },
            }
        }
    }
    assert unrouted_model_slots(routed) == []


def test_unrouted_model_slots_sees_lifted_legacy_pin_at_top_level():
    """A legacy transport-less tactical pin in the request override is lifted
    into llm.model by resolve_config, so the fail-fast names the TOP-LEVEL slot
    (the nested phase check is gone with the tiers)."""
    from orchestrator.services.config_resolver import unrouted_model_slots

    blob = resolve_config(
        base_config_name="defaults",
        request_override={"llm": {"tactical": {"model": "orphan-pin"}}},
        expert_type="worker",
    )
    assert blob["agent"]["llm"]["model"] == "orphan-pin"
    assert "tactical" not in blob["agent"]["llm"]
    problems = unrouted_model_slots(blob)
    assert "llm model 'orphan-pin'" in problems
    assert not any("tactical" in p for p in problems)


def test_unrouted_model_slots_empty_when_all_routed():
    from orchestrator.services.config_resolver import unrouted_model_slots

    blob = {"agent": {"llm": {"model": "m", "base_url": "u"}}}
    assert unrouted_model_slots(blob) == []


def test_unrouted_model_slots_ignores_slots_without_a_model():
    """Empty/absent model sections are not failures (the base may legitimately
    omit a summarization override)."""
    from orchestrator.services.config_resolver import unrouted_model_slots

    blob = {"agent": {"llm": {"model": "m", "base_url": "u", "summarization": {}}}}
    assert unrouted_model_slots(blob) == []


# --- Per-model context-window override flows to derived limits (blob path) ----


def test_request_override_context_window_drives_derived_limits():
    """A per-model context window passed via ``request_override`` becomes the
    limits-derivation base: it sets BOTH ``limits.model_max_context_tokens`` and
    the 0.80x ``context_threshold_tokens``, overriding the family default.

    This is the mechanism the orchestrator's ``_seed_registry_model_overrides``
    relies on so an admin's Admin -> Models ``context_window`` survives the blob
    dispatch path. Regression guard for
    ``knowledge-base/knowledge/issues/per_model_context_window_override_shadowed_in_blob_dispatch.md``
    (job 19707fa1: minimax-m3 baked 1000000/800000 despite a registry cap of
    262144). Matrix-independent: the override value itself drives the result.
    """
    OVERRIDE = 262144  # an admin 256k cap, distinct from the 1M family default
    blob = resolve_config(
        base_config_name="persistent_defaults",
        request_override={
            "llm": {
                "model": "openrouter/minimax/minimax-m3",
                "model_max_context_tokens": OVERRIDE,
            }
        },
        expert_type="worker",
    )
    limits = blob["agent"]["limits"]
    assert limits["model_max_context_tokens"] == OVERRIDE
    assert limits["context_threshold_tokens"] == int(OVERRIDE * 0.80)  # 209715


def test_no_per_model_window_falls_back_to_family_default():
    """Without a per-model override the model resolves to the (larger) family
    default window — proving the override, not a coincidental family match, is
    what changed the derived limits above. The bug was exactly this default
    silently winning on the blob path (minimax-m3 family default = 1M, so
    compaction fired at 800k instead of the admin's ~205k)."""
    OVERRIDE = 262144
    blob = resolve_config(
        base_config_name="persistent_defaults",
        request_override={"llm": {"model": "openrouter/minimax/minimax-m3"}},
        expert_type="worker",
    )
    limits = blob["agent"]["limits"]
    # family default (1M) > the admin cap — the "compaction fires too late" bug
    assert limits["model_max_context_tokens"] > OVERRIDE
    assert limits["context_threshold_tokens"] == int(
        limits["model_max_context_tokens"] * 0.80
    )


# --- U1 WP2: role re-rooting, role-wins on root names, $ignore_keys pruning ---


def test_worker_base_only_matches_load_agent_config():
    """Worker twin of the fidelity guard: the worker root is expert_base +
    the worker overlay, and the resolver's explicit-llm-key handling for that
    pair must equal the agent's from_config path. The worker files describe
    the phased procedure, so the comparison is made for a job that plans in
    phases; the resolver states the setting in the blob, the file does not."""
    path, dep = resolve_config_path("worker_base")
    cfg = load_agent_config(path, dep)
    expected = serialize_resolved_config(cfg, model=cfg.llm.model)

    blob = resolve_config(
        base_config_name="worker_base",
        expert_type="worker",
        request_override={"phases": True},
    )

    agent = dict(blob["agent"])
    assert agent.pop("phases") is True
    assert agent == expected["agent"]
    assert blob["prompts"] == expected["prompts"]
    assert blob["instructions"] == expected["instructions"]


def test_worker_base_default_differs_from_load_agent_config_only_by_phases():
    """Without ``phases`` a worker job does not plan in phases: the resolver
    rewrites the tools, the skill bindings, the phase gate and the frozen
    to-dos for one task, states ``phases: false``, and leaves the rest of the
    blob as the agent's from_config path builds it."""
    from shared.job_phases import (
        DIRECT_TASK_SKILL,
        PHASE_PROCEDURE_SKILLS,
        PHASE_PROCEDURE_TOOLS,
    )

    path, dep = resolve_config_path("worker_base")
    cfg = load_agent_config(path, dep)
    expected = serialize_resolved_config(cfg, model=cfg.llm.model)

    blob = resolve_config(base_config_name="worker_base", expert_type="worker")

    agent = blob["agent"]
    assert agent["phases"] is False
    rewritten = {"phases", "tools", "instruction_files", "phase_settings"}
    assert {k: v for k, v in agent.items() if k not in rewritten} == {
        k: v for k, v in expected["agent"].items() if k not in rewritten
    }
    assert "job_complete" in agent["tools"]["core"]
    assert not set(agent["tools"]["core"]) & set(PHASE_PROCEDURE_TOOLS)
    skills = [e.get("skill") for e in agent["instruction_files"]]
    assert skills[0] == DIRECT_TASK_SKILL
    assert agent["instruction_files"][0]["trigger"] == "phase_start:strategic"
    assert not set(skills) & set(PHASE_PROCEDURE_SKILLS)
    assert "job_complete" in agent["phase_settings"]["strategic_tools"]
    assert blob["prompts"] == expected["prompts"]
    assert "job_complete" in blob["instructions"]["strategic_todos_initial"]
    assert "next_phase_todos" not in blob["instructions"]["strategic_todos_initial"]


def test_session_expert_as_worker_gets_worker_keys():
    """A session expert (assistant extends session_base) dispatched as a
    worker re-roots onto the worker overlay: it gains the phase loop's keys
    when the job plans in phases."""
    cap: dict = {}
    blob = resolve_config(
        base_config_name="assistant",
        expert_type="worker",
        capture=cap,
        request_override={"phases": True},
    )
    merged = cap["merged_fragment"]
    assert blob["agent"]["agent_id"] == "assistant"
    assert merged["phases"] is True
    assert merged["phase_settings"]["min_todos"] == 2
    assert merged["autonomy"] == "review"
    assert "next_phase_todos" in merged["tools"]["core"]
    assert merged["llm"]["max_retries"] == 0


def test_session_expert_as_worker_without_phases_gets_no_phase_tools():
    """The same re-rooted expert without ``phases`` keeps the worker keys but
    not the phase procedure's tools: the default job has one task."""
    cap: dict = {}
    blob = resolve_config(
        base_config_name="assistant", expert_type="worker", capture=cap
    )
    merged = cap["merged_fragment"]
    assert blob["agent"]["phases"] is False
    assert merged["phases"] is False
    assert merged["autonomy"] == "review"
    assert merged["tools"]["core"] == ["job_complete"]
    assert merged["llm"]["max_retries"] == 0


def test_worker_expert_as_session_uses_session_overlay_and_drops_nothing():
    cap: dict = {}
    blob = resolve_config(
        base_config_name="developer", expert_type="session", capture=cap
    )
    merged = cap["merged_fragment"]
    assert blob["agent"]["agent_id"] == "developer"
    assert merged["llm"]["max_retries"] == 3
    assert "get_canvas" in merged["tools"]["canvas"]
    assert merged["memory"]["pipeline"]["writers"][0] == "persistent_interval_extractor"
    # expert wins: the developer's own keys survive, session-relevant or not
    assert merged["tools"]["shell"]
    assert merged["delegation"]["enabled"] is True


def test_role_wins_over_a_root_base_name():
    """The roots are one thing in different roles: a job that names
    ``session_base`` resolves the worker base, and vice versa."""
    worker = resolve_config(base_config_name="session_base", expert_type="worker")
    assert worker["agent"]["agent_id"] == "worker_base"
    session = resolve_config(base_config_name="worker_base", expert_type="session")
    assert session["agent"]["agent_id"] == "session_base"
    # a non-role expert_type keeps the chain's own root (call-site intent only)
    as_is = resolve_config(base_config_name="session_base", expert_type="preview")
    assert as_is["agent"]["agent_id"] == "session_base"


def test_ignored_keys_pruned_after_request_layers():
    """A job override re-adding a key the subagent role ignores is pruned
    again after the request layers (pruning point 2 of 3)."""
    cap: dict = {}
    blob = resolve_config(
        base_config_name="critic",
        expert_type="subagent",
        request_override={
            "workspace": {"backend": "vm", "max_read_words": 123},
            "autonomy": "full",
            "verification": {"enabled": True},
        },
        capture=cap,
    )
    merged = cap["merged_fragment"]
    assert "backend" not in merged["workspace"]
    assert merged["workspace"]["max_read_words"] == 123  # not ignored: kept
    assert "autonomy" not in merged and "verification" not in merged
    assert merged["tools"]["shell"]  # the critic's own tools survive
    assert "$ignore_keys" not in blob["agent"]
    assert "verification" not in blob["agent"]


def _resolved_llm(base: str, role: str, model: str, **override) -> dict:
    blob = resolve_config(
        base_config_name=base,
        request_override={"llm": {"model": model, **override}},
        expert_type=role,
    )
    assert blob["agent"]["llm"]["model"] == model
    return blob["agent"]["llm"]


@pytest.mark.parametrize(
    "base,role",
    [
        ("session_base", "session"),
        ("worker_base", "worker"),
        ("assistant", "session"),
        ("general-worker", "worker"),
    ],
)
@pytest.mark.parametrize(
    "model,temperature,level",
    [
        ("openrouter/qwen/qwen3.8-27b", 1.0, "xhigh"),
        ("MiniMax-M4", 1.0, "max"),
        ("openrouter/z-ai/glm-5.3-flash", 1.0, "max"),
        ("z-ai/glm-5.4", 1.0, "max"),
        ("gemini-4-carbon", 1.0, "medium"),
        ("gemini-4-neon", 1.0, "high"),
        ("gpt-6.2-sol", 1.0, "medium"),
        ("gpt-6.3-astra", 1.0, "medium"),
        ("RedHatAI/gemma-4-31B-it-FP8-Dynamic", 0.3, "high"),
        ("deepseek-v4.1-flash", 0.0, "high"),
        # A family that sets no level: the base's fallback stays.
        ("claude-opus-5-5", 1.0, "high"),
        ("openai/minimax-m2.7", 1.0, "high"),
        # An unknown model: the `default` family's temperature, the base's level.
        ("acme-unknown-1", 0.0, "high"),
    ],
)
def test_family_values_replace_the_bases_fallback(
    base, role, model, temperature, level
):
    """Owner's rule (2026-12-06): a job or expert value wins, then the model
    family's, then ``expert_base``'s. Until then the base's ``temperature``
    0.0 and ``reasoning_level`` high counted as set by the expert and
    shadowed every family on a dispatched run."""
    llm = _resolved_llm(base, role, model)
    assert llm["temperature"] == temperature
    assert llm["reasoning_level"] == level


def test_an_experts_own_level_beats_the_family():
    """``developer`` and ``engineer`` set ``reasoning_level: high`` themselves."""
    for expert in ("developer", "engineer"):
        llm = _resolved_llm(expert, "worker", "MiniMax-M4")
        assert llm["reasoning_level"] == "high"  # the expert's, not M4's max
        assert llm["temperature"] == 1.0  # not set by the expert: the family's
        assert llm["top_p"] == 0.95  # matrix-owned, applied


@pytest.mark.parametrize(
    "role,base", [("session", "session_base"), ("worker", "worker_base")]
)
def test_a_saved_experts_temperature_beats_the_family(role, base):
    """A saved Expert that sets ``llm.temperature`` keeps it on a model whose
    family says otherwise, in a session and in a job. What it leaves out is
    still the family's, and a request value wins over the Expert's."""
    model = "openrouter/qwen/qwen3.8-27b"  # family: temperature 1.0, xhigh
    row = {
        "expert_type": role,
        "name": "temp-expert",
        "config": {"llm": {"temperature": 0.4}},
        "prompts": {},
    }
    llm = resolve_config(
        base_config_name=base,
        expert_row=row,
        request_override={"llm": {"model": model}},
        expert_type=role,
    )["agent"]["llm"]
    assert llm["temperature"] == 0.4
    assert llm["reasoning_level"] == "xhigh"
    assert llm["top_k"] == 20

    llm = resolve_config(
        base_config_name=base,
        expert_row=row,
        request_override={"llm": {"model": model, "temperature": 0.9}},
        expert_type=role,
    )["agent"]["llm"]
    assert llm["temperature"] == 0.9


def test_a_request_value_beats_the_family_and_the_base():
    llm = _resolved_llm(
        "session_base",
        "session",
        "openrouter/qwen/qwen3.8-27b",
        temperature=0.2,
        reasoning_level="low",
    )
    assert llm["temperature"] == 0.2
    assert llm["reasoning_level"] == "low"
    assert llm["top_k"] == 20  # the rest of the family still applies


@pytest.mark.parametrize(
    "model", ["claude-opus-5-5", "openrouter/anthropic/claude-opus-5.5"]
)
def test_opus_5_5_runs_at_the_level_the_cockpit_marks(model):
    """The mark (`reasoning.default`) is what the Cockpit labels "(default)";
    the run takes its level from the family's settings or the base. Owner's
    decision 2026-12-06: both are `high` on Opus 5.5."""
    from shared.runtime.core.loader import reasoning_capability

    mark = reasoning_capability(model)["default"]
    assert mark == "high"
    for base, role in (("session_base", "session"), ("worker_base", "worker")):
        assert _resolved_llm(base, role, model)["reasoning_level"] == mark


def test_a_role_overlays_own_llm_key_still_counts_as_authored():
    """The worker overlay sets ``max_retries: 0``; the base says 3."""
    assert _resolved_llm("worker_base", "worker", "MiniMax-M4")["max_retries"] == 0
    assert _resolved_llm("session_base", "session", "MiniMax-M4")["max_retries"] == 3


# --- U1 WP4: the roster at dispatch — prefetched DB rows, the drop policy ---

_DB_HELPER = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"


def test_roster_resolved_into_blob_with_db_ref():
    """A UUID `$ref` is materialised from the caller's prefetched row (keys
    matched case-insensitively): the row's fragment, prompts (inlined, fenced)
    and tags land on the entry, parent-only keys are pruned, the entry's own
    `inherit` still wins over the target's pin, and the PDP capture sees the
    materialised entry — never `{$ref: <uuid>}`."""
    helper_row = {
        "id": _DB_HELPER,
        "name": "db-helper",
        "expert_type": "worker",
        "display_name": "DB Helper",
        "tags": ["helper", "worker"],
        "config": {
            "llm": {"model": "helper-model"},
            "tools": {"workspace": ["read_file"]},
            "autonomy": "full",
        },
        "prompts": {"persona": "HELPER-PERSONA"},
    }
    parent = {
        "expert_type": "worker",
        "name": "lead",
        "config": {
            "llm": {"model": "lead-model"},
            "subagents": {
                "default": "helper",
                "roster": {
                    "helper": {"$ref": _DB_HELPER},
                    "twin": {"$ref": _DB_HELPER.upper(), "llm": {"model": "inherit"}},
                },
            },
        },
        "prompts": {},
    }
    cap: dict = {}
    blob = resolve_config(
        base_config_name="worker_base",
        expert_row=parent,
        expert_type="worker",
        capture=cap,
        db_refs={_DB_HELPER: helper_row},
    )
    agent = blob["agent"]
    roster = agent["subagents"]["roster"]
    assert set(roster) == {"helper", "twin"}
    helper = roster["helper"]
    assert helper["_ref"] == _DB_HELPER
    assert helper["_ref_kind"] == "db" and helper["_ref_name"] == "db-helper"
    assert helper["agent_id"] == "helper" and helper["display_name"] == "DB Helper"
    assert helper["tags"] == ["helper", "worker"]
    assert helper["llm"]["model"] == "helper-model"
    assert helper["tools"]["workspace"] == ["read_file"]
    assert helper["prompts"]["persona"] == "HELPER-PERSONA"
    assert helper["_persona_source"] == "db" and helper["_db_prompt_keys"] == [
        "persona"
    ]
    assert "autonomy" not in helper  # parent-only, pruned on the subagent overlay
    twin = roster["twin"]
    assert twin["llm"]["model"] == "lead-model" and twin["llm"]["_inherit_llm"] is True
    assert agent["subagents"]["default"] == "helper"
    assert "_roster_warnings" not in agent
    captured = cap["merged_fragment"]["subagents"]["roster"]["helper"]
    assert captured["tools"]["workspace"] == ["read_file"] and "$ref" not in captured


def test_unresolvable_ref_dropped_with_warning(caplog):
    """Dispatch never fails a job over its roster: a DB ref nobody prefetched
    and an unknown disk ref are dropped, logged, and recorded in
    `agent._roster_warnings`; the rest of the roster and the blob survive."""
    import logging

    from shared.runtime.core.loader import load_config_from_resolved

    parent = {
        "expert_type": "worker",
        "name": "lead",
        "config": {
            "llm": {"model": "lead-model"},
            "subagents": {
                "roster": {
                    "ghost": {"$ref": _DB_HELPER},
                    "nope": {"$ref": "no-such-expert"},
                    "explorer": {"$ref": "subagents/explorer"},
                }
            },
        },
        "prompts": {},
    }
    with caplog.at_level(logging.WARNING, logger="shared.runtime.core.subagent_roster"):
        blob = resolve_config(
            base_config_name="worker_base",
            expert_row=parent,
            expert_type="worker",
            db_refs={},  # nothing prefetched
        )
    agent = blob["agent"]
    assert set(agent["subagents"]["roster"]) == {"explorer"}
    warnings = agent["_roster_warnings"]
    assert any("subagents.roster.ghost" in w and _DB_HELPER in w for w in warnings)
    assert any("subagents.roster.nope" in w and "no-such-expert" in w for w in warnings)
    assert any("subagents.roster.ghost" in r.getMessage() for r in caplog.records)
    cfg = load_config_from_resolved(blob)
    assert set(cfg.subagents.roster) == {"explorer"}
    assert cfg.extra["_roster_warnings"] == warnings


# --- U2 WP2/WP6: the phase-skill floor and single worker path ----------------


def _phase_bindings(entries):
    return [
        e for e in entries if e.get("skill") in ("strategic-phase", "tactical-phase")
    ]


def test_worker_resolution_restores_the_phase_skill_bindings_an_expert_replaced():
    """``instruction_files`` replaces wholesale on merge; the assistant (a
    session expert) authors its own list. Dispatched as a worker job that
    plans in phases it must still carry the two phase bindings — they replaced
    the unconditional system-prompt swap — restored at the front, frozen in
    the blob, visible to the PDP."""
    from shared.runtime.core.loader import load_config_from_resolved

    cap: dict = {}
    blob = resolve_config(
        base_config_name="assistant",
        expert_type="worker",
        capture=cap,
        request_override={"phases": True},
    )
    entries = blob["agent"]["instruction_files"]
    assert [e["skill"] for e in entries[:2]] == ["strategic-phase", "tactical-phase"]
    assert [e["trigger"] for e in entries[:2]] == [
        "phase_start:strategic",
        "phase_start:tactical",
    ]
    assert all(e["enforce"] is False for e in entries[:2])
    # The assistant's own bindings survive behind them.
    assert any(e["skill"] == "cite-as-you-write" for e in entries[2:])
    assert [e["skill"] for e in cap["merged_fragment"]["instruction_files"][:2]] == [
        "strategic-phase",
        "tactical-phase",
    ]
    assert blob["instructions"]["strategic-phase"].startswith(
        "---\nname: strategic-phase"
    )
    cfg = load_config_from_resolved(blob)
    assert {e.path for e in cfg.instruction_files} >= {
        "skills/strategic-phase/SKILL.md",
        "skills/tactical-phase/SKILL.md",
    }
    # An expert that already carries them is left alone (no duplicates); the
    # developer plans in phases by its own file.
    dev = resolve_config(base_config_name="developer", expert_type="worker")
    assert dev["agent"]["phases"] is True
    assert len(_phase_bindings(dev["agent"]["instruction_files"])) == 2
    # Sessions have no phase loop: no floor there.
    session = resolve_config(base_config_name="assistant", expert_type="session")
    assert _phase_bindings(session["agent"]["instruction_files"]) == []
    # A worker job without phases gets no floor either.
    plain = resolve_config(base_config_name="assistant", expert_type="worker")
    assert _phase_bindings(plain["agent"]["instruction_files"]) == []


def test_a_db_expert_forked_before_u2_gets_the_phase_bindings_back():
    # The startup backfill (expert_phases_backfill) marks such a fork
    # ``phases: true``, so it keeps the procedure it was made for.
    row = {
        "expert_type": "worker",
        "name": "old-fork",
        "config": {
            "phases": True,
            "instruction_files": [
                {"skill": "todo-guide", "trigger": "before_tool:next_phase_todos"}
            ],
        },
        "prompts": {"strategic": "FORK STRATEGIC ADDENDUM"},
    }
    blob = resolve_config(
        base_config_name="worker_base", expert_type="worker", expert_row=row
    )
    entries = blob["agent"]["instruction_files"]
    assert [e["skill"] for e in entries] == [
        "strategic-phase",
        "tactical-phase",
        "todo-guide",
    ]
    # The retired strategic/tactical prompt (a manifest saved before migration
    # 0567 can still carry one) never reaches the job: not frozen, not marked.
    assert "FORK STRATEGIC ADDENDUM" not in str(blob["prompts"])
    assert blob["agent"]["_db_prompt_keys"] == []


def test_retired_phase_mode_override_keys_are_ignored_and_floor_is_kept():
    from shared.runtime.core.loader import load_config_from_resolved

    blob = resolve_config(
        base_config_name="assistant",
        expert_type="worker",
        request_override={
            "phases": True,
            "phase_settings": {
                "prompt_mode": "legacy",
                "tool_binding_mode": "union",
            },
        },
    )
    assert set(blob["agent"]["phase_settings"]) == {
        "min_todos",
        "max_todos",
        "strategic_tools",
    }
    assert blob["agent"]["phase_settings"]["min_todos"] == 2
    assert len(_phase_bindings(blob["agent"]["instruction_files"])) == 2
    hydrated = load_config_from_resolved(blob)
    assert not hasattr(hydrated.phase_settings, "prompt_mode")
    assert not hasattr(hydrated.phase_settings, "tool_binding_mode")


def test_new_worker_blob_has_no_phase_prompt_segments_or_mode_keys():
    blob = resolve_config(base_config_name="developer", expert_type="worker")
    assert set(blob["agent"]["phase_settings"]) == {
        "min_todos",
        "max_todos",
        "strategic_tools",
    }
    assert "strategic" not in blob["prompts"]
    assert "tactical" not in blob["prompts"]
    assert len(_phase_bindings(blob["agent"]["instruction_files"])) == 2


@pytest.mark.parametrize("allowed", [[], ["email_list", "email_read"]])
def test_expert_limits_dispatched_mail_tools(allowed):
    row = _expert_row()
    row["config"]["tools"] = {"email": allowed}
    result = resolve_config(
        base_config_name="persistent_defaults",
        expert_row=row,
        request_override={
            "tools": {"email": ["email_list", "email_read", "email_send"]}
        },
        expert_type="session",
    )
    assert result["agent"]["tools"]["email"] == allowed
    from agent.api.session_attach import apply_datasource_enrichment_to_resolved
    from shared.runtime.core.loader import load_config_from_resolved

    apply_datasource_enrichment_to_resolved(
        result, {"email": ["email_list", "email_read", "email_send"]}
    )
    loaded = load_config_from_resolved(result)
    assert loaded.tools.email == allowed
    assert loaded.extra["_expert_email_tools"] == allowed
