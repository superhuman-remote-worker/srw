"""Reference-harness changes to an already frozen session configuration."""

from copy import deepcopy

from shared.runtime.core.delegation_settings import FAMILY_SESSION_MAX_CONCURRENT_KEY
from shared.runtime.core.loader import (
    ROSTER_INHERIT_MARKER,
    _apply_settings_matrix,
    deep_merge,
    load_agent_config_from_dict,
    normalize_delegation_block,
    normalize_llm_tiers,
    strip_loader_owned_keys,
)
from shared.runtime.core.subagent_roster import (
    LLM_ROUTE_KEYS,
    move_entry_to_parent_model,
)
from shared.runtime.core.tool_policy import normalize_tool_policy


RESOLVED_PATCH_MARKER = "_srw_resolved_patch"

#: The frozen record of the session's network. The server writes it from the
#: session's row; a settings change never does.
NETWORK_KEY = "network"


def validate_session_settings_patch(override):
    """Source replacement requires a new session's complete admission path.

    The session's network is fixed when the session is created, so a change
    that names ``network`` is refused too. This one check serves the owner's
    PATCH, the agent's internal PATCH and the agent's own sanitizer of a live
    update.
    """
    extra = override.get("extra")
    if NETWORK_KEY in override or (isinstance(extra, dict) and NETWORK_KEY in extra):
        raise ValueError(
            "Session settings PATCH cannot change the session's network; it is "
            "fixed when the session is created. Create a new session with the "
            "network you need."
        )
    source_keys = {
        "expert",
        "expert_id",
        "config_name",
        "asset_name",
        "$extends",
        "$ref",
        "prompts",
        "persona",
        "instructions",
        "instruction_files",
        "skills",
        "subagents",
    }
    offending = set(source_keys.intersection(override))
    if isinstance(extra, dict):
        offending.update("extra." + key for key in source_keys.intersection(extra))
    if offending:
        raise ValueError(
            "Session settings PATCH cannot replace Expert, prompt, skill or roster sources "
            f"({', '.join(sorted(offending))}). Create a new session with the selected Expert."
        )


def _replacement(old, new):
    """The delta that a merge turns ``old`` into ``new`` with."""
    delta = {key: None for key in old if key not in new}
    for key, value in new.items():
        delta[key] = (
            _replacement(old[key], value)
            if isinstance(value, dict) and isinstance(old.get(key), dict)
            else deepcopy(value)
        )
    return delta


def _move_inheriting_subagents(agent, previous_llm):
    """Move the subagents that inherit their model from the one of
    ``previous_llm`` to ``agent``'s current one.

    Changes ``agent`` in place and returns the delta of its ``subagents``, or
    ``None`` when no entry inherits. The delta also clears the previous
    model's route, which only a running copy of the entry has.
    """
    roster = (agent.get("subagents") or {}).get("roster") or {}
    moved = {}
    for name, entry in roster.items():
        llm = entry.get("llm") if isinstance(entry, dict) else None
        if not isinstance(llm, dict) or not llm.get(ROSTER_INHERIT_MARKER):
            continue
        roster[name] = move_entry_to_parent_model(
            entry, agent["llm"], previous_parent_llm=previous_llm
        )
        moved[name] = {
            "llm": {
                **dict.fromkeys(LLM_ROUTE_KEYS),
                **_replacement(llm, roster[name]["llm"]),
            },
            "limits": _replacement(entry.get("limits") or {}, roster[name]["limits"]),
        }
    return {"roster": moved} if moved else None


def patch_frozen_session(blob, policy, override, *, deployment_dir=None):
    """Apply only the requested delta; retain the captured source and assets.

    Changing the model intentionally derives its model-family settings once.
    Cosmetic LLM changes preserve the frozen family settings. The returned
    delta is the exact input for a pinned runtime's merge, before credentials
    are stripped from the persistable snapshot.
    """
    validate_session_settings_patch(override)
    delta = strip_loader_owned_keys(
        normalize_delegation_block(
            normalize_llm_tiers(
                normalize_tool_policy(deepcopy(override), source="thread-override"),
                source="thread-override",
            ),
            source="thread-override",
        )
    )
    # The keys each section of the request clears explicitly (`None`). The
    # merge below drops them, and a model change replaces the delta's section
    # with that merge, so they are recorded first.
    requested_clears = {
        section: {key for key, value in delta[section].items() if value is None}
        for section in ("llm", "limits", "shell")
        if isinstance(delta.get(section), dict)
    }
    agent = deep_merge(deepcopy(blob["agent"]), delta)
    if (delta.get("llm") or {}).get("model") and (
        delta["llm"]["model"] != (blob["agent"].get("llm") or {}).get("model")
    ):
        _apply_settings_matrix(agent, set(delta["llm"]), deployment_dir)
        for section in ("llm", "limits", "shell"):
            if section == "shell" and agent.get(section) == blob["agent"].get(section):
                continue
            delta[section] = deepcopy(agent.get(section, {}))
            # A model swap can remove the old transport. Keep its explicit
            # deletion in the pinned-runtime delta as well as the snapshot:
            # every key the frozen section held, and every key the request
            # cleared that the frozen section never held. The running agent
            # may still hold such a key: an endpoint's TLS pin and its API key
            # are delivered in flight only, so the redacted snapshot has
            # neither, and a swap that did not clear them would keep the
            # previous model's pin and key.
            cleared = (blob["agent"].get(section) or {}).keys() | requested_clears.get(
                section, set()
            )
            for key in cleared - delta[section].keys():
                delta[section][key] = None
        # The session delegation cap has a per-family slot the matrix just
        # re-derived (or removed). Carry only that slot: the rest of the
        # delegation block is authored and grant-checked.
        before = (blob["agent"].get("delegation") or {}).get(
            FAMILY_SESSION_MAX_CONCURRENT_KEY
        )
        after = (agent.get("delegation") or {}).get(FAMILY_SESSION_MAX_CONCURRENT_KEY)
        if after != before:
            delta_delegation = delta.get("delegation")
            if not isinstance(delta_delegation, dict):
                delta_delegation = delta["delegation"] = {}
            delta_delegation[FAMILY_SESSION_MAX_CONCURRENT_KEY] = after
        subagents = _move_inheriting_subagents(agent, blob["agent"].get("llm"))
        if subagents:
            delta["subagents"] = subagents
    for group, marker in {
        "orchestrator": "_fleet_management_disabled",
        "job_control": "_job_control_disabled",
        "job_inspection": "_job_inspection_disabled",
        "agent_catalog": "_agent_catalog_disabled",
        "workflows": "_workflows_disabled",
        "canvas": "_canvas_disabled",
    }.items():
        if group in (delta.get("tools") or {}):
            if delta["tools"][group] == []:
                agent[marker] = True
            else:
                agent.pop(marker, None)
    # Check the same typed configuration the runtime will hydrate, without
    # reading an Expert, account default, prompt file or config leaf.
    load_agent_config_from_dict(agent, deployment_dir=deployment_dir)
    updated = deepcopy(blob)
    updated["agent"] = agent
    policy = deep_merge(deepcopy(policy), delta)
    headers = (delta.get("llm") or {}).get("extra_headers")
    if headers:
        # A running subagent copies the rest of the new model's route from its
        # parent. Added last: the saved subagents name no route.
        for entry in (delta.get("subagents") or {}).get("roster", {}).values():
            entry["llm"]["extra_headers"] = deepcopy(headers)
    return updated, policy, delta
