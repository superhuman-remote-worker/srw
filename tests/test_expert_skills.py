"""Skills on an expert: the ``skills:`` list in a config.

knowledge-base/knowledge/features/expert_skills.md -- three states (absent =
the default list, ``[]`` / ``null`` / ``None`` = none, a list = only those),
entries by ``$ref`` / ``inline`` / ``file`` with optional bindings, and
``use_skill`` following the skills.
"""

from __future__ import annotations

import pytest
from fastapi import HTTPException

from orchestrator.services.config_resolver import resolve_config
from orchestrator.services.session_tool_policy import with_validated_tool_overrides
from shared.runtime.core.expert_skills import (
    ABSENT,
    MAX_DECLARED_SKILL_BYTES,
    SkillsDeclarationError,
    SkillsResolutionError,
    declared_skill_ids,
    declared_skills,
    imply_skill_tool,
    normalize_skills_key,
    resolve_declared_skills,
    validate_skills_declaration,
)
from shared.runtime.core.loader import deep_merge, load_agent_config_from_dict
from shared.runtime.core.skill_resolution import (
    filter_bound_skills,
    scope_skills_for_tools,
)
from shared.runtime.core.srw_manifest_config import srw_private_config
from shared.runtime.core.tool_policy import normalize_tool_policy

DB_ID = "3f1c2a9e-0000-4000-8000-000000000001"


def skill_md(
    name: str, body: str = "body", description: str = "Use when testing."
) -> str:
    return f"---\nname: {name}\ndescription: {description}\n---\n{body}\n"


def inline(name: str, body: str = "body", **extra_files: str) -> dict:
    files = [{"path": "SKILL.md", "content": skill_md(name, body)}]
    files += [{"path": path, "content": text} for path, text in extra_files.items()]
    return {"inline": {"files": files}}


CATALOG = {
    "menu": [
        {"id": "code-review", "name": "code-review", "description": "Reviews code."},
        {"id": "brainstorming", "name": "brainstorming", "description": "Ideas."},
        {"id": DB_ID, "name": "my-method", "description": "Mine."},
    ],
    "files": {
        "code-review": {"SKILL.md": skill_md("code-review")},
        "brainstorming": {"SKILL.md": skill_md("brainstorming")},
        "my-method": {"SKILL.md": skill_md("my-method", "{% if x %}raw{% endif %}")},
    },
    "sources": {
        "code-review": "bundled",
        "brainstorming": "bundled",
        "my-method": "db",
    },
}


def session_blob(skills_value=ABSENT, *, request=None, catalog=CATALOG, refs=None):
    config: dict = {}
    if skills_value is not ABSENT:
        config["skills"] = skills_value
    blob = resolve_config(
        base_config_name="session_base",
        expert_row={"name": "e", "config": config},
        request_override=request,
        expert_type="session",
        skills=catalog,
        skill_refs=refs,
    )
    return filter_bound_skills(blob)


def menu_names(blob) -> list[str]:
    return [item["name"] for item in (blob.get("skills") or {}).get("menu", [])]


TOOL_AWARE = (
    'Always.\n{% if has_tool("generate_image") %}Make one.{% else %}Describe it.'
    "{% endif %}"
)
TEMPLATED_CATALOG = {
    "menu": [
        *CATALOG["menu"],
        {"id": "tool-aware", "name": "tool-aware", "description": "Follows tools."},
        {"id": "quotes", "name": "quotes", "description": "Quotes curly text."},
    ],
    "files": {
        **CATALOG["files"],
        "tool-aware": {"SKILL.md": skill_md("tool-aware", TOOL_AWARE)},
        "quotes": {"SKILL.md": skill_md("quotes", "Replace `{{PLACEHOLDER}}` keys.")},
    },
    "sources": {**CATALOG["sources"], "tool-aware": "bundled", "quotes": "bundled"},
}


# ── Skills loaded on demand: which bodies use_skill may render ───────────────
class TestTemplatesLoadedOnDemand:
    """A bundled skill's ``{% if has_tool(...) %}`` blocks reached the model
    raw when the skill was loaded with ``use_skill``. The frozen configuration
    now names the listed skills whose body is a framework template; user text
    (D5) and a skill of unknown source are never on that list."""

    def test_the_default_list_names_only_the_framework_template(self):
        blob = session_blob(catalog=TEMPLATED_CATALOG)

        # my-method holds template syntax too, but it is a user's own skill;
        # quotes is bundled, but has no block to resolve.
        assert blob["skills"]["templates"] == ["tool-aware"]

    def test_a_declared_list_names_it_too_and_never_an_inline_skill(self):
        blob = session_blob(
            [{"$ref": "tool-aware"}, inline("mine", "{% if x %}raw{% endif %}")],
            catalog=TEMPLATED_CATALOG,
        )

        assert sorted(menu_names(blob)) == ["mine", "tool-aware"]
        assert blob["skills"]["templates"] == ["tool-aware"]

    def test_a_bound_template_is_rendered_at_deployment_not_at_load(self):
        blob = session_blob(
            [{"$ref": "tool-aware", "trigger": "before_tool:read_file"}],
            catalog=TEMPLATED_CATALOG,
        )

        assert "templates" not in blob["skills"]

    def test_a_list_without_a_template_has_no_such_key(self):
        assert "templates" not in session_blob()["skills"]

    def test_a_skill_of_unknown_source_counts_as_user_text(self):
        catalog = {**TEMPLATED_CATALOG, "sources": {}}

        assert "templates" not in session_blob(catalog=catalog)["skills"]

    def test_a_roster_entrys_own_list_names_its_templates(self):
        blob = resolve_config(
            base_config_name="session_base",
            expert_row={
                "name": "e",
                "config": {
                    "subagents": {
                        "roster": {
                            "helper": {
                                "skills": [{"$ref": "tool-aware"}, inline("mine")]
                            }
                        }
                    }
                },
            },
            expert_type="session",
            skills=TEMPLATED_CATALOG,
        )

        own = blob["agent"]["subagents"]["roster"]["helper"]["_resolved_skills"]
        assert own["templates"] == ["tool-aware"]

    def test_the_tool_scoping_keeps_the_list(self):
        blob = session_blob(catalog=TEMPLATED_CATALOG)

        scoped = scope_skills_for_tools(blob["skills"], ["use_skill"])
        assert scoped["templates"] == ["tool-aware"]


# ── D2: null / None are "no skills", per layer, before the merge ─────────────
class TestNormalize:
    @pytest.mark.parametrize("value", [None, "None", "none", " NONE ", ""])
    def test_null_and_none_become_an_empty_list(self, value):
        assert normalize_skills_key({"skills": value}) == {"skills": []}

    def test_a_list_and_an_absent_key_are_left_alone(self):
        fragment = {"skills": [{"$ref": "x"}]}
        assert normalize_skills_key(fragment) is fragment
        assert normalize_skills_key({"tools": {}}) == {"tools": {}}

    def test_the_tool_policy_seam_maps_it_so_the_merge_keeps_the_key(self):
        base = {"skills": [{"$ref": "code-review"}]}
        layer = normalize_tool_policy({"skills": None})
        # deep_merge would have deleted the key for a raw None.
        assert deep_merge(base, layer) == {"skills": []}
        assert deep_merge(base, {"skills": None}) == {}

    def test_declared_skills_reads_the_three_states(self):
        assert declared_skills({}) is ABSENT
        assert declared_skills({"skills": None}) == []
        assert declared_skills({"skills": "garbage"}) == []
        assert declared_skills({"skills": [{"$ref": "x"}]}) == [{"$ref": "x"}]


# ── D6: what a save, an apply and an admission check ─────────────────────────
class TestValidate:
    def test_canonical_entries(self):
        out = validate_skills_declaration(
            [
                {"$ref": "code-review"},
                {"$ref": DB_ID.upper()},
                inline("interview-notes"),
                {"file": "skills/my-method/"},
                {"$ref": "code-review", "trigger": "before_tool:job_complete"},
            ]
        )
        assert out[0] == {"$ref": "code-review"}
        assert out[1] == {"$ref": DB_ID}
        assert out[2]["inline"]["files"][0]["path"] == "SKILL.md"
        assert out[3] == {"file": "skills/my-method"}
        assert out[4] == {
            "$ref": "code-review",
            "trigger": "before_tool:job_complete",
            "enforce": True,
        }

    @pytest.mark.parametrize(
        "value, message",
        [
            ("all", "list of skill entries"),
            ([{"$ref": "a", "inline": {}}], "exactly one"),
            ([{"$ref": "a", "colour": "red"}], "unknown keys"),
            ([{"$ref": "Bad Name"}], "$ref"),
            ([{"$ref": "app-guide"}], "reserved"),
            ([{"inline": {"files": {"SKILL.md": "x"}}}], "non-empty list"),
            ([{"inline": {"files": [{"path": "a.md", "content": "x"}]}}], "SKILL.md"),
            ([{"file": "../outside"}], "illegal file path"),
            ([{"$ref": "a"}, {"$ref": "a"}], "listed twice"),
            ([inline("a"), inline("a")], "already a skill named"),
            ([{"$ref": "a", "trigger": "phase_start:review"}], "names no phase"),
            ([{"$ref": "a", "trigger": "after_tool:x"}], "unknown trigger"),
            ([{"$ref": "a", "enforce": True}], "needs a trigger"),
            (
                [{"$ref": "a", "trigger": "before_tool:x", "read_scope": "week"}],
                "read_scope",
            ),
        ],
    )
    def test_refusals(self, value, message):
        with pytest.raises(SkillsDeclarationError, match=message.replace("$", r"\$")):
            validate_skills_declaration(value)

    def test_a_repeat_with_its_own_trigger_is_allowed(self):
        validate_skills_declaration(
            [
                inline("verify"),
                {"$ref": "verify", "trigger": "before_tool:job_complete"},
                {"$ref": "verify", "trigger": "before_tool:todo_complete"},
            ]
        )

    def test_frontmatter_credentials_are_refused(self):
        files = [
            {
                "path": "SKILL.md",
                "content": "---\nname: leak\napi_key: sk-123\n---\nbody\n",
            }
        ]
        with pytest.raises(SkillsDeclarationError, match="credential"):
            validate_skills_declaration([{"inline": {"files": files}}])

    def test_inline_text_is_capped(self):
        big = "x" * (MAX_DECLARED_SKILL_BYTES + 1)
        with pytest.raises(SkillsDeclarationError, match="limit"):
            validate_skills_declaration([inline("big", big)])

    def test_the_request_boundary_answers_422(self):
        with pytest.raises(HTTPException) as caught:
            with_validated_tool_overrides({"skills": [{"$ref": "app-guide"}]})
        assert caught.value.status_code == 422
        assert with_validated_tool_overrides({"skills": None}) == {"skills": []}

    def test_roster_entries_are_checked_too(self):
        with pytest.raises(HTTPException) as caught:
            with_validated_tool_overrides(
                {"subagents": {"roster": {"helper": {"skills": "all"}}}}
            )
        assert "subagents.roster.helper" in caught.value.detail

    def test_manifest_apply_refuses_a_bad_list(self):
        manifest = {
            "apiVersion": "srw/v1alpha1",
            "kind": "Expert",
            "spec": {
                "runtime": {
                    "adapter": "srw/v1",
                    "config": {"config": {"skills": [{"$ref": "a"}, {"$ref": "a"}]}},
                }
            },
        }
        with pytest.raises(ValueError, match="listed twice"):
            srw_private_config(manifest)

    def test_declared_ids_are_collected_from_layers_and_roster(self):
        ids = declared_skill_ids(
            [
                {"skills": [{"$ref": DB_ID}, {"$ref": "named"}]},
                None,
                {"subagents": {"roster": {"c": {"skills": [{"$ref": DB_ID.upper()}]}}}},
            ]
        )
        assert ids == {DB_ID}


# ── R1: the three states, end to end through resolve_config ──────────────────
class TestThreeStates:
    def test_absent_is_the_default_list(self):
        blob = session_blob()
        assert menu_names(blob) == ["code-review", "brainstorming", "my-method"]
        assert "sources" not in blob["skills"]
        assert "use_skill" in blob["agent"]["tools"]["skills"]

    @pytest.mark.parametrize("value", [[], None, "None"])
    def test_empty_null_and_none_are_no_skills(self, value):
        blob = session_blob(value)
        assert menu_names(blob) == []
        assert blob["agent"]["tools"]["skills"] == []
        assert blob["agent"]["skills"] == []

    def test_a_request_layer_null_turns_an_experts_list_off(self):
        blob = session_blob([{"$ref": "code-review"}], request={"skills": None})
        assert menu_names(blob) == []
        assert blob["agent"]["tools"]["skills"] == []

    def test_a_list_is_exactly_those_skills(self):
        blob = session_blob([{"$ref": "code-review"}, inline("interview-notes")])
        assert menu_names(blob) == ["code-review", "interview-notes"]
        assert set(blob["skills"]["files"]) == {"code-review", "interview-notes"}
        assert blob["agent"]["tools"]["skills"] == ["use_skill"]

    def test_a_name_resolves_to_the_runners_own_skill_first(self):
        blob = session_blob([{"$ref": "my-method"}])
        assert blob["skills"]["menu"][0]["id"] == DB_ID

    def test_a_hidden_bundled_skill_can_be_named(self):
        blob = session_blob([{"$ref": "direct-task"}])
        assert menu_names(blob) == ["direct-task"]
        assert "SKILL.md" in blob["skills"]["files"]["direct-task"]

    def test_a_db_skill_by_id_comes_from_the_prefetched_refs(self):
        refs = {
            DB_ID: {
                "id": DB_ID,
                "name": "shared-notes",
                "description": "Shared.",
                "files": {"SKILL.md": skill_md("shared-notes")},
                "source": "db",
            }
        }
        blob = session_blob([{"$ref": DB_ID}], refs=refs)
        assert menu_names(blob) == ["shared-notes"]

    def test_a_skill_the_runner_cannot_see_refuses_the_work(self):
        with pytest.raises(SkillsResolutionError, match="cannot see"):
            session_blob([{"$ref": DB_ID}])
        with pytest.raises(SkillsResolutionError, match="cannot see"):
            session_blob([{"$ref": "nobody-has-this"}])

    def test_two_skills_with_one_name_are_refused(self):
        refs = {
            DB_ID: {
                "name": "code-review",
                "files": {"SKILL.md": skill_md("code-review")},
            }
        }
        with pytest.raises(SkillsResolutionError, match="already a skill named"):
            session_blob([{"$ref": "code-review"}, {"$ref": DB_ID}], refs=refs)


# ── R2: bindings on entries ──────────────────────────────────────────────────
class TestBindings:
    def test_a_bound_inline_skill_is_frozen_verbatim_with_its_files(self):
        blob = resolve_config(
            base_config_name="worker_base",
            expert_row={
                "name": "e",
                "config": {
                    "phases": True,
                    "skills": [
                        {
                            **inline(
                                "house-style",
                                "{% if has_shell %}never rendered{% endif %}",
                                **{"references/guide.md": "ref"},
                            ),
                            "trigger": "phase_start:tactical",
                        }
                    ],
                },
            },
            expert_type="worker",
            skills=CATALOG,
        )
        blob = filter_bound_skills(blob)
        bindings = [
            e
            for e in blob["agent"]["instruction_files"]
            if e.get("skill") == "house-style"
        ]
        assert bindings and bindings[0]["trigger"] == "phase_start:tactical"
        assert "never rendered" in blob["instructions"]["house-style"]
        assert "{% if has_shell %}" in blob["instructions"]["house-style"]
        assert blob["skills"]["unrendered"] == ["house-style"]
        # The bound SKILL.md is delivered by the instructions channel; its
        # reference stays in files, and it is not in the list.
        assert blob["skills"]["files"]["house-style"] == {"references/guide.md": "ref"}
        assert "house-style" not in menu_names(blob)
        assert blob["skills"]["menu"] == []

    def test_no_skills_still_delivers_the_phase_skills_of_a_phased_job(self):
        # A2: `skills: []` takes the list and use_skill away, never the
        # framework's own phase skills.
        blob = filter_bound_skills(
            resolve_config(
                base_config_name="worker_base",
                expert_row={"name": "e", "config": {"phases": True, "skills": []}},
                expert_type="worker",
                skills=CATALOG,
            )
        )
        triggers = {
            e["skill"]: e["trigger"]
            for e in blob["agent"]["instruction_files"]
            if e.get("skill") in ("strategic-phase", "tactical-phase")
        }
        assert triggers == {
            "strategic-phase": "phase_start:strategic",
            "tactical-phase": "phase_start:tactical",
        }
        assert blob["instructions"]["strategic-phase"].strip()
        assert blob["instructions"]["tactical-phase"].strip()
        assert menu_names(blob) == []
        assert "use_skill" not in (blob["agent"].get("tools") or {}).get("skills", [])

    def test_a_job_without_phases_moves_a_tactical_binding_to_strategic(self):
        blob = resolve_config(
            base_config_name="worker_base",
            expert_row={
                "name": "e",
                "config": {
                    "phases": False,
                    "skills": [{**inline("guide"), "trigger": "phase_start:tactical"}],
                },
            },
            expert_type="worker",
            skills=CATALOG,
        )
        triggers = [
            e["trigger"]
            for e in blob["agent"]["instruction_files"]
            if e.get("skill") == "guide"
        ]
        assert triggers == ["phase_start:strategic"]

    def test_a_db_skill_named_like_a_bundled_one_delivers_the_db_body(self):
        blob = session_blob([{"$ref": "my-method", "trigger": "before_tool:read_file"}])
        assert "{% if x %}raw" in blob["instructions"]["my-method"]
        assert blob["skills"]["unrendered"] == ["my-method"]

    def test_a_bound_bundled_skill_keeps_its_references(self):
        # todo-guide links references/phase-patterns.md; before 2026-11-30
        # filter_bound_skills dropped that file with the SKILL.md.
        blob = resolve_config(
            base_config_name="worker_base",
            expert_row={"name": "e", "config": {"phases": True, "skills": []}},
            expert_type="worker",
            skills={},
        )
        blob = filter_bound_skills(blob)
        assert "references/phase-patterns.md" in blob["skills"]["files"]["todo-guide"]
        assert "SKILL.md" not in blob["skills"]["files"]["todo-guide"]


# ── R3 / D4: the tool follows the skills ─────────────────────────────────────
class TestTheToolFollowsTheSkills:
    def test_only_triggered_phase_entries_need_no_tool(self):
        blob = session_blob([{**inline("x"), "trigger": "phase_start:strategic"}])
        assert blob["agent"]["tools"]["skills"] == []

    def test_a_before_tool_entry_on_a_held_tool_binds_it(self):
        blob = session_blob([{**inline("x"), "trigger": "before_tool:read_file"}])
        assert blob["agent"]["tools"]["skills"] == ["use_skill"]

    def test_a_gate_on_a_tool_the_config_lacks_does_not_count(self):
        data = {
            "skills": [],
            "tools": {"skills": ["use_skill"], "workspace": ["read_file"]},
            "instruction_files": [
                {"skill": "cite-as-you-write", "trigger": "before_tool:cite_web"}
            ],
        }
        assert imply_skill_tool(data)["tools"]["skills"] == []

    def test_a_framework_gate_keeps_no_tool_for_an_expert_with_no_skills(self):
        # The worker overlay binds cite-as-you-write before cite_web; its
        # refusal carries the text, so `skills: []` binds no use_skill.
        data = {
            "skills": [],
            "tools": {"skills": ["use_skill"], "citation": ["cite_web"]},
            "instruction_files": [
                {"skill": "cite-as-you-write", "trigger": "before_tool:cite_web"}
            ],
        }
        assert imply_skill_tool(data)["tools"]["skills"] == []
        # Without a declaration it still binds it, as before.
        data.pop("skills")
        data["tools"]["skills"] = []
        assert imply_skill_tool(data)["tools"]["skills"] == ["use_skill"]

    def test_the_switch_empties_the_list_even_when_a_gate_keeps_the_tool(self):
        blob = resolve_config(
            base_config_name="worker_base",
            expert_row={
                "name": "e",
                "config": {"phases": False, "tools": {"skills": []}},
            },
            expert_type="worker",
            skills=CATALOG,
        )
        blob = filter_bound_skills(blob)
        assert menu_names(blob) == []

    def test_the_legacy_switch_still_turns_the_list_off(self):
        blob = session_blob(
            [{"$ref": "code-review"}], request={"tools": {"skills": []}}
        )
        assert blob["agent"]["tools"]["skills"] == []

    def test_a_capture_without_skills_content_still_derives_the_tool(self):
        capture: dict = {}
        resolve_config(
            base_config_name="session_base",
            expert_row={"name": "e", "config": {"skills": []}},
            expert_type="session",
            capture=capture,
        )
        assert capture["merged_fragment"]["tools"]["skills"] == []

    def test_imply_is_idempotent(self):
        data = {"skills": [{"$ref": "a"}], "tools": {"skills": []}}
        once = imply_skill_tool(data)
        assert imply_skill_tool(once) == once

    def test_the_loader_backstop_follows_a_declaration(self):
        base = {
            "agent_id": "t",
            "display_name": "T",
            "tools": {"skills": ["use_skill"]},
        }
        assert load_agent_config_from_dict({**base, "skills": []}).tools.skills == []
        assert load_agent_config_from_dict(base).tools.skills == ["use_skill"]
        assert load_agent_config_from_dict(
            {**base, "skills": [{"$ref": "a"}]}
        ).tools.skills == ["use_skill"]


# ── D5: what reaches the agent ───────────────────────────────────────────────
class TestRuntime:
    def test_without_the_tool_the_list_goes_but_bound_references_stay(self):
        payload = {
            "menu": [{"name": "a", "description": "A"}],
            "files": {"a": {"SKILL.md": "x"}, "bound": {"references/r.md": "r"}},
        }
        scoped = scope_skills_for_tools(payload, ["read_file"])
        assert scoped["menu"] == []
        assert scoped["files"] == {"bound": {"references/r.md": "r"}}

    def test_a_file_entry_reads_the_experts_folder(self, tmp_path):
        folder = tmp_path / "skills" / "mine"
        (folder / "references").mkdir(parents=True)
        (folder / "SKILL.md").write_text(skill_md("mine"))
        (folder / "references" / "r.md").write_text("r")
        resolved = resolve_declared_skills(
            [{"file": "skills/mine"}], catalog={}, deployment_dir=str(tmp_path)
        )
        assert [m["name"] for m in resolved.menu] == ["mine"]
        assert resolved.files["mine"] == {
            "SKILL.md": skill_md("mine"),
            "references/r.md": "r",
        }
        assert resolved.sources["mine"] == "file"

    def test_a_file_entry_without_an_expert_folder_is_refused(self):
        with pytest.raises(SkillsResolutionError, match="srw CLI"):
            resolve_declared_skills([{"file": "skills/x"}], catalog={})

    def test_a_file_entry_cannot_leave_the_expert_folder(self, tmp_path):
        (tmp_path / "inside").mkdir()
        with pytest.raises(SkillsResolutionError):
            resolve_declared_skills(
                [{"file": "inside/missing"}], catalog={}, deployment_dir=str(tmp_path)
            )


# ── Children: their own list, or the parent's ────────────────────────────────
class TestChildren:
    def _blob(self, entry: dict) -> dict:
        return resolve_config(
            base_config_name="session_base",
            expert_row={
                "name": "e",
                "config": {"subagents": {"roster": {"helper": entry}}},
            },
            expert_type="session",
            skills=CATALOG,
        )

    def test_an_entry_with_skills_gets_its_own_list_and_the_tool(self):
        blob = self._blob(
            {
                "skills": [
                    {"$ref": "code-review"},
                    {**inline("gate"), "trigger": "before_tool:read_file"},
                ]
            }
        )
        entry = blob["agent"]["subagents"]["roster"]["helper"]
        own = entry["_resolved_skills"]
        assert [m["name"] for m in own["menu"]] == ["code-review"]
        # A child has no instructions channel: the bound SKILL.md rides files.
        assert "SKILL.md" in own["files"]["gate"]
        assert {
            "skill": "gate",
            "trigger": "before_tool:read_file",
            "enforce": True,
        } in (entry["instruction_files"])
        assert entry["tools"]["skills"] == ["use_skill"]

    def test_an_entry_with_no_skills_has_no_tool(self):
        entry = self._blob({"skills": []})["agent"]["subagents"]["roster"]["helper"]
        assert entry["tools"]["skills"] == []
        assert entry["_resolved_skills"] == {"menu": [], "files": {}}

    def test_an_entry_without_a_declaration_inherits_at_spawn(self):
        entry = self._blob({})["agent"]["subagents"]["roster"]["helper"]
        assert "_resolved_skills" not in entry

    def test_the_child_list_is_its_own_or_its_parents(self):
        from types import SimpleNamespace

        from agent.subagents.child import _apply_child_skills

        parent = SimpleNamespace(config={"_resolved_skills": {"menu": [{"name": "p"}]}})
        cfg = SimpleNamespace(extra={})
        _apply_child_skills(cfg, None, parent, ["use_skill"])
        assert cfg.extra["_resolved_skills"]["menu"] == [{"name": "p"}]

        own = {"menu": [{"name": "c"}], "files": {"c": {"SKILL.md": "x"}}}
        _apply_child_skills(cfg, own, parent, ["use_skill"])
        assert cfg.extra["_resolved_skills"]["menu"] == [{"name": "c"}]

        _apply_child_skills(cfg, own, parent, ["read_file"])
        assert cfg.extra["_resolved_skills"]["menu"] == []

    def test_child_files_never_overwrite_the_parents(self):
        from agent.subagents.child import write_child_skill_files

        class Workspace:
            def __init__(self):
                self.files = {"skills/c/SKILL.md": "parent"}
                self.backend = SimpleNamespace(mkdir=lambda path: None)

            def exists(self, path):
                return path in self.files

            def write_file(self, path, content):
                self.files[path] = content

        from types import SimpleNamespace

        ws = Workspace()
        write_child_skill_files(
            {"files": {"c": {"SKILL.md": "child", "references/r.md": "r"}}},
            ws,
            handle="h",
        )
        assert ws.files == {
            "skills/c/SKILL.md": "parent",
            "skills/c/references/r.md": "r",
        }


# ── D3: DB skills by id are fetched as the runner sees them ──────────────────
class TestPrefetch:
    async def _prefetch(self, row: dict | None, user_id: str = "u1") -> dict:
        from types import SimpleNamespace
        from unittest.mock import AsyncMock

        from orchestrator.services.expert_catalog import ExpertCatalogService

        store = SimpleNamespace(
            get_skill_by_id=AsyncMock(return_value=row),
            get_skill_files=AsyncMock(return_value={"SKILL.md": skill_md("shared")}),
        )
        catalog = ExpertCatalogService(SimpleNamespace(store=store, state=None))
        return await catalog.prefetch_skill_refs(
            [{"skills": [{"$ref": DB_ID}]}], user_id=user_id
        )

    def _row(self, **extra) -> dict:
        return {
            "id": DB_ID,
            "name": "shared",
            "display_name": "Shared",
            "description": "d",
            "icon": "x",
            "color": "#fff",
            "tags": [],
            "owner_id": "u1",
            "is_global": False,
            **extra,
        }

    @pytest.mark.asyncio
    async def test_an_owned_skill_is_fetched(self):
        found = await self._prefetch(self._row())
        assert found[DB_ID]["name"] == "shared"
        assert found[DB_ID]["source"] == "db"
        assert "SKILL.md" in found[DB_ID]["files"]

    @pytest.mark.asyncio
    async def test_a_global_skill_is_fetched_for_anyone(self):
        found = await self._prefetch(self._row(owner_id="u2", is_global=True))
        assert DB_ID in found

    @pytest.mark.asyncio
    async def test_someone_elses_private_skill_is_not(self):
        assert await self._prefetch(self._row(owner_id="u2")) == {}
        assert await self._prefetch(None) == {}


# ── The public example parses and resolves ───────────────────────────────────
def test_the_manifest_example_is_a_valid_skills_list():
    from pathlib import Path

    import yaml

    root = Path(__file__).resolve().parents[1] / "examples" / "manifests"
    document = yaml.safe_load((root / "expert-with-skills.yaml").read_text())
    private = srw_private_config(document)
    declared = private["config"]["skills"]
    resolved = resolve_declared_skills(
        declared, catalog=CATALOG | {"menu": [], "files": {}}, deployment_dir=str(root)
    )
    assert [m["name"] for m in resolved.menu] == ["brainstorming", "interview-notes"]
    assert "references/template.md" in resolved.files["interview-notes"]
    assert resolved.bindings == [
        {"skill": "house-style", "trigger": "phase_start:tactical", "enforce": True}
    ]


# ── D3 / R4: an expert save refuses a skill its author cannot see ────────────
class TestSaveTimeRefs:
    def _catalog(self, *, visible=(), row=None):
        from pathlib import Path
        from types import SimpleNamespace
        from unittest.mock import AsyncMock

        from orchestrator.services.expert_catalog import ExpertCatalogService

        store = SimpleNamespace(
            list_skills_visible=AsyncMock(
                return_value=[{"name": name} for name in visible]
            ),
            get_skill_by_id=AsyncMock(return_value=row),
            get_skill_files=AsyncMock(return_value={"SKILL.md": skill_md("x")}),
        )
        config_dir = Path(__file__).resolve().parents[1] / "config"
        return ExpertCatalogService(
            SimpleNamespace(
                store=store,
                state=SimpleNamespace(skills=None),
                get_config_dir=lambda: config_dir,
            )
        )

    @pytest.mark.asyncio
    async def test_bundled_hidden_own_and_inline_names_pass(self):
        await self._catalog(visible=["my-method"]).require_visible_skill_refs(
            {
                "skills": [
                    {"$ref": "code-review"},
                    {"$ref": "direct-task"},
                    {"$ref": "my-method"},
                    inline("house"),
                    {"$ref": "house", "trigger": "before_tool:read_file"},
                ],
                "subagents": {"roster": {"c": {"skills": [{"$ref": "brainstorming"}]}}},
            },
            user={"id": "u1"},
        )

    @pytest.mark.asyncio
    async def test_an_unknown_name_is_refused(self):
        with pytest.raises(HTTPException) as caught:
            await self._catalog().require_visible_skill_refs(
                {"subagents": {"roster": {"c": {"skills": [{"$ref": "nope-nope"}]}}}},
                user={"id": "u1"},
            )
        assert caught.value.status_code == 422 and "nope-nope" in caught.value.detail

    @pytest.mark.asyncio
    async def test_another_users_private_id_is_refused_even_for_an_admin(self):
        row = {"id": DB_ID, "name": "x", "owner_id": "u2", "is_global": False}
        with pytest.raises(HTTPException) as caught:
            await self._catalog(row=row).require_visible_skill_refs(
                {"skills": [{"$ref": DB_ID}]}, user={"id": "u1", "is_admin": True}
            )
        assert caught.value.status_code == 422

    @pytest.mark.asyncio
    async def test_an_own_id_passes(self):
        row = {
            "id": DB_ID,
            "name": "x",
            "display_name": "X",
            "icon": "i",
            "color": "c",
            "owner_id": "u1",
            "is_global": False,
        }
        await self._catalog(row=row).require_visible_skill_refs(
            {"skills": [{"$ref": DB_ID}]}, user={"id": "u1"}
        )
