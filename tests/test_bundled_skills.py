"""Bundled skill fixtures must be valid and (where claimed) script-bearing."""

import re
from pathlib import Path

import yaml

from shared.runtime.core.loader import render_instruction_content
from shared.runtime.core.skill_format import parse_skill_md, skill_identity

_SKILLS = Path(__file__).resolve().parents[1] / "config" / "skills"


def _skill_dirs():
    return sorted(d for d in _SKILLS.iterdir() if (d / "SKILL.md").is_file())


def test_every_bundled_skill_parses_and_respects_limits():
    """Format contract for ALL bundled skills (current + future): frontmatter
    parses, name matches the directory, and the two ENFORCED limits hold
    (name <= 64 chars, description <= 1024 chars — per the authoring rubric).
    This is the only coverage the model-invoked skills (brainstorming,
    systematic-debugging, verify-before-done, code-review) get, since they ride
    the catalog rather than the binding mechanism in test_skill_bindings.py."""
    dirs = _skill_dirs()
    assert dirs, "no bundled skills found under config/skills/"
    for d in dirs:
        md = (d / "SKILL.md").read_text(encoding="utf-8")
        fm, body = parse_skill_md(md)
        name, desc = skill_identity(fm)
        assert name == d.name, f"{d.name}: frontmatter name {name!r} != dir name"
        assert 0 < len(name) <= 64, f"{d.name}: name length {len(name)} out of range"
        assert desc and desc.strip(), f"{d.name}: missing/empty description"
        assert len(desc) <= 1024, f"{d.name}: description {len(desc)} > 1024 chars"
        assert body.strip(), f"{d.name}: empty body"


def test_bundled_word_count_skill_is_valid_and_script_bearing():
    root = _SKILLS / "word-count"
    md = (root / "SKILL.md").read_text(encoding="utf-8")

    # Frontmatter parses and carries the two required fields.
    assert md.startswith("---\n")
    frontmatter = yaml.safe_load(md.split("---\n", 2)[1])
    assert frontmatter["name"] == "word-count"
    assert isinstance(frontmatter.get("description"), str)
    assert frontmatter["description"].strip()

    # It is genuinely script-bearing, and the body points at the script.
    assert (root / "scripts" / "wordcount.py").exists()
    assert "scripts/wordcount.py" in md


def test_verify_before_done_uses_shell_checks_only_when_available():
    """A shell-less Scholar must not be instructed to call an absent runner."""
    md = (_SKILLS / "verify-before-done" / "SKILL.md").read_text(encoding="utf-8")

    with_shell = render_instruction_content(
        md,
        ["run_command", "file_exists", "read_file", "get_citation"],
    )
    without_shell = render_instruction_content(
        md,
        ["file_exists", "read_file", "get_citation"],
    )
    with_git = render_instruction_content(
        md,
        ["file_exists", "read_file", "git_diff"],
    )

    assert "`run_command` with the test/build/lint command" in with_shell
    assert "`wc -w`" in with_shell
    assert "this Expert does not include the shell tools" not in with_shell

    assert "run_command" not in without_shell
    assert "`wc -w`" not in without_shell
    assert "This workspace has no command runner" not in without_shell
    flat = " ".join(without_shell.split())
    assert "this Expert does not include the shell tools" in flat
    assert "may well have a shell" in flat
    assert "call `file_exists` once" in without_shell
    assert "call `read_file` once" in without_shell
    assert "repeat an unchanged evidence bundle" in without_shell
    assert "No Git-history check is required" in without_shell
    assert "Git history is optional orientation" in with_git
    assert "use `git_diff` once" in with_git
    assert "instructions.md" in without_shell
    assert "completion_note" in without_shell
    assert "{%" not in without_shell


def _flat(text):
    return " ".join(text.split())


_CONTAINER_NO_SHELL = [
    "read_file",
    "file_exists",
    "job_complete",
]  # General Worker-like
_VIRTUAL_ENGINEER = _CONTAINER_NO_SHELL + ["request_workspace_upgrade"]


def test_strategic_phase_exits_early_only_when_the_expert_lacks_the_shell():
    md = (_SKILLS / "strategic-phase" / "SKILL.md").read_text(encoding="utf-8")

    expert = _flat(render_instruction_content(md, _CONTAINER_NO_SHELL))
    with_shell = render_instruction_content(md, _CONTAINER_NO_SHELL + ["run_command"])
    tier = render_instruction_content(md, _VIRTUAL_ENGINEER)

    assert "this Expert does not include the shell tools" in expert
    assert "`job_complete` now with confidence 0" in expert
    assert "such as Engineer" in expert
    assert "none of your tools can perform" in expert
    for other in (with_shell, tier):
        assert "this Expert does not include the shell tools" not in other
        assert "such as Engineer" not in other
    assert "{%" not in expert
    for other in (with_shell, tier):
        assert "plan.md.\n\nReview protocol:" in other
    raw = render_instruction_content(md, _CONTAINER_NO_SHELL)
    assert "plan.md.\n\nCheck first" in raw
    assert "such as Engineer.\n\nReview protocol:" in raw


def test_verify_before_done_blames_the_tier_when_an_upgrade_tool_is_bound():
    md = (_SKILLS / "verify-before-done" / "SKILL.md").read_text(encoding="utf-8")

    tier = _flat(render_instruction_content(md, _VIRTUAL_ENGINEER))
    expert = _flat(render_instruction_content(md, _CONTAINER_NO_SHELL))

    assert "This workspace has no command runner" in tier
    assert "request_workspace_upgrade" in tier
    assert "such as Engineer" not in tier
    assert "confidence 0" not in tier

    assert "this Expert does not include the shell tools" in expert
    assert "request_workspace_upgrade" not in expert
    # A job without phases says it with the argument of job_complete.
    assert "Call `job_complete` with `task_status` set to `could_not_do`." in expert
    assert "In a strategic phase" not in expert
    assert "such as Engineer" in expert

    phased = _flat(
        render_instruction_content(md, _CONTAINER_NO_SHELL + ["next_phase_todos"])
    )
    assert "call `job_complete` with confidence 0" in phased
    assert "completion_note" in phased
    assert "such as Engineer" in phased


def test_verify_before_done_does_not_blame_expert_when_shell_helpers_are_bound():
    md = (_SKILLS / "verify-before-done" / "SKILL.md").read_text(encoding="utf-8")
    rendered = _flat(
        render_instruction_content(md, ["shell_read", "cancel_command", "job_complete"])
    )
    assert "You have no tool that runs commands." in rendered
    assert "this Expert does not include" not in rendered
    assert "such as Engineer" not in rendered


def test_verify_before_done_reports_when_no_artifact_checker_is_available():
    md = (_SKILLS / "verify-before-done" / "SKILL.md").read_text(encoding="utf-8")

    rendered = render_instruction_content(md, [])

    assert "no deterministic workspace checker is available" in rendered
    assert "file_exists" not in rendered
    assert "read_file" not in rendered
    assert "run_command" not in rendered
    assert "{%" not in rendered


def test_bundled_code_review_skill_is_valid_and_on_topic():
    root = _SKILLS / "code-review"
    md = (root / "SKILL.md").read_text(encoding="utf-8")
    fm, body = parse_skill_md(md)
    name, desc = skill_identity(fm)
    assert name == "code-review"
    # Trigger scopes to reviewing someone else's work and disambiguates from the
    # author's own pre-completion self-check (verify-before-done).
    assert "review" in desc.lower()
    assert "verify-before-done" in desc
    # Body carries the load-bearing review machinery: severity-triaged findings
    # and an explicit verdict (not a vibe-based "looks good").
    assert "Severity" in body and "Verdict" in body
    assert "request-changes" in body


def test_bundled_project_onboarding_skill_is_valid_and_on_topic():
    root = _SKILLS / "project-onboarding"
    md = (root / "SKILL.md").read_text(encoding="utf-8")
    fm, body = parse_skill_md(md)
    name, desc = skill_identity(fm)
    assert name == "project-onboarding"
    # Trigger scopes to orienting in an existing body of work and disambiguates
    # from both verify-before-done (checking your own finished work) and
    # research-guide (investigating a question to produce findings).
    assert "verify-before-done" in desc
    assert "research-guide" in desc
    # Generalized past a codebase: the body must treat a project as a connector
    # bundle, not assume a repo.
    assert "connector" in body.lower()
    assert "datasource" not in body.lower()
    # Body carries the two load-bearing halves: the source-of-truth/provenance
    # honesty move and an explicit termination rule (orientation must stop).
    assert "source of truth" in body.lower()
    assert "stop" in body.lower()


def test_bundled_app_guide_skill_is_valid_and_indexes_its_references():
    root = _SKILLS / "app-guide"
    md = (root / "SKILL.md").read_text(encoding="utf-8")
    fm, body = parse_skill_md(md)
    name, desc = skill_identity(fm)
    assert name == "app-guide"
    # Trigger scopes to the USER asking about the product and disambiguates
    # from orienting yourself in the user's project content.
    assert "repository orientation" in desc
    assert "application/code questions" in desc
    # The grounding contract is the skill's whole point: retrieve-then-answer
    # from the bundled usage docs, never from priors.
    assert "focused reference" in desc
    assert "priors" in body
    assert "read_product_guide" in desc and "read_product_guide" in body
    assert "skills/app-guide/" in body
    assert "attach the datasource" not in body
    # The body's routing index and the files on disk must agree in both
    # directions: every bundled doc is routable, every routed path exists.
    on_disk = {f"references/{p.name}" for p in (root / "references").glob("*.md")}
    assert on_disk, "app-guide must bundle reference docs"
    indexed = set(re.findall(r"references/[a-z0-9-]+\.md", body))
    assert indexed == on_disk


def test_bundled_tdd_skill_is_valid_and_on_topic():
    root = _SKILLS / "test-driven-development"
    md = (root / "SKILL.md").read_text(encoding="utf-8")
    fm, body = parse_skill_md(md)
    name, desc = skill_identity(fm)
    assert name == "test-driven-development"
    # Trigger self-scopes to code and disambiguates from the two sibling skills
    # whose machinery overlaps (the end gate vs. diagnosing a failure).
    assert "verify-before-done" in desc
    assert "systematic-debugging" in desc
    # Body carries the evidence-backed core (small verified increments, not the
    # coverage ritual) and the load-bearing honesty step: see the test fail first.
    assert "fail" in body.lower()
    assert "refactor" in body.lower()
    # The honest boundary section — TDD is not for every task.
    assert "skip it" in body.lower()


def test_phase_skills_are_catalog_hidden_and_bound():
    """U2: the worker's phase guidance is two bundled skills that never enter a
    catalog (``catalog: hidden``) and reach the worker only through the
    ``phase_start`` bindings of the worker overlay."""
    from shared.runtime.core.loader import PHASE_SKILLS, load_role_base
    from shared.runtime.core.skill_format import is_catalog_hidden

    bindings = {
        e["skill"]: e
        for e in load_role_base("worker")["instruction_files"]
        if e.get("skill") in PHASE_SKILLS.values()
    }
    for phase, skill in PHASE_SKILLS.items():
        md = (_SKILLS / skill / "SKILL.md").read_text(encoding="utf-8")
        fm, body = parse_skill_md(md)
        name, desc = skill_identity(fm)
        assert name == skill
        assert is_catalog_hidden(fm), f"{skill} must be catalog: hidden"
        assert {"phase", "worker"} <= set(fm.get("tags", [])), skill
        assert fm.get("display_name"), skill
        assert "phase_start" in desc, skill
        # Family-agnostic body: the family variants and the {phase_number}
        # placeholder are gone; the Jinja conditionals stay.
        assert "{phase_number}" not in body, skill
        assert f"You are in {phase.upper()} mode." in body, skill
        assert "whole" in body and "[PHASE_TRANSITION]" in body, skill
        # The block factory adds the "[phase: X] ..." header — the body must not.
        assert "[phase:" not in body, skill
        binding = bindings[skill]
        assert binding["trigger"] == f"phase_start:{phase}"
        assert binding["enforce"] is False
    assert "{% if has_shell" in (_SKILLS / "tactical-phase" / "SKILL.md").read_text()
    # The heavy-path delegation paragraph left with delegate_work (U3 WP4);
    # the generic delegation rules are a tool-gated runtime floor, not skill
    # prose, and the per-expert stance lives in the expert's own phase skills.
    strategic = (_SKILLS / "strategic-phase" / "SKILL.md").read_text()
    assert "delegate_work" not in strategic and "has_tool(" not in strategic


# ---------------------------------------------------------------------------
# Office deliverable skills: catalog entries whose bundled files must exist,
# be text (binary skill files are silently dropped on the way to the
# workspace) and parse.
# ---------------------------------------------------------------------------

OFFICE_SKILLS = (
    "pdf-report",
    "charts",
    "data-analysis",
    "spreadsheet",
    "document",
    "slides",
    # Not an office format, but the same contract: a catalog skill whose
    # bundled scripts and references must ship as text and compile.
    "image",
)


def test_office_skills_are_catalog_entries_with_text_only_files():
    for skill in OFFICE_SKILLS:
        root = _SKILLS / skill
        fm, body = parse_skill_md((root / "SKILL.md").read_text(encoding="utf-8"))
        assert not fm.get("catalog"), f"{skill} must stay in the model-invoked catalog"
        assert fm.get("display_name") and fm.get("icon") and fm.get("tags"), skill
        for path in root.rglob("*"):
            if path.is_file():
                assert "__pycache__" not in path.parts, path
                path.read_text(encoding="utf-8")  # raises on a binary file


def test_office_skill_paths_named_in_any_skill_exist():
    """Every skills/<name>/<path> a SKILL.md names must ship, so the agent
    never runs a script that is not there."""
    pattern = re.compile(
        r"skills/([a-z0-9-]+)/((?:scripts|assets|references|templates)/[\w./-]+\.\w+)"
    )
    for skill in OFFICE_SKILLS:
        text = (_SKILLS / skill / "SKILL.md").read_text(encoding="utf-8")
        for owner, rel in pattern.findall(text):
            assert (_SKILLS / owner / rel).is_file(), (
                f"{skill} names missing skills/{owner}/{rel}"
            )


def test_office_skill_scripts_compile():
    for skill in OFFICE_SKILLS:
        for script in (_SKILLS / skill).rglob("*.py"):
            compile(script.read_text(encoding="utf-8"), str(script), "exec")


def test_office_skill_descriptions_point_at_their_siblings():
    for skill in OFFICE_SKILLS:
        fm, _ = parse_skill_md(
            (_SKILLS / skill / "SKILL.md").read_text(encoding="utf-8")
        )
        _, desc = skill_identity(fm)
        siblings = [s for s in OFFICE_SKILLS if s != skill and f"`{s}`" in desc]
        assert siblings, f"{skill}: description names no sibling skill"


def test_image_skill_offers_only_the_ways_in_that_are_bound():
    """The image skill names generate_image only when a model is pinned, and
    the shell scripts only when there is a shell (image_generation WP2)."""
    md = (_SKILLS / "image" / "SKILL.md").read_text(encoding="utf-8")
    full = render_instruction_content(
        md, ["generate_image", "run_command", "read_file", "compose_images"]
    )
    virtual = render_instruction_content(md, ["read_file", "compose_images"])

    assert "`generate_image`. It saves into the" in full
    assert "skills/image/scripts/batch.py --max-spend" in full
    assert "No image model is pinned here" not in full

    assert "No image model is pinned here" in virtual
    assert "Settings → Models → Defaults → Image generation" in virtual
    assert "batch.py" not in virtual
    assert "these need a shell" in virtual
    for rendered in (full, virtual):
        assert "{%" not in rendered and "region=[left, top, right, bottom]" in rendered


def test_bundled_refine_design_skill_is_srw_native():
    """refine-design (vault features/refine_design_skill.md WP3) is the SRW copy of
    the owner's Claude Code skill: same procedure, SRW's delegation mechanics."""
    from shared.tool_catalog import get_available_tools

    root = _SKILLS / "refine-design"
    md = (root / "SKILL.md").read_text(encoding="utf-8")
    fm, body = parse_skill_md(md)
    name, desc = skill_identity(fm)
    assert name == "refine-design"
    # Trigger: an existing note to make implementation-ready; the siblings
    # that cover a single decision and a single question are named.
    assert "already exists" in desc and "implement" in desc
    assert "brainstorming" in desc and "research-guide" in desc
    assert "delegate_agent" in desc
    assert len(body.splitlines()) < 500

    # SRW's delegation, not another harness's tools or arguments.
    for foreign in (
        "$ARGUMENTS",
        "Agent tool",
        "general-purpose",
        '"opus"',
        "WebSearch",
    ):
        assert foreign not in body, foreign
    assert "## Fan out here (SRW)" in body
    assert ".subagents/<handle>/report.md" in body
    assert "Agent Settings → Tools → Delegation" in " ".join(body.split())

    # Every tool the body names in backticks exists in the catalog.
    catalog = get_available_tools()
    named_tools = {
        t
        for t in re.findall(r"`([a-z][a-z0-9]*(?:_[a-z0-9]+)+)`", body)
        if t not in {"run_in_background", "subagent_type"}  # delegate_agent arguments
    }
    assert {"delegate_agent", "kb_update", "git_status"} <= named_tools
    assert named_tools <= set(catalog), named_tools - set(catalog)

    # The research child it names is read-only, as the body claims.
    explorer = yaml.safe_load(
        (_SKILLS.parent / "subagents" / "explorer" / "config.yaml").read_text()
    )["spec"]["runtime"]["config"]["config"]
    assert explorer["write_policy"] == "none"
    assert "write_file" not in explorer["tools"]["workspace"]
    assert "explorer" in body and "`reader`" in body

    # The body and the reference files agree in both directions.
    on_disk = {
        f"skills/refine-design/references/{p.name}"
        for p in (root / "references").glob("*.md")
    }
    named = set(re.findall(r"skills/refine-design/references/[a-z_]+\.md", body))
    assert on_disk and named == on_disk
    brief = (root / "references" / "brief.md").read_text(encoding="utf-8")
    assert "skills/refine-design/references/report.md" in brief
    assert "final message is your report" in brief
