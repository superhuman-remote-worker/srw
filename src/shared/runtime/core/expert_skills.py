"""Skills an expert declares in its config: the top-level ``skills:`` list.

Design: knowledge-base/knowledge/features/expert_skills.md.

Three states, decided on the MERGED config (owner ruling R1):

* the key is absent -> the default list (``gather_in_scope_skills``: bundled
  skills plus the person's own and the global ones), exactly as before;
* ``skills: []`` -> no skills. ``null`` / ``None`` mean the same and are
  mapped to ``[]`` per layer by :func:`normalize_skills_key`, because
  ``deep_merge`` reads ``None`` as "delete this key", which would turn "no
  skills" into "the default list";
* a list -> exactly the listed skills.

Each entry has one source and an optional binding (ruling R2):

* ``$ref``: a skill already in SRW -- a name (resolved the way the default
  list shows it: the person's own, then a global one, then the bundled one)
  or a DB skill id;
* ``inline``: the skill written out, ``{files: [{path, content}, ...]}``
  with a ``SKILL.md`` whose frontmatter names it;
* ``file``: a skill folder relative to the expert's own folder (ruling R4,
  the Kustomize way: the ``srw`` CLI inlines it before sending, so on the
  server only an installed expert's asset folder is ever read).

An entry without ``trigger`` goes into the model-invoked list. An entry with
one becomes an ``instruction_files`` binding (same fields as
``InstructionFileEntry``), appended after the merge so the role overlay's
framework bindings are never replaced.

Three things are called "skills"; keep them apart:

* ``skills`` (this module): the declaration at the top of a config fragment;
* ``tools.skills``: the tool category that holds ``use_skill``;
* ``blob["skills"]``: the resolved payload ``{menu, files, ...}`` that sits
  beside ``blob["agent"]`` in a frozen config.

Pure: no database, no framework. Disk reads are limited to bundled skills
(``config/skills``) and ``file:`` folders under an installed expert's asset
directory.
"""

from __future__ import annotations

import copy
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional

from shared.runtime.core.skill_format import (
    SKILL_MD,
    SkillFormatError,
    is_catalog_hidden,
    parse_skill_md,
    skill_identity,
    validate_skill_files,
    validate_skill_name,
    validate_skill_path,
)
from shared.tool_catalog.names import SKILL_TOOL_NAME

SKILLS_KEY = "skills"
SOURCE_KEYS = ("$ref", "inline", "file")
BINDING_KEYS = ("trigger", "enforce", "phases", "read_scope", "max_read_age_turns")

#: At most this many files in one inline or ``file:`` skill.
MAX_SKILL_FILES = 100
#: At most this much inline skill text in one config fragment: the same cap
#: as one manifest source (``shared/manifests/validation.py``).
MAX_DECLARED_SKILL_BYTES = 1024 * 1024

#: Where a resolved skill came from. Bodies from ``db`` and ``inline`` are
#: user-authored and are never put through the Jinja renderer.
SOURCE_BUNDLED = "bundled"
SOURCE_DB = "db"
SOURCE_INLINE = "inline"
SOURCE_FILE = "file"
UNRENDERED_SOURCES = frozenset({SOURCE_DB, SOURCE_INLINE})
#: Sources whose text is the framework's own (shipped with SRW or read from a
#: bundled expert's folder): only these may be rendered as a template.
TEMPLATE_SOURCES = frozenset({SOURCE_BUNDLED, SOURCE_FILE})
#: Key of the skills payload that names the listed skills whose ``SKILL.md``
#: is a framework template: ``use_skill`` renders these against the tools
#: bound at the time of the call, and no other skill.
TEMPLATES_KEY = "templates"

_UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
_TOOL_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_PHASE_NAMES = ("strategic", "tactical")


class SkillsDeclarationError(ValueError):
    """A ``skills:`` list that is not well formed (an authoring error)."""


class SkillsResolutionError(ValueError):
    """A well-formed ``skills:`` list that names something the runner cannot
    get: a skill they cannot see, or a ``file:`` folder that does not exist."""


class _Absent:
    """The key is not in the config (the default list)."""

    _instance: "Optional[_Absent]" = None

    def __new__(cls) -> "_Absent":
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return "ABSENT"


ABSENT = _Absent()


# ---------------------------------------------------------------------------
# Per layer: null / None -> []
# ---------------------------------------------------------------------------


def normalize_skills_key(fragment: Any) -> Any:
    """Return ``fragment`` with ``skills: null`` / ``None`` written as ``[]``.

    Runs on every config layer before it is merged (it is called from
    ``normalize_tool_policy``, the per-layer seam). Never mutates the input;
    a fragment that needs no change is returned by identity. Anything else
    that is not a list is left for :func:`validate_skills_declaration` to
    refuse.
    """
    if not isinstance(fragment, dict) or SKILLS_KEY not in fragment:
        return fragment
    value = fragment[SKILLS_KEY]
    if value is None or (
        isinstance(value, str) and value.strip().lower() in ("", "none")
    ):
        return {**fragment, SKILLS_KEY: []}
    return fragment


def declared_skills(data: Any) -> Any:
    """The merged declaration: :data:`ABSENT` or a list.

    Tolerant on purpose (resolution-time readers): a value that is neither
    falls back to ``[]``, i.e. no skills -- never silently to the default list.
    """
    if not isinstance(data, dict) or SKILLS_KEY not in data:
        return ABSENT
    value = normalize_skills_key({SKILLS_KEY: data[SKILLS_KEY]})[SKILLS_KEY]
    return value if isinstance(value, list) else []


# ---------------------------------------------------------------------------
# Validation (save, apply, admission)
# ---------------------------------------------------------------------------


def is_uuid_ref(ref: Any) -> bool:
    return isinstance(ref, str) and bool(_UUID_RE.fullmatch(ref.strip()))


def _is_reserved(name: str) -> bool:
    from shared.runtime.core.skill_resolution import is_reserved_system_skill_name

    return is_reserved_system_skill_name(name)


def _validate_binding(entry: Mapping[str, Any], where: str) -> dict[str, Any]:
    present = {key: entry[key] for key in BINDING_KEYS if key in entry}
    if not present:
        return {}
    trigger = present.get("trigger")
    if not isinstance(trigger, str) or not trigger.strip():
        raise SkillsDeclarationError(
            f"{where}: a binding needs a trigger: phase_start:strategic, "
            "phase_start:tactical or before_tool:<tool>"
        )
    trigger = trigger.strip()
    kind, _, target = trigger.partition(":")
    if kind == "phase_start":
        if target not in _PHASE_NAMES:
            raise SkillsDeclarationError(
                f"{where}: trigger {trigger!r} names no phase; write "
                "phase_start:strategic or phase_start:tactical"
            )
    elif kind == "before_tool":
        if not _TOOL_NAME_RE.fullmatch(target):
            raise SkillsDeclarationError(
                f"{where}: trigger {trigger!r} names no tool; write before_tool:<tool>"
            )
    else:
        raise SkillsDeclarationError(
            f"{where}: unknown trigger {trigger!r}; write phase_start:strategic, "
            "phase_start:tactical or before_tool:<tool>"
        )
    enforce = present.get("enforce", True)
    if not isinstance(enforce, bool):
        raise SkillsDeclarationError(f"{where}: enforce must be true or false")
    from shared.runtime.core.loader import InstructionFileEntry

    try:
        checked = InstructionFileEntry(
            trigger=trigger,
            skill="placeholder",
            enforce=enforce,
            phases=present.get("phases"),
            read_scope=present.get("read_scope", "job"),
            max_read_age_turns=present.get("max_read_age_turns"),
        )
    except (ValueError, TypeError) as exc:
        raise SkillsDeclarationError(f"{where}: {exc}") from exc
    binding: dict[str, Any] = {"trigger": trigger, "enforce": enforce}
    if "phases" in present and present["phases"] is not None:
        binding["phases"] = list(checked.phases or [])
    if "read_scope" in present:
        binding["read_scope"] = checked.read_scope
    if present.get("max_read_age_turns") is not None:
        binding["max_read_age_turns"] = checked.max_read_age_turns
    return binding


def _inline_files(value: Any, where: str) -> dict[str, str]:
    if not isinstance(value, dict) or set(value) != {"files"}:
        raise SkillsDeclarationError(
            f"{where}.inline: write {{files: [{{path: SKILL.md, content: ...}}, ...]}}"
        )
    items = value["files"]
    if not isinstance(items, list) or not items:
        raise SkillsDeclarationError(f"{where}.inline.files must be a non-empty list")
    if len(items) > MAX_SKILL_FILES:
        raise SkillsDeclarationError(
            f"{where}.inline.files: at most {MAX_SKILL_FILES} files per skill"
        )
    files: dict[str, str] = {}
    for index, item in enumerate(items):
        at = f"{where}.inline.files[{index}]"
        if not isinstance(item, dict) or set(item) != {"path", "content"}:
            raise SkillsDeclarationError(f"{at}: write {{path: ..., content: ...}}")
        path, content = item["path"], item["content"]
        if not isinstance(path, str) or not isinstance(content, str):
            raise SkillsDeclarationError(f"{at}: path and content must be text")
        try:
            validate_skill_path(path)
        except SkillFormatError as exc:
            raise SkillsDeclarationError(f"{at}: {exc}") from exc
        if path in files:
            raise SkillsDeclarationError(f"{at}: {path!r} is listed twice")
        files[path] = content
    try:
        validate_skill_files(files)
    except SkillFormatError as exc:
        raise SkillsDeclarationError(f"{where}.inline: {exc}") from exc
    return files


def skill_meta_from_files(
    files: Mapping[str, str], where: str, *, error: type[ValueError]
) -> dict[str, Any]:
    """Menu metadata for a skill given as files (inline or a folder).

    Parses ``SKILL.md`` like a DB skill save does: the slug name, the reserved
    name, and the credential scan of the frontmatter.
    """
    from shared.runtime.core.expert_resolution import hard_deny_scan

    try:
        frontmatter, _body = parse_skill_md(files[SKILL_MD])
        name, description = skill_identity(frontmatter)
        validate_skill_name(name)
    except SkillFormatError as exc:
        raise error(f"{where}: {exc}") from exc
    if _is_reserved(name):
        raise error(f"{where}: the skill name {name!r} is reserved for SRW")
    offending = hard_deny_scan(frontmatter)
    if offending:
        raise error(
            f"{where}: SKILL.md frontmatter may not set credential sections: "
            + ", ".join(sorted(offending))
        )
    return {
        "name": name,
        "display_name": str(
            frontmatter.get("display_name") or name.replace("-", " ").title()
        ),
        "description": description,
        "icon": frontmatter.get("icon", "extension"),
        "color": frontmatter.get("color", "#6B7280"),
        "tags": frontmatter.get("tags", []) or [],
    }


def validate_skills_declaration(value: Any) -> list[dict[str, Any]]:
    """Check a ``skills:`` value and return its canonical form.

    Refuses (``SkillsDeclarationError``): a value that is not a list; an
    entry with not exactly one of ``$ref`` / ``inline`` / ``file``, or with
    unknown keys; a malformed name, id, path or binding; an inline skill
    without a valid ``SKILL.md``, over the file count, or with credential
    frontmatter; the reserved ``app-guide``; one skill listed twice, except
    a repeat that carries its own ``trigger`` (to bind one skill to two
    tools); and more than :data:`MAX_DECLARED_SKILL_BYTES` of inline text.

    Names behind an id or a ``file:`` folder are only known at resolution,
    so their duplicates are caught there.
    """
    value = normalize_skills_key({SKILLS_KEY: value})[SKILLS_KEY]
    if not isinstance(value, list):
        raise SkillsDeclarationError(
            "skills must be a list of skill entries; write `skills: []` for no skills"
        )
    canonical: list[dict[str, Any]] = []
    defined: dict[str, str] = {}
    total = 0
    for index, entry in enumerate(value):
        where = f"skills[{index}]"
        if not isinstance(entry, dict):
            raise SkillsDeclarationError(
                f"{where}: an entry is a mapping with $ref, inline or file"
            )
        sources = [key for key in SOURCE_KEYS if key in entry]
        if len(sources) != 1:
            raise SkillsDeclarationError(
                f"{where}: name exactly one of $ref, inline or file"
            )
        unknown = sorted(set(entry) - set(SOURCE_KEYS) - set(BINDING_KEYS))
        if unknown:
            raise SkillsDeclarationError(f"{where}: unknown keys {unknown}")
        source = sources[0]
        out: dict[str, Any] = {}
        name: Optional[str] = None
        if source == "$ref":
            ref = entry["$ref"]
            if not isinstance(ref, str) or not ref.strip():
                raise SkillsDeclarationError(
                    f"{where}: $ref must be a skill name or id"
                )
            ref = ref.strip()
            if is_uuid_ref(ref):
                out["$ref"] = ref.lower()
            else:
                try:
                    validate_skill_name(ref)
                except SkillFormatError as exc:
                    raise SkillsDeclarationError(f"{where}: $ref {exc}") from exc
                if _is_reserved(ref):
                    raise SkillsDeclarationError(
                        f"{where}: the skill {ref!r} is reserved for SRW"
                    )
                out["$ref"] = ref
                name = ref
        elif source == "inline":
            files = _inline_files(entry["inline"], where)
            total += sum(len(content.encode("utf-8")) for content in files.values())
            name = skill_meta_from_files(
                files, f"{where}.inline", error=SkillsDeclarationError
            )["name"]
            out["inline"] = {
                "files": [
                    {"path": path, "content": content}
                    for path, content in files.items()
                ]
            }
        else:
            path = entry["file"]
            if not isinstance(path, str):
                raise SkillsDeclarationError(f"{where}: file must be a relative path")
            try:
                out["file"] = validate_skill_path(path.strip().rstrip("/"))
            except SkillFormatError as exc:
                raise SkillsDeclarationError(f"{where}: file {exc}") from exc
        binding = _validate_binding(entry, where)
        out.update(binding)
        if name is not None:
            if name in defined:
                if source != "$ref":
                    raise SkillsDeclarationError(
                        f"{where}: there is already a skill named {name!r} in this list"
                    )
                if not binding:
                    raise SkillsDeclarationError(
                        f"{where}: the skill {name!r} is listed twice; a repeat "
                        "must carry its own trigger"
                    )
            else:
                defined[name] = source
        canonical.append(out)
    if total > MAX_DECLARED_SKILL_BYTES:
        raise SkillsDeclarationError(
            f"skills: inline skills hold {total} bytes; the limit is "
            f"{MAX_DECLARED_SKILL_BYTES}"
        )
    return canonical


def validate_skills_in_fragment(fragment: Any) -> Any:
    """Validate the ``skills`` key of one authored fragment, and of each of
    its ``subagents.roster`` entries, and return the fragment canonical.

    Returns the input by identity when there is nothing to check.
    """
    if not isinstance(fragment, dict):
        return fragment
    result = fragment
    if SKILLS_KEY in fragment:
        result = {
            **fragment,
            SKILLS_KEY: validate_skills_declaration(fragment[SKILLS_KEY]),
        }
    subagents = result.get("subagents")
    roster = subagents.get("roster") if isinstance(subagents, dict) else None
    if isinstance(roster, dict):
        checked: dict[str, Any] = {}
        changed = False
        for name, entry in roster.items():
            if isinstance(entry, dict) and SKILLS_KEY in entry:
                try:
                    checked[name] = {
                        **entry,
                        SKILLS_KEY: validate_skills_declaration(entry[SKILLS_KEY]),
                    }
                except SkillsDeclarationError as exc:
                    raise SkillsDeclarationError(
                        f"subagents.roster.{name}.{exc}"
                    ) from exc
                changed = True
            else:
                checked[name] = entry
        if changed:
            result = {**result, "subagents": {**subagents, "roster": checked}}
    return result


def declared_skill_ids(fragments: Iterable[Any]) -> set[str]:
    """Every DB skill id a ``$ref`` names in ``fragments`` (and in their
    roster entries): what a caller prefetches before resolution."""
    ids: set[str] = set()

    def collect(fragment: Any) -> None:
        if not isinstance(fragment, dict):
            return
        value = fragment.get(SKILLS_KEY)
        for entry in value if isinstance(value, list) else []:
            if isinstance(entry, dict) and is_uuid_ref(entry.get("$ref")):
                ids.add(str(entry["$ref"]).strip().lower())
        subagents = fragment.get("subagents")
        roster = subagents.get("roster") if isinstance(subagents, dict) else None
        for entry in (roster or {}).values() if isinstance(roster, dict) else []:
            collect(entry)

    for fragment in fragments:
        collect(fragment)
    return ids


def describe_skills_declaration(config: Any) -> str:
    """One line for readers of a stored expert (the MCP ``get_expert`` and the
    agent's catalog tool): what its ``skills:`` key says, without resolving."""
    if not isinstance(config, dict) or SKILLS_KEY not in config:
        return "default list (bundled + the user's own + global)"
    declared = normalize_skills_key({SKILLS_KEY: config[SKILLS_KEY]})[SKILLS_KEY]
    if not isinstance(declared, list) or not declared:
        return "none"
    parts: list[str] = []
    for entry in declared:
        if not isinstance(entry, dict):
            continue
        if "$ref" in entry:
            label = str(entry["$ref"])
        elif "file" in entry:
            label = f"file:{entry['file']}"
        elif isinstance(entry.get("inline"), dict):
            label = "inline"
            for item in entry["inline"].get("files") or []:
                if isinstance(item, dict) and item.get("path") == SKILL_MD:
                    try:
                        label = f"{skill_identity(parse_skill_md(str(item.get('content') or ''))[0])[0]} (inline)"
                    except SkillFormatError:
                        pass
        else:
            continue
        if entry.get("trigger"):
            label += f" [{entry['trigger']}]"
        parts.append(label)
    return f"only these {len(parts)}: " + ", ".join(parts)


# ---------------------------------------------------------------------------
# The tool follows the skills (ruling R3)
# ---------------------------------------------------------------------------


def _binding_kind(entry: Any) -> tuple[Optional[str], str]:
    if isinstance(entry, dict):
        return entry.get("skill"), str(entry.get("trigger") or "")
    return getattr(entry, "skill", None), str(getattr(entry, "trigger", "") or "")


def _gates_a_held_tool(trigger: str, tool_names: Optional[set[str]]) -> bool:
    if not trigger.startswith("before_tool:"):
        return False
    return tool_names is None or trigger.split(":", 1)[1] in tool_names


def has_before_tool_skill_binding(
    instruction_files: Any, declared: Any, tool_names: Optional[set[str]] = None
) -> bool:
    """Whether some skill must be read before a tool runs: a ``before_tool``
    skill binding in ``instruction_files``, or a declared entry with one.

    With ``tool_names``, only a gate on a tool the config holds counts: the
    worker overlay binds ``cite-as-you-write`` before ``cite_web``, and an
    expert without citation tools must not keep ``use_skill`` for it.
    """
    for entry in instruction_files if isinstance(instruction_files, list) else []:
        skill, trigger = _binding_kind(entry)
        if skill and _gates_a_held_tool(trigger, tool_names):
            return True
    if isinstance(declared, list):
        return any(
            isinstance(entry, dict)
            and _gates_a_held_tool(str(entry.get("trigger") or ""), tool_names)
            for entry in declared
        )
    return False


def offers_skill_list(declared: Any) -> bool:
    """Whether the declaration gives the model a list to choose from: the
    default list (absent), or a list with at least one untriggered entry."""
    if declared is ABSENT:
        return True
    if not isinstance(declared, list):
        return False
    return any(
        isinstance(entry, dict) and not entry.get("trigger") for entry in declared
    )


def skill_tool_switched_off(tools_skills: Any) -> bool:
    """A run's legacy off switch: an explicit ``tools.skills: []`` (session
    creation's Skills switch, a running session's Tools pane, an expert saved
    before the ``skills:`` key)."""
    return isinstance(tools_skills, list) and not tools_skills


def skill_tool_wanted(
    *,
    declared: Any,
    tools_skills: Any,
    instruction_files: Any,
    tool_names: Optional[set[str]] = None,
) -> bool:
    """The one rule for ``use_skill``.

    * No declaration (the default list): as before 2026-11-30 -- bound unless
      the run switched skills off, and a ``before_tool`` skill binding in
      ``instruction_files`` on a held tool brings it back even then (D4 of
      skills_tool_category.md).
    * A declaration: bound when the list offers a skill to choose (and the
      run did not switch skills off) or one of ITS entries must be read
      before a held tool. The role overlay's framework gates do not count:
      their refusal already carries the skill's full text, so ``skills: []``
      binds no ``use_skill``.
    """
    switched_off = skill_tool_switched_off(tools_skills)
    if declared is ABSENT:
        if has_before_tool_skill_binding(instruction_files, ABSENT, tool_names):
            return True
        return not switched_off
    if has_before_tool_skill_binding(None, declared, tool_names):
        return True
    return offers_skill_list(declared) and not switched_off


def imply_skill_tool(data: Any) -> Any:
    """Return the merged config with ``tools.skills`` derived from its skills.

    Runs in ``resolve_config`` before the policy capture, so the stored
    policy, the frozen blob, ``jobs.resolved_config`` and every tool preview
    show the same answer. Pure and idempotent; never mutates ``data``.
    """
    if not isinstance(data, dict):
        return data
    tools = data.get("tools") if isinstance(data.get("tools"), dict) else {}
    current = tools.get("skills")
    held = {
        str(name)
        for names in tools.values()
        if isinstance(names, list)
        for name in names
    }
    wanted = skill_tool_wanted(
        declared=declared_skills(data),
        tools_skills=current,
        instruction_files=data.get("instruction_files"),
        tool_names=held,
    )
    names = (
        [n for n in current if n != SKILL_TOOL_NAME]
        if isinstance(current, list)
        else []
    )
    if wanted:
        names.append(SKILL_TOOL_NAME)
    if isinstance(current, list) and names == current:
        return data
    return {**data, "tools": {**tools, "skills": names}}


# ---------------------------------------------------------------------------
# Resolution
# ---------------------------------------------------------------------------


@dataclass
class ResolvedSkills:
    """What a declaration resolves to.

    ``menu`` and ``files`` have the shape of the ``gather_in_scope_skills``
    payload. ``bindings`` are ``instruction_files`` entries to append.
    ``bodies`` holds the ``SKILL.md`` of bound skills that are not read from
    the bundled skills folder at freeze time, and ``unrendered`` the bound
    skills whose body is user-authored (never rendered).
    """

    menu: list[dict[str, Any]] = field(default_factory=list)
    files: dict[str, dict[str, str]] = field(default_factory=dict)
    bindings: list[dict[str, Any]] = field(default_factory=list)
    bodies: dict[str, str] = field(default_factory=dict)
    unrendered: list[str] = field(default_factory=list)
    sources: dict[str, str] = field(default_factory=dict)


def _bundled_skills_root() -> Path:
    from shared.runtime.core.loader import get_project_root

    return get_project_root() / "config" / "skills"


def read_skill_folder(folder: Path, where: str) -> dict[str, str]:
    """Every file of a skill folder as ``{relative path: text}``."""
    if not (folder / SKILL_MD).is_file():
        raise SkillsResolutionError(f"{where}: no {SKILL_MD} in {folder.name!r}")
    files: dict[str, str] = {}
    root = folder.resolve()
    for path in sorted(folder.rglob("*")):
        if not path.is_file():
            continue
        if not path.resolve().is_relative_to(root):
            raise SkillsResolutionError(f"{where}: a file leaves the skill folder")
        rel = path.relative_to(folder).as_posix()
        if "__pycache__" in rel.split("/"):
            continue
        try:
            validate_skill_path(rel)
            files[rel] = path.read_text(encoding="utf-8")
        except (SkillFormatError, UnicodeDecodeError) as exc:
            raise SkillsResolutionError(f"{where}: {rel}: {exc}") from exc
        if len(files) > MAX_SKILL_FILES:
            raise SkillsResolutionError(
                f"{where}: at most {MAX_SKILL_FILES} files per skill"
            )
    return files


def _bundled_bundle(name: str) -> Optional[dict[str, Any]]:
    """A bundled skill by name, hidden ones included (the phase skills)."""
    from shared.runtime.core.skill_format import skill_dir_under

    try:
        folder = skill_dir_under(_bundled_skills_root(), name)
    except SkillFormatError:
        return None
    if not (folder / SKILL_MD).is_file():
        return None
    files = read_skill_folder(folder, f"bundled skill {name!r}")
    meta = skill_meta_from_files(
        files, f"bundled skill {name!r}", error=SkillsResolutionError
    )
    try:
        hidden = is_catalog_hidden(parse_skill_md(files[SKILL_MD])[0])
    except SkillFormatError:
        hidden = False
    return {
        **meta,
        "id": name,
        "files": files,
        "source": SOURCE_BUNDLED,
        "hidden": hidden,
    }


def _file_bundle(
    path: str, deployment_dir: Optional[str], where: str
) -> dict[str, Any]:
    if not deployment_dir:
        raise SkillsResolutionError(
            f"{where}: file entries are read from an installed expert's folder; "
            "this expert has none. Apply its manifest with the srw CLI, which "
            "sends the folder inline, or write the skill inline."
        )
    root = Path(deployment_dir).resolve()
    folder = (Path(deployment_dir) / path).resolve()
    if not folder.is_relative_to(root):
        raise SkillsResolutionError(f"{where}: {path!r} leaves the expert's folder")
    if not folder.is_dir():
        raise SkillsResolutionError(
            f"{where}: no skill folder {path!r} next to the expert"
        )
    files = read_skill_folder(folder, where)
    meta = skill_meta_from_files(files, where, error=SkillsResolutionError)
    return {**meta, "id": f"file:{path}", "files": files, "source": SOURCE_FILE}


def _unseen(where: str, ref: str) -> str:
    return (
        f"{where}: this expert uses the skill {ref!r}, which you cannot see. "
        "Ask its owner to make it global, or copy the expert and replace the skill."
    )


def _menu_entry(bundle: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "id": bundle.get("id"),
        "name": bundle["name"],
        "display_name": bundle.get("display_name"),
        "description": bundle.get("description") or "",
        "icon": bundle.get("icon"),
        "color": bundle.get("color"),
        "tags": list(bundle.get("tags") or []),
    }


def resolve_declared_skills(
    declared: Any,
    *,
    catalog: Optional[Mapping[str, Any]],
    refs: Optional[Mapping[str, Mapping[str, Any]]] = None,
    deployment_dir: Optional[str] = None,
) -> ResolvedSkills:
    """Turn the merged declaration into the skills one run gets.

    ``catalog`` is the runner's default list (``gather_in_scope_skills``),
    which may carry ``sources: {name: bundled|db}``. ``refs`` maps a DB skill
    id to ``{name, description, ..., files}`` for every id the runner may see
    (the caller prefetches them). ``deployment_dir`` is the expert's asset
    folder, for ``file:`` entries.

    A name ``$ref`` is looked up in order: earlier in this list (a repeat
    that binds it again), the runner's default list (their own skill, then a
    global one, then a bundled one), then the bundled folder (hidden skills).
    Raises :class:`SkillsResolutionError` for a name or id the runner cannot
    get, two different skills with one name, and a missing ``file:`` folder.
    """
    catalog = catalog or {}
    if declared is ABSENT:
        return ResolvedSkills(
            menu=copy.deepcopy(list(catalog.get("menu") or [])),
            files=copy.deepcopy(dict(catalog.get("files") or {})),
            sources=dict(catalog.get("sources") or {}),
        )
    try:
        entries = validate_skills_declaration(declared)
    except SkillsDeclarationError as exc:
        raise SkillsResolutionError(str(exc)) from exc
    refs = refs or {}
    catalog_menu = {
        item["name"]: item
        for item in catalog.get("menu") or []
        if isinstance(item, dict) and item.get("name")
    }
    catalog_files = catalog.get("files") or {}
    catalog_sources = catalog.get("sources") or {}

    defined: dict[str, Mapping[str, Any]] = {}
    origin: dict[str, str] = {}
    menu_names: list[str] = []
    bound: list[str] = []
    result = ResolvedSkills()
    for index, entry in enumerate(entries):
        where = f"skills[{index}]"
        binding = {key: entry[key] for key in BINDING_KEYS if key in entry}
        repeat = False
        if "$ref" in entry:
            ref = entry["$ref"]
            key = f"$ref:{ref}"
            if is_uuid_ref(ref):
                found = refs.get(ref)
                if found is None:
                    raise SkillsResolutionError(_unseen(where, ref))
                bundle: Mapping[str, Any] = {
                    **found,
                    "source": found.get("source") or SOURCE_DB,
                }
            elif ref in defined:
                bundle, repeat = defined[ref], True
            elif ref in catalog_menu:
                bundle = {
                    **catalog_menu[ref],
                    "files": dict(catalog_files.get(ref) or {}),
                    "source": catalog_sources.get(ref, SOURCE_BUNDLED),
                }
            else:
                found_bundled = _bundled_bundle(ref)
                if found_bundled is None:
                    raise SkillsResolutionError(_unseen(where, ref))
                bundle = found_bundled
        elif "inline" in entry:
            key = "inline"
            files = {item["path"]: item["content"] for item in entry["inline"]["files"]}
            meta = skill_meta_from_files(files, where, error=SkillsResolutionError)
            bundle = {
                **meta,
                "id": f"inline:{meta['name']}",
                "files": files,
                "source": SOURCE_INLINE,
            }
        else:
            key = f"file:{entry['file']}"
            bundle = _file_bundle(entry["file"], deployment_dir, where)

        name = str(bundle["name"])
        if name in defined and not repeat:
            # The same id listed again is a repeat that binds it once more.
            if origin.get(name) == key and key.startswith("$ref:"):
                repeat = True
            else:
                raise SkillsResolutionError(
                    f"{where}: there is already a skill named {name!r} in this list"
                )
        if repeat and not binding:
            raise SkillsResolutionError(
                f"{where}: the skill {name!r} is listed twice; a repeat must "
                "carry its own trigger"
            )
        if not repeat:
            defined[name] = bundle
            origin[name] = key
            result.files[name] = dict(bundle.get("files") or {})
            result.sources[name] = str(bundle.get("source") or SOURCE_BUNDLED)

        if binding:
            result.bindings.append({"skill": name, **binding})
            if name not in bound:
                bound.append(name)
        elif name not in menu_names:
            menu_names.append(name)

    result.menu = [_menu_entry(defined[name]) for name in menu_names]
    for name in bound:
        source = result.sources.get(name, SOURCE_BUNDLED)
        if source != SOURCE_BUNDLED:
            body = result.files.get(name, {}).get(SKILL_MD)
            if body:
                result.bodies[name] = body
        if source in UNRENDERED_SOURCES:
            result.unrendered.append(name)
    return result


def templated_skill_names(resolved: ResolvedSkills) -> list[str]:
    """The listed skills whose ``SKILL.md`` is a framework template.

    A bundled skill may hold ``{% if has_tool("...") %}`` blocks. One loaded
    on demand is read from the workspace by ``use_skill``, which has to know
    which bodies it may render: user-authored text (a DB or inline skill)
    never reaches the renderer (expert_skills.md D5), and a skill of unknown
    source counts as user-authored. A body without a ``{%`` tag is left out,
    so a skill that only quotes ``{{PLACEHOLDER}}`` as literal text is never
    rendered (and never loses that text).
    """
    names = []
    for name, files in resolved.files.items():
        if resolved.sources.get(name) not in TEMPLATE_SOURCES:
            continue
        body = files.get(SKILL_MD) if isinstance(files, Mapping) else None
        if isinstance(body, str) and "{%" in body:
            names.append(name)
    return sorted(names)


def bound_skill_disk_files(name: str, deployment_dir: Optional[str]) -> dict[str, str]:
    """Every file of a bundled (or expert-local) bound skill, for writing its
    references next to the ``SKILL.md`` the freeze delivers. ``{}`` when the
    skill has no folder on disk."""
    from shared.runtime.core.loader import resolve_bound_skill_dir

    try:
        folder = resolve_bound_skill_dir(name, deployment_dir)
    except (SkillFormatError, ValueError):
        return {}
    if not (folder / SKILL_MD).is_file():
        return {}
    try:
        return read_skill_folder(folder, f"skill {name!r}")
    except SkillsResolutionError:
        return {}


#: Where a roster entry carries its own resolved list (set by the resolver,
#: never authored: ``_``-prefixed keys are stripped from authored layers).
ROSTER_SKILLS_KEY = "_resolved_skills"


def resolve_roster_skills(
    data: dict[str, Any],
    *,
    catalog: Optional[Mapping[str, Any]],
    refs: Optional[Mapping[str, Mapping[str, Any]]] = None,
) -> dict[str, Any]:
    """Give each resolved roster entry that declares ``skills`` its own list.

    An entry without a declaration gets nothing here: the child inherits its
    parent's list at spawn. Mutates and returns ``data`` (the parent's merged
    config, after ``resolve_subagent_roster``). The payload has the shape of
    ``blob["skills"]``; a bound skill's ``SKILL.md`` stays in its files, since
    a child has no instructions channel of its own and reads it from there.
    """
    from shared.runtime.core.loader import get_project_root

    subagents = data.get("subagents")
    roster = subagents.get("roster") if isinstance(subagents, dict) else None
    if not isinstance(roster, dict):
        return data
    for name, entry in roster.items():
        if not isinstance(entry, dict) or SKILLS_KEY not in entry:
            continue
        directory = entry.get("_deployment_dir")
        if (
            isinstance(directory, str)
            and directory
            and not Path(directory).is_absolute()
        ):
            directory = str(get_project_root() / directory)
        try:
            resolved = resolve_declared_skills(
                declared_skills(entry),
                catalog=catalog,
                refs=refs,
                deployment_dir=directory if isinstance(directory, str) else None,
            )
        except SkillsResolutionError as exc:
            raise SkillsResolutionError(f"subagents.roster.{name}.{exc}") from exc
        entry[ROSTER_SKILLS_KEY] = {"menu": resolved.menu, "files": resolved.files}
        templates = templated_skill_names(resolved)
        if templates:
            entry[ROSTER_SKILLS_KEY][TEMPLATES_KEY] = templates
        if resolved.bindings:
            existing = entry.get("instruction_files")
            entry["instruction_files"] = [
                *(existing if isinstance(existing, list) else []),
                *resolved.bindings,
            ]
    return data
