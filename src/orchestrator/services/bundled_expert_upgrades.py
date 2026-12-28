"""Once-only repairs of exact shipped Catalog content, under the catalog lock."""

from copy import deepcopy
import hashlib
import json
from pathlib import Path

from orchestrator.services.manifest_store import decoded
from shared.manifests import preview_documents
from shared.manifests.resolution import content_revision
from shared.runtime.core.loader import deep_merge, load_role_base
from shared.runtime.core.srw_manifest_config import srw_private_config
from shared.runtime.core.workspace_selection import migrate_expert_workspace_preference

#: The once-only updates of the shipped Centurion, in order. Each has a file
#: ``config/experts/centurion/upgrades/<version>.json`` with the shipped content
#: it replaces, and a marker of its own.
#:
#: 1. The standing officer becomes the worker of an officer pair.
#: 2. It can read the files a mail tool saves (``read_file``).
#: 3. It can plan a run of its own for a set time (``schedule_job``).
CENTURION_UPGRADES = (1, 2, 3)


def _comparison(document, persona_digests=()):
    """Normalize only the known write-through and startup transformations."""
    result = migrate_expert_workspace_preference(document)
    metadata = result["metadata"]
    annotations = metadata.get("annotations", {})
    if isinstance(annotations.get("srw.io/description"), str):
        annotations["srw.io/description"] = annotations["srw.io/description"].strip()
    if annotations.get("srw.io/legacy-name") == metadata["name"]:
        del annotations["srw.io/legacy-name"]
    # The old importer omitted this selector; identity already names the asset.
    if annotations.get("srw.io/bundled-selector") == metadata["name"]:
        del annotations["srw.io/bundled-selector"]
    runtime = result["spec"]["runtime"]
    # Resolution writes this default into the resolved view of every Expert.
    if runtime.get("pullPolicy") == "IfNotPresent":
        del runtime["pullPolicy"]
    if runtime.get("adapter") != "srw/v1":
        return result
    private = runtime.get("config", {})
    prompts = private.get("prompts", {})
    fragment = private.get("config", {})
    if isinstance(fragment.get("description"), str):
        fragment["description"] = fragment["description"].strip()
    persona = prompts.get("persona")
    if (
        isinstance(persona, str)
        and hashlib.sha256(persona.strip().encode()).hexdigest() in persona_digests
    ):
        prompts["persona"] = "<shipped-standing-persona>"
    return result


def shipped_predecessors(config_dir: Path, name: str, version: int):
    """Historical files, plus their old importer and phases-backfill forms."""
    from orchestrator.services.manifest_experts import expert_manifest

    sources = json.loads(
        (config_dir / "experts" / name / "upgrades" / f"{version}.json").read_text()
    )["sources"]
    # Read the current file too: an earlier start may have seeded it just
    # before the phases backfill. The persona remains an installed asset.
    from shared.manifests import parse_documents

    sources.append(
        parse_documents((config_dir / "experts" / name / "config.yaml").read_text())[0]
    )
    for source in sources:
        native = source.get("kind") == "Expert"
        fragment = srw_private_config(source)["config"] if native else source
        row = {
            "name": name,
            "expert_type": "session",
            "prompts": {},
            **{
                k: fragment[k]
                for k in ("display_name", "description", "icon", "color", "tags")
            },
        }
        row["description"] = row["description"].strip()
        row["tags"] = list(dict.fromkeys([*row["tags"], "session"]))
        documents = [source] if native else []
        for asset in (None, name):
            for extends in (False, True):
                row["config"] = {
                    k: v for k, v in fragment.items() if extends or k != "$extends"
                }
                row["harness_asset_name"] = asset
                documents.append(expert_manifest(row))
        for document in documents:
            # Some importers stored the file persona, others used asset_name.
            for persona in (
                None,
                (config_dir / "experts" / name / "legacy_persona.txt").read_text(),
            ):
                for phases in (None, True):
                    candidate = deepcopy(document)
                    private = candidate["spec"]["runtime"]["config"]
                    if persona is not None:
                        private.setdefault("prompts", {})["persona"] = persona
                    if phases is not None:
                        private["config"]["phases"] = phases
                    yield _comparison(candidate)


def _without_overrides(config, override):
    """Keep only paths an upper layer leaves unset; lists are single values."""
    result = deepcopy(config)
    for key, value in override.items():
        if key not in result:
            continue
        if isinstance(value, dict) and isinstance(result[key], dict):
            remaining = _without_overrides(result[key], value)
            if remaining:
                result[key] = remaining
            else:
                del result[key]
        else:
            del result[key]
    return result


def is_shipped_centurion(row, config_dir, *, version, phases_marked_at=None):
    """Both stored views must match recognised, unedited shipped content.

    It never shipped with ``phases: true``. The one-time backfill wrote that at
    ``phases_marked_at`` at the latest; in a later revision an operator did.
    """
    history = json.loads(
        (
            config_dir / "experts" / "centurion" / "upgrades" / f"{version}.json"
        ).read_text()
    )
    digests = history["persona_digests"]
    expected = [
        _comparison(candidate, digests)
        for candidate in shipped_predecessors(config_dir, "centurion", version)
    ]
    if not (
        content_revision(row["resolved"]["spec"]) == row["revision"]
        and _comparison(row["document"], digests) in expected
        and _comparison(row["resolved"], digests)
        == _comparison(row["document"], digests)
    ):
        return False
    phases = srw_private_config(row["document"])["config"].get("phases")
    return phases is not True or (
        phases_marked_at is not None and row["updated_at"] <= phases_marked_at
    )


async def _preserve_standing_sessions(db, row, replacement):
    """Keep existing standing sessions' behavior in their ordinary overrides."""
    private = srw_private_config(row["document"])
    old = private.get("config", {})
    effective = deep_merge(load_role_base("session"), old)
    changed_keys = srw_private_config(replacement).get("config", {})
    preserved = {**old, **{k: effective[k] for k in changed_keys if k in effective}}
    preserved.pop("$extends", None)
    sessions = await db.fetch(
        """SELECT id,project_id,metadata FROM threads
        WHERE (metadata->>'expert_id'=$1 OR config_name IN ('centurion','experts/centurion'))
        AND (metadata->'config_override'->'officer'->>'enabled'='true'
          OR metadata->'config_override'->'officer'->>'conference'='true')
        ORDER BY id FOR UPDATE""",
        str(row.get("linked_id") or ""),
    )
    for session in sessions:
        metadata = session["metadata"]
        if isinstance(metadata, str):
            metadata = json.loads(metadata)
        session_preserved = preserved
        expert_id = metadata.get("expert_id")
        if session.get("project_id") and expert_id:
            link = await db.get_project_expert_link(
                project_id=str(session["project_id"]), expert_id=str(expert_id)
            )
            if link:
                project_override = link.get("config_override") or {}
                if isinstance(project_override, str):
                    project_override = json.loads(project_override)
                session_preserved = _without_overrides(
                    session_preserved, project_override
                )
        own_override = metadata.get("config_override") or {}
        override = deep_merge(
            own_override, _without_overrides(session_preserved, own_override)
        )
        await db.execute(
            """UPDATE threads SET metadata=jsonb_set(metadata,'{config_override}',$2::jsonb)
            WHERE id=$1""",
            session["id"],
            json.dumps(override),
        )


async def upgrade_bundled_expert(db, store, config_dir, document, *, version):
    """Give the unedited Centurion one update, once. Caller holds the catalog
    lock and goes through ``CENTURION_UPGRADES`` in order.

    Compare both stored views after taking the row lock. Save through the normal
    revision store, retaining the identity and immutable execution history. An
    edited row is recorded as considered and never repaired on a later restart.
    """
    if document["metadata"]["name"] != "centurion":
        return False
    marker = f"experts.centurion.seed.{version}"
    if await db.fetchval("SELECT 1 FROM system_settings WHERE key=$1", marker):
        return False
    row = decoded(
        await db.fetchrow(
            """SELECT * FROM srw_resources WHERE kind='Expert' AND scope_kind='Catalog'
        AND scope_name='shared' AND name='centurion' AND deleted_at IS NULL FOR UPDATE"""
        )
    )
    changed = False
    if row:
        marked_at = await db.fetchval(
            "SELECT updated_at FROM system_settings WHERE key='jobs.phases_backfill'"
        )
        # An earlier update in this same start already wrote today's content.
        current = row["document"] == document
        if (
            not current
            and not row.get("managed_by")
            and is_shipped_centurion(
                row, config_dir, version=version, phases_marked_at=marked_at
            )
        ):
            await _preserve_standing_sessions(db, row, document)
            resolved = preview_documents([document])["resolved"][0]
            saved, _ = await store.save(
                document,
                resolved,
                content_revision(resolved["spec"]),
                [],
                owner_id=row.get("owner_id"),
                linked_id=row.get("linked_id"),
                expected_version=row["resource_version"],
            )
            from orchestrator.services.manifest_experts import sync_expert_identity

            await sync_expert_identity(db, saved)
            changed = True
    await db.execute(
        """INSERT INTO system_settings
        (key,value,updated_at,updated_by,source,source_updated_at)
        VALUES ($1,$2::jsonb,now(),'startup:bundled-experts','default',now())
        ON CONFLICT (key) DO NOTHING""",
        marker,
        json.dumps({"updated": changed}),
    )
    return changed
