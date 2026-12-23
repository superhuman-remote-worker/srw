"""A to-do template without a to-do (``todos: []``) is not supported.

An expert whose ``strategic_todos_initial.yaml`` held an empty list got four
built-in planning to-dos back, and the log said the template was "not found".
Such an expert is now refused where it is saved, in a sentence that names the
setting its author was looking for (``phases: false``). At run time a job only
warns, so an expert that is stored already keeps running, and the log tells an
empty list from a missing template.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from agent.core import phase
from orchestrator.schemas.expert_catalog import ExpertUpdate
from orchestrator.services.expert_catalog import expert_info_from_dir
from orchestrator.services.manifest_experts import refuse_unsupported_spec
from shared.runtime.core import loader
from shared.runtime.core.loader import unsupported_todo_template
from tests.test_expert_extends_contradiction import (
    EXPERT,
    _admit,
    _expert_doc,
    _resolver,
    _stored,
    rest,  # noqa: F401 (a fixture)
)

ROOT = Path(__file__).resolve().parents[1]
REFUSAL = (
    "strategic_todos_initial.yaml has an empty to-do list (todos: []), which is "
    "not supported. List at least one to-do, remove the file to use the "
    "framework's list, or set phases: false in the expert's config for a job "
    "without predefined to-dos."
)
GETTERS = {
    "strategic_todos_initial": phase.get_initial_strategic_todos,
    "strategic_todos_transition": phase.get_transition_strategic_todos,
    "strategic_todos_resume": phase.get_resume_strategic_todos,
    "live_tactical_todos": phase.get_live_tactical_todos,
    "live_post_session_todos": phase.get_live_post_session_todos,
}


def _expert(
    tmp_path: Path,
    *,
    todos: str = "todos: []\n",
    phases: str = "phases: true\n",
    filename: str = "strategic_todos_initial.yaml",
) -> Path:
    folder = tmp_path / "planner"
    folder.mkdir()
    (folder / "config.yaml").write_text(
        "$extends: worker_base\nagent_id: planner\ndisplay_name: Planner\n" + phases
    )
    (folder / filename).write_text(todos)
    return folder


def _problem(folder: Path, fragments=()) -> str | None:
    return unsupported_todo_template(str(folder / "config.yaml"), folder, fragments)


class TestTheRule:
    def test_an_empty_list_is_named_with_the_way_out(self, tmp_path):
        assert _problem(_expert(tmp_path)) == REFUSAL

    @pytest.mark.parametrize(
        "given",
        [
            {"todos": "todos:\n  - id: 1\n    content: Read the brief.\n"},
            # A list that depends on the job's tools is not judged here.
            {"todos": '{% if has_tool("kb_write") %}{% endif %}\ntodos: []\n'},
            # The one to-do of a job without phases has its own rule.
            {"filename": "direct_task_todos_initial.yaml"},
            # Without phases no to-do template of the expert is used at all.
            {"phases": ""},
            {"phases": "phases: false\n"},
        ],
        ids=["one to-do", "by tools", "direct task", "no key", "phases false"],
    )
    def test_everything_else_is_fine(self, tmp_path, given):
        assert _problem(_expert(tmp_path, **given)) is None

    def test_a_stored_layer_decides_over_the_base(self, tmp_path):
        folder = _expert(tmp_path)
        assert _problem(folder, [{"phases": False}]) is None
        assert _problem(folder, [{"phases": False}, {"phases": True}]) == REFUSAL
        assert _problem(folder, [{"display_name": "Copy"}]) == REFUSAL

    def test_no_shipped_expert_has_one(self):
        folders = sorted((ROOT / "config" / "experts").glob("*/config.yaml"))
        assert folders
        for config in folders:
            assert _problem(config.parent) is None, config.parent.name
        assert loader._empty_todo_templates(ROOT / "config" / "templates") == []

    def test_the_readme_has_the_rule(self):
        text = " ".join((ROOT / "config" / "README.md").read_text().split())
        assert "An empty list (`todos: []`) is not supported" in text


class TestTheRun:
    """A stored expert keeps running; the log says which case it was."""

    @staticmethod
    def _config(**instructions):
        return SimpleNamespace(
            agent_id="planner",
            _deployment_dir=None,
            llm=SimpleNamespace(model=""),
            extra={"_resolved_instructions": instructions},
        )

    @pytest.mark.parametrize("name", sorted(GETTERS))
    def test_an_empty_list_warns_and_uses_the_built_in_todos(self, name, caplog):
        todos = GETTERS[name](self._config(**{name: "todos: []\n"}))

        assert todos
        assert f"Expert 'planner': {name}.yaml has an empty to-do list" in caplog.text
        assert "phases: false" in caplog.text
        assert "The built-in to-dos are used instead." in caplog.text
        assert "not found" not in caplog.text

    @pytest.mark.parametrize("name", sorted(GETTERS))
    def test_a_missing_template_falls_back_and_says_so(self, name, caplog, monkeypatch):
        def missing(*_args, **_kwargs):
            raise FileNotFoundError(name)

        monkeypatch.setattr(loader, "load_strategic_todos_template", missing)
        todos = GETTERS[name](self._config())

        assert todos
        assert f"{name}.yaml not found; the built-in to-dos are used" in caplog.text
        assert "empty to-do list" not in caplog.text

    def test_an_installed_expert_is_listed_with_a_warning(self, tmp_path, caplog):
        info = expert_info_from_dir(_expert(tmp_path))
        assert info is not None and info.id == "planner"
        assert f"Expert 'planner': {REFUSAL}" in caplog.text


@pytest.fixture
def installed(tmp_path, monkeypatch):
    """``planner``, an installed expert with an empty to-do list."""
    folder = _expert(tmp_path)
    real = loader.resolve_bundled_config_path

    def resolve(name):
        if name == "planner":
            return str(folder / "config.yaml"), str(folder)
        return real(name)

    monkeypatch.setattr(loader, "resolve_bundled_config_path", resolve)
    return folder


#: A copy of ``planner`` as it is stored: its base, its assets, its leaf.
COPY = {
    "config_name": "worker_base",
    "asset_name": "planner",
    "config": {"phases": True, "display_name": "My planner"},
}
SAVED = [COPY, {"config_name": "planner", "config": {"display_name": "Mine"}}]


@pytest.mark.usefixtures("installed")
class TestTheSave:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("private", SAVED, ids=["assets", "base"])
    async def test_an_applied_manifest_is_refused(self, private):
        with pytest.raises(HTTPException) as exc:
            await _resolver().prepare([_expert_doc(private)])
        assert (exc.value.status_code, exc.value.detail) == (422, REFUSAL)

    def test_a_manifest_that_says_phases_false_is_applied(self):
        doc = _expert_doc({**COPY, "layers": [{"phases": False}]})
        refuse_unsupported_spec(doc["spec"])
        refuse_unsupported_spec({"runtime": {"adapter": "other/v1", "config": COPY}})

    @pytest.mark.parametrize("private", SAVED, ids=["assets", "base"])
    def test_a_jobs_own_expert_is_refused(self, private, monkeypatch):
        monkeypatch.setattr(
            "orchestrator.services.config_overrides.validated_config_name",
            lambda name: name,
        )
        with pytest.raises(HTTPException) as exc:
            _admit(private)
        assert (exc.value.status_code, exc.value.detail) == (422, REFUSAL)

    @pytest.mark.asyncio
    async def test_a_copy_and_an_edit_are_refused(self, rest):  # noqa: F811
        rest.store.get_expert_visible_by_id.return_value = _stored(COPY)
        with pytest.raises(HTTPException) as exc:
            await rest.service.duplicate_expert(
                EXPERT, user=rest.user, write_policy=rest.policy
            )
        assert (exc.value.status_code, exc.value.detail) == (422, REFUSAL)
        rest.store.create_expert.assert_not_awaited()

        rest.store.get_expert_by_id.return_value = _stored(COPY)
        edit = {"user": rest.user, "write_policy": rest.policy}
        with pytest.raises(HTTPException) as exc:
            await rest.service.update_expert(
                EXPERT, ExpertUpdate(config={"phases": True}), **edit
            )
        assert (exc.value.status_code, exc.value.detail) == (422, REFUSAL)
        rest.store.update_expert.assert_not_awaited()

        # The way out the sentence names, and an edit of the name alone.
        await rest.service.update_expert(
            EXPERT, ExpertUpdate(config={"phases": False}), **edit
        )
        await rest.service.update_expert(
            EXPERT, ExpertUpdate(display_name="Renamed"), **edit
        )
        assert rest.store.update_expert.await_count == 2
