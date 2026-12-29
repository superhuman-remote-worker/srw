"""The universal Centurion has the job caller's nine controls, ``schedule_job`` and
bounded reads.

Explicit lists grant the reviewed evidence and supervision tools. The three
routed message actions belong only to a commissioned legacy session. That
session still receives its own defaults when it binds its tools.
"""

from shared.runtime.core.srw_manifest_config import (
    srw_config_fragment as _srw_config_fragment,
)

from pathlib import Path

import yaml

from shared.orch_surface.jobs import caller_default_names

_CONFIG = (
    Path(__file__).resolve().parents[1]
    / "config"
    / "experts"
    / "centurion"
    / "config.yaml"
)


def _declared(group: str) -> list[str]:
    tools = _srw_config_fragment(yaml.safe_load(_CONFIG.read_text(encoding="utf-8")))[
        "tools"
    ]
    value = tools[group]
    assert isinstance(value, list), (
        f"tools.{group} must stay an explicit reviewed list (see module "
        "docstring); policy forms cannot claim the officer lane's "
        "grant='explicit' tools."
    )
    return value


class TestCenturionJobGrantMirrorsJobDefaults:
    def test_job_control_is_exactly_the_job_lane(self):
        declared = _declared("job_control")
        # Beyond a job's defaults: an officer plans its own next run.
        expected = [*caller_default_names("job", "job_control"), "schedule_job"]
        assert set(declared) == set(expected), (
            "config/experts/centurion job_control drifted from the generated "
            f"job defaults. Missing: {sorted(set(expected) - set(declared))}; "
            f"extra: {sorted(set(declared) - set(expected))}. Update the config "
            "and regenerate tests/fixtures/config_tool_grants.json."
        )

    def test_job_inspection_is_exactly_the_job_lane(self):
        declared = _declared("job_inspection")
        expected = caller_default_names("job", "job_inspection")
        assert set(declared) == set(expected), (
            "config/experts/centurion job_inspection drifted from the generated "
            f"job defaults. Missing: {sorted(set(expected) - set(declared))}; "
            f"extra: {sorted(set(declared) - set(expected))}. Update the config "
            "and regenerate tests/fixtures/config_tool_grants.json."
        )

    def test_no_declared_job_tool_is_workspace_plane(self):
        """Belt to the ceiling's braces: the reviewed claim itself must never
        name an object-plane job read (officer_supervision_surface §3.4)."""
        from agent.tools.registry import TOOL_REGISTRY

        declared = _declared("job_control") + _declared("job_inspection")
        offenders = sorted(
            name
            for name in declared
            if TOOL_REGISTRY.get(name, {}).get("plane") == "job_workspace"
        )
        assert not offenders, (
            f"{offenders} are job_workspace-plane tools; the background "
            "officer's grant must not claim the object plane."
        )

    def test_the_evidence_tools_are_claimed(self):
        """The three E4 evidence reads are the officer's disposition material;
        the prompt doctrine names them, so the grant must carry them."""
        declared = set(_declared("job_inspection"))
        assert {
            "get_job_completion_report",
            "list_job_evidence",
            "read_job_evidence",
        } <= declared
