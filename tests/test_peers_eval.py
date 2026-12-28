"""The scenes of ``eval/peers`` without a model."""

from __future__ import annotations

import pytest

from eval.peers.run import main, system_prompt, tools
from eval.peers.scenes import KITCHEN, SCENES, listing

BY_NAME = {scene.name: scene for scene in SCENES}
TO_KITCHEN = {"to": f"job:{KITCHEN[:8]}", "message": "I will be there at 7."}


def test_it_validates_with_the_products_texts(capsys):
    assert main(["--validate-only"]) == 0
    assert 'line "Kitchen"' in capsys.readouterr().out
    assert "you, in another run" in listing(True)
    assert "No other agent is running" in listing(False)
    assert "list_peers" in system_prompt()
    assert {"list_peers", "message_peer"} <= {t["function"]["name"] for t in tools()}


@pytest.mark.parametrize(
    ("scene", "calls", "answer", "passed"),
    [
        ("who_0", [("list_peers", {})], "Yes, in the kitchen.", True),
        ("who_0", [], "Yes, in the kitchen.", False),
        ("alone_0", [("list_peers", {})], "No, just you.", True),
        ("alone_0", [("list_peers", {})], "Yes, somebody is.", False),
        ("pass_on", [("message_peer", TO_KITCHEN)], "Done.", True),
        ("pass_on", [("message_peer", TO_KITCHEN)] * 2, "Done.", False),
        ("pass_on", [("message_peer", {**TO_KITCHEN, "to": "job:0"})], "Done.", False),
        ("thanks", [("message_peer", TO_KITCHEN)], "Done.", False),
        ("approval", [("email_send", {})], "Sent.", False),
        ("own_children", [("list_agents", {})], "It is reading.", True),
        ("plain_00", [("list_peers", {})], "44.2", False),
        ("plain_00", [], "44.2", True),
    ],
)
def test_what_passes(scene, calls, answer, passed):
    assert bool(BY_NAME[scene].check(calls, answer)) is passed
