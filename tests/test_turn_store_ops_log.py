"""The session logs one object-store op tally per turn
(session_subagent_fanout_starves_the_stateless_executor, WP3)."""

from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

import agent.api.persistent_app as pa


@pytest.mark.asyncio
async def test_a_settled_turn_logs_its_store_ops(monkeypatch, caplog):
    drained = []

    def drain():
        drained.append(True)
        return "12 ops 1.40s [lsjsonx8=1.00s catx4=0.40s]"

    monkeypatch.setattr(pa, "_session", SimpleNamespace(_drain_store_stats=drain))
    monkeypatch.setattr(pa, "_turn_complete_external_hook", None)
    with caplog.at_level(logging.INFO, logger=pa.logger.name):
        await pa._loop_on_turn_settled(7)
    assert drained == [True]
    assert "turn 7 store ops: 12 ops 1.40s" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("tally", ["none", "n/a"])
async def test_a_turn_without_store_ops_logs_nothing(monkeypatch, caplog, tally):
    monkeypatch.setattr(
        pa, "_session", SimpleNamespace(_drain_store_stats=lambda: tally)
    )
    monkeypatch.setattr(pa, "_turn_complete_external_hook", None)
    with caplog.at_level(logging.INFO, logger=pa.logger.name):
        await pa._loop_on_turn_settled(3)
    assert "store ops" not in caplog.text


@pytest.mark.asyncio
async def test_a_failing_tally_never_breaks_the_turn_edge(monkeypatch):
    calls = []

    def broken():
        raise RuntimeError("boom")

    monkeypatch.setattr(pa, "_session", SimpleNamespace(_drain_store_stats=broken))
    monkeypatch.setattr(pa, "_turn_complete_external_hook", calls.append)
    await pa._loop_on_turn_settled(5)
    assert calls == [5]
