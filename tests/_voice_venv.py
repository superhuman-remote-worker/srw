"""Pipecat for the voice gateway's tests.

Only the gateway's own venv has it. The main suite skips the files that need
it; the ``test-voice-gateway`` CI job, whose task they are, sets
``SRW_REQUIRE_PIPECAT`` and fails instead of passing with nothing tested.
"""

from __future__ import annotations

import importlib
import os

import pytest


def need_pipecat() -> None:
    if os.environ.get("SRW_REQUIRE_PIPECAT"):
        importlib.import_module("pipecat")
    else:
        pytest.importorskip("pipecat")
