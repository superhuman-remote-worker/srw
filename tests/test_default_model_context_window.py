"""The admin's per-model limits hold for a model no one picked for the run.

A job or session that names its model gets the catalog's ``context_window``
through its own override. One whose model comes from the account, the system
default, the project or the Expert must get the same window, not the model
family's full one.
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from orchestrator.services import dispatch_credentials
from orchestrator.services import manifest_execution_snapshot as snapshots
from orchestrator.services.config_resolver import resolve_config
from shared.runtime.core import model_registry
from shared.runtime.core.model_registry import ModelMeta, UnknownModelError

pytestmark = pytest.mark.usefixtures("admin_model_grants")

USER = "11111111-1111-1111-1111-111111111111"
WORK = "22222222-2222-2222-2222-222222222222"

CAPPED = "openrouter/minimax/minimax-m3"  # family window 1,000,000
OTHER = "claude-opus-5-5"  # another family, also 1,000,000
UNCAPPED = "claude-sonnet-5"
WINDOW = 262_144
OTHER_WINDOW = 131_072

_LIMITS = {
    CAPPED: {"context_window": WINDOW, "max_output_tokens": 8191},
    OTHER: {"context_window": OTHER_WINDOW},
    UNCAPPED: {},
}


async def _resolve_model(model_id, capability="chat"):
    if model_id not in _LIMITS:
        raise UnknownModelError(model_id)
    return ModelMeta(
        model_id=model_id,
        provider="openai",
        family="default",
        display_name=model_id,
        **_LIMITS[model_id],
    )


@pytest.fixture(autouse=True)
def catalog(monkeypatch):
    monkeypatch.setattr(model_registry, "resolve_model", _resolve_model)


async def _admit(
    work_kind,
    *,
    account_model=None,
    system_model=None,
    expert=None,
    override=None,
):
    db = SimpleNamespace(
        get_user_settings=AsyncMock(
            return_value={"default_model": account_model} if account_model else {}
        ),
        resolve_default_for_capability=AsyncMock(
            side_effect=lambda capability: (
                system_model if capability == "chat" else None
            )
        ),
        get_system_setting=AsyncMock(return_value={"value": {"enabled": False}}),
        get_user=AsyncMock(return_value={"id": USER, "is_admin": False}),
    )
    role = "session" if work_kind == "Session" else "worker"
    result = await snapshots.prepare_srw_snapshot(
        db,
        work_kind=work_kind,
        work_id=WORK,
        owner_id=USER,
        project_ids=[],
        config_name=f"{role}_base",
        expert_id=None,
        expert_row={"config": {}, "prompts": {}, "expert_type": role, **(expert or {})},
        description="Task",
        config_override={"workspace": {"backend": "none"}, **(override or {})},
        datasource_ids=[],
        policy_revisions={},
    )
    blob, _ = snapshots.srw_snapshot_config(result)
    return blob["agent"]


def _assert_window(agent, window):
    assert agent["limits"]["model_max_context_tokens"] == window
    assert agent["limits"]["context_threshold_tokens"] == int(window * 0.80)


@pytest.mark.asyncio
@pytest.mark.parametrize("work_kind", ["Job", "Session"])
@pytest.mark.parametrize(
    "source",
    [
        {"account_model": CAPPED},
        {"system_model": CAPPED},
        {"expert": {"config": {"llm": {"model": CAPPED}}}},
        {"expert": {"harness_config_layers": [{"llm": {"model": CAPPED}}]}},
        {"override": {"llm": {"model": CAPPED}}},
    ],
    ids=["account", "system", "expert", "expert-layer", "override"],
)
async def test_admission_uses_the_catalog_limits_wherever_the_model_comes_from(
    work_kind, source
):
    agent = await _admit(work_kind, **source)
    assert agent["llm"]["model"] == CAPPED
    _assert_window(agent, WINDOW)
    assert agent["llm"]["max_output_tokens"] == 8191


@pytest.mark.asyncio
async def test_the_limits_are_those_of_the_model_that_runs():
    """The account's default is only a candidate once an Expert names its own."""
    agent = await _admit(
        "Session",
        account_model=CAPPED,
        expert={"config": {"llm": {"model": OTHER}}},
    )
    assert agent["llm"]["model"] == OTHER
    _assert_window(agent, OTHER_WINDOW)

    agent = await _admit(
        "Session",
        account_model=CAPPED,
        expert={"config": {"llm": {"model": UNCAPPED}}},
    )
    assert agent["llm"]["model"] == UNCAPPED
    _assert_window(agent, 1_000_000)


@pytest.mark.asyncio
async def test_a_window_an_expert_states_itself_wins():
    agent = await _admit(
        "Job",
        account_model=CAPPED,
        expert={"config": {"llm": {"model_max_context_tokens": 65_536}}},
    )
    _assert_window(agent, 65_536)


@pytest.mark.asyncio
async def test_catalog_limits_are_read_per_named_model():
    limits = await dispatch_credentials.catalog_model_limits(
        {"llm": {"model": CAPPED}},
        None,
        {"llm": {"model": UNCAPPED}},
        {"llm": {"model": "not-in-the-catalog"}},
        {"llm": {"reasoning_level": "high"}},
    )
    assert limits == {
        CAPPED: {"model_max_context_tokens": WINDOW, "max_output_tokens": 8191}
    }


def test_project_override_model_takes_its_limits():
    blob = resolve_config(
        base_config_name="session_base",
        base_defaults={"llm": {"model": OTHER}},
        project_overrides={"llm": {"model": CAPPED}},
        expert_type="session",
        model_limits={
            OTHER: {"model_max_context_tokens": OTHER_WINDOW},
            CAPPED: {"model_max_context_tokens": WINDOW},
        },
    )
    _assert_window(blob["agent"], WINDOW)


def test_a_subagent_on_the_parents_model_gets_the_same_window():
    blob = resolve_config(
        base_config_name="worker_base",
        base_defaults={"llm": {"model": CAPPED}},
        request_override={
            "subagents": {"roster": {"helper": {"llm": {"model": "inherit"}}}}
        },
        expert_type="worker",
        model_limits={CAPPED: {"model_max_context_tokens": WINDOW}},
    )
    helper = blob["agent"]["subagents"]["roster"]["helper"]
    assert helper["llm"]["model"] == CAPPED
    _assert_window(helper, WINDOW)
