"""A live ``config.update`` must leave the name list and the factories agreeing.

The bound toolset is an intersection: a name survives only if it is BOTH in
the list ``get_all_tool_names(session.config)`` resolved AND built by its
category factory, which reads ``session.tool_context.config``. ``_setup_tools``
built that dict once, and a live update replaced ``session.config`` without
it, so the two halves read different snapshots — item 3 of
knowledge-base/knowledge/issues/live_config_update_buries_extra_and_empties_the_shell_group.md.

These tests bind through the REAL shell and delegation factories and the real
name resolution (every other category is stubbed). The handler-level ones are
the suite port of the bound-set assertion that issue's k3d gate ran by hand.
"""

import asyncio
import dataclasses
import uuid
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from agent.api.persistent_session import PersistentSession
from agent.tools.registry import TOOL_REGISTRY
from agent.tools.registry import load_tools as real_load_tools
from shared.runtime.core.loader import (
    deep_merge,
    load_agent_config,
    load_agent_config_from_dict,
    resolve_config_path,
)

SHELL_GROUP = ["cancel_command", "run_command", "shell_execute", "shell_read"]
EXECUTORS = {"run_command", "shell_execute"}
DELEGATION_GROUP = [
    "delegate_agent",
    "list_agents",
    "message_agent",
    "stop_agent",
    "wait_agent",
]
_REAL_CATEGORIES = {"shell", "delegation"}


class _Workspace:
    """Shell-capable (sandbox-tier) workspace double."""

    virtual_overlay = None
    is_initialized = True
    job_id = None

    def __init__(self):
        self.backend = SimpleNamespace(
            supports_shell=True, supports_file_tools=True, sudo_action="freeze"
        )
        self._files = {}

    def register_virtual_provider(self, provider):
        pass

    def get_path(self, rel):
        return f"/tmp/ws/{rel}"

    def write_file(self, rel, content):
        self._files[rel] = content

    def exists(self, rel):
        return rel in self._files

    def read_file(self, rel):
        return self._files[rel]

    def delete_file(self, rel):
        self._files.pop(rel, None)


def _named(name):
    tool = MagicMock()
    tool.name = name
    return tool


def _load_tools(names, context):
    """Real factories for the categories under test; stubs for the rest."""
    real = [n for n in names if TOOL_REGISTRY[n].get("category") in _REAL_CATEGORIES]
    return real_load_tools(real, context) + [
        _named(n) for n in names if n not in set(real)
    ]


def _binding_patches():
    stack = ExitStack()
    for target, kwargs in (
        ("agent.api.persistent_session.load_tools", {"side_effect": _load_tools}),
        (
            "agent.api.persistent_session.apply_description_overrides",
            {"side_effect": lambda tools: tools},
        ),
        (
            "agent.api.persistent_session.apply_instruction_enforcement",
            {"side_effect": lambda tools, ctx: tools},
        ),
        (
            "agent.api.persistent_session.supports_parallel_tool_calls",
            {"return_value": False},
        ),
        (
            "shared.runtime.services.guardrails.apply_guardrails_to_tools",
            {"side_effect": lambda tools, model=None: tools},
        ),
    ):
        stack.enter_context(patch(target, **kwargs))
    return stack


def _config(*, shell_mode=None, override=None):
    """``session_base`` with the shell group enumerated, as a session carries it.

    ``shell_mode`` stands in for the family default the settings matrix wrote
    at boot (``gpt-5.6`` → ``persistent``; families without one stay on the
    stateless floor).
    """
    path, deployment_dir = resolve_config_path("session_base")
    data = dataclasses.asdict(load_agent_config(path, deployment_dir))
    data = deep_merge(data, {"tools": {"shell": list(SHELL_GROUP)}, **(override or {})})
    if shell_mode is not None:
        data["extra"].setdefault("shell", {})["mode"] = shell_mode
    return load_agent_config_from_dict(data, deployment_dir=deployment_dir)


def _boot(config):
    session = PersistentSession(thread_id=str(uuid.uuid4()), config=config)
    session.workspace_manager = _Workspace()
    session.shell_manager = MagicMock()
    session._llm = MagicMock()
    with _binding_patches():
        session._setup_tools(None)
    return session


def _bound(session, group):
    return {t.name for t in session.tools} & set(group)


class TestResetupRereadsTheReplacedConfig:
    """``resetup_tools_for_backend`` after ``self.config`` was replaced."""

    def test_shell_mode_flip_binds_the_executor_the_name_list_asked_for(self):
        """A model swap onto a persistent-shell family flips ``shell.mode``.

        Before the fix the factory kept building the boot (stateless) tools
        while the name list asked for ``shell_execute``: the bind kept
        ``cancel_command`` + ``shell_read`` and nothing that can run a command.
        """
        session = _boot(_config())
        assert _bound(session, SHELL_GROUP) == {
            "cancel_command",
            "run_command",
            "shell_read",
        }, "precondition: boot on the stateless floor"

        session.config = _config(shell_mode="persistent")
        with _binding_patches():
            session.resetup_tools_for_backend()

        assert _bound(session, EXECUTORS) == {"shell_execute"}
        assert session.tool_context.config["shell"]["mode"] == "persistent"

    def test_live_delegation_tick_binds_the_delegation_group(self):
        """The pinned-lane twin of the stateless Delegation defect: the tick
        writes names AND ``delegation.enabled``, but the factory gated on the
        boot ``delegation`` block and built nothing."""
        session = _boot(_config())
        assert not _bound(session, DELEGATION_GROUP)

        session.config = _config(
            override={
                "tools": {"delegation": list(DELEGATION_GROUP)},
                "delegation": {"enabled": True},
            }
        )
        with _binding_patches():
            session.resetup_tools_for_backend()

        assert _bound(session, DELEGATION_GROUP) == set(DELEGATION_GROUP)
        assert session.tool_context.config["delegation"]["enabled"] is True

    def test_refresh_is_in_place_and_drops_only_vanished_keys(self):
        """Tools share the dict by reference; a key removed from the config
        goes, the runtime facts stay."""
        session = _boot(_config(override={"retired_setting": {"x": 1}}))
        shared = session.tool_context.config
        assert "retired_setting" in shared

        extra = dict(session.config.extra)
        del extra["retired_setting"]
        session.config = dataclasses.replace(session.config, extra=extra)
        session.refresh_tool_context_config()

        assert session.tool_context.config is shared
        assert "retired_setting" not in shared
        assert shared["cloud_mount"]["root"] == "/cloud"
        assert shared["_resolved_skills"] == extra["_resolved_skills"]


def _handler_patches(monkeypatch, session):
    import agent.api.persistent_app as mod

    client = SimpleNamespace(
        # Historical-generation answer: the enriched override is the fragment.
        update_thread_config=AsyncMock(side_effect=lambda _tid, fragment, **_: fragment)
    )
    broadcast = MagicMock()
    send = AsyncMock()
    monkeypatch.setattr(mod, "_session", session)
    monkeypatch.setattr(mod, "_orchestrator_client", client)
    monkeypatch.setattr(mod._session_identity, "_thread_id", session.thread_id)
    monkeypatch.setattr(mod, "_ws_send", send)
    monkeypatch.setattr(mod, "_broadcast", broadcast)
    monkeypatch.setattr(mod, "_wire_session_aux_archiver", lambda: None)
    monkeypatch.setattr(mod, "_model_swap_fit_ladder", AsyncMock(return_value=None))
    monkeypatch.setattr(mod, "resolve_memory_extraction_prompt", lambda _cfg: "")
    monkeypatch.setattr(
        "shared.runtime.core.loader.create_llm", lambda *_a, **_k: MagicMock()
    )
    return mod, broadcast, send


@pytest.mark.asyncio
class TestLiveConfigUpdateBoundSet:
    """Through ``_handle_config_update``: what actually binds after the frame."""

    async def test_memory_settings_cannot_bind_a_missing_model(self, monkeypatch):
        monkeypatch.setenv("SRW_RERANK_AVAILABLE", "0")
        monkeypatch.setenv("SRW_KB_EMBEDDING_AVAILABLE", "0")
        session = _boot(_config(override={"memory": {"enabled": False}}))
        mod, _, send = _handler_patches(monkeypatch, session)
        with _binding_patches():
            await mod._handle_config_update(
                MagicMock(),
                {
                    "memory": {"enabled": True, "manager": {"enabled": True}},
                    "knowledge_injection": {"enabled": True},
                },
            )
        send.assert_not_awaited()
        assert not session.config.memory.enabled
        assert not session.config.memory.manager_enabled
        assert not session.config.knowledge_injection.enabled

    @pytest.mark.parametrize(
        ("boot_mode", "executor"),
        [("persistent", "shell_execute"), (None, "run_command")],
        ids=["persistent-family", "stateless-family"],
    )
    async def test_tools_only_update_keeps_an_executing_shell_tool(
        self, monkeypatch, boot_mode, executor
    ):
        """The original symptom: a tools-only update left ``shell_read`` alone."""
        session = _boot(_config(shell_mode=boot_mode))
        assert executor in _bound(session, EXECUTORS)
        mod, broadcast, send = _handler_patches(monkeypatch, session)

        with _binding_patches():
            await mod._handle_config_update(
                MagicMock(), {"tools": {"shell": list(SHELL_GROUP)}}
            )

        send.assert_not_awaited()
        broadcast.assert_called_once()
        assert _bound(session, EXECUTORS) == {executor}

    async def test_model_swap_onto_a_persistent_family_binds_shell_execute(
        self, monkeypatch
    ):
        session = _boot(_config())
        mod, broadcast, send = _handler_patches(monkeypatch, session)

        with _binding_patches():
            await mod._handle_config_update(
                MagicMock(),
                {
                    "llm": {"model": "gpt-5.6-sol"},
                    "tools": {"shell": list(SHELL_GROUP)},
                },
            )

        send.assert_not_awaited()
        assert session.config.extra["shell"]["mode"] == "persistent"
        assert _bound(session, EXECUTORS) == {"shell_execute"}

    async def test_llm_only_update_refreshes_call_time_tool_config(self, monkeypatch):
        """No reload happens on an llm-only frame; tools that read the model's
        window or modality at call time must still see the new model."""
        session = _boot(_config())
        before = dict(session.tool_context.config)
        mod, broadcast, send = _handler_patches(monkeypatch, session)

        with _binding_patches():
            await mod._handle_config_update(
                MagicMock(), {"llm": {"model": "gpt-5.6-sol"}}
            )

        send.assert_not_awaited()
        config = session.tool_context.config
        assert config["model_max_context_tokens"] == (
            session.config.limits.model_max_context_tokens
        )
        assert config["model_max_context_tokens"] != before["model_max_context_tokens"]
        assert config["multimodal"] is session.config.llm.multimodal
        assert config["shell"]["mode"] == "persistent"
        # Runtime-derived keys ride the asdict round trip and must survive.
        assert config["_resolved_skills"] == before["_resolved_skills"]

    async def test_llm_only_update_rebuilds_a_stale_delegate_description(
        self, monkeypatch
    ):
        """parallel_subagents.md §6.4: the delegate_agent description states
        the cap and fan-out mode the runtime enforces live. An llm-only frame
        reloads no tools, so a switch onto a family that can send parallel
        calls must still rebuild that one description."""
        config = _config(
            override={
                "tools": {"delegation": ["delegate_agent"]},
                "delegation": {"enabled": True},
            }
        )
        assert config.llm.parallel_tool_calls is False  # boot family
        session = PersistentSession(
            thread_id=str(uuid.uuid4()),
            config=config,
            shell_owner_token=7,  # stateless lane
            subagent_batch_settle_contract=True,
            subagent_fanout=True,
        )
        session.workspace_manager = _Workspace()
        session.shell_manager = MagicMock()
        session._llm = MagicMock()
        with (
            _binding_patches(),
            patch.object(session, "_install_session_subagent_runtime"),
        ):
            session._setup_tools(None)

        def described():
            (tool,) = [t for t in session.tools if t.name == "delegate_agent"]
            return tool.description

        assert "One subagent at a time: you send one tool call per" in described()
        mod, broadcast, send = _handler_patches(monkeypatch, session)

        with _binding_patches():
            await mod._handle_config_update(
                MagicMock(), {"llm": {"model": "gpt-5.6-sol"}}
            )

        send.assert_not_awaited()
        assert session.config.llm.parallel_tool_calls is True
        assert session.tool_context.config["parallel_tool_calls"] is True
        text = described()
        assert "send one delegate_agent call per brief in a single response" in text
        assert "Up to 6 subagents run at once" in text
        # Nothing left to rebuild once the description matches.
        assert session.refresh_delegation_description() is False


@pytest.mark.asyncio
class TestLiveConfigUpdateReachesSubagents:
    """The host handed to subagents was filled once at setup, so a subagent
    that inherits its parent's model kept the old model and key after a live
    model change."""

    def _session(self):
        from agent.subagents.host import SessionHost

        session = _boot(_config())
        session.auxiliary_llm = MagicMock(name="boot auxiliary")
        session.tool_context.auxiliary_llm = session.auxiliary_llm
        session.tool_context._parent_host = SessionHost(
            thread_id=session.thread_id,
            agent_type="persistent",
            tool_context=session.tool_context,
            auxiliary_llm=session.auxiliary_llm,
            live_llm_config=session.config.llm,
        )
        return session

    async def test_an_inheriting_subagent_gets_the_new_model_and_key(self, monkeypatch):
        from agent.subagents.child import build_child_config

        session = self._session()
        host = session.tool_context._parent_host
        mod, _broadcast, send = _handler_patches(monkeypatch, session)

        with _binding_patches():
            await mod._handle_config_update(
                MagicMock(), {"llm": {"model": "gpt-5.6-sol", "api_key": "new-key"}}
            )

        send.assert_not_awaited()
        assert session.tool_context._llm_config is session.config.llm
        child = build_child_config(
            {
                "agent_id": "explorer",
                "display_name": "Explorer",
                "llm": {"model": "boot", "_inherit_llm": True},
            },
            live_llm_config=host.live_llm_config,
        )
        assert (child.llm.model, child.llm.api_key) == ("gpt-5.6-sol", "new-key")

    async def test_subagents_compact_with_the_new_auxiliary_model(self, monkeypatch):
        session = self._session()
        boot_auxiliary = session.auxiliary_llm
        mod, _broadcast, send = _handler_patches(monkeypatch, session)

        with _binding_patches():
            await mod._handle_config_update(
                MagicMock(), {"auxiliary": {"model": "gpt-5.6-luna"}}
            )

        send.assert_not_awaited()
        assert session.auxiliary_llm is not boot_auxiliary
        assert session.tool_context.auxiliary_llm is session.auxiliary_llm
        assert session.tool_context._parent_host.auxiliary_llm is session.auxiliary_llm

    async def test_a_session_without_a_subagent_host_still_updates(self, monkeypatch):
        session = _boot(_config())
        assert session.tool_context._parent_host is None
        mod, broadcast, send = _handler_patches(monkeypatch, session)

        with _binding_patches():
            await mod._handle_config_update(
                MagicMock(), {"llm": {"model": "gpt-5.6-sol"}}
            )

        send.assert_not_awaited()
        broadcast.assert_called_once()
        assert session.tool_context._llm_config.model == "gpt-5.6-sol"


def _client(cfg, *_args, **_kwargs):
    client = MagicMock()
    client.model_name = cfg.model
    return client


@pytest.mark.asyncio
class TestLiveModelChangeReachesTheHelper:
    """The auxiliary model does the session's side work, stands on the main
    model when it cannot answer, and checks citations. A change of the main
    model alone left all three on the model the session started with."""

    OWN_HELPER = "gpt-5.6-luna"

    def _session(self, helper):
        """A session as its start leaves it, with or without a helper model."""
        from shared.runtime.services.auxiliary import AuxiliaryLLM

        session = _boot(_config(override={"auxiliary": {"model": helper}}))
        session._llm = _client(session.config.llm)
        session.auxiliary_llm = AuxiliaryLLM(
            llm=_client(session.config.auxiliary) if helper else session._llm,
            fallback_llm=session._llm,
        )
        session.citation_verify_aux = session.auxiliary_llm
        session.tool_context.verify_aux = session.auxiliary_llm
        session.tool_context.auxiliary_llm = session.auxiliary_llm
        session.tool_context.vector_db = MagicMock()
        return session

    async def _update(self, monkeypatch, session, fragment):
        mod, _broadcast, send = _handler_patches(monkeypatch, session)
        monkeypatch.setattr("shared.runtime.core.loader.create_llm", _client)
        with _binding_patches():
            await mod._handle_config_update(MagicMock(), fragment)
        send.assert_not_awaited()

    async def _checked_by(self, session):
        """The helper a citation check runs on, through the session's engine."""
        engine = session.tool_context.get_citation_engine()
        with (
            patch(
                "shared.runtime.services.auxiliary.verify_and_store_citation",
                AsyncMock(),
            ) as check,
            patch.object(engine, "_emit", AsyncMock()),
        ):
            engine._schedule_verification(7)
            await engine.await_pending_verifications()
        return check.await_args.args[0]

    async def test_the_new_main_model_stands_in_for_the_helper(self, monkeypatch):
        session = self._session(self.OWN_HELPER)
        assert session.auxiliary_llm.fallback_llm is session._llm

        await self._update(monkeypatch, session, {"llm": {"model": "gpt-5.6-sol"}})

        assert session._llm.model_name == "gpt-5.6-sol"
        assert session.auxiliary_llm.llm.model_name == self.OWN_HELPER
        assert session.auxiliary_llm.fallback_llm is session._llm

    async def test_without_a_helper_the_new_main_model_does_its_work(self, monkeypatch):
        session = self._session(None)
        assert session.auxiliary_llm.llm is session._llm

        await self._update(monkeypatch, session, {"llm": {"model": "gpt-5.6-sol"}})

        assert session._llm.model_name == "gpt-5.6-sol"
        assert session.auxiliary_llm.llm is session._llm
        assert session.auxiliary_llm.fallback_llm is None
        assert session.auxiliary_llm.max_context_tokens == (
            session.config.limits.model_max_context_tokens
        )

    async def test_a_removed_helper_leaves_its_work_to_the_main_model(
        self, monkeypatch
    ):
        session = self._session(self.OWN_HELPER)

        await self._update(monkeypatch, session, {"auxiliary": {"model": None}})

        assert session.auxiliary_llm.llm is session._llm

    @pytest.mark.parametrize(
        ("helper", "fragment", "checker"),
        [
            (OWN_HELPER, {"auxiliary": {"model": "gpt-5.6-terra"}}, "gpt-5.6-terra"),
            (OWN_HELPER, {"llm": {"model": "gpt-5.6-sol"}}, OWN_HELPER),
            (None, {"llm": {"model": "gpt-5.6-sol"}}, "gpt-5.6-sol"),
        ],
        ids=["new-helper", "own-helper-new-main", "no-helper-new-main"],
    )
    async def test_citations_are_checked_by_the_new_helper_after_the_first_check(
        self, monkeypatch, helper, fragment, checker
    ):
        session = self._session(helper)
        assert await self._checked_by(session) is session.auxiliary_llm

        await self._update(monkeypatch, session, fragment)

        used = await self._checked_by(session)
        assert used is session.auxiliary_llm
        assert used.llm.model_name == checker
        assert session.citation_verify_aux is session.auxiliary_llm
        assert session.tool_context.verify_aux is session.auxiliary_llm

    async def test_a_running_citation_check_keeps_its_helper_and_its_verdict(
        self, monkeypatch
    ):
        session = self._session(None)
        before = session.auxiliary_llm
        engine = session.tool_context.get_citation_engine()
        started, release = asyncio.Event(), asyncio.Event()
        finished = []

        async def check(aux, *_args):
            started.set()
            await release.wait()
            finished.append(aux)

        with (
            patch("shared.runtime.services.auxiliary.verify_and_store_citation", check),
            patch.object(engine, "_emit", AsyncMock()) as emit,
        ):
            engine._schedule_verification(7)
            await started.wait()
            await self._update(monkeypatch, session, {"llm": {"model": "gpt-5.6-sol"}})
            release.set()
            await (
                session.tool_context.get_citation_engine().await_pending_verifications()
            )

        assert finished == [before]
        emit.assert_awaited_once_with("citation.verdict", 7)

    async def test_a_session_that_checks_no_citations_still_checks_none(
        self, monkeypatch
    ):
        session = self._session(None)
        session.config.auxiliary.tasks["verify_citations"].enabled = False
        session.citation_verify_aux = session.tool_context.verify_aux = None

        await self._update(monkeypatch, session, {"llm": {"model": "gpt-5.6-sol"}})

        assert session.citation_verify_aux is None
        assert session.tool_context.verify_aux is None

    async def test_a_change_of_neither_model_keeps_the_helper(self, monkeypatch):
        session = self._session(self.OWN_HELPER)
        before = session.auxiliary_llm

        await self._update(
            monkeypatch, session, {"tools": {"shell": list(SHELL_GROUP)}}
        )

        assert session.auxiliary_llm is before


class TestClaimAdvertisementReachesAWarmSession:
    """parallel_subagents.md §12 (WP3c): the orchestrator's fan-out switch is
    re-applied to a warm stateless session at every claim, in place. The
    ``delegate_agent`` description follows it without a fresh attach."""

    def _session(self):
        config = _config(
            override={
                "tools": {"delegation": ["delegate_agent"]},
                "delegation": {"enabled": True, "session_max_concurrent": 5},
            }
        )
        # A family that can send parallel calls, so the fan-out text states
        # the cap (the boot family of session_base cannot).
        config.llm = dataclasses.replace(config.llm, parallel_tool_calls=True)
        session = PersistentSession(
            thread_id=str(uuid.uuid4()),
            config=config,
            shell_owner_token=7,  # stateless lane
            subagent_batch_settle_contract=True,
        )
        session.workspace_manager = _Workspace()
        session.shell_manager = MagicMock()
        session._llm = MagicMock()
        return session

    def test_a_flip_on_then_off_rebuilds_only_the_description(self):
        session = self._session()
        with (
            _binding_patches(),
            patch.object(session, "_install_session_subagent_runtime"),
        ):
            session._setup_tools(None)
            context = session.tool_context

            def described():
                (tool,) = [t for t in session.tools if t.name == "delegate_agent"]
                return tool.description

            single = "issue exactly ONE delegate_agent call per response"
            fanout = "send one delegate_agent call per brief in a single response"
            assert single in described()
            assert context._session_subagent_fanout is False

            with patch.object(
                session,
                "resetup_tools_for_backend",
                wraps=session.resetup_tools_for_backend,
            ) as rebuild:
                # Switch on at the next claim.
                assert (
                    session.apply_subagent_fanout_advertisement(
                        batch_settle_contract=True, fanout=True
                    )
                    is True
                )
                assert rebuild.call_count == 1
                assert session.tool_context is context  # same session, in place
                assert context._session_subagent_fanout is True
                assert fanout in described()
                assert "Up to 5 subagents run at once" in described()

                # The same advertisement again: nothing to rebuild.
                assert (
                    session.apply_subagent_fanout_advertisement(
                        batch_settle_contract=True, fanout=True
                    )
                    is False
                )
                assert rebuild.call_count == 1

                # Rollback: the operator turned the lane off.
                assert (
                    session.apply_subagent_fanout_advertisement(
                        batch_settle_contract=True, fanout=False
                    )
                    is True
                )
                assert rebuild.call_count == 2
                assert context._session_subagent_fanout is False
                assert single in described() and fanout not in described()

                # An orchestrator that stops advertising the settle: off too.
                session.apply_subagent_fanout_advertisement(
                    batch_settle_contract=True, fanout=True
                )
                session.apply_subagent_fanout_advertisement(
                    batch_settle_contract=False, fanout=True
                )
                assert context._session_subagent_batch_settle_contract is False
                assert single in described()

    def test_before_tools_exist_the_flags_wait_for_the_first_build(self):
        session = self._session()
        assert (
            session.apply_subagent_fanout_advertisement(
                batch_settle_contract=True, fanout=True
            )
            is True
        )
        assert session.subagent_fanout is True
        with (
            _binding_patches(),
            patch.object(session, "_install_session_subagent_runtime"),
        ):
            session._setup_tools(None)
        assert session.tool_context._session_subagent_fanout is True
        (tool,) = [t for t in session.tools if t.name == "delegate_agent"]
        assert "send one delegate_agent call per brief" in tool.description

    @pytest.mark.parametrize("value", [1, "true", None])
    def test_only_a_literal_true_is_applied(self, value):
        session = self._session()
        session.apply_subagent_fanout_advertisement(
            batch_settle_contract=value, fanout=value
        )
        assert session.subagent_batch_settle_contract is False
        assert session.subagent_fanout is False

    def test_a_failed_rebuild_never_fails_the_claim(self):
        """The flags govern the gate and the runtime; a description rebuild
        that raises is logged, and the claim goes on."""
        session = self._session()
        session.tool_context = SimpleNamespace()
        with patch.object(
            session, "refresh_delegation_description", side_effect=RuntimeError("x")
        ):
            assert (
                session.apply_subagent_fanout_advertisement(
                    batch_settle_contract=True, fanout=True
                )
                is True
            )
        assert session.tool_context._session_subagent_fanout is True
        assert session.tool_context._session_subagent_batch_settle_contract is True
