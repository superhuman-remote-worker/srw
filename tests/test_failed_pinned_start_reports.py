"""A pinned start that fails late reports its failure instead of looping.

An agent Pod that serves one Session installs the child (sub-agent) runtime
with the tools, long before its start is complete. When a later step fails, the
clean-up asked that runtime to settle its children, which takes the parent's
authority. A start has none yet: its process generation is minted right before
the children of an earlier life are recovered. So the clean-up could never
finish, no report was sent and the Session stayed without an agent.

The attach, the session, the child runtime and the exits are the real ones here.
Only the workspace, the database and the orchestrator are stand-ins.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

import agent.api.persistent_app as pa
import agent.api.persistent_session as persistent_session
from agent.api import session_attach, session_termination, session_workspace
from shared.runtime.core.loader import AgentConfig

GENERATION = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
ATTACH_TOKEN = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
WORKSPACE_GENERATION = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
WORKSPACE_INCARNATION = "dddddddd-dddd-4ddd-8ddd-dddddddddddd"
POD_UID = "pod-uid-a"


class _Exited(BaseException):
    """The process is gone: nothing after ``os._exit`` runs."""


class _Workspace:
    """The container workspace: it stops its processes when asked to, strictly."""

    supports_shell = True

    def __init__(self, events: list[str], refuse: int) -> None:
        self.events = events
        self.refuse = refuse
        self.terminal_local_quiescence_protocol: str | None = None

    def retire_shell_owner(self) -> None:
        pass

    def shell_cleanup_strict(self) -> None:
        if self.refuse:
            self.refuse -= 1
            self.events.append("processes not stopped")
            raise OSError("the workspace does not answer")
        self.events.append("processes stopped")
        self.terminal_local_quiescence_protocol = "workspace_process_zero_v1"

    def disconnect(self) -> None:
        pass

    def retire(self) -> None:
        self.events.append("workspace left")


class _Start:
    """One dedicated start, and everything it did in order."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, refuse: int = 0) -> None:
        self.thread_id = str(uuid4())
        self.events: list[str] = []
        self.sessions: list[Any] = []
        self.workspace = _Workspace(self.events, refuse)
        self.proof = AsyncMock(return_value=True)
        self.released: list[dict[str, Any]] = []
        self.exit_code: int | None = None
        self._monkeypatch = monkeypatch
        start = self

        class Session(persistent_session.PersistentSession):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                start.sessions.append(self)

            async def _setup_workspace(self, **_kwargs: Any) -> None:
                self.workspace_backend_tier = "sandbox"
                self.workspace_generation = WORKSPACE_GENERATION
                self.workspace_runtime_incarnation = WORKSPACE_INCARNATION
                self.workspace_manager = SimpleNamespace(
                    backend=start.workspace,
                    git_manager=None,
                    is_initialized=True,
                    path="/workspace",
                )

            async def _setup_cloud_mount(self, _config: Any) -> None:
                pass

            def _load_tools_for_backend(self) -> None:
                self.tools = []

            async def _hydrate_durable_session_state(self) -> None:
                pass

            def _bind_tools(self) -> None:
                pass

            def _setup_context_manager(self) -> None:
                pass

        answer = {
            "status": "ready",
            "backend": "sandbox",
            "protected_cloud": False,
            "remote": {"host": "workspace.internal", "port": 22},
            "workspace_generation": WORKSPACE_GENERATION,
            "workspace_runtime_incarnation": WORKSPACE_INCARNATION,
            "workspace_ssh_host_key_fingerprint": "SHA256:exact-host",
            "pinned_runtime_generation_contract": 1,
            "session_runtime_generation": GENERATION,
            "session_runtime_attach_token": ATTACH_TOKEN,
        }

        async def release(thread_id: str, **proof: Any) -> bool:
            assert thread_id == start.thread_id
            start.events.append("reported")
            start.released.append(proof)
            return True

        client = SimpleNamespace(
            agent_id=str(uuid4()),
            get_thread_workspace=AsyncMock(return_value=answer),
            session_runtime_generation=GENERATION,
            session_runtime_attach_token=ATTACH_TOKEN,
            pinned_runtime_generation_contract=True,
            runtime_actor=None,
            adopt_session_runtime_identity=MagicMock(return_value=True),
            clear_session_runtime_identity=MagicMock(return_value=True),
            release_thread_agent=release,
            stop_heartbeat=MagicMock(),
            deregister=AsyncMock(
                side_effect=lambda: start.events.append("deregistered")
            ),
            close=AsyncMock(),
        )
        agent = SimpleNamespace(
            config=AgentConfig(agent_id="session", display_name="Session"),
            _llm=object(),
            _auxiliary_llm=object(),
            postgres_conn=SimpleNamespace(
                verify_pinned_runtime_effect_authority=self.proof,
                get_thread=AsyncMock(return_value=None),
            ),
            vector_conn=None,
        )

        def exit_process(code: int) -> None:
            start.events.append(f"exit {code}")
            start.exit_code = code
            raise _Exited(code)

        for target, name, value in (
            (pa, "_agent", agent),
            (pa, "_orchestrator_client", client),
            (pa, "_heartbeat_task", None),
            (pa, "_session", None),
            (pa, "_event_writer", None),
            (pa, "PersistentSession", Session),
            (pa, "_stateless_mode", lambda: False),
            (pa._session_identity, "_thread_id", self.thread_id),
            (pa._session_identity, "_session_generation", GENERATION),
            (pa._session_identity, "_attach_token", ATTACH_TOKEN),
            (pa._session_identity, "_runtime_contract", True),
            (pa._session_identity, "_status_contract", False),
            (pa._session_identity, "_process_generation", None),
            (pa._session_identity, "_attach_generation", 0),
            (pa._session_attach, "_cleanup_context", None),
            (pa._session_attach, "_release_receipt", None),
            (pa._session_attach, "_release_restore_thread_id", None),
            (pa._session_attach, "_startup_task", None),
            (pa._session_attach, "_cleanup_deadline", None),
            (pa._session_termination, "retirement_admission_identity", None),
            (pa._session_termination, "retirement_admission_token", None),
            (pa._session_termination, "retirement_admission_disposition", None),
            (pa._session_termination, "retirement_admission_permanent", None),
            (pa, "_runtime_authorization_admission_open", False),
            (session_attach, "apply_session_embedding_env", lambda _keys: None),
            (session_attach, "EXACT_SETTLEMENT_RETRY_DELAYS", (0.001,)),
            (
                session_workspace,
                "poll_workspace_ready",
                AsyncMock(return_value=answer),
            ),
            (persistent_session, "get_phase_system_prompt", lambda *_a, **_k: ""),
            (session_termination.os, "_exit", exit_process),
        ):
            monkeypatch.setattr(target, name, value)
        monkeypatch.setenv("POD_UID", POD_UID)
        self.session_class = Session

    def fails_in(self, step: str, error: Exception) -> None:
        self._monkeypatch.setattr(
            self.session_class, step, MagicMock(side_effect=error)
        )

    async def run(self, *, seconds: float = 2.0) -> None:
        """Until the process ends; a start that loops is a failed test."""

        task = pa._session_attach.start_dedicated_attach(
            self.thread_id,
            on_failure=pa._session_termination.handle_attach_failure,
        )
        done, _ = await asyncio.wait({task}, timeout=seconds)
        if not done:
            # Its clean-up begins again after a cancellation.
            while not task.done():
                task.cancel()
                await asyncio.sleep(0.01)
            pytest.fail(f"the failed start never ended: {self.events[-6:]}")
        with pytest.raises(_Exited):
            task.result()

    @property
    def children(self) -> Any:
        return self.sessions[0].tool_context.subagent_runtime


REPORT = {
    "session_runtime_generation": GENERATION,
    "session_runtime_attach_token": ATTACH_TOKEN,
    "agent_pod_uid": POD_UID,
    "local_runtime_quiesced": True,
    "local_quiescence_protocol": "workspace_process_zero_v1",
    "workspace_generation": WORKSPACE_GENERATION,
    "workspace_runtime_incarnation": WORKSPACE_INCARNATION,
}


STOPPED = ["processes stopped", "workspace left"]
REPORTED = ["reported", "deregistered"]
NO_MEMORY = persistent_session.MemoryUnavailableError("no such scorer")


@pytest.mark.asyncio
async def test_a_start_whose_memory_fails_stops_the_workspace_and_reports(monkeypatch):
    start = _Start(monkeypatch)
    start.fails_in("_setup_memory", NO_MEMORY)

    await start.run()

    # The report follows the proof, never the other way round.
    assert start.events == [*STOPPED, *REPORTED, "exit 0"]
    assert start.released == [REPORT]
    # The child runtime was there, never started, and admits nothing any more.
    assert start.children._accepting is False
    # Nothing was settled in the name of an authority the start did not have.
    start.proof.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["_bind_tools", "_setup_context_manager"])
async def test_every_other_late_failure_is_reported_too(monkeypatch, step):
    """A reported agent is unbound: it has to deregister, or the next start
    takes it for an idle one."""

    start = _Start(monkeypatch)
    start.fails_in(step, RuntimeError("this model takes no tools"))

    await start.run()

    assert start.events == [*STOPPED, *REPORTED, "exit 1"]
    assert start.released == [REPORT]
    start.proof.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error,code",
    [
        (NO_MEMORY, 0),
        (persistent_session.WorkspaceUnavailableError("gone"), 0),
        (RuntimeError("no tools"), 1),
    ],
    ids=["memory", "workspace", "other"],
)
async def test_a_first_attempt_that_fails_does_not_cost_the_report(
    monkeypatch, error, code
):
    start = _Start(monkeypatch, refuse=1)
    start.fails_in("_setup_memory", error)

    await start.run()

    assert start.events == [
        "processes not stopped",
        *STOPPED,
        *REPORTED,
        f"exit {code}",
    ]
    assert start.released == [REPORT]


@pytest.mark.asyncio
async def test_a_report_that_nobody_confirms_leaves_the_registration(monkeypatch):
    """The orchestrator finds the dead agent by it, and retires the runtime."""

    monkeypatch.setattr(session_attach, "DEDICATED_EXIT_RELEASE_TIMEOUT_SECONDS", 0.05)
    start = _Start(monkeypatch)
    start.fails_in("_bind_tools", RuntimeError("this model takes no tools"))
    refused = AsyncMock(return_value=False)
    pa._orchestrator_client.release_thread_agent = refused

    await start.run()

    assert refused.await_count > 1
    assert start.events == [*STOPPED, "exit 1"]


@pytest.mark.asyncio
async def test_an_error_after_the_report_does_not_keep_the_process(monkeypatch, caplog):
    start = _Start(monkeypatch)
    start.fails_in("_bind_tools", RuntimeError("this model takes no tools"))
    pa._orchestrator_client.deregister = AsyncMock(
        side_effect=OSError("https://user:secret@orchestrator")
    )

    await start.run()

    assert start.events == [*STOPPED, "reported", "exit 1"]
    assert "type=OSError" in caplog.text and "secret" not in caplog.text


def test_a_failed_start_has_five_minutes():
    assert session_attach.FAILED_START_CLEANUP_SECONDS == 300


@pytest.mark.asyncio
async def test_a_proof_that_stays_impossible_ends_the_process_without_a_report(
    monkeypatch,
):
    """An agent that tries for ever keeps the orchestrator from retiring it."""

    monkeypatch.setattr(session_attach, "FAILED_START_CLEANUP_SECONDS", 0.4)
    start = _Start(monkeypatch, refuse=10**9)
    start.fails_in("_setup_memory", NO_MEMORY)
    began = asyncio.get_running_loop().time()

    await start.run()

    # It used its time, and tried again and again in it.
    assert asyncio.get_running_loop().time() - began >= 0.4
    assert start.events.count("processes not stopped") > 5
    assert set(start.events) == {"processes not stopped", "exit 1"}
    assert start.released == []


def _hangs(after: int, *, swallows: bool = False):
    """A clean-up step that never returns, from its attempt ``after`` on."""

    attempts = 0

    async def step(_session: Any) -> None:
        nonlocal attempts
        attempts += 1
        if attempts < after:
            raise OSError("not yet")
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if not swallows:
                raise

    return step


@pytest.mark.asyncio
@pytest.mark.parametrize("after", [1, 3], ids=["first_attempt", "later_attempt"])
@pytest.mark.parametrize("swallows", [False, True], ids=["cut", "swallows_the_cut"])
async def test_a_clean_up_that_hangs_ends_the_process_without_a_report(
    monkeypatch, after, swallows
):
    """Also when the attempt goes on after the cut and stops the workspace."""

    monkeypatch.setattr(session_attach, "FAILED_START_CLEANUP_SECONDS", 0.2)
    start = _Start(monkeypatch)
    start.fails_in("_setup_memory", NO_MEMORY)
    monkeypatch.setattr(
        start.session_class,
        "quiesce_background_tasks",
        _hangs(after, swallows=swallows),
    )

    await start.run()

    await asyncio.sleep(0.05)
    assert start.events == ["exit 1", *(STOPPED if swallows else [])]
    assert start.released == []
    assert pa._session_attach.release_receipt is None


@pytest.mark.asyncio
async def test_a_shutdown_ends_a_hanging_attempt_before_the_next(monkeypatch):
    """Two attempts at once would undo each other's steps."""

    start = _Start(monkeypatch)
    start.fails_in("_setup_memory", NO_MEMORY)
    hangs, left = asyncio.Event(), asyncio.Event()

    async def step(_session: Any) -> None:
        if hangs.is_set():
            start.events.append("next" if left.is_set() else "at once")
            return
        hangs.set()
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0.05)
            left.set()

    monkeypatch.setattr(start.session_class, "quiesce_background_tasks", step)
    task = pa._session_attach.start_dedicated_attach(
        start.thread_id, on_failure=pa._session_termination.handle_attach_failure
    )
    await asyncio.wait_for(hangs.wait(), timeout=2)

    assert await pa._session_attach.stop_startup_attach(cleanup_timeout=2)

    assert task.cancelled()
    assert start.events == ["next", *STOPPED]


@pytest.mark.asyncio
@pytest.mark.parametrize("session", ["set_up", "not_set_up", None])
@pytest.mark.parametrize("owner", ["pool", "vm", "remote"])
async def test_only_a_dedicated_container_start_has_a_limit(
    monkeypatch, owner, session
):
    """A pool process serves other Sessions, and the clean-up of a VM waits for
    the owner's End: both keep trying."""

    monkeypatch.setattr(session_attach, "FAILED_START_CLEANUP_SECONDS", 0.01)
    start = _Start(monkeypatch)
    tier = "sandbox" if owner == "pool" else owner
    if session:
        failed = start.session_class(
            thread_id=start.thread_id,
            config=AgentConfig(agent_id="session", display_name="Session"),
            pinned_runtime_identity_required=True,
        )
        monkeypatch.setattr(pa, "_session", failed)
    if session == "set_up":
        failed.workspace_backend_tier = tier
    else:
        monkeypatch.setattr(
            pa._session_attach, "_cleanup_context", {"workspace_tier": tier}
        )
    monkeypatch.setattr(
        pa._session_termination,
        "retirement_authorized_now",
        AsyncMock(return_value=False),
    )
    attempt = AsyncMock(side_effect=OSError("no answer"))
    monkeypatch.setattr(pa._session_attach, "_quiesce_failed_attach", attempt)

    task = asyncio.create_task(
        pa._session_attach.cleanup_failed_attach_until_proven(start.thread_id)
    )
    if owner != "pool":
        monkeypatch.setattr(pa._session_attach, "_startup_task", task)
    done, _ = await asyncio.wait({task}, timeout=0.2)
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert not done
    assert attempt.await_count > 10
