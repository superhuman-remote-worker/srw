"""The quiesce of a job workspace: the program, the remote command, the wrapper.

DANGER: the program's ``uid`` mode stops every process of the current user,
which on a developer's machine is the whole desktop session. No test here
calls ``main`` with ``uid`` and no test runs the remote command: the command
is inspected as text (``bash -n`` parses it and executes nothing). The only
process-stopping run is ``tree:<pid>`` on a process tree the test started
itself with ``start_new_session=True``.
"""

from __future__ import annotations

import ast
from contextlib import closing, suppress
import inspect
import json
import logging
import os
from pathlib import Path
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

import pytest

try:
    import sqlite3
except ImportError:  # pragma: no cover - a Python built without it
    sqlite3 = None

from orchestrator.services import job_workspace_quiesce as quiesce
from orchestrator.services import job_workspace_quiesce_program as program
from orchestrator.services import managed_repository_process_retirement as retirement
from orchestrator.services.snapshot_service import _snapshot_tar_pipeline
from shared.runtime.core.credential_env import WORKSPACE_PYTHON
from shared.runtime.core.managed_repository import (
    managed_repository_agent_zero_command,
)

Proc = program.Proc
PROGRAM_FILE = Path(program.__file__)
AGENT = 1000

# A workspace as the entrypoint leaves it, seen from the SSH session that
# runs the program (pid 303).
SESSION = [
    Proc(1, 0, 0, ("/bin/sh", "/usr/local/bin/workspace-entrypoint.sh")),
    Proc(20, 1, 0, ("/usr/sbin/sshd", "-D", "-e")),
    Proc(300, 20, 0, ("sshd: agent-host [priv]",)),
    Proc(301, 300, AGENT, ("sshd: agent-host@notty",)),
    Proc(302, 301, AGENT, ("bash", "-c", "…")),
    Proc(303, 302, AGENT, ("/usr/bin/python3", "-I", "-", "uid")),
]
CODE_SERVER_ARGV = (
    "/usr/lib/code-server/lib/node",
    "/usr/lib/code-server",
    "--config",
    "/var/lib/code-server/.srw-auth.yaml",
    "--bind-addr",
    "0.0.0.0:38080",
    "--disable-proxy",
    "--user-data-dir",
    "/var/lib/code-server",
    "--extensions-dir",
    "/var/lib/code-server/extensions",
    "/home/agent-host/workspace",
)


def _targets(processes, *, tree_root=None):
    return program.select_targets(
        processes, self_pid=303, uid=AGENT, tree_root=tree_root
    )


# --- which processes the program stops --------------------------------------


def test_select_targets_in_uid_mode():
    processes = [
        *SESSION,
        Proc(40, 1, 0, ("su", "-s", "/bin/sh", "agent-host", "-c", "…")),
        Proc(41, 40, AGENT, CODE_SERVER_ARGV),
        Proc(42, 41, AGENT, ("node", "bootstrap-fork", "--type=fileWatcher")),
        Proc(50, 1, AGENT, ("chromium", "--headless=new")),
        Proc(60, 1, AGENT + 1, ("sleep", "1000")),
    ]

    assert _targets(processes) == [50]


def test_the_code_server_wrapper_is_a_target_and_code_server_is_not():
    # ``su … -c "…"`` hands its whole command line to ``sh -c`` as ONE argv
    # element, so the wrapper does not match the argv rule; the code-server
    # it starts does, and so do its own processes (its inner server and the
    # file watcher).
    wrapper_line = " ".join(CODE_SERVER_ARGV)
    processes = [
        *SESSION,
        Proc(40, 1, 0, ("su", "-s", "/bin/sh", "agent-host", "-c", wrapper_line)),
        Proc(41, 40, AGENT, ("/bin/sh", "-c", wrapper_line)),
        Proc(42, 41, AGENT, CODE_SERVER_ARGV),
        Proc(43, 42, AGENT, INNER_SERVER_ARGV),
        Proc(44, 43, AGENT, FILE_WATCHER_ARGV),
    ]

    assert _targets(processes) == [41]


def test_another_code_server_is_a_target():
    processes = [
        *SESSION,
        Proc(70, 1, AGENT, ("code-server", "--user-data-dir", "/home/agent-host/x")),
    ]

    assert _targets(processes) == [70]


def test_tree_mode_is_limited_to_the_tree():
    processes = [
        *SESSION,
        Proc(500, 1, AGENT, ("bash", "-c", "writer & wait")),
        Proc(501, 500, AGENT, ("python3", "writer.py")),
        Proc(502, 501, AGENT, ("sqlite3", "db")),
        Proc(600, 1, AGENT, ("vim", "notes.md")),
    ]

    assert _targets(processes, tree_root=500) == [500, 501, 502]
    assert _targets(processes, tree_root=501) == [501, 502]


def test_tree_mode_never_reaches_the_protected_set():
    processes = [
        *SESSION,
        Proc(500, 1, AGENT, ("bash",)),
        Proc(501, 500, AGENT, CODE_SERVER_ARGV),
        Proc(502, 501, AGENT, ("node", "extension-host")),
        Proc(503, 500, AGENT, ("python3", "writer.py")),
    ]

    assert _targets(processes, tree_root=500) == [500, 503]
    # A tree rooted above the session would hold the session itself.
    assert 303 not in _targets(processes, tree_root=1)
    assert 302 not in _targets(processes, tree_root=1)


def test_a_zombie_is_not_a_target():
    processes = [
        *SESSION,
        Proc(50, 1, AGENT, ("chromium",), "Z"),
        Proc(51, 1, AGENT, ("vim", "notes.md")),
        Proc(500, 1, AGENT, ("bash",)),
        Proc(501, 500, AGENT, ("sleep", "30"), "Z"),
        Proc(502, 500, AGENT, ("sleep", "30"), "X"),
        Proc(503, 500, AGENT, ("sleep", "30")),
    ]

    assert _targets(processes) == [51, 500, 503]
    assert _targets(processes, tree_root=500) == [500, 503]


def test_a_zombie_leader_with_running_threads_is_alive(monkeypatch):
    # The thread-group leader called pthread_exit; its other threads run on.
    status = {
        "Uid": "1000\t1000\t1000\t1000",
        "PPid": "1",
        "State": "Z (zombie)",
        "Threads": "3",
    }
    monkeypatch.setattr(program, "_status_fields", lambda _pid: dict(status))

    leader = program._read_proc(FAKE)
    assert (leader.state, leader.threads) == ("Z", 3)
    assert program._is_live(leader)
    status["Threads"] = "1"
    assert not program._is_live(program._read_proc(FAKE))
    assert _targets([*SESSION, Proc(70, 1, AGENT, ("java",), "Z", 3)]) == [70]


# --- IDE terminals and extension hosts (rulings P12, P13) --------------------

_BOOTSTRAP_FORK = (
    "/usr/lib/code-server/lib/node",
    "/usr/lib/code-server/lib/vscode/out/bootstrap-fork",
)
PTY_HOST_ARGV = (
    *_BOOTSTRAP_FORK,
    "--type=ptyHost",
    "--logsPath",
    "/var/lib/code-server/logs/20261202T000000",
)
EXTENSION_HOST_ARGV = (*_BOOTSTRAP_FORK, "--type=extensionHost", "--transformURIs")
FILE_WATCHER_ARGV = (*_BOOTSTRAP_FORK, "--type=fileWatcher")
INNER_SERVER_ARGV = (
    "/usr/lib/code-server/lib/node",
    "/usr/lib/code-server/out/node/entry",
)


def test_what_an_ide_terminal_started_is_a_target():
    processes = [
        *SESSION,
        Proc(40, 1, 0, ("su", "-s", "/bin/sh", "agent-host", "-c", "…")),
        Proc(41, 40, AGENT, CODE_SERVER_ARGV),
        Proc(42, 41, AGENT, PTY_HOST_ARGV),
        Proc(43, 42, AGENT, ("/bin/bash", "--login")),
        Proc(44, 43, AGENT, ("npm", "run", "build")),
        Proc(45, 44, AGENT, ("node", "build.js")),
    ]

    # The terminal's shell and what it started; never code-server or the pty
    # host itself.
    assert _targets(processes) == [43, 44, 45]


def test_the_extension_host_and_what_it_started_are_targets():
    processes = [
        *SESSION,
        Proc(40, 1, 0, ("su", "-s", "/bin/sh", "agent-host", "-c", "…")),
        Proc(41, 40, AGENT, CODE_SERVER_ARGV),
        Proc(42, 41, AGENT, INNER_SERVER_ARGV),
        Proc(43, 42, AGENT, PTY_HOST_ARGV),
        Proc(44, 43, AGENT, ("/bin/bash", "--login")),
        Proc(45, 44, AGENT, ("npm", "run", "build")),
        Proc(46, 42, AGENT, EXTENSION_HOST_ARGV),
        Proc(47, 46, AGENT, ("rust-analyzer",)),
        Proc(48, 47, AGENT, ("cargo", "check")),
        Proc(49, 42, AGENT, FILE_WATCHER_ARGV),
    ]

    # bash, npm, the extension host, its language server and cargo; never
    # code-server, its inner server, the pty host or the file watcher.
    assert _targets(processes) == [44, 45, 46, 47, 48]


def test_an_extension_host_outside_code_server_is_an_ordinary_target():
    processes = [
        *SESSION,
        Proc(90, 1, AGENT, EXTENSION_HOST_ARGV),
        Proc(91, 90, AGENT, ("pyright",)),
    ]

    assert _targets(processes) == [90, 91]


def test_the_programs_own_chain_through_an_extension_host_stays_protected():
    processes = [
        Proc(1, 0, 0, ("/bin/sh", "/usr/local/bin/workspace-entrypoint.sh")),
        Proc(40, 1, 0, ("su", "-s", "/bin/sh", "agent-host", "-c", "…")),
        Proc(41, 40, AGENT, CODE_SERVER_ARGV),
        Proc(42, 41, AGENT, INNER_SERVER_ARGV),
        Proc(46, 42, AGENT, EXTENSION_HOST_ARGV),
        Proc(47, 46, AGENT, ("rust-analyzer",)),
        Proc(48, 47, AGENT, ("cargo", "check")),
        Proc(50, 46, AGENT, ("/bin/bash", "-c", "…")),
        Proc(51, 50, AGENT, ("/usr/bin/python3", "-I", "-", "uid")),
        Proc(52, 50, AGENT, ("tail", "-f", "build.log")),
    ]

    assert program.select_targets(
        processes, self_pid=51, uid=AGENT, tree_root=None
    ) == [47, 48, 52]


def test_a_pty_host_outside_code_server_changes_nothing():
    processes = [
        *SESSION,
        Proc(80, 1, AGENT, PTY_HOST_ARGV),
        Proc(81, 80, AGENT, ("bash",)),
        Proc(82, 81, AGENT, ("make",)),
    ]

    assert _targets(processes) == [80, 81, 82]


def test_the_programs_own_chain_through_an_ide_terminal_stays_protected():
    processes = [
        Proc(1, 0, 0, ("/bin/sh", "/usr/local/bin/workspace-entrypoint.sh")),
        Proc(40, 1, 0, ("su", "-s", "/bin/sh", "agent-host", "-c", "…")),
        Proc(41, 40, AGENT, CODE_SERVER_ARGV),
        Proc(42, 41, AGENT, PTY_HOST_ARGV),
        Proc(43, 42, AGENT, ("/bin/bash", "--login")),
        Proc(44, 43, AGENT, ("/usr/bin/python3", "-I", "-", "uid")),
        Proc(45, 43, AGENT, ("tail", "-f", "build.log")),
        Proc(46, 42, AGENT, ("/bin/bash", "--login")),
        Proc(47, 46, AGENT, ("pytest",)),
    ]

    assert program.select_targets(
        processes, self_pid=44, uid=AGENT, tree_root=None
    ) == [45, 46, 47]


# --- the interlock for ``uid`` mode -----------------------------------------


def test_uid_mode_needs_a_workspace_home(tmp_path):
    assert program.uid_mode_allowed(str(tmp_path)) is True
    assert program.uid_mode_allowed(str(tmp_path / "missing")) is False
    a_file = tmp_path / "file"
    a_file.write_text("x")
    assert program.uid_mode_allowed(str(a_file)) is False
    a_link = tmp_path / "link"
    a_link.symlink_to(tmp_path)
    assert program.uid_mode_allowed(str(a_link)) is False
    # The default is the workspace's own home.
    default = inspect.signature(program.uid_mode_allowed).parameters["home"]
    assert default.default == "/home/agent-host" == program.WORKSPACE_HOME


@pytest.mark.skipif(os.getuid() == 0, reason="root owns /")
def test_uid_mode_refuses_a_home_another_user_owns():
    assert program.uid_mode_allowed("/") is False


def _main_ast():
    tree = ast.parse(PROGRAM_FILE.read_text(encoding="utf-8"))
    return next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "main"
    )


def _called_name(node):
    if isinstance(node.func, ast.Name):
        return node.func.id
    if isinstance(node.func, ast.Attribute):
        return node.func.attr
    return None


def test_the_uid_branch_checks_the_interlock_before_it_reads_any_process():
    # ``main`` is never called with ``uid``: its source is read instead.
    main = _main_ast()
    interlock = [
        node
        for node in ast.walk(main)
        if isinstance(node, ast.If)
        and isinstance(node.test, ast.UnaryOp)
        and isinstance(node.test.op, ast.Not)
        and isinstance(node.test.operand, ast.Call)
        and _called_name(node.test.operand) == "uid_mode_allowed"
    ]
    assert len(interlock) == 1
    refusal = interlock[0].body[-1]
    assert isinstance(refusal, ast.Return)
    # The branch that holds the interlock is the ``uid`` branch.
    uid_branch = next(
        node
        for node in ast.walk(main)
        if isinstance(node, ast.If)
        and isinstance(node.test, ast.Compare)
        and any(
            isinstance(value, ast.Constant) and value.value == "uid"
            for value in node.test.comparators
        )
    )
    assert interlock[0] in uid_branch.body
    # Nothing that lists or signals processes comes before it.
    acting = [
        node.lineno
        for node in ast.walk(main)
        if isinstance(node, ast.Call)
        and _called_name(node)
        in {"read_processes", "select_targets", "stop_processes", "kill", "listdir"}
    ]
    assert acting
    assert interlock[0].lineno < min(acting)


def _program_ast():
    return ast.parse(PROGRAM_FILE.read_text(encoding="utf-8"))


def test_the_stop_checks_both_guards_before_its_first_scan():
    stop = next(
        node
        for node in _program_ast().body
        if isinstance(node, ast.FunctionDef) and node.name == "stop_processes"
    )
    guard = stop.body[1]  # after the docstring
    assert isinstance(guard, ast.If)
    text = ast.unparse(guard)
    assert "uid_mode_allowed()" in text and "_tree_root_allowed(tree_root)" in text
    raises = [node for node in ast.walk(guard) if isinstance(node, ast.Raise)]
    assert len(raises) == 2
    assert all(_called_name(node.exc) == "RuntimeError" for node in raises)
    scanning = [
        node.lineno
        for node in ast.walk(stop)
        if isinstance(node, ast.Call)
        and _called_name(node) in {"read_processes", "scan", "settled_scan"}
    ]
    assert guard.end_lineno < min(scanning)


def test_only_the_guarded_path_reaches_a_signal():
    callers = {}
    for node in _program_ast().body:
        scope = node.name if isinstance(node, ast.FunctionDef) else "<module>"
        for call in ast.walk(node):
            if isinstance(call, ast.Call):
                callers.setdefault(_called_name(call), set()).add(scope)

    # os.kill is the only signal, behind this one chain, which starts at
    # main or at stop_processes, the two places with both guards.
    assert callers["kill"] == {"_send"}
    assert callers["_send"] == {"_signal_until_none"}
    assert callers["_signal_until_none"] == {"stop_processes"}
    assert callers["stop_processes"] == {"main"}
    assert callers["main"] == {"<module>"}
    for other in ("killpg", "pidfd_send_signal", "raise_signal", "pthread_kill"):
        assert other not in callers
    for spawn in ("system", "Popen", "run", "execv", "execvp", "fork", "spawnv"):
        assert spawn not in callers


def _fail_if_called(*_args, **_kwargs):  # pragma: no cover - must not run
    raise AssertionError("read or signalled before a guard")


def test_the_stop_refuses_uid_mode_without_a_workspace_home(monkeypatch):
    monkeypatch.setattr(program, "uid_mode_allowed", lambda: False)
    monkeypatch.setattr(program, "read_processes", _fail_if_called)
    monkeypatch.setattr(os, "kill", _fail_if_called)

    with pytest.raises(RuntimeError):
        # Another user's uid, should every patch above have failed.
        program.stop_processes(
            self_pid=os.getpid(), uid=os.getuid() + 1, tree_root=None
        )


@pytest.mark.parametrize("root", ["self", "parent", 1, 0, -1, True])
def test_the_stop_refuses_an_unsafe_tree_root(monkeypatch, root):
    monkeypatch.setattr(program, "read_processes", _fail_if_called)
    monkeypatch.setattr(os, "kill", _fail_if_called)
    root = {"self": os.getpid(), "parent": os.getppid()}.get(root, root)

    with pytest.raises(RuntimeError):
        program.stop_processes(
            self_pid=os.getpid(), uid=os.getuid() + 1, tree_root=root
        )


# --- the remote command, inspected as text ----------------------------------


def _heredoc(command):
    opener = f"{WORKSPACE_PYTHON} - uid <<'{quiesce.PROGRAM_DELIMITER}'\n"
    head, found, rest = command.partition(opener)
    assert found, command[:400]
    body, found, tail = rest.partition(f"\n{quiesce.PROGRAM_DELIMITER}\n")
    assert found
    return head, body + "\n", tail


def test_quiesce_command_runs_in_uid_mode_and_orders_its_steps():
    command = quiesce.quiesce_command()
    head, body, tail = _heredoc(command)

    strip = (
        f"{WORKSPACE_PYTHON} -c {shlex.quote(retirement.STRIP_CHECKOUT_TOKENS_PROGRAM)}"
        " /home/agent-host/workspace/repos >/dev/null"
    )
    agents = retirement.whole_workspace_agent_retirement_command("/home/agent-host")
    assert agents.endswith(
        managed_repository_agent_zero_command(home_path="/home/agent-host")
    )
    assert " all " in agents and " zero " in agents
    assert head.index(strip) < head.index(agents)
    # The program runs after both credential steps, in ``uid`` mode only:
    # outside the program's own text the command never names ``tree:``.
    assert "tree:" not in head and "tree:" not in tail
    # The here-document carries the program file exactly as it is on disk,
    # and its last statement starts ``main`` with the command's arguments.
    assert body == PROGRAM_FILE.read_text(encoding="utf-8")
    assert body.rstrip().endswith("raise SystemExit(main(sys.argv))")


def test_a_failed_credential_step_exits_4_before_the_program_runs():
    head, _body, _tail = _heredoc(quiesce.quiesce_command())

    strip = shlex.quote(retirement.STRIP_CHECKOUT_TOKENS_PROGRAM)
    agents = retirement.whole_workspace_agent_retirement_command("/home/agent-host")
    assert agents.startswith("set -eu; ")
    # The retirement is a set -eu script: it runs as a statement of its own
    # in a subshell, never in a tested position (``( … ) || x`` makes the
    # shell ignore its set -e), and its status is read on the next line.
    assert head == (
        f"{WORKSPACE_PYTHON} -c {strip} /home/agent-host/workspace/repos"
        " >/dev/null || exit 4\n"
        f"( {agents} )\n"
        '[ "$?" -eq 0 ] || exit 4\n'
    )


def test_success_is_proven_by_a_status_only_the_program_can_produce():
    _head, _body, tail = _heredoc(quiesce.quiesce_command())

    # The last lines, after the here-document's closing delimiter: the
    # program's 0 becomes 86; its 2 and 3, and anything else, pass through.
    assert quiesce.PROVEN_STOPPED_STATUS == 86
    assert tail == (
        "_srw_quiesce=$?\n"
        'if [ "$_srw_quiesce" -eq 0 ]; then exit 86; fi\n'
        'exit "$_srw_quiesce"\n'
    )
    assert (program.EXIT_STOPPED, program.EXIT_REFUSED, program.EXIT_SURVIVORS) == (
        0,
        2,
        3,
    )


def test_the_quiesce_command_is_valid_shell():
    command = quiesce.quiesce_command()

    # ``-n``: bash parses the command and executes nothing.
    parsed = subprocess.run(
        ["bash", "-n"], input=command, text=True, capture_output=True, check=False
    )
    assert parsed.returncode == 0, parsed.stderr
    assert "; ;" not in command
    # One argv element for the remote shell: far below Linux's 128 KiB cap.
    assert len(command.encode()) < 96 * 1024


def test_the_here_document_delimiter_never_occurs_in_the_program():
    text = PROGRAM_FILE.read_text(encoding="utf-8")

    assert quiesce.PROGRAM_DELIMITER not in text
    assert quiesce.PROGRAM_DELIMITER not in retirement.STRIP_CHECKOUT_TOKENS_PROGRAM


def test_the_program_is_self_contained_and_runs_on_python_3_9():
    text = PROGRAM_FILE.read_text(encoding="utf-8")
    tree = ast.parse(text, feature_version=(3, 9))

    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0
            imported.add((node.module or "").split(".")[0])
    assert imported <= set(sys.stdlib_module_names) | {"__future__"}
    # ``dataclass(slots=True)`` needs Python 3.10.
    assert "slots=True" not in text


def test_the_program_constants():
    assert program.CODE_SERVER_DATA_DIR == "/var/lib/code-server"
    assert program.WORKSPACE_HOME == retirement.WORKSPACE_HOME
    assert (program.TERM_WAIT_SECONDS, program.KILL_WAIT_SECONDS) == (10.0, 5.0)
    assert program.POLL_SECONDS == 0.2
    assert program.PTY_HOST_ARG == "--type=ptyHost"
    assert program.EXTENSION_HOST_ARG == "--type=extensionHost"


# --- the wrapper -------------------------------------------------------------


@pytest.mark.asyncio
async def test_result_mapping(monkeypatch):
    statuses = iter([86, 0, 3, None, 2, 4, 1])
    calls = []

    async def run(**kwargs):
        calls.append(kwargs)
        return next(statuses)

    monkeypatch.setattr(retirement, "run_pinned_workspace_command", run)

    results = [
        await quiesce.quiesce_job_workspace(
            host="192.0.2.1",
            port=30022,
            host_key_fingerprint="SHA256:" + "a" * 43,
            timeout_seconds=45.0,
        )
        for _ in range(7)
    ]

    assert results == [
        quiesce.QuiesceResult(True, "ok", 0),
        # The command ended without the program's answer.
        quiesce.QuiesceResult(False, "unproven", 0),
        quiesce.QuiesceResult(False, "survivors", 1),
        quiesce.QuiesceResult(False, "ssh_failed", 0),
        quiesce.QuiesceResult(False, "refused", 0),
        quiesce.QuiesceResult(False, "credentials", 0),
        quiesce.QuiesceResult(False, "credentials", 0),
    ]
    assert calls[0] == {
        "host": "192.0.2.1",
        "port": 30022,
        "host_key_fingerprint": "SHA256:" + "a" * 43,
        "command": quiesce.quiesce_command(),
        "operation": "job workspace quiesce",
        "timeout_seconds": 45.0,
        "success_statuses": frozenset({86}),
    }


@pytest.mark.asyncio
async def test_the_quiesce_reaches_a_pinned_endpoint_and_reads_its_status(
    monkeypatch, tmp_path
):
    # A real SSH server that records the command and answers 3; it never
    # runs anything.
    asyncssh = pytest.importorskip("asyncssh")
    server_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key = tmp_path / "client-key"
    client_key.write_bytes(
        asyncssh.generate_private_key("ssh-ed25519").export_private_key()
    )
    monkeypatch.setattr(retirement, "resolve_ssh_key_path", lambda: str(client_key))
    commands = []

    class Server(asyncssh.SSHServer):
        def begin_auth(self, _username):
            return False

    def answer(process):
        commands.append(process.command)
        process.exit(3)

    server = await asyncssh.create_server(
        Server, "127.0.0.1", 0, server_host_keys=[server_key], process_factory=answer
    )
    try:
        result = await quiesce.quiesce_job_workspace(
            host="127.0.0.1",
            port=server.get_port(),
            host_key_fingerprint=server_key.get_fingerprint("sha256"),
        )
    finally:
        server.close()
        await server.wait_closed()

    assert result == quiesce.QuiesceResult(False, "survivors", 1)
    assert commands == [quiesce.quiesce_command()]


@pytest.mark.asyncio
@pytest.mark.parametrize("fingerprint", ["", "MD5:aa", "sha256:" + "a" * 43, None])
async def test_run_pinned_workspace_command_refuses_without_a_fingerprint(
    monkeypatch, fingerprint
):
    class AsyncSSH:
        @staticmethod
        async def connect(*_args, **_kwargs):  # pragma: no cover - must not run
            raise AssertionError("connected without a pinned host key")

    monkeypatch.setattr(retirement, "asyncssh", AsyncSSH())
    monkeypatch.setattr(retirement, "resolve_ssh_key_path", lambda: "/test/key")

    assert (
        await retirement.run_pinned_workspace_command(
            host="192.0.2.1",
            port=30022,
            host_key_fingerprint=fingerprint,
            command="true",
            operation="test",
        )
        is None
    )


class _Connection:
    def __init__(self, exit_status):
        self.exit_status = exit_status
        self.runs = []

    async def run(self, command, **kwargs):
        self.runs.append((command, kwargs))
        return type("Completed", (), {"exit_status": self.exit_status})()

    def close(self):
        return None

    async def wait_closed(self):
        return None


@pytest.mark.asyncio
@pytest.mark.parametrize("exit_status", [0, 3, 4])
async def test_run_pinned_workspace_command_returns_the_remote_status(
    monkeypatch, exit_status
):
    connection = _Connection(exit_status)

    class AsyncSSH:
        @staticmethod
        async def connect(*_args, **_kwargs):
            return connection

    monkeypatch.setattr(retirement, "asyncssh", AsyncSSH())
    monkeypatch.setattr(retirement, "resolve_ssh_key_path", lambda: "/test/key")

    status = await retirement.run_pinned_workspace_command(
        host="192.0.2.1",
        port=30022,
        host_key_fingerprint="SHA256:" + "a" * 43,
        command="exit 3",
        operation="test",
        timeout_seconds=45.0,
    )

    assert status == exit_status
    assert connection.runs == [("exit 3", {"check": False, "timeout": 45.0})]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("exit_status", "extra_kwargs", "warnings"),
    [
        (0, {}, []),
        (3, {}, ["test failed with rc=3"]),
        (86, {"success_statuses": frozenset({86})}, []),
        (0, {"success_statuses": frozenset({86})}, ["test failed with rc=0"]),
    ],
    ids=["0_by_default", "3_by_default", "86_as_success", "0_outside_success"],
)
async def test_run_pinned_workspace_command_warns_only_outside_its_success_statuses(
    monkeypatch, caplog, exit_status, extra_kwargs, warnings
):
    connection = _Connection(exit_status)

    class AsyncSSH:
        @staticmethod
        async def connect(*_args, **_kwargs):
            return connection

    monkeypatch.setattr(retirement, "asyncssh", AsyncSSH())
    monkeypatch.setattr(retirement, "resolve_ssh_key_path", lambda: "/test/key")
    caplog.set_level(logging.WARNING, logger=retirement.__name__)

    status = await retirement.run_pinned_workspace_command(
        host="192.0.2.1",
        port=30022,
        host_key_fingerprint="SHA256:" + "a" * 43,
        command="exit 3",
        operation="test",
        timeout_seconds=45.0,
        **extra_kwargs,
    )

    assert status == exit_status
    assert [
        r.getMessage()
        for r in caplog.records
        if r.name == retirement.__name__ and r.levelno == logging.WARNING
    ] == warnings


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout_seconds", [0, -1.0, float("nan"), float("inf"), True])
async def test_run_pinned_workspace_command_refuses_a_bad_timeout(
    monkeypatch, timeout_seconds
):
    class AsyncSSH:
        @staticmethod
        async def connect(*_args, **_kwargs):  # pragma: no cover - must not run
            raise AssertionError("connected with a bad timeout")

    monkeypatch.setattr(retirement, "asyncssh", AsyncSSH())
    monkeypatch.setattr(retirement, "resolve_ssh_key_path", lambda: "/test/key")

    assert (
        await retirement.run_pinned_workspace_command(
            host="192.0.2.1",
            port=30022,
            host_key_fingerprint="SHA256:" + "a" * 43,
            command="true",
            operation="test",
            timeout_seconds=timeout_seconds,
        )
        is None
    )


# --- ``tree:<pid>`` mode on processes this test owns ------------------------


def _never_signal(monkeypatch):
    def refuse(pid, sig):  # pragma: no cover - must not run
        raise AssertionError(f"signalled {pid} with {sig}")

    monkeypatch.setattr(os, "kill", refuse)


@pytest.mark.parametrize(
    "mode",
    [
        "tree:1",
        "tree:0",
        "tree:-5",
        "tree:abc",
        "tree:",
        "tree:+7",
        "tree: 7",
        "tree:٣",
        # This process and its parent, read when the test runs: a pid in the
        # test id gives every xdist worker a different list of tests, and
        # pytest-xdist then aborts the whole run.
        pytest.param(os.getpid, id="tree:own-pid"),
        pytest.param(os.getppid, id="tree:parent-pid"),
    ],
)
def test_tree_mode_refuses_an_unsafe_root(monkeypatch, mode):
    _never_signal(monkeypatch)
    if callable(mode):
        mode = f"tree:{mode()}"

    assert program.main(["prog", mode]) == 2


def test_tree_mode_refuses_every_ancestor(monkeypatch):
    _never_signal(monkeypatch)
    by_pid = {proc.pid: proc for proc in program.read_processes()}
    ancestors = []
    pid = os.getppid()
    while pid > 1 and pid in by_pid:
        ancestors.append(pid)
        pid = by_pid[pid].ppid
    assert ancestors

    for pid in ancestors:
        assert program.main(["prog", f"tree:{pid}"]) == 2


@pytest.mark.parametrize("argv", [["prog"], ["prog", "tree:5", "x"], ["prog", "all"]])
def test_a_wrong_argument_is_refused(monkeypatch, argv):
    _never_signal(monkeypatch)

    assert program.main(argv) == 2


# --- the stop rescans: scripted process tables, os.kill recorded -------------

#: Above any pid_max (at most 2**22): never a real process.
FAKE = 9_000_000
TERM, KILL = signal.SIGTERM, signal.SIGKILL


@pytest.fixture
def scans(monkeypatch):
    """Scripted scans for the stop, and os.kill replaced by a recorder.

    Each scan takes the next table; the last one repeats.
    """
    state = SimpleNamespace(tables=[], sent=[], reads=0)

    def read():
        state.reads += 1
        tables = state.tables
        return list(tables.pop(0) if len(tables) > 1 else tables[0])

    def record(pid, sig):
        assert pid >= FAKE, f"would have signalled a real process: {pid}"
        state.sent.append((pid, sig))

    monkeypatch.setattr(program, "read_processes", read)
    monkeypatch.setattr(os, "kill", record)
    monkeypatch.setattr(program, "POLL_SECONDS", 0)
    return state


def _stop(tree_root=FAKE):
    return program.stop_processes(self_pid=303, uid=AGENT, tree_root=tree_root)


def test_a_target_that_appears_in_a_later_scan_gets_sigterm(scans):
    tables, sent = scans.tables, scans.sent
    root, writer, late = FAKE, FAKE + 1, FAKE + 2
    tables += [
        [Proc(root, 1, AGENT, ("bash",)), Proc(writer, root, AGENT, ("w",))],
        [
            Proc(root, 1, AGENT, ("bash",)),
            Proc(writer, root, AGENT, ("w",)),
            Proc(late, writer, AGENT, ("sleep",)),
        ],
        [],
    ]

    assert _stop() == (3, [])
    assert sent == [(root, TERM), (writer, TERM), (late, TERM)]


def test_a_target_that_appears_only_in_the_kill_phase_gets_sigkill(scans, monkeypatch):
    tables, sent = scans.tables, scans.sent
    monkeypatch.setattr(program, "TERM_WAIT_SECONDS", 0)
    root, late = FAKE, FAKE + 1
    tables += [
        [Proc(root, 1, AGENT, ("bash",))],
        [Proc(root, 1, AGENT, ("bash",))],
        [Proc(root, 1, AGENT, ("bash",)), Proc(late, root, AGENT, ("sleep",))],
        [],
    ]

    assert _stop() == (2, [])
    assert sent == [(root, TERM), (root, KILL), (late, KILL)]


def test_a_process_left_in_the_last_scan_is_a_survivor(scans, monkeypatch, capsys):
    tables, sent = scans.tables, scans.sent
    monkeypatch.setattr(program, "TERM_WAIT_SECONDS", 0)
    monkeypatch.setattr(program, "KILL_WAIT_SECONDS", 0)
    tables += [[Proc(FAKE, 1, AGENT, ("bash",))]]

    assert program.main(["prog", f"tree:{FAKE}"]) == 3
    assert sent == [(FAKE, TERM), (FAKE, KILL)]
    assert json.loads(capsys.readouterr().out) == {"targets": 1, "survivors": 1}


def test_a_target_that_turns_zombie_is_gone(scans):
    tables, sent = scans.tables, scans.sent
    tables += [
        [Proc(FAKE, 1, AGENT, ("bash",))],
        [Proc(FAKE, 1, AGENT, ("bash",), "Z")],
    ]

    assert _stop() == (1, [])
    assert sent == [(FAKE, TERM)]


def test_a_target_that_left_the_tree_is_still_stopped_and_counted(scans, monkeypatch):
    tables, sent = scans.tables, scans.sent
    monkeypatch.setattr(program, "TERM_WAIT_SECONDS", 0)
    monkeypatch.setattr(program, "KILL_WAIT_SECONDS", 0)
    root, writer, child = FAKE, FAKE + 1, FAKE + 2
    tables += [
        [Proc(root, 1, AGENT, ("bash",)), Proc(writer, root, AGENT, ("w",))],
        # The root died: the writer was re-parented out of the tree and
        # started a child.
        [Proc(writer, 1, AGENT, ("w",)), Proc(child, writer, AGENT, ("sleep",))],
        [Proc(writer, 1, AGENT, ("w",))],
    ]

    assert _stop() == (3, [writer])
    assert sent == [(root, TERM), (writer, TERM), (writer, KILL), (child, KILL)]


def test_a_target_that_cannot_be_read_counts_as_alive(scans, monkeypatch):
    tables, sent = scans.tables, scans.sent
    monkeypatch.setattr(program, "TERM_WAIT_SECONDS", 0)
    monkeypatch.setattr(program, "KILL_WAIT_SECONDS", 0)
    tables += [
        [Proc(FAKE, 1, AGENT, ("bash",))],
        [Proc(FAKE, 0, -1, (), program.UNREADABLE)],
    ]

    assert _stop() == (1, [FAKE])
    assert sent == [(FAKE, TERM), (FAKE, KILL)]


def test_an_empty_scan_counts_only_when_the_next_one_is_empty_too(scans):
    root, late = FAKE, FAKE + 1
    scans.tables += [
        [Proc(root, 1, AGENT, ("bash",))],
        # One scan is not atomic: this one saw nothing.
        [],
        [Proc(late, root, AGENT, ("sleep",))],
        [],
    ]

    assert _stop() == (2, [])
    assert scans.sent == [(root, TERM), (late, TERM)]
    # It ended on two empty scans in a row, the fourth and the fifth.
    assert scans.reads == 5


def test_an_empty_first_scan_is_checked_again(scans):
    scans.tables += [[], [Proc(FAKE, 1, AGENT, ("bash",))], []]

    assert _stop() == (1, [])
    assert scans.sent == [(FAKE, TERM)]


def test_an_empty_scan_in_the_kill_phase_is_checked_again(scans, monkeypatch):
    monkeypatch.setattr(program, "TERM_WAIT_SECONDS", 0)
    root, late = FAKE, FAKE + 1
    scans.tables += [
        [Proc(root, 1, AGENT, ("bash",))],
        [Proc(root, 1, AGENT, ("bash",))],
        [],
        [Proc(late, root, AGENT, ("sleep",))],
        [],
    ]

    assert _stop() == (2, [])
    assert scans.sent == [(root, TERM), (root, KILL), (late, KILL)]


def test_two_empty_scans_in_a_row_end_the_stop(scans):
    scans.tables += [[]]

    assert _stop() == (0, [])
    assert scans.sent == []
    assert scans.reads == 2


def test_a_status_that_cannot_be_read_is_unreadable_and_a_vanished_one_is_gone(
    monkeypatch,
):
    def unreadable(_pid):
        raise PermissionError

    def vanished(_pid):
        raise FileNotFoundError

    monkeypatch.setattr(program, "_status_fields", unreadable)
    assert program._read_proc(FAKE) == Proc(FAKE, 0, -1, (), program.UNREADABLE)
    monkeypatch.setattr(program, "_status_fields", vanished)
    assert program._read_proc(FAKE) is None


def test_the_stop_never_signals_pid_1_or_itself(scans):
    tables, sent = scans.tables, scans.sent
    tables += [
        [
            Proc(FAKE, 1, AGENT, ("bash",)),
            Proc(1, FAKE, AGENT, ("init",)),
            Proc(os.getpid(), FAKE, AGENT, ("python3",)),
            Proc(FAKE + 1, FAKE, AGENT, ("sleep",)),
        ],
        [],
    ]

    assert _stop() == (2, [])
    assert sent == [(FAKE, TERM), (FAKE + 1, TERM)]


# It ends by itself after 60 s, or as soon as its parent is gone, so a
# hard-killed test cannot leave it writing into the home directory.
_WRITER = r"""
import os, sqlite3, sys, time
parent, end = os.getppid(), time.monotonic() + 60
db = sqlite3.connect(sys.argv[1], isolation_level=None)
db.execute("PRAGMA journal_mode=WAL")
db.execute("CREATE TABLE IF NOT EXISTS rows (id INTEGER PRIMARY KEY, payload TEXT)")
while time.monotonic() < end and os.getppid() == parent:
    db.execute("INSERT INTO rows (payload) VALUES (?)", ("x" * 256,))
    time.sleep(0.002)
"""


def _running(pid):
    """True while the process exists and is not a zombie."""
    try:
        with open(f"/proc/{pid}/status", encoding="utf-8") as handle:
            status = handle.read()
    except (FileNotFoundError, ProcessLookupError):
        return False
    state = next(
        line.split(":", 1)[1].strip()
        for line in status.splitlines()
        if line.startswith("State:")
    )
    return not state.startswith(("Z", "X"))


def _rows(database):
    try:
        with closing(sqlite3.connect(f"file:{database}?mode=ro", uri=True)) as db:
            return db.execute("SELECT count(*) FROM rows").fetchone()[0]
    except sqlite3.Error:
        return 0


@pytest.mark.skipif(
    not (shutil.which("tar") and shutil.which("zstd") and sqlite3),
    reason="needs tar and zstd for the snapshot pipeline and sqlite3 for the writer",
)
def test_a_writer_is_stopped_and_the_archive_is_whole(tmp_path):
    # The strict pipeline excludes /tmp/*, where pytest's tmp_path lives, so
    # the home is made under the user's home directory, as the other strict
    # capture tests do.
    with tempfile.TemporaryDirectory(prefix="quiesce-", dir=Path.home()) as root:
        home = Path(root) / "home"
        home.mkdir()
        database = home / "rows.sqlite"
        wrapper = subprocess.Popen(
            [
                "bash",
                "-c",
                f"{shlex.quote(sys.executable)} -c {shlex.quote(_WRITER)} "
                f"{shlex.quote(str(database))} & wait",
            ],
            start_new_session=True,
            stdin=subprocess.DEVNULL,
        )
        try:
            deadline = time.monotonic() + 30
            while _rows(database) < 100:
                assert time.monotonic() < deadline, "the writer never wrote"
                # Read from /proc, never poll(): the wrapper stays unreaped,
                # so its pid, the group id, cannot pass to another process.
                assert _running(wrapper.pid), "the writer tree ended by itself"
                time.sleep(0.05)
            writers = [
                proc.pid
                for proc in program.read_processes()
                if proc.ppid == wrapper.pid
            ]
            assert len(writers) == 1

            # By file path, in isolated mode as in the workspace, in a process
            # of its own: never main() in this process with a tree argument.
            stopped = subprocess.run(
                [sys.executable, "-I", str(PROGRAM_FILE), f"tree:{wrapper.pid}"],
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )

            assert stopped.returncode == 0, stopped.stderr
            assert json.loads(stopped.stdout) == {"targets": 2, "survivors": 0}
            assert not _running(writers[0])
            assert not _running(wrapper.pid)

            archive = tmp_path / "home.tar.zst"
            with archive.open("wb") as output:
                captured = subprocess.run(
                    [
                        "bash",
                        "-c",
                        _snapshot_tar_pipeline([str(home)], strict_terminal=True),
                    ],
                    stdout=output,
                    stderr=subprocess.PIPE,
                    check=False,
                    timeout=60,
                )
            assert captured.returncode == 0, captured.stderr.decode(errors="replace")
        finally:
            # Only this test's own group: started with start_new_session, and
            # its leader, the wrapper, is unreaped until wait() below.
            with suppress(ProcessLookupError):
                os.killpg(wrapper.pid, signal.SIGKILL)
            wrapper.wait(timeout=10)

    # SIGTERM was enough: the wrapper died of it, or exited with the writer's
    # SIGTERM status when the writer went first; never SIGKILL.
    assert wrapper.returncode in (-signal.SIGTERM, 128 + signal.SIGTERM)
    restored = tmp_path / "restored"
    restored.mkdir()
    subprocess.run(
        [
            "bash",
            "-o",
            "pipefail",
            "-c",
            f"zstd -dc -- {shlex.quote(str(archive))} | tar -xf - -C {shlex.quote(str(restored))}",
        ],
        check=True,
        capture_output=True,
        timeout=60,
    )
    copy = next(restored.rglob("rows.sqlite"))
    with closing(sqlite3.connect(copy)) as db:
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("SELECT count(*) FROM rows").fetchone()[0] >= 100


# A shell loop that starts a new ``sleep 3`` every 0.1 s, in a tree the test
# starts. On SIGTERM it finishes its turn and then forks two more children,
# both after the program started: only a rescan can find them. (It traps the
# signal on purpose: a child forked in the instant before its parent dies is
# re-parented out of the tree unseen, which no scan of a tree can catch; in
# ``uid`` mode that child is still a target when a later scan sees it.)
# Bounded: at most 300 turns, and every sleep ends within 3 s, so a
# hard-killed test leaves nothing running for long.
_FORKING_TREE = r"""
trap 'stopping=1' TERM
turns=0
while [ -z "$stopping" ] && [ "$turns" -lt 300 ]; do
    sleep 3 & sleep 0.1
    turns=$((turns + 1))
done
sleep 3 &
sleep 1
"""


def _alive_in_session(session):
    """The pids of the session's processes that are neither zombie nor dead."""
    alive = []
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        try:
            with open(f"/proc/{name}/stat", encoding="utf-8", errors="replace") as f:
                fields = f.read().rpartition(")")[2].split()
        except OSError:
            continue
        if int(fields[3]) == session and fields[0] not in ("Z", "X"):
            alive.append(int(name))
    return alive


def test_processes_forked_after_the_start_are_stopped_too():
    wrapper = subprocess.Popen(
        ["bash", "-c", _FORKING_TREE],
        start_new_session=True,
        stdin=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 30
        while (
            len(
                [
                    proc
                    for proc in program.read_processes()
                    if proc.ppid == wrapper.pid and proc.argv == ("sleep", "3")
                ]
            )
            < 3
        ):
            assert time.monotonic() < deadline, "the loop never forked"
            # Read from /proc, never poll(): the wrapper stays unreaped, so
            # its pid, the group and session id, cannot pass to another one.
            assert _running(wrapper.pid), "the loop ended by itself"
            time.sleep(0.05)

        # By file path, in isolated mode, in a process of its own.
        stopped = subprocess.run(
            [sys.executable, "-I", str(PROGRAM_FILE), f"tree:{wrapper.pid}"],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )

        assert stopped.returncode == 0, stopped.stderr
        report = json.loads(stopped.stdout)
        assert report["survivors"] == 0
        # The loop, its three sleeps and the two forked after the signal.
        assert report["targets"] >= 5
        assert _alive_in_session(wrapper.pid) == []
    finally:
        # Only this test's own group, its leader unreaped until wait().
        with suppress(ProcessLookupError):
            os.killpg(wrapper.pid, signal.SIGKILL)
        wrapper.wait(timeout=10)
