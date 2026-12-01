"""Stop the processes that could still write into a workspace home.

SRW saves the home folder of an idle workspace and then releases the
workspace. Before the save, everything that could still write into the home
folder has to stop. This program runs inside the workspace: the orchestrator
sends this file's text over SSH as a here-document
(``orchestrator.services.job_workspace_quiesce``), and the tests import it.

Modes (``argv[1]``):

- ``uid``: every process of the current user (real user id) that is not
  protected. Refused unless ``/home/agent-host`` is a directory owned by the
  current user: on any other machine this mode would stop the whole desktop
  session of whoever runs it. The check runs before any process is read.
- ``tree:<pid>``: that process and its descendants that are not protected.
  Refused for a pid that is not an integer above 1, for this program's own
  pid and for any of its ancestors: a tree rooted at an ancestor holds every
  sibling of the caller.

Protected: this program and its ancestors (the SSH session that runs it),
and code-server (a process whose argv holds ``--user-data-dir`` followed by
``/var/lib/code-server``) with all its descendants.

Stopping: SIGTERM to every target, up to 10 s for them to go, SIGKILL to
those left, up to 5 s more. A zombie counts as gone; a process that cannot be
inspected counts as alive.

Exit status: 0 when no target is left, 3 when some are, 2 for a wrong
argument or a refused mode.

The file stands alone: the standard library only, no syntax or library
feature newer than Python 3.9, nothing read from the orchestrator.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
import signal
import stat
import sys
import time

#: The workspace image's home for its ``agent-host`` user.
WORKSPACE_HOME = "/home/agent-host"
#: code-server's data directory in the workspace image; the argv rule
#: protects the code-server the entrypoint starts with it.
CODE_SERVER_DATA_DIR = "/var/lib/code-server"

#: How long the targets get after SIGTERM, and after SIGKILL; read when the
#: stop runs.
TERM_WAIT_SECONDS = 10.0
KILL_WAIT_SECONDS = 5.0
POLL_SECONDS = 0.2

EXIT_STOPPED = 0
EXIT_REFUSED = 2
EXIT_SURVIVORS = 3


@dataclass(frozen=True)
class Proc:
    """One process as ``/proc`` shows it."""

    # Declared by hand: the dataclass option for slots needs Python 3.10.
    __slots__ = ("pid", "ppid", "uid", "argv")

    pid: int
    ppid: int
    uid: int
    argv: tuple[str, ...]


def _status_fields(pid: int) -> dict[str, str]:
    """The fields of ``/proc/<pid>/status``. Raises ``OSError``."""

    with open("/proc/%d/status" % pid, encoding="utf-8", errors="replace") as handle:
        text = handle.read()
    fields = {}
    for line in text.splitlines():
        name, colon, value = line.partition(":")
        if colon:
            fields[name] = value.strip()
    return fields


def _read_proc(pid: int) -> Proc | None:
    """One process, or None when it is gone or its status cannot be read."""

    try:
        fields = _status_fields(pid)
        uid = int(fields["Uid"].split()[0])
        ppid = int(fields["PPid"])
    except (OSError, KeyError, IndexError, ValueError):
        return None
    try:
        with open("/proc/%d/cmdline" % pid, "rb") as handle:
            raw = handle.read()
    except OSError:
        # Unknown argv: the argv rule cannot protect it; the others still can.
        raw = b""
    parts = raw.split(b"\0")
    if parts and parts[-1] == b"":
        parts.pop()
    argv = tuple(part.decode("utf-8", "surrogateescape") for part in parts)
    return Proc(pid=pid, ppid=ppid, uid=uid, argv=argv)


def read_processes() -> list[Proc]:
    """Every process this program can read in ``/proc``.

    A process that ended between the listing and the read is simply gone.
    """

    processes = []
    for name in os.listdir("/proc"):
        if not (name.isascii() and name.isdigit()):
            continue
        proc = _read_proc(int(name))
        if proc is not None:
            processes.append(proc)
    return processes


def _is_code_server(argv: tuple[str, ...]) -> bool:
    return any(
        argv[index] == "--user-data-dir" and argv[index + 1] == CODE_SERVER_DATA_DIR
        for index in range(len(argv) - 1)
    )


def _subtree(roots: list[int], children: dict[int, list[int]]) -> set[int]:
    found = set()
    pending = list(roots)
    while pending:
        pid = pending.pop()
        if pid in found:
            continue
        found.add(pid)
        pending.extend(children.get(pid, ()))
    return found


def select_targets(
    processes: list[Proc], *, self_pid: int, uid: int, tree_root: int | None
) -> list[int]:
    """The pids to stop, in ascending order.

    ``tree_root`` None selects every process of ``uid``; a pid selects that
    process and its descendants. Either way the protected set is left out:
    ``self_pid`` with its ancestors, and code-server with its descendants.
    """

    by_pid = {proc.pid: proc for proc in processes}
    children: dict[int, list[int]] = {}
    for proc in processes:
        children.setdefault(proc.ppid, []).append(proc.pid)

    protected = set()
    pid = self_pid
    while pid > 0 and pid not in protected:
        protected.add(pid)
        if pid not in by_pid:
            break
        pid = by_pid[pid].ppid
    protected |= _subtree(
        [proc.pid for proc in processes if _is_code_server(proc.argv)], children
    )

    if tree_root is None:
        candidates = {proc.pid for proc in processes if proc.uid == uid}
    else:
        candidates = _subtree([tree_root], children) & set(by_pid)
    return sorted(candidates - protected)


def uid_mode_allowed(home: str = WORKSPACE_HOME) -> bool:
    """True when ``home`` is a directory (not a link) the current user owns.

    The interlock for ``uid`` mode: a workspace's entrypoint gives
    ``/home/agent-host`` to the user that runs this program; a developer's
    machine has no such directory, or not as that user's.
    """

    try:
        info = os.lstat(home)
    except OSError:
        return False
    return stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid()


def _ancestors() -> set[int] | None:
    """This program's ancestors, or None when the chain cannot be read to its top."""

    found = set()
    pid = os.getppid()
    while pid > 0:
        if pid in found:
            return None
        found.add(pid)
        try:
            pid = int(_status_fields(pid)["PPid"])
        except (OSError, KeyError, ValueError):
            return None
    return found


def _tree_root(value: str) -> int | None:
    """The pid ``tree:<pid>`` names, or None when it is not safe to stop."""

    if not (value.isascii() and value.isdigit()):
        return None
    pid = int(value)
    if pid <= 1 or pid == os.getpid():
        return None
    ancestors = _ancestors()
    if ancestors is None or pid in ancestors:
        return None
    return pid


def _is_alive(pid: int) -> bool:
    """False once the process is gone or a zombie; True when it cannot be read."""

    try:
        state = _status_fields(pid).get("State", "")
    except (FileNotFoundError, ProcessLookupError):
        return False
    except OSError:
        return True
    return not state.startswith(("Z", "X"))


def _send(pids: list[int], sig: int) -> None:
    for pid in pids:
        try:
            os.kill(pid, sig)
        except ProcessLookupError:
            pass
        except PermissionError:
            # It stays alive and is counted as a survivor.
            pass


def _wait_gone(pids: list[int], seconds: float) -> list[int]:
    deadline = time.monotonic() + seconds
    alive = [pid for pid in pids if _is_alive(pid)]
    while alive and time.monotonic() < deadline:
        time.sleep(POLL_SECONDS)
        alive = [pid for pid in alive if _is_alive(pid)]
    return alive


def stop_processes(targets: list[int]) -> list[int]:
    """SIGTERM, wait, SIGKILL to those left, wait; the pids still alive."""

    own = os.getpid()
    # Never this program, and never 0 or a negative pid, for which kill(2)
    # reaches a whole process group or every process the caller may signal.
    alive = [pid for pid in targets if pid > 1 and pid != own]
    _send(alive, signal.SIGTERM)
    alive = _wait_gone(alive, TERM_WAIT_SECONDS)
    if alive:
        _send(alive, signal.SIGKILL)
        alive = _wait_gone(alive, KILL_WAIT_SECONDS)
    return alive


def _refuse(reason: str) -> int:
    print("quiesce refused: " + reason, file=sys.stderr)
    return EXIT_REFUSED


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        return _refuse("expected one argument, uid or tree:<pid>")
    mode = argv[1]
    if mode == "uid":
        if not uid_mode_allowed():
            return _refuse(WORKSPACE_HOME + " is not a directory of this user")
        tree_root = None
    elif mode.startswith("tree:"):
        tree_root = _tree_root(mode[len("tree:") :])
        if tree_root is None:
            return _refuse("not a pid above 1 outside this program's ancestry")
    else:
        return _refuse("expected one argument, uid or tree:<pid>")

    targets = select_targets(
        read_processes(), self_pid=os.getpid(), uid=os.getuid(), tree_root=tree_root
    )
    survivors = stop_processes(targets)
    print(json.dumps({"targets": len(targets), "survivors": len(survivors)}))
    return EXIT_SURVIVORS if survivors else EXIT_STOPPED


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
