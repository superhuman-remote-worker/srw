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

Protected: this program and its ancestors (the SSH session that runs it), in
every case; and code-server (a process whose argv holds ``--user-data-dir``
followed by ``/var/lib/code-server``) with its descendants, except what an
IDE terminal started: below a descendant of code-server whose argv holds
``--type=ptyHost`` (the process that owns the IDE's terminals, which itself
stays protected), the terminal's shell and everything under it are targets.

Stopping: every poll reads the process table again and selects the targets
again, so a process started after the program began is found too. SIGTERM
goes once to every target a scan finds, until a scan finds none or 10 s have
passed; then SIGKILL the same way for up to 5 s. A pid that was once a
target stays one while it lives, and so do its descendants: in ``tree:<pid>``
mode a child whose parent died is re-parented out of the tree, and is still
stopped and counted. The survivors are the targets the last scan found. A
zombie counts as gone; a process whose status cannot be read counts as alive.

Exit status: 0 when the last scan found no target, 3 when it found some, 2
for a wrong argument or a refused mode.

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
#: How code-server starts the process that owns its terminals (VS Code's pty
#: host, ``bootstrap-fork --type=ptyHost``). What that process started is a
#: target. When code-server starts it without this marker, those processes
#: simply stay protected with the rest of code-server.
PTY_HOST_ARG = "--type=ptyHost"

#: How long the targets get after SIGTERM, and after SIGKILL, and how often
#: the table is read again; read when the stop runs.
TERM_WAIT_SECONDS = 10.0
KILL_WAIT_SECONDS = 5.0
POLL_SECONDS = 0.2

#: :attr:`Proc.state` of a process whose status could not be read.
UNREADABLE = "?"
_GONE_STATES = ("Z", "X")

EXIT_STOPPED = 0
EXIT_REFUSED = 2
EXIT_SURVIVORS = 3


@dataclass(frozen=True)
class Proc:
    """One process as ``/proc`` shows it."""

    pid: int
    ppid: int
    uid: int
    argv: tuple[str, ...]
    #: The first letter of ``State:``. "Z" (zombie) and "X" (dead) are gone;
    #: :data:`UNREADABLE` counts as alive.
    state: str = "S"


def _is_live(proc: Proc) -> bool:
    return not proc.state.startswith(_GONE_STATES)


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
    """One process, or None when it is gone."""

    try:
        fields = _status_fields(pid)
    except (FileNotFoundError, ProcessLookupError):
        return None
    except OSError:
        fields = {}
    try:
        uid = int(fields["Uid"].split()[0])
        ppid = int(fields["PPid"])
        state = fields["State"][:1] or UNREADABLE
    except (KeyError, IndexError, ValueError):
        # Owner and parent unknown: never a new target, but a pid that was
        # one stays alive while it is there.
        return Proc(pid=pid, ppid=0, uid=-1, argv=(), state=UNREADABLE)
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
    return Proc(pid=pid, ppid=ppid, uid=uid, argv=argv, state=state)


def read_processes() -> list[Proc]:
    """Every process in ``/proc``, zombies included.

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


def _below(roots: list[int], children: dict[int, list[int]]) -> set[int]:
    """The strict descendants of ``roots``."""

    return _subtree(
        [child for root in roots for child in children.get(root, ())], children
    )


def _protected(
    processes: list[Proc], *, self_pid: int, children: dict[int, list[int]]
) -> set[int]:
    by_pid = {proc.pid: proc for proc in processes}
    ancestry = set()
    pid = self_pid
    while pid > 0 and pid not in ancestry:
        ancestry.add(pid)
        if pid not in by_pid:
            break
        pid = by_pid[pid].ppid

    code_servers = [proc.pid for proc in processes if _is_code_server(proc.argv)]
    below_code_server = _below(code_servers, children)
    pty_hosts = [
        proc.pid
        for proc in processes
        if proc.pid in below_code_server and PTY_HOST_ARG in proc.argv
    ]
    terminals = _below(pty_hosts, children)
    ide = (set(code_servers) | below_code_server) - terminals
    return ide | ancestry


def _select(
    processes: list[Proc],
    *,
    self_pid: int,
    uid: int,
    tree_root: int | None,
    watched: set[int],
) -> list[int]:
    children: dict[int, list[int]] = {}
    for proc in processes:
        children.setdefault(proc.ppid, []).append(proc.pid)
    if tree_root is None:
        candidates = {proc.pid for proc in processes if proc.uid == uid} | watched
    else:
        candidates = _subtree([tree_root, *watched], children)
    live = {proc.pid for proc in processes if _is_live(proc)}
    protected = _protected(processes, self_pid=self_pid, children=children)
    return sorted((candidates & live) - protected)


def select_targets(
    processes: list[Proc], *, self_pid: int, uid: int, tree_root: int | None
) -> list[int]:
    """The pids to stop, in ascending order.

    ``tree_root`` None selects every process of ``uid``; a pid selects that
    process and its descendants. A zombie is never a target, and neither is
    the protected set: ``self_pid`` with its ancestors, and code-server with
    its descendants but what its IDE terminals started.
    """

    return _select(
        processes, self_pid=self_pid, uid=uid, tree_root=tree_root, watched=set()
    )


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


def _send(pids: list[int], sig: int) -> None:
    own = os.getpid()
    for pid in pids:
        # Never this program, and never 0 or a negative pid, for which
        # kill(2) reaches a whole process group or every process it may.
        if pid <= 1 or pid == own:
            continue
        try:
            os.kill(pid, sig)
        except ProcessLookupError:
            pass
        except PermissionError:
            # It stays alive, and a scan counts it.
            pass


def _signal_until_none(scan, targets: list[int], sig: int, seconds: float) -> list[int]:
    """Send ``sig`` once to every target a scan finds, until a scan finds
    none or ``seconds`` have passed; the targets of the last scan."""

    signalled = set()
    deadline = time.monotonic() + seconds
    while targets:
        _send([pid for pid in targets if pid not in signalled], sig)
        signalled.update(targets)
        time.sleep(POLL_SECONDS)
        targets = scan()
        if time.monotonic() >= deadline:
            break
    return targets


def stop_processes(
    *, self_pid: int, uid: int, tree_root: int | None
) -> tuple[int, list[int]]:
    """Stop the targets until a fresh scan finds none.

    Returns how many processes were a target at some point, and the targets
    the last scan found.
    """

    own = os.getpid()
    watched = set()
    ever = set()

    def scan() -> list[int]:
        processes = read_processes()
        # A pid seen gone never comes back as the same process.
        watched.intersection_update(proc.pid for proc in processes if _is_live(proc))
        targets = [
            pid
            for pid in _select(
                processes,
                self_pid=self_pid,
                uid=uid,
                tree_root=tree_root,
                watched=watched,
            )
            if pid > 1 and pid != own
        ]
        watched.update(targets)
        ever.update(targets)
        return targets

    left = _signal_until_none(scan, scan(), signal.SIGTERM, TERM_WAIT_SECONDS)
    if left:
        left = _signal_until_none(scan, left, signal.SIGKILL, KILL_WAIT_SECONDS)
    return len(ever), left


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

    targets, survivors = stop_processes(
        self_pid=os.getpid(), uid=os.getuid(), tree_root=tree_root
    )
    print(json.dumps({"targets": targets, "survivors": len(survivors)}))
    return EXIT_SURVIVORS if survivors else EXIT_STOPPED


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
