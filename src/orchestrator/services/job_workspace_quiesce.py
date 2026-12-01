"""Quiesce a job workspace before its home folder is saved.

Before SRW saves the home folder of an idle workspace and releases the
workspace, everything that could still write into the home folder has to
stop, and the credentials SRW put there have to go. One remote command over
a pinned SSH connection does it, in this order:

1. strip the tokens SRW's token-in-URL clones wrote into the remotes of the
   checkouts under ``~/workspace/repos/``
   (:data:`~orchestrator.services.managed_repository_process_retirement.STRIP_CHECKOUT_TOKENS_PROGRAM`);
2. retire the managed ssh-agents and prove that none is left, exactly as a
   terminal teardown does
   (:func:`~orchestrator.services.managed_repository_process_retirement.whole_workspace_agent_retirement_command`);
3. stop the user's processes with the program in
   :mod:`orchestrator.services.job_workspace_quiesce_program`, in ``uid``
   mode.

A failure of step 1 or 2 ends the command with status 4 before step 3 runs;
0, 2 and 3 are the program's own answers.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import shlex

from orchestrator.services import managed_repository_process_retirement as retirement
from shared.runtime.core.credential_env import WORKSPACE_PYTHON

#: Ends the here-document that carries the program. The program's text never
#: holds it (a test checks), so the document cannot end early.
PROGRAM_DELIMITER = "SRW_QUIESCE_PROGRAM_END_7F3A"

# The program's file as it is on disk, read rather than taken with
# ``inspect.getsource``: that needs the program imported into the
# orchestrator and serves linecache's copy, while the workspace must get the
# exact text the tests import, ``__main__`` guard included. The read fails at
# import when the source is not shipped, not at the first release.
_PROGRAM_TEXT = (
    Path(__file__)
    .with_name("job_workspace_quiesce_program.py")
    .read_text(encoding="utf-8")
)
if not _PROGRAM_TEXT.endswith("\n"):
    _PROGRAM_TEXT += "\n"


@dataclass(frozen=True, slots=True)
class QuiesceResult:
    ok: bool
    #: "ok" | "ssh_failed" (also a timeout) | "survivors" | "credentials" |
    #: "refused"
    reason: str
    survivors: int


def quiesce_command(home_path: str = retirement.WORKSPACE_HOME) -> str:
    """The remote command that quiesces one workspace; never run it locally.

    ``home_path`` places steps 1 and 2. The program checks the workspace's
    own home, ``/home/agent-host``, whatever is passed here.
    """

    home = str(home_path).rstrip("/")
    strip_tokens = (
        f"{WORKSPACE_PYTHON} -c {shlex.quote(retirement.STRIP_CHECKOUT_TOKENS_PROGRAM)} "
        f"{shlex.quote(home + '/workspace/repos')} >/dev/null"
    )
    # Step 2 is a set -eu script. It runs as a subshell statement and its
    # status is read on the next line: ``( … ) || exit 4`` would make the
    # shell ignore that set -e.
    return (
        f"{strip_tokens} || exit 4\n"
        f"( {retirement.whole_workspace_agent_retirement_command(home)} )\n"
        '[ "$?" -eq 0 ] || exit 4\n'
        # The workspace's own interpreter in isolated mode: ``python3 -``
        # would put the session's directory, the home folder, first on
        # sys.path, where a file such as ``json.py`` would replace the
        # standard library the program imports.
        f"{WORKSPACE_PYTHON} - uid <<'{PROGRAM_DELIMITER}'\n"
        f"{_PROGRAM_TEXT}"
        f"{PROGRAM_DELIMITER}\n"
    )


async def quiesce_job_workspace(
    *,
    host: str,
    port: int,
    host_key_fingerprint: str,
    timeout_seconds: float = 60.0,
) -> QuiesceResult:
    """Quiesce one workspace over SSH with its host key pinned."""

    status = await retirement.run_pinned_workspace_command(
        host=host,
        port=port,
        host_key_fingerprint=host_key_fingerprint,
        command=quiesce_command(),
        operation="job workspace quiesce",
        timeout_seconds=timeout_seconds,
    )
    if status == 0:
        return QuiesceResult(True, "ok", 0)
    if status is None:
        return QuiesceResult(False, "ssh_failed", 0)
    if status == 3:
        # The program reports survivors only by its status.
        return QuiesceResult(False, "survivors", 1)
    if status == 2:
        # The program refused its mode: the workspace has no
        # /home/agent-host owned by the user that runs it.
        return QuiesceResult(False, "refused", 0)
    # 4: the token strip or the agent retirement failed; anything else is a
    # failure the command did not name.
    return QuiesceResult(False, "credentials", 0)


__all__ = ["QuiesceResult", "quiesce_command", "quiesce_job_workspace"]
