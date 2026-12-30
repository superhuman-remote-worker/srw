"""The one-time notice an agent gets when its workspace came back.

A job's idle workspace can be saved and its Pod deleted; when the job
continues, the workspace is restored into a new Pod. The files come back;
processes, shell tabs and browser sessions do not. A release that was dropped
after it had stopped the workspace's processes keeps the files but not the
processes. A workspace whose Pod is gone with nothing saved starts empty, and
the agent clones its repository again: only what was committed and pushed
comes back. A workspace whose home folder is on a volume comes back on that
volume, with every file as it was. The agent's history still describes what
ran before, so its first turn afterwards carries one of the four texts below.

The texts are instructions to the agent's model, in English only. Pure: no
I/O. ``restore`` is the job's ``context.workspace_restore``
(``orchestrator.services.job_workspace_restore_record``).

A Session with its own agent and no volume gets its files back from the archive of its
last End. :func:`session_notice` is for one whose archive does not have everything. It
is a line of the chat, which the person and the agent read, and starts no turn.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

#: The two keys that carry a pending notice to the agent on both lanes: in
#: the start's ``context`` (and so the agent's job metadata), in the resume
#: request, and in the resume metadata the agent's routes build from it.
NOTICE_TEXT_KEY = "workspace_notice"
NOTICE_ID_KEY = "workspace_notice_id"
#: The kind of the agent's delivery key for a notice:
#: ``context_delivery_key(NOTICE_DELIVERY_KIND, text, delivery_id=notice_id)``
#: (``shared.job_steering``).
NOTICE_DELIVERY_KIND = "workspace_notice"

RESTORED_NOTICE = (
    "Your workspace was asleep and has been restored from its saved copy. "
    "The files in your home folder are back, except the contents of "
    "node_modules folders and Python bytecode caches. Processes you started, "
    "shell tabs, browser sessions and packages installed outside the home "
    "folder are gone. Start again what you still need, and reinstall a "
    "package if a command is missing."
)

KEPT_NOTICE = (
    "Your workspace was about to be put to sleep and was kept because "
    "someone came back. Its files are unchanged. Processes you started, "
    "shell tabs, IDE terminals and browser sessions were stopped. Start again "
    "what you still need."
)

VOLUME_NOTICE = (
    "Your workspace was asleep. The files in your home folder are as you left "
    "them. Processes you started, shell tabs, browser sessions and packages "
    "installed outside the home folder are gone. Start again what you still "
    "need, and reinstall a package if a command is missing."
)

GIT_NOTICE = (
    "Your workspace was rebuilt from the Git repository. Files that were "
    "committed and pushed are back. Files that were never pushed, "
    "processes, shell tabs and installed packages are gone. Start again what "
    "you still need."
)

#: Follows :data:`GIT_NOTICE` while a copy of the old files is in the store.
SAVED_COPY_NOTICE = (
    " A saved copy of the old files is in the snapshot store. It was not put "
    "back, and you cannot read it. Say so if you miss a file."
)


#: The archive of a Session that was not made with Git's objects and ``repos/``.
WITHOUT_REPOS_NOTICE = (
    " The saved copy is of an older kind, without the folder repos/: clones there have "
    "to be made again, and work in them that was never pushed is lost. Git does not "
    "work in the workspace itself: commits and pushes fail, there is no history, and a "
    "rewind brings no files back. What was pushed before is still in the session's "
    "repository. If you need Git, start a new session and take the files along."
)


#: The Pod of a Session stopped before its End could save it. An older archive is left.
WITHOUT_LATER_WORK_NOTICE = (
    " Work after that is lost: the workspace stopped before it could be saved again."
)


#: Nobody could save the Pod of a Session before it was replaced: it had stopped, or
#: there is no snapshot store. There is no earlier archive either.
NOTHING_SAVED_NOTICE = (
    "The workspace of this session had to be replaced, and its files could not be "
    "saved. Files that were only in the old workspace are lost."
)


def session_notice(
    snapshot: Mapping[str, Any], *, without_repos: bool, without_later_work: bool
) -> str:
    """The line for a Session that did not get everything back. ``snapshot`` is the
    record of the archive (``threads.metadata.snapshot``)."""
    try:
        saved = datetime.fromisoformat(snapshot["created_at"]).astimezone(timezone.utc)
        when = f", as they were saved on {saved:%Y-%m-%d at %H:%M} UTC"
    except (KeyError, TypeError, ValueError):
        when = ""
    return (
        f"The files of this session are back{when}."
        + WITHOUT_LATER_WORK_NOTICE * without_later_work
        + WITHOUT_REPOS_NOTICE * without_repos
    )


def workspace_notice(
    restore: dict | None, *, saved_copy: bool = False
) -> tuple[str, str] | None:
    """``(notice_id, text)`` of the pending notice, or None.

    None unless ``restore["notice_pending"] is True`` and
    ``restore["notice_id"]`` is a non-empty string. The text is
    :data:`KEPT_NOTICE` for ``source == "kept"``, :data:`GIT_NOTICE` for
    ``source == "git"`` (with ``saved_copy`` followed by
    :data:`SAVED_COPY_NOTICE`), :data:`VOLUME_NOTICE` for ``source ==
    "volume"``, else :data:`RESTORED_NOTICE`.
    """
    if not isinstance(restore, dict) or restore.get("notice_pending") is not True:
        return None
    notice_id = restore.get("notice_id")
    if not isinstance(notice_id, str) or not notice_id:
        return None
    source = restore.get("source")
    if source == "kept":
        text = KEPT_NOTICE
    elif source == "git":
        text = GIT_NOTICE + (SAVED_COPY_NOTICE if saved_copy else "")
    elif source == "volume":
        text = VOLUME_NOTICE
    else:
        text = RESTORED_NOTICE
    return notice_id, text


__all__ = [
    "GIT_NOTICE",
    "KEPT_NOTICE",
    "NOTHING_SAVED_NOTICE",
    "NOTICE_DELIVERY_KIND",
    "NOTICE_ID_KEY",
    "NOTICE_TEXT_KEY",
    "RESTORED_NOTICE",
    "SAVED_COPY_NOTICE",
    "VOLUME_NOTICE",
    "WITHOUT_LATER_WORK_NOTICE",
    "WITHOUT_REPOS_NOTICE",
    "session_notice",
    "workspace_notice",
]
