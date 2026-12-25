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
"""

from __future__ import annotations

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

#: Follows :data:`GIT_NOTICE` when the files of the old workspace were saved.
SAVED_COPY_NOTICE = (
    " A saved copy of the old files is in the snapshot store. It was not put "
    "back, and you cannot read it. Say so if you miss a file."
)


def workspace_notice(restore: dict | None) -> tuple[str, str] | None:
    """``(notice_id, text)`` of the pending notice, or None.

    None unless ``restore["notice_pending"] is True`` and
    ``restore["notice_id"]`` is a non-empty string. The text is
    :data:`KEPT_NOTICE` for ``source == "kept"``, :data:`GIT_NOTICE` for
    ``source == "git"`` (with ``saved_copy`` in the record followed by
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
        saved_copy = restore.get("saved_copy") is True
        text = GIT_NOTICE + (SAVED_COPY_NOTICE if saved_copy else "")
    elif source == "volume":
        text = VOLUME_NOTICE
    else:
        text = RESTORED_NOTICE
    return notice_id, text


__all__ = [
    "GIT_NOTICE",
    "KEPT_NOTICE",
    "NOTICE_DELIVERY_KIND",
    "NOTICE_ID_KEY",
    "NOTICE_TEXT_KEY",
    "RESTORED_NOTICE",
    "SAVED_COPY_NOTICE",
    "VOLUME_NOTICE",
    "workspace_notice",
]
