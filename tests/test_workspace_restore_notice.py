"""The one-time notice an agent gets after its workspace was restored or kept.

``shared.workspace_restore_notice`` holds the texts and picks one from a
job's ``context.workspace_restore``. The orchestrator side turns a pending
notice into the two keys an agent reads and maps a delivery key the agent
recorded back to its notice id.
"""

from __future__ import annotations

import json

import pytest

from orchestrator.services.job_workspace_restore_record import (
    delivered_notice_ids,
    pending_notice_fields,
)
from shared.job_steering import context_delivery_key
from shared.workspace_restore_notice import (
    GIT_NOTICE,
    KEPT_NOTICE,
    RESTORED_NOTICE,
    SAVED_COPY_NOTICE,
    VOLUME_NOTICE,
    session_notice,
    workspace_notice,
)

NOTICE_ID = "6f1c2f0d-0a11-4c5e-9d43-8a3f0f535a10"


def test_texts_are_verbatim():
    assert RESTORED_NOTICE == (
        "Your workspace was asleep and has been restored from its saved copy. "
        "The files in your home folder are back, except the contents of "
        "node_modules folders and Python bytecode caches. Processes you "
        "started, shell tabs, browser sessions and packages installed outside "
        "the home folder are gone. Start again what you still need, and "
        "reinstall a package if a command is missing."
    )
    assert KEPT_NOTICE == (
        "Your workspace was about to be put to sleep and was kept because "
        "someone came back. Its files are unchanged. Processes you started, "
        "shell tabs, IDE terminals and browser sessions were stopped. Start "
        "again what you still need."
    )
    assert VOLUME_NOTICE == (
        "Your workspace was asleep. The files in your home folder are as you "
        "left them. Processes you started, shell tabs, browser sessions and "
        "packages installed outside the home folder are gone. Start again "
        "what you still need, and reinstall a package if a command is missing."
    )


def test_notice_selection():
    assert workspace_notice(None) is None
    assert workspace_notice({}) is None
    assert (
        workspace_notice(
            {"notice_pending": False, "notice_id": NOTICE_ID, "source": "snapshot"}
        )
        is None
    )
    assert workspace_notice(
        {"notice_pending": True, "notice_id": NOTICE_ID, "source": "snapshot"}
    ) == (NOTICE_ID, RESTORED_NOTICE)
    assert workspace_notice(
        {"notice_pending": True, "notice_id": NOTICE_ID, "source": "kept"}
    ) == (NOTICE_ID, KEPT_NOTICE)
    assert workspace_notice(
        {"notice_pending": True, "notice_id": NOTICE_ID, "source": "volume"}
    ) == (NOTICE_ID, VOLUME_NOTICE)


@pytest.mark.parametrize(
    "restore",
    [
        {"notice_pending": True, "source": "snapshot"},
        {"notice_pending": True, "notice_id": 7, "source": "snapshot"},
        {"notice_pending": True, "notice_id": "", "source": "kept"},
        {"notice_pending": "true", "notice_id": NOTICE_ID, "source": "kept"},
        ["notice_pending", True],
    ],
    ids=["no_id", "id_not_text", "empty_id", "pending_not_bool", "not_a_record"],
)
def test_a_notice_needs_a_pending_flag_and_an_id(restore):
    assert workspace_notice(restore) is None


def test_a_notice_without_a_source_is_the_restored_one():
    """Only ``source == "kept"`` says the files were kept."""

    assert workspace_notice({"notice_pending": True, "notice_id": NOTICE_ID}) == (
        NOTICE_ID,
        RESTORED_NOTICE,
    )


def test_the_git_notice_text():
    assert GIT_NOTICE == (
        "Your workspace was rebuilt from the Git repository. Files that were "
        "committed and pushed are back. Files that were never pushed, "
        "processes, shell tabs and installed packages are gone. Start again "
        "what you still need."
    )
    assert workspace_notice(
        {"source": "git", "notice_pending": True, "notice_id": "n"}
    ) == ("n", GIT_NOTICE)
    assert workspace_notice(
        {"source": "kept", "notice_pending": True, "notice_id": "n"}
    ) == ("n", KEPT_NOTICE)
    assert workspace_notice(
        {"source": "snapshot", "notice_pending": True, "notice_id": "n"}
    ) == ("n", RESTORED_NOTICE)
    # Delivery reads it through the same two keys as the other two.
    restore = {"source": "git", "notice_pending": True, "notice_id": NOTICE_ID}
    assert pending_notice_fields({"workspace_restore": restore}) == {
        "workspace_notice": GIT_NOTICE,
        "workspace_notice_id": NOTICE_ID,
    }


@pytest.mark.parametrize(
    ("restore", "store", "said"),
    [
        ({"saved_copy": True}, "available", GIT_NOTICE + SAVED_COPY_NOTICE),
        # The next save leaves it where it is.
        ({"saved_copy": True}, "capturing", GIT_NOTICE + SAVED_COPY_NOTICE),
        # The retention sweep deleted it.
        ({"saved_copy": True}, "gc_deleted", GIT_NOTICE),
        ({"saved_copy": True}, "deleted", GIT_NOTICE),
        ({"saved_copy": True}, None, GIT_NOTICE),
        ({"saved_copy": False}, "available", GIT_NOTICE),
        ({}, "available", GIT_NOTICE),
        ({"saved_copy": True, "source": "volume"}, "available", VOLUME_NOTICE),
    ],
)
def test_the_git_notice_of_a_vm_names_the_saved_copy_while_it_is_there(
    restore, store, said
):
    record = {"source": "git", "notice_pending": True, "notice_id": NOTICE_ID}
    context = {"workspace_restore": record | restore}
    if store is not None:
        context["snapshot"] = {"status": store}

    assert pending_notice_fields(context)["workspace_notice"] == said


def test_pending_notice_fields_are_the_two_keys_an_agent_reads():
    restore = {"notice_pending": True, "notice_id": NOTICE_ID, "source": "kept"}

    expected = {"workspace_notice": KEPT_NOTICE, "workspace_notice_id": NOTICE_ID}
    assert pending_notice_fields({"workspace_restore": restore}) == expected
    # asyncpg can hand the job's context back as JSON text.
    assert pending_notice_fields(json.dumps({"workspace_restore": restore})) == (
        expected
    )
    assert (
        pending_notice_fields(
            {"workspace_restore": {**restore, "notice_pending": False}}
        )
        == {}
    )
    assert pending_notice_fields({}) == {}
    assert pending_notice_fields(None) == {}
    assert pending_notice_fields("not json") == {}


@pytest.mark.parametrize(
    "snapshot, when",
    [
        (
            {"created_at": "2026-12-30T01:18:35+01:00"},
            ", as they were saved on 2026-12-30 at 00:18 UTC",
        ),
        # The files are back all the same.
        ({"created_at": "yesterday"}, ""),
        ({"created_at": None}, ""),
        ({}, ""),
    ],
)
def test_the_line_of_a_session_says_when_its_files_were_saved(snapshot, when):
    line = session_notice(snapshot, without_repos=True, without_later_work=False)
    assert line.startswith(f"The files of this session are back{when}. The saved copy")


def test_delivered_notice_ids_are_read_from_the_agents_delivery_keys():
    notice_key = context_delivery_key(
        "workspace_notice", RESTORED_NOTICE, delivery_id=NOTICE_ID
    )
    feedback_key = context_delivery_key("feedback", "fix it", delivery_id=NOTICE_ID)
    unkeyed_notice = context_delivery_key("workspace_notice", RESTORED_NOTICE)

    assert delivered_notice_ids([feedback_key, notice_key, unkeyed_notice]) == [
        NOTICE_ID
    ]
    assert delivered_notice_ids([]) == []
    assert delivered_notice_ids(None) == []
