"""What a Session's container workspace is doing, as the public Session shows it.

A Session whose idle release keeps failing after its point of no return is
held: its processes are stopped, it is tried only once per wait period, and
the public field ``container_lifecycle`` says that it needs attention.
"""

import pytest

from orchestrator.services.session_workspace_view import session_container_lifecycle

ATTENTION_AT = "2026-12-07T09:00:00.123456+00:00"


def test_a_held_release_names_the_store_when_the_store_is_the_cause():
    thread = {
        "metadata": {
            "idle_release": {
                "attention_at": ATTENTION_AT,
                "failed_passes": 5,
                "last_failure_reason": "store_unreachable",
            }
        }
    }

    assert session_container_lifecycle(thread)["reason_code"] == "store_unreachable"


def test_a_held_release_is_shown_as_needing_attention():
    thread = {
        "metadata": {
            "idle_release": {
                "attention_at": ATTENTION_AT,
                "failed_passes": 2,
                "last_failure_reason": "capture_failed",
            }
        }
    }

    assert session_container_lifecycle(thread) == {
        "state": "release_held",
        "since": ATTENTION_AT,
        "reason_code": "release_failed",
        "idle_expires_at": None,
        "next_retry_at": None,
    }


@pytest.mark.parametrize(
    "metadata",
    [
        {},
        {
            "idle_release": {
                "failed_passes": 1,
                "last_failure_reason": "capture_failed",
                "last_failure_at": ATTENTION_AT,
            }
        },
        {"idle_release": "held"},
        {"idle_release": {"attention_at": 1765098000, "failed_passes": 5}},
    ],
    ids=[
        "no_idle_release",
        "no_attention_at",
        "idle_release_a_string",
        "attention_at_not_a_string",
    ],
)
def test_a_session_without_a_held_release_has_no_view(metadata):
    assert session_container_lifecycle({"metadata": metadata}) is None
