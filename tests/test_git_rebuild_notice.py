"""Which missing workspace the agent rebuilds from Git.

A Resume, a manual assignment or the dispatcher's resume finds a job whose
workspace is gone and queues it for a new one. When its Kubernetes Pod existed
and its home was an ``emptyDir``, the new Pod starts empty and the agent
clones the repository again: ``git_rebuild_expected`` says so from the job row
as the branch read it, and only then is the agent told. The provisioner that
had to make a new, empty volume claim for a job's workspace asks with
``volume_lost=True``: the backing no longer decides.
"""

from __future__ import annotations

import json
from enum import Enum

import pytest

from orchestrator.services.job_workspace_restore_record import git_rebuild_expected

JOB_ID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
POD_UID = "11111111-1111-4111-8111-111111111111"

#: The record a settled delete of the job's Pod leaves.
GONE_POD = {"provisioner": "k8s", "status": "deleted", "_runtime_incarnation": POD_UID}
#: The binding the Pod's creation wrote: its home was an ``emptyDir``.
EMPTY_DIR = {"backing_id": f"k8s-pod:srw:{POD_UID}"}
VOLUME = {"backing_id": f"k8s-pvc:srw:{POD_UID}"}
ASLEEP = {
    "provisioner": "k8s",
    "status": "suspended",
    "suspended_at": "2026-12-01T10:00:00+00:00",
    "_runtime_incarnation": POD_UID,
    "_snapshot_restore_required": True,
}

_ABSENT = object()


class JobStatus(Enum):
    """A status that arrives as an enum rather than text."""

    FAILED = "failed"


def _job(
    *,
    workspace=GONE_POD,
    binding=EMPTY_DIR,
    repo_name="r",
    backend="sandbox",
    status="paused",
    as_text=False,
) -> dict:
    context = {}
    if workspace is not _ABSENT:
        context["workspace_container"] = workspace
    if binding is not _ABSENT:
        context["_workspace_binding"] = binding
    job = {
        "id": JOB_ID,
        "status": status,
        "execution_lane": "pinned",
        "config_override": {"workspace": {"backend": backend}},
        "context": json.dumps(context) if as_text else context,
    }
    if repo_name is not _ABSENT:
        job["repo_name"] = repo_name
    return job


@pytest.mark.parametrize(
    ("job", "expected"),
    [
        (_job(), True),
        (_job(as_text=True), True),
        (
            _job(
                workspace={
                    key: value
                    for key, value in GONE_POD.items()
                    if key != "_runtime_incarnation"
                }
            ),
            False,
        ),
        (_job(workspace=_ABSENT), False),
        (_job(binding=VOLUME), False),
        (_job(binding=_ABSENT), False),
        (_job(binding={"backing_id": "unknown"}), False),
        (_job(workspace=ASLEEP), False),
        (_job(backend="vm"), False),
        (_job(repo_name=_ABSENT), False),
        (_job(repo_name=None), False),
        (_job(repo_name=""), False),
        (_job(workspace={**GONE_POD, "provisioner": "docker"}), False),
        # A job's end deleted its volume (terminal_reclaim); one that has not
        # ended keeps it.
        (_job(binding=VOLUME, status="failed"), True),
        (_job(binding=VOLUME, status="cancelled"), True),
        (_job(binding=VOLUME, status="completed"), True),
        (_job(binding=VOLUME, status=JobStatus.FAILED), True),
        (_job(binding=VOLUME, status="pending_review"), False),
        (_job(binding={"backing_id": "unknown"}, status="failed"), False),
        # A job that never started gets its first start, not a rebuild.
        (_job(status="created"), False),
    ],
    ids=[
        "lost_pod_without_a_volume",
        "context_as_json_text",
        "first_start",
        "no_workspace",
        "kept_volume",
        "no_binding",
        "unknown_backing",
        "asleep_takes_the_wake",
        "vm_job",
        "no_repository",
        "repository_null",
        "repository_empty",
        "docker",
        "volume_of_a_failed_job",
        "volume_of_a_cancelled_job",
        "volume_of_a_completed_job",
        "volume_of_a_failed_job_status_as_enum",
        "volume_of_a_job_waiting_for_review",
        "unknown_backing_of_a_failed_job",
        "never_started",
    ],
)
def test_git_rebuild_expected_answers_only_for_a_lost_pod_without_a_volume(
    job, expected
):
    assert git_rebuild_expected(job) is expected


@pytest.mark.parametrize(
    ("job", "expected"),
    [
        # The claim of a job that has not ended was replaced by an empty one.
        (_job(binding=VOLUME), True),
        (_job(binding=VOLUME, status="pending_review"), True),
        (_job(binding=VOLUME, as_text=True), True),
        (_job(binding=_ABSENT), True),
        (_job(binding={"backing_id": "unknown"}), True),
        (_job(), True),
        (_job(binding=VOLUME, status="failed"), True),
        # Every other rule stays.
        (_job(binding=VOLUME, backend="vm"), False),
        (_job(binding=VOLUME, status="created"), False),
        (_job(binding=VOLUME, repo_name=_ABSENT), False),
        (_job(binding=VOLUME, repo_name=None), False),
        (_job(binding=VOLUME, repo_name=""), False),
        (_job(binding=VOLUME, workspace=ASLEEP), False),
        (_job(binding=VOLUME, workspace=_ABSENT), False),
        (
            _job(
                binding=VOLUME,
                workspace={
                    key: value
                    for key, value in GONE_POD.items()
                    if key != "_runtime_incarnation"
                },
            ),
            False,
        ),
        (_job(binding=VOLUME, workspace={**GONE_POD, "provisioner": "docker"}), False),
    ],
    ids=[
        "volume_of_a_waiting_job",
        "volume_of_a_job_waiting_for_review",
        "context_as_json_text",
        "no_binding",
        "unknown_backing",
        "lost_pod_without_a_volume",
        "volume_of_a_failed_job",
        "vm_job",
        "never_started",
        "no_repository",
        "repository_null",
        "repository_empty",
        "asleep_takes_the_wake",
        "no_workspace",
        "first_start",
        "docker",
    ],
)
def test_git_rebuild_expected_for_a_lost_volume_skips_only_the_backing_rules(
    job, expected
):
    assert git_rebuild_expected(job, volume_lost=True) is expected
