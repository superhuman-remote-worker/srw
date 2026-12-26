"""Public job and shared thread projection compatibility at the read boundary."""

from copy import deepcopy
import json
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call
from uuid import UUID

import pytest

from orchestrator.security.access import redact_config_override
from orchestrator.services import job_projection as projection
from orchestrator.services.cloud.handles import SessionFolderHandle


def redact(job):
    return projection.redact_job_config_override(
        job,
        vm_mode=lambda: "external",
        runtime_incarnation_key="_runtime_incarnation",
        redact_config_override=redact_config_override,
    )


def test_retirement_wait_is_visible_without_exposing_endpoint_or_promoting_job():
    source = {
        "id": "job",
        "status": "created",
        "error_message": None,
        "config_override": {"workspace": {"backend": "vm"}},
        "context": {
            "vm": {
                "status": "retiring_process_zero",
                "retirement_last_result": "process_zero_unproven",
                "ssh_host": "10.42.3.220",
            }
        },
    }
    result = redact(source)
    assert "cleanup" in result["error_message"].lower()
    assert "stopped" in result["error_message"]
    assert result["status"] == "created"
    assert "10.42.3.220" not in json.dumps(result)
    assert source["error_message"] is None


def test_retirement_diagnostic_preserves_a_jobs_existing_failure():
    result = redact(
        {
            "status": "failed",
            "error_message": "Original failure",
            "context": {"vm": {"status": "retiring_process_zero"}},
        }
    )
    assert result["error_message"] == "Original failure"


@pytest.mark.parametrize(
    "reason",
    ["vm_phase_unproven", "vm_phase_identity_conflict", "private-controller-body"],
)
def test_vm_phase_attention_is_visible_and_coordinate_free(reason):
    source = {
        "status": "created",
        "context": {
            "vm": {
                "status": "provisioning",
                "provisioning_attention_reason": reason,
                "ssh_host": "synthetic-private",
            }
        },
    }
    result = redact(source)
    assert "attention" in result["error_message"].lower()
    assert "retained" in result["error_message"].lower()
    assert result["status"] == "created"
    assert "synthetic-private" not in json.dumps(result)
    assert "private-controller-body" not in json.dumps(result)


def test_stalled_rootdisk_message_uses_configured_active_progress_budget(monkeypatch):
    from tests.test_dispatch_guards import phase_context
    from tests.test_vm_provisioning_phases import evidence

    monkeypatch.setenv("VM_ROOTDISK_STALL_TIMEOUT_S", "5000")
    monkeypatch.setattr(projection.time, "time", lambda: 3000.0)
    source = {"status": "created", "context": {"vm": phase_context(evidence())}}
    assert redact(source).get("error_message") is None
    monkeypatch.setenv("VM_ROOTDISK_STALL_TIMEOUT_S", "2700")
    result = redact(source)
    assert "disk preparation" in result["error_message"].lower()
    assert "retained" in result["error_message"].lower()


def test_vm_phase_attention_does_not_override_cleanup_or_existing_error():
    source = {
        "status": "created",
        "context": {
            "vm": {
                "status": "retiring_process_zero",
                "provisioning_attention_reason": "vm_phase_unproven",
            }
        },
    }
    assert "cleanup" in redact(source)["error_message"].lower()
    source["error_message"] = "Specific existing failure"
    assert redact(source)["error_message"] == "Specific existing failure"


def test_query_failure_is_visible_even_with_an_expired_previous_boot_clock():
    from tests.test_dispatch_guards import phase_context
    from tests.test_vm_provisioning_phases import running

    vm = phase_context(running(), status="query_failed")
    result = redact({"status": "created", "context": {"vm": vm}})
    assert "attention" in result["error_message"].lower()


@pytest.mark.parametrize("job_status", ["created", "paused"])
@pytest.mark.parametrize(
    "vm_status", ["waiting_capacity", "waiting_golden", "waiting_headscale"]
)
def test_a_waiting_job_says_that_the_vm_controller_cannot_be_reached(
    job_status, vm_status
):
    vm = {
        "status": vm_status,
        "creation_observation": {
            "outcome": "transport_unknown",
            "request_id": "synthetic-private",
        },
    }
    source = {"status": job_status, "context": {"vm": vm}}
    result = redact(source)
    assert result["error_message"] == (
        "The VM controller cannot be reached. The job keeps waiting and tries again."
    )
    assert result["status"] == job_status
    assert "synthetic-private" not in json.dumps(result)

    # The next answered poll takes it back.
    vm["creation_observation"] = {"outcome": "observed"}
    assert redact(source).get("error_message") is None


@pytest.mark.parametrize(
    "vm",
    [
        {"status": "waiting_capacity", "creation_observation": None},
        {"status": "waiting_capacity", "creation_observation": "transport_unknown"},
        {"status": "waiting_capacity"},
        # An ambiguous create that failed, or one that waits for its preparation.
        {
            "status": "failed",
            "creation_observation": {"outcome": "transport_unknown"},
        },
        {
            "status": "waiting_preparation",
            "creation_observation": {"outcome": "transport_unknown"},
        },
    ],
)
def test_other_vm_waits_do_not_name_the_controller(vm):
    assert projection.vm_provisioning_message(vm) is None


def test_ready_identity_conflict_is_visible_after_initialization_completed():
    result = redact(
        {
            "status": "created",
            "context": {
                "vm": {
                    "status": "ready",
                    "initialization_started_at": 100,
                    "provisioning_attention_reason": "vm_phase_identity_conflict",
                }
            },
        }
    )
    assert "attention" in result["error_message"].lower()


def test_pending_delete_admission_remains_visible_after_delete_acceptance():
    result = redact(
        {
            "status": "created",
            "error_message": None,
            "context": {
                "vm": {"status": "deleted", "retirement_cleanup_pending": True}
            },
        }
    )
    assert result["error_message"] is not None
    assert "cleanup" in result["error_message"].lower()


def test_workspace_recovery_projection_is_coordinate_free_and_redacts_diagnostics():
    operation_id = "11111111-2222-4333-8444-555555555555"
    source = {
        "id": "job",
        "_workspace_recovery": {
            "operation_id": operation_id,
            "state": "paused_attention",
            "reason_code": "prior_runtime_unfenced",
            "started_at": "2026-09-16T08:00:00+00:00",
            "deadline_at": "2026-09-16T08:15:00+00:00",
            "next_check_at": None,
            "cleanup_pending": True,
            "canonical_owner": True,
            "private_endpoint": "10.0.0.9",
            "latest_diagnostic": {"controller_error": "synthetic-private"},
        },
    }

    result = redact(source)

    assert result["workspace_recovery"] == {
        "operation_id": operation_id,
        "state": "paused_attention",
        "reason_code": "prior_runtime_unfenced",
        "message": "Previous workspace execution could not be proven stopped.",
        "started_at": "2026-09-16T08:00:00+00:00",
        "deadline_at": "2026-09-16T08:15:00+00:00",
        "next_check_at": None,
        "retryable": True,
        "cleanup_pending": True,
    }
    assert "_workspace_recovery" not in result
    assert "10.0.0.9" not in json.dumps(result)
    assert "synthetic-private" not in json.dumps(result)


def test_workspace_recovery_projection_rejects_unknown_reason_and_shape():
    assert (
        projection.workspace_recovery_projection(
            {"_workspace_recovery": {"reason_code": "raw_controller_failure"}}
        )
        is None
    )
    assert (
        projection.workspace_recovery_projection({"_workspace_recovery": "not-json"})
        is None
    )


@pytest.mark.parametrize(
    ("canonical_owner", "retryable"),
    [(True, True), (False, False), (None, False)],
)
def test_paused_recovery_is_retryable_only_for_canonical_owner(
    canonical_owner, retryable
):
    raw = {
        "operation_id": "11111111-2222-4333-8444-555555555555",
        "state": "paused_attention",
        "reason_code": "prior_runtime_unfenced",
        "started_at": "2026-09-16T08:00:00+00:00",
        "deadline_at": "2026-09-16T08:15:00+00:00",
        "canonical_owner": canonical_owner,
    }

    result = projection.workspace_recovery_projection({"_workspace_recovery": raw})

    assert result is not None
    assert result["retryable"] is retryable
    assert "canonical_owner" not in result


@pytest.mark.parametrize("as_text", [False, True])
def test_job_projection_preserves_shape_extensions_and_input(as_text):
    context = {
        "vm": {"ssh_host": "synthetic-private"},
        "workspace_container": {"pod_name": "synthetic-private"},
        "_workspace_contract": {"private": "synthetic-private"},
        "_workspace_dispatch_authority": {"private": "synthetic-private"},
        "workspace_runtime": {"private": "synthetic-private"},
        "workspace_backend": "vm",
        "ordinary": {"nested": [1, None]},
    }
    config = {
        "llm": {"model": "test-model", "api_key": "synthetic-private"},
        "workspace": {
            "backend": "remote",
            "remote": {"host": "synthetic-private"},
            "mounts": [{"name": "safe", "rclone_spec": "synthetic-private"}],
        },
        "extension": {"nested": True},
    }
    source = {
        "id": "job",
        "context": json.dumps(context) if as_text else context,
        "config_override": json.dumps(config) if as_text else config,
        "workspace_contract": {"state": "ready", "extension": "retained"},
        "workspace_idle_episode": {"runtime_identity": "synthetic-private"},
        "workspace_idle_revision": 7,
        "response_extension": {"id": UUID(int=7), "nullable": None},
    }
    before = deepcopy(source)

    result = redact(source)

    assert source == before
    assert result is not source
    assert "synthetic-private" not in repr(result)
    assert "workspace_idle_episode" not in result
    assert "workspace_idle_revision" not in result
    assert result["response_extension"] == before["response_extension"]
    assert result["workspace_contract"] == before["workspace_contract"]
    assert isinstance(result["context"], str if as_text else dict)
    assert isinstance(result["config_override"], str if as_text else dict)
    assert (json.loads(result["context"]) if as_text else result["context"]) == {
        "ordinary": {"nested": [1, None]}
    }
    public_config = (
        json.loads(result["config_override"]) if as_text else result["config_override"]
    )
    assert public_config == {
        "llm": {"model": "test-model"},
        "workspace": {"backend": "remote", "mounts": [{"name": "safe"}]},
        "extension": {"nested": True},
    }


# Synthetic, never real.
ERROR_TOKEN = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b"
RAW_ERROR = (
    f"fatal: unable to access 'https://oauth2:{ERROR_TOKEN}@gitea.local/o/r.git/': 403"
)
SHOWN_ERROR = "fatal: unable to access 'https://[REDACTED]@gitea.local/o/r.git/': 403"


@pytest.mark.parametrize("as_text", [False, True])
def test_the_error_of_a_job_comes_back_without_a_credential_in_it(as_text):
    """The same text stands in the structured error and in the records the
    server keeps of a pause, a hold and a trip: one answer, one rule."""
    details = {"type": "delivery_failed", "message": RAW_ERROR, "resume": False}
    records = {
        "infra_transient": {"attempts": 2, "last_error": RAW_ERROR},
        "_operator_pause_hold": {
            "source": "workspace_recovery_unavailable",
            "attention": {"detail": RAW_ERROR, "recovery_attempts": 3},
        },
        "_lease_recovery_last_trip": {
            "error_message": RAW_ERROR,
            "error_details": details,
        },
        "last_freeze_data": {"freeze_type": "llm_outage", "error_summary": RAW_ERROR},
        "job_outbox": {"outcome": "failed", "detail": RAW_ERROR},
    }
    freeze = {"freeze_type": "infra_transient", "last_error": RAW_ERROR, "attempts": 2}
    context = {"instructions": "Use password: hunter2 in the demo", **records}
    source = {
        "status": "failed",
        "error_message": RAW_ERROR,
        "error_details": json.dumps(details) if as_text else details,
        "freeze_data": json.dumps(freeze) if as_text else freeze,
        "context": json.dumps(context) if as_text else context,
        "workspace_contract": {"state": "ready"},
    }
    before = deepcopy(source)

    result = redact(source)

    assert source == before, "the stored value stays as it is"
    assert ERROR_TOKEN not in repr(result)
    assert result["error_message"] == SHOWN_ERROR
    assert isinstance(result["error_details"], str if as_text else dict)
    shown = result["error_details"]
    assert (json.loads(shown) if as_text else shown) == {
        **details,
        "message": SHOWN_ERROR,
    }
    shown = result["freeze_data"]
    assert (json.loads(shown) if as_text else shown) == {
        **freeze,
        "last_error": SHOWN_ERROR,
    }
    public = json.loads(result["context"]) if as_text else result["context"]
    assert public == json.loads(json.dumps(context).replace(RAW_ERROR, SHOWN_ERROR))


@pytest.mark.parametrize("error", [None, "", "Workspace ran out of memory (4 GiB)."])
def test_an_error_without_a_credential_comes_back_as_it_is(error):
    source = {"status": "failed", "error_message": error, "error_details": None}

    result = redact(source)

    assert result["error_message"] == error
    assert result["error_details"] is None


@pytest.mark.parametrize("config", [None, {"llm": {"model": "m"}}])
@pytest.mark.parametrize("as_text", [False, True])
def test_a_legacy_git_remote_comes_back_without_its_password(as_text, config):
    context = {
        "git_remote_url": "http://srw:synthetic-pw@srw-gitea:3000/srw/job.git",
        "ordinary": {"urls": ["https://u:synthetic-pw@h/p?q=1", "ssh://alias/r.git"]},
    }
    source = {
        "context": json.dumps(context) if as_text else context,
        "config_override": config,
    }
    before = deepcopy(source)

    result = redact(source)

    assert source == before
    assert isinstance(result["context"], str if as_text else dict)
    assert (json.loads(result["context"]) if as_text else result["context"]) == {
        "git_remote_url": "http://srw-gitea:3000/srw/job.git",
        "ordinary": {"urls": ["https://h/p?q=1", "ssh://alias/r.git"]},
    }


def test_a_model_address_in_the_override_comes_back_without_its_password():
    result = redact({"config_override": {"llm": {"base_url": "https://u:pw@llm/v1"}}})
    assert result["config_override"] == {"llm": {"base_url": "https://llm/v1"}}


@pytest.mark.parametrize("override", [None, {"llm": {"model": "m"}}])
@pytest.mark.parametrize("as_text", [False, True])
def test_the_frozen_configuration_comes_back_without_credentials(as_text, override):
    """An agent that froze its own configuration left the delivered keys in it."""
    public_agent = {
        "phases": True,
        "llm": {"model": "test-model", "base_url": "https://llm/v1"},
        "auxiliary": {"model": "aux-model"},
        "memory": {"reranker": {"model": "rerank-model"}},
        "env_keys": {"EMBEDDING_MODEL": "embed-model"},
        "workspace": {"backend": "remote"},
        "_model_notices": [{"slot": "llm", "skipped": "other"}],
    }
    frozen = {"agent": deepcopy(public_agent), "prompts": {"persona": "You are kind."}}
    agent = frozen["agent"]
    agent["llm"]["base_url"] = "https://u:synthetic-private@llm/v1"
    agent["llm"]["tls_pinned_cert"] = "synthetic-private"
    agent["auxiliary"]["api_key"] = "synthetic-private"
    agent["memory"]["reranker"]["api_key"] = "synthetic-private"
    agent["env_keys"]["EMBEDDING_API_KEY"] = "synthetic-private"
    agent["workspace"]["remote"] = {"host": "synthetic-private"}
    source = {
        "config_override": override,
        "resolved_config": json.dumps(frozen) if as_text else frozen,
    }
    before = deepcopy(source)

    result = redact(source)

    assert source == before
    assert isinstance(result["resolved_config"], str if as_text else dict)
    public = result["resolved_config"]
    assert (json.loads(public) if as_text else public) == {
        "agent": public_agent,
        "prompts": {"persona": "You are kind."},
    }
    assert "synthetic-private" not in repr(result)


def test_a_job_without_a_readable_frozen_configuration():
    assert redact({"resolved_config": "{invalid"})["resolved_config"] is None
    assert redact({"resolved_config": None})["resolved_config"] is None
    assert "resolved_config" not in redact({})


RELEASED_POD_UID = "3f0c9a52-7d4e-4b1a-9c55-0a6f2e8d1b77"
RELEASED_HOST_KEY = "SHA256:release-record-host-key"
SUSPENDED_AT = "2026-12-02T01:02:00.512301+00:00"
HELD_AT = "2026-12-02T03:10:00+00:00"
#: What the provisioner writes once it created the job's Pod (PostgresDB's
#: creation of a job's container workspace: ``context["_workspace_binding"]``).
RELEASED_BINDING = {
    "generation": "2d3e4f5a-6b7c-4d8e-9f0a-1b2c3d4e5f6a",
    "kind": "remote",
    "backing_id": f"k8s-pod:agent-workspaces:{RELEASED_POD_UID}",
    "ssh_host_key_fingerprint": RELEASED_HOST_KEY,
}
IDE_POD_UID = "6e5d4c3b-2a19-4087-9f6e-5d4c3b2a1908"
IDE_RESERVATION_ID = "7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2918"
IDE_HOST_KEY = "SHA256:ide-pod-host-key"
IDE_POD_IP = "10.42.3.17"
#: A Kubernetes IDE once its Pod is ready: the creation's reservation and
#: claim, then the Pod's UID, host key and address
#: (``ContainerProvisioner``'s IDE Pod, ``merge_ide_session_context``).
IDE_SESSION = {
    "status": "active",
    "restore_type": "k8s_container",
    "code_server_url": "https://ide.invalid",
    "started_at": "2026-12-02T04:30:00+00:00",
    "_creation_reservation_id": IDE_RESERVATION_ID,
    "_creation_claim_token": "9",
    "_runtime_incarnation": IDE_POD_UID,
    "ssh_host_key_fingerprint": IDE_HOST_KEY,
    "pod_ip": IDE_POD_IP,
}


def released_job(*, as_text=False, **context):
    """A job whose waiting workspace a release put to sleep, as its row reads
    after the settle (tests/test_container_idle_release_real_postgres.py)."""
    record = {
        "release_id": "0d7c1f3e-2b9a-4f6e-8a41-5c3d2e1f0a9b",
        "phase": "released",
        "wait_status": "pending_review",
        "episode_id": "6a2b4c8d-1e3f-4a5b-9c7d-8e0f1a2b3c4d",
        "episode_revision": 3,
        "runtime_incarnation": RELEASED_POD_UID,
        "workspace_generation": "9b8a7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d",
        "ssh_host_key_fingerprint": RELEASED_HOST_KEY,
        "recorded_at": "2026-12-02T01:00:00+00:00",
        "snapshot": {
            "checksum_sha256": "a" * 64,
            "size_compressed_bytes": 4096,
            "created_at": "2026-12-02T01:01:00+00:00",
        },
    }
    full = {
        "workspace_container": {
            "status": "suspended",
            "provisioner": "k8s",
            "_runtime_incarnation": RELEASED_POD_UID,
            "_creation_reservation_id": "5e4d3c2b-1a09-4f8e-9d7c-6b5a4f3e2d1c",
            "_creation_claim_token": "7",
            "pod_name": None,
            "namespace": "agent-workspaces",
            "pod_ip": None,
            "host": "10.42.0.31",
            "port": 30022,
            "_canvas_workspace_generation": "1b2c3d4e-5f60-4a7b-8c9d-0e1f2a3b4c5d",
            "host_key_fingerprint": RELEASED_HOST_KEY,
            "_snapshot_restore_required": True,
            "suspended_at": SUSPENDED_AT,
        },
        "snapshot": {
            "status": "available",
            "source_type": "pod",
            "created_at": "2026-12-02T01:01:00+00:00",
            "size_compressed_bytes": 4096,
            "phase_number": None,
            "checksum_sha256": "a" * 64,
        },
        "idle_release": record,
        "last_idle_release": {
            **record,
            "outcome": "released",
            "reason": "ok",
            "finished_at": "2026-12-02T01:02:01+00:00",
            "durations_ms": {"quiesce": 900, "capture": 1000, "verify": 300},
        },
        "ordinary": "kept",
        **context,
    }
    return {
        "id": "7c6b5a49-3827-4615-8f4e-3d2c1b0a9f8e",
        "status": "pending_review",
        "workspace_idle_episode": None,
        "workspace_idle_revision": 2,
        "updated_at": "2026-12-02T04:00:00+00:00",
        "context": json.dumps(full) if as_text else full,
    }


@pytest.mark.parametrize("as_text", [False, True])
def test_public_job_carries_the_container_lifecycle_view(as_text):
    result = redact(released_job(as_text=as_text))

    assert result["workspace_lifecycle"] == {
        "state": "suspended",
        "since": SUSPENDED_AT,
        "reason_code": None,
        "idle_expires_at": None,
        "next_retry_at": None,
    }


@pytest.mark.parametrize("as_text", [False, True])
def test_release_and_restore_records_are_not_public(as_text):
    # The restore failed at the attempt limit after the release. A real row
    # also carries the binding, which names the Pod and its host key too.
    source = released_job(
        as_text=as_text,
        _workspace_binding=RELEASED_BINDING,
        workspace_restore={
            "attempts": 4,
            "held": True,
            "held_at": HELD_AT,
            "last_error": "snapshot store unavailable",
            "notice_pending": False,
            "notice_id": "2e3f4a5b-6c7d-4e8f-9a0b-1c2d3e4f5a6b",
            "source": "snapshot",
        },
    )

    result = redact(source)

    public = json.loads(result["context"]) if as_text else result["context"]
    assert "idle_release" not in public
    assert "last_idle_release" not in public
    assert "workspace_restore" not in public
    assert public["ordinary"] == "kept"
    assert result["workspace_lifecycle"] == {
        "state": "wake_held",
        "since": HELD_AT,
        "reason_code": "snapshot_store_unavailable",
        "idle_expires_at": None,
        "next_retry_at": None,
    }
    text = json.dumps(result, default=str)
    assert RELEASED_POD_UID not in text
    assert RELEASED_HOST_KEY not in text


@pytest.mark.parametrize("as_text", [False, True])
def test_the_public_job_carries_no_workspace_binding(as_text):
    # Every server reader reads the binding from the stored row; the owner
    # reads workspace_contract and workspace_lifecycle.
    source = released_job(as_text=as_text, _workspace_binding=RELEASED_BINDING)
    stored = deepcopy(source)

    result = redact(source)

    assert source == stored
    public = json.loads(result["context"]) if as_text else result["context"]
    assert public == {
        "snapshot": released_job()["context"]["snapshot"],
        "ordinary": "kept",
    }
    text = json.dumps(result, default=str)
    assert RELEASED_POD_UID not in text
    assert RELEASED_HOST_KEY not in text


CAPTURE_TOKEN = "c" * 32
CAPTURE_STARTED_AT = "2026-12-09T08:00:00+00:00"


def capturing_snapshot():
    """A snapshot record while a capture runs: the earlier snapshot's fields,
    and the capture's own token and start."""
    return {
        **released_job()["context"]["snapshot"],
        "status": "capturing",
        "capture_token": CAPTURE_TOKEN,
        "capture_started_at": CAPTURE_STARTED_AT,
    }


def public_snapshot():
    snapshot = capturing_snapshot()
    del snapshot["capture_token"], snapshot["capture_started_at"]
    return snapshot


@pytest.mark.parametrize("as_text", [False, True])
def test_the_public_job_snapshot_carries_no_capture_token(as_text):
    # The token and the start are for the capture's own writes and for people
    # reading the database; the job's row keeps them.
    source = released_job(as_text=as_text, snapshot=capturing_snapshot())
    stored = deepcopy(source)

    result = redact(source)

    assert source == stored
    public = json.loads(result["context"]) if as_text else result["context"]
    assert public["snapshot"] == public_snapshot()
    text = json.dumps(result, default=str)
    assert CAPTURE_TOKEN not in text
    assert CAPTURE_STARTED_AT not in text


@pytest.mark.parametrize("as_text", [False, True])
def test_the_public_session_snapshot_carries_no_capture_token(as_text):
    from orchestrator.services.thread_projection import redact_thread_metadata

    metadata = {"snapshot": capturing_snapshot(), "ordinary": "kept"}
    thread = {
        "id": "4b3a2918-0f7e-4d6c-9b5a-4e3d2c1b0a9f",
        "status": "active",
        "metadata": json.dumps(metadata) if as_text else metadata,
    }
    stored = deepcopy(thread)

    result = redact_thread_metadata(thread)

    assert thread == stored
    assert result["metadata"] == {"snapshot": public_snapshot(), "ordinary": "kept"}
    text = json.dumps(result, default=str)
    assert CAPTURE_TOKEN not in text
    assert CAPTURE_STARTED_AT not in text


@pytest.mark.parametrize("as_text", [False, True])
def test_the_public_job_carries_no_ide_session_record(as_text):
    # The Cockpit, the CLI and the MCP server read the IDE's state from
    # GET /api/jobs/{id}/ide; the record is the server's.
    source = released_job(as_text=as_text, ide_session=IDE_SESSION)

    result = redact(source)

    public = json.loads(result["context"]) if as_text else result["context"]
    assert "ide_session" not in public
    assert public["ordinary"] == "kept"
    text = json.dumps(result, default=str)
    for identity in (IDE_POD_UID, IDE_RESERVATION_ID, IDE_HOST_KEY, IDE_POD_IP):
        assert identity not in text


@pytest.mark.parametrize("as_text", [False, True])
def test_the_public_job_hides_the_ide_restore_record(as_text):
    # The IDE's own Pod gave up: its record is internal like the workspace's,
    # and it is not the workspace's hold.
    source = released_job(
        as_text=as_text,
        ide_restore={
            "attempts": 5,
            "held": True,
            "held_at": HELD_AT,
            "last_error": "IDE restore failed",
        },
    )

    result = redact(source)

    public = json.loads(result["context"]) if as_text else result["context"]
    assert "ide_restore" not in public
    assert public["ordinary"] == "kept"
    assert result["workspace_lifecycle"]["state"] == "suspended"


def test_a_list_row_keeps_the_view_query_jobs_computed():
    # A list row carries no context: query_jobs read it before dropping it.
    computed = redact(released_job())["workspace_lifecycle"]
    list_row = {"id": "listed", "status": "pending_review"}

    assert (
        redact({**list_row, "workspace_lifecycle": computed})["workspace_lifecycle"]
        == computed
    )
    assert redact(list_row)["workspace_lifecycle"] is None
    # A row that carries its context is read again, whatever it says.
    stale = {"state": "waking", "since": None}
    assert (
        redact({**released_job(), "workspace_lifecycle": stale})["workspace_lifecycle"]
        == computed
    )


RESTORED_AT = "2026-12-02T05:00:00+00:00"


def _restore(source):
    return {
        "attempts": 0,
        "last_error": None,
        "held": False,
        "held_at": None,
        "restored_at": RESTORED_AT,
        "notice_pending": True,
        "notice_id": "2e3f4a5b-6c7d-4e8f-9a0b-1c2d3e4f5a6b",
        "source": source,
    }


@pytest.mark.parametrize("as_text", [False, True])
@pytest.mark.parametrize(
    ("record", "expected"),
    [
        (_restore("git"), ("git", RESTORED_AT, False)),
        (_restore("git") | {"saved_copy": True}, ("git", RESTORED_AT, True)),
        (_restore("snapshot"), ("snapshot", RESTORED_AT, False)),
        (_restore("kept"), (None, None, False)),
        (None, (None, None, False)),
    ],
    ids=["git", "git_saved", "snapshot", "kept", "no_record"],
)
def test_public_job_says_where_its_workspace_came_from(as_text, record, expected):
    source = released_job(
        as_text=as_text,
        snapshot={"status": "available"},
        **({"workspace_restore": record} if record is not None else {}),
    )

    result = redact(source)

    assert (
        result["workspace_restored_from"],
        result["workspace_restored_at"],
        result["workspace_saved_copy"],
    ) == expected
    public = json.loads(result["context"]) if as_text else result["context"]
    assert "workspace_restore" not in public
    # A list row carries no context: query_jobs read it before dropping it.
    list_row = {
        "id": "listed",
        "status": "pending_review",
        "workspace_restored_from": "git",
        "workspace_restored_at": RESTORED_AT,
    }
    assert (
        redact(list_row)["workspace_restored_from"],
        redact(list_row)["workspace_restored_at"],
    ) == ("git", RESTORED_AT)
    assert "workspace_saved_copy" not in redact(list_row)


VM_STATE = {"state": "warm", "idle_expires_at": "2026-12-02T04:15:00+00:00"}


@pytest.mark.asyncio
@pytest.mark.parametrize("vm_state", [VM_STATE, None])
async def test_vm_lifecycle_state_wins(monkeypatch, vm_state):
    from orchestrator.routers import job_reads as job_reads_router
    from orchestrator.services import job_queries
    from orchestrator.services.job_reads import JobReadDependencies

    row = released_job()
    job_id = row["id"]
    asked = []

    async def read_vm_idle_states(store, *, owner_kind, owner_ids):
        asked.append((owner_kind, list(owner_ids)))
        return {job_id: dict(vm_state)} if vm_state else {}

    async def list_jobs(**_kwargs):
        return {"jobs": [redact(deepcopy(row))]}

    monkeypatch.setattr(job_reads_router, "read_vm_idle_states", read_vm_idle_states)
    monkeypatch.setattr(job_queries, "list_jobs", list_jobs)
    user = {"id": "user", "is_admin": False}
    store = SimpleNamespace(
        container_workspace_creation_views=AsyncMock(return_value={}),
        container_workspace_network_checks=AsyncMock(return_value={}),
    )
    dependencies = SimpleNamespace(
        store=store,
        queries=None,
        reads=JobReadDependencies(
            store=store,
            audit_reader=SimpleNamespace(is_available=False),
            redact_job=redact,
            with_cloud_review_mode=lambda job: job,
            status_filter_values=(),
        ),
        require_approved_user=AsyncMock(return_value=user),
        require_job_access=AsyncMock(return_value=(user, deepcopy(row))),
    )

    detail = await job_reads_router.get_job(object(), job_id, dependencies=dependencies)
    page = await job_reads_router.list_jobs(
        object(),
        status=None,
        origin=None,
        project_id=None,
        has_project=None,
        include_archived_projects=False,
        search=None,
        as_of=None,
        user_id=None,
        limit=100,
        offset=0,
        include_total=True,
        dependencies=dependencies,
    )

    assert asked == [("job", [job_id]), ("job", [job_id])]
    container_view = redact(row)["workspace_lifecycle"]
    assert container_view["state"] == "suspended"
    expected = vm_state or container_view
    assert detail["workspace_lifecycle"] == expected
    assert page["jobs"][0]["workspace_lifecycle"] == expected


@pytest.mark.parametrize("existing", [None, "opaque", {}, {"extension": "old"}])
def test_missing_workspace_state_is_projected_before_private_context_is_removed(
    monkeypatch, existing
):
    context = {"vm": {"status": "ready"}, "ordinary": 3}
    observed = []

    def project_workspace(job, *, vm_mode):
        observed.append((deepcopy(job), vm_mode))
        return {"state": "ready", "assigned_backend": "vm"}

    project = Mock(side_effect=project_workspace)
    monkeypatch.setattr(projection, "workspace_contract_projection", project)
    source = {"workspace_contract": existing, "context": context}

    result = projection.redact_job_config_override(
        source,
        vm_mode=lambda: "same-cluster",
        runtime_incarnation_key="_runtime_incarnation",
        redact_config_override=redact_config_override,
    )

    project.assert_called_once()
    assert observed == [(source, "same-cluster")]
    assert result["context"] == {"ordinary": 3}
    assert result["workspace_contract"] == {"state": "ready", "assigned_backend": "vm"}


def test_existing_workspace_state_including_null_is_not_recomputed(monkeypatch):
    project = Mock(side_effect=AssertionError("must retain stored public projection"))
    monkeypatch.setattr(projection, "workspace_contract_projection", project)
    vm_mode = Mock(side_effect=AssertionError("must not inspect the provisioner"))
    result = projection.redact_job_config_override(
        {"workspace_contract": {"state": None, "unknown": "retained"}},
        vm_mode=vm_mode,
        runtime_incarnation_key="_runtime_incarnation",
        redact_config_override=redact_config_override,
    )
    assert result["workspace_contract"] == {"state": None, "unknown": "retained"}
    assert "config_override" not in result
    project.assert_not_called()
    vm_mode.assert_not_called()


@pytest.mark.parametrize("config", ["opaque secret", "{invalid", ""])
def test_unparseable_config_is_dropped(config):
    assert redact({"config_override": config})["config_override"] is None


@pytest.mark.parametrize(
    "config, expected",
    [
        (None, None),
        ('"scalar"', '"scalar"'),
        ("null", "null"),
        ("[]", "[]"),
        ('[{"api_key":"synthetic-private","extension":3}]', '[{"extension": 3}]'),
        ([{"api_key": "synthetic-private", "extension": 3}], [{"extension": 3}]),
        (17, 17),
    ],
)
def test_nonobject_config_retains_original_redactor_semantics(config, expected):
    assert redact({"config_override": config})["config_override"] == expected


@pytest.mark.parametrize("context", ["opaque", "{invalid", "[]", "null", [], None])
def test_nonobject_context_is_preserved(context):
    assert redact({"context": context})["context"] == context


@pytest.mark.parametrize("field", ["context", "metadata"])
@pytest.mark.parametrize("as_text", [False, True])
def test_nested_workspace_redaction_keeps_thread_fields_and_jsonb_shape(field, as_text):
    private = {
        "_canvas_workspace_generation": "synthetic-private",
        "_runtime_incarnation": "synthetic-private",
        "_docker_workspace_lease_id": "synthetic-private",
        "_docker_workspace_trust_mode": "synthetic-private",
        "_docker_workspace_attested": "synthetic-private",
        "_docker_workspace_host_key_fingerprint": "synthetic-private",
        "quarantine_reason": "synthetic-private",
    }
    value = {
        "vm": {"status": "ready", "extension": 4, **private},
        "workspace_container": {"status": "ready", **private},
        "other": {"_runtime_incarnation": "unrelated"},
    }
    source = {"id": "thread", field: json.dumps(value) if as_text else value}
    before = deepcopy(source)

    result = projection.redact_nested_workspace_state(
        source, field=field, runtime_incarnation_key="_runtime_incarnation"
    )

    assert source == before
    assert result is not source
    assert isinstance(result[field], str if as_text else dict)
    public = json.loads(result[field]) if as_text else result[field]
    assert public == {
        "vm": {"status": "ready", "extension": 4},
        "workspace_container": {"status": "ready"},
        "other": {"_runtime_incarnation": "unrelated"},
    }


@pytest.mark.parametrize(
    "value", [None, [], "opaque", "{invalid", "null", '{"safe": 1}', {"vm": []}]
)
def test_unchanged_nested_projection_keeps_original_record_identity(value):
    source = {"metadata": value}
    assert (
        projection.redact_nested_workspace_state(
            source, field="metadata", runtime_incarnation_key="_runtime_incarnation"
        )
        is source
    )


def test_runtime_identity_key_is_supplied_by_the_application():
    source = {"metadata": {"vm": {"app_runtime_key": "private", "status": "ready"}}}
    assert projection.redact_nested_workspace_state(
        source, field="metadata", runtime_incarnation_key="app_runtime_key"
    ) == {"metadata": {"vm": {"status": "ready"}}}


def backend(name="active", *, initialized=True):
    return SimpleNamespace(
        backend_id=name,
        is_initialized=initialized,
        get_session_folder_browser_url=Mock(return_value=f"https://{name}.test/folder"),
    )


@pytest.mark.parametrize("handle", [None, ""])
def test_absent_export_handle_does_not_resolve_any_backend(handle):
    resolve = Mock(side_effect=AssertionError("no backend needed"))
    assert (
        projection.resolve_exported_folder_url(handle, resolve_backend=resolve) is None
    )
    resolve.assert_not_called()


def test_legacy_export_handle_uses_active_backend():
    active = backend()
    resolve = Mock(return_value=active)
    assert (
        projection.resolve_exported_folder_url("opaque/path", resolve_backend=resolve)
        == "https://active.test/folder"
    )
    resolve.assert_called_once_with(None)
    active.get_session_folder_browser_url.assert_called_once_with(
        SessionFolderHandle(backend="active", native_id="opaque/path")
    )


@pytest.mark.parametrize("initialized", [False, True])
def test_serialized_handle_routes_to_owning_backend(initialized):
    active = backend()
    owning = backend("other", initialized=initialized)
    resolve = Mock(side_effect=[active, owning])
    handle = SessionFolderHandle("other", "opaque", {"extension": 8})

    result = projection.resolve_exported_folder_url(
        handle.to_db(), resolve_backend=resolve
    )

    assert result == ("https://other.test/folder" if initialized else None)
    assert resolve.call_args_list == [call(None), call("other")]
    active.get_session_folder_browser_url.assert_not_called()
    if initialized:
        owning.get_session_folder_browser_url.assert_called_once_with(handle)
    else:
        owning.get_session_folder_browser_url.assert_not_called()


def test_uninitialized_active_backend_does_not_try_handle_backend():
    active = backend(initialized=False)
    resolve = Mock(return_value=active)
    handle = SessionFolderHandle("other", "opaque", {"extension": 8})
    assert (
        projection.resolve_exported_folder_url(handle.to_db(), resolve_backend=resolve)
        is None
    )
    resolve.assert_called_once_with(None)


def test_initial_backend_lookup_failure_is_not_swallowed():
    error = RuntimeError("no active backend")
    with pytest.raises(RuntimeError) as caught:
        projection.resolve_exported_folder_url(
            "opaque", resolve_backend=Mock(side_effect=error)
        )
    assert caught.value is error


def test_secondary_backend_lookup_failure_degrades_to_no_url():
    handle = SessionFolderHandle("other", "opaque", {"extension": 8})
    resolve = Mock(side_effect=[backend(), RuntimeError("owning backend unavailable")])
    assert (
        projection.resolve_exported_folder_url(handle.to_db(), resolve_backend=resolve)
        is None
    )


def test_browser_url_failure_degrades_to_no_url():
    active = backend()
    active.get_session_folder_browser_url.side_effect = ValueError("unusable handle")
    assert (
        projection.resolve_exported_folder_url(
            "opaque", resolve_backend=Mock(return_value=active)
        )
        is None
    )


@pytest.mark.parametrize(
    "project_folder, expected",
    # A read without the context or the checkout column answers from
    # diff_status alone: no diff, the folder affordance.
    [(None, "open_folder"), (False, "open_folder"), (True, "open_folder")],
)
def test_cloud_projection_removes_join_field_and_keeps_extensions(
    project_folder, expected
):
    source = {
        "id": "job",
        "project_has_cloud_folder": project_folder,
        "exported_folder_handle": "opaque",
        "extension": {"nullable": None},
    }
    before = deepcopy(source)
    resolve = Mock(return_value="https://cloud.test/folder")
    result = projection.with_cloud_review_mode(source, resolve_folder_url=resolve)
    assert source == before
    assert result == {
        "id": "job",
        "exported_folder_handle": "opaque",
        "extension": {"nullable": None},
        "cloud_review_mode": expected,
        "exported_folder_url": "https://cloud.test/folder",
    }
    resolve.assert_called_once_with("opaque")


_REVIEWED = {"datasource_id": "d", "access": "reviewed_write_back"}
_READ_ONLY = {"datasource_id": "d", "access": "read_only"}


@pytest.mark.parametrize(
    "job, has_folder, expected",
    [
        # A captured diff is reviewed, whatever else the job says.
        ({"diff_status": "pending"}, False, "diff"),
        ({"diff_status": "accepted", "context": {}}, True, "diff"),
        # A checkout at reviewed write-back may still bring one.
        ({"context": {"cloud_checkout": _REVIEWED}}, True, "diff"),
        ({"context": json.dumps({"cloud_checkout": _REVIEWED})}, True, "diff"),
        ({"cloud_checkout": json.dumps(_REVIEWED)}, True, "diff"),
        # A read-only copy never does: its outbox is the delivery.
        (
            {
                "context": {"cloud_checkout": _READ_ONLY},
                "cloud_diff_baseline_commit": "b",
            },
            True,
            "open_folder",
        ),
        ({"cloud_checkout": _READ_ONLY}, True, "open_folder"),
        # An older job: no checkout key, a baseline, a project with a folder.
        ({"context": {}, "cloud_diff_baseline_commit": "b"}, True, "diff"),
        ({"cloud_checkout": None, "cloud_diff_baseline_commit": "b"}, True, "diff"),
        ({"context": {}, "cloud_diff_baseline_commit": "b"}, False, "open_folder"),
        ({"context": {}}, True, "open_folder"),
        # Without the context or the column, only diff_status speaks.
        ({"cloud_diff_baseline_commit": "b"}, True, "open_folder"),
    ],
)
def test_review_mode_follows_the_checkout(job, has_folder, expected):
    assert projection.cloud_review_mode(job, has_cloud_folder=has_folder) == expected


def test_the_checkout_column_never_leaves_over_rest():
    result = projection.with_cloud_review_mode(
        {"id": "job", "project_has_cloud_folder": True, "cloud_checkout": None},
        resolve_folder_url=Mock(return_value=None),
    )
    assert "cloud_checkout" not in result
    assert "project_has_cloud_folder" not in result


def test_importing_the_projection_does_not_load_the_restore_machinery():
    # The projection shows a job's workspace state; it must not pull in the
    # restore (provisioner, SSH, snapshot service) to do it.
    checked = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys; import orchestrator.services.job_projection; "
            "loaded = [name for name in ('orchestrator.services.workspace_suspension', "
            "'orchestrator.services.job_workspace_wake') if name in sys.modules]; "
            "assert not loaded, loaded",
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert checked.returncode == 0, checked.stderr
