"""The workspace start-up gate: a workspace runs nothing before its network
policy is seen in force.

A new pod is unfiltered for a moment after its containers start (on k3s the
NetworkPolicy controller follows the pod), and a connection opened then stays
open. Every container workspace pod (job, session, IDE) therefore starts with
``canary-wait``, the driver shim, as its first init container: it reaches the
node-local probe's allow port and is refused its deny port, three rounds in a
row, before the cloud-mount sidecars or the workspace start. Every workspace
tier policy allows the allow port to the probe and nothing allows the deny
port, so only the workspace's own policy, in force, refuses it.

The chart renders the probe and gives the orchestrator the gate as
``WORKSPACE_STARTUP_GATE`` (JSON). The value is empty while the gate is off
and absent with an older chart: then no init container is added. A value that
is present but unreadable starts no workspace at all (fail closed).
"""

from __future__ import annotations

import ipaddress
import json
import logging
import os
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from orchestrator.services.workspace_lifecycle import WorkspaceNetworkUnavailable

logger = logging.getLogger(__name__)

STARTUP_GATE_ENV = "WORKSPACE_STARTUP_GATE"
CONTAINER_NAME = "canary-wait"
SHIM_PATH = "/srw-driver-shim"
#: The shim image's own user (``nonroot`` in the distroless convention).
SHIM_USER = 65532
CONSECUTIVE_ROUNDS = 3
#: The chart's render guard; the readiness budget of a workspace is 120 s, and
#: the check must give up before it so that its own reason is recorded.
MIN_TIMEOUT_SECONDS = 10
MAX_TIMEOUT_SECONDS = 110

#: canary-wait's exit codes and the start-up reason each one records.
EXIT_POLICY_UNENFORCED = 1
EXIT_USAGE = 2
EXIT_GATE_UNREACHABLE = 3
REASON_POLICY_UNENFORCED = "network_policy_unenforced"
REASON_GATE_UNREACHABLE = "network_gate_unreachable"
REASON_BY_EXIT_CODE: Mapping[int, str] = {
    EXIT_POLICY_UNENFORCED: REASON_POLICY_UNENFORCED,
    EXIT_USAGE: "invalid_configuration",
    EXIT_GATE_UNREACHABLE: REASON_GATE_UNREACHABLE,
}
#: The words a job's error and the logs carry; the Cockpit renders its own
#: typed copy from the reason code.
MESSAGE_BY_REASON: Mapping[str, str] = {
    REASON_POLICY_UNENFORCED: (
        "The workspace was not started: the cluster did not enforce its network "
        "policy in time. An administrator must turn on NetworkPolicy enforcement "
        "in the cluster, or set workspace.networkPolicy.startupGate.enabled to "
        "false to run workspaces without this check."
    ),
    REASON_GATE_UNREACHABLE: (
        "The workspace was not started: its network check could not reach the "
        "start-up probe on its node. An administrator should check that the "
        "srw-workspace-gate pods run on every node."
    ),
    "invalid_configuration": (
        "The workspace was not started: its network check was given an invalid "
        "configuration."
    ),
}
# The cluster stopped the container; its exit code says nothing about the policy.
_INFRASTRUCTURE_REASONS = frozenset({"OOMKilled", "Evicted", "ContainerStatusUnknown"})
_MESSAGE_LIMIT = 500


class InvalidWorkspaceStartupGate(ValueError):
    """``WORKSPACE_STARTUP_GATE`` holds something the chart never renders."""


class WorkspaceStartupGateUnavailable(WorkspaceNetworkUnavailable):
    """The gate is on but can't be applied now: its value is unreadable, or
    the probe Service can't be read. No workspace Pod is created, so none
    starts without the check; the caller's own retry tries again."""


@dataclass(frozen=True, slots=True)
class NetworkGateFailure:
    """A workspace Pod that stopped in ``canary-wait``.

    ``message`` is the shim's last output line, for the operator's log only:
    it never reaches a job, a session or the API.
    """

    exit_code: int
    reason_code: str
    message: str

    @property
    def text(self) -> str:
        return MESSAGE_BY_REASON[self.reason_code]


class WorkspaceNetworkGateError(RuntimeError):
    """A workspace Pod's start-up check failed, so the Pod never starts.

    Raised by the legacy readiness wait (the IDE, pinned sessions, and jobs
    while the tracked start-up stage is off); the tracked stage records the
    same failure as a typed start-up attention instead.
    """

    def __init__(self, pod_name: str, failure: NetworkGateFailure) -> None:
        self.pod_name = pod_name
        self.failure = failure
        super().__init__(failure.text)


@dataclass(frozen=True, slots=True)
class WorkspaceStartupGate:
    """The gate as the chart renders it (``srw.workspaceStartupGateJson``)."""

    image: str
    service: str
    allow_port: int
    deny_port: int
    timeout_seconds: int

    @property
    def image_pull_policy(self) -> str:
        """What Kubernetes gives a container that sets none, said explicitly
        (the chart's ``srw.defaultPullPolicy``): a reference by digest (every
        released chart) or a fixed tag is pulled once per node; ``latest`` or
        no tag is pulled on every start, so a node never keeps checking with
        a stale build."""
        if "@" in self.image:
            return "IfNotPresent"
        name = self.image.rsplit("/", 1)[-1]
        tag = name.split(":", 1)[1] if ":" in name else ""
        return "Always" if tag in ("", "latest") else "IfNotPresent"

    def plan_entry(self, cluster_ip: str) -> dict[str, Any]:
        """The ``runtime_policy.network_gate`` entry of a creation plan: every
        value the init container is built from, so the plan digest covers it
        and a recorded plan replays the same container."""
        return {
            "image": self.image,
            "image_pull_policy": self.image_pull_policy,
            "allow": _target(cluster_ip, self.allow_port),
            "deny": _target(cluster_ip, self.deny_port),
            "consecutive": CONSECUTIVE_ROUNDS,
            "timeout_seconds": self.timeout_seconds,
        }


def _target(address: str, port: int) -> str:
    try:
        parsed = ipaddress.ip_address(address)
    except ValueError as exc:
        raise WorkspaceStartupGateUnavailable(
            f"the start-up probe Service has no usable address ({address!r})"
        ) from exc
    host = f"[{parsed}]" if parsed.version == 6 else str(parsed)
    return f"{host}:{port}"


def _port(value: Any, key: str) -> int:
    if type(value) is not int or not 1 <= value <= 65535:
        raise InvalidWorkspaceStartupGate(
            f"{STARTUP_GATE_ENV}.{key} must be a port number, not {value!r}."
        )
    return value


def parse_startup_gate(raw: str | None) -> WorkspaceStartupGate | None:
    """The gate from ``WORKSPACE_STARTUP_GATE``; ``None`` when it is unset or
    empty (the gate is off, or an older chart).

    Raises :class:`InvalidWorkspaceStartupGate` for anything else the chart
    never renders: the caller then creates no workspace, so a broken value
    never starts one without the check.
    """
    text = (raw or "").strip()
    if not text:
        return None
    try:
        value = json.loads(text)
    except ValueError as exc:
        raise InvalidWorkspaceStartupGate(
            f"{STARTUP_GATE_ENV} is not JSON: {exc}"
        ) from None
    expected = {"image", "service", "allow_port", "deny_port", "timeout_seconds"}
    if not isinstance(value, dict) or set(value) != expected:
        raise InvalidWorkspaceStartupGate(
            f"{STARTUP_GATE_ENV} must be an object with exactly the keys "
            f"{', '.join(sorted(expected))}."
        )
    for key in ("image", "service"):
        if not isinstance(value[key], str) or not value[key].strip():
            raise InvalidWorkspaceStartupGate(
                f"{STARTUP_GATE_ENV}.{key} must be a non-empty string."
            )
    allow = _port(value["allow_port"], "allow_port")
    deny = _port(value["deny_port"], "deny_port")
    if allow == deny:
        raise InvalidWorkspaceStartupGate(
            f"{STARTUP_GATE_ENV} names the same port twice; the check needs an "
            "allowed and a refused port."
        )
    timeout = value["timeout_seconds"]
    if (
        type(timeout) is not int
        or not MIN_TIMEOUT_SECONDS <= timeout <= MAX_TIMEOUT_SECONDS
    ):
        raise InvalidWorkspaceStartupGate(
            f"{STARTUP_GATE_ENV}.timeout_seconds must be {MIN_TIMEOUT_SECONDS} "
            f"to {MAX_TIMEOUT_SECONDS}, not {timeout!r}."
        )
    return WorkspaceStartupGate(
        image=value["image"].strip(),
        service=value["service"].strip(),
        allow_port=allow,
        deny_port=deny,
        timeout_seconds=timeout,
    )


def startup_gate_from_env(
    environ: Mapping[str, str] | None = None,
) -> WorkspaceStartupGate | None:
    env = os.environ if environ is None else environ
    return parse_startup_gate(env.get(STARTUP_GATE_ENV))


_SHIM_SECURITY: Mapping[str, Any] = {
    "allowPrivilegeEscalation": False,
    "privileged": False,
    "capabilities": {"drop": ["ALL"]},
    "readOnlyRootFilesystem": True,
    "runAsNonRoot": True,
    "runAsUser": SHIM_USER,
    "runAsGroup": SHIM_USER,
    # Its own profile: the workspace pod's may be Unconfined for FUSE.
    "seccompProfile": {"type": "RuntimeDefault"},
}
# No ephemeral-storage limit: a Pod's limit is the larger of its containers'
# sum and its largest init container's, and the workspace sets none, so this
# one would cap the whole Pod's disk and get it evicted. It writes nothing.
_SHIM_RESOURCES: Mapping[str, Any] = {
    "requests": {"cpu": "10m", "memory": "16Mi", "ephemeral-storage": "16Mi"},
    "limits": {"cpu": "100m", "memory": "32Mi"},
}


def canary_wait_container(entry: Mapping[str, Any]) -> dict[str, Any]:
    """The init container a plan's ``network_gate`` entry stands for.

    No mounts and no environment: it reads nothing of the workspace and
    holds no credential. The address is the probe Service's ClusterIP, so
    neither the cluster resolver nor the workspace's search list is involved.
    """
    return {
        "name": CONTAINER_NAME,
        "image": str(entry["image"]),
        "imagePullPolicy": str(entry["image_pull_policy"]),
        "command": [SHIM_PATH],
        "args": [
            "canary-wait",
            "--allow",
            str(entry["allow"]),
            "--deny",
            str(entry["deny"]),
            "--consecutive",
            str(int(entry["consecutive"])),
            "--timeout",
            f"{int(entry['timeout_seconds'])}s",
        ],
        "resources": deepcopy(dict(_SHIM_RESOURCES)),
        "securityContext": deepcopy(dict(_SHIM_SECURITY)),
        # Its last log line (why the wait gave up) becomes the termination
        # message the orchestrator logs with the pod.
        "terminationMessagePolicy": "FallbackToLogsOnError",
    }


def _field(resource: Any, snake: str, camel: str | None = None) -> Any:
    if isinstance(resource, dict):
        return resource.get(camel or snake)
    return getattr(resource, snake, None)


def _gate_status(pod: Any) -> Any | None:
    """The status of the Pod's own ``canary-wait``: declared first among its
    init containers, run to completion (not a restartable sidecar), and
    reported exactly once."""
    spec = getattr(pod, "spec", None)
    declared = getattr(spec, "init_containers", None)
    if not isinstance(declared, (list, tuple)) or not declared:
        return None
    first = declared[0]
    if (
        _field(first, "name") != CONTAINER_NAME
        or _field(first, "restart_policy", "restartPolicy") is not None
        or sum(1 for item in declared if _field(item, "name") == CONTAINER_NAME) != 1
    ):
        return None
    statuses = getattr(getattr(pod, "status", None), "init_container_statuses", None)
    if not isinstance(statuses, (list, tuple)):
        return None
    matches = [item for item in statuses if _field(item, "name") == CONTAINER_NAME]
    return matches[0] if len(matches) == 1 else None


def _terminated_once(status: Any) -> Any | None:
    terminated = getattr(getattr(status, "state", None), "terminated", None)
    if (
        terminated is None
        or getattr(status, "restart_count", None) != 0
        or not _field(status, "container_id", "containerID")
        or type(getattr(terminated, "exit_code", None)) is not int
    ):
        return None
    return terminated


def _last_line(message: Any) -> str:
    lines = [line.strip() for line in str(message or "").splitlines()]
    lines = [line for line in lines if line]
    return lines[-1][:_MESSAGE_LIMIT] if lines else ""


def network_gate_failure(pod: Any) -> NetworkGateFailure | None:
    """Classify a Pod that stopped in its start-up check, or ``None``.

    The shape measured on k3s (v1.31) for a ``restartPolicy: Never`` Pod whose
    first init container exited non-zero: phase ``Failed``, no Ready
    condition that is True, ``canary-wait`` terminated once with its exit
    code and a container ID, and every regular container never started
    (``PodInitializing``). Exit 1 is a deny target that stayed reachable
    (the cluster enforces nothing), 3 an allow target that did not answer
    (the probe is unreachable), 2 a usage error. Any other exit, or a
    container the cluster stopped (out of memory, evicted), is not the
    check's verdict and keeps the readiness-deadline path.
    """
    spec = getattr(pod, "spec", None)
    status = getattr(pod, "status", None)
    if (
        getattr(status, "phase", None) != "Failed"
        or getattr(spec, "restart_policy", None) != "Never"
        or not getattr(spec, "node_name", None)
        or getattr(status, "reason", None) == "Evicted"
        or any(
            getattr(condition, "type", None) == "Ready"
            and getattr(condition, "status", None) == "True"
            for condition in (getattr(status, "conditions", None) or ())
        )
    ):
        return None
    gate = _gate_status(pod)
    terminated = _terminated_once(gate) if gate is not None else None
    if terminated is None:
        return None
    reason = REASON_BY_EXIT_CODE.get(terminated.exit_code)
    if (
        reason is None
        or str(getattr(terminated, "reason", None) or "") in _INFRASTRUCTURE_REASONS
    ):
        return None
    for container in getattr(status, "container_statuses", None) or ():
        state = getattr(container, "state", None)
        if (
            getattr(state, "running", None) is not None
            or getattr(state, "terminated", None) is not None
        ):
            return None
    return NetworkGateFailure(
        exit_code=terminated.exit_code,
        reason_code=reason,
        message=_last_line(getattr(terminated, "message", None)),
    )


def network_gate_passed_at(pod: Any) -> datetime | None:
    """When this Pod's ``canary-wait`` saw its network policy in force: its
    ``finishedAt`` after exit 0, or ``None`` for a Pod without the check."""
    gate = _gate_status(pod)
    terminated = _terminated_once(gate) if gate is not None else None
    if terminated is None or terminated.exit_code != 0:
        return None
    finished = getattr(terminated, "finished_at", None)
    if (
        not isinstance(finished, datetime)
        or finished.tzinfo is None
        or finished.utcoffset() is None
    ):
        return None
    return finished


def log_network_gate_failure(pod_name: str, failure: NetworkGateFailure) -> None:
    logger.warning(
        "Workspace Pod %s did not pass its network start-up check (exit %d, %s): %s",
        pod_name,
        failure.exit_code,
        failure.reason_code,
        failure.message or "no output",
    )
