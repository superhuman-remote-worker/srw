"""Which orchestrator build this process is, as its own pod reports it.

The orchestrator renders every SRW execution snapshot from the ``config/`` in
its own image, so the run record names it (``srw.io/rendered-by`` on the
snapshot, and the orchestrator of each start). Release and source revision come
from the image's build environment (``installation.server_version``, the same
values ``/api/version`` returns); the image digest comes from the kubelet's
``imageID`` of the ``orchestrator`` container in this process's own pod, read
once at startup (``lifecycle.start_application``). The orchestrator's Role
already allows ``get`` on pods in its namespace.

The value is a fact about the process, not about one application: every
application built in a process runs in the same pod, and snapshots are captured
inside ``PostgresDB`` methods that hold no application resources. So the module
keeps it, like the process-wide provisioners.

Nothing here raises. Without Kubernetes (tests, a process started from a
checkout) or when the read fails, ``image_id`` and ``digest`` are ``None`` and
``reason`` says why.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable, Mapping
from copy import deepcopy
import logging
import os
from pathlib import Path
from typing import Any

from orchestrator.services import installation
from orchestrator.services.pinned_k8s_effect import run_bounded_k8s_call
from orchestrator.services.pod_image_observations import local_registry_hosts
from shared.image_identity import normalise_image_id

logger = logging.getLogger(__name__)

#: The orchestrator Deployment's container (``helm/templates/orchestrator/
#: deployment.yaml``).
ORCHESTRATOR_CONTAINER = "orchestrator"
SERVICE_ACCOUNT_NAMESPACE = Path(
    "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
)
#: One bounded GET at startup; a hung API server must not hold startup long.
OWN_POD_READ_TIMEOUT = (3.0, 5.0)

REASON_NOT_READ = "the orchestrator has not read its own pod"
REASON_NO_KUBERNETES = "not running in Kubernetes"
REASON_NO_POD_NAME = "the orchestrator's pod name or namespace is unknown"
REASON_NO_CONTAINER = f"its own pod has no container named {ORCHESTRATOR_CONTAINER}"

_observed: dict[str, Any] | None = None


def _identity(
    environment: Mapping[str, str] | None,
    *,
    image_id: Any = None,
    reason: str | None = None,
    local_registries: Iterable[str] = (),
) -> dict[str, Any]:
    version = installation.server_version(environment)
    image = normalise_image_id(image_id, local_registries=local_registries)
    return {
        "release": version["release_version"],
        "revision": version["source_revision"],
        "image_id": image.image_id,
        "digest": image.digest,
        "pullable": image.pullable,
        "registry_scope": image.registry_scope,
        # A reason of the read itself wins over the imageID's own.
        "reason": reason or image.reason,
    }


def current_orchestrator_identity() -> dict[str, Any]:
    """``{release, revision, image_id, digest, pullable, registry_scope,
    reason}`` of this process; a copy, so a caller may keep or change it.

    Before startup has read the pod (and under tests that never start an
    application) the image fields are ``None`` and ``reason`` says it was not
    read; release and revision are read from the environment then.
    """
    if _observed is not None:
        return deepcopy(_observed)
    return _identity(None, reason=REASON_NOT_READ)


def _load_in_cluster_core_api() -> Any | None:
    """In-cluster CoreV1Api, else ``None``. Never an ambient kubeconfig: from a
    workstation ``HOSTNAME`` names no pod of the cluster it points at."""
    try:
        from kubernetes import client as k8s_client, config as k8s_config

        k8s_config.load_incluster_config()
    except Exception:
        return None
    return k8s_client.CoreV1Api()


def _own_namespace(environment: Mapping[str, str], namespace_path: Path) -> str | None:
    try:
        value = namespace_path.read_text(encoding="utf-8").strip()
    except OSError:
        value = ""
    # The orchestrator runs in the release namespace, which the chart also
    # publishes as WORKSPACE_NAMESPACE.
    return value or (environment.get("WORKSPACE_NAMESPACE") or "").strip() or None


async def observe_orchestrator_identity(
    *,
    environment: Mapping[str, str] | None = None,
    local_registries: Iterable[str] | None = None,
    core_api_factory: Callable[[], Any | None] | None = None,
    namespace_path: Path = SERVICE_ACCOUNT_NAMESPACE,
) -> dict[str, Any]:
    """Read this process's own pod once and keep the result for
    :func:`current_orchestrator_identity`. Never raises."""
    global _observed
    environment = os.environ if environment is None else environment
    registries = (
        local_registry_hosts(environment)
        if local_registries is None
        else frozenset(local_registries)
    )
    try:
        identity = await _read_identity(
            environment,
            registries,
            core_api_factory or _load_in_cluster_core_api,
            namespace_path,
        )
    except Exception as exc:  # defensive: startup must not fail on this
        identity = _identity(
            environment,
            reason=f"reading its own pod failed ({type(exc).__name__})",
        )
    _observed = identity
    logger.info(
        "Orchestrator identity: release=%s revision=%s image=%s%s",
        identity["release"],
        identity["revision"],
        identity["image_id"],
        f" ({identity['reason']})" if identity["reason"] else "",
    )
    return deepcopy(identity)


async def _read_identity(
    environment: Mapping[str, str],
    registries: frozenset,
    core_api_factory: Callable[[], Any | None],
    namespace_path: Path,
) -> dict[str, Any]:
    pod_name = (environment.get("HOSTNAME") or "").strip()
    core_api = await asyncio.to_thread(core_api_factory)
    if core_api is None:
        return _identity(environment, reason=REASON_NO_KUBERNETES)
    namespace = _own_namespace(environment, namespace_path)
    if not pod_name or not namespace:
        return _identity(environment, reason=REASON_NO_POD_NAME)
    try:
        pod = await run_bounded_k8s_call(
            core_api.read_namespaced_pod,
            name=pod_name,
            namespace=namespace,
            request_timeout=OWN_POD_READ_TIMEOUT,
        )
    except Exception as exc:
        status = getattr(exc, "status", None)
        detail = f"HTTP {status}" if status else type(exc).__name__
        return _identity(environment, reason=f"reading its own pod failed ({detail})")
    status = getattr(pod, "status", None)
    container = next(
        (
            item
            for item in getattr(status, "container_statuses", None) or []
            if getattr(item, "name", None) == ORCHESTRATOR_CONTAINER
        ),
        None,
    )
    if container is None:
        return _identity(environment, reason=REASON_NO_CONTAINER)
    return _identity(
        environment,
        image_id=getattr(container, "image_id", None),
        local_registries=registries,
    )


def reset_orchestrator_identity() -> None:
    """Forget the observed value (tests)."""
    global _observed
    _observed = None


__all__ = [
    "ORCHESTRATOR_CONTAINER",
    "REASON_NOT_READ",
    "REASON_NO_CONTAINER",
    "REASON_NO_KUBERNETES",
    "REASON_NO_POD_NAME",
    "current_orchestrator_identity",
    "observe_orchestrator_identity",
    "reset_orchestrator_identity",
]
