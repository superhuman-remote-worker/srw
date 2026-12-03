"""Image observations from a pod object the orchestrator has already read.

The attestation functions read the exact pod of every start (agent, stateless
executor, workspace, session agent) and so hold the ``imageID`` each container
reports. This turns that read into ``shared.image_identity.ImageObservation``
entries without another Kubernetes call, for the run record's start rows
(design: knowledge-base/knowledge/features/job_run_record.md § Design 2).

Recording never decides a start: ``pod_image_observations`` never raises, and a
pod it cannot read yields no entries.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
import logging
import os
from typing import Any

from shared.image_identity import ImageObservation, image_observation

logger = logging.getLogger(__name__)

#: The chart's ``connectors.drivers.registry.privateHosts``: registries the
#: installation reaches at a private or cluster address (on k3d the registry
#: Tilt pushes to, ``srw-registry:5000``). A digest from one of them pulls only
#: inside that network, so observations mark it ``registry_scope: local``.
LOCAL_REGISTRIES_ENV = "CONNECTOR_DRIVER_REGISTRY_PRIVATE_HOSTS"


def local_registry_hosts(environment: Mapping[str, str] | None = None) -> frozenset:
    """The registries named in :data:`LOCAL_REGISTRIES_ENV`, comma-separated."""
    raw = (os.environ if environment is None else environment).get(
        LOCAL_REGISTRIES_ENV, ""
    )
    return frozenset(item.strip() for item in raw.split(",") if item.strip())


def _field(resource: Any, snake: str, camel: str | None = None) -> Any:
    """A Kubernetes model attribute or its JSON field, without letting a
    MagicMock invent one."""
    if isinstance(resource, Mapping):
        return resource.get(camel or snake)
    if resource is None:
        return None
    return getattr(resource, snake, None)


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _list(value: Any) -> list:
    return list(value) if isinstance(value, (list, tuple)) else []


def pod_image_observations(
    pod: Any,
    *,
    role: str,
    local_registries: Iterable[str] | None = None,
) -> tuple[ImageObservation, ...]:
    """One observation per init and regular container status of ``pod``.

    Init containers come first, each list in the order the kubelet reported
    it. The requested image is the spec's image of the container with the same
    name. Ephemeral (debug) containers are not part of a start and are left out.
    """
    try:
        registries = (
            local_registry_hosts() if local_registries is None else local_registries
        )
        spec = _field(pod, "spec")
        status = _field(pod, "status")
        node_name = _text(_field(spec, "node_name", "nodeName"))
        requested: dict[str, str | None] = {}
        for container in [
            *_list(_field(spec, "init_containers", "initContainers")),
            *_list(_field(spec, "containers")),
        ]:
            name = _text(_field(container, "name"))
            if name is not None:
                requested[name] = _text(_field(container, "image"))
        observations = []
        for item in [
            *_list(_field(status, "init_container_statuses", "initContainerStatuses")),
            *_list(_field(status, "container_statuses", "containerStatuses")),
        ]:
            name = _text(_field(item, "name"))
            observations.append(
                image_observation(
                    role=role,
                    container=name,
                    requested_image=requested.get(name) if name else None,
                    image_id=_field(item, "image_id", "imageID"),
                    node_name=node_name,
                    local_registries=registries,
                )
            )
        return tuple(observations)
    except Exception as exc:  # pragma: no cover - defensive; see module docstring
        logger.warning("Pod image observation failed (%s)", type(exc).__name__)
        return ()


__all__ = [
    "LOCAL_REGISTRIES_ENV",
    "local_registry_hosts",
    "pod_image_observations",
]
