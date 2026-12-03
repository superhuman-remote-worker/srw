"""What a container status's ``imageID`` says about the image a node ran.

The kubelet reports the image a container runs as ``status.containerStatuses
[].imageID`` (and ``initContainerStatuses``). On containerd that is the
repository digest the node pulled, ``repo@sha256:<64 hex>`` (the manifest-list
digest for a multi-arch image); dockershim prefixed it ``docker-pullable://``.
An image that reached the node without a registry (``k3d image import``,
``imagePullPolicy: Never``) has no repository digest, and the runtime reports
its node-local id instead: a bare ``sha256:<64 hex>`` (``docker://sha256:...``
on dockershim). A container that has not started yet reports an empty string.
``status.image`` is never a source: it may name a different tag than the one
the pod asked for, or a node-local id.

The rules follow ``generic_harness_runtime.pinned_image``, which decides when an
observed ``imageID`` may be pulled again: only ``repo@sha256:<64 hex>`` after the
``docker-pullable://`` prefix is gone.

``registry_scope`` says whether a reader outside the installation's network can
pull the digest: ``local`` for a registry the installation names as reached at a
private or cluster address (the chart's ``connectors.drivers.registry.
privateHosts``, e.g. the k3d registry ``srw-registry:5000``) and for a host name
that cannot be public at all (``localhost``, a single-label name, a loopback or
private address); ``remote`` for every other registry, Docker Hub included when
the repository names none.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
import ipaddress
import re
from typing import Any

#: ``ImageObservation.source`` of a digest the kubelet reported for a running
#: container.
SOURCE_OBSERVED = "observed"

REGISTRY_SCOPE_LOCAL = "local"
REGISTRY_SCOPE_REMOTE = "remote"

REASON_EMPTY = "imageID empty"
REASON_NO_REGISTRY_DIGEST = "reached the node without a registry digest"
REASON_UNRECOGNISED = "imageID is not a digest reference"

_DIGEST = r"sha256:[0-9a-f]{64}"
_PULLABLE = re.compile(rf"(?P<name>[^\s@]+)@(?P<digest>{_DIGEST})")
_BARE = re.compile(rf"(?P<digest>{_DIGEST})")
# dockershim's prefixes; containerd and CRI-O report the reference alone.
# ``docker-pullable://`` marked a reference a registry serves, ``docker://`` a
# node-local id, so only the first may precede a pullable reference (as in
# ``pinned_image``).
_PULLABLE_PREFIX = "docker-pullable://"
_LOCAL_PREFIX = "docker://"


@dataclass(frozen=True)
class ImageIdentity:
    """One ``imageID`` read the same way everywhere."""

    #: The raw ``imageID`` as reported, ``None`` when empty or absent.
    image_id: str | None
    #: ``sha256:<64 hex>``: the registry digest of a pullable reference, or the
    #: node-local image id of an image that came without one; else ``None``.
    digest: str | None
    #: The repository the digest belongs to (tag dropped), ``None`` without one.
    repository: str | None
    #: Whether ``repository@digest`` names an image a registry can serve.
    pullable: bool
    #: ``local`` / ``remote`` for a pullable reference, else ``None``.
    registry_scope: str | None
    #: Why the digest is missing or not pullable; ``None`` when it is.
    reason: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "image_id": self.image_id,
            "digest": self.digest,
            "repository": self.repository,
            "pullable": self.pullable,
            "registry_scope": self.registry_scope,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class ImageObservation:
    """One container of a pod as the kubelet reported it at one read."""

    #: What the pod was to SRW (``agent``, ``workspace``, ``stateless_executor``,
    #: ``session_agent``, ``orchestrator``); the container name tells sidecars
    #: and init containers apart.
    role: str
    container: str | None
    #: The image the pod spec asked for (``spec.containers[].image``).
    requested_image: str | None
    image_id: str | None
    digest: str | None
    repository: str | None
    pullable: bool
    registry_scope: str | None
    reason: str | None
    source: str
    node_name: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "role": self.role,
            "container": self.container,
            "requested_image": self.requested_image,
            "image_id": self.image_id,
            "digest": self.digest,
            "repository": self.repository,
            "pullable": self.pullable,
            "registry_scope": self.registry_scope,
            "reason": self.reason,
            "source": self.source,
            "node_name": self.node_name,
        }


def _registry_host(repository: str) -> str:
    """The registry part of a repository name, Docker's rule: the first path
    component is a host when it has a dot or a port or is ``localhost``;
    without one the repository is on Docker Hub."""
    first, slash, _rest = repository.partition("/")
    if slash and ("." in first or ":" in first or first == "localhost"):
        return first.lower()
    return "docker.io"


def _host_cannot_be_public(host: str) -> bool:
    name = host
    if name.startswith("["):
        name = name[1:].partition("]")[0]
    elif name.count(":") == 1:
        name = name.partition(":")[0]
    try:
        return not ipaddress.ip_address(name).is_global
    except ValueError:
        pass
    # ``localhost`` and every other single-label name resolve only through
    # local or cluster DNS.
    return "." not in name


def registry_scope(repository: str, local_registries: Iterable[str] = ()) -> str:
    """``local`` or ``remote`` for the registry a repository names."""
    host = _registry_host(repository)
    local = {str(item).strip().lower() for item in local_registries if item}
    if host in local or (host != "docker.io" and _host_cannot_be_public(host)):
        return REGISTRY_SCOPE_LOCAL
    return REGISTRY_SCOPE_REMOTE


def _repository_without_tag(name: str) -> str:
    """``host:port/path/name:tag`` → ``host:port/path/name``; a colon in the
    first component is the registry's port, not a tag."""
    head, slash, last = name.rpartition("/")
    last = last.partition(":")[0]
    return f"{head}{slash}{last}"


def normalise_image_id(
    raw: Any, *, local_registries: Iterable[str] = ()
) -> ImageIdentity:
    """Read one container status ``imageID`` (see the module docstring).

    Never raises: a value that is not a string counts as absent.
    """
    image_id = raw.strip() if isinstance(raw, str) else ""
    if not image_id:
        return ImageIdentity(None, None, None, False, None, REASON_EMPTY)
    pullable = _PULLABLE.fullmatch(image_id.removeprefix(_PULLABLE_PREFIX))
    if pullable is not None:
        repository = _repository_without_tag(pullable["name"])
        return ImageIdentity(
            image_id,
            pullable["digest"],
            repository,
            True,
            registry_scope(repository, local_registries),
            None,
        )
    bare = _BARE.fullmatch(
        image_id.removeprefix(_PULLABLE_PREFIX).removeprefix(_LOCAL_PREFIX)
    )
    if bare is not None:
        return ImageIdentity(
            image_id, bare["digest"], None, False, None, REASON_NO_REGISTRY_DIGEST
        )
    return ImageIdentity(image_id, None, None, False, None, REASON_UNRECOGNISED)


def image_observation(
    *,
    role: str,
    container: str | None,
    requested_image: str | None,
    image_id: Any,
    node_name: str | None,
    local_registries: Iterable[str] = (),
    source: str = SOURCE_OBSERVED,
) -> ImageObservation:
    """One observation entry: who the container was and what its ``imageID``
    says."""
    identity = normalise_image_id(image_id, local_registries=local_registries)
    return ImageObservation(
        role=role,
        container=container,
        requested_image=requested_image,
        image_id=identity.image_id,
        digest=identity.digest,
        repository=identity.repository,
        pullable=identity.pullable,
        registry_scope=identity.registry_scope,
        reason=identity.reason,
        source=source,
        node_name=node_name,
    )


__all__ = [
    "REASON_EMPTY",
    "REASON_NO_REGISTRY_DIGEST",
    "REASON_UNRECOGNISED",
    "REGISTRY_SCOPE_LOCAL",
    "REGISTRY_SCOPE_REMOTE",
    "SOURCE_OBSERVED",
    "ImageIdentity",
    "ImageObservation",
    "image_observation",
    "normalise_image_id",
    "registry_scope",
]
