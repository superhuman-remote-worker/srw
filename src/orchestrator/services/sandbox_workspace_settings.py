"""Container workspace settings captured by an execution's WorkspaceTemplate.

The execution snapshot is the only source of these settings. ContainerProvisioner
resolves them for every pod creation, restore and stateless generation, so no
call site can drop them. See the Slice A1 spec in the knowledge base
(2026-09-25-slice-a1-container-workspace-templates-design).
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
import json
import math
import os
import unicodedata
from typing import Any, Literal
from uuid import UUID

from orchestrator.services.manifest_execution_snapshot import (
    SRW_ADAPTER,
    object_value,
    read_execution,
    srw_snapshot_config,
)
from shared.kubernetes_quantities import normalize_byte_quantity
from shared.workspace_disk import byte_quantity, memory_growth_record
from shared.workspace_upgrade import metadata_object

DEFAULT_WORKSPACE_IMAGE = "ghcr.io/superhuman-remote-worker/srw-workspace:latest"
DEFAULT_PULL_TIMEOUT_SECONDS = 600


def _env_flag(name: str, default: bool) -> bool:
    # Must stay identical to container_provisioner._env_flag (~:388): a
    # deny-list, so WORKSPACE_FUSE_ENABLED/WORKSPACE_FUSE_PRIVILEGED parse the
    # same way here as in the provisioner that actually builds the pod.
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() not in {"0", "false", "no", "off"}


def _env_opt_in(name: str, default: bool) -> bool:
    # Fail-closed: unlike _env_flag, only a recognized truthy value enables
    # this. A garbage WORKSPACE_CUSTOM_IMAGES_PRIVILEGED must never grant
    # privilege by accident.
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class SandboxSettings:
    """What a WorkspaceTemplate set for a container; ``None`` means unset."""

    image: str | None = None
    pull_policy: str | None = None
    cpu: float | None = None
    memory: str | None = None
    storage: str | None = None
    request_cpu: float | None = None
    request_memory: str | None = None

    @classmethod
    def from_policy(cls, policy: dict) -> "SandboxSettings":
        sandbox = object_value(object_value(policy.get("workspace")).get("sandbox"))
        requests = object_value(sandbox.get("requests"))
        return cls(
            image=sandbox.get("image"),
            pull_policy=sandbox.get("pull_policy"),
            cpu=sandbox.get("cpu"),
            memory=sandbox.get("memory"),
            storage=sandbox.get("storage"),
            request_cpu=requests.get("cpu"),
            request_memory=requests.get("memory"),
        )

    def is_empty(self) -> bool:
        return self == SandboxSettings()


async def resolve_sandbox_settings(
    store: Any, owner_kind: str, owner_id: str
) -> SandboxSettings:
    """Read the owner's frozen settings; historical work has none.

    A missing or non-SRW snapshot means the execution predates templates, so
    the installation defaults apply. A Job or Session that started without a
    container and upgraded in place reads its upgrade's template instead
    (Slice A2b, C1); snapshot settings always win. Database errors propagate:
    callers must fail closed rather than silently fall back to the default
    image.
    """
    try:
        UUID(str(owner_id))
    except ValueError:
        return SandboxSettings()
    work_kind = "Session" if owner_kind == "session" else "Job"
    snapshot = await read_execution(store, work_kind, str(owner_id))
    settings = SandboxSettings()
    if snapshot is not None and snapshot.get("harness_adapter") == SRW_ADAPTER:
        _, policy = srw_snapshot_config(snapshot)
        settings = SandboxSettings.from_policy(policy)
    if settings.is_empty():
        if owner_kind == "session":
            # A stateless Session upgraded in place (C1) records its template
            # the way an upgraded Job does; the snapshot still wins.
            thread = await store.get_thread(str(owner_id))
            container = object_value(
                metadata_object((thread or {}).get("metadata")).get(
                    "workspace_container"
                )
            )
        else:
            job = await store.get_job(str(owner_id))
            container = object_value(
                object_value((job or {}).get("context")).get("workspace_container")
            )
        upgrade = object_value(container.get("upgrade_config"))
        if upgrade:
            return SandboxSettings.from_policy({"workspace": {"sandbox": upgrade}})
    return settings


async def resolve_memory_growth(
    store: Any, owner_kind: str, owner_id: str
) -> dict[str, Any] | None:
    """A memory-killed Job's one larger limit, while it applies.

    The hold for a recorded ``OOMKilled`` writes
    ``workspace_container.memory_growth`` once per Job; every later Pod of
    that Job runs with its limit on top of the frozen sizes. A growth the
    cluster refused (``refused_at``) no longer applies. Sessions never grow.
    knowledge-base/knowledge/issues/workspace_out_of_memory_is_reported_as_transport_lost.md
    """
    if owner_kind != "job":
        return None
    try:
        UUID(str(owner_id))
    except ValueError:
        return None
    job = await store.get_job(str(owner_id))
    context = (job or {}).get("context")
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (TypeError, ValueError):
            return None
    container = object_value(object_value(context).get("workspace_container"))
    record = memory_growth_record(container.get("memory_growth"))
    if record is None or record.get("refused_at"):
        return None
    return record


def apply_memory_growth(
    profile: "SandboxPodProfile", growth: dict[str, Any] | None
) -> "SandboxPodProfile":
    """Raise only the memory limit, never the request, and never lower it."""
    if growth is None:
        return profile
    try:
        current = normalize_byte_quantity(profile.memory_limit).normalized_value
    except ValueError:
        return profile
    grown = int(growth["limit_bytes"])
    if grown <= current:
        return profile
    return replace(profile, memory_limit=byte_quantity(grown))


def image_repository(reference: str) -> str:
    """``host/path`` of an image reference, without its tag or digest."""
    name = reference.split("@", 1)[0]
    head, _, last = name.rpartition("/")
    last = last.split(":", 1)[0]
    return f"{head}/{last}" if head else last


@dataclass(frozen=True)
class SandboxImagePolicy:
    """Installation settings that decide a container's image and privilege."""

    default_image: str
    trusted_repositories: frozenset[str]
    custom_images_privileged: bool
    fuse_enabled: bool
    fuse_privileged: bool
    pull_timeout_seconds: int

    @classmethod
    def from_env(cls) -> "SandboxImagePolicy":
        default_image = os.environ.get("WORKSPACE_IMAGE", DEFAULT_WORKSPACE_IMAGE)
        configured = json.loads(
            os.environ.get("WORKSPACE_TRUSTED_IMAGE_REPOSITORIES") or "[]"
        )
        if not isinstance(configured, list) or not all(
            isinstance(item, str) and item for item in configured
        ):
            raise ValueError(
                "WORKSPACE_TRUSTED_IMAGE_REPOSITORIES must be a JSON list of "
                "image repositories."
            )
        fuse_enabled = _env_flag("WORKSPACE_FUSE_ENABLED", True)
        return cls(
            default_image=default_image,
            # An operator may paste a full reference; only its repository counts.
            trusted_repositories=frozenset(
                image_repository(item) for item in [default_image, *configured]
            ),
            custom_images_privileged=_env_opt_in(
                "WORKSPACE_CUSTOM_IMAGES_PRIVILEGED", False
            ),
            fuse_enabled=fuse_enabled,
            fuse_privileged=fuse_enabled
            and _env_flag("WORKSPACE_FUSE_PRIVILEGED", True),
            pull_timeout_seconds=int(
                os.environ.get(
                    "WORKSPACE_IMAGE_PULL_TIMEOUT_SECONDS",
                    str(DEFAULT_PULL_TIMEOUT_SECONDS),
                )
            ),
        )

    def trusts(self, image: str) -> bool:
        return image_repository(image) in self.trusted_repositories


@dataclass(frozen=True)
class SandboxPodProfile:
    """Physical container inputs. An empty template yields today's values."""

    image: str
    cpu: str
    memory: str
    cpu_limit: str
    memory_limit: str
    pull_policy: str | None
    storage: str | None
    fuse_enabled: bool
    fuse_privileged: bool
    templated: bool

    def plan_extension(self) -> dict | None:
        """Digest fields that exist only when a template set something.

        Keeping them absent otherwise keeps pre-A1 plan digests and pinned
        fingerprints byte-identical, so in-flight creations survive the upgrade.
        """
        if not self.templated:
            return None
        return {"pull_policy": self.pull_policy, "storage": self.storage}


def _millicores(cores: float) -> str:
    # Round away float noise (0.3 * 1000 must be 300, not 301) before ceil.
    return f"{max(1, math.ceil(round(cores * 1000, 6)))}m"


def sandbox_pod_profile(
    settings: SandboxSettings,
    policy: SandboxImagePolicy,
    *,
    cpu: str = "500m",
    memory: str = "1Gi",
    cpu_limit: str = "2000m",
    memory_limit: str = "4Gi",
    image: str | None = None,
) -> SandboxPodProfile:
    """Map a template's single allocation numbers onto requests and limits.

    Memory is reserved (request = limit). CPU is shared: the limit is the
    allocation and the request a quarter of it. Fields the template leaves out
    keep the caller's defaults, which are today's values. A custom image (one
    outside the trusted repositories) runs without FUSE or privilege unless the
    operator allows it, and never with more than the installation grants.
    A template's ``requests`` replace either reservation.
    """
    effective_image = settings.image or image or policy.default_image
    # A request counts only next to its maximum; validation guarantees that.
    if settings.cpu is not None:
        cpu_limit = _millicores(settings.cpu)
        cpu = _millicores(
            settings.cpu / 4 if settings.request_cpu is None else settings.request_cpu
        )
    if settings.memory is not None:
        memory_limit = settings.memory
        memory = settings.request_memory or settings.memory
    full_profile = policy.trusts(effective_image) or policy.custom_images_privileged
    return SandboxPodProfile(
        image=effective_image,
        cpu=cpu,
        memory=memory,
        cpu_limit=cpu_limit,
        memory_limit=memory_limit,
        pull_policy=settings.pull_policy,
        storage=settings.storage,
        fuse_enabled=policy.fuse_enabled and full_profile,
        fuse_privileged=policy.fuse_privileged and full_profile,
        templated=not settings.is_empty(),
    )


async def container_denies_fuse(store: Any, thread: dict) -> bool:
    """Whether a Session's container is a custom image denied /dev/fuse.

    Mirrors the profile ContainerProvisioner renders from the same snapshot and
    installation policy. Threads without an execution snapshot, and trusted
    images, keep today's behaviour.
    """
    if thread.get("execution_harness_adapter") is None:
        return False
    settings = await resolve_sandbox_settings(store, "session", str(thread["id"]))
    if settings.image is None:
        return False
    policy = SandboxImagePolicy.from_env()
    return (
        policy.fuse_enabled and not sandbox_pod_profile(settings, policy).fuse_enabled
    )


# ErrImageNeverPull: pullPolicy Never and the node lacks the image; only a
# node-side action can fix it, so the pull budget would be wasted waiting.
_FAIL_AT_ONCE = frozenset({"InvalidImageName", "ErrImageNeverPull"})
_FAIL_AFTER_BUDGET = frozenset(
    {"ErrImagePull", "ImagePullBackOff", "CreateContainerConfigError"}
)
_STILL_PULLING = (
    frozenset({"ContainerCreating", "PodInitializing"}) | _FAIL_AFTER_BUDGET
)


@dataclass(frozen=True)
class PullVerdict:
    state: Literal["ok", "pulling", "failed"]
    message: str | None = None
    failure_reason_code: (
        Literal["invalid_image", "invalid_configuration", "pull_deadline"] | None
    ) = None


def classify_image_pull(
    pod: Any,
    *,
    image: str,
    now: datetime,
    pull_timeout_seconds: float,
    started_at: datetime | None = None,
) -> PullVerdict:
    """Classify the workspace container's waiting state for a custom image."""
    statuses = getattr(getattr(pod, "status", None), "container_statuses", None) or []
    workspace = next((s for s in statuses if s.name == "workspace"), None)
    state = getattr(workspace, "state", None)
    waiting = getattr(state, "waiting", None)
    if waiting is None:
        return PullVerdict("ok")
    reason = waiting.reason or ""
    message = f"Workspace image {image} could not be pulled: {reason}"
    if waiting.message:
        message += f" ({waiting.message})"
    if reason in _FAIL_AT_ONCE:
        return PullVerdict("failed", message, "invalid_image")
    if started_at is not None and reason == "CreateContainerConfigError":
        # Version-1 startup observes this exact scheduled Pod as a proven
        # configuration failure. Keep legacy unmarked pull timing unchanged.
        return PullVerdict("failed", message, "invalid_configuration")
    if reason not in _STILL_PULLING:
        return PullVerdict("ok")
    created = (
        started_at
        if started_at is not None
        else getattr(pod.metadata, "creation_timestamp", None)
    )
    if (
        reason in _FAIL_AFTER_BUDGET
        and created is not None
        and (now - created).total_seconds() >= pull_timeout_seconds
    ):
        return PullVerdict(
            "failed",
            message,
            "invalid_configuration"
            if reason == "CreateContainerConfigError"
            else "pull_deadline",
        )
    return PullVerdict("pulling")


def definite_admission_refusal_status(exc: BaseException) -> int | None:
    """The status of an API-server refusal that persisted nothing, else None.

    Only a 403 or 422 that carries the API server's own v1 Failure Status
    counts. A 409, 429, 5xx, timeout or bare status may have stored the object.
    """
    status = getattr(exc, "status", None)
    if status not in (403, 422):
        return None
    body = getattr(exc, "body", None)
    if isinstance(body, (bytes, bytearray)):
        body = body.decode("utf-8", "replace")
    try:
        parsed = json.loads(body or "")
    except (TypeError, ValueError):
        return None
    if (
        isinstance(parsed, dict)
        and parsed.get("kind") == "Status"
        and parsed.get("status") == "Failure"
        and parsed.get("code") == status
    ):
        return status
    return None


_ADMISSION_REFUSAL_REASON_MAX_CHARS = 300


def admission_refusal_reason(exc: BaseException) -> str:
    """The cluster's own words for a refusal: its Status ``message``, else ``reason``.

    Control characters and lone surrogates become spaces and the text is cut
    to 300 characters, so it can be stored on the creation as it is. ``""``
    without a body.
    """
    body = getattr(exc, "body", None)
    if isinstance(body, (bytes, bytearray)):
        body = body.decode("utf-8", "replace")
    try:
        parsed = json.loads(body or "")
    except (TypeError, ValueError):
        return ""
    if not isinstance(parsed, dict):
        return ""
    text = parsed.get("message")
    if not isinstance(text, str) or not text:
        text = parsed.get("reason")
    if not isinstance(text, str):
        return ""
    cleaned = "".join(
        " " if unicodedata.category(character) in {"Cc", "Cs"} else character
        for character in text
    )
    return cleaned[:_ADMISSION_REFUSAL_REASON_MAX_CHARS]


def pod_admission_rejection(exc: BaseException) -> str | None:
    """Describe a 403 from pod admission (ResourceQuota, LimitRange, policy)."""
    if getattr(exc, "status", None) != 403:
        return None
    body = getattr(exc, "body", "") or ""
    try:
        detail = json.loads(body).get("message") or str(exc)
    except (TypeError, ValueError, AttributeError):
        detail = str(exc)
    return f"Workspace pod was rejected by the cluster: {detail}"
