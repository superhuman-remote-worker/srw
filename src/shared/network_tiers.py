"""Which network a workspace reaches: the three tiers and who may choose one.

A workspace's network is one of three tiers, each reaching more than the one
before it:

* ``no-internet``: the cluster's own services and nothing on the internet;
* ``internet-only``: those and the public internet;
* ``home-allowed``: those and private and LAN addresses.

Every job and session gets one when it is created. Its own choice, else the
narrower of its creator's and its project's network for work that other work
started, else the project's default, else the installation's default. Anyone
may choose a narrower network than that; only an administrator may choose a
wider one, and never for work that other work started.

The installation says which tiers it renders a NetworkPolicy for
(``WORKSPACE_NETWORK_TIERS``) and its default (``WORKSPACE_NETWORK_DEFAULT``).
A tier it does not render is refused, never approximated. This module is pure:
the orchestrator reads the rows and calls :func:`decide_network_tier`.
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Literal, NamedTuple

logger = logging.getLogger(__name__)

#: The tiers in reach order: each reaches everything the one before it does.
NETWORK_TIERS: tuple[str, ...] = ("no-internet", "internet-only", "home-allowed")
NetworkTier = Literal["no-internet", "internet-only", "home-allowed"]

TIERS_ENV = "WORKSPACE_NETWORK_TIERS"
DEFAULT_ENV = "WORKSPACE_NETWORK_DEFAULT"
#: The default when the chart names none (an older chart, a local run).
SHIPPED_DEFAULT = "internet-only"

#: Where a job's or session's network came from (``workspace_sources.network``).
SOURCE_JOB = "job"
SOURCE_SESSION = "session"
SOURCE_LINEAGE = "lineage"
SOURCE_PROJECT = "project"
SOURCE_INSTALLATION = "installation"
OWN_CHOICE_SOURCE = {"job": SOURCE_JOB, "session": SOURCE_SESSION}

_REACH = {tier: rank for rank, tier in enumerate(NETWORK_TIERS)}


class InvalidNetworkSettings(ValueError):
    """The chart's network values are something the chart never renders."""


class NetworkTierRefused(ValueError):
    """A network that this work, this caller or this installation can't have.

    ``reason`` is one of ``ceiling`` (wider than the caller may choose),
    ``unrendered`` (the installation renders no policy for it), ``vm`` and
    ``manifest_hosted`` (a workspace that can't be held to it), and
    ``extra_body`` (an authored ``llm.extra_body`` on a tier whose operator
    does not allow it). The message is the text a person reads.
    """

    def __init__(self, message: str, *, reason: str):
        super().__init__(message)
        self.reason = reason


def is_network_tier(value: object) -> bool:
    return isinstance(value, str) and value in _REACH


def reach(tier: str) -> int:
    """0, 1 or 2: how much ``tier`` reaches. Unknown names raise ValueError."""
    try:
        return _REACH[tier]
    except (KeyError, TypeError):
        raise ValueError(f"Unknown network tier {tier!r}") from None


def narrower_of(a: str, b: str) -> str:
    """The one of ``a`` and ``b`` that reaches less."""
    return a if reach(a) <= reach(b) else b


def ceiling_ok(requested: str, ceiling: str) -> bool:
    """Whether ``requested`` reaches no more than ``ceiling``."""
    return reach(requested) <= reach(ceiling)


@dataclass(frozen=True)
class TierPolicy:
    """What the installation's policy for one tier allows."""

    #: The tier's policy lets the workspace reach the public internet.
    public: bool
    #: Work on this tier may carry a caller-set ``llm.extra_body``.
    caller_extra_body: bool


def _shipped_tiers() -> dict[str, TierPolicy]:
    return {
        "internet-only": TierPolicy(public=True, caller_extra_body=True),
        "home-allowed": TierPolicy(public=True, caller_extra_body=True),
    }


@dataclass(frozen=True)
class NetworkSettings:
    """The tiers this installation renders a policy for, and its default."""

    tiers: Mapping[str, TierPolicy] = field(default_factory=_shipped_tiers)
    default: str = SHIPPED_DEFAULT

    def renders(self, tier: str) -> bool:
        return tier in self.tiers

    def rendered(self) -> tuple[str, ...]:
        """The rendered tiers in reach order."""
        return tuple(tier for tier in NETWORK_TIERS if tier in self.tiers)

    def public_internet(self, tier: str) -> bool:
        """Whether work on ``tier`` may reach the public internet. A tier the
        installation does not render reaches nothing."""
        policy = self.tiers.get(tier)
        return bool(policy and policy.public)

    def caller_extra_body(self, tier: str) -> bool:
        """Whether work on ``tier`` may carry a caller-set ``llm.extra_body``."""
        policy = self.tiers.get(tier)
        return bool(policy and policy.caller_extra_body)


def _parse_tiers(raw: str) -> dict[str, TierPolicy]:
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise InvalidNetworkSettings(f"{TIERS_ENV} is not JSON: {exc.msg}") from None
    if not isinstance(value, dict):
        raise InvalidNetworkSettings(
            f"{TIERS_ENV} must be an object of tier names to their policy."
        )
    tiers: dict[str, TierPolicy] = {}
    for name, policy in value.items():
        if not isinstance(policy, dict) or not isinstance(policy.get("public"), bool):
            raise InvalidNetworkSettings(
                f"{TIERS_ENV}[{name!r}] must be an object with a boolean 'public'."
            )
        extra_body = policy.get("caller_extra_body", policy["public"])
        if not isinstance(extra_body, bool):
            raise InvalidNetworkSettings(
                f"{TIERS_ENV}[{name!r}].caller_extra_body must be a boolean."
            )
        if name not in _REACH:
            # The database, the API and the agent know three names; a policy
            # under any other name can never be chosen, so it widens nothing.
            logger.warning(
                "%s renders a policy for %r, which is not one of %s; ignoring it",
                TIERS_ENV,
                name,
                ", ".join(NETWORK_TIERS),
            )
            continue
        tiers[name] = TierPolicy(public=policy["public"], caller_extra_body=extra_body)
    return tiers


def network_settings(environ: Mapping[str, str] | None = None) -> NetworkSettings:
    """Parse ``WORKSPACE_NETWORK_TIERS`` and ``WORKSPACE_NETWORK_DEFAULT``.

    Unset tiers mean the two the chart always rendered (``internet-only`` and
    ``home-allowed``, both public), so ``no-internet`` is refused until a chart
    renders it. An unset default is ``internet-only``. A default the
    installation does not render, or malformed JSON, raises
    :class:`InvalidNetworkSettings`.
    """
    env = os.environ if environ is None else environ
    raw_tiers = (env.get(TIERS_ENV) or "").strip()
    tiers = _parse_tiers(raw_tiers) if raw_tiers else _shipped_tiers()
    default = (env.get(DEFAULT_ENV) or "").strip() or SHIPPED_DEFAULT
    if default not in _REACH:
        raise InvalidNetworkSettings(
            f"{DEFAULT_ENV} must be one of {', '.join(NETWORK_TIERS)}, not {default!r}."
        )
    if default not in tiers:
        raise InvalidNetworkSettings(
            f"{DEFAULT_ENV} is {default!r}, but {TIERS_ENV} renders no such tier."
        )
    return NetworkSettings(tiers=tiers, default=default)


def public_internet(tier: str, settings: NetworkSettings | None = None) -> bool:
    """Whether work on ``tier`` may reach the public internet here."""
    return (settings or network_settings()).public_internet(tier)


def caller_extra_body_allowed(
    tier: str, settings: NetworkSettings | None = None
) -> bool:
    """Whether work on ``tier`` may carry a caller-set ``llm.extra_body`` here."""
    return (settings or network_settings()).caller_extra_body(tier)


def allowed_tiers(
    ceiling: str, settings: NetworkSettings, *, caller_is_admin: bool = False
) -> tuple[str, ...]:
    """The rendered tiers a caller may choose under ``ceiling``, in reach order.

    An administrator may choose any rendered tier. Not for work that other
    work starts: its ceiling holds for administrators too.
    """
    return tuple(
        tier
        for tier in settings.rendered()
        if caller_is_admin or ceiling_ok(tier, ceiling)
    )


# ---------------------------------------------------------------------------
# The refusals' texts. The setting is "network" to a person, never "tier".
# ---------------------------------------------------------------------------


def _quoted(tiers: tuple[str, ...]) -> str:
    names = [f"`{tier}`" for tier in tiers]
    if len(names) == 1:
        return names[0]
    return f"{', '.join(names[:-1])} or {names[-1]}"


def unrendered_message(tier: str) -> str:
    return f"This installation has no `{tier}` network policy."


def _unrendered(tier: str) -> NetworkTierRefused:
    return NetworkTierRefused(unrendered_message(tier), reason="unrendered")


def _ceiling(work: str, allowed: tuple[str, ...], because: str) -> NetworkTierRefused:
    return NetworkTierRefused(
        f"This {work} may run on {_quoted(allowed)}: {because}.", reason="ceiling"
    )


def check_project_network_tier(
    requested: str | None, *, caller_is_admin: bool, settings: NetworkSettings
) -> None:
    """A project's default network: empty (the installation's default) or a
    rendered tier; one wider than the installation's default only for an
    administrator."""
    if requested is None:
        return
    if not settings.renders(requested):
        raise _unrendered(requested)
    if caller_is_admin or ceiling_ok(requested, settings.default):
        return
    raise NetworkTierRefused(
        f"This project's default may be "
        f"{_quoted(allowed_tiers(settings.default, settings))}: the "
        f"installation's default is `{settings.default}`, and only an "
        "administrator can choose a wider network.",
        reason="ceiling",
    )


@dataclass(frozen=True)
class Creator:
    """The job or session that started a job, with its effective network."""

    kind: Literal["job", "session"]
    tier: str


class NetworkChoice(NamedTuple):
    """A job's or session's network and where it came from (``SOURCE_*``)."""

    tier: str
    source: str


def decide_network_tier(
    *,
    work: Literal["job", "session"],
    settings: NetworkSettings,
    has_project: bool,
    project_tier: str | None,
    creator: Creator | None = None,
    same_workspace_as_creator: bool = False,
    requested: str | None = None,
    caller_is_admin: bool = False,
    workspace_backend: str | None = None,
    manifest_hosted: bool = False,
) -> NetworkChoice:
    """The network a new job or session gets, and where it came from.

    ``project_tier`` is the project's own column (``None``: the installation's
    default, also when there is no project). ``creator`` is the job or session
    that started a job; ``same_workspace_as_creator`` is a sub-job the
    orchestrator spawns onto its parent's workspace, which gets exactly the
    parent's network. ``workspace_backend`` is the canonical backend
    (``sandbox``, ``vm``, ``virtual``, ``none``).

    Raises :class:`NetworkTierRefused` with the text a person reads.
    """
    if requested is not None and not settings.renders(requested):
        raise _unrendered(requested)
    if project_tier is not None:
        project_effective, project_source = project_tier, SOURCE_PROJECT
    else:
        project_effective, project_source = settings.default, SOURCE_INSTALLATION
    project_reason = (
        f"the project's default is `{project_effective}`"
        if has_project
        else f"the installation's default is `{project_effective}`"
    )
    own = OWN_CHOICE_SOURCE[work]

    if creator is not None and same_workspace_as_creator:
        ceiling, default_source = creator.tier, SOURCE_LINEAGE
        if requested is not None and requested != ceiling:
            raise _ceiling(
                work,
                (ceiling,),
                f"it runs on the workspace of the {creator.kind} that started "
                f"it, which runs on `{ceiling}`",
            )
        choice = NetworkChoice(ceiling, default_source)
    elif creator is not None:
        # Work that other work starts never reaches more than its creator or
        # its project: an online session must not start online jobs in an
        # offline project. This holds for an administrator's agent too.
        if ceiling_ok(creator.tier, project_effective):
            ceiling, default_source = creator.tier, SOURCE_LINEAGE
            because = f"the {creator.kind} that started it runs on `{ceiling}`"
        else:
            ceiling, default_source = project_effective, project_source
            because = project_reason
        if requested is None:
            choice = NetworkChoice(ceiling, default_source)
        elif ceiling_ok(requested, ceiling):
            choice = NetworkChoice(requested, own)
        else:
            allowed = allowed_tiers(ceiling, settings)
            if not allowed:
                raise _unrendered(ceiling)
            raise _ceiling(
                work,
                allowed,
                f"{because}, and work that other work starts can't have a "
                "wider network",
            )
    elif requested is None:
        choice = NetworkChoice(project_effective, project_source)
    elif caller_is_admin or ceiling_ok(requested, project_effective):
        choice = NetworkChoice(requested, own)
    else:
        allowed = allowed_tiers(project_effective, settings)
        if not allowed:
            raise _unrendered(project_effective)
        raise _ceiling(
            work,
            allowed,
            f"{project_reason}, and only an administrator can choose a wider network",
        )

    if not settings.renders(choice.tier):
        raise _unrendered(choice.tier)
    if not settings.public_internet(choice.tier):
        if manifest_hosted:
            raise NetworkTierRefused(
                f"A manifest-hosted workspace can't run on the `{choice.tier}` "
                "network: its own network policy lets it reach the internet.",
                reason="manifest_hosted",
            )
        if workspace_backend == "vm":
            raise NetworkTierRefused(
                f"A VM workspace can't run on the `{choice.tier}` network yet. "
                "Choose a container workspace, or a network with internet access.",
                reason="vm",
            )
    return choice


__all__ = [
    "DEFAULT_ENV",
    "NETWORK_TIERS",
    "OWN_CHOICE_SOURCE",
    "SHIPPED_DEFAULT",
    "SOURCE_INSTALLATION",
    "SOURCE_JOB",
    "SOURCE_LINEAGE",
    "SOURCE_PROJECT",
    "SOURCE_SESSION",
    "TIERS_ENV",
    "Creator",
    "InvalidNetworkSettings",
    "NetworkChoice",
    "NetworkSettings",
    "NetworkTier",
    "NetworkTierRefused",
    "TierPolicy",
    "allowed_tiers",
    "caller_extra_body_allowed",
    "ceiling_ok",
    "check_project_network_tier",
    "decide_network_tier",
    "is_network_tier",
    "narrower_of",
    "network_settings",
    "public_internet",
    "reach",
    "unrendered_message",
]
