"""The chart's default egress `except` ranges name no particular installation.

Workspace tier policies and the opt-in agent egress policy subtract ranges from
their 0.0.0.0/0 allow. The defaults must hold on any cluster: `internet-only`
and the agent policy deny every private, shared, loopback and link-local range;
`home-allowed` gives private addresses back but keeps the k3s pod and service
ranges and metadata denied.

The two tiers that existed before `no-internet` are pinned to their earlier
render in tests/fixtures/workspace_tier_policy_golden/: adding a tier must not
change what an existing workspace may reach. The pin is taken with the
start-up gate off; the one rule the gate adds to every tier is pinned in
tests/test_workspace_startup_gate_helm.py. `no-internet` has no public rule
and resolves names only through the cluster resolver, and the rendered tiers
nest: each one's egress lies inside the next wider one's, judged by the
addresses and ports the rules admit.
"""

from __future__ import annotations

import ipaddress
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.skipif(
    shutil.which("helm") is None, reason="Helm is not installed"
)

FULLNAME = "srw-superhuman-remote-worker"

NON_PUBLIC = {
    "0.0.0.0/8",
    "10.0.0.0/8",
    "100.64.0.0/10",
    "127.0.0.0/8",
    "169.254.0.0/16",
    "172.16.0.0/12",
    "192.168.0.0/16",
}

# The golden files hold the rendered `internet-only` and `home-allowed`
# policies from before the `no-internet` tier and the start-up gate, without
# comment lines (comments are not part of the applied object). They are
# compared with the gate switched off, which renders them as before. A
# deliberate change to those two policies rewrites them with:
#   UPDATE_WORKSPACE_TIER_GOLDEN=1 python -m pytest tests/test_default_egress_ranges_helm.py
GOLDEN_DIR = ROOT / "tests/fixtures/workspace_tier_policy_golden"
UPDATE_GOLDEN = os.environ.get("UPDATE_WORKSPACE_TIER_GOLDEN") == "1"
EXISTING_TIERS = ("internet-only", "home-allowed")
GATE_OFF = ("--set", "workspace.networkPolicy.startupGate.enabled=false")

# Every optional branch of the tier template switched on: the same-cluster VM
# rules, the SSH gateway ingress, the connector driver rule and a shared
# extraEgress entry; and two default-on branches switched off.
VARIANT = (
    "--set",
    "vm.mode=same-cluster",
    "--set",
    "vm.lifecycleAuthSecretName=srw-lifecycle-auth",
    "--set",
    "agent.tailscale.enabled=false",
    "--set",
    "orchestratorId=",
    "--set",
    "headscale.enabled=false",
    "--set",
    "headscale.url=",
    "--set",
    "sshGateway.enabled=true",
    "--set",
    "sshGateway.hostname=ssh.example.com",
    "--set",
    "sshGateway.allowedOrigins={https://app.example.com}",
    "--set",
    "sshGateway.trustedProxies=10.42.0.0/16",
    "--set",
    "sshGateway.hostKeySecret=srw-ssh-gateway-hostkey",
    "--set",
    "sshGateway.userCaSecret=srw-ssh-gateway-ca",
    "--set",
    "sessionRouter.jwtSecret=chart-test-not-a-real-key",
    "--set",
    "connectors.servicePods.enabled=true",
    "--set",
    "connectors.drivers.shim.image.digest=sha256:" + "5" * 64,
    "--set",
    "orchestrator.connectorLeases.exchangePort=8088",
    "--set",
    "agent.stateless.enabled=false",
    "--set",
    "gitea.ssh.enabled=false",
    "--set-json",
    "workspace.networkPolicy.extraEgress="
    '[{"to":[{"namespaceSelector":{"matchLabels":'
    '{"kubernetes.io/metadata.name":"kube-system"}},'
    '"podSelector":{"matchLabels":{"app.kubernetes.io/name":"traefik"}}}],'
    '"ports":[{"protocol":"TCP","port":443}]}]',
)
GOLDEN_RENDERS = {"default": (), "variant": VARIANT}


def _render(*arguments: str) -> str:
    command = [
        "helm",
        "template",
        "srw",
        str(ROOT / "helm"),
        "-n",
        "srw",
        "-f",
        str(ROOT / "helm/ci/test-values.yaml"),
        *arguments,
    ]
    return subprocess.run(command, capture_output=True, text=True, check=True).stdout


def _rendered_policies(*arguments: str) -> dict[str, dict]:
    return {
        doc["metadata"]["name"]: doc
        for doc in yaml.safe_load_all(_render(*arguments))
        if doc and doc["kind"] == "NetworkPolicy"
    }


def _policies(*settings: str) -> dict[str, dict]:
    return _rendered_policies(
        *[part for setting in settings for part in ("--set", setting)]
    )


_DOCUMENT_BREAK = re.compile(r"^---[ \t]*$", re.MULTILINE)


def _tier_policy_text(rendered: str, tiers: tuple[str, ...]) -> str:
    """The named tier policies exactly as rendered, minus comment lines."""
    found: dict[str, str] = {}
    for chunk in _DOCUMENT_BREAK.split(rendered):
        document = yaml.safe_load(chunk)
        if not document or document.get("kind") != "NetworkPolicy":
            continue
        for tier in tiers:
            if document["metadata"]["name"] == f"{FULLNAME}-workspace-policy-{tier}":
                lines = [
                    line
                    for line in chunk.splitlines()
                    if not line.lstrip().startswith("#")
                ]
                found[tier] = "\n".join(lines).strip("\n")
    assert sorted(found) == sorted(tiers)
    return "".join(f"---\n{found[tier]}\n" for tier in tiers)


@pytest.mark.parametrize("render", sorted(GOLDEN_RENDERS))
def test_the_existing_tiers_render_exactly_as_before(render):
    text = _tier_policy_text(
        _render(*GOLDEN_RENDERS[render], *GATE_OFF), EXISTING_TIERS
    )
    golden = GOLDEN_DIR / f"{render}.yaml"
    if UPDATE_GOLDEN:
        golden.parent.mkdir(parents=True, exist_ok=True)
        golden.write_text(text, encoding="utf-8")
    assert text == golden.read_text(encoding="utf-8")


def _internet_except(policy: dict) -> set[str]:
    blocks = [
        to["ipBlock"]
        for rule in policy["spec"]["egress"]
        for to in rule.get("to", [])
        if to.get("ipBlock", {}).get("cidr") == "0.0.0.0/0"
    ]
    assert len(blocks) == 1
    return set(blocks[0]["except"])


def test_workspace_tiers_default_to_installation_neutral_ranges():
    policies = _policies()
    internet_only = _internet_except(
        policies[f"{FULLNAME}-workspace-policy-internet-only"]
    )
    home_allowed = _internet_except(
        policies[f"{FULLNAME}-workspace-policy-home-allowed"]
    )

    assert internet_only == NON_PUBLIC
    assert home_allowed == {
        "0.0.0.0/8",
        "10.42.0.0/16",
        "10.43.0.0/16",
        "127.0.0.0/8",
        "169.254.0.0/16",
    }


def test_the_agent_policy_denies_every_non_public_range():
    policies = _policies("agent.networkPolicy.enabled=true")
    agent = _internet_except(policies[f"{FULLNAME}-agent-egress"])
    assert agent == NON_PUBLIC


# --- no-internet --------------------------------------------------------------

TAILSCALE = {("UDP", 41641), ("UDP", 3478)}
RESOLVER_PEER = {
    "namespaceSelector": {
        "matchLabels": {"kubernetes.io/metadata.name": "kube-system"}
    },
    "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}},
}


def _tier(policies: dict[str, dict], tier: str) -> dict:
    return policies[f"{FULLNAME}-workspace-policy-{tier}"]


def _port_set(rule: dict) -> set[tuple[str, object]]:
    return {
        (port.get("protocol", "TCP"), port.get("port"))
        for port in rule.get("ports") or []
    }


def _dns_rules(policy: dict) -> list[dict]:
    return [
        rule
        for rule in policy["spec"]["egress"]
        if {port for _, port in _port_set(rule)} & {53, "53", "dns"}
    ]


@pytest.mark.parametrize("render", sorted(GOLDEN_RENDERS))
def test_no_internet_has_no_public_rule(render):
    policies = _rendered_policies(*GOLDEN_RENDERS[render])
    egress = _tier(policies, "no-internet")["spec"]["egress"]

    assert not [
        peer for rule in egress for peer in rule.get("to") or [] if "ipBlock" in peer
    ]
    assert not [rule for rule in egress if _port_set(rule) & TAILSCALE]
    # A rule without `to` admits every address, the internet included.
    assert all(rule.get("to") for rule in egress)


def test_no_internet_resolves_names_only_through_the_cluster_resolver():
    policies = _policies()

    (rule,) = _dns_rules(_tier(policies, "no-internet"))
    # One peer holding both selectors: the namespace AND the pod label. Two
    # peers would admit any pod labelled k8s-app=kube-dns in the workspace's
    # own namespace.
    assert rule["to"] == [RESOLVER_PEER]
    assert rule["ports"] == [
        {"protocol": "UDP", "port": 53},
        {"protocol": "TCP", "port": 53},
    ]
    # The tiers with internet keep DNS to any resolver.
    for tier in EXISTING_TIERS:
        (existing,) = _dns_rules(_tier(policies, tier))
        assert "to" not in existing


def test_the_resolver_peer_follows_the_values(tmp_path):
    overlay = tmp_path / "dns.yaml"
    overlay.write_text(
        yaml.safe_dump(
            {
                "workspace": {
                    "networkPolicy": {
                        "dnsNamespace": "openshift-dns",
                        # Helm merges maps: the shipped label is removed by
                        # setting it to null.
                        "dnsPodSelector": {
                            "k8s-app": None,
                            "dns.operator.openshift.io/daemonset-dns": "default",
                        },
                        "dnsExtraPeers": [{"ipBlock": {"cidr": "169.254.20.10/32"}}],
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    policies = _rendered_policies("-f", str(overlay))

    (rule,) = _dns_rules(_tier(policies, "no-internet"))
    assert rule["to"] == [
        {
            "namespaceSelector": {
                "matchLabels": {"kubernetes.io/metadata.name": "openshift-dns"}
            },
            "podSelector": {
                "matchLabels": {"dns.operator.openshift.io/daemonset-dns": "default"}
            },
        },
        {"ipBlock": {"cidr": "169.254.20.10/32"}},
    ]


# --- nesting --------------------------------------------------------------------
#
# A rule admits (port, destination) pairs: no `ports` means every port, no `to`
# means every destination. A narrower policy nests inside a wider one when each
# pair it admits is admitted by some rule of the wider one. ipBlock peers are
# compared by the addresses they admit (cidr minus except), so 10.42.0.0/16
# denied on the wider tier is inside 10.0.0.0/8 denied on the narrower one;
# selector peers must be identical.

Network = ipaddress.IPv4Network | ipaddress.IPv6Network


def _covered(network: Network, cover: list[Network]) -> bool:
    """Whether the union of `cover` contains every address of `network`."""
    if any(network.subnet_of(other) for other in cover):
        return True
    inside = [other for other in cover if other.subnet_of(network) and other != network]
    if not inside:
        return False
    return all(_covered(half, inside) for half in network.subnets(1))


def _overlap(one: Network, other: Network) -> list[Network]:
    if one.subnet_of(other):
        return [one]
    if other.subnet_of(one):
        return [other]
    return []


def _block_within(narrow: dict, wide: dict) -> bool:
    narrow_cidr = ipaddress.ip_network(narrow["cidr"])
    narrow_except = [ipaddress.ip_network(c) for c in narrow.get("except") or []]
    wide_cidr = ipaddress.ip_network(wide["cidr"])
    # Addresses the narrow block admits but the wide one does not: the wide
    # block's excepts, and whatever lies outside its cidr.
    holes = [
        hole
        for denied in wide.get("except") or []
        for hole in _overlap(ipaddress.ip_network(denied), narrow_cidr)
    ]
    if not narrow_cidr.subnet_of(wide_cidr):
        if wide_cidr.subnet_of(narrow_cidr):
            holes.extend(narrow_cidr.address_exclude(wide_cidr))
        else:
            holes.append(narrow_cidr)
    return all(_covered(hole, narrow_except) for hole in holes)


def _peer_within(peer: dict | None, wide_rule: dict) -> bool:
    wide_peers = wide_rule.get("to")
    if not wide_peers:
        return True
    if peer is None:
        return False
    return any(
        peer == other
        or (
            "ipBlock" in peer
            and "ipBlock" in other
            and _block_within(peer["ipBlock"], other["ipBlock"])
        )
        for other in wide_peers
    )


def _port_within(port: tuple[str, object] | None, wide_rule: dict) -> bool:
    wide_ports = _port_set(wide_rule)
    if not wide_ports:
        return True
    return port is not None and port in wide_ports


def _nested(narrow: dict, wide: dict) -> bool:
    wide_rules = wide["spec"]["egress"]
    for rule in narrow["spec"]["egress"]:
        for port in _port_set(rule) or {None}:
            for peer in rule.get("to") or [None]:
                if not any(
                    _port_within(port, other) and _peer_within(peer, other)
                    for other in wide_rules
                ):
                    return False
    return True


def test_the_nesting_check_reads_addresses():
    internet = {"cidr": "0.0.0.0/0", "except": ["10.0.0.0/8", "192.168.0.0/16"]}
    lan = {"cidr": "0.0.0.0/0", "except": ["10.42.0.0/16", "10.43.0.0/16"]}
    halves = {"cidr": "0.0.0.0/0", "except": ["0.0.0.0/1", "128.0.0.0/1"]}

    def policy(*rules):
        return {"spec": {"egress": list(rules)}}

    def web(block):
        return {"ports": [{"protocol": "TCP", "port": 443}], "to": [{"ipBlock": block}]}

    # Neither 10.42.0.0/16 nor 10.43.0.0/16 is in the narrow list, yet both
    # lie inside its 10.0.0.0/8.
    assert _nested(policy(web(internet)), policy(web(lan)))
    assert not _nested(policy(web(lan)), policy(web(internet)))
    # Two excepts that together cover everything admit nothing, so the block
    # nests inside any other block on the same port.
    assert _nested(policy(web(halves)), policy(web({"cidr": "203.0.113.0/24"})))
    assert not _nested(policy(web(internet)), policy(web({"cidr": "203.0.113.0/24"})))
    # A rule without `to` reaches further than any ipBlock.
    assert not _nested(
        policy({"ports": [{"protocol": "UDP", "port": 3478}]}), policy(web(lan))
    )
    assert not _nested(policy({"to": [RESOLVER_PEER]}), policy(web(lan)))


@pytest.mark.parametrize("render", sorted(GOLDEN_RENDERS))
def test_the_rendered_tiers_nest(render):
    policies = _rendered_policies(*GOLDEN_RENDERS[render])
    offline = _tier(policies, "no-internet")
    internet = _tier(policies, "internet-only")
    lan = _tier(policies, "home-allowed")

    assert _nested(offline, internet)
    assert _nested(internet, lan)
    assert _nested(offline, lan)
    # Each step really widens.
    assert not _nested(internet, offline)
    assert not _nested(lan, internet)


# --- per-tier extraEgress -------------------------------------------------------

SHARED_RULE = {
    "to": [{"ipBlock": {"cidr": "203.0.113.7/32"}}],
    "ports": [{"protocol": "TCP", "port": 28080}],
}
OFFLINE_RULE = {
    "to": [{"ipBlock": {"cidr": "198.51.100.9/32"}}],
    "ports": [{"protocol": "TCP", "port": 5000}],
}


def _shipped_tiers() -> list[dict]:
    values = yaml.safe_load((ROOT / "helm/values.yaml").read_text(encoding="utf-8"))
    return values["workspace"]["networkPolicy"]["tiers"]


def _render_tiers(tmp_path: Path, offline_extra: list[dict]) -> dict[str, dict]:
    tiers = _shipped_tiers()
    for tier in tiers:
        if tier["name"] == "no-internet":
            tier["extraEgress"] = offline_extra
    overlay = tmp_path / "tiers.yaml"
    overlay.write_text(
        yaml.safe_dump(
            {
                "workspace": {
                    "networkPolicy": {"tiers": tiers, "extraEgress": [SHARED_RULE]}
                }
            }
        ),
        encoding="utf-8",
    )
    return _rendered_policies("-f", str(overlay))


def test_a_tiers_own_extra_egress_replaces_the_shared_list_for_that_tier(tmp_path):
    policies = _render_tiers(tmp_path, [OFFLINE_RULE])

    offline = _tier(policies, "no-internet")["spec"]["egress"]
    assert OFFLINE_RULE in offline
    assert SHARED_RULE not in offline
    for tier in EXISTING_TIERS:
        egress = _tier(policies, tier)["spec"]["egress"]
        assert SHARED_RULE in egress
        assert OFFLINE_RULE not in egress


def test_an_empty_list_on_a_tier_drops_the_shared_rules_there(tmp_path):
    policies = _render_tiers(tmp_path, [])

    assert SHARED_RULE not in _tier(policies, "no-internet")["spec"]["egress"]
    for tier in EXISTING_TIERS:
        assert SHARED_RULE in _tier(policies, tier)["spec"]["egress"]
