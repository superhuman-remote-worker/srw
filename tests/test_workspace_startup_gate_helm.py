"""The workspace start-up gate's chart surface.

A new pod's NetworkPolicy takes effect a moment after its containers start,
and a connection opened in that moment stays open. So every container
workspace first runs `canary-wait` from the shim image, which passes only
once the node-local probe answers on its allow port and is refused on its
deny port. The chart renders that probe (a DaemonSet behind a Service with
internalTrafficPolicy Local, and its own policy), adds the allow port to every
workspace tier, never the deny port, and tells the orchestrator about it in
WORKSPACE_STARTUP_GATE, which is empty while the gate is not in effect.
"""

from __future__ import annotations

import json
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
GATE = f"{FULLNAME}-workspace-gate"
GATE_POD_LABELS = {
    "app.kubernetes.io/name": "superhuman-remote-worker",
    "app.kubernetes.io/instance": "srw",
    "app.kubernetes.io/component": "workspace-gate",
}
SHIM = "ghcr.io/superhuman-remote-worker/srw-driver-shim"
TIERS = ("internet-only", "home-allowed", "no-internet")
GATE_OFF = "workspace.networkPolicy.startupGate.enabled=false"
POLICIES_OFF = "workspace.networkPolicy.enabled=false"
DEFAULT_GATE_JSON = (
    '{"image":"ghcr.io/superhuman-remote-worker/srw-driver-shim:latest",'
    '"service":"srw-superhuman-remote-worker-workspace-gate",'
    '"allow_port":8090,"deny_port":8091,"timeout_seconds":60}'
)


def _run(*arguments: str, check: bool = True) -> subprocess.CompletedProcess:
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
    return subprocess.run(command, capture_output=True, text=True, check=check)


def render(*settings: str) -> list[dict]:
    arguments = [part for setting in settings for part in ("--set", setting)]
    return [doc for doc in yaml.safe_load_all(_run(*arguments).stdout) if doc]


def _gate_objects(docs: list[dict]) -> dict[str, dict]:
    return {doc["kind"]: doc for doc in docs if doc["metadata"]["name"] == GATE}


def _orchestrator(docs: list[dict]) -> dict:
    return next(
        doc
        for doc in docs
        if doc["kind"] == "Deployment"
        and doc["metadata"]["name"].endswith("-orchestrator")
    )


def _orchestrator_container(docs: list[dict]) -> dict:
    return next(
        container
        for container in _orchestrator(docs)["spec"]["template"]["spec"]["containers"]
        if container["name"] == "orchestrator"
    )


def _config(docs: list[dict]) -> dict[str, str]:
    return next(
        doc["data"]
        for doc in docs
        if doc["kind"] == "ConfigMap"
        and doc["metadata"]["name"] == f"{FULLNAME}-config"
    )


def _tier_policies(docs: list[dict]) -> dict[str, dict]:
    prefix = f"{FULLNAME}-workspace-policy-"
    return {
        doc["metadata"]["name"][len(prefix) :]: doc
        for doc in docs
        if doc["kind"] == "NetworkPolicy" and doc["metadata"]["name"].startswith(prefix)
    }


def _names_the_gate(rule: dict) -> bool:
    return any(
        peer.get("podSelector", {})
        .get("matchLabels", {})
        .get("app.kubernetes.io/component")
        == "workspace-gate"
        for peer in rule.get("to") or []
    )


def _prewarm_inits(docs: list[dict]) -> dict[str, dict]:
    daemonset = next(
        doc
        for doc in docs
        if doc["kind"] == "DaemonSet" and doc["metadata"]["name"].endswith("-prewarm")
    )
    return {
        container["name"]: container
        for container in daemonset["spec"]["template"]["spec"]["initContainers"]
    }


# --- when it renders ----------------------------------------------------------


def test_the_gate_is_on_by_default():
    docs = render()

    assert set(_gate_objects(docs)) == {"DaemonSet", "Service", "NetworkPolicy"}
    assert _config(docs)["WORKSPACE_STARTUP_GATE"] == DEFAULT_GATE_JSON


@pytest.mark.parametrize(
    "settings",
    [(GATE_OFF,), (POLICIES_OFF,), (GATE_OFF, POLICIES_OFF)],
    ids=["gate-off", "policies-off", "both-off"],
)
def test_the_gate_needs_both_switches(settings):
    docs = render(*settings)

    assert _gate_objects(docs) == {}
    # Empty, not absent: the orchestrator adds no init container.
    assert _config(docs)["WORKSPACE_STARTUP_GATE"] == ""
    assert "pull-shim" not in _prewarm_inits(docs)
    for policy in _tier_policies(docs).values():
        assert not [rule for rule in policy["spec"]["egress"] if _names_the_gate(rule)]


# --- the probe ----------------------------------------------------------------


def test_the_service_reaches_only_the_probe_on_the_clients_node():
    service = _gate_objects(render())["Service"]

    assert service["spec"]["type"] == "ClusterIP"
    assert service["spec"]["internalTrafficPolicy"] == "Local"
    assert service["spec"]["selector"] == GATE_POD_LABELS
    assert service["spec"]["ports"] == [
        {
            "name": "gate-allow",
            "port": 8090,
            "targetPort": "gate-allow",
            "protocol": "TCP",
        },
        {
            "name": "gate-deny",
            "port": 8091,
            "targetPort": "gate-deny",
            "protocol": "TCP",
        },
    ]


def test_the_probe_runs_on_every_node_as_nobody_and_is_no_workspace():
    daemonset = _gate_objects(render())["DaemonSet"]
    template = daemonset["spec"]["template"]
    pod = template["spec"]
    (container,) = pod["containers"]

    assert daemonset["spec"]["selector"]["matchLabels"] == GATE_POD_LABELS
    # No workspace policy (nor the workspace fallback deny) selects it.
    assert template["metadata"]["labels"] == GATE_POD_LABELS
    assert "srw.io/component" not in template["metadata"]["labels"]
    # Traffic from the node is always allowed: on the host network the
    # probe's deny port could never be refused.
    assert not pod.get("hostNetwork")
    assert pod["tolerations"] == [{"operator": "Exists"}]
    assert daemonset["spec"]["updateStrategy"] == {
        "type": "RollingUpdate",
        "rollingUpdate": {"maxUnavailable": 1, "maxSurge": 0},
    }
    assert pod["automountServiceAccountToken"] is False
    assert pod["enableServiceLinks"] is False
    assert pod["securityContext"] == {
        "runAsNonRoot": True,
        "runAsUser": 65532,
        "runAsGroup": 65532,
        "seccompProfile": {"type": "RuntimeDefault"},
    }
    assert container["image"] == f"{SHIM}:latest"
    assert container["command"] == ["/srw-driver-shim"]
    assert container["args"] == [
        "probe-serve",
        "--deny-port",
        "8091",
        "--allow-port",
        "8090",
    ]
    assert container["ports"] == [
        {"name": "gate-allow", "containerPort": 8090, "protocol": "TCP"},
        {"name": "gate-deny", "containerPort": 8091, "protocol": "TCP"},
    ]
    assert container["readinessProbe"] == {
        "tcpSocket": {"port": "gate-allow"},
        "periodSeconds": 2,
    }
    assert container["securityContext"] == {
        "allowPrivilegeEscalation": False,
        "privileged": False,
        "readOnlyRootFilesystem": True,
        "capabilities": {"drop": ["ALL"]},
    }
    assert container["resources"] == {
        "requests": {"cpu": "5m", "memory": "8Mi"},
        "limits": {"cpu": "50m", "memory": "32Mi"},
    }


def test_the_probe_policy_admits_both_ports_from_anywhere_and_no_egress():
    policy = _gate_objects(render())["NetworkPolicy"]

    assert policy["spec"]["podSelector"] == {"matchLabels": GATE_POD_LABELS}
    assert policy["spec"]["policyTypes"] == ["Ingress", "Egress"]
    # No `from`: nothing on the probe's side may refuse the deny port.
    assert policy["spec"]["ingress"] == [
        {
            "ports": [
                {"protocol": "TCP", "port": 8090},
                {"protocol": "TCP", "port": 8091},
            ]
        }
    ]
    assert policy["spec"]["egress"] == []


def test_the_probe_runs_the_shim_the_driver_pods_get():
    digest = "sha256:" + "7" * 64
    docs = render(f"connectors.drivers.shim.image.digest={digest}")
    container = _orchestrator_container(docs)
    drivers = next(
        entry["value"]
        for entry in container["env"]
        if entry["name"] == "CONNECTOR_DRIVER_SHIM_IMAGE"
    )
    (probe,) = _gate_objects(docs)["DaemonSet"]["spec"]["template"]["spec"][
        "containers"
    ]

    assert drivers == f"{SHIM}@{digest}"
    assert probe["image"] == drivers
    assert probe["imagePullPolicy"] == "IfNotPresent"
    assert json.loads(_config(docs)["WORKSPACE_STARTUP_GATE"])["image"] == drivers
    assert _prewarm_inits(docs)["pull-shim"]["image"] == drivers


# --- the workspace tiers --------------------------------------------------------


def _deny_reachable(rule: dict, deny_port: int) -> bool:
    """Whether the rule could admit a connection to the probe's deny port."""
    ports = rule.get("ports")
    if ports and all(port.get("port") != deny_port for port in ports):
        return False
    peers = rule.get("to")
    if not peers:
        return True
    return any(
        _names_the_gate({"to": [peer]})
        or "ipBlock" in peer
        or ("namespaceSelector" in peer and "podSelector" not in peer)
        for peer in peers
    )


# The optional branches of the tier template: the same-cluster VM rules, the
# SSH gateway and the connector driver rule.
VARIANT = (
    "vm.mode=same-cluster",
    "vm.lifecycleAuthSecretName=srw-lifecycle-auth",
    "agent.tailscale.enabled=false",
    "orchestratorId=",
    "headscale.enabled=false",
    "headscale.url=",
    "sshGateway.enabled=true",
    "sshGateway.hostname=ssh.example.com",
    "sshGateway.allowedOrigins={https://app.example.com}",
    "sshGateway.trustedProxies=10.42.0.0/16",
    "sshGateway.hostKeySecret=srw-ssh-gateway-hostkey",
    "sshGateway.userCaSecret=srw-ssh-gateway-ca",
    "sessionRouter.jwtSecret=chart-test-not-a-real-key",
    "connectors.servicePods.enabled=true",
    "connectors.drivers.shim.image.digest=sha256:" + "5" * 64,
    "orchestrator.connectorLeases.exchangePort=8088",
    "agent.stateless.enabled=false",
    "gitea.ssh.enabled=false",
)


@pytest.mark.parametrize("settings", [(), VARIANT], ids=["default", "variant"])
def test_every_tier_allows_the_allow_port_and_nothing_the_deny_port(settings):
    policies = _tier_policies(render(*settings))

    assert set(policies) == set(TIERS)
    for tier, policy in policies.items():
        egress = policy["spec"]["egress"]
        gate_rules = [rule for rule in egress if _names_the_gate(rule)]
        assert gate_rules == [
            {
                "to": [{"podSelector": {"matchLabels": GATE_POD_LABELS}}],
                "ports": [{"protocol": "TCP", "port": 8090}],
            }
        ], tier
        # The deny port must be refused by the policy alone: no rule names
        # it, and no rule open to every port reaches the probe pods.
        assert not [rule for rule in egress if _deny_reachable(rule, 8091)], tier


def test_the_deny_check_sees_the_rules_that_would_open_the_deny_port():
    gate_peer = {"podSelector": {"matchLabels": GATE_POD_LABELS}}
    deny = [{"protocol": "TCP", "port": 8091}]

    assert _deny_reachable({"to": [gate_peer], "ports": deny}, 8091)
    assert _deny_reachable({"to": [gate_peer]}, 8091)
    assert _deny_reachable({"ports": deny}, 8091)
    assert _deny_reachable({}, 8091)
    assert _deny_reachable({"to": [{"ipBlock": {"cidr": "0.0.0.0/0"}}]}, 8091)
    assert not _deny_reachable({"to": [gate_peer], "ports": [{"port": 8090}]}, 8091)
    assert not _deny_reachable(
        {"to": [{"podSelector": {"matchLabels": {"x": "y"}}}]}, 8091
    )


# --- the values -----------------------------------------------------------------


def test_the_ports_and_the_timeout_follow_the_values():
    docs = render(
        "workspace.networkPolicy.startupGate.allowPort=9100",
        "workspace.networkPolicy.startupGate.denyPort=9101",
        "workspace.networkPolicy.startupGate.timeoutSeconds=90",
    )
    gate = _gate_objects(docs)
    (probe,) = gate["DaemonSet"]["spec"]["template"]["spec"]["containers"]

    assert json.loads(_config(docs)["WORKSPACE_STARTUP_GATE"]) == {
        "image": f"{SHIM}:latest",
        "service": GATE,
        "allow_port": 9100,
        "deny_port": 9101,
        "timeout_seconds": 90,
    }
    assert probe["args"] == [
        "probe-serve",
        "--deny-port",
        "9101",
        "--allow-port",
        "9100",
    ]
    assert [port["port"] for port in gate["Service"]["spec"]["ports"]] == [9100, 9101]
    assert gate["NetworkPolicy"]["spec"]["ingress"][0]["ports"] == [
        {"protocol": "TCP", "port": 9100},
        {"protocol": "TCP", "port": 9101},
    ]
    for tier, policy in _tier_policies(docs).items():
        (rule,) = [r for r in policy["spec"]["egress"] if _names_the_gate(r)]
        assert rule["ports"] == [{"protocol": "TCP", "port": 9100}], tier
        assert not [r for r in policy["spec"]["egress"] if _deny_reachable(r, 9101)]


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        (("allowPort=8095", "denyPort=8095"), "are both 8095"),
        (("allowPort=443",), "allowPort is 443"),
        (("allowPort=22",), "allowPort is 22"),
        (("denyPort=53",), "denyPort is 53"),
        (("denyPort=80",), "denyPort is 80"),
        (("timeoutSeconds=9",), "timeoutSeconds is 9"),
        (("timeoutSeconds=111",), "timeoutSeconds is 111"),
    ],
)
def test_a_gate_that_cannot_work_fails_the_render(settings, message):
    arguments = [
        part
        for setting in settings
        for part in ("--set", f"workspace.networkPolicy.startupGate.{setting}")
    ]
    result = _run(*arguments, check=False)

    assert result.returncode != 0
    assert message in result.stderr
    # Not checked while the gate is off: the values are not used then.
    assert _run(*arguments, "--set", GATE_OFF, check=False).returncode == 0


@pytest.mark.parametrize("timeout", [10, 110])
def test_the_timeout_bounds_render(timeout):
    docs = render(f"workspace.networkPolicy.startupGate.timeoutSeconds={timeout}")
    gate = json.loads(_config(docs)["WORKSPACE_STARTUP_GATE"])
    assert gate["timeout_seconds"] == timeout


def test_a_misspelled_gate_key_fails_the_render():
    result = _run(
        "--set", "workspace.networkPolicy.startupGate.enable=false", check=False
    )
    assert result.returncode != 0
    assert "enable" in result.stderr


# --- the orchestrator and prewarm ---------------------------------------------


def test_the_orchestrator_reads_the_gate_from_the_shared_config():
    docs = render()
    env = _orchestrator_container(docs)["env"]

    # A reference into the shared ConfigMap; optional, so an orchestrator of
    # this chart starts against an older ConfigMap.
    assert [e for e in env if e["name"] == "WORKSPACE_STARTUP_GATE"] == [
        {
            "name": "WORKSPACE_STARTUP_GATE",
            "valueFrom": {
                "configMapKeyRef": {
                    "name": f"{FULLNAME}-config",
                    "key": "WORKSPACE_STARTUP_GATE",
                    "optional": True,
                }
            },
        }
    ]
    gate = json.loads(_config(docs)["WORKSPACE_STARTUP_GATE"])
    # The Service the orchestrator looks up is the one rendered.
    assert gate["service"] == _gate_objects(docs)["Service"]["metadata"]["name"]


def _gate_checksum(*settings: str) -> str:
    annotations = _orchestrator(render(*settings))["spec"]["template"]["metadata"][
        "annotations"
    ]
    return annotations["checksum/workspace-startup-gate"]


def test_a_change_of_the_gate_replaces_the_orchestrator():
    shipped = _gate_checksum()

    assert _gate_checksum(GATE_OFF) != shipped
    assert _gate_checksum(POLICIES_OFF) != shipped
    assert _gate_checksum("workspace.networkPolicy.startupGate.timeoutSeconds=90") != (
        shipped
    )
    assert _gate_checksum("workspace.defaults.container=company-image") == shipped


def test_prewarm_pulls_the_shim_on_every_node():
    pull = _prewarm_inits(render())["pull-shim"]

    assert pull["image"] == f"{SHIM}:latest"
    assert pull["imagePullPolicy"] == "Always"
    # A static binary on scratch: no shell, `version` is the no-op.
    assert pull["command"] == ["/srw-driver-shim", "version"]
