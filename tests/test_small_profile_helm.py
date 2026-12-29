"""Install contracts of the single-node trial, with no operator credentials."""

import json
import shutil
import subprocess
from base64 import b64encode
from pathlib import Path

import pytest
import yaml

CHART = Path(__file__).resolve().parents[1] / "helm"
PROFILE = CHART / "profiles/small.yaml"
pytestmark = pytest.mark.skipif(shutil.which("helm") is None, reason="Helm is absent")


def render(*overrides, profile=PROFILE, chart=CHART, live=None):
    args = ["helm", "template", "srw", str(chart), "-n", "srw", "-f", str(profile)]
    if live:
        args.extend(["--is-upgrade", "-f", str(live)])
    for setting in overrides:
        args.extend(["--set-string", setting])
    result = subprocess.run(args, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    return {
        (d["kind"], d["metadata"]["name"]): d
        for d in yaml.safe_load_all(result.stdout)
        if d
    }


@pytest.fixture(scope="module")
def small():
    return render()


def test_single_origin_cold_pool_and_local_storage(small):
    (gateway,) = [
        d
        for (kind, _), d in small.items()
        if kind == "Service" and d["spec"]["type"] == "NodePort"
    ]
    assert gateway["spec"]["ports"][0]["nodePort"] == 30443
    (config,) = [
        d["data"]
        for (kind, _), d in small.items()
        if kind == "ConfigMap" and "MIN_AGENTS" in d["data"]
    ]
    assert "https://localhost:8443" in config.values()
    realm = small["ConfigMap", "srw-keycloak-realm"]["data"]
    assert json.loads(next(iter(realm.values())))["users"][0]["username"] == "srwadmin"
    assert config["MAX_AGENTS"] == "3"
    for name in (
        "MIN_AGENTS",
        "AGENT_BUFFER",
        "RESERVED_SESSION_SLOTS",
        "RESERVED_JOB_SLOTS",
    ):
        assert config[name] == "0"
    assert small["Deployment", "srw-agent-stateless"]["spec"]["replicas"] == 1
    assert ("Deployment", "srw-codex-proxy") in small
    assert ("Deployment", "srw-searxng") in small
    assert not any(
        "prewarm" in name or "nextcloud" in name or "opencloud" in name
        for _, name in small
    )
    assert any(kind == "NetworkPolicy" for kind, _ in small)
    workspace = small["PersistentVolumeClaim", "srw-workspace"]["spec"]
    assert workspace["accessModes"] == ["ReadWriteOnce"]
    assert (
        workspace["storageClassName"]
        == config["WORKSPACE_STORAGE_CLASS"]
        == "local-path"
    )
    assert json.loads(config["WORKSPACE_DEFAULTS"])["container"] == "container-minimal"
    builtins = json.loads(config["WORKSPACE_BUILTIN_TEMPLATES"])
    for spec in (d["spec"] for d in builtins if d["spec"]["backend"] == "sandbox"):
        assert spec["environment"]["pullPolicy"] == "IfNotPresent"
        assert spec["resources"]["requests"] == {"cpu": 0.25, "memory": "512Mi"}
    for doc in small.values():
        pod = doc.get("spec", {}).get("template", {}).get("spec", {})
        for container in pod.get("initContainers", []) + pod.get("containers", []):
            image = container["image"]
            policy = "Always" if image.endswith(":latest") else "IfNotPresent"
            assert container.get("imagePullPolicy", policy) == "IfNotPresent", image


def test_dynamic_and_stateless_agents_follow_the_same_requests(small):
    container = small["Deployment", "srw-orchestrator"]["spec"]["template"]["spec"][
        "containers"
    ][0]
    env = {e["name"]: e.get("value") for e in container["env"]}
    worker = small["Deployment", "srw-agent-stateless"]["spec"]["template"]["spec"][
        "containers"
    ][0]
    assert (
        worker["resources"]["requests"]
        == {"cpu": env["AGENT_CPU_REQUEST"], "memory": env["AGENT_MEMORY_REQUEST"]}
        == {"cpu": "100m", "memory": "256Mi"}
    )
    assert worker["resources"]["limits"] == {"cpu": "1000m", "memory": "2Gi"}


def test_missing_agent_requests_keep_provisioner_defaults():
    result = subprocess.run(
        [
            "helm",
            "template",
            "srw",
            CHART,
            "-f",
            PROFILE,
            "--set",
            "agent.resources.requests=null",
            "--show-only",
            "templates/orchestrator/deployment.yaml",
        ],
        capture_output=True,
        check=True,
        text=True,
    )
    env = yaml.safe_load(result.stdout)["spec"]["template"]["spec"]["containers"][0][
        "env"
    ]
    requests = {e["name"]: e.get("value") for e in env}
    assert requests["AGENT_CPU_REQUEST"] == requests["AGENT_MEMORY_REQUEST"] == ""


def test_every_required_secret_is_provisioned(small):
    secrets = {
        name: {**(d.get("stringData") or {}), **(d.get("data") or {})}
        for (kind, name), d in small.items()
        if kind == "Secret"
    }
    missing = []
    for doc in small.values():
        pod = doc.get("spec", {}).get("template", {}).get("spec", {})
        for container in pod.get("initContainers", []) + pod.get("containers", []):
            for env in container.get("env", []):
                ref = env.get("valueFrom", {}).get("secretKeyRef")
                if (
                    ref
                    and not ref.get("optional")
                    and not secrets.get(ref["name"], {}).get(ref["key"])
                ):
                    missing.append((container["name"], ref["name"], ref["key"]))
        for volume in pod.get("volumes", []):
            ref = volume.get("secret")
            if ref and not ref.get("optional") and ref["secretName"] not in secrets:
                missing.append(("volume", ref["secretName"]))
    assert not missing
    app = secrets["srw"]
    assert (
        app["POSTGRES_USER"]
        == app["AUDIT_POSTGRES_USER"]
        == app["VECTOR_POSTGRES_USER"]
        == "srw"
    )
    assert app["GITEA_ADMIN_USER"] == "srw-admin"
    assert app["KEYCLOAK_ADMIN_USER"] == "admin"
    for key in (
        "KC_REALM_ADMIN_PASSWORD",
        "KC_CLIENT_SECRET",
        "MCP_OIDC_CLIENT_SECRET",
        "CODEX_MANAGEMENT_KEY",
        "GITEA_OIDC_CLIENT_SECRET",
    ):
        assert len(app[key]) >= 32
    assert len(secrets["srw-session-jwt"]["jwt-secret"]) >= 32
    assert len(secrets["srw-db-superuser"]) == 3
    assert not (app.keys() & secrets["srw-db-superuser"].keys())
    assert "ssh-privatekey" not in app


def test_existing_ssh_and_signing_secrets_skip_generation():
    docs = render(
        "secrets.existingVmSshKeySecret=own-ssh",
        "sessionRouter.jwtSecretName=own-jwt",
        "secrets.values.POSTGRES_PASSWORD=operator-secret",
        "secrets.values.POSTGRES_SUPERUSER_PASSWORD=other-password",
    )
    assert ("Job", "srw-workspace-keygen") not in docs
    assert ("Secret", "srw-vm-ssh-key") not in docs
    assert ("Secret", "srw-session-jwt") not in docs
    app = docs["Secret", "srw"]["stringData"]
    assert app["POSTGRES_PASSWORD"] == "operator-secret"
    assert "POSTGRES_SUPERUSER_PASSWORD" not in app
    assert (
        docs["Secret", "srw-db-superuser"]["stringData"]["POSTGRES_SUPERUSER_PASSWORD"]
        == "other-password"
    )


def test_workspace_ssh_job_creates_a_pair_once(small, monkeypatch, tmp_path):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from kubernetes import client, config

    name = "srw-workspace-keygen"
    secret_name = "srw-vm-ssh-key"
    role = small["Role", name]
    assert role["rules"] == [
        {
            "apiGroups": [""],
            "resources": ["secrets"],
            "resourceNames": [secret_name],
            "verbs": ["get", "patch"],
        }
    ]
    job = small["Job", name]["spec"]["template"]["spec"]
    assert job["serviceAccountName"] == name
    container = job["containers"][0]
    api = Mock()
    monkeypatch.setattr(client, "CoreV1Api", lambda: api)
    monkeypatch.setattr(config, "load_incluster_config", lambda: None)
    live = SimpleNamespace(data=None, metadata=SimpleNamespace(resource_version="1"))
    api.read_namespaced_secret.return_value = live
    script = container["command"][2]
    exec(script, {"__name__": "__main__"})
    api.read_namespaced_secret.assert_called_once_with(secret_name, "srw")
    api.patch_namespaced_secret.assert_called_once()
    secret, namespace, body = api.patch_namespaced_secret.call_args.args
    assert (secret, namespace) == (secret_name, "srw")
    assert body["metadata"]["resourceVersion"] == "1"
    assert body["immutable"] is True
    pair = body["stringData"]
    private = tmp_path / "key"
    private.write_text(pair["ssh-privatekey"])
    private.chmod(0o600)
    public = subprocess.check_output(
        ["ssh-keygen", "-y", "-f", str(private)], text=True
    )
    assert public.strip() == pair["ssh-publickey"].strip()
    live.data = pair
    exec(script, {"__name__": "__main__"})
    api.patch_namespaced_secret.assert_called_once()
    live.data = {"ssh-privatekey": pair["ssh-privatekey"]}
    with pytest.raises(SystemExit, match="incomplete"):
        exec(script, {"__name__": "__main__"})
    api.patch_namespaced_secret.assert_called_once()


def test_upgrade_preserves_generated_credentials_and_removes_keygen_permissions(
    tmp_path, small
):
    # Helm's offline renderer has no lookup results. Substitute the fixture only
    # at this API boundary, then render the same templates in upgrade mode.
    chart = tmp_path / "chart"
    shutil.copytree(CHART, chart)
    for path in (
        "secret.yaml",
        "orchestrator/session-jwt-secret.yaml",
        "workspace-keygen.yaml",
        "databases/postgres-roles.yaml",
    ):
        template = chart / "templates" / path
        template.write_text(
            template.read_text().replace(
                'lookup "v1" "Secret" .Release.Namespace', "get .Values.liveSecrets"
            )
        )
    names = ("srw", "srw-db-superuser", "srw-session-jwt")
    secrets = {
        name: {
            "data": {
                k: b64encode(v.encode()).decode()
                for k, v in small["Secret", name]["stringData"].items()
            }
        }
        for name in names
    }
    secrets["srw-vm-ssh-key"] = {
        "data": {"ssh-privatekey": "cHJpdmF0ZQ==", "ssh-publickey": "cHVibGlj"}
    }
    live = tmp_path / "live.yaml"
    live.write_text(yaml.safe_dump({"liveSecrets": secrets}))
    docs = render(chart=chart, live=live)
    for name in names:
        assert docs["Secret", name]["stringData"] == small["Secret", name]["stringData"]
    assert "data" not in docs["Secret", "srw-vm-ssh-key"]
    assert not any(name == "srw-workspace-keygen" for _, name in docs)


def test_evaluation_credentials_are_unchanged_unless_generation_is_requested():
    docs = render(profile=CHART / "ci/eval-values.yaml")
    (app,) = [
        d["stringData"]
        for (kind, _), d in docs.items()
        if kind == "Secret" and "APP_ENCRYPTION_KEY" in d.get("stringData", {})
    ]
    assert "KC_REALM_ADMIN_PASSWORD" not in app
    assert "POSTGRES_PASSWORD" not in app
    assert not any(name.endswith("-workspace-keygen") for _, name in docs)


@pytest.mark.parametrize(
    "setting",
    [
        "secrets.create=false",
        "secrets.existingSecret=own",
        "externalSecrets.enabled=true",
    ],
)
def test_generation_is_only_for_chart_managed_credentials(setting):
    result = subprocess.run(
        [
            "helm",
            "template",
            "srw",
            str(CHART),
            "-n",
            "srw",
            "-f",
            str(PROFILE),
            "--set",
            setting,
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode != 0
    assert "secrets.generateMissing" in result.stderr
