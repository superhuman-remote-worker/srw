"""The chart's local voice path: voiceGateway and asterisk; local_voice_gateway.md §4.4.

Renders the chart with both components off (nothing of them, the seed as
before) and on (a registered and a peer line, two profiles, both network
modes), and loads the two rendered configs with the gateway's own readers,
so a template and the code that reads it cannot drift apart.
"""

from __future__ import annotations

import base64
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from orchestrator.services.connector_egress import SERVICE_EGRESS_ANNOTATION
from orchestrator.services.connector_service_launch import label_value
from shared.connectors.builtin import GPT_LIVE_SIP_SPEC
from shared.live_voice.row import row_problem
from voice_gateway.asterisk.render import load_values, render
from voice_gateway.config import load_config
from voice_gateway.engines.cascade.settings import PipelineDefaults, pipeline_defaults

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "helm"
RELEASE = "srw"
NAMESPACE = "srw"
FULL = "srw-superhuman-remote-worker"

pytestmark = pytest.mark.skipif(
    shutil.which("helm") is None, reason="Helm is not installed"
)

LINES = [
    {
        "name": "reception",
        "mode": "register",
        "pbx": "192.0.2.10",
        "extension": "2000",
        "passwordSecret": {"name": "srw-voice-lines", "key": "reception-sip"},
        "connectorId": "00000000-0000-4000-8000-000000000001",
        "webhookSecret": {"name": "srw-voice-lines", "key": "reception-webhook"},
    },
    {
        "name": "hotline",
        "mode": "peer",
        "pbx": "192.0.2.20:5070",
        "match": ["192.0.2.20/32"],
        "connectorId": "00000000-0000-4000-8000-000000000002",
        "webhookSecret": {"name": "srw-voice-lines", "key": "hotline-webhook"},
    },
]
PROFILES = {"echo": {"engine": "echo"}, "scripted": {"engine": "scripted"}}
VOICE = {
    "voiceGateway": {
        "enabled": True,
        "lines": LINES,
        "profiles": PROFILES,
        "catalog": {
            "models": {"echo": {"displayName": "Echo test", "ratePerMinuteUsd": 0.02}}
        },
    },
    "asterisk": {
        "enabled": True,
        "nodeSelector": {"kubernetes.io/hostname": "voice-node"},
    },
}
LOAD_BALANCER = {
    "network": {
        "mode": "loadBalancer",
        "externalAddress": "192.0.2.50",
        "allowedSources": ["192.0.2.10/32"],
        "loadBalancer": {"ip": "192.0.2.50"},
    },
    "rtp": {"start": 10000, "end": 10003},
}


def _merge(base: dict, extra: dict) -> dict:
    """``base`` with ``extra`` merged in; an empty mapping replaces."""
    out = dict(base)
    for key, value in extra.items():
        if isinstance(value, dict) and value and isinstance(out.get(key), dict):
            out[key] = _merge(out[key], value)
        else:
            out[key] = value
    return out


def _render(tmp_path: Path, values: dict) -> subprocess.CompletedProcess:
    path = tmp_path / "voice-values.yaml"
    path.write_text(yaml.safe_dump(values), encoding="utf-8")
    return subprocess.run(
        [
            "helm",
            "template",
            RELEASE,
            str(CHART),
            "--namespace",
            NAMESPACE,
            "-f",
            str(CHART / "ci/test-values.yaml"),
            "-f",
            str(path),
        ],
        capture_output=True,
        text=True,
        timeout=180,
    )


def _docs(tmp_path: Path, values: dict) -> dict[tuple[str, str], dict]:
    result = _render(tmp_path, values)
    assert result.returncode == 0, result.stderr
    return {
        (doc["kind"], doc["metadata"]["name"]): doc
        for doc in yaml.safe_load_all(result.stdout)
        if doc
    }


def _refused(tmp_path: Path, values: dict, fragment: str) -> None:
    result = _render(tmp_path, values)
    assert result.returncode != 0
    assert fragment in result.stderr, result.stderr


def _voice_objects(docs: dict) -> list[tuple[str, str]]:
    return sorted(
        key for key in docs if "voice-gateway" in key[1] or "asterisk" in key[1]
    )


# =============================================================================
# Off by default
# =============================================================================


def test_off_by_default_renders_nothing_of_the_voice_path(tmp_path):
    docs = _docs(tmp_path, {})
    assert _voice_objects(docs) == []
    assert ("ConfigMap", f"{FULL}-llm-seed") not in docs


def test_values_document_both_components_off():
    values = yaml.safe_load((CHART / "values.yaml").read_text())
    assert values["voiceGateway"]["enabled"] is False
    assert values["asterisk"]["enabled"] is False
    assert values["asterisk"]["network"]["mode"] == "hostNetwork"
    assert values["voiceGateway"]["image"]["repository"].endswith("srw-voice-gateway")
    assert values["asterisk"]["image"]["repository"].endswith("srw-asterisk")


# =============================================================================
# On: the objects and what they hold
# =============================================================================


@pytest.fixture(scope="module")
def voice_docs(tmp_path_factory):
    return _docs(tmp_path_factory.mktemp("voice"), VOICE)


def test_on_renders_the_gateway_and_the_addon(voice_docs):
    assert _voice_objects(voice_docs) == sorted(
        [
            ("ConfigMap", f"{FULL}-asterisk"),
            ("ConfigMap", f"{FULL}-voice-gateway"),
            ("Deployment", f"{FULL}-asterisk"),
            ("Deployment", f"{FULL}-voice-gateway"),
            ("NetworkPolicy", f"{FULL}-voice-gateway"),
            ("Secret", f"{FULL}-voice-gateway"),
            ("Service", f"{FULL}-asterisk-ari"),
            ("Service", f"{FULL}-voice-gateway"),
            ("Service", f"{FULL}-voice-gateway-media"),
        ]
    )


def _files(tmp_path: Path, text: str, secrets: dict[str, str]) -> Path:
    """The config with /run/srw-voice moved under tmp_path, its secrets there,
    and the image's models beside it."""
    run, models = tmp_path / "run", tmp_path / "models"
    models.mkdir(exist_ok=True)
    (models / "silero_vad-v6.2.3.onnx").touch()
    for name, value in secrets.items():
        (run / name).parent.mkdir(parents=True, exist_ok=True)
        (run / name).write_text(value)
    path = tmp_path / "config.yaml"
    text = text.replace("/opt/srw-voice/models", str(models))
    path.write_text(text.replace("/run/srw-voice", str(run)))
    return path


def test_the_gateway_reads_its_rendered_config(voice_docs, tmp_path):
    text = voice_docs[("ConfigMap", f"{FULL}-voice-gateway")]["data"]["gateway.yaml"]
    webhook = "whsec_" + base64.b64encode(b"chart-test-webhook-key").decode()
    config = load_config(
        _files(
            tmp_path,
            text,
            {
                "api-key": "chart-test-api-key",
                "asterisk-password": "chart-test-password",
                "lines/reception/webhook-secret": webhook,
                "lines/hotline/webhook-secret": webhook,
            },
        )
    )
    assert (config.host, config.port) == ("0.0.0.0", 18440)
    assert config.orchestrator_url == f"http://{FULL}-orchestrator.srw.svc:8085"
    assert {name: line.connector_id for name, line in config.lines.items()} == {
        line["name"]: line["connectorId"] for line in LINES
    }
    assert config.profiles == PROFILES
    assert config.source["ari_url"] == f"http://{FULL}-asterisk-ari.srw.svc:8088"
    assert config.source["media_listen"] == "0.0.0.0:18441"
    assert config.test_control is False
    model = config.pipeline_defaults.vad_model_file
    assert model == str(tmp_path / "models/silero_vad-v6.2.3.onnx")


def test_a_pushed_voice_gets_the_images_model_of_speech(voice_docs, tmp_path):
    """The file is the one the image carries; the gateway refuses the config
    when it is not there."""
    given = _config(voice_docs)["pipeline_defaults"]
    path = given["turn"]["vad_model_file"]
    dockerfile = (ROOT / "docker/Dockerfile.voice-gateway").read_text()
    assert f"    {path}\n" in dockerfile and list(given) == ["turn"]
    model = tmp_path / "vad.onnx"
    model.touch()
    given = {"turn": {"vad_model_file": str(model)}, "playout_lead_ms": 260}
    changed = _merge(VOICE, {"voiceGateway": {"pipelineDefaults": given}})
    assert _config(_docs(tmp_path, changed))["pipeline_defaults"] == given
    assert pipeline_defaults(given) == PipelineDefaults(str(model), 260)
    none = _merge(VOICE, {"voiceGateway": {"pipelineDefaults": None}})
    assert "pipeline_defaults" not in _config(_docs(tmp_path, none))


def test_the_renderer_reads_the_addons_values(voice_docs, tmp_path):
    text = voice_docs[("ConfigMap", f"{FULL}-asterisk")]["data"]["asterisk.yaml"]
    values = load_values(
        _files(
            tmp_path,
            text,
            {
                "asterisk-password": "chart-test-password",
                "lines/reception/sip-password": "chart-test-sip",
            },
        ),
        ari_bind="10.42.0.7:8088",
    )
    lines = {line.name: line for line in values.lines}
    assert lines["reception"].mode == "register"
    assert lines["reception"].extension == "2000"
    assert lines["hotline"].mode == "peer"
    assert lines["hotline"].match == ("192.0.2.20/32",)
    assert values.media_uri == f"ws://{FULL}-voice-gateway-media.srw.svc:18441/media"
    gateway = yaml.safe_load(
        voice_docs[("ConfigMap", f"{FULL}-voice-gateway")]["data"]["gateway.yaml"]
    )
    # Both ends of ARI and the audio connection agree.
    assert values.app == gateway["source"]["app"]
    assert values.ari_user == gateway["source"]["ari_user"]
    assert values.media_connection == gateway["source"]["media_connection"]
    files = render(values)
    assert "Bridge(${SRW_HANDOVER_TO},x)" in files["extensions.conf"]


def test_secrets_stay_out_of_config_maps(voice_docs):
    secret = voice_docs[("Secret", f"{FULL}-voice-gateway")]
    generated = [base64.b64decode(v).decode() for v in secret["data"].values()]
    assert sorted(secret["data"]) == ["api-key", "asterisk-password"]
    assert secret["metadata"]["annotations"]["helm.sh/resource-policy"] == "keep"
    for kind, name in _voice_objects(voice_docs):
        if kind == "ConfigMap":
            text = yaml.safe_dump(voice_docs[(kind, name)]["data"])
            assert not any(value in text for value in generated)
            assert "whsec_" not in text


def _pod(docs: dict, name: str) -> dict:
    return docs[("Deployment", f"{FULL}-{name}")]["spec"]["template"]["spec"]


def _mounted(pod: dict) -> dict[str, tuple[str, str]]:
    (volume,) = [v for v in pod["volumes"] if v["name"] == "secrets"]
    return {
        item["path"]: (source["secret"]["name"], item["key"])
        for source in volume["projected"]["sources"]
        for item in source["secret"]["items"]
    }


def test_each_component_mounts_only_its_secret_files(voice_docs):
    gateway, asterisk = _pod(voice_docs, "voice-gateway"), _pod(voice_docs, "asterisk")
    own = f"{FULL}-voice-gateway"
    assert _mounted(gateway) == {
        "api-key": (own, "api-key"),
        "asterisk-password": (own, "asterisk-password"),
        "lines/reception/webhook-secret": ("srw-voice-lines", "reception-webhook"),
        "lines/hotline/webhook-secret": ("srw-voice-lines", "hotline-webhook"),
    }
    # The SIP passwords only for the init container that renders Asterisk's
    # config; Asterisk itself mounts no Secret.
    assert _mounted(asterisk) == {
        "asterisk-password": (own, "asterisk-password"),
        "lines/reception/sip-password": ("srw-voice-lines", "reception-sip"),
    }
    (render_container,) = asterisk["initContainers"]
    assert "secrets" in {m["name"] for m in render_container["volumeMounts"]}
    (container,) = asterisk["containers"]
    assert "secrets" not in {m["name"] for m in container["volumeMounts"]}


def test_both_run_unprivileged_on_a_read_only_root(voice_docs):
    for name in ("voice-gateway", "asterisk"):
        pod = _pod(voice_docs, name)
        assert pod["securityContext"]["fsGroup"] == 10001
        assert pod["securityContext"]["runAsNonRoot"] is True
        assert pod["automountServiceAccountToken"] is False
        for container in pod["containers"] + pod.get("initContainers", []):
            context = container["securityContext"]
            assert context["readOnlyRootFilesystem"] is True
            assert context["allowPrivilegeEscalation"] is False
            assert context["capabilities"]["drop"] == ["ALL"]
        # Writable places are memory, so no call leaves a trace on disk.
        for volume in pod["volumes"]:
            if "emptyDir" in volume:
                assert volume["emptyDir"]["medium"] == "Memory"


def test_hostnetwork_pins_asterisk_and_the_gateway_beside_it(voice_docs):
    asterisk = _pod(voice_docs, "asterisk")
    assert asterisk["hostNetwork"] is True
    assert asterisk["dnsPolicy"] == "ClusterFirstWithHostNet"
    assert asterisk["nodeSelector"] == {"kubernetes.io/hostname": "voice-node"}
    (render_container,) = asterisk["initContainers"]
    assert render_container["args"][-2:] == ["--ari-bind", "$(POD_IP):8088"]
    # Rendered into a directory of its own, which Asterisk mounts read-only.
    assert render_container["args"][2:4] == ["--out", "/etc/asterisk-rendered/etc"]
    (mount,) = [
        m for m in asterisk["containers"][0]["volumeMounts"] if m["name"] == "config"
    ]
    assert mount == {
        "name": "config",
        "mountPath": "/etc/asterisk",
        "subPath": "etc",
        "readOnly": True,
    }
    affinity = _pod(voice_docs, "voice-gateway")["affinity"]["podAffinity"]
    (term,) = affinity["requiredDuringSchedulingIgnoredDuringExecution"]
    assert term["labelSelector"]["matchLabels"]["app.kubernetes.io/component"] == (
        "asterisk"
    )
    # NetworkPolicy does not reach a hostNetwork pod: none is rendered for it.
    assert ("NetworkPolicy", f"{FULL}-asterisk") not in voice_docs
    assert ("Service", f"{FULL}-asterisk-sip") not in voice_docs


def test_both_are_recreated_never_doubled(voice_docs):
    for name in ("voice-gateway", "asterisk"):
        spec = voice_docs[("Deployment", f"{FULL}-{name}")]["spec"]
        assert spec["replicas"] == 1
        assert spec["strategy"] == {"type": "Recreate"}


# =============================================================================
# Reachability: the phone-line driver, the orchestrator, Asterisk
# =============================================================================


def test_the_gateways_api_service_admits_the_phone_line_driver(voice_docs):
    service = voice_docs[("Service", f"{FULL}-voice-gateway")]
    assert service["metadata"]["annotations"] == {
        SERVICE_EGRESS_ANNOTATION: GPT_LIVE_SIP_SPEC.name
    }
    assert [port["port"] for port in service["spec"]["ports"]] == [18440]
    media = voice_docs[("Service", f"{FULL}-voice-gateway-media")]
    assert "annotations" not in media["metadata"]
    assert [port["port"] for port in media["spec"]["ports"]] == [18441]


def test_the_gateways_policy_admits_the_driver_orchestrator_and_asterisk(
    voice_docs,
):
    policy = voice_docs[("NetworkPolicy", f"{FULL}-voice-gateway")]["spec"]
    assert policy["policyTypes"] == ["Ingress"]
    api, media = policy["ingress"]
    driver, orchestrator = api["from"]
    assert driver["namespaceSelector"]["matchLabels"] == {
        "kubernetes.io/metadata.name": f"{FULL}-connectors"
    }
    # The driver pods' own label (connector_service_launch.ServicePodIdentity).
    assert driver["podSelector"]["matchLabels"] == {
        "srw.io/driver": label_value(GPT_LIVE_SIP_SPEC.name)
    }
    assert orchestrator["podSelector"]["matchLabels"][
        "app.kubernetes.io/component"
    ] == ("orchestrator")
    assert api["ports"] == [{"protocol": "TCP", "port": 18440}]
    (asterisk,) = media["from"]
    assert asterisk["podSelector"]["matchLabels"]["app.kubernetes.io/component"] == (
        "asterisk"
    )
    assert media["ports"] == [{"protocol": "TCP", "port": 18441}]


def test_load_balancer_mode_publishes_sip_and_rtp_and_guards_ari(tmp_path):
    docs = _docs(tmp_path, _merge(VOICE, {"asterisk": LOAD_BALANCER}))
    pod = _pod(docs, "asterisk")
    assert "hostNetwork" not in pod
    assert "affinity" not in _pod(docs, "voice-gateway")
    service = docs[("Service", f"{FULL}-asterisk-sip")]["spec"]
    assert service["type"] == "LoadBalancer"
    assert service["externalTrafficPolicy"] == "Local"
    assert service["loadBalancerSourceRanges"] == ["192.0.2.10/32"]
    ports = {(p["port"], p["protocol"]) for p in service["ports"]}
    assert ports == {(5060, "UDP"), (5060, "TCP")} | {
        (port, "UDP") for port in range(10000, 10004)
    }
    policy = docs[("NetworkPolicy", f"{FULL}-asterisk")]["spec"]
    ari, phone = policy["ingress"]
    (gateway,) = ari["from"]
    assert gateway["podSelector"]["matchLabels"]["app.kubernetes.io/component"] == (
        "voice-gateway"
    )
    assert ari["ports"] == [{"protocol": "TCP", "port": 8088}]
    assert phone["from"] == [{"ipBlock": {"cidr": "192.0.2.10/32"}}]
    assert {"protocol": "UDP", "port": 10000, "endPort": 10003} in phone["ports"]
    addon = yaml.safe_load(
        docs[("ConfigMap", f"{FULL}-asterisk")]["data"]["asterisk.yaml"]
    )
    assert addon["sip"]["external_address"] == "192.0.2.50"
    # The cluster's ranges reach Asterisk without the load balancer.
    assert addon["sip"]["local_net"] == ["10.42.0.0/16", "10.43.0.0/16"]


# =============================================================================
# Catalog seeding
# =============================================================================


def _payload(docs: dict) -> dict:
    return yaml.safe_load(docs[("ConfigMap", f"{FULL}-llm-seed")]["data"]["llm.yaml"])


def test_the_profiles_are_seeded_as_live_voice_rows(voice_docs):
    payload = _payload(voice_docs)
    (endpoint,) = payload["systemEndpoints"]
    assert endpoint["label"] == "SRW voice gateway"
    assert endpoint["baseUrl"] == f"http://{FULL}-voice-gateway.srw.svc:18440/v1"
    assert endpoint["apiKeyEnv"] == "SEED_VOICE_GATEWAY_API_KEY"
    rows = {row["id"]: row for row in endpoint["models"]}
    assert set(rows) == set(PROFILES)
    assert all(row["capabilities"] == ["live_voice"] for row in rows.values())
    assert rows["echo"]["displayName"] == "Echo test"
    assert rows["echo"]["params"] == {
        "adapter": "openai-live",
        "rate_usd_per_minute": 0.02,
    }
    # A local engine prices at zero unless the operator sets a rate.
    assert rows["scripted"]["params"]["rate_usd_per_minute"] == 0
    assert "reconcile" not in endpoint  # insert-only like the rest
    # Only the gateway: llm.seed itself is off in these values.
    assert not payload["systemApiKeys"] and not payload["systemModels"]
    job = voice_docs[("Job", f"{FULL}-llm-seed")]["spec"]["template"]["spec"]
    (seed,) = job["containers"]
    env = {item["name"]: item for item in seed["env"]}
    assert env["SEED_VOICE_GATEWAY_API_KEY"]["valueFrom"]["secretKeyRef"] == {
        "name": f"{FULL}-voice-gateway",
        "key": "api-key",
    }


CASCADES = {
    "calm": {
        "engine": "cascade",
        "stt": {"base_url": "http://stt.voice.svc:8000/v1/", "model": "org/whisper-7"},
        "llm": {
            "base_url": "http://llm.voice.svc:8080/v1",
            "model": "gemma-7b",
            "context_window": 12288,
            "max_talks": 2,
            "note_role": "user",
            "temperature": 0.3,
            "extra_body": {"cache_prompt": True},
        },
        "tts": {
            "base_url": "http://stt.voice.svc:8000/v1",
            "model": "says-7",
            "voice": "10",
            "response_format": "wav",
        },
    },
    "hosted": {
        "engine": "cascade",
        "stt": {"base_url": "http://other.svc:8000/v1", "model": "org/whisper-7"},
        "llm": {"base_url": "http://llm.voice.svc:8080/v1", "model": "gemma-7b"},
        "tts": {
            "api": "elevenlabs",
            "base_url": "https://api.elevenlabs.io/v1",
            "model": "eleven_v4_turbo",
            "voice": "/run/voices/clip.wav",
            "api_key_file": "/run/srw-voice/profiles/elevenlabs",
        },
    },
}
HOSTED_KEY = {"name": "elevenlabs", "secretName": "voice-keys", "key": "eleven"}


def test_the_models_behind_the_voices_are_seeded_for_voices_only(tmp_path):
    """With them a user puts a voice together, or starts from an installed one."""
    values = {
        "voiceGateway": {
            "profiles": {**PROFILES, **CASCADES},
            "profileSecrets": [HOSTED_KEY],
        }
    }
    docs = _docs(tmp_path, _merge(VOICE, values))
    _gateway, *servers = _payload(docs)["systemEndpoints"]
    house, llm, hosted = servers
    # One endpoint per address and key; a model is seeded once.
    assert {s["label"]: s["baseUrl"] for s in servers} == {
        "Voice models at stt.voice.svc:8000/v1": "http://stt.voice.svc:8000/v1",
        "Voice models at llm.voice.svc:8080/v1": "http://llm.voice.svc:8080/v1",
        "Voice models at api.elevenlabs.io/v1 (elevenlabs)": (
            "https://api.elevenlabs.io/v1"
        ),
    }
    assert house["models"] == [
        {
            "id": "org/whisper-7-voice",
            "servedModelId": "org/whisper-7",
            "displayName": "org/whisper-7 (voice)",
            "capabilities": ["whisper"],
            "params": {"live_voice": {"only": True}},
            "enabled": True,
        },
        {
            "id": "says-7-voice",
            "servedModelId": "says-7",
            "displayName": "says-7 (voice)",
            "capabilities": ["tts"],
            "params": {
                "voice": "10",
                "live_voice": {"only": True, "response_format": "wav"},
            },
            "enabled": True,
        },
    ]
    [talks] = llm["models"]
    assert (talks["capabilities"], talks["contextWindow"]) == (["chat"], 12288)
    assert talks["params"] == {
        "live_voice": {"only": True, "max_talks": 2, "note_role": "user"},
        "request_fields": {"cache_prompt": True},
    }
    assert hosted["models"][0]["params"] == {
        "provider": "elevenlabs",
        "live_voice": {"only": True},
    }
    # Only the names of the Secret and its key leave the profile, for the Job.
    assert "apiKeyEnv" not in house and "secret" not in hosted
    job = docs[("Job", f"{FULL}-llm-seed")]["spec"]["template"]["spec"]
    env = {item["name"]: item for item in job["containers"][0]["env"]}
    assert env[hosted["apiKeyEnv"]]["valueFrom"]["secretKeyRef"] == {
        "name": "voice-keys",
        "key": "eleven",
    }
    for server in servers:
        for row in server["models"]:
            facts = row["params"]["live_voice"]
            assert row_problem(facts, row["capabilities"]) is None

    without = _merge(values, {"voiceGateway": {"catalog": {"stages": False}}})
    docs = _docs(tmp_path, _merge(VOICE, without))
    assert len(_payload(docs)["systemEndpoints"]) == 1


def test_the_gateway_joins_an_existing_seed(tmp_path):
    seed = {
        "llm": {
            "seed": {
                "enabled": True,
                "systemEndpoints": [
                    {
                        "label": "Local Gemma",
                        "baseUrl": "http://vllm.ai.svc:8000/v1",
                        "models": [{"id": "gemma-4", "capabilities": ["chat"]}],
                    }
                ],
            }
        }
    }
    payload = _payload(_docs(tmp_path, _merge(VOICE, seed)))
    labels = [endpoint["label"] for endpoint in payload["systemEndpoints"]]
    assert labels == ["Local Gemma", "SRW voice gateway"]


def test_seeding_can_be_left_to_the_admin(tmp_path):
    docs = _docs(
        tmp_path, _merge(VOICE, {"voiceGateway": {"catalog": {"seed": False}}})
    )
    assert ("ConfigMap", f"{FULL}-llm-seed") not in docs
    assert ("Job", f"{FULL}-llm-seed") not in docs


def test_an_existing_secret_replaces_the_generated_one(tmp_path):
    docs = _docs(
        tmp_path, _merge(VOICE, {"voiceGateway": {"existingSecret": "vault-voice"}})
    )
    assert ("Secret", f"{FULL}-voice-gateway") not in docs
    assert _mounted(_pod(docs, "voice-gateway"))["api-key"] == (
        "vault-voice",
        "api-key",
    )
    job = docs[("Job", f"{FULL}-llm-seed")]["spec"]["template"]["spec"]
    env = {item["name"]: item for item in job["containers"][0]["env"]}
    assert env["SEED_VOICE_GATEWAY_API_KEY"]["valueFrom"]["secretKeyRef"]["name"] == (
        "vault-voice"
    )


# =============================================================================
# What the chart refuses
# =============================================================================


SOCKET = {"voiceGateway": {"audioSocket": {"enabled": True}}}
PAGES_ONLY = {
    "voiceGateway": {
        "enabled": True,
        "profiles": PROFILES,
        "audioSocket": {"enabled": True},
    }
}
SINGLE_ORIGIN = {
    "exposure": {"mode": "single-origin", "singleOrigin": {"address": "192.0.2.80"}},
    "opencloud": {"enabled": False},
    "databases": {"neo4j": {"boltTls": {"enabled": False}}},
}


def _config(docs: dict) -> dict:
    text = docs[("ConfigMap", f"{FULL}-voice-gateway")]["data"]["gateway.yaml"]
    return yaml.safe_load(text)


def _routes_to(docs: dict, service: str) -> list[tuple[str, str]]:
    """(host, path) of every Ingress path that leads to ``service``."""
    return [
        (rule.get("host", ""), path["path"])
        for (kind, _), doc in docs.items()
        if kind == "Ingress"
        for rule in doc["spec"]["rules"]
        for path in rule["http"]["paths"]
        if path["backend"]["service"]["name"] == service
    ]


def test_without_the_audio_socket_nothing_of_it_is_rendered(voice_docs):
    assert "source" in _config(voice_docs) and "sources" not in _config(voice_docs)
    assert ("Service", f"{FULL}-voice-gateway-audio") not in voice_docs
    assert not _routes_to(voice_docs, f"{FULL}-voice-gateway-audio")
    ports = _pod(voice_docs, "voice-gateway")["containers"][0]["ports"]
    assert [p["name"] for p in ports] == ["api", "media"]


def test_phone_and_pages_share_one_gateway(tmp_path):
    docs = _docs(tmp_path, _merge(VOICE, SOCKET))
    config = _config(docs)
    assert "source" not in config
    phone, pages = config["sources"]
    assert phone == _config(_docs(tmp_path, VOICE))["source"]
    assert pages["kind"] == "socket" and pages["listen"] == "0.0.0.0:18442"
    ((host, path),) = _routes_to(docs, f"{FULL}-voice-gateway-audio")
    assert path == "/live-audio"
    assert pages["public_url"] == f"wss://{host}/live-audio"
    assert pages["allowed_origins"] == [f"https://{host}"]
    names = _voice_objects(docs)
    assert ("Service", f"{FULL}-voice-gateway-media") in names
    assert ("Service", f"{FULL}-voice-gateway-audio") in names


def test_the_orchestrator_knows_whether_pages_may_talk(voice_docs, tmp_path):
    def told(docs: dict) -> str | None:
        env = _pod(docs, "orchestrator")["containers"][0]["env"]
        return {e["name"]: e.get("value") for e in env}.get("LIVE_AUDIO_SOCKET_ENABLED")

    assert told(voice_docs) is None
    assert told(_docs(tmp_path, PAGES_ONLY)) == "true"
    # The gateway itself off: the switch alone promises nothing.
    assert told(_docs(tmp_path, SOCKET)) is None


def test_the_api_port_is_on_no_ingress(tmp_path):
    for extra in ({}, SINGLE_ORIGIN):
        docs = _docs(tmp_path, _merge(PAGES_ONLY, extra))
        assert not _routes_to(docs, f"{FULL}-voice-gateway")
        audio = docs[("Service", f"{FULL}-voice-gateway-audio")]["spec"]["ports"]
        assert [(p["port"], p["targetPort"]) for p in audio] == [(18442, 18442)]
        api = docs[("Service", f"{FULL}-voice-gateway")]["spec"]["ports"]
        assert [p["port"] for p in api] == [18440]


def test_a_gateway_for_pages_only_has_no_asterisk_part(tmp_path):
    docs = _docs(tmp_path, PAGES_ONLY)
    names = {name for _, name in _voice_objects(docs)}
    assert not {n for n in names if "asterisk" in n or n.endswith("-media")}, names
    config = _config(docs)
    assert [s["kind"] for s in config["sources"]] == ["socket"]
    assert config["lines"] == []
    pod = _pod(docs, "voice-gateway")
    assert [p["name"] for p in pod["containers"][0]["ports"]] == ["api", "live-audio"]
    assert {key for _, key in _mounted(pod).values()} == {"api-key"}
    secret = docs[("Secret", f"{FULL}-voice-gateway")]
    assert set(secret["data"]) == {"api-key"}
    ports = [
        port["port"]
        for rule in docs[("NetworkPolicy", f"{FULL}-voice-gateway")]["spec"]["ingress"]
        for port in rule["ports"]
    ]
    assert ports == [18440, 18442]


def _audio_rule(docs: dict) -> dict:
    policy = docs[("NetworkPolicy", f"{FULL}-voice-gateway")]
    (rule,) = [r for r in policy["spec"]["ingress"] if r["ports"][0]["port"] == 18442]
    return rule


def test_single_origin_serves_the_socket_at_its_one_address(tmp_path):
    docs = _docs(tmp_path, _merge(PAGES_ONLY, SINGLE_ORIGIN))
    assert _routes_to(docs, f"{FULL}-voice-gateway-audio") == [("", "/live-audio")]
    (pages,) = _config(docs)["sources"]
    assert pages["public_url"] == "wss://192.0.2.80:30443/live-audio"
    assert pages["allowed_origins"] == ["https://192.0.2.80:30443"]
    (source,) = _audio_rule(docs)["from"]
    labels = source["podSelector"]["matchLabels"]
    assert labels["app.kubernetes.io/component"] == "single-origin-gateway"


def test_who_may_reach_the_socket_can_be_narrowed(tmp_path):
    assert "from" not in _audio_rule(_docs(tmp_path, PAGES_ONLY))
    edge = {
        "edgeNamespaceSelector": {
            "matchLabels": {"kubernetes.io/metadata.name": "ingress"}
        },
        "edgePodSelector": {"matchLabels": {"app": "traefik"}},
    }
    narrowed = _merge(
        PAGES_ONLY, {"voiceGateway": {"audioSocket": {"networkPolicy": edge}}}
    )
    assert _audio_rule(_docs(tmp_path, narrowed))["from"] == [
        {
            "namespaceSelector": edge["edgeNamespaceSelector"],
            "podSelector": edge["edgePodSelector"],
        }
    ]


def test_the_talks_at_once_can_be_limited(voice_docs, tmp_path):
    assert "max_sessions" not in _config(voice_docs)
    limited = _merge(PAGES_ONLY, {"voiceGateway": {"maxSessions": 3}})
    assert _config(_docs(tmp_path, limited))["max_sessions"] == 3


def test_an_address_and_further_origins_can_be_named(tmp_path):
    named = {
        "publicUrl": "wss://talk.example.org/live-audio",
        "allowedOrigins": ["https://kiosk.example.org"],
    }
    docs = _docs(tmp_path, _merge(PAGES_ONLY, {"voiceGateway": {"audioSocket": named}}))
    (pages,) = _config(docs)["sources"]
    assert pages["public_url"] == named["publicUrl"]
    own, *further = pages["allowed_origins"]
    assert further == named["allowedOrigins"]
    # The Cockpit's own origin named once more is still one entry.
    named = {**named, "allowedOrigins": [own, *further]}
    docs = _docs(tmp_path, _merge(PAGES_ONLY, {"voiceGateway": {"audioSocket": named}}))
    (pages,) = _config(docs)["sources"]
    assert pages["allowed_origins"] == [own, *further]


def _line(**changes) -> dict:
    return {"voiceGateway": {"lines": [{**LINES[0], **changes}, LINES[1]]}}


@pytest.mark.parametrize(
    "values, fragment",
    [
        (
            {"asterisk": {"enabled": True, "nodeSelector": {"a": "b"}}},
            "asterisk.enabled needs voiceGateway.enabled",
        ),
        (
            _merge(VOICE, {"asterisk": {"enabled": False}}),
            "needs asterisk.enabled",
        ),
        (_merge(VOICE, {"voiceGateway": {"lines": []}}), "voiceGateway.lines is empty"),
        (_merge(VOICE, {"voiceGateway": {"profiles": {}}}), "profiles is empty"),
        (_merge(VOICE, _line(name="Reception")), "lowercase letters"),
        (_merge(VOICE, _line(name="hotline")), "used twice"),
        (_merge(VOICE, _line(mode="trunk")), "register or peer"),
        (_merge(VOICE, _line(passwordSecret=None)), "registered line needs"),
        (_merge(VOICE, _line(connectorId="line-1")), "connectorId"),
        (_merge(VOICE, _line(webhookSecret={"name": "x"})), "webhookSecret"),
        (
            _merge(VOICE, {"asterisk": {"nodeSelector": {}}}),
            "needs asterisk.nodeSelector",
        ),
        (
            _merge(VOICE, {"asterisk": {"network": {"mode": "loadBalancer"}}}),
            "needs asterisk.network.externalAddress",
        ),
        (
            _merge(VOICE, {"asterisk": {"network": {"mode": "nodePort"}}}),
            "hostNetwork or loadBalancer",
        ),
        (
            _merge(VOICE, {"asterisk": {"rtp": {"start": 10000, "end": 10001}}}),
            "two ports per call",
        ),
        (
            _merge(
                VOICE, {"voiceGateway": {"catalog": {"models": {"gpt-live-1": {}}}}}
            ),
            "names no profile",
        ),
        (
            _merge(PAGES_ONLY, {"asterisk": VOICE["asterisk"]}),
            "asterisk.enabled needs a phone line",
        ),
        (
            _merge(
                PAGES_ONLY,
                {
                    "voiceGateway": {
                        "audioSocket": {"publicUrl": "https://talk.example"}
                    }
                },
            ),
            "audioSocket.publicUrl",
        ),
    ],
)
def test_unusable_values_fail_the_render_with_the_fix(tmp_path, values, fragment):
    _refused(tmp_path, values, fragment)
