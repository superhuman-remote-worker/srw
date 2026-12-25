"""Gateway config and signer boundaries; local_voice_gateway.md §4.1, §4.4."""

import base64
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml
from aiohttp.test_utils import TestClient, TestServer

from shared.runtime.live.webhook import sign_webhook as runtime_sign
from shared.runtime.live.webhook import verify_webhook
from voice_gateway.config import ConfigError, load_config
from voice_gateway.engines import cascade
from voice_gateway.engines.cascade.settings import PipelineDefaults
from voice_gateway.server import Gateway, sign_webhook

PYTHON = sys.executable
SRC = str(Path(__file__).resolve().parents[1] / "src")


@pytest.fixture
def config_file(tmp_path):
    (tmp_path / "key").write_text("test-api-key\n")
    (tmp_path / "webhook").write_text(
        "whsec_" + base64.b64encode(b"test-signing-key").decode()
    )
    raw = {
        "listen": "127.0.0.1:18440",
        "api_key_files": ["key"],
        "orchestrator_url": "http://127.0.0.1:8085",
        "lines": [
            {
                "name": "demo",
                "connector_id": "connector",
                "webhook_secret_file": "webhook",
            }
        ],
        "profiles": {"scripted": {"engine": "scripted"}},
    }
    path = tmp_path / "gateway.yaml"
    path.write_text(yaml.safe_dump(raw))
    return path, raw


def test_the_older_source_is_a_list_of_one(config_file):
    path, raw = config_file
    assert load_config(path).sources == ({"kind": "scripted"},)
    path.write_text(yaml.safe_dump({**raw, "source": {"kind": "socket"}}))
    config = load_config(path)
    assert config.sources == ({"kind": "socket"},)
    assert config.source == {"kind": "socket"}


@pytest.mark.parametrize("lines", [[], None, "absent"])
def test_a_gateway_for_pages_alone_needs_no_line(config_file, lines):
    """What the chart renders with the socket on and no phone."""
    path, raw = config_file
    raw = {**raw, "lines": lines}
    if lines == "absent":
        del raw["lines"]
    raw["sources"] = [
        {
            "kind": "socket",
            "listen": "0.0.0.0:18442",
            "public_url": "wss://srw.example.com/live-audio",
            "allowed_origins": ["https://srw.example.com"],
        }
    ]
    path.write_text(yaml.safe_dump(raw))
    config = load_config(path)
    assert config.lines == {}
    gateway = Gateway(config)
    assert gateway.sources == (gateway.socket,)
    assert gateway.socket.settings.port == 18442


def test_a_gateway_has_every_way_in_of_its_config(config_file):
    path, raw = config_file
    raw["sources"] = [
        {"kind": "socket", "listen": "127.0.0.1:18777"},
        {"kind": "scripted"},
    ]
    path.write_text(yaml.safe_dump(raw))
    gateway = Gateway(load_config(path))
    assert [type(s).__name__ for s in gateway.sources] == [
        "SocketSource",
        "ScriptedCallSource",
    ]
    assert gateway.socket is gateway.sources[0]
    # The test-control API's calls need no page.
    assert gateway.source is gateway.sources[1]


def test_load_relative_secret_files_and_defaults(config_file):
    path, _ = config_file
    config = load_config(path)
    assert (config.host, config.port) == ("127.0.0.1", 18440)
    assert not config.test_control
    assert config.webhook_verify_ssl
    assert config.api_keys == (b"test-api-key",)
    assert config.lines["demo"].webhook_key == b"test-signing-key"
    assert "test-api-key" not in repr(config)
    assert "test-signing-key" not in repr(config)


@pytest.mark.parametrize(
    "change, message",
    [
        ({"listen": "0.0.0.0:18440", "test_control": True}, "requires loopback"),
        ({"listen": "hostname.invalid:18440"}, "listen must"),
        ({"listen": "127.0.0.1:0"}, "listen must"),
        ({"listen": "127.0.0.1:65536"}, "listen must"),
        ({"api_key_files": []}, "api_key_files"),
        ({"api_key_files": ["missing"]}, "cannot read API"),
        ({"lines": []}, "lines must"),
        ({"lines": [None]}, "each line"),
        ({"profiles": {}}, "profiles must"),
        ({"profiles": {"bad": {"engine": "unknown"}}}, "engine must be one of"),
        ({"profiles": {"bad": {"engine": "scripted", "x": 1}}}, "takes no settings"),
        ({"profiles": {"bad": None}}, "must be a mapping"),
        ({"source": "asterisk"}, "source must"),
        ({"sources": {"kind": "socket"}}, "sources must be a nonempty list"),
        ({"sources": []}, "sources must be a nonempty list"),
        ({"sources": ["socket"]}, "each of sources must be a mapping with a kind"),
        ({"sources": [{"listen": "127.0.0.1:1"}]}, "each of sources must"),
        ({"sources": [{"kind": "carrier-pigeon"}]}, "carrier-pigeon|kind must"),
        (
            {"source": {"kind": "scripted"}, "sources": [{"kind": "scripted"}]},
            "give source or sources, not both",
        ),
        (
            {"sources": [{"kind": "scripted"}, {"kind": "socket", "lead_ms": 1}]},
            r"sources\[1\]: source.lead_ms must",
        ),
        ({"sources": [{"kind": "socket"}] * 2}, "sources may name one socket"),
        ({"lines": [], "sources": [{"kind": "scripted"}]}, "lines must"),
        ({"lines": {}, "sources": [{"kind": "socket"}]}, "lines must"),
        ({"test_control": "false"}, "true or false"),
        ({"allow_remote_test_control": "yes"}, "true or false"),
        ({"webhook_verify_ssl": "no"}, "true or false"),
        ({"orchestrator_url": "ftp://example.com"}, "http(s)"),
        ({"orchestrator_url": "http://user:password@example.com"}, "http(s)"),
        ({"unexpected": "private-value"}, "unknown fields"),
    ],
)
def test_invalid_config(config_file, change, message):
    path, raw = config_file
    raw.update(change)
    path.write_text(yaml.safe_dump(raw))
    with pytest.raises(
        ConfigError, match=message.replace("(", r"\(").replace(")", r"\)")
    ):
        load_config(path)


@pytest.mark.parametrize(
    "listen, allow",
    [("[::1]:18440", False), ("localhost:18440", False), ("0.0.0.0:18440", True)],
)
def test_test_control_binding(config_file, listen, allow):
    path, raw = config_file
    raw.update(listen=listen, test_control=True, allow_remote_test_control=allow)
    path.write_text(yaml.safe_dump(raw))
    assert load_config(path).test_control


@pytest.mark.parametrize("contents", ["", "whsec_", "whsec_invalid!", "raw-secret"])
def test_invalid_secret_is_never_echoed(config_file, contents):
    path, _ = config_file
    (path.parent / "webhook").write_text(contents)
    with pytest.raises(ConfigError) as exc:
        load_config(path)
    if contents and contents != "whsec_":
        assert contents not in str(exc.value)


def test_duplicate_lines_and_connectors(config_file):
    path, raw = config_file
    raw["lines"].append(raw["lines"][0])
    path.write_text(yaml.safe_dump(raw))
    with pytest.raises(ConfigError, match="unique"):
        load_config(path)


def test_bad_yaml_does_not_echo_contents(config_file):
    path, _ = config_file
    path.write_text("api_key_files: [secret-value\n")
    with pytest.raises(ConfigError) as exc:
        load_config(path)
    assert "secret-value" not in str(exc.value)


def test_cli_invalid_config_has_clear_error(config_file):
    path, _ = config_file
    path.write_text("null")
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [SRC, env.get("PYTHONPATH")]))
    result = subprocess.run(
        [PYTHON, "-m", "voice_gateway", "--config", str(path)],
        capture_output=True,
        text=True,
        env=env,
    )
    assert result.returncode == 2
    assert "config must be a mapping" in result.stderr


def test_signer_compatible_with_runtime_verifier():
    key = b"test-signing-key"
    secret = "whsec_" + base64.b64encode(key).decode()
    body = json.dumps(
        {"type": "live.transport.incoming", "data": {"type": "sip"}}
    ).encode()
    timestamp = 1800000000
    signature = sign_webhook(key, "wh_example", timestamp, body)
    assert signature == runtime_sign(secret, "wh_example", timestamp, body)
    assert verify_webhook(
        secret,
        {
            "webhook-id": "wh_example",
            "webhook-timestamp": str(timestamp),
            "webhook-signature": signature,
        },
        body,
        now=timestamp,
    ) == json.loads(body)


def test_gateway_does_not_import_application_runtime():
    root = Path(__file__).resolve().parents[1] / "src" / "voice_gateway"
    for path in root.glob("*.py"):
        assert "from shared.runtime" not in path.read_text()
        assert "from agent" not in path.read_text()
        assert "from orchestrator" not in path.read_text()


def test_the_operators_part_of_a_pushed_voice(config_file):
    path, raw = config_file
    assert load_config(path).pipeline_defaults == PipelineDefaults(None, 200)
    (path.parent / "vad.onnx").touch()
    given = {"turn": {"vad_model_file": "vad.onnx"}, "playout_lead_ms": 320}
    path.write_text(yaml.safe_dump({**raw, "pipeline_defaults": given}))
    model = str(path.parent / "vad.onnx")
    assert load_config(path).pipeline_defaults == PipelineDefaults(model, 320)
    for wrong, message in (
        ({"turn": {"vad_model_file": "missing.onnx"}}, "must be an existing file"),
        ({"turn": {"smart_turn": False}}, "pipeline_defaults.turn"),
        ({"filler": "Moment."}, "pipeline_defaults"),
        ({"playout_lead_ms": 5}, "pipeline_defaults.playout_lead_ms"),
        ([], "pipeline_defaults"),
        ("x", "pipeline_defaults"),
    ):
        path.write_text(yaml.safe_dump({**raw, "pipeline_defaults": wrong}))
        with pytest.raises(ConfigError, match=message):
            load_config(path)


# -- what a list of the voices tells -------------------------------------------------------


def _voice(tmp_path, **more) -> dict:
    (tmp_path / "stage-key").write_text("the-stage-key\n")
    stages = {
        "stt": {"api": "elevenlabs", "model": "scribe_v3"},
        "llm": {"model": "gemma-4-12b-it", "extra_body": {"note": "in-the-request"}},
        "tts": {"model": "eleven_flash_v2_5", "api": "elevenlabs", "voice": "voice-id"},
    }
    for stage, body in stages.items():
        body["base_url"] = f"http://{stage}.example:8000/v1"
        body["api_key_file"] = "stage-key"
    (tmp_path / "own.onnx").touch()
    return {
        "engine": "cascade",
        "prompt": "The operator's words.",
        "turn": {"vad_model_file": "own.onnx"},
        **stages,
        **more,
    }


async def _listed(path) -> tuple[list[dict], str]:
    gateway = Gateway(load_config(path))
    headers = {"Authorization": "Bearer test-api-key"}
    async with TestClient(TestServer(gateway.app), headers=headers) as client:
        response = await client.get("/v1/models")
        text = await response.text()
    return json.loads(text)["data"], text


@pytest.mark.asyncio
async def test_the_list_says_what_is_behind_each_voice(
    config_file, tmp_path, monkeypatch
):
    monkeypatch.setattr(cascade, "available", lambda: True)
    monkeypatch.setattr(cascade, "preload", lambda: None)
    path, raw = config_file
    # The operator's part, which a copy gets as well.
    raw["pipeline_defaults"] = {"turn": {"vad_model_file": "own.onnx"}}
    raw["profiles"] = {
        "cascade-gpu": _voice(
            tmp_path, description="  Runs in the house.\n", language="EN"
        ),
        "cascade-plain": _voice(tmp_path),
        "line-test": {"engine": "echo", "description": "Plays you back."},
        "scripted": {"engine": "scripted", "description": ""},
    }
    path.write_text(yaml.safe_dump(raw))
    data, text = await _listed(path)
    common = {
        "object": "model",
        "owned_by": "srw-voice-gateway",
        "capabilities": ["live_voice"],
    }
    copies = [each.pop("engine") for each in data[:2]]
    assert [copy["language"] for copy in copies] == ["en", "de"]
    for copy in copies:
        assert copy["stt"] == {"model": "scribe_v3"}
        assert copy["llm"]["model"] == "gemma-4-12b-it"
        assert copy["tts"] == {"model": "eleven_flash_v2_5", "voice": "voice-id"}
    behind = {
        "format": {"stt": "elevenlabs", "llm": "openai-chat", "tts": "elevenlabs"},
        "not_copied": ["llm.extra_body.note", "prompt"],
    }
    assert data == [
        {
            "id": "cascade-gpu",
            **common,
            "description": "Runs in the house.",
            **behind,
        },
        {"id": "cascade-plain", **common, **behind},
        {"id": "line-test", **common, "description": "Plays you back."},
        {"id": "scripted", **common},
    ]
    for private in ("example", "stage-key", ".onnx", "in-the-request", "operator"):
        assert private not in text


@pytest.mark.parametrize("wrong", [7, "x" * 301, ["a"]])
def test_a_description_is_a_short_text(config_file, wrong):
    path, raw = config_file
    raw["profiles"]["scripted"]["description"] = wrong
    path.write_text(yaml.safe_dump(raw))
    with pytest.raises(ConfigError, match="profile scripted.*description"):
        load_config(path)
