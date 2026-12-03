"""The run record's scrubbing rules (orchestrator.services.run_record_scrub)."""

from __future__ import annotations

import hashlib
import json

from orchestrator.services.run_record_scrub import (
    delivered_changes,
    is_secret_like_key,
    scrub_for_record,
    strip_url_credentials,
)

SECRETS = [
    "sk-live-model-key",
    "aux-key-123",
    "rerank-key-456",
    "hunter2",
    "Bearer caller-token-789",
    "lease-token-abc",
    "dsn-pass",
    "query-key-xyz",
    "cookie-value",
]


def _seeded() -> dict:
    return {
        "agent": {
            "llm": {
                "model": "deepseek-v4-flash",
                "provider": "openai",
                "base_url": "https://user:query-key-xyz@llm.example.test:8443/v1?key=query-key-xyz#frag",
                "api_key": "sk-live-model-key",
                "tls_pinned_cert": "-----BEGIN CERTIFICATE-----",
                "max_tokens": 4096,
                "model_max_context_tokens": 131072,
                "extra_headers": {
                    "Anthropic-Beta": "oauth-2025-04-20",
                    "Authorization": "Bearer caller-token-789",
                },
            },
            "auxiliary": {"model": "aux", "api_key": "aux-key-123"},
            "memory": {"reranker": {"api_key": "rerank-key-456", "top_k": 64}},
            "env_keys": {
                "EMBEDDING_API_KEY": "sk-live-model-key",
                "EMBEDDING_BASE_URL": "http://emb.example.test:8080/v1",
                "SERVICE_PASSWORD": "hunter2",
            },
            "workspace": {
                "remote": {
                    "host": "ws.example.test",
                    "port": 22,
                    "ssh_private_key": "k",
                },
                "mounts": [{"name": "data", "rclone_spec": "secret-spec"}],
            },
            "connector": {
                "lease_token": "lease-token-abc",
                "dsn": "postgresql://u:dsn-pass@db:5432/x",
                "cookie": "cookie-value",
            },
        }
    }


def test_no_seeded_secret_survives() -> None:
    body = json.dumps(scrub_for_record(_seeded()))
    for secret in SECRETS:
        assert secret not in body, secret
    assert "BEGIN CERTIFICATE" not in body
    assert "secret-spec" not in body
    assert "ssh_private_key" not in body


def test_kept_values() -> None:
    scrubbed = scrub_for_record(_seeded())["agent"]
    llm = scrubbed["llm"]
    assert llm["base_url"] == "https://llm.example.test:8443/v1"
    assert llm["provider"] == "openai"
    assert llm["max_tokens"] == 4096
    assert llm["model_max_context_tokens"] == 131072
    assert llm["extra_headers"]["Anthropic-Beta"] == "oauth-2025-04-20"
    expected = "sha256:" + hashlib.sha256(b"Bearer caller-token-789").hexdigest()
    assert llm["extra_headers"]["Authorization"] == expected
    assert scrubbed["env_keys"] == {
        "EMBEDDING_BASE_URL": "http://emb.example.test:8080/v1"
    }
    assert scrubbed["workspace"]["remote"] == {"host": "ws.example.test", "port": 22}
    assert scrubbed["memory"]["reranker"] == {"top_k": 64}


def test_input_is_not_mutated() -> None:
    value = _seeded()
    before = json.dumps(value, sort_keys=True)
    scrub_for_record(value)
    assert json.dumps(value, sort_keys=True) == before


def test_url_rules() -> None:
    assert strip_url_credentials("not a url") == "not a url"
    assert strip_url_credentials("http://h:1/p?q=1") == "http://h:1/p"
    assert strip_url_credentials("https://a:b@h/p") == "https://h/p"
    assert strip_url_credentials("https://[::1]:8080/v1?k=v") == "https://[::1]:8080/v1"
    assert strip_url_credentials("bolt://neo4j:7687") == "bolt://neo4j:7687"


def test_key_rule() -> None:
    for key in (
        "password",
        "DB_PASSWORD",
        "client_secret",
        "access_token",
        "token",
        "Authorization",
        "x_apikey",
        "credentials",
        "dsn",
        "lease",
    ):
        assert is_secret_like_key(key), key
    for key in (
        "max_tokens",
        "model_max_context_tokens",
        "provider",
        "base_url",
        "tokenizer",
        "host",
        "leases_ok",
    ):
        assert not is_secret_like_key(key), key


def test_delivered_changes() -> None:
    stored = {
        "agent": {"llm": {"model": "m", "base_url": None}, "tools": ["a"]},
        "old": 1,
    }
    delivered = {
        "agent": {
            "llm": {"model": "m", "base_url": "https://u:p@h/v1", "api_key": "sk-x"},
            "tools": ["a", "b"],
            "network": {"tier": "no-internet", "public_internet": False},
        }
    }
    changes = delivered_changes(stored, delivered)
    assert changes == {
        "set": {
            "/agent/llm/base_url": "https://h/v1",
            "/agent/network": {"tier": "no-internet", "public_internet": False},
            "/agent/tools": ["a", "b"],
        },
        "removed": ["/old"],
    }
    assert "sk-x" not in json.dumps(changes)


def test_pointer_escaping() -> None:
    changes = delivered_changes({}, {"a/b": {"c~d": 1}})
    assert changes["set"] == {"/a~1b": {"c~d": 1}}
