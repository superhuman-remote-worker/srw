"""The browser IDE's address (``IDE_PROXY_BASE_URL``) as the chart renders it.

"Open in Web IDE" opens ``{IDE_PROXY_BASE_URL}/api/ide/{id}/proxy/`` in a new
browser tab, so the address has to be on a host the sign-in cookie reaches.
"""

from __future__ import annotations

import shutil
import subprocess
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "helm"

pytestmark = pytest.mark.skipif(
    shutil.which("helm") is None, reason="Helm is not installed"
)


def render(values: dict) -> list[dict]:
    """Render real chart output with the minimum ordinary chart prerequisites."""

    merged = {
        "license": {"acceptTerms": True},
        "global": {"domain": "example.test"},
        **values,
    }
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml") as handle:
        yaml.safe_dump(merged, handle)
        handle.flush()
        result = subprocess.run(
            [
                "helm",
                "template",
                "ide-address",
                str(CHART),
                "--namespace",
                "ide-address",
                "--values",
                handle.name,
            ],
            check=False,
            capture_output=True,
            text=True,
        )
    assert result.returncode == 0, result.stderr
    return [document for document in yaml.safe_load_all(result.stdout) if document]


def _application_config(docs: list[dict]) -> dict[str, str]:
    return next(
        document["data"]
        for document in docs
        if document.get("kind") == "ConfigMap"
        and "COCKPIT_EXTERNAL_URL" in document.get("data", {})
    )


def _orchestrator_backends_for_api_on(docs: list[dict], host: str) -> list[str]:
    """Ingress paths on ``host`` that send ``/api/ide/…`` to the orchestrator."""

    return [
        path["path"]
        for document in docs
        if document.get("kind") == "Ingress"
        for rule in document["spec"]["rules"]
        if rule.get("host") == host
        for path in rule["http"]["paths"]
        if path["path"] in {"/", "/api"}
        and path["backend"]["service"]["name"].endswith("-orchestrator")
    ]


def test_the_ide_address_is_the_api_host_by_default() -> None:
    config = _application_config(render({}))

    assert config["SRW_COOKIE_DOMAIN"] == ".example.test"
    assert config["IDE_PROXY_BASE_URL"] == "https://api.example.test"


@pytest.mark.parametrize(
    ("layout", "cockpit_origin"),
    [
        ({}, "https://example.test"),
        (
            {
                "global": {"domain": "localhost"},
                "ingress": {"tls": {"enabled": False}},
            },
            "http://localhost",
        ),
    ],
    ids=["https", "local-http"],
)
def test_the_ide_address_is_the_cockpit_origin_with_same_origin_api_and_a_host_only_cookie(
    layout: dict, cockpit_origin: str
) -> None:
    docs = render(
        {
            **layout,
            "auth": {"bff": {"sameOriginApi": True, "cookieDomain": ""}},
        }
    )
    config = _application_config(docs)

    assert config["SRW_COOKIE_DOMAIN"] == ""
    assert config["SRW_SPA_BASE_URL"] == cockpit_origin
    assert config["IDE_PROXY_BASE_URL"] == cockpit_origin
    # The Cockpit's own host routes /api (and so /api/ide/…) to the
    # orchestrator, so the address is one the API is actually served on.
    assert _orchestrator_backends_for_api_on(
        docs, urlsplit(cockpit_origin).hostname
    ) == ["/api"]


def test_the_ide_address_stays_on_the_api_host_when_the_cookie_domain_covers_both() -> (
    None
):
    config = _application_config(
        render({"auth": {"bff": {"sameOriginApi": True, "cookieDomain": "auto"}}})
    )

    assert config["SRW_COOKIE_DOMAIN"] == ".example.test"
    assert config["IDE_PROXY_BASE_URL"] == "https://api.example.test"


@pytest.mark.parametrize(
    "bff",
    [{}, {"sameOriginApi": True, "cookieDomain": ""}],
    ids=["chart-defaults", "same-origin-api-host-only-cookie"],
)
def test_the_ide_address_is_the_public_origin_in_single_origin_mode(
    bff: dict,
) -> None:
    config = _application_config(
        render(
            {
                "exposure": {
                    "mode": "single-origin",
                    "singleOrigin": {"address": "192.0.2.10"},
                },
                # Single-origin refuses OpenCloud (no sub-path contract).
                "opencloud": {"enabled": False},
                "auth": {"bff": bff},
            }
        )
    )

    assert config["SRW_COOKIE_DOMAIN"] == ""
    assert config["IDE_PROXY_BASE_URL"] == "https://192.0.2.10:30443"
    assert config["IDE_PROXY_BASE_URL"] == config["SRW_SPA_BASE_URL"]
