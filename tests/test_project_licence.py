"""The project's own licence: Apache-2.0, stated the same way everywhere.

SRW was relicensed from FSL-1.1-ALv2 to Apache-2.0. The licence is named in
several places that tools read (package metadata, image labels, the docs
footer), and an install used to need an acceptance step in the chart and in
the orchestrator. These tests keep the names in step and keep the acceptance
step from coming back, while a values file from before the change still
renders.
"""

from __future__ import annotations

import hashlib
import shutil
import subprocess
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SPDX = "Apache-2.0"
# https://www.apache.org/licenses/LICENSE-2.0.txt, byte for byte. GitHub and
# licence scanners recognise the text only when it is unchanged; the copyright
# line belongs in NOTICE, not in the appendix of this file.
APACHE_2_0_SHA256 = "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30"
OLD_LICENCE_WORDS = ("FSL-1.1", "Functional Source License", "source-available")

helm = pytest.mark.skipif(shutil.which("helm") is None, reason="Helm is not installed")


def test_the_licence_file_is_the_unchanged_apache_text():
    assert (
        hashlib.sha256((ROOT / "LICENSE").read_bytes()).hexdigest() == APACHE_2_0_SHA256
    )


def test_the_notice_names_the_project_and_its_copyright():
    notice = (ROOT / "NOTICE").read_text()
    assert notice.startswith("Superhuman Remote Worker")
    assert "Copyright" in notice


def test_package_metadata_and_image_labels_name_the_same_licence():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    assert project["license"] == SPDX
    assert project["license-files"] == ["LICENSE", "NOTICE"]
    harness = tomllib.loads((ROOT / "harnesses/claude-code/pyproject.toml").read_text())
    assert harness["project"]["license"] == SPDX
    label = f"org.opencontainers.image.licenses={SPDX}"
    assert (
        label.replace("=", '="') + '"' in (ROOT / "docker/Dockerfile.cli").read_text()
    )
    assert label in (ROOT / ".github/workflows/main.yml").read_text()


@pytest.mark.parametrize(
    "path",
    [
        "README.md",
        "CONTRIBUTING.md",
        "docs/cli.md",
        "docs-site/src/components/Footer.astro",
        "helm/README.md",
        "cli/THIRD_PARTY_NOTICES.md",
    ],
)
def test_a_page_people_read_does_not_describe_the_old_licence(path):
    paragraphs = (ROOT / path).read_text().split("\n\n")
    # The README keeps one paragraph that says what the earlier releases were
    # published under; nothing else may describe the old licence.
    text = "\n\n".join(
        p for p in paragraphs if not p.startswith("Releases up to and including")
    )
    for words in OLD_LICENCE_WORDS:
        assert words not in text, f"{path} still says {words!r}"


def test_every_cli_distribution_carries_the_notice():
    script = (ROOT / "scripts/release/build_cli.sh").read_text()
    assert 'cp "$root/NOTICE" "$stage/NOTICE"' in script
    assert "LICENSE NOTICE THIRD_PARTY_NOTICES.md srw" in script
    dockerfile = (ROOT / "docker/Dockerfile.cli").read_text()
    assert "COPY LICENSE NOTICE cli/THIRD_PARTY_NOTICES.md" in dockerfile


def test_nothing_asks_for_an_acceptance_step():
    assert (
        "LICENSE_TERMS_ACCEPTED" not in (ROOT / "src/orchestrator/main.py").read_text()
    )
    assert "LICENSE_TERMS_ACCEPTED" not in (ROOT / ".env.example").read_text()
    assert not (ROOT / "helm/templates/license-gate.yaml").exists()
    for values in ("helm/values.yaml", "helm/values.example.yaml"):
        assert "acceptTerms" not in (ROOT / values).read_text(), values


def _render(*extra: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["helm", "template", "srw", str(ROOT / "helm"), "-n", "srw", *extra],
        capture_output=True,
        text=True,
    )


@helm
def test_the_chart_renders_without_a_licence_key():
    result = _render("--set", "global.domain=example.com")
    assert result.returncode == 0, result.stderr
    assert "LICENSE_TERMS_ACCEPTED" not in result.stdout


@helm
@pytest.mark.parametrize("accepted", ["true", "false"])
def test_a_values_file_from_before_the_change_still_renders(accepted):
    result = _render(
        "--set", "global.domain=example.com", "--set", f"license.acceptTerms={accepted}"
    )
    assert result.returncode == 0, result.stderr
    assert "LICENSE_TERMS_ACCEPTED" not in result.stdout


@helm
def test_the_vm_validation_the_gate_file_used_to_include_still_runs():
    # license-gate.yaml carried the one include of srw.vmValidate. With that
    # file gone the include lives in vm-validate.yaml. This pair of settings
    # passes the schema, so only the template validation can stop the render.
    result = _render(
        "--set",
        "global.domain=example.com",
        "--set",
        "vm.mode=external",
        "--set",
        "vmController.enabled=true",
    )
    assert result.returncode != 0
    assert "vm-mode-alias-conflict" in result.stderr
