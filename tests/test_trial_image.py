"""Contracts for the artifacts passed to Docker and the persistent K3s node."""

from __future__ import annotations

import hashlib
import importlib.util
import re
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
TRIAL = ROOT / "docker/trial"


def builder():
    spec = importlib.util.spec_from_file_location(
        "build_trial", ROOT / "scripts/build-trial.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_inventory_includes_hooks_init_images_and_dynamic_default_workspace():
    build = builder()
    documents = [
        {
            "kind": "Job",
            "spec": {
                "template": {
                    "spec": {
                        "initContainers": [{"image": "busybox:1.36"}],
                        "containers": [{"image": "curlimages/curl:8.11.0"}],
                    }
                }
            },
        },
        {"kind": "ConfigMap", "data": {"example": "not-an-image"}},
    ]
    assert build.inventory(documents, ["ghcr.io/a/workspace-minimal:sha-abc"]) == [
        "docker.io/curlimages/curl:8.11.0",
        "docker.io/library/busybox:1.36",
        "ghcr.io/a/workspace-minimal:sha-abc",
    ]


@pytest.mark.parametrize(
    "spec",
    [
        {"image": "example/a:latest"},
        {"image": "nginx"},
        {"image": "example/a:v1", "imagePullPolicy": "Always"},
    ],
)
def test_preload_rejects_references_that_need_a_registry(spec):
    with pytest.raises(ValueError):
        builder().inventory([{"spec": {"containers": [spec]}}], [])


def test_archive_tag_keeps_repository_and_rejects_changed_pin():
    build = builder()
    digest = "sha256:" + "f" * 64
    ref = "ghcr.io/a/shim@" + digest
    assert build.archive_tag(ref).startswith("ghcr.io/a/shim:")
    build.check_descriptor(ref, {"digest": digest})
    with pytest.raises(ValueError):
        build.check_descriptor(ref, {"digest": "sha256:" + "0" * 64})


def test_stage_refreshes_old_volume_without_wiping_state_or_copying_images(tmp_path):
    data = tmp_path / "volume"
    assets = tmp_path / "image"
    assets.mkdir()
    (assets / "images").mkdir()
    (assets / "images/app.tar").write_bytes(b"oci")
    (assets / "chart.tgz").write_bytes(b"version 1")
    (assets / "small.yaml").write_text("fullnameOverride: srw\n")
    stage = ["sh", str(TRIAL / "stage.sh"), str(assets), str(data)]
    subprocess.run(stage, check=True)
    manifest = data / "server/manifests/srw.yaml"
    first = yaml.safe_load(manifest.read_text())
    assert first["spec"]["failurePolicy"] == "abort"
    assert first["spec"]["targetNamespace"] == "srw"
    assert yaml.safe_load(first["spec"]["valuesContent"])["fullnameOverride"] == "srw"
    assert (data / "agent/images/srw-app.tar").is_symlink()
    (data / "node/password").write_bytes(b"keep")
    (assets / "chart.tgz").write_bytes(b"version 2")
    (assets / "images/app.tar").unlink()
    subprocess.run(stage, check=True)
    second = yaml.safe_load(manifest.read_text())
    assert first["spec"]["chart"] != second["spec"]["chart"]
    assert (
        data / "server/static/charts" / Path(second["spec"]["chart"]).name
    ).read_bytes() == b"version 2"
    assert (data / "node/password").read_bytes() == b"keep"
    assert not list((data / "agent/images").iterdir())


def test_foreign_cluster_or_lost_identity_is_not_adopted(tmp_path):
    data = tmp_path / "volume"
    (data / "server/db").mkdir(parents=True)
    assets = tmp_path / "assets"
    assets.mkdir()
    (assets / "chart.tgz").write_bytes(b"chart")
    (assets / "small.yaml").write_text("fullnameOverride: srw\n")
    result = subprocess.run(
        ["sh", str(TRIAL / "stage.sh"), str(assets), str(data)], capture_output=True
    )
    assert result.returncode != 0 and b"identity" in result.stderr
    assert not (data / "server/manifests/srw.yaml").exists()


def test_stamped_package_contains_the_seed_and_dynamic_workloads(tmp_path):
    import json
    import shutil

    if not shutil.which("helm") or not list((ROOT / "helm/charts").glob("*.tgz")):
        pytest.skip("requires helm and vendored chart dependencies")
    chart = tmp_path / "chart"
    shutil.copytree(ROOT / "helm", chart)
    values = yaml.safe_load((chart / "values.yaml").read_text())
    for image in values["image"].values():
        if isinstance(image, dict) and "repository" in image:
            image.update(tag="sha-1234567")
    for section in ["drivers", "inPodPlane"]:
        for component in values["connectors"][section].values():
            if isinstance(component, dict) and "image" in component:
                component["image"].update(
                    tag="sha-1234567", digest="sha256:" + "a" * 64
                )
    (chart / "values.yaml").write_text(json.dumps(values))
    subprocess.run(["helm", "package", chart, "-d", tmp_path], check=True)
    (package,) = tmp_path.glob("*.tgz")
    assets = tmp_path / "assets"
    assets.mkdir()
    images = builder().prepare(package, assets)
    assert (assets / "chart.tgz").read_bytes() == package.read_bytes()
    assert (assets / "images.txt").read_text().splitlines() == sorted(set(images))
    assert any("srw-workspace-minimal:sha-1234567" in img for img in images)
    assert any("srw-fuse-opener@sha256:" in img for img in images)
    assert any("srw-agent:sha-1234567" in img for img in images)
    assert not any("srw-workspace:" in img for img in images)
    assert (assets / "trial/workspace-images.txt").read_text().splitlines() == [
        next(img for img in images if "srw-workspace-minimal:" in img),
        next(img for img in images if "srw-driver-shim@" in img),
    ]

    data = tmp_path / "data"
    stage = ["sh", str(TRIAL / "stage.sh"), str(assets), str(data)]
    subprocess.run(stage, check=True)
    manifest = data / "server/manifests/srw.yaml"
    assert "srw-trial-openrouter" not in manifest.read_text()
    (data / ".srw-openrouter").touch()
    subprocess.run(stage, check=True)
    seeded = yaml.safe_load(manifest.read_text())["spec"]["valuesContent"]
    seed = yaml.safe_load(seeded)["llm"]["seed"]
    assert seed["enabled"] and set(seed["defaults"]) == {"chat", "auxiliary"}
    assert seed["systemApiKeys"]["openrouter"]["secretName"] == "srw-trial-openrouter"
    rendered = subprocess.check_output(
        ["helm", "template", "srw", package, "-n", "srw", "-f", "-"],
        input=seeded,
        text=True,
    )
    assert 'name: "srw-trial-openrouter"' in rendered
    jobs = [d for d in yaml.safe_load_all(rendered) if d and d["kind"] == "Job"]
    job = next(d for d in jobs if d["metadata"]["name"] == "srw-llm-seed")
    assert job["spec"]["activeDeadlineSeconds"] == 1500
    spec = job["spec"]["template"]["spec"]
    assert "1200s" in spec["initContainers"][-1]["command"][-1]
    key = next(
        x
        for x in spec["containers"][0]["env"]
        if x["name"] == "SEED_OPENROUTER_API_KEY"
    )
    assert key["valueFrom"]["secretKeyRef"]["optional"] is False
    assert set(builder().inventory(yaml.safe_load_all(rendered), [])) <= set(images)


def test_prefetch_skips_offline_and_cached_images_and_tolerates_failure(
    tmp_path, monkeypatch
):
    import os

    calls = tmp_path / "calls"
    monkeypatch.setenv("PATH", str(tmp_path) + ":" + os.environ["PATH"])
    monkeypatch.setenv("CALLS", str(calls))
    crictl = tmp_path / "crictl"
    crictl.write_text("""#!/bin/sh
echo "$*" >>"$CALLS"
case "$1" in
    info) exit 0 ;;
    inspecti) test "$2" = cached ;;
    pull) exit 1 ;;
esac
""")
    crictl.chmod(0o755)
    (tmp_path / "trial").mkdir()
    (tmp_path / "trial/workspace-images.txt").write_text("missing\ncached\n")
    bundle = tmp_path / "images" / builder().AIRGAP
    bundle.parent.mkdir()
    bundle.touch()
    command = ["sh", TRIAL / "prefetch.sh", tmp_path]
    subprocess.run(command, check=True, timeout=5)
    assert not calls.exists()
    bundle.unlink()
    subprocess.run(command, check=True, timeout=5)
    assert calls.read_text().splitlines() == [
        "info",
        "inspecti missing",
        "pull --pull-timeout=5m missing",
        "inspecti cached",
    ]


def test_packaging_uses_matching_k3s_release():
    assert (
        f"/rancher/k3s:{builder().K3S}@sha256:"
        in (ROOT / "docker/Dockerfile.trial").read_text()
    )


@pytest.mark.parametrize("engine", ["docker", "podman"])
def test_build_keeps_docker_healthcheck_on_both_engines(monkeypatch, engine):
    import sys

    build = builder()
    monkeypatch.setattr(
        sys,
        "argv",
        ["build-trial.py", "chart.tgz", "--tag", "trial", "--engine", engine],
    )
    monkeypatch.setattr(build, "prepare", lambda chart, context: [])
    monkeypatch.setattr(build, "k3s_sources", list)
    commands = []
    monkeypatch.setattr(
        build.subprocess, "run", lambda command, check: commands.append(command)
    )
    build.main()
    (command,) = commands
    assert command[:2] == [engine, "build"]
    assert ("--format=docker" in command) == (engine == "podman")


def test_health_rejects_cockpit_fallback_for_api_and_identity(tmp_path, monkeypatch):
    import os

    kubectl = tmp_path / "kubectl"
    kubectl.write_text("""#!/bin/sh
case "$*" in
    *"get deployment srw-agent-stateless"*) echo 1 ; exit 0 ;;
    *"get node "*) echo 192.0.2.1 ; exit 0 ;;
    *"/api/health") if [ "$FALLBACK" != api ]; then echo '{"status":"ok"}'; exit 0; fi ;;
    *openid-configuration) if [ "$FALLBACK" != identity ]; then echo '{"issuer":"https://localhost:8443/identity/realms/srw"}'; exit 0; fi ;;
esac
echo '<app-root></app-root>'
""")
    kubectl.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path) + ":" + os.environ["PATH"])
    check = (
        (TRIAL / "health.sh")
        .read_text()
        .replace("/run/srw-installed", str(tmp_path / "installed"))
    )
    assert subprocess.run(["sh", "-c", check]).returncode != 0
    (tmp_path / "installed").touch()
    for fallback in ["api", "identity", "none"]:
        monkeypatch.setenv("FALLBACK", fallback)
        assert (subprocess.run(["sh", "-c", check]).returncode == 0) == (
            fallback == "none"
        )


@pytest.mark.parametrize("preloaded", [True, False])
def test_distribution_inventory_tracks_actual_bundles_and_notices(tmp_path, preloaded):
    build = builder()
    image = "docker.io/test/app:v1"
    digest = "sha256:" + "a" * 64
    build.distribution(tmp_path, [image], [digest] if preloaded else None, [])
    directory = tmp_path / "distribution"
    assert (directory / "k3s/NOTICES.txt").stat().st_size > 100_000
    assert (directory / "k3s/alpine-libseccomp/APKBUILD").is_file()
    for name in ("NOTICE", "LICENSE", "THIRD_PARTY_LICENSES.md"):
        assert (directory / name).read_bytes() == (ROOT / name).read_bytes()
    lines = (directory / "inventory.txt").read_text().splitlines()
    assert lines[0].startswith(f"base docker.io/rancher/k3s:{build.K3S}@sha256:")
    if preloaded:
        assert lines[1:] == [
            f"k3s {build.K3S} {build.AIRGAP} sha256:{build.AIRGAP_SHA256}",
            f"workload {image} {digest}",
        ]
    else:
        assert len(lines) == 1


def test_the_k3s_notices_and_sources_belong_to_the_base_and_cover_the_copyleft():
    build = builder()
    sources = build.k3s_sources()
    base = build.base_image()
    notices = (build.NOTICES / "NOTICES.txt").read_text()
    assert f"\nBase: {base}\n" in notices
    listed = notices.split("Licence texts and notices")[0].splitlines()
    components = [line.split(" | ") for line in listed if line.count(" | ") == 3]
    assert {"k3s", "busybox", "coreutils", "runc"} <= {name for name, *_ in components}
    files = " ".join(name.replace("_", "/") for _, name, _ in sources)
    for name, version, licence, _ in components:
        # Alpine's certificate bundle is itself in source form.
        if not re.search("GPL|MPL", licence) or name == "Mozilla CA certificates":
            continue
        assert re.search(rf"[-@]v?{re.escape(version)}(\.|\s)", files), name
        stem = name.replace("_", "/").removeprefix("lib")
        assert stem.rstrip("0123456789") in files, name
    for checksum, name, url in sources:
        assert re.fullmatch("[0-9a-f]{64}", checksum)
        assert "/" not in name and url.startswith("https://")
        # It answers GitHub's runners with 418, which stopped a trial build.
        assert "alpinelinux.org" not in url


def test_a_new_k3s_base_needs_new_notices(monkeypatch):
    build = builder()
    monkeypatch.setattr(
        build, "base_image", lambda: "docker.io/rancher/k3s:v9@sha256:0"
    )
    with pytest.raises(ValueError, match="trial-notices.py"):
        build.k3s_sources()


def test_a_changed_source_archive_is_refused(tmp_path):
    build = builder()
    archive = tmp_path / "upstream.tar"
    archive.write_bytes(b"source")
    good = hashlib.sha256(b"source").hexdigest()
    build.fetch_source((good, "a.tar", archive.as_uri()), tmp_path)
    assert (tmp_path / "a.tar").read_bytes() == b"source"
    with pytest.raises(ValueError, match="checksum"):
        build.fetch_source(("0" * 64, "b.tar", archive.as_uri()), tmp_path)
