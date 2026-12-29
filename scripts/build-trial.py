#!/usr/bin/env python3
"""Build a trial from an image-stamped Helm package, without sending the checkout to Docker."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import subprocess
import tarfile
import tempfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
K3S = "v1.36.7-k3s1"
NOTICES = ROOT / "docker/trial-notices"
AIRGAP = "k3s-airgap-images-amd64.tar.zst"
AIRGAP_SHA256 = "c7b8304be598b57acfe2a992b84e0e51c683ce17f0a609d694405d202689d4a0"


def normalize(image: str) -> str:
    name = image.split("@")[0]
    if "@" not in image and (
        ":" not in name.rsplit("/", 1)[-1] or name.endswith(":latest")
    ):
        raise ValueError(f"Expected a stamped image, got {image}")
    if "/" not in name:
        return "docker.io/library/" + image
    host = name.split("/", 1)[0]
    if "." not in host and ":" not in host and host != "localhost":
        return "docker.io/" + image
    return image


def inventory(documents, dynamic):
    images = {normalize(ref) for ref in dynamic}

    def visit(node):
        if isinstance(node, list):
            for entry in node:
                visit(entry)
        elif isinstance(node, dict):
            for key, value in node.items():
                if key in ("containers", "initContainers", "ephemeralContainers"):
                    for container in value:
                        if container.get("imagePullPolicy") == "Always":
                            raise ValueError(
                                f"Registry required by {container['image']}"
                            )
                        images.add(normalize(container["image"]))
                else:
                    visit(value)

    for document in documents:
        visit(document)
    return sorted(images)


def archive_tag(ref):
    # K3s expects named tags and creates repo@digest aliases from the OCI target.
    name, _, digest = ref.partition("@")
    if not digest:
        return ref
    repo = name.rsplit("/", 1)
    return repo[0] + "/" + repo[1].split(":")[0] + ":trial-" + digest.split(":")[1]


def check_descriptor(ref, descriptor):
    if "@" in ref and ref.split("@")[1] != descriptor["digest"]:
        raise ValueError(f"Preload changed the pinned manifest for {ref}")


def archive(ref, destination):
    print(f"Preloading {ref}", flush=True)
    tag = archive_tag(ref)
    subprocess.run(
        [
            "skopeo",
            "copy",
            "--quiet",
            "--retry-times",
            "3",
            "--override-os",
            "linux",
            "--override-arch",
            "amd64",
            # A digest can identify an index. Selecting only one child
            # manifest would break the Kubernetes repo@digest reference.
            *(["--all", "--preserve-digests"] if "@" in ref else []),
            f"docker://{ref}",
            f"oci-archive:{destination.name}:{tag}",
        ],
        check=True,
        cwd=destination.parent,
    )
    with tarfile.open(destination, "r:") as tar:
        (manifest,) = json.load(tar.extractfile("index.json"))["manifests"]
        check_descriptor(ref, manifest)
        if manifest["annotations"]["org.opencontainers.image.ref.name"] != tag:
            raise ValueError(f"Missing OCI image name for {ref}")
        return manifest["digest"]


def preload(images, directory):
    directory.mkdir()
    bundle = directory / AIRGAP
    release = K3S.replace("-k3s", "%2Bk3s")
    url = f"https://github.com/k3s-io/k3s/releases/download/{release}/{AIRGAP}"
    subprocess.run(["curl", "-fsSL", "--retry", "3", "-o", bundle, url], check=True)
    with bundle.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != AIRGAP_SHA256:
            raise ValueError("K3s air-gap archive checksum mismatch")
    with ThreadPoolExecutor(max_workers=4) as pool:
        tasks = [
            pool.submit(archive, ref, directory / f"{i:02}.tar")
            for i, ref in enumerate(images)
        ]
        return [task.result() for task in tasks]


def base_image():
    return next(
        line.split()[1]
        for line in (ROOT / "docker/Dockerfile.trial").read_text().splitlines()
        if line.startswith("FROM ")
    )


def k3s_sources():
    """The source archives of the K3s base: (sha256, file, url)."""
    lines = (NOTICES / "sources.txt").read_text().splitlines()
    # Notices written for another base would describe software we do not ship.
    if lines[0] != f"# {base_image()}":
        raise ValueError("Run scripts/trial-notices.py: the K3s base has changed")
    return [tuple(line.split()) for line in lines if not line.startswith("#")]


def fetch_source(entry, directory):
    checksum, name, url = entry
    target = directory / name
    command = ["curl", "-fsSL", "--retry", "5", "--retry-all-errors"]
    subprocess.run([*command, "--max-time", "300", "-o", target, url], check=True)
    if hashlib.sha256(target.read_bytes()).hexdigest() != checksum:
        raise ValueError(f"Source archive checksum mismatch: {name}")


def distribution(context, images, digests, sources):
    """Keep actual archive digests distinct from the runtime pull list."""
    directory = context / "distribution"
    directory.mkdir()
    for name in ("LICENSE", "NOTICE", "THIRD_PARTY_LICENSES.md"):
        shutil.copyfile(ROOT / name, directory / name)
    base = base_image()
    shutil.copytree(NOTICES, directory / "k3s")
    archives = directory / "k3s/sources"
    archives.mkdir()
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda entry: fetch_source(entry, archives), sources))
    lines = [f"base {base}"]
    if digests is not None:
        lines.append(f"k3s {K3S} {AIRGAP} sha256:{AIRGAP_SHA256}")
        for ref, digest in zip(images, digests, strict=True):
            lines.append(f"workload {ref} {digest}")
    (directory / "inventory.txt").write_text("\n".join(lines) + "\n")


def image_ref(image):
    if image.get("digest"):
        return image["repository"] + "@" + image["digest"]
    return image["repository"] + ":" + image["tag"]


def prepare(chart, context):
    with tarfile.open(chart, "r:gz") as tar:
        root = next(
            n.split("/")[0]
            for n in tar.getnames()
            if n.count("/") == 1 and n.endswith("/Chart.yaml")
        )
        profile = tar.extractfile(f"{root}/profiles/small.yaml").read()
        values = yaml.safe_load(tar.extractfile(f"{root}/values.yaml"))
    profile_path = context / "small.yaml"
    profile_path.write_bytes(profile)
    seeded = yaml.safe_load(profile)
    seed = yaml.safe_load((ROOT / "docker/trial/openrouter.yaml").read_text())
    seeded["llm"]["seed"].update(seed["llm"]["seed"])
    (context / "small-openrouter.yaml").write_text(yaml.safe_dump(seeded))
    rendered = subprocess.check_output(
        ["helm", "template", "srw", chart, "-n", "srw", "-f", profile_path],
    )
    # These are launched by the orchestrator after Helm has finished.
    connectors = values["connectors"]
    workspace_images = [
        values["image"]["workspaceMinimal"],
        connectors["drivers"]["shim"]["image"],
    ]
    dynamic = [values["image"]["agent"], *workspace_images]
    dynamic += [connectors["drivers"][k]["image"] for k in ("gitSwap", "mcpFront")]
    dynamic += [connectors["inPodPlane"][k]["image"] for k in ("opener", "rclone")]
    images = inventory(yaml.safe_load_all(rendered), map(image_ref, dynamic))
    (context / "images.txt").write_text("\n".join(images) + "\n")
    shutil.copyfile(chart, context / "chart.tgz")
    shutil.copytree(ROOT / "docker/trial", context / "trial")
    (context / "trial/workspace-images.txt").write_text(
        "".join(normalize(image_ref(image)) + "\n" for image in workspace_images)
    )
    return images


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "chart", type=Path, help="stamped SRW .tgz with profiles/small.yaml"
    )
    parser.add_argument("--tag", required=True, help="local image tag")
    parser.add_argument(
        "--version", default="local", help="release version for OCI metadata"
    )
    parser.add_argument(
        "--revision", default="local", help="source commit for OCI metadata"
    )
    parser.add_argument(
        "--preloaded",
        action="store_true",
        help="bundle default workload images using skopeo",
    )
    parser.add_argument("--engine", choices=["docker", "podman"], default="docker")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="srw-trial-") as tmp:
        context = Path(tmp)
        images = prepare(args.chart, context)
        digests = preload(images, context / "images") if args.preloaded else None
        distribution(context, images, digests, k3s_sources())
        subprocess.run(
            [
                args.engine,
                "build",
                # Podman's default OCI format discards HEALTHCHECK.
                *(["--format=docker"] if args.engine == "podman" else []),
                "--platform=linux/amd64",
                "--build-arg",
                f"VERSION={args.version}",
                "--build-arg",
                f"REVISION={args.revision}",
                "--build-arg",
                f"CREATED={datetime.now(timezone.utc).isoformat(timespec='seconds')}",
                "--target",
                "preloaded" if args.preloaded else "thin",
                "-f",
                ROOT / "docker/Dockerfile.trial",
                "-t",
                args.tag,
                context,
            ],
            check=True,
        )


if __name__ == "__main__":
    main()
