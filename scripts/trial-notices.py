#!/usr/bin/env python3
"""Record the licence notices and the source archives of the trial's K3s base.

Run it after changing the FROM line of docker/Dockerfile.trial. It needs Docker,
Go and network access, takes a few minutes, and rewrites the committed files:

* docker/trial-notices/NOTICES.txt: the components and their licence texts
* docker/trial-notices/sources.txt: the source archives, by checksum, which
  scripts/build-trial.py puts into the image next to the binaries

and docker/trial-notices/alpine-libseccomp, Alpine's recipe and patches for the
libseccomp in runc.
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docker/trial-notices"
BUILDROOT_IMAGE = "docker.io/library/debian:13"
BUILDROOT_MIRROR = "https://sources.buildroot.net"
GO_BINARIES = ("k3s", "containerd-shim-runc-v2", "runc", "cni")
# Collected by Buildroot for its toolchain; neither is part of the image. GCC's
# runtime parts are covered by the GCC Runtime Library Exception.
NOT_SHIPPED = {"gcc-final", "linux-headers"}
LICENCE_FILE = re.compile(
    r"^(licen[cs]e|copying|notice|copyright|unlicense|patents)([-_.].*)?$", re.I
)
# Some files name the copyright holder first.
MPL = re.compile(r"\A.{0,300}?Mozilla Public License", re.I | re.S)

LEGAL_INFO = """
set -eux
export DEBIAN_FRONTEND=noninteractive BUILDARCH=amd64 FORCE_UNSAFE_CONFIGURE=1 BR2_DL_DIR=/w/dl
apt-get update -qq
apt-get install -y -qq build-essential cpio unzip rsync bc file wget curl python3 perl patch git ca-certificates bzip2 xz-utils
cp -r /w/k3s-root /usr/src/k3s-root
cd /usr/src/k3s-root/scripts && ./download && ./patch
cd /usr/src/buildroot && make olddefconfig && make legal-info
rm -rf /w/legal-info && cp -r output/legal-info /w/legal-info
chown -R "$OWNER" /w/legal-info /w/dl
"""


def fetch(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=120) as response:
        return response.read()


def available(url: str) -> bool:
    request = urllib.request.Request(url, method="HEAD")
    try:
        with urllib.request.urlopen(request, timeout=60):
            return True
    except urllib.error.HTTPError:
        return False


def raw(repository: str, revision: str, name: str) -> str:
    base = "https://raw.githubusercontent.com"
    return fetch(f"{base}/{repository}/{revision}/{name}").decode()


def output(*command: str, **options) -> str:
    return subprocess.run(
        command, check=True, stdout=subprocess.PIPE, text=True, **options
    ).stdout


class Notices:
    """Components, and every licence text once with the components it covers."""

    def __init__(self):
        self.components: dict[tuple[str, str], tuple[str, str]] = {}
        self.texts: dict[str, tuple[str, list[str]]] = {}

    def add(self, name, version, licence, used_in, texts):
        self.components[(name, version)] = (licence, used_in)
        if not texts:
            raise ValueError(f"No licence text for {name} {version}")
        for text in texts:
            text = text.replace("\r\n", "\n").strip("\n")
            key = " ".join(text.split()).lower()
            covered = self.texts.setdefault(key, (text, []))[1]
            if f"{name} {version}" not in covered:
                covered.append(f"{name} {version}")

    def write(self, base, path):
        rule = "=" * 78
        lines = [
            "Third-party notices for the K3s base of the SRW trial image",
            "",
            "Written by scripts/trial-notices.py. Do not edit.",
            f"Base: {base}",
            "",
            "SRW adds its own files under /opt/srw and /bin/srw-password; those are",
            "covered by /opt/srw/distribution/LICENSE. Everything else in this image is",
            "the unchanged K3s image named above, which contains the components below.",
            "The source archives of the components under the GPL, LGPL and MPL, with",
            "the build scripts and patches used for them, are in the image:",
            "/opt/srw/distribution/k3s/sources (listed in ../sources.txt). Alpine's",
            "recipe and patches for libseccomp are in ../alpine-libseccomp.",
            "",
            "Components (name, version, licence, where)",
            rule,
        ]
        for (name, version), (licence, used) in sorted(self.components.items()):
            lines.append(f"{name} | {version} | {licence} | {used}")
        lines += ["", "Licence texts and notices"]
        for text, covered in self.texts.values():
            lines += [rule, "Applies to: " + ", ".join(covered), rule, text, ""]
        path.write_text("\n".join(line.rstrip() for line in lines) + "\n")


def licence_name(texts: list[str]) -> str:
    """The licence of a Go module, for the overview. The text itself decides."""
    joined = "\n".join(texts)
    flat = " ".join(joined.split())
    found = [
        name
        for pattern, name in (
            (r"Apache License,? Version 2\.0", "Apache-2.0"),
            (r"Permission is hereby granted, free of charge", "MIT"),
            (r"Redistribution and use in source and binary forms", "BSD"),
            (r"Permission to use, copy, modify, and(/or)? distribute this", "ISC"),
        )
        if re.search(pattern, flat, re.I)
    ]
    if any(MPL.match(text) for text in texts):
        found = [*(n for n in found if n != "Apache-2.0"), "MPL-2.0"]
    return " and ".join(found) or "see text"


def base_image() -> str:
    for line in (ROOT / "docker/Dockerfile.trial").read_text().splitlines():
        if line.startswith("FROM "):
            return line.split()[1]
    raise ValueError("docker/Dockerfile.trial has no FROM line")


def extract(base: str, work: Path) -> Path:
    binaries = work / "bin"
    binaries.mkdir(exist_ok=True)
    container = output("docker", "create", base).strip()
    try:
        for name in GO_BINARIES:
            subprocess.run(
                ["docker", "cp", "-q", f"{container}:/bin/{name}", binaries / name],
                check=True,
            )
    finally:
        output("docker", "rm", container)
    return binaries


def go_modules(binaries: Path):
    """The modules linked into each binary, and the commit each was built from."""
    modules: dict[tuple[str, str], set[str]] = {}
    revisions = {}
    for name in GO_BINARIES:
        last = None
        for line in output("go", "version", "-m", binaries / name).splitlines():
            part = line.split("\t")
            if len(part) > 3 and part[1] in ("dep", "=>"):
                if part[1] == "=>":
                    modules[last].discard(name)
                last = (part[2], part[3])
                modules.setdefault(last, set()).add(name)
            elif len(part) > 2 and part[2].startswith("vcs.revision="):
                revisions[name] = part[2].split("=")[1]
    return {key: used for key, used in modules.items() if used}, revisions


def collect_go(notices: Notices, modules, work: Path) -> list[tuple[str, str, bytes]]:
    empty = work / "empty"
    empty.mkdir(exist_ok=True)
    environment = {
        **os.environ,
        "GOMODCACHE": str(work / "gomod"),
        "GOFLAGS": "-mod=mod",
        "GOTOOLCHAIN": "local",
    }

    def download(module):
        text = output(
            "go", "mod", "download", "-json", "@".join(module),
            cwd=empty, env=environment,
        )  # fmt: skip
        return module, json.loads(text)

    sources = []
    with ThreadPoolExecutor(8) as pool:
        for module, answer in pool.map(download, sorted(modules)):
            directory = Path(answer["Dir"])
            files = sorted(
                (path for path in directory.rglob("*") if path.is_file()),
                key=lambda path: (len(path.parts), str(path)),
            )
            texts = [
                path.read_text(errors="replace")
                for path in files
                if LICENCE_FILE.match(path.name)
                and path.suffix != ".go"
                and "testdata" not in path.parts
            ]
            top = [
                path.read_text(errors="replace")
                for path in files
                if path.parent == directory and LICENCE_FILE.match(path.name)
            ]
            licence = licence_name(top)
            used = "/bin/" + ", /bin/".join(sorted(modules[module]))
            notices.add(*module, licence, used, texts)
            if any(MPL.match(text) for text in top):
                escaped = re.sub(
                    r"[A-Z]", lambda match: "!" + match[0].lower(), module[0]
                )
                url = f"https://proxy.golang.org/{escaped}/@v/{module[1]}.zip"
                name = module[0].replace("/", "_") + f"@{module[1]}.zip"
                sources.append((name, url, Path(answer["Zip"]).read_bytes()))
    return sources


def collect_buildroot(notices: Notices, k3s_root: str, work: Path):
    archive = f"https://github.com/k3s-io/k3s-root/archive/refs/tags/{k3s_root}.tar.gz"
    content = fetch(archive)
    sources = [(f"k3s-root-{k3s_root}.tar.gz", archive, content)]
    tree = work / "k3s-root"
    shutil.rmtree(tree, ignore_errors=True)
    tree.mkdir()
    subprocess.run(
        ["tar", "-xz", "--strip-components=1", "-C", tree], input=content, check=True
    )
    notices.add(
        "k3s-root", k3s_root, "Apache-2.0", "/bin", [(tree / "LICENSE").read_text()]
    )
    (work / "legal-info.sh").write_text(LEGAL_INFO)
    subprocess.run(
        [
            "docker", "run", "--rm", "-e", f"OWNER={os.getuid()}:{os.getgid()}",
            "-v", f"{work}:/w:Z", BUILDROOT_IMAGE, "bash", "/w/legal-info.sh",
        ],
        check=True, stdout=sys.stderr,
    )  # fmt: skip
    (version,) = re.findall(
        r"BUILDROOT_VERSION:=([\w.-]+)", (tree / "scripts/download").read_text()
    )
    archive = (
        f"https://github.com/buildroot/buildroot/archive/refs/tags/{version}.tar.gz"
    )
    sources.append((f"buildroot-{version}.tar.gz", archive, fetch(archive)))
    legal = work / "legal-info"
    with (legal / "manifest.csv").open() as stream:
        rows = [r for r in csv.DictReader(stream) if r["PACKAGE"] not in NOT_SHIPPED]
    for row in rows:
        folder = f"{row['PACKAGE']}-{row['VERSION']}"
        texts = [
            path.read_text(errors="replace")
            for path in sorted((legal / "licenses" / folder).rglob("*"))
            if path.is_file()
        ]
        notices.add(
            row["PACKAGE"], row["VERSION"], row["LICENSE"], "tools in /bin", texts
        )
        name = row["SOURCE ARCHIVE"]
        (cached,) = (work / "dl").glob(f"*/{name}")
        url = f"{BUILDROOT_MIRROR}/{cached.parent.name}/{name}"
        if not available(url):
            # K3s takes a few packages newer than its Buildroot release has them.
            url = f"{row['SOURCE SITE'].replace('http://', 'https://')}/{name}"
            if not available(url):
                raise ValueError(f"No download address for {name}")
        sources.append((name, url, cached.read_bytes()))
    return sources


def alpine_recipe(package: str, version: str, k3s: str) -> dict[str, bytes]:
    """Alpine's build recipe and patches for a library linked into K3s."""
    dockerfile = raw("k3s-io/k3s", k3s, "Dockerfile")
    branch = re.search(r"^ARG GOLANG=\S+alpine([\d.]+)", dockerfile, re.M)[1]
    folder = f"main/{package}"
    commits = json.loads(
        fetch(
            "https://gitlab.alpinelinux.org/api/v4/projects/alpine%2Faports/repository/"
            f"commits?path={folder}&ref_name={branch}-stable&per_page=50"
        )
    )
    for commit in commits:
        base = f"https://gitlab.alpinelinux.org/alpine/aports/-/raw/{commit['id']}/{folder}"
        recipe = fetch(f"{base}/APKBUILD")
        if f"\npkgver={version}\n" not in recipe.decode():
            continue
        listed = re.search(r'^source="(.*?)"', recipe.decode(), re.M | re.S)[1]
        patches = [name for name in listed.split() if "/" not in name]
        return {
            "APKBUILD": recipe,
            **{name: fetch(f"{base}/{name}") for name in patches},
        }
    raise ValueError(f"Alpine {branch} has no {package} {version}")


def main():
    work = Path(sys.argv[1]).resolve()
    work.mkdir(parents=True, exist_ok=True)
    base = base_image()
    tag = re.search(r":(v[\d.]+)-(k3s\d+)@", base)
    k3s = f"{tag[1]}+{tag[2]}"
    version = raw("k3s-io/k3s", k3s, "scripts/version.sh")

    def pinned(name):
        return re.search(rf'^{name}="(\S+)"', version, re.M)[1]

    binaries = extract(base, work)
    modules, revisions = go_modules(binaries)
    notices = Notices()
    apache = raw("k3s-io/k3s", k3s, "LICENSE")
    notices.add("k3s", k3s, "Apache-2.0", "/bin/k3s, /bin/check-config", [apache])
    notices.add("Traefik Helm charts", k3s, "Apache-2.0", "in /bin/k3s", [apache])
    for name, repository, revision, files in (
        ("containerd (K3s fork)", "k3s-io/containerd",
         revisions["containerd-shim-runc-v2"], ("LICENSE", "NOTICE")),
        ("runc", "opencontainers/runc", revisions["runc"], ("LICENSE", "NOTICE")),
        ("CNI plugins (K3s fork)", "rancher/plugins", revisions["cni"], ("LICENSE",)),
        ("flannel CNI plugin", "flannel-io/cni-plugin",
         pinned("VERSION_FLANNEL_PLUGIN"), ("LICENSE",)),
    ):  # fmt: skip
        texts = [raw(repository, revision, file) for file in files]
        notices.add(name, revision, "Apache-2.0", "/bin", texts)

    go_version = output("go", "version", binaries / "k3s").split()[-1]
    texts = [raw("golang/go", go_version, file) for file in ("LICENSE", "PATENTS")]
    notices.add("Go", go_version, "BSD-3-Clause", ", ".join(GO_BINARIES), texts)

    sources = collect_buildroot(notices, pinned("VERSION_ROOT"), work)
    sources += collect_go(notices, modules, work)

    # Alpine packages linked into the Go programs or copied into the image.
    report = output(
        "docker", "run", "--rm", "--entrypoint", "/bin/runc", base, "--version"
    )
    seccomp = re.search(r"libseccomp: (\S+)", report)[1]
    url = (
        "https://github.com/seccomp/libseccomp/releases/download/"
        f"v{seccomp}/libseccomp-{seccomp}.tar.gz"
    )
    sources.append((f"libseccomp-{seccomp}.tar.gz", url, fetch(url)))
    # Committed, not downloaded by the build: Alpine's server refuses GitHub's
    # runners.
    shutil.rmtree(OUT / "alpine-libseccomp", ignore_errors=True)
    (OUT / "alpine-libseccomp").mkdir(parents=True)
    for name, content in alpine_recipe("libseccomp", seccomp, k3s).items():
        (OUT / "alpine-libseccomp" / name).write_bytes(content)
    notices.add(
        "libseccomp", seccomp, "LGPL-2.1", "/bin/runc",
        [raw("seccomp/libseccomp", f"v{seccomp}", "LICENSE")],
    )  # fmt: skip
    notices.add(
        "Mozilla CA certificates", "as shipped by Alpine Linux", "MPL-2.0",
        "/etc/ssl/certs/ca-certificates.crt",
        ["Source: https://gitlab.alpinelinux.org/alpine/ca-certificates\n"
         "The certificates come from Mozilla's certdata.txt, which is available under\n"
         "the Mozilla Public License 2.0, https://mozilla.org/MPL/2.0/."],
    )  # fmt: skip
    notices.add(
        "SQLite and the time zone database", "as shipped by Alpine Linux",
        "public domain", "/bin/k3s, /usr/share/zoneinfo",
        ["SQLite and the IANA time zone database are in the public domain."],
    )  # fmt: skip

    OUT.mkdir(exist_ok=True)
    notices.write(base, OUT / "NOTICES.txt")
    lines = [f"# {base}", "# sha256  file  url (written by scripts/trial-notices.py)"]
    for name, url, content in sorted(set(sources)):
        lines.append(f"{hashlib.sha256(content).hexdigest()}  {name}  {url}")
    (OUT / "sources.txt").write_text("\n".join(lines) + "\n")
    size = sum(len(content) for _, _, content in set(sources))
    print(
        f"{len(notices.components)} components, {len(notices.texts)} texts, "
        f"{len(set(sources))} source archives, {size / 1e6:.0f} MB"
    )


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: scripts/trial-notices.py WORK_DIRECTORY")
    main()
