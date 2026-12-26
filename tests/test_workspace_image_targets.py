"""The workspace Dockerfile builds a minimal image and a full image on top."""

from pathlib import Path
import re

REPO = Path(__file__).resolve().parents[1]
DOCKERFILE = (REPO / "docker/Dockerfile.workspace").read_text()
CONTRACT = REPO / "docker/assert-workspace-contract.sh"

MINIMAL = {
    "openssh-server",
    "tmux",
    "git",
    "python3",
    "python3-venv",
    "python3-pip",
    "zstd",
    "fuse3",
    "fuse-overlayfs",
    "ca-certificates",
    "procps",
    "curl",
    "wget",
    "jq",
    "less",
    "vim-tiny",
    "nano",
    "ripgrep",
    "zip",
    "unzip",
}
FULL_ONLY = {
    "build-essential",
    "cmake",
    "pkg-config",
    "python3-dev",
    "libssl-dev",
    "libffi-dev",
    "libpq-dev",
    "zlib1g-dev",
    "libbz2-dev",
    "libreadline-dev",
    "libsqlite3-dev",
    "nodejs",
    "postgresql-client",
    "mongodb-mongosh",
    "openjdk-17-jre-headless",
    "cypher-shell",
    "pandoc",
    "poppler-utils",
    "ffmpeg",
    "fd-find",
    "tree",
    "htop",
    "net-tools",
    "iproute2",
    "dnsutils",
    "iputils-ping",
    "lsb-release",
    "gnupg",
    "fonts-dejavu-core",
    "fonts-dejavu-mono",
}
CONTRACT_BINARIES = (
    "tmux",
    "flock",
    "timeout",
    "mktemp",
    "python3",
    "tar",
    "zstd",
    "git",
    "ssh-agent",
    "ssh-add",
    "/usr/bin/ssh-keygen",
    "code-server",
    "rclone",
    "fusermount3",
    "mountpoint",
    "fuse-overlayfs",
)


def stages() -> dict[str, str]:
    parts = re.split(r"(?m)^FROM ", DOCKERFILE)[1:]
    return {part.splitlines()[0].split(" AS ")[-1].strip(): part for part in parts}


def tokens(stage: str) -> set[str]:
    """Standalone words of a stage's instruction lines, comments left out."""
    found: set[str] = set()
    for line in stage.splitlines():
        stripped = line.strip()
        if not stripped.startswith("#"):
            found.update(stripped.replace("\\", " ").split())
    return found


def test_full_is_built_on_minimal_and_is_the_default_target():
    assert re.findall(r"(?m)^FROM (.+)$", DOCKERFILE) == [
        "ubuntu:24.04 AS minimal",
        "minimal AS full",
    ]


def test_minimal_carries_the_contract_and_no_toolchain():
    found = tokens(stages()["minimal"])
    assert MINIMAL <= found, MINIMAL - found
    assert not FULL_ONLY & found, FULL_ONLY & found


def test_full_adds_the_toolchains():
    found = tokens(stages()["full"])
    assert FULL_ONLY <= found, FULL_ONLY - found


def test_the_browser_stack_and_the_ide_are_in_minimal():
    minimal = stages()["minimal"]
    assert "playwright install --with-deps chromium" in minimal
    assert "docker/browser-exec /usr/local/bin/browser-exec" in minimal
    assert "code-server_${CODE_SERVER_VERSION}_amd64.deb" in minimal
    assert "rclone-v${SRW_RCLONE_VERSION}-linux-amd64.deb" in minimal


def last_install(stage: str) -> int:
    return max(
        stage.rfind("apt-get install"),
        stage.rfind("dpkg -i"),
        stage.rfind("npm install"),
    )


def test_both_targets_run_both_gates():
    for name, stage in stages().items():
        assert "RUN /usr/local/bin/assert-browser-stack" in stage, name
        contract = stage.rfind("RUN /usr/local/bin/assert-workspace-contract")
        assert contract > last_install(stage), name
    full = stages()["full"]
    browser = full.rfind("RUN /usr/local/bin/assert-browser-stack")
    assert browser > last_install(full)


def test_full_carries_the_pinned_kubectl_kubeconfig_connectors_need():
    """Kubeconfig connectors land in the workspace home (D1d); the shell
    needs kubectl. The pin matches the VM base image's."""
    minimal, full = stages()["minimal"], stages()["full"]
    pin = dict(re.findall(r"(?m)^ARG (SRW_KUBECTL_\w+)=(\S+)$", full))
    vm = (REPO / "docker/agent-vm-base/scripts/provision-stage1.sh").read_text()
    assert pin == dict(re.findall(r"(?m)^(SRW_KUBECTL_\w+)=(\S+)$", vm))
    assert set(pin) == {"SRW_KUBECTL_VERSION", "SRW_KUBECTL_SHA256"}
    assert '"${SRW_KUBECTL_SHA256}  /tmp/kubectl" | sha256sum -c -' in full
    assert "install -m 0755 /tmp/kubectl /usr/local/bin/kubectl" in full
    assert full.index("/usr/local/bin/kubectl") < full.rfind(
        "RUN /usr/local/bin/assert-workspace-contract"
    )
    assert "kubectl" not in minimal


def test_full_installs_node_packages_system_wide():
    # minimal sets npm_config_prefix to the home directory, which the workspace
    # volume hides. A global install in full must not land there.
    full = stages()["full"]
    assert "env -u npm_config_prefix npm install -g" in full
    assert "env -u npm_config_prefix corepack enable" in full


def test_the_entrypoint_and_user_are_set_once_in_minimal():
    minimal, full = stages()["minimal"], stages()["full"]
    assert minimal.count("ENTRYPOINT") == 1 and "ENTRYPOINT" not in full
    assert minimal.count("useradd") == 1 and "useradd" not in full
    assert minimal.count("cp -a /home/agent-host /etc/skel.agent-host") == 1
    # full must not write into the home directory: the skeleton is already taken.
    assert "/home/agent-host" not in full


def test_minimal_links_etc_mtab_for_unprivileged_fuse_unmounts():
    # fusermount3 refuses an unprivileged unmount without /etc/mtab, and
    # containerd, unlike Docker, doesn't add it.
    assert "RUN ln -sfn /proc/self/mounts /etc/mtab" in stages()["minimal"]
    assert "test -e /etc/mtab" in CONTRACT.read_text()


def test_each_target_names_its_variant():
    assert 'LABEL io.srw.workspace.variant="minimal"' in stages()["minimal"]
    assert 'LABEL io.srw.workspace.variant="full"' in stages()["full"]


def test_the_contract_script_is_installed_and_checks_the_contract():
    assert (
        DOCKERFILE.count(
            "COPY --chmod=0755 docker/assert-workspace-contract.sh "
            "/usr/local/bin/assert-workspace-contract"
        )
        == 1
    )
    script = CONTRACT.read_text()
    assert script.startswith("#!/usr/bin/env bash\n")
    for binary in CONTRACT_BINARIES:
        assert f'"{binary}"' in script, binary
    for setting in (
        "Port 30022",
        "AuthorizedKeysFile /etc/ssh/authorized_keys/%u",
        "TrustedUserCAKeys /etc/ssh/srw_user_ca.pub",
        "AuthorizedPrincipalsFile /etc/ssh/principals/%u",
    ):
        assert setting in script, setting
    assert "1.75.1" in script and "1.13" in script
    # Credential installs run /usr/bin/python3 -I, never PATH's python3.
    assert "test -x /usr/bin/python3" in script


def test_tilt_sends_the_contract_script_to_the_build():
    tiltfile = (REPO / "Tiltfile").read_text()
    assert "'docker/assert-workspace-contract.sh'," in tiltfile


# ---------------------------------------------------------------------------
# rclone is pinned once, in every image that carries it.
# ---------------------------------------------------------------------------

RCLONE_FLOOR = (1, 75, 1)
AGENT_DOCKERFILES = ("docker/Dockerfile.agent", "docker/Dockerfile.agent.dev")
AGENT_CONTRACT = REPO / "docker/assert-agent-contract.sh"


def _arg(text: str, name: str) -> str:
    found = re.findall(rf"(?m)^(?:ARG )?{name}=([^\s]+)$", text)
    assert len(found) == 1, (name, found)
    return found[0]


def _version_tuple(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in version.split("."))


def test_every_image_pins_the_same_upstream_rclone():
    """The agent image (the virtual tier's object store and its cloud folders),
    the workspace image, the VM base and the mount sidecar run one rclone
    generation, at or above the floor the agent contract gate enforces."""
    workspace_version = _arg(DOCKERFILE, "SRW_RCLONE_VERSION")
    workspace_sha = _arg(DOCKERFILE, "SRW_RCLONE_SHA256")
    assert _version_tuple(workspace_version) >= RCLONE_FLOOR
    for name in AGENT_DOCKERFILES:
        text = (REPO / name).read_text()
        assert _arg(text, "SRW_RCLONE_VERSION") == workspace_version, name
        assert _arg(text, "SRW_RCLONE_SHA256") == workspace_sha, name
    vm = (REPO / "docker/agent-vm-base/scripts/provision-stage1.sh").read_text()
    assert _arg(vm, "SRW_RCLONE_VERSION") == workspace_version
    assert _arg(vm, "SRW_RCLONE_SHA256") == workspace_sha
    sidecar = (REPO / "docker/Dockerfile.in-pod-mount").read_text()
    pinned = re.findall(
        r"(?m)^FROM rclone/rclone:([^@\s]+)@sha256:[0-9a-f]{64} ", sidecar
    )
    assert pinned == [workspace_version], pinned


def test_the_agent_images_install_rclone_pinned_not_from_apt():
    for name in AGENT_DOCKERFILES:
        text = (REPO / name).read_text()
        assert "rclone-v${SRW_RCLONE_VERSION}-linux-amd64.deb" in text, name
        assert '"${SRW_RCLONE_SHA256}  /tmp/rclone.deb" | sha256sum -c -' in text, name
        # Not the distribution package (1.60.1 on bookworm).
        assert "\n    rclone \\\n" not in text, name


def test_the_agent_images_run_the_agent_contract_gate():
    for name in AGENT_DOCKERFILES:
        text = (REPO / name).read_text()
        assert (
            text.count(
                "COPY --chmod=0755 docker/assert-agent-contract.sh "
                "/usr/local/bin/assert-agent-contract"
            )
            == 1
        ), name
        assert "RUN /usr/local/bin/assert-agent-contract" in text, name
    script = AGENT_CONTRACT.read_text()
    assert script.startswith("#!/usr/bin/env bash\n")
    floor = ".".join(str(part) for part in RCLONE_FLOOR)
    assert f'"rclone >= {floor}"' in script and f'"{floor}"' in script
    for binary in ("rclone", "node", "npx", "uvx", "git", "rg", "jq"):
        assert f'"{binary}"' in script, binary
    tiltfile = (REPO / "Tiltfile").read_text()
    assert "'docker/assert-agent-contract.sh'," in tiltfile


# ---------------------------------------------------------------------------
# The office stack: one pinned list, both images, one shared gate.
# ---------------------------------------------------------------------------

OFFICE_REQUIREMENTS = REPO / "docker/workspace-office-requirements.txt"
OFFICE_GATE = (REPO / "docker/assert-office-stack.sh").read_text()
OFFICE_APT = {
    "libreoffice-writer-nogui",
    "libreoffice-calc-nogui",
    "libreoffice-impress-nogui",
    "fonts-crosextra-carlito",
    "fonts-crosextra-caladea",
    "librsvg2-bin",
}
IMPORT_NAME = {"python-pptx": "pptx"}


def office_pins() -> list[str]:
    return [
        line.strip()
        for line in OFFICE_REQUIREMENTS.read_text().splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]


def vm_office_section() -> str:
    vm = (REPO / "docker/agent-vm-base/scripts/provision-stage1.sh").read_text()
    section = vm[vm.index("# 6b. Office and data stack") :]
    return section[: section.index("\n# 7. ")]


def test_office_pins_are_exact():
    pins = office_pins()
    assert pins
    for pin in pins:
        assert re.fullmatch(r"[a-z0-9-]+==[0-9]+(\.[0-9]+)*", pin), pin


def test_full_installs_the_office_stack_and_minimal_does_not():
    minimal, full = stages()["minimal"], stages()["full"]
    assert OFFICE_APT <= tokens(full), OFFICE_APT - tokens(full)
    assert not OFFICE_APT & tokens(minimal)
    assert "-r /tmp/workspace-office-requirements.txt" in full
    assert "workspace-office-requirements" not in minimal
    gate = full.rfind("RUN /usr/local/bin/assert-office-stack")
    assert gate > last_install(full)
    assert gate > full.rfind("pip install")


def test_the_vm_base_installs_the_same_office_stack():
    section = vm_office_section()
    assert re.findall(r'"([a-z0-9-]+==[^"]+)"', section) == office_pins()
    assert OFFICE_APT <= tokens(section), OFFICE_APT - tokens(section)


def test_the_vm_runs_the_shared_office_gate():
    stage2 = (REPO / "docker/agent-vm-base/stage2.pkr.hcl").read_text()
    assert '"../assert-office-stack.sh",' in stage2
    provision = (REPO / "docker/agent-vm-base/scripts/provision-stage2.sh").read_text()
    assert "sudo -u agent-host /usr/local/bin/assert-office-stack" in provision
    # Stage1 satisfies the gate, so a stricter gate must rebuild stage1.
    inputs = (REPO / "scripts/vm_stage1_image.py").read_text()
    assert '"docker/assert-office-stack.sh",' in inputs


def test_the_office_gate_imports_every_pinned_library():
    imported = set(re.search(r"for module in ([^;]+);", OFFICE_GATE).group(1).split())
    imported.discard("\\")
    for pin in office_pins():
        name = pin.split("==")[0]
        assert IMPORT_NAME.get(name, name) in imported, name
    # browser-use pins these; the gate still requires them.
    assert {"docx", "reportlab", "pypdf", "PIL"} <= imported


def test_tilt_and_ci_send_the_office_files_to_the_workspace_build():
    tiltfile = (REPO / "Tiltfile").read_text()
    develop = (REPO / ".github/workflows/develop.yml").read_text()
    workspace_paths = develop[develop.index("WORKSPACE_PATHS=(") :]
    workspace_paths = workspace_paths[: workspace_paths.index(")")]
    for path in (
        "docker/assert-office-stack.sh",
        "docker/workspace-office-requirements.txt",
    ):
        assert f"'{path}'," in tiltfile, path
        assert path in workspace_paths, path
