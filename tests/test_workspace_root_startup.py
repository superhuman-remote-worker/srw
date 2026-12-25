"""The workspace container's root start-up against a home the agent wrote.

The home folder outlives the container on a volume, and the image puts its
``.local/bin`` first on ``PATH``. These tests run the real entrypoint as root in
a disposable container without a network. sshd, ssh-keygen and code-server are
stubs: this proves who runs what, not that the workspace works.
"""

import shutil
import subprocess
from pathlib import Path

import pytest

ENTRYPOINT = Path(__file__).resolve().parents[1] / "docker/workspace-entrypoint.sh"
# CI already has it for the database tests, and it is Debian like the workspace.
IMAGE = "postgres:16"
IMAGE_PATH = (
    "/home/agent-host/.local/bin:/home/agent-host/.npm-global/bin:"
    "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
)
AGENT_UID = "1000"
# Every program the entrypoint calls by its bare name, and its interpreter.
COMMANDS = (
    "base64 basename bash cat chmod chown cp dirname env grep id install ln mkdir "
    "printf sh sleep ssh-keygen su touch"
).split()

_SETUP = f"""
set -e
useradd -m -s /bin/bash -u {AGENT_UID} agent-host
echo 'PATH="{IMAGE_PATH}"' > /etc/environment
mkdir -p /etc/skel.agent-host /etc/ssh/authorized_keys /var/lib/code-server/User /srv/out
touch /etc/skel.agent-host/.from-skeleton
chown -R agent-host:agent-host /var/lib/code-server
chmod 0777 /srv/out
cat > /usr/bin/ssh-keygen <<'EOS'
#!/bin/sh
for last; do :; done
echo key > "$last"; echo key > "$last.pub"
EOS
cat > /usr/bin/code-server <<'EOS'
#!/bin/sh
printf '%s\\n' "$@" > /srv/out/code-server-args
/usr/bin/id -u > /srv/out/code-server-uid
EOS
cat > /usr/sbin/sshd <<'EOS'
#!/bin/sh
i=0
while [ ! -s /srv/out/code-server-uid ] && [ "$i" -lt 50 ]; do
    /usr/bin/sleep 0.1; i=$((i + 1))
done
EOS
cat > /usr/local/bin/link-playwright-browsers <<'EOS'
#!/bin/sh
exit 0
EOS
cat > /usr/local/bin/entrypoint.sh
chmod 0755 /usr/bin/ssh-keygen /usr/bin/code-server /usr/sbin/sshd /usr/local/bin/*
"""


def _engine() -> str | None:
    for name in ("docker", "podman"):
        if (
            shutil.which(name)
            and subprocess.run(
                [name, "info"], capture_output=True, timeout=30
            ).returncode
            == 0
        ):
            return name
    return None


class Workspace:
    def __init__(self, engine: str, container: str) -> None:
        self._exec = [engine, "exec", "-i"]
        self._container = container

    def sh(self, script: str, *, user: str = "0", input: str = "") -> str:
        """Run a script over a PATH without the agent's folders."""
        done = subprocess.run(
            [*self._exec, "--user", user, self._container, "/bin/bash", "-c", script],
            input=input,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert done.returncode == 0, done.stderr
        return done.stdout.strip()

    def agent(self, script: str, *, input: str = "") -> str:
        return self.sh(script, user=AGENT_UID, input=input)

    def plant(self, *names: str) -> None:
        """The agent leaves commands in its home that note who runs them."""
        self.agent(
            "mkdir -p ~agent-host/.local/bin && cd ~agent-host/.local/bin\n"
            f"for name in {' '.join(names)}; do\n"
            '  real="$(command -v -p "$name" || echo /usr/bin/$name)"\n'
            '  printf \'#!/bin/bash -p\\n/usr/bin/printf "%%s\\\\n" '
            '"%s $(/usr/bin/id -u)" >> /srv/out/planted\\nexec "%s" "$@"\\n\' '
            '"$name" "/usr/bin/$name" > "$name"\n'
            '  chmod 0755 "$name"\n'
            "done\n"
            "touch /srv/out/planted && chmod 0666 /srv/out/planted"
        )

    def start(self, **env: str) -> str:
        """Start as the image does: root, with the image's PATH."""
        env = {"PATH": IMAGE_PATH, "HASHED_PASSWORD": "test-only-hash", **env}
        flags = [
            part for key, value in env.items() for part in ("-e", f"{key}={value}")
        ]
        done = subprocess.run(
            [
                *self._exec,
                *flags,
                self._container,
                "/usr/local/bin/entrypoint.sh",
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert done.returncode == 0, done.stderr
        return done.stderr

    def run_by_root(self) -> list[str]:
        lines = self.sh("cat /srv/out/planted").splitlines()
        return sorted({line.split()[0] for line in lines if line.endswith(" 0")})


@pytest.fixture
def workspace():
    engine = _engine()
    if engine is None:
        pytest.skip("needs Docker or Podman")
    created = subprocess.run(
        [
            engine,
            "run",
            "-d",
            "--rm",
            "--network=none",
            "--user=0",
            "--memory=256m",
            "--entrypoint=/bin/sleep",
            IMAGE,
            "300",
        ],
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert created.returncode == 0, created.stderr
    container = created.stdout.strip()
    try:
        space = Workspace(engine, container)
        space.sh(_SETUP, input=ENTRYPOINT.read_text())
        yield space
    finally:
        subprocess.run([engine, "rm", "-f", container], capture_output=True, timeout=60)


def test_root_runs_no_command_from_the_kept_home(workspace):
    workspace.plant(*COMMANDS)
    workspace.start()
    assert workspace.run_by_root() == []


@pytest.mark.parametrize("hook", ["BASH_ENV", "function"])
def test_root_ignores_shell_hooks_from_its_environment(workspace, hook):
    workspace.agent(
        "echo '/usr/bin/id -u >> /srv/out/hook' > ~agent-host/hook; chmod 0755 ~agent-host/hook"
    )
    if hook == "BASH_ENV":
        env = {"BASH_ENV": "/home/agent-host/hook"}
    else:
        env = {"BASH_FUNC_chown%%": "() { . /home/agent-host/hook; }"}
    workspace.start(**env)
    assert workspace.sh("cat /srv/out/hook 2>/dev/null | grep -x 0 || true") == ""


def test_the_agent_keeps_its_own_commands_after_the_drop(workspace):
    workspace.agent(
        "mkdir -p ~agent-host/.local/bin && cd ~agent-host/.local/bin &&"
        " printf '#!/bin/sh\\necho own > /srv/out/own\\n"
        'exec /usr/bin/code-server "$@"\\n\' > code-server && chmod 0755 code-server'
    )
    workspace.start()
    assert workspace.sh("cat /srv/out/own") == "own"
    assert workspace.sh("cat /srv/out/code-server-uid") == AGENT_UID


def test_a_new_home_gets_its_skeleton_and_workspace_folder(workspace):
    workspace.start()
    assert workspace.sh("stat -c '%U %F' ~agent-host/workspace") == (
        "agent-host directory"
    )
    assert workspace.sh("stat -c %U ~agent-host/.from-skeleton") == "agent-host"


def test_a_workspace_link_does_not_give_away_its_target(workspace):
    workspace.agent("ln -s /etc/ssh ~agent-host/workspace")
    workspace.start()
    assert workspace.sh("stat -c %U /etc/ssh") == "root"


def test_a_root_owned_workspace_folder_is_given_back(workspace):
    """``sudo`` in the workspace, or an older image, can leave it to root."""
    workspace.sh("install -d -o root -g root -m 0755 ~agent-host/workspace")
    workspace.start()
    assert workspace.sh("stat -c '%U %G' ~agent-host/workspace") == (
        "agent-host agent-host"
    )


def test_the_ide_credential_is_the_agents_and_private(workspace):
    workspace.start()
    config = "/var/lib/code-server/.srw-auth.yaml"
    assert workspace.sh(f"stat -c '%U %a' {config}") == "agent-host 600"
    assert workspace.sh(f"cat {config}") == (
        'auth: password\nhashed-password: "test-only-hash"'
    )
    assert config in workspace.sh("cat /srv/out/code-server-args").splitlines()


def test_a_link_in_place_of_the_ide_credential_does_not_redirect_root(workspace):
    workspace.sh("echo kept > /etc/root-only && chmod 0600 /etc/root-only")
    workspace.agent("ln -s /etc/root-only /var/lib/code-server/.srw-auth.yaml")
    stderr = workspace.start()
    assert workspace.sh("cat /etc/root-only; stat -c '%U %a' /etc/root-only") == (
        "kept\nroot 600"
    )
    # Without its credential the IDE stays off; the workspace itself starts.
    assert "code-server NOT started" in stderr
    assert workspace.sh("ls /srv/out") == ""


def test_the_settings_seed_runs_as_the_agent(workspace):
    workspace.sh(
        "mkdir -p /mnt/code-server-config && "
        "echo '/usr/bin/id -u > /srv/out/seed' > /mnt/code-server-config/seed.sh"
    )
    workspace.start()
    assert workspace.sh("cat /srv/out/seed") == AGENT_UID


def test_the_container_ends_with_sshd(workspace):
    """The Pod has no liveness probe: only this end reports a dead sshd."""
    workspace.sh(
        "cat > /usr/bin/code-server <<'EOS'\n"
        "#!/bin/sh\n"
        "echo $$ > /srv/out/code-server-pid\n"
        "/usr/bin/id -u > /srv/out/code-server-uid\n"
        "exec /usr/bin/sleep 120\n"
        "EOS\n"
        "echo 'exit 7' >> /usr/sbin/sshd"
    )
    # Its output goes nowhere: code-server lives on and would hold a pipe open.
    ended = workspace.sh(
        "HASHED_PASSWORD=test-only-hash /usr/local/bin/entrypoint.sh "
        "> /dev/null 2>&1 < /dev/null; echo $?"
    )
    assert ended == "7"
    workspace.sh("kill -0 $(cat /srv/out/code-server-pid)")
