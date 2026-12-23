"""Stored IDE settings are the user's data, never a path or a piece of shell."""

import os
import subprocess

import pytest

from orchestrator.services import ide_settings as ide
from tests.test_ide_settings import UID, FakeSettingsDB, _wire
from tests.test_workspace_root_startup import AGENT_UID, IMAGE_PATH
from tests.test_workspace_root_startup import workspace as _workspace

workspace = _workspace


@pytest.mark.parametrize(
    "name",
    [
        "../../escaped",
        "/etc/environment",
        "snippets/../escape",
        "snippets//x.json",
        "snippets/nested/x.json",
        "snippets/..",
        "settings.json\x00",
        "snippets/x\ty.json",
        "extensions.json",
    ],
)
def test_pull_keeps_only_the_tracked_files(name):
    pulled = ide.parse_pull_output(
        _wire(name, 100, "untrusted") + _wire("settings.json", 101, "safe")
    )
    assert pulled == {"settings.json": {"content": "safe", "mtime": 101.0}}


@pytest.mark.parametrize("mtime", ["nan", "inf", "-inf"])
def test_pull_skips_a_clock_that_is_not_a_number(mtime):
    assert ide.parse_pull_output(_wire("settings.json", mtime, "untrusted")) == {}


def _run_seed(tmp_path, monkeypatch, files):
    """Run the generated script here, in a folder of its own."""
    user_dir = tmp_path / "state" / "User"
    monkeypatch.setattr(ide, "CODE_SERVER_USER_DIR", str(user_dir))
    binaries = tmp_path / "bin"
    binaries.mkdir()
    # There is no agent-host account on the test machine.
    chown = binaries / "chown"
    chown.write_text("#!/bin/sh\nexit 0\n")
    chown.chmod(0o755)
    done = subprocess.run(
        ["/bin/sh"],
        input=ide.build_seed_script(files),
        env={**os.environ, "PATH": f"{binaries}:/usr/bin:/bin"},
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert done.returncode == 0, done.stderr
    return user_dir


def test_a_stored_name_cannot_leave_the_user_folder(tmp_path, monkeypatch):
    user_dir = _run_seed(
        tmp_path,
        monkeypatch,
        {
            "../../escaped": {"content": "outside", "mtime": 100},
            "settings.json": {"content": "inside", "mtime": 101},
        },
    )
    assert not (tmp_path / "escaped").exists()
    assert (user_dir / "settings.json").read_text() == "inside"


def test_a_stored_clock_cannot_run_a_command(tmp_path, monkeypatch):
    marker = tmp_path / "ran"
    user_dir = _run_seed(
        tmp_path,
        monkeypatch,
        {
            "settings.json": {
                "content": "x",
                "mtime": f"0; /usr/bin/touch {marker}; #",
            }
        },
    )
    assert not marker.exists()
    assert not (user_dir / "settings.json").exists()


@pytest.mark.parametrize(
    "mtime",
    [True, float("nan"), float("inf"), pytest.param(10**500, id="oversized-int")],
)
def test_seed_skips_a_clock_that_is_not_a_time(tmp_path, monkeypatch, mtime):
    user_dir = _run_seed(
        tmp_path, monkeypatch, {"settings.json": {"content": "x", "mtime": mtime}}
    )
    assert not (user_dir / "settings.json").exists()


def test_a_quoted_snippet_name_survives_as_it_is(tmp_path, monkeypatch):
    name = "snippets/it's a snippet.json"
    user_dir = _run_seed(
        tmp_path, monkeypatch, {name: {"content": "exact bytes\n", "mtime": 101.25}}
    )
    assert (user_dir / name).read_text() == "exact bytes\n"
    assert (user_dir / name).stat().st_mtime == 101.25


@pytest.mark.asyncio
async def test_an_unsafe_name_is_not_stored():
    store = ide.IdeSettingsStore(FakeSettingsDB({UID: {}}))
    unsafe = {"../../escaped": {"content": "unsafe", "mtime": 100}}
    assert await store.apply_pulled_files(UID, unsafe) == []
    assert await store.get_ide_files(UID) == {}


@pytest.mark.asyncio
async def test_a_good_file_replaces_one_with_a_broken_clock():
    broken = {"settings.json": {"content": "old", "mtime": "not-a-clock"}}
    store = ide.IdeSettingsStore(FakeSettingsDB({UID: {"ide": {"files": broken}}}))
    good = {"settings.json": {"content": "new", "mtime": 100}}
    assert await store.apply_pulled_files(UID, good) == ["settings.json"]
    assert await store.get_ide_files(UID) == good


def _mount_seed(workspace, script):
    workspace.sh(
        "mkdir -p /mnt/code-server-config && cat > /mnt/code-server-config/seed.sh",
        input=script,
    )


def test_a_link_in_the_user_folder_does_not_redirect_root(workspace):
    workspace.sh("echo kept > /etc/root-only && chmod 0600 /etc/root-only")
    workspace.agent("ln -s /etc/root-only /var/lib/code-server/User/settings.json")
    _mount_seed(
        workspace,
        ide.build_seed_script({"settings.json": {"content": "x", "mtime": 100}}),
    )
    workspace.start()
    assert workspace.sh("cat /etc/root-only; stat -c %U /etc/root-only") == (
        "kept\nroot"
    )


def test_the_seed_still_delivers_the_settings(workspace):
    _mount_seed(
        workspace,
        ide.build_seed_script({"settings.json": {"content": "mine", "mtime": 100}}),
    )
    workspace.start()
    path = "/var/lib/code-server/User/settings.json"
    assert workspace.sh(f"cat {path}; echo; stat -c '%U %Y' {path}") == (
        "mine\nagent-host 100"
    )


_NOTE_EXTENSION = """cat > /usr/bin/code-server <<'EOS'
#!/bin/sh
if [ "$1" = --install-extension ]; then
    printf '%s\\n' "$(/usr/bin/id -u)" "$@" > /srv/out/extension
else
    /usr/bin/id -u > /srv/out/code-server-uid
fi
EOS"""


def _extension(version):
    return {"publisher.theme": {"version": version, "source": "openvsx", "theme": True}}


@pytest.mark.parametrize("user", ["0", AGENT_UID])
def test_an_extension_version_stays_one_argument(workspace, user):
    """As root (an older image) and as the agent (this image, and a VM)."""
    workspace.sh(_NOTE_EXTENSION)
    version = "1.0.0; /usr/bin/touch /srv/out/injected; #"
    workspace.sh(
        f"export PATH={IMAGE_PATH}\n"
        + ide.build_extension_install_script(_extension(version)),
        user=user,
    )
    assert workspace.sh("cat /srv/out/extension").splitlines() == [
        AGENT_UID,
        "--install-extension",
        f"publisher.theme@{version}",
        "--extensions-dir",
        "/var/lib/code-server/extensions",
    ]
    assert "injected" not in workspace.sh("ls /srv/out")


def test_extensions_are_installed_without_any_settings_file(workspace):
    workspace.sh(_NOTE_EXTENSION)
    _mount_seed(
        workspace,
        ide.build_seed_script({})
        + "\n"
        + ide.build_extension_install_script(_extension("1.2.3")),
    )
    workspace.start()
    assert workspace.sh("head -n 3 /srv/out/extension").splitlines() == [
        AGENT_UID,
        "--install-extension",
        "publisher.theme@1.2.3",
    ]
