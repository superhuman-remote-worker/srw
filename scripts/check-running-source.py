#!/usr/bin/env python3
"""Does the local k3d cluster run the source in this tree?

Tilt now and then registers an edit and does not rebuild the agent image, or
misses a file it should have synced. Nothing turns red; the smoke test simply
behaves like the old code. This compares every source file with the one in the
agent image, the orchestrator Pod and the MCP Pod, and names what differs.

    scripts/check-running-source.py             # look once
    scripts/check-running-source.py --wait 180  # give a build time to land

It only reads. Exit code 0: the same. 1: something differs. 2: could not look.
The Tiltfile runs it after each edit as the resource `running-source`.
"""

from __future__ import annotations

import argparse
import hashlib
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
KUBECTL = ["kubectl", "--context=k3d-srw", "-n", "srw"]
CLUSTER_REGISTRY, HOST_REGISTRY = "srw-registry:5000/", "localhost:5005/"

# What each one is built from (the Tiltfile's `only=` and `sync` lists).
SOURCES = {
    "agent image": ("src/agent", "src/shared", "config"),
    "orchestrator": ("src/orchestrator", "src/shared", "config"),
    "mcp": ("src/mcp_server", "src/shared"),
}
PODS = {
    "orchestrator": ("deploy/srw-orchestrator", "orchestrator"),
    "mcp": ("deploy/srw-mcp", "mcp"),
}
REPAIR = (
    "Tilt acts on a file that is written again, even with the same bytes:\n"
    "  f=<one of the files above>; cp $f /tmp/f && cat /tmp/f > $f\n"
    "For the agent image, any one file under src/agent/ is enough. A `touch`\n"
    "often is not. Do not use `tilt trigger srw`: it uninstalls the release."
)


class CannotLook(Exception):
    """The cluster, the image or the Pod did not answer."""


def _run(command: list[str]) -> str:
    try:
        done = subprocess.run(command, capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise CannotLook(str(exc)) from exc
    if done.returncode:
        raise CannotLook((done.stderr or done.stdout).strip()[-300:])
    return done.stdout


def _is_source(path: str) -> bool:
    return "__pycache__" not in path and ".egg-info" not in path


def tree_sums(root: Path, paths: tuple[str, ...]) -> dict[str, str]:
    """The files git knows or would add, as they are on disk now."""
    listed = _run(
        ["git", "-C", str(root), "ls-files", "-z", "-co", "--exclude-standard", "--"]
        + list(paths)
    )
    return {
        name: hashlib.md5((root / name).read_bytes()).hexdigest()
        for name in listed.split("\0")
        if name and _is_source(name) and (root / name).is_file()
    }


def running_sums(target: str, paths: tuple[str, ...]) -> dict[str, str]:
    look = [
        "sh",
        "-c",
        'cd /app && find "$@" -type f ! -name "*.pyc" -exec md5sum {} +',
        "sh",
        *paths,
    ]
    if target in PODS:
        pod, container = PODS[target]
        out = _run([*KUBECTL, "exec", pod, "-c", container, "--", *look])
    else:
        image = _run(
            [*KUBECTL, "get", "configmap", "srw-config"]
            + ["-o", "jsonpath={.data.PERSISTENT_AGENT_IMAGE}"]
        ).strip()
        image = image.replace(CLUSTER_REGISTRY, HOST_REGISTRY, 1)
        out = _run(
            ["docker", "run", "--rm", "--network=none", "--entrypoint", look[0]]
            + [image, *look[1:]]
        )
    sums = (line.split("  ", 1) for line in out.splitlines() if "  " in line)
    return {name: digest for digest, name in sums if _is_source(name)}


def differences(tree: dict[str, str], running: dict[str, str]) -> list[str]:
    found = []
    for name in sorted(tree.keys() | running.keys()):
        if name not in running:
            found.append(f"missing there: {name}")
        elif name not in tree:
            found.append(f"still there:   {name}")
        elif tree[name] != running[name]:
            found.append(f"old there:     {name}")
    return found


def look(root: Path, targets: list[str]) -> dict[str, list[str]]:
    return {
        target: found
        for target in targets
        if (
            found := differences(
                tree_sums(root, SOURCES[target]), running_sums(target, SOURCES[target])
            )
        )
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--tree", type=Path, default=ROOT, help="the source tree")
    parser.add_argument("--wait", type=float, default=0, metavar="SECONDS")
    parser.add_argument("--only", action="append", choices=list(SOURCES))
    args = parser.parse_args(argv)
    targets = args.only or list(SOURCES)

    deadline = time.monotonic() + args.wait
    while True:
        problem, stale = None, {}
        try:
            stale = look(args.tree, targets)
        except CannotLook as exc:
            problem = str(exc)
        if not problem and not stale:
            print(f"The cluster runs this tree: {', '.join(targets)}.")
            return 0
        if time.monotonic() >= deadline:
            break
        time.sleep(5)

    if problem:
        print(f"Could not compare: {problem}", file=sys.stderr)
        return 2
    for target, found in stale.items():
        print(f"{target}: {len(found)} file(s) differ from the tree")
        for line in found[:10]:
            print(f"  {line}")
        if len(found) > 10:
            print(f"  and {len(found) - 10} more")
    print(REPAIR)
    return 1


if __name__ == "__main__":
    sys.exit(main())
