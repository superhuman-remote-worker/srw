#!/usr/bin/env python3
"""Run pip-audit on what the images install: the locks in requirements/locks/.

    python scripts/audit_dependency_locks.py [--ignore-vuln ID ...]

The dependency-audit job's own environment resolves the requirement files anew,
so it holds the newest release of everything and says nothing about a pin that
stays behind. The arguments go to pip-audit unchanged. Fix a finding with
``python scripts/lock_dependencies.py compile <role> --upgrade-package <name>``;
see requirements/README.md.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
# CI sets PYTHONSAFEPATH, which leaves the script's own directory off the path.
sys.path.insert(0, str(ROOT / "scripts"))

import lock_dependencies as locks  # noqa: E402

#: Pins a role cannot move past an advisory yet, left out of its audit. An entry
#: names the pin that holds the package back at its version of the review: once
#: that pin moves, the package is audited again.
HELD_BACK: dict[str, dict[str, tuple[str, str]]] = {
    "voice-gateway": {
        # pipecat-ai 1.12.0 requires Pillow <13 and the fixes are in 13.0.0;
        # Pipecat 1.19.0 allows it. The gateway handles audio and text and never
        # opens an image. Reviewed 2026-12-22.
        "pillow": ("pipecat-ai", "1.12.0"),
    },
}


def audited_pins(role: str, root: Path = ROOT) -> tuple[dict[str, str], list[str]]:
    """The role's pins to audit, and the names of those held back."""
    pins = locks.pinned_versions(root / locks.paths(role)[1])
    held = [
        name
        for name, (holder, version) in HELD_BACK.get(role, {}).items()
        if name in pins and pins.get(holder) == version
    ]
    return {name: pins[name] for name in pins if name not in held}, held


def audit(role: str, arguments: list[str]) -> subprocess.CompletedProcess:
    pins, _ = audited_pins(role)
    with tempfile.TemporaryDirectory(prefix="srw-lock-audit-") as directory:
        requirements = Path(directory) / f"{role}.txt"
        requirements.write_text("".join(f"{n}=={v}\n" for n, v in pins.items()))
        return subprocess.run(
            [
                sys.executable,
                str(ROOT / "scripts/retry_pip_audit.py"),
                "--",
                "pip-audit",
                "--desc",
                "--disable-pip",
                "--no-deps",
                "--requirement",
                str(requirements),
                *arguments,
            ],
            capture_output=True,
            text=True,
            check=False,
        )


def main(arguments: list[str]) -> int:
    failed = []
    with ThreadPoolExecutor(len(locks.ROLES)) as pool:
        results = pool.map(lambda role: audit(role, arguments), locks.ROLES)
        for role, result in zip(locks.ROLES, results):
            pins, held = audited_pins(role)
            print(f"== {role}: {len(pins)} pins", flush=True)
            for name in held:
                print(f"not audited: {name}, held back by {HELD_BACK[role][name][0]}")
            print(result.stdout + result.stderr, flush=True)
            if result.returncode:
                failed.append(role)
    if failed:
        print(f"lock audit failed: {', '.join(failed)}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
