#!/usr/bin/env python3
"""Third-party license policy gate + THIRD_PARTY_LICENSES.md generator.

Single source of truth for which licenses are allowed in the *bundled* set —
the Python packages installed into our images and the npm production packages
bundled into the cockpit build. Server software the Helm chart pulls from public
registries (Neo4j, PostgreSQL, MongoDB) is NOT in scope here; we reference those
images, we don't convey them. Their *client drivers* (neo4j, psycopg, pymongo)
ARE bundled and so ARE covered.

Two responsibilities, one parsed inventory:

  --check    Classify every bundled dependency and FAIL (exit 1) if any carries
             a denied license (strong copyleft / source-available). UNKNOWN
             licenses warn by default; --strict escalates them to failures.
             This is the CI gate (runs inside the dependency-audit job).

  --write P  Additionally regenerate the inventory + NOTICE sections of the
             THIRD_PARTY_LICENSES.md at path P, injecting between the
             `<!-- BEGIN: id -->` / `<!-- END: id -->` markers. Curated prose
             outside those markers is preserved.

Python licenses come from `pip-licenses` (reads installed package metadata); npm
licenses come straight from `cockpit/package-lock.json` (no install, network, or
node_modules needed). Pass --pip-json / --npm-lock-json to feed pre-captured JSON
instead (used by the unit tests).

Because the Python side reads *installed* metadata, a requirements file that was
never installed is invisible to both the gate and the inventory. Install all
three runtime requirements files (root + orchestrator + orchestrator/mcp) before
running, and keep the CI install steps naming all three.

Exit codes:
  0  clean
  1  policy failure — a denied (or, under --strict, unknown) license is present
  2  collector failure — the inventory could not be built, so nothing is known.
     Callers that tolerate 1 (e.g. the develop `license-inventory` job, which
     lets the blocking dependency-audit job own policy) must still fail on 2.

Policy is data, not code — tune ALLOW_TOKENS / WEAK_TOKENS / DENY_TOKENS and the
per-package OVERRIDES below. Mirrors the explicit, override-able style of the
pip-audit ignore list and the npm-audit gate in .github/workflows/.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DOC = REPO_ROOT / "THIRD_PARTY_LICENSES.md"
COCKPIT_DIR = REPO_ROOT / "cockpit"

# --- Policy -----------------------------------------------------------------
# Categories: ALLOW (permissive, ship freely), WEAK (weak copyleft — fine when
# used as an unmodified, replaceable library, which is our case for every one of
# these), DENY (strong copyleft or source-available — must NOT enter the bundled
# set: a GPL/AGPL Python lib pip-installed into an image WOULD reach our code).
#
# Substring match against the lowercased license string. Order in classify()
# matters: AGPL and LGPL both contain "gpl", so they are tested before GPL.

DENY_TOKENS = (
    "agpl", "affero",
    "sspl", "server side public",
    # Business Source License: "BUSL-1.1" is the current SPDX id, "BSL 1.1" the
    # old spelling. Match the *version* — a bare "bsl-1" also matches BSL-1.0,
    # which is the Boost Software License, a permissive MIT-alike (it reaches us
    # via torch's "... AND BSL-1.0 AND MIT" expression).
    "business source", "busl", "bsl-1.1", "bsl 1.1",
    "commons clause",
    "elastic license", "elastic-2", "elastic 2",
    "prosperity", "polyform",
    "proprietary", "commercial",
    # Plain GPL is denied too, but checked after LGPL in classify().
)

WEAK_TOKENS = (
    "lgpl", "lesser general public",
    "mpl-2", "mpl 2", "mozilla public",
    "eclipse public", "epl-",
)

ALLOW_TOKENS = (
    "mit", "bsd", "apache", "isc",
    "python software foundation", "psf", "python-2.0",
    # "bsl-1.0" is the SPDX id of the Boost Software License (permissive) —
    # not to be confused with the Business Source License, denied above.
    "zlib", "0bsd", "unlicense", "wtfpl", "boost", "bsl-1.0",
    "hpnd", "historical permission",
    "public domain", "cc0", "cc-0",
    "blueoak", "blue oak",
    "ofl-1.1",  # SIL Open Font License: the Cockpit's text and icon fonts
)

# Per-package decisions that override token classification. Keyed by lowercased
# package name. Use for dual-licensed packages reported under one banner, or
# packages whose metadata reports UNKNOWN but whose license is verified.
# Add a one-line justification for each entry.
OVERRIDES: dict[str, str] = {
    # Dual-licensed Apache-2.0 OR BSD; pip metadata sometimes reports just one.
    "cryptography": "ALLOW",
    # PSF/HPND-style; occasionally reported UNKNOWN by older metadata.
    "pillow": "ALLOW",
    # No License field and no license classifier in its metadata, so it reports
    # UNKNOWN — but the wheel ships LICENSE.txt: "The MIT License (MIT),
    # Copyright (c) 2015 Ankush Shah" (github.com/ankushshah89/python-docx2txt).
    "docx2txt": "ALLOW",
    # Example of an UNKNOWN-but-verified entry; remove once metadata improves:
    # "somepkg": "ALLOW",  # verified MIT at <url>
}

# Exit codes. 0 = clean, 1 = policy failure (a denied/unknown license was
# found — the inventory itself is trustworthy), 2 = the inventory could not be
# built at all. Callers must distinguish these: a policy failure is a real
# finding, a collector failure means we know nothing and must not publish.
EXIT_POLICY_FAILURE = 1
EXIT_COLLECTOR_FAILURE = 2


class CollectorError(RuntimeError):
    """A dependency collector could not produce a trustworthy inventory."""


CATEGORY_DENY = "DENY"
CATEGORY_WEAK = "WEAK"
CATEGORY_ALLOW = "ALLOW"
CATEGORY_UNKNOWN = "UNKNOWN"


def classify(license_str: str, pkg_name: str) -> str:
    """Return the policy category for a (license, package) pair."""
    override = OVERRIDES.get(pkg_name.lower())
    if override:
        return override

    raw = license_str or ""
    s = raw.lower()
    if not s or s in ("unknown", "unlicensed"):
        return CATEGORY_UNKNOWN

    # SPDX disjunction ("X OR Y"): the user may use the most permissive operand,
    # so a dual license with any permissive option is ALLOW — e.g. dompurify's
    # "(MPL-2.0 OR Apache-2.0)" or "GPL-2.0 OR MIT". Uppercase " OR " is the SPDX
    # operator; the lowercase "-or-later" suffix on a single license won't match.
    if " OR " in raw and any(t in s for t in ALLOW_TOKENS):
        return CATEGORY_ALLOW
    # Same rule one rung down the permissiveness ladder: if no operand is
    # permissive but one is weak-copyleft, we take that one, so the pair is
    # WEAK — not DENY on the strength of its other operand. Live case:
    # asyncssh's "EPL-2.0 OR GPL-2.0-or-later" (we take EPL-2.0).
    if " OR " in raw and any(t in s for t in WEAK_TOKENS):
        return CATEGORY_WEAK

    # AGPL / LGPL contain "gpl" — test them before plain GPL.
    if "agpl" in s or "affero" in s:
        return CATEGORY_DENY
    if any(t in s for t in ("lgpl", "lesser general public")):
        return CATEGORY_WEAK
    if "gpl" in s or "general public license" in s:
        return CATEGORY_DENY
    if any(t in s for t in DENY_TOKENS):
        return CATEGORY_DENY
    if any(t in s for t in WEAK_TOKENS):
        return CATEGORY_WEAK
    if any(t in s for t in ALLOW_TOKENS):
        return CATEGORY_ALLOW
    return CATEGORY_UNKNOWN


# --- Dependency record ------------------------------------------------------


class Dep:
    __slots__ = ("name", "version", "license", "url", "notice", "ecosystem", "category")

    def __init__(self, name, version, license_, url="", notice="", ecosystem="py"):
        self.name = name
        self.version = version
        self.license = license_ or "UNKNOWN"
        self.url = url or ""
        self.notice = notice or ""
        self.ecosystem = ecosystem
        self.category = classify(self.license, name)


# --- Collectors -------------------------------------------------------------


def _run(cmd: list[str], cwd: Path | None = None, required: bool = False) -> str:
    try:
        proc = subprocess.run(
            cmd, cwd=cwd, capture_output=True, text=True, check=False
        )
    except OSError as e:  # not installed / not executable
        sys.stderr.write(f"::error::cannot run `{cmd[0]}`: {e}\n")
        if required:
            raise CollectorError(f"{cmd[0]} is not installed or not runnable") from e
        return ""
    if proc.returncode != 0:
        sev = "::error::" if required else "::warning::"
        sys.stderr.write(
            f"{sev}`{' '.join(cmd)}` exited {proc.returncode}: "
            f"{proc.stderr.strip()[:500]}\n"
        )
        if required:
            raise CollectorError(
                f"{cmd[0]} failed (exit {proc.returncode}) — see stderr above"
            )
    return proc.stdout


def collect_python(pip_json: str | None) -> list[Dep]:
    """Bundled Python deps from installed metadata (or pre-captured JSON).

    An empty result here is treated as a hard failure, not an empty set: this
    collector only ever runs against an environment that has just had the
    runtime requirements installed into it, so "zero packages" always means the
    collector broke, never that nothing is bundled. Returning [] quietly is how
    a *silently empty* inventory — and a license gate scanning zero Python
    packages, which is how an AGPL dependency shipped unnoticed — happened.
    """
    if pip_json is not None:
        raw = pip_json
    else:
        raw = _run([
            "pip-licenses", "--from=mixed", "--format=json",
            "--with-urls", "--with-license-file", "--with-notice-file",
            "--no-license-path",
        ], required=True)
    if not raw.strip():
        raise CollectorError(
            "pip-licenses produced no output — cannot certify the Python "
            "dependency set. Install it and the runtime requirements first: "
            "pip install pip-licenses -r requirements.txt "
            "-r orchestrator/requirements.txt -r orchestrator/mcp/requirements.txt"
        )
    deps = []
    for row in json.loads(raw):
        deps.append(Dep(
            name=row.get("Name", "?"),
            version=row.get("Version", ""),
            license_=row.get("License", "UNKNOWN"),
            url=row.get("URL", ""),
            notice=row.get("NoticeText", "") or "",
            ecosystem="py",
        ))
    # Drop our own package and pip-licenses' "UNKNOWN" sentinel rows for noise.
    deps = [d for d in deps if d.name.lower() not in ("pip-licenses",)]
    if not deps:
        raise CollectorError(
            "pip-licenses returned zero packages — the Python environment has "
            "no runtime dependencies installed, so nothing can be certified."
        )
    return deps


def collect_npm(lock_json: str | None = None) -> list[Dep]:
    """Production npm dependencies and licenses, straight from package-lock.json.

    The lockfile is authoritative for both the license (npm records each
    package's declared license — present for ~all entries) and the dev
    classification, and it needs no install, no network, and no node_modules.
    This is far more robust than `license-checker --production`, which leaks the
    build toolchain against a full install.

    We attribute the production closure only, so anything npm marks `dev` OR
    `devOptional` is dropped. `devOptional` matters: @angular/cli, typescript,
    and @algolia/* are devOptional (not pure `dev`), so a `dev`-only filter — or
    `npm ls --omit=dev` — wrongly keeps them. They are build tooling, not part of
    the shipped browser/SSR bundle.
    """
    if lock_json is None:
        lock_path = COCKPIT_DIR / "package-lock.json"
        if not lock_path.is_file():
            sys.stderr.write(
                "::warning::cockpit/package-lock.json absent; skipping npm scan\n")
            return []
        lock_json = lock_path.read_text(encoding="utf-8")
    try:
        packages = json.loads(lock_json).get("packages", {})
    except (json.JSONDecodeError, TypeError, AttributeError):
        sys.stderr.write(
            "::warning::cockpit/package-lock.json unparseable; skipping npm scan\n")
        return []

    by_key: dict[tuple[str, str], Dep] = {}
    for path, meta in packages.items():
        if not path or not isinstance(meta, dict):
            continue  # "" is the root project
        if meta.get("dev") or meta.get("devOptional"):
            continue  # dev-only / not in the production closure
        name = path[path.rfind("node_modules/") + len("node_modules/"):]
        lic = meta.get("license", "UNKNOWN")
        if isinstance(lic, dict):  # legacy {type, url} form
            lic = lic.get("type", "UNKNOWN")
        elif isinstance(lic, list):
            lic = " / ".join(
                x.get("type", "") if isinstance(x, dict) else str(x) for x in lic)
        version = meta.get("version", "")
        by_key[(name, version)] = Dep(  # dedup: a pkg can sit at multiple paths
            name=name,
            version=version,
            license_=lic or "UNKNOWN",
            url=f"https://www.npmjs.com/package/{name}",
            ecosystem="js",
        )
    sys.stderr.write(
        f"::notice::npm license scan: {len(by_key)} production packages from "
        "package-lock.json (dev/devOptional excluded)\n")
    return list(by_key.values())


# --- Reporting & gate -------------------------------------------------------


def report(deps: list[Dep], strict: bool) -> int:
    """Print a grouped report; return process exit code."""
    buckets: dict[str, list[Dep]] = {
        CATEGORY_DENY: [], CATEGORY_WEAK: [],
        CATEGORY_UNKNOWN: [], CATEGORY_ALLOW: [],
    }
    for d in deps:
        buckets[d.category].append(d)

    def line(d: Dep) -> str:
        return f"    {d.ecosystem}:{d.name}=={d.version}  [{d.license}]"

    print(f"Scanned {len(deps)} bundled dependencies "
          f"({len(buckets[CATEGORY_ALLOW])} allow, {len(buckets[CATEGORY_WEAK])} weak-copyleft, "
          f"{len(buckets[CATEGORY_UNKNOWN])} unknown, {len(buckets[CATEGORY_DENY])} denied).")

    if buckets[CATEGORY_WEAK]:
        print("\nWeak-copyleft (allowed — used as unmodified libraries):")
        for d in sorted(buckets[CATEGORY_WEAK], key=lambda x: x.name.lower()):
            print(line(d))

    if buckets[CATEGORY_UNKNOWN]:
        sev = "::error::" if strict else "::warning::"
        print(f"\n{sev}Unknown / unclassified licenses "
              f"({'failing — --strict' if strict else 'review and add an OVERRIDE'}):")
        for d in sorted(buckets[CATEGORY_UNKNOWN], key=lambda x: x.name.lower()):
            print(line(d))

    if buckets[CATEGORY_DENY]:
        print("\n::error::DENIED licenses found in the bundled set — these must not ship:")
        for d in sorted(buckets[CATEGORY_DENY], key=lambda x: x.name.lower()):
            print(line(d))

    failed = bool(buckets[CATEGORY_DENY]) or (strict and bool(buckets[CATEGORY_UNKNOWN]))
    if failed:
        print("\nLicense policy check FAILED. Resolve by removing the dependency, "
              "replacing it, or — if the classification is wrong — adding a justified "
              "entry to OVERRIDES in scripts/check_licenses.py.")
        return EXIT_POLICY_FAILURE
    print("\nLicense policy check passed.")
    return 0


# --- Markdown generation ----------------------------------------------------


def _md_escape(text: str) -> str:
    return text.replace("|", "\\|").replace("\n", " ").strip()


def _inventory_table(deps: list[Dep]) -> str:
    rows = ["| Package | Version | License | Category |",
            "|---|---|---|---|"]
    for d in sorted(deps, key=lambda x: (x.category != CATEGORY_DENY, x.name.lower())):
        url = d.url.strip()
        name = f"[{d.name}]({url})" if url.startswith("http") else d.name
        rows.append(f"| {name} | {_md_escape(d.version)} | "
                    f"{_md_escape(d.license)} | {d.category} |")
    return "\n".join(rows)


def _notices(deps: list[Dep]) -> str:
    out = []
    for d in sorted(deps, key=lambda x: x.name.lower()):
        text = d.notice.strip()
        if text and text.upper() != "UNKNOWN":
            out.append(f"### {d.name} {d.version}\n\n```\n{text}\n```")
    return "\n\n".join(out) if out else "_No bundled dependency ships a NOTICE file._"


def inject(doc_path: Path, section_id: str, body: str) -> None:
    """Replace content between `<!-- BEGIN: id -->` and `<!-- END: id -->`."""
    text = doc_path.read_text(encoding="utf-8")
    begin, end = f"<!-- BEGIN: {section_id} -->", f"<!-- END: {section_id} -->"
    pattern = re.compile(
        re.escape(begin) + r".*?" + re.escape(end), re.DOTALL
    )
    replacement = f"{begin}\n{body}\n{end}"
    if not pattern.search(text):
        raise SystemExit(f"marker '{section_id}' not found in {doc_path}")
    doc_path.write_text(pattern.sub(replacement, text), encoding="utf-8")


def write_doc(doc_path: Path, py: list[Dep], js: list[Dep]) -> None:
    inject(doc_path, "backend-inventory", _inventory_table(py))
    inject(doc_path, "backend-notices", _notices(py))
    inject(doc_path, "frontend-inventory", _inventory_table(js))
    resolved = doc_path.resolve()
    try:
        shown = resolved.relative_to(REPO_ROOT)
    except ValueError:  # --write pointed outside the repo
        shown = resolved
    print(f"Regenerated {shown}")


# --- Entry point ------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--check", action="store_true",
                    help="run the policy gate (default if no mode given)")
    ap.add_argument("--write", metavar="PATH", nargs="?", const=str(DEFAULT_DOC),
                    help="regenerate the THIRD_PARTY_LICENSES.md at PATH")
    ap.add_argument("--strict", action="store_true",
                    help="treat UNKNOWN licenses as failures, not warnings")
    ap.add_argument("--no-python", action="store_true", help="skip Python deps")
    ap.add_argument("--no-js", action="store_true", help="skip npm deps")
    ap.add_argument("--pip-json", help="read pip-licenses JSON from file (testing)")
    ap.add_argument("--npm-lock-json",
                    help="read cockpit/package-lock.json from file (testing)")
    args = ap.parse_args(argv)

    def _read(p):
        return Path(p).read_text(encoding="utf-8") if p else None

    try:
        py = [] if args.no_python else collect_python(_read(args.pip_json))
        js = [] if args.no_js else collect_npm(_read(args.npm_lock_json))
    except CollectorError as e:
        # Never fall through to "0 denied licenses found, all clear" — an
        # inventory we could not build is not an inventory that is clean.
        sys.stderr.write(f"::error::{e}\n")
        return EXIT_COLLECTOR_FAILURE

    deps = py + js
    if not deps:
        sys.stderr.write(
            "::error::no dependencies collected — nothing to check. This is a "
            "collector failure, not a clean result.\n")
        return EXIT_COLLECTOR_FAILURE

    if args.write:
        write_doc(Path(args.write), py, js)

    # The gate runs whenever --check is given, or when no mode was specified.
    if args.check or not args.write:
        return report(deps, strict=args.strict)
    # --write-only: still surface a denied license as a failure.
    return report(deps, strict=args.strict)


if __name__ == "__main__":
    raise SystemExit(main())
