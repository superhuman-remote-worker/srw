#!/usr/bin/env python3
"""Check that every commit of a contribution carries a sign-off line.

A contributor certifies the Developer Certificate of Origin (the DCO file at
the repository root) with one trailer per commit:

    Signed-off-by: Your Name <you@example.com>

``git commit -s`` writes it. This script lists the commits in ``BASE..HEAD``
that lack it. Merge commits are skipped: they carry no change of their own.

Usage:
    python3 scripts/check_dco.py BASE HEAD

Exit codes:
  0  every commit is signed off (or the range is empty)
  1  at least one commit lacks the line
  2  git could not list the range
"""

from __future__ import annotations

import re
import subprocess
import sys

# "Name <address>", with something on both sides of the @.
SIGN_OFF = re.compile(r"^\S.*<[^<>@\s]+@[^<>@\s]+>$")
FIELD, RECORD = "\x1f", "\x1e"
FORMAT = f"%H{FIELD}%an{FIELD}%s{FIELD}%(trailers:key=Signed-off-by,valueonly){RECORD}"


def unsigned_commits(
    base: str, head: str, cwd: str | None = None
) -> list[tuple[str, str, str]]:
    """Return (sha, author, subject) of each commit in base..head without a sign-off."""
    listing = subprocess.run(
        ["git", "log", "--no-merges", f"--format={FORMAT}", f"{base}..{head}"],
        capture_output=True,
        text=True,
        check=True,
        cwd=cwd,
    ).stdout
    missing = []
    for record in listing.split(RECORD):
        if not record.strip():
            continue
        sha, author, subject, trailers = record.strip("\n").split(FIELD, 3)
        if not any(SIGN_OFF.match(line.strip()) for line in trailers.splitlines()):
            missing.append((sha, author, subject))
    return missing


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    base, head = argv
    try:
        missing = unsigned_commits(base, head)
    except subprocess.CalledProcessError as error:
        print(f"git could not list {base}..{head}:\n{error.stderr}", file=sys.stderr)
        return 2
    if not missing:
        print(f"Every commit in {base}..{head} is signed off.")
        return 0
    print(f"{len(missing)} commit(s) in {base}..{head} lack a Signed-off-by line:\n")
    for sha, author, subject in missing:
        print(f"  {sha[:12]}  {author}: {subject}")
    print(
        "\nThe line certifies the Developer Certificate of Origin (see the DCO file and\n"
        "CONTRIBUTING.md). Add it to the existing commits and push again:\n\n"
        f"  git rebase --signoff {base}\n"
        "  git push --force-with-lease\n\n"
        "For new commits, use `git commit -s`."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
