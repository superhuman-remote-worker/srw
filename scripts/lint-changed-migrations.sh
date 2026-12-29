#!/usr/bin/env bash
# lint-changed-migrations.sh <base> <head>
#
# Squawk over the migrations that <head> adds or modifies compared with <base>:
# never the whole history. Applied migrations cannot be edited (the runner's
# checksum guard rejects any drift), so findings in them help nobody; a new
# migration gets the full rule set before it ever lands.
#
# Two callers, two bases:
#   db-migrations.yml   what this push or pull request changes (quick answer)
#   develop.yml         everything main does not have yet; the deploy waits for it.
#                       The range of one push would not do there: a migration
#                       that failed the lint, or whose run was replaced by a
#                       newer push, would pass with the next push that does not
#                       touch it.
set -euo pipefail

base="${1:?usage: lint-changed-migrations.sh <base> <head>}"
head="${2:?usage: lint-changed-migrations.sh <base> <head>}"
SQUAWK_VERSION="${SQUAWK_VERSION:-v2.59.0}"

# Added/Modified migration files only, minus the 0001 bootstrap snapshots (they
# lint like ALTERs on a hot table but are empty-DB bootstraps; also pinned in
# .squawk.toml's excluded_paths).
# Detect exact renames before filtering paths: limiting the diff to the new
# directory hides the removed source and turns a pure move of immutable SQL into
# an addition. A failed diff must fail the gate.
changed_paths=$(git diff --find-renames=100% --name-only --diff-filter=AM "$base" "$head")
mapfile -t files < <(
  printf '%s\n' "$changed_paths" \
    | grep '^src/orchestrator/database/migrations/.*\.sql$' \
    | grep -v '/0001_initial\.sql$' || true
)
if [ "${#files[@]}" -eq 0 ]; then
  echo "No added/modified migrations in this change — nothing to lint."
  exit 0
fi

# Drop the paths .squawk.toml already excludes. squawk applies its own
# excluded_paths and then exits 1 with "Failed to find files for provided
# patterns" when that leaves it nothing to lint. So a change whose only touched
# migration is an excluded, byte-frozen file -- app/0183, app/0212 -- reds this
# lane with no actionable finding and no way to act on it, since the whole point
# of those entries is that the file must never be edited again. Observed on run
# 33489365630. Filtering here keeps "everything was excluded" a skip, not a failure.
# Assigned via a variable, not `mapfile < <(...)`: a process substitution's exit
# status is invisible to mapfile, so a broken or missing .squawk.toml would yield
# an empty list and silently SKIP the lint rather than fail it. Fail closed instead.
if ! filtered="$(printf '%s\n' "${files[@]}" | python3 -c 'import sys,tomllib,pathlib; ex=set(tomllib.loads(pathlib.Path(".squawk.toml").read_text()).get("excluded_paths",[])); sys.stdout.write("".join(p+"\n" for p in sys.stdin.read().splitlines() if p and p not in ex))')"; then
  echo "::error::could not read excluded_paths from .squawk.toml"
  exit 1
fi
if [ -n "$filtered" ]; then mapfile -t files <<<"$filtered"; else files=(); fi
if [ "${#files[@]}" -eq 0 ]; then
  echo "Every changed migration is excluded by .squawk.toml — nothing to lint."
  exit 0
fi
echo "Linting ${#files[@]} changed migration(s):"
printf '  %s\n' "${files[@]}"

# Pinned squawk binary (the same tool sbdchd/squawk-action wraps). Invoked
# directly so we control exactly which files are linted; .squawk.toml at the repo
# root is auto-discovered. SQUAWK_BIN names one that is already there.
squawk="${SQUAWK_BIN:-}"
if [ -z "$squawk" ]; then
  squawk="$(mktemp -d)/squawk"
  curl -fsSL -o "$squawk" \
    "https://github.com/sbdchd/squawk/releases/download/${SQUAWK_VERSION}/squawk-linux-x64"
  chmod +x "$squawk"
fi
"$squawk" "${files[@]}"
