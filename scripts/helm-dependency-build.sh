#!/usr/bin/env bash
# Download the chart's dependencies into <chart dir>/charts, trying again when
# the download fails.
#
# The one dependency, the Collabora Online chart, comes from
# collaboraonline.github.io, which serves the package from GitHub's release
# downloads. Those fail now and then for a moment: on 2026-12-01 three CI jobs
# stopped on HTTP 618 and passed when re-run. A download that still fails after
# the last try fails the step.
#
# Usage: scripts/helm-dependency-build.sh [chart dir, default helm/]
# HELM_DEPENDENCY_ATTEMPTS (default 4) and HELM_DEPENDENCY_RETRY_DELAY
# (seconds before the second try, default 10, doubled after each failure)
# change the retry.
set -euo pipefail

chart_dir="${1:-helm/}"
attempts="${HELM_DEPENDENCY_ATTEMPTS:-4}"
delay="${HELM_DEPENDENCY_RETRY_DELAY:-10}"

for attempt in $(seq 1 "$attempts"); do
  if helm repo add collabora https://collaboraonline.github.io/online --force-update \
    && helm dependency build "$chart_dir"; then
    exit 0
  fi
  if [ "$attempt" -lt "$attempts" ]; then
    echo "::warning::Downloading the chart dependencies failed (try $attempt of $attempts); trying again in ${delay}s"
    sleep "$delay"
    delay=$((delay * 2))
  fi
done

echo "::error::Downloading the chart dependencies failed $attempts times"
exit 1
