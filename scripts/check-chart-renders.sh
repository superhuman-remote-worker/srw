#!/usr/bin/env bash
# Render the chart with every CI scenario, and check that the schema still
# refuses the values that are wrong on purpose. Uses the `helm` on PATH.
#
# CI validates, packages and publishes the chart with one Helm 4 release.
# Operators also install it with Helm 3 (the guide asks for 3.12 or newer), so
# a job runs this script with that line too.
#
# Usage: scripts/check-chart-renders.sh [chart dir, default helm/]
set -euo pipefail

chart_dir="${1:-helm/}"
chart_dir="${chart_dir%/}"
helm version --short

failed=0
for values in "$chart_dir"/ci/*-values.yaml; do
  scenario="$(basename "$values" -values.yaml)"
  if [ "$scenario" = invalid ]; then
    if helm template srw "$chart_dir" -f "$values" >/dev/null 2>&1; then
      echo "::error::$values rendered successfully — values.schema.json is not rejecting it"
      failed=1
    else
      echo "refused, as it must be: $scenario"
    fi
  elif helm template srw "$chart_dir" -f "$values" >/dev/null; then
    echo "rendered: $scenario"
  else
    echo "::error::$values does not render"
    failed=1
  fi
done
exit "$failed"
