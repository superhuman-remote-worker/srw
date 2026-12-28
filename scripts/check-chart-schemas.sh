#!/usr/bin/env bash
# Usage: bash scripts/check-chart-schemas.sh helm/ci/<scenario>-values.yaml
set -euo pipefail

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/cache"

# Helm generates credentials. Keep one private render for the entire check.
helm template srw helm/ -f "${1:?expected a values file}" > "$work/rendered.yaml"

for attempt in 1 2 3; do
  if kubeconform \
      -kubernetes-version 1.28.0 \
      -ignore-missing-schemas \
      -schema-location default \
      -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' \
      -cache "$work/cache" \
      -summary < "$work/rendered.yaml" > "$work/result" 2>&1; then
    cat "$work/result"
    exit 0
  fi
  cat "$work/result"

  # Retry only when download errors account for the entire failure. An
  # unknown diagnostic format, a bad manifest or a mixed failure stops here.
  downloads=$(grep -cF 'failed validation: failed downloading schema at ' "$work/result") || exit 1
  if (( attempt == 3 )) || ! grep -Fq "Invalid: 0, Errors: $downloads," "$work/result"; then
    exit 1
  fi
  delay=$((10 * attempt))
  echo "::warning::Could not download Kubernetes schemas. Retrying in ${delay}s (attempt $((attempt + 1)) of 3)."
  sleep "$delay"
done
