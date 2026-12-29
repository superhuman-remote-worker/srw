#!/bin/sh
# The named volume hides the image's data directory on replacement. Refresh
# only our own deployment and preload links. Leave K3s and local PVs intact.
set -eu
assets=$1
data=$2
if [ -d "$data/server/db" ] && { [ ! -s "$data/node/password" ] || [ ! -f "$data/.srw-trial" ]; }; then
    echo "SRW trial: missing node identity or unrelated K3s data. Use a fresh volume or restore the complete backup." >&2
    exit 1
fi
mkdir -p "$data/node" "$data/agent/images" "$data/server/static/charts" "$data/server/manifests"
chmod 700 "$data/node"
touch "$data/.srw-trial"
for file in "$data"/agent/images/srw-*; do
    if [ -L "$file" ]; then rm "$file"; fi
done
for file in "$assets"/images/*; do
    if [ -f "$file" ]; then ln -s "$file" "$data/agent/images/srw-${file##*/}"; fi
done

profile=small.yaml
if [ -f "$data/.srw-openrouter" ]; then profile=small-openrouter.yaml; fi
# The chart URL also identifies the profile when checking the install Job.
digest=$(cat "$assets/chart.tgz" "$assets/$profile" | sha256sum)
chart="srw-${digest%% *}.tgz"
cp "$assets/chart.tgz" "$data/server/static/charts/.$chart"
mv "$data/server/static/charts/.$chart" "$data/server/static/charts/$chart"
manifest="$data/server/manifests/srw.yaml"
{
    cat <<EOF
apiVersion: helm.cattle.io/v1
kind: HelmChart
metadata:
  name: srw
  namespace: kube-system
spec:
  chart: https://%{KUBERNETES_API}%/static/charts/$chart
  targetNamespace: srw
  createNamespace: true
  failurePolicy: abort
  backOffLimit: 3
  timeout: 30m
  valuesContent: |
EOF
    sed 's/^/    /' "$assets/$profile"
} > "$data/.srw.yaml"
mv "$data/.srw.yaml" "$manifest"
