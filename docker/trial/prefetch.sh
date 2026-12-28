#!/bin/sh
# Fetch the first Session's images while Keycloak and the databases start.
# An unavailable registry must not hold up Helm or the login page. Kubelet
# will retry on demand with its normal IfNotPresent policy.
set -eu
assets=$1
if [ -f "$assets/images/k3s-airgap-images-amd64.tar.zst" ]; then exit 0; fi
until crictl info >/dev/null 2>&1; do sleep 3; done
while read -r image; do
    if ! crictl inspecti "$image" >/dev/null 2>&1; then
        echo "SRW trial: fetching $image for the first workspace"
        crictl pull --pull-timeout=5m "$image" </dev/null >/dev/null ||
            echo "SRW trial: could not fetch $image, will retry when needed" >&2
    fi
done < "$assets/trial/workspace-images.txt"
