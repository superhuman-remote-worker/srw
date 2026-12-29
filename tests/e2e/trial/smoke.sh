#!/usr/bin/env bash
# Run from the repository root with Cockpit dependencies and Chromium installed.
# This intentionally starts a privileged local image. Use only a trusted build.
set -euo pipefail

image=${1:?Usage: tests/e2e/trial/smoke.sh LOCAL_IMAGE [--offline]}
if (( $# > 2 )) || [[ $# == 2 && $2 != --offline ]]; then
    echo "Usage: tests/e2e/trial/smoke.sh LOCAL_IMAGE [--offline]" >&2
    exit 2
fi
docker image inspect "$image" >/dev/null
name="srw-trial-smoke-$$"
network=""
container=""
state=$(mktemp -d)
volume=$(docker volume create)
cleanup() {
    if [[ -n $container ]]; then docker rm -fv "$container" >/dev/null; fi
    if [[ -n $network ]]; then docker network rm "$network" >/dev/null; fi
    docker volume rm "$volume" >/dev/null
    rm -r -- "$state"
}
trap cleanup EXIT
options=(-p 127.0.0.1:8443:30443)
args=()
if [[ ${2:-} == --offline ]]; then
    network=$(docker network create --internal "$name")
    options=(--network "$network" --entrypoint /bin/sh)
    # No default route on this bridge. Tell K3s which interface to use.
    args=(-ec 'exec /opt/srw/trial/start.sh --node-ip="$(hostname -i)" --flannel-iface=eth0')
fi
trial_exec() { docker exec -i "$container" "$@"; }
trial_kubectl() { trial_exec kubectl -n srw "$@"; }
start_trial() {
    container=$(docker run --pull=never --privileged --stop-timeout 60 -d \
        --name "$name" -v "$volume:/var/lib/rancher/k3s" "${options[@]}" "$image" "${args[@]}")
    if [[ -n $network ]]; then
        TRIAL_NODE=$(trial_exec hostname -i)
        export TRIAL_NODE
        if trial_exec ip route get 192.0.2.1 2>/dev/null; then
            echo "Unexpected external route" >&2
            exit 1
        fi
    fi
}
wait_for_trial() {
    for ((i=0;i<200;i++)); do
        if [[ $(docker inspect -f '{{.State.Health.Status}}' "$container") == healthy ]]; then
            echo "Trial healthy after ${SECONDS}s"
            return
        fi
        if [[ $(docker inspect -f '{{.State.Running}}' "$container") != true ]]; then break; fi
        sleep 10
    done
    trial_exec kubectl get pods -A || true
    echo "Trial did not become healthy" >&2
    exit 1
}
identity() {
    trial_exec srw-password | sha256sum
    trial_exec cat /etc/rancher/node/password | sha256sum
    for secret in srw srw-vm-ssh-key srw-session-jwt srw-db-superuser; do
        trial_kubectl get secret "$secret" -o 'jsonpath={.data}' | sha256sum
    done
    trial_kubectl get pvc --sort-by=.metadata.name -o 'jsonpath={.items[*].metadata.uid}'
}
verify() { node tests/e2e/trial/verify.cjs "$container" "$state/run.json" "$1"; }

start_trial
wait_for_trial
if [[ -n $network ]]; then
    trial_exec cat /opt/srw/images.txt > "$state/expected"
    trial_exec crictl images -o json | python3 -c '
import json, sys
images = json.load(sys.stdin)["images"]
refs = {ref for img in images for ref in img["repoTags"] + img["repoDigests"]}
missing = set(open(sys.argv[1]).read().splitlines()) - refs
if missing:
    sys.exit(f"Missing preloaded images: {sorted(missing)}")
' "$state/expected"
fi
# shellcheck source=tests/e2e/trial/fixture.sh
source tests/e2e/trial/fixture.sh
verify exercise
identity > "$state/identity"
docker restart "$container" >/dev/null
wait_for_trial
identity > "$state/restarted"
cmp "$state/identity" "$state/restarted"
verify readback
docker stop "$container" >/dev/null
docker rm -v "$container" >/dev/null
container=""
start_trial
wait_for_trial
identity > "$state/replaced"
cmp "$state/identity" "$state/replaced"
verify readback
echo "Trial passed including restart and replacement"
