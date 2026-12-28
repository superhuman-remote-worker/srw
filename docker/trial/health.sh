#!/bin/sh
set -eu
# Probe the public gateway as an anonymous client. Never send the K3s admin
# certificate to a workload. The empty kubeconfig and dummy token avoid that.
test -f /run/srw-installed
test "$(kubectl --request-timeout=3s -n srw get deployment srw-agent-stateless -o jsonpath='{.status.readyReplicas}')" = 1
address=$(kubectl --request-timeout=3s get node srw-trial -o 'jsonpath={.status.addresses[?(@.type=="InternalIP")].address}')
probe() {
    kubectl --kubeconfig=/dev/null --token=trial-health --request-timeout=3s \
        --server="https://$address:30443" --insecure-skip-tls-verify get --raw="$1"
}
# Cockpit serves its HTML shell even for unknown paths. Check the contents
# so a missing API or identity route cannot look like a healthy HTTP 200.
probe / | grep -q '<app-root'
probe /api/health | grep -Eq '"status":[[:space:]]*"ok"'
probe /identity/realms/srw/.well-known/openid-configuration |
    grep -Fq '"issuer":"https://localhost:8443/identity/realms/srw"'
