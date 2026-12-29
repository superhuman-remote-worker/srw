#!/bin/sh
set -eu
assets=/opt/srw
data=/var/lib/rancher/k3s
key=/run/secrets/openrouter
rm -f /run/srw-installed

# The inner kubelet needs mount propagation and delegated controllers. Use
# only our own private cgroup namespace, never the host's whole process list.
mount --make-rshared /
cg=/sys/fs/cgroup
if [ -f "$cg/cgroup.controllers" ] && [ "$(cat /proc/self/cgroup)" = "0::/" ]; then
    mkdir -p "$cg/init"
    echo $$ > "$cg/init/cgroup.procs"
    for controller in $(cat "$cg/cgroup.controllers"); do
        echo "+$controller" > "$cg/cgroup.subtree_control"
    done
fi
if [ -e "$key" ]; then
    if [ ! -f "$key" ] || ! grep -q '[^[:space:]]' "$key"; then
        echo "SRW trial: /run/secrets/openrouter must be a nonempty key file" >&2
        exit 1
    fi
    touch "$data/.srw-openrouter"
fi
"$assets/trial/stage.sh" "$assets" "$data"
mkdir -p /etc/rancher
if [ ! -L /etc/rancher/node ]; then
    if [ -d /etc/rancher/node ]; then rmdir /etc/rancher/node; fi
    ln -s "$data/node" /etc/rancher/node
fi

if [ -f "$assets/images/k3s-airgap-images-amd64.tar.zst" ]; then
    echo "SRW trial: importing preloaded images, external registry fallback disabled"
    cat >/run/srw-registries.yaml <<'EOF'
mirrors:
  "*":
    endpoint: ["http://127.0.0.1:1"]
EOF
    set -- --private-registry=/run/srw-registries.yaml --disable-default-registry-endpoint "$@"
else
    echo "SRW trial: the first start downloads the workload images"
fi

# Keep K3s as PID 1 so it receives stop signals and reaps its children.
announce() {
    until kubectl get --raw=/readyz >/dev/null 2>&1; do sleep 3; done
    "$assets/trial/prefetch.sh" "$assets" &
    if [ -f "$key" ]; then
        until kubectl get ns srw >/dev/null 2>&1; do sleep 2; done
        if ! kubectl -n srw get secret srw-trial-openrouter >/dev/null 2>&1; then
            tr -d '\r\n' < "$key" | kubectl -n srw create secret generic srw-trial-openrouter --from-file=api-key=/dev/stdin
        fi
    fi
    expected=$(awk '/^  chart:/{print $2}' "$data/server/manifests/srw.yaml")
    while :; do
        job=$(kubectl -n kube-system get job helm-install-srw \
            -o 'jsonpath={.spec.template.spec.containers[0].env[?(@.name=="CHART")].value}|{.status.succeeded}|{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null || true)
        if [ "$job" = "$expected|1|" ] &&
           [ -n "$(kubectl -n srw get secret -l owner=helm,name=srw,status=deployed -o name 2>/dev/null)" ]; then
            break
        fi
        if [ "$job" = "$expected||True" ]; then
            echo "SRW trial: installation failed. Inspect docker exec srw kubectl -n kube-system logs job/helm-install-srw" >&2
            return 1
        fi
        echo "SRW trial: waiting for Helm. Check progress with docker exec srw kubectl get pods -A"
        sleep 15
    done
    touch /run/srw-installed
    until "$assets/trial/health.sh" >/dev/null 2>&1; do sleep 5; done
    echo "SRW trial ready at https://localhost:8443 (self-signed certificate)"
    echo "Sign in as srwadmin. Read the initial password with: docker exec srw srw-password"
}
announce &
# The inner node sees the entire Docker filesystem. Keep an absolute
# reserve so a large, shared drive with tens of GiB free can still schedule.
exec /bin/k3s server --node-name=srw-trial --disable=traefik --disable=servicelb \
    --kubelet-arg=image-gc-high-threshold=99 --kubelet-arg=image-gc-low-threshold=98 \
    '--kubelet-arg=eviction-hard=imagefs.available<3Gi,nodefs.available<3Gi,memory.available<100Mi,nodefs.inodesFree<5%' "$@"
