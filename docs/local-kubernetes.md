---
title: Local Kubernetes with k3d
description: Run the SRW Helm chart on a single-node k3d cluster for evaluation and development, with smoke tests, lifecycle and troubleshooting.
---

# Local Kubernetes with k3d

This guide runs the SRW Helm chart on a single-node k3d cluster. It exercises
the same Kubernetes provisioning, ingress, identity, agent, and workspace paths
used by a larger deployment, with development credentials and non-HA storage.

This is an evaluation and development topology, not a production deployment.
The values file contains published credentials, the databases are single-node,
and the bundled object store has no independent failure domain.

## Prerequisites

For the full development cluster on Linux, we recommend 8 vCPU and
16 GiB RAM. For a smaller setup, see the [one-container trial](trial.md).

Leave space for container images and persistent volumes. The helper uses
host port 5005, plus either 80/443 for multi-host or 8443 for single-origin.

Install these tools on the host:

- Docker Engine
- kubectl
- Helm 3.12 or newer, or Helm 4
- k3d
- mkcert (multi-host mode only)
- OpenSSL
- `ssh-keygen`

Use each project's installation instructions for your distribution. On Fedora,
the core packages can be installed with:

```bash
sudo dnf -y install dnf-plugins-core
sudo dnf config-manager addrepo \
  --from-repofile=https://download.docker.com/linux/fedora/docker-ce.repo
sudo dnf -y install \
  docker-ce docker-ce-cli containerd.io docker-buildx-plugin
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"

sudo dnf -y install kubernetes-client helm mkcert nss-tools openssl
```

Start a new login shell after changing Docker group membership. Install k3d
from the [official instructions](https://k3d.io/stable/#installation).

For multi-host mode, create and trust one local certificate authority. The second command installs
the same CA into the system trust store rather than creating another root-owned
CA:

```bash
mkcert -install
sudo env CAROOT="$(mkcert -CAROOT)" mkcert -install
```

Sanity-check the tools before continuing:

```bash
docker run --rm hello-world
k3d version
kubectl version --client
helm version
mkcert -CAROOT # multi-host only
```

## 1. Clone and configure

```bash
git clone https://github.com/superhuman-remote-worker/srw.git
cd srw

cp deployment/values-local.yaml.example deployment/values-local.yaml
$EDITOR deployment/values-local.yaml
```

The quickest way to get models is an [OpenRouter](https://openrouter.ai/keys)
API key: paste it into `llm.seed.systemApiKeys.openrouter.value` near the end
of the file. The file already declares a chat model, the Qwen3 embedding and
reranker models, and their defaults on that key, which is everything SRW needs
before it accepts sessions and jobs. OpenRouter is optional: the same block
shows your own model server instead, and [Models](models.md) explains the
roles, other providers and a fully self-hosted setup. A key left empty is
skipped: paste it later and run the upgrade
command from [Daily lifecycle](#daily-lifecycle). A Tavily key under `secrets.values` is optional and enables the
corresponding web-search tools.

The copied file is gitignored because it may contain real provider keys. Its
remaining credentials are fixed development values. Never reuse it for a
deployment reachable by other people.

The local overlay deliberately selects:

- the chart's non-HA, single-replica database posture;
- Nextcloud as the local cloud backend;
- chart-managed development secrets;
- on-demand agent and workspace capacity; and
- localhost ingress with an mkcert-issued certificate.

It does not require CloudNativePG. Install CNPG separately only when testing the
HA database path from the [Helm guide](../helm/README.md).

The chart's default component tags are `latest`, which the `main` pipeline
publishes. A `develop` checkout's chart can be ahead of those images (a hook
or flag that only exists on `develop`), so the bootstrap script resolves, per
component, the newest image built from your checkout's git history and writes
the tags to `deployment/values-local-images.yaml`. Pass that file after
`values-local.yaml` on every install and upgrade; re-run the bootstrap after
pulling to refresh it. Set `SRW_IMAGE_PIN=0` to skip pinning. For a durable
deployment, use a tagged OCI chart and override every component image with the
matching release tag or a verified digest, as described in the
[production install guide](../helm/README.md#production-install-bring-your-own).

Choose one exposure mode before creating the cluster:

- `multi-host` is the existing default. It uses `https://localhost`,
  `https://auth.localhost`, and the other `*.localhost` names with a trusted
  mkcert CA and cert-manager.
- `single-origin` uses only <https://localhost:8443>. The chart generates a
  self-signed certificate and routes Cockpit, login, API, Gitea, Nextcloud,
  and session WebSockets by path. It needs no mkcert, cert-manager, DNS
  override, or trust-store installation. Accept the browser warning once.

The k3d port map is part of cluster creation. A cluster created in one mode
cannot be reused in the other mode; the bootstrap reports the exact delete and
recreate command when its mapping is incompatible.

## 2. Bootstrap the cluster

```bash
./scripts/local-dev-up.sh
```

For single-origin mode:

```bash
SRW_EXPOSURE_MODE=single-origin ./scripts/local-dev-up.sh
```

The script is idempotent. It:

1. creates or starts the `srw` k3d cluster;
2. in multi-host mode, installs cert-manager, uploads the mkcert CA, and creates a ClusterIssuer;
3. in single-origin mode, creates `127.0.0.1:8443:30443@server:0` and verifies that mapping on reuse;
4. creates the `srw` namespace;
5. creates the session-router JWT and local VM SSH Secrets if absent;
6. maps the local ingress hostnames through cluster DNS in multi-host mode;
7. downloads the Helm dependencies pinned by `Chart.lock`; and
8. pins the component image tags to this checkout in
   `deployment/values-local-images.yaml`.

Re-running it preserves existing Secrets and persistent volumes.

## 3. Install SRW

```bash
helm install srw ./helm \
  --namespace srw \
  --kube-context k3d-srw \
  --values deployment/values-local.yaml \
  --values deployment/values-local-images.yaml
```

Single-origin mode adds the committed preset overlay between the private values
and image pins:

```bash
helm install srw ./helm \
  --namespace srw \
  --kube-context k3d-srw \
  --values deployment/values-local.yaml \
  --values deployment/values-local-single-origin.yaml \
  --values deployment/values-local-images.yaml
```

The first install of a fresh cluster pulls every image and starts the
databases, Keycloak, Gitea and the orchestrator in sequence; the post-install
seed hook waits for the orchestrator's health endpoint for
`llm.seed.researchProviderWaitSeconds` (the local values file sets 900 s). If
the hook still times out, the workloads keep converging — check
`kubectl get pods` and re-run the same command as `helm upgrade` once the
orchestrator is `Running`.

Watch startup:

```bash
kubectl --context k3d-srw --namespace srw get pods --watch
```

The orchestrator takes longest because its startup is gated on databases,
identity, git, and initialization work. Stop watching after the enabled
workloads are ready.

## 4. Log in

Open <https://localhost/> in multi-host mode, or <https://localhost:8443/> in
single-origin mode and accept its certificate warning. Then use:

| Username | Password | Roles |
|---|---|---|
| `test` | `srw-k3d-dev-test` | admin and user |

The account is seeded by the local Keycloak configuration. Its email is
pre-verified and it maps to the local Gitea administrator.

The local values file also sets `keycloak.devUsers.enabled: true`, which adds
published multi-user test accounts:

| Username | Password | Roles |
|---|---|---|
| `dev-admin-1` | `srw-k3d-dev-adm1` | admin and user |
| `dev-admin-2` | `srw-k3d-dev-adm2` | admin and user |
| `dev-user-1` | `srw-k3d-dev-usr1` | user |
| `dev-user-2` | `srw-k3d-dev-usr2` | user |
| `dev-user-3` | `srw-k3d-dev-usr3` | user |
| `dev-user-4` | `srw-k3d-dev-usr4` | user |

> [!WARNING]
> Anyone who has read this repository knows these passwords.
> `keycloak.devUsers.enabled` defaults to `false`, so an installation without the
> local values file creates none of these accounts. Never enable it on a
> reachable deployment.

Keycloak creates these accounts only on its first start with an empty database.
If your cluster's Keycloak database predates the setting, a Helm upgrade does
not add them. Add them to the running realm instead:

```bash
kubectl --context k3d-srw --namespace srw exec -i deploy/srw-keycloak -c keycloak -- sh -s <<'EOF'
kc() { /opt/keycloak/bin/kcadm.sh "$@" --config /tmp/kcadm.config; }
kc config credentials --server "http://localhost:8080${KC_HTTP_RELATIVE_PATH}" \
  --realm master --user "$KEYCLOAK_ADMIN" --password "$KEYCLOAK_ADMIN_PASSWORD"
while read -r name password roles; do
  kc create users -r srw -s username="$name" -s email="$name@localhost" \
    -s emailVerified=true -s enabled=true -s firstName="$name" -s lastName=Dev
  kc set-password -r srw --username "$name" --new-password "$password"
  for role in $roles; do kc add-roles -r srw --uusername "$name" --rolename "$role"; done
done <<'USERS'
dev-admin-1 srw-k3d-dev-adm1 admin user
dev-admin-2 srw-k3d-dev-adm2 admin user
dev-user-1 srw-k3d-dev-usr1 user
dev-user-2 srw-k3d-dev-usr2 user
dev-user-3 srw-k3d-dev-usr3 user
dev-user-4 srw-k3d-dev-usr4 user
USERS
EOF
```

Accounts that already exist report `User exists`; the command still sets their
passwords and adds their roles.

## Local endpoints

Single-origin mode has one browser endpoint: <https://localhost:8443/>. The
browser follows same-origin paths such as `/identity`, `/git/`, `/cloud/`,
`/api`, and `/p/<thread>`; it does not need to approve another certificate.

Multi-host mode exposes:

| URL | Service |
|---|---|
| <https://localhost/> | Cockpit |
| <https://api.localhost/> | Orchestrator API |
| <https://auth.localhost/> | Keycloak |
| <https://git.localhost/> | Gitea |
| <https://cloud.localhost/> | Nextcloud |
| <https://mcp.localhost/> | MCP server |

The bootstrap adds in-cluster DNS for service-to-ingress flows. On the host,
the reserved `*.localhost` names resolve to loopback without editing
`/etc/hosts` on the maintained Linux setup.

## Smoke test

Run these checks after a fresh install or cluster recreation.

### Cockpit and identity

Open <https://localhost/> in multi-host mode or <https://localhost:8443/> in
single-origin mode, sign in as `test`, and confirm the Sessions page loads
without a refresh loop.

### Interactive session

Choose **Sessions → New Session**, keep the default Assistant, and create the
session. The UI should advance through thread creation, agent provisioning,
runtime startup, and WebSocket connection. Send a short prompt and confirm a
streamed reply.

If session creation reports that the system is not ready, the model setup is
incomplete: usually the model provider key was empty at install. The platform path
can also be healthy while the reply reports an invalid provider key. In both
cases, correct the key in `deployment/values-local.yaml` and run the upgrade
command below. The local file marks the key `reconcile: true`, so the upgrade
replaces the stored key.

Confirm that agent and workspace pods were created when the selected workspace
requires them:

```bash
kubectl --context k3d-srw --namespace srw get pods \
  -l app.kubernetes.io/component=agent
kubectl --context k3d-srw --namespace srw get pods \
  -l app.kubernetes.io/component=workspace
```

### Background job

Choose **Create → Job**, provide a small concrete goal, select an expert, and
create it. The job should move from `created` to `processing`, provision or
claim a worker runtime, and eventually reach a terminal or review state.

### Gitea and Nextcloud SSO

- Open <https://git.localhost/> in multi-host mode or
  <https://localhost:8443/git/> in single-origin mode, choose **Sign In**, then
  **Sign in with Keycloak**. It should land on the `test` dashboard without
  another password.
- Open <https://cloud.localhost/> in multi-host mode or
  <https://localhost:8443/cloud/> in single-origin mode. Signed in to the
  Cockpit, it should land in Nextcloud's Files without a login page or another
  password; otherwise it shows the Keycloak login. Nextcloud's own login form,
  for its local `admin` account, is at `/login?direct=1`. A cheaper service
  check is
  `curl -sk https://cloud.localhost/status.php` for multi-host or
  `curl -sk https://localhost:8443/cloud/status.php` for single-origin; it
  should report `"installed": true`.

A cluster installed before the chart moved the bundled Nextcloud to Postgres
keeps its SQLite database: the new `srw-nextclouddb` stays empty and Nextcloud
does not wait for it. Move it with `scripts/nextcloud-sqlite-to-postgres.py`
(`--context k3d-srw --namespace srw`, run each phase with
`--run --confirm MIGRATE-NEXTCLOUD-srw`), or keep SQLite with
`nextcloud.database.type: sqlite`. `scripts/k3d-nextcloud-perf-gate.py` times
Nextcloud requests and session creates before and after.

## Call the API from a script

Create a token as `test` in the Cockpit under **Settings → API Keys**, with the
scopes your script needs, and send it as a Bearer token:

```bash
SRW_TOKEN=ak_...
curl -s -H "Authorization: Bearer $SRW_TOKEN" https://localhost/api/auth/me
# single-origin mode, whose certificate is self-signed:
curl -sk -H "Authorization: Bearer $SRW_TOKEN" https://localhost:8443/api/auth/me
```

The answer names the user and the token. In multi-host mode
<https://api.localhost/> serves the same API. The [srw CLI](cli.md) takes the
same token: `srw login --server https://localhost`.
[Automate SRW with the API](api.md) describes the token scopes and the common
requests.

Do not ask Keycloak for a token with a username and password: the Cockpit's
client refuses that grant, and the API refuses the tokens of Keycloak's
built-in `admin-cli` client. The gates in `scripts/`, which cannot click
through the Cockpit, log in through a Keycloak client of their own
(`scripts/k3d_gate_oauth.py`).

## Fast development with Tilt

Tilt is optional for evaluation and recommended while editing the repository.
After installing Tilt and creating `deployment/values-local.yaml`, run:

```bash
./scripts/local-dev-tilt-up.sh
```

Use `SRW_EXPOSURE_MODE=single-origin ./scripts/local-dev-tilt-up.sh` for the
localhost:8443 profile. The Tilt wrapper passes the same mode to the bootstrap
and includes `deployment/values-local-single-origin.yaml` in Helm applies.

The wrapper runs the base bootstrap and starts Tilt in the foreground. See the
[development guide](development.md#fast-inner-loop-with-tilt) for live-update
behavior and component-specific verification.

## Optional VM workspaces

The same k3d cluster can run KubeVirt workspaces when the host exposes KVM to
the k3d node. Install and smoke-test KubeVirt and CDI with:

```bash
./scripts/local-kubevirt-up.sh
kubectl --context k3d-srw --namespace srw create secret generic \
  srw-vm-lifecycle-hmac \
  --from-literal=VM_LIFECYCLE_HMAC_SECRET="$(openssl rand -hex 32)"
```

Then configure the `vm` and `vmController` values described in
[VM workspaces on your cluster](../helm/README.md#vm-workspaces-on-your-cluster).
VMs add substantial CPU, memory, and disk requirements.

### Test a VM image change

CI builds the VM image in two stages: a heavy stage1 base, and stage2
(`docker/agent-vm-base/scripts/provision-stage2.sh` and the shared `docker/`
scripts it uploads). To try a stage2 change on k3d before pushing, build stage2
on the published develop base and serve it from the local registry. The disks
are about 9 GB each; `input/`, `output/` and the sudo gate binaries are
gitignored.

1. Download the stage1 base into `docker/agent-vm-base/input/`. GHCR often
   drops long downloads and `docker pull` then starts over; `curl -C -`
   resumes:

   ```bash
   cd docker/agent-vm-base
   REPO=superhuman-remote-worker/srw-agent-vm-base-stage1
   LAYER=$(docker manifest inspect ghcr.io/$REPO:experimental | jq -c '.layers[0]')
   DIGEST=$(jq -r .digest <<<"$LAYER"); SIZE=$(jq -r .size <<<"$LAYER")
   while [ "$(stat -c %s stage1.tar.gz 2>/dev/null || echo 0)" -lt "$SIZE" ]; do
     TOKEN=$(curl -s "https://ghcr.io/token?scope=repository:$REPO:pull" | jq -r .token)
     curl -sfL -C - -H "Authorization: Bearer $TOKEN" -o stage1.tar.gz \
       "https://ghcr.io/v2/$REPO/blobs/$DIGEST" || true
   done
   echo "${DIGEST#sha256:}  stage1.tar.gz" | sha256sum -c -
   tar -xzf stage1.tar.gz && mkdir -p input \
     && mv disk/agent-vm-base-stage1.qcow2 input/ && rm -r disk stage1.tar.gz
   ```

2. Build the sudo gate binaries into `files/sudo-gated-bin` and
   `files/sudo_gate.so` with the commands of the `build-sudo-gate` job in
   `.github/workflows/develop.yml`. Copies left from an earlier build are stale.
3. Remove any old `output/`, then run `packer init stage2.pkr.hcl` and
   `packer build stage2.pkr.hcl`. If the host's QEMU won't start (for example
   "Failed to initialize io_uring: Cannot allocate memory"), run the build in
   Ubuntu 24.04 as CI does, with the static `packer` binary and its plugins
   copied into the directory. Mount all of `docker/`: the template uploads the
   shared scripts from `../`.

   ```bash
   cp "$(command -v packer)" . && cp -r ~/.config/packer/plugins packer-plugins
   docker run --rm --device /dev/kvm --ulimit memlock=-1:-1 -v "$PWD/..":/build:z \
     ubuntu:24.04 bash -c 'apt-get update -qq \
       && apt-get install -y -qq qemu-system-x86 qemu-utils genisoimage \
       && cd /build/agent-vm-base \
       && PACKER_PLUGIN_PATH=$PWD/packer-plugins ./packer build stage2.pkr.hcl'
   ```

   The build runs both shared gates inside the VM. Remove the copied `packer`
   and `packer-plugins` afterwards; the container leaves `output/` owned by root.
4. Wrap the disk and push it to the cluster's registry:

   ```bash
   docker build -f Dockerfile.containerDisk -t localhost:5005/srw-agent-vm-base:local-test .
   docker push localhost:5005/srw-agent-vm-base:local-test
   ```

5. Set `vmController.defaultVmImage: srw-registry:5000/srw-agent-vm-base:local-test`
   in `deployment/values-local.yaml`. Tilt re-applies Helm when the file
   changes. The first VM imports the image into a golden disk, which takes a few
   minutes. Start a session with `workspace.backend: vm`; until its guest has
   booted, sending input returns "Session not active". Restore the previous
   `defaultVmImage` when you're done.

## Daily lifecycle

Stop and restart the cluster without deleting its volumes or Helm release:

```bash
k3d cluster stop srw
k3d cluster start srw
k3d cluster list
```

After changing the local values or chart templates:

```bash
helm upgrade srw ./helm \
  --namespace srw \
  --kube-context k3d-srw \
  --values deployment/values-local.yaml
```

Some ConfigMap changes require an explicit workload restart. Prefer letting
the chart or Tilt own rollouts; use a manual restart only while diagnosing a
local change.

### Reclaiming disk

Every Tilt build pushes new image tags to the k3d registry and caches the
images in the k3d node. Neither removes old ones on its own: the registry has
no garbage collection, and the node's kubelet only prunes images once the host
disk is 85% full. An active development machine can accumulate more than
100 GB in a few weeks, and a full disk evicts every pod and can stop the k3s
API server.

Preview the cleanup, then run it:

```bash
./scripts/local-dev-gc.sh --dry-run
./scripts/local-dev-gc.sh
```

The script keeps:

- every image that a workload in any running k3d cluster references;
- the newest two tags per repository (`KEEP_TAGS`); and
- anything pushed in the last 24 hours (`KEEP_HOURS`).

It also removes older Tilt tags from the host Docker image store and trims
BuildKit cache above 20 GB (`BUILD_CACHE_MAX`). The registry is stopped during
its garbage collection, usually for less than a minute. The script skips that
step while Tilt is building. If a running k3d cluster cannot list its
workloads, it does not prune the registry or the node at all.

To run it every day, install a systemd user timer:

```bash
./scripts/local-dev-gc.sh --install-timer
journalctl --user -u srw-local-dev-gc   # what each run removed
./scripts/local-dev-gc.sh --remove-timer
```

The timer runs at about 04:30. If the machine was off then, it runs at your
next login. The unit records the checkout path, your `PATH`, and the settings
above when you install it. After moving the checkout or changing a setting, run
`--install-timer` again, for example
`KEEP_TAGS=3 ./scripts/local-dev-gc.sh --install-timer`. User timers run only
while you are logged in unless you enable lingering with
`loginctl enable-linger`.

When you investigate disk use by hand, note that `/var/lib/docker` and
`/var/lib/containerd` are readable only by root. Unprivileged `du` and desktop
disk analyzers skip them silently, so use `docker system df -v`. With Docker's
containerd image store, image layers appear under both Images and Build Cache
in that output. The build-cache figure therefore overstates what pruning it
would free.

## Teardown

Choose the smallest teardown that matches what you intend to remove:

```bash
# Remove the Helm release. Resources annotated "keep", including PVCs, remain.
helm uninstall srw --namespace srw --kube-context k3d-srw

# Delete the namespace and all namespaced data, including retained PVCs.
kubectl --context k3d-srw delete namespace srw

# Delete the complete local cluster and its local image registry.
k3d cluster delete srw
```

The last two commands destroy local application data. They are not required to
stop the cluster for the day.

## Troubleshooting

### Browser reports an untrusted certificate

In single-origin mode this is expected on first use and after an upgrade that
regenerates the 365-day certificate. Accept the warning for
`https://localhost:8443`; do not install a CA. Chrome service workers are
disabled in this profile. Standalone Git, WebDAV/desktop sync, MCP,
SSH/JetBrains clients, managed browsers that forbid exceptions, embedded IDE
webviews, and generated application previews are outside the no-extra-trust
browser support boundary.

In multi-host mode, the warning means the mkcert CA is not trusted. Make sure
the browser trusts the same CA that the cluster uses. Do not run a
plain root-owned `mkcert -install`, which creates a second CA. Repeat:

```bash
mkcert -install
sudo env CAROOT="$(mkcert -CAROOT)" mkcert -install
```

Then completely restart the browser; NSS trust databases can remain cached for
the life of the process.

### Port 80 or 443 is already in use

Another local server or cluster owns the port. Stop that process or the other
k3d cluster before starting `srw`. `k3d cluster stop srw` releases SRW's host
ports when it is not in use.

For single-origin mode, the equivalent host port is 8443. The chart Service
always uses NodePort 30443: changing `publicPort` does not create a corresponding
host/NAT mapping. Recreate local k3d with the bootstrap's exact mapping, or
configure that mapping explicitly on an operator-managed server or load balancer.

### ImagePullBackOff

First confirm the requested repository and tag exist and that the installed
chart matches the intended release. If you deliberately use a private image,
create a registry Secret and reference it through `global.imagePullSecrets`.

When the pod events say `lookup registry-1.docker.io: Try again`, the k3d node
cannot resolve the registry, though the host can. Pull the image on the host
and load it into the node's containerd (`k3d image import` may report success
without loading it):

```bash
docker pull docker.io/valkey/valkey:8.1.10-alpine
docker save docker.io/valkey/valkey:8.1.10-alpine \
  | docker exec -i k3d-srw-server-0 ctr -n k8s.io images import -
kubectl --context=k3d-srw -n srw delete pod -l app.kubernetes.io/component=nextcloud-redis
```

### A PVC cannot be shrunk

Kubernetes does not permit reducing an existing PVC's requested capacity.
Restore the previous size, or delete that specific disposable PVC only after
confirming its data can be lost.

### Keycloak reports missing Secret keys

Realm import can reference variables for disabled clients. Compare the local
values file with the current example and restore any required keys rather than
guessing values from pod logs.

### Helm says another install, upgrade, or rollback is in progress

Inspect the release before changing it:

```bash
helm history srw --namespace srw --kube-context k3d-srw
```

The Tilt apply helper clears an abandoned `pending-upgrade` after its stale
threshold. For a manual installation, prefer completing or rolling back the
pending revision. Deleting Helm release Secrets by hand is a last resort and
must target only the confirmed pending revision.

### localhost returns 404 after restarting k3d

Traefik endpoint discovery can be stale after a long stop/start cycle:

```bash
kubectl --context k3d-srw --namespace kube-system \
  rollout restart deployment/traefik
```

### Workspaces don't start after restarting k3d or Docker

After `k3d cluster stop` and `start`, or a Docker restart, the k3d node can
come back on another Docker IP. K3s's network-policy controller then starts
with the old address, installs no rules for pods and enforces nothing,
without an error. Every container workspace then fails to start after 60
seconds: the workspace pod's `canary-wait` init container exits with code 1
and `the default deny is not enforced`, and the job or session reports that
the cluster did not enforce the workspace's network policy
(`network_policy_unenforced`). Restart the node container; it keeps its
address and the rules come back:

```bash
docker restart k3d-srw-server-0
```

Keep the check on, as the local values do. `workspace.networkPolicy.startupGate.enabled: false`
is only for working without enforcement on purpose. See
[The start-up check](security-model.md#the-start-up-check).

### Jobs fail with "Workspace container could not be created" after changing networks

The k3d node keeps the DNS servers your machine had when the cluster started.
After a move to another network (a VPN, another Wi-Fi) they may be
unreachable. Names inside the cluster still resolve, but every lookup that
needs the upstream waits for seconds, and enough of them hold up the
orchestrator's other lookups, the database's included. Jobs then fail with
"Workspace container could not be created", new sessions answer errors, and
the orchestrator log shows a `TimeoutError` from a database connect although
PostgreSQL is healthy. Check a lookup from the orchestrator pod:

```bash
kubectl --context=k3d-srw -n srw exec deploy/srw-orchestrator -c orchestrator -- \
  python -c "import socket,time;t=time.time();socket.getaddrinfo('example.org',443);print(round(time.time()-t,2))"
```

An answer after several seconds, or an error, is this problem. Restart the
node container so that it reads the current DNS servers:

```bash
docker restart k3d-srw-server-0
```

Or, without a restart, point the cluster resolver at public DNS servers: in
the `coredns` ConfigMap in `kube-system`, change `forward . /etc/resolv.conf`
to `forward . 1.1.1.1 9.9.9.9`. K3s restores its own version at the next node
restart.

### Login loops between Cockpit and Keycloak

The local overlay uses same-origin API routing so the BFF session cookie is
first-party. Confirm `auth.bff.sameOriginApi: true`, clear cookies for the
localhost sites, and restart the login. Orchestrator logs showing a successful
callback immediately followed by `/api/auth/me` returning 401 indicate the
cookie was not retained.

### A session stays on “Provisioning agent”

Inspect the orchestrator and agent pods first. If the browser still requests a
legacy WebSocket route, unregister the Cockpit service worker, clear its cache,
and hard-reload. Also confirm `srw-session-jwt` exists:

```bash
kubectl --context k3d-srw --namespace srw get secret srw-session-jwt
```

Re-running `scripts/local-dev-up.sh` creates the Secret if it is absent without
rotating an existing value.

### The disk filled up and pods were evicted

The local registry and node image cache grow with every Tilt build. Free space
as described in [Reclaiming disk](#reclaiming-disk). If `kubectl` still cannot
reach the cluster afterwards, check for a `k3s server` process:

```bash
docker exec k3d-srw-server-0 ps aux | grep 'k3s server'
```

The node container can stay `Up`, and `k3d cluster list` can still report it as
running, after k3s itself has crashed. Restart the node, then delete the
evicted pods:

```bash
docker restart k3d-srw-server-0
kubectl --context k3d-srw delete pods --all-namespaces --field-selector=status.phase=Failed
```

### Source and images appear out of sync

The source-based workflow can move ahead of a previously published image. Use a
matching source tag and explicitly pinned component images for a reproducible
evaluation, or follow the development guide to build and import the affected
images locally. Do not diagnose version skew by repeatedly deleting application
data.
