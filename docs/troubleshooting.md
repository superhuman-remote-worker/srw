---
title: Troubleshooting
description: Symptoms, causes and fixes for the problems a new SRW installation hits most often.
---

# Troubleshooting

Each entry names the symptom you see, the cause, and the fix. Commands assume
the release and namespace `srw` that `install.sh` uses; adjust them if you
chose other names. For the local k3d setup, also see the troubleshooting
section of [Local Kubernetes with k3d](local-kubernetes.md#troubleshooting).

Two commands answer most questions about a stuck installation:

```bash
kubectl -n srw get pods
kubectl -n srw get events --sort-by=.lastTimestamp | tail -n 30
```

## Creating a job or session fails with 503

**Symptom.** Cockpit shows a **System not ready.** banner, and creating a job
or session fails. The API answers `503` with `"error": "system_not_ready"` and
a message that starts with `System not ready —`.

**Cause.** SRW refuses new jobs and sessions until the model setup is
complete. It needs:

- A provider API key or system endpoint, including a connected subscription
- An enabled model for **chat** and **auxiliary**, which can be the same model
- A default model pinned for each of those two capabilities
- An application default expert for jobs and for sessions (seeded on install)

**Fix.** The banner lists the missing steps, and so does
`GET /api/system/readiness` for any signed-in user (`missing_providers`,
`missing_capabilities`, `missing_defaults`, `missing_expert_defaults`). Add
what is missing under **Settings → Administration → Models**, as described in
[Get started](getting-started.md#1-add-models). Memory recall requires both
embedding and rerank. See [Models](models.md) for optional capabilities.

**Also check the embedding size.** If the log says
`EMBEDDING DIMENSION MISMATCH`, the provider returned a different length
from the one SRW expects. Check that the endpoint serves the intended model,
then run **Test** on its row in **Admin → Models**. It must return 1 to 4,096
numbers. A server that was offline when you set the default may still need
this test to record its length. Restart affected agents so they pick up the
corrected setting. During an upgrade, wait for all agents to run the new
version before changing the embedding model. Notes remain searchable by
their words while SRW builds the new vectors.

## Pictures are not found

In the project's **Knowledge** tab, clear the note filters and try a word
from the file name. Connected knowledge bases have note search only.
HEIC, SVG and PDF files can match a name, folder or link label. To search
by what a picture shows, save it as JPEG, PNG, GIF or WebP.

If a name works but a description doesn't, check **Admin → Models →
Defaults → Search in notes and pictures**. **Text only** is the starting
setting. Follow [Search in pictures](models.md#search-in-pictures) to turn
it on. If the picture is ready, try a more specific description or lower
**Lowest score** on the picture model's catalog row.

If pictures stay **waiting**, check the count in **Knowledge**. A large
collection can take time. If the count stops falling, run **Test** on
the catalog row. Check the server address, key, request format and any
provider rate limit. SRW retries temporary failures automatically. For a
failed picture, open its details and read the reason. Replace a damaged
file or save a smaller copy if it has too many pixels.

## Test says the model does not read pictures

The server can return a vector even when it ignores the picture. **Test**
checks that red and blue squares give different results and that each
description matches the right square.

Check the model ID and that the server loaded its picture support. A model
that describes pictures in chat may only embed text. In **Catalog → Edit**,
choose **content** for llama.cpp or OpenRouter. For Qwen3-VL-Embedding on
vLLM, set **Request format** to **messages** and **Text instructions**
to **Qwen3-VL**.
Save and test the row again. For EmbeddingGemma 2, use the
[llama.cpp settings](models.md#without-a-graphics-card) and never use float16.

## Search finds less after the text model changed

SRW builds new vectors in the background. Until a note is ready, search
for a word in it. Switching back also takes time because each section
keeps only its current vector.

If notes stay pending, run **Test** on the text model in **Admin → Models →
Catalog**. Check the vector length and the request format. A slow server
gets smaller batches on each retry. If indexing has finished and results
are still worse, try **One model for text, one for pictures** in **Defaults**
and choose the previous text model. A small shared model can miss notes
the previous one found.

## A workspace claim stays Pending

**Symptom.** `install.sh` or `helm upgrade` times out, and pods that mount the
shared workspace volume stay `Pending`. `kubectl -n srw get pvc` shows
`srw-workspace` as `Pending`, and `kubectl -n srw describe pvc srw-workspace`
reports that the access mode is not supported or provisioning failed.

**Cause.** The values ask for a `ReadWriteMany` workspace claim
(`workspace.accessMode`; on the configure page, **My storage class supports
ReadWriteMany** was ticked), but the storage class only offers block storage,
which supports `ReadWriteOnce`. k3s `local-path` is one of these.

**Fix.** Set `workspace.accessMode: ReadWriteOnce` in `values.yaml` (or untick
the box and download the files again). The access mode of an existing claim
cannot be changed, and the chart keeps this claim on purpose, so delete the
Pending claim — it holds no data yet — and run the installation again:

```bash
kubectl -n srw delete pvc srw-workspace
./install.sh
```

With `ReadWriteOnce`, workspace pods run on one node at a time.

## Volumes stay Released after their claims are deleted

**Symptom.** On K3s, `kubectl get pv` lists `local-path` volumes as `Released`
that no claim uses any more; with `workspace.pvcEnabled: true`, one for every
finished job. Their folders stay on the disk. `kube-system` shows
`helper-pod-delete-pvc-…` pods in `Error`, and the provisioner's log repeats
`create process timeout after 120 seconds`:

```bash
kubectl get pv | grep -c Released
kubectl -n kube-system logs deploy/local-path-provisioner | grep -c 'timeout after'
```

**Cause.** SELinux. A pod that mounts a volume leaves its own SELinux
categories on the volume's folder. On an SELinux host, K3s releases without
the fix (in the 1.36 line, those before `v1.36.6+k3s1`) start the
provisioner's delete helper without the level that lets it open such a
folder, so the delete fails without a message and is retried for good. SRW
has deleted the claims; the volumes and their files stay.

**Fix.** Upgrade K3s to a release with the fix
([Prepare a shared Linux host for SRW on K3s](k3s-host-preparation.md#configure-k3s-before-its-first-start)
names the minimum). Run the K3s installer again with the new version and the
same arguments as at the first installation: `systemctl cat k3s` shows them
after `server` in `ExecStart`, and the installer writes the service anew from
them. With the default SQLite datastore, copy the database while K3s is
stopped; with it and the old binary you can go back:

```bash
curl -fsSL https://get.k3s.io -o k3s-install.sh
sudo cp -a /usr/local/bin/k3s ~/k3s-before-upgrade
sudo env INSTALL_K3S_VERSION=v1.36.7+k3s1 INSTALL_K3S_SKIP_START=true \
  sh k3s-install.sh server --write-kubeconfig-mode 600   # your arguments
sudo systemctl stop k3s
sudo cp -a /var/lib/rancher/k3s/server/db ~/k3s-db-before-upgrade
sudo systemctl start k3s
kubectl get nodes
```

Pods keep running while K3s restarts. At its start K3s writes its fixed
`local-path` manifest; this shows `level: s0-s0:c0.c1023`:

```bash
kubectl -n kube-system get configmap local-path-config -o jsonpath='{.data.helperPod\.yaml}'
```

The provisioner then deletes the leftover volumes and their files by itself.
Their data is gone, as the deleted claims asked for. Watch the count of
`Released` volumes fall. Editing `local-path-config` by hand does not last:
K3s writes its own manifest again at every start.

## An officer is waiting for its knowledge repository

Both automations wait while the project creates its managed knowledge
repository. A manual start during setup returns `409`. Check the project's
**Repos** and **Connectors** tabs. The orchestrator retries incomplete
provisioning. If it keeps retrying, check the forge connection and the
project owner's access.

If setup reports existing notes without files, adopt those notes before
retrying. Keep any existing knowledge repository intact. For a memory edit
that returns `stale`, reload the file and apply the edit to the new version.

## An officer checks for work but the worker stays idle

Open **Officers** and inspect the latest check, the worker's status and its
daily limit. A completed `no_wake` skips the worker. A worker that reaches
its daily limit switches off while checks continue. Review recent runs and
the limit before resuming it. Use **Hold** to stop new starts on both halves.
Existing jobs can finish. A busy worker accepts one waiting request. If
another returns `409`, check the queued request before sending it again.

## Jobs stay in `created` and nothing is dispatched

**Symptom.** New jobs stay in `created` although agents and workspaces are
available. The orchestrator log has no `Dispatcher:` line for minutes, and
shows:

```text
ERROR orchestrator.services.dispatch_watchdog: Dispatcher stalled: a scheduling pass has been running for 240 s (2 workspace preparation(s) running, 14 job(s) waiting for one)
```

**Cause.** The job dispatcher runs on one orchestrator replica (the leader)
and makes a scheduling pass every 30 seconds. A pass that waits on something
that never answers stops all dispatch. The orchestrator logs this error once
no pass has finished for `orchestrator.dispatcher.stallAlarmSeconds` (180 by
default) and repeats it every five minutes.

**Fix.** Restart the leader:

```bash
kubectl -n srw rollout restart deploy/srw-orchestrator
```

Jobs that were waiting are picked up by the next pass; running jobs are not
affected. To have SRW do this by itself, set
`orchestrator.dispatcher.stallRestartSeconds` (for example `600`): the replica
then ends itself after a stall of that length, and Kubernetes starts it again.
It is off by default.

A related line, `workspace preflight for job … did not return within 1800 s;
cancelled it and freed its slot`, means one job's workspace preparation hung.
SRW prepares two workspaces at a time, so it cancels a preparation after
`orchestrator.dispatcher.preflightTimeoutSeconds` and retries that job later
instead of letting it block the others.

## A workspace doesn't start: its network policy is not enforced

**Symptom.** New jobs and sessions on a Container workspace don't start.
After about a minute, the job or session says that its workspace was not
started, for one of two reasons:

- `network_policy_unenforced`: the cluster did not enforce the workspace's
  network policy in time;
- `network_gate_unreachable`: the workspace's network check could not reach
  the start-up probe on its node.

With `orchestrator.containerStartupStageAuthority.enabled` (on in the chart's
values) the job or session shows the reason and waits. Without it, the job fails with
"Workspace container failed: The workspace was not started: …" and the same
reason in words.

The workspace pod failed in its first init container, `canary-wait`:

```bash
kubectl -n srw get pods -l srw.io/component=agent-workspace
kubectl -n srw logs <workspace-pod> -c canary-wait
```

**Cause.** A container workspace runs nothing of its own until its
NetworkPolicy is in force (see
[The start-up check](security-model.md#the-start-up-check)). The check failed:

- `network_policy_unenforced` (the init container exits with code 1, and its
  log ends with `the default deny is not enforced`): a port that no policy
  allows stayed reachable. The cluster enforces no NetworkPolicy: its CNI
  ignores policies (Flannel alone does), or its policy controller is not
  running or lost its rules. An `extraEgress` rule that opens the deny port
  (`startupGate.denyPort`, 8091) has the same effect.
- `network_gate_unreachable` (exit code 3): the probe on the workspace's node
  did not answer on the allowed port. The probe pod is not running on that
  node, or something other than the workspace's policy refuses the port.

**Fix.**

- For `network_policy_unenforced`, make the cluster enforce NetworkPolicy:
  use a CNI that does (see [Requirements](getting-started.md#requirements)),
  and on K3s keep its network-policy controller enabled. On local k3d, see
  [Workspaces don't start after restarting k3d or Docker](local-kubernetes.md#workspaces-dont-start-after-restarting-k3d-or-docker).
  Remove an `extraEgress` rule that opens the deny port. Only if you
  knowingly run without enforcement, set
  `workspace.networkPolicy.startupGate.enabled: false`: workspaces then start
  as before, and no network, `no-internet` included, is enforced.
- For `network_gate_unreachable`, check that a probe pod is Ready on every
  node that runs workspaces:

  ```bash
  kubectl -n srw get pods -l app.kubernetes.io/component=workspace-gate -o wide
  ```

  The probe runs the shim image (`connectors.drivers.shim.image`); an
  air-gapped installation must mirror it, and an image allow-list must admit
  it. A cluster-wide policy engine or a node firewall that blocks the allow
  port (`startupGate.allowPort`, 8090) has the same effect.

New workspaces start once the cause is fixed.

## A workspace pod is evicted: "usage exceeds the total limit of containers 32Mi"

**Symptom.** On 0.5.0, a job fails or a session loses its workspace in the
middle of its work, and the pod's events say
`Pod ephemeral local storage usage exceeds the total limit of containers 32Mi`:

```bash
kubectl -n srw get events --field-selector reason=Evicted
```

**Cause.** The start-up check of 0.5.0 gave its `canary-wait` init container a
32 MiB limit on local disk, and Kubernetes applies an init container's limit to
the whole pod when the workspace container sets none. The pod is evicted once
it has written more than 32 MiB outside a volume: into `/tmp`, through a
`pip`, `npm` or `apt` install outside the home folder, or into the home folder
itself when the workspace has no volume (`workspace.pvcEnabled: false`, the
default).

**Fix.** Upgrade to 0.6.0 or later, where the init container has no such
limit. Workspaces created after the upgrade are not affected.

## Work is refused: "This installation has no `no-internet` network policy."

**Symptom.** Creating a job or session, or saving a project's default
network, answers `422` with the message "This installation has no
`no-internet` network policy." The Cockpit shows **No internet** as not
offered on this installation.

**Cause.** The chart renders no policy for that network, and SRW never runs
work on a network it can't enforce. Either your values set
`workspace.networkPolicy.tiers` themselves without a `no-internet` entry
(Helm replaces the list as a whole), or `workspace.networkPolicy.enabled` is
`false`.

**Fix.** Add the entry shown in
[Set up the networks](security-model.md#set-up-the-networks), or turn the
policies on, and upgrade the release. Reloader restarts the orchestrator with
the new values; with `reloader.enabled: false`, restart it yourself:

```bash
kubectl -n srw rollout restart deploy/srw-orchestrator
```

## Certificates are not issued

**Symptom.** The browser warns about an untrusted or self-signed certificate on
your domain, and `kubectl -n srw get certificate` shows `READY` as `False`.

**Cause.** With **Let's Encrypt**, the chart asks cert-manager for a
certificate per hostname, and Let's Encrypt validates each one over HTTP on
port 80 (the HTTP-01 challenge). That fails when:

- the DNS records do not resolve to the ingress yet;
- port 80 does not reach the ingress from the internet (firewall, router or
  cloud security group);
- the records are proxied through Cloudflare (orange cloud), so the challenge
  request reaches Cloudflare first and, depending on its settings, never
  reaches cert-manager; or
- Let's Encrypt's production rate limits were hit by repeated reinstalls: it
  issues only a few certificates for exactly the same set of hostnames per
  week, and further orders fail with a "too many certificates" error until the
  window passes.

**Fix.** Find the reason in the challenge:

```bash
kubectl -n srw get certificate,order,challenge
kubectl -n srw describe challenge
```

Make `<domain>` and `*.<domain>` resolve to the ingress before you run
`install.sh`, and open port 80. On Cloudflare, set the records to **DNS
only** until the certificates are issued, or issue them through a DNS-01
ClusterIssuer of your own and choose **Existing ClusterIssuer** on the
configure page. Against rate limits, wait for the window the error names,
keep the namespace between reinstalls (the issued certificates live there as
Secrets; `helm uninstall` keeps the namespace), and test repeated installs
against the staging endpoint
`https://acme-staging-v02.api.letsencrypt.org/directory` before switching
back.

## Image pulls fail with `toomanyrequests`

**Symptom.** Pods stay in `ErrImagePull` or `ImagePullBackOff`, and their
events show `toomanyrequests` from Docker Hub.

**Cause.** Several bundled components (for example Nextcloud, Valkey, nginx,
Collabora and Crawl4AI) and some init containers use images from Docker Hub,
which limits anonymous pulls per IP address. A fresh install pulls many images
at once, and machines behind a shared address share the limit.

**Fix.** Kubernetes retries failed pulls with a growing delay, so waiting and
running `install.sh` again is often enough. To avoid the limit for good, give
the node a registry mirror or Docker Hub credentials. On k3s, create
`/etc/rancher/k3s/registries.yaml`, for example with Google's public Docker
Hub cache:

```yaml
mirrors:
  docker.io:
    endpoint:
      - "https://mirror.gcr.io"
```

then restart k3s (`sudo systemctl restart k3s`). Images the mirror does not
have are still pulled from Docker Hub. On other clusters, configure the
container runtime's mirror or credentials, or create a `docker-registry`
Secret for Docker Hub and list it in `global.imagePullSecrets` for the chart's
pods.

## `install.sh` times out

**Symptom.** `install.sh` stops at the Helm step with a timeout (it waits up
to 20 minutes), or at a `rollout status` check afterwards.

**Cause.** A first install pulls every image and starts the components in
order; the orchestrator comes last because it waits for the databases,
identity provider, Git and migrations. Slow downloads, rate-limited pulls, a
Pending volume or a pod that keeps crashing push it past the timeout.

**Fix.** Find the pod that is not ready and read its events and logs:

```bash
kubectl -n srw get pods
kubectl -n srw describe pod <pod>
kubectl -n srw logs deploy/srw-orchestrator
```

Fix the cause — often one of the entries above — and run `./install.sh`
again. Re-running is safe: the script installs add-ons only when they are
missing, reuses the chart version it saved in `chart-version.txt` and the
existing workspace SSH key, and with Production refuses to overwrite the
credentials of a running installation. Ten minutes for a first install is
normal.

## A session stays on "Provisioning agent"

**Symptom.** A new session shows **Starting session** and never gets past
**Provisioning agent**. The browser console may show WebSocket errors such as
`Unexpected response code: 200`.

**Cause.** Usually one of:

- the browser still runs a Cockpit service worker from an older release,
  whose cached files use a retired WebSocket route;
- the agent pod cannot start (no capacity, an image that cannot be pulled, a
  quota); or
- the `srw-session-jwt` Secret that signs session connections is missing.

**Fix.** In the browser's developer tools, open **Application**, unregister
the service worker for the Cockpit address under **Service workers**, clear
the site data under **Storage**, and reload. Then check the agent pods and
the Secret:

```bash
kubectl -n srw get pods -l srw/managed-by=agent-provisioner
kubectl -n srw logs deploy/srw-orchestrator | grep -i provision
kubectl -n srw get secret srw-session-jwt
```

## A session says that the agent could not start several times

**Symptom.** The page of a session shows **The agent could not start several times.
SRW tries again in N minutes.**

**Cause.** The session has its own agent (`execution_lane: pinned`). The agent starts,
but something it needs for the session is missing, is set wrong or does not answer:
for example the model or the memory endpoint, or the prompt or a tool of the expert.
SRW restarts such an agent at once twice. Then it waits 2 minutes, 5 minutes, and from
then on 15 minutes before each further try.

**Fix.** Read why the last starts failed. The orchestrator keeps the end of each
agent's log when it removes the pod, about a minute after the failed start:

```bash
kubectl -n srw logs deploy/srw-orchestrator \
  | grep -oi 'session attach failed for thread.\{0,250\}'
```

Repair the cause. The next try then comes by itself. To start at once, end the session
and resume it.

The files of the workspace are kept. If the session has no volume
(`workspace.pvcEnabled: false`) and somebody opened its IDE while SRW waited, the
session goes to sleep after the next failed start, with its files saved. Open it again
to go on.

## A session never starts, and End and Delete answer 503

**Symptom.** A new session never starts. **End** and **Delete** answer `503` with
"Stateless workspace creation and restore must reach exact Ready authority before
retirement". The orchestrator's log says `Workspace capacity quota exceeded`.
While a message still waits for the workspace, the answer is "The workspace of this
Session is still starting. Try again in a few minutes."

**Cause.** The storage quota for workspaces is full
(`workspace.resourceQuota.enabled`, off by default), so the session gets no volume.
The default limit is 60 volume claims. A session uses one or two, and an ended session
keeps them until it is deleted.

**Fix.** Delete another session, or raise `workspace.resourceQuota.maxCount` or
`maxStorage`. The first **Delete** of the stuck session then still answers `503`,
because it finishes the start of the workspace first. The second one works.

## Self-registered users are stuck at "Failed to send email"

**Symptom.** A user registers on the Keycloak sign-in page and lands on
**Failed to send email, please try again later.** Every later sign-in stops at
the same page, and the user never reaches SRW. **Forgot password?** fails the
same way.

**Cause.** The realm asks new users to verify their address, but the
installation has no mail server. Chart 0.1.0 and earlier created every realm
with **Verify email** and **Forgot password** switched on. Newer charts switch
both on only when `email.enabled` is true and `email.smtp.host` is set.
Keycloak imports the realm on the first install only, so an existing realm
keeps its settings through upgrades and restarts, and the chart does not
change them. Fix an existing realm by hand. The same applies the other way
round: if you configure SMTP later, switch both on yourself.

SRW itself does not need a verified address. A user gets in once an
administrator approves them in SRW or gives them the `user` realm role.

**Fix.** Open the Keycloak admin console (`https://auth.<domain>/admin/`, or
`https://<origin>/identity/admin/` in single-origin mode), sign in as the
Keycloak server administrator (`KEYCLOAK_ADMIN_USER`), and select the realm
`srw`:

1. **Stop new cases.** Under **Realm settings → Login**, switch
   **Verify email** off. Switch **Forgot password** off as well: its mail
   cannot be sent either.
2. **Unblock each stuck user.** Under **Users**, open the user, switch
   **Email verified** on, remove **Verify Email** from
   **Required user actions**, and select **Save**.
3. **Start a new sign-in.** Ask the user to open the SRW address again rather
   than retry on the old error page.
4. **Check admission.** If SRW still refuses the user, approve them in SRW, or
   give them the `user` realm role. A group called `user` is not the role.

Without verification, nobody proves they own the address they register with.
SRW, Git and the cloud link accounts by email address, so someone could
register with another person's address first. Check the address before you
approve a user.

For many users, run step 2 from a workstation with `kubectl` and `jq`. The
script lists every user who holds the **Verify Email** action, then marks
their address verified and removes only that action; other required actions,
such as **Update Password**, stay. Review the list before you run the loop.
**This script has not been run against a live Keycloak yet;** try it on a
single user first.

```bash
NS=srw                      # namespace
KC_POD=deploy/srw-keycloak  # <release>-keycloak
REALM=srw                   # keycloak.realm
kc() {
  kubectl -n "$NS" exec "$KC_POD" -c keycloak -- \
    /opt/keycloak/bin/kcadm.sh "$@" </dev/null
}

# Sign kcadm in as the Keycloak server administrator. The session is stored
# inside the pod and reused by the calls below.
kubectl -n "$NS" exec "$KC_POD" -c keycloak -- sh -c \
  '/opt/keycloak/bin/kcadm.sh config credentials \
     --server "http://localhost:8080${KC_HTTP_RELATIVE_PATH:-}" \
     --realm master --user "$KEYCLOAK_ADMIN" --password "$KEYCLOAK_ADMIN_PASSWORD"'

# 1. Who is stuck?
kc get users -r "$REALM" --limit 100000 \
  --fields id,username,requiredActions > users.json
jq -r '.[] | select((.requiredActions // []) | index("VERIFY_EMAIL"))
       | .username' users.json

# 2. Unblock them.
jq -r '.[] | select((.requiredActions // []) | index("VERIFY_EMAIL"))
       | [.id, .username, ((.requiredActions - ["VERIFY_EMAIL"]) | tojson)]
       | @tsv' users.json |
while IFS=$'\t' read -r id username actions; do
  echo "unblocking $username"
  kc update "users/$id" -r "$REALM" \
    -s emailVerified=true -s "requiredActions=$actions"
done
```

## The first administrator has no Git account

**Symptom.** The initial administrator signs in to SRW, but opening Git fails
with an error page, and repositories are never shared with them, including
their projects' knowledge repositories. The Gitea log shows
`CreateUser: name is reserved`, and the orchestrator logs
`Gitea refused to create user '<name>' (status 422)`. Helm's install or
upgrade notes print **WARNING: the initial administrator's name is reserved in
Gitea**.

**Cause.** Gitea names each account after the Keycloak username, and it
refuses a set of reserved names, among them `admin`, `api`, `user`, `explore`
and `ghost`, plus names ending in `.keys`, `.gpg`, `.rss`, `.atom` or `.png`,
in any letter case. The initial administrator is
`keycloak.bootstrapAdmin.username`. With the bundled Gitea, a fresh install now
refuses a reserved name. An existing realm keeps the name it was created with,
because the chart cannot rename a Keycloak user.

**Fix.** Rename the user in Keycloak. In the Keycloak admin console, realm
`srw`:

1. Under **Realm settings → Login**, switch **Edit username** on. Keycloak
   refuses a rename while it is off.
2. Under **Users**, open the user, change **Username** to a name Gitea allows,
   such as `srwadmin`, and select **Save**.
3. Switch **Edit username** off again.
4. Have the user sign in again, with the new name or their email address, and
   open Git once, so Gitea creates their account.
5. Open each of their projects in Cockpit. Opening a project shares its
   repositories with its members again.

SRW keeps working through the rename: it identifies users by their Keycloak
ID and finds Git accounts by email address. Leave
`keycloak.bootstrapAdmin.username` in your values as it is. The chart keeps
the name it first installed with and refuses a change on upgrade, and it
prints the warning on each upgrade, which you can ignore once the user is
renamed.

## Local k3d: cloud or Keycloak sign-in fails after recreating the cluster

**Symptom.** On a local k3d cluster, signing in to the cloud or Git through
Keycloak fails after `k3d cluster delete` and `create`. With OpenCloud
enabled, it lands on `/access-denied` and its logs show `connect: connection
refused` for `auth.localhost`.

**Cause.** Pods reach `auth.localhost`, `cloud.localhost` and `git.localhost`
through the Traefik ClusterIP. `scripts/local-dev-up.sh` writes that address
into a CoreDNS override, and an OpenCloud you enabled in `values-local.yaml`
carries it in `opencloud.hostAliases`. A recreated cluster gives Traefik a
new ClusterIP, so the stored address is stale.

**Fix.** Run `./scripts/local-dev-up.sh` again; it rewrites the CoreDNS
override with the current address. If your `values-local.yaml` sets
`opencloud.hostAliases`, update the IP there and upgrade the release:

```bash
kubectl -n kube-system get svc traefik -o jsonpath='{.spec.clusterIP}'
helm upgrade srw ./helm -n srw --kube-context=k3d-srw -f deployment/values-local.yaml
```

## A project answers 409 "This project is being deleted."

**Symptom.** Opening a project, or starting a job or session in it, fails
with `409` and `This project is being deleted.` The project is missing from
the project list. Deleting it again answers `202` with `"status": "deleting"`,
or `"deleting": true` through the manifest API.

**Cause.** A delete that passes its checks marks the project first. From then
on SRW refuses every request to the project except the delete. The delete
then removes the project's Git repositories, folder grants, database row,
search index, Keycloak group and cloud folder. If a step fails, for example
because Gitea, Keycloak or the cloud is unreachable, the orchestrator records
the error and retries in the background: after 30 seconds at first, with the
wait doubling up to an hour. A decided delete cannot be cancelled.

**Fix.** Find the step that fails, in the orchestrator log or in the deletion
record (the app database pod is `srw-postgres-0` in the default install):

```bash
kubectl -n srw logs deploy/srw-orchestrator | grep "deletion is not finished"
kubectl -n srw exec srw-postgres-0 -- sh -c 'psql -U "$POSTGRES_USER" -d "${POSTGRES_DB:-srw}" -c "SELECT project_id, attempts, pending_steps, last_error, next_attempt_at FROM project_deletions WHERE completed_at IS NULL"'
```

Fix what `last_error` names, such as a service that is down or a credential
that changed. The next background pass then finishes the delete; nothing else
is needed.

## The orchestrator restarts with "dirty migration"

**Symptom.** The orchestrator Pod restarts in a loop. Its log ends with
`dirty migration '<file>.sql' in the <name> database: ...; manual repair
required`.

**Cause.** The orchestrator applies database migrations when it starts and
records each one in the `schema_migrations` table of its database: `app`,
`vector` or `audit`. A migration that failed stays recorded as failed, with its
error. The orchestrator does not start on top of a failed migration, because
it cannot tell how much of it was applied. SRW retries some known failures on
its own; this message means the failure is not one of them.

**Fix.**

1. Read the error after the file name. Common causes are a lock timeout
   because a long query held the table, a full disk, or a database role that
   lacks a privilege. Fix that cause first.
2. Check how much was applied. A file ending in `.sql` runs in one
   transaction, so a failure leaves nothing behind. A file ending in
   `.notx.sql` runs statement by statement and can stop halfway. Its statements
   are usually `CREATE INDEX CONCURRENTLY`, and a failed one leaves an invalid
   index of that name, which you drop. The file is in
   [`src/orchestrator/database/migrations/<name>/`](../src/orchestrator/database/migrations/)
   for your release.
3. Remove the failed record, so the next start applies the migration again.
   Open the database named in the message:

   ```bash
   kubectl -n srw exec -it srw-postgres-0 -c postgres -- psql -U postgres -d srw              # app
   kubectl -n srw exec -it srw-pgvector-0 -c pgvector -- psql -U postgres -d srw_vector      # vector
   kubectl -n srw exec -it srw-auditdb-0 -c auditdb -- psql -U postgres -d srw_audit         # audit
   ```

   ```sql
   SELECT filename, error FROM schema_migrations WHERE success = false;
   DELETE FROM schema_migrations WHERE filename = '<file>.sql' AND success = false;
   ```

4. Restart the orchestrator:
   `kubectl -n srw rollout restart deploy/srw-orchestrator`.

These commands are for the bundled `statefulset` databases. On the `cnpg`
engine, open the cluster's primary Pod instead
(`kubectl -n srw get pods -l cnpg.io/instanceRole=primary`). If the error does
not say what went wrong, open an issue with the log before you delete the
record.

## The log says "continuing without the audit store"

**Symptom.** SRW works, but the activity of Jobs and Sessions cannot be read,
and new work shows no cost.

**Cause.** The audit database did not answer when the orchestrator started. The
orchestrator waits five minutes for the bundled one and then starts without it,
because SRW does not need it to work.

**Fix.** Look at the database Pod: `kubectl -n srw describe pod srw-auditdb-0`.
When it answers again, SRW reads from it within a minute. Usage and cost are
recorded again only after a restart of the orchestrator:
`kubectl -n srw rollout restart deploy/srw-orchestrator`.

## The log says an index "could not be built now"

**Symptom.** The orchestrator starts, and its log has the warning
`Index <name> could not be built now (...)`.

**Cause.** SRW builds some indexes without blocking writes. Such a build
waits for every transaction that was already open, and SRW gives it 20
seconds while it starts. The index only makes a query faster: SRW works
without it and tries again at its next start.

**Fix.** Usually none. If the warning comes back at every start, a
transaction stays open for a long time. Find it in the database the
orchestrator uses:

```sql
SELECT pid, state, xact_start, left(query, 80)
  FROM pg_stat_activity
 WHERE xact_start < now() - interval '1 minute';
```

End what holds it open, then restart the orchestrator:
`kubectl -n srw rollout restart deploy/srw-orchestrator`.

If no transaction stays open, the build itself takes longer than 20 seconds
because its table is large. `idx_thread_events_turn_lifecycle`, for example,
reads all of `thread_events`, which keeps every streamed frame of a session
for up to a week. Build the index by hand, without the time limit, in the
same database:

```sql
DROP INDEX CONCURRENTLY IF EXISTS public.<name>;
```

Then run the `CREATE INDEX CONCURRENTLY` statement of the migration that names
the index, from `src/orchestrator/database/migrations/app/` in the SRW source
at your release's tag. Neither statement may run inside a transaction. At its
next start the orchestrator finds the index and records the migration as done.

## A workspace does not go to sleep

**Symptom.** [Idle release](../helm/README.md#idle-release-for-container-workspaces-preview)
is on, a Job has waited for a review, a reply or a Resume longer than
`orchestrator.containerIdleRelease.waitMinutes`, or a Session has waited for
its person that long, and its workspace pod is still there.

**Cause.** Some workspaces are never released: a VM workspace, a pinned
Session, a legacy commissioned officer or conference Session, a Session whose
page is open in a browser, and a Session
with follow-ups that still wait to be sent. There is no log line for such
follow-ups, and no time limit: the Session stays awake until they are sent or
removed. For the others the orchestrator logs each try:

```bash
kubectl -n srw logs deploy/srw-orchestrator | grep "Idle release of"
```

The lines read `Idle release of job <id>: <result> (<reason>)` and
`Idle release of Session <id>: <result> (<reason>)`. The reasons seen most:

| Reason | Means |
|---|---|
| `identity_changed` | The Job's pod or its volume is not the one the release was decided for. The workspace keeps its pod. |
| `pod_not_live` | The Session's pod is gone or not ready, or its volume is not the one the Session is bound to. |
| `access_lease` | An IDE or SSH connection to the workspace is open. |
| `warm` | The wait is not over yet. It starts again when the last IDE or SSH connection ends. |
| `backoff` | An earlier try failed; the next one comes a wait period later. |
| `shared_child` | A sub-job that shares the Job's pod has not finished; it may be paused or waiting. If the sub-job was there before the wait was over, there is one line and not one for each try. |
| `completion_open` | The Job's last report is not finished or is parked, an action on the Job is running, or a worker still has the Job. The same line or the one before it names which: `command`, `control_claim` or `worker_batch`. |
| `live_talk` | Somebody is on the phone with the Job. A call whose end was never recorded counts for at most the longest call its line allows plus two minutes. |
| `too_large` | A Session's home folder is larger than `s3.snapshotMaxSizeGb`. A warning names both sizes. |
| `store_unavailable` | The snapshot store is not configured, or has not answered since the orchestrator started. A workspace on a volume does not need it. |
| `store_unreachable` | The snapshot store did not answer the check before the release, or answered with an error. For a Job the warning `Snapshot store did not answer for job …` names the error. |
| `uploads_pending` | A cloud folder of a Session has not confirmed that its files are uploaded: it still uploads, or its client does not answer. A warning says so once per wait. |
| `uploads_unanswered` | The Session's workspace could not be asked whether its cloud folders are uploaded. A warning says so once per wait; the line before it names the error. |
| `quiesce_…`, `capture_failed`, `verify_failed` | Stopping the processes, removing a repository token from a clone's Git configuration, the upload, or the check of the archive failed. The workspace keeps its pod and its files. |

A Job whose workspace pod never got an address is not released either. The
orchestrator then warns
`Idle release: job … waits with workspace Pod … that has no address`.

Some Jobs on a volume are not released either: the pod is not ready, its record
has no workspace binding (pods of an older version), or the Job runs in a VM
now. Their pod goes after `workspace.idlePodReleaseSeconds`, as without idle
release, and the volume stays. The orchestrator warns once per pod
`Idle release: job … waits with workspace Pod … that the release cannot take`.
Every other waiting Job on a volume is left to idle release while that is on: if
its release is refused again and again, it keeps its pod, also after
`workspace.idlePodReleaseSeconds`. The lines above name such a Job and the reason.

With `orchestrator.completionCommandsEnabled` on there is no line for a Job whose last
report is not finished or is parked. When the report is parked, **Resume** and
**Approve** are refused, and the answer names the report's id.

**Fix.** For `store_unavailable` and `store_unreachable`, check the snapshot
store and its key: the key must be allowed to read, write and delete objects
and to list the bucket (see **Before you turn it on** in the chart guide's
section). For `too_large`, raise `s3.snapshotMaxSizeGb` or have the owner
remove what the workspace does not need. For `uploads_pending`, wait for a
large upload, or check that the cloud server answers and still accepts the
folder's credential; the release is tried again on its own. For `completion_open`
with `command`, an administrator has to unpark a parked report
(`POST /api/admin/completion-commands/{id}/unpark`), which processes it again, or
force-resolve it (`…/force-resolve`), which ends the Job. Both work only with
`orchestrator.completionCommandsEnabled` on: if it is off, turn it on first.
`control_claim` and `worker_batch` end by themselves. For a failed
upload or check, read the warnings just before the line. If the
orchestrator's log says
`Repository token strip failed`, one clone under `workspace/repos` has a
`.git/config` that Git cannot read or that cannot be written: repair or remove
that clone in the workspace, and the next try goes through. A Session whose
page is open is released after the page is closed.

## Files of a cloud folder were never uploaded

**Symptom.** The orchestrator or an executor warns
`Session …: … file(s) of the cloud folder "…" were never uploaded`.

**Cause.** The folder's client in the workspace is gone, for example because
the pod was replaced, or it was stopped after the folder was detached or
because somebody ended the session without waiting for the uploads, and it had
not uploaded these files yet. When the folder is retired (at the next
message without it, or at End), they are moved to
`unsent-cloud-files/<folder>-<time>/` in the session's home folder, with the
same paths as in the cloud folder. The session itself is not held up.

If the session's folders come from sidecars now
(`connectors.inPodPlane.enabled`), such files are left over from a client that
ran in the workspace before. Then a message moves them only if the session has
no cloud folder attached any more; otherwise only End does.

**Fix.** Nothing uploads these files, also not when the folder is attached
again: the cloud may have newer versions by now. Look through them in the
session's terminal and copy what is still wanted, for example into the attached
folder. The warning names the directory, and so does **Cloud folders** in the
session. An ended session has no terminal: resume it first.

- A name that ends in `.incomplete` marks a file that may not be whole: only a
  part of it was in the workspace, or it was still being written.
- `unsent-cloud-files/<folder>-<time>-cache/` is the client's whole cache. It is
  kept like that when nothing could tell which files were uploaded. The files
  are under `vfs-cache/vfs`, uploaded ones among them.
- A path that ends in `.unsent-<time>` under `.cache/srw/rclone` is such a cache
  that could not be moved, for example because the disk is full or
  `unsent-cloud-files` is a link. Make room, or remove the link; the next End or
  message moves it.

If the log says `the unsent files of the cloud folder "…" cannot be put aside`,
not even that directory could be renamed. Nothing was removed, and End answers
503. Make the home folder writable and end the session again.

Delete the directory when nobody needs it any more. **Cloud folders** names it as
long as it has files; SRW looks when the session attaches to its workspace, at the
latest after an end and a resume. A permanent Delete of the session removes it
with everything else, and asks first.

## The workspace pod of an ended session stays

**Symptom.** A session was ended, but its workspace pod is still there. End
answers 503, Resume answers 409, and the orchestrator warns
`The End of thread … still has no snapshot of its home folder`. If the session
has its own agent (`execution_lane: pinned`), the page also says **Files not
saved**.

**Cause.** The session has no volume (`workspace.pvcEnabled: false`), so End
saves its home folder to the snapshot store before it removes the pod. That
failed. The pod holds the only copy of the files, so it is kept. The
orchestrator tries again on its own, at first after five minutes and later
once an hour; the warning names the next attempt.

**Fix.** Read the warnings just before that line. Check that the snapshot
store answers from the orchestrator and that its key may write. If the home
folder is larger than `s3.snapshotMaxSizeGb`, raise that value. Then end the
session again, or wait for the next attempt.

An End has 300 seconds to read and store the home folder
(`STATELESS_TERMINAL_SNAPSHOT_TIMEOUT_S` and
`STATELESS_TERMINAL_RELEASE_TIMEOUT_S`, environment variables of the
orchestrator). A home folder that needs longer gets through on its own: each
attempt of the orchestrator has twice the time of the one before, up to an
hour. While such an attempt runs, End and Delete of the session answer 503 and
can be sent again after it. If the session has its own agent, a Delete need not
be sent again: the orchestrator stops the attempt and finishes the Delete.

If nobody needs the files, delete the session: that needs no snapshot. Delete
removes the pod first and then the session's old snapshots. While the store is
down it therefore answers 503 although the pod is gone; the orchestrator
finishes it when the store answers again.

What follows about pods that have stopped is for sessions on the shared pool. If
the pod of a session with its own agent stops, End goes on without the files, as
long as the cluster still shows the stopped pod. Resume then answers **The
storage of this Session is gone**. If the session had been resumed before, it
gets the files of the End before that again, and its chat says that later work
is lost.

If the cluster does not show that pod any more, for example after a node drain or
a forced deletion, SRW has no proof that its processes have stopped. End then
stays open, and so does a Delete. SRW has no way out of that state yet. So do not
drain the node of such a pod, and do not delete the pod by hand, before the End
is done.

A pod that has stopped (an eviction, a node drain) has lost its home folder at
once, so it is not kept, except while an End is still at work: that End may
have read the home folder already. If End was cut off after it stored the
snapshot, the next End finds it in the store and records it. So before the
orchestrator removes a stopped pod, it asks the store for that snapshot. The pod
stays while the snapshot is there and not recorded, and also while the store
does not answer. In both cases it can hold up a drain of its node. If the store
does not answer, the orchestrator warns once for each pod
`The stopped workspace Pod of session … stays`: make the store answer. Delete
the session only if nobody needs the files: that removes the snapshot too.

If the pod is gone or has stopped and no snapshot is recorded or found, End and
Resume answer `Required emptyDir snapshot was not durably captured`, and the
orchestrator warns once `The workspace of thread … is gone and no snapshot of
its home folder is recorded`. Such a session cannot be resumed. In v0.6.1 and
earlier the clean-up itself could remove the pod before the snapshot was
recorded, so look before you delete the session: a complete archive may be in
the bucket of the snapshot store under `threads/<session>/history/`, as
`env.tar.zst` with a `manifest.json` beside it. Archives of earlier Ends can be
there too: compare `created_at` in the manifests with the time of the End. Copy
the archive if somebody needs the files. **Deleting the session removes it.**
If an admin set a period for ended Sessions, such an archive also goes with the
session's other snapshots when the period is over, but never before its End is
finished. The period does not remove it when no `env.tar.zst` and
`manifest.json` lie directly under `threads/<session>/`: then it stays until the
session is deleted.

If End answers `Required emptyDir snapshot could not be looked up in the store`,
nothing is known about the files yet. Check that the store answers; the
orchestrator asks again on its own. The orchestrator's warning
`The snapshot of thread … could not be looked up in the store` names the answer.
`partial` means that the archive is incomplete or damaged: the session cannot be
ended with it, and a stopped pod stays until the session is deleted. Copy what
is under `threads/<session>/history/` first if somebody needs it.

## A session on a VM stays on "ending"

**Symptom.** A session on a VM was ended, but it does not finish, and its VM is still
there. End answers **The session is still ending** with the reason, Resume answers 409,
and the orchestrator warns once `VM agent-vm-<id> of ending session <id> stays`.

**Cause.** `vmController.persistentRootdisk` is off, so the disk is deleted with the VM.
End therefore saves the files to the snapshot store first, and keeps the VM while that
fails. It tries again after one minute, then after two, four and so on, up to six hours.

**Fix.** The warning names the reason:

- `its files could not be saved`: check that the snapshot store answers from the
  orchestrator and that its key may write. The next attempt then finishes the End.
- `nobody has reached it over SSH`: the VM never came up, so nothing can be saved from
  it. Look at the VM.
- `it does not answer, and no snapshot store is configured`: the server ended the
  session, not a person, so the files are not given up. End the session again or
  delete it if nobody needs them.

If nobody needs the files, delete the session. That needs no save.

Without a snapshot store nothing is saved: End deletes the VM and its disk, the ended
session says so, and the orchestrator warns that `no snapshot store is configured`. A
VM that does not answer is deleted only when a person ends the session, and only after
it was silent for 6 minutes.

A delete does not need the store, unless it already has an archive of the VM: then the
session, or the account it belongs to, is deleted once the store answers again.

If a save was started but none is recorded, the session is deleted even while the store
does not answer. The orchestrator then warns `Archives of its files may be left under
threads/<id>/ in the snapshot store`. SRW never removes these: the session that knew
them is gone. Once the store answers, look into that folder of the bucket and delete it.

## Saved files were deleted after the retention period

**Symptom.** Resume of a session answers **This Session's saved files were
deleted after the retention period, so it can't be resumed; start a new
Session**, or the IDE of an ended Job shows only what is in Git.

**Cause.** The retention period is over: for ended Jobs
`s3.snapshotRetentionDays` or the number an admin saved in the Cockpit, for
ended Sessions only the latter. The clean-up runs once a day and whenever the
orchestrator starts. It also removes snapshots of ended Sessions on a volume or a
VM, but only a Session without a volume is refused: one on a volume is resumed
with the files on it.

**Fix.** For seven days the files are still in the bucket of the snapshot store,
under `gc/pending_delete/threads/<session>/<time>/` or
`gc/pending_delete/<job>/<time>/`. Deleting the session or the Job does not
remove them there. To get them back, copy everything below `<time>/` to
`threads/<session>/` or `jobs/<job>/` and restart the orchestrator: its clean-up
finds them, and the period starts again.

If the orchestrator was killed during a clean-up, SRW can take files for deleted
that are still in their place. The next clean-up finishes the removal or, if the
files may stay now, for example under a longer period, puts the record right.

Neither works while the period is `0`, because nothing is looked at then. Set
the longest period, 3650 days, restart the orchestrator, and set `0` again.

## The storage of a workspace is gone or was replaced

**Symptom.** A session that was asleep does not start again. It shows **The
storage of this workspace is gone.** or **The storage of this workspace was
replaced. Ask an administrator before you delete it.**, and an SSH connection is
refused with the same reason. A Job whose workspace is on a volume says the same
in its panel.

**Cause.** The files are on a volume, and the volume claim they were on is not
there. *Gone* means that it was deleted, or is being deleted. *Replaced* means
that another claim has its name. After a restore from a backup every claim has a
new UID under its old name, so the files are probably in that claim. SRW does not
start the workspace on it, because only the UID proves whose files it holds.

**Fix.** Look for the claim before anybody ends or deletes the session. Its name is
`pvc-ws-thread-` with the first 12 characters of the session's id (`pvc-workspace-`
and those of the Job's id for a Job). For a session, one replica of the
orchestrator logs once which UID SRW wants, so the first command reads the logs of
all of them. The second command shows the claim that is there:

```bash
kubectl -n srw logs -l app.kubernetes.io/component=orchestrator --prefix --tail=-1 \
  | grep "cannot wake"
kubectl -n <workspace-namespace> get pvc <claim> \
  -o custom-columns=NAME:.metadata.name,UID:.metadata.uid,DELETED:.metadata.deletionTimestamp,PV:.spec.volumeName
kubectl get pv | grep <claim>
```

A session that was ended while it was awake: try **Resume** first. It goes on with
the claim that has the name now. From then on that claim belongs to the session and
is deleted with it. Follow steps 1 to 3 instead when the claim was restored from a
volume snapshot (Resume answers `503`) or has another storage class than before (the
workspace never starts).

1. Copy the files out, and check the copy.
   - The claim has another UID: mount it in a pod of your own.
   - The claim is being deleted (`DELETED` has a time): no new pod can mount it.
     Keep its volume first with
     `kubectl patch pv <PV> -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'`
     and copy the files from the volume when the claim is gone.
   - There is no claim: a volume in `Released` still has the files. Set `Retain`
     on it first, as above. Without such a volume they are gone.
2. Remove the other claim, if there is one:
   `kubectl -n <workspace-namespace> delete pvc <claim>`. This deletes the files
   in it.
3. End or delete the session, and go on in a new one with the copied files.

While another claim is there, Delete of the session is refused with 409, and End
leaves that claim where it is. The deletion of an account leaves it too; the
orchestrator's log then names it (`leaves volume claim`).

If the claim that SRW wants is there again, do not end the session: the next
message or SSH connection starts its workspace. If one SSH connection still fails
with exit code 69, connect again. A message that was set aside in the meantime
(**This message couldn't be processed**) needs **Retry**.

A Job goes on itself, so step 3 is not needed. After steps 1 and 2 let it continue
in the app: with feedback if it waits for a review, otherwise with **Resume**. The
Job goes on from its Git repository, without the files that were never pushed.
Only a signed-in person can accept that loss. Any other resume is refused with
`409`, and the Job keeps waiting. Resume is also refused with `409` while another
claim has the name of the Job's own, and with `503` while the claim is still being
deleted. If the Job's own claim is there again, Resume brings the Job back with its
files. Cancel and Delete of a Job leave another claim where it is.

For a Job or a session on a VM the same is said of the VM's disk when that was kept
and is not there for the next VM. Its claim is named `agent-vm-<id of the Job or
session>-rootdisk`, in the namespace of the VMs. The orchestrator's log names the UID
that SRW wants (`gets no VM`). Steps 1 to 3 are the same, but a disk is a DataVolume
with a claim of the same name, so delete the DataVolume in step 2. If the disk with
the UID that SRW wants is there again, press **Resume**, or open the session again: the
VM starts on it. A Job that was cancelled can need its old disk. **Resume** then says
that it can't go on, and a new Job is needed.

**SRW can't check yet whether the storage of this workspace is still there** means that
the VM controller gave no signed answer about the disk. SRW makes no VM until it does.
Look at the log of the VM controller, at its right to read claims, and that it has the
same version and the same lifecycle secret as the orchestrator.

## A VM does not start: its disk can't be used

**Symptom.** A Job or a session shows **The disk of this VM can't be used. It may
still hold files, so it was not replaced. An operator has to look at it before the
VM can start.**

**Cause.** Mostly the volume under the disk is gone: the disk's claim is there and
reads `Lost`. Otherwise making the disk failed, and it cannot be ruled out that
files are on it. SRW neither starts a VM on such a disk nor deletes it.

**Fix.** Look at the disk, its claim and its volume. Disk and claim are both named
`agent-vm-<id of the Job or session>-rootdisk`. The disk of a kept workspace is
named `srw-ws-` with the workspace's UID without its dashes:

```bash
kubectl -n srw get datavolume,pvc agent-vm-<id>-rootdisk
kubectl -n srw get pvc agent-vm-<id>-rootdisk -o jsonpath='{.spec.volumeName}'
kubectl get pv <volume>
```

1. The claim reads `Lost`: bring the volume back under the name that the second
   command prints, on the same storage. Leave its `claimRef` out, or give it the
   UID of this claim. The claim then reads `Bound` again. Do not replace the claim:
   SRW takes only the one it knows.
2. Then press **Resume** for a Job. For a session press **End** and then **Resume**,
   or send a message if it was asleep. The VM starts on the same disk. If the chart's
   `vm.resourceAdmission` is on, first wait for its `inventory.publishIntervalSeconds`.
   Before that, the start can stop once more with the same message.

If the volume is lost for good, the files on it are gone. **Cancel** the Job, or
**End** the session, delete it, and go on in a new one. None of this needs the volume.

If the claim reads `Bound` and the disk `Failed`, starting again does not help. Copy
the files out in a pod of your own that mounts the claim, and go on in a new Job or
session.

Put a claim or a disk back only while no VM of this Job or session is being made, for
example after **End**. Otherwise the VM can start on it before its files are complete.
Take `metadata.ownerReferences` out of a claim from a backup before you apply it. They
name the DataVolume of that time. Kubernetes deletes a claim whose owner is gone, and its
files with it unless the volume has the reclaim policy `Retain`.

## An ended Job keeps the disk of its VM

**Symptom.** A Job on a VM has ended, its VM is gone, and the claim
`agent-vm-<id of the Job>-rootdisk` is still there. The Job's page does not show
that. The orchestrator's log names the Job in a warning, once:

- `its files were saved more than an hour ago, and the snapshot store has not made
  the copy of them that has to stay`, or
- `Rootdisk of ended job … is kept: it is not proven that its files were saved`, or
- `force-deleted dirty instance kind=vm … bound=<id of the Job>`.

**Cause.** With a snapshot store, the disk goes only when the store has the files of the
VM, and a copy of them that no later end of the Job replaces. With the first warning
only that copy is missing. It is tried again, and the disk goes by itself once it is
made. The log says why it failed (`The archive jobs/<id>/history/volume-… could not be
kept`), for example because the store is full or refuses to write there. With the other
two the VM went before its files were saved or copied. Nothing tries that again, and the
disk stays.

**Fix.** For the first warning, repair the store. Otherwise delete the Job, which
deletes the disk without saving it again. The same Delete takes the Job's
conversation, its saved files in the snapshot store, and its Git repository, or its
branch in a shared one, so copy out first what is still needed. If Delete answers
`409` with `job_disk_delete_needs_update`, this version of SRW can't delete that disk,
and nothing was deleted.

## The VM of an ended Job stays

**Symptom.** A Job on a VM ended more than 15 minutes ago, and its VM
`agent-vm-<id of the Job>` still runs. The orchestrator's log names it in a warning,
once: `VM of ended job … stays`, `VM or disk of ended job … stays`, or
`VM of job … does not answer. It is not deleted from outside`. When the snapshot store
stopped answering after it had the files, the warning comes only after an hour.

**Cause.** `vmController.persistentRootdisk` is off, so the disk is deleted with the VM,
and it is not certain that the snapshot store has the files. A VM that does not answer
is stopped from outside, about 6 minutes after its clean-up began, but only when nothing
is lost with it: the store has its files, nobody worked in it, or no snapshot store is
configured. Without a snapshot store, a VM whose clean-up version 0.6 left open stays:
delete the Job.

**Fix.** Check that the snapshot store answers from the orchestrator and that its key may
write. A VM that answers is then saved and deleted by itself. If nobody needs the files,
delete the Job, which stops the VM without saving it.

## A Job or session can't be deleted: its VM was made late

**Symptom.** Resume or Delete of a Job, or End or Delete of a session, answers:
**The VM was made late, on a disk that may hold other files. The disk would be
deleted with the VM, so nothing was deleted. An operator has to copy the files out
and delete the VM. Then try again.** Waiting does not help.

**Cause.** The VM appeared after its creation had already counted as failed, on a
disk that this creation did not make. Mostly somebody put a claim back under the
name of the disk at that moment. The log of the VM controller then names the claim:
`was not made for its DataVolume`. The disk belongs to the VM and is deleted with it.

Delete of a session answers the same when its VM is on such a claim and has never been
reached, and `vmController.persistentRootdisk` is off. The deletion of an account waits
for that too: once a day the log of the orchestrator names the VM and the claim (`its VM
… is on the volume claim`), and the account goes on after the VM was deleted.

**Fix.** Stop the VM, copy the files out in a pod of your own that mounts the claim,
and check the copy. Then delete the VM. This deletes the disk too:

```bash
virtctl -n srw stop agent-vm-<id>
kubectl -n srw delete vm agent-vm-<id>
```

After that the Delete of the Job, or the End or Delete of the session, finishes. A
Job that is resumed gets a new, empty disk.

## A Job or session can't be deleted: SRW does not know its disk

**Symptom.** Delete of a Job or a session answers `409` with `vm_disk_unknown`: **The
job was not deleted: the volume claim agent-vm-<id>-rootdisk (UID <uid>) has the name of
its disk, but SRW does not know whose it is. An administrator has to look at it and
delete it, with its DataVolume if there is one. Then delete the job again.** The message
can also name a DataVolume or a VM. Nothing was deleted, and waiting does not help.

**Cause.** Mostly somebody put a claim back under that name, for example from a backup.
No VM of the Job or session has run on it, and its files may be the only copy.

**Fix.** To use the files, press **Resume**: the next VM starts on that disk. Once that VM
is ready, it is the Job's or session's own disk, and a later Delete deletes it too. Otherwise
copy out what is needed in a pod of your own that mounts the claim, then delete the disk:

```bash
kubectl -n srw get datavolume,pvc agent-vm-<id>-rootdisk
kubectl -n srw delete datavolume,pvc agent-vm-<id>-rootdisk --ignore-not-found
```

After that the Delete finishes. **End** of a session leaves such a disk where it is,
unless a VM is on it that takes it along (`persistentRootdisk` off).
When an account is deleted, its sessions go and such a disk stays: the log of the
orchestrator names it (`is deleted and leaves`). With
`vmController.persistentRootdisk.gc.enabled` the VM controller deletes a disk without a
session after `orphanHours` (72): copy the files out before that, or switch it off.
With `orchestrator.vmProvisioning.creationRetryEnabled` the account waits instead, and goes
on after you have deleted the disk as above.

**503 `vm_check_failed`** is another answer of the same Delete: the VM controller did not
say what is left of the VM, or the VM changed at that moment. Nothing was deleted. Try
again once the controller runs. If it stays so, the log of the orchestrator says why once
a day (`is not deleted`). If the disk `is being deleted and is still there`, an
administrator has to look at what holds the claim that the log names: a pod that still
uses it, or a finalizer. With `VM_MODE=off` nobody can ask the controller: switch VMs on,
and delete the session then.

## An approved Job does not start its next phase

**Symptom.** A Job at the autonomy level `partial`, `guided` or `dependent` was
approved after a phase while an older release ran. The next phase doesn't
start: the Job pauses with `redispatch_livelock: three unchanged lease
recoveries`, or it stops at the same review again.

**Cause.** Older releases did not hand the approval of a phase to an agent that
runs one job at a time, the default for jobs. An upgrade fixes this for every
approval given after it, but an earlier approval was not recorded.

**Fix.** Choose **Continue with feedback** once and write, for example, "The
plan is approved, go on with the next phase." The Job works on that and stops
for its review again; approving it then starts the next phase.

## A Job shows "Workspace start needs attention"

**Symptom.** A Job whose workspace was asleep was resumed, or its IDE was
opened. The Job's panel shows **Workspace start needs attention**, and
`GET /api/jobs/{id}` reports `"state": "wake_held"` in `workspace_lifecycle`.

**Cause.** Bringing the workspace back from its saved files failed several
times in a row (five by default; `CONTAINER_RESTORE_MAX_ATTEMPTS` on the
orchestrator), or the volume with its files is not there, so SRW stopped trying.
The Job did not fail. Its saved files are still in the snapshot store or on its
volume, unless the volume itself is gone. `reason_code` names the kind of
failure:

| `reason_code` | Means |
|---|---|
| `snapshot_store_unavailable` | The snapshot store did not answer. |
| `workspace_start_failed` | The new workspace pod did not start. |
| `restore_failed` | The saved files could not be brought into the new pod, for example because the archive in the store is damaged or was changed. |
| `volume_missing` | The volume claim that the Job's files are on is gone or is being deleted. |
| `volume_replaced` | Another volume claim has the name of the Job's own, as after a restore from a backup. The files may be in it. |

**Fix.** Remove the cause, then press **Resume**: it tries again. A Job that
still waits for a review has no plain Resume; continuing it with feedback tries
again too. An approval does not: after the approval of a phase the Job is
**Paused** and still held, until somebody presses **Resume** or opens its IDE.
For `snapshot_store_unavailable`, check that the store answers from the
orchestrator. For `workspace_start_failed`, after the attempt limit the Job's
pod is gone, so look at the namespace's events, not at the pod:
`kubectl -n srw get events --sort-by=.lastTimestamp` shows a full node, a
quota, or an image that cannot be pulled. For `volume_missing` and
`volume_replaced`, look for the claim before anybody lets the Job continue: see
[The storage of a workspace is gone or was replaced](#the-storage-of-a-workspace-is-gone-or-was-replaced).
The Job can be cancelled while it is held.

## A Job is held because its workspace does not answer

**Symptom.** A Job is paused and does not go on by itself. Its error text says
`workspace transport lost` or `worker reported exhausted workspace retries`, and then
`Nothing was removed`. After a **Resume** it is held again a few minutes later
with such a text.

**Cause.** The agent lost its connection to the workspace, and the orchestrator
could not reach it either. That is no proof that the workspace is over: a node or
a network that stalls for a moment looks the same. So SRW deletes nothing and waits
for a person. The files are still in the workspace pod or on its volume. Without a
volume (`workspace.pvcEnabled: false`, the default) the pod holds the only copy of
what the agent has not pushed.

A Job on the stateless executors (`agent.stateless.worker.enabled`) can only be held
with `orchestrator.completionCommandsEnabled` on; both are off by default. With the
executors on and the commands off, such a Job ends as `failed`, and its workspace is
cleaned up like that of every ended Job, or it stays in `processing`. Turn the
commands on before the executors take Jobs.

**Fix.** Press **Resume**. If the workspace answers again, the Job goes on in the
same pod, with its files. If the pod has stopped by then, SRW removes it and starts a
new one: files on a volume are there again, files without one are gone.

If the Job is held again and again, the pod still runs but does not answer. SRW does not
replace it, because of the files in it. The pod is named `workspace-<first 12
characters of the Job's id>`:

1. Copy what somebody needs out of the pod. The files are under
   `/home/agent-host`. On a volume they stay, and there is nothing to copy.
2. Delete the pod:

   ```bash
   kubectl -n <workspace-namespace> delete pod <pod> --wait=false
   ```

   It stays in the list until SRW has recorded that it stopped. **Do not remove its
   finalizer.** Without that record SRW cannot tell whether the old workspace still
   runs, and Resume starts no new one.
3. Press **Resume**: the Job gets a new workspace. If the answer is that the last
   workspace is still being cleaned up, or if the Job is held once more, the pod had
   not stopped yet. Press it again a minute later.

## A Job stays on "Workspace asleep" after a Resume

**Symptom.** A Job whose workspace was asleep was resumed. The Job's panel still
shows **Workspace asleep**, with **The workspace is waiting for a safe retry.**, and
`GET /api/jobs/{id}` reports the `reason_code` `last_pod_stopping` in
`workspace_lifecycle`.

**Cause.** The Job's last pod has not stopped yet. The orchestrator's log names the
pod and its node (`cannot start yet`), once when the wait begins and then once an
hour.

**Fix.** Usually none: the Job goes on by itself when the pod has stopped, and it
can be cancelled until then. On a node that is lost a pod never stops. When you are
sure that the node is off, remove the pod:

```bash
kubectl -n <workspace-namespace> delete pod <pod> --force --grace-period=0 --wait=false
kubectl -n <workspace-namespace> patch pod <pod> -p '{"metadata":{"finalizers":null}}'
```

## A finished Job shows "Files not saved"

**Symptom.** A Job has ended, its panel shows **Files not saved**, and its
workspace pod is still running. Resume answers that the files could not be
saved yet.

**Cause.** SRW could not store the last snapshot of the Job's home folder, so
it keeps the workspace instead of deleting the only copy. Of a Job on a volume it
keeps only the volume, and nothing here about the pod and **Resume** applies: see
[The volume of an ended Job stays](#the-volume-of-an-ended-job-stays).
[The chart guide](../helm/README.md#a-finished-job-whose-files-could-not-be-saved)
says how often it tries again and for how long. `reason_code` in
`workspace_lifecycle` names the kind of failure:

| `reason_code` | Means |
|---|---|
| `snapshot_store_unavailable` | The snapshot store did not answer, or refused a small test object. |
| `snapshot_failed` | Reading the files or storing them failed, for example because the home folder is larger than `s3.snapshotMaxSizeGb` or the store is full. `context.snapshot` in `GET /api/jobs/{id}` has the error: `error`, or `last_capture_error` if there is an older archive. After a restart during the save there may be no error, or an old one. SRW tries again by itself. |
| `workspace_unreachable` | The workspace pod does not answer. If it stays like that, see [below](#a-pod-that-runs-but-does-not-answer). |
| `volume_being_deleted` | Somebody deleted the volume of the Job before its files were saved. They are lost. |

**Fix.** Repair the cause. SRW saves the files at its next try, which can be a
day away; pressing **Resume** on a failed or cancelled Job makes it try at
once. Open the Job's IDE then and copy what you need before you resume the Job:
a resumed Job starts again from its Git repository, without the saved files. To
give the files up and go on at once, press **Resume** and choose **Resume
without these files** (`srw resume JOB --discard-unsaved-files`). Deleting the
Job deletes them too.
If either says that the clean-up of the workspace is not finished
(`Workspace cleanup is still pending`), the workspace runs but does not answer:
SRW deletes it once it answers again or its containers have ended, because its
processes may still use the Job's repository credentials.

## Resume says the workspace is still being cleaned up

**Symptom.** A Job failed or was cancelled, and **Resume** answers that the
workspace of its last run is still being cleaned up
(`workspace_cleanup_in_progress`).

**Cause.** SRW saves the Job's files and deletes its workspace pod before the
Job can start again with a new one. That takes a minute or a few, longer for a
large home folder. When the orchestrator restarted in between, its background
clean-up takes over about ten minutes later. A Delete that answers with
`job_workspace_still_running` waits for the same pod.

**Fix.** Press **Resume** again. If the answer stays the same for more than
half an hour, look at the pod: `kubectl -n srw get pod -l srw/job-id=JOB_ID -o wide`.
A pod that runs but does not answer is deleted only once it answers again or
its containers have ended, because its processes may still use the Job's
repository credentials; the usual cause is a node that is down. For a pod that
does not answer on a node that is fine, see
[below](#a-pod-that-runs-but-does-not-answer). Without a pod, look at the Job's
volume:
`kubectl -n srw get pvc pvc-workspace-<first 12 characters of the Job's id>`.
`Terminating` means that the cluster does not let go of it, usually because
something still uses it. Its files are saved then, unless somebody deleted the
volume by hand.

When the orchestrator restarted during a Cancel, or while it saved the files at
any other end, a Job without a volume shows
[Files not saved](#a-finished-job-shows-files-not-saved) until they are saved.

A Job can fail while its workspace starts, and its pod runs on. SRW deletes that
pod like any other, unless the Job may have worked in it: its files are not
saved then. **Resume** is accepted in that case, but the Job stays **Paused**.
Press **Cancel** and wait a minute: SRW deletes the pod then, and the next
**Resume** starts the Job with a new one.

A Job that was resumed during its clean-up by an older version of SRW stays
**Paused** and never starts. Press **Resume** once: it takes the status its
last run ended with, its clean-up starts again, and the next **Resume** works.

### A pod that runs but does not answer

SRW does not delete such a pod by itself, also when its node is fine. **Resume**
and **Delete** are refused, and **Cancel** only changes the Job's status. Look at
the pod first, and copy the files that you need, if it still lets you in:

```bash
kubectl -n srw describe pod POD
kubectl -n srw cp POD:/home/agent-host ./agent-host
kubectl -n srw delete pod POD
```

The pod shows `Terminating` until its containers have stopped, which can take
two minutes. SRW then finishes its clean-up in a few minutes, and **Resume** and
**Delete** work again. If the Job shows **Files not saved**, SRW waits for its
files until the date shown there, also without the pod: press **Resume** and
choose **Resume without these files** (`srw resume JOB --discard-unsaved-files`),
or delete the Job.

A Job on a volume keeps its files: they are saved from the volume later. Without
a volume, what was neither copied nor pushed to the Job's Git repository is lost.

## A resumed Job stays on "Starting workspace…"

**Symptom.** The Job's panel shows **Starting workspace…** with **The storage of the
last run is still being released.**, and `GET /api/jobs/{id}` reports the
`reason_code` `last_volume_busy` in `workspace_lifecycle`.

**Cause.** The volume claim of the Job's last run is being deleted and is not gone
yet, the pod that saved its files has not stopped, or the cluster does not answer.
The orchestrator's log says which (`waits for its workspace`), once when the wait
begins and then once an hour.

**Fix.** Usually none: the Job goes on by itself, and it can be cancelled until then.
A claim that stays in `Terminating` is held by a pod that still mounts it, or by a
finalizer. This names both:

```bash
kubectl -n <workspace-namespace> describe pvc <claim>
```

## The IDE says it opened from the Git repository

**Symptom.** The IDE of a Job that has ended shows **Opened from the Git
repository. Files that were never pushed are missing.**, or a resumed Job's
panel shows **Workspace rebuilt from Git on …**.

**Cause.** The workspace was not brought back from saved files, so it holds
what the Job's Git repository holds:

- The Job failed or was cancelled and was then resumed. Such a Job gets a new
  workspace from its Git repository.
- Before v0.7.0, approving a Job without a volume on the default lane while its
  workspace was running skipped the final snapshot. In v0.7.0 and older the same
  happened on both lanes when a critic's approval completed the Job. In any
  version, restarting the orchestrator during approval can interrupt the snapshot.
- The snapshot at the Job's end failed, for example because the home folder was
  larger than `s3.snapshotMaxSizeGb`. The kept workspace of a Job without a
  volume was then deleted at the end of its time (see
  [above](#a-finished-job-shows-files-not-saved)); for a Job on a volume the
  save is tried again: see
  [The volume of an ended Job stays](#the-volume-of-an-ended-job-stays).
- The Job ended longer ago than the period an admin set for ended Jobs in the
  Cockpit, or, without one, than `s3.snapshotRetentionDays` (90 by default; `0`
  keeps snapshots for ever), and its snapshot was removed. The Job's panel shows
  the date beforehand, as **Files kept until**.
- The saved copy in the snapshot store is gone or damaged. While the store only
  does not answer, the IDE does not open from Git: see
  [The IDE of an ended Job says the saved files cannot be reached](#the-ide-of-an-ended-job-says-the-saved-files-cannot-be-reached).
- The Job's volume was deleted or lost while the Job waited, and its workspace
  got a new, empty one.
- The Job ran in a VM. The VM's disk is deleted when the Job has ended and its
  files were saved. A Resume then starts a new VM from Git, and does not put the
  saved files back.

**Fix.** What was pushed is there. Files that were never pushed cannot
be brought back from Git. To look at a Job's uncommitted files, open its IDE
while the Job still waits for its review, before you approve it.

## The IDE of an ended Job says the saved files cannot be reached

**Symptom.** The IDE of a Job that has ended does not open. It shows **The saved
files cannot be reached right now. Open the IDE again in a minute to retry.**

**Cause.** The Job's files are in the snapshot store, and the store does not
answer, broke off while it sent them, or refused the read. Or the disk is full on
the node where the orchestrator runs, which downloads them first. SRW does not open
the IDE from Git then: files that were never pushed would be missing in it, although
the store still has them.

**Fix.** Open the IDE again. SRW does not try by itself. After five failed tries
(`CONTAINER_RESTORE_MAX_ATTEMPTS` on the orchestrator) the text is **The IDE could
not be prepared from the saved workspace. Open it again to retry.**, and opening it
again still tries. If it stays, look for `S3 download failed` and
`IDE session restore failed for job` in the orchestrator's log: they name the error,
and the first one also the local file. Then check that the store answers from the
orchestrator and that its key may read, or make room on the disk of the node.

## A Job says the clone of its repository was cut off

**Symptom.** After a **Resume** a Job fails with **The clone of the job's repository
was cut off before all its files were there, and then somebody committed or
switched the branch in the workspace.**

**Cause.** The workspace pod went away while the Job's repository was being cloned,
and somebody used Git in the workspace before the Job went on. For Git, a commit
there deletes every file that was missing. When the commit is on top of the Job's
branch, the Job brings the files back by itself and names them in its log. It stops
when the commit is on another branch or on none, when the branch was renamed or its
history rewritten, or when the files could not be written.

**Fix.** Open the Job's IDE and copy what you need: a resumed Job starts in a new
workspace from its Git repository, without the saved files. If the commit was pushed
to the Job's branch, revert it in the repository, or the missing files stay deleted
there. Then press **Resume**.

A Job that is still **Paused** has its workspace. If your commit is on the Job's
branch, just press **Resume**: the Job brings the missing files back and keeps your
commit, also when you pushed it. The commands below would only do harm then: after a
push, the Job's next push would be rejected.

If the commit is on another branch or on none, or if the Job's branch was renamed or
its history rewritten, put the branch back before you press **Resume**. Run this in a
terminal of the IDE, in the folder of the repository:

```bash
git branch kept-1
git symbolic-ref HEAD "$(sed -n 2p .git/srw-setup-unfinished)"
git branch kept-2
git reset --soft "$(sed -n 1p .git/srw-setup-unfinished)"
```

Your commits are on the branches `kept-1` and `kept-2` then. When the Job's branch
was renamed, the third command prints an error that does no harm.

## The volume of an ended Job stays

**Symptom.** A Job on a volume (`workspace.pvcEnabled`) has completed, failed or was
cancelled, and its volume claim `pvc-workspace-<first 12 characters of the Job's id>`
is still there. After a failed save, and once the save found the snapshot store
down, the Job's panel shows **Files not saved**.

**Cause.** SRW deletes the volume only after the Job's files are in the snapshot
store. For a minute or so that is normal, and longer while other Jobs are saved: two
at a time. After the upgrade to the first version that does this, the volumes of all
Jobs that ended earlier are saved too, which can take a day. If a save failed, the
orchestrator says why:

```bash
kubectl -n srw logs -l app.kubernetes.io/component=orchestrator --prefix --tail=-1 \
  | grep -E "ended, but its files|gone before its files|ended jobs? |JOB_FINAL_SAVE_ENABLED"
```

`Job … ended, but its files could not be saved (<reason>). Its volume … is kept and the
save is tried again.` names one Job, as a warning at most once a day. Another warning,
once a day, counts the Jobs that wait, and names the one that has waited longest of
those whose save failed. `Job … ended, and its volume … is gone before its files were
saved` means that somebody deleted the claim: nothing is left to save.

| Reason | Do |
|---|---|
| `the snapshot store does not answer`, `the snapshot store takes no files`, `the snapshot store cannot be read: …`, `no snapshot store is configured` | Check the store, its free space and its key. The saves of all Jobs pause for ten minutes and then go on. |
| `the archive could not be read back` | The same when the log also says `The saves of ended jobs pause for 10 minutes`. Without that line the store refuses only the files of this Job, as in the next row. |
| `the archive could not be copied inside the store` | The store took the files, but not the copy that stays when the Job runs again. Check its free space, and that its key may read and write `jobs/<the Job's id>/history/`. |
| `its last snapshot cannot be read: the store answered …` | The store works and refuses what it has of this one Job, under `jobs/<the Job's id>/` in the bucket. Make that readable, or delete the Job. The other Jobs are saved. |
| `its files of … GiB do not fit into a snapshot of at most … GiB` | Raise `s3.snapshotMaxSizeGb`; the save is then tried at once. |
| `its files could not be copied to the snapshot store: The snapshot did not finish in time.` | Packing the home folder took longer than 300 seconds. Every try has the same time, so set `STATELESS_TERMINAL_SNAPSHOT_TIMEOUT_S`, an environment variable of the orchestrator, to more seconds. |
| `it was not finished after … minutes` | The store is slow, or the node cannot start the pod of the save. Look at the pod named in the next row. |
| `its Pod did not become ready or was removed`, or an image that cannot be pulled | The save runs in a pod of its own, `workspace-save-<first 12 characters of the Job's id>`, on the Job's volume. Look at the events of the workspace namespace. |
| `its volume could not be read`, `the cluster answered …`, `its workspace is still in use` | With `The saves of ended jobs pause for 10 minutes` beside it, the Kubernetes API does not answer, and all saves wait for it. Without that line it is only this Job: look at its claim and at what uses it. |

`The files of ended job … are saved, but its volume … is still there` means that only
the deletion of the volume failed; the line names the reason. SRW tries it again every
minute. The files are in the store, so this claim is not the only copy.

The files of each deleted volume, and of each deleted or missing disk of a VM, stay in
the bucket under `jobs/<the Job's id>/history/volume-<UID of the claim>/env.tar.zst`. A
Job that is resumed and ends again does not replace them. SRW keeps the 3 newest of a
Job, and any older one that the Job's record still names. They go with the Job's
snapshot: when you delete the snapshot or the Job, or after the period an admin set for ended Jobs in the Cockpit
(without one, `s3.snapshotRetentionDays`).

**Fix.** Remove the cause. SRW tries again by itself, after 1, 2, 4 minutes and so on,
at most every 6 hours, and at most every 24 hours when the files are too large or the
installation's workspace image cannot be pulled. With
`orchestrator.jobFinalSave.enabled: false` these saves are off, and the volumes stay
until you turn it on again; only a Job that ends while its pod runs is still saved.
Volumes that stay count against `workspace.resourceQuota`. When it is used up, new
workspaces cannot start.

Do not delete the claim of a Job whose files are not saved: it can hold the only copy of
files that were never pushed. If nobody needs them, delete the Job; that deletes the
volume without a save.

## Still stuck

The [Helm chart guide](../helm/README.md) covers each value and the failure
modes behind it. If the documentation and the behaviour disagree, please open
an issue on [GitHub](https://github.com/superhuman-remote-worker/srw/issues)
with the chart version, the deployment shape and the smallest useful
reproduction.
