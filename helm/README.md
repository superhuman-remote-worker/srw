# Superhuman Remote Worker — Helm Chart

A self-improving AI agent system: Orchestrator (FastAPI) coordinates jobs,
Agents (LangGraph) execute them in isolated workspaces, Cockpit (Angular)
provides the web UI. Backed by PostgreSQL, pgvector, and (optionally)
Neo4j.

This chart deploys the full stack to a Kubernetes cluster. Internal databases
and supporting services can each be replaced with externally managed
equivalents (managed Postgres, an external OIDC provider, an existing git
server, etc.) — see [Production install](#production-install-bring-your-own).

- **Chart:** `oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker`
- **Source:** <https://github.com/superhuman-remote-worker/srw>
- **License:** [Apache-2.0](https://github.com/superhuman-remote-worker/srw/blob/main/LICENSE). Nothing to accept at install: `license.acceptTerms` from chart 0.5.0 and earlier is no longer read, and a values file that still sets it keeps working.

---

## What gets deployed

| Component | Purpose | Toggle |
|---|---|---|
| `orchestrator` | FastAPI control plane (REST API, job dispatch, MCP) | always on |
| `agent` | LangGraph job executor (worker + session pools) | always on |
| `cockpit` | Angular web UI | always on |
| `mcp` | MCP server for Claude Code / AI platform integration | `mcp.enabled` |
| `workspace` | Per-job isolated PVC + SSH workspace pods | always on |
| `databases.postgres` | Application database (jobs, users, projects) | internal or external |
| `databases.vector` | pgvector for embeddings, citations, memories | internal or external |
| `databases.keycloak` | Dedicated Postgres for the bundled Keycloak (only relevant when `keycloak.internal: true`) | internal or external |
| `databases.audit` | Audit trail — LLM/agent/chat traces (optional but recommended) | internal or external |
| `databases.neo4j` | Project knowledge graph, **off by default** (`databases.neo4j.enabled`). The knowledge base runs on the Postgres store without it; Neo4j adds only the typed graph edges behind `kb_contradictions`, `kb_provenance` and `kb_unanswered`, and the graph projection of note updates and deletes. `edition: community` (default) or `enterprise` (set `acceptLicense` to `"yes"` for Startup Program / commercial, or `"eval"` for non-production). | internal or external |
| `keycloak` | OIDC provider | internal or external |
| `gitea` | Git server for agent code workspaces | internal or external |
| `opencloud` / `nextcloud` | Cloud storage backend | one or external |
| `pgadmin`, `dozzle` | Admin UIs (off by default) | `*.enabled` |
| `reloader` | Watches Secret/ConfigMap changes, triggers rolling restarts | `reloader.enabled` |
| `vmController` | KubeVirt VM lifecycle controller (HTTP or NATS transport) | `vmController.enabled` |

---

## Prerequisites

For a fresh K3s server, complete [host preparation](../docs/k3s-host-preparation.md)
first, especially on shared Fedora hosts or when volumes must use a separate disk.

- **Kubernetes** 1.28+ with [capacity for the selected profile and workload](../docs/getting-started.md#requirements)
- **Ingress controller** — `nginx`, `traefik`, or another. The chart defaults to `traefik` (override via `ingress.className`). The opt-in single-origin profile supplies its own namespaced gateway instead.
- **cert-manager** with a `ClusterIssuer` for multi-host TLS (set `ingress.tls.issuerName`). It is not required by the self-signed single-origin profile.
- **DNS** — wildcard or per-subdomain records pointing at your ingress LB for `*.<global.domain>` (`api`, `auth`, `git`, `cloud`, `mcp`). An IP-based single-origin profile needs no DNS.
- **Helm** 3.12+
- **Workspace SSH Secret** `srw-vm-ssh-key` with matching `ssh-privatekey` and
  `ssh-publickey`, including for container-only installations. The generator's
  `install.sh` creates or validates this before Helm. Supply it for manual
  installs unless using the [small profile](#small-profile-for-local-trials)
  or enabling `secrets.generateMissing`.
- **A `dockerconfigjson` pull secret** if you're pulling private GHCR images. Public images need no credentials.

For knowledge base uploads, set `orchestrator.knowledgeFileMaxMb` to 1–100 MB
(default 25, with 1 MB = 1,048,576 bytes). Allow request bodies at least that
large at every reverse proxy in front of SRW. The nginx default is 1 MB.
Each version of a file stays in the Git repository at full size.

Optional but recommended:
- **External Secrets Operator** + a backing store (Vault, AWS Secrets Manager, etc.) — see `externalSecrets.*`
- **An OIDC IdP** if you don't want the bundled Keycloak (Azure AD, Google Workspace, Okta, etc.)
- **Managed databases** for production (any standard Postgres 15+ for app + pgvector + audit; Neo4j 5+ only if you enable the optional knowledge graph)
- **CloudNativePG 1.30+ on Kubernetes 1.29+**, only if a bundled database uses
  `databases.<name>.engine: cnpg|migrating`; add the **Barman Cloud plugin**
  only for object-store backups — see
  [Bundled databases on CloudNativePG](#bundled-databases-on-cloudnativepg).
  Neither is needed for the default StatefulSet engine.

---

## Bundled databases on CloudNativePG

Each bundled database carries its own `databases.<name>.engine`:

| value | renders | host helper points at |
|---|---|---|
| `statefulset` | the bundled single-replica StatefulSet | that Service |
| `migrating` | **both** — the Cluster imports from the legacy Service | the legacy Service |
| `cnpg` | the CloudNativePG `Cluster` only | `<name>-rw` |

`statefulset` is the default for every database. Together with
`databases.profile: single`, it is the supported non-HA posture and requires no
CNPG installation. The profile controls replica counts only; setting
`profile: ha` does **not** silently replace database engines.

### Default non-HA installation

No database override is required. These are the effective defaults:

```yaml
databases:
  profile: single
  postgres:
    engine: statefulset
  vector:
    engine: statefulset
  audit:
    engine: statefulset
  gitea:
    engine: statefulset
  keycloak:
    engine: statefulset
```

This keeps each enabled internal PostgreSQL database on one chart-owned
StatefulSet. It is appropriate for evaluation, local development, and
non-HA/self-hosted installations that accept single-node database availability.

### Bundled Postgres roles

On the `statefulset` engine, SRW's three database servers (`postgres`,
`vector`, `audit`) each have two roles:

| role | what it is | password |
|---|---|---|
| `postgres` | the bootstrap superuser, for maintenance only | `<release>-db-superuser` Secret, keys `POSTGRES_SUPERUSER_PASSWORD`, `VECTOR_POSTGRES_SUPERUSER_PASSWORD`, `AUDIT_POSTGRES_SUPERUSER_PASSWORD` |
| `srw` (`*_POSTGRES_USER`) | SRW's own role: `NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS`, owner of its database and of every schema object in it | the application Secret, `*_POSTGRES_PASSWORD` |

This is how CloudNativePG already runs these databases. The orchestrator,
agents, executors, migrations and pgAdmin connect as `srw` only. The
superuser Secret is read by the three database pods and, when it provisions
the Dynamic Canvas login on the app database, by one init container of the
Canvas gateway's role Job (`CREATE ROLE` needs a superuser). Agent pods take
the application Secret whole through `envFrom`, which is why the superuser
passwords are not in it.

The superuser creates the extensions the migrations need, before they run:
`uuid-ossp` and `btree_gist` in `srw`; `uuid-ossp`, `vector` and `pg_trgm` in
`srw_vector`; none in `srw_audit`. Extensions are owned by `postgres`. `vector`
is not a trusted extension, so `srw` could not create it itself. A future
migration that needs another untrusted extension must add it to
`srw.postgresRolesDatabases` in `templates/databases/_postgres-roles.tpl`
(a chart test fails until it does). On the `cnpg` engine a new Cluster creates
the same extensions from the same list, as the superuser right after initdb
(`bootstrap.initdb.postInitApplicationSQL`); a `migrating` Cluster gets them
with the imported data. Before 0.3.1 a fresh `cnpg` vector database had no
`vector` extension and the orchestrator crash-looped on its first migration.

**How the passwords are set.** The chart generates each superuser password
once and keeps it, like its other generated credentials. A value in
`secrets.values` (for example `secrets.values.POSTGRES_SUPERUSER_PASSWORD`)
wins, in every Secret mode; the chart routes it to the superuser Secret, never
to the application Secret. Do not put these keys in an ESO bundle or a
pre-existing application Secret: agents would receive them.

Every start of a database pod runs the `postgres-roles` init container, which
sets both `postgres`'s and `srw`'s passwords from their Secrets. To rotate
either one, change the Secret and restart that database pod, then restart the
pods that connect as `srw`.

**Maintenance as the superuser.** Inside the database pod the Unix socket
needs no password:

```bash
kubectl -n srw exec -it srw-postgres-0 -c postgres -- psql -U postgres -d srw
kubectl -n srw exec -it srw-pgvector-0 -c pgvector -- psql -U postgres -d srw_vector
kubectl -n srw exec -it srw-auditdb-0 -c auditdb -- psql -U postgres -d srw_audit
```

Over the network (a port-forward, a backup tool), use the password:

```bash
kubectl -n srw get secret srw-db-superuser \
  -o jsonpath='{.data.POSTGRES_SUPERUSER_PASSWORD}' | base64 -d
```

An object you create as `postgres` in an SRW database belongs to `postgres`,
and a later migration that alters it fails. Create objects for SRW as `srw`
(`SET ROLE srw;` after connecting as `postgres`), or hand them over with
`ALTER ... OWNER TO srw`.

Gitea's, Keycloak's and Nextcloud's bundled databases are unchanged: their
application role is still the image's superuser.

### HA installation: install CNPG first

The SRW chart owns its namespaced `Cluster`, `DatabaseRole`, credential, backup,
and policy resources. It deliberately does **not** install, upgrade, or remove
the cluster-scoped CNPG operator and CRDs. One operator normally serves many
application namespaces and needs an independent lifecycle.

First check whether the cluster already has CNPG. Never install a second
cluster-wide operator:

```bash
kubectl get deployment --all-namespaces \
  -l app.kubernetes.io/name=cloudnative-pg
kubectl get crd clusters.postgresql.cnpg.io databaseroles.postgresql.cnpg.io
```

If an operator exists, record its namespace and verify its controller image is
CNPG 1.30 or newer. Automatic Dynamic Canvas role provisioning uses the 1.30
`DatabaseRole` API.

If none exists, install the pinned official operator as its own Helm release:

```bash
helm repo add cloudnative-pg https://cloudnative-pg.github.io/charts --force-update
helm upgrade --install cnpg cloudnative-pg/cloudnative-pg \
  --version 0.29.0 \
  --namespace cnpg-system \
  --create-namespace \
  --wait \
  --timeout 10m
```

Do not proceed merely because Helm returned successfully. Verify the
controller, its admission-webhook endpoint, and both CRDs used by this chart:

```bash
kubectl -n cnpg-system rollout status deployment/cnpg-cloudnative-pg \
  --timeout=5m
test -n "$(kubectl -n cnpg-system get endpointslice \
  -l kubernetes.io/service-name=cnpg-webhook-service \
  -o jsonpath='{.items[0].endpoints[0].addresses[0]}')"
kubectl wait --for=condition=Established \
  crd/clusters.postgresql.cnpg.io \
  crd/databaseroles.postgresql.cnpg.io \
  --timeout=2m
kubectl -n cnpg-system get deployment/cnpg-cloudnative-pg \
  -o jsonpath='{.spec.template.spec.containers[0].image}{"\n"}'
```

Then select CNPG explicitly in the SRW values. The operator namespace must
match the namespace verified above because database NetworkPolicies permit its
health and failover traffic by that exact label:

```yaml
databases:
  profile: ha
  operator:
    namespace: cnpg-system
  postgres:
    engine: cnpg
  vector:
    engine: cnpg
  audit:
    engine: cnpg
  gitea:
    engine: cnpg
  keycloak:
    engine: cnpg
```

Install SRW normally, then wait for every enabled internal cluster:

```bash
helm upgrade --install srw \
  oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker \
  --version <chart-version> \
  --namespace srw \
  --create-namespace \
  --values my-values.yaml \
  --wait \
  --timeout 20m

kubectl -n srw get clusters.postgresql.cnpg.io
kubectl -n srw wait --for=condition=Ready \
  clusters.postgresql.cnpg.io --all --timeout=15m
```

For an existing StatefulSet installation, do not jump directly to `cnpg`.
Migrate one database at a time through `engine: migrating`, verify the imported
target, and only then cut over. CNPG/CRD upgrades likewise happen in the
separate operator release before an SRW chart version that needs the newer API.

The removed `databases.operator.install` key remains only as a schema tombstone:
an old stored value of `false` is accepted during upgrade, while `true` fails
before Helm changes anything. If a prior release actually installed the
operator subchart, do not bypass that failure with `--reset-values`; hand the
operator to a separate infrastructure release first or the upgrade could remove
the controller while retained database clusters are still running.

### The Barman Cloud plugin — the chart cannot install this

Backups (`databases.backup.method: objectstore`) additionally require the
[Barman Cloud plugin](https://github.com/cloudnative-pg/plugin-barman-cloud).
`barmanObjectStore` on the `Cluster` resource was deprecated in CloudNativePG
1.26 and is slated for removal in 1.31, so the plugin is the supported path.

**This chart cannot install it, and will not try.** The plugin ships as a raw
manifest with no Helm chart, and every namespaced object in it hardcodes the
operator's namespace (`cnpg-system`) — a release deployed into its own
namespace does not own that one. Install it yourself:

```bash
kubectl apply -f https://github.com/cloudnative-pg/plugin-barman-cloud/releases/download/v0.14.0/manifest.yaml
kubectl -n cnpg-system rollout status deployment barman-cloud
kubectl -n cnpg-system logs deploy/cnpg-cloudnative-pg | grep "Registered plugin"
```

That last line is the one that matters. A running plugin pod does not mean the
operator found it — discovery goes through the plugin's Service and its
cert-manager-issued mTLS secrets, and a plugin the operator has not registered
is invisible to every `Cluster`.

It in turn requires **cert-manager** (for that mTLS) and **CloudNativePG
>= 1.26**. If your operator is not in `cnpg-system`, re-namespace the manifest
before applying it.

`ObjectStore` itself is namespaced, so the chart does render that one alongside
your clusters — only the plugin Deployment is confined to the operator's
namespace.

### Backups are off by default, deliberately

`databases.backup.method` defaults to `none`. Pointing it at the chart's own
bundled Garage would be **worse than having no backups**, because it would look
like having them: Garage here is a single node on a single PVC in the same
cluster as the databases it would be backing up, so one node loss takes both.
`NOTES.txt` warns on install in both cases — no backups at all, and backups
aimed at this release's own object store.

### WAL settings for write-heavy databases (opt-in)

The chart sets no WAL or checkpoint settings. CloudNativePG keeps PostgreSQL's
defaults: `max_wal_size` is 1GB and `checkpoint_timeout` is 5min.

At these defaults, a database that writes in bursts forces a checkpoint about
every 528 MB of WAL. After each checkpoint, the first change to each page
writes the whole page again.

On the `cnpg` engine, `databases.<name>.parameters` can change three settings:

- raise `max_wal_size`;
- cap the WAL kept for a lagging replica with `max_slot_wal_keep_size`. Set it
  well below the free space of the volume;
- turn on `wal_compression` (`lz4`).

All three apply on reload, without a restart. `databases.backup.wal.maxParallel`
lets the archive keep up. The `statefulset` engine ignores `parameters`.

For example:

```yaml
databases:
  <name>:
    parameters:
      max_wal_size: "4GB"
      # Sized for a volume of about 96Gi; keep it well below your volume's free space.
      max_slot_wal_keep_size: "16GB"
      wal_compression: "lz4"
```

These are examples to measure against, not recommendations for every install.

**After a large cleanup, expect a second wave of WAL.** SRW removes old job
checkpoints at a limited pace, but the vacuum that PostgreSQL runs afterwards
has its own pace. In one measured case the cleanup deleted 7 GB at about 4 MB/s
of WAL, and the vacuum then wrote about 6.6 GB at 12 MB/s. This happens once,
on the first upgrade to a release that cleans up an old backlog. If your WAL
archive is slow or the volume is small, watch the archive for an hour after the
cleanup has finished.

---

## Small profile for local trials

Use [profiles/small.yaml](profiles/small.yaml) on a fresh, trusted, single-node
K3s installation with the default `local-path` StorageClass, working NetworkPolicy
and support for privileged FUSE workspaces. Use disposable data. Keep the node
private and map `127.0.0.1:8443` on your host to node port `30443`. A NodePort can
also be reachable on the node's other interfaces. The chart supplies a
self-signed HTTPS gateway.

For a complete node in one Docker container, see the [trial guide](../docs/trial.md).
For a cluster you manage, choose a release containing the small profile and
install its package into a new namespace. Use the profile from that same release.

```bash
version=X.Y.Z
helm pull oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker \
  --version "$version"
chart="superhuman-remote-worker-$version.tgz"
tar -xOf "$chart" superhuman-remote-worker/profiles/small.yaml > small.yaml
helm install srw "$chart" --namespace srw --create-namespace \
  -f small.yaml --wait --timeout 30m
```

Once Helm reports success, retrieve the initial password in a private terminal.

```bash
kubectl -n srw get secret srw -o jsonpath='{.data.KC_REALM_ADMIN_PASSWORD}' | base64 --decode
printf '\n'
```

Open <https://localhost:8443> and sign in as `srwadmin`. Keycloak imports this
password once. A later password change in Keycloak leaves the original bootstrap
value in the Secret. Under **Settings → Administration**, connect an account
in **Subscriptions** or configure a provider such as OpenRouter in **Models**.
Choose a tool-capable model for both chat and auxiliary. See [Models](../docs/models.md).

The profile keeps the bundled databases, Keycloak, Gitea, Garage, SearXNG, MCP
and subscription proxy. It uses no cloud folder provider, starts one stateless
executor and allows up to three on-demand agents with no reserved slots.
It skips image prewarming and starts with no warm agent. With a zero minimum,
idle agents can remain after a job finishes. Jobs default to `container-minimal`.
Sessions use virtual workspaces by default and can start a container for
shell tools. The profile reduces requests and PVC sizes while retaining
the usual resource limits. In the [Docker trial](../docs/trial.md#host-sizing)
this profile ran one light job alongside a chat on 2 vCPU and 4 GiB RAM.
Two simultaneous jobs with that chat ran on 2 vCPU and 6 GiB RAM.
Check the node's allocatable capacity and other workloads before installing
on a shared cluster.

Keep the same profile, release name, namespace and Secrets across upgrades.
Back up the data and Secrets together. A fresh offline `helm template` render
cannot look up the stored credentials and generates new ones.

## Quick start (evaluation, single command)

For a self-contained evaluation install with everything in-cluster (Postgres,
Keycloak, Gitea, OpenCloud all bundled):

```bash
helm install srw oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker \
  --version <chart-version> \
  --namespace srw --create-namespace \
  --set global.domain=srw.example.com \
  --set ingress.tls.issuerName=letsencrypt-prod \
  --set secrets.create=true
```

`secrets.create=true` makes the chart auto-generate `APP_ENCRYPTION_KEY`,
`MCP_INTERNAL_KEY`, and `IDE_CREDENTIAL_KEY`, and create internal credentials.
**This mode is for evaluation only** — see
[Secrets](#secrets) for production options.

Neo4j is not bundled unless you ask for it. To add the optional knowledge
graph, set `databases.neo4j.enabled=true` and supply its credentials, which the
chart does not generate: `secrets.values.NEO4J_USERNAME=neo4j` and
`secrets.values.NEO4J_PASSWORD` (no `/` in it; see [Secret schema](#secret-schema)).

The first login is the initial administrator, `keycloak.bootstrapAdmin.username`
(`test` when empty), with the password you supply as `KC_REALM_ADMIN_PASSWORD`;
see [Secret schema](#secret-schema). No test accounts are created.

After install, follow the printed `NOTES.txt` to back up the encryption key.

Jobs and Sessions need chat and auxiliary models. One tool-capable model can
fill both roles. Add embedding and rerank models for features that require
them. Connect a subscription, seed a provider with `llm.seed` or add one under
**Settings → Administration → Models** after login. See [Models](../docs/models.md).

---

## Single-origin self-signed HTTPS

Keycloak uses a recreate rollout in this profile to prevent mixed old/new login
addresses from being cached during an address change. Identity configuration
upgrades briefly interrupt login. The default multi-host strategy is unchanged.


For an evaluation server that has a reachable IPv4 address but no domain or
certificate issuer, start from
`deployment/values-single-origin-server.yaml.example`. The browser-visible
contract is one origin such as `https://192.0.2.10:30443`:

```yaml
exposure:
  mode: single-origin
  singleOrigin:
    address: "192.0.2.10"
    publicPort: 30443
    service:
      nodePort: 30443
    tls:
      mode: self-signed
      validityDays: 365
```

`publicPort` is the address users open; `service.nodePort` is the Kubernetes
NodePort. Setting one does not create NAT or a load-balancer rule for the
other. The server example exposes NodePort 30443 directly. Local k3d instead
advertises `https://localhost:8443` and maps host port 8443 to NodePort 30443.
For operator-managed NAT or a load balancer, configure the external mapping
and keep `publicPort` equal to the port users actually see.

This preset requires bundled Keycloak, Gitea, and Nextcloud. It disables
OpenCloud, Neo4j Bolt TLS, the external SSH gateway, Collabora, and the Canvas
viewer. It creates no cert-manager resources or Traefik CRDs. An upgrade keeps the
certificate while `address` and `tls.validityDays` stay the same and more than
30 days of its validity remain. A changed address or validity, the last 30
days, or the first upgrade from a chart that did not record these on the
Secret generate a new one; users then accept the replacement warning at the
same origin, and clients that pinned the old certificate need the new one.

The preset also stages Nextcloud's internal signed installation-attestation
lane. This lets ordinary cloud effects bind the exact persistent Nextcloud
installation; it does not enable protected cloud mode. When `secrets.create`
is true, the chart creates and retains the lane's dedicated immutable Secret.
The standalone server example uses operator-owned secrets, so create its HMAC
root once before installing and preserve it with the Nextcloud data:

```bash
kubectl create namespace srw --dry-run=client -o yaml | kubectl apply -f -
kubectl -n srw create secret generic srw-protected-effect \
  --from-literal=NEXTCLOUD_PROTECTED_EFFECT_HMAC_KEY="$(openssl rand -hex 32)"
kubectl -n srw patch secret srw-protected-effect \
  --type=merge --patch '{"immutable":true}'
```

Do not rotate or recreate this Secret during an upgrade, and do not copy its
key into the application Secret consumed by agent Pods.

The normal `srw-secrets` application Secret must separately contain an
independently generated `IDE_CREDENTIAL_KEY` of at least 32 random bytes. The
browser IDE fails closed and withholds its URL when this key is absent.

The supported promise covers browser Cockpit/login/API/session WebSockets,
top-level browser IDE, Gitea, and Nextcloud. Chrome service workers are disabled
for this preset because click-through certificates do not make their script
fetch trusted. Standalone Git, WebDAV/desktop sync, MCP, SSH/JetBrains clients,
managed browsers that prohibit certificate exceptions, embedded IDE webviews,
and generated application previews need separate trust or exposure design.

Keep the normal application Secret, storage, image pins, database sizing, and
workspace prerequisites. The self-signed gateway only replaces public DNS and
certificate bootstrap.

### Returning a retained Nextcloud installation to multi-host

Nextcloud persists some reverse-proxy settings on its data volume. Switching
Helm values back to `multi-host` does not clear the old IP address and `/cloud`
prefix automatically. After applying the multi-host values and completing the
Nextcloud rollout, update its trusted domains and remove the old overrides
before opening the new cloud hostname. Keep the existing data volume and HMAC
Secret. Back up the Nextcloud configuration before changing it.

For the bundled Apache image, run `occ` as its configuration owner, `www-data`:

```bash
SRW_NAMESPACE=srw
SRW_NEXTCLOUD_DEPLOYMENT=srw-nextcloud # adjust to the rendered Deployment name
nextcloud_occ() {
  kubectl -n "$SRW_NAMESPACE" exec "deployment/$SRW_NEXTCLOUD_DEPLOYMENT" \
    -c nextcloud -- runuser -u www-data -- php /var/www/html/occ "$@"
}

# Replace these with the internal Service name and actual new cloud hostname.
# Include any additional trusted domains your installation needs.
nextcloud_occ config:system:set trusted_domains --type=json \
  --value='["srw-nextcloud","cloud.example.org"]'
for key in overwritehost overwritewebroot overwrite.cli.url; do
  nextcloud_occ config:system:delete "$key"
done

nextcloud_occ config:system:get trusted_domains
nextcloud_occ config:system:get trusted_proxies
nextcloud_occ config:system:get overwriteprotocol
```

The last checks should show the new domains, the configured multi-host proxy
ranges, and `https`. Confirm that the three deleted overrides are absent, then
check login and file access at the new cloud URL. The chart reconciles the OIDC
provider in both modes. Automatic reverse migration of these persisted settings
is outside this preset's scope; see the
[Nextcloud Docker reverse-proxy configuration guidance](https://github.com/nextcloud/docker#using-the-image-behind-a-reverse-proxy-and-specifying-the-server-host-and-protocol).

---

## Production install (bring your own)

For pilot and customer deployments, you bring your own external services and
manage your own secrets. Start by extracting the example values:

```bash
helm pull oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker \
  --version <chart-version> --untar
cp superhuman-remote-worker/values.example.yaml my-values.yaml
$EDITOR my-values.yaml
```

Edit at minimum:
- `global.domain` → your base hostname
- `secrets.existingSecret` → name of a Secret you create yourself (see below)
- `databases.{postgres,vector}.externalHost` / `externalDb` → your managed
  Postgres and pgvector (user and password come from the Secret);
  `databases.keycloak.externalUrl` only with the bundled Keycloak
- `llm.seed` → the Secret holding your model provider key, for example
  OpenRouter, or your own model server under `systemEndpoints` (or set
  `llm.seed.enabled: false` and add models in Settings → Administration →
  Models)
- `keycloak.externalIssuerUrl` → your IdP issuer URL
- `gitea.internal: false` + `*.externalUrl` → your git server URLs
- `cloud.externalBackend` + `cloud.externalUrl` → your cloud storage endpoint
  (an external Nextcloud needs no SRW app; see
  [Cloud folders](../docs/cloud-folders.md#for-operators) for what SRW reads
  from it)
- `ingress.className` and `ingress.tls.issuerName` → your cluster's ingress + cert-manager issuer

A published chart version pins every component image to its release commit's
`sha-<commit>` tag, so you do not set image tags yourself (see
[Pinning a version](../docs/versioning.md#pinning-a-version)). A chart
installed from a git checkout is not a release: its image defaults are the
moving `latest` tags. Pin `image.*.tag` yourself (with VM workspaces, also
`vmController.image.tag` and `vmController.defaultVmImage`), or install the
published chart.

### Per-component hostname overrides

By default every subservice ingress is `<subdomain>.<global.domain>` (`api`,
`auth`, `git`, `cloud`, `mcp`, `neo4j`, …). When one of those flat names is
already in use in the parent zone — e.g. you already run a Gitea at
`git.example.com` and want SRW's bundled Gitea on a separate host — override
just that hostname:

```yaml
global:
  domain: srw.example.com
  hostnames:
    git: git-srw.example.com   # takes precedence over the default git.srw.example.com
```

The override propagates to the Ingress host + TLS SAN, the `GITEA_URL`
ConfigMap entry, the cockpit deep-link, and the Keycloak gitea-client
redirect URI. TLS Secret names stay tied to the release name, so two
SRW installs in the same cluster never collide on cert storage. See
`global.hostnames` in `values.yaml` for the full key list (cockpit, api,
auth, git, cloud, mcp, neo4j, neo4jBolt, pgadmin, dozzle, headscale,
minio).

Pre-create the secret with all required keys (see [Secret schema](#secret-schema)):

```bash
kubectl create namespace srw
kubectl -n srw create secret generic srw-secrets \
  --from-env-file=./srw.env
```

Install:

```bash
helm install srw oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker \
  --version <chart-version> \
  --namespace srw \
  -f my-values.yaml
```

---

## Secrets

The chart supports three mutually exclusive modes. Pick one.

### Mode 1 — External Secrets Operator (recommended for production)

Reads secrets from Vault (or another ESO-supported backend) and projects them
into a K8s Secret. Survives chart upgrades, rotation, and cluster rebuilds.

```yaml
externalSecrets:
  enabled: true
  refreshInterval: "1h"
  secretStoreRef: "vault-backend"
  secretStoreKind: "ClusterSecretStore"
  vaultPath: "secret/data/srw/srw-secrets"
  vmSshKeyVaultPath: "secret/data/srw/vm-ssh-key"  # optional, only if using VM workspace backend
```

The Vault payload at `vaultPath` must contain every key listed in
[Secret schema](#secret-schema) (lowercased — ESO uppercases them on
projection). Missing `app_encryption_key` will block orchestrator startup.

### Mode 2 — Pre-existing K8s Secret (typical for customer-managed installs)

You create the Secret out of band (Sealed Secrets, kubectl, your CD pipeline,
SOPS, whatever). The chart just references it.

```yaml
secrets:
  existingSecret: srw-secrets
```

### Mode 3 — Chart-created Secret (evaluation / dev only)

The chart generates `APP_ENCRYPTION_KEY`, `MCP_INTERNAL_KEY`, and
`IDE_CREDENTIAL_KEY` independently when absent, preserves them across upgrades
via `lookup`, and inlines any keys you provide in `secrets.values`.
**Do not use in production** — values end up
in `helm get values` output.

```yaml
secrets:
  create: true
  values:
    POSTGRES_PASSWORD: "..."
```

The [small profile](#small-profile-for-local-trials) also sets
`secrets.generateMissing: true`. This requires `secrets.create: true` without
an existing application Secret or External Secrets Operator. It fills in
missing database, Keycloak, Gitea, MCP and subscription proxy credentials.
An explicit nonempty `secrets.values` entry wins, followed by the stored value
and finally a generated value. The database superuser passwords stay in their
own Secret. The session signing key is also separate and supports either
`sessionRouter.jwtSecret` or `sessionRouter.jwtSecretName` as an override.

If `secrets.existingVmSshKeySecret` is empty, a one-time Job in the orchestrator
image generates both halves of an Ed25519 workspace key together. Its service
account can read and patch only the named SSH Secret. The Job makes that Secret
immutable, and the next upgrade removes the Job's permissions. Protect access
to both Kubernetes Secrets and Helm's stored release manifests.

Keep provider keys out of `secrets.values`. Prefer a dedicated Secret referenced
by the seed or enter the key after login. See [Models](../docs/models.md) for
the complete OpenRouter seed.

### Secret schema

These keys are referenced by chart templates. Not all are required for every
deployment — what you need depends on which optional components you enable.

**Always required:**
- `APP_ENCRYPTION_KEY` — base64-encoded 32-byte key. Encrypts user/system API
  keys and LLM endpoint credentials at rest. **If lost, all stored credentials
  become unrecoverable.** Back up immediately after install.
- `IDE_CREDENTIAL_KEY` — at least 32 random bytes. Derives a credential bound
  to each workspace runtime for the browser IDE. If absent, the orchestrator
  deliberately withholds every browser-IDE URL rather than starting an
  unauthenticated code-server. Chart-created mode generates and preserves it.

**Database credentials** — discrete user + password keys only. The chart
composes the DSN at runtime from these + ConfigMap-provided host/port/db,
so `/`, `@`, `=`, and `+` in passwords are URL-quoted automatically. Don't
ship a bundled `DATABASE_URL` / `VECTOR_DB_URL` Vault
key — both layouts coexist (the app falls back to the URL if user+password
aren't set), but the URL form is legacy and a footgun under `urlsplit`.
- `POSTGRES_USER`, `POSTGRES_PASSWORD`
- `VECTOR_POSTGRES_USER`, `VECTOR_POSTGRES_PASSWORD` — pgvector has its
  own password (separate from the main Postgres) so a credential leak on one
  instance doesn't compromise the other. Citations, embeddings,
  and memories all live in this instance (`srw_vector`); the citation engine
  is a native SRW subsystem on the vector pool, **not** a separate role or
  database. The former `srw_citations` / `citation_engine` database is retired.
- `NEO4J_USERNAME`, `NEO4J_PASSWORD` — only when `databases.neo4j.enabled`.
  The bundled server, the agents and the orchestrator all read them. Both
  live in Vault (mirroring the `POSTGRES_USER` / `VECTOR_POSTGRES_USER`
  pattern, so all DB credentials sit in one place). Community edition
  expects `NEO4J_USERNAME=neo4j`; enterprise can use a different value.
  The Neo4j server image's `NEO4J_AUTH` is composed at pod-start from
  these two; don't ship `NEO4J_AUTH` as a separate Vault key — it's
  dead. **Don't include `/` in the password** — the Neo4j image splits
  `NEO4J_AUTH` on the first `/`, so a slash mis-parses server-side and
  the Bolt port comes up unauthenticated. URL-safe base64 (or any
  alphabet without `/`) avoids it.

For external-mode databases (`internal: false`), the host/port/db come
from `databases.<which>.externalHost/externalPort/externalDb` in values;
only the credentials live in Vault.

`POSTGRES_SUPERUSER_PASSWORD`, `VECTOR_POSTGRES_SUPERUSER_PASSWORD` and
`AUDIT_POSTGRES_SUPERUSER_PASSWORD` are **not** application Secret keys. The
chart keeps them in `<release>-db-superuser`; see
[Bundled Postgres roles](#bundled-postgres-roles).

An enabled Dynamic Canvas viewer uses a separate PostgreSQL login and never
receives the application `POSTGRES_*` credential. For a chart-owned
`databases.postgres.engine=cnpg` database, set `provisionRole=true` and choose
exactly one credential source. `credentials.create=true` is the completely
self-contained path: the chart creates a gateway credential Secret plus a
dedicated CNPG basic-auth projection from the same generated password. CNPG
1.30's `DatabaseRole` reconciles the fixed login and password, and a tracked
revision-scoped Job applies and attests the database/object allowlist as the
ordinary application owner. This works for production and development and
requires no database administrator credential, pre-created Secret, or
pre-install role step.

`credentials.vaultPath` provides the same automatic path through ESO. Both
Kubernetes Secrets read the property named by `passwordKey` from that one Vault
entry; do not create or copy a second Vault value. The separate Kubernetes
objects are deliberate because Kubernetes does not permit an existing Opaque
Secret to be changed to `kubernetes.io/basic-auth` during an upgrade. The
gateway Secret keeps its existing type, while the CNPG-only Secret always has
the operator-required shape.

A pre-created `credentials.existingSecret` can also be used; with automatic
CNPG provisioning it must already be
`kubernetes.io/basic-auth`, contain matching `username`/`password`, carry
`cnpg.io/reload=true`, and set `existingSecretCnpgCompatible=true` as an
explicit offline-render assertion. The Vault-backed ExternalSecret is rendered
only while `viewer.enabled=true`.

External PostgreSQL remains operator-provisioned because the Helm release does
not own its control plane. The legacy bundled StatefulSet keeps its existing
development-only identity branch until that engine is retired; that one step
logs in as the bundled database's superuser, because SRW's role there cannot
create roles. Keep the
gateway's database lifecycle, Secret rotation, and backup policy aligned with
the operator that owns the external database.

**OIDC / SSO** (when Keycloak or external IdP enabled):
- `KEYCLOAK_ADMIN_USER`, `KEYCLOAK_ADMIN_PASSWORD` (internal Keycloak only)
- `KC_DB_PASSWORD` (internal Keycloak only) — used as the Postgres superuser password on the dedicated `srw-keycloakdb` StatefulSet *and* as the connection password the Keycloak pod presents. When pointing the bundled Keycloak at an external Postgres (`databases.keycloak.internal: false`), the same value is sent over the wire — pre-provision a `keycloak` role with this password on your managed instance.
- `KC_REALM_ADMIN_PASSWORD` — initial password of the first SRW administrator
  selected by `keycloak.bootstrapAdmin.username` (bundled Keycloak). Keycloak
  sets it once, when it creates that user on the first install. Changing it in
  the Secret later does not change the password; see
  [Changing the initial administrator's password](#changing-the-initial-administrators-password).
- `MCP_OIDC_CLIENT_SECRET` (if `mcp.enabled`)
- `GITEA_OIDC_CLIENT_SECRET`, `NEXTCLOUD_OIDC_CLIENT_SECRET`, `OPENCLOUD_KEYCLOAK_CLIENT_SECRET`, `PGADMIN_OIDC_CLIENT_SECRET` (per enabled component)

For a new installation with bundled Keycloak, choose the initial SRW login in
your values file:

```yaml
keycloak:
  bootstrapAdmin:
    username: srwadmin
```

Use 1–64 ASCII letters, digits, dots, underscores, or hyphens, starting with a
letter or digit. The name must differ from enabled `keycloak.devUsers` accounts,
including case variants. It must also not be a name Gitea reserves, in any
letter case: Gitea names each account after the Keycloak username and refuses
`admin`, `api`, `user`, `explore`, `ghost` and the rest of its list, plus
names ending in `.keys`, `.gpg`, `.rss`, `.atom` or `.png`. With the bundled
Gitea, a fresh install with such a name fails to render, naming the reserved
word. An upgrade does not fail, because the realm already exists; the install
notes print a warning instead, and
[The first administrator has no Git account](../docs/troubleshooting.md#the-first-administrator-has-no-git-account)
has the recovery steps. With an external Git server, the chart cannot know its
reserved names, so it only warns. A render without cluster access, such as
`helm template` or Argo CD, counts as a fresh install and fails too: rename the
user in Keycloak first, then render with the new name. Supply its password through `KC_REALM_ADMIN_PASSWORD`
in your chosen Secret source. Keycloak requires at least 16 characters and a
password different from the username. For bundled Keycloak 26.2 realm import,
exclude double quotes, backslashes, control characters, and `${` sequences from
this password: import substitutes environment variables before parsing JSON.
Other punctuation and Unicode are supported. This user receives the SRW `admin` role;
Keycloak's master administrator (`KEYCLOAK_ADMIN_USER`) and the Gitea service
administrator (`GITEA_ADMIN_USER`) keep their separate credentials.

An empty or omitted username retains the historical `test` login on fresh
installs. On connected Helm upgrades, the chart reads the existing realm
ConfigMap, preserves its initial username when the value is empty, and rejects
an explicit change. This setting seeds a new realm; it does not rename a user
in an existing Keycloak database. Keep the same explicit value in offline or
GitOps rendering, where Helm cannot read the existing ConfigMap. Further
administrators are made in Keycloak, not in SRW: in the Keycloak admin console,
open realm `srw`, **Users →** the user **→ Role mapping → Assign role**, and
assign the realm role `admin`. SRW reads the role at the user's next sign-in.

#### Changing the initial administrator's password

`KC_REALM_ADMIN_PASSWORD` is the password the initial administrator starts
with. Keycloak sets it when it creates the user on the first install, and the
chart never sets it again: a restart or an upgrade keeps whatever password the
administrator chose since. Rotating the value in the Secret therefore changes
nothing on its own. (Chart 0.1.0 and earlier reset the password to the Secret
value on every Keycloak restart.)

Treat this account as the way in for the first login, not as a daily
administrator: give the people who run the install the `admin` realm role in
Keycloak, as described above, and change this account's password after the
first login.

To change the password, the administrator signs in to the Keycloak Account
Console (`https://auth.<domain>/realms/srw/account/`, or
`https://<origin>/identity/realms/srw/account/` in single-origin mode) and
updates it under **Account security → Signing in**. An operator can also reset
it in the Keycloak admin console (realm `srw`, **Users →** the user →
**Credentials → Reset password**, with **Temporary** off), or apply the value
now in the Secret with kcadm. Keycloak reads the Secret at pod start, so
restart Keycloak after changing it, then run the following. Replace
`<username>` with the name Keycloak lists under **Users**; Keycloak stores
usernames in lower case.

```bash
kubectl -n srw exec deploy/srw-keycloak -c keycloak -- sh -c '
  KC=/opt/keycloak/bin/kcadm.sh
  $KC config credentials --server "http://localhost:8080${KC_HTTP_RELATIVE_PATH:-}" \
    --realm master --user "$KEYCLOAK_ADMIN" --password "$KEYCLOAK_ADMIN_PASSWORD" &&
  $KC set-password -r srw --username "$1" --new-password "$KC_REALM_ADMIN_PASSWORD"' \
  _ <username>
```

The Keycloak server administrator (`KEYCLOAK_ADMIN_USER` in the master realm)
is a separate account and is not affected.

The chart creates no test accounts. `keycloak.devUsers` seeds six accounts
whose passwords are published in this repository; it exists for local k3d
development, defaults to `false`, and must never be enabled on a reachable
deployment. See [Local Kubernetes with k3d](../docs/local-kubernetes.md#4-log-in).

**Git, cloud, admin credentials:**
- `GITEA_ADMIN_USER`, `GITEA_ADMIN_PASSWORD` (internal Gitea only)
- `NEXTCLOUD_ADMIN_USER`, `NEXTCLOUD_ADMIN_PASSWORD`, `NEXTCLOUD_AGENT_USER`, `NEXTCLOUD_AGENT_PASSWORD` (internal Nextcloud only)
- `NEXTCLOUD_DB_PASSWORD` (internal Nextcloud with `nextcloud.database.type:
  postgres`, the default) — the `srw-nextclouddb` owner's password, which a new
  Nextcloud install also connects with. Chart-created mode generates and keeps
  it; with ESO, add it to Vault before upgrading. Do not let a values
  generator write it explicitly: an explicit value overrides the kept one.
  `NEXTCLOUD_DB_USER` too when `databases.nextcloud.internal: false`.
- `NEXTCLOUD_REDIS_PASSWORD` (when `nextcloud.redis.enabled`) — the bundled
  Valkey's password; same generation and generator rule as above.
- `NEXTCLOUD_PROTECTED_EFFECT_HMAC_KEY` when
  `nextcloud.protectedEffect.enabled=true`. Use at least 32 bytes from a
  dedicated random source. Chart-created mode generates and preserves it;
  ExternalSecret mode reads it only from
  `nextcloud.protectedEffect.hmacVaultPath`, while pre-created Secret mode
  names a dedicated Secret with `hmacSecretName`.
- `CLOUD_SERVICE_USER`, `CLOUD_SERVICE_PASSWORD` (the agent's account on whichever cloud backend is active)

### Protected Nextcloud effect lane

`agent.protectedCloudModeEnabled=true` with bundled Nextcloud requires
`nextcloud.protectedEffect.enabled=true`. The chart then adds an internal-only
Nginx Service and a dedicated Nextcloud PHP-FPM pool. The pool authenticates an
exact attempt-scoped request and checks its absolute deadline in an
`auto_prepend_file` before Nextcloud starts; FPM's
`request_terminate_timeout` supplies the hard wall-clock handler bound. The
ordinary Nextcloud Service remains the read and cleanup path.

The chart derives one non-secret configuration digest from all timing values
and the exact verifier/FPM/Nginx files, and supplies that digest to both the
server capability and the orchestrator's retained backend authority. Do not
manually set the URL or digest in Helm. Do not rotate
`NEXTCLOUD_PROTECTED_EFFECT_HMAC_KEY` while any `cloud_ro_effect_intents` row is
retained; drain/reconcile those attempts first and keep the old key resolvable
for historical cleanup. Never place this key in the main application Vault
path or Secret: dynamic agent Pods consume that shared bundle through
`envFrom`, while only the orchestrator and bounded FPM pool may sign effects.
The chart-created dedicated Secret is immutable and ESO uses CreatedOnce
refresh semantics. External Nextcloud is fail-closed for protected mode:
client or reverse-proxy timeouts are not an equivalent causal fence, so an
external installation needs the same server-enforced capability/deadline/FPM
contract before it can be admitted.

The bundled Nextcloud Deployment uses the `Recreate` strategy because every
container in the Pod shares one data PVC. Upgrades therefore include a brief,
deliberate Nextcloud restart instead of risking a cross-node ReadWriteOnce
multi-attach deadlock.

### Nextcloud images and major upgrades

`nextcloud.image` (Apache and cron) and `nextcloud.protectedEffect.fpmImage`
(the protected-effect pool) pin one exact release plus its multi-arch index
digest, e.g. `docker.io/library/nextcloud:31.0.14-apache@sha256:…`. Upstream
re-pushes exact tags and stops serving a major's tags after its end of life;
the digest keeps every node on the same bytes. The render fails unless both
images are the same Nextcloud major, read from their tags; a digest-only
reference needs `nextcloud.majorVersion`.

Every Nextcloud start runs two init containers before Apache:
`nextcloud-version-guard` refuses a skipped major or a downgrade with an
explicit message, and `nextcloud-upgrade` runs the image's own install or
upgrade (`rsync`, `occ upgrade`, app updates from the app store) with no
probes, so a long upgrade is never killed halfway by the startupProbe. On an
unchanged version both finish in seconds. Upgrade one major per chart release
and let each roll out completely before the next. `occ upgrade` reinstalls
incompatible apps (groupfolders, user_oidc) from the app store; an install
without app-store access needs them pre-staged in `custom_apps/`.

To serve the images from GitHub's registry instead of Docker Hub, run the
**mirror-nextcloud-images** workflow (Actions → Run workflow) with the version
and the two digests the chart pins. It copies them unchanged to
`ghcr.io/superhuman-remote-worker/nextcloud`. Make that package public (or
list a pull secret in `global.imagePullSecrets`), then set the same digests on
the mirror:

```yaml
nextcloud:
  image: ghcr.io/superhuman-remote-worker/nextcloud:31.0.14-apache@sha256:07ec73cc816e58d6f45a162cd53ef886462c29271a23fc68d0124cec276e3767
  protectedEffect:
    fpmImage: ghcr.io/superhuman-remote-worker/nextcloud:31.0.14-fpm@sha256:236e20aedaef1586e8fc9ca73f8d953695b7beecc55df4a931ada2bf1c82a9e1
```

The bytes are identical, so a node that already has the image does not pull
it again. Each PHP container gets its own `NC_serverid` (Apache 1, cron 2,
the protected pool 3, the upgrade step 4): Nextcloud 33 builds its job and
preview ids from it, and before 33 nothing reads it.

### Bundled Nextcloud database

A new bundled Nextcloud installs its metadata into a dedicated Postgres,
`srw-nextclouddb` (`nextcloud.database.type: postgres`, the default;
`databases.nextcloud` picks the `statefulset` or `cnpg` engine, as for the
other bundled databases). `nextcloud.database.type: sqlite` keeps the old
single-file database for tests and minimal installs. A `wait-for-nextclouddb`
init container holds a new install until the database accepts the install's
own credentials: Nextcloud's entrypoint gives up on a failed install for good.

The setting applies to new installs only. An installed Nextcloud keeps the
database its `config.php` names: an existing SQLite install keeps running on
SQLite next to an empty `srw-nextclouddb`, and its Pod does not wait for
Postgres, until an operator converts it with
`scripts/nextcloud-sqlite-to-postgres.py` (phases `precheck`, `close`,
`backup`, `convert`, `verify`, `open`; dry run unless `--run --confirm`). Do
not run `occ db:convert-type` by hand: it sets each Postgres sequence to the
table's current maximum, while SQLite never reuses the id of a deleted row, so
Nextcloud would hand out old share, group folder and file ids again. The
script raises every sequence to SQLite's high-water mark; `fix-sequences`
repairs an install that was converted without it. After
installation `config.php` holds the database user and password in plain text,
so rotating `NEXTCLOUD_DB_PASSWORD` also needs
`occ config:system:set dbpassword --value=...`.

A NetworkPolicy admits only the Nextcloud Pod (and, on `cnpg`, the cluster's
own instances and the operator) to the database, because agent Pods receive
the whole application Secret. The protected-effect PHP-FPM pool connects with
`statement_timeout` and `idle_in_transaction_session_timeout` set to the
smaller of `handlerBoundSeconds` and `safetyMarginSeconds`, so no lane
statement outlives the lane's cleanup horizon.

### Bundled Nextcloud Valkey (opt-in)

`nextcloud.redis.enabled=true` adds a Valkey Deployment (`srw-nextcloud-redis`,
a pinned `valkey/valkey` release) that Apache, cron and the protected-effect
pool share for Nextcloud's distributed cache and transactional file locking;
Apache's PHP sessions move into it too. It keeps no data (no RDB, no AOF), sets
`maxmemory` to 75 % of its memory limit with `allkeys-lru` eviction, and a
NetworkPolicy admits only the Nextcloud Pod. Its password is
`NEXTCLOUD_REDIS_PASSWORD` in the application Secret: chart-created mode
generates and keeps it, while with ESO add it to Vault before enabling.

It is not a free toggle. Once on, Nextcloud depends on it: Valkey down means
Nextcloud down, and a Valkey restart signs every web user out. Nextcloud writes
the Redis settings into `config.php` on its next configuration change, so
switching back off is more than removing the environment: with the flag off,
the setup hook deletes `memcache.distributed`, `memcache.locking` and `redis`
from `config.php` whenever they still name Redis, returning to APCu.

### Bundled Nextcloud background jobs

A `cron` container in the Nextcloud Pod runs Nextcloud's background jobs
(`cron.php` every 5 minutes, the image's `/cron.sh`), as the upstream Nextcloud
chart does. It shares the data volume and the Apache container's proxy and S3
environment, never the admin, OIDC or agent-service secrets. With
`nextcloud.cron.enabled=false` the jobs run from browser page loads instead
(Nextcloud's "ajax" mode), which stalls whenever nobody uses the web UI.

Background jobs expire trash and thin file versions, and those are the only
recovery history the bundled Nextcloud keeps. The setup hook therefore pins
`trashbin_retention_obligation` and `versions_retention_obligation` to
`disabled` and internal share expiry off on every start, in either mode, and
both containers carry the two retention values as `NC_*` environment, which
Nextcloud reads ahead of `config.php`. Groupfolders' trash and versions follow
the same two keys. A deliberate retention policy is a later chart change, not
an `occ` setting: the hook would reset it.

On shutdown the cron container waits up to 120 s for a running `cron.php` to
finish, because an interrupted job stays reserved for 12 hours. Apache stops
at once, so a rollout that lands during a long job run is that much longer.

The chart also mounts two server settings into the Nextcloud containers: an
APCu cache of 128M (`apc.shm_size`, in Apache, cron and the protected-effect
PHP-FPM pool) and an Apache prefork cap of
`nextcloud.apache.maxRequestWorkers` workers (default 32, sized for the 2-core
CPU limit; the image allows 150). The same file turns HTTP keep-alive off. A
prefork worker stays bound to a kept-alive connection for 5 s after its
response, and a gateway opens one connection per concurrent request, so a
single page load (about 170 requests) took every worker while the requests
still queued waited those 5 s out, and Apache logged `server reached
MaxRequestWorkers`. Without keep-alive a worker takes the next queued
connection as soon as it has answered. A change to either setting rolls the
Pod. With S3 primary storage the setup hook sets the objectstore's
`verify_bucket_exists` to `false` once Nextcloud is installed, which drops a
bucket check from every request; install still creates a missing bucket.

### Bundled Nextcloud sign-in and new accounts

A browser that opens the bundled Nextcloud without a Nextcloud session goes
straight to Keycloak, and on to the page it asked for when Keycloak already
knows the user: someone signed in to the Cockpit who follows a link to a cloud
folder sees the folder, not a login page. The setup hook sets `user_oidc`'s
`allow_multiple_user_backends` to `0` on every start for this. A local
Nextcloud account, such as `admin`, signs in at `/login?direct=1`, which still
shows Nextcloud's own form. Basic auth and app passwords (WebDAV, OCS) do not
pass the login page and are not affected. `nextcloud.skipLoginPage=false`
brings back Nextcloud's login page with its **Login with Keycloak** button;
an `occ` change alone does not last, because the hook sets the value again.

New accounts start with an empty home. Nextcloud otherwise copies its sample
files (37 MB of manuals, pictures, a video and office templates) into every
new home when the account first signs in, or when SRW creates it for a project
member; that copy was most of a first login's time. The hook sets
`skeletondirectory` and `templatedirectory` to an empty string on every start.
Homes that already hold the sample files keep them.

The first-run wizard is off. Nextcloud otherwise opens its introduction dialog
over the Files list on an account's first login, and the dialog needs a click
to close. The hook disables the `firstrunwizard` app on every start, so an
`occ app:enable` alone does not last. The user menu's **About & What's new**
entry belongs to that app and goes with it.

### Nextcloud share-create rate limit

Nextcloud lets each user create 20 shares per 600 s. SRW's `agent-service`
account creates every session and job-export share, so that per-user limit
caps the whole installation. For the bundled Nextcloud,
`nextcloud.rateLimits.shareCreate` (default 200 per 600 s) raises it: the setup
hook writes Nextcloud's `ratelimit_overwrite` for
`files_sharing.shareapi.createshare` on every start and deletes it when both
values are `null`. The orchestrator receives the same numbers and the replica
count (`NEXTCLOUD_SHARE_RATE_LIMIT`, `NEXTCLOUD_SHARE_RATE_PERIOD_SECONDS`,
`NEXTCLOUD_SHARE_RATE_REPLICAS`) so its replicas together stay under the limit.
For an external Nextcloud the chart assumes upstream's 20 per 600 s; if that
server's admin changed it, set `cloud.shareRateLimit` to match.

### Self-hosted web research

The chart deploys SearXNG by default (`searxng.enabled=true`) and seeds its
keyless in-cluster Service as the primary search provider on a fresh install.
If a Tavily key or an admin-selected search default already exists, SearXNG is
seeded into the empty fallback slot instead. Both catalog and default writes
are insert-only; later admin changes are not repaired or overwritten at boot.

Crawl4AI is available with `crawl4ai.enabled=true`, but remains off by default
because its browser service has a 4 GiB memory limit. Before enabling it, add a
strong `CRAWL4AI_API_TOKEN` to the Secret selected by
`crawl4ai.apiTokenSecret`; the chart uses the same high-entropy value as
Crawl4AI's stable JWT signing key.

Enabling it also registers it: the same post-install hook seeds a `crawl4ai`
catalog row (adapter `crawl4ai`, operations `extract` and `crawl`, `api_key`
carrying the bearer credential) and fills the **fetch** slot when that slot is
empty. SearXNG cannot serve `fetch` at all, so on a keyless install this is
what gives experts a provider-backed way to read the pages they find. A keyed
provider that already holds `fetch` (Tavily, Firecrawl) keeps it — there is no
fetch fallback slot — and Crawl4AI stays in the catalog for an admin to select
on the **Defaults** tab of **Settings → Administration → Models**. If the
token key is missing the hook logs a warning and registers nothing rather than
failing the release. Like the SearXNG and
Tavily seeds, catalog and default writes are insert-only: later admin changes
are never repaired or overwritten at boot.

Both workloads always render an egress NetworkPolicy. They may resolve DNS and
reach public HTTP(S), but RFC1918, cluster/service, link-local/metadata, and
loopback ranges are excluded. There is no value that deploys either workload
without this policy.

**Model provider keys** are not read from this Secret by the chart. A key
here only reaches the pods' environment and registers no model. Seed it with
`llm.seed.systemApiKeys` (which can reference any Secret, this one included)
or add it under **Settings → Administration → Models**; see
[Models](../docs/models.md). A
dedicated Secret such as `srw-llm-seed` keeps the key out of the application
Secret that agent pods load.

**Research keys** (optional):
- `TAVILY_API_KEY` (registered as a search and fetch provider at startup), `SEMANTIC_SCHOLAR_API_KEY`, `UNPAYWALL_EMAIL`

**Optional integrations:**
- `SMTP_HOST`, `SMTP_PORT`, `SMTP_USER`, `SMTP_PASSWORD`, `SMTP_FROM` (when `email.enabled`)
- `IMAP_HOST`, `IMAP_PORT`, `IMAP_USER`, `IMAP_PASSWORD` (when email polling enabled)
- `NTFY_URL`, `NTFY_TOPIC`, `NTFY_TOKEN` (push notifications)
- `DISCORD_WEBHOOK_URL`, `SLACK_WEBHOOK_URL` (chat notifications)
- `TAILSCALE_AUTH_KEY` (when `agent.tailscale.enabled`)
- `CODEX_MANAGEMENT_KEY` (when `codexProxy.enabled`) — the AI Subscriptions
  proxy's management credential. The Secret key, the Service name and the auth
  PVC keep their historical `codex` names on purpose: the surface was renamed
  to "Subscription proxy" without renaming storage, so an upgrade needs no
  credential migration. Optionally set `codexProxy.inferenceApiKeySecret.name`
  to supply a separate *inference* credential.
- `CRAWL4AI_API_TOKEN` (required when `crawl4ai.enabled`; use a long random
  bearer token)
- `MCP_INTERNAL_KEY` (when `mcp.enabled` or delegated Dynamic Canvas tools are
  enabled). External-Secret and pre-existing-Secret deployments must provide
  this independently generated shared secret. If it is absent, the
  orchestrator remains available, but session agents withhold the Canvas
  tools and the `present-with-canvas` companion skill rather than advertising
  a broken capability; an enabled MCP pod also requires the key to start.
  Chart-created mode generates and preserves it automatically.
- `DEFAULT_DS_WEBDAV_USERNAME`, `DEFAULT_DS_WEBDAV_PASSWORD` (only with
  `cloud.externalBackend: webdav`: the credential of the default WebDAV
  datasource `init.py` seeds for that server; the bundled clouds seed none)

A skeleton `srw.env` to feed into `kubectl create secret generic ... --from-env-file=`:

```env
APP_ENCRYPTION_KEY=<base64-encoded 32-byte key>
MCP_INTERNAL_KEY=<independently-generated random shared secret>
IDE_CREDENTIAL_KEY=<independently-generated random workspace credential root>
POSTGRES_USER=srw
POSTGRES_PASSWORD=changeme
VECTOR_POSTGRES_USER=srw
VECTOR_POSTGRES_PASSWORD=changeme
KC_REALM_ADMIN_PASSWORD=changeme
CLOUD_SERVICE_USER=agent
CLOUD_SERVICE_PASSWORD=changeme
```

Generate the independent keys with:

```bash
openssl rand -base64 32  # APP_ENCRYPTION_KEY
openssl rand -base64 48  # MCP_INTERNAL_KEY
openssl rand -base64 48  # IDE_CREDENTIAL_KEY
```

---

## Private CA certificates

An on-premises model API (or any other HTTPS service SRW calls) may use a
certificate from your own CA. Give the chart that CA; SRW then verifies the
service against it. Certificate verification is never switched off, and the
public roots stay trusted.

```yaml
trust:
  extraCaCertificates: |
    -----BEGIN CERTIFICATE-----
    …your CA, one or more certificates…
    -----END CERTIFICATE-----
  # or a ConfigMap you manage, for example one trust-manager writes:
  # existingConfigMap: university-roots
  # existingConfigMapKey: ca.crt
```

```bash
helm upgrade srw … -f values.yaml --set-file trust.extraCaCertificates=university-ca.pem
```

The certificates reach the orchestrator (model discovery, the catalog
**Test** action, the knowledge-base indexer), every agent pod (inference,
embeddings, rerank, vision) and every container workspace, whose entrypoint
adds them to the system store for `curl`, `git` and OpenSSL. VM workspaces do
not receive them. Then add the API under **Settings → Administration →
Models** with its `https://` address.

---

## Workspace defaults

These values decide what a Job or Session gets when nobody names a workspace.
[Workspace defaults](../examples/manifests/container-workspace-templates.md#workspace-defaults)
describes the whole lookup, including each Project's own defaults, which win
over these.

```yaml
workspace:
  defaults:
    jobs: container     # none | virtual | container | vm
    sessions: virtual
    container: ""       # empty = the built-in container-full
    vm: ""              # empty = the built-in vm-full
    network: internet-only  # no-internet | internet-only | home-allowed
```

| Key | Shipped value | Meaning |
|---|---|---|
| `workspace.defaults.jobs` | `container` | The tier of a Job: `none`, `virtual`, `container` or `vm` |
| `workspace.defaults.sessions` | `virtual` | The tier of a Session, same choices |
| `workspace.defaults.container` | `""` | The name of a `backend: sandbox` WorkspaceTemplate in Catalog `shared`; empty means `container-full` |
| `workspace.defaults.vm` | `""` | The name of a `backend: vm` WorkspaceTemplate in Catalog `shared`; empty means `vm-full` |
| `workspace.defaults.network` | `internet-only` | The network tier of a Job or Session when neither it nor its Project chooses one. It must name a tier in `workspace.networkPolicy.tiers`, or the render fails |

- **What the shipped values give.** Jobs get a container with the
  installation image and sizes (through `container-full`); Sessions get
  `virtual`, or a container when their Expert has shell tools and the user may
  use both (see [Which Sessions leave
  Virtual](../examples/manifests/container-workspace-templates.md#which-sessions-leave-virtual)).
  The built-in templates use `Always` for a `latest` tag without a digest and
  `IfNotPresent` for a pinned tag or digest. Set `workspace.builtinTemplates.pullPolicy`
  to override both. The orchestrator uses `agent.resources.requests` for
  on-demand agents. The stateless executor inherits these resources unless
  `agent.stateless.resources` is set.
- **A template name must exist in the shared Catalog** with the matching
  backend. Any template there works, not only a built-in, so you can point every
  container at your own image without forking the chart.
- **`vm` values need VMs.** Setting `vm` as a mode, or a `vm` template, while
  `vm.mode` is `off` is reported as a problem.
- **Built-ins turned off.** With `workspace.builtinTemplates.enabled: false`, an
  empty template name means the plain backend: the installation image and the
  installation sizes, without a template.
- **Delivery.** The chart renders the block as `WORKSPACE_DEFAULTS` (JSON) into
  the orchestrator's ConfigMap; `values.schema.json` checks the modes and the
  name format. `network` travels separately, as `WORKSPACE_NETWORK_DEFAULT`,
  next to `WORKSPACE_NETWORK_TIERS` (the tiers this installation renders). As
  with `workspace.builtinTemplates`, Reloader restarts the orchestrator when
  the block changes; with Reloader off, restart it by hand.
- **Startup check.** After it reconciles the built-in templates, the orchestrator
  checks these values. It logs each problem as an error starting with
  `Workspace defaults:`, for example
  `Workspace defaults: The installation's container template 'x' (Helm workspace.defaults.container) no longer exists.`
  Every Project's Settings tab shows the same problems. The orchestrator still
  starts; work that needs the broken value fails with that message.
- **Upgrade backfill.** Each start also logs
  `Workspace defaults backfill: {'manifest': …, 'legacy_project': …, 'preference': …, 'healed': …, 'skipped': …}`,
  the number of pre-existing workspace settings it copied into Project defaults.
  It copies each value once; later starts log zeros. `healed` counts manifest
  Projects whose defaults it brought back in line with the active Project
  revision; `skipped` counts Projects it couldn't read, each logged with its
  error and retried at the next start.
- **Rolling back to a release before these defaults.** Older releases ignore
  the Project defaults, with one exception: a Project manifest that uses the
  object form of `defaults.workspace` (`{jobs: …, sessions: …, container: …}`)
  makes the older code fail on that Project. Before you roll back, apply such
  Projects again with the shorthand (`workspace: <alias>`) or without the
  field.

---

## Stateless executors: health and alarms

With `agent.stateless.enabled` (the default), a pool of executor Pods answers
chat messages. Two values say when a waiting message becomes an alarm; both
are measured from the oldest message that could run now:

| Value | Default | Environment variable (orchestrator) | What happens |
|---|---|---|---|
| `agent.stateless.chatStallAlarmSeconds` | `300` (at least `60`) | `STATELESS_CHAT_STALL_ALARM_S` | No executor works on anything and the message has waited this long: every administrator gets one notification, "Chat is unavailable: no agent is taking messages", and Cockpit says so under the message in the tab that sent it. The notification resolves itself once no message has waited that long |
| `agent.stateless.sessionQueuedAgeAlarmSeconds` | `60` (above `0`) | `STATELESS_SESSION_QUEUED_AGE_ALARM_S` | The message has waited this long, also while the pool is only busy: the orchestrator logs `oldest runnable stateless session turn is … old`, at most about once an hour. If it returns often, the pool is too small (`agent.stateless.replicas` or `agent.stateless.autoscaling`) |

An executor whose claim loop ends while the Pod is not shutting down can take
no more work. Its `/health` answers `503` with `"status": "unhealthy"` and
`"executor": "stopped"`, and the process exits so that Kubernetes restarts the
container. The reason is in the log of the ended container, on or before the
line `stateless turn executor loop ended outside shutdown`:

```bash
kubectl -n srw get pods -l app.kubernetes.io/component=agent-stateless
kubectl -n srw logs <pod> -c agent --previous
```

---

## Idle release for container workspaces (preview)

A container workspace keeps its Pod for as long as its Job or Session lives,
also while it only waits for a person. With idle release on, SRW saves such a
workspace to the snapshot store, or leaves its files on its volume, releases
its Pod, and brings the workspace back when the work goes on. It is off by
default and it is a preview: run it on a test installation before you turn it
on where people work.

```yaml
orchestrator:
  containerIdleRelease:
    enabled: true
    waitMinutes: 15
```

| Key | Shipped value | Meaning |
|---|---|---|
| `orchestrator.knowledgeFileMaxMb` | `25` | Largest knowledge file to write or move in MB (1 to 100). Every version stays in the repository at full size. |
| `orchestrator.containerIdleRelease.enabled` | `false` | Release container workspaces that wait for a person |
| `orchestrator.containerIdleRelease.waitMinutes` | `15` | Minutes a workspace stays warm after the wait starts, or after the last IDE or SSH connection ends, whichever is later |
| `orchestrator.containerIdleRelease.maxFailuresPastMark` | `5` | How many passes of a Session's release may fail after its processes were stopped before the release is held |
| `orchestrator.containerIdleRelease.restoreStartDeadlineSeconds` | `900` | Seconds a workspace's new Pod may take to become ready when the workspace is brought back, before the Pod is replaced |

A change of these values replaces the orchestrator Pods.

**What is released.**

- A Job's workspace, when the Job has waited for a person (a review, a reply
  or a Pause) longer than `waitMinutes`.
- A chat Session's workspace on the stateless lane, when the Session has
  waited for its person that long.

**What is never released.**

- A VM workspace.
- A Job whose work is not finished: its last report is not finished or is
  parked, an action on the Job still runs, or a worker still has the Job. This
  holds with `orchestrator.completionCommandsEnabled` on or off.
- A pinned Session, including a legacy commissioned officer or conference.
  A named officer's wake check and worker follow the ordinary Job rules.
- A workspace with an open IDE or SSH connection, and a Job's workspace while
  a sub-job that shares its Pod has not finished, also when that sub-job is
  paused or waits itself.
- A workspace without a volume whose home folder is larger than
  `s3.snapshotMaxSizeGb`, and a Session without a volume whose home folder
  holds an entry the snapshot cannot read.
- A Session whose page is open in a browser. The open page keeps the Session
  awake; its wait starts when the page is closed or its computer goes to
  sleep.
- A Session with follow-ups that still wait to be sent.
- Any workspace without a volume while the snapshot store does not answer or
  refuses writes.

**What a release keeps.** SRW stops the workspace's processes, saves the home
folder (`/home/agent-host`) to the snapshot store, checks the archive, and
only then removes the Pod. The archive holds the home folder and nothing
else. Running processes are not kept, and neither are packages installed
outside the home folder. The contents of `node_modules` folders and Python
bytecode caches are left out, as are the credential files SRW manages itself.
For a workspace on a volume (`workspace.pvcEnabled`) nothing is copied: only
the Pod goes, and the volume stays with every file of the home folder. What was
installed outside the home folder is lost there too.

**What brings a workspace back.**

- A Job: Resume, with or without feedback, or a reply to the agent. The Job
  stays queued while its workspace starts. Opening the IDE on a waiting Job
  also starts the workspace, and does not resume the agent.
- A Session: a message, an SSH connection, the end of a Job it started, or a
  scheduled wake. The IDE of a Session opens once one of these has brought
  the workspace back.

Approve, Cancel and Delete work on a Job whose workspace is asleep, and End
and Delete on such a Session, without starting the workspace first.
The agent is told once that its workspace was asleep or was restored, or that
its processes were stopped while its files were kept.

**The snapshot at the end of a Job.** SRW also saves a Job's home folder to
the snapshot store when the Job completes, fails or is cancelled, with idle
release on or off. The Job's IDE opens from that snapshot later, until the
period for ended Jobs is over: `s3.snapshotRetentionDays` (90 by default) after
the Job's end, or the number of days that an admin saved in the Cockpit. The
Job's panel shows the date. The snapshot of a Job that is not finished is kept
whatever its age. A Job without a volume that was asleep when it was approved
keeps the snapshot of its release. A restart of the orchestrator can cut off the
snapshot of an Approve; a Job without a volume then has none.

**The volume at the end of a Job.** The volume of a Job is deleted only after
its files are in the snapshot store, however the Job ends and whether it was
asleep or not. Where that did not happen during the end, for example because
the Job was asleep, the orchestrator does it a little later from a small Pod
on the volume (`workspace-save-…`), for two Jobs at a time. When a save fails,
the volume stays and the save is tried again; see
[The volume of an ended Job stays](../docs/troubleshooting.md#the-volume-of-an-ended-job-stays).
Deleting the Job deletes the volume without a save. Without a configured
snapshot store there is nowhere to save to, and the volume is deleted when the
Job ends. `orchestrator.jobFinalSave.enabled: false` turns only the later saves
off: a Job that ends while its Pod runs is still saved and its volume deleted, and
the other volumes stay. Volumes that wait for a save count against
`workspace.resourceQuota`, so while the saves are off or the store is down they can
use it up, and new workspaces cannot start.

When that snapshot of a Job without a volume cannot be taken, SRW keeps the
workspace: see [below](#a-finished-job-whose-files-could-not-be-saved).

**When a workspace comes from Git instead.** Resume of a Job that failed or
was cancelled does not use that snapshot: the Job gets a new workspace from
its Git repository, unless its volume has not been deleted yet: then it goes on
with the files on it. The IDE of an ended Job opens from the Git repository
when the Job has no snapshot that can be used. In both cases files that were
never pushed are missing, and SRW says so. The agent is told at the
Resume, the Job's panel shows **Workspace rebuilt from Git on …**, the IDE
shows **Opened from the Git repository. Files that were never pushed are
missing.**, and the API carries it in `workspace_restored_from` and
`git_fallback` (see [API](../docs/api.md#follow-and-control-a-job)).

**What people see.** A Job's panel in the Cockpit shows **Pausing
workspace…**, **Workspace asleep** or **Starting workspace…**, and since
when. `GET /api/jobs/{id}` and the Job list carry the same state in
`workspace_lifecycle`. A restore that keeps failing never fails the Job: it is
held, shown as **Workspace start needs attention**, and tried again on Resume.
A sleeping Session is shown as asleep.

**When the cluster refuses the Pod of a Session that is being woken** (for
example because a ResourceQuota is used up), the Session stays awake and is
shown as starting. SRW asks for the Pod again after a pause that grows from
15 seconds to 5 minutes, until the cluster accepts it. Such a Session can be
ended, which keeps its saved files. It can be deleted permanently only after a
Resume, once the cluster accepts its Pod again. A Session resumed while the
cluster still refuses its Pod can be neither ended nor deleted until the
cluster accepts the Pod.

**When a workspace's new Pod does not start.** A Pod that is not ready within
`restoreStartDeadlineSeconds` is deleted and a new one is asked for. A Job's
restore counts that as one failed attempt and is held after five; a held Job
keeps no Pod. A Session is shown as starting until a Pod comes up.

**When a Session's release keeps failing** after its processes were stopped,
it is held after `maxFailuresPastMark` passes: SRW tries it once per wait
period instead of every minute, logs one WARNING, and shows the Session as
needing attention. The Pod keeps its files and the Session's messages wait
until a try works. A permanent Delete with force ends the Session.

**Before you turn it on.**

- The snapshot store must work: the bundled Garage, or your own store in
  `s3.endpoint`. `s3.snapshotMaxSizeGb` (10 by default) is the largest
  archive SRW stores; a home folder larger than that is not released. The
  bundled Garage keeps every snapshot on one volume of
  `garage.dataStorageSize` (20Gi by default): size it for the snapshots you
  keep. Those of an ended Job are kept for `s3.snapshotRetentionDays` days (90
  by default), those of an ended Session for ever, until an admin sets other
  periods in the Cockpit. `0` keeps them for ever; in earlier versions it
  removed them at the next clean-up. The period starts at the latest of three
  times: when the snapshot was made, when the store got it, and the end of the
  Job or of the Session, with the clean-up of its workspace. For a failed or
  cancelled Job the last change of its record counts, which can be later than
  its end. The period of Sessions also covers
  the snapshots of Sessions on a volume or a VM. Only a Session without a volume
  can then no longer be resumed; one on a volume comes back with its files.
- Give each installation a bucket of its own. Snapshots of a Job that the
  installation has no record of count as those of a deleted Job and are removed
  after the same period, so two installations with one bucket remove each
  other's. Those of a Session without a record stay.
- The store's key must be allowed to read, write and delete objects and to
  list the bucket. On AWS S3 that is `s3:GetObject`, `s3:PutObject` and
  `s3:DeleteObject` on the bucket's objects and `s3:ListBucket` on the
  bucket. SRW asks the store before every release. A store that answers
  "access denied" for an object that does not exist, as S3 does for a key
  without `s3:ListBucket`, counts as a store that does not answer, and
  nothing is released. Before each release SRW also writes and deletes one
  small object, `probes/idle-release-write-check`: on a bucket with
  versioning each check leaves a version and a delete marker, and a key that
  may not delete stops every release.
- With `orchestrator.completionCommandsEnabled` on, a report that is parked
  keeps its Job awake until an administrator unparks or force-resolves it.
  Both work only while the setting is on. If you turned it off with such a
  report left over, turn it on again to resolve it.
- With `workspace.pvcEnabled: true` new workspaces get a volume. A workspace
  released without a volume comes back without one, also after
  `workspace.pvcEnabled` was turned on.
- `workspace.idlePodReleaseSeconds` (a day) leaves the waiting Jobs on a volume
  to idle release while that is on. A Job whose release is refused again and
  again therefore keeps its Pod, also after a day. See
  [A workspace does not go to sleep](../docs/troubleshooting.md#a-workspace-does-not-go-to-sleep)
  for how to find it.
- If you keep volumes on, also set
  `orchestrator.workspaceCleanupReconciliationEnabled: true`. With it off,
  nothing removes a workspace Pod that is being deleted, for example by a
  node drain or an eviction. A Job that waits for a review on such a Pod
  fails when it is resumed.

**Switching it off.** No new release begins. A Session's release that has begun
is finished, or cancelled if it had not stopped anything yet; a Job's is closed
at the Job's next wake. Workspaces that are asleep still come back.

**Before you go back to an earlier version** that does not put workspaces on a
volume to sleep, wake every one that is asleep on a volume: a Session with a
message or an SSH connection, a Job by opening its IDE or with Resume. Then
switch idle release off before they fall asleep again, look once more, and wake
what is still shown as asleep or as pausing: that works with idle release off
too. Do not end the Sessions instead: an earlier version cannot resume a Session
that was ended while it slept on a volume. The volumes of ended Jobs that still
wait for their save stay where they are: the earlier version neither saves nor
deletes them. Delete of a Job that slept, or lost its Pod to
`workspace.idlePodReleaseSeconds`, answers 503 there for as long as its claim
`pvc-workspace-<first 12 characters of the Job's id>` exists. A Pod
`workspace-save-<first 12 characters of the Job's id>` whose save was running
stays there too and holds the volume; remove those Pods in the namespace of the
workspaces with `kubectl delete pod -l srw/save-for-job`.

**When something looks wrong.** See
[A workspace does not go to sleep](../docs/troubleshooting.md#a-workspace-does-not-go-to-sleep),
[The storage of a workspace is gone or was replaced](../docs/troubleshooting.md#the-storage-of-a-workspace-is-gone-or-was-replaced),
[A Job shows "Workspace start needs attention"](../docs/troubleshooting.md#a-job-shows-workspace-start-needs-attention)
and
[The IDE says it opened from the Git repository](../docs/troubleshooting.md#the-ide-says-it-opened-from-the-git-repository).

### A finished Job whose files could not be saved

When a Job completes, fails or is cancelled, SRW saves its home folder to the
snapshot store and deletes its workspace. If the snapshot fails twice, or the
store does not take a small test object, or the workspace does not answer, the
workspace is **kept**, with idle release on or off. So it is when the
orchestrator restarts during a Cancel, or during the save at any other end. The
Job's status does not change and its end does not wait. This is about a Job
without a volume. Of a Job on a volume only the volume is kept, for as long as
it takes: see
[The volume of an ended Job stays](../docs/troubleshooting.md#the-volume-of-an-ended-job-stays).

SRW tries again after 5 and 30 minutes, 2 and 8 hours, and then once a day,
one workspace at a time. Once the files are saved the workspace is deleted.
After `workspace.unsavedKeepDays` (default `7`) it is deleted unsaved; with `0`
it is kept until the Job is deleted. Deleting the Job always deletes it.

The Job's panel shows **Files not saved**, the reason, the next try and until
when the workspace is kept; the API has it in `workspace_lifecycle` (see
[API](../docs/api.md#follow-and-control-a-job)). Resume of such a Job is
refused, because a new workspace would replace the kept one, and makes the
next try due at once. The person can choose there to resume without these
files: the kept workspace is deleted and the Job starts again from Git.

A kept workspace goes on using its CPU, memory and disk, and its hours go on
being recorded. With a snapshot store that stays broken, every Job that ends
adds one, so repair the store first when the cluster fills up. Without a
snapshot store nothing is saved and nothing is kept.

---

## Queue and Steer in Sessions

A person can send a message while a Session's turn is still running.
`orchestrator.sessionComposer` decides what they can do with it:

```yaml
orchestrator:
  sessionComposer: "queue"
```

| Value | What people get |
|---|---|
| `"off"` (shipped) | A message sent during a turn waits until the turn ends, as before 0.7.0 |
| `"queue"` | **Queue**: follow-ups wait as editable text and start one after the other once the Session is idle. Until one starts, it can be edited or removed |
| `"steer"` | Queue, and **Steer**: text that the agent reads during the running turn, after its current tool calls |

- **On an upgrade, set `"queue"` first**, and `"steer"` once every executor
  Pod runs the new release (0.7.0 or later). An older executor cannot take a
  steer, and can leave a Session's queue paused until someone chooses
  **Resume queue**.
- **Setting it back to `"off"` loses nothing.** No new follow-ups are
  accepted, and the ones already queued are still delivered.
- Changing the value restarts the orchestrator Pods.

---

## VM workspaces on your cluster

Agent workspaces run as containers by default. Enabling the VM tier gives an agent a full
virtual machine instead — its own kernel, `systemd`, `sudo` (gated by a human approval in
the cockpit) and a root disk that survives a crash or a suspend. In this mode the VMs run on
**the same cluster as the rest of the stack**, managed by KubeVirt; the chart deploys a
small controller and the rest of the platform talks to the VMs over the pod network.

What you get, honestly stated: VMs are isolated from each other and from the control plane by
a hypervisor boundary, the workspace NetworkPolicy, and a node taint you apply — not by a
separate Kubernetes control plane. That is a stronger boundary than the container tier, and
the right trade for a single box or a small cluster. If you run untrusted tenants and need a
separate control plane for the VMs, that is the cross-cluster topology (`vm.mode: external`,
NATS + Headscale), which is not covered here.

### Prerequisites

The chart does **not** install KubeVirt or CDI — they are cluster-scoped operators with
their own lifecycle. Install them first; the chart's pre-install hook refuses to proceed
while the CRDs are missing and prints a pointer to this section.

**Hardware.** Every node that will run VMs needs hardware virtualization:

```bash
egrep -c '(vmx|svm)' /proc/cpuinfo     # > 0
test -c /dev/kvm && echo kvm-ok
virt-host-validate qemu                # optional, needs libvirt-client
lsmod | grep -E 'kvm|vhost_net'        # kvm_intel|kvm_amd and vhost_net loaded
```

If the node is itself a VM, enable nested virtualization on its hypervisor (KVM: `nested=1`
on `kvm_intel`/`kvm_amd`; Proxmox: `qm set <id> --cpu host`; Hyper-V:
`Set-VMProcessor -VMName <vm> -ExposeVirtualizationExtensions $true`; vSphere: "Expose
hardware assisted virtualization to the guest OS"). VirtualBox cannot. Without KVM, KubeVirt
can fall back to software emulation (`useEmulation: true`), which is fine for a smoke test
and useless for the real agent image.

**Sizing.** Budget ~2 GiB for KubeVirt's control plane (with `infra.replicas: 1`) plus,
per VM, the guest memory and about `guest/512 + 240 MiB + 8 MiB × vCPU` of launcher
overhead — a 4 vCPU / 8 GiB VM requests roughly 8.3 GiB. Disk: one 20 GiB golden image per
image digest plus 20 GiB per VM (root disks are full copies on `local-path`). The chart's
defaults (`vmController.defaultCpu: 4`, `defaultMemory: 8Gi`, `maxConcurrentVms: 4`) fit a
64 GiB node; 16 GiB total is the practical floor for the platform plus one small VM.

**Kubernetes version and the KubeVirt line.** KubeVirt supports the three newest Kubernetes
minors at each release. Pick the line that covers your cluster:

| Kubernetes | KubeVirt | CDI |
|---|---|---|
| 1.34 and newer | v1.9.x | v1.66.0 |
| 1.33 | v1.8.x (e.g. v1.8.4) | v1.66.0 |
| 1.31 / 1.32 | v1.6.x (e.g. v1.6.6) | v1.66.0 |

**Install KubeVirt and CDI.**

```bash
export KUBEVIRT_VERSION=v1.8.4   # see the table
export CDI_VERSION=v1.66.0
kubectl apply -f https://github.com/kubevirt/kubevirt/releases/download/${KUBEVIRT_VERSION}/kubevirt-operator.yaml
kubectl apply -f https://github.com/kubevirt/kubevirt/releases/download/${KUBEVIRT_VERSION}/kubevirt-cr.yaml
# single node: one replica of each control-plane component is enough
kubectl -n kubevirt patch kubevirt kubevirt --type merge -p '{"spec":{"infra":{"replicas":1}}}'
kubectl -n kubevirt wait kv kubevirt --for condition=Available --timeout=10m

kubectl apply --server-side -f https://github.com/kubevirt/containerized-data-importer/releases/download/${CDI_VERSION}/cdi-operator.yaml
kubectl apply --server-side -f https://github.com/kubevirt/containerized-data-importer/releases/download/${CDI_VERSION}/cdi-cr.yaml
kubectl patch cdi cdi --type merge -p '{"spec":{"config":{"featureGates":["HonorWaitForFirstConsumer"],"scratchSpaceStorageClass":"local-path"}}}'
kubectl wait cdi cdi --for condition=Available --timeout=5m
```

No KubeVirt feature gates are needed for importing, cloning and booting DataVolumes. On a
dedicated VM node, also tolerate your taint in the KubeVirt CR (`spec.workloads.nodePlacement`)
and the CDI CR (`spec.workload`), or the image import and the first bind of each root disk land
on another node and the VM never schedules.

`scripts/local-kubevirt-up.sh` does all of the above for the local k3d cluster (version
selection, KVM detection, the patches below, and a smoke test).

**Storage.** The VM root disks are CDI DataVolumes on `vmController.vmStorageClass`
(default `local-path`).

Every DataVolume the chart and the controller create names **both** its access modes and
`volumeMode: Filesystem` explicitly, and never lets CDI infer them from the target class's
StorageProfile. Keep doing that if you write your own, because inference is storage-dependent
and fails in opposite directions: `local-path` has no capabilities entry so there is nothing to
infer, while a real CSI usually *does* have one and resolves to `Block` — and a Block root disk
cannot be imported on a node running SELinux with the importer's capabilities dropped
(`blockdev: cannot open /dev/cdi-block-volume: Permission denied`). Because the chart names them,
no `kubectl patch storageprofile` is required on any class.

With `local-path`:

- clones are host-assisted full copies (no snapshots), and volumes carry a
  `kubernetes.io/hostname` affinity, so a VM can only mount its disk on the node that created
  it — **set `vmController.nodeSelector` on any multi-node cluster**, or a VM scheduled
  elsewhere will never bind its root disk.

With a CSI whose volumes attach on any node (Longhorn, Ceph, most cloud disks) that pinning is
**not** needed — it is a property of node-local storage, not of the VM tier. Leave
`vmController.nodeSelector` empty and let the scheduler place VMs, so VM and container workloads
draw on one capacity pool. KubeVirt decides per node whether VMs can run there at all: check
allocatable `devices.kubevirt.io/kvm`, **not** the `kubevirt.io/schedulable` label, which only
tracks whether virt-handler is healthy and is true even on nodes with no usable virtualisation.

Either way, set CDI's `scratchSpaceStorageClass` to the same class (done above). If your cluster
has several default StorageClasses, every VM-related object must name its class.

**Network.** The workspace NetworkPolicy must actually be enforced by your CNI. Calico,
Cilium, OVN-Kubernetes and Antrea enforce natively; **k3s** enforces through its embedded
kube-router controller (ingress and egress) unless you started it with
`--disable-network-policy`; Flannel alone does not.

### Chart values

```yaml
vm:
  mode: same-cluster
  lifecycleAuthSecretName: srw-vm-lifecycle-hmac   # see below
  preflight:
    enabled: true          # pre-install/upgrade hook: fails when the CRDs are missing

vmController:
  image:
    tag: <release or sha tag>
  defaultVmImage: ghcr.io/superhuman-remote-worker/srw-agent-vm-base:<tag>
  defaultCpu: 4
  defaultMemory: 8Gi
  maxConcurrentVms: 4
  vmStorageClass: local-path
  vmDiskSize: 20Gi
  nodeSelector: {}         # mandatory on multi-node clusters ONLY with node-local storage
                           # (e.g. local-path): {srw.io/vm-node: "true"}. Leave empty on a CSI.
  tolerations: []          #   and the matching toleration for your taint
  goldenImage:
    enabled: true          # import the base image once, clone per VM

agent:
  tailscale:
    enabled: false         # the mesh belongs to the cross-cluster topology
```

Two Secrets must exist in the release namespace:

- **`<release>-vm-ssh-key`** with `ssh-privatekey` and `ssh-publickey` — the key the
  platform uses to reach every workspace. The chart mounts the private half into the
  orchestrator and agents and injects the public half into each VM. `scripts/local-dev-up.sh`
  mints it locally; in production provide it via `secrets.existingVmSshKeySecret` or
  `externalSecrets.vmSshKeyVaultPath`. When `sshGateway.enabled`, this Secret must carry a
  third key, `user-ca.pub` — see [SSH gateway](#ssh-gateway) below.
- **`vm.lifecycleAuthSecretName`** with key `VM_LIFECYCLE_HMAC_SECRET` (≥ 32 random bytes,
  e.g. `python3 -c 'import secrets; print(secrets.token_hex(32))'`). The orchestrator and the
  controller share it to sign lifecycle requests, and the controller derives each VM's guest
  token from it. Keep it separate from the application Secret.

Pin `vmController.defaultVmImage` to a published tag. The default points at the tag that
matches the chart's `appVersion`, which exists only for released charts.

### Container startup stage rollout

`orchestrator.containerStartupStageAuthority.enabled` defaults to `true`
(`CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED`). It admits version-1 container
startup receipts for Jobs and stateless Sessions. Scheduling waits do not spend
readiness, image-pull or SSH budgets. The exact Pod's scheduling transition starts
immutable budgets; authenticated Ready settles the receipt. An expired budget
leaves an attention state with normal Cancel/End controls. A Job's workspace
that ran out of time is replaced on the same volume without a person, at most
`workspace.startRetries` times (default `2`) per start of the Job; after that
the Job waits in attention for a Resume or a Cancel. A Job whose workspace
container exits on its own before its first Ready gets that attention at once,
with the exit code (`container_exited`); a container the cluster stopped
(for example `OOMKilled`, an evicted Pod or `ContainerStatusUnknown`) still waits for the budget. A Job's execution
deadline remains independent and can cancel it while it waits for capacity.

The capable application and migrations `0309`/`0310` shipped in v0.0.29. An
installation on v0.0.29 or later can take the default as is. Upgrading from
v0.0.28 or older, deploy the new version with this value set to `false` first.
Before enabling it in a separate rollout, verify that every pre-bridge
orchestrator Pod UID and process is gone, including detached Job workspace
creators and Session creation callbacks. Ready replica counts, dispatcher drain
and lease expiry alone do not prove those older writers have stopped. The chart
replaces orchestrator Pods on either switch transition even without Reloader;
that checksum does not replace the pre-activation absence check.

Turning the switch off stops new adoption while existing version-1 receipts
continue. After activation, roll back only to a version-1-capable bridge image.
Existing settled receipts with an unfinished Job remain held for normal Cancel;
the new observer does not reopen them or issue a second Pod create.

Stateless Session workspace upgrades (`virtual`/`none` → container) need this
value on: without it a Pod that never becomes Ready has no terminal state, so
`/connection` doesn't offer the upgrade and a request answers 409. Both are on
by default; keep them on together. `agent.stateless.enabled: false` keeps
every Session pinned.
Stateless Sessions upgrade to a VM by moving to a dedicated agent, so keep
pinned agent provisioning (the warm pool or fresh Pods) available when
`agent.stateless.enabled` is on. In production, turn stateless Sessions on
only after both upgrade slices (container and VM) have landed and startup
tracking is on.

### Durable VM workspace recovery rollout

VM startup uses separate clocks for disk preparation, placement and guest boot.
`orchestrator.vmProvisioning.rootdiskStallTimeoutSeconds` defaults to `2700`
(`VM_ROOTDISK_STALL_TIMEOUT_S`). It measures active disk preparation without
forward progress; dependency/placement waits pause that clock. A stalled disk or
unverifiable phase produces a visible attention message and retains the disk.
The existing `VM_PROVISION_TIMEOUT_S` boot budget (default `600`) begins only
after the first authenticated observation of the exact guest VMI as Running.
Initialization keeps its separate deadline. Roll out the phase-aware controller
before the orchestrator; older controller responses cannot authorize a boot
timeout cleanup. Phase observations never bypass SSH or initialization checks.

`orchestrator.vmProvisioning.creationRetryEnabled` defaults to `false`
(`VM_CREATION_RETRY_ENABLED`). It admits new Job VM creates through durable
configuration resolution, fenced creation effects, and a separate SSH/init Ready
release. Existing operations keep reconciling when admission is disabled.
Migration `0260_vm_creation_ready_release.sql` and a deployed controller with
the complete creation and cleanup contract are required. Current controller
source advertises `creation_retry_protocol: 1`; verify the deployed image and
its compatibility before activation. Keep this switch off until the source,
attachment, cancellation and live acceptance gates in the failed-creation retry
plan have passed.

For an existing compatible durable-creation deployment, roll out unused-grant
acknowledgement in this order: apply migrations `0284` and `0285` and upgrade
all orchestrators that accept the new authority operation while pinning
`vmController.image.tag` to the currently deployed compatible controller image;
then upgrade the controller image. The chart renders the controller image
independently in `helm/templates/vm-controller/deployment.yaml`; this protocol
needs no new chart flag. An older controller ignores the extra receipt in a
successful grant. A newer controller talking to an older orchestrator cannot
surrender a grant and must retain its uncertain effect. This sequence applies
to the unused-grant extension; the phase-aware-controller prerequisite above
still applies when introducing that earlier recovery contract.

Only the handler that received a winning grant can acknowledge that it refused
before entering a create method. Its exact private receipt settles that effect
as `not_attempted`. An absent Kubernetes object, an old grant without a receipt,
a lost winning response, and any create method already entered remain uncertain
and held. An acknowledged grant does not itself release capacity: cancellation
still follows the normal exact source, disk, attachment and physical-absence
disposition before releasing the reservation.

Retained-disk restarts can opt into the closed single-NIC NoCloud DHCP profile
with `vmController.networkProfile.enabled: true` and an explicit
`vmController.networkProfile.imageAllowlist` of full `repository@sha256:<digest>`
image references. Both settings default to disabled/empty and are sent to the
controller and orchestrator as `VM_NETWORK_PROFILE_ENABLED` and
`VM_NETWORK_PROFILE_IMAGE_ALLOWLIST` (a comma-separated list). Only admit clean
images whose `enp1s0` network behavior has been verified. Prepared VM artifacts
need their own exact compatible provenance and are held by this initial policy.
New profile selection also requires same-cluster mode and
`orchestrator.vmProvisioning.creationRetryEnabled: true`; the legacy direct
create path cannot select it. The disposable recovery gate reads its explicit
image from `vmController.defaultVmImage`, which must be the exact allowlisted
digest when the profile is enabled.

A selected profile is frozen in creation intent and inherited by retries, idle
wakes and retained workspace handoffs even if new admission is later disabled.
Reuse also requires authenticated first-boot evidence of the effective
name-only DHCP rule and current guest network identity. Existing Job disks without
that immutable profile and proof remain warm at idle release and enter a visible
recoverable hold on retained successor admission, regardless of the fresh
admission switch. The setting does not migrate or edit their guest configuration.

Pinned Sessions using durable same-cluster creation and resource enforcement
select the profile for fresh, unprepared allowlisted images. Readiness and wake
check the frozen creation source and exact disk, VM, VMI, launcher and network
receipt; Session receipt reuse also checks the interface MAC. A qualified Session
disk keeps its original image/profile when the admission flag or allowlist
changes. Missing or mismatched evidence holds its wake. Unprofiled historical
Session disks are held when the profile is enabled; with it disabled, their
existing legacy behavior is preserved. Before enabling this profile for retained
Session workspaces, verify the exact guest image and a same-PVC restart with a
changed VMI UID and MAC. Prepared images need separate qualification.

Durable recovery is installed reader-first. Its database records, job projection,
Retry/Cancel controls, disk retention pins and cleanup guards remain active even
when automatic recovery is disabled. The automatic reconciler and replacement
adoption are separate default-off gates:

```yaml
orchestrator:
  vmWorkspaceRecovery:
    enabled: false
    replacementEnabled: false
    deadlineSeconds: 900
    maxGlobalProbes: 4
    maxProbesPerNode: 1
    claimTtlSeconds: 30
    permitTtlSeconds: 30
    externalCallTimeoutSeconds: 10
```

Roll out schema and hold-aware server/cleanup code first. Next roll out workers
that understand the version-1 `hold_committed` receipt and drain every older
stateless worker that treats an arbitrary HTTP 409 as an ordinary failed attempt.
Verify the controller exposes version-1 signed recovery observations and durable
pin reconciliation before setting `enabled: true`. Do not downgrade to a server,
worker or controller that is unaware of unresolved recovery holds.

Keep `replacementEnabled: false` until the exact application, controller and
guest-image revisions pass the retained-disk gate. The gate requires a real
Kubernetes/KubeVirt/CDI/Longhorn substrate, exact stop receipts, pinned guest
identity, network qualification, and the same PVC marker/checkpoint after a
replacement. It creates and owns its disposable cluster; its default preflight
mode is read-only:

```bash
PYTHONPATH=src python scripts/vm-workspace-recovery-k3d-gate.py --preflight \
  --values-file /path/to/disposable-values.yaml \
  --guest-image registry.example/srw-vm@sha256:<digest> \
  --container-engine docker

PYTHONPATH=src python scripts/vm-workspace-recovery-k3d-gate.py --run \
  --cluster-name srw-vm-recovery-gate-$(date +%s) \
  --values-file /path/to/disposable-values.yaml \
  --guest-image registry.example/srw-vm@sha256:<digest> \
  --container-engine docker \
  --evidence-output ./vm-recovery-evidence.json
```

The default scenario driver and in-image adapter are source controlled. The gate
currently requires Docker because it compares platform-pruned archive config IDs
with containerd and deployed Pod image IDs; setting `CONTAINER_ENGINE=podman`
produces an explicit preflight skip. Missing KVM/vhost/tun, active iSCSI,
`longhornctl`, tools, values, or the immutable guest digest prints `SKIPPED`
before any cluster command. A created cluster must also pass Longhorn's node
preflight plus manager/CSI, node readiness, and a real RWO write/recreate/read
probe before the application scenario starts.
Successful command execution is insufficient: the gate prints `PASS` only after
it validates live substrate plus API/database evidence for response loss, leader
overlap, slow boot, deadline pause, forced deletion, missing stop evidence, and
marker/checkpoint/PVC survival. The cluster is deleted on success and failure;
`--keep-on-failure` is the explicit diagnostic exception.

`orchestrator.vmJobCancelRetention.enabled` defaults to false and renders
`VM_JOB_CANCEL_RETENTION_ENABLED`. It admits new compute-only retention authority
for exactly scoped cancelled stateless VM Jobs, including never-Ready Jobs and,
with migration `0340_vm_job_ready_cancel_retention.sql`, initial Jobs with durable
Ready history. Admission requires the exact current creation, compute reservation
and disk custody; an unissued purge request can be superseded only with proof
that it had no physical effects. Disabled admission or missing schema holds new
candidates rather than selecting disk purge. Persisted retention guards, exact
retries, settlement and separately authorized permanent Delete remain active.
Historical, already admitted ordinary purge requests retain their exact replay
contract; upgrading cannot recover data already purged.

With VM workspace recovery disabled, an exactly bound VM Worker attempt is held
when its executor is lost after bundle authorization. The interrupted command
is not requeued. Cancel remains available and preserves the disk through the
retention checks above. The hold survives Cancel: stopping compute does not
establish the interrupted command's outcome, and Resume remains blocked. This
change adds no automatic replay or command-disposition repair.

Migration `0339_vm_job_retained_resume.sql` and matching server/controller code
add explicit owner **Resume** for this retained Cancel lineage. Resume keeps the
same Job and PVC, preserves the frozen image/configuration, and admits a fresh
VM generation only after the preceding cleanup has settled and released its
compute reservation. The gate must be enabled to admit a new continuation;
already admitted work remains protected and can reconcile after it is disabled.
The retained data remains on the original PVC. Stopping compute through this
path does not create an S3 disk snapshot or a separate backup.

Each resumed VM must settle its own terminal cleanup before another Resume.
A Ready VM requires authenticated process retirement and physical stop proof;
a never-Ready VM uses the separate pre-SSH stop checks. A failed creation that
provably issued no VM can settle without inventing a VM stop receipt. An issued
or uncertain creation stays held until its actual outcome is established,
including any reservation that still accounts for possible compute.

For an initial Ready Cancel, missing or failed SSH retirement can use a distinct
positive-stop proof bound to the committed retention authority. It halts the
exact VM and requires complete terminated-container evidence before releasing
the finalizer, then verifies the original signed stop and retained disk before
releasing the compute reservation. A missing or partial proof leaves cleanup
pending and compute accounted for.

**Cancel** retains the protected disk. Explicit permanent **Delete** first
settles the current continuation, then authorizes deletion of that exact disk
using the complete retained history. This also applies when the latest Resume
failed before creating a VM: its no-effect result and the preceding physical
disk custody must both be proved. A timeout or absent API response is not proof
that cleanup completed; use the existing controls and reported pending state.

Publish with the effective gate false. Enable only after the schema and
retention-aware Controller/Core/Agent versions are installed, preservation and
Delete acceptance is qualified, and every old controller/transport consumer and
cleanup Core/worker actor has physically stopped. A single new controller response or
Ready Deployment does not prove that boundary. Both enabling and disabling roll
Core and stateless worker Pods through template checksums. Disabling stops new
admissions only after old enabled actors exit; it does not undo admitted work or
permit rollback to actors that cannot recognize retained authority.

The separate A1 retained-disk Resume adapter is disabled by default at
`orchestrator.vmRetainedResumeAcceptanceGate.enabled`. On an exclusively owned
disposable cluster, enable it together with same-cluster VM mode, durable
creation retries, the remote operation protocol, retained rootdisks, and the
network profile's explicit immutable image allowlist. Run
`scripts/vm-retained-resume-gate.py --help` for its exact context, cluster UID,
Job, dedicated owner (display name `A1 retained Resume gate <run-id>`), PVC,
provider Pod and private-output inputs. The wrapper installs a
run-owned temporary VM-count ResourceQuota only after the predecessor's
production cleanup settles; it removes that exact quota after the owner Resume
has joined a rejected VM effect. The application service account receives no
quota write permission. The adapter refuses any unrelated runnable worker
batch, so older queued work must be resolved through normal owner controls
before enabling the real worker pool. The provider holds `job_complete` until
the gate captures the actual worker and re-reads the retained sentinel over
pinned SSH; normal terminal cleanup may then remove the VM. Its local-path
result proves a retained
PVC and real worker flow; it is distinct from the Longhorn durability gate.

For a fresh isolated A1 run, `scripts/vm-retained-resume-fixture.py` creates the
dedicated paused Job through the ordinary PostgreSQL Job writer, freezes its
Expert/model and VM image in the execution snapshot, and calls the real VM
creation preflight. It waits for authenticated first-boot Ready, network-profile
proof, and the bound PVC/PV before returning the Job, owner, and PVC UIDs needed
by the acceptance wrapper. The fixture command requires the default-off gate
flag, an empty Job database, an owned namespace and provider model, and exact
cluster, orchestrator Pod, and image identities. It grants no worker lease.
It seeds or verifies the run-owned provider endpoint/model through normal
database writers, passing the provider inference key only through private stdin.
Keep the worker deployment at zero replicas until this fixture and the
acceptance wrapper's queue isolation checks have passed.

### Verify

```bash
kubectl get nodes -l kubevirt.io/schedulable=true
kubectl get pods -l app.kubernetes.io/component=vm-controller
```

## SSH gateway

`sshGateway.enabled` adds a component that lets a user `ssh s-<handle>@<sshGateway.hostname>`
straight into their session workspace. It runs the orchestrator image with a different command
(`uvicorn orchestrator.ssh_gateway:create_app --factory`), authenticates the user's own public key, and mints
a short-lived certificate for the inner hop to the workspace. It is off by default.

### Three Secrets, three places

The chart never generates key material. A template-time `genPrivateKey` guarded by `lookup`
silently returns empty under `helm template` and `--dry-run`, which would rotate the host key on
every Argo sync and break every user's `known_hosts`.

```bash
# Ed25519 ONLY. services/ssh_gateway_config._require_ed25519_host_key raises on any
# other algorithm at load_config, so an RSA host key means the gateway will not start:
# a server's advertised host-key algorithms come straight from the loaded key material,
# and an RSA key drags in legacy SHA-1 ssh-rsa.
ssh-keygen -t ed25519 -N "" -C srw-ssh-gateway -f ./ssh_host_ed25519_key
ssh-keygen -t ed25519 -N "" -C srw-user-ca      -f ./user-ca

kubectl -n <ns> create secret generic srw-ssh-gateway-hostkey \
  --from-file=ssh_host_ed25519_key --from-file=ssh_host_ed25519_key.pub
kubectl -n <ns> create secret generic srw-ssh-gateway-ca \
  --from-file=user-ca --from-file=user-ca.pub
```

1. **`sshGateway.hostKeySecret`** — one entry per name in `sshGateway.hostKeyNames`, and **both
   halves of each**. The private half is mounted into the gateway
   (`SSH_GATEWAY_HOST_KEYS`); only the `.pub` half is mounted into the
   **orchestrator** and verifying pinned **agents** (`SSH_GATEWAY_PUBLIC_HOST_KEYS`).
   The orchestrator serves `GET /api/ssh/host-keys`; both it and the agents verify
   signed native first-use notices. Agents never receive the gateway private keys.
   Both variables are
   rendered from that one `hostKeyNames` list, because when the served and published key sets
   drift a client sees a host-key mismatch indistinguishable from an active MITM. Omit the
   `.pub` halves and the orchestrator pod will not start — deliberately, because the
   alternative is publishing an empty key list forever while every client silently degrades to
   trust-on-first-use.
2. **`sshGateway.userCaSecret`** — key `user-ca`, the private CA half the gateway signs
   inner-hop certificates with.
3. **`user-ca.pub` inside the `vm-ssh-key` Secret.** This one is easy to miss and nothing else
   catches it. `container_provisioner` projects `user-ca.pub` out of the Secret named by
   `WORKSPACE_SSH_SECRET` (i.e. `vm-ssh-key`) into every workspace pod, where the entrypoint
   installs it as sshd's `TrustedUserCAKeys`. It does **not** travel through
   `sshGateway.userCaSecret`. Without it the pod starts fine (the projection is `optional`),
   the entrypoint skips the write, and every attach ends in `PermissionDenied` — fail-closed,
   but the whole feature inert.

   There are four ways that Secret gets filled, and the fix differs for each:

   | Supply path | What to do |
   |---|---|
   | `externalSecrets.vmSshKeyVaultPath` (layout A, `dataFrom: extract`) | the chart adds a `data:` entry alongside the bundle pull; put `SSH_GATEWAY_USER_CA_PUBLIC_KEY` in the bundle at `externalSecrets.vaultPath`. (ESO permits `data` next to `dataFrom`, and `data` wins on conflict.) There is no value that drops that entry: it renders whenever `sshGateway.enabled`, so a layout A bundle that already carries its own `user-ca.pub` must **still** have `SSH_GATEWAY_USER_CA_PUBLIC_KEY` at `externalSecrets.vaultPath` or ESO fails the whole `vm-ssh-key` sync. |
   | `externalSecrets.vaultPath` (layout B, the default) | the chart adds `secretKey: user-ca.pub`; put `SSH_GATEWAY_USER_CA_PUBLIC_KEY` in the same bundle. |
   | `secrets.existingVmSshKeySecret` | the chart renders no template here at all. Add the key yourself: `kubectl -n <ns> patch secret <name> -p "{\"data\":{\"user-ca.pub\":\"$(base64 -w0 user-ca.pub)\"}}"` |
   | `scripts/local-dev-up.sh` (k3d) | the script creates `srw-vm-ssh-key` with two keys only. Patch the third in with the same command before enabling the gateway. |

   Both ESO entries render **only** when `sshGateway.enabled`: ESO fails the whole
   ExternalSecret sync when a `data` entry names a property the bundle lacks, and an ungated
   entry would break `vm-ssh-key` — the key the platform reaches every workspace with — for
   every install that never asked for an ssh-gateway.

   Verify it by reading the projected file inside a running workspace pod, not by inspecting
   the template:

   ```bash
   kubectl -n <ns> exec deploy/<workspace-pod> -- cat /etc/ssh/srw_user_ca.pub
   ```

### Required values

When upgrading native first-use support, roll out verifying agents with their
public-key mounts first, then the orchestrator relay, and the gateway last.
Check `native_workspace_first_use1: true` in the agent's `/ready` capabilities.
An ordinary pinned target without that capability cannot acknowledge native
use; the new gateway closes its channel if acknowledgement fails. This does
not start a model turn or authorize workspace cleanup.

Use the matching chart to configure the agent public-key projection. Updating
only the image under an older chart keeps the orchestrator running, but leaves
that projection unavailable and new agents unable to advertise this capability.

During the staged upgrade, pin the gateway's previous immutable image with
`sshGateway.image` while installing the new orchestrator relay/provisioner and
agent image. This override is a complete image descriptor, for example:

```yaml
sshGateway:
  image:
    repository: ghcr.io/superhuman-remote-worker/srw-orchestrator
    digest: sha256:<previous-gateway-digest>
    pullPolicy: IfNotPresent
```

Once every target agent has its verification keys and advertises the capability,
set `sshGateway.image: null` to move the gateway onto `image.orchestrator`.
The default is null, so existing installs continue sharing the orchestrator pin.

For key rotation, configure both old and new public keys on all verifying
participants before changing the gateway signer. Retain the old public key
through the 30-second proof lifetime plus the five-second clock allowance after
its last use. Check that running participants have received the new set before
removing it.
Recycle existing agent Pods when the configured key-name list changes; their
environment and selected Secret items were fixed when they were created.

| Value | Why it has no default |
|---|---|
| `allowedOrigins` | an empty list accepts cross-site WebSocket handshakes; `load_config` refuses to boot |
| `trustedProxies` | unset behind an ingress, every WSS client presents the *ingress's* address, so all of them share one source's 16-slot concurrency bucket and the seventeenth concurrent user is refused. Set it to cover **every** proxy hop in front of the gateway — the ingress *and* anything ahead of it (a Cloudflare Tunnel connector runs as an in-cluster pod and the ingress appends *its* address, not the client's); the gateway walks `X-Forwarded-For` right-to-left past trusted entries, so a CIDR covering the chain yields the real client at any depth. Use the literal `none` when nothing proxies the gateway. Both possible defaults are wrong |
| `hostKeySecret`, `userCaSecret` | operator-provided; see above |
| `sessionRouter.jwtSecret` **or** `sessionRouter.jwtSecretName` | `SESSION_JWT_SECRET` is the HMAC key the gateway verifies the attach token the orchestrator minted. With neither set, no Secret is rendered, the gateway's `secretKeyRef` (`optional: true`) resolves to nothing, and `load_config` refuses to boot — a crash-loop, not a render error. Set `jwtSecret` for the chart-rendered Secret (layout A) or `jwtSecretName` for one you own (layout B) |
| `tcp.allowedClientCIDRs` | required when `tcp.enabled`: an unscoped SSH LoadBalancer is not a supported default |
| `tcp.port` | has a default (2222) but is range-checked: the gateway runs as uid 999 with all capabilities dropped, so anything below 1024 never binds and `/healthz` answers 503 forever |

The chart `fail`s at render time on each of these rather than shipping a pod that crash-loops.

The gateway's NetworkPolicy admits the ingress controller from the namespace `traefik`. K3s runs
its bundled Traefik in `kube-system`, so set
`sshGateway.networkPolicy.edgeNamespaceSelector.matchLabels` to
`kubernetes.io/metadata.name: kube-system` there.

### Doors

`/api/ssh/attach` (the WSS transport) rides the existing API ingress at Traefik
`router.priority: 130`, as `pathType: Exact`. Exact is load-bearing, not tidiness: Traefik renders
`Prefix` as `PathPrefix()`, a raw string prefix, and the explicit priority beats the `/api` rule —
so `Prefix` here would route `POST /api/ssh/attach-token` to the gateway too and 404 every attempt
to mint a token. Both `/api/ssh/attach-token` and `/api/ssh/host-keys` stay on the orchestrator.
The raw TCP listener
always runs inside the pod on `tcp.port` (`/healthz` reports 503 while its accept loop is down)
and the ClusterIP Service always carries it, so a port-forward works with `tcp.enabled: false`;
`tcp.enabled` only adds the MetalLB LoadBalancer. Set `tcp.externalTrafficPolicy: Local` if you
want the NetworkPolicy's ipBlock rules and the per-source connection bucket to see real client
addresses — `Cluster` SNATs every client to a node IP and collapses them into one source.

### Behind a CDN or tunnel (Cloudflare Tunnel, etc.)

The Ingress above is only half the path when something other than Traefik terminates the public
hostname. Verified end to end on the dev deployment 2026-09-02; each of these cost a debugging round.

1. **The CDN must be told to route `/api/ssh/attach` to Traefik.** If it forwards `api.<domain>`
   straight to the orchestrator Service — a very normal setup, since every *other* `/api` route
   belongs there — then Traefik, and therefore this Ingress, is never consulted. The attach lands on
   the orchestrator's ASGI app, which has no route for it, and every client gets a bare rejection
   with **nothing in the gateway pod's log**, indistinguishable from an auth failure. Add a
   CDN-side rule for exactly `^/api/ssh/attach$`, ahead of the catch-all, and **anchor it**:
   swallowing `/api/ssh/attach-token` kills the feature one layer further in.

2. **Send it to Traefik's TLS entrypoint, not port 80.** With `ingress.tls.enabled` this Ingress
   carries `router.entrypoints: websecure`, so no router for it exists on `web`. Port 80 returns
   Traefik's own 404 while the config looks entirely correct.

3. **Tell the three 404s apart by body, not status.** They come from three different components:

   | Body | Length | Who answered | Meaning |
   |---|---|---|---|
   | `{"detail":"Not Found"}` | 22 B, JSON | FastAPI — the orchestrator | the CDN never handed off to Traefik (step 1) |
   | `404 page not found` | 19 B, plain | Traefik | no router matched: host, path, or **entrypoint** (step 2) |
   | `Not Found` | 9 B, plain | the gateway itself | **routing is correct** — this is the right answer to a non-WebSocket GET |

4. **Probe with `--http1.1`.** A `curl` upgrade probe that negotiates HTTP/2 returns 404 and looks
   exactly like the CDN stripping the upgrade; the classic `Upgrade:` handshake does not exist in
   h2. Over HTTP/1.1 a *successful* upgrade presents as curl hanging on 101, not as a 200.

5. Many tunnel daemons do not hot-reload their config — restart the daemon after editing it.

### Concurrency

The gateway's caps are `GatewayConfig` dataclass defaults with no environment lever, so there is
deliberately no chart value for them. **Per gateway pod:** 64 concurrent SSH connections, 16 per
source, 12 channels per connection, 4 attachments per workspace. The pre-auth slot is held for a
connection's whole life, so despite the name these are session limits, not startup limits.
`SshTcpListener` is AF_INET only — it does not bind IPv6.

None of those numbers is fleet-wide. `GatewayLimiter` is constructed once per process with no
shared store, and the WSS ingress has no session affinity, so **`sshGateway.replicas` multiplies
every one of them** — including `max_attachments_per_workspace`, which bounds how many people can
be attached to a single workspace at once. That is a security cap, not a capacity cap, and
`replicas: 2` doubles it to 8 with nothing in the chart or the logs saying so. `replicas: 1` is
load-bearing; raise it only with that understood.

Then create a job with the VM backend (Cockpit → Create → workspace: VM, or
`"workspace": {"backend": "vm"}` in the API call) and watch:

```bash
kubectl get vm,vmi,dv             # the VM reaches Running, the DataVolume Succeeded
kubectl get pod -l srw.io/component=agent-workspace -o wide
```

The job's VM context should show `ssh_ready_source: provisioner_probe` once the orchestrator
has proven SSH to the VM's pod IP. Inside the job, `sudo apt-get install -y <pkg>` raises an
approval request in the cockpit; approve it and the command runs.

### Troubleshooting

| Symptom | Cause |
|---|---|
| `helm install` fails in the `vm-preflight` hook | KubeVirt/CDI CRDs not installed; install the operators first |
| VMI stuck in `Scheduling` | no node with `kubevirt.io/schedulable=true` that matches `nodeSelector`/tolerations, or `devices.kubevirt.io/kvm` missing (no KVM) |
| DataVolume `Pending` forever | WaitForFirstConsumer with no consumer — normal until the VM starts; for a standalone DataVolume add the `cdi.kubevirt.io/storage.bind.immediate.requested: "true"` annotation |
| DataVolume stuck in `ImportScheduled` | CDI has no scratch space: set `scratchSpaceStorageClass` |
| `UnrecognizedProvisioner` on the StorageProfile | normal for `local-path`; the chart names access modes and volume mode explicitly, so nothing needs to be inferred |
| importer dies with `blockdev: cannot open /dev/cdi-block-volume: Permission denied` | the DataVolume left `volumeMode` unset and CDI inferred `Block` from the class's StorageProfile. The importer runs unprivileged with capabilities dropped and cannot open a raw device on an SELinux-enforcing node. Name `volumeMode: Filesystem` on the DataVolume |
| VM `Stopped` after the guest powered off | KubeVirt does not restart a voluntary shutdown. Orchestrator recovery requires a supported, enabled and qualified path; retained data may remain held pending recovery. Inspect the Job's recovery status and follow the [VM recovery guide](../docs/vm-workspace-recovery.md) before changing or deleting its disk |
| `sudo` inside the VM is denied with "orchestrator unreachable" | the guest daemon cannot reach the orchestrator Service on 8085 — check the workspace NetworkPolicy and that `vm.mode` is `same-cluster` |
| the agent logs `the final git push did NOT land` and the job's Gitea repo stays at "Initial commit" | the workspace was handed a remote it cannot authenticate. The orchestrator logs `Dispatch: repository transport for job …` at every dispatch: it must name an `ssh://srw-repo-…` alias with `1 managed credential(s)`; a plain `http://…` with `0 managed credential(s)` means the job row reached dispatch without `repo_name` or the managed repository authority could not be proven (a `No managed repository authority for job …` warning precedes it) |
| the job page reports the IDE as `unavailable: code-server is not running on the live VM` | expected: the VM image ships `code-server.service` disabled and the live-VM IDE is not wired yet; the snapshot-based IDE still works after the job ends |
| the orchestrator logs `VM controller rejected delete … persistentvolumeclaims … is forbidden` after a job completes | a chart older than 2026-08-25 granted the controller only `get,list` on PersistentVolumeClaims; the captured teardown deletes the exact rootdisk PVC by UID and needs `delete`. Upgrade the chart |
| `srw-vmi-metering` / `srw-storage-metering` crash-loop with `configuration is invalid` or post to an empty URL | a chart older than 2026-08-25 rendered the same-cluster collectors' orchestrator URL as `""` and `maxSnapshotBytes` as `6.7108864e+07`; upgrade the chart |
| the orchestrator logs `Infrastructure metering collection requested but capabilities are incomplete (vm/claim-requested durable source shadow activation)` and every collector gets `503` on `/v1/tickets` | a Helm shadow gate (`vmShadowEnabled`, `vmPvcShadowEnabled`) is on before the durable activation row is in `shadow`. Order: inventory gates on → fleet-admin `…/compute-activation/workspace_vm/shadow` and `…/storage-source-activation/vm/claim-requested/shadow` → shadow gates on |
| `POST …/compute-activation/workspace_vm/schedule` answers `409 … requires a fresh item-for-item shadow snapshot` while VMs are running, or `500 … scheduling failed` | metering-engine limits fixed after 2026-08-25 (VMI shadow comparisons; initial authority on a recovery epoch) — upgrade the orchestrator; on an older release the class can only be scheduled with no VM in the last relist snapshot |

### Metering the VM tier

VM compute and root-disk storage are metered by two extra collectors that the chart
renders only in `same-cluster` mode. They are dark-launched: inventory and shadow
evidence first, publication never before a fleet-admin activation boundary.

```yaml
infrastructureMetering:
  collectorEnabled: true              # mandatory master (also runs the Pod collector)
  shadowEnabled: true
  stableClusterId: my-cluster
  vmInventoryEnabled: true            # VMI collector
  vmShadowEnabled: true               # only after the durable row is in shadow — see below
  vmIngestionSecretName: srw-infra-metering-vmi-ingestion
  vmPvcInventoryEnabled: true         # root-disk PVC collector
  vmPvcShadowEnabled: true
  vmStorageIngestionSecretName: srw-infra-metering-vm-storage-ingestion
  networkPolicy:
    enabled: true                     # or allowUnrestrictedEgress: true on a dev cluster
    apiServerCidrs: ["10.43.0.1/32"]
```

`vmStableClusterId` and `vmNamespace` default to the release's own values in this mode.
The two ingestion Secrets hold `INFRASTRUCTURE_METERING_VMI_INGESTION_KEY` and
`INFRASTRUCTURE_METERING_VM_STORAGE_INGESTION_KEY` (≥ 32 random bytes each) and must be
distinct from each other, from the application Secret and from the chart-managed
`<release>-infra-ingestion`. Leave `pvcInventoryEnabled` off: the release namespace holds the
root-disk PVCs and inventorying them twice is refused at render time.

Enable in this order, rolling the orchestrator between steps: inventory gates on → as a
fleet admin `POST /api/admin/usage/v2/compute-activation/workspace_vm/shadow` and
`POST /api/admin/usage/v2/storage-source-activation/vm/claim-requested/shadow` → shadow gates
on. Evidence lands in `compute_shadow_observations` (one row per VMI per relist,
`owner_kind=job|thread`) and `storage_shadow_observations` (`vm_rootdisk_claim`); evidence
is written at relist time (`relistIntervalSeconds`, default 300 s), so a VM shorter than
that may not be observed. Durable intervals require scheduling the class for a future UTC
midnight; nothing is backfilled.

### Network isolation

Same-cluster VMs are covered by the **same NetworkPolicy** as workspace
containers (`workspace.networkPolicy.enabled`, default `true`). KubeVirt
propagates labels from `VMI.spec.template.metadata.labels` to the
virt-launcher pod, so a single `podSelector` on
`srw.io/component: agent-workspace` matches both pod and VM workspaces.
Disabling the flag removes the policy for both — there is no separate
VM-only toggle.

The unified policy enforces:

- **Ingress**: SSH/CDP only from the agent, IDE only from the orchestrator
  / Traefik.
- **Egress** on the `internet-only` and `home-allowed` tiers: DNS, TCP
  22/80/443, Tailscale (UDP/41641 + UDP/3478), in-cluster services. No general
  internet beyond HTTP/S + SSH (SSH is needed for git clone of SSH-auth
  repository datasources). The `no-internet` tier keeps the in-cluster rules
  and resolves names only through the cluster resolver.
- **VM↔VM and container↔container lateral isolation**: the policy does not
  list the workspace label as an allowed source.

**CNI requirement.** NetworkPolicy on KubeVirt VMs is only enforced by CNIs
that implement the standard policy resource on virt-launcher pods:

| CNI                | NetworkPolicy enforced? |
|--------------------|-------------------------|
| Calico             | yes                     |
| Cilium             | yes                     |
| OVN-Kubernetes     | yes                     |
| Antrea             | yes                     |
| K3s (Flannel + embedded kube-router) | yes (ingress and egress) |
| **Flannel**        | **no** (any policy)     |
| Kube-OVN           | partial (KubeVirt bugs) |

Operators on Flannel without a policy add-on see the resource applied with
no effect — the YAML is accepted but does nothing. Verify your CNI before
relying on the isolation guarantee. With the start-up check below (on by
default), a container workspace on such a cluster does not start at all.

### Workspace start-up check

A new pod's NetworkPolicy takes effect a moment after its containers start
(measured on k3s: 0.3 s on an idle node, about 2 s on a loaded one), and a
connection opened in that moment stays open. So every container workspace
(Job, Session and IDE pods) first runs an init container, `canary-wait`, and
nothing of its own until that container has seen the pod's policy in force.

```yaml
workspace:
  networkPolicy:
    startupGate:
      enabled: true        # effective only with workspace.networkPolicy.enabled
      timeoutSeconds: 60   # 10 to 110
      allowPort: 8090
      denyPort: 8091
```

- **The probe.** The chart runs `<release>-workspace-gate`: a DaemonSet of
  the shim image (`connectors.drivers.shim.image`, `probe-serve`) on every
  node, a Service with `internalTrafficPolicy: Local`, and a NetworkPolicy
  that admits both ports from anywhere and allows no egress. The probe
  accepts a connection and closes it; it serves nothing.
- **The check.** Every workspace tier allows `allowPort` to the probe pods;
  no rule allows `denyPort`. `canary-wait` dials the probe on its own node
  until the allow port answers and the deny port is refused three rounds in
  a row. Only the workspace's own policy in force gives that pair: the probe
  opens and closes both ports together, so a probe that restarts or is
  missing never counts as a pass.
- **When it fails.** After `timeoutSeconds` the init container exits and
  the pod fails: exit 1 when the deny port stayed reachable (the cluster does
  not enforce the workspace's policy), exit 3 when the probe did not answer
  (check that the `workspace-gate` pods run on every node). Its last log line
  is the pod's termination message. The workspace is not started.
- **Switching it off.** `startupGate.enabled: false` starts workspaces
  without the check, as before, for an operator who knowingly runs without
  enforcement. The orchestrator learns the setting from
  `WORKSPACE_STARTUP_GATE` in the shared ConfigMap (JSON, empty while the
  check is off) and is replaced when it changes.
- **Render guards.** The render fails when the two ports are equal, when
  either is 22, 53, 80 or 443 (ports the tiers open to any address), or when
  `timeoutSeconds` is outside 10 to 110 (the workspace's readiness budget is
  120 s; the check must end first so its own reason is recorded).
- **Not covered.** VM workspaces (KubeVirt builds the launcher pod; the guest
  boots for far longer than the window) and manifest-hosted workspaces. The
  check covers the start only: a policy dropped later, for example by a CNI
  restart, is not noticed by running workspaces.
- **Operator notes.** Every workspace pod also pulls the shim image (prewarm
  pulls it on every node); an air-gapped install mirrors it, and an image
  allow-list in the release namespace must admit it. A cluster-wide policy
  engine or a node firewall that treats the two ports differently can defeat
  the check; an `extraEgress` rule that opens `denyPort` makes every start
  fail. Where the service proxy ignores `internalTrafficPolicy` (kube-proxy,
  which k3s uses, honours it), a workspace may reach probes on other nodes,
  and for a few seconds after one of them crashes the two answers of a round
  can come from different probes.

A note on Tailscale: VMs run their own `tailscaled` inside the guest, and
KubeVirt's masquerade networking NATs the VM's NIC through virt-launcher's
veth. Pod-level NetworkPolicy therefore only sees the encrypted WireGuard
envelope (UDP/41641 + DERP/443), not the in-VM traffic. Egress restriction
on virt-launcher pods is meaningful for boot-time + tunnel handshake
traffic and meaningless for everything inside the tunnel — Headscale ACLs
are the right layer for tailnet-source filtering. See the public
[security model](../docs/security-model.md) for the surrounding trust assumptions.

## Post-install verification

```bash
# Wait for pods to be ready
kubectl -n srw rollout status deploy/srw-orchestrator
kubectl -n srw rollout status deploy/srw-cockpit

# Tail orchestrator logs
kubectl -n srw logs -l app.kubernetes.io/component=orchestrator -f

# Back up the encryption key — losing it is unrecoverable
kubectl -n srw get secret srw-secrets \
  -o jsonpath='{.data.APP_ENCRYPTION_KEY}' | base64 -d
```

Then visit `https://<global.domain>` for a multi-host deployment, or the exact
`https://<exposure.singleOrigin.address>:<publicPort>` origin for single-origin
mode; omit `:443` when using the default HTTPS port. The seeded realm administrator
credentials (when using internal Keycloak) are the chosen
`keycloak.bootstrapAdmin.username` (historical default `test`) / value of
`KC_REALM_ADMIN_PASSWORD`. The separate Keycloak server
administrator uses `KEYCLOAK_ADMIN_USER` and `KEYCLOAK_ADMIN_PASSWORD`.

---

## Upgrade

If this upgrade introduces migration `0639`, read the
[MCP tool selection steps](#mcp-tool-selection) before running Helm.

```bash
helm upgrade srw oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker \
  --version <new-version> \
  -n srw -f my-values.yaml
```

The chart preserves `APP_ENCRYPTION_KEY` across upgrades when `secrets.create=true`
via `lookup`. ESO mode reads from Vault on each refresh interval.

### MCP tool selection

Migration `0639` gives existing connectors **All available tools**.
[Tool selection](../docs/concepts.md#choosing-mcp-tools) takes effect at
deployment where MCP is enabled. There is no separate activation switch.
An older agent can already hold credentials, and a managed server pod can
outlive an upgrade of the orchestrator.

1. Back up the application database. Pause new MCP assignments and connector
   edits. Record active jobs and sessions so you can resume them. Drain
   workers and retire persistent agents that use the old code.
2. Deploy the migration, orchestrator, agents, managed MCP front and Cockpit
   together. Replace any serving managed pods still using the old front.
   Verify the running image digests and that agents receiving MCP connectors
   advertise `mcp_tool_selection_v1`.
3. Resume the recorded work with fresh bindings. On a test connector,
   remove one tool and keep another. Within 30 seconds, verify that the
   removed name disappears from new model tool definitions and a call
   cannot reach the server. Check that the retained tool still works.
   Reopen assignments and edits after verification.

**Recovery.** Keep readers that enforce the saved selections in service.
Before exchanging readers, pause edits and new deliveries, drain affected
agents and retire their leases. This read-only query finds restricted
connectors, including those with zero tools, and missing policy rows.

```sql
SELECT d.id, d.type, p.mode, p.revision
FROM datasources d
LEFT JOIN mcp_tool_selections p ON p.connector_id = d.id
WHERE p.mode IS DISTINCT FROM 'all';
```

Any result rules out a reader that would expose all tools. An empty result
alone does not establish schema compatibility. Preserve owners' choices and
[fix forward](../docs/versioning.md#before-you-upgrade) if the earlier
release cannot enforce them or read the migrated schema.

### Settings that restart the stateless executors

The stateless executors (`agent.stateless`) take most of their configuration
with each unit of work, so a changed value usually reaches the next message or
Job without a restart, and Reloader leaves the pool alone on purpose. A few
settings are read once, when an executor starts. A `helm upgrade` that changes
one of them replaces the pool the way a new image does: new Pods come up
first, and a busy executor finishes its unit within
`agent.stateless.shutdownTimeoutSeconds`.

| Settings | Values |
|---|---|
| Audit | `agent.auditFullToolIo`, `agent.auditSynchronousCommit` |
| Retries and provider outages | `agent.stateless.worker.errorBackoffSeconds`, `llm.keyCooldownSeconds`, `llmOutage.ceilingSeconds` |
| Databases and Git | host, port, name and `sslMode` of the `databases.*` entries for the app, vector and audit databases, `agent.dbPool.app`, `checkpointer.backend`, the Neo4j and Gitea addresses |
| Switches | `orchestrator.completionCommandsEnabled`, `agent.configDbOverridesEnabled`, `agent.appGuideBreakGlassDisabled`, `agent.productCapabilitiesToolEnabled`, `vm.mode` |
| Logging | `logLevel`, `logFormat`, `llm.debugCodexRawResponse`, `llm.codexRawDumpDir` |

A changed key in the Secret (a rotated database password, for example) is not
seen by the chart. Restart the pool by hand after it:

```bash
kubectl -n srw rollout restart deployment -l app.kubernetes.io/component=agent-stateless
```

### Bundled Postgres: SRW's role stops being a superuser

Chart 0.1.0 and earlier ran SRW's role on the `statefulset` engine as the
image's bootstrap superuser. The first upgrade to a newer chart converts each
of the three SRW databases in place; see
[Bundled Postgres roles](#bundled-postgres-roles) for the result. Nothing to
do by hand, and it works the same under Fleet or another GitOps tool.

What happens:

- The `postgres`, `pgvector` and `auditdb` pods restart once. The new
  `postgres-roles` init container starts a temporary server that listens on
  the pod's Unix socket only, so no client is connected while roles change.
- It renames the bootstrap superuser `srw` to `postgres` and gives it the
  password from `<release>-db-superuser`. It creates a new ordinary role,
  hands it the database and every schema, table, sequence, view, function and
  type the old role owned (extensions stay with `postgres`), and names it
  `srw` with the unchanged application password. Renaming is necessary:
  PostgreSQL 16 refuses to remove superuser from the bootstrap role, and on 15
  that role would still own the system catalogs.
- The init container logs each step (`kubectl -n srw logs srw-postgres-0 -c
  postgres-roles`). It takes seconds; it locks every relation of the database
  in one transaction, so it does not run beside live traffic.

Every step is idempotent and reads its state from the catalog, so a pod killed
during the conversion finishes it on the next start, and later starts change
nothing. At every point the bootstrap role is a superuser with a known
password: the old application password until the rename, the superuser
Secret's after it, and always the trusted Unix socket inside the pod.

Check the result:

```bash
kubectl -n srw exec srw-postgres-0 -c postgres -- psql -U postgres -Atc \
  "SELECT rolname, rolsuper FROM pg_roles WHERE rolname IN ('postgres', 'srw')"
# postgres|t
# srw|f
```

If the init container fails, the database pod stays in `Init:` and SRW is
down; its log names the problem. The one known cause is a role already named
`postgres` that is not the bootstrap superuser: rename or drop it (`kubectl
exec` into the pod, `psql -U srw`) and delete the pod. Objects of other kinds
(operators, collations, event triggers, ...) are never created by SRW; if you
made one by hand as `srw`, the log warns that it stays with `postgres`.

A rollback to chart 0.1.0 keeps the split. That chart's database pods read
`POSTGRES_USER`/`POSTGRES_PASSWORD` only at initdb, so they start unchanged,
and SRW keeps connecting as `srw`, which owns everything SRW uses. The one
exception is that chart's Canvas gateway role Job, which creates its login as
`srw` and fails without superuser. To restore the old state, run `ALTER ROLE
srw SUPERUSER` as `postgres` (this rollback path is reasoned from the
templates, not tested).

### Neo4j is off by default (0.2.0)

Since 0.2.0 `databases.neo4j.enabled` defaults to `false`: the knowledge base
runs on the Postgres store, and Neo4j adds only the typed graph edges and the
graph projection of note updates and deletes. Since
0.6.1 a note's linked notes come from the Postgres store as well.

An install that ran the bundled Neo4j only because of the old default loses
its StatefulSet, Service and NetworkPolicy on the upgrade. The data volume
(`<release>-neo4j-data`) carries `helm.sh/resource-policy: keep`, so the
graph stays on disk. To keep Neo4j running, set it in your values before
upgrading:

```yaml
databases:
  neo4j:
    enabled: true
```

Its credentials stay where they are (`NEO4J_USERNAME`, `NEO4J_PASSWORD` in
the Secret). Installs written by the installer generator set
`databases.neo4j.enabled` explicitly and are not affected.

### The bundled Nextcloud skips its login page (0.4.0)

Since 0.4.0 the bundled Nextcloud sends a browser without a Nextcloud session
straight to Keycloak. Nextcloud's own login page, with its username form and
the **Login with Keycloak** button, is no longer shown. The change arrives
with the upgrade: the Nextcloud pod restarts once and its setup hook writes
the setting.

What to do:

- **If someone signs in with a local Nextcloud account** (the `admin` account,
  or one you created by hand), tell them the new address: `/login?direct=1`
  still shows Nextcloud's form.
- **To keep the login page**, set this in your values before upgrading:

  ```yaml
  nextcloud:
    skipLoginPage: false
  ```

Nothing to do for WebDAV and OCS clients that use basic auth or an app
password; they never passed the login page.

Two more defaults change in the same release and need no action. New accounts
start with an empty home instead of Nextcloud's sample files, and the
first-run wizard is off, so the user menu has no **About & What's new** entry.
Homes that already hold the sample files keep them. Details:
[Bundled Nextcloud sign-in and new accounts](#bundled-nextcloud-sign-in-and-new-accounts).

### Workspaces wait for their network policy, and a network without internet (0.5.0)

Since 0.5.0 every container workspace waits in its `canary-wait` init
container until its NetworkPolicy is in force
([Workspace start-up check](#workspace-start-up-check)), and each Job and
Session gets its own network when it is created, one of them `no-internet`
([Network isolation](#network-isolation),
[Workspace defaults](#workspace-defaults)).

Before upgrading:

- **Check that your cluster enforces NetworkPolicy** (the CNI table under
  [Network isolation](#network-isolation)). Otherwise no container workspace
  starts after the upgrade. If you knowingly run without enforcement, set
  `workspace.networkPolicy.startupGate.enabled: false`; 0.4.0 ignores the
  key, so it can go in with the upgrade.
- **Mirror the shim image** (`connectors.drivers.shim.image`) if you mirror
  images: every workspace pod and the `<release>-workspace-gate` DaemonSet
  run it, also on an installation that never ran a connector driver.
- **Back up the databases.** Migrations 0586 to 0590 run at orchestrator
  start; an older orchestrator does not start on a database that has them.
- **Upgrade with your existing values first**, and change values in a second
  upgrade: 0.4.0's schema refuses `workspace.defaults.network`.

After the upgrade:

- **Values that set `workspace.networkPolicy.tiers` render no `no-internet`
  policy**, because Helm replaces a list as a whole, and SRW refuses that
  network ("This installation has no `no-internet` network policy").
  Nothing else changes. To offer it, add the entry with your own `except`
  list, then upgrade again:

  ```yaml
  workspace:
    networkPolicy:
      tiers:
        - name: no-internet
          publicEgress: false
          clusterDnsOnly: true
          allowCallerExtraBody: false
        # ... your existing internet-only and home-allowed entries
  ```

- **Start work on `no-internet` only after every orchestrator and agent pod
  runs the new images.** An older orchestrator labels a workspace from its
  project, and an older agent does not refuse its web tools.
- Each container workspace start takes a few seconds longer: 4 to 5 seconds
  on a single-node K3s, 3 to 4 seconds for the check itself on each node of a
  five-node K3s cluster.

### Changed defaults and the snapshot scratch volume (0.6.0)

0.6.0 needs no new value and no new Secret key. It changes what work gets
when nobody set a value, and it gives the orchestrator a bounded scratch
volume for snapshot archives.

Before upgrading:

- **Back up the databases.** Migrations 0592 to 0595 run at orchestrator
  start; an older orchestrator does not start on a database that has them.
- **Write `s3.snapshotMaxSizeGb` as a whole number of GiB.** The chart now
  refuses a fraction, a unit or a word (`"2.5"`, `"10Gi"`), which the
  orchestrator could not read before either. The shipped `"10"` is fine.
- **`license.acceptTerms` is no longer read.** SRW is Apache-2.0 and installs
  without an acceptance step. A values file that still sets the key keeps
  working.

After the upgrade:

- **Jobs no longer get knowledge-base notes put into their context.** They
  still reach the knowledge base with their Knowledge tools, and Sessions
  still get up to five notes each turn. To give a Project's Jobs the notes
  again, turn on **Feed knowledge-base notes to jobs** in Project → Settings,
  or set `knowledge_injection.enabled: true` in a Job's or an Expert's
  configuration.
- **Temperature and thinking level follow the model family** where no Job,
  Session or Expert sets them. Before, such a run got temperature 0.0 and the
  level `high`. To keep those, set `llm.temperature` and
  `llm.reasoning_level` in the Expert.
  [Model Config Matrix](../config/README.md#model-config-matrix) lists what
  each family sets.
- **A Job's snapshot holds its home folder only.** The archive taken at the
  end of a Job no longer carries the image's `/usr/local`. Packages a Job
  installed outside its home folder are not in it.
- **The orchestrator mounts a scratch volume for snapshot archives**
  (`orchestrator.snapshotTmp.sizeLimit`), an `emptyDir` on the node's disk.
  Its limit is the larger of 32Gi and three times `s3.snapshotMaxSizeGb`
  (five times now, see below).
  Every capture and restore that runs at the same time shares it, and the
  kubelet evicts the orchestrator Pod when the volume grows past the limit.
  Raise the limit if you raised `s3.snapshotMaxSizeGb` and many Jobs end
  together.
- **The liveness probe waits about a minute** (six failures, 10 seconds
  apart, 5 seconds each) before it restarts the orchestrator, instead of
  about 30 seconds. The three probes are values now
  (`orchestrator.probes`).
- **`workspace.pvcEnabled` decides for new workspaces only.** A workspace
  that comes back keeps the storage it was saved with. Pinned Sessions are
  the exception: the value decides for them each time a Pod is made. The
  comment at the value in `values.yaml` says what turning it on or off does
  to the workspaces that exist.
- **Idle release is off.** See
  [Idle release for container workspaces](#idle-release-for-container-workspaces-preview).

### Before you upgrade to 0.7.0

The [release notes](../docs/release-notes/v0.7.0.md#before-the-upgrade) hold the whole
list. The points that cannot be undone, or that stop something until you act:

- **Back up the databases.** 0.6.1 does not start on a database that 0.7.0 has migrated: see
  [Going back to 0.6.1](#going-back-to-061).
- **Pass your values file with `-f`.** `--reuse-values` keeps the image versions of 0.6.1.
- **Unused uploads are deleted** when the new orchestrator starts. Set
  `orchestrator.uploadRetentionDays: 0` in the same upgrade to keep them.
- **Email connectors.** A mail server's certificate is now checked, and jobs, automations
  and officers only write drafts until you choose their **Mail delivery**.
- **A proxy in front of SRW** has to accept uploads of `orchestrator.knowledgeFileMaxMb`
  (25 MB) for files in knowledge bases.
- **Keep the embedding model** until all agent Pods run 0.7.0. Changing it makes SRW build new
  vectors for all notes.

#### Going back to 0.6.1

`helm rollback` alone reports success, but the 0.6.1 orchestrator then stops at every start with
`applied but missing on disk: […]`. This order works for the bundled databases, with a
`pg_dump -Fc` of each made before the upgrade:

1. Run `helm rollback` to the revision of 0.6.1.
2. Scale the orchestrator, the MCP server and the stateless executors to 0, and delete the
   agent Pods (`srw-agent-j-…` and `persistent-…`).
3. Drop and create the databases `srw`, `srw_vector` and `srw_audit`, and restore the dumps. Do
   this as `postgres`: the role `srw` may drop its database but not create it again. For the first
   one:

   ```bash
   db() { kubectl -n <namespace> exec -i srw-postgres-0 -c postgres -- "$@"; }
   db psql -U postgres -c 'DROP DATABASE srw WITH (FORCE)' -c 'CREATE DATABASE srw OWNER srw'
   db pg_restore -U postgres -d srw --exit-on-error < srw.dump
   ```

   `srw_vector` is in the container `pgvector` of `srw-pgvector-0`, `srw_audit` in the container
   `auditdb` of `srw-auditdb-0`. The owner of all three is `srw`, or the user you set.
4. Scale the Deployments back up.

Everything that happened after the dump is lost. Uploads are files on a volume, not rows in a
database: those that 0.7.0 deleted stay deleted. A Session whose workspace kept running during
the restore may not answer for some minutes, until the executor that held it lets go of it.

### The volumes of ended Jobs are saved before they are deleted (0.7.0)

The volume of an ended Job (`workspace.pvcEnabled`) is now deleted only after its
files are in the snapshot store.

After the upgrade:

- **The volumes that ended Jobs still have are saved and then deleted,** two at a
  time. A save takes one or two minutes, so 1,000 volumes take about half a day
  to a day (estimated, not measured). A Job that has just ended does not wait for
  them.
- **The snapshot store needs room for all these archives.** The bundled Garage has
  one volume of `garage.dataStorageSize` (20Gi by default). If there is not
  enough room, set `orchestrator.jobFinalSave.enabled: false` with the upgrade: these
  volumes stay, and their saves begin when you turn it on.
- **The saved files are deleted after the retention time.** The archive of an ended
  Job is kept for `s3.snapshotRetentionDays` days (90 by default) from the save on, and
  is gone for good seven days later. Files on a volume that an earlier version left
  behind were kept without a limit; with the defaults they are gone about 97 days after
  the upgrade. To keep them for ever, set `s3.snapshotRetentionDays: "0"` before the
  period ends, but not before the upgrade: 0.6.1 and earlier delete the files with it. If an admin saved a number under **Admin → Users → How long saved
  workspaces are kept** in the Cockpit, only that number counts: set it to 0 there.
- **Resume of a Job that failed or was cancelled earlier starts from Git after the
  save,** and does not put the saved files back. Take what you need out of the store
  first: the archive is `jobs/<Job's id>/env.tar.zst` in the bucket.
- **The scratch volume for snapshot archives may grow larger.** Its limit is the
  larger of 32Gi and five times `s3.snapshotMaxSizeGb` (50Gi by default, before:
  32Gi), unless `orchestrator.snapshotTmp.sizeLimit` is set. The limit reserves
  no space on the node.

### What an upgrade leaves alone in the bundled Keycloak realm

Keycloak imports the `srw` realm once, on the first install. Some realm
settings come only from that import, so an upgrade or a restart leaves them as
they are, and changing values later has no effect on them:

- **Email verification and password reset.** A new realm asks new users to
  verify their address, and offers **Forgot password?**, only when
  `email.enabled` is true and `email.smtp.host` is set. Chart 0.1.0 and earlier
  switched both on regardless, which strands self-registered users on installs
  without a mail server. Change them in the Keycloak admin console under
  **Realm settings → Login**; see
  [Self-registered users are stuck at "Failed to send email"](../docs/troubleshooting.md#self-registered-users-are-stuck-at-failed-to-send-email).
- **The initial administrator's password.** `KC_REALM_ADMIN_PASSWORD` applies
  only when Keycloak creates the initial administrator. Chart 0.1.0 and
  earlier reset that password to the Secret value on every Keycloak restart;
  newer charts keep the password the administrator chose. Rotating the Secret
  no longer changes it; see
  [Changing the initial administrator's password](#changing-the-initial-administrators-password).
- **The initial administrator's name.** An upgrade keeps the name the realm was
  created with, even one Gitea reserves (such as `admin`), and prints a warning
  in the install notes. Rename that user in Keycloak; see
  [The first administrator has no Git account](../docs/troubleshooting.md#the-first-administrator-has-no-git-account).

### Officers stop once when you leave 0.1.0 or older

An officer's Pod from chart 0.1.0 or older ends its Session when the upgrade
replaces it. SRW then stands the officer down, keeps its state and tells its
owner. From 0.7.0 on, such an officer can no longer be commissioned again: set up a
named officer on the project's **Officers** tab. It does not take over the old
officer's state.

### Migration 0185 pinned-runtime cutover

Migration 0185 is not rolling-compatible with pre-0185 pinned-runtime writers.
An ordinary upgrade leaves
`orchestrator.runtimeAuthorityMigrationMaintenanceAck=false`: a new pod refuses
the pending migration while the old ready pod remains available.

For the one-time cutover, first put create, Resume, prepare, and input admission
into maintenance. End or suspend all pinned sessions, wait for in-flight
provisioning/engage/stage/terminal work, and remove old warm-pool and dedicated
agent pods. Then upgrade with:

```bash
helm upgrade srw oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker \
  --version <new-version> \
  -n srw -f my-values.yaml \
  --set orchestrator.runtimeAuthorityMigrationMaintenanceAck=true
```

That value supplies the exact migration acknowledgement and changes only the
orchestrator Deployment to `Recreate`, preventing old/new orchestrator overlap.
Do not use `helm upgrade --atomic` for this cutover. After migration 0185
commits, never roll back to an image with old pinned-runtime writers; roll
forward instead. Verify the migration ledger and lifecycle smoke tests before
reopening admission, then clear the acknowledgement on a later all-new-version
upgrade.

**An installation on 0.0.23 or older cannot take this step directly.** Those
releases left the name of a deleted agent Pod on every ended or suspended
Session. Migration 0185 refuses such a row, whatever you drain first, and the
orchestrator then restarts with
`dirty migration '0185_thread_runtime_generation_retirement.sql'`. Nothing is
lost: the whole batch of migrations was rolled back. Clear the old names, after
a backup and with no agent Pod running. You can do it before the upgrade, or
after it has stopped here:

```sql
-- in the app database: psql -U srw -d srw
BEGIN;
-- Keep what is removed: it is the only record of those Pods.
CREATE TABLE IF NOT EXISTS threads_agent_pod_before_0185 AS
  SELECT id, status, metadata->'agent_pod' AS agent_pod
    FROM public.threads WHERE metadata ? 'agent_pod';
UPDATE public.threads
   SET metadata = metadata - 'agent_pod'
 WHERE metadata ? 'agent_pod'
   AND agent_id IS NULL
   AND status NOT IN ('active', 'awaiting_user');
-- Only when the migration has already failed; otherwise this removes nothing.
DELETE FROM schema_migrations
 WHERE filename = '0185_thread_runtime_generation_retirement.sql'
   AND success = FALSE;
COMMIT;
```

Then restart the orchestrator, or start the upgrade. A row that still has an
`agent_id` was not drained: end that Session first. When everything works, drop
the table `threads_agent_pod_before_0185`.

### Moving the bundled Gitea from SQLite to Postgres

The bundled Gitea keeps its metadata (users, organizations, repository
records, issues, pull requests, tokens and the Keycloak login source) in the
database `gitea.database.type` names. The default is `postgres`. An
installation that pins `sqlite3` keeps it in a file on the Gitea volume. The
Git repositories themselves stay on the Gitea volume either way.

Removing the `sqlite3` pin does not move the data. Gitea would start on the
empty Postgres as a fresh install, and every repository would sit on disk
without a record. The `preflight-db-migration` init container refuses to start
in that state and logs `REFUSING TO START: un-migrated Gitea metadata`. Do not
remove it. Either put the pin back and upgrade, which restores service as it
was, or move the data as below.

The commands assume the release and namespace `srw`; Kubernetes object names
start with the release name. They use the bundled `statefulset` database
engine. On the `cnpg` engine, the primary Pod is `srw-giteadb-1` and the
read-write Service is `srw-giteadb-rw`. With an external database, use its
host, user and database name. You need `kubectl` and `sqlite3` on your
machine.

1. **Switch the values.** Remove `gitea.database.type: sqlite3` from your
   values file and upgrade. `srw-giteadb` starts and Gitea stops at the
   refusal. Nothing has changed yet. If you are reading this because of that
   refusal, this step is done.

2. **Stop Gitea and back up the SQLite file.** A GitOps controller may scale
   the StatefulSet back up; pause it for the duration. The Gitea volume is
   ReadWriteOnce, so the helper Pod mounts it only while Gitea is stopped.

   ```bash
   kubectl -n srw scale statefulset/srw-gitea --replicas=0
   kubectl -n srw wait --for=delete pod/srw-gitea-0 --timeout=120s
   kubectl -n srw run gitea-migrate --image=busybox:1.36 --restart=Never \
     --overrides='{"spec":{"containers":[{"name":"gitea-migrate","image":"busybox:1.36","command":["sleep","7200"],"volumeMounts":[{"name":"data","mountPath":"/var/lib/gitea"}]}],"volumes":[{"name":"data","persistentVolumeClaim":{"claimName":"srw-gitea-data"}}]}}'
   kubectl -n srw wait --for=condition=Ready pod/gitea-migrate

   mkdir backup
   kubectl -n srw exec gitea-migrate -- md5sum /var/lib/gitea/data/gitea.db
   kubectl -n srw exec gitea-migrate -- \
     sh -c 'cd /var/lib/gitea/data && tar cf - gitea.db gitea.db-wal gitea.db-shm 2>/dev/null' \
     | tar xf - -C backup
   md5sum backup/gitea.db
   ```

   The two checksums must match. Stream through `tar` as shown: `kubectl cp`
   can truncate a large file without reporting an error. The `-wal` file holds
   committed data, so copy it too if it exists. Then fold it in, check the
   copy, and note the counts you will compare against at the end:

   ```bash
   sqlite3 backup/gitea.db "PRAGMA wal_checkpoint(TRUNCATE);"
   sqlite3 backup/gitea.db "PRAGMA integrity_check;"   # must print: ok
   sqlite3 backup/gitea.db "SELECT (SELECT COUNT(*) FROM user), (SELECT COUNT(*) FROM repository), (SELECT COUNT(*) FROM login_source);"
   ```

   Also take a volume snapshot of `srw-gitea-data` if your storage supports
   it.

3. **Let Gitea create its schema in Postgres.** Do not let a migration tool
   create the tables: a schema derived from SQLite has indexes and column types
   Gitea cannot reconcile, and Gitea then fails to start. Move the SQLite files
   aside (keep them, they are your rollback) and start Gitea once:

   ```bash
   kubectl -n srw exec gitea-migrate -- sh -c 'cd /var/lib/gitea/data &&
     mv gitea.db gitea.db.migrating &&
     for s in wal shm; do [ -f gitea.db-$s ] && mv gitea.db-$s gitea.db.migrating-$s; done; true'
   kubectl -n srw delete pod gitea-migrate
   kubectl -n srw scale statefulset/srw-gitea --replicas=1
   kubectl -n srw rollout status statefulset/srw-gitea
   ```

   Gitea starts on the empty database and creates its tables. Read the database
   password, then stop Gitea again so nothing writes during the load:

   ```bash
   PW=$(kubectl -n srw get secret srw -o jsonpath='{.data.GITEA_DB_PASSWORD}' | base64 -d)
   kubectl -n srw scale statefulset/srw-gitea --replicas=0
   kubectl -n srw wait --for=delete pod/srw-gitea-0 --timeout=120s
   ```

   With `secrets.existingSecret`, read the key from that Secret instead.

4. **Find values Postgres will refuse.** SQLite does not enforce
   `VARCHAR(n)` limits; Postgres does. One value that is too long makes the
   load drop its whole table while every other table succeeds. Compare each
   limited column against a working copy of the backup:

   ```bash
   cp backup/gitea.db backup/gitea-migrate.db
   kubectl -n srw exec srw-giteadb-0 -- env PGPASSWORD="$PW" psql -U gitea -d gitea -tA -F' ' -c \
     "SELECT table_name, column_name, character_maximum_length FROM information_schema.columns
      WHERE table_schema = 'public' AND data_type = 'character varying'
        AND character_maximum_length IS NOT NULL" |
   while read -r t c n; do
     over=$(sqlite3 backup/gitea-migrate.db "SELECT COUNT(*) FROM \"$t\" WHERE LENGTH(\"$c\") > $n" 2>/dev/null)
     [ "${over:-0}" -gt 0 ] && echo "$t.$c: $over value(s) longer than $n"
   done
   ```

   Shorten each value it reports in the working copy, never in the backup.
   Gitea on Postgres could not have stored them either. For example:

   ```bash
   sqlite3 backup/gitea-migrate.db "UPDATE release SET title = substr(title, 1, 255) WHERE LENGTH(title) > 255;"
   ```

5. **Load the data.** Run [pgloader](https://pgloader.io/) in a scratch Pod
   and load rows only, into the schema Gitea created:

   ```bash
   kubectl -n srw run pgloader --image=dimitri/pgloader:latest --restart=Never \
     --env=PW="$PW" --command -- sleep 3600
   kubectl -n srw wait --for=condition=Ready pod/pgloader
   kubectl -n srw exec -i pgloader -- sh -c 'cat > /tmp/gitea.db' < backup/gitea-migrate.db
   kubectl -n srw exec pgloader -- sh -c 'cat > /tmp/gitea.load <<EOF
   LOAD DATABASE
     FROM sqlite:///tmp/gitea.db
     INTO postgresql://gitea:$PW@srw-giteadb:5432/gitea
   WITH data only, truncate, disable triggers, reset sequences,
        workers = 4, concurrency = 1
   SET work_mem to '\''16MB'\'', maintenance_work_mem to '\''128MB'\'';
   EOF
   pgloader /tmp/gitea.load'
   ```

   `data only` keeps Gitea's schema. `reset sequences` keeps the next new user
   or repository from colliding with an existing id. Read the summary table,
   not only the exit code: the errors column must be empty or `✓` for every
   table. If a table reports errors, the details are in `/tmp/pgloader/` in the
   Pod. Fix the value in the working copy, copy it in again and rerun the load
   (`truncate` empties the tables first). Then
   `kubectl -n srw delete pod pgloader`.

6. **Start Gitea on Postgres.**

   ```bash
   kubectl -n srw scale statefulset/srw-gitea --replicas=1
   kubectl -n srw logs srw-gitea-0 -c preflight-db-migration
   # Postgres already holds N users — migration complete, proceeding.
   ```

   Then move the SQLite files back to their names, so that the rollback below
   stays one step. Gitea ignores them now that Postgres holds users:

   ```bash
   kubectl -n srw exec srw-gitea-0 -c gitea -- sh -c 'cd /var/lib/gitea/data &&
     mv gitea.db.migrating gitea.db &&
     for s in wal shm; do [ -f gitea.db.migrating-$s ] && mv gitea.db.migrating-$s gitea.db-$s; done; true'
   ```

7. **Check the result.** Compare the user, repository and login source counts
   with step 2, and the row count of every table that has rows in the SQLite
   copy: a table dropped by the load leaves the headline counts correct. Then
   sign in to Gitea with Keycloak (this needs the login source), open a job's
   repository in the Cockpit, and create and delete a test repository in
   Gitea (a missed sequence reset fails here with a duplicate key).

**Rollback.** Until you delete the SQLite file, put
`gitea.database.type: sqlite3` back in your values file and upgrade. Gitea
starts on the SQLite file as before. The `srw-giteadb` volume is kept on
uninstall and on a failed attempt; delete it before you try again, so step 3
starts on an empty database.

---

## Uninstall

```bash
helm uninstall srw -n srw

# PVCs are NOT deleted automatically — keep them, or remove explicitly:
kubectl -n srw delete pvc -l app.kubernetes.io/instance=srw
kubectl delete namespace srw
```

---

## Configuration reference

Every option is in `values.yaml`, most with a `# --` comment that explains
it. The [Helm values reference](https://docs.superhuman-remote-worker.com/reference/helm-values/)
lists them all, with types and defaults from `values.schema.json`; to read the
file for your chart version:

```bash
helm show values oci://ghcr.io/superhuman-remote-worker/charts/superhuman-remote-worker \
  --version <chart-version>
```

A reference customer overlay is shipped as `values.example.yaml` inside the
chart tarball.

---

## Support

- **Issues:** <https://github.com/superhuman-remote-worker/srw/issues>
- **License:** [LICENSE](https://github.com/superhuman-remote-worker/srw/blob/main/LICENSE)
