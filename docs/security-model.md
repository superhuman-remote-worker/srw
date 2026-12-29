---
title: Security model
description: SRW's supported deployment model during the public beta, its trust boundary and isolation choices, their limits, and guidance for deploying it safely.
---

# Security model

This document describes SRW's intended trust boundary and its limitations. It
is not a security certification and does not make arbitrary model-generated
code safe.

For vulnerability reporting, supported versions, and disclosure expectations,
see [SECURITY.md](../SECURITY.md).

## Supported deployment model

SRW is a public beta. It supports one deployment per organisation, used by
people who trust one another:

- **Single-tenant.** Every approved user belongs to the same organisation.
  Signing in through the identity provider is not enough: an administrator
  approves each account before it can use SRW.
- **Trusted users.** SRW keeps sessions, jobs and projects apart by owner and
  project membership, and operations authorize their caller. That separation
  has not yet been hardened or verified against a hostile user of the same
  deployment, so it is not part of the boundary this document describes.
  Don't put people on one deployment who must not see each other's data or
  credentials.
- **Trusted administrators.** Administrators manage every user, project and
  setting of the deployment.
- **Hostile content, not hostile users.** The boundary SRW is built to hold
  runs between the work (repositories, documents, web content, model output
  and the code it runs) and the platform that runs it. The threat model below
  describes it.

Out of scope during the beta: hosting several customers or mutually
distrusting groups on one deployment, and protecting a user's data from
another approved user or from an administrator. Run a separate deployment for
each organisation instead.

## Threat model

SRW assumes the following may be hostile:

- repository contents and dependencies;
- files supplied by users or external systems;
- web pages, emails, documents, and other prompt-injection sources;
- model-generated files, commands, and child processes;
- tool output returned to the model; and
- a shell-capable workspace after the first command runs.

A capable attacker in the same operating-system security context as the agent
harness can try ordinary debugging facilities, process and filesystem
inspection, dependency attacks, IPC manipulation, native-code injection, or
exploit chains. A working directory, path allowlist, or prompt instruction does
not prevent those attacks.

The trusted computing base therefore includes the Kubernetes control plane and
nodes, SRW orchestrator, agent harness, policy enforcement, authoritative data
stores, and the credentials those services require. A compromise of that base,
the container runtime, host kernel, hypervisor, or a configured external service
is outside the workspace boundary described here.

## Separation of control and execution

```text
TRUSTED CONTROL PLANE                     UNTRUSTED EXECUTION PLANE

┌──────────────────────────────┐          ┌──────────────────────────────┐
│ Orchestrator and policy      │          │ Per-job/session workspace    │
│ Agent harness                │ scoped   │ Repository and generated code│
│ Model and control credentials├─────────►│ File operations and commands │
│ Final job-state authority    │ channel  │ Container or dedicated VM    │
└──────────────────────────────┘          └──────────────────────────────┘
```

The agent harness does not use its own filesystem as a shell-capable job
workspace. The orchestrator provisions a separate workspace and gives the
harness a job- or session-specific backend. If a required remote workspace or
its attested connection cannot be established, work fails closed instead of
falling back to local execution.

This protects normal workspace activity from directly rewriting the harness,
its policy checks, or broad control-plane credentials. Features should pass
only the capability and scoped credential required for one operation. An agent
runtime that requires its harness and subscription credentials to live inside
the writable workspace crosses this boundary and needs a separate threat
analysis; it is not a drop-in model provider.

## Identity and API credentials

The orchestrator API accepts these credentials:

- the Cockpit's session cookie, which the orchestrator issues after a
  Keycloak sign-in;
- a Keycloak access token sent as `Authorization: Bearer`, under the rule
  below;
- a personal access token or MCP token, which acts for its user within its
  scopes. Neither can create, list, rotate or revoke access tokens or SSH
  keys: only a signed-in user manages them, so no credential outlives the
  revocation of the token that made it. Each token a user creates, rotates or
  revokes leaves a row in the security log (`GET /api/admin/security-events`)
  with its kind, scopes and expiry, never the token; and
- SRW's internal workload credential. SRW's own services and agent pods all
  share it, which is one reason the agent harness belongs to the trusted
  computing base. Workspaces don't receive it.

Keycloak signs the tokens of every client in its realm with the same key, so
a valid signature only proves that some client of the realm received the
token. The orchestrator accepts a Bearer token only when it is an access
token, never an ID token, and either:

- it was issued to one of SRW's own clients: the Cockpit BFF client
  (`auth.bff.clientId`), the Cockpit SPA client (`keycloak.cockpitClientId`),
  or a client listed in `auth.oidc.extraAllowedClients`; or
- its `aud` claim names an audience listed in `auth.oidc.allowedAudiences`.
  The default is `orchestrator-api`, the bundled realm's client for this API.

Tokens that Keycloak issues to Gitea, Nextcloud, OpenCloud or any other
client of the realm are refused. Those applications therefore can't call the
API as their user, and neither can a workspace holding a cloud token. The
orchestrator logs each refusal with the token's client id.

If your realm also serves other applications, keep `auth.oidc` to SRW's own
clients. Listing a client lets everyone who holds its tokens act as their user
in SRW. SRW never accepts `account` as an audience, because Keycloak puts it on
nearly every token it issues.

## Project officers

Every project member can read an officer's jobs and its memory. An
editor can send a one-off prompt to the worker, which can write memory.
For a private mailbox use a single-member project. Prefer read-only access
for a wake check. Check the permissions of each selected connector, including
the tools offered by an MCP server.

Wake checks have read access to the officer's file. The worker can update
it. The model receives saved text as a labelled tool result with its
source. Treat any copied mail or other external content as untrusted.
Removing the officer keeps its memory unless you ask to delete it. A person
with repository history access can still recover older commits.

Job tools use the issuing job's project and the owner's permissions.
An independent job created by a worker has its own connectors and workspace.
The orchestrator records the creator and checks its current authority at
admission. The independent job does not inherit the officer's memory.

## Memories

A memory belongs to a project, and every member of the project can read it.
Do not write anything into it that a member must not see. The agent that
starts with one is told so.

- **Which memory a run has is stored with the run** when a person starts it.
  No request of an agent names one, so an agent can neither read nor write
  another memory, and it cannot start work with one.
- **The person's role is asked at every read and every save.** Someone who
  left the project loses the memory in the middle of a session. A viewer's
  session reads and never writes.
- **The text is data, not instruction.** Colleagues, mail and web pages can end
  up in it, so the model receives it as a labelled tool result.
- **A person's own notes** go into that person's own sessions only. A job never
  gets them, because every member of a project can read a job's record. In a
  session with a memory of the project they are read, never written.
- **An administrator** can read the memories of shared projects. In somebody's
  personal project the memory routes refuse them, and they cannot give such a
  memory to an automation or an officer. They can still read every job's
  record, and with it what a job got from its memory.
- **A name is data too.** Whoever makes a memory chooses its name, so the model
  gets it beside the text and not in SRW's own words.

## Messages between agents

An agent whose expert names `list_peers` sees the other running agents of its
project that name it too. With `message_peer` it can write to them. Both are
off unless an expert names them.

- **The tool list is the switch.** An agent that talks with strangers, for
  example on a phone line, should get `list_peers` alone or neither.
- **Who is in reach.** The jobs of the project, and the sessions of the
  person the agent works for. A session of another member is never shown,
  and an administrator's agent sees nothing extra. The role in the project is
  asked at every call. A viewer's agent sees the jobs and can write only to
  work of its own person.
- **Who wrote can be answered,** also out of reach: once for each message, and
  only while its person is still a member of the project.
- **A call runs as the owner of the line,** not as whoever is speaking. That
  person can therefore have the agent say that the owner has a session open,
  and write into it. They cannot read it, and a call is shown no titles.
- **A message is no order and no approval.** It is labelled as coming from
  another agent, and the recipient keeps its own tools and permission mode.
  This is a label, not a wall: a job asks nobody before it acts, so it can do
  what a message asks for.
- **A session asks its person before it writes**, in every mode that asks
  before an action outside the session. One answer to a message needs no click,
  in the turn that read it: such a turn often runs while nobody is there. A
  call that the person refused stays refused.
- **Every member of the project can read a job's record,** and with it what
  was written to that job.
- **Two agents that answer each other without end** are stopped after 20
  messages within an hour (`orchestrator.peerMessagesPerHour`, `0` turns this
  off).

## Workspace boundaries

| Tier | Security properties | Main residual risk |
|---|---|---|
| **Virtual** | No user-controlled process; file operations are mediated by the backend | Malicious content can still influence later model or human actions |
| **Container** | Separate pod, process namespace, filesystem, service identity, and NetworkPolicy target | Shares the node kernel and container runtime with other workloads |
| **VM** | Separate guest kernel behind QEMU/KubeVirt in addition to pod-level controls | Hypervisor, virtual-device, network, and cluster-control-plane attack surface remains |
| **None** | No workspace filesystem or process | Remote tools and connected data remain in scope |

Container workspaces deserve special attention. The chart supports rclone/FUSE
mounts inside the workspace. On clusters where FUSE requires it,
`workspace.fuse.privileged: true` runs that container privileged with an
unconfined seccomp profile. This is useful functionality, but it is a materially
weaker adversarial boundary than a restricted container. Disable FUSE or its
privileged mode where possible, isolate workspace nodes, and use the VM tier for
work that needs a stronger boundary.

That FUSE profile applies only to SRW's own workspace images (`image.workspace`
and `image.workspaceMinimal`) and to repositories listed in
`workspace.images.trustedRepositories`. A WorkspaceTemplate
may name any other image. Such a custom image runs unprivileged: no `/dev/fuse`,
no `SYS_ADMIN` and seccomp `RuntimeDefault`. It therefore gets no cloud mount
inside the workspace; a Session still gets its folders from the in-pod plane
(below).
`workspace.customImages.privileged: true` gives custom images the full profile.
Enable it only if you trust everyone who can author workspace templates, because
the template's image then decides what runs as root in a privileged container.

Even unprivileged, a template image runs with the workspace owner's secrets, so
use images only from authors you trust. Container resources come only from the
selected template; callers can't set them through `config_override`. See
[container workspace templates](../examples/manifests/container-workspace-templates.md).

### Cloud folders from the in-pod plane

With `connectors.inPodPlane.enabled` (on by default), a Session's container
workspace gets its cloud folders from two sidecars in its Pod, not from
rclone inside the workspace container:

- `srw-fuse-opener` is the only privileged container. It opens `/dev/fuse`,
  mounts it at each folder's place with `nosuid`, `nodev` and, for a
  read-only folder, `ro`, and passes the descriptor to the supervisor. It has
  no network listener and never reads the folders' contents.
- `srw-cloud-mount` runs rclone as uid 65534 with every capability dropped
  and a read-only root filesystem. It alone mounts the cloud credential: an
  rclone config file from a Secret, never an environment variable. Its remote
  controls listen on Unix sockets only.

The workspace container then runs unprivileged: no `/dev/fuse`, no
`SYS_ADMIN`, no privilege, and seccomp `RuntimeDefault` instead of
`Unconfined`, the profile SRW's own images had for FUSE. Its folders are
created when the Session's workspace Pod is created. A folder that does not
mount never holds the workspace back; the Session shows it as unavailable,
with the reason. A folder still coming up, or unavailable, is an empty
read-only directory, so nothing is written where nobody syncs it.

**What users notice:** a shell in such a Session runs like an unprivileged
container. It can't mount FUSE filesystems itself (`sshfs`, `rclone mount`
and `fuse-overlayfs` fail there), and the system calls the default seccomp
profile blocks fail too. Use a VM workspace for that, or turn the plane off.

A Pod that gets no sidecar mount keeps today's profile, FUSE and seccomp
included: with nothing to mount (the main cloud off, say) it gets no plan at
all; when every folder was left out (none has its account yet, say) its plan
only names them, so the Session can say why.

These keep the old in-workspace path and `workspace.fuse`:

- Jobs, which mount no cloud folder: a Job gets its project's folder as a
  copy in its repository.
- VM and lite workspaces.
- Officer sessions.
- OpenCloud folders, whose bearer tokens the agent refreshes.
- Protected Sessions. A protected Session keeps the FUSE profile for its
  capture overlay, so its workspace stays privileged. When its reader grant is
  active as the Pod is created, the read-only lower layer comes from the
  sidecars, using the per-mount reader credential. Read-only remains assisted,
  not guaranteed: it rests on that credential and rclone's `--read-only`. The
  overlay mounts beside the lower, so such a workspace sees the sidecars'
  volume writable; being privileged, it was never held back by a read-only
  view. When that cloud layer does not come up, the Session starts with no
  cloud folder at all and says "protected cloud unavailable" with the reason;
  nothing it writes reaches the cloud unreviewed. A capture overlay an earlier
  attach left is unmounted first, its captured changes kept for the next
  attach, and a `workspace/cloud` link to it is removed. Only the sidecar
  lower starts without its cloud. A protected Session whose lower rclone runs
  in the workspace (its grant was not active as the Pod was created) still
  fails to attach when that lower fails. So does one whose protected mode is
  refused before attach, its grant refused or replaced since the Pod was
  made.

The orchestrator needs `create` on Secrets in the workspace namespace. The
chart grants nothing more: not `get`, `list` or `delete`. Each credential
Secret is immutable and owned by its Pod, so it is garbage-collected with
the Pod. The namespace must admit the privileged opener.

The workspace drops its drain and refresh requests into a directory the
supervisor reads. The supervisor never follows a link there, never blocks on
a FIFO, and reads at most a small regular file. The caches of a Pod's
folders share one emptyDir with no size limit: past a limit the kubelet
would evict the whole workspace Pod, and rclone's cap is soft. They stay
under `connectors.inPodPlane.cacheSize` together, on node disk. The
supervisor requests that much ephemeral storage, so the scheduler places the
Pod on a node with the disk for it, and each rclone stops caching while the
node has less than 2 GB free. The supervisor's memory limit scales with the
folders (`connectors.inPodPlane.supervisorMemory`). An out-of-memory kill
restarts only the supervisor, and its folders come back.

End of a stateless Session waits until every writable folder has uploaded
what it holds. A folder that is unreachable for now (a timeout, a refused
mount, a dead rclone) with uploads still in its cache holds End back, and
End can be retried. When the folder is gone or refuses its credential,
retrying can't help: End goes ahead and logs how many uploads were lost, and
the supervisor's termination message says so when the Pod stops.

### Cloud folders and their credentials

Each cloud folder a Session mounts is a connector with one folder, one
credential and one access level (see [Cloud folders](cloud-folders.md)). What
that credential can reach is the boundary. SRW assists read-only; it never
guarantees it.

- **Read-only is the credential's job.** A Nextcloud project folder at
  `read_only` mounts as a reader account of its own, one per folder and
  project member, whose group the folder grants read permission only. It
  becomes active only after a read-only probe passes as that account. SRW
  never passes off an rclone `--read-only` flag on a credential that can
  write as read-only: where no reader exists (OpenCloud), the level is not
  offered, and a binding that may only read gets no folder.
- **Project folders never mount as the service account** on Nextcloud. A
  `read_write` folder mounts as a writer account per folder and member, which
  may read, change, create and delete in that folder, never share, and can't
  reach another project's folder. Without its account the folder is left out
  (`grant_unavailable`, `reader_unavailable`); it never falls back to
  `agent-service`. The accounts are revoked when the project is deleted, the
  member leaves (or, for the writer, becomes a viewer), the connector goes,
  the user is deleted or the installation changes; a sweep retries revokes
  and removes half-made accounts. A revoke that still fails after 12 tries
  is recorded as a `cloud_folder_grant_revoke_abandoned` security event
  naming the account, which may still be live, and the sweep keeps trying
  it every hour.
- **What still uses a service account**, plainly:
  - Nextcloud's session outbox lives in `agent-service`'s home, and a Session
    mounts it with `agent-service`'s password. That account is a member of
    the group every project Group Folder grants, so it can still write every
    project folder; the outbox is therefore not offered on a VM.
  - The orchestrator's own work on Nextcloud project folders runs as
    `agent-service`: a Job's folder copy and its reviewed write-back, a
    protected Session's approved apply, and the canary file a reader's
    read-only probe tries to change.
  - OpenCloud reaches every project folder and outbox with the orchestrator's
    Keycloak service account, a member of every project Space. A Session's
    workspace holds its short-lived tokens, which reach every project Space
    while they last.
- **A per-folder account is a full Nextcloud user.** Each reader and writer
  is an ordinary account with a password only SRW sets, and it lasts until
  SRW revokes it. Whoever holds the password can sign in as it everywhere a
  user can (WebDAV, the OCS API, the web UI), not only mount its folder. It
  is granted that one folder and no other, and SRW sets its quota to 0 B, so
  it can't store files of its own. What else it can do follows the
  installation's global settings like any user's: it may share only what it
  may share (its folder's grant has no share permission), find other users
  as far as the sharing settings allow, and use the apps enabled for
  everyone. Nextcloud can restrict sharing and user lookup only
  installation-wide, so SRW does not restrict them per account.
- **Where a credential sits.** With the in-pod plane, a folder's credential
  reaches only the mount sidecar. On a VM (Nextcloud `read_only` only) the
  reader's password is in the guest's rclone config: anyone in the guest
  can use that account as above, which reads that one folder. Where a
  Session mounts inside its workspace (the plane off, a legacy officer Session,
  OpenCloud), every folder's credential is in the workspace; on Nextcloud
  that includes the outbox's `agent-service` password.
- **Protected is a connector level.** At most one folder per Session is
  bound at `protected`, and that Session mounts only it: every other
  attached cloud folder is left out as `beside_protected`, never mounted
  beside it. The folder is frozen when the Session is created. The protected
  lower layer is engaged only when the Session's owner is an owner or editor
  of the folder's project, and applying a reviewed change requires the
  person applying it to be one (403 `protected_cloud_apply_not_member`, an
  administrator outside the project included).
- **My cloud is one user's app password with full access.** Nextcloud's
  Login Flow v2 has the user sign in to their own cloud and grant SRW an app
  password. SRW keeps it only when the account's e-mail is the user's, the
  account is enabled, administers neither the cloud nor any of its groups,
  isn't one of SRW's own service accounts, and is the account SRW already
  resolved as the user's in that installation when it has resolved one,
  and the password reads its files; any refusal revokes it at once. The
  e-mail check trusts the cloud's e-mail field, which Nextcloud by default
  lets the account's own user (and its group admins) change; the
  known-account check is what pins a reconnect. It can be limited neither to
  read-only nor to one folder, so it is offered at full access only, and
  only the owner's own Sessions attach it: no administrator or other member
  of the personal project can. It is stored encrypted on the connector and
  never logged, revoked when the user disconnects or their account is
  deleted, and a probe before each new workspace Pod notices a revocation in
  the cloud.
- **My cloud reaches what the user's cloud account reaches, not what SRW
  grants.** A project's folder is shared in the cloud with the project's
  cloud group, at full permission, and a member is added to that group
  directly. A full-account token follows Nextcloud group membership, so an
  SRW viewer of a project can write its folder through My cloud: SRW's
  viewer ceiling binds only the project folder connector. Removing a member
  from the project also removes them from the cloud group, best effort; a
  removal the cloud refused is logged, and the member keeps the folder in
  their own account until it is retried by hand.
- **Only SRW creates cloud folder connectors.** A folder handle someone
  could point would mount with the main cloud's credential, so the API
  refuses the types. The older connectors that held a service account's
  credential to a whole cloud home ("Cloud Storage (Personal)", and the
  bundled Nextcloud row at `admin`'s home) are deleted at startup, and so
  is any other ownerless WebDAV connector that signs in to the main cloud's
  host as `agent-service` or the cloud's admin, however it was renamed or
  linked. A connector someone owns is theirs and stays, whatever credential
  it holds.
- **An explicit empty connector list means no connectors.** No folder
  mounts, no connector binds and no knowledge base: the agent reads and
  writes a project's knowledge base only when that knowledge base's
  connector is attached to the Session or Job. Work that could never choose
  the connector keeps the knowledge base (a project without one, or work
  older than its project's connector); see
  [What a Session or Job gets by default](cloud-folders.md#what-a-session-or-job-gets-by-default).
- **Nothing takes a failed folder's place.** A folder that can't be bound
  is shown left out, with the reason, and the others mount anyway; SRW
  mounts no other folder in its stead.

## Workspace networks

Every job and session runs on one of three networks, its **Network**. The
network decides what its workspace pod may reach. A Kubernetes NetworkPolicy,
one per network, enforces it. The network is fixed when the job or session is
created.

| Network | API and values name | The workspace reaches |
|---|---|---|
| **No internet** | `no-internet` | The cluster's own services: SRW's Git server, the bundled cloud when it is installed, the connector driver pods that serve the workspace, and the cluster's DNS resolver. Also what the operator opens in `extraEgress`. Nothing on the internet. |
| **Internet only** | `internet-only` | The same, plus the public internet on TCP ports 80, 443 and 22, and Tailscale. Private, shared (CGNAT), loopback and link-local addresses stay closed, so the LAN is out of reach. |
| **Home LAN allowed** | `home-allowed` | The same, plus private and LAN addresses on the same ports. The cluster's pod and service ranges and link-local addresses stay closed. |

Each network reaches everything the one above it reaches. The table
describes the chart's shipped values; an operator can change what each
network allows (see [Set up the networks](#set-up-the-networks)). On every
network, workspaces can't reach one another.

### Which network a job or session gets

SRW decides the network once, when the job or session is created, in this
order:

1. **Its own choice.** The **Network** field under **Workspace** in **New
   Job**, **New Session**, a new chat and the editor of an automation for
   incoming live sessions; `network_tier` in the [API](api.md#network), in
   the MCP tools and on any automation; `srw run --network`;
   `spec.execution.network` in a Job manifest.
2. **For a job that a job or session started** (a session's `create_job`, the
   jobs of a project officer): the narrower of its creator's network and its
   project's default. A sub-job that runs on its parent's workspace, such as a
   Critic review or a Scholar research pass, gets exactly its parent's
   network.
3. **The project's default**, under **Network** in the project's settings
   (`network_tier` on `PATCH /api/projects/{id}`).
4. **The installation's default**, the Helm value `workspace.defaults.network`.
   It is `internet-only` unless the operator changes it.

Who may choose which network:

- **Anyone** who may create the job or session may choose its default or a
  narrower network.
- **Only an administrator** may choose a wider network than the project's
  default (the installation's default when the project has none).
- **Work that other work starts** never gets a wider network than the job or
  session that started it, or than its project's default. This holds for an
  administrator's agent too: the agent acts as the administrator, and an
  offline job must not start an online one.
- **A project owner** may set the project's default to the installation's
  default or a narrower network, or clear it so the project follows the
  installation. Only an administrator may set a wider one.

The Cockpit lists a network you may not choose as disabled, with the reason.
The API refuses it with `422`, and the message names the networks you may
choose, for example: "This job may run on `no-internet` or `internet-only`:
the project's default is `internet-only`, and only an administrator can choose
a wider network." These are refused with `422` as well:

- a network the installation renders no policy for: "This installation has no
  `no-internet` network policy.";
- a network without internet for a VM workspace, which SRW can't yet hold to
  it;
- a network without internet for a Job manifest that runs a generic image
  (manifest-hosted), whose own policy reaches the internet;
- `network` in a job's `config_override`: the server writes that key itself.

A job's or session's network can't change later. A session's settings refuse
a change of it, and a session on a network without internet can move up to a
Container but not to a VM. To run on another network, start new work. A
project default that changes applies to new work only. The job's details,
`srw describe job`, the session's settings and the API reads
(`network_tier`, `network_tier_source`) show each one's network and where it
came from. Jobs and sessions created before they had a network of their own
follow their project's default, then the installation's.

A project's default has no lock: a project owner may move a project that an
administrator narrowed back to the installation's default. An installation
that must stay offline sets `workspace.defaults.network: no-internet`.

### What "No internet" does

- **The workspace pod** gets no rule to the public internet and no Tailscale
  rule, and it may send DNS queries only to the cluster's resolver. It keeps
  SRW's in-cluster services and the operator's `extraEgress`. Package installs,
  `git clone` from a public forge, repositories reached with an SSH key and
  cloud folders on an external provider stop working there. Connectors whose
  driver runs in a pod of its own keep working.
- **The agent's web tools refuse.** The agent runs in a pod of its own, which
  keeps its network for the model calls. The tools that fetch from the web
  out of that pod (`web_search`, `extract_webpage`, `crawl_website`,
  `map_website`, `research_topic`, `search_papers`, `download_paper`,
  `get_paper_info` and `cite_web`) stay in the agent's tool list unchanged,
  and every call returns an error that says the job or session has no
  internet access. The agent's prompt is the same on every network.
  `kb_lint` skips its URL check and says so.
- **What stays reachable:** the model provider (from the agent's pod), the
  attached connectors, the cluster's own services and the operator's
  `extraEgress`.
- **`llm.extra_body` from the work's own configuration is refused.** It
  passes parameters into the model request, and some model providers then
  search the web themselves. A job or session on `no-internet` whose expert,
  project override, own override, user settings or request set
  `llm.extra_body` is refused with `422`, and so is a session settings
  change that sets it. An operator can allow it per network
  (`allowCallerExtraBody`). The model catalog and the model-family settings
  are the administrator's and always apply.
- **Without a workspace pod** (Virtual and None) there is nothing to fence:
  the setting only stops the agent's web tools.

### What "No internet" does not cover

- **The agent's own pod keeps its network.** It needs it for the model calls.
  The web tools refuse because of a check in the agent's code, not a network
  rule, so this half holds only as long as that code does.
- **Public names still resolve.** The cluster's resolver forwards them, so a
  workspace can look up any name, and data can leave in DNS queries to a
  domain someone controls. A NetworkPolicy can't see query names.
- **A store behind an attached connector may fetch the web itself.** Neo4j's
  `LOAD CSV` and a SPARQL `SERVICE` clause are examples. Close that at the
  store.
- **A model that searches the web on the provider's side** is a path the
  network can't see. Allowing `llm.extra_body` on `no-internet` accepts that
  path.
- **`extraEgress` is the operator's deliberate exception.** Whatever it opens,
  an offline workspace reaches.
- **Virtual and None workspaces have no workspace pod**, so only the web
  tools are blocked there.
- **The network is fixed when the work is created.** Narrowing a project's
  default does not narrow its jobs and sessions that already exist.
- **Indirect paths.** Offline work can still ask for online work: an
  automation that an agent saves (with the `catalog_authoring` grant) starts
  jobs that don't inherit the agent's network, a session that continues
  another of its user's jobs with feedback steers that job on the job's own
  network, an agent with `message_peer` can ask another one that is online, and
  personal memory holds what other sessions learned.
- **Enforcement is the cluster's.** NetworkPolicy works only when the
  cluster's CNI enforces it. The start-up check below detects a cluster that
  does not. It checks the start only: a policy that stops being enforced
  later, for example after a CNI restart, goes unnoticed by running
  workspaces.
- **IPv6 and ICMP.** The policies name IPv4 ranges only. Whether a workspace
  on a dual-stack cluster reaches anything over IPv6, and whether `ping`
  gets through, depends on the cluster's policy implementation. Check both on
  your cluster.

### The start-up check

A new pod's NetworkPolicy takes effect a moment after its containers start,
and a connection opened in that moment stays open. So every container
workspace (job, session and IDE pods) first runs an init container,
`canary-wait`, and nothing of its own until that container has seen the pod's
policy in force; a custom image's own start-up code waits too. A probe pod on
every node accepts connections on two ports. Every network allows the first
and none allows the second, so the check passes when the allow port answers
and the deny port is refused, three rounds in a row.

When the check has not passed after `timeoutSeconds` (60 by default), the
workspace does not start. There are two reasons:

- `network_policy_unenforced`: the deny port stayed reachable, so the cluster
  did not enforce the workspace's network policy;
- `network_gate_unreachable`: the probe on the workspace's node did not
  answer.

How the reason reaches you depends on one orchestrator setting,
`orchestrator.containerStartupStageAuthority.enabled` (on in the chart's values):

- **On:** the job or session shows the reason in the Cockpit and in its API
  read, and stays in that state until you cancel it or end the session. A
  new job's workspace that passed its check records the time, returned as
  `workspace_network_verified_at` by `GET /api/jobs/{id}` and
  `GET /api/persistent/threads/{id}`. A session's workspace, an IDE pod and
  a reattached or restored workspace may show `null` although they passed.
- **Off:** the job fails, and its error says "The workspace was not started:
  the cluster did not enforce its network policy in time…" (or the text for
  an unreachable probe). No pass time is recorded.

A cluster that enforces no NetworkPolicy therefore starts no container
workspace. [Troubleshooting](troubleshooting.md#a-workspace-doesnt-start-its-network-policy-is-not-enforced)
says what to do. The check is on by default while policies are enabled
(`workspace.networkPolicy.startupGate.enabled`).

What the check costs and what it leaves out:

- **Start time.** Each container workspace starts a few seconds later: the
  check needs three good rounds, one second apart. On a single-node K3s it
  added 4 to 5 seconds per start in our own check; on a five-node K3s
  cluster the check itself took 3 to 4 seconds on every node.
- **One more image.** Every workspace pod and the probe run the driver shim
  image (`connectors.drivers.shim.image`). An installation that mirrors
  images must mirror it too.
- **Only the start is checked.** A policy that stops being enforced later
  goes unnoticed by workspaces that already run.
- **VM workspaces and manifest-hosted workspaces are not checked.**

### Set up the networks

This part is for operators. The values live under `workspace.networkPolicy`
and `workspace.defaults`; the
[Helm values](https://docs.superhuman-remote-worker.com/reference/helm-values/)
reference describes every key, and the chart guide covers
[network isolation](../helm/README.md#network-isolation) and the
[start-up check](../helm/README.md#workspace-start-up-check) in detail.

- **Policies must be on and enforced.** `workspace.networkPolicy.enabled`
  (default `true`) renders them, and the cluster's CNI must enforce them (see
  [Requirements](getting-started.md#requirements)). With policies off,
  `no-internet` is not offered: work that asks for it is refused, and the
  render fails when it is the default.
- **The installation's default** is `workspace.defaults.network`
  (`internet-only`). It must name a network the installation renders, or the
  render fails. With `no-internet`, every job and session is offline unless an
  administrator chooses a wider network for it or for its project.
- **Values that redeclare the tiers need the `no-internet` entry.** The
  chart's default values list three tiers under
  `workspace.networkPolicy.tiers`. Helm replaces a list as a whole, so values
  that set the list themselves (for example to deny a server's own address,
  as the generated installer does for a single server) render only the tiers
  they list. Without the third entry the installation has no `no-internet`
  network: nothing changes for existing work, and work that asks for it is
  refused. To offer it, add the entry:

  ```yaml
  workspace:
    networkPolicy:
      tiers:
        # ... your internet-only and home-allowed entries, unchanged ...
        - name: no-internet
          publicEgress: false          # no public internet rule, no Tailscale rule
          clusterDnsOnly: true         # DNS only to the cluster's resolver
          allowCallerExtraBody: false
          # Not read while publicEgress is false. With it, an older chart
          # renders this entry like internet-only, not as an open rule.
          except:
            - 0.0.0.0/8
            - 10.0.0.0/8
            - 100.64.0.0/10
            - 127.0.0.0/8
            - 169.254.0.0/16
            - 172.16.0.0/12
            - 192.168.0.0/16
  ```

  The names are fixed: an installation changes what `no-internet`,
  `internet-only` and `home-allowed` allow, or leaves one out, but can't add
  another. A misspelled key in an entry fails the render. Keep each network's
  rules inside the next wider one's, so that the order above holds.
- **`allowCallerExtraBody`** on a tier entry decides whether work on it may
  carry `llm.extra_body` from its own configuration. It defaults to `true` on
  a tier with public egress and to `false` on one without.
- **DNS on clusters whose resolver is not CoreDNS in `kube-system`.** A tier
  with `clusterDnsOnly` may query only the pods that
  `workspace.networkPolicy.dnsNamespace` (`kube-system`) and `dnsPodSelector`
  (`k8s-app: kube-dns`) select, on port 53. OpenShift and node-local resolvers
  (NodeLocal DNSCache, GKE Cloud DNS, AKS LocalDNS) need other values, or
  their address in `dnsExtraPeers`, for example
  `- ipBlock: {cidr: 169.254.20.10/32}` for NodeLocal DNSCache. Helm merges
  `dnsPodSelector` with the shipped one: set `k8s-app: null` next to your own
  label to replace it. With wrong values, an offline workspace resolves no
  name at all, in-cluster names included.
- **`extraEgress`.** `workspace.networkPolicy.extraEgress` holds raw egress
  rules added to every tier. A tier entry's own `extraEgress` replaces that
  list for its tier, and `[]` removes it. The local k3d values open Traefik,
  which serves the Cockpit and the API, to every tier; give `no-internet` its
  own list to keep it narrower. Never open the start-up check's `denyPort`:
  every workspace start then fails.
- **Node and load-balancer addresses.** `home-allowed` subtracts only the
  k3s pod and service ranges by default. Add your cluster's ranges and your
  nodes' and load balancers' addresses to its `except` list, or its
  workspaces reach the nodes' SSH and HTTP(S) ports. A node with a public
  address is within reach of `internet-only` too until you add it there.
- **The start-up check** is `workspace.networkPolicy.startupGate`: `enabled`
  (`true`), `timeoutSeconds` (`60`, from 10 to 110), `allowPort` (`8090`) and
  `denyPort` (`8091`). The two ports must differ and may not be 22, 53, 80
  or 443; choose ports above 1023, because the probe runs without
  privileges. Set `enabled: false` only on a cluster that you knowingly run
  without enforcement. The probe (the DaemonSet
  `<release>-workspace-gate`) and each workspace's init container run the
  shim image `connectors.drivers.shim.image`: mirror it for an air-gapped
  installation, and admit it where an image allow-list applies.
- **Upgrade order.** Upgrade the chart and images first, with your existing
  values; change the values in a second upgrade. An older chart's schema
  refuses `workspace.defaults.network`, and an older chart renders a
  `no-internet` entry like `internet-only`. Start work on `no-internet` only
  after every orchestrator and agent pod runs the new images: an older
  orchestrator labels a workspace from its project, and an older agent does
  not refuse its web tools.

## MCP tool permissions

An editor can [choose MCP tools](concepts.md#choosing-mcp-tools) for a whole
connector. SRW matches the server's original, case-sensitive tool names
before assigning agent names. It filters the definitions it sends to the
model and checks again when the agent calls a tool. The managed server's
front also checks the selection and the access level on each lease.
Selecting a write tool cannot override a managed read-only restriction.

Remote servers supply their own descriptions and hints about side effects.
Check the server and limit its credential to the access you intend. If one
tool accepts both `action=draft` and `action=send`, selecting its name
allows either action subject to the existing permission checks. The selection
leaves resource helpers, server questions and upstream credentials unchanged.

A saved change invalidates pending approvals for that connector, even if a
tool is subsequently restored. SRW applies a removal as soon as it learns of
it. Even if a notification is lost, the previous selection expires within
30 seconds. When SRW cannot confirm a current selection, it withholds that
connector's server tools until it can, including in **All available tools**
mode. Earlier messages may still mention a removed tool, and a call already
sent may finish.

## Defense in depth

The separation above is the primary architectural boundary. Other controls
limit impact when individual assumptions fail:

- **Capability and grant checks** filter tools by deployment support, expert
  configuration, workspace tier, user grants, project attachment, and current
  service readiness. Individual operations still authorize at execution time.
- **Human gates** can require approval for tool calls, privileged commands,
  workspace upgrades, job completion, or file-effect application.
- **An MCP server's questions** are declined unless its connector, or the
  administrator's default, accepts them, and that setting answers only yes/no
  confirmations. Typed input and links are answered only by a person in a
  Read-only or Auto-accept session; a job declines them. The card tells the
  user never to enter passwords or keys, a link opens only on click in a new
  tab that cannot reach SRW's page, and the model learns only that the user
  answered, not what they typed.
- **[Workspace networks](#workspace-networks)** constrain workspace egress and
  in-cluster reach. They work only when the cluster CNI or paired controller
  actually enforces Kubernetes NetworkPolicy, and the start-up check refuses to
  start a container workspace where it does not.
- **Scoped credentials** keep broad administrative and model credentials in the
  trusted plane where possible. Credentials intentionally delivered to a
  workspace must be treated as exposed to code in that workspace.
- **Durable audit records** make model requests, tool activity, lifecycle
  events, approvals, and selected effects inspectable when audit collection is
  enabled.
- **Disposable runtimes** reduce persistence. Durable files and checkpoints are
  restored through explicit storage paths rather than by trusting a long-lived
  process.
- **Final-state authority** remains with the orchestrator. An agent reports
  completion or a freeze condition; it does not directly persist its own final
  job status.

These controls should not be represented as proof that model output is safe or
correct. Prompt injection, mistaken authorization, vulnerable dependencies,
supply-chain compromise, kernel or hypervisor escape, and malicious external
services remain possible.

## Deployment guidance

Before exposing a deployment or connecting valuable systems:

1. Run one deployment per organisation, and approve only accounts of people
   you trust (see [Supported deployment model](#supported-deployment-model)).
   Keep `auth.oidc` limited to SRW's own Keycloak clients.
2. Pin component images to verified digests or registry-enforced immutable tags;
   do not rely on the source chart's moving development defaults.
3. Put model, encryption, identity, and infrastructure credentials in a secret
   manager rather than values files.
4. Confirm NetworkPolicy enforcement with the actual cluster CNI, and keep the
   workspace [start-up check](#the-start-up-check) on. Choose the
   installation's default network (`workspace.defaults.network`) for the work
   you run; `no-internet` keeps every workspace off the internet unless an
   administrator chooses otherwise.
5. Disable privileged FUSE workspaces unless the feature is required; isolate
   workspace nodes when it is enabled. The in-pod plane already removes it
   from most Session workspaces (see above). Keep `workspace.customImages.privileged`
   off, and add only images you trust to
   `workspace.images.trustedRepositories`. Cap what one workspace may request
   with a namespace `LimitRange` and `ResourceQuota`; SRW sets no ceilings of
   its own.
6. Prefer VM workspaces for adversarial repositories or privileged commands.
7. Restrict connector permissions, network destinations, and data scopes to the
   minimum needed by one project.
8. Begin with read-only sessions and review-gated jobs before enabling full
   autonomy, schedules, or project loops.
9. Configure backups outside the failure domain of the SRW cluster and test
   restoration.
10. Monitor audit and lifecycle events, and define retention for workspaces,
    checkpoints, credentials, and logs.
11. Keep Kubernetes, the container runtime, KubeVirt, SRW, and bundled services
    patched.

The local k3d values intentionally contain published development credentials
and a single-node data plane. They are for evaluation only.
