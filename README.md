# Superhuman Remote Worker

**Self-hosted AI agents on your own Kubernetes, with the models you choose.**

[![Main CI](https://github.com/superhuman-remote-worker/srw/actions/workflows/main.yml/badge.svg)](https://github.com/superhuman-remote-worker/srw/actions/workflows/main.yml)
[![Latest tag](https://img.shields.io/github/v/tag/superhuman-remote-worker/srw?label=release)](https://github.com/superhuman-remote-worker/srw/tags)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-9c2832)](LICENSE)
[![Status: public beta](https://img.shields.io/badge/status-public%20beta-5b4a8b)](docs/versioning.md)

[Website](https://superhuman-remote-worker.com/) ·
[Documentation](https://docs.superhuman-remote-worker.com/) ·
[Get started](docs/getting-started.md) ·
[Hardware requirements](#hardware-requirements) ·
[Helm install](helm/README.md)

[![SRW — A complete agent platform, under your control. Travertine banner with a three-pillar Roman temple.](docs/assets/readme-hero.png)](https://superhuman-remote-worker.com/)

Superhuman Remote Worker (SRW) runs AI agents on your own Kubernetes cluster.
You talk to an agent in a live session, or hand it a job and let it work
unattended. Anything that needs a shell runs in a separate pod or VM, one per
job or session, and an agent gets scoped access to the repositories, databases
and folders you connect. SRW works with hosted model providers and with any
OpenAI-compatible server, including one you run yourself. It is open source
under the Apache License 2.0.

You build an agent from three reusable parts:

- an **expert**: the harness image and its private settings. The included SRW
  harness supplies configurable prompts, models and tools;
- a **workspace**: where the work happens. It can be nothing at all, files in
  your object store, a throwaway pod, or a VM with its own kernel;
- a **connector**: what it can reach, such as a repository, a database, a cloud
  folder, a mailbox or an MCP server. A knowledge base is a connector too.

A job brings an expert, a workspace and connectors together. The SRW
orchestrator deploys and manages the work, coordinates execution, and returns
progress, results and an audit trail. The included agent harness works with
the orchestrator to support both interactive sessions and background jobs.

The [`srw/v1alpha1` resource manifests](examples/manifests/README.md) define
Experts, WorkspaceTemplates, Connectors, Projects and Jobs in JSON or YAML.
The same resource API serves `srw` CLI commands and MCP operations. See the
examples for reference and inline configuration, versioned apply, workspace
retention, migration behavior and current hosting requirements.

The model is replaceable. The execution, memory, permissions, observability,
and recovery layers around it are the product.

> [!IMPORTANT]
> SRW is a public beta. Run one deployment per organisation, for users you
> trust: it is single-tenant, and the separation between users and projects
> on one deployment is not yet a hardened security boundary. SRW executes
> model-generated code. Start with disposable data and supervised or
> review-gated workflows, and read the [security model](docs/security-model.md)
> before connecting valuable systems or enabling unattended work.

## The mental model

SRW organizes work around three concepts, each a combination of the building
blocks above: a session is an expert you talk to, a job is an expert working
unattended in a workspace, and a project is a saved recipe of experts,
workspace tier and connectors.


| Concept | Use it for | What persists |
|---|---|---|
| **Session** | Interactive work you want to watch and steer in real time | Conversation, files, citations, and agent state |
| **Job** | A durable goal an agent can plan and execute in the background | Status, checkpoints, artifacts, review history, and logs |
| **Project** | Ongoing work shared by sessions, jobs, and people | Goal, members, knowledge, memory, connectors, repositories, and loops |

**Experts** are configurable agent roles. **Skills** provide reusable
procedures. **Connectors** grant scoped access to repositories, databases,
cloud files, email, MCP servers, and other external systems.

## Why SRW

- **Interactive and autonomous work in one system.** The same agent runtime
  powers low-latency sessions and checkpointed background jobs.
- **Execution outside the harness.** Shell-capable work happens in a separate
  per-job or per-session container or VM, reached through a narrow remote
  workspace interface.
- **Durable work, not disposable prompts.** Checkpoints, files, git history,
  project knowledge, and optional recalled memory let work continue across
  process restarts and context windows.
- **Control over autonomy.** Permission modes, completion review, privileged
  action gates, workspace upgrades, budgets, and an inbox keep people in the
  control path where it matters.
- **Model and tool flexibility.** The model catalog supports hosted providers
  and OpenAI-compatible endpoints; experts and tool groups are configured
  independently of the core runtime.
- **A real control plane.** The orchestrator owns dispatch and final job state,
  while Kubernetes supplies per-workload scheduling, isolation, and scaling.

Depending on the selected expert, workspace, connectors, and deployment
configuration, agents can research the web, interact with websites, process
documents, work in git repositories, query databases, create file deliverables,
manage citations, delegate work to other agents, and
[talk with people](docs/live-talks.md) by phone or from a web page.

## Quick start

### Hardware requirements

You can [try SRW in one Docker container](docs/trial.md) on a Linux amd64
machine with **2 vCPU, 4 GiB RAM and 25 GiB of free disk space**.

| Setup | Smallest tested host | Recommended host | Idle RAM | Peak RAM |
|---|---|---|---:|---:|
| Docker trial | 2 vCPU, 4 GiB | **2 vCPU, 6 GiB** | 2.90 GiB | 3.57 GiB |
| Preloaded Docker trial (offline) | 2 vCPU, 4 GiB | **2 vCPU, 6 GiB** | 3.03 GiB | 3.58 GiB |
| Kubernetes Evaluation | 3 vCPU, 7 GiB | **4 vCPU, 8 GiB** | 3.75 GiB | 4.26 GiB |

RAM figures cover the entire smallest tested host in each row. We measured
idle use after startup and peak use with a chat open and one light job.
The 6 GiB trial handled two jobs at once. The 8 GiB Evaluation node had
room to start a spare worker while the first was still running.
Budget separately for local model inference and larger workloads.
See [measurements and production sizing](docs/getting-started.md#requirements).

### Try SRW with Docker

The [Docker trial](docs/trial.md#start-the-trial) runs its own K3s node,
serves Cockpit at <https://localhost:8443>
and generates an administrator login. It needs privileged Docker access on
a trusted machine. Check the [release notes](https://github.com/superhuman-remote-worker/srw/releases)
for available image tags and digests. The [preloaded image](docs/trial.md#preload-images-for-offline-use)
can start without registry access.

### Install on Kubernetes

SRW installs as one Helm chart on Kubernetes: a fresh Linux machine running
k3s, or a cluster you already have.

1. Open the configurator at <https://superhuman-remote-worker.com/configure>.
   The form runs in your browser, and your answers stay there. It writes your
   Helm values, the Secrets, an `install.sh` and a runbook.
2. Follow [Get started](docs/getting-started.md). It covers the requirements,
   the install and the first login, then adding models and running a first
   session and job.

The bundled **Evaluation** profile includes Nextcloud and keeps an agent
ready.

One tool-capable model can serve both **chat** and **auxiliary**. Connect a
supported subscription, add a provider key or point SRW to your own
OpenAI-compatible endpoint. Embeddings and reranking are optional for
ordinary sessions and jobs. [Models](docs/models.md) explains what depends
on them and how to set up a fully self-hosted system.

### Run from a clone on k3d

To develop SRW or evaluate changes to it, run the same chart on a single-node
[k3d](https://k3d.io) cluster from a clone.

For the full development setup, we recommend **8 vCPU and 16 GiB RAM**
on Linux. Install Docker, `kubectl`, Helm 3.12+ or Helm 4, k3d, OpenSSL,
and an SSH client. The default multi-host
local profile also needs `mkcert`; the single-origin profile does not. For the
models, an OpenRouter key is the quickest start and your own model server
works as well. See the
[complete local prerequisites](docs/local-kubernetes.md#prerequisites)
before starting.

```bash
git clone https://github.com/superhuman-remote-worker/srw.git
cd srw

# Quickest start: paste an OpenRouter key into
# llm.seed.systemApiKeys.openrouter.value. The file already seeds a chat model,
# the Qwen embedding and reranker, and their defaults from that key.
# OpenRouter is optional: the same block shows a self-hosted model server, and
# docs/models.md covers that and other providers.
cp deployment/values-local.yaml.example deployment/values-local.yaml
$EDITOR deployment/values-local.yaml

# Create the cluster, local TLS/DNS, required Secrets, and chart dependencies.
./scripts/local-dev-up.sh

# Install the application. The second values file is written by the bootstrap
# and pins every component image to this checkout (the chart's default
# `latest` tags are built from `main` and can be older than a `develop` chart).
helm install srw ./helm \
  --namespace srw \
  --kube-context k3d-srw \
  --values deployment/values-local.yaml \
  --values deployment/values-local-images.yaml
```

To use one self-signed HTTPS address without `mkcert`, cert-manager, or local
DNS setup, select the single-origin profile when creating the cluster and add
its overlay to Helm:

```bash
SRW_EXPOSURE_MODE=single-origin ./scripts/local-dev-up.sh
helm install srw ./helm \
  --namespace srw \
  --kube-context k3d-srw \
  --values deployment/values-local.yaml \
  --values deployment/values-local-single-origin.yaml \
  --values deployment/values-local-images.yaml
```

Open <https://localhost:8443/> and accept the certificate warning for that
origin. An existing k3d cluster created with the 80/443 mapping must be
recreated to obtain the dedicated `127.0.0.1:8443:30443@server:0` mapping.

Wait for the workloads, then open the Cockpit:

```bash
kubectl --context k3d-srw --namespace srw get pods --watch
```

| URL | Username | Password |
|---|---|---|
| <https://localhost/> | `test` | `srw-k3d-dev-test` |

The local values file also enables six shared test accounts through
`keycloak.devUsers.enabled`; their passwords are listed in
[Log in](docs/local-kubernetes.md#4-log-in). The chart default is `false`, so a
`helm install` without the local values file creates no test accounts. Because
the local values file contains these published credentials, it must never be
used on a reachable deployment.

This source-based path installs the component images built from your checkout's
history, not a release. Continue with the
[local installation and smoke-test guide](docs/local-kubernetes.md). For an
existing cluster, production topology, HA databases, upgrades, and the OCI
chart, use the [Helm chart guide](helm/README.md).

## Workspaces

Workspace choice is a capability and security decision, not just a storage
setting:

| Workspace | Best for | Boundary and limitations |
|---|---|---|
| **Virtual** | Fast, durable file work | Cloud-backed files without a workspace process; no shell, git, or interactive browser |
| **Container** | General coding, browser, and shell work | Separate pod and filesystem, but shares the node kernel; runs privileged by default (see below) |
| **VM** | Work requiring a stronger boundary or gated root access | Separate guest kernel through QEMU/KubeVirt; higher startup and resource cost |
| **None** | Conversation and tools that need no files | No workspace files, shell, browser, or git |

Container workspaces on SRW's own images run privileged by default, with
seccomp `Unconfined`, so rclone can mount cloud folders with FUSE. A Session
whose cloud folders come from the in-pod plane's sidecars runs unprivileged. To
run no privileged workspace, set `workspace.fuse.enabled: false` and
`cloud.rcloneMount.allowContainer: false`; a Container Session then gets its
outbox but no mounted cloud folders. See the
[security model](docs/security-model.md#workspace-boundaries).

Managed Sessions default to Virtual; workers default to Container (`sandbox`).
Explicit workspace selections and Project/account defaults take precedence over
these role defaults; see [workspace configuration](config/README.md).
Available upgrades and tools depend on deployment configuration and the user's grants.

## Architecture

```text
                                      model providers
                                            ▲
                                            │
 Browser / Cockpit UI                       │
    │ HTTPS / WebSocket                     │
    ▼                                       │
┌──────────────── TRUSTED CONTROL PLANE ────┴──────────────────────┐
│  Cockpit BFF  ─────►  Orchestrator  ──►  Agent harness pods      │
│                           │                    │                 │
│                           ▼                    │                 │
│              PostgreSQL · pgvector · audit     │                 │
└────────────────────────────────────────────────┼─────────────────┘
                                                 │ job-scoped
                                                 │ workspace channel
┌────────────── UNTRUSTED EXECUTION / CONTENT ───▼─────────────────┐
│  Virtual files       Workspace container       Dedicated VM      │
│  (no process)        (shared node kernel)      (guest kernel)    │
└──────────────────────────────────────────────────────────────────┘
```

The **Orchestrator** owns APIs, authentication, persistence, provisioning,
dispatch, and final job status. The **agent harness** runs the model/tool loop
but does not use its own filesystem as a shell-capable job workspace. The
**Cockpit UI and BFF** expose sessions, jobs, projects, reviews, settings, and
operational state. PostgreSQL services and pgvector hold application state,
checkpoints, memory, and audit data; optional services add git, cloud storage,
graph data, search, and other integrations.

Read the [architecture guide](docs/architecture.md) for lifecycle and component
details.

## Bounded project loops

Projects can run an experimental loop that repeatedly launches worker jobs
toward a project goal. A typical software cycle uses a Scholar to explore, a
Critic to review, and a Developer to implement; other role sequences support
research and writing.

This is workflow-level improvement: agents propose, test, revise, and preserve
knowledge in project artifacts. It does **not** train the underlying model or
guarantee that each iteration is better. Standard and campaign loops require an
iteration budget or deadline, and unattended runs should be inspected rather
than assumed successful. See [bounded project loops](docs/project-loops.md).

## Security model

SRW assumes repositories, generated files, tool output, and executed commands
may be hostile. A working directory is not a security boundary when generated
code and the process enforcing policy share the same filesystem and security
identity. SRW therefore keeps its orchestrator, policy, harness, and control
credentials outside shell-capable workspaces and fails closed when the required
remote workspace cannot be established.

That separation limits blast radius; it does not make arbitrary code safe.
Containers share a kernel, Kubernetes NetworkPolicy depends on the cluster's
CNI, and privileged FUSE workspaces weaken the container boundary further. Use
dedicated VMs for stronger isolation, minimize credentials and network reach,
keep workspaces disposable, and retain human gates for privileged or
irreversible actions.

Read the full [trust and isolation model](docs/security-model.md). Report
vulnerabilities privately according to [SECURITY.md](SECURITY.md).

## Documentation

| Goal | Start here |
|---|---|
| Install SRW on a server or cluster | [Get started](docs/getting-started.md) |
| Run SRW from a clone on one Linux machine | [Local Kubernetes with k3d](docs/local-kubernetes.md) |
| Install or operate the Helm chart | [Helm chart guide](helm/README.md) |
| Understand components and lifecycles | [Architecture](docs/architecture.md) |
| Understand isolation and trust boundaries | [Security model](docs/security-model.md) |
| Develop and test the repository | [Development guide](docs/development.md) |
| Configure experts | [Expert configuration](config/README.md) |
| Work from a terminal or a pipeline | [srw CLI](docs/cli.md) |
| Try the v1alpha1 resource configuration contract | [Manifest examples and preview](examples/manifests/README.md) |
| Connect to a session workspace over SSH | [SSH access](ssh-access.md) |
| See where the work is heading | [Roadmap](docs/roadmap.md) |
| Browse all public documentation | [docs.superhuman-remote-worker.com](https://docs.superhuman-remote-worker.com/) |

## Contributing

Python applications live under `src/agent/`, `src/orchestrator/`,
`src/mcp_server/`, and `src/vm_controller/`, with common support in
`src/shared/`. Install the component's requirements, then run
`python -m pip install --no-deps -e .` from the repository root. Launch the
agent with `python -m agent` and the backend with
`uvicorn orchestrator.main:app --port 8085`. See the
[development guide](docs/development.md) for dependency sets and local setup.

Bug reports, focused fixes, documentation improvements, and design discussions
are welcome. Start with [CONTRIBUTING.md](CONTRIBUTING.md), and use the
[issue tracker](https://github.com/superhuman-remote-worker/srw/issues)
for reproducible bugs and proposals. Do not open public issues for security
reports.

## License

SRW is **open source** under the [Apache License 2.0](LICENSE). You may use,
modify, and redistribute it for any purpose, including commercially, and it
comes without warranty. A redistribution keeps the license text and the
[NOTICE](NOTICE) file. The license does not cover the project's name and logo.

Releases up to and including v0.5.0 were published under the Functional Source
License (FSL-1.1-ALv2). They are now offered under the Apache License 2.0 as
well.

Third-party software shipped in SRW images is documented in
[THIRD_PARTY_LICENSES.md](THIRD_PARTY_LICENSES.md).
