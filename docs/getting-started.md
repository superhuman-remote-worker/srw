---
title: Get started
description: Try SRW in one Docker container or install it on Kubernetes, then run your first session and job.
---

# Get started

The same Helm chart powers each installation.

- **[One-container trial](trial.md)** for testing on a trusted Linux amd64
  host with Docker. It includes a K3s node, a local HTTPS address and a
  generated administrator login. It requires privileged access.
- **The generated installer** (recommended). A form on the SRW website writes
  your Helm values, Secrets, an `install.sh` and a runbook. It works on a fresh
  Linux machine running k3s or on a Kubernetes cluster you already have.
- **Local k3d from a clone**, for development and for evaluating changes to
  SRW itself on a Linux workstation.

Each opens Cockpit, SRW's web app, where you add models and
start work. That part is described at the end of this page.

## Requirements

For a [Docker trial](trial.md#host-sizing), start with **2 vCPU and 6 GiB
RAM** on Linux amd64. Both trial images also ran on 4 GiB, with about
250 MiB available at peak. Allow **25 GiB of free space** on Docker's
storage filesystem, plus space for any downloaded archive and your data.

For **Evaluation on k3s**, we recommend **4 vCPU and 8 GiB RAM**. This
profile includes Nextcloud and keeps a spare worker ready. On the smaller
3 vCPU, 7 GiB node, the job finished, but the spare worker had to wait
32 seconds for the workspace to release resources.

### Measured memory use

| Setup | Host | Light jobs | Idle RAM | Peak RAM |
|---|---|---:|---:|---:|
| Docker trial | 2 vCPU, 4 GiB | 1 | 2.90 GiB | 3.57 GiB |
| Preloaded Docker trial | 2 vCPU, 4 GiB | 1 | 3.03 GiB | 3.58 GiB |
| Preloaded Docker trial | 2 vCPU, 6 GiB | 2 concurrent | 3.04 GiB | 4.28 GiB |
| Evaluation v0.6.1 | 3 vCPU, 7 GiB | 1 | 3.75 GiB | 4.26 GiB |
| Evaluation v0.6.1 | 4 vCPU, 8 GiB | 1 | 3.77 GiB | 4.45 GiB |

We sampled memory every two seconds across each dedicated Linux VM,
including the OS and cluster services. Idle RAM is the median after
startup. Peak RAM is the highest sample during the jobs and worker
replacement. Each run kept a chat open while the jobs wrote, read and
delivered small files through Git. The VMs had no swap. A test endpoint
supplied model replies and the browser ran on a separate machine.

Kubernetes schedules pods using their resource requests. When the two
Evaluation workers overlapped, the pods requested **3.23 vCPU and
6.82 GiB RAM** even though the node used only 4.45 GiB at peak. Allow
extra capacity for parallel work, builds, optional services and local
model inference.

### Production and development

Start planning with **8 vCPU and 16 GiB RAM** for the Production platform
or a [full k3d development cluster](local-kubernetes.md#prerequisites).
Size production clusters for the workload and availability you need.
Include memory for each running VM if you use KubeVirt.

## Install with the generated installer

Open <https://superhuman-remote-worker.com/configure>. The page runs in your
browser and your answers stay there. It asks where SRW runs, which setup you
want, how people reach it, who administers it and how you will use AI models.
Then it shows a runbook and offers **Download installation ZIP**.

### Where it runs

- **New single node (k3s).** One Linux machine becomes a single-node cluster.
  k3s brings Traefik as the ingress controller and `local-path` storage, so the
  generated values use ReadWriteOnce workspace claims. The runbook gives the
  commands to install k3s and Helm. If the server also runs other services,
  has several network interfaces, or must keep volumes on a separate disk,
  follow [Prepare a shared Linux host for SRW on K3s](k3s-host-preparation.md)
  first.
- **Existing Kubernetes cluster.** You name the ingress class (`traefik` or
  `nginx`) and optionally a storage class. Leave **My storage class supports
  ReadWriteMany** ticked only if it does (Longhorn, CephFS, NFS and most cloud
  file stores do); untick it for block-only storage.

### Choose a profile

| Profile | Use it for | What it sets up |
|---|---|---|
| **Evaluation** — everything bundled | Trying SRW on a machine only you can reach | Postgres, identity, Git, cloud storage and search in one release, with every generated password in `values.yaml`. Keeps one agent warm for the first job. |
| **Production** — your Secrets, your services | An installation people rely on | Credentials in a separate Secret you apply. Each bundled service (Postgres, identity provider, Git, cloud storage) can be swapped for one you already run. Optional **HA databases with CloudNativePG**: two instances per database with automatic failover and a second orchestrator replica. |
| **Production + VMs** — full virtual machines per job | Work that needs its own kernel or root | Everything in Production, plus KubeVirt workspaces with gated `sudo`. Needs nodes with hardware virtualization. |

### What you download

The ZIP contains:

- `values.yaml` — the Helm values for your answers.
- `srw-secrets.yaml` — Production profiles only: the Secret with every
  generated credential. Replace each `CHANGE_ME` with a credential for
  something you run yourself (for example an external database); `install.sh`
  refuses to start while one is left. Store the file in your secret manager
  afterwards, not in Git.
- `install.sh` — everything after "kubectl can reach the cluster".
- `runbook.md` — the same steps the page shows, from preparing the node to the
  first login.

### Installer prerequisites

- **An existing cluster:** Kubernetes 1.28 or newer, an ingress controller, a
  default StorageClass, and a CNI that enforces NetworkPolicy (Calico, Cilium,
  Antrea, OVN, or k3s with kube-router; Flannel alone ignores policies). On a
  cluster that enforces no policy, container workspaces don't start (see
  [The start-up check](security-model.md#the-start-up-check)). Check the
  allocatable resources on each node, existing workloads and namespace quotas.
- **CPU architecture:** x86-64 (`linux/amd64`) nodes. SRW's images are built
  for amd64 only, so ARM hosts (arm64, such as a Raspberry Pi or AWS Graviton)
  cannot run them.
- **On the machine you install from:** Bash, `kubectl`, Helm 3.12 or newer (Helm 4 too),
  `ssh-keygen` and `base64`.
- **DNS and network:** with a domain, point a wildcard record `*.<domain>` and
  `<domain>` itself at the ingress. SRW serves Cockpit on `<domain>` and uses
  `api.`, `mcp.` and, for bundled services, `auth.`, `git.` and `cloud.`
  subdomains. Ports 80 and 443 must reach the ingress; for Let's Encrypt,
  port 80 must be reachable from the internet. Without a domain, choose
  **Self-signed HTTPS through proxy** and reach SRW on one IP address or
  `localhost`.

### Run it

Extract the ZIP and run the script from its directory with `kubectl` pointed at
the cluster:

```bash
chmod +x install.sh
./install.sh
```

The script checks its tools and the cluster, installs cert-manager,
CloudNativePG or KubeVirt only when your choices need them and they are
missing, applies the Secrets, then runs `helm upgrade --install … --wait
--timeout 20m` and waits for the orchestrator and Cockpit. The orchestrator
starts last because it waits for the databases, identity, Git and migrations;
ten minutes on a first install is normal. The script is idempotent: if a step
fails, fix the cause and run it again. See
[Troubleshooting](troubleshooting.md) for the common failures.

When it finishes, it prints the Cockpit address and the login: your admin
username with the `KC_REALM_ADMIN_PASSWORD` from `values.yaml` (Evaluation) or
`srw-secrets.yaml` (Production). It also prints the command to back up
`APP_ENCRYPTION_KEY`. Do that now: every stored API key is encrypted with it
and is unrecoverable without it.

With **Self-signed HTTPS through proxy**, the browser shows a certificate
warning the first time you open the Cockpit address, because the chart signed
the certificate itself. Accept it once for that address. Upgrades keep the
certificate until the address changes or it nears its one-year expiry.

The [Helm chart guide](../helm/README.md) covers the same installation by hand,
every value it sets, upgrades and VM workspaces.

### Models

Set defaults for **chat** and **auxiliary** to start ordinary sessions and
jobs. One tool-capable model can handle both. Add **embedding** (vectors with
up to 4,096 numbers) for vector search and memory recall and **rerank** for
recall ordering. Experts with explicit memory requirements still need the
corresponding models. The models can come from your own OpenAI-compatible server
or from a provider of your choice. [Models](models.md) lists suitable models and
a fully self-hosted setup.

With an OpenRouter key, SRW can be ready at the first login: in the form, open
**Preconfigure model access**, tick **Preconfigure providers or an endpoint**
and select OpenRouter. The form never asks for the key itself; the download
carries `OPENROUTER_API_KEY: CHANGE_ME` in `values.yaml` (Evaluation) or
`srw-secrets.yaml` (Production). Replace it with your key before running
`install.sh`, and the chart seeds an OpenRouter chat model, Qwen3 Embedding 8B
and Qwen3 Reranker 8B and pins the four defaults.

Otherwise you add models in Cockpit after the first login (below). The form's
**Use AI subscriptions** option instead installs a proxy that lets you connect a
supported subscription account under **Settings → Administration →
Subscriptions**. Import a supported model and check both required defaults.

## Run SRW locally with k3d

To develop SRW, or to evaluate a change before it is released, run the chart
from a clone on a single-node k3d cluster on a Linux workstation. We recommend
8 vCPU and 16 GiB RAM for this development setup. The values file contains
published development credentials. Keep that installation private.

```bash
git clone https://github.com/superhuman-remote-worker/srw.git
cd srw
cp deployment/values-local.yaml.example deployment/values-local.yaml
```

[Local Kubernetes with k3d](local-kubernetes.md) walks through the
prerequisites, the bootstrap script, the Helm install and a smoke test. The
[Development guide](development.md) adds the fast edit loop with Tilt.

## First steps in Cockpit

Open the Cockpit address and sign in. You land on a new chat.

### 1. Add models

As long as setup is incomplete, a **System not ready.** banner lists what is
missing, and creating a job or session fails with HTTP 503.

1. Open the account menu at the bottom of the left rail and choose
   **Settings**. Administrators see an **Administration** group; choose
   **Models**.
2. On the **Providers** tab, add your API key under **Provider API Keys** (for
   example OpenRouter), or register an OpenAI-compatible server under **System
   Endpoints**.
3. On the **Catalog** tab, pick the provider, tick **Chat** and
   **Auxiliary** for a model that supports both, enter the **Model ID** and
   choose **Add model**.
   For a system endpoint, **Discover available models** lists what it serves.
4. On the **Defaults** tab, check the defaults for chat and auxiliary.
   SRW pins the first model of a capability as its default
   automatically when none is set.

The banner disappears when every required capability has a model and a
default. Installs made with a model already seeded may skip this step.

### 2. Start a session

A session is a live conversation with an agent. In a new chat (choose **New
chat** in the rail for another), the message box says "Just start typing —
your session spins up when you send." Type and send: the session starts when
you send the first message. Cockpit shows **Starting session** while it
creates the thread, provisions the agent and connects. For more control,
choose **Settings** in the chat's header bar before you send. It opens **New
Session**, where you pick the **Expert**, **Workspace** and **Connectors**, and
what you typed goes with you into the new session. When the header is short
of room, the button shows only its icon. On a running session, the same
button opens the session's settings beside the conversation.

The line right above the message box names the **project** and the
**workspace** the session will use. Change either one there. A chat opened from
a project starts in that project: use **New chat** on the project's page, or
**New chat** in the rail while the page is open. Any other new chat starts in
the project of your last session, or in your only project besides the personal
one. Without either, it starts in your personal project. **New Session** and
**New Job** start with the same project. The assistant uses a shell, so its
sessions start with a Container where your deployment offers one. If you have
not connected your cloud, the line offers that too.

Above that line, the new chat shows your **legion**: what you have
running and standing by. Each project is a frame with one dot per officer
at the top. Below them, each job, ordinary automation and session of yours
has a dot in the colour of its model. A ring means it is working or waiting
for you. Point at a dot to see what it represents and click to open it.
The legion is one Tab stop. Use the arrow keys to move between dots. On a touch screen, tap a frame to
see its work as a list. The round **i** button at the top right names the
colours. Until you have work, it says "No one in the field yet. Your
sessions, jobs and automations fall in here." with a link, **Set up an
automation**. An administrator on **All data**, the default, sees everyone's
jobs, automations and officers there, not only those of their own projects;
**Only my data** narrows it to what a member sees.

A frame shows a few dots and counts the rest as **+N**, and when not every
project fits, the last frame reads **All projects**. Both open the whole
legion, where each project also has a **List** of its work. The whole legion
is also under **Settings → Overview → Legion**, and the **Workbench** offers
it as a panel. Your personal project shows there, and everywhere else in the
Cockpit, as **Personal project** until you rename it. To see starter
prompts in the legion's place, turn off **Show your legion** under
**Settings → General → New chat screen**; the choice is saved on your
account. An administrator chooses the colours: see
[Model colours](models.md#model-colours).

### 3. Create a job

A job is autonomous work that runs without you watching. Open **Jobs** and
choose **New Job**. **Description** is the only required field: describe what
the agent should accomplish, optionally pick a **Project**, an expert and
documents, then choose **Create Job**.

To let it run later, turn on **Start later** first, give the date and the time,
and choose **Plan job**. The job starts once, by itself, also when your browser
is closed. Until then it stands under **Upcoming** on the jobs page, where you
can change or cancel it.

The job's status badge moves from **Created** (waiting for a workspace and an
agent) to **Processing**. With the default **Review** autonomy, the agent
stops at **Pending Review** when it believes the work is done. Open
**Review** on the jobs page: it shows the task, whether the files the agent
named are really there, the agent's summary with what it checked, and the
files and screenshots themselves.

- **Approve** marks the job **Completed**. It asks for a second click, because
  a completed job cannot be resumed. If the job has an open pull request,
  merge that first.
- **Request changes** sends the job back to the agent with what you write. The
  page shows the new result when the agent hands it in.

A completed or failed job keeps its page: choose **View result** on the jobs
page. To let a job complete on its own, set **Autonomy** to
**Full** in the job's execution settings (your administrator may need to allow
that level for you). [Concepts](concepts.md) explains statuses and autonomy
levels.

## From the terminal

Everything above also works without the browser. `srw` is a command-line
client for people and pipelines: it keeps experts and other configuration as
files, starts jobs, waits for them and fetches their results.

```bash
curl -fsSL https://docs.superhuman-remote-worker.com/install.sh | sh
srw login --server https://api.example.com
srw run "Summarise the open issues in this project" --wait
```

[srw CLI](cli.md) covers installing, logging in and a first walkthrough.
