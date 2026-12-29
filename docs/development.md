---
title: Development guide
description: Set up a development environment, iterate against a local k3d cluster, and run the same tests and linters as CI.
---

# Development guide

SRW deploys to Kubernetes in every environment. Local Python and frontend
processes are useful for a fast edit/debug cycle, but they connect to services
in a running cluster; they do not replace the cluster.

For contribution scope and pull-request expectations, read
[CONTRIBUTING.md](../CONTRIBUTING.md).

## Repository map

| Path | Responsibility |
|---|---|
| `src/orchestrator/` | FastAPI API, authentication, dispatch, provisioning, persistence, and migrations |
| `src/agent/` | LangGraph worker and session runtime, tools, and graph execution |
| `src/mcp_server/` | MCP API client and service |
| `src/vm_controller/` | Workspace VM lifecycle controller |
| `src/shared/` | Framework-free contracts and helpers; `runtime/` holds common configuration, LLM, memory, and transport support for agent and orchestrator |
| `cockpit/` | Angular web application |
| `cli/` | `srw`, the command-line client: a Go module of its own that calls the public API |
| `config/` | Expert, role, prompt, tool, and skill configuration |
| `helm/` | Kubernetes deployment artifact and values schema |
| `docs/`, `docs-site/` | Public documentation and the Astro Starlight site that publishes it |
| `deployment/`, `scripts/` | Local overlays and operational helpers |
| `tests/` | Python unit, integration, chart-contract, and end-to-end tests |

Nested projects in the checkout are separate scopes unless a task explicitly
targets them.

## Start the local cluster

Complete [Local Kubernetes with k3d](local-kubernetes.md) first. Keep the
cluster running while using host-side Python tools or the Cockpit development
server.

## Python environment

CI uses Python 3.12.

```bash
python -m venv venv
source venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -m pip install -r src/orchestrator/requirements.txt
python -m pip install -r requirements-dev.txt
python -m pip install --no-deps -e .
playwright install chromium
```

Dependency sets remain separate. For MCP development, install
`src/mcp_server/requirements.txt`; for the VM controller, install
`src/vm_controller/requirements.txt`. The editable install exposes whichever
application packages are present in the checkout or image. `src/` is a source
root, not an import package; imports use `agent`, `orchestrator`, `mcp_server`,
`vm_controller`, or `shared` without adding `PYTHONPATH` entries.

For an environment matching the deployed orchestrator or controller, use the
[role dependency locks](../requirements/README.md), including their Python and
platform targets. The combined Python 3.12 developer/test environment above uses
the declarations and shared constraints; it does not combine the role locks.
CI audits the locks themselves for known vulnerabilities; the same README says how
to run a lock update and what the audit does not see.

PDF processing also needs Poppler:

```bash
# Fedora
sudo dnf install poppler-utils

# Debian or Ubuntu
sudo apt-get install poppler-utils
```

Copy the host-side environment template and add only the credentials needed for
your work:

```bash
cp .env.example .env
$EDITOR .env
```

Do not commit `.env`, copied values files, kube Secrets, tokens, or private
deployment overlays.

For [knowledge base files](api.md#files-and-pictures), `KNOWLEDGE_FILE_MAX_MB`
sets the upload limit. Helm uses `orchestrator.knowledgeFileMaxMb` (1 to 100,
default 25). The local `scripts/k3d-knowledge-api-gate.py` check expects
the default and an ingress that passes the oversized request through to SRW
so it can check the error message.

## Reach cluster databases

Application database Services are ClusterIP-only. Forward them to the host:

```bash
KUBE_CONTEXT=k3d-srw KUBE_NAMESPACE=srw scripts/port-forward-dbs.sh
```

The default local ports are application PostgreSQL on 5432, pgvector on 5433,
and audit PostgreSQL on 5434. Keep the forwarding process open while running
host-side initialization, orchestrator, or agent processes.

When a local environment needs a database credential, read it from the local
cluster Secret instead of copying a value from documentation:

```bash
kubectl --context k3d-srw --namespace srw get secret srw \
  --output jsonpath='{.data.POSTGRES_PASSWORD}' | base64 --decode
```

## Initialization helpers

```bash
python init.py
python init.py --only-orchestrator
python init.py --only-agent
python init.py --create-backup before_experiment
python init.py --restore-backup backups/<backup-directory>
```

`python init.py --force-reset` deletes initialized application and workspace
data. Use it only against a confirmed disposable development environment.

## Run services on the host

Start the orchestrator:

```bash
uvicorn orchestrator.main:app --reload --port 8085
```

The agent is an HTTP service driven by the orchestrator; job descriptions and
feedback are not command-line inputs.

```bash
# Jobs and sessions (default)
python -m agent --port 8001 --loop

# Jobs only
python -m agent --mode worker --port 8001 --loop

# Interactive sessions only
python -m agent --mode persistent --port 8002 --loop

# Resolve a different expert configuration
python -m agent --config scholar --port 8001 --loop

# Verbose logs
LOG_LEVEL=DEBUG python -m agent --port 8001 --loop
```

`--loop` keeps the manually started process alive after one job. In Kubernetes,
pod lifecycle normally provides that behavior.

Even when the harness runs on the host, a shell-capable workspace must still be
remote. The orchestrator injects its job-scoped workspace connection at
dispatch; production code has no local-filesystem fallback.

## Cockpit

CI uses Node.js 22 and npm.

```bash
cd cockpit
npm ci
npm start
```

The Angular development server prints its local URL. Backend and authentication
behavior still depend on the configured cluster or host-side orchestrator.

Useful checks:

```bash
npm test
npm run i18n:check
npm run build
```

User-facing copy must be added to both
`cockpit/src/assets/i18n/en.json` and
`cockpit/src/assets/i18n/de-DE.json`.

## Fast inner loop with Tilt

Tilt live-syncs source into the local Kubernetes workloads and rebuilds images
when a live update is not safe.

Install the pinned development version without root privileges:

```bash
mkdir -p "$HOME/.local/bin"
TILT_VERSION=0.37.3
curl -fsSL \
  "https://github.com/tilt-dev/tilt/releases/download/v${TILT_VERSION}/tilt.${TILT_VERSION}.linux.x86_64.tar.gz" \
  | tar -xz -C "$HOME/.local/bin" tilt
chmod +x "$HOME/.local/bin/tilt"
tilt version
```

Create `deployment/values-local.yaml` first, then run the idempotent wrapper:

```bash
./scripts/local-dev-tilt-up.sh
```

For later sessions, start the retained cluster before Tilt:

```bash
k3d cluster start srw
tilt up
```

The Tilt UI is served at <https://localhost:10350>. Ctrl-C stops its watcher
and leaves the deployed release and cluster running. Use `tilt ci` for a
single apply without a persistent watcher.

### Edit-to-effect behavior

| Component | Development loop | Expected signal |
|---|---|---|
| Orchestrator | Live sync plus `uvicorn --reload` | WatchFiles reload in the pod log; health endpoint returns 200 |
| Cockpit | Live sync plus Angular/Vite HMR | Browser refresh or component update after the compile finishes |
| MCP | Live sync plus the watchfiles wrapper | FastMCP restarts and `/health` returns 200 |
| Agent | Image rebuild, Helm fan-out, and orchestrator rollout | The next job or session pod reports the new image identity |
| Dependencies or Dockerfiles | Full image rebuild | Tilt resource rebuilds and the owning workload rolls |

Existing agent pods retain the image and imported code with which they started.
End the disposable session or job and create another when validating an agent
image change.

Tilt sometimes misses an edit, most often in the agent image, and still shows
`srw` as green. The resource `running-source` compares the tree with what runs
and turns red with the names of the files that did not arrive. You can run the
same check by hand:

```bash
scripts/check-running-source.py
```

To repair it, write one of the named files again with the same bytes. Do not use
`tilt trigger srw`: it uninstalls the release first.

Common commands:

```bash
tilt args -- --port 10351
tilt down
```

`tilt down` removes the Helm release managed by Tilt. Disabling the `srw`
resource also runs its Helm delete command; it does not merely pause source
sync. These actions do not delete the k3d cluster or every retained PVC.

Each image rebuild leaves its previous tags in the local registry and the k3d
node. See [Reclaiming disk](local-kubernetes.md#reclaiming-disk) to prune them
or to schedule a daily cleanup.

## Develop and verify

For a substantial behavior change, open an issue or proposal that records the
problem, constraints, intended behavior, and acceptance evidence before the
implementation grows. Keep pull requests narrowly scoped.

Use the smallest relevant checks during iteration, then broaden them in
proportion to risk.

### Job HTTP contracts

The public create request is described in
[`schemas/job_create.py`](../src/orchestrator/schemas/job_create.py); the job-list
envelope and its rows are described in
[`schemas/job_list.py`](../src/orchestrator/schemas/job_list.py). List response
models are documentation only: the route retains its dictionary serializer and
existing redaction. Do not install a filtering response model as a schema cleanup.

Cockpit's `JobListPage`/`JobSummary` projections live in `core/models/audit.model.ts`;
`Job` lives in `core/models/api.model.ts`. The shared synthetic
[`job-list-page.json`](../cockpit/src/app/core/models/fixtures/job-list-page.json)
is checked against the mounted ASGI route and the real Cockpit HTTP service.
Schema tests guard field names and nullable values. Current server responses
always include `as_of` and `filters`; Cockpit retains optional metadata for
compatibility and its synthetic empty result on errors.

List counts and offsets refer to display roots, with matching child rows riding
along. `total=null` means counting was skipped; `total_is_capped=true` marks a
numeric lower bound. Carry `as_of` between pages to exclude newer inserts; it
does not freeze status changes or deletions. Real PostgreSQL pagination coverage
lives in `tests/test_job_subjob_roster_real_postgres.py`. Keep the existing
agent/MCP bare-array compatibility adapter when extending this contract.

### Python

Run from the repository root with the project virtual environment active and
`requirements-dev.txt` installed:

```bash
python -m pytest tests/test_<area>.py -x -q --tb=short
ruff check src/ tests/
ruff format --check src/ tests/

# Full parallel suite; stops on first failure
./scripts/pytest-fast.sh

# Full results for acceptance and timing, even when some tests fail
./scripts/pytest-fast.sh tests/ -q --tb=short --maxfail=0
```

CI never formats code for you: main's lint refuses unformatted files, and
develop's lint only reports them. Install the repository's pre-commit hook
once per clone, and it formats the staged Python files under `src/` and
`tests/` before each commit:

```bash
git config core.hooksPath scripts/git-hooks
```

The runner defaults to the smaller of the detected CPU count and eight workers.
It uses `--dist loadfile`, keeping all tests from a file on the same worker so
module-scoped fixtures retain their normal lifetime. Both `main` and `develop`
Python CI jobs use this runner inside six independent shards; `develop` can
select affected test files. CI completes every shard even when a test fails.

The runner uses the active `python`. Select an interpreter explicitly with
`SRW_PYTHON`, and override the worker count with `SRW_PYTEST_WORKERS` when needed:

```bash
SRW_PYTHON=.venv/bin/python ./scripts/pytest-fast.sh
SRW_PYTEST_WORKERS=4 ./scripts/pytest-fast.sh
```

Use the path of your actual virtual environment (`venv/bin/python` if following
the setup above). Keep worker counts bounded; avoid `-n auto`, since each worker
imports the substantial agent and orchestrator stacks.

Fast Postgres settings are automatic. Before collection in every pytest process,
including each xdist worker, `tests/conftest.py` gives disposable
`PostgresContainer` instances `fsync=off`, `synchronous_commit=off`, and
`full_page_writes=off`. No extra flag or plugin is needed, and explicit container
commands are preserved. Direct `python -m pytest` receives the same database
defaults but runs serially unless parallelism is requested. Database integration
tests still need a working Docker-compatible container runtime; compare skipped
tests as well as failures when measuring performance.

CI partitions pytest's actual collection by file, balancing measured durations.
New files are included automatically; stale timing data affects balance, never
coverage. Each shard uploads its exact selection, JUnit results and file
durations as a `python-shard-*` artifact; `develop` also uploads the durations
alone as `python-file-timings-*`.

The weights are computed once per workflow run, by the `pytest-weights` job, and
every shard downloads that one file: shards that weighed files differently would
partition differently, and a test file could run twice or not at all. The job
starts from `policy/pytest_file_timings.json` and sets each file that recent
`develop` runs measured to the median of its newest durations
(`scripts/pytest_recent_timings.py`). If the measurements cannot be read, it
uses the committed file unchanged.

Reproduce one shard from the repository root with the active environment,
optionally with the weights file of a CI run (its `pytest-weights` artifact):

```bash
python scripts/pytest_shard.py --index 0 --count 6 \
  --report-dir /tmp/srw-python-shard-0 tests/
```

Run every index from 0 to 5 to cover the suite. Worker overrides apply to each
shard separately; two local shards with four workers each use eight workers in
total. Add `--plan-only` to inspect the partition without executing tests, and
`--timings <file>` to partition with a downloaded weights file. To refresh the
committed weights from the reports of one complete run:

```bash
python scripts/pytest_file_timings.py /tmp/shard-*/junit.xml \
  --output policy/pytest_file_timings.json
```

Tests modeling external polling can use `tests/_asyncio_clock.py` to accelerate
one owner's waits. Keep real elapsed-time checks on the real clock; never patch
the shared asyncio module or change production timeouts to speed up tests.

Async tests require `@pytest.mark.asyncio`; mock awaitable collaborators with
`AsyncMock`.

### Cockpit

```bash
cd cockpit
npm test
npm run i18n:check
npm run build
npm run test:e2e:canvas:no-build
npm run test:e2e:cloud-review:no-build
npm run test:e2e:legion:no-build
npm run test:e2e:job-result:no-build
npm run test:e2e:live-talk:no-build
```

`npm run demo:job-result` serves the built Cockpit with sample jobs at
`http://127.0.0.1:4176/jobs/review`, without an orchestrator: every state of the
job result page, for design work and recordings.

CI runs unit tests alongside a single production build, then runs the browser
gates concurrently against that build artifact. Every gate must pass before
publication. Browser jobs use the pinned Playwright image with its system
libraries; local browser checks need the matching engines and dependencies.

For user-visible changes, exercise the running Cockpit as well as the unit
test. Angular signal mocks must remain callable and expose `.set()` or
`.update()` when production code uses those methods.

### srw CLI

`cli/` is a Go module of its own; its Go version is the `go` line in
`cli/go.mod`. It imports nothing from the Python tree and talks to the API
over HTTP only.

```bash
cd cli
go build -o /tmp/srw .           # a local binary
go vet ./...
go test -race ./...              # unit tests against scripted HTTP answers

# After changing a command, a flag or a help text
go run ./cmd/gen-docs > ../docs/cli-reference.md
```

`docs/cli-reference.md` is generated and committed; a test fails when it
differs from what the program prints, and when the program reads an
environment variable the page does not list. Every route the client calls is
named in `cli/internal/routes` with the scope it needs, and a test compares
that table with `policy/endpoint_inventory.txt`, so a route that changes on
the server fails here first. `cli/THIRD_PARTY_NOTICES.md` must list every
module of `go.mod` at its exact version; a dependency bump updates both.

Two checks run the built binary:

```bash
# Against the real routers and a disposable PostgreSQL (no cluster); builds srw from cli/
python -m pytest tests/test_srw_cli_wire.py -x -q

# Against the local k3d cluster, as an admin and as an ordinary user.
# Without the two flags it only prints what it would do.
python scripts/k3d-cli-gate.py
python scripts/k3d-cli-gate.py --run --confirm LOCAL-K3D-DISPOSABLE
```

The k3d gate creates its own tokens, an expert, a workspace template, a
project and three small jobs, named after a gate id it prints, and removes
them at the end. It needs an admin, an ordinary user and an enabled cheap
model on the cluster; `--admin`, `--user` and `--model` name them. After an
interrupted run, pass the gate id to clean up:
`--gate-id clig-<id> --sweep --run --confirm LOCAL-K3D-DISPOSABLE`. Run it
after a change to a job, manifest or token route that the client calls: the
API has no typed responses, so only a run against a real installation shows
that the two still fit.

The workspace networks and the workspace start-up check have a gate of the
same kind. It checks admission through the API, runs jobs and sessions on each
network on a cheap model (`--model`), probes from settled workspace pods
against an online control, and tests the start-up check in a scratch
namespace:

```bash
python scripts/k3d-network-tiers-gate.py                                   # prints the plan
python scripts/k3d-network-tiers-gate.py --run --confirm LOCAL-K3D-DISPOSABLE
python scripts/k3d-network-tiers-gate.py --cleanup-only --gate-id ntg-<id> --confirm LOCAL-K3D-DISPOSABLE
```

It needs NetworkPolicy enforced on the k3d node; its preflight checks that.
Public reach is probed by address. When the cluster resolver cannot reach its
upstream, the rows about public names come out inconclusive and say so.

For [MCP tool selection](concepts.md#choosing-mcp-tools), the Cockpit
Playwright tests use a fixture API. They cover the remote and managed forms
in English and German at desktop and phone widths.

```bash
cd cockpit
npm run build
npx playwright test -c e2e/mcp-tools/playwright.config.ts
cd ..
```

Run the managed HTTP and stdio gates **one at a time** on a disposable
local k3d installation. Wait for worker rollouts to finish and leave room
for three service pods. Run each script without arguments to see its plan.

```bash
python scripts/k3d-managed-mcp-gate.py --run --confirm LOCAL-K3D-DISPOSABLE
python scripts/k3d-managed-mcp-stdio-gate.py --run --confirm LOCAL-K3D-DISPOSABLE
```

The gates check draft discovery, changes on active leases, direct calls
and cleanup. For a live browser check, sign in to Cockpit on k3d, save a
subset and reopen it. Clear the selection, confirm zero, then restore All.
Check the definitions in a running session's next model request and the
calls received by the test server after each change. Repeat with a job and
after reconnecting. The [upgrade guide](../helm/README.md#mcp-tool-selection)
covers work that predates the upgrade.

Lookups in a live job (a phone or browser conversation whose job asks an MCP
server) have a gate that also measures how long the person waits. It plays the
caller and the voice itself, without sound, and runs the MCP server on your
machine, so the cluster's pods must reach the address you give it:

```bash
python scripts/k3d-live-mcp-gate.py                              # prints the plan
python scripts/k3d-live-mcp-gate.py --run --confirm LOCAL-K3D-DISPOSABLE \
  --advertise-host 192.168.1.20                                  # an address of this machine
python scripts/k3d-live-mcp-gate.py --compare before.json after.json
```

To compare a change, run it with `--only measure --label before --out
before.json`, again with the change deployed, and then with `--compare`. Keep
`--model`, `--protocol` and `--questions` the same. It needs the phone line
driver and MCP connectors switched on, and prints how to clean up after an
interrupted run.

Talks from a page have a gate too. It plays the page, with sound, and the three
models behind the voice; the sign-in, the voice gateway, the line, the job and
the databases are the ones of the cluster:

```bash
python scripts/k3d-browser-talk-gate.py                          # prints the plan
python scripts/k3d-browser-talk-gate.py --run --confirm LOCAL-K3D-DISPOSABLE \
  --voice gate-models --one-place-voice gate-one-place \
  --models-host 172.18.0.1
python scripts/k3d-browser-talk-gate.py --run --confirm LOCAL-K3D-DISPOSABLE \
  --only phone --advertise-host 192.168.1.20
```

`--help` prints the two profiles the gateway's Helm values must hold; their
address and `--models-host` are the same address of your machine. `--only`
takes phases by name. The page and the models are written in Python with
aiohttp alone, so the project's environment is enough.

`--only real` asks a voice with real models 30 questions and compares the times
with the design's limits. It needs a recording of each question (the plan lists
the file names and what to say) and the name of the hardware. An interrupted
run is cleaned up with `--gate-id btg-… --sweep --run --confirm
LOCAL-K3D-DISPOSABLE`.

The release archives are built by `scripts/release/build_cli.sh VERSION
COMMIT OUT_DIR` (six archives, `checksums.txt` and the installer). The same
sources, version, commit and Go toolchain give the same bytes.

In CI the `test-cli` job checks formatting, runs `go vet` for Linux, Windows
and macOS, the Go tests and `govulncheck`, builds every target and runs the
installer against that build. It runs on every push to `main`, and on
`develop` when `cli/` or a file it depends on changed. The wire test runs
with the Python tests. The k3d gate runs nowhere in CI; run it locally. On
`main`, `build-cli` builds the archives and the `srw-cli` image for the
release.

### Mail connector recovery on local k3d

Use the `k3d-srw` context with a healthy Tilt release in `srw`. Check the
agent image and orchestrator together after a change to mail submission,
delivery records, or retry handling. A job may land on an existing worker
after a successful Helm upgrade. Compare the running job pods with the
image configured for new workers before doing a model rehearsal.

```bash
kubectl --context k3d-srw -n srw exec deploy/srw-orchestrator -c orchestrator -- printenv PERSISTENT_AGENT_IMAGE
kubectl --context k3d-srw -n srw get pods -l srw/purpose=job --field-selector=status.phase=Running -o custom-columns=NAME:.metadata.name,IMAGE:.spec.containers[0].image
```

Drain outdated workers through the normal lifecycle before testing. Wait
for active work to finish. For the interruption test, the first command
prints the plan.

```bash
python scripts/k3d-email-connector-gate.py
python scripts/k3d-email-connector-gate.py --run --confirm LOCAL-K3D-DISPOSABLE
```

The test calls `email_send` in disposable pods running the deployed agent
image. It creates a synthetic user, a leased job and a connector. Mail stays
inside a local TLS SMTP sink and Dovecot. No model or provider account is
needed. The test removes its fixtures on exit.

The sink accepts a message before the test deletes the sending pod. The
replacement repeats the same tool call. Check for one SMTP acceptance and
one submission row in each case.

| What the server filed | Expected result on retry |
|---|---|
| One Sent copy | `sent` |
| No Sent copy | `unknown` |

An unknown result requires a provider check before any manual resend.
The test covers recovery within one run. A different job or changed message
creates a separate submission.

### VM base reuse in CI

On `main` pushes, stage1 reuses the published base only if its recorded build
input hash matches this checkout, its platform/component match, and it is at
most eight days old. Stage2 pulls the verified immutable digest. Missing,
unlabelled, changed or stale bases trigger a full stage1 build. The weekly
refresh still rebuilds it. Provisioning sources, Playwright pin, wrapper and
the workflows that build stage1 participate in its identity; ordinary
application changes can therefore reuse the expensive base.

### Helm

```bash
helm lint helm/ -f helm/ci/test-values.yaml
helm lint helm/ -f helm/ci/customer-external-values.yaml
```

Chart values, templates, and Fleet/deployment overlays are the source of truth;
do not treat a manual cluster patch as the completed fix.

### Docker trial

To reproduce a failed trial check, use a trusted Linux amd64 host with
rootful Docker. Check out the commit tested by Actions and download the
chart from that run's **Artifacts** section. Extract the ZIP and keep the
chart itself as a `.tgz` file.

| Workflow | Chart artifact | Available for |
| --- | --- | --- |
| `develop` | `srw-dev-trial-chart` | 3 days |
| `main` release | `srw-release-chart` | 7 days |

[Build the image](trial.md#build-the-image) from that package. Add
`--preloaded` for the offline variant. Install the
[smoke test dependencies](trial.md#verify-a-local-build), then run the
same check as CI from the repository root. Set `chart` to the downloaded
file and `image` to the local tag you built.

```bash
variant=connected  # or offline
scripts/release/trial.sh test "$variant" "$image" "$chart" "dist/trial-$variant"
```

The check compares the embedded chart with the downloaded package before
starting the browser test. It writes the bundled image inventory to
`dist/trial-$variant/inventory.txt`. See
[trial image publication](versioning.md#trial-image-publication) for the
release checks and distribution settings.

### Cross-component smoke test

For changes crossing orchestrator, agent, and workspace boundaries, repeat the
[local smoke test](local-kubernetes.md#smoke-test): sign in, create a session,
send a message, create a job, and inspect the resulting pod and job states.

## Documentation site

The Markdown under `docs/` is the single source of the public documentation
site. `docs-site/` is an [Astro Starlight](https://starlight.astro.build)
project that loads those files directly; nothing is copied. Build it with
Node.js 22:

```bash
cd docs-site
npm ci
npm run build     # writes dist/, fails on broken links
npm run preview   # serves dist/ on http://localhost:4321
npm run dev       # live preview while editing docs/
```

The build:

- generates the Helm values reference from `helm/values.yaml` and
  `helm/values.schema.json` (`scripts/generate-helm-reference.mjs`, written
  to the gitignored `src/generated/`);
- drops each page's leading `# Title`, because the site renders the
  frontmatter `title`;
- turns links between pages (`models.md#anchor`) into site links and links to
  other repository files (`../helm/README.md`) into GitHub links; and
- fails on a link to a missing page, heading or repository file.

A new page needs frontmatter with `title` and `description`, the same title as
its H1, and an entry in the `sidebar` of `docs-site/astro.config.mjs`. The
`docs` workflow builds the site on pushes to `develop` and `main` that touch
these files, and deploys it to GitHub Pages from `main`.

## Debugging state

The exact storage location depends on the configured backend:

- shared worker checkpoints normally live in PostgreSQL;
- legacy/local SQLite checkpoints use `workspace/checkpoints/` on the agent
  runtime filesystem;
- local runtime logs use `workspace/logs/`;
- phase snapshots use `workspace/phase_snapshots/` when enabled;
- agent-authored inputs, notes, plans, and outputs live in the selected remote
  workspace; and
- persistent conversation records are authoritative in application storage,
  with workspace message artifacts available only in configurations that write
  them.

Use the Cockpit and orchestrator APIs for resume, recovery, freeze approval,
feedback, and cancellation. The orchestrator, not a local file operation, owns
the final lifecycle state.
