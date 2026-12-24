# Cockpit

The Cockpit is SRW's web application, written in Angular. Users chat with
Sessions, run and review Jobs, and manage Projects, Experts, Skills, connectors
and their settings. Admins also manage models, users, grants, usage and
capacity. The **Workbench** (`/workbench`) is a tiling view for inspecting one
job: its audit trail, its conversation, the LLM requests it sent and more.

## Run it

**With the full application.** Follow the
[local Kubernetes guide](../docs/local-kubernetes.md). On the local k3d cluster
the Cockpit is served at <https://localhost>. Tilt syncs `cockpit/src/` into the
running development server, so an edit shows up after the next compile without
an image rebuild. See [Fast inner loop with Tilt](../docs/development.md#fast-inner-loop-with-tilt).

**The development server alone.**

```bash
cd cockpit
npm ci
npm start
```

The server prints its local URL. The Cockpit calls the orchestrator API at
`http://localhost:8085/api` unless `assets/env.js` sets `window.env.apiUrl`
(defaults in `src/app/core/environment.ts`; the Helm chart mounts its own
`env.js`). To run the orchestrator on the host, see
[Run services on the host](../docs/development.md#run-services-on-the-host).
Backend and sign-in behavior still depend on the configured cluster or
host-side orchestrator.

## Architecture

```
Browser ── Cockpit (Angular) ── Orchestrator API (/api)
                                   ├── PostgreSQL: jobs, Sessions, projects, users, settings
                                   ├── Audit PostgreSQL: agent audit, chat history, LLM requests, usage
                                   └── Neo4j (optional): graph changes

MCP clients (Claude Code, …) ── MCP server ── Orchestrator API
```

The Cockpit talks only to the orchestrator API. For calling that API yourself,
see [Automate SRW with the API](../docs/api.md). The wider system is described
in the [architecture overview](../docs/architecture.md).

## Workbench

The Workbench shows one job at a time. The job is part of the URL
(`/workbench?job=<id>`), so a reload or a shared link opens the same job.

- **Top bar:** the job picker, a refresh button and **AUTO**. AUTO is off by
  default. When on, the open panels follow a running job and the job list
  refreshes every 15 seconds. The refresh button brings every open panel up to
  date whatever AUTO says.
- **Tiling layout:** split any panel horizontally or vertically, drag the
  dividers to resize, and switch a panel's component from its header. The
  layout is saved in this browser. The layout picker offers presets (Debug, Job
  Dashboard, Job Management, and plain grids). The default layout is Request
  Viewer, Agent Activity and PostgreSQL Tables side by side.

### Panels for inspecting a job

| Panel | What it shows |
|-------|---------------|
| Agent Activity | The job's audit trail: LLM calls, file, tool and citation calls, memory steps, system rows and errors. Filter by row type; the filters combine, and Errors also lists failed tool calls. Its Oldest/Newest order is shared with Chat History and remembered per job |
| Chat History | The job's conversation, turn by turn. Shares Agent Activity's Oldest/Newest order |
| Request Viewer | One stored LLM request and the model's response. A request reads as the model was sent it, oldest message first, and does not follow the Oldest/Newest order of the other panels; **↓ Response** jumps to the answer. Click a request ID in Agent Activity to open it here |
| Graph Timeline | The job's graph changes over time. Needs Neo4j |
| Todo List | The job's current and archived todos |
| Memory Panel | The job's memories |
| PostgreSQL Tables | Browse the application database's tables |

Most Cockpit pages can be opened as panels too, among them Jobs, New Job, Job
Review, Agents, Experts, Projects, Connectors, Statistics, Workspace Browser,
Action Center and Config Editor.

## Development

```bash
npm test            # unit tests (Vitest)
npm run typecheck   # types, templates included; a plain `tsc --noEmit` checks nothing here
npm run build       # production build
npm run i18n:check  # locale parity and hard-coded strings
```

The [development guide](../docs/development.md#develop-and-verify) lists the browser
(end-to-end) suites and what to run before a change is done.

## Internationalization (i18n)

The Cockpit ships English (`en`) and German (`de-DE`). The user's
`users.settings.language` picks the language at runtime. English is the source
of truth.

**Locale files:** `src/assets/i18n/en.json` and `src/assets/i18n/de-DE.json`. Always edit `en.json` first, then mirror the change in `de-DE.json` — parity is CI-enforced.

**How to reference keys:**

```html
<!-- Templates -->
<h2>{{ 'sessions.title' | transloco }}</h2>
<input [placeholder]="'sessions.create.titlePlaceholder' | transloco" />
```

```ts
// TypeScript
private readonly transloco = inject(TranslocoService);
this.toast.error(this.transloco.translate('errors.unknown'));

// HTTP errors: prefer ErrorMessageService (maps status/code → translated message)
private readonly errors = inject(ErrorMessageService);
this.toast.error(this.errors.translate(err, 'errors.jobs.createFailed'));
```

**Key convention:**

- **Feature-grouped, dot-nested:** `sessions.create.titleLabel`, `jobs.list.empty`, `errors.http.404`. The first segment names the feature/page; deeper segments scope the context.
- **Verb-noun for action labels:** `createSession`, `deleteJob`, `saveChanges` — not `sessionCreate` or `new`.
- **Past-tense for confirmation / toast results:** `toasts.jobs.created`, `toasts.jobs.deleted`. Inline dialogs that ask before the action are present-tense (`sessions.confirmDelete`).
- **Errors:** live under `errors.*` with three sub-namespaces:
  - `errors.code.<code>` — maps structured orchestrator error codes (extension point)
  - `errors.http.<status>` — maps HTTP status families (`401`, `404`, `5xx`, `network`, `timeout`)
  - `errors.<feature>.<action>Failed` — caller-supplied fallbacks
- **Brand names stay untranslated:** `OpenAI`, `Anthropic`, `Groq`, `Keycloak`, etc. — render verbatim in both locales.

**The Workbench's own panels stay in English** (`src/app/workbench/**`): they are
an admin and debugging surface. Panels whose code lives outside that folder, such
as Chat History, Jobs and Statistics, are translated.

**CI checks (`npm run i18n:check`):**

- `i18n:check:parity` — `de-DE.json` must have exactly the same keys as `en.json`.
- `i18n:check:hardcoded` — flags new `toast.*('literal')` / `alert('literal')` / `confirm('literal')` / `prompt('literal')` calls in `src/app`. Add `// i18n-exempt` on the line to silence intentionally. Allowlisted: `src/app/workbench/**`, `*.spec.ts` and `test-setup.ts`.

## Workbench endpoints

The Workbench panels read these orchestrator routes, among others:

- `GET /api/jobs` — the job list
- `GET /api/jobs/{id}/audit` — the audit trail, in pages
- `GET /api/jobs/{id}/audit/timerange` — the first and last audit time
- `GET /api/jobs/{id}/chat` — the conversation, in pages
- `GET /api/requests/{doc_id}` — one stored LLM request and its response
- `GET /api/graph/changes/{id}` — graph changes (Neo4j)
- `GET /api/tables` and `GET /api/tables/{name}` — the database table browser

## MCP server

The MCP (Model Context Protocol) server in `src/mcp_server/` lets MCP clients
such as Claude Code inspect and operate SRW. It checks the caller's token and
calls the orchestrator API on the caller's behalf. Its tools cover jobs and their run records, sources and
citations, Sessions, projects and their members and officers, Experts, Skills,
models, connectors, knowledge notes, manifests, sudo requests and the
database tables.

### Run it

**On the local k3d cluster** it runs as its own Deployment, served at
<https://mcp.localhost/mcp>.

**On the host:**

```bash
# From the repository root
pip install -r src/mcp_server/requirements.txt
pip install --no-deps -e .
python -m mcp_server
```

It listens on HTTP port 8055 by default (`MCP_PORT`; `MCP_TRANSPORT=stdio` for
stdio).

### Connect Claude Code

Create a token in the Cockpit under **Settings → MCP tokens**, then add the
server to `.mcp.json` in the repository root. The file is gitignored, so the
token stays out of Git:

```json
{
  "mcpServers": {
    "orchestrator": {
      "type": "http",
      "url": "https://mcp.localhost/mcp",
      "headers": { "Authorization": "Bearer srw_..." }
    }
  }
}
```
