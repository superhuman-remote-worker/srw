/**
 * Disposable fixture backend for the legion browser gate.
 *
 * Serves the real production build from `dist/cockpit/browser` (override with
 * LEGION_E2E_DIST) and mocks every call the New chat screen, the full view
 * `/legion` and the pages a legion dot opens make on load, among them one live
 * session ("Plan the week", stateless, connected through its event stream
 * alone) for the header's check, with the settings pane its chips open.
 * Nothing here can reach a real orchestrator.
 *
 * The legion read (`GET /api/me/legion`) answers from the committed wire
 * fixture `src/app/core/models/fixtures/legion.json` (the contract the
 * orchestrator's wire test pins), or from a variant built from it: empty,
 * 1,000 queued jobs in one project, 12 projects, a 500, an HTML page, a 404.
 *
 * Any `/api` path this file does not answer is a 500 with a console line,
 * and is recorded: the specs assert that list is empty after each test, so
 * the lane cannot pass on a missing mock.
 *
 * Modelled on e2e/cloud-review/fixture-server.mjs.
 */
import {createReadStream, existsSync, readFileSync, statSync} from 'node:fs';
import {createServer} from 'node:http';
import {extname, resolve} from 'node:path';
import {fileURLToPath} from 'node:url';

const COCKPIT_ROOT = fileURLToPath(new URL('../..', import.meta.url));
const DIST_ROOT = process.env['LEGION_E2E_DIST']
  ? resolve(process.env['LEGION_E2E_DIST'])
  : resolve(COCKPIT_ROOT, 'dist/cockpit/browser');
const HOST = process.env['LEGION_E2E_HOST'] || '127.0.0.1';
const PORT = Number.parseInt(process.env['LEGION_E2E_PORT'] || '4175', 10);
const LOG = !!process.env['LEGION_E2E_LOG'];

const FIXTURES = resolve(COCKPIT_ROOT, 'src/app/core/models/fixtures');
const FIXTURE = JSON.parse(readFileSync(resolve(FIXTURES, 'legion.json'), 'utf8'));
/** A Jobs-list row in the shape the job-list wire test pins; a job dot's row is built on it. */
const JOB_TEMPLATE = JSON.parse(readFileSync(resolve(FIXTURES, 'job-list-page.json'), 'utf8')).jobs[0];
const DRIVERS = JSON.parse(readFileSync(resolve(FIXTURES, 'connector-drivers.json'), 'utf8'));

// Mirrored in harness.ts (Playwright loads specs as CJS and cannot import this ESM module).
const USER_ID = '55555555-5555-4555-8555-555555555555';
const OTHER_USER_ID = '66666666-6666-4666-8666-666666666666';
const DEFAULT_PROJECT_ID = '22222222-2222-4222-8222-000000000005'; // "Ada's Project" in the fixture
const VIEWER_PROJECT_ID = '22222222-2222-4222-8222-000000000002'; // "Research": the caller only views it
const LONG_NAME_PROJECT_ID = '22222222-2222-4222-8222-000000000001'; // "Platform"
const NEW_THREAD_ID = '77777777-7777-4777-8777-777777777777';

const MIME_TYPES = new Map([
  ['.css', 'text/css; charset=utf-8'],
  ['.html', 'text/html; charset=utf-8'],
  ['.ico', 'image/x-icon'],
  ['.js', 'text/javascript; charset=utf-8'],
  ['.json', 'application/json; charset=utf-8'],
  ['.map', 'application/json; charset=utf-8'],
  ['.png', 'image/png'],
  ['.svg', 'image/svg+xml'],
  ['.webmanifest', 'application/manifest+json'],
  ['.woff', 'font/woff'],
  ['.woff2', 'font/woff2'],
]);

if (!existsSync(resolve(DIST_ROOT, 'index.html'))) {
  throw new Error(`Cockpit build missing at ${DIST_ROOT}. Run \`npm run build\` first.`);
}

// ---------------------------------------------------------------------------
// Scenario state, reset by every test through POST /__e2e/reset.
// ---------------------------------------------------------------------------

/**
 * @typedef {object} Scenario
 * @property {string} [turnStartedAt]  ISO time of the running third turn, omitted when idle
 * @property {object[]} [messages]     the live session's stored rows, instead of its two turns
 * @property {number} [messagesDelayMs]  how long the history read takes
 * @property {boolean} [messagesFail]  the history read is a 503
 * @property {boolean} [officer]       the live session is an officer's
 * @property {number} [threadDelayMs]  how long the read of the live session itself takes
 * @property {number} [pictureDelayMs] how long a file of the live session takes
 * @property {'fixture'|'empty'|'queued1000'|'projects12'|'failing'|'html'|'missing'} legion
 * @property {Record<string, unknown>} preferences  the body of GET /api/settings/preferences
 * @property {'ok'|'refuse'} create                  POST /api/persistent/threads
 * @property {'ok'|'refuse'} defaults                POST /api/persistent/threads/preview
 * @property {object[]} threads                      GET /api/persistent/threads
 * @property {string} cloud                          the state of GET /api/me/cloud-root
 * @property {string} [projectName]                  "Platform"'s name, for a long one
 */
// The line above the input at its fullest: a Container because of the Expert's
// shell, and the offer to connect a cloud nobody connected yet.
const DEFAULT_SCENARIO = {
  legion: 'fixture', preferences: {}, create: 'ok', defaults: 'ok', threads: [], cloud: 'not_connected',
};

let state = freshState();

function freshState(scenario = {}) {
  return {
    scenario: {...DEFAULT_SCENARIO, ...scenario},
    /** Every /api call in the order it arrived: `METHOD /path`. */
    calls: [],
    /** Every legion read, as its query string. */
    legionReads: [],
    /** Every /api request this file had no answer for: `METHOD /path`. */
    unmatched: [],
    /** Bodies of POST /api/persistent/threads (the create). */
    creates: [],
  };
}

/** Open event streams of the live session, for POST /__e2e/frames. Not in
 *  `state`, which the specs read as JSON. */
const liveStreams = new Set();
let liveSeq = 0;
function sendFrame(res, frame) {
  res.write(`id: 0:${++liveSeq}\ndata: ${JSON.stringify(frame)}\n\n`);
}
const pause = (ms) => new Promise((done) => setTimeout(done, ms));
/** Any picture: its arrival makes the message above it higher. */
const PICTURE = readFileSync(resolve(COCKPIT_ROOT, 'public/favicon-48.png'));

function json(res, status, body, headers = {}) {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    'Cache-Control': 'private, no-store',
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(payload),
    ...headers,
  });
  res.end(payload);
}

async function readJson(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  if (!chunks.length) return null;
  try {
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    return null;
  }
}

const server = createServer(async (req, res) => {
  try {
    const url = new URL(req.url ?? '/', `http://${HOST}:${PORT}`);
    const pathname = url.pathname;
    const method = req.method ?? 'GET';
    if (LOG && pathname.startsWith('/api/')) process.stdout.write(`${method} ${pathname}${url.search}\n`);

    // ---- fixture control ----
    if (pathname === '/__e2e/health') return json(res, 200, {ok: true});
    if (pathname === '/__e2e/reset' && method === 'POST') {
      const body = await readJson(req);
      state = freshState(body ?? {});
      return json(res, 200, {ok: true});
    }
    if (pathname === '/__e2e/state') return json(res, 200, state);
    if (pathname === '/__e2e/frames' && method === 'POST') {
      const frames = (await readJson(req)) ?? [];
      for (const stream of liveStreams) for (const frame of frames) sendFrame(stream, frame);
      return json(res, 200, {streams: liveStreams.size});
    }

    // Runtime config: the built app defaults apiUrl to localhost:8085, so
    // without this every call leaves the fixture.
    if (pathname === '/assets/env.js' && method === 'GET') {
      const body =
        `(function(window){window.env=window.env||{};` +
        `window.env.apiUrl='/api';` +
        `window.env.cloudUrl=${JSON.stringify('https://cloud.example.invalid')};` +
        `window.env.models=[];window.env.modelPresets=[];window.env.builderModels=[];` +
        `})(window);`;
      res.writeHead(200, {
        'Cache-Control': 'private, no-store',
        'Content-Type': 'text/javascript; charset=utf-8',
        'Content-Length': Buffer.byteLength(body),
      });
      return res.end(body);
    }

    if (pathname.startsWith('/api/')) {
      state.calls.push(`${method} ${pathname}`);
      const answered = await answerApi(req, res, method, pathname, url.searchParams);
      if (answered !== false) return;
      state.unmatched.push(`${method} ${pathname}`);
      process.stdout.write(`[legion fixture] UNMATCHED ${method} ${pathname}${url.search}\n`);
      return json(res, 500, {detail: `legion fixture: no mock for ${method} ${pathname}`});
    }

    return serveStatic(req, res, pathname);
  } catch (error) {
    process.stdout.write(`[legion fixture] ERROR ${error instanceof Error ? error.stack : error}\n`);
    json(res, 500, {detail: error instanceof Error ? error.message : 'fixture failure'});
  }
});

/** Answer one /api call; false when this fixture has no mock for it. */
async function answerApi(req, res, method, pathname, query) {
  // ---- the legion read ----
  if (pathname === '/api/me/legion' && method === 'GET') {
    state.legionReads.push(query.toString());
    return answerLegion(res, query);
  }

  // ---- the app shell ----
  if (pathname === '/api/auth/me' && method === 'GET') {
    return json(res, 200, {
      user: {
        id: USER_ID,
        display_name: 'Ada Fixture',
        avatar_color: '#9c2832',
        email: 'ada-fixture@example.invalid',
        is_admin: false,
        is_approved: true,
        can_use_vm: false,
        created_at: '2026-01-01T00:00:00Z',
        default_project_id: DEFAULT_PROJECT_ID,
      },
    });
  }
  if (pathname === '/api/settings/preferences' && method === 'GET') {
    return json(res, 200, {timezone: 'Europe/Berlin', ...state.scenario.preferences});
  }
  if (pathname === '/api/users' && method === 'GET') {
    return json(res, 200, [
      {id: USER_ID, display_name: 'Ada Fixture', avatar_color: '#9c2832'},
      {id: OTHER_USER_ID, display_name: 'Bob', avatar_color: '#2f6f8f'},
    ]);
  }
  // Shapes matter: a bare {} makes shell computeds read `.length` off
  // undefined and abort the change-detection pass (see e2e/cloud-review).
  if (pathname === '/api/users/me/capabilities' && method === 'GET') {
    return json(res, 200, {
      is_admin: false,
      grants: null,
      catalog: {actions: [], config: [], groups: []},
      features: {},
    });
  }
  if (pathname === '/api/ssh/host-keys' && method === 'GET') {
    return json(res, 200, {host_keys: [], hostname: 'fixture.invalid'});
  }
  if (pathname === '/api/system/readiness' && method === 'GET') {
    return json(res, 200, {
      ready: true,
      missing_providers: [],
      missing_capabilities: [],
      missing_defaults: [],
      missing_expert_defaults: [],
      optional_capability_fallbacks: {},
    });
  }
  if (pathname === '/api/models' && method === 'GET') {
    return json(res, 200, {
      groups: [{provider: 'fixture', models: Object.keys(FIXTURE.models)}],
      auxiliary_models: [],
      vision_models: [],
      whisper_models: [],
      tts_models: [],
      embedding_models: [],
    });
  }
  if (pathname === '/api/voice/capabilities' && method === 'GET') {
    return json(res, 200, {tts: false, stt: false});
  }
  if (pathname === '/api/notifications' && method === 'GET') {
    return json(res, 200, {
      items: [],
      next_before: null,
      counts: {unseen: 0, unread: 0, pending: 0, by_category: {}},
    });
  }
  // Server-sent-event streams the shell opens on load: a real event-stream
  // that stays open, or the browser aborts and retries them noisily.
  if (pathname.endsWith('/events') && method === 'GET') {
    res.writeHead(200, {
      'Cache-Control': 'no-cache, no-transform',
      'Content-Type': 'text/event-stream',
      Connection: 'keep-alive',
    });
    res.write(': fixture\n\n');
    return true;
  }
  if (pathname === '/api/persistent/threads' && method === 'GET') {
    return json(res, 200, {threads: state.scenario.threads});
  }
  if (pathname === '/api/me/cloud-root' && method === 'GET') {
    return json(res, 200, {
      supported: true, reason: null, state: state.scenario.cloud, connector_id: null, name: 'My cloud',
      account_id: null, granted_at: null, client_name: null, revoked_at: null, revoked_reason: null,
      failure: null, connecting: null,
    });
  }
  if (pathname === '/api/projects' && method === 'GET') {
    return json(res, 200, projects());
  }

  // ---- the draft's defaults and its create ----
  if (pathname === '/api/persistent/threads/preview' && method === 'POST') {
    const body = (await readJson(req)) ?? {};
    if (state.scenario.defaults === 'refuse') {
      return json(res, 403, {detail: 'Project access changed'});
    }
    return json(res, 200, {
      project_ids: body.project_ids ?? [],
      workspace_backend: 'sandbox',
      workspace_sources: {tier: 'expert_shell', template: 'builtin'},
      workspace_template_name: 'container-full',
      datasource_ids: [],
    });
  }
  if (pathname === '/api/persistent/threads' && method === 'POST') {
    state.creates.push((await readJson(req)) ?? {});
    if (state.scenario.create === 'refuse') {
      return json(res, 503, {detail: 'No session capacity right now'});
    }
    return json(res, 201, {thread_id: NEW_THREAD_ID});
  }

  // ---- an automation dot: /automations?automation=<id> ----
  if (pathname.startsWith('/api/automations/') && method === 'GET') {
    const automation = automationRow(pathname.slice('/api/automations/'.length));
    return automation ? json(res, 200, automation) : json(res, 404, {detail: 'Automation not found'});
  }
  if (pathname === '/api/automations' && method === 'GET') {
    const project = query.get('project_id');
    const rows = FIXTURE.centuries
      .filter((c) => (project ? c.project_id === project : true))
      .flatMap((c) => c.units.filter((u) => u.kind === 'automation').map((u) => automationRow(u.id)))
      .filter((row) => row && (project ? true : row.owner_id === USER_ID));
    return json(res, 200, rows);
  }
  if (pathname === '/api/experts' && method === 'GET') {
    return json(res, 200, [EXPERT]);
  }
  if (pathname === '/api/datasources/eligible' && method === 'GET') return json(res, 200, []);
  // The committed driver matrix (its own wire test pins it); the live
  // session's settings pane reads it.
  if (pathname === '/api/datasources/drivers' && method === 'GET') return json(res, 200, DRIVERS);
  if (pathname === '/api/datasources' && method === 'GET') return json(res, 200, []);

  // ---- a job dot: /jobs?job=<id> ----
  if (pathname === '/api/scheduled-jobs' && method === 'GET') {
    return json(res, 200, {scheduled_jobs: [], has_more: false});
  }
  if (pathname === '/api/jobs' && method === 'GET') {
    const search = query.get('search');
    const rows = search ? [jobRow(search)].filter(Boolean) : [];
    return json(res, 200, {jobs: rows, total: rows.length, counts: {}});
  }
  // The jobs group of the search dialog. No test of this server looks for a job.
  if (pathname === '/api/jobs/search' && method === 'POST') {
    return json(res, 200, {jobs: [], total: null, total_is_capped: false, has_more: false, limit: 5, offset: 0});
  }
  if (pathname === '/api/stats/jobs' && method === 'GET') {
    return json(res, 200, {
      total_jobs: 1,
      created: 0,
      pending: 0,
      processing: 0,
      completed: 0,
      failed: 0,
      cancelled: 0,
    });
  }
  const jobPath = /^\/api\/jobs\/([0-9a-f-]{36})(?:\/(usage|progress|subjobs|subagents|live-sessions))?$/.exec(
    pathname,
  );
  if (jobPath && method === 'GET') {
    const [, id, part] = jobPath;
    const job = jobRow(id);
    if (!job) return json(res, 404, {detail: 'Job not found'});
    if (!part) return json(res, 200, job);
    if (part === 'subjobs') return json(res, 200, {job_id: id, count: 0, subjobs: []});
    if (part === 'subagents') return json(res, 200, {job_id: id, count: 0, subagents: []});
    if (part === 'live-sessions') return json(res, 200, {sessions: []});
    if (part === 'progress') {
      return json(res, 200, {
        job_id: id,
        status: job.status,
        state: 'active',
        reasons: [],
        last_activity_at: null,
        observed_at: '2026-12-03T08:00:00Z',
      });
    }
    // usage: the ledger has nothing yet (the panel shows no figure).
    return json(res, 404, {detail: 'No usage recorded'});
  }
  if (pathname === '/api/snapshots/stats' && method === 'GET') {
    return json(res, 404, {detail: 'Snapshot storage not configured'});
  }

  // ---- a project, by id (the Automations page's scope chip) ----
  const projectPath = /^\/api\/projects\/([0-9a-f-]{36})$/.exec(pathname);
  if (projectPath && method === 'GET') {
    const project = projects().find((p) => p.id === projectPath[1]);
    return project ? json(res, 200, project) : json(res, 404, {detail: 'Project not found'});
  }

  // ---- the header's Settings on a new chat: /sessions/new ----
  // The lane only goes there and back (the typed text must survive), so
  // the create form's own reads answer "nothing configured", which its
  // services fold into empty pickers, as on a fresh installation.
  if (pathname === '/api/resources' && method === 'GET') return json(res, 200, {resources: []});
  if (pathname === '/api/expert-defaults' && method === 'GET') {
    return json(res, 404, {detail: 'No expert defaults'});
  }
  if (pathname.startsWith('/api/experts/') && method === 'GET') {
    return json(res, 404, {detail: 'Expert not found'});
  }
  if (pathname === '/api/persistent/tool-groups/preview' && method === 'POST') {
    return json(res, 404, {detail: 'No tool-group preview'});
  }
  if (/^\/api\/projects\/[0-9a-f-]{36}\/workspace-defaults$/.test(pathname) && method === 'GET') {
    return json(res, 404, {detail: 'No workspace defaults'});
  }

  // ---- the usage ledger: one session's cost (`ref_id`) and /settings/usage ----
  if (pathname === '/api/usage' && method === 'GET') {
    const one = query.has('ref_id');
    const rows = USAGE_ROWS.map(({priced_events, ...row}) => (one ? {...row, priced_events} : row));
    const total = rows.reduce((sum, row) => sum + row.cost_usd, 0);
    return json(res, 200, {
      by_category: rows,
      total_cost_usd: total,
      cache_hit_ratio: 0.91,
      cloud_estimates: [],
      available: true,
      ...(one ? {cost: {usd: total, complete: false, priced_events: 84, events: 98}} : {}),
    });
  }
  if (pathname === '/api/usage/breakdown' && method === 'GET') {
    return json(res, 200, {available: true, group_by: query.get('group_by'), rows: usageRowsBy(query.get('group_by'))});
  }
  if (pathname === '/api/usage/timeseries' && method === 'GET') {
    const days = Array.from({length: 14}, (_, i) => `2026-12-${String(i + 1).padStart(2, '0')}`);
    return json(res, 200, {
      available: true, group_by: query.get('group_by'), days,
      series: usageRowsBy(query.get('group_by')).map((row, s) => ({
        key: row.key, label: row.label, events: row.events,
        points: days.map((day, i) => ({day, tokens: 40_000 * ((i + s) % 5), cost_usd: row.cost_usd / 14, events: 3})),
      })),
    });
  }

  // ---- a live session: /sessions/<LIVE_THREAD_ID> ----
  const livePath = /^\/api\/(persistent\/threads|sessions)\/([0-9a-f-]{36})(\/.*)?$/.exec(pathname);
  if (livePath && livePath[2] === LIVE_THREAD_ID) {
    return answerLiveSession(req, res, method, livePath[1], livePath[3] ?? '', query);
  }
  return false;
}

// ---------------------------------------------------------------------------
// The header and composer use the fixture's "Plan the week" session on
// the stateless lane. The chat attaches through its own event stream.
// ---------------------------------------------------------------------------

const usageRow = (category, unit, quantity, cost_usd, events, priced_events) =>
  ({category, unit, quantity, cost_usd, events, priced_events});
const USAGE_ROWS = [
  usageRow('compute', 'gib-hour', 14.25, 0, 7, 0),
  usageRow('compute', 'vcpu-hour', 7.12, 0, 7, 0),
  usageRow('llm', 'cached-prompt-token', 1_936_000, 0.097, 28, 28),
  usageRow('llm', 'completion-token', 18_400, 0.037, 28, 28),
  usageRow('llm', 'prompt-token', 193_400, 0.967, 28, 28),
];
/** The longest names on record, and one model without a price. */
function usageRowsBy(dim) {
  const units = {
    'prompt-token': {quantity: 193_400, cost_usd: 0, events: 28},
    'cached-prompt-token': {quantity: 1_936_000, cost_usd: 0, events: 28},
    'completion-token': {quantity: 18_400, cost_usd: 0, events: 28},
  };
  const names = dim === 'model'
    ? ['muse-spark-1.3-contributor', 'openrouter/deepseek/deepseek-v4.1-flash-20261104:free']
    : ['Research and Development Platform, Northern Region (2026/2027)', "Ada Fixture's Project"];
  return names.map((label, i) => ({key: `${dim}-${i}`, label, events: 84, cost_usd: i ? 0 : 1.101, units}));
}

const LIVE_THREAD_ID = '00000005-0000-4000-8000-000000000008';
const LIVE_ACTIVATION = '77777777-1111-4000-8000-000000000003';
const LIVE_MODEL = 'claude-opus-5-5';
const LIVE_RUNTIME_GENERATION = '99999999-9999-4999-8999-999999999999';
/** Two finished turns, so the session shows a conversation, not the landing. */
const LIVE_MESSAGES = [
  ['human', 'Plan my week: three deep-work blocks and the two reviews.', 1, '07:31'],
  ['ai', 'Here is a plan: deep work Monday, Wednesday and Friday mornings; reviews Tuesday and Thursday at 14:00.', 1, '07:32'],
  ['human', 'Move Thursday’s review to Friday afternoon.', 2, '07:58'],
  ['ai', 'Done: the second review is now Friday at 15:00, after the deep-work block.', 2, '07:59'],
].map(([role, content, turn, time], i) => ({
  id: `88888888-0000-4000-8000-00000000000${i + 1}`,
  role,
  content,
  tool_calls: null,
  turn_number: turn,
  created_at: `2026-12-03T${time}:00Z`,
}));

async function answerLiveSession(req, res, method, base, rest, query) {
  if (base === 'sessions' && rest === '/connection' && method === 'GET') {
    return json(res, 200, {
      state: 'ready',
      control_socket: 'none',
      ws_url: null,
      token: null,
      expires_at: null,
      pinned_runtime_generation_contract: 1,
      session_runtime_generation: LIVE_RUNTIME_GENERATION,
      controls: {
        'config.update': 'rest',
        'workspace.undo': 'rest',
        'mode.set': 'rest',
        'narration.set': 'rest',
      },
    });
  }
  if (base !== 'persistent/threads') return false;
  const started = state.scenario.turnStartedAt;
  if (rest === '' && method === 'GET') {
    if (state.scenario.threadDelayMs) await pause(state.scenario.threadDelayMs);
    return json(res, 200, {
      id: LIVE_THREAD_ID,
      thread_id: LIVE_THREAD_ID,
      title: 'Plan the week',
      status: 'active',
      execution_lane: 'stateless',
      user_id: USER_ID,
      project_id: DEFAULT_PROJECT_ID,
      project_ids: [DEFAULT_PROJECT_ID],
      total_turns: 2,
      config_name: 'session_base',
      session_runtime_generation: LIVE_RUNTIME_GENERATION,
      metadata: {
        config_override: {llm: {model: LIVE_MODEL}, ...(state.scenario.officer ? {officer: {enabled: true}} : {})},
      },
      created_at: '2026-12-03T07:30:00Z',
      last_activity: '2026-12-03T07:59:00Z',
    });
  }
  if (rest === '/state' && method === 'GET') {
    return json(res, 200, {
      thread_id: LIVE_THREAD_ID,
      permission_mode: 'read_only',
      narration_mode: 'auto',
      turn_count: started ? 3 : 2,
      turn_in_flight: !!started,
      turn_started_at: started ?? null,
      server_time: new Date().toISOString(),
      message_count: LIVE_MESSAGES.length,
      model: LIVE_MODEL,
      temperature: null,
      running_tool: null,
      pending_permissions: [],
      event_cursor: {epoch: 0, seq: started ? 1 : 0},
      replay_cursor: {epoch: 0, seq: 0},
      snapshot_source: 'durable_journal',
    });
  }
  if (rest === '/submissions' && method === 'GET') {
    return json(res, 200, {
      cursor: 0,
      reset: true,
      conversation_revision: 0,
      queue_enabled: true,
      steer_enabled: true,
      can_queue: !!started,
      can_steer: !!started,
      activation_id: started ? LIVE_ACTIVATION : null,
      turn_id: started ? 3 : null,
      items: [],
    });
  }
  if (rest === '/messages' && method === 'GET') {
    const {messages, messagesDelayMs, messagesFail} = state.scenario;
    if (messagesDelayMs) await pause(messagesDelayMs);
    if (messagesFail) return json(res, 503, {detail: 'No database'});
    // The fence makes the page keep the rows for its next visit.
    if (messages) {
      return json(res, 200, {messages, total: messages.length, events_epoch: 0, conversation_revision: 0});
    }
    return json(res, 200, {messages: LIVE_MESSAGES, total: LIVE_MESSAGES.length, citations: []});
  }
  if (rest.startsWith('/files/') && method === 'GET') {
    if (state.scenario.pictureDelayMs) await pause(state.scenario.pictureDelayMs);
    res.writeHead(200, {'Cache-Control': 'private, no-store', 'Content-Type': 'image/png'});
    return res.end(PICTURE);
  }
  if (rest === '/citations' && method === 'GET') return json(res, 200, {citations: []});
  // A virtual workspace: no IDE to offer.
  if (rest === '/ide' && method === 'GET') return json(res, 200, {status: 'unavailable'});
  // The settings pane a chip opens: the frozen config names the model; the
  // resolved toolset is not known (an older orchestrator's 404), so the pane
  // shows its static list.
  if (rest === '/resolved-config' && method === 'GET') {
    return json(res, 200, {config: {agent: {llm: {model: LIVE_MODEL}}}});
  }
  if (rest === '/tool-groups' && method === 'GET') {
    return json(res, 404, {detail: 'No resolved toolset'});
  }
  // No canvas yet (204, as the canvas lane's "not opened").
  if (rest === '/canvases/main' && method === 'GET') {
    res.writeHead(204, {'Cache-Control': 'private, no-store'});
    return res.end();
  }
  // The shared browser on: the chat page then projects its browser and
  // Canvas toggles into the header, the crowd the Settings button joins.
  if (rest === '/browser/capability' && method === 'GET') {
    return json(res, 200, {
      feature_enabled: true,
      can_open_browser: true,
      workspace_ready: true,
      reason: null,
    });
  }
  // Replay the opening covered by the snapshot on each fresh connection.
  if (rest === '/stream' && method === 'GET') {
    res.writeHead(200, {
      'Cache-Control': 'no-cache, no-transform',
      'Content-Type': 'text/event-stream',
      Connection: 'keep-alive',
    });
    res.write(': fixture\n\n');
    if (started) {
      const params = {
        turn_id: 3, activation_id: LIVE_ACTIVATION,
        started_at: started, server_time: new Date().toISOString(),
      };
      res.write(`id: 0:1\ndata: ${JSON.stringify({method: 'turn.started', params})}\n\n`);
    }
    liveSeq = started ? 1 : 0;
    liveStreams.add(res);
    res.on('close', () => liveStreams.delete(res));
    return true;
  }
  return false;
}

const EXPERT = {
  id: 'worker',
  name: 'worker',
  display_name: 'Worker',
  description: 'The fixture worker',
  icon: 'smart_toy',
  color: '#4b6bfb',
  tags: ['worker'],
  source: 'bundled',
  storage_kind: 'bundled',
  expert_type: 'worker',
};

/** An automation of the read as `GET /api/automations/<id>` answers it: Ada
 * owns the project-less ones, Bob every other (Ada only views Research). */
function automationRow(id) {
  for (const century of FIXTURE.centuries) {
    const unit = century.units.find((u) => u.kind === 'automation' && u.id === id);
    if (!unit) continue;
    const live = unit.detail === 'listening' || unit.detail === 'event';
    return {
      id,
      owner_id: century.project_id === null ? USER_ID : OTHER_USER_ID,
      project_id: century.project_id,
      name: unit.title,
      description: null,
      trigger_type: live ? 'live' : 'cron',
      trigger_connector_id: null,
      job_shape: null,
      cron_expr: live ? null : '0 6 * * 1',
      timezone: 'UTC',
      catchup_window_seconds: 3600,
      event_filter: null,
      enabled: unit.detail !== 'off',
      expert: 'worker',
      expert_id: null,
      prompt: `Fixture prompt for ${unit.title}`,
      config_override: {},
      autonomy: 'full',
      priority: 5,
      max_chain_depth: 3,
      max_fires_per_day: 24,
      fires_today_count: 0,
      fires_today_date: null,
      next_run_at: unit.next_run_at ?? null,
      last_scheduled_at: null,
      last_dispatched_at: null,
      last_fired_at: null,
      last_job_id: unit.job_id ?? null,
      last_status: unit.last_status ?? null,
      run_count: 0,
      created_at: '2026-11-01T00:00:00Z',
      updated_at: '2026-11-01T00:00:00Z',
    };
  }
  return null;
}

const JOB_STATUS = {
  waiting_for_reply: 'waiting_for_reply',
  pending_review: 'pending_review',
  processing: 'processing',
  reviewing: 'reviewing',
  waiting_subjob: 'waiting',
  queued: 'created',
  held: 'paused',
  archived: 'paused',
  sudo: 'paused',
  system_pause: 'paused',
  workspace_held: 'processing',
};

/** A job of the read as the Jobs list and `GET /api/jobs/<id>` answer it. */
function jobRow(id) {
  for (const century of FIXTURE.centuries) {
    const unit = century.units.find((u) => u.kind === 'job' && u.id === id);
    if (!unit) continue;
    return {
      ...JOB_TEMPLATE,
      id,
      description: unit.title,
      title: unit.title,
      status: JOB_STATUS[unit.detail] ?? 'processing',
      origin: 'user',
      user_id: USER_ID,
      project_id: century.project_id,
      project_name: century.project_name,
      display_root_id: id,
      subjob_count: 0,
      created_at: unit.since ?? '2026-12-03T07:00:00Z',
    };
  }
  return null;
}

/** The caller's active projects: owner of their own, viewer of Research, editor of the rest. */
function projects() {
  const now = '2026-12-01T00:00:00Z';
  return FIXTURE.centuries
    .filter((c) => c.project_id !== null)
    .map((c) => ({
      id: c.project_id,
      name: c.project_id === LONG_NAME_PROJECT_ID && state.scenario.projectName ? state.scenario.projectName : c.project_name,
      status: 'active',
      is_default: c.project_id === DEFAULT_PROJECT_ID,
      created_at: now,
      updated_at: now,
      user_role:
        c.project_id === DEFAULT_PROJECT_ID ? 'owner' : c.project_id === VIEWER_PROJECT_ID ? 'viewer' : 'editor',
    }));
}

// ---------------------------------------------------------------------------
// The legion read and its variants.
// ---------------------------------------------------------------------------

function answerLegion(res, query) {
  switch (state.scenario.legion) {
    case 'failing':
      return json(res, 500, {detail: 'Internal Server Error'});
    case 'html': {
      // A proxy's or an SPA fallback's page where JSON was expected.
      const body = '<!doctype html><html><body><h1>502 Bad Gateway</h1></body></html>';
      res.writeHead(200, {'Content-Type': 'text/html; charset=utf-8', 'Content-Length': Buffer.byteLength(body)});
      return res.end(body);
    }
    case 'missing':
      return json(res, 404, {detail: 'Not Found'});
    default:
      return json(res, 200, legionRead(state.scenario.legion, query));
  }
}

function legionRead(variant, query) {
  const dots = clampInt(query.get('dots'), 1, 200, 13);
  const frames = query.has('frames') ? clampInt(query.get('frames'), 1, 1000, 1000) : null;
  const project = query.get('project');
  let centuries;
  if (variant === 'empty') centuries = [];
  else if (variant === 'queued1000') centuries = queuedCenturies(dots);
  else if (variant === 'projects12') centuries = manyProjectCenturies(dots);
  // The committed fixture is the server's answer to the landing's
  // `frames=9&dots=9`; it is served as it is for any `dots`.
  else centuries = structuredClone(FIXTURE.centuries);
  const all = centuries;
  if (project !== null) {
    centuries = all.filter((c) => (project === 'none' ? c.project_id === null : c.project_id === project));
  } else if (frames !== null && all.length > frames) {
    centuries = all.slice(0, frames - 1);
  }
  const totals = {units: 0, officers: 0, working: 0, waiting: 0, standing_by: 0, paused: 0};
  for (const c of all) {
    if (c.officer) totals.officers += 1;
    for (const u of c.units) {
      totals.units += 1;
      totals[u.state] += 1;
    }
    totals.units += c.more.count;
    for (const [s, n] of Object.entries(c.more.by_state)) totals[s] += n;
  }
  return {
    generated_at: new Date().toISOString().replace(/\.\d+Z$/, 'Z'),
    view: variant === 'fixture' ? FIXTURE.view : 'mine',
    totals: variant === 'fixture' ? FIXTURE.totals : totals,
    projects_total: all.length,
    models: FIXTURE.models,
    centuries,
  };
}

function clampInt(raw, min, max, fallback) {
  const n = Number.parseInt(raw ?? '', 10);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}

function uuid(prefix, n) {
  return `${prefix}-0000-4000-8000-${String(n).padStart(12, '0')}`;
}

/** One project with 1,000 queued jobs: the read draws `dots` and counts the rest. */
function queuedCenturies(dots) {
  const units = [];
  for (let i = 0; i < 1000; i += 1) {
    units.push({
      kind: 'job',
      id: uuid('44444444', i),
      title: `Queued ${i + 1}`,
      state: 'standing_by',
      detail: 'queued',
      model: 'deepseek-v4.1-flash',
      since: '2026-12-03T07:00:00Z',
      workspace: null,
    });
  }
  const drawn = units.slice(0, dots);
  const hidden = units.length - drawn.length;
  return [
    {
      project_id: '22222222-2222-4222-8222-000000000001',
      project_name: 'Platform',
      owner_name: null,
      officer: null,
      units: drawn,
      more: {count: hidden, by_state: hidden > 0 ? {standing_by: hidden} : {}},
    },
  ];
}

/** Twelve projects, each with a few units: the landing draws eight and the ninth place. */
function manyProjectCenturies(dots) {
  const models = Object.keys(FIXTURE.models);
  const centuries = [];
  for (let p = 0; p < 12; p += 1) {
    const units = [];
    const count = 3 + (p % 5) * 3; // 3..15 units
    for (let i = 0; i < count; i += 1) {
      const ringed = i < 2;
      units.push({
        kind: 'job',
        id: uuid(`5555${String(p).padStart(4, '0')}`, i),
        title: `Project ${p + 1} job ${i + 1}`,
        state: ringed ? (i === 0 ? 'waiting' : 'working') : 'standing_by',
        detail: ringed ? (i === 0 ? 'pending_review' : 'processing') : 'queued',
        model: models[(p + i) % models.length],
        since: `2026-12-03T0${7 - (p % 7)}:00:00Z`,
        workspace: null,
      });
    }
    const drawn = units.slice(0, dots);
    const hidden = units.slice(dots);
    const byState = {};
    for (const u of hidden) byState[u.state] = (byState[u.state] ?? 0) + 1;
    centuries.push({
      project_id: uuid('66660000', p + 1),
      project_name: `Project ${String(p + 1).padStart(2, '0')}`,
      owner_name: null,
      officer:
        p === 0
          ? {
              thread_id: uuid('77770000', 1),
              state: 'working',
              detail: 'awake',
              model: models[0],
              since: '2026-12-03T07:59:00Z',
              next_wake_at: null,
              can_open_session: true,
            }
          : null,
      units: drawn,
      more: {count: hidden.length, by_state: byState},
    });
  }
  return centuries;
}

// ---------------------------------------------------------------------------
// Static files.
// ---------------------------------------------------------------------------

function serveStatic(req, res, pathname) {
  let relativePath;
  try {
    relativePath = decodeURIComponent(pathname).replace(/^\/+/, '');
  } catch {
    return json(res, 400, {detail: 'invalid path'});
  }
  let filePath = resolve(DIST_ROOT, relativePath || 'index.html');
  if (!filePath.startsWith(`${DIST_ROOT}/`) && filePath !== DIST_ROOT) {
    return json(res, 403, {detail: 'path escapes build output'});
  }
  try {
    if (statSync(filePath).isDirectory()) filePath = resolve(filePath, 'index.html');
  } catch {
    filePath = resolve(DIST_ROOT, 'index.html');
  }
  let info;
  try {
    info = statSync(filePath);
  } catch {
    return json(res, 404, {detail: 'not found'});
  }
  res.writeHead(200, {
    'Cache-Control': 'private, no-store',
    'Content-Length': info.size,
    'Content-Type': MIME_TYPES.get(extname(filePath)) || 'application/octet-stream',
  });
  createReadStream(filePath).pipe(res);
}

function close() {
  server.close(() => process.exit(0));
}
process.on('SIGINT', close);
process.on('SIGTERM', close);

server.listen(PORT, HOST, () => {
  process.stdout.write(`Legion fixture listening on http://${HOST}:${PORT} (${DIST_ROOT})\n`);
});
