/**
 * Disposable fixture backend for the live-talk browser gate.
 *
 * Serves the real production build from `dist/cockpit/browser` (override with
 * LIVE_TALK_E2E_DIST) with the headers the Cockpit's own nginx sets, read from
 * docker/cockpit-nginx.conf: a policy that would keep the audio worklet or the
 * socket out has to fail here and not at a customer.
 *
 * It mocks what the Automations page, the Jobs list and the shell read, the
 * route that starts a talk (`POST /api/automations/{id}/live-sessions`) and
 * the voice gateway's audio socket (fake-gateway.mjs). The stored voices and
 * the routes that change them are in fake-voices.mjs, those that try one out in
 * writing in fake-tests.mjs, what an admin reads of the models in
 * fake-models.mjs. `/__e2e/alone` is a bare page with nothing but the client
 * file, as another page would copy it.
 *
 * Any `/api` path this file does not answer is a 500 and is recorded: the
 * specs assert that list is empty after each test.
 *
 * Modelled on e2e/legion/fixture-server.mjs.
 */
import {createReadStream, existsSync, readFileSync, statSync} from 'node:fs';
import {createServer} from 'node:http';
import {extname, resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import ts from 'typescript';
import {FakeGateway} from './fake-gateway.mjs';
import {FakeModels} from './fake-models.mjs';
import {FakeTests} from './fake-tests.mjs';
import {FakeVoices, PIPELINE_MODEL} from './fake-voices.mjs';

const COCKPIT_ROOT = fileURLToPath(new URL('../..', import.meta.url));
const DIST_ROOT = process.env['LIVE_TALK_E2E_DIST']
  ? resolve(process.env['LIVE_TALK_E2E_DIST'])
  : resolve(COCKPIT_ROOT, 'dist/cockpit/browser');
const HOST = process.env['LIVE_TALK_E2E_HOST'] || '127.0.0.1';
const PORT = Number.parseInt(process.env['LIVE_TALK_E2E_PORT'] || '4176', 10);

const FIXTURES = resolve(COCKPIT_ROOT, 'src/app/core/models/fixtures');
const JOB_TEMPLATE = JSON.parse(readFileSync(resolve(FIXTURES, 'job-list-page.json'), 'utf8')).jobs[0];
const CLIENT = ts.transpileModule(
  readFileSync(resolve(COCKPIT_ROOT, 'src/app/core/audio/live-talk-client.ts'), 'utf8'),
  {compilerOptions: {module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022}},
).outputText;

/** Every header nginx adds to the page. */
const HEADERS = Object.fromEntries(
  [...readFileSync(resolve(COCKPIT_ROOT, '../docker/cockpit-nginx.conf'), 'utf8').matchAll(
    /^    add_header (\S+) "([^"]*)" always;/gm,
  )].map(([, name, value]) => [name, value]),
);
if (!HEADERS['Content-Security-Policy']) {
  throw new Error('docker/cockpit-nginx.conf no longer sets a Content-Security-Policy this lane can read');
}

// Mirrored in harness.ts (Playwright loads specs as CJS and cannot import this ESM module).
const USER_ID = '55555555-5555-4555-8555-555555555555';
const PROJECT_ID = '22222222-2222-4222-8222-000000000001';
const LINE_ID = '33333333-3333-4333-8333-000000000001';
const FRONT_DESK = 'aaaaaaaa-0000-4000-8000-000000000001';
const JOB_ID = 'bbbbbbbb-0000-4000-8000-000000000001';
const SESSION_ID = 'cccccccc-0000-4000-8000-000000000001';

const MIME_TYPES = new Map([
  ['.css', 'text/css; charset=utf-8'],
  ['.html', 'text/html; charset=utf-8'],
  ['.ico', 'image/x-icon'],
  ['.js', 'text/javascript; charset=utf-8'],
  ['.json', 'application/json; charset=utf-8'],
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
 * @property {string} [name]    the live automation's name
 * @property {{status: number, detail: object}} [refusal]  the start's answer instead of a talk
 * @property {number} [closeHelloWith]  a close code the gateway answers the hello with
 * @property {boolean} [offerRequired]  the line's voice is reached directly, and direct-voice.ts answers the start
 * @property {boolean} [noVoices]   nobody has made a voice yet
 * @property {boolean} [noGateway]  no voice of the gateway is installed
 * @property {boolean} [stages]     there is also a voice of three models of a person's choice
 * @property {'no' | 'unknown' | 'none'} [ownVoices]  no gateway can speak with such a voice, none answers, or there is none
 * @property {boolean} [voiceList]  false: the voices of the account cannot be read
 * @property {boolean} [admin]      the person is an admin, with an ElevenLabs endpoint
 * @property {'good' | 'refused' | 'weak' | 'forgot'} [check]  what the quick check of a voice finds
 * @property {number} [testHolds]   a test in writing says no more after this many lines
 * @property {object} [testEnds]    how one ends early: fields of its last line
 * @property {{status: number, detail: unknown}} [refuseTest]  the answer to starting one
 * @property {'own' | 'other'} [sharedVoice]  the first voice is shared with everybody, and is this person's or somebody else's
 * @property {'none' | 'set' | 'broken' | 'pipelines'} [defaultVoices]  what an admin finds as the two voices of the installation
 * @property {{status: number, detail: unknown}} [refuseSave]  the answer to saving a voice or an automation
 */
const gateway = new FakeGateway();
let voices = new FakeVoices();
let models = new FakeModels();
let tests = new FakeTests();
let state = freshState();

function freshState(scenario = {}) {
  gateway.reset({refuse: scenario.closeHelloWith ?? null});
  voices = new FakeVoices({...scenario, none: scenario.noVoices});
  models = new FakeModels(scenario);
  tests = new FakeTests(scenario);
  return {
    scenario,
    /** Every start: its automation, body and Idempotency-Key. */
    starts: [],
    /** Every change a page asked for: `{request, body}`. */
    saved: [],
    /** What was asked for a talk with a voice from its form. */
    testTalks: [],
    /** Every /api request this file had no answer for: `METHOD /path`. */
    unmatched: [],
  };
}

function json(res, status, body) {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    'Cache-Control': 'private, no-store',
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(payload),
  });
  res.end(payload);
}

function text(res, type, body, headers = {}) {
  res.writeHead(200, {
    'Cache-Control': 'private, no-store',
    'Content-Type': `${type}; charset=utf-8`,
    'Content-Length': Buffer.byteLength(body),
    ...headers,
  });
  res.end(body);
}

async function readJson(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  return chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) : {};
}

const server = createServer(async (req, res) => {
  try {
    const url = new URL(req.url ?? '/', `http://${HOST}:${PORT}`);
    const {pathname} = url;
    const method = req.method ?? 'GET';

    // ---- fixture control ----
    if (pathname === '/__e2e/health') return json(res, 200, {ok: true});
    if (pathname === '/__e2e/reset' && method === 'POST') {
      state = freshState(await readJson(req));
      return json(res, 200, {ok: true});
    }
    if (pathname === '/__e2e/state') return json(res, 200, {...state, talks: gateway.view(), tests: tests.asked});
    // The sound the gateway heard, as raw 16 kHz PCM16, from byte `from` on.
    if (pathname === '/__e2e/sound') {
      const heard = Buffer.concat(gateway.talk?.sound ?? []).subarray(Number(url.searchParams.get('from') ?? 0));
      res.writeHead(200, {'Content-Type': 'application/octet-stream', 'Content-Length': heard.length});
      return res.end(heard);
    }
    // What the gateway does next: `{do: 'say'|'tone'|'flush'|'finish'|'drop', …}`.
    if (pathname === '/__e2e/gateway' && method === 'POST') {
      const {do: action, ...what} = await readJson(req);
      if (action === 'say') gateway.talk.say(what.message);
      else if (action === 'tone') gateway.talk.tone(what);
      else if (action === 'flush') gateway.talk.flush();
      else if (action === 'finish') gateway.talk.finish(what.reason, what.code);
      else if (action === 'drop') gateway.talk.drop();
      else return json(res, 400, {detail: `the gateway cannot ${action}`});
      return json(res, 200, {ok: true});
    }
    if (pathname === '/__e2e/start' && method === 'POST') return json(res, 200, newTalk());
    if (pathname === '/__e2e/alone') {
      return text(res, 'text/html', '<!doctype html><title>A page of its own</title><h1>Lobby display</h1>', HEADERS);
    }
    if (pathname === '/__e2e/live-talk-client.js') return text(res, 'text/javascript', CLIENT);

    if (pathname === '/assets/env.js') {
      return text(
        res,
        'text/javascript',
        `(function(window){window.env=window.env||{};window.env.apiUrl='/api';` +
          `window.env.models=[];window.env.modelPresets=[];window.env.builderModels=[];})(window);`,
      );
    }
    if (pathname.startsWith('/api/')) {
      if ((await answerApi(req, res, method, pathname, url.searchParams)) !== false) return;
      state.unmatched.push(`${method} ${pathname}`);
      process.stdout.write(`[live-talk fixture] UNMATCHED ${method} ${pathname}${url.search}\n`);
      return json(res, 500, {detail: `live-talk fixture: no mock for ${method} ${pathname}`});
    }
    return serveStatic(res, pathname);
  } catch (error) {
    process.stdout.write(`[live-talk fixture] ERROR ${error instanceof Error ? error.stack : error}\n`);
    if (!res.headersSent) json(res, 500, {detail: 'fixture failure'});
  }
});

server.on('upgrade', (req, socket) => {
  if (new URL(req.url ?? '/', 'http://fixture').pathname === '/live-audio') gateway.accept(req, socket);
  else socket.destroy();
});

/** What the start route answers: a talk that rings at the fake gateway. */
function newTalk() {
  const ticket = `ticket-${gateway.tickets.size + gateway.talks.length + 1}-${Date.now()}`;
  gateway.tickets.add(ticket);
  return {
    job_id: JOB_ID,
    session_id: SESSION_ID,
    transport: {type: 'websocket', url: `ws://${HOST}:${PORT}/live-audio`, version: 1, ticket},
  };
}

/** Answer one /api call; false when this fixture has no mock for it. */
async function answerApi(req, res, method, pathname, query) {
  // ---- the talk ----
  const start = /^\/api\/automations\/([0-9a-f-]{36})\/live-sessions$/.exec(pathname);
  if (start && method === 'POST') {
    state.starts.push({automation: start[1], body: await readJson(req), key: req.headers['idempotency-key'] ?? null});
    const {refusal} = state.scenario;
    return refusal ? json(res, refusal.status, {detail: refusal.detail}) : json(res, 201, newTalk());
  }
  // A talk with a voice as its form has it: no job, and the gateway's own transport.
  if (pathname === '/api/experts/voice-tests/talk' && method === 'POST') {
    state.testTalks.push(await readJson(req));
    const {refusal} = state.scenario;
    if (refusal) return json(res, refusal.status, {detail: refusal.detail});
    return json(res, 201, {transport: newTalk().transport, delay_s: 7, max_duration_s: 300});
  }
  // ---- the voices, and the automation that names one ----
  const body = method === 'GET' ? null : await readJson(req);
  // A test of a voice changes nothing either.
  if (pathname === '/api/experts/voice-tests') return method === 'GET' ? json(res, 200, tests.examples()) : tests.run(res, body, json);
  // Asks what a job would get and changes nothing: the installation's defaults.
  if (method === 'POST' && pathname === '/api/persistent/tool-groups/preview') return json(res, 200, PREVIEW);
  if (body) state.saved.push({request: `${method} ${pathname}`, body});
  const {refuseSave} = state.scenario;
  if (refuseSave && body && method !== 'DELETE') return json(res, refuseSave.status, {detail: refuseSave.detail});
  const answer = voices.answer(method, pathname, query, body) ?? (state.scenario.admin ? models.answer(method, pathname, body) : null);
  if (answer) return json(res, ...answer);
  const automation = automations().find(({id}) => pathname === `/api/automations/${id}`);
  if (automation && (method === 'GET' || method === 'PATCH')) {
    return json(res, 200, {
      ...automation, ...body,
      voice_if_none: {from: 'line', name: 'marin', model: 'gpt-live-1.1', problem: null},
      ...(state.scenario.voiceWarning && body?.job_shape?.voice_prompt?.length > 60 && {voice_warnings: [state.scenario.voiceWarning]}),
    });
  }
  if (method === 'POST' && pathname === '/api/automations') return json(res, 201, {...automations()[0], ...body});
  if (method !== 'GET') return false;
  const expert = EXPERTS.find(({id}) => pathname === `/api/experts/${id}`);
  if (expert) return json(res, 200, expert);

  switch (pathname) {
    // ---- the Automations page ----
    case '/api/automations':
      return json(res, 200, automations());
    case '/api/experts':
      return json(res, 200, EXPERTS.map(({workspace_preference: _, ...row}) => row));
    case '/api/datasources':
    case '/api/datasources/eligible':
      return json(res, 200, [LINE]);
    case `/api/datasources/${LINE_ID}`:
      return json(res, 200, LINE);
    case '/api/resources': // The workspace templates to choose from.
      return json(res, 200, {resources: query.get('scope_kind') === 'Catalog' ? WORKSPACES : []});
    case '/api/projects':
      return json(res, 200, [PROJECT]);
    case `/api/projects/${PROJECT_ID}`:
      return json(res, 200, PROJECT);

    // ---- the talk's job ----
    case '/api/scheduled-jobs':
      return json(res, 200, {scheduled_jobs: [], has_more: false});
    case '/api/jobs':
      return json(res, 200, {jobs: [JOB], total: 1, counts: {}});
    case `/api/jobs/${JOB_ID}`:
      return json(res, 200, JOB);
    case `/api/jobs/${JOB_ID}/subjobs`:
      return json(res, 200, {job_id: JOB_ID, count: 0, subjobs: []});
    case `/api/jobs/${JOB_ID}/subagents`:
      return json(res, 200, {job_id: JOB_ID, count: 0, subagents: []});
    case `/api/jobs/${JOB_ID}/usage`:
      return json(res, 200, {
        job_id: JOB_ID, scope: 'job', job_count: 1, state: 'no_usage', rows: [], by_category: [],
        window: {from: STARTED, to: STARTED}, freshness: {as_of: STARTED, live: true, lag_seconds: 180},
        llm: {prompt_tokens: 0, cached_prompt_tokens: 0, completion_tokens: 0, total_tokens: 0, cache_hit_ratio: 0},
        cost: {usd: null, complete: true, priced_events: 0, events: 0},
      });
    case `/api/jobs/${JOB_ID}/progress`:
      return json(res, 200, {
        job_id: JOB_ID, status: 'processing', state: 'active', reasons: [], last_activity_at: null,
        observed_at: STARTED,
      });
    case `/api/jobs/${JOB_ID}/live-sessions`:
      return json(res, 200, {sessions: [SESSION]});
    case `/api/jobs/${JOB_ID}/live-sessions/${SESSION_ID}/events`:
      return json(res, 200, {
        session: SESSION, next_after_id: EVENTS.length, events: EVENTS.filter(({id}) => id > Number(query.get('after_id') ?? 0)),
      });
    case `/api/jobs/${JOB_ID}/live-sessions/${SESSION_ID}/stream`:
      return stream(res);
    case '/api/stats/jobs':
      return json(res, 200, {
        total_jobs: 1, created: 0, pending: 0, processing: 1, completed: 0, failed: 0, cancelled: 0,
      });
    case '/api/snapshots/stats':
      return json(res, 404, {detail: 'Snapshot storage not configured'});

    // ---- the app shell (shapes as in e2e/legion) ----
    case '/api/auth/me':
      return json(res, 200, {
        user: {
          id: USER_ID, display_name: 'Ada Fixture', email: 'ada-fixture@example.invalid', is_admin: state.scenario.admin === true,
          is_approved: true, can_use_vm: false, created_at: '2026-01-01T00:00:00Z', default_project_id: PROJECT_ID,
        },
      });
    case '/api/settings/preferences':
      return json(res, 200, {timezone: 'Europe/Berlin'});
    case '/api/users':
      return json(res, 200, [{id: USER_ID, display_name: 'Ada Fixture', avatar_color: '#9c2832'}]);
    case '/api/users/me/capabilities':
      return json(res, 200, {
        is_admin: state.scenario.admin === true, grants: null, catalog: {actions: [], config: [], groups: []}, features: {},
      });
    case '/api/ssh/host-keys':
      return json(res, 200, {host_keys: [], hostname: 'fixture.invalid'});
    case '/api/system/readiness':
      return json(res, 200, {
        ready: true, missing_providers: [], missing_capabilities: [], missing_defaults: [],
        missing_expert_defaults: [], optional_capability_fallbacks: {},
      });
    case '/api/models':
      return json(res, 200, {
        groups: [{group: 'Hotel', provider: 'hotel', configured: true, models: ['hotel-chat']}], auxiliary_models: [], vision_models: [], whisper_models: [], tts_models: [], embedding_models: [],
        search_models: [], fetch_models: [], configured_providers: ['hotel'],
        live_voice_models: [
          {id: 'gpt-live-1.1', label: 'GPT-Live 1.1', configured: true},
          ...(state.scenario.noGateway ? [] : [{id: PIPELINE_MODEL, label: 'Hotel evening (German and English, on our own machine)', configured: true}]),
        ],
      });
    case '/api/voice/capabilities':
      return json(res, 200, {tts: false, stt: false});
    case '/api/notifications':
      return json(res, 200, {
        items: [], next_before: null, counts: {unseen: 0, unread: 0, pending: 0, by_category: {}},
      });
    case '/api/persistent/threads':
      return json(res, 200, {threads: []});
  }
  return pathname.endsWith('/events') ? stream(res) : false;
}

/** An event stream that stays open, or the browser asks for it again and again. */
function stream(res) {
  res.writeHead(200, {
    'Cache-Control': 'no-cache, no-transform',
    'Content-Type': 'text/event-stream',
    Connection: 'keep-alive',
  });
  res.write(': fixture\n\n');
  return true;
}

/** When the talk on the job's page began: a moment before this server did. */
const STARTED = new Date(Date.now() - 20_000).toISOString();
const LINE = {
  id: LINE_ID, name: 'Reception line', type: 'gpt_live_sip', description: null, connection_url: null, read_only: false,
  project_id: null, created_by: USER_ID, created_at: '2026-11-01T00:00:00Z', updated_at: '2026-11-01T00:00:00Z',
};
/** The second one answers from what it knows and recommends no workspace. */
const EXPERTS = [
  ['worker', 'Worker', null],
  ['front-desk', 'Front desk and concierge of the Grand Hotel by the lake', {backend: 'none'}],
].map(([id, display_name, workspace_preference]) => ({
  id, name: id, display_name, description: '', icon: 'smart_toy', color: '#4b6bfb', tags: ['worker'], source: 'bundled',
  storage_kind: 'bundled', expert_type: 'worker', workspace_preference, config: {}, instructions: null,
}));
const WORKSPACES = [
  ['virtual', {backend: 'virtual'}],
  ['container-full', {
    backend: 'sandbox', environment: {image: 'registry.fixture.invalid/hotel/workspace-with-office-and-browser:2026.12'},
    resources: {cpu: 2, memory: '4Gi', disk: '20Gi'},
  }],
].map(([name, spec], i) => ({
  uid: `cccccccc-0000-4000-8000-00000000000${i + 1}`, resourceVersion: 1, installationManaged: true, managedBy: null,
  resource: {apiVersion: 'srw/v1alpha1', kind: 'WorkspaceTemplate', metadata: {name, scope: {kind: 'Catalog', name: 'shared'}}, spec},
}));
const PREVIEW = {
  categories: {},
  workspace: {
    backend: 'sandbox', source: 'default', binding: null, template_name: 'container-full',
    sources: {tier: 'installation', template: 'builtin'},
  },
  network: {
    stored: null, effective: {tier: 'internet-only', source: 'installation'}, installation: 'internet-only',
    choices: [{tier: 'no-internet', allowed: true}, {tier: 'internet-only', allowed: true}, {tier: 'home-allowed', allowed: false}],
  },
};
const PROJECT = {
  id: PROJECT_ID, name: "Ada's Project", status: 'active', is_default: true, user_role: 'owner',
  created_at: '2026-11-01T00:00:00Z', updated_at: '2026-11-01T00:00:00Z',
};
const JOB = {
  ...JOB_TEMPLATE, id: JOB_ID, description: 'Front desk', title: 'Front desk', status: 'processing', origin: 'user',
  user_id: USER_ID, project_id: null, project_name: null, display_root_id: JOB_ID, subjob_count: 0,
  created_at: STARTED,
};
/** The same talk as SRW records it: no number, but the place it is held at. */
const SESSION = {
  id: SESSION_ID, connector_id: LINE_ID, provider_session_id: 'live_fixture', family: 'cascade', transport: 'websocket',
  origin: 'api', automation_id: FRONT_DESK, project_id: null, model: 'hotel-voice', error: null, direction: 'inbound',
  status: 'active', from_number: null, to_number: null, place: 'Cockpit', created_at: STARTED,
  accepted_at: STARTED, attached_at: STARTED, ended_at: null, close_reason: null,
  usage_seconds: 0, job_id: JOB_ID,
};
const EVENTS = [
  ['caller', 'Is breakfast still on?'],
  ['assistant', 'Yes, until half past ten.'],
].map(([speaker, words], i) => ({
  id: i + 1, event_id: `event-${i + 1}`, kind: 'transcript', speaker, text: words, start_ms: 0, end_ms: 0,
  delegation_id: null, payload: {}, created_at: STARTED,
}));

function automations() {
  const row = (n, name, more) => ({
    id: `aaaaaaaa-0000-4000-8000-00000000000${n}`, owner_id: USER_ID, project_id: null, name, description: null,
    trigger_type: 'live', trigger_connector_id: LINE_ID,
    job_shape: {primary_connector: 'reception', execution: {connectors: {reception: {ref: {uid: LINE_ID}}}}}, cron_expr: null, timezone: 'UTC',
    catchup_window_seconds: 0, event_filter: null, enabled: true, expert: 'worker', expert_id: null, prompt: 'Help.',
    config_override: {}, autonomy: 'full', priority: 5, max_chain_depth: 3, max_fires_per_day: 100,
    fires_today_count: 0, fires_today_date: null, next_run_at: null, last_scheduled_at: null, last_dispatched_at: null,
    last_fired_at: null, last_job_id: null, last_status: null, run_count: 0, created_at: '2026-11-01T00:00:00Z',
    updated_at: '2026-11-01T00:00:00Z', live_start: {available: true, offer_required: false}, ...more,
  });
  return [
    row(1, state.scenario.name ?? 'Front desk', {
      live_start: {available: true, offer_required: state.scenario.offerRequired === true},
    }),
    row(2, 'Workshop', {live_start: {available: false, offer_required: true}}),
    row(3, 'Night desk', {enabled: false}),
    row(4, 'Morning report', {trigger_type: 'cron', trigger_connector_id: null, job_shape: null, cron_expr: '0 6 * * *', live_start: undefined}),
  ];
}

function serveStatic(res, pathname) {
  let file = resolve(DIST_ROOT, decodeURIComponent(pathname).replace(/^\/+/, '') || 'index.html');
  if (!file.startsWith(`${DIST_ROOT}/`)) return json(res, 403, {detail: 'path escapes build output'});
  if (!existsSync(file) || statSync(file).isDirectory()) file = resolve(DIST_ROOT, 'index.html');
  res.writeHead(200, {
    'Cache-Control': 'private, no-store',
    'Content-Length': statSync(file).size,
    'Content-Type': MIME_TYPES.get(extname(file)) || 'application/octet-stream',
    ...HEADERS,
  });
  createReadStream(file).pipe(res);
}

function close() {
  gateway.reset();
  server.close(() => process.exit(0));
  server.closeAllConnections();
}
process.on('SIGINT', close);
process.on('SIGTERM', close);

server.listen(PORT, HOST, () => {
  process.stdout.write(`Live-talk fixture listening on http://${HOST}:${PORT} (${DIST_ROOT})\n`);
});
