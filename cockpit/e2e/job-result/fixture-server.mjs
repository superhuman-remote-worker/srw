/**
 * Disposable backend for the job result page (`/jobs/review`): the lane's
 * fixture and a demo to click through by hand.
 *
 *   npm run build && npm run demo:job-result   → http://127.0.0.1:4176/jobs/review
 *
 * Serves the production build from `dist/cockpit/browser` (override with
 * JOB_RESULT_E2E_DIST) with the Cockpit's production CSP, and answers every
 * call the page makes. Nothing here reaches a real orchestrator. The result
 * documents live in `scenarios.mjs`; their files in `content/`.
 *
 * An `/api` path this file does not answer is a 500 and is recorded; the
 * specs assert that list is empty, so a missing mock cannot pass as a quiet
 * degradation. Modelled on e2e/legion/fixture-server.mjs.
 */
import {createReadStream, existsSync, readFileSync, statSync} from 'node:fs';
import {createServer} from 'node:http';
import {extname, resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
import {PROJECT_ID, USER_ID, freshJobs} from './scenarios.mjs';

const COCKPIT_ROOT = fileURLToPath(new URL('../..', import.meta.url));
const CONTENT_ROOT = fileURLToPath(new URL('./content', import.meta.url));
const DIST_ROOT = process.env['JOB_RESULT_E2E_DIST']
  ? resolve(process.env['JOB_RESULT_E2E_DIST'])
  : resolve(COCKPIT_ROOT, 'dist/cockpit/browser');
const HOST = process.env['JOB_RESULT_E2E_HOST'] || '127.0.0.1';
const PORT = Number.parseInt(process.env['JOB_RESULT_E2E_PORT'] || '4176', 10);
/** docker/cockpit-nginx.conf's policy: previews must work under it. */
const COCKPIT_CSP = "frame-ancestors 'none'; img-src 'self' blob: data:";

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

let state = freshState();

function freshState(scenario = {}) {
  return {
    jobs: freshJobs(),
    /** 'viewer' makes the caller a project viewer who owns none of the jobs. */
    role: scenario.role ?? 'owner',
    calls: [],
    unmatched: [],
    /** Bodies of POST /resume, in order. */
    resumes: [],
  };
}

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

    if (pathname === '/__e2e/health') return json(res, 200, {ok: true});
    if (pathname === '/__e2e/reset' && method === 'POST') {
      state = freshState((await readJson(req)) ?? {});
      return json(res, 200, {ok: true});
    }
    // The agent hands in again: the same paths, and so the same item IDs.
    if (pathname === '/__e2e/next-round' && method === 'POST') {
      const {job: id, files} = (await readJson(req)) ?? {};
      const entry = state.jobs.find(({job}) => job.id === id);
      entry.job.status = 'pending_review';
      entry.result = {...entry.result, revision: 'b'.repeat(40), recorded_at: new Date().toISOString()};
      entry.files = {...entry.files, ...files};
      return json(res, 200, {ok: true});
    }
    if (pathname === '/__e2e/state') {
      const {calls, unmatched, resumes} = state;
      return json(res, 200, {calls, unmatched, resumes});
    }

    // Runtime config: the built app defaults apiUrl to localhost:8085, so
    // without this every call leaves the fixture.
    if (pathname === '/assets/env.js') {
      const body =
        `(function(window){window.env=window.env||{};window.env.apiUrl='/api';` +
        `window.env.models=[];window.env.modelPresets=[];window.env.builderModels=[];})(window);`;
      res.writeHead(200, {'Cache-Control': 'no-store', 'Content-Type': 'text/javascript; charset=utf-8'});
      return res.end(body);
    }

    if (pathname.startsWith('/api/')) {
      state.calls.push(`${method} ${pathname}`);
      const answered = await answerApi(req, res, method, pathname, url.searchParams);
      if (answered !== false) return;
      state.unmatched.push(`${method} ${pathname}`);
      process.stdout.write(`[job-result fixture] UNMATCHED ${method} ${pathname}${url.search}\n`);
      return json(res, 500, {detail: `job-result fixture: no mock for ${method} ${pathname}`});
    }
    return serveStatic(req, res, pathname);
  } catch (error) {
    process.stdout.write(`[job-result fixture] ERROR ${error instanceof Error ? error.stack : error}\n`);
    json(res, 500, {detail: error instanceof Error ? error.message : 'fixture failure'});
  }
});

async function answerApi(req, res, method, pathname, query) {
  // ---- the jobs and their results ----
  const jobPath = /^\/api\/jobs\/([0-9a-f-]{36})(\/.*)?$/.exec(pathname);
  if (jobPath) {
    const entry = state.jobs.find(({job}) => job.id === jobPath[1]);
    if (!entry) return json(res, 404, {detail: 'Job not found'});
    return answerJob(req, res, method, entry, jobPath[2] ?? '');
  }
  if (pathname === '/api/jobs' && method === 'GET') {
    const wanted = query.get('status');
    const jobs = state.jobs.map(({job}) => job).filter((job) => !wanted || job.status === wanted);
    return json(res, 200, {jobs, total: jobs.length, total_is_capped: false, has_more: false, counts: {}});
  }

  // ---- the app shell ----
  if (pathname === '/api/auth/me' && method === 'GET') {
    return json(res, 200, {
      user: {
        id: state.role === 'viewer' ? '99999999-9999-4999-8999-999999999999' : USER_ID,
        display_name: 'Ada Fixture',
        avatar_color: '#5f499c',
        email: 'ada-fixture@example.invalid',
        is_admin: false,
        is_approved: true,
        can_use_vm: false,
        created_at: '2026-01-01T00:00:00Z',
        default_project_id: PROJECT_ID,
      },
    });
  }
  if (method !== 'GET') return false;
  if (pathname.endsWith('/events')) {
    res.writeHead(200, {'Cache-Control': 'no-cache, no-transform', 'Content-Type': 'text/event-stream'});
    res.write(': fixture\n\n');
    return true;
  }
  const shell = {
    '/api/settings/preferences': {timezone: 'Europe/Berlin'},
    '/api/scheduled-jobs': {scheduled_jobs: [], has_more: false},
    '/api/users': [{id: USER_ID, display_name: 'Ada Fixture', avatar_color: '#5f499c'}],
    '/api/users/me/capabilities': {
      is_admin: false,
      grants: null,
      catalog: {actions: [], config: [], groups: []},
      features: {},
    },
    '/api/ssh/host-keys': {host_keys: [], hostname: 'fixture.invalid'},
    '/api/system/readiness': {
      ready: true,
      missing_providers: [],
      missing_capabilities: [],
      missing_defaults: [],
      missing_expert_defaults: [],
      optional_capability_fallbacks: {},
    },
    '/api/models': {
      groups: [{provider: 'fixture', models: ['fixture-model']}],
      auxiliary_models: [],
      vision_models: [],
      whisper_models: [],
      tts_models: [],
      embedding_models: [],
    },
    '/api/voice/capabilities': {tts: false, stt: false},
    '/api/notifications': {
      items: [],
      next_before: null,
      counts: {unseen: 0, unread: 0, pending: 0, by_category: {}},
    },
    '/api/persistent/threads': {threads: []},
    '/api/projects': [
      {
        id: PROJECT_ID,
        name: 'Tidepool website',
        status: 'active',
        user_role: state.role,
        owner_id: USER_ID,
        created_at: '2026-01-01T00:00:00Z',
      },
    ],
    '/api/stats/jobs': {
      total_jobs: state.jobs.length,
      by_status: state.jobs.reduce(
        (counts, {job}) => ({...counts, [job.status]: (counts[job.status] ?? 0) + 1}),
        {},
      ),
    },
    '/api/experts': [],
    '/api/datasources': [],
    '/api/me/legion': {centuries: [], models: {}},
  };
  if (pathname in shell) return json(res, 200, shell[pathname]);
  if (pathname === '/api/snapshots/stats') return json(res, 404, {detail: 'Not configured'});
  return false;
}

async function answerJob(req, res, method, entry, rest) {
  const {job} = entry;
  if (method === 'POST') {
    if (rest === '/approve') {
      // As on a real server: a stop goes on by its approval, a result is done.
      if (['phase_boundary', 'vm_upgrade_required'].includes(entry.frozen?.freeze_type)) {
        job.status = 'processing';
        return json(res, 200, {status: 'queued', job_id: job.id});
      }
      job.status = 'completed';
      return json(res, 200, {status: 'completed', job_id: job.id});
    }
    if (rest === '/resume') {
      const body = (await readJson(req)) ?? {};
      if (job.status === 'pending_review' && !body.feedback) {
        return json(res, 422, {detail: {code: 'feedback_required', message: 'fixture: feedback required'}});
      }
      state.resumes.push(body);
      // As on a real server: queued as `paused` until an agent is free, and the
      // error it stopped with is gone.
      job.status = 'paused';
      job.error_message = null;
      setTimeout(() => {
        if (job.status === 'paused') job.status = 'processing';
      }, 4_000).unref();
      return json(res, 200, {status: 'paused', job_id: job.id});
    }
    if (rest === '/export-to-shared-folder') {
      job.exported_at = '2026-12-22T13:20:00Z';
      job.exported_folder_url = 'https://cloud.example.invalid/f/1';
      job.context = {...job.context, job_outbox: {state: 'delivered', files: 3, shared: true}};
      return json(res, 200, {exported: 3, folder_url: job.exported_folder_url});
    }
    if (rest === '/ensure-workspace-access') return json(res, 200, {granted: true});
    return false;
  }
  if (method !== 'GET') return false;
  if (rest === '') return json(res, 200, job);
  if (rest === '/result') {
    if (entry.result === 'failing') return json(res, 503, {detail: 'fixture: unavailable'});
    return entry.result
      ? json(res, 200, entry.result)
      : json(res, 404, {detail: 'This job has not reported a result'});
  }
  if (rest === '/frozen') {
    return entry.frozen ? json(res, 200, entry.frozen) : json(res, 404, {detail: 'Not frozen'});
  }
  if (rest === '/datasources') return json(res, 200, entry.datasources ?? []);
  if (rest === '/pull-request') {
    return entry.pullRequest ? json(res, 200, entry.pullRequest) : json(res, 404, {detail: 'None'});
  }
  const content = /^\/result\/items\/([\w-]+)\/content$/.exec(rest);
  if (content) {
    const file = entry.files[content[1]];
    if (!file) return json(res, 404, {detail: 'Item not found'});
    const bytes = readFileSync(resolve(CONTENT_ROOT, file));
    // The real route's headers: text is never served as anything but text/plain.
    const type = {'.png': 'image/png', '.pdf': 'application/pdf'}[extname(file)] ?? 'text/plain; charset=utf-8';
    res.writeHead(200, {
      'Cache-Control': 'private, no-store',
      'Content-Length': bytes.length,
      'Content-Security-Policy': "sandbox; default-src 'none'",
      'Content-Type': type,
      'X-Content-Type-Options': 'nosniff',
    });
    res.end(bytes);
    return true;
  }
  // The Jobs list's own panel.
  if (rest === '/subjobs') return json(res, 200, {job_id: job.id, count: 0, subjobs: []});
  if (rest === '/subagents') return json(res, 200, {job_id: job.id, count: 0, subagents: []});
  if (rest === '/live-sessions') return json(res, 200, {sessions: []});
  if (rest === '/progress' && job.status === 'paused') return json(res, 200, {job_id: job.id, status: job.status, state: 'waiting', reasons: [], held_by: null});
  if (rest === '/usage' || rest === '/progress') return json(res, 404, {detail: 'Nothing recorded'});
  return false;
}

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
    'Content-Security-Policy': COCKPIT_CSP,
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
  process.stdout.write(`Job result demo: http://${HOST}:${PORT}/jobs/review\n`);
});
