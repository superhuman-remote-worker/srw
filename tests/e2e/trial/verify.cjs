// Reuse Cockpit's pinned Chromium client. Keep credentials inside this process.
const assert = require('node:assert/strict');
const {execFileSync} = require('node:child_process');
const fs = require('node:fs');
const {chromium, expect} = require('../../../cockpit/node_modules/@playwright/test');

const [container, statePath, mode] = process.argv.slice(2);
const origin = 'https://localhost:8443';
const docker = (...args) => execFileSync('docker', ['exec', container, ...args], {encoding: 'utf8'});
const kube = (...args) => docker('kubectl', '-n', 'srw', 'exec', ...args);

function fixture(run, scenario, count) {
  const request = scenario ? JSON.stringify({scenario, required_responses: count}) : '';
  const result = kube(
    'deploy/srw-e2e-model-fixture',
    '--',
    'python',
    '-c',
    `
import sys, urllib.request
path, body = sys.argv[1:]
request = urllib.request.Request("http://127.0.0.1:8001/control/scenarios/" + path,
    data=body.encode() if body else None, headers={
        "Authorization":"Bearer trial-control", "Content-Type":"application/json"})
print(urllib.request.urlopen(request, timeout=10).read().decode())
`,
    run + (scenario ? '/arm' : ''),
    request,
  );
  return JSON.parse(result);
}

async function api(page, path, body) {
  return page.evaluate(
    async ({path, body}) => {
      const response = await fetch(path, {
        method: body ? 'POST' : 'GET',
        headers: {'X-CSRF': '1', 'Content-Type': 'application/json'},
        body: body ? JSON.stringify(body) : undefined,
      });
      if (!response.ok) throw new Error(path + ' returned ' + response.status);
      return response.json();
    },
    {path, body},
  );
}

async function deliver(page, user, run) {
  const {id} = await api(page, '/api/jobs', {
    description: 'E2E-' + run + ' create trial.txt, read it back and deliver it.',
    execution_lane: 'pinned',
    user_id: user,
    config_override: {
      autonomy: 'full',
      verification: {enabled: false},
      scholar: {enabled: false},
      curator: {enabled: false},
      delegation: {enabled: false},
    },
  });
  let job;
  await expect
    .poll(
      async () => {
        job = await api(page, '/api/jobs/' + id);
        return job.status;
      },
      {timeout: 600000, intervals: [3000]},
    )
    .toMatch(/^(completed|failed|cancelled|paused|pending_review)$/);
  assert.equal(job.status, 'completed');
  const repo = job.repo_name;
  assert.match(repo, /^job-[a-f0-9-]+$/);
  const commit = git(repo, 'rev-parse', 'HEAD').trim();
  assert.match(commit, /^[0-9a-f]{40}$/);
  assert.equal(fixture(run).worker_job_tool_steps, 3);
  return {run, repo, commit};
}

function git(repo, ...args) {
  return kube(
    'srw-gitea-0',
    '-c',
    'gitea',
    '--',
    'git',
    '-C',
    '/var/lib/gitea/git/repositories/srw-admin/' + repo + '.git',
    ...args,
  );
}

async function verify(page) {
  // Keep the failing method and transport error in CI without printing URLs,
  // headers, login redirects, request bodies or generated credentials.
  page.on('requestfailed', (request) => {
    const path = new URL(request.url()).pathname;
    if (path === '/api/jobs' || path.startsWith('/api/jobs/')) {
      console.error(request.method(), '/api/jobs', request.failure()?.errorText);
    }
  });
  await page.goto('/auth/login?return_to=/', {waitUntil: 'domcontentloaded'});
  await page.locator('#username').fill('srwadmin');
  await page.locator('#password').fill(docker('srw-password').trim());
  await page.locator('#kc-login').click();
  await page.waitForURL((u) => u.origin === origin && !u.pathname.startsWith('/identity/'));
  const me = await api(page, '/auth/me');
  assert.equal(me.is_admin, true);
  const readiness = await api(page, '/api/system/readiness');
  assert.equal(readiness.ready, true);
  const replies = page.getByTestId('chat-message-assistant').filter({hasText: 'E2E_REPLY:trial-chat'});
  if (mode === 'exercise') {
    fixture('trial-chat', 'reply', 2);
    await page.goto('/');
    for (const turn of [1, 2]) {
      await page.getByTestId('chat-composer').fill('E2E-trial-chat message ' + turn);
      await page.getByTestId('chat-send').click();
      await expect(replies).toHaveCount(turn, {timeout: 240000});
      await page.reload();
      await expect(replies).toHaveCount(turn, {timeout: 30000});
    }
    const path = new URL(page.url()).pathname;
    assert.match(path, /^\/sessions\/[0-9a-f-]+$/);
    const runs = ['trial-one', 'trial-two'];
    // Finish both blocking kubectl calls before starting concurrent requests.
    for (const run of runs) fixture(run, 'delivery-job', 100);
    const jobs = await Promise.all(runs.map((run) => deliver(page, me.id, run)));
    assert.equal(fixture('trial-chat').consumed_required_responses, 2);
    for (const run of ['trial-chat', 'trial-one', 'trial-two']) {
      const result = fixture(run);
      assert.equal(result.unexpected_count, 0);
      assert.ok(result.calls.every((call) => call.endpoint === 'chat.completions'));
    }
    fs.writeFileSync(statePath, JSON.stringify({user: me.id, path, jobs}));
  }
  const state = JSON.parse(fs.readFileSync(statePath, 'utf8'));
  assert.equal(me.id, state.user);
  await page.goto(state.path);
  await expect(replies).toHaveCount(2, {timeout: 30000});
  for (const {run, repo, commit} of state.jobs) {
    assert.equal(git(repo, 'show', commit + ':trial.txt'), 'SRW delivery ' + run + '\n');
    console.log(run, 'verified at', commit);
  }
}

async function main() {
  const node = process.env.TRIAL_NODE;
  const args = node
    ? ['--host-resolver-rules=MAP localhost:8443 ' + node + ':30443', '--no-proxy-server']
    : [];
  const browser = await chromium.launch({args, channel: process.env.TRIAL_BROWSER_CHANNEL});
  try {
    await verify(await browser.newPage({ignoreHTTPSErrors: true, baseURL: origin}));
  } finally {
    await browser.close();
  }
}
main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
