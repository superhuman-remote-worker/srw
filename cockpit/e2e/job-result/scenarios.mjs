/**
 * The jobs the fixture server holds, one per state the result page has to
 * show. `result` is the body of `GET /api/jobs/{id}/result` (its shape is
 * pinned by the orchestrator's wire test, see job-result.model.ts), `files`
 * maps an item to a file in `content/`.
 */
import {readFileSync, statSync} from 'node:fs';
import {fileURLToPath} from 'node:url';

const CONTENT = fileURLToPath(new URL('./content/', import.meta.url));
const JOB_TEMPLATE = JSON.parse(
  readFileSync(new URL('../../src/app/core/models/fixtures/job-list-page.json', import.meta.url), 'utf8'),
).jobs[0];

export const USER_ID = '55555555-5555-4555-8555-555555555555';
export const PROJECT_ID = '22222222-2222-4222-8222-000000000001';

const size = (file) => statSync(CONTENT + file).size;
/** Also in harness.ts, which cannot import this file. */
const JOB_IDS = [
  '7f3a9c52-1d4e-4b8a-9c06-2e5b8d71f034',
  'c18e5b07-93fa-4d26-8b41-6a0f3e9d7c25',
  '3d92e6f1-5a07-4c3b-a8e9-b17c40d5826f',
  'e45b17a8-0c6d-4f92-b3d7-58a2c9f1e603',
  '92a6d3c0-7e81-4a5f-86b2-d40e7b1f3c98',
  '5bc0f748-2e39-4d71-9f5a-03c8e6a1b7d2',
  'a80d4e63-f152-4b97-8c0e-7d29b5f3164a',
  '16f7b92d-84c3-4e0a-b56f-e91d2a7c03b8',
  'd2e91c5a-6b0f-47d8-a3c4-80f5b7e6192d',
  '6b83d0e4-27fa-4c19-8e5d-4f1c9ab7206e',
];
const jobId = (n) => JOB_IDS[n - 1];
/** Jobs started and finished one after the other. */
const at = (n, minutes) => new Date(Date.UTC(2026, 11, 22, 13, 10) - n * 23 * 60_000 + minutes * 60_000).toISOString();

function job(n, overrides) {
  return {
    ...JOB_TEMPLATE,
    id: jobId(n),
    user_id: USER_ID,
    project_id: PROJECT_ID,
    project_name: 'Tidepool website',
    status: 'pending_review',
    config_name: 'engineer',
    expert_display_name: 'Engineer',
    created_at: at(n, -42),
    subjob_count: 0,
    workspace_contract: undefined,
    ...overrides,
  };
}

function deliverable(id, path, file, overrides = {}) {
  return {
    id: `dl_${id}`,
    path,
    name: path.split('/').pop(),
    type: 'file',
    status: file ? 'found' : 'missing',
    reason: null,
    media_type: null,
    byte_size: file ? size(file) : null,
    file_count: null,
    preview: null,
    required: false,
    ...overrides,
  };
}

function evidence(id, label, file, overrides = {}) {
  return {
    id: `ev_${id}`,
    kind: 'screenshot',
    label,
    origin: 'declared',
    status: 'available',
    reason: null,
    media_type: 'image/png',
    byte_size: size(file),
    width: null,
    height: null,
    preview: 'image',
    ...overrides,
  };
}

function result(n, overrides) {
  return {
    job_id: jobId(n),
    recorded_at: at(n, 0),
    revision: 'a3f1c09e5b7d42860c1e9f3a7b5d8e2c4f60a9b1',
    verdict: {state: 'ready', reasons: []},
    summary: null,
    notes: null,
    outcome: null,
    checks: [],
    deliverables: [],
    evidence: [],
    review: null,
    citations: null,
    ...overrides,
  };
}

const DESIGN_FILES = {
  dl_page: 'membership.html',
  dl_notes: 'notes.md',
  ev_light: 'desktop-light.png',
  ev_dark: 'desktop-dark.png',
  ev_phone: 'phone.png',
  ev_full: 'full-page.png',
  ev_before: 'before.png',
  ev_tests: 'test-run.txt',
};

const DESIGN = {
  summary:
    'The membership page now leads with the **Family** plan and lets visitors choose monthly or yearly on the page. The three PDF order forms are gone.\n\n' +
    '- Prices come from `src/content/plans.json`, the same file the shop reads.\n' +
    '- The page works from 375 px upwards and follows the visitor\'s light or dark setting.\n' +
    '- The three questions the front desk hears most are answered under the plans.',
  notes:
    'The Patron plan\'s guest evening has two names, one here and one in the shop. I kept the page\'s wording.',
  deliverables: [
    deliverable('page', 'output/membership.html', 'membership.html', {media_type: 'text/html', preview: 'html'}),
    deliverable('notes', 'output/notes.md', 'notes.md', {media_type: 'text/markdown', preview: 'markdown'}),
    deliverable('plans', 'repos/tidepool-website/src/content/plans.json', null, {
      type: 'repository_file',
      status: 'not_checked',
      reason: 'in_repository',
    }),
  ],
  evidence: [
    evidence('light', 'New page, light', 'desktop-light.png', {width: 1440, height: 900}),
    evidence('dark', 'New page, dark', 'desktop-dark.png', {width: 1440, height: 900}),
    evidence('phone', 'On a phone', 'phone.png', {width: 390, height: 844}),
    evidence('full', 'Whole page on a tablet', 'full-page.png', {width: 1024, height: 1700, origin: 'collected'}),
    evidence('before', 'The old page', 'before.png', {width: 1440, height: 900}),
    evidence('tests', 'Test run', 'test-run.txt', {kind: 'test_report', media_type: 'text/plain', preview: 'text'}),
  ],
  checks: [
    {title: 'Prices match the shop for all three plans', status: 'passed', detail: 'Compared monthly and yearly prices with the shop\'s price list.', evidence_ids: ['ev_tests']},
    {title: 'No sideways scrolling on a phone', status: 'passed', detail: null, evidence_ids: ['ev_phone']},
    {title: 'Readable in light and dark', status: 'passed', detail: 'No contrast problems found by axe.', evidence_ids: ['ev_light', 'ev_dark']},
    {title: 'Every plan button opens the checkout with that plan', status: 'passed', detail: null, evidence_ids: []},
    {title: 'Safari', status: 'not_checked', detail: 'Only Chromium was available in the workspace.', evidence_ids: []},
  ],
};

const PULL_REQUEST = {
  forge: 'github',
  repo: 'tidepool/website',
  number: 42,
  url: 'https://github.com/tidepool/website/pull/42',
  head: 'membership-page',
  base: 'main',
};
const REPOSITORY = {
  id: 'ds-1',
  name: 'Tidepool website',
  type: 'repository',
  connection_url: 'https://github.com/tidepool/website.git',
  config: {forge: 'github'},
};

/** Which job shows what; the specs open them by these names. */
export const JOBS = {
  ready: jobId(1),
  report: jobId(2),
  problem: jobId(3),
  done: jobId(4),
  pause: jobId(5),
  vm: jobId(6),
  words: jobId(7),
  failing: jobId(8),
  working: jobId(9),
  failed: jobId(10),
};

export function freshJobs() {
  return [
    {
      job: job(1, {
        title: 'Redesign the membership page',
        description:
          'Redesign /membership. Visitors cannot tell the plans apart and have to print a PDF to join. Lead with the Family plan, let people switch between monthly and yearly, and answer the questions the front desk gets every day. Keep the prices in one place. Open a pull request against main.',
        repo_name: 'job-00000001',
        gitea_url: 'https://git.example.invalid/srw/job-00000001',
        context: {pull_request: PULL_REQUEST},
      }),
      frozen: {freeze_type: 'job_complete', summary: DESIGN.summary},
      result: result(1, {...DESIGN, review: {state: 'approved', rounds: 2, open_findings: []}}),
      files: DESIGN_FILES,
      datasources: [REPOSITORY],
      pullRequest: {...PULL_REQUEST, state: 'open', draft: false},
    },
    {
      job: job(2, {
        title: 'Find out where people leave the membership checkout',
        description:
          'People start the membership checkout and do not finish it. Find out at which step they leave and why, with numbers from the last three months.\n\nWrite it up in two pages at most, as Markdown and as a PDF for the board. Start with the one change to make first. Back every number with its source.\n\nLeave out the ticket shop; that is a different checkout.',
        expert_display_name: 'Researcher',
        repo_name: 'job-00000002',
        gitea_url: 'https://git.example.invalid/srw/job-00000002',
        exported_at: '2026-12-22T13:12:00Z',
        exported_folder_url: 'https://cloud.example.invalid/f/2',
        context: {job_outbox: {state: 'delivered', files: 2, shared: true}},
      }),
      frozen: {freeze_type: 'job_complete'},
      result: result(2, {
        summary: 'People leave at the address step, because it demands a phone number. Making that field optional is the first thing to do.',
        deliverables: [
          deliverable('report', 'output/checkout-report.md', 'report.md', {media_type: 'text/markdown', preview: 'markdown'}),
          deliverable('pdf', 'output/checkout-report.pdf', 'report.pdf', {media_type: 'application/pdf', preview: 'pdf'}),
        ],
        citations: {total: 12, verified: 11},
      }),
      files: {dl_report: 'report.md', dl_pdf: 'report.pdf'},
    },
    {
      job: job(3, {title: 'Add a gift option to the checkout', description: 'Let people buy a membership for someone else: a checkbox in the checkout, a message, and the day the card is sent. The gift card itself must print on one page.'}),
      frozen: {freeze_type: 'job_complete'},
      result: result(3, {
        verdict: {
          state: 'problem',
          reasons: [
            {code: 'deliverable_missing', count: 1},
            {code: 'check_failed', count: 1},
            {code: 'review_blocking', count: 1},
            {code: 'review_findings', count: 1},
            {code: 'agent_unsure', count: 1},
          ],
        },
        summary: 'Buyers can mark a membership as a gift and add a message. The printable gift card is not finished.',
        deliverables: [
          deliverable('card', 'output/gift-card.pdf', null),
          deliverable('notes', 'output/notes.md', 'notes.md', {media_type: 'text/markdown', preview: 'markdown'}),
        ],
        evidence: [evidence('gift', 'Checkout with the gift option', 'gift-option.png', {width: 1440, height: 900})],
        checks: [
          {title: 'A gift can be bought from start to end', status: 'passed', detail: null, evidence_ids: ['ev_gift']},
          {title: 'The gift card prints on one page', status: 'failed', detail: 'It runs onto a second page when the message is longer than four lines.', evidence_ids: []},
        ],
        review: {
          state: 'returned',
          rounds: 1,
          open_findings: [
            {id: 'F1', severity: 'high', text: 'The gift message is stored but never shown to the person who receives the card.', blocking: true},
            {id: 'F2', severity: 'low', text: 'The character counter does not count line breaks.', blocking: false},
          ],
        },
      }),
      files: {dl_notes: 'notes.md', ev_gift: 'gift-option.png'},
    },
    {
      job: job(4, {
        status: 'completed',
        title: 'Redesign the opening hours page',
        description: 'Visitors call to ask when the last entry is. Put opening hours, last entry and feeding times into one table, mark today, and show the holidays separately.',
        created_at: '2026-12-20T08:20:00Z',
        completed_at: '2026-12-20T09:41:00Z',
      }),
      result: result(4, {
        recorded_at: '2026-12-20T09:12:00Z',
        summary: 'The opening hours are now one table with last entry and feeding times. Today is marked, and the holidays have their own box.',
        deliverables: [deliverable('hours', 'output/opening-hours.html', 'opening-hours.html', {media_type: 'text/html', preview: 'html'})],
        evidence: [
          evidence('hours', 'The new page', 'opening-hours.png', {width: 1440, height: 900}),
          // Taken at twice the density, as a phone does.
          evidence('phone', 'The whole page on a phone', 'opening-hours-phone.png', {width: 780, height: 2726}),
        ],
        checks: [
          {title: 'Every time matches the visitor desk\'s list', status: 'passed', detail: null, evidence_ids: []},
          {title: 'Today is marked on each day of the week', status: 'passed', detail: null, evidence_ids: ['ev_hours']},
        ],
      }),
      files: {dl_hours: 'opening-hours.html', ev_hours: 'opening-hours.png', ev_phone: 'opening-hours-phone.png'},
    },
    {
      job: job(5, {title: 'Move the ticket shop to the new payment provider', description: 'The contract with the old provider ends in March. Move the ticket shop, the box office and the monthly report to the new one, without a day on which nobody can pay.'}),
      frozen: {
        freeze_type: 'phase_boundary',
        summary: 'The plan has four steps. Phase 1 listed every place that talks to the old provider: the shop, the box office and the monthly report.',
      },
      result: null,
      files: {},
    },
    {
      job: job(6, {title: 'Measure how fast the live cameras load', description: 'Visitors say the live cameras take long to start. Measure how long each of the six takes on a phone and on a computer, and write down which one is slowest and why.'}),
      frozen: {freeze_type: 'vm_upgrade_required', command: 'sudo apt-get install -y ffmpeg'},
      result: null,
      files: {},
    },
    {
      job: job(7, {
        title: null,
        expert_display_name: null,
        project_id: null,
        description:
          'Look through the last three months of feedback forms and tell me what people complain about most, ignoring anything about parking because we already know about that\nKeep it short.',
      }),
      frozen: {freeze_type: 'job_complete'},
      result: result(7, {
        verdict: {state: 'look', reasons: [{code: 'nothing_to_check', count: 1}]},
        summary: 'Three complaints come up again and again: the café closes before the last feeding, the audio guide needs an app, and there is nowhere to leave a pram.',
      }),
      files: {},
    },
    {
      job: job(8, {title: 'Translate the visitor guide', description: 'Translate the visitor guide into Dutch and Danish. Keep the names of the animals as the signs in the house have them.'}),
      frozen: {freeze_type: 'job_complete', summary: 'The guide is translated into Dutch and Danish.'},
      result: 'failing',
      files: {},
    },
    {
      job: job(9, {status: 'processing', title: 'Update the staff list', description: 'The staff page still names people who left. Compare it with the list from the office and correct names, roles and photos.'}),
      result: null,
      files: {},
    },
    {
      job: job(10, {
        status: 'failed',
        title: 'Count the visitors of the night tour',
        description: 'Count how many visitors joined each night tour this year, from the ticket list, and say which month was the busiest.',
        error_message: 'The model `night-owl-2` cannot be used as the auxiliary model. Choose another model in the job\'s configuration.',
      }),
      result: null,
      files: {},
    },
  ];
}
