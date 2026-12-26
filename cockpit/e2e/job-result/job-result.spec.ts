import {readFileSync} from 'node:fs';
import {approve, contrast, expect, fixtureState, JOB, openResult, test} from './harness';

const viewer = '.viewer .bar-name';

test('opens the first waiting job on a picture of the work and puts it in the address', async ({page}) => {
  await openResult(page, null);
  await expect(page).toHaveURL(new RegExp(`job=${JOB.ready}`));
  await expect(page.getByTestId('result-verdict')).toHaveAttribute('data-state', 'ready');
  await expect(page.locator(viewer)).toHaveText('New page, light');
  const picture = page.locator('.viewer .picture img');
  await expect(picture).toBeVisible();
  await expect.poll(() => picture.evaluate((img: HTMLImageElement) => img.naturalWidth)).toBe(1440);
  await expect(page.locator('body')).not.toContainText(/confidence/i);
});

test('shows a document, a test report and a page by their own means', async ({page}) => {
  await openResult(page, JOB.ready);
  await page.locator('[data-item=dl_notes]').click();
  await expect(page.locator('.viewer table')).toBeVisible();
  await page.locator('[data-item=ev_tests]').click();
  await expect(page.locator('.viewer pre')).toContainText('8 passed');

  await page.locator('[data-item=dl_page]').click();
  const outer = page.locator('.viewer iframe');
  await expect(outer).toHaveAttribute('sandbox', 'allow-scripts');
  const inner = outer.contentFrame().locator('iframe');
  await expect(inner).toHaveAttribute('sandbox', 'allow-scripts');
  const heading = inner.contentFrame().locator('h1');
  await expect(heading).toHaveText('Come back whenever the tide does.');
  // The agent's own styles survive: this is the page, not its text.
  expect(await heading.evaluate((h) => getComputedStyle(h).fontWeight)).toBe('700');
  // Its scripts run, as nobody, and reach nothing.
  await expect(inner.contentFrame().locator('html')).toHaveAttribute('data-ran', 'null');
  expect(await heading.evaluate(() => fetch('http://127.0.0.1:4176/api/jobs').then(() => 'reached', () => 'blocked'))).toBe('blocked');
});

test('says why a deliverable cannot be shown', async ({page}) => {
  await openResult(page, JOB.ready);
  await page.locator('[data-item=dl_plans]').click();
  await expect(page.locator('.viewer .note')).toContainText("project's repository");
  await openResult(page, JOB.problem);
  await expect(page.getByTestId('result-verdict')).toContainText('gift-card.pdf');
  await page.locator('[data-item=dl_card]').click();
  await expect(page.locator('.viewer .note')).toContainText('output/gift-card.pdf');
  await expect(page.locator('.viewer .note button')).toHaveCount(0);
});

test('walks the files by keyboard, full screen and back', async ({page}) => {
  await openResult(page, JOB.ready);
  const row = page.locator('[data-item=ev_light]');
  await row.focus();
  await page.keyboard.press('ArrowDown');
  await expect(page.locator(viewer)).toHaveText('New page, dark');
  // The list is one tab stop, and focus moves with the selection.
  await expect(page.locator('[data-item=ev_dark]')).toBeFocused();
  await expect(page.locator('.list [tabindex="0"]')).toHaveCount(1);

  await page.locator('.viewer .picture-button').click();
  const full = page.locator('dialog.full');
  await expect(full).toBeVisible();
  await expect(full.locator('.bar-name')).toHaveText('New page, dark');
  await page.keyboard.press('ArrowRight');
  await expect(full.locator('.bar-name')).toHaveText('On a phone');
  await page.keyboard.press('Escape');
  await expect(full).toBeHidden();
  await expect(page.locator(viewer)).toHaveText('On a phone');
  expect(await page.evaluate(() => document.activeElement?.tagName)).not.toBe('BODY');
});

test('saves a file under its own name', async ({page}) => {
  await openResult(page, JOB.report);
  await page.locator('[data-item=dl_pdf]').click();
  const [download] = await Promise.all([
    page.waitForEvent('download'),
    page.locator('.viewer .bar').getByRole('button', {name: 'Download'}).click(),
  ]);
  expect(download.suggestedFilename()).toBe('checkout-report.pdf');
  expect(readFileSync(await download.path()).subarray(0, 4).toString()).toBe('%PDF');
});

test('a check leads to its evidence', async ({page}) => {
  await openResult(page, JOB.ready);
  const checks = page.getByTestId('result-checks');
  await expect(checks.locator('summary')).toContainText('4 passed');
  await checks.locator('summary').click();
  await checks.getByRole('button', {name: 'On a phone'}).click();
  await expect(page.locator(viewer)).toHaveText('On a phone');
  await expect(page.locator('.viewer')).toBeInViewport({ratio: 0.5});
});

test('a long task opens cut, and whole on demand', async ({page}) => {
  await openResult(page, JOB.report);
  const task = page.getByTestId('result-task');
  await expect(task.locator('.task-text')).not.toBeEmpty();
  const height = async () => (await task.locator('.excerpt-body').boundingBox())!.height;
  const cut = await height();
  await task.getByRole('button', {name: 'Show the whole task'}).click();
  await expect.poll(height).toBeGreaterThan(cut);
  await task.getByRole('button', {name: 'Show less'}).click();
  await expect.poll(height).toBe(cut);
  // A task that fits offers nothing more.
  await openResult(page, JOB.problem);
  await expect(task.locator('.task-text')).toBeVisible();
  await expect(task.getByRole('button')).toHaveCount(0);
});

test('the summary starts above the files, and opens whole in its place', async ({page}) => {
  await openResult(page, JOB.ready);
  const summary = page.getByTestId('result-summary');
  await expect(summary).toContainText('The three PDF order forms are gone.');
  await expect(summary).not.toContainText('Prices come from');
  await summary.getByRole('button', {name: 'Show the whole summary'}).click();
  await expect(summary.locator('li')).toHaveCount(3);
  await expect(page.getByText('The membership page now leads')).toHaveCount(1);
  await summary.getByRole('button', {name: 'Show less'}).click();
  await expect(summary.locator('li')).toHaveCount(0);
  // A summary that is all there offers nothing more.
  await openResult(page, JOB.report);
  await expect(summary).toContainText('Making that field optional is the first thing to do.');
  await expect(summary.getByRole('button')).toHaveCount(0);
});

test('a phone\'s screen is shown as wide as the phone, whatever its density', async ({page}) => {
  await openResult(page, JOB.done);
  await page.locator('[data-item=ev_phone]').click();
  const picture = page.locator('.viewer .picture img');
  await expect.poll(() => picture.evaluate((img: HTMLImageElement) => img.naturalWidth)).toBe(780);
  expect((await picture.boundingBox())!.width).toBe(390);
  // In full screen as well; a click there shows every pixel.
  await page.locator('.viewer .picture-button').click();
  const full = page.locator('dialog.full .picture img');
  await expect.poll(async () => (await full.boundingBox())!.width).toBe(390);
  await full.click();
  await expect.poll(async () => (await full.boundingBox())!.width).toBe(780);
});

test('what stands against the result stays in sight while the feedback is written', async ({page}) => {
  const scrolled = () => page.locator('.scroll').evaluate((el) => el.scrollTop);
  await openResult(page, JOB.problem);
  await expect(page.locator('.viewer .picture img')).toBeVisible();
  const button = page.getByTestId('review-request-changes').getByRole('button');
  // By keyboard, and by a mouse of its own: `click()` scrolls before it clicks.
  await button.focus();
  expect(await scrolled()).toBe(0);
  await button.blur();
  const box = (await button.boundingBox())!;
  const [x, y] = [box.x + box.width / 2, box.y + box.height / 2];
  // The app's page transition takes the clicks until it ends.
  await expect.poll(() => page.evaluate(([x, y]) => !!document.elementFromPoint(x, y)?.closest('button'), [x, y])).toBe(true);
  await page.mouse.click(x, y);
  await expect(page.locator('.feedback textarea')).toBeFocused();
  await page.keyboard.type('Please add the gift card.');
  expect(await scrolled()).toBe(0);
  await expect(page.getByTestId('result-verdict')).toBeInViewport({ratio: 1});
});

test('there is no heading for next steps where the page has none to offer', async ({page}) => {
  await openResult(page, JOB.words);
  await expect(page.getByTestId('result-details')).toBeVisible();
  await expect(page.getByRole('heading', {name: 'Next steps'})).toHaveCount(0);
  await openResult(page, JOB.ready);
  await expect(page.getByRole('heading', {name: 'Next steps'})).toHaveCount(1);
});

test('the decision is in reach from the start and rests below the next steps', async ({page}) => {
  await openResult(page, JOB.ready);
  const approve = page.getByTestId('review-approve').getByRole('button');
  await expect(approve).toBeInViewport({ratio: 1});
  await expect(page.locator('#result-next')).not.toBeInViewport();
  await page.locator('.scroll').evaluate((element) => element.scrollTo(0, 9999));
  await expect(page.locator('#result-next')).toBeInViewport({ratio: 1});
  const [dock, last] = await Promise.all(
    [page.locator('.dock'), page.getByTestId('result-details')].map((l) => l.boundingBox()),
  );
  expect(dock!.y).toBeGreaterThanOrEqual(last!.y + last!.height);
});

test('approves in two clicks and goes on to the next job', async ({page}) => {
  await openResult(page, JOB.ready);
  const button = page.getByTestId('review-approve').getByRole('button');
  // A double click is one click: it only asks.
  await button.dblclick();
  await expect(button.locator('.labels > :not(.unused)')).toHaveText('Click again to approve');
  expect((await fixtureState(page)).calls).not.toContain(`POST /api/jobs/${JOB.ready}/approve`);
  await page.waitForTimeout(700);
  await button.click();
  await expect(page.locator('.message')).toContainText('Approved');
  await expect(button).toHaveCount(0);
  // Said once, in the bar: a toast would lie over the next job's buttons.
  await expect(page.getByText('Job approved')).toHaveCount(0);
  await expect(page.getByTestId('review-next').getByRole('button')).toBeFocused();
  // The result stays readable, and the next one is a click away.
  await expect(page.locator('.viewer .picture img')).toBeVisible();
  await page.getByTestId('review-next').getByRole('button').click();
  await expect(page).toHaveURL(new RegExp(`job=${JOB.report}`));
  await expect(page.locator('.title')).toContainText('membership checkout');
  await expect(page.locator('.message')).toHaveCount(0);
  await expect(page.locator('.title')).toBeFocused();
  await page.goBack();
  await expect(page).toHaveURL(new RegExp(`job=${JOB.ready}`));
  await expect(page.locator('.title')).toContainText('membership page');
});

test('sends a job back with what should change', async ({page}) => {
  await openResult(page, JOB.problem);
  await page.getByTestId('review-request-changes').getByRole('button').click();
  const field = page.locator('.feedback textarea');
  await expect(field).toBeFocused();
  await page.keyboard.press('Escape');
  await expect(field).toHaveCount(0);
  await expect(page.getByTestId('review-request-changes').getByRole('button')).toBeFocused();
  await page.keyboard.press('Enter');
  await field.fill('Fit the gift card on one page.');
  await page.locator('.feedback').getByRole('button', {name: 'Send to the agent'}).click();
  await expect(page.locator('.message')).toBeVisible();
  expect((await fixtureState(page)).resumes[0].feedback).toBe('Fit the gift card on one page.');
  await expect(page.getByTestId('review-approve')).toHaveCount(0);
  await expect(page.getByTestId('result-verdict')).toContainText('Fit the gift card on one page.');
  await expect(page.getByTestId('result-verdict')).toHaveAttribute('data-state', 'pause');
});

test('a second round shows its own files, not the ones kept from the first', async ({page}) => {
  await openResult(page, JOB.report);
  await page.locator('[data-item=dl_report]').click();
  await expect(page.locator('.viewer .page')).toContainText('phone number');
  await page.getByTestId('review-request-changes').getByRole('button').click();
  await page.locator('.feedback textarea').fill('Shorter, please.');
  await page.locator('.feedback').getByRole('button', {name: 'Send to the agent'}).click();
  await expect(page.locator('.sent')).toHaveText('Shorter, please.');
  await expect(page.locator('.verdict-title')).toContainText('Sent back');

  await page.request.post('/__e2e/next-round', {data: {job: JOB.report, files: {dl_report: 'notes.md'}}});
  await page.getByRole('button', {name: 'Refresh'}).click();
  await expect(page.getByTestId('review-approve')).toBeVisible();
  await expect(page.locator('.sent')).toHaveCount(0);
  await expect(page.locator('.message')).toHaveCount(0);
  await page.locator('[data-item=dl_report]').click();
  await expect(page.locator('.viewer .page')).not.toContainText('phone number');
});

test('an open page keeps up with the job it sent back', async ({page}) => {
  await openResult(page, JOB.report);
  await page.getByTestId('review-request-changes').getByRole('button').click();
  await page.locator('.feedback textarea').fill('Shorter, please.');
  await page.locator('.feedback').getByRole('button', {name: 'Send to the agent'}).click();
  // Queued is not paused: nobody has to press anything.
  const badge = page.locator('.byline app-badge');
  await expect(badge).toHaveText('Waiting for an agent');
  await expect(page.getByTestId('review-restart')).toHaveCount(0);
  await expect(badge).toHaveText('Processing', {timeout: 14_000});

  await page.request.post('/__e2e/next-round', {data: {job: JOB.report, files: {dl_report: 'notes.md'}}});
  await expect(page.getByTestId('review-approve')).toBeVisible({timeout: 14_000});
  await expect(page.locator('.message')).toHaveCount(0);
  await expect(page.locator('.sent')).toHaveCount(0);
});

test('a decision answered late stays off the job opened meanwhile', async ({page}) => {
  let answer = () => {};
  const held = new Promise<void>((resolve) => (answer = resolve));
  await page.route(`**/api/jobs/${JOB.ready}/approve`, async (route) => {
    await held;
    await route.continue();
  });
  await openResult(page, JOB.ready);
  const button = page.getByTestId('review-approve').getByRole('button');
  await approve(page);
  await page.getByRole('button', {name: 'Next job'}).click();
  await expect(page.locator('.title')).toContainText('membership checkout');
  await expect(button).toBeEnabled();
  const queue = page.waitForResponse((response) => response.url().includes('status=pending_review'));
  answer();
  await queue;
  await expect(page.locator('.message')).toHaveCount(0);
  await expect(button).toBeEnabled();
});

test('opens as a whole, with the decision the job waits for', async ({page}) => {
  await page.route(`**/api/jobs/${JOB.vm}/frozen`, async (route) => {
    await new Promise((resolve) => setTimeout(resolve, 600));
    await route.continue();
  });
  const seen = page.waitForResponse((response) => response.url().endsWith(`${JOB.vm}/result`));
  const opened = openResult(page, JOB.vm);
  await seen;
  await expect(page.locator('.dock')).toHaveCount(0);
  await expect(page.locator('.verdict')).toHaveCount(0);
  await opened;
  await expect(page.getByTestId('review-vm-upgrade')).toBeVisible();
});

test('says so when a file cannot be saved', async ({page}) => {
  await page.route('**/result/items/dl_pdf/content*', (route) => route.fulfill({status: 503}));
  await openResult(page, JOB.report);
  await page.locator('[data-item=dl_pdf]').click();
  await page.locator('.viewer .bar').getByRole('button', {name: 'Download'}).click();
  await expect(page.locator('app-toast-container')).toContainText('could not be loaded');
});

test('a picture that cannot be decoded says so', async ({page}) => {
  await page.route('**/result/items/ev_light/content*', (route) =>
    route.fulfill({contentType: 'image/png', body: 'not a picture'}),
  );
  await openResult(page, JOB.ready);
  await expect(page.locator('.viewer .note')).toContainText('cannot be shown');
});

test('after a decision the page is back at the verdict', async ({page}) => {
  await openResult(page, JOB.problem);
  await expect(page.locator('.viewer .picture img')).toBeVisible();
  await page.locator('.scroll').evaluate((element) => element.scrollTo(0, 9999));
  const button = page.getByTestId('review-approve').getByRole('button');
  const before = (await button.boundingBox())!;
  const [x, y] = [before.x + before.width / 2, before.y + before.height / 2];
  // The app's page transition covers the page at first, and `click()` would
  // scroll about to get past it.
  await expect
    .poll(() => page.evaluate(([x, y]) => !!document.elementFromPoint(x, y)?.closest('button'), [x, y]))
    .toBe(true);
  await page.mouse.click(x, y);
  await expect(button.locator('.labels > :not(.unused)')).toHaveText('Click again to approve');
  expect(await button.boundingBox()).toEqual(before);
  await page.waitForTimeout(700);
  await button.click();
  await expect(page.locator('.verdict-title')).toBeInViewport();
});

test('keeps the decision when the result cannot be loaded, and recommends another try', async ({page}) => {
  await openResult(page, JOB.failing);
  const verdict = page.locator('.verdict');
  await expect(verdict).toContainText('could not be loaded');
  await expect(page.getByTestId('review-approve')).toContainText('Approve anyway');
  const retry = page.getByTestId('result-retry').getByRole('button');
  await retry.press('Enter');
  await expect(verdict).toContainText('That did not work either.');
  await expect(retry).toBeFocused();
});

test('an open pull request is named before anyone approves, and so is a refusal', async ({page}) => {
  await page.route('**/api/users/me/capabilities', (route) =>
    route.fulfill({json: {is_admin: false, grants: {complete_unmerged_pr: false}, catalog: {}, features: {}}}),
  );
  let state = 'open';
  await page.route(`**/api/jobs/${JOB.ready}/pull-request`, async (route) => {
    const answer = await route.fetch();
    await route.fulfill({response: answer, json: {...(await answer.json()), state}});
  });
  await page.route(`**/api/jobs/${JOB.ready}/approve`, (route) =>
    route.fulfill({status: 403, json: {detail: 'This job cannot be completed yet: pull request #42 is open, not merged.'}}),
  );
  await openResult(page, JOB.ready);
  const note = page.getByTestId('review-merge-first');
  await expect(note).toContainText('Merge pull request #42 before you approve.');
  await expect(note.getByRole('button', {name: 'Open it'})).toBeVisible();
  await approve(page);
  await expect(page.locator('.message')).toContainText('pull request #42 is open, not merged');
  await expect(page.locator('app-toast-container')).not.toContainText('pull request');
  await expect(page.locator('.message')).toBeFocused();

  // Merged in another tab: coming back is enough.
  state = 'merged';
  await page.evaluate(() => document.dispatchEvent(new Event('visibilitychange')));
  await expect(note).toHaveCount(0);
});

test('keeps what was being written while another job is open', async ({page}) => {
  await openResult(page, JOB.report);
  await page.getByTestId('review-request-changes').getByRole('button').click();
  const field = page.locator('.feedback textarea');
  await field.fill('Shorter, and');
  await page.getByRole('button', {name: 'Next job'}).click();
  await expect(page.locator('.title')).toContainText('gift option');
  await expect(field).toHaveCount(0);
  await page.getByRole('button', {name: 'Previous job'}).click();
  await expect(field).toHaveValue('Shorter, and');
});

test('the stops that are not results offer their own way on', async ({page}) => {
  await openResult(page, JOB.pause);
  await expect(page.getByTestId('review-phase-boundary')).toBeVisible();
  await page.locator('.dock').getByRole('button', {name: 'Approve and continue'}).click();
  await expect(page.locator('.message')).toHaveText('The agent continues.');
  await openResult(page, JOB.vm);
  await expect(page.getByTestId('review-vm-upgrade')).toContainText('sudo apt-get install -y ffmpeg');
  await expect(page.getByTestId('review-approve')).toHaveCount(0);
});

test('a job that failed says why', async ({page}) => {
  await openResult(page, JOB.failed);
  const verdict = page.locator('.verdict');
  await expect(verdict).toHaveAttribute('data-state', 'problem');
  await expect(verdict.locator('.verdict-title')).toHaveText('The job failed before it handed anything in');
  await expect(page.getByTestId('result-reason')).toContainText('cannot be used as the auxiliary model');
  await expect(page.getByText('This job did not report a result.')).toHaveCount(0);
});

test('a job that stopped can go on from its page', async ({page}) => {
  await openResult(page, JOB.failed);
  const dock = page.locator('.dock');
  await expect(dock.getByRole('button', {name: 'Give feedback'})).toBeVisible();
  await expect(dock).toContainText('with the same settings');
  await expect(page.getByTestId('review-approve')).toHaveCount(0);
  await dock.getByTestId('review-restart').click();
  await expect(dock).toContainText('The agent continues.');
  await expect(page.getByTestId('review-restart')).toHaveCount(0);
  // Why it stopped is old news once it is on its way again.
  await expect(page.getByTestId('result-reason')).toHaveCount(0);
  await openResult(page, JOB.working);
  await expect(page.getByTestId('review-restart')).toHaveCount(0);
});

test('a job cancelled after a phase goes on with feedback, and offers nothing else', async ({page}) => {
  let cancelled = true;
  await page.route(`**/api/jobs/${JOB.pause}`, async (route) => {
    const answer = await route.fetch();
    const job = await answer.json();
    await route.fulfill({
      response: answer,
      json: cancelled ? {...job, status: 'cancelled', freeze_data: JSON.stringify({freeze_type: 'phase_boundary'})} : job,
    });
  });
  await openResult(page, JOB.pause);
  const dock = page.locator('.dock');
  await expect(dock).toContainText('Give feedback to let it go on.');
  await expect(dock.getByRole('button')).toHaveText(['Give feedback']);
  await dock.getByRole('button', {name: 'Give feedback'}).click();
  await page.locator('.feedback textarea').fill('Go on with the second phase.');
  cancelled = false;
  await page.locator('.feedback').getByRole('button', {name: 'Send to the agent'}).click();
  await expect(page.locator('.message')).toHaveText('Sent. The agent continues with your feedback.');
  expect((await fixtureState(page)).resumes).toEqual([{feedback: 'Go on with the second phase.'}]);
});

test('says where a knowledge note and a pull request are', async ({page}) => {
  const elsewhere = {status: 'not_checked', media_type: null, byte_size: null, file_count: null, preview: null, required: true};
  await page.route(`**/api/jobs/${JOB.ready}/result`, async (route) => {
    const answer = await route.fetch();
    await route.fulfill({
      response: answer,
      json: {
        ...(await answer.json()),
        evidence: [],
        deliverables: [
          {...elsewhere, id: 'dl_kb', path: 'kb:decision-log', name: 'decision-log', type: 'note', reason: 'knowledge_note'},
          {...elsewhere, id: 'dl_pr', path: 'pr:Acme/WidgetShop', name: 'Acme/WidgetShop', type: 'pull_request', reason: 'pull_request'},
        ],
      },
    });
  });
  await openResult(page, JOB.ready);
  const note = page.locator('.viewer .note');
  await page.locator('[data-item=dl_kb]').click();
  await expect(note).toContainText('decision-log is a knowledge note');
  await page.locator('[data-item=dl_pr]').click();
  await expect(note).toContainText('Open it under Next steps.');
  await expect(note.getByRole('button')).toHaveCount(0);
});

test('files that are not saved are given up only by someone who was asked', async ({page}) => {
  await page.route(`**/api/jobs/${JOB.failed}`, async (route) => {
    const answer = await route.fetch();
    await route.fulfill({
      response: answer,
      json: {
        ...(await answer.json()),
        workspace_lifecycle: {
          state: 'unsaved',
          reason_code: 'snapshot_failed',
          next_retry_at: '2026-12-22T14:00:00Z',
          kept_until: '2026-12-29T13:00:00Z',
        },
      },
    });
  });
  const sent: unknown[] = [];
  await page.route(`**/api/jobs/${JOB.failed}/resume`, (route) => {
    const body = route.request().postDataJSON();
    sent.push(body);
    return body.discard_unsaved_files
      ? route.fulfill({json: {status: 'paused', job_id: JOB.failed}})
      : route.fulfill({status: 409, json: {detail: {code: 'workspace_files_not_saved', message: 'fixture'}}});
  });
  await openResult(page, JOB.failed);
  await expect(page.getByTestId('result-files-unsaved')).toContainText('Files not saved');

  const again = page.getByTestId('review-restart').getByRole('button');
  await again.click();
  const question = page.getByRole('dialog');
  await expect(question).toContainText('The files of this job are not saved yet');
  await question.getByRole('button', {name: 'Wait'}).click();
  await expect(question).toHaveCount(0);
  await expect(page.locator('.message')).toHaveCount(0);
  await expect(again).toBeFocused();
  expect(sent).toEqual([{}]);

  await again.click();
  await question.getByRole('button', {name: 'Resume without these files'}).click();
  await expect(page.locator('.message')).toHaveText('The agent continues.');
  expect(sent).toEqual([{}, {}, {discard_unsaved_files: true}]);
});

test('an agent that could not do the task says so once, and its links save files', async ({page}) => {
  await page.route(`**/api/jobs/${JOB.ready}/frozen`, (route) =>
    route.fulfill({json: {freeze_type: 'job_complete', task_status: 'could_not_do'}}),
  );
  await page.route(`**/api/jobs/${JOB.ready}/result`, async (route) => {
    const answer = await route.fetch();
    await route.fulfill({
      response: answer,
      json: {...(await answer.json()), summary: 'There is no shell. See [the notes](output/notes.md).'},
    });
  });
  // `**`: the path in the query has a slash, which `*` does not match.
  await page.route(`**/api/jobs/${JOB.ready}/repo/file?**`, (route) =>
    route.fulfill({json: {path: 'output/notes.md', content: '# Notes', encoding: 'utf-8', size: 7}}),
  );
  await openResult(page, JOB.ready);
  await expect(page.getByTestId('result-verdict')).toHaveAttribute('data-state', 'problem');
  await expect(page.getByText('The agent says it could not do the task')).toHaveCount(1);

  const saved = page.waitForEvent('download');
  await page.getByTestId('result-summary').getByRole('button', {name: 'the notes'}).click();
  expect((await saved).suggestedFilename()).toBe('notes.md');
});

test('a project viewer reads everything and decides nothing', async ({page}) => {
  await openResult(page, JOB.ready, {role: 'viewer'});
  await expect(page.locator('.viewer .picture img')).toBeVisible();
  await expect(page.getByTestId('review-viewer-hint')).toBeVisible();
  await expect(page.locator('.dock').getByRole('button')).toHaveCount(0);
});

test('a finished job keeps its result, reached from the jobs list', async ({page}) => {
  await page.goto('/jobs');
  await page.getByRole('row', {name: /opening hours/}).getByRole('button', {name: 'View result'}).click();
  await expect(page).toHaveURL(new RegExp(`job=${JOB.done}`));
  await expect(page.getByTestId('result-verdict')).toContainText('no known problems');
  await expect(page.locator('.dock')).toHaveCount(0);
  await expect(page.locator('.viewer .picture img')).toBeVisible();
});

test('a failed job is reached from the jobs list, and its task can start over', async ({page}) => {
  // The lists of the New Job form, which opens without them.
  await page.route(
    /\/api\/(resources|expert-defaults|experts\/|persistent\/tool-groups|datasources\/eligible|projects\/[^/]+\/workspace-defaults)/,
    (route) => route.fulfill({status: 404, json: {detail: 'Not part of this test.'}}),
  );
  await page.goto('/jobs');
  await page.getByRole('row', {name: /night tour/}).getByRole('button', {name: 'More actions'}).click();
  await page.getByRole('menuitem', {name: 'View result'}).click();
  await expect(page).toHaveURL(new RegExp(`job=${JOB.failed}`));
  await expect(page.getByTestId('result-reason').locator('code')).toHaveText('night-owl-2');
  await page.getByTestId('review-start-over').getByRole('button').click();
  await expect(page).toHaveURL(/\/jobs\/new\?project=/);
  await expect(page.locator('textarea').first()).toHaveValue(/joined each night tour/);
});

test('full screen uses the whole phone and says which file it is', async ({page}) => {
  await page.setViewportSize({width: 360, height: 740});
  await openResult(page, JOB.ready);
  await page.locator('.viewer .bar').getByRole('button', {name: 'View full screen'}).click();
  const full = page.locator('dialog.full');
  await expect(full.locator('.bar-position')).toHaveText('4 of 9');
  const [bar, stage] = await Promise.all([full.locator('.bar'), full.locator('.stage')].map((part) => part.boundingBox()));
  expect(Math.round(bar!.height + stage!.height)).toBe(740);
  // The name is there in full.
  const cut = (element: HTMLElement) => [element.scrollWidth - element.clientWidth, element.scrollHeight - element.clientHeight];
  expect(await full.locator('.bar-name').evaluate(cut)).toEqual([0, 0]);
  expect(bar!.height).toBeLessThan(60);
});

test('a phone says as well that continuing keeps the settings', async ({page}) => {
  await page.setViewportSize({width: 360, height: 740});
  await openResult(page, JOB.failed);
  await expect(page.locator('.dock-note')).toBeVisible();
  await expect(page.locator('.dock-note')).toContainText('with the same settings');
});

test('nothing that takes the focus hides behind the open bar', async ({page}) => {
  await page.setViewportSize({width: 1280, height: 720});
  await openResult(page, JOB.ready);
  await page.getByTestId('review-request-changes').getByRole('button').click();
  await page.locator('.title').focus();
  const hidden: string[] = [];
  for (let step = 0; step < 25; step += 1) {
    await page.keyboard.press('Tab');
    const name = await page.evaluate(() => {
      const [active, dock] = [document.activeElement!, document.querySelector('.dock')!];
      if (dock.contains(active) || !document.querySelector('.result')!.contains(active)) return null;
      const [a, b] = [active.getBoundingClientRect(), dock.getBoundingClientRect()];
      return a.bottom > b.top + 1 && a.top < b.bottom ? active.textContent!.trim() || active.getAttribute('aria-label') : null;
    });
    if (name) hidden.push(name);
  }
  expect(hidden).toEqual([]);
  // A window too low for both: the bar no longer lies over the page.
  await page.setViewportSize({width: 640, height: 400});
  await expect(page.locator('.dock')).toHaveCSS('position', 'static');
});

test('the list of waiting jobs works by keyboard', async ({page}) => {
  await openResult(page, JOB.ready);
  const queue = page.getByTestId('review-queue').getByRole('button');
  await expect(queue).toHaveAttribute('aria-haspopup', 'menu');
  await expect(queue).toHaveAttribute('aria-expanded', 'false');
  await queue.press('Enter');
  await expect(queue).toHaveAttribute('aria-expanded', 'true');
  const items = page.getByRole('menuitem');
  await expect(items.first()).toBeFocused();
  await expect(items.first()).toHaveCSS('outline-style', 'solid');
  await page.keyboard.press('Escape');
  await expect(items).toHaveCount(0);
  await expect(queue).toBeFocused();

  await page.keyboard.press('Enter');
  await page.keyboard.press('ArrowDown');
  await page.keyboard.press('Enter');
  await expect(page).toHaveURL(new RegExp(`job=${JOB.report}`));
  await expect(items).toHaveCount(0);
  await expect(queue).toBeFocused();
});

test('says which job is open, and when an agent hands in again', async ({page}) => {
  await openResult(page, JOB.ready);
  await expect(page).toHaveTitle('Redesign the membership page · Cockpit');
  const said = page.getByTestId('review-announcement');
  await expect(said).toBeEmpty();
  await page.getByRole('button', {name: 'Next job'}).click();
  await expect(said).toContainText('membership checkout');
  await expect(page).toHaveTitle(/membership checkout · Cockpit/);

  await page.getByTestId('review-request-changes').getByRole('button').click();
  await page.locator('.feedback textarea').fill('Shorter, please.');
  await page.locator('.feedback').getByRole('button', {name: 'Send to the agent'}).click();
  await expect(page.getByTestId('review-next').getByRole('button')).toBeFocused();
  await page.request.post('/__e2e/next-round', {data: {job: JOB.report, files: {}}});
  // The button that had the focus is gone, once the page has seen the new round.
  await expect(page.locator('.title')).toBeFocused({timeout: 14_000});
  await expect(said).toContainText('Ready for review');
  await page.goto('/jobs');
  await expect(page).toHaveTitle('Cockpit');
});

for (const theme of ['travertine', 'senate'] as const) {
  test(`${theme}: the states and the points to fix are readable, and the focus is seen`, async ({page}) => {
    await openResult(page, JOB.working, {theme});
    expect(await contrast(page, '.byline app-badge')).toBeGreaterThanOrEqual(4.5);
    await openResult(page, JOB.failed, {theme});
    expect(await contrast(page, '.byline app-badge')).toBeGreaterThanOrEqual(4.5);
    await openResult(page, JOB.done, {theme});
    expect(await contrast(page, '.byline app-badge')).toBeGreaterThanOrEqual(4.5);
    await openResult(page, JOB.problem, {theme});
    expect(await contrast(page, '.findings strong[data-blocking]')).toBeGreaterThanOrEqual(4.5);
    const button = page.getByTestId('review-approve').getByRole('button');
    await page.getByTestId('review-request-changes').getByRole('button').focus();
    await page.keyboard.press('Tab');
    await expect(button).toBeFocused();
    await expect(button).toHaveCSS('outline-style', 'solid');
    await expect(button).toHaveCSS('outline-width', '2px');
  });
}
