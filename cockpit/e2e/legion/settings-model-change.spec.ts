import {type Locator, type Page} from '@playwright/test';

import {expect, open, settingsButton, test} from './harness';

/**
 * A model change in the forms (`InferenceReset`): the settings pinned for the
 * old model's family go back to the new model's defaults, one line says how
 * many, and Undo returns them. The unit specs cover the rules; the wiring
 * between the form's parts only exists in the built app.
 */
const LONG = 'openrouter/deepseek/deepseek-v4.1-flash-20261104:free';
const effort = (options: string[]) => ({method: 'effort_enum', default: 'high', options});

const EXPERT = {
  id: 'tuned', name: 'tuned', display_name: 'Tuned developer', description: 'Tuned for one model',
  icon: 'code', color: '#4b6bfb', tags: ['worker'], source: 'user', storage_kind: 'db', expert_type: 'worker',
};
const AUTHORED = {llm: {model: 'claude-opus-5-5', temperature: 0.2, top_k: 7}};
const MATRIX = {default: {temperature: 0}, 'claude-opus-5-5': {temperature: 1}, 'deepseek-v4.1-flash': {temperature: 0.6}};

async function answers(page: Page): Promise<void> {
  const json = (path: string | RegExp, body: unknown) =>
    page.route(typeof path === 'string' ? `**/api/${path}` : path, (route) =>
      route.request().method() === 'GET' ? route.fulfill({json: body}) : route.fallback());
  await json('models*', {
    groups: [{group: 'Fixture', provider: 'fixture', configured: true, models: ['claude-opus-5-5', LONG]}],
    auxiliary_models: [], vision_models: [], whisper_models: [], tts_models: [], embedding_models: [],
    search_models: [], fetch_models: [], configured_providers: ['fixture'],
    reasoning_by_model: {
      'claude-opus-5-5': effort(['low', 'medium', 'high', 'xhigh', 'max']), [LONG]: effort(['low', 'medium', 'high']),
    },
  });
  await json(/\/api\/experts(\?.*)?$/, [EXPERT]);
  await json(/\/api\/expert-defaults(\?.*)?$/, {
    defaults: {worker: {effective: {id: 'tuned'}, source: 'user'}, session: {effective: null, source: null}},
  });
  await json(/\/api\/experts\/tuned(\?.*)?$/, {
    ...EXPERT, instructions: null, settings_matrix: MATRIX,
    config: {llm: {reasoning_level: 'high', ...AUTHORED.llm}},
  });
  await json(/\/api\/experts\/(worker|session)_base(\?.*)?$/, {
    ...EXPERT, id: 'base', settings_matrix: MATRIX, config: {llm: {temperature: 0, reasoning_level: 'high'}},
  });
  for (const read of ['export', 'source']) {
    await json(`experts/tuned/${read}`, {...EXPERT, config: AUTHORED, prompts: {}});
  }
}

/** The bodies of the requests a form sends to `path`; `reply` is the answer. */
async function sentTo(page: Page, path: RegExp, status: number, reply: object): Promise<Record<string, any>[]> {
  const bodies: Record<string, any>[] = [];
  await page.route(path, (route) => {
    if (route.request().method() === 'GET') return route.fallback();
    bodies.push(route.request().postDataJSON());
    return route.fulfill({status, json: reply});
  });
  return bodies;
}

/** Open the section `select` is in, when it is closed, and choose the model. */
async function chooseModel(section: Locator, value: string): Promise<void> {
  const select = section.locator('select').filter({has: section.page().locator(`option[value="${LONG}"]`)}).first();
  if (!(await select.isVisible())) await section.getByRole('button').first().click();
  await select.selectOption(value);
}

const notice = (page: Page) => page.getByTestId('inference-reset');
const german = (page: Page) => page.evaluate(() => navigator.language.startsWith('de'));

async function expectNotice(page: Page, count: number): Promise<void> {
  const one = count === 1;
  await expect(notice(page)).toContainText((await german(page))
    ? `${count} ${one ? 'Einstellung' : 'Einstellungen'} für ${LONG} zurückgesetzt.`
    : `${count} ${one ? 'setting' : 'settings'} reset for ${LONG}.`);
  // The longest model name wraps inside the screen.
  const box = (await notice(page).boundingBox())!;
  expect(box.x + box.width).toBeLessThanOrEqual(page.viewportSize()!.width);
  expect(await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)).toBeLessThanOrEqual(1);
}

test("New Job: the Expert's own values go with its model, and come back with it or with Undo", async ({page}) => {
  await answers(page);
  const jobs = await sentTo(page, /\/api\/jobs$/, 400, {detail: 'fixture'});
  const llm = () => jobs.at(-1)?.expert.inline.runtime.config.config.llm;
  await open(page, {path: '/jobs/new'});
  const settings = page.locator('app-agent-settings app-expander').first();
  await expect(settings).toContainText('claude-opus-5-5');
  await page.getByTestId('job-task').fill('Check the numbers');
  const create = page.getByTestId('job-composer').getByRole('button').last();

  await chooseModel(settings, LONG);
  await expectNotice(page, 2);
  await create.click();
  await expect.poll(llm).toEqual({model: LONG});

  await notice(page).getByRole('button').click();
  await expect(notice(page)).toHaveCount(0);
  await create.click();
  await expect.poll(llm).toEqual({model: LONG, temperature: 0.2, top_k: 7});
  await chooseModel(settings, 'claude-opus-5-5');
  await expect(notice(page)).toHaveCount(0);
});

test('Session settings: a pinned temperature goes with the model, and Undo sends it again', async ({page}) => {
  await answers(page);
  await page.route('**/api/persistent/threads/*/resolved-config', (route) => route.fulfill({
    json: {config: {agent: {llm: {model: 'claude-opus-5-5', temperature: 0.3, reasoning_level: 'max'}}}},
  }));
  const updates = await sentTo(page, /\/api\/persistent\/threads\/[^/]+\/config$/, 200, {status: 'ok', effective: 'next_turn'});
  await open(page, {path: '/sessions/00000005-0000-4000-8000-000000000008'});
  await settingsButton(page).click();
  // Wait for the resolved config, which says what is pinned.
  await expect(page.locator('app-settings-pane app-advanced-accordion')).toBeAttached();
  await chooseModel(page.locator('app-settings-pane app-model-group'), LONG);
  await expectNotice(page, 2);
  await expect.poll(() => updates).toEqual([{config_override: {llm: {model: LONG}}}]);

  await notice(page).getByRole('button').click();
  await expect(notice(page)).toHaveCount(0);
  // The level is sent as the user asked, though the model does not offer it.
  await expect.poll(() => updates.at(-1)).toEqual({config_override: {llm: {temperature: 0.3, reasoning_level: 'max'}}});
});

test('Expert editor: a model of another family is saved without the old values', async ({page}) => {
  await answers(page);
  const saves = await sentTo(page, /\/api\/experts\/tuned$/, 400, {detail: 'fixture'});
  await open(page, {path: '/experts/tuned/edit'});
  const section = page.locator('app-expander').filter({has: page.locator('app-inference-reset-notice')});
  await chooseModel(section, LONG);
  await expectNotice(page, 2);
  await page.locator('app-editor-header').getByRole('button').last().click();
  await expect.poll(() => saves.at(-1)?.config.llm).toEqual({model: LONG});
});
