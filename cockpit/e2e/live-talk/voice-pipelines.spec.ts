import type {Page} from '@playwright/test';
import de from '../../src/assets/i18n/de-DE.json';
import en from '../../src/assets/i18n/en.json';
import {FRONT_DESK, PIPELINE_MODEL, expect, fixtureState, open, picture, test} from './harness';

/**
 * The page "Voice pipelines", and "Voice" and "Workspace" on a live
 * automation's form, at the sizes and in the languages they must hold, with
 * the longest names.
 * LIVE_TALK_CAPTURE=<directory> also keeps a picture of every state.
 */

const THEMES = {light: 'travertine', dark: 'senate'} as const;
const FIRST = 'dddddddd-0000-4000-8000-000000000001';
const HOUSE = 'dddddddd-0000-4000-8000-000000000003';
const words = (): typeof en => (test.info().project.use.locale === 'de-DE' ? de : en);

/** Everything a person reads or presses is on the screen and whole. */
async function assertLayout(page: Page, state: string): Promise<void> {
  const viewport = page.viewportSize()!;
  const found = await page.evaluate(() => {
    const root = document.querySelector('.route-content')!;
    const scrolls = (element: Element | null): boolean =>
      !!element && element !== root && (getComputedStyle(element).overflowX === 'auto' || scrolls(element.parentElement));
    const parts = [...root.querySelectorAll('button, a, input, textarea, select, label, h1, h2, p, td, li, small, [role="alert"]')]
      .filter((element) => element.getClientRects().length > 0 && !scrolls(element));
    const name = (element: Element) => (element.textContent?.trim() || element.getAttribute('aria-label') || element.id).slice(0, 60);
    return {
      sideways: document.documentElement.scrollWidth - innerWidth,
      outside: parts.filter((element) => {
        const {left, right} = element.getBoundingClientRect();
        return left < -0.5 || right > innerWidth + 0.5;
      }).map(name),
      cut: parts.filter((element) => !element.matches('input, textarea, select, button, label')
        && element.scrollWidth > element.clientWidth + 1 && getComputedStyle(element).display !== 'inline').map(name),
    };
  });
  const at = `${state} at ${viewport.width}x${viewport.height}`;
  expect(found.sideways, `${at}: the page scrolls sideways`).toBeLessThanOrEqual(0);
  expect(found.outside, `${at}: outside the screen`).toEqual([]);
  expect(found.cut, `${at}: cut off`).toEqual([]);
}

/** A picture of the whole form: its page scrolls inside the shell. */
async function wholePicture(page: Page, name: string, height = 1500): Promise<void> {
  const size = page.viewportSize()!;
  await page.setViewportSize({width: size.width, height});
  await picture(page, name);
  await page.setViewportSize(size);
}

for (const [look, theme] of Object.entries(THEMES)) {
  test(`the voices, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: '/voice-pipelines', theme});
    await expect(page.locator('tbody tr')).toHaveCount(3);
    await assertLayout(page, 'the list');
    const tab = page.locator('.customize-tab.active');
    await expect(tab).toHaveText(words().nav.voicePipelines);
    await expect.poll(() => tab.evaluate((link) => {
      const [inner, outer] = [link, link.parentElement!].map((element) => element.getBoundingClientRect());
      return Math.max(outer.left - inner.left, inner.right - outer.right);
    }), 'what the bar hides of the tab the person is on').toBeLessThanOrEqual(1);
    await picture(page, `${look}-v1-list`);

    await page.getByRole('button', {name: 'Calm evening voice'}).click();
    await expect(page).toHaveURL(`/voice-pipelines/${FIRST}`);
    await expect(page.locator('app-voice-uses li')).toHaveCount(2);
    const about = page.locator('app-voice-text-field button');
    await about.click();
    await expect(page.getByText(t.form.speaksInfo)).toBeVisible();
    await assertLayout(page, 'a stored voice');
    await wholePicture(page, `${look}-v2-voice`);

    await page.getByRole('button', {name: words().common.delete, exact: true}).click();
    const dialog = page.getByRole('dialog');
    await expect(dialog.locator('li')).toHaveCount(2);
    await expect(dialog.getByRole('button', {name: words().common.delete})).toHaveCount(0);
    await picture(page, `${look}-v3-delete-in-use`);
  });

  test(`a new voice, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: '/voice-pipelines/new', theme, scenario: {noGateway: true}});
    const pipeline = page.getByRole('button', {name: t.kind.pipeline.title});
    await expect(pipeline).toBeDisabled();
    await expect(pipeline).toContainText(t.kind.pipeline.missing);
    await assertLayout(page, 'the question');
    await picture(page, `${look}-v4-ask-no-gateway`);

    await page.getByRole('button', {name: t.kind['gpt-live'].title}).click();
    const name = page.getByLabel(t.form.name);
    await expect(name).toBeVisible();
    await page.getByRole('button', {name: words().common.save, exact: true}).click();
    await expect(page.getByText(t.errors.name)).toBeVisible();
    await expect(name, 'the cursor goes to what is missing').toBeFocused();
    await assertLayout(page, 'a voice without a name');
    await wholePicture(page, `${look}-v5-new-without-name`);
    await name.fill('Nachtschicht: ruhig & freundlich');
    await page.getByRole('textbox', {name: t.form.speaks}).fill('Speak very quietly.');
    await page.getByRole('button', {name: words().common.save, exact: true}).click();
    await expect(page).toHaveURL(/\/voice-pipelines\/dddddddd-/);
    const {saved} = await fixtureState(page);
    expect(saved.map(({request}) => request)).toEqual(['POST /api/manifests/apply']);
    expect(JSON.parse(saved[0].body['source'] as string).spec.runtime.config.config).toEqual({
      driver: 'live', live: {prompt: 'Speak very quietly.', engine: {model: 'gpt-live-1.1'}},
    });
  });

  test(`a voice of the gateway, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: '/voice-pipelines/new', theme});
    const pipeline = page.getByRole('button', {name: t.kind.pipeline.title});
    await expect(pipeline).toContainText(t.kind.pipeline.later);
    await picture(page, `${look}-v10-ask`);
    await pipeline.click();
    await page.getByLabel(t.form.name).fill('Workshop, Saturdays');
    await expect(page.getByRole('combobox', {name: t.form.installed}), 'the only one there is').toHaveValue(PIPELINE_MODEL);
    await expect(page.getByText(t.kind.pipeline.later)).toBeVisible();
    await assertLayout(page, 'a voice of the gateway');
    await wholePicture(page, `${look}-v11-pipeline`, 1100);
    await page.getByRole('button', {name: words().common.save, exact: true}).click();
    await expect(page).toHaveURL(/\/voice-pipelines\/dddddddd-/);
    const {saved} = await fixtureState(page);
    expect(JSON.parse(saved[0].body['source'] as string).spec.runtime.config.config)
      .toEqual({driver: 'live', live: {engine: {model: PIPELINE_MODEL}}});
  });

  test(`the voice of a live automation, ${look}`, async ({page}) => {
    const t = words().automations.editor;
    const message = "This line runs at the voice gateway (cascade-hotel-evening). The voice 'voice-1' runs at OpenAI, which this line does not reach.";
    await open(page, {path: `/automations?automation=${FRONT_DESK}`, theme, scenario: {refuseSave: {status: 422, detail: {code: 'voice_refused', field: 'voice', message}}}});
    const voice = page.getByTestId('automation-voice').getByRole('combobox');
    await expect(voice).toBeVisible();
    await expect(page.getByTestId('automation-voice')).toContainText(t.voiceIfNone.replace('{{name}}', 'marin · gpt-live-1.1'));
    await page.getByRole('textbox', {name: t.voiceKnows}).fill('Breakfast ends at half past ten.');
    await page.locator('app-voice-text-field button').click();
    await assertLayout(page, 'the form');
    await wholePicture(page, `${look}-v6-automation`, 2000);

    await voice.selectOption({index: 1}); // The one with the longest name.
    await page.getByRole('button', {name: t.save, exact: true}).click();
    await expect(page.getByTestId('automation-voice-refusal')).toHaveText(message);
    await expect(voice, 'the cursor goes to what was refused').toBeFocused();
    await assertLayout(page, 'a refused voice');
    await picture(page, `${look}-v7-automation-refused`);
    const {saved} = await fixtureState(page);
    expect(saved.at(-1)!.body['job_shape']).toMatchObject({
      voice: 'eeeeeeee-0000-4000-8000-000000000001', voice_prompt: 'Breakfast ends at half past ten.',
    });
  });

  test(`the workspace of a live automation, ${look}`, async ({page}) => {
    const {automations: {new: create, editor: t}, agentSettings: {workspacePicker: w}} = words();
    const expert = 'Front desk and concierge of the Grand Hotel by the lake';
    const field = (label: string) => page.locator('label.field').filter({has: page.locator('> .field-label', {hasText: new RegExp(`^\\s*${label}\\s*$`)})});
    const workspace = page.getByRole('combobox', {name: w.label, exact: true});
    const wait = page.getByTestId('automation-workspace-wait');
    const shape = async () => (await fixtureState(page)).saved.at(-1)!.body['job_shape'] as Record<string, unknown>;

    await open(page, {theme});
    await page.getByRole('button', {name: create}).click();
    await field(t.name).getByRole('textbox').fill('Front desk, evenings');
    await field(t.expert).getByRole('combobox').selectOption({label: expert});
    await expect(workspace, 'a schedule keeps the default').toHaveValue('default');
    await expect(wait).toHaveCount(0);

    await field(t.trigger).getByRole('combobox').selectOption('live');
    await expect(workspace, 'what the expert recommends').toHaveValue('none');
    await expect(page.locator('app-workspace-picker')).toContainText(w.recommended.replace('{{expert}}', expert));
    await expect(wait).toHaveCount(0);
    await page.getByRole('checkbox', {name: 'Reception line'}).check();
    await field(t.prompt).getByRole('textbox').fill('Answer the guests.');
    await assertLayout(page, 'the recommended workspace');
    await wholePicture(page, `${look}-w1-recommended`, 2000);

    await workspace.selectOption('ref:Catalog/shared/container-full');
    await expect(wait).toHaveText(t.workspaceWait);
    await assertLayout(page, 'a workspace that has to start');
    await workspace.scrollIntoViewIfNeeded();
    await picture(page, `${look}-w2-container`);
    await workspace.selectOption('none');
    await expect(wait).toHaveCount(0);
    await page.getByRole('button', {name: t.create, exact: true}).click();
    await expect(page.locator('article.row')).toHaveCount(4);
    expect(await shape()).toHaveProperty('workspace', null);

    // One saved before without a workspace of its own: said, and not changed.
    await page.goto(`/automations?automation=${FRONT_DESK}`, {waitUntil: 'domcontentloaded'});
    await expect(workspace).toHaveValue('default');
    await expect(wait).toHaveText(t.workspaceWait);
    await assertLayout(page, 'a stored automation');
    await workspace.scrollIntoViewIfNeeded();
    await picture(page, `${look}-w3-stored`);
    await field(t.name).getByRole('textbox').fill('Front desk, nights');
    await page.getByRole('button', {name: t.save, exact: true}).click();
    await expect(page.locator('article.row')).toHaveCount(4);
    expect(await shape()).not.toHaveProperty('workspace');
  });
}

test('no voices yet, and a voice for everybody that only an admin changes', async ({page}) => {
  const t = words().voicePipelines;
  await open(page, {path: '/voice-pipelines', scenario: {noVoices: true}});
  await expect(page.getByText(t.list.empty)).toBeVisible();
  await assertLayout(page, 'an empty list');
  await picture(page, 'light-v8-empty');

  await open(page, {path: `/voice-pipelines/${HOUSE}`});
  await expect(page.getByText(t.editor.notEditable)).toBeVisible();
  await expect(page.getByRole('button', {name: words().common.save, exact: true})).toHaveCount(0);
  await expect(page.getByLabel(t.form.name)).toBeDisabled();
  await assertLayout(page, 'a voice to read');
  await wholePicture(page, 'light-v9-read-only', 1100);
});
