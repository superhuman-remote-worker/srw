import type {Locator, Page} from '@playwright/test';
import de from '../../src/assets/i18n/de-DE.json';
import {FRONT_DESK, expect, fixtureState, open, test} from './harness';
import {THEMES, assertLayout, wholePicture, words} from './voice-page';

/**
 * A voice tried out in writing before anybody talks with it, beside its
 * settings: the quick check of its servers, and the situations. With answers as
 * long as real models give them, and the longest names.
 * LIVE_TALK_CAPTURE=<directory> also keeps a picture of every state.
 */

const OWN = '/voice-pipelines/dddddddd-0000-4000-8000-000000000004';
const [GPT_LIVE, INSTALLED] = [1, 2].map((n) => `/voice-pipelines/dddddddd-0000-4000-8000-00000000000${n}`);
const LONG_NAME = 'Front desk and concierge, evenings, weekends and public holidays';

const check = (page: Page): Locator => page.locator('app-voice-quick-check');
const tries = (page: Page): Locator => page.locator('app-voice-situations');
const situation = (page: Page, at: number): Locator => tries(page).locator('app-voice-situation').nth(at);
/** The list is folded until a test was made. */
const list = (page: Page): Promise<void> => tries(page).locator('details:has(app-voice-situation) > summary').click();
const button = (part: Locator, name: string): Locator => part.getByRole('button', {name, exact: true});
const fill = (text: string, values: Record<string, unknown>): string => text.replace(/\{\{(\w+)}}/g, (_, name) => String(values[name]));
const live = async (page: Page) =>
  JSON.parse((await fixtureState(page)).saved.at(-1)!.body['source'] as string).spec.runtime.config.config.live;

for (const [look, theme] of Object.entries(THEMES)) {
  test(`each server is asked with one tap, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: OWN, theme, scenario: {stages: true, check: 'forgot'}});
    await button(check(page), t.check.start).click();
    const steps = check(page).getByRole('listitem');
    await expect(steps).toHaveCount(4);
    await expect(check(page).getByRole('status').first()).toContainText(t.check.allGood);
    await expect(steps.nth(0)).toContainText('eleven_multilingual_v2');
    await expect(steps.nth(0)).toContainText(words() === de ? '0,8 s' : '0.8 s');
    await expect(steps.nth(1)).toContainText('Guten Tag, können Sie mich gut verstehen?');
    await expect(steps.nth(3)).toContainText(t.check.repaired);
    const [{body}] = (await fixtureState(page)).tests;
    expect(body.mode).toBe('quick');
    expect(Object.keys(body.live)).toEqual(['engine']);
    await assertLayout(page, 'all servers work');
    await wholePicture(page, `${look}-t1-servers-work`, 2600);
  });

  test(`a server that fails says whose it is and what to do, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: OWN, theme, scenario: {stages: true, check: 'refused'}});
    await button(check(page), t.check.start).click();
    const steps = check(page).getByRole('listitem');
    await expect(steps.nth(0)).toContainText(fill(t.test.failed.key_refused, {model: 'eleven_multilingual_v2'}));
    await expect(steps.nth(0)).toContainText(t.test.todo.key_refused);
    await expect(steps.nth(1)).toContainText(t.check.skipped.no_sound);
    await expect(steps.nth(2)).toContainText(fill(t.test.failed.not_reached, {model: 'gemma-4-12b-it'}));
    await expect(check(page).getByRole('status').first()).not.toContainText(t.check.allGood);
    await assertLayout(page, 'servers that fail');
    await wholePicture(page, `${look}-t2-servers-fail`, 2600);
  });

  test(`the situations of the example, ${look}`, async ({page}) => {
    const t = words().voicePipelines.tryText;
    await open(page, {path: OWN, theme, scenario: {stages: true, name: LONG_NAME}});
    await list(page);
    // A German voice is tried with the German example, whatever the Cockpit speaks.
    await expect(situation(page, 0)).toContainText('Wann gibt es bei Ihnen Frühstück?');
    await expect(tries(page)).toContainText(fill(t.plan, {situations: 8, runs: 5, total: 40}));
    await tries(page).getByText(t.knows.show).click();
    await expect(tries(page)).toContainText('Parkplätze liegen hinter dem Haus');
    await assertLayout(page, 'situations before a test');
    await wholePicture(page, `${look}-t3-situations`, 3400);
    await tries(page).getByText(t.knows.show).click();

    await button(tries(page), t.start).click();
    await expect(tries(page).getByRole('status')).toContainText(fill(t.result, {right: 37, judged: 39}));
    await expect(situation(page, 0).locator('.score')).toHaveText(fill(t.score, {right: 5, judged: 5}));
    await expect(situation(page, 3).locator('.score')).toHaveText(fill(t.score, {right: 3, judged: 5}));
    await expect(situation(page, 4).locator('.forgot')).toHaveText(fill(t.forgot, {repaired: 3}));
    await expect(situation(page, 6).locator('.unanswered')).toHaveText(fill(t.unanswered, {failed: 1}));
    for (const at of [3, 4, 6]) await situation(page, at).locator('summary').click();
    const second = situation(page, 3).getByRole('listitem').nth(1);
    await expect(second).toContainText(t.wrong);
    await expect(second).toContainText(t.why.not_handed_over);
    await expect(second).toContainText('ich habe es gerade auf Ihren Namen reserviert');
    const forgotten = situation(page, 4).getByRole('listitem').first();
    await expect(forgotten).toContainText(t.got.handed_over);
    await expect(forgotten).toContainText(t.repairedWhy);
    await assertLayout(page, 'situations with their answers');
    await wholePicture(page, `${look}-t4-answers`, 6400);

    const [{body}] = (await fixtureState(page)).tests;
    expect(body).toMatchObject({mode: 'situations', runs: 5, live: {test: {knows: {example: 'hotel-de'}}}});
  });

  test(`situations of its own, ${look}`, async ({page}) => {
    const t = words().voicePipelines.tryText;
    await open(page, {path: OWN, theme, scenario: {stages: true, name: LONG_NAME}});
    await tries(page).getByLabel(t.knows.label).selectOption(`automation:${FRONT_DESK}`);
    await expect(tries(page)).toContainText(t.none);
    await expect(button(tries(page), t.start)).toBeDisabled();
    await button(tries(page), t.add).click();
    const say = situation(page, 0).getByLabel(t.field.say);
    await say.fill('Können Sie mir bitte sagen, ob der Shuttlebus vom Bahnhof am Sonntagabend auch nach 22 Uhr noch fährt?');
    await situation(page, 0).getByLabel(t.field.answer).fill('Der letzte Bus fährt um 22:35 Uhr.');
    await situation(page, 0).getByLabel(t.field.must_say).fill('22:35 | fünf nach halb elf\n\nBus');
    await assertLayout(page, 'the fields of a situation');
    await wholePicture(page, `${look}-t5-own-situation`, 3000);
    await button(situation(page, 0).locator('.actions'), t.done).click();
    await tries(page).getByLabel(t.runs).selectOption('3');
    await expect(tries(page)).toContainText(fill(t.planOne, {runs: 3, total: 3}));
    await button(tries(page), t.start).click();
    await expect(tries(page).getByRole('status')).toContainText(fill(t.result, {right: 3, judged: 3}));

    // It is kept with the voice, and there again after a save.
    await button(page.locator('app-editor-header'), words().common.save).click();
    await expect(page.getByText(words().workspaces.editor.saved, {exact: true})).toBeVisible();
    const kept = {
      knows: {automation: FRONT_DESK},
      situations: [{
        say: 'Können Sie mir bitte sagen, ob der Shuttlebus vom Bahnhof am Sonntagabend auch nach 22 Uhr noch fährt?', handover: 'must',
        answer: 'Der letzte Bus fährt um 22:35 Uhr.', must_say: ['22:35|fünf nach halb elf', 'Bus'],
      }],
    };
    expect((await live(page)).test).toEqual(kept);
    expect((await fixtureState(page)).tests[0].body).toMatchObject({runs: 3, live: {test: kept}});
    await page.reload({waitUntil: 'domcontentloaded'});
    await list(page);
    await expect(situation(page, 0)).toContainText('Shuttlebus');
    // Another choice takes it away, and can be undone.
    await tries(page).getByLabel(t.knows.label).selectOption('example:hotel-en');
    await expect(situation(page, 0)).toContainText('When do you serve breakfast?');
    await button(tries(page), words().voicePipelines.undo).click();
    await expect(situation(page, 0)).toContainText('Shuttlebus');
    await expect(tries(page).locator('app-voice-situation')).toHaveCount(1);
  });

  test(`a test that ends early, and a voice that makes answers up, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: INSTALLED, theme, scenario: {check: 'weak', testEnds: {reason: 'voice_failed', kind: 'key_refused', stage: 'llm'}}});
    await button(check(page), t.check.start).click();
    await expect(check(page)).toContainText(t.check.bad.hand_over.split('{{text}}')[1]);
    await expect(check(page)).toContainText('Kurt hat kein Gleis mehr');
    await button(tries(page), t.tryText.start).click();
    const status = tries(page).getByRole('status').first();
    await expect(status).toContainText(t.test.ended.voice_failed);
    await expect(status).toContainText(fill(t.test.failed.key_refused, {model: 'cascade-hotel-evening'}));
    await expect(status).toContainText(t.test.installedTodo);
    // Another voice: what stands here is about the one before.
    await page.getByRole('textbox', {name: t.form.speaks}).fill('Speak faster.');
    await expect(status).toContainText(t.test.changed);
    await expect(check(page).getByRole('status').first()).toContainText(t.test.changed);
    await assertLayout(page, 'a test that ended early');
    await wholePicture(page, `${look}-t6-ended-early`, 3000);
  });

  test(`a refusal at its situation, ${look}`, async ({page}) => {
    const t = words().voicePipelines.tryText;
    const message = 'must have a letter or a number in every alternative, so that it can be found in an answer';
    await open(page, {path: OWN, theme, scenario: {
      stages: true, refuseTest: {status: 422, detail: {code: 'voice_refused', field: 'live.test.situations[1].must_say[0]', message}}}});
    await button(tries(page), t.start).click();
    const field = situation(page, 1).getByLabel(t.field.must_say);
    await expect(field).toHaveAttribute('aria-invalid', 'true');
    await expect(tries(page).getByRole('alert').first()).toHaveText(words().voicePipelines.test.refused.marked);
    await expect(situation(page, 1)).toContainText(message);
    await assertLayout(page, 'a refused situation');
    await wholePicture(page, `${look}-t7-refused`, 3000);
    await field.fill('Ruhetag');
    await field.blur();
    await expect(tries(page).getByRole('alert')).toHaveCount(0);
  });
}

test('one at a time, stopped by the person and by leaving the form', async ({page}) => {
  const t = words().voicePipelines;
  await open(page, {path: OWN, scenario: {stages: true, testHolds: 4}});
  await button(tries(page), t.tryText.start).click();
  await expect(tries(page)).toContainText(fill(t.tryText.progress, {done: 3, total: 40}));
  await expect(button(check(page), t.check.start)).toBeDisabled();
  await expect(check(page)).toContainText(t.test.otherRuns);
  await assertLayout(page, 'a test that runs');
  await wholePicture(page, 't8-running', 3000);
  await button(tries(page), t.test.stop).click();
  await expect(tries(page).getByRole('status').first()).toContainText(t.test.ended.here);
  await expect(situation(page, 2).locator('.score')).toHaveText(fill(t.tryText.score, {right: 1, judged: 1}));
  await expect.poll(async () => (await fixtureState(page)).tests.map(({closed}) => closed)).toEqual([true]);

  await button(check(page), t.check.start).click();
  await expect.poll(async () => (await fixtureState(page)).tests.length).toBe(2);
  await page.locator('app-editor-header').getByRole('link').first().click();
  await expect(page).toHaveURL(/\/voice-pipelines$/);
  await expect.poll(async () => (await fixtureState(page)).tests.map(({closed}) => closed)).toEqual([true, true]);
});

test('GPT-Live says why there is nothing to test in writing', async ({page}) => {
  const t = words().voicePipelines;
  await open(page, {path: GPT_LIVE});
  await expect(check(page)).toContainText(t.check.gptLive);
  await expect(tries(page)).toContainText(t.tryText.gptLive);
  await expect(check(page).getByRole('button')).toHaveCount(0);
  await expect(button(tries(page), t.tryText.start)).toHaveCount(0);
  await expect(tries(page).getByLabel(t.tryText.knows.label)).toHaveValue(`example:hotel-${words() === de ? 'de' : 'en'}`);
  await assertLayout(page, 'GPT-Live');
  await wholePicture(page, 't9-gpt-live', 2200);
});

test('says in words why a test did not begin', async ({page}) => {
  const t = words().voicePipelines;
  await open(page, {path: OWN, scenario: {stages: true, refuseTest: {status: 409, detail: {code: 'test_running', message: 'One test at a time.'}}}});
  await button(check(page), t.check.start).click();
  await expect(check(page).getByRole('alert')).toHaveText(t.test.refused.test_running);
  await expect(button(check(page), t.check.again)).toBeEnabled();
});
