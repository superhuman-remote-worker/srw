import type {Locator, Page} from '@playwright/test';
import {expect, fixtureState, open, test} from './harness';
import {THEMES, assertLayout, wholePicture, words} from './voice-page';

/**
 * The voice of the installation and its backup in Admin → Models → Defaults,
 * and sharing a stored voice, which it takes to stand there.
 */

const FIRST = 'dddddddd-0000-4000-8000-000000000001';
const expertId = (n: number) => `eeeeeeee-0000-4000-8000-00000000000${n}`;

const saved = async (page: Page) => (await fixtureState(page)).saved.map(({request, body}) => [request, body]);
/** Its page scrolls inside the shell; the two rows stand in the middle of it. */
const row = (page: Page, kind: 'live_voice' | 'live_voice_fallback'): Locator =>
  page.getByRole('group', {name: words().admin.providers.defaults.kind[kind], exact: true});
async function rows(page: Page): Promise<Locator> {
  const part = page.locator('app-default-voices');
  await expect(part.getByRole('combobox')).toHaveCount(2);
  await part.scrollIntoViewIfNeeded();
  return part;
}

for (const [look, theme] of Object.entries(THEMES)) {
  test(`the voices of the installation, ${look}`, async ({page}) => {
    const t = words().admin.providers.defaults;
    await open(page, {path: '/admin/models?tab=defaults', theme, scenario: {admin: true, defaultVoices: 'set'}});
    const part = await rows(page);
    const first = part.getByRole('combobox', {name: t.kind.live_voice, exact: true});
    const backup = part.getByRole('combobox', {name: t.kind.live_voice_fallback, exact: true});
    await expect(first).toHaveValue(`expert:${expertId(3)}`);
    await expect(backup).toHaveValue('model:gpt-live-1.1');
    await expect(part.getByTestId('backup-helped')).toContainText('12');
    await expect(part.locator('.line')).toHaveCount(3);
    await expect(part.locator('.line').first()).toContainText(t.voices.lines.never);
    await expect(part.locator('[data-helps="start"]')).toContainText(t.voices.lines.startWhy);
    expect(await first.locator('optgroup').evaluateAll((groups) => groups.map((group) => [
      (group as HTMLOptGroupElement).label, group.children.length, [...group.children].every((option) => (option as HTMLOptionElement).disabled),
    ]))).toEqual([
      [t.voices.group.shared, 1, false], [t.voices.group.installed, 2, false], [t.voices.group.gptLive, 1, false], [t.voices.group.private, 3, true],
    ]);
    await part.locator('summary').click();
    await assertLayout(page, 'both are set');
    await wholePicture(page, `${look}-d1-set`, 2600);

    await backup.selectOption(`expert:${expertId(3)}`);
    await expect(part.getByTestId('same-voice')).toBeVisible();
    await first.selectOption('model:cascade-not-reachable');
    await expect(part.getByText("Model 'cascade-not-reachable' is disabled; enable it first")).toBeVisible();
    await expect(first, 'a refused choice goes back').toHaveValue(`expert:${expertId(3)}`);
    await assertLayout(page, 'the same twice, and one refused');
    await wholePicture(page, `${look}-d2-same-and-refused`, 2600);

    await backup.selectOption('');
    await expect(part.locator('.lines')).toHaveCount(0);
    expect(await saved(page)).toEqual([
      ['PUT /api/admin/providers/defaults/live_voice_fallback', {expert: expertId(3)}],
      ['PUT /api/admin/providers/defaults/live_voice', {model: 'cascade-not-reachable'}],
      ['PUT /api/admin/providers/defaults/live_voice_fallback', {model: ''}],
    ]);
  });

  test(`a voice of the installation that cannot speak, ${look}`, async ({page}) => {
    const t = words().admin.providers.defaults;
    await open(page, {path: '/admin/models?tab=defaults', theme, scenario: {admin: true, defaultVoices: 'broken'}});
    const part = await rows(page);
    await expect(part.locator('.bad')).toHaveCount(2);
    await expect(part.locator('.lines')).toContainText(t.voices.lines.nowhere);
    await expect(part.getByRole('combobox').first()).toHaveValue(`expert:${expertId(1)}`);
    await assertLayout(page, 'neither can speak');
    await wholePicture(page, `${look}-d3-broken`, 2600);
  });

  test(`each of the two is checked at its row, ${look}`, async ({page}) => {
    const [t, d] = [words().voicePipelines, words().admin.providers.defaults];
    await open(page, {path: '/admin/models?tab=defaults', theme, scenario: {admin: true, defaultVoices: 'pipelines', check: 'weak'}});
    const part = await rows(page);
    const [first, backup] = [row(page, 'live_voice'), row(page, 'live_voice_fallback')];
    for (const check of [first, backup]) {
      await check.getByRole('button', {name: t.check.title, exact: true}).click();
      await expect(check.getByRole('button', {name: t.check.again, exact: true})).toBeEnabled();
    }
    await expect(first.getByRole('listitem'), 'only what is wrong').toHaveCount(2);
    await expect(backup.getByRole('listitem').last()).toContainText(t.check.bad.hand_over.split('{{text}}')[1]);
    await expect(part).not.toContainText(t.check.bad.situations);
    const [one, other] = (await fixtureState(page)).tests.map(({body}) => body);
    expect(one).toEqual({mode: 'quick', live: {engine: {model: 'cascade-hotel-evening'}}});
    // Somebody else's, as it is stored, with its text.
    expect(other.live).toMatchObject({prompt: 'Speak slowly.', engine: {llm: {model: 'gemma-4-12b-it', top_k: 40}, tts: {settings: {speed: 0.95}}}});
    await assertLayout(page, 'both checked, and wrong');
    await wholePicture(page, `${look}-d8-checked`, 2800);

    await part.getByRole('combobox', {name: d.kind.live_voice, exact: true}).selectOption('model:gpt-live-1.1');
    await expect(first).toHaveText(t.check.gptLive);
    await expect(first.getByRole('button')).toHaveCount(0);
    await expect(backup.getByRole('listitem'), 'the other row keeps what it found').toHaveCount(2);
  });

  test(`a voice of the installation that works, ${look}`, async ({page}) => {
    const t = words().voicePipelines.check;
    await open(page, {path: '/admin/models?tab=defaults', theme, scenario: {admin: true, defaultVoices: 'pipelines', check: 'good'}});
    await rows(page);
    const backup = row(page, 'live_voice_fallback');
    await backup.getByRole('button', {name: t.title, exact: true}).click();
    await expect(backup.getByRole('status')).toContainText(t.allGood);
    await expect(backup.getByRole('listitem')).toHaveCount(0);
    await assertLayout(page, 'the backup works');
    await wholePicture(page, `${look}-d9-works`, 2600);
  });

  test(`an admin shares a voice and makes it the backup, ${look}`, async ({page}) => {
    const [t, d] = [words().voicePipelines, words().admin.providers.defaults];
    await open(page, {path: '/admin/models?tab=defaults', theme, scenario: {admin: true, defaultVoices: 'none'}});
    const part = await rows(page);
    await expect(part.locator('.lines')).toHaveCount(0);
    await part.locator('summary').click();
    await part.getByRole('link', {name: 'Calm evening voice'}).click();
    await expect(page).toHaveURL(`/voice-pipelines/${FIRST}`);
    const share = page.getByRole('switch');
    await expect(share).not.toBeChecked();
    await page.getByText(t.sharing.label, {exact: true}).click();
    await expect(share).toBeChecked();
    await expect(share).toBeEnabled();
    // Sharing raised the version; the save must not take that for somebody else's change.
    await page.getByLabel(t.form.name).fill('Evening');
    await page.getByRole('button', {name: words().common.save, exact: true}).click();
    await expect(page.getByText(words().workspaces.editor.saved, {exact: true})).toBeVisible();
    await assertLayout(page, 'a shared voice');
    await wholePicture(page, `${look}-d4-shared`);
    const changes = await saved(page);
    expect(changes[0]).toEqual([`PUT /api/experts/${expertId(1)}`, {is_global: true}]);
    expect(changes.map(([request]) => request)).toEqual([`PUT /api/experts/${expertId(1)}`, 'POST /api/manifests/apply']);

    await page.goBack();
    const backup = (await rows(page)).getByRole('combobox', {name: d.kind.live_voice_fallback, exact: true});
    await backup.selectOption({label: 'Evening'});
    await expect(page.locator('app-default-voices .line')).toHaveCount(3);

    await page.goForward();
    await expect(share).toBeChecked();
    await page.getByText(t.sharing.label, {exact: true}).click();
    await expect(page.locator('app-voice-sharing [role="alert"]')).toBeVisible();
    await expect(page.locator('app-voice-sharing li')).toHaveCount(3);
    await expect(page.locator('app-voice-sharing li').last()).toContainText(d.kind.live_voice_fallback);
    await expect(share, 'a refused change goes back').toBeChecked();
    await assertLayout(page, 'the sharing cannot be taken back');
    await wholePicture(page, `${look}-d5-still-used`);
  });

  test(`a shared voice for people who are no admins, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: `/voice-pipelines/${FIRST}`, theme, scenario: {sharedVoice: 'own'}});
    await expect(page.getByText(t.editor.sharedByMe)).toBeVisible();
    await expect(page.getByRole('switch')).toBeEnabled();
    await expect(page.getByLabel(t.form.name)).toBeDisabled();
    await assertLayout(page, 'the own voice, shared');
    await wholePicture(page, `${look}-d6-own-shared`);

    await open(page, {path: '/voice-pipelines', theme, scenario: {sharedVoice: 'other'}});
    await expect(page.locator('tbody tr').first()).toContainText(t.list.shared);
    await expect(page.locator('tbody tr').first()).toContainText(words().workspaces.scope.someone);
    await assertLayout(page, 'the list with a shared voice');
    await wholePicture(page, `${look}-d7-list`, 900);
    await page.getByRole('button', {name: 'Calm evening voice'}).click();
    await expect(page.getByText(t.editor.notEditable)).toBeVisible();
    await expect(page.getByRole('switch')).toHaveCount(0);
  });
}

test('one check at a time, and it stops when another voice is chosen', async ({page}) => {
  const [t, d] = [words().voicePipelines, words().admin.providers.defaults];
  await open(page, {path: '/admin/models?tab=defaults', scenario: {admin: true, defaultVoices: 'pipelines', testHolds: 3}});
  const part = await rows(page);
  const [first, backup] = [row(page, 'live_voice'), row(page, 'live_voice_fallback')];
  await first.getByRole('button', {name: t.check.title, exact: true}).click();
  await expect(first).toContainText(`${t.check.step.answer} · 3/4`);
  await expect(backup.getByRole('button', {name: t.check.title, exact: true})).toBeDisabled();
  await expect(backup).toContainText(t.test.otherRuns);
  await assertLayout(page, 'a check that runs');
  await wholePicture(page, 'd10-running', 2600);
  await part.getByRole('combobox', {name: d.kind.live_voice, exact: true}).selectOption('model:cascade-bakery');
  await expect.poll(async () => (await fixtureState(page)).tests.map(({closed}) => closed)).toEqual([true]);
  await expect(backup.getByRole('button', {name: t.check.title, exact: true})).toBeEnabled();
  await expect(first.getByRole('status')).toBeEmpty();
});
