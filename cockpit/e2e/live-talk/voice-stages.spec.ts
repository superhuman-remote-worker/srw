import type {Locator, Page} from '@playwright/test';
import de from '../../src/assets/i18n/de-DE.json';
import {expect, fixtureState, open, test} from './harness';
import {THEMES, assertLayout, wholePicture, words} from './voice-page';

/**
 * A voice of three models of a person's choice, on the page "Voice pipelines":
 * at the sizes and in the languages it must hold, with the longest names.
 * LIVE_TALK_CAPTURE=<directory> also keeps a picture of every state.
 */

const OWN = '/voice-pipelines/dddddddd-0000-4000-8000-000000000004';
const [GEMMA, QWEN] = ['gemma-4-12b-it', 'qwen-3.8-27b'];

const stage = (page: Page, name: 'stt' | 'llm' | 'tts'): Locator =>
  page.locator('app-voice-stage').filter({has: page.getByRole('heading', {name: words().voicePipelines.stage[name].title, exact: true})});
const model = (page: Page, name: 'stt' | 'llm' | 'tts'): Locator =>
  stage(page, name).getByRole('combobox', {name: words().voicePipelines.stage.model});
const save = (page: Page): Promise<void> => page.getByRole('button', {name: words().common.save, exact: true}).click();
/** Opens every closed part, for a picture of all there is. */
async function openAll(page: Page): Promise<void> {
  const closed = page.locator('app-voice-stages .expander-trigger[aria-expanded=false]');
  for (let left = await closed.count(); left; left--) {
    await closed.first().click();
    await expect(closed).toHaveCount(left - 1);
  }
}
const live = async (page: Page) =>
  JSON.parse((await fixtureState(page)).saved.at(-1)!.body['source'] as string).spec.runtime.config.config.live;
const fill = (text: string, values: Record<string, string>): string => text.replace(/\{\{(\w+)}}/g, (_, name) => values[name]);

for (const [look, theme] of Object.entries(THEMES)) {
  test(`put together from three models, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: '/voice-pipelines/new', theme});
    await page.getByRole('button', {name: t.kind.pipeline.title}).click();
    await expect(page.getByRole('radio', {name: t.kind.pipeline.source.stages})).toBeChecked();
    await page.getByLabel(t.form.name).fill('Reception, evenings');
    await save(page);
    await expect(page.getByText(t.problem.required)).toHaveCount(3);
    await expect(model(page, 'stt'), 'the cursor goes to what is missing').toBeFocused();
    await assertLayout(page, 'three models to choose');
    await wholePicture(page, `${look}-s1-nothing-chosen`, 2000);

    await model(page, 'stt').selectOption('scribe_v3');
    await model(page, 'llm').selectOption(GEMMA);
    await model(page, 'tts').selectOption('eleven_v4_turbo');
    await expect(page.getByText(t.problem.required)).toHaveCount(0);
    await stage(page, 'llm').locator('summary').click();
    const temperature = stage(page, 'llm').getByLabel(t.setting.llm.temperature.label);
    await expect(temperature).toHaveValue('');
    await expect(temperature).toHaveAttribute('placeholder', words() === de ? 'Nicht gesetzt (0,3)' : 'Not set (0.3)');
    await temperature.fill('0.5');
    await stage(page, 'stt').getByLabel(t.setting.stt.keyterms.label).fill('Beispielhof\n\nSeestraße');
    const voice = stage(page, 'tts').getByRole('combobox', {name: t.voices.label, exact: true});
    await voice.selectOption({index: 2});
    await expect(stage(page, 'tts')).toContainText(t.voices.consent);
    await openAll(page);
    const checking = page.locator('app-voice-setting').filter({hasText: t.setting.talk.checking_phrases.label});
    await checking.getByRole('button', {name: t.setting.talk.checking_phrases.nothing}).click();
    await expect(checking.getByRole('button', {name: t.setting.reset})).toBeVisible();
    await expect(checking.locator('textarea')).toHaveAttribute('placeholder', t.setting.talk.checking_phrases.nothing);
    await assertLayout(page, 'every setting');
    await wholePicture(page, `${look}-s2-every-setting`, 4200);

    await save(page);
    await expect(page).toHaveURL(/\/voice-pipelines\/dddddddd-/);
    expect(await live(page)).toEqual({engine: {
      language: words() === de ? 'de' : 'en',
      checking_phrases: [],
      stt: {model: 'scribe_v3', settings: {keyterms: ['Beispielhof', 'Seestraße']}},
      llm: {model: GEMMA, temperature: 0.5},
      tts: {
        model: 'eleven_v4_turbo', voice: '7Rk2pXaLmQ9vBcTn4sWd',
        voice_label: 'Alma - Warm, Slow and Attentive Hotel Receptionist for Evenings, Weekends and Public Holidays — british · female',
      },
    }});
  });

  test(`a stored one, with another model and back, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: OWN, theme, scenario: {stages: true}});
    const voice = stage(page, 'tts').getByRole('combobox', {name: t.voices.label, exact: true});
    await expect(voice).toHaveValue('7Rk2pXaLmQ9vBcTn4sWd');
    await expect(stage(page, 'tts')).toContainText(fill(t.stage.notSent, {names: t.setting.tts.clone_strength.label}));

    await model(page, 'llm').selectOption(QWEN);
    const notice = stage(page, 'llm').locator('.notice');
    await expect(notice).toContainText(fill(t.stage.reset, {n: '3', model: 'Gemma 4 12B Instruct (quantised, for conversations on the phone)'}));
    await expect(stage(page, 'llm').getByLabel(t.setting.llm.temperature.label)).toHaveValue('');
    await assertLayout(page, 'another model');
    await wholePicture(page, `${look}-s3-another-model`, 2900);
    await notice.getByRole('button', {name: t.undo}).click();
    await expect(notice).toHaveCount(0);
    await expect(model(page, 'llm')).toHaveValue(GEMMA);
    await expect(stage(page, 'llm').getByLabel(t.setting.llm.temperature.label)).toHaveValue('0.4');

    // Changed, saved, and read again.
    await model(page, 'stt').selectOption('gpt-transcribe');
    await save(page);
    await expect(page.getByText(words().workspaces.editor.saved, {exact: true})).toBeVisible();
    const stored = await live(page);
    expect(stored.engine.stt).toEqual({model: 'gpt-transcribe'});
    expect(stored.engine.llm).toEqual({model: GEMMA, temperature: 0.4, top_p: 0.9, top_k: 40});
    await page.reload({waitUntil: 'domcontentloaded'});
    await expect(model(page, 'stt')).toHaveValue('gpt-transcribe');
    await expect(model(page, 'llm')).toHaveValue(GEMMA);
  });

  test(`from an installed voice, and texts without room, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: '/voice-pipelines/new', theme});
    await page.getByRole('button', {name: t.kind.pipeline.title}).click();
    await page.getByLabel(t.form.name).fill('Reception, evenings');
    await page.getByRole('combobox', {name: t.from.label}).selectOption('cascade-hotel-evening');
    const copied = page.locator('app-voice-stages .notice').first();
    await expect(copied).toContainText(fill(t.from.done, {name: 'Evening voice of the Grand Hotel'}));
    await expect(model(page, 'stt')).toHaveValue('faster-whisper-large-v3-turbo');
    await expect(stage(page, 'tts').getByLabel(t.setting.tts.speed.label)).toHaveValue('0.95');

    await page.getByRole('textbox', {name: t.form.speaks}).fill('Speak slowly. '.repeat(3400));
    const warning = page.getByText(fill(t.room.split('{{needed}}')[0], {})).first();
    await expect(warning).toBeVisible();
    await assertLayout(page, 'texts without room');
    await wholePicture(page, `${look}-s4-copied-without-room`, 2900);
    await copied.getByRole('button', {name: t.undo}).click();
    await expect(model(page, 'stt')).toHaveValue('');
    await expect(warning).toHaveCount(0);
  });

  test(`a refusal at its field, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    const message = "live.engine.llm.top_k: must be 0 or more, and the model 'gemma-4-12b-it' of this installation takes no more than 100";
    await open(page, {path: OWN, theme, scenario: {stages: true, refuseSave: {status: 422, detail: {code: 'SchemaInvalid', message, path: '/spec'}}}});
    const topK = stage(page, 'llm').getByLabel(t.setting.llm.top_k.label);
    await expect(topK, 'closed until somebody opens it').toBeHidden();
    await save(page);
    await expect(topK, 'the cursor goes to what was refused, in a part that was closed').toBeFocused();
    await expect(stage(page, 'llm')).toContainText(message.replace('live.engine.llm.top_k: ', ''));
    await stage(page, 'tts').getByLabel(t.setting.tts.speed.label).fill('9');
    await assertLayout(page, 'a refused setting');
    await wholePicture(page, `${look}-s5-refused`, 2900);
    // Changed: the refusal is about what stood there before.
    await topK.fill('50');
    await expect(stage(page, 'llm')).not.toContainText('takes no more than 100');
    // A number outside its range is not sent at all.
    const {saved} = await fixtureState(page);
    await save(page);
    await expect(stage(page, 'tts').getByLabel(t.setting.tts.speed.label)).toBeFocused();
    expect((await fixtureState(page)).saved).toHaveLength(saved.length);
  });
}

for (const [ownVoices, starts] of [['no', 'installed'], ['unknown', 'installed'], ['none', 'installed']] as const) {
  test(`says first that nothing here speaks with it (${ownVoices})`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: '/voice-pipelines/new', scenario: {ownVoices}});
    await page.getByRole('button', {name: t.kind.pipeline.title}).click();
    await expect(page.getByRole('radio', {name: t.kind.pipeline.source[starts]})).toBeChecked();
    await page.getByRole('radio', {name: t.kind.pipeline.source.stages}).click();
    await expect(page.getByText(t.own[ownVoices])).toBeVisible();
    await assertLayout(page, `own voices: ${ownVoices}`);
    await wholePicture(page, `light-s6-own-${ownVoices}`, 1900);
  });
}

test('a voice by its name, where no list can be read', async ({page}) => {
  const t = words().voicePipelines;
  await open(page, {path: OWN, scenario: {stages: true, voiceList: false}});
  await expect(stage(page, 'tts')).toContainText(t.voices.failed);
  const name = stage(page, 'tts').getByRole('textbox', {name: t.voices.label, exact: true});
  await expect(name).toHaveValue('7Rk2pXaLmQ9vBcTn4sWd');
  await assertLayout(page, 'a voice by its name');
  await wholePicture(page, 'light-s7-voice-by-name', 2700);
});

test('the list says what each voice is made of', async ({page}) => {
  await open(page, {path: '/voice-pipelines', scenario: {stages: true}});
  await expect(page.locator('tbody tr')).toHaveCount(4);
  await assertLayout(page, 'the list with a voice of three models');
  await wholePicture(page, 'light-s8-list', 900);
});
