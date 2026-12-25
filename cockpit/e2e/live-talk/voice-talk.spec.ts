import type {Locator, Page} from '@playwright/test';
import de from '../../src/assets/i18n/de-DE.json';
import {DirectVoice, TEST_DELAY_S} from './direct-voice';
import {assertBar, bar, call, expect, fixtureState, gateway, gatewayTalk, inBar, microphones, open, person, test} from './harness';
import {THEMES, assertLayout, wholePicture, words} from './voice-page';

/**
 * Talking with a voice as it stands in its form, and how long its answers took:
 * at the sizes and in the languages the page must hold.
 * LIVE_TALK_CAPTURE=<directory> also keeps a picture of every state.
 */

const VOICE = (n: number) => `/voice-pipelines/dddddddd-0000-4000-8000-00000000000${n}`;
const part = (page: Page): Locator => page.locator('app-voice-talk-test');
const start = (page: Page): Locator => part(page).getByRole('button', {name: words().voicePipelines.talk.start});
const end = (page: Page): Locator => part(page).getByRole('button', {name: words().liveTalk.end, exact: true});
const fill = (text: string, values: Record<string, string>): string => text.replace(/\{\{(\w+)}}/g, (_, name) => values[name]);
/** A number as the page's language writes it. */
const written = (number: string): string => (words() === de ? number.replace('.', ',') : number);
const seconds = async (line: Locator): Promise<number> =>
  Number(/(\d+[.,]\d) (?:s|Sek)/.exec((await line.textContent())!)![1].replace(',', '.'));
const say = (page: Page, message: Record<string, unknown>) => gateway(page, {do: 'say', message});
const transcript = (page: Page, id: string, speaker: 'user' | 'assistant', text: string) =>
  say(page, {type: 'transcript', id, speaker, text, final: true});

for (const [look, theme] of Object.entries(THEMES)) {
  test(`a talk with three models before they are saved, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: VOICE(4), theme, scenario: {stages: true}});
    await page.getByRole('textbox', {name: t.form.speaks}).fill('Speak in half sentences 3V.');
    await expect(start(page)).toBeEnabled();
    await assertLayout(page, 'before the talk');
    await wholePicture(page, `${look}-t1-before`, 2900);
    await start(page).click();
    await expect(end(page)).toBeVisible();
    await expect(bar(page).locator('.name')).toHaveText(t.talk.name);
    await expect(bar(page).locator('.note')).toHaveText(t.talk.notice);
    await assertBar(page, 'a test begins');
    const {testTalks, starts, saved} = await fixtureState(page);
    expect(testTalks).toHaveLength(1);
    expect(testTalks[0]['live']).toMatchObject({prompt: 'Speak in half sentences 3V.', engine: {llm: {model: 'gemma-4-12b-it', temperature: 0.4}}});
    expect([starts, saved], 'no job, and nothing stored').toEqual([[], []]);

    await transcript(page, 'a', 'user', 'Is the pool still open, and can we have breakfast a little earlier tomorrow?');
    await say(page, {
      type: 'timing', turn: 1, first_audio_ms: 853, delegated: false,
      turn_wait_ms: 412, stt_ms: 131, llm_first_text_ms: 253, tts_first_audio_ms: 188,
    });
    const turns = part(page).locator('.turn');
    await turns.locator('summary').click();
    const stages = turns.nth(0).locator('dd');
    await expect(stages).toHaveCount(4);
    await gateway(page, {do: 'tone', hz: 700, ms: 400});
    await expect(stages.nth(4), 'what this page adds, once it has heard the voice').toHaveText(/^0[.,]\d\d s$/);
    await transcript(page, 'b', 'assistant', 'The pool is open until ten.');
    await transcript(page, 'c', 'user', 'And the booking of Donaudampfschifffahrtsgesellschaftskapitän?');
    const asked = {
      type: 'timing', turn: 2, first_audio_ms: 1204, delegated: true,
      turn_wait_ms: 455, stt_ms: 140, llm_first_text_ms: 402, tts_first_audio_ms: 347,
    };
    await say(page, asked);
    await transcript(page, 'd', 'assistant', 'One moment, I am looking.');
    // The same turn again, once the prepared answer sounds.
    await say(page, {...asked, answer_ms: 8461});
    await transcript(page, 'e', 'assistant', ' It is under six, for two nights.');

    await expect(turns).toHaveCount(2);
    await expect(turns.nth(0)).toContainText(t.talk.alone);
    await expect(turns.nth(0).locator('.first')).toHaveText(fill(t.talk.first, {time: written('0.9')}));
    await expect(turns.nth(0).locator('.answer')).toHaveCount(0);
    await expect(turns.nth(1)).toContainText(t.talk.asked);
    await expect(turns.nth(1).locator('.answer')).toHaveText(fill(t.talk.answer, {time: written('8.5'), wait: '7'}));
    // Every time stands under the answer it is about.
    await expect(part(page).locator('.transcript-bubble, .turn .first')).toHaveText([
      /pool still open/, /until ten/, fill(t.talk.first, {time: written('0.9')}),
      /And the booking/, /One moment.*under six/, fill(t.talk.first, {time: written('1.2')}),
    ]);

    await turns.nth(1).locator('summary').click();
    await expect(turns.nth(1).locator('dd').last(), 'opened, it is in view').toBeInViewport();
    expect((await stages.allTextContents()).slice(0, 4).map((text) => text.trim())).toEqual(
      ['0.41', '0.13', '0.25', '0.19'].map((number) => fill(t.talk.seconds, {time: written(number)})),
    );
    await assertLayout(page, 'the times of two answers');
    await assertBar(page, 'in a test');
    await wholePicture(page, `${look}-t2-times`, 2900);

    await page.getByRole('textbox', {name: t.form.speaks}).fill('Speak loudly.');
    await expect(part(page).getByText(t.talk.changed)).toBeVisible();
    await gateway(page, {do: 'finish', reason: 'test_ended'});
    await expect(bar(page).locator('.outcome')).toContainText(t.talk.ended.test_ended);
    await expect(part(page).getByRole('button', {name: t.talk.again})).toBeEnabled();
    await expect(turns, 'what was measured stays').toHaveCount(2);
    expect(await microphones(page)).toEqual(['ended']);
    await assertBar(page, 'a test that has ended');
    await assertLayout(page, 'after the talk');
    await wholePicture(page, `${look}-t3-ended`, 2900);
  });

  test(`GPT-Live, which this page times itself, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    await open(page, {path: VOICE(1), theme, ownMicrophone: true});
    const voice = await DirectVoice.behind(page);
    await start(page).click();
    await expect(inBar(page, words().liveTalk.end)).toBeVisible();
    expect(voice.starts).toHaveLength(1);
    expect(voice.starts[0]['live']).toMatchObject({engine: {model: 'gpt-live-1.1'}});
    expect(String(voice.starts[0]['offer'])).toContain('m=audio');

    const turns = part(page).locator('.turn');
    await page.waitForTimeout(300);
    await person(page, true);
    await page.waitForTimeout(500);
    // The person stops, and the voice waits.
    await person(page, false);
    await voice.say({type: 'session.input_transcript.delta', delta: 'Is breakfast still on?'});
    await page.waitForTimeout(900);
    await voice.speak(true);
    await expect(turns.locator('.first')).toHaveCount(1);
    await voice.say({type: 'session.output_transcript.delta', delta: 'One moment.'});
    await voice.say({type: 'session.delegation.created', delegation: {id: 'd-1'}});
    await expect(turns).toContainText(t.talk.asked);
    await page.waitForTimeout(300);
    await voice.speak(false);
    await page.waitForTimeout(TEST_DELAY_S * 1000);
    await voice.speak(true);
    await expect(turns.locator('.answer')).toBeVisible();
    await voice.say({type: 'session.output_transcript.delta', delta: ' Yes, until half past ten.'});

    const first = await seconds(turns.locator('.first'));
    const answer = await seconds(turns.locator('.answer'));
    expect(first).toBeGreaterThanOrEqual(0.9);
    expect(first).toBeLessThan(1.6);
    expect(answer - first).toBeGreaterThanOrEqual(TEST_DELAY_S);
    await expect(turns, 'one question, one line of times').toHaveCount(1);
    await expect(turns.locator('details')).toHaveCount(0);
    await expect(part(page).locator('.measured')).toHaveText(t.talk.measuredHere);
    await assertLayout(page, 'the times of GPT-Live');
    await assertBar(page, 'in a test of GPT-Live');
    await wholePicture(page, `${look}-t4-gpt-live`, 1700);

    await end(page).click();
    await expect.poll(() => voice.said()).toEqual([{type: 'session.close'}]);
    expect(await microphones(page)).toEqual(['ended']);
  });

  test(`what the server refuses stands at its field, ${look}`, async ({page}) => {
    const t = words().voicePipelines;
    const message = "The voice server of 'eleven_multilingual_v2' takes a speed from 0.7 to 1.2, and this one is 0.95 of another model";
    await open(page, {
      path: VOICE(4), theme,
      scenario: {stages: true, refusal: {status: 422, detail: {code: 'voice_refused', field: 'live.engine.tts.settings.speed', message}}},
    });
    await start(page).click();
    await expect(page.locator('app-voice-stages').getByText(message)).toBeVisible();
    await expect(bar(page).locator('.outcome')).toHaveText(message);
    await expect(bar(page).getByRole('button', {name: words().liveTalk.again, exact: true}), 'the form has the button').toHaveCount(0);
    await assertBar(page, 'a refused test');
    await assertLayout(page, 'a refused test');
    await wholePicture(page, `${look}-t5-refused`, 2900);
  });
}

test('the talk ends with the form', async ({page}) => {
  await open(page, {path: VOICE(2)});
  await start(page).click();
  await expect(end(page)).toBeVisible();
  await page.locator('app-editor-header a').first().click();
  await expect(page).toHaveURL('/voice-pipelines');
  await expect(bar(page)).toHaveCount(0);
  await expect.poll(async () => (await gatewayTalk(page)).closed).toBe(true);
  expect(await microphones(page)).toEqual(['ended']);
});

test('one talk at a time: a call keeps the form waiting', async ({page}) => {
  const t = words();
  await call(page, {scenario: {}}, {call: t.liveTalk.call, end: t.liveTalk.end});
  await page.evaluate((path) => {
    window.history.pushState(null, '', path);
    window.dispatchEvent(new PopStateEvent('popstate'));
  }, VOICE(2));
  await expect(start(page)).toBeDisabled();
  await expect(part(page)).toContainText(t.liveTalk.oneAtATime);
  await expect(part(page).locator('app-live-transcript')).toHaveCount(0);
  await expect(bar(page).locator('.name')).toHaveText('Front desk');
  await assertLayout(page, 'a call is on');
});
