import type {Page} from '@playwright/test';
import {DirectVoice} from './direct-voice';
import {bar, callButton, expect, inBar, microphones, open, played, test} from './harness';
import {SPOKEN_HZ, VOICE_HZ, loudness, pitch} from './sound';

/**
 * A line whose voice is GPT-Live: the page's sound goes straight to the voice
 * over WebRTC, against a second page with a real connection. No gateway is in
 * it, so the page itself says what the voice does and silences it.
 */
async function call(page: Page): Promise<DirectVoice> {
  await open(page, {scenario: {offerRequired: true}});
  const voice = await DirectVoice.behind(page);
  await callButton(page).click();
  await expect(inBar(page, 'End')).toBeVisible();
  return voice;
}
const state = (page: Page) => bar(page).locator('.state');

/** WebKit on Linux makes loud noise of a silent track, between two bare connections too. */
const heardIn = (browserName: string) =>
  test.skip(browserName === 'webkit', 'WebRTC sound is noise in WebKit on Linux');

/**
 * The last second of a sound has this pitch, now or soon. Chromium stretches what
 * arrives by WebRTC now and then to keep its buffer, which moves a single measurement
 * (3 to 6 Hz in 8 of 96). Sound at a wrong rate is off in every one.
 */
const expectPitch = (hz: number, hear: () => Promise<{samples: number[]; rate: number}>) =>
  expect.poll(async () => {
    const {samples, rate} = await hear();
    return Math.abs(pitch(samples.slice(-rate), rate) - hz);
  }).toBeLessThanOrEqual(2);

test('a person calls a line with GPT-Live, is heard, hears the answer and hangs up', async ({page, browserName}) => {
  heardIn(browserName);
  const voice = await call(page);
  expect(voice.starts).toEqual([{place: 'Cockpit', offer: expect.stringMatching(/^v=0[^]*m=audio[^]*m=application/)}]);

  // What the person says arrives, at its pitch.
  await expect.poll(async () => loudness((await voice.heard()).samples)).toBeGreaterThan(0.03);
  await expectPitch(SPOKEN_HZ, () => voice.heard());

  // The page itself notices that the voice speaks, asks the agent, and pauses.
  await expect(state(page)).toHaveText('Listening');
  await voice.speak(true);
  await expect(state(page)).toHaveText('Speaking');
  await expectPitch(VOICE_HZ, () => played(page, 1500));
  await voice.say({type: 'session.input_transcript.delta', delta: 'Is breakfast'});
  await voice.say({type: 'session.input_transcript.delta', delta: ' still on?'});
  await voice.say({type: 'session.output_transcript.delta', delta: ' One moment.'});
  await voice.say({type: 'session.delegation.created', delegation: {id: 'd1'}});
  await expect(state(page)).toHaveText('Speaking');
  await voice.speak(false);
  await expect(state(page)).toHaveText('Thinking');
  await voice.speak(true);
  await expect(state(page)).toHaveText('Speaking');
  await voice.speak(false);
  await expect(state(page)).toHaveText('Listening');

  await inBar(page, 'Show transcript').click();
  await expect(bar(page).locator('.transcript-bubble')).toHaveText([/You\s*Is breakfast still on\?/, /Voice assistant\s*One moment\./]);

  await inBar(page, 'End').click();
  await expect(bar(page).locator('.outcome')).toContainText('The talk has ended.');
  await expect.poll(() => voice.said()).toEqual([{type: 'session.close'}]);
  expect(await microphones(page)).toEqual(['ended']);
});

test('an interruption silences the voice until it pauses, and its next answer is heard', async ({page, browserName}) => {
  heardIn(browserName);
  const voice = await call(page);
  await expect(inBar(page, 'Interrupt')).toBeDisabled();
  await voice.speak(true);
  await played(page, 600);
  await inBar(page, 'Interrupt').click();
  await expect(state(page)).toHaveText('Listening');

  // The voice goes on, unheard.
  await page.waitForTimeout(300);
  const before = (await played(page, 0.1)).samples.length;
  await page.waitForTimeout(1200);
  expect((await played(page, 0.1)).samples.length).toBe(before);
  expect(await voice.said()).toEqual([]);

  await voice.speak(false);
  await page.waitForTimeout(1200);
  await voice.speak(true);
  await expect(state(page)).toHaveText('Speaking');
  await expect.poll(async () => (await played(page, 0.1)).samples.length).toBeGreaterThan(before + 20_000);
});

test('a muted microphone reaches the voice as silence', async ({page, browserName}) => {
  heardIn(browserName);
  const voice = await call(page);
  await expect.poll(async () => loudness((await voice.heard()).samples)).toBeGreaterThan(0.03);
  await inBar(page, 'Mute').click();
  await expect(state(page)).toHaveText('Your microphone is off');
  await expect.poll(async () => loudness((await voice.heard()).samples)).toBeLessThan(0.0005);
  await inBar(page, 'Unmute').click();
  await expect.poll(async () => loudness((await voice.heard()).samples)).toBeGreaterThan(0.03);
});

test('the voice ends the talk: the page says so and lets go of the microphone', async ({page}) => {
  const voice = await call(page);
  await voice.hangUp();
  await expect(bar(page).locator('.outcome')).toContainText('The talk has ended.');
  await expect(bar(page).getByRole('link', {name: 'Open the job'})).toBeVisible();
  expect(await microphones(page)).toEqual(['ended']);
});

test('a page that is left tells the voice, which would wait for it otherwise', async ({page}) => {
  const voice = await call(page);
  page.on('dialog', (dialog) => void dialog.accept());
  await page.goto('/__e2e/alone');
  await expect.poll(() => voice.said()).toEqual([{type: 'session.close'}]);
});

test('a tab that is closed tells the voice too', async ({page}) => {
  const voice = await call(page);
  page.on('dialog', (dialog) => void dialog.accept());
  await page.close({runBeforeUnload: true});
  await expect.poll(() => voice.said()).toEqual([{type: 'session.close'}]);
});

test('a network that changes while the talk starts: the page asks for the lost answer again', async ({page}) => {
  await open(page, {scenario: {offerRequired: true}});
  const voice = await DirectVoice.behind(page);
  voice.lost = 2;
  await callButton(page).click();
  await expect(inBar(page, 'End')).toBeVisible();
  expect(voice.starts).toHaveLength(3);
  expect(new Set(voice.starts.map(({offer}) => offer)).size, 'one talk').toBe(1);
});

test('a voice that is not reached: the page says so after a few seconds, and can try again', async ({page}) => {
  await open(page, {scenario: {offerRequired: true}});
  const voice = await DirectVoice.behind(page);
  // The answer names no address, and the voice does not find this page's either.
  voice.unreachable = true;
  await page.route('**/live-sessions', async (route) => {
    const body = route.request().postDataJSON() as {offer: string};
    await route.fallback({postData: {...body, offer: voice.unreachable ? body.offer.replace(/^a=candidate.*\r\n/gm, '') : body.offer}});
  });
  const began = Date.now();
  await callButton(page).click();
  await expect(bar(page).locator('.outcome')).toContainText('The voice could not be reached.');
  expect(Date.now() - began).toBeLessThan(9_000);
  expect(await microphones(page)).toEqual(['ended']);

  voice.unreachable = false;
  await inBar(page, 'Try again').click();
  await expect(inBar(page, 'End')).toBeVisible();
  expect(new Set(voice.starts.map(({offer}) => offer)).size, 'a talk of its own').toBe(2);
});
