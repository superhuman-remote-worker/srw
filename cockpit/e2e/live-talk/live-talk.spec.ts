import {
  FRONT_DESK,
  JOB_ID,
  bar,
  call,
  callButton,
  expect,
  fixtureState,
  gateway,
  gatewayTalk,
  heard,
  inBar,
  microphones,
  open,
  played,
  test,
} from './harness';
import {SPOKEN_HZ, VOICE_HZ, loudness, pitch} from './sound';

/** 16 kHz PCM16: bytes for one second. */
const SECOND = 32_000;

test('a person calls a live automation, is heard, hears the answer and hangs up', async ({page}) => {
  await call(page);
  const {starts} = await fixtureState(page);
  expect(starts).toEqual([
    {automation: FRONT_DESK, body: {place: 'Cockpit'}, key: expect.stringMatching(/^[0-9a-f-]{36}$/)},
  ]);

  // The hello comes first, and the ticket travels in it and in no address.
  const opened = await gatewayTalk(page);
  expect(opened.messages[0]).toMatchObject({type: 'hello', version: 1, client: 'cockpit', afterSound: 0});
  expect(opened.origin).toBe(new URL(page.url()).origin);

  // What the person says arrives: in frames of 20 ms, in real time, at its pitch.
  await expect.poll(async () => (await gatewayTalk(page)).bytes).toBeGreaterThan(3 * SECOND);
  const talk = await gatewayTalk(page);
  expect(talk.frameSizes).toEqual([640]);
  const speed = talk.bytes / SECOND / ((talk.lastSoundAt! - talk.firstSoundAt!) / 1000);
  expect(speed).toBeGreaterThan(0.9);
  expect(speed).toBeLessThan(1.1);
  const speech = (await heard(page)).slice(-16_000);
  expect(loudness(speech)).toBeGreaterThan(0.03);
  expect(Math.abs(pitch(speech, 16_000) - SPOKEN_HZ)).toBeLessThanOrEqual(2);

  // What the voice says is played, at its pitch, and reported as far as it was heard.
  await gateway(page, {do: 'say', message: {type: 'state', state: 'speaking'}});
  await gateway(page, {do: 'say', message: {type: 'transcript', id: '1', speaker: 'user', text: 'Is breakfast still on?', final: true}});
  await gateway(page, {do: 'say', message: {type: 'transcript', id: '2', speaker: 'assistant', text: 'Until half past ten.', final: true}});
  await gateway(page, {do: 'tone', hz: VOICE_HZ, ms: 1600});
  await expect(bar(page).locator('.state')).toHaveText('Speaking');
  const voice = await played(page, 1000);
  expect(Math.abs(pitch(voice.samples.slice(4096), voice.rate) - VOICE_HZ)).toBeLessThanOrEqual(2);
  await expect
    .poll(async () => (await gatewayTalk(page)).messages.filter((m) => m.type === 'played').at(-1)?.['ms'])
    .toBe(1600);

  await inBar(page, 'Show transcript').click();
  await expect(bar(page).locator('.transcript-bubble')).toHaveText([/You\s*Is breakfast still on\?/, /Voice assistant\s*Until half past ten\./]);

  await inBar(page, 'End').click();
  await expect(bar(page).locator('.outcome')).toContainText('The talk has ended.');
  await expect.poll(async () => (await gatewayTalk(page)).closeCode).toBe(1000);
  expect((await gatewayTalk(page)).messages.at(-1)).toMatchObject({type: 'end'});
  expect(await microphones(page)).toEqual(['ended']);

  await inBar(page, 'Close').click();
  await expect(bar(page)).toHaveCount(0);
  await expect(callButton(page)).toBeEnabled();
});

test('an interruption silences the voice at once and says how much was heard', async ({page}) => {
  await call(page);
  await expect(inBar(page, 'Interrupt')).toBeDisabled();
  await gateway(page, {do: 'say', message: {type: 'state', state: 'speaking'}});
  await gateway(page, {do: 'tone', hz: VOICE_HZ, ms: 20_000});
  await played(page, 600);
  await inBar(page, 'Interrupt').click();
  await expect.poll(async () => (await gatewayTalk(page)).messages.some((m) => m.type === 'interrupt')).toBe(true);
  await gateway(page, {do: 'flush'});
  await expect.poll(async () => (await gatewayTalk(page)).messages.some((m) => m.type === 'flushed')).toBe(true);
  const {messages} = await gatewayTalk(page);
  const flushed = Number(messages.find((m) => m.type === 'flushed')!['played_ms']);
  expect(flushed).toBeGreaterThan(500);
  expect(flushed).toBeLessThan(20_000);

  // Nothing of the 20 s is played afterwards, and the next answer is.
  await page.waitForTimeout(400);
  const before = await played(page, 0.1);
  await page.waitForTimeout(600);
  expect((await played(page, 0.1)).samples.length).toBe(before.samples.length);
  await gateway(page, {do: 'tone', hz: VOICE_HZ, ms: 400});
  await expect.poll(async () => (await played(page, 0.1)).samples.length).toBeGreaterThan(before.samples.length);
});

test('a muted microphone sends silence, not nothing', async ({page}) => {
  await call(page);
  await expect.poll(async () => (await gatewayTalk(page)).bytes).toBeGreaterThan(SECOND);
  await inBar(page, 'Mute').click();
  await expect(bar(page).locator('.state')).toHaveText('Your microphone is off');
  // Half a second for what was under way when the button was pressed.
  await page.waitForTimeout(500);
  const from = (await gatewayTalk(page)).bytes;
  await expect.poll(async () => (await gatewayTalk(page)).bytes).toBeGreaterThan(from + SECOND);
  expect(loudness(await heard(page, from))).toBe(0);
  await inBar(page, 'Unmute').click();
  await page.waitForTimeout(500);
  const again = (await gatewayTalk(page)).bytes;
  await expect.poll(async () => (await gatewayTalk(page)).bytes).toBeGreaterThan(again + SECOND);
  expect(loudness(await heard(page, again))).toBeGreaterThan(0.03);
});

test('the talk goes on while the person looks at its job', async ({page}) => {
  await call(page);
  // Only one at a time, and only what can be called.
  await expect(callButton(page)).toBeDisabled();
  await expect(page.getByRole('button', {name: 'Call', exact: true})).toHaveCount(2);

  await inBar(page, 'Show transcript').click();
  await bar(page).getByRole('link', {name: 'Open the job'}).click();
  await expect(page).toHaveURL(new RegExp(`/jobs\\?.*job=${JOB_ID}`));
  await expect(inBar(page, 'End')).toBeVisible();
  const from = (await gatewayTalk(page)).bytes;
  await expect.poll(async () => (await gatewayTalk(page)).bytes).toBeGreaterThan(from + SECOND);
  // The job's own card names the place, since a page has no number.
  await expect(page.locator('app-job-live-session-card h3')).toHaveText('Cockpit');
  await expect(page.locator('app-job-live-session-card .transcript-bubble')).toHaveCount(2);

  await inBar(page, 'End').click();
  expect(await microphones(page)).toEqual(['ended']);
});

test('the browser asks before a tab with a talk is closed', async ({page, browserName}) => {
  await call(page);
  const asked: string[] = [];
  page.on('dialog', (dialog) => {
    asked.push(dialog.type());
    void dialog.dismiss();
  });
  await page.close({runBeforeUnload: true});
  await expect.poll(() => asked, `${browserName} asks`).toEqual(['beforeunload']);
  await expect(inBar(page, 'End')).toBeVisible();
});

for (const [what, end, words] of [
  ['the assistant hangs up', {do: 'finish', reason: 'close_requested'}, 'The assistant ended the talk.'],
  ['the voice fails', {do: 'finish', reason: 'voice_failed', code: 1011}, 'The talk ended because its voice failed.'],
  ['the connection breaks', {do: 'drop'}, 'The connection was lost.'],
] as const) {
  test(`${what}: the page says so and lets go of the microphone`, async ({page}) => {
    await call(page);
    await gateway(page, end);
    await expect(bar(page).locator('.outcome')).toContainText(words);
    await expect(bar(page).getByRole('link', {name: 'Open the job'})).toBeVisible();
    expect(await microphones(page)).toEqual(['ended']);
  });
}

test('a line that is busy says so and opens no connection', async ({page}) => {
  await open(page, {scenario: {refusal: {status: 409, detail: {code: 'busy', message: 'All lines are in use'}}}});
  await callButton(page).click();
  await expect(bar(page).locator('.outcome')).toHaveText('This voice is in use. Try again in a moment.');
  expect(await microphones(page)).toEqual(['ended']);
  expect((await fixtureState(page)).talks).toEqual([]);
});

test('a ticket the gateway does not take ends in words', async ({page}) => {
  await open(page, {scenario: {closeHelloWith: 4401}});
  await callButton(page).click();
  await expect(bar(page).locator('.outcome')).toContainText('The voice gateway did not accept this talk.');
  expect(await microphones(page)).toEqual(['ended']);
});
