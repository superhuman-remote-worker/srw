import type {Page} from '@playwright/test';
import {expect, fixtureState, gateway, gatewayTalk, heard, microphones, open, played, test} from './harness';
import type {LiveTalkClient, LiveTalkEnd, LiveTalkOptions} from '../../src/app/core/audio/live-talk-client';
import {SPOKEN_HZ, VOICE_HZ, pitch} from './sound';

/**
 * The client file on a page that is no Cockpit: a wall display, or a page in a
 * meeting. It gets nothing but the file, a server that starts the talk, and
 * for a meeting a stream to hear and a track to speak into.
 */

const SECOND = 32_000;

// To the browser, whatever Playwright runs in a page is a person's tap, and a
// trace does so for its snapshots.
test.use({trace: 'off'});

interface Alone {
  talk: LiveTalkClient;
  ends: LiveTalkEnd[];
  /** The voice's track, recorded. */
  track: number[];
  rate: number;
}

/** Starts a talk in the page; answers the code of the error when none came about. */
function start({meeting}: {meeting: boolean}): Promise<string | null> {
  const run = async () => {
    const file = '/__e2e/live-talk-client.js';
    const {LiveTalkClient: Client} = (await import(file)) as {
      LiveTalkClient: new (options: LiveTalkOptions) => LiveTalkClient;
    };
    const alone = ((window as unknown as {alone: Alone}).alone = {ends: [], track: [], rate: 0} as unknown as Alone);
    let input: MediaStream | undefined;
    if (meeting) {
      const context = new AudioContext();
      const people = context.createMediaStreamDestination();
      const tone = new OscillatorNode(context, {frequency: 440});
      tone.connect(people);
      tone.start();
      input = people.stream;
    }
    alone.talk = new Client({
      start: () => fetch('/__e2e/start', {method: 'POST'}).then((answer) => answer.json()),
      onEnd: (end) => alone.ends.push(end),
      ...(meeting ? {input, output: 'track' as const} : {}),
    });
    try {
      await alone.talk.start();
    } catch (error) {
      return (error as {code: string}).code;
    }
    if (meeting) {
      const context = new AudioContext();
      const tap = context.createScriptProcessor(2048, 1, 1);
      alone.rate = context.sampleRate;
      tap.onaudioprocess = ({inputBuffer}) => {
        const sound = inputBuffer.getChannelData(0);
        if (sound.some((v) => Math.abs(v) > 0.05)) alone.track.push(...sound);
      };
      context.createMediaStreamSource(new MediaStream([alone.talk.voiceTrack!])).connect(tap);
      tap.connect(context.destination);
    }
    return null;
  };
  return run();
}

/** The page starts by itself when it is loaded, and says on its console how it went. */
async function startUntapped(page: Page, options: {meeting: boolean}): Promise<string> {
  await page.addInitScript(
    `addEventListener('load', () => (${start})(${JSON.stringify(options)}).then((code) =>
      console.log('start: ' + code + ', tapped: ' + navigator.userActivation.hasBeenActive)))`,
  );
  const said = page.waitForEvent('console', (message) => message.text().startsWith('start: '));
  await open(page, {path: '/__e2e/alone'});
  return (await said).text();
}

test('a page that may use the microphone needs no tap', async ({page}) => {
  expect(await startUntapped(page, {meeting: false})).toBe('start: null, tapped: false');
  await expect.poll(async () => (await gatewayTalk(page)).bytes).toBeGreaterThan(SECOND);
  expect(Math.abs(pitch((await heard(page)).slice(-8_000), 16_000) - SPOKEN_HZ)).toBeLessThanOrEqual(2);
  await gateway(page, {do: 'tone', hz: VOICE_HZ, ms: 800});
  const voice = await played(page, 500);
  expect(Math.abs(pitch(voice.samples.slice(4096), voice.rate) - VOICE_HZ)).toBeLessThanOrEqual(2);
  await page.evaluate(() => (window as unknown as {alone: Alone}).alone.talk.end());
  expect(await microphones(page)).toEqual(['ended']);
  expect(await page.evaluate(() => (window as unknown as {alone: Alone}).alone.ends)).toEqual([
    {reason: 'ended_here', problem: null},
  ]);
});

test('a meeting is heard from its stream, and the voice speaks into a track', async ({page}) => {
  await open(page, {path: '/__e2e/alone'});
  await page.mouse.click(10, 10);
  expect(await page.evaluate(start, {meeting: true})).toBeNull();
  await expect.poll(async () => (await gatewayTalk(page)).bytes).toBeGreaterThan(SECOND);
  expect(Math.abs(pitch((await heard(page)).slice(-8_000), 16_000) - 440)).toBeLessThanOrEqual(2);

  await gateway(page, {do: 'tone', hz: VOICE_HZ, ms: 1000});
  const track = () =>
    page.evaluate(() => {
      const {track: samples, rate} = (window as unknown as {alone: Alone}).alone;
      return {samples, rate};
    });
  await expect.poll(async () => (await track()).samples.length).toBeGreaterThan(24_000);
  const voice = await track();
  expect(Math.abs(pitch(voice.samples.slice(4096), voice.rate) - VOICE_HZ)).toBeLessThanOrEqual(2);
  // No microphone was opened, and nothing came out of the loudspeaker.
  expect(await microphones(page)).toEqual([]);
  expect(await page.evaluate(() => (window as unknown as {__sounds: {played: unknown[]}}).__sounds.played)).toEqual([]);
});

test('a page nobody tapped, without a microphone, says that it may not play', async ({page}) => {
  expect(await startUntapped(page, {meeting: true})).toBe('start: audio_blocked, tapped: false');
  // No talk was started for a page that cannot hold one.
  expect((await fixtureState(page)).talks).toEqual([]);
});
