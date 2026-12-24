import {expect, test as base, type Locator, type Page} from '@playwright/test';
import {fromPcm16, SPOKEN_HZ} from './sound';

/**
 * Shared wiring for the live-talk browser gate: the fixture's scenario and its
 * voice gateway, and what the page did with the microphone and the
 * loudspeaker. Nothing here can reach a real orchestrator or a real voice:
 * fixture-server.mjs is the only backend.
 */

// Mirrors of fixture-server.mjs, which a spec cannot import.
export const FRONT_DESK = 'aaaaaaaa-0000-4000-8000-000000000001';
export const JOB_ID = 'bbbbbbbb-0000-4000-8000-000000000001';
export const PIPELINE_MODEL = 'cascade-hotel-evening';

export interface Scenario {
  name?: string;
  refusal?: {status: number; detail: Record<string, unknown>};
  closeHelloWith?: number;
  /** The line's voice is reached directly (direct-voice.ts). */
  offerRequired?: boolean;
  noVoices?: boolean;
  noGateway?: boolean;
  /** There is also a voice of three models of a person's choice. */
  stages?: boolean;
  ownVoices?: 'no' | 'unknown' | 'none';
  /** false: the voices of the account cannot be read. */
  voiceList?: boolean;
  refuseSave?: {status: number; detail: unknown};
  /** What the quick check of a voice finds. */
  check?: 'good' | 'refused' | 'weak' | 'forgot';
  /** A test in writing says no more after this many lines, until the page leaves. */
  testHolds?: number;
  /** How a test in writing ends early. */
  testEnds?: {reason: string} & Record<string, unknown>;
  refuseTest?: {status: number; detail: unknown};
  /** What the server says of an automation's texts for the voice once they are longer than 60 characters. */
  voiceWarning?: string;
  /** The person is an admin, of an installation with an ElevenLabs endpoint. */
  admin?: boolean;
  /** The first voice is shared with everybody, and is this person's or somebody else's. */
  sharedVoice?: 'own' | 'other';
  /** What an admin finds as the two voices of the installation; `broken`: a voice that is not shared anymore; `pipelines`: an installed one, and somebody else's of three models. */
  defaultVoices?: 'none' | 'set' | 'broken' | 'pipelines';
}

export interface Talk {
  origin: string | null;
  /** The page's JSON messages, each with its time and the frames of sound before it. */
  messages: ({type: string; at: number; afterSound: number} & Record<string, unknown>)[];
  bytes: number;
  frameSizes: number[];
  firstSoundAt: number | null;
  lastSoundAt: number | null;
  closed: boolean;
  closeCode: number | null;
}

export interface FixtureState {
  starts: {automation: string; body: Record<string, unknown>; key: string | null}[];
  saved: {request: string; body: Record<string, unknown>}[];
  /** What was asked for a talk with a voice from its form. */
  testTalks: Record<string, unknown>[];
  unmatched: string[];
  talks: Talk[];
  /** The tests in writing, and whether the page left before the end. */
  tests: {body: {live: Record<string, unknown>; mode: string; runs?: number}; closed: boolean}[];
}

export function fixtureState(page: Page): Promise<FixtureState> {
  return page.request.get('/__e2e/state').then((r) => r.json());
}

/** The talk that was opened last, as the gateway sees it. */
export async function gatewayTalk(page: Page): Promise<Talk> {
  return (await fixtureState(page)).talks.at(-1)!;
}

export async function gateway(page: Page, command: {do: string} & Record<string, unknown>): Promise<void> {
  expect((await page.request.post('/__e2e/gateway', {data: command})).ok()).toBe(true);
}

/** What the gateway heard, as 16 kHz samples, from byte `from` on. */
export async function heard(page: Page, from = 0): Promise<Float32Array> {
  return fromPcm16(await (await page.request.get(`/__e2e/sound?from=${from}`)).body());
}

/** Every test fails if the page made an /api call the fixture has no mock for. */
export const test = base.extend<{allMocked: void}>({
  allMocked: [
    async ({page}, use) => {
      await use();
      expect((await fixtureState(page)).unmatched, 'API calls the fixture server has no mock for').toEqual([]);
    },
    {auto: true},
  ],
});
export {expect};

interface Sounds {
  /** How loud the person speaks, into a microphone that is made in the page. */
  person?: GainNode;
  /** Every track `getUserMedia` handed out. */
  tracks: MediaStreamTrack[];
  /** What went to the loudspeaker, in the order it was played, and its rate. */
  played: Float32Array[];
  rate: number;
}

/**
 * Records what the page plays and which microphones it opened. With `hz` the
 * microphone is a sine made in the page: Firefox and WebKit have no switch
 * for a file.
 */
function listen({hz, silent}: {hz: number | null; silent: boolean}): void {
  const sounds: Sounds = {tracks: [], played: [], rate: 0};
  (window as unknown as {__sounds: Sounds}).__sounds = sounds;

  const connect = AudioNode.prototype.connect as (this: AudioNode, ...to: unknown[]) => AudioNode;
  AudioNode.prototype.connect = function (this: AudioNode, ...to: unknown[]) {
    if (to[0] instanceof AudioDestinationNode && this instanceof AudioWorkletNode) {
      const tap = (this.context as AudioContext).createScriptProcessor(2048, 1, 1);
      tap.onaudioprocess = ({inputBuffer}) => sounds.played.push(inputBuffer.getChannelData(0).slice());
      sounds.rate = this.context.sampleRate;
      connect.call(this, tap);
      connect.call(tap, this.context.destination);
    }
    return connect.apply(this, to);
  } as typeof AudioNode.prototype.connect;

  if (hz !== null) {
    const getUserMedia = async () => {
      const context = new AudioContext();
      const tone = new OscillatorNode(context, {frequency: hz});
      const microphone = context.createMediaStreamDestination();
      sounds.person = new GainNode(context, {gain: silent ? 0 : 0.5});
      tone.connect(sounds.person).connect(microphone);
      tone.start();
      await context.resume();
      return microphone.stream;
    };
    if (navigator.mediaDevices) navigator.mediaDevices.getUserMedia = getUserMedia;
    else Object.defineProperty(navigator, 'mediaDevices', {value: {getUserMedia}});
  }
  const open = navigator.mediaDevices.getUserMedia.bind(navigator.mediaDevices);
  navigator.mediaDevices.getUserMedia = async (constraints) => {
    const stream = await open(constraints);
    sounds.tracks.push(...stream.getTracks());
    return stream;
  };
}

/** The person speaks or is silent; only with `ownMicrophone`. */
export function person(page: Page, speaks: boolean): Promise<void> {
  return page.evaluate((gain) => {
    (window as unknown as {__sounds: Sounds}).__sounds.person!.gain.value = gain;
  }, speaks ? 0.5 : 0);
}

/** Every microphone the page opened, by whether it is still open. */
export function microphones(page: Page): Promise<string[]> {
  return page.evaluate(() =>
    (window as unknown as {__sounds: Sounds}).__sounds.tracks.map((track) => track.readyState),
  );
}

/** What the loudspeaker played from here on, once `ms` of it are not silent. */
export async function played(page: Page, ms: number): Promise<{samples: number[]; rate: number}> {
  const loud = () =>
    page.evaluate(() => {
      const {played: chunks, rate} = (window as unknown as {__sounds: Sounds}).__sounds;
      const samples = chunks.filter((chunk) => chunk.some((v) => Math.abs(v) > 0.05)).flatMap((chunk) => [...chunk]);
      return {samples, rate};
    });
  await expect
    .poll(async () => {
      const {samples, rate} = await loud();
      return samples.length / rate;
    }, `the page plays ${ms} ms`)
    .toBeGreaterThan(ms / 1000);
  return loud();
}

export const bar = (page: Page): Locator => page.locator('app-live-talk-bar section');
export const inBar = (page: Page, name: string): Locator => bar(page).getByRole('button', {name, exact: true});

/** Everything in the bar is on the screen, nothing lies over another, and the page keeps the rest. */
export async function assertBar(page: Page, state: string): Promise<void> {
  const viewport = page.viewportSize()!;
  const found = await page.evaluate(() => {
    const box = (element: Element) => {
      const {left, right, top, bottom, width, height} = element.getBoundingClientRect();
      return {name: element.textContent?.trim() || element.getAttribute('aria-label'), left, right, top, bottom, width, height};
    };
    const section = document.querySelector('app-live-talk-bar section')!;
    return {
      sideways: document.documentElement.scrollWidth - innerWidth,
      bar: box(section.querySelector('.bar')!),
      parts: [...section.querySelectorAll('.bar button, .bar a, .bar .name, .bar app-badge, .bar .status')].map(box),
      buttons: [...section.querySelectorAll('.controls button')].map(box),
      outcomeCut: [...section.querySelectorAll('.outcome, .note')].some((e) => e.scrollWidth > e.clientWidth + 1),
      page: box(document.querySelector('.route-content')!),
      section: box(section),
    };
  });
  const at = `${state} at ${viewport.width}x${viewport.height}`;
  expect(found.sideways, `${at}: the page scrolls sideways`).toBeLessThanOrEqual(0);
  for (const part of found.parts) {
    expect(part.left, `${at}: "${part.name}" is cut on the left`).toBeGreaterThanOrEqual(found.bar.left);
    expect(part.right, `${at}: "${part.name}" is cut on the right`).toBeLessThanOrEqual(found.bar.right);
    expect(part.bottom, `${at}: "${part.name}" leaves the bar`).toBeLessThanOrEqual(found.bar.bottom + 1);
  }
  for (const [i, a] of found.parts.entries()) {
    for (const b of found.parts.slice(i + 1)) {
      const over = Math.min(a.right, b.right) - Math.max(a.left, b.left) > 1 && Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top) > 1;
      expect(over, `${at}: "${a.name}" lies over "${b.name}"`).toBe(false);
    }
  }
  if (viewport.width <= 768) {
    for (const button of found.buttons) {
      expect(button.height, `${at}: "${button.name}" is too small for a finger`).toBeGreaterThanOrEqual(44);
      expect(button.width, `${at}: "${button.name}" is too small for a finger`).toBeGreaterThanOrEqual(44);
    }
  }
  expect(found.outcomeCut, `${at}: a sentence is cut`).toBe(false);
  // The page starts under the bar and still ends at the bottom of the screen.
  expect(found.page.top, `${at}: the bar covers the page`).toBeGreaterThanOrEqual(found.section.bottom - 1);
  expect(Math.abs(found.page.bottom - viewport.height), `${at}: the page is pushed out`).toBeLessThanOrEqual(1);
}

export interface OpenOptions {
  scenario?: Scenario;
  theme?: 'travertine' | 'senate';
  path?: string;
  /** The microphone is made in the page. Nobody speaks until `person` says so. */
  ownMicrophone?: boolean;
}

/** Reset the fixture, prime the page and open it (the Automations page by default). */
export async function open(page: Page, options: OpenOptions = {}): Promise<void> {
  await page.request.post('/__e2e/reset', {data: options.scenario ?? {}});
  await page.addInitScript((theme) => localStorage.setItem('cockpit:theme', theme), options.theme ?? 'travertine');
  const own = options.ownMicrophone || page.context().browser()?.browserType().name() !== 'chromium';
  await page.addInitScript(listen, {hz: own ? SPOKEN_HZ : null, silent: options.ownMicrophone === true});
  // A container without a network is offline to the browser, and the page would say so.
  await page.addInitScript(() => Object.defineProperty(Navigator.prototype, 'onLine', {get: () => true}));
  // domcontentloaded, not load: the shell holds event streams open.
  await page.goto(options.path ?? '/automations', {waitUntil: 'domcontentloaded'});
}

/** The Call button of the automation that can be called. */
export const callButton = (page: Page, name = 'Call'): Locator =>
  page.locator('article.row').first().getByRole('button', {name, exact: true});

/** Calls the front desk and waits until the talk is open. */
export async function call(page: Page, options: OpenOptions = {}, words = {call: 'Call', end: 'End'}): Promise<void> {
  await open(page, options);
  await callButton(page, words.call).click();
  await expect(inBar(page, words.end)).toBeVisible();
}

/** With LIVE_TALK_CAPTURE=<directory>: a picture of the page, named after the size and the state. */
export async function picture(page: Page, name: string): Promise<void> {
  const directory = process.env['LIVE_TALK_CAPTURE'];
  if (!directory) return;
  // Not in the middle of a fade from one page or state to the next.
  await page.evaluate(() =>
    Promise.all(
      document
        .getAnimations()
        .filter((animation) => Number.isFinite(animation.effect?.getComputedTiming().endTime))
        .map((animation) => animation.finished.catch(() => null)),
    ),
  );
  await page.screenshot({path: `${directory}/${test.info().project.name.replace('layout-', '')}-${name}.png`});
}
