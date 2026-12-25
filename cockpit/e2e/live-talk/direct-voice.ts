import type {Page} from '@playwright/test';
import {networkInterfaces} from 'node:os';
import {JOB_ID} from './harness';
import {VOICE_HZ} from './sound';

/**
 * The other side of a talk whose sound goes straight to the voice (GPT-Live): a
 * second page with a real `RTCPeerConnection`. It hears the page, speaks a tone,
 * and says the few events a page may see. The start route is answered from here
 * too, since the answer needs that page.
 */
interface Voice {
  peer: RTCPeerConnection;
  events: RTCDataChannel;
  /** How loud it speaks. */
  volume: GainNode;
  said: Record<string, unknown>[];
  sound: number[];
  rate: number;
  states: string[];
}
/** How long the stand-in for the agent waits in a test here. */
export const TEST_DELAY_S = 2;
type VoicePage = Window & {voice: Voice};

/** Answers an offer, in the voice's page. */
async function answer({offer, hz}: {offer: string; hz: number}): Promise<string> {
  const context = new AudioContext();
  await context.resume();
  const peer = new RTCPeerConnection();
  const voice = ((window as unknown as VoicePage).voice = {
    peer, said: [], sound: [], rate: context.sampleRate, states: [], volume: new GainNode(context, {gain: 0}),
  } as unknown as Voice);
  peer.onconnectionstatechange = () => voice.states.push(peer.connectionState);
  peer.ondatachannel = ({channel}) => {
    voice.events = channel;
    channel.onmessage = ({data}) => voice.said.push(JSON.parse(data));
  };
  peer.ontrack = ({track}) => {
    const stream = new MediaStream([track]);
    // Chromium gives a remote track to Web Audio only while an element plays it.
    const element = Object.assign(new Audio(), {muted: true, srcObject: stream});
    void element.play();
    const tap = context.createScriptProcessor(2048, 1, 1);
    tap.onaudioprocess = ({inputBuffer}) => voice.sound.push(...inputBuffer.getChannelData(0));
    context.createMediaStreamSource(stream).connect(tap).connect(context.destination);
    Object.assign(voice, {element, tap});
  };

  const tone = new OscillatorNode(context, {frequency: hz});
  const speaker = context.createMediaStreamDestination();
  tone.connect(voice.volume).connect(speaker);
  tone.start();
  await peer.setRemoteDescription({type: 'offer', sdp: offer});
  peer.addTrack(speaker.stream.getAudioTracks()[0]);
  await peer.setLocalDescription();
  if (peer.iceGatheringState !== 'complete') {
    await new Promise<void>((resolve) => {
      peer.onicegatheringstatechange = () => peer.iceGatheringState === 'complete' && resolve();
      setTimeout(resolve, 3000);
    });
  }
  return peer.localDescription!.sdp;
}

/**
 * WebKit writes a name in place of this machine's address, and only a system
 * with mDNS finds it. A real voice has an address, so this one gets its own.
 */
function withAddress(sdp: string): string {
  const own = Object.values(networkInterfaces()).flat().find((it) => it?.family === 'IPv4' && !it.internal);
  return sdp.replace(/[0-9a-f-]{36}\.local/g, own?.address ?? '127.0.0.1');
}

export class DirectVoice {
  /** The start requests the page made. */
  readonly starts: Record<string, unknown>[] = [];
  /** How many of the next answers get lost on the way to the page. */
  lost = 0;
  /** The voice answers, and nobody is there. */
  unreachable = false;

  private constructor(readonly page: Page) {}

  /** Puts a direct voice behind every start of `caller`. */
  static async behind(caller: Page): Promise<DirectVoice> {
    const page = await caller.context().newPage();
    const webkit = caller.context().browser()?.browserType().name() === 'webkit';
    await page.goto('/__e2e/alone');
    const voice = new DirectVoice(page);
    // As the server does it: the same key is the same talk, with the same answer.
    const answers = new Map<string, Promise<string>>();
    await caller.route(/\/api\/(automations\/[^/]+\/live-sessions|experts\/voice-tests\/talk)$/, async (route) => {
      const body = route.request().postDataJSON() as Record<string, unknown>;
      voice.starts.push(body);
      const key = route.request().headers()['idempotency-key'] ?? `${voice.starts.length}`;
      if (!answers.has(key)) answers.set(key, page.evaluate(answer, {offer: String(body['offer']), hz: VOICE_HZ}));
      let sdp = await answers.get(key)!;
      if (voice.lost-- > 0) return route.abort('connectionaborted');
      if (voice.unreachable) sdp = sdp.replace(/^a=candidate.*\r\n/gm, '');
      const transport = {type: 'webrtc', sdp: webkit ? withAddress(sdp) : sdp};
      const test = route.request().url().includes('/voice-tests/');
      await route.fulfill({
        status: 201,
        json: test ? {transport, delay_s: TEST_DELAY_S, max_duration_s: 300} : {job_id: JOB_ID, session_id: 'direct', transport},
      });
    });
    await caller.bringToFront();
    return voice;
  }

  speak(loud: boolean): Promise<void> {
    return this.page.evaluate((gain) => {
      (window as unknown as VoicePage).voice.volume.gain.value = gain;
    }, loud ? 0.5 : 0);
  }

  say(event: {type: string} & Record<string, unknown>): Promise<void> {
    return this.page.evaluate(
      (message) => (window as unknown as VoicePage).voice.events.send(JSON.stringify(message)),
      event,
    );
  }

  /** What the page said to the voice. */
  said(): Promise<Record<string, unknown>[]> {
    return this.page.evaluate(() => (window as unknown as VoicePage).voice.said);
  }

  /** The last second the voice heard, and its rate. */
  heard(): Promise<{samples: number[]; rate: number}> {
    return this.page.evaluate(() => {
      const {sound, rate} = (window as unknown as VoicePage).voice;
      return {samples: sound.slice(-rate), rate};
    });
  }

  /** The voice ends the talk. */
  hangUp(): Promise<void> {
    return this.page.evaluate(() => (window as unknown as VoicePage).voice.peer.close());
  }

  /** How the connection went, in the voice's eyes. */
  states(): Promise<string[]> {
    return this.page.evaluate(() => (window as unknown as VoicePage).voice.states);
  }
}
