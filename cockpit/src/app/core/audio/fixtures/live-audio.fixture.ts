import { LIVE_TALK_WORKLET } from '../live-talk-client';

/**
 * A browser's sound and socket for tests of a live talk. The audio thread is
 * the real one: `FakeAudio` runs the worklet's own code at the device's rate,
 * as far as a test tells its clock to go.
 */

type Message = unknown;

interface Processor {
  port: { onmessage: ((event: { data: Message }) => void) | null };
  process(inputs: Float32Array[][], outputs: Float32Array[][]): boolean;
}

/** The worklet's processor at one device rate; `sent` collects its messages. */
export function workletProcessor(
  sampleRate: number,
  bufferMs = 60,
  receive: (data: Message) => void = () => undefined,
): Processor & { tell(data: Message): void } {
  let Registered: (new (options: unknown) => Processor) | null = null;
  class Base {
    port = { onmessage: null, postMessage: (data: Message) => receive(data) };
  }
  const register = (_: string, processor: typeof Registered) => (Registered = processor);
  new Function('sampleRate', 'AudioWorkletProcessor', 'registerProcessor', LIVE_TALK_WORKLET)(
    sampleRate,
    Base,
    register,
  );
  const processor = new Registered!({ processorOptions: { bufferMs } });
  return Object.assign(processor, {
    tell: (data: Message) => processor.port.onmessage?.({ data }),
  });
}

export class FakeTrack {
  readyState: 'live' | 'ended' = 'live';
  enabled = true;
  onended: (() => void) | null = null;
  readonly clones: FakeTrack[] = [];
  stop(): void {
    this.readyState = 'ended';
  }
  clone(): FakeTrack {
    this.clones.push(new FakeTrack());
    return this.clones.at(-1)!;
  }
}

export class FakeStream {
  readonly tracks = [new FakeTrack()];
  getTracks(): FakeTrack[] {
    return this.tracks;
  }
  getAudioTracks(): FakeTrack[] {
    return this.tracks;
  }
  /** What the browser shows as "this page uses the microphone". */
  get open(): boolean {
    return this.tracks.some((track) => track.readyState === 'live');
  }
}

export class FakeNode {
  readonly to: FakeNode[] = [];
  /** The input of the last node it was connected to. */
  input = 0;
  connect<T extends FakeNode>(node: T, _ = 0, input = 0): T {
    this.to.push(node);
    this.input = input;
    return node;
  }
  disconnect(): void {
    this.to.length = 0;
  }
}

class FakeParam {
  setValueAtTime(): this {
    return this;
  }
  linearRampToValueAtTime(): this {
    return this;
  }
}

export class FakeSocket {
  static readonly OPEN = 1;
  static all: FakeSocket[] = [];
  readyState = 0;
  bufferedAmount = 0;
  binaryType = 'blob';
  closedWith: number | undefined;
  readonly sent: (Record<string, unknown> | ArrayBuffer)[] = [];
  onopen: (() => void) | null = null;
  onmessage: ((event: { data: unknown }) => void) | null = null;
  onclose: ((event: { code: number }) => void) | null = null;

  constructor(readonly url: string) {
    FakeSocket.all.push(this);
  }
  send(data: string | ArrayBuffer): void {
    this.sent.push(typeof data === 'string' ? JSON.parse(data) : data);
  }
  close(code?: number): void {
    this.closedWith = code;
    this.readyState = 3;
  }

  // -- the gateway's side
  open(): void {
    this.readyState = 1;
    this.onopen?.();
  }
  say(message: Record<string, unknown> | string | ArrayBuffer): void {
    const binary = message instanceof ArrayBuffer || typeof message === 'string';
    this.onmessage?.({ data: binary ? message : JSON.stringify(message) });
  }
  drop(code: number): void {
    this.readyState = 3;
    this.onclose?.({ code });
  }
  get messages(): Record<string, unknown>[] {
    return this.sent.filter((data) => !(data instanceof ArrayBuffer)) as Record<string, unknown>[];
  }
  /** Everything heard from the page, as samples of 16 kHz sound. */
  get sound(): Float32Array {
    const frames = this.sent.filter((data) => data instanceof ArrayBuffer) as ArrayBuffer[];
    return Float32Array.from(frames.flatMap((frame) => [...new Int16Array(frame)]), (v) => v / 32768);
  }
}

/** The page's connection straight to the voice; a test is the other side. */
export class FakePeer {
  static all: FakePeer[] = [];
  static readonly OFFER = 'v=0 offer of the page';
  connectionState = 'new';
  iceGatheringState = 'new';
  localDescription: { type: string; sdp: string } | null = null;
  remote: { type: string; sdp: string } | null = null;
  closed = false;
  readonly tracks: FakeTrack[] = [];
  readonly sent: Record<string, unknown>[] = [];
  onconnectionstatechange: (() => void) | null = null;
  onicegatheringstatechange: (() => void) | null = null;
  ontrack: ((event: { track: FakeTrack; streams: FakeStream[] }) => void) | null = null;
  readonly channel = {
    label: '',
    readyState: 'connecting',
    onopen: null as (() => void) | null,
    onmessage: null as ((event: { data: unknown }) => void) | null,
    onclose: null as (() => void) | null,
    send: (data: string) => void this.sent.push(JSON.parse(data)),
  };

  constructor() {
    FakePeer.all.push(this);
  }
  createDataChannel(label: string): unknown {
    this.channel.label = label;
    return this.channel;
  }
  addTrack(track: FakeTrack): void {
    this.tracks.push(track);
  }
  setLocalDescription(): Promise<void> {
    this.iceGatheringState = 'gathering';
    this.localDescription = { type: 'offer', sdp: 'v=0 without an address' };
    return Promise.resolve();
  }
  setRemoteDescription(description: { type: string; sdp: string }): Promise<void> {
    // As a browser does: one answer to one offer, and none on a closed connection.
    if (this.remote || this.closed) return Promise.reject(new Error('InvalidStateError'));
    this.remote = description;
    return Promise.resolve();
  }
  close(): void {
    this.closed = true;
    this.connectionState = 'closed';
    this.channel.readyState = 'closed';
  }

  // -- the browser's and the voice's side
  gathered(): void {
    this.iceGatheringState = 'complete';
    this.localDescription = { type: 'offer', sdp: FakePeer.OFFER };
    this.onicegatheringstatechange?.();
  }
  open(): void {
    this.ontrack?.({ track: new FakeTrack(), streams: [new FakeStream()] });
    this.state('connected');
    this.channel.readyState = 'open';
    this.channel.onopen?.();
  }
  state(connectionState: string): void {
    this.connectionState = connectionState;
    this.onconnectionstatechange?.();
  }
  say(event: Record<string, unknown> | string): void {
    this.channel.onmessage?.({ data: typeof event === 'string' ? event : JSON.stringify(event) });
  }
  hangUp(): void {
    this.channel.readyState = 'closed';
    this.channel.onclose?.();
  }
}

export interface FakeAudioOptions {
  sampleRate?: number;
  /** The state a new context has, and whether `resume()` changes it. */
  blocked?: boolean;
  /** What `getUserMedia` refuses with. */
  microphoneError?: string;
}

/** Puts the browser's sound in place of jsdom's missing one. */
export class FakeAudio {
  static readonly names = ['AudioContext', 'AudioWorkletNode', 'GainNode', 'OscillatorNode', 'WebSocket', 'Audio', 'RTCPeerConnection'];

  readonly sampleRate: number;
  readonly microphone = new FakeStream();
  readonly asked: MediaStreamConstraints[] = [];
  readonly contexts: { state: string; onstatechange: (() => void) | null }[] = [];
  readonly elements: { muted: boolean; srcObject: unknown }[] = [];
  readonly tones: { started: boolean }[] = [];
  node: FakeNode | null = null;
  source: FakeNode | null = null;
  readonly sources: (FakeNode & { stream: unknown })[] = [];
  trackOutput: FakeNode | null = null;
  destination = new FakeNode();
  /** What the loudspeaker played so far. */
  played: number[] = [];
  /** Answers the permission prompt; `getUserMedia` waits for it when set. */
  permission: Promise<void> = Promise.resolve();
  private processor: ReturnType<typeof workletProcessor> | null = null;
  private time = 0;
  private stopped = false;
  private readonly before = new Map<string, unknown>();

  constructor(readonly options: FakeAudioOptions = {}) {
    this.sampleRate = options.sampleRate ?? 48_000;
  }

  install(): this {
    // eslint-disable-next-line @typescript-eslint/no-this-alias
    const audio = this;
    const scope = globalThis as unknown as Record<string, unknown>;
    for (const name of FakeAudio.names) this.before.set(name, scope[name]);
    FakeSocket.all = [];
    FakePeer.all = [];

    class Context {
      state = 'suspended';
      sampleRate = audio.sampleRate;
      currentTime = 0;
      destination = audio.destination;
      onstatechange: (() => void) | null = null;
      audioWorklet = { addModule: () => Promise.resolve() };
      constructor() {
        audio.contexts.push(this);
      }
      resume(): Promise<void> {
        // A browser that blocks sound leaves the promise open for ever.
        if (audio.options.blocked) return new Promise(() => undefined);
        this.state = 'running';
        this.onstatechange?.();
        return Promise.resolve();
      }
      close(): Promise<void> {
        this.state = 'closed';
        return Promise.resolve();
      }
      createMediaStreamSource(stream: unknown): FakeNode {
        audio.sources.push(Object.assign(new FakeNode(), { stream }));
        return (audio.source = audio.sources.at(-1)!);
      }
      createMediaStreamDestination(): FakeNode {
        audio.trackOutput = Object.assign(new FakeNode(), { stream: new FakeStream() });
        return audio.trackOutput;
      }
    }
    class Worklet extends FakeNode {
      onmessage: ((event: { data: Message }) => void) | null = null;
      port: { onmessage: ((event: { data: Message }) => void) | null; postMessage(data: Message): void };
      constructor(_: unknown, __: string, options: { processorOptions: { bufferMs: number } }) {
        super();
        audio.node = this;
        const port = (this.port = {
          onmessage: null as ((event: { data: Message }) => void) | null,
          postMessage: (data: Message) => audio.processor!.tell(data),
        });
        audio.processor = workletProcessor(audio.sampleRate, options.processorOptions.bufferMs, (data) =>
          port.onmessage?.({ data }),
        );
        // The browser's audio thread runs from here on.
        queueMicrotask(() => audio.run(25));
      }
    }
    class Gain extends FakeNode {
      gain = new FakeParam();
    }
    class Oscillator extends FakeNode {
      frequency = new FakeParam();
      started = false;
      constructor() {
        super();
        audio.tones.push(this);
      }
      start(): void {
        this.started = true;
      }
      stop(): void {
        /* a tone ends by itself */
      }
    }
    class Element {
      muted = false;
      srcObject: unknown = null;
      constructor() {
        audio.elements.push(this);
      }
      play(): Promise<void> {
        return Promise.resolve();
      }
    }
    Object.assign(scope, {
      AudioContext: Context,
      AudioWorkletNode: Worklet,
      GainNode: Gain,
      OscillatorNode: Oscillator,
      WebSocket: FakeSocket,
      Audio: Element,
      RTCPeerConnection: FakePeer,
    });
    Object.defineProperty(navigator, 'mediaDevices', {
      configurable: true,
      value: {
        getUserMedia: async (constraints: MediaStreamConstraints) => {
          this.asked.push(constraints);
          await this.permission;
          if (this.options.microphoneError) {
            throw Object.assign(new Error('no'), { name: this.options.microphoneError });
          }
          return this.microphone;
        },
      },
    });
    return this;
  }

  uninstall(): void {
    Object.assign(globalThis, Object.fromEntries(this.before));
    Reflect.deleteProperty(navigator, 'mediaDevices');
  }

  /**
   * Lets the audio thread go on for `ms`; `person` is what the microphone hears,
   * `voice` what comes from the voice directly, once it is connected.
   */
  run(
    ms: number,
    person: (seconds: number) => number = () => 0,
    voice: (seconds: number) => number = () => 0,
  ): void {
    const until = this.time + Math.round((ms / 1000) * this.sampleRate);
    while (this.time < until && !this.stopped) {
      const block = (sound: (seconds: number) => number) =>
        Float32Array.from({ length: 128 }, (_, i) => sound((this.time + i) / this.sampleRate));
      const direct = this.sources.some((source) => source.input === 1);
      const output = new Float32Array(128);
      if (!this.processor!.process([[block(person)], direct ? [block(voice)] : []], [[output]])) this.stopped = true;
      else this.played.push(...output);
      this.time += 128;
    }
  }

  /** Whether the audio thread was told to stop. */
  get ended(): boolean {
    this.run(5);
    return this.stopped;
  }
}

export function sine(hz: number, amplitude = 0.5): (seconds: number) => number {
  return (seconds) => amplitude * Math.sin(2 * Math.PI * hz * seconds);
}

/** `ms` of a tone as the gateway sends it, in frames of 20 ms. */
export function voiceFrames(hz: number, ms: number, amplitude = 0.5): ArrayBuffer[] {
  const wave = sine(hz, amplitude);
  return Array.from({ length: ms / 20 }, (_, frame) =>
    Int16Array.from({ length: 320 }, (__, i) => Math.round(wave((frame * 320 + i) / 16_000) * 32767)).buffer,
  );
}

/** Pitch of one steady tone: its upward zero crossings, placed between samples. */
export function pitch(samples: ArrayLike<number>, rate: number): number {
  let first = -1;
  let last = -1;
  let count = 0;
  for (let i = 1; i < samples.length; i++) {
    if (samples[i - 1] < 0 && samples[i] >= 0) {
      last = i - samples[i] / (samples[i] - samples[i - 1]);
      if (first < 0) first = last;
      else count++;
    }
  }
  return (count * rate) / (last - first);
}

export function loudness(samples: ArrayLike<number>): number {
  let sum = 0;
  for (let i = 0; i < samples.length; i++) sum += samples[i] * samples[i];
  return Math.sqrt(sum / samples.length);
}
