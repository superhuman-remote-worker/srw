/**
 * The page's part of a live talk: opens the microphone, carries sound to and
 * from the voice, and passes on what is said about the talk.
 *
 * One file without dependencies. The Cockpit uses it, and a page elsewhere (a
 * wall display, a kiosk, a page inside a meeting bot) can copy it: it knows
 * neither Angular nor SRW's API.
 *
 * Sound travels in one of two ways, and the start's answer says which. Through
 * the voice gateway it is version 1 of the audio socket, documented in
 * docs/voice-gateway.md. A GPT-Live voice is reached directly over WebRTC; the
 * start then needs this page's offer, and the page works out by itself what the
 * gateway says otherwise: the state, and a voice that is to be quiet. The design
 * is knowledge-base/knowledge/features/browser_live_talk.md §4.2, §4.3, §4.15.
 *
 *     const talk = new LiveTalkClient({
 *       start: async (offer) => {
 *         // `offer: await offer()` only for a line that wants one.
 *         const answer = await fetch('/start-a-talk', {method: 'POST'});
 *         return answer.json();
 *       },
 *       onState: (state) => ...,        // listening, thinking, speaking
 *       onTranscript: (line) => ...,
 *       onEnd: (end) => ...,
 *     });
 *     button.onclick = () => talk.start().catch((error) => show(error.code));
 *
 * An instance is one talk. `start()` rejects when no talk came about, `onEnd`
 * is called once when one is over, and both leave the microphone released.
 */
/** Version of the audio socket's contract this file speaks. */
export const LIVE_TALK_VERSION = 1;

/** The wire's sound: 16 kHz, mono, PCM16 little endian, 20 ms a frame. */
const WIRE_RATE = 16_000;
const FRAME_SAMPLES = 320;
const FRAME_MS = (FRAME_SAMPLES / WIRE_RATE) * 1000;

/** Sound the socket may still hold before the page keeps new sound back: 200 ms. */
const MAX_BUFFERED_BYTES = 10 * FRAME_SAMPLES * 2;
/** Frames kept back meanwhile; the oldest is dropped, or the delay would build up. */
const MAX_WAITING_FRAMES = 10;
/** The gateway ends a talk after this long without sound; so does the page. */
const STALLED_MS = 5_000;

const RUNNING_MS = 3_000;
const READY_MS = 10_000;

/** The direct way: how long the offer waits for the network's addresses. */
const GATHER_MS = 1_500;
/** The direct way: how long the connection may take, which is there within a second or not at all. */
const CONNECT_MS = 6_000;
/** The direct way: how long an end has to get across before the connection goes. */
const LEAVE_MS = 15_000;
/** The direct way: a voice as loud as this is heard, and quiet for this long it pauses. */
const HEARD = 0.005;
const PAUSE_MS = 600;
/** The direct way: the person speaks when they are this much louder than their room. */
const ABOVE_ROOM = 3;

/** What the start answers: how the sound travels. */
export type LiveTalkTransport =
  /** To the voice gateway's audio socket. */
  | { type: 'websocket'; url: string; version: number; ticket: string }
  /** Straight to the voice; `sdp` answers this page's offer. */
  | { type: 'webrtc'; sdp: string };

export type LiveTalkState = 'listening' | 'thinking' | 'speaking';

export interface LiveTalkLine {
  id: string;
  speaker: 'user' | 'assistant';
  text: string;
  final: boolean;
}

/**
 * What is said arrives in pieces, often of half a word, and the last piece of
 * one side may come when the other has already begun: "… noch an", "Die Müll",
 * "?", "tonne …". The talk's own clock tells such a piece from something new:
 * measured, it starts 0 to 0.2 s after its speaker's last one, and a new
 * sentence seconds later.
 */
export interface SpokenAt {
  start_ms?: unknown;
  end_ms?: unknown;
}

const CONTINUES_MS = 500;

/** From the end of `before` to the start of `piece`; null when it is not known. */
function pauseMs(before: SpokenAt, piece: SpokenAt): number | null {
  const [began, ended, begins] = [before.start_ms, before.end_ms, piece.start_ms];
  const known = typeof began === 'number' && typeof ended === 'number' && typeof begins === 'number';
  return known && begins > began ? begins - ended : null;
}

/** Whether `piece` goes on where the same speaker's `before` ended. */
export function continues(before: SpokenAt, piece: SpokenAt): boolean {
  const pause = pauseMs(before, piece);
  return pause !== null && pause <= CONTINUES_MS;
}

/** The space between `text` and a piece after it: a piece brings its own, but not always after a pause. */
export function spaceBetween(text: string, before: SpokenAt, piece: SpokenAt, words: string): string {
  const pause = pauseMs(before, piece);
  return pause !== null && pause > CONTINUES_MS && /\S$/.test(text) && /^[\p{L}\p{N}]/u.test(words) ? ' ' : '';
}

export interface LiveTalkProblem {
  code: string;
  message: string;
  fatal: boolean;
}

export interface LiveTalkEnd {
  /**
   * `ended_here` when this page ended it; else what the gateway's `closed` said
   * (`remote_hangup`, `expired`, ...), or `connection_lost`, `gateway_failed`
   * and the like when the socket closed without a word. A voice reached directly
   * tells a page no reason: `unknown`.
   */
  reason: string;
  /** The last thing that failed in the talk, if anything did. */
  problem: LiveTalkProblem | null;
}

export type LiveTalkErrorCode =
  /** No AudioWorklet, WebSocket, WebRTC or microphone access: an old browser, or a page without HTTPS. */
  | 'unsupported'
  | 'microphone_refused'
  | 'microphone_missing'
  | 'microphone_busy'
  /** The browser does not let the page play sound; it wants a tap first. */
  | 'audio_blocked'
  /** The start function failed; its error is `cause`. */
  | 'start_failed'
  /** The start answered a way of carrying sound this file does not know. */
  | 'transport_unknown'
  | 'connection_failed'
  /** The talk was over before it could begin; the gateway's reason is `cause`. */
  | 'not_accepted'
  | 'ticket_refused'
  | 'version_refused'
  | 'already_connected'
  /** `end()` was called before the talk had begun. */
  | 'cancelled';

export class LiveTalkError extends Error {
  constructor(
    readonly code: LiveTalkErrorCode,
    override readonly cause?: unknown,
  ) {
    super(`live talk: ${code}`);
    this.name = 'LiveTalkError';
  }
}

export interface LiveTalkOptions {
  /**
   * Starts the talk at the server and answers how to connect. Called only once
   * microphone and sound output work, so a page that cannot talk starts none.
   * `offer` makes this page's WebRTC offer, for a line whose start wants one. It
   * holds the network addresses of this device: send it, and keep it nowhere.
   */
  start: (offer: () => Promise<string>) => Promise<{ transport: LiveTalkTransport }>;
  /** What the voice hears; absent = the microphone, opened and released here. */
  input?: MediaStream;
  /** For the microphone opened here. */
  microphone?: { noiseSuppression?: boolean; autoGainControl?: boolean; deviceId?: string };
  /**
   * Where the voice goes: the loudspeaker, `track` (then `voiceTrack` holds it,
   * for a meeting), or a function that connects the voice's node to whatever
   * the page builds, such as an effect.
   */
  output?: 'loudspeaker' | 'track' | ((voice: AudioNode) => void);
  /**
   * A short tone once microphone and loudspeaker work: the person hears that the
   * tap did something, and the browser's echo canceller hears the loudspeaker
   * before the greeting does.
   */
  tone?: boolean;
  /** Sound gathered before playing, against gaps on the way here. WebRTC does that by itself. */
  bufferMs?: number;
  /** A name for the gateway's log. */
  client?: string;
  /**
   * Where `LIVE_TALK_WORKLET` is served as a script, for a page whose content
   * security policy allows no `blob:` scripts.
   */
  workletUrl?: string;

  onState?: (state: LiveTalkState) => void;
  /** A piece of the transcript. The same `id` again replaces it. */
  onTranscript?: (line: LiveTalkLine) => void;
  /** 20 times a second: how loud the person and the voice are, 0 to 1. */
  onLevel?: (level: { input: number; voice: number }) => void;
  /** Something failed and the talk goes on. */
  onProblem?: (problem: LiveTalkProblem) => void;
  /**
   * The voice begins to sound. `waitedMs` is this page's part of the wait: from
   * the first sound's arrival here until the loudspeaker plays it.
   */
  onVoice?: (began: { waitedMs: number }) => void;
  /**
   * Every message without a callback of its own, as it came: a gateway's `timing`,
   * and on the direct way `session.delegation.created`, the voice asking the agent.
   */
  onMessage?: (message: Record<string, unknown>) => void;
  onEnd?: (end: LiveTalkEnd) => void;
}

/**
 * The sound's part, in the browser's audio thread. The context keeps the
 * device's own rate (Firefox joins no streams of different rates), so sound is
 * converted here. A hidden page's timers stop, this does not: it is what drives
 * the sending.
 *
 * In:  ArrayBuffer (the voice's PCM16), 'flush', 'stop', {mute}; {direct} when
 *      the voice comes in as sound, at the second input, and then {hush}.
 * Out: ArrayBuffer (20 ms of the microphone), {played, input, voice} every
 *      50 ms and when the voice's sound runs out, {began} when it begins to
 *      play, the ms its first sound has waited, {flushed}. `played` and
 *      `flushed` count samples of the voice's sound that went to the output.
 *      Directly: {input, voice, heard} every 50 ms, `heard` = also while hushed.
 */
export const LIVE_TALK_WORKLET = /* js */ `
const WIRE = ${WIRE_RATE}, FRAME = ${FRAME_SAMPLES}, REACH = 24, FINE = 256, FADE = 128;

// Sound written at one rate and read at another: a windowed sinc, REACH zero
// crossings to each side. Places count samples since the beginning.
class Line {
  constructor(from, to) {
    this.step = from / to;
    this.cut = from === to ? 1 : 0.9 * Math.min(1, to / from);
    this.reach = from === to ? 0 : Math.ceil(REACH / this.cut);
    this.wave = new Float32Array(REACH * FINE + 2);
    for (let i = 0; i <= REACH * FINE; i++) {
      const x = (Math.PI * i) / FINE, w = x / REACH;
      const window = 0.42 + 0.5 * Math.cos(w) + 0.08 * Math.cos(2 * w);
      this.wave[i] = this.cut * window * (i ? Math.sin(x) / x : 1);
    }
    this.ring = new Float32Array(8192);
    this.first = 0;  // what lies before it counts as silence
    this.got = 0;    // the end of what was written
    this.at = 0;     // where the next sample is read, also between two
  }
  write(samples, scale) {
    if (this.got + samples.length - this.at > this.ring.length - this.reach - 1) this.grow(samples.length);
    const mask = this.ring.length - 1;
    for (let i = 0; i < samples.length; i++) this.ring[this.got++ & mask] = samples[i] * scale;
  }
  grow(more) {
    let size = this.ring.length;
    while (this.got + more - this.at > size - this.reach - 1) size *= 2;
    const ring = new Float32Array(size), old = this.ring;
    for (let i = Math.max(this.first, this.got - old.length); i < this.got; i++)
      ring[i & (size - 1)] = old[i & (old.length - 1)];
    this.ring = ring;
  }
  read() {
    const at = this.at, mask = this.ring.length - 1;
    this.at += this.step;
    if (!this.reach) return at < this.got ? this.ring[at & mask] : 0;
    const last = Math.min(this.got - 1, Math.floor(at + this.reach));
    let sum = 0;
    for (let i = Math.max(this.first, Math.ceil(at - this.reach)); i <= last; i++) {
      const x = Math.min(Math.abs(i - at) * this.cut, REACH) * FINE, k = x | 0;
      sum += this.ring[i & mask] * (this.wave[k] + (x - k) * (this.wave[k + 1] - this.wave[k]));
    }
    return sum;
  }
}

class LiveTalk extends AudioWorkletProcessor {
  constructor(options) {
    super();
    this.up = new Line(sampleRate, WIRE);
    this.down = new Line(WIRE, sampleRate);
    this.silence = new Float32Array(128);
    this.frame = new Int16Array(FRAME);
    this.filled = 0;
    this.gather = options.processorOptions.bufferMs / 1000;
    this.waited = 0;       // how long the first sound has waited for more, in seconds
    this.playing = false;
    this.dropped = 0;      // the voice's samples that were never played
    this.dropTo = -1;      // a flush under way: everything before it goes
    this.fade = 0;
    this.muted = false;
    this.direct = false;
    this.hush = false;
    this.gain = 1;
    this.done = false;
    this.count = 0;
    this.input = 0;
    this.voice = 0;
    this.heard = 0;
    this.port.onmessage = ({data}) => {
      if (data instanceof ArrayBuffer) this.down.write(new Int16Array(data), 1 / 32768);
      else if (data === 'flush') { this.dropTo = this.down.got; this.fade = this.playing ? FADE : 0; if (!this.fade) this.drop(); }
      else if (data === 'stop') this.done = true;
      else if ('mute' in data) this.muted = data.mute;
      else if ('hush' in data) this.hush = data.hush;
      else this.direct = data.direct;
    };
  }
  played() { return Math.floor(Math.min(this.down.at, this.down.got)) - this.dropped; }
  drop() {
    const at = Math.min(Math.floor(this.down.at), this.dropTo);
    this.dropped += this.dropTo - at;
    this.down.at = this.down.first = this.dropTo;
    this.dropTo = -1;
    this.playing = false;
    this.waited = 0;
    this.port.postMessage({flushed: this.played()});
  }
  report() {
    this.port.postMessage({played: this.played(), input: Math.sqrt(this.input / this.count), voice: Math.sqrt(this.voice / this.count)});
    this.count = this.input = this.voice = 0;
  }
  process(inputs, outputs) {
    if (this.done) return false;
    const out = outputs[0][0], length = out.length, heard = inputs[0] && inputs[0][0];
    if (length > this.silence.length) this.silence = new Float32Array(length);

    // Nobody connected is silence too: the gateway ends a talk without sound.
    const input = heard && !this.muted ? heard : this.silence;
    for (let i = 0; i < length; i++) this.input += input[i] * input[i];
    if (this.direct) return this.pass(inputs[1] && inputs[1][0], out);
    this.up.write(input.subarray(0, length), 1);
    while (this.up.at + this.up.reach < this.up.got) {
      this.frame[this.filled++] = Math.max(-1, Math.min(1, this.up.read())) * 32767;
      if (this.filled === FRAME) {
        this.port.postMessage(this.frame.buffer, [this.frame.buffer]);
        this.frame = new Int16Array(FRAME);
        this.filled = 0;
      }
    }

    const down = this.down;
    if (!this.playing && down.got > down.at) {
      this.playing = (down.got - down.at) / WIRE >= this.gather || this.waited >= this.gather;
      if (this.playing) this.port.postMessage({began: this.waited * 1000});
      this.waited += length / sampleRate;
    }
    let ranOut = false;
    for (let i = 0; i < length; i++) {
      if (!this.playing) { out[i] = 0; continue; }
      out[i] = down.read();
      if (this.fade) {
        out[i] *= --this.fade / FADE;
        if (!this.fade || down.at >= this.dropTo) { this.fade = 0; this.drop(); }
      } else if (down.at >= down.got) {
        down.at = down.first = down.got;
        this.playing = false;
        this.waited = 0;
        ranOut = true;
      }
      this.voice += out[i] * out[i];
    }

    this.count += length;
    if (ranOut || this.count >= sampleRate / 20) this.report();
    return true;
  }
  // The browser carries the sound both ways; what is left is the voice's volume.
  pass(voice, out) {
    for (let i = 0; i < out.length; i++) {
      const sound = voice ? voice[i] : 0;
      this.gain = Math.max(0, Math.min(1, this.gain + (this.hush ? -1 : 1) / FADE));
      out[i] = sound * this.gain;
      this.heard += sound * sound;
      this.voice += out[i] * out[i];
    }
    this.count += out.length;
    if (this.count < sampleRate / 20) return true;
    this.port.postMessage({input: Math.sqrt(this.input / this.count), voice: Math.sqrt(this.voice / this.count), heard: Math.sqrt(this.heard / this.count)});
    this.count = this.input = this.voice = this.heard = 0;
    return true;
  }
}
registerProcessor('live-talk', LiveTalk);
`;

/** What a socket's close code means when no `closed` came before it. */
const CLOSE_CODES: Record<number, LiveTalkErrorCode> = {
  4401: 'ticket_refused',
  4406: 'version_refused',
  4409: 'already_connected',
};

const STATES: readonly string[] = ['listening', 'thinking', 'speaking'];

type WorkletMessage =
  | ArrayBuffer
  | { played: number; input: number; voice: number }
  | { input: number; voice: number; heard: number }
  | { began: number }
  | { flushed: number };

export class LiveTalkClient {
  /** The voice as a track, with `output: 'track'`. There from the start on. */
  voiceTrack: MediaStreamTrack | null = null;
  /**
   * The direct way: when the person was last heard while the voice was quiet, on
   * the clock of `performance.now()`. With `onVoice` a page can tell how long an
   * answer took, to about a tenth of a second.
   */
  heardAt: number | null = null;

  /** How this talk's sound travels, once its start has said it. */
  get transportType(): LiveTalkTransport['type'] | null {
    return this.transport?.type ?? null;
  }

  private phase: 'new' | 'starting' | 'talking' | 'over' = 'new';
  private context: AudioContext | null = null;
  /** Only the microphone opened here; a stream that was passed in stays the page's. */
  private microphone: MediaStream | null = null;
  private node: AudioWorkletNode | null = null;
  private readonly elements: HTMLAudioElement[] = [];
  private transport: LiveTalkTransport | null = null;
  private socket: WebSocket | null = null;
  /** The direct way, from the offer on. */
  private line: DirectLine | null = null;
  private offered: Promise<string> | null = null;
  /** What the person says on the direct way. */
  private sent: MediaStreamTrack[] = [];
  /** Lets go of whatever `start()` waits for when the talk is ended meanwhile. */
  private cancel: () => void = () => undefined;
  private readonly cancelled: Promise<never>;
  private heardSound: () => void = () => undefined;
  private waiting: ArrayBuffer[] = [];
  private stalledFrames = 0;
  private playedMs = 0;
  private problem: LiveTalkProblem | null = null;
  private muted = false;

  // What the page works out by itself on the direct way.
  private state: LiveTalkState | null = null;
  private sounding = false;
  private quietMs = 0;
  /** How loud the person's room is by itself. */
  private room = 1;
  private hushed = false;
  /** The voice asked the agent and has made no sound since. */
  private asked = false;
  /** The line that began last. */
  private said: LiveTalkLine | null = null;
  /** The last line of each side, and the last piece of it. */
  private readonly lastOf: Partial<Record<LiveTalkLine['speaker'], { line: LiveTalkLine; piece: Record<string, unknown> }>> = {};
  private away: ReturnType<typeof setTimeout> | undefined;

  constructor(private readonly options: LiveTalkOptions) {
    this.cancelled = new Promise((_, reject) => {
      this.cancel = () => reject(new LiveTalkError('cancelled'));
    });
    this.cancelled.catch(() => undefined);
  }

  /** Sound first, then the talk. Resolves when the talk is open. */
  async start(): Promise<void> {
    if (this.phase !== 'new') throw new Error('A LiveTalkClient is one talk; make a new one');
    this.phase = 'starting';
    try {
      await this.openSound();
      const transport = (this.transport = await this.startTalk());
      if (transport.type === 'webrtc') await this.connectDirectly(transport.sdp);
      else await this.connect(transport);
    } catch (error) {
      this.release();
      throw error instanceof LiveTalkError ? error : new LiveTalkError('connection_failed', error);
    }
  }

  /** The voice hears silence instead of the person. */
  mute(on: boolean): void {
    this.muted = on;
    this.node?.port.postMessage({ mute: on });
    for (const track of this.sent) track.enabled = !on;
  }

  /** The voice is to be quiet now. */
  interrupt(): void {
    if (this.line) this.hush(this.sounding);
    else this.send({ type: 'interrupt' });
  }

  /** Ends the talk, or gives up one that is still starting. */
  end(): void {
    if (this.phase === 'starting') {
      if (this.socket?.readyState === WebSocket.OPEN) this.send({ type: 'end' });
      else if (this.transport?.type === 'websocket') hangUp(this.transport, this.options.client);
      this.cancel();
      this.release();
    } else if (this.phase === 'talking') {
      this.send({ type: 'end' });
      this.finish('ended_here');
    }
  }

  // -- the start -------------------------------------------------------------

  private async openSound(): Promise<void> {
    const { input, output = 'loudspeaker', bufferMs = 60, workletUrl } = this.options;
    if (
      typeof AudioContext === 'undefined' ||
      typeof AudioWorkletNode === 'undefined' ||
      typeof WebSocket === 'undefined' ||
      (!input && !navigator.mediaDevices?.getUserMedia)
    ) {
      throw new LiveTalkError('unsupported');
    }
    // Inside the tap, before anything is waited for: afterwards a phone's
    // browser may no longer count the tap.
    const context = (this.context = new AudioContext({ latencyHint: 'interactive' }));
    void context.resume().catch(() => undefined);

    const stream = input ?? (await this.openMicrophone());
    await this.running(context);

    const url =
      workletUrl ?? URL.createObjectURL(new Blob([LIVE_TALK_WORKLET], { type: 'text/javascript' }));
    try {
      await this.unlessCancelled(context.audioWorklet.addModule(url));
    } catch (error) {
      throw error instanceof LiveTalkError ? error : new LiveTalkError('unsupported', error);
    } finally {
      if (!workletUrl) URL.revokeObjectURL(url);
    }

    const node = (this.node = new AudioWorkletNode(context, 'live-talk', {
      numberOfInputs: 2,
      numberOfOutputs: 1,
      outputChannelCount: [1],
      channelCount: 1,
      channelCountMode: 'explicit',
      channelInterpretation: 'speakers',
      processorOptions: { bufferMs },
    }));
    if (this.muted) node.port.postMessage({ mute: true });
    const first = new Promise<void>((resolve) => (this.heardSound = resolve));
    node.port.onmessage = ({ data }: MessageEvent<WorkletMessage>) => this.fromWorklet(data);
    if (input) this.playMuted(input);
    context.createMediaStreamSource(stream).connect(node);

    if (output === 'loudspeaker') {
      node.connect(context.destination);
    } else {
      // A node that leads nowhere may not run; a silent way out keeps its clock.
      node.connect(new GainNode(context, { gain: 0 })).connect(context.destination);
      if (output === 'track') {
        const track = context.createMediaStreamDestination();
        node.connect(track);
        this.voiceTrack = track.stream.getAudioTracks()[0];
      } else {
        output(node);
      }
    }
    if (this.options.tone) playTone(context);

    // A page whose sound never starts would be deaf and mute without noticing.
    await this.within(RUNNING_MS, first, 'audio_blocked');
    context.onstatechange = () => {
      // A phone call or the lock screen paused it; the gateway waits 5 s.
      if (this.phase === 'talking' && context.state !== 'closed') {
        void context.resume().catch(() => undefined);
      }
    };
  }

  /**
   * Chromium gives a remote WebRTC track to Web Audio only while an element
   * plays it as well.
   */
  private playMuted(stream: MediaStream): void {
    const element = new Audio();
    element.muted = true;
    element.srcObject = stream;
    void element.play().catch(() => undefined);
    this.elements.push(element);
  }

  private async openMicrophone(): Promise<MediaStream> {
    const { noiseSuppression = false, autoGainControl = true, deviceId } = this.options.microphone ?? {};
    let stream: MediaStream;
    try {
      stream = await navigator.mediaDevices.getUserMedia({
        audio: {
          // Plain `true`: "remote-only" ignores sound the page plays itself,
          // and not every system offers {exact: "all"}.
          echoCancellation: true,
          noiseSuppression,
          autoGainControl,
          ...(deviceId ? { deviceId } : {}),
        },
      });
    } catch (error) {
      throw new LiveTalkError(microphoneProblem(error), error);
    }
    if (this.phase === 'over') {
      // Given up while the browser still asked for the permission.
      stopTracks(stream);
      throw new LiveTalkError('cancelled');
    }
    this.microphone = stream;
    for (const track of stream.getAudioTracks()) {
      track.onended = () => {
        if (this.phase !== 'talking') return;
        this.failed({
          code: 'microphone_lost',
          message: 'The microphone is gone',
          fatal: false,
        });
      };
    }
    return stream;
  }

  /** The context plays, or this fails: a browser nobody tapped leaves it suspended. */
  private async running(context: AudioContext): Promise<void> {
    // Again, now that the microphone is open: some browsers allow sound then.
    void context.resume().catch(() => undefined);
    if (context.state === 'running') return;
    const runs = new Promise<void>((resolve) => {
      context.onstatechange = () => {
        if (context.state === 'running') resolve();
      };
    });
    await this.within(RUNNING_MS, runs, 'audio_blocked');
  }

  private async startTalk(): Promise<LiveTalkTransport> {
    let transport: LiveTalkTransport;
    try {
      const offer = () => (this.offered ??= this.makeOffer());
      const started = this.options.start(offer).then((answer) => {
        // Given up while the server was still at it: hang up at once, or the
        // line rings on for nobody and is busy for the next one.
        if (this.phase === 'over') {
          if (answer.transport?.type === 'websocket') hangUp(answer.transport, this.options.client);
          else if (answer.transport?.type === 'webrtc') this.line?.leave(answer.transport.sdp);
        }
        return answer.transport;
      });
      transport = await this.unlessCancelled(started);
    } catch (error) {
      throw error instanceof LiveTalkError ? error : new LiveTalkError('start_failed', error);
    }
    if (transport?.type === 'websocket') {
      // The line goes through the gateway, so an offer was not needed.
      this.line?.close();
      this.line = null;
    } else if (transport?.type !== 'webrtc' || !this.line) {
      throw new LiveTalkError('transport_unknown');
    }
    return transport;
  }

  /** This page's half of a connection straight to the voice. */
  private async makeOffer(): Promise<string> {
    if (typeof RTCPeerConnection === 'undefined') throw new LiveTalkError('unsupported');
    // A stream that was passed in stays as it is when this talk mutes or ends.
    this.sent = this.microphone
      ? this.microphone.getAudioTracks()
      : (this.options.input?.getAudioTracks() ?? []).map((track) => track.clone());
    for (const track of this.sent) track.enabled = !this.muted;
    const line = (this.line = new DirectLine(this.sent));
    line.peer.ontrack = ({ track, streams }) => {
      if (!this.context || !this.node) return;
      const voice = streams[0] ?? new MediaStream([track]);
      this.playMuted(voice);
      this.node.port.postMessage({ direct: true });
      this.context.createMediaStreamSource(voice).connect(this.node, 0, 1);
    };
    return line.offer();
  }

  private async connectDirectly(answer: string): Promise<void> {
    const { peer, events } = this.line!;
    const open = new Promise<void>((resolve, reject) => {
      const over = (reason: string) => {
        this.finish(reason);
        reject(new LiveTalkError('connection_failed'));
      };
      events.onopen = () => {
        this.phase = 'talking';
        resolve();
        this.derive();
      };
      events.onmessage = ({ data }: MessageEvent<string>) => this.fromVoice(data);
      // A voice that ends the talk closes the channel; its reason is no page's.
      events.onclose = () => over('unknown');
      peer.onconnectionstatechange = () => {
        clearTimeout(this.away);
        if (peer.connectionState === 'failed') over('connection_lost');
        else if (peer.connectionState === 'closed') over('unknown');
        else if (peer.connectionState === 'disconnected') {
          this.away = setTimeout(() => this.finish('connection_lost'), STALLED_MS);
        }
      };
    });
    open.catch(() => undefined);
    await this.unlessCancelled(peer.setRemoteDescription({ type: 'answer', sdp: answer }));
    await this.within(CONNECT_MS, open, 'connection_failed');
  }

  private async connect(transport: LiveTalkTransport & { type: 'websocket' }): Promise<void> {
    const socket = (this.socket = new WebSocket(transport.url));
    socket.binaryType = 'arraybuffer';
    const ready = new Promise<void>((resolve, reject) => {
      socket.onopen = () => this.send(hello(transport.ticket, this.options.client));
      socket.onmessage = ({ data }: MessageEvent<ArrayBuffer | string>) => {
        const message = this.fromGateway(data);
        if (message?.['type'] === 'closed') {
          return reject(new LiveTalkError('not_accepted', message['reason']));
        }
        if (message?.['type'] !== 'ready') return;
        if (!readsAsWire(message['audio'])) return reject(new LiveTalkError('version_refused'));
        this.phase = 'talking';
        resolve();
      };
      socket.onclose = ({ code }) => {
        if (this.phase === 'talking') {
          this.finish(CLOSE_CODES[code] ?? (code === 1011 ? 'gateway_failed' : 'connection_lost'));
        }
        reject(new LiveTalkError(CLOSE_CODES[code] ?? 'connection_failed'));
      };
    });
    await this.within(READY_MS, ready, 'connection_failed');
  }

  // -- the talk --------------------------------------------------------------

  /** One message; answers it when it is JSON, for the start's `ready`. */
  private fromGateway(data: ArrayBuffer | string): Record<string, unknown> | null {
    if (typeof data !== 'string') {
      // Frames are made of whole samples; half a one would shift all that follow.
      const sound = data.byteLength % 2 ? data.slice(0, -1) : data;
      this.node?.port.postMessage(sound, [sound]);
      return null;
    }
    const message = parse(data);
    if (!message) return null;
    switch (message['type']) {
      case 'ready':
        break;
      case 'state':
        // A state of a later version is none this page can show.
        if (STATES.includes(message['state'] as string)) {
          this.options.onState?.(message['state'] as LiveTalkState);
        }
        break;
      case 'transcript': {
        const { id, speaker, text, final } = message;
        if ((speaker === 'user' || speaker === 'assistant') && typeof text === 'string') {
          this.options.onTranscript?.({ id: String(id ?? ''), speaker, text, final: final !== false });
        }
        break;
      }
      case 'flush':
        this.node?.port.postMessage('flush');
        break;
      case 'error':
        this.failed({
          code: String(message['code'] ?? ''),
          message: String(message['message'] ?? ''),
          fatal: message['fatal'] === true,
        });
        break;
      case 'closed':
        if (this.phase === 'talking') this.finish(String(message['reason'] || 'unknown'));
        break;
      default:
        this.options.onMessage?.(message);
    }
    return message;
  }

  /** One event of a voice that is reached directly; it sends a page only a few. */
  private fromVoice(data: string): void {
    const event = parse(data);
    switch (event?.['type']) {
      case 'session.input_transcript.delta':
        this.say('user', event);
        break;
      case 'session.output_transcript.delta':
        this.say('assistant', event);
        break;
      case 'session.delegation.created':
        this.asked = true;
        this.derive();
        this.options.onMessage?.(event);
        break;
      case 'error': {
        const { code, message } = (event['error'] ?? {}) as Record<string, unknown>;
        this.failed({ code: String(code ?? ''), message: String(message ?? ''), fatal: false });
        break;
      }
      default:
        if (event) this.options.onMessage?.(event);
    }
  }

  /**
   * What one side says is one line until the other side speaks. The end of it
   * may come after that; it goes where it belongs and leaves the other line open.
   */
  private say(speaker: LiveTalkLine['speaker'], piece: Record<string, unknown>): void {
    const delta = piece['delta'];
    if (typeof delta !== 'string') return;
    const [last, own] = [this.said, this.lastOf[speaker]];
    let line: LiveTalkLine;
    if (own && (last?.speaker === speaker || continues(own.piece, piece))) {
      line = { ...own.line, text: own.line.text + spaceBetween(own.line.text, own.piece, piece, delta) + delta };
    } else {
      if (!delta.trim()) return;
      if (last) this.options.onTranscript?.({ ...last, final: true });
      line = { id: String(Number(last?.id ?? 0) + 1), speaker, text: delta.trimStart(), final: false };
    }
    this.lastOf[speaker] = { line, piece };
    const open = !last || Number(line.id) >= Number(last.id);
    if (open) this.said = line;
    this.options.onTranscript?.({ ...line, final: !open });
  }

  /** The next 50 ms of both: whether the voice speaks, and whether it paused. */
  private follow(heard: number, input: number): void {
    if (heard > HEARD) {
      this.quietMs = 0;
      if (!this.sounding) {
        this.asked = false;
        this.sounding = true;
        this.began(0);
      }
    } else {
      // The quietest moments are the room. It may get louder, but slowly.
      this.room = Math.min(input, Math.max(this.room, 1e-4) * 1.01);
      if (input > Math.max(HEARD, ABOVE_ROOM * this.room)) this.heardAt = performance.now();
      this.quietMs += 50;
      if (this.sounding && this.quietMs >= PAUSE_MS) {
        this.sounding = false;
        this.hush(false);
      }
    }
    this.derive();
  }

  /** The voice has no command to stop, so it goes on unheard until it pauses. */
  private hush(on: boolean): void {
    if (this.hushed === on) return;
    this.hushed = on;
    this.node?.port.postMessage({ hush: on });
    this.derive();
  }

  private began(waitedMs: number): void {
    const { baseLatency = 0, outputLatency = 0 } = this.context ?? {};
    const outputMs = (baseLatency + outputLatency) * 1000;
    this.options.onVoice?.({ waitedMs: Math.round(waitedMs + outputMs) });
  }

  private derive(): void {
    if (this.phase !== 'talking') return;
    const audible = this.sounding && !this.hushed;
    const state = audible ? 'speaking' : this.asked ? 'thinking' : 'listening';
    if (state === this.state) return;
    this.state = state;
    this.options.onState?.(state);
  }

  private fromWorklet(data: WorkletMessage): void {
    this.heardSound();
    if (data instanceof ArrayBuffer) {
      if (this.phase === 'talking') this.sendSound(data);
    } else if ('heard' in data) {
      this.options.onLevel?.({ input: data.input, voice: data.voice });
      this.follow(data.heard, data.input);
    } else if ('began' in data) {
      this.began(data.began);
    } else if ('flushed' in data) {
      this.playedMs = toMs(data.flushed);
      this.send({ type: 'flushed', played_ms: this.playedMs });
    } else {
      this.options.onLevel?.({ input: data.input, voice: data.voice });
      const ms = toMs(data.played);
      if (ms === this.playedMs || this.phase !== 'talking') return;
      this.playedMs = ms;
      this.send({ type: 'played', ms });
    }
  }

  /**
   * The microphone's next 20 ms. A connection that does not keep up gets the
   * newest sound and not the oldest. One that takes nothing for as long as the
   * gateway waits for sound is gone, also when the browser has not noticed.
   */
  private sendSound(frame: ArrayBuffer): void {
    const socket = this.socket;
    if (socket?.readyState !== WebSocket.OPEN) return;
    this.waiting.push(frame);
    if (this.waiting.length > MAX_WAITING_FRAMES) this.waiting.shift();
    if (socket.bufferedAmount > MAX_BUFFERED_BYTES) {
      if (++this.stalledFrames * FRAME_MS >= STALLED_MS) this.finish('connection_lost');
      return;
    }
    this.stalledFrames = 0;
    for (const waiting of this.waiting.splice(0)) socket.send(waiting);
  }

  private send(message: Record<string, unknown>): void {
    if (this.socket?.readyState === WebSocket.OPEN) this.socket.send(JSON.stringify(message));
  }

  private failed(problem: LiveTalkProblem): void {
    this.problem = problem;
    if (!problem.fatal) this.options.onProblem?.(problem);
  }

  // -- every end -------------------------------------------------------------

  private finish(reason: string): void {
    if (this.phase !== 'talking') return;
    this.release();
    this.options.onEnd?.({ reason, problem: this.problem });
  }

  /** Lets go of everything; safe to call twice. */
  private release(): void {
    this.phase = 'over';
    clearTimeout(this.away);
    this.line?.leave();
    this.sent.forEach((track) => track.stop());
    this.sent = [];
    stopTracks(this.microphone);
    this.microphone = null;
    for (const element of this.elements.splice(0)) element.srcObject = null;
    if (this.node) {
      this.node.port.onmessage = null;
      this.node.port.postMessage('stop');
      this.node.disconnect();
    }
    this.node = null;
    this.waiting = [];
    if (this.context) {
      this.context.onstatechange = null;
      if (this.context.state !== 'closed') void this.context.close().catch(() => undefined);
    }
    this.context = null;
    if (this.socket) {
      this.socket.onopen = this.socket.onmessage = this.socket.onclose = null;
      this.socket.close(1000);
    }
    this.socket = null;
  }

  private unlessCancelled<T>(work: Promise<T>): Promise<T> {
    return Promise.race([work, this.cancelled]);
  }

  private within<T>(ms: number, work: Promise<T>, otherwise: LiveTalkErrorCode): Promise<T> {
    let timer: ReturnType<typeof setTimeout>;
    const late = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new LiveTalkError(otherwise)), ms);
    });
    return this.unlessCancelled(Promise.race([work, late])).finally(() => clearTimeout(timer));
  }
}

/**
 * The page's connection straight to a voice. The page can say one thing on it,
 * that the talk is over, and a closed connection says nothing: the voice would
 * wait half a minute for the page to come back. So it outlives the talk until
 * its end has got across.
 */
class DirectLine {
  readonly peer = new RTCPeerConnection();
  /** The name is the voice's. */
  readonly events = this.peer.createDataChannel('oai-events');
  private leaving: ReturnType<typeof setTimeout> | undefined;
  private saidGoodbye = false;

  constructor(tracks: MediaStreamTrack[]) {
    for (const track of tracks) this.peer.addTrack(track);
  }

  /** The offer with this device's addresses, or without those that take too long. */
  async offer(): Promise<string> {
    const peer = this.peer;
    await peer.setLocalDescription();
    await new Promise<void>((resolve) => {
      const done = () => peer.iceGatheringState === 'complete' && resolve();
      peer.onicegatheringstatechange = done;
      setTimeout(resolve, GATHER_MS);
      done();
    });
    return peer.localDescription!.sdp;
  }

  /** Ends the talk at the voice, also one whose answer has come only now. */
  leave(answer?: string): void {
    const { peer, events } = this;
    clearTimeout(this.leaving);
    if (events.readyState === 'closed' || peer.connectionState === 'failed') return this.close();
    this.leaving = setTimeout(() => this.close(), LEAVE_MS);
    peer.ontrack = events.onmessage = null;
    events.onclose = () => this.close();
    peer.onconnectionstatechange = () => peer.connectionState === 'failed' && this.close();
    events.onopen = () => this.sayGoodbye();
    this.sayGoodbye();
    if (answer) peer.setRemoteDescription({ type: 'answer', sdp: answer }).catch(() => this.close());
  }

  close(): void {
    clearTimeout(this.leaving);
    this.peer.onconnectionstatechange = this.events.onclose = this.events.onopen = null;
    this.peer.close();
  }

  private sayGoodbye(): void {
    if (this.saidGoodbye || this.events.readyState !== 'open') return;
    this.saidGoodbye = true;
    this.events.send(JSON.stringify({ type: 'session.close' }));
  }
}

function hello(ticket: string, client: string | undefined): Record<string, unknown> {
  return { type: 'hello', version: LIVE_TALK_VERSION, ticket, ...(client ? { client } : {}) };
}

/** Takes up a talk only to end it. */
function hangUp(transport: LiveTalkTransport & { type: 'websocket' }, client: string | undefined): void {
  const socket = new WebSocket(transport.url);
  socket.onopen = () => {
    socket.send(JSON.stringify(hello(transport.ticket, client)));
    socket.send(JSON.stringify({ type: 'end' }));
    socket.close(1000);
  };
}

function parse(data: string): Record<string, unknown> | null {
  try {
    const message: unknown = JSON.parse(data);
    return message && typeof message === 'object' && !Array.isArray(message)
      ? (message as Record<string, unknown>)
      : null;
  } catch {
    return null;
  }
}

/** Whether `ready` names the sound this file sends and plays. Not named is fine. */
function readsAsWire(audio: unknown): boolean {
  const { in: input, out } = (audio ?? {}) as Record<string, unknown>;
  return [input, out].every((side) => {
    const { type = 'audio/pcm', rate = WIRE_RATE, channels = 1 } = (side ?? {}) as Record<string, unknown>;
    return type === 'audio/pcm' && rate === WIRE_RATE && channels === 1;
  });
}

/** Up, so that sound played to its end never reads as a little short of it. */
function toMs(samples: number): number {
  return Math.ceil((samples / WIRE_RATE) * 1000);
}

function stopTracks(stream: MediaStream | null): void {
  stream?.getTracks().forEach((track) => {
    track.onended = null;
    track.stop();
  });
}

function microphoneProblem(error: unknown): LiveTalkErrorCode {
  switch ((error as { name?: string } | null)?.name) {
    case 'NotAllowedError':
    case 'SecurityError':
      return 'microphone_refused';
    case 'NotFoundError':
    case 'OverconstrainedError':
      return 'microphone_missing';
    default:
      return 'microphone_busy';
  }
}

function playTone(context: AudioContext): void {
  const now = context.currentTime;
  const gain = new GainNode(context, { gain: 0 });
  gain.connect(context.destination);
  gain.gain.setValueAtTime(0, now);
  gain.gain.linearRampToValueAtTime(0.08, now + 0.02);
  gain.gain.setValueAtTime(0.08, now + 0.2);
  gain.gain.linearRampToValueAtTime(0, now + 0.26);
  const tone = new OscillatorNode(context, { frequency: 520 });
  tone.frequency.setValueAtTime(660, now + 0.12);
  tone.connect(gain);
  tone.start(now);
  tone.stop(now + 0.3);
}
