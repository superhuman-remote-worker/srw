/**
 * The page's part of a live talk: opens the microphone, carries sound to and
 * from the voice gateway's audio socket, and passes on what the gateway says.
 *
 * One file without dependencies. The Cockpit uses it, and a page elsewhere (a
 * wall display, a kiosk, a page inside a meeting bot) can copy it: it knows
 * neither Angular nor SRW's API. The contract it speaks is version 1 of the
 * audio socket, documented in docs/voice-gateway.md; the design is
 * knowledge-base/knowledge/features/browser_live_talk.md §4.2 and §4.3.
 *
 *     const talk = new LiveTalkClient({
 *       start: () => fetch('/start-a-talk', {method: 'POST'}).then((r) => r.json()),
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

/** What the start answers: how the sound travels. */
export interface LiveTalkTransport {
  type: string;
  url: string;
  version: number;
  ticket: string;
}

export type LiveTalkState = 'listening' | 'thinking' | 'speaking';

export interface LiveTalkLine {
  id: string;
  speaker: 'user' | 'assistant';
  text: string;
  final: boolean;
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
   * and the like when the socket closed without a word.
   */
  reason: string;
  /** The last thing that failed in the talk, if anything did. */
  problem: LiveTalkProblem | null;
}

export type LiveTalkErrorCode =
  /** No AudioWorklet, WebSocket or microphone access: an old browser, or a page without HTTPS. */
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
   */
  start: () => Promise<{ transport: LiveTalkTransport }>;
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
  /** Sound gathered before playing, against gaps on the way here. */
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
  /** Every message this file does not know, as it came. */
  onMessage?: (message: Record<string, unknown>) => void;
  onEnd?: (end: LiveTalkEnd) => void;
}

/**
 * The sound's part, in the browser's audio thread. The context keeps the
 * device's own rate (Firefox joins no streams of different rates), so sound is
 * converted here. A hidden page's timers stop, this does not: it is what drives
 * the sending.
 *
 * In:  ArrayBuffer (the voice's PCM16), 'flush', 'stop', {mute}.
 * Out: ArrayBuffer (20 ms of the microphone), {played, input, voice} every
 *      50 ms and when the voice's sound runs out, {flushed}. `played` and
 *      `flushed` count samples of the voice's sound that went to the output.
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
    this.done = false;
    this.count = 0;
    this.input = 0;
    this.voice = 0;
    this.port.onmessage = ({data}) => {
      if (data instanceof ArrayBuffer) this.down.write(new Int16Array(data), 1 / 32768);
      else if (data === 'flush') { this.dropTo = this.down.got; this.fade = this.playing ? FADE : 0; if (!this.fade) this.drop(); }
      else if (data === 'stop') this.done = true;
      else this.muted = data.mute;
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
    this.up.write(input.subarray(0, length), 1);
    for (let i = 0; i < length; i++) this.input += input[i] * input[i];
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
  | { flushed: number };

export class LiveTalkClient {
  /** The voice as a track, with `output: 'track'`. There from the start on. */
  voiceTrack: MediaStreamTrack | null = null;

  private phase: 'new' | 'starting' | 'talking' | 'over' = 'new';
  private context: AudioContext | null = null;
  /** Only the microphone opened here; a stream that was passed in stays the page's. */
  private microphone: MediaStream | null = null;
  private node: AudioWorkletNode | null = null;
  private element: HTMLAudioElement | null = null;
  private transport: LiveTalkTransport | null = null;
  private socket: WebSocket | null = null;
  /** Lets go of whatever `start()` waits for when the talk is ended meanwhile. */
  private cancel: () => void = () => undefined;
  private readonly cancelled: Promise<never>;
  private heardSound: () => void = () => undefined;
  private waiting: ArrayBuffer[] = [];
  private stalledFrames = 0;
  private playedMs = 0;
  private problem: LiveTalkProblem | null = null;
  private muted = false;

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
      this.transport = await this.startTalk();
      await this.connect(this.transport);
    } catch (error) {
      this.release();
      throw error instanceof LiveTalkError ? error : new LiveTalkError('connection_failed', error);
    }
  }

  /** The voice hears silence instead of the person. */
  mute(on: boolean): void {
    this.muted = on;
    this.node?.port.postMessage({ mute: on });
  }

  /** The voice is to be quiet now. */
  interrupt(): void {
    this.send({ type: 'interrupt' });
  }

  /** Ends the talk, or gives up one that is still starting. */
  end(): void {
    if (this.phase === 'starting') {
      if (this.socket?.readyState === WebSocket.OPEN) this.send({ type: 'end' });
      else if (this.transport) hangUp(this.transport, this.options.client);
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
      numberOfInputs: 1,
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
    if (input) {
      // Chromium gives a remote WebRTC track to Web Audio only while an
      // element plays it as well.
      this.element = new Audio();
      this.element.muted = true;
      this.element.srcObject = input;
      void this.element.play().catch(() => undefined);
    }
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
      const started = this.options.start().then((answer) => {
        // Given up while the server was still at it: hang up at once, or the
        // line rings on for nobody and is busy for the next one.
        if (this.phase === 'over') hangUp(answer.transport, this.options.client);
        return answer.transport;
      });
      transport = await this.unlessCancelled(started);
    } catch (error) {
      throw error instanceof LiveTalkError ? error : new LiveTalkError('start_failed', error);
    }
    if (transport?.type !== 'websocket') throw new LiveTalkError('transport_unknown');
    return transport;
  }

  private async connect(transport: LiveTalkTransport): Promise<void> {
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

  private fromWorklet(data: WorkletMessage): void {
    this.heardSound();
    if (data instanceof ArrayBuffer) {
      if (this.phase === 'talking') this.sendSound(data);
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
    stopTracks(this.microphone);
    this.microphone = null;
    if (this.element) this.element.srcObject = null;
    this.element = null;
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

function hello(ticket: string, client: string | undefined): Record<string, unknown> {
  return { type: 'hello', version: LIVE_TALK_VERSION, ticket, ...(client ? { client } : {}) };
}

/** Takes up a talk only to end it. */
function hangUp(transport: LiveTalkTransport, client: string | undefined): void {
  if (transport?.type !== 'websocket') return;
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
