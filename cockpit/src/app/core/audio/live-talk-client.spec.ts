import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  FakeAudio,
  FakeAudioOptions,
  FakeNode,
  FakeSocket,
  FakeStream,
  loudness,
  pitch,
  sine,
  voiceFrames,
} from './fixtures/live-audio.fixture';
import { LiveTalkClient, LiveTalkOptions } from './live-talk-client';

const TRANSPORT = { type: 'websocket', url: 'wss://srw.example/live-audio', version: 1, ticket: 'ticket-7c1' };
const READY = {
  type: 'ready',
  version: 1,
  session_id: 'live_1',
  audio: {
    in: { type: 'audio/pcm', rate: 16_000, channels: 1 },
    out: { type: 'audio/pcm', rate: 16_000, channels: 1 },
  },
};

let audio: FakeAudio;

function browser(options: FakeAudioOptions = {}): FakeAudio {
  audio?.uninstall();
  return (audio = new FakeAudio(options).install());
}

/** Lets everything that waits for a promise go on. */
const settle = () => new Promise((resolve) => setTimeout(resolve));

function client(options: Partial<LiveTalkOptions> = {}) {
  const heard = {
    states: [] as string[],
    lines: [] as unknown[],
    problems: [] as unknown[],
    messages: [] as unknown[],
    ends: [] as unknown[],
  };
  const start = vi.fn(async () => ({ transport: TRANSPORT }));
  const talk = new LiveTalkClient({
    start,
    onState: (state) => heard.states.push(state),
    onTranscript: (line) => heard.lines.push(line),
    onProblem: (problem) => heard.problems.push(problem),
    onMessage: (message) => heard.messages.push(message),
    onEnd: (end) => heard.ends.push(end),
    ...options,
  });
  return { talk, start, heard };
}

/** A talk that is open: the gateway has said `ready`. */
async function talking(options: Partial<LiveTalkOptions> = {}) {
  const made = client(options);
  const opened = made.talk.start();
  await settle();
  const socket = FakeSocket.all[0];
  socket.open();
  socket.say(READY);
  await opened;
  socket.sent.length = 0;
  return { ...made, socket };
}

beforeEach(() => browser());
afterEach(() => {
  vi.useRealTimers();
  audio.uninstall();
});

describe('the start of a live talk', () => {
  it('opens the microphone, checks the sound, starts the talk, and says hello with the ticket', async () => {
    const { talk, start } = client({ client: 'cockpit' });
    let allow = () => undefined as void;
    audio.permission = new Promise((resolve) => (allow = resolve));
    const opened = talk.start();
    // Made inside the tap; the microphone is asked for in the same moment.
    expect(audio.contexts).toHaveLength(1);
    expect(audio.asked).toEqual([
      { audio: { echoCancellation: true, noiseSuppression: false, autoGainControl: true } },
    ]);
    await settle();
    expect(start).not.toHaveBeenCalled();

    allow();
    await settle();
    expect(start).toHaveBeenCalledTimes(1);
    const [socket] = FakeSocket.all;
    expect(socket.url).toBe('wss://srw.example/live-audio');
    expect(socket.url).not.toContain('ticket');
    expect(socket.binaryType).toBe('arraybuffer');
    expect(socket.sent).toEqual([]);
    socket.open();
    expect(socket.sent).toEqual([{ type: 'hello', version: 1, ticket: 'ticket-7c1', client: 'cockpit' }]);

    // Nothing but the hello before the gateway is ready.
    audio.run(200, sine(440));
    expect(socket.sent).toHaveLength(1);
    socket.say(READY);
    await opened;
    audio.run(200, sine(440));
    expect(socket.sound.length).toBeGreaterThan(0);
  });

  it('takes the microphone settings the page asks for', async () => {
    await talking({ microphone: { noiseSuppression: true, autoGainControl: false, deviceId: 'desk' } });
    expect(audio.asked[0]).toEqual({
      audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: false, deviceId: 'desk' },
    });
  });

  it('works with a stream that was passed in: played muted for Chromium, and left open at the end', async () => {
    const meeting = new FakeStream();
    const { talk, socket } = await talking({ input: meeting as unknown as MediaStream });
    expect(audio.asked).toEqual([]);
    expect(audio.elements).toMatchObject([{ muted: true, srcObject: meeting }]);
    audio.run(100, sine(300));
    expect(socket.sound.length).toBeGreaterThan(0);
    talk.end();
    expect(meeting.open).toBe(true);
    expect(audio.elements[0].srcObject).toBeNull();
  });

  it('plays on the loudspeaker, into a track, or into whatever the page builds', async () => {
    await talking();
    expect(audio.node!.to).toEqual([audio.destination]);

    browser();
    const track = await talking({ output: 'track' });
    expect(track.talk.voiceTrack).toBe((audio.trackOutput as unknown as { stream: FakeStream }).stream.tracks[0]);
    expect(audio.node!.to).toContain(audio.trackOutput);
    expect(audio.node!.to).not.toContain(audio.destination);

    browser();
    const effect = new FakeNode();
    await talking({ output: (voice) => voice.connect(effect as unknown as AudioNode) });
    expect(audio.node!.to).toContain(effect);
    expect(audio.node!.to).not.toContain(audio.destination);
  });

  it('plays its tone only when the page wants one', async () => {
    await talking();
    expect(audio.tones).toEqual([]);
    browser();
    await talking({ tone: true });
    expect(audio.tones).toMatchObject([{ started: true }]);
  });

  it('is one talk: a second start is refused', async () => {
    const { talk } = await talking();
    await expect(talk.start()).rejects.toThrow('one talk');
  });
});

describe('a start that brings no talk about', () => {
  async function refused(options: Partial<LiveTalkOptions> = {}) {
    const made = client(options);
    const error = made.talk.start().then(
      () => 'started',
      (failure) => failure,
    );
    await settle();
    return { ...made, error };
  }

  it.each([
    ['NotAllowedError', 'microphone_refused'],
    ['NotFoundError', 'microphone_missing'],
    ['NotReadableError', 'microphone_busy'],
  ])('%s: %s, before the talk is started', async (name, code) => {
    browser({ microphoneError: name });
    const { error, start } = await refused();
    expect(await error).toMatchObject({ code });
    expect(start).not.toHaveBeenCalled();
    expect(audio.contexts[0].state).toBe('closed');
  });

  it('a browser that lets the page play nothing: no talk, and the microphone is let go', async () => {
    browser({ blocked: true });
    vi.useFakeTimers();
    const { talk, start } = client();
    const error = talk.start().catch((failure) => failure);
    await vi.advanceTimersByTimeAsync(3_000);
    expect(await error).toMatchObject({ code: 'audio_blocked' });
    expect(start).not.toHaveBeenCalled();
    expect(audio.microphone.open).toBe(false);
  });

  it('a browser without what it takes', async () => {
    Reflect.deleteProperty(navigator, 'mediaDevices');
    const { error, start } = await refused();
    expect(await error).toMatchObject({ code: 'unsupported' });
    expect(start).not.toHaveBeenCalled();
  });

  it('a server that refuses: its answer is the cause', async () => {
    const answer = { status: 409 };
    const { error } = await refused({ start: () => Promise.reject(answer) });
    expect(await error).toMatchObject({ code: 'start_failed', cause: answer });
    expect(audio.microphone.open).toBe(false);
    expect(audio.contexts[0].state).toBe('closed');
    expect(FakeSocket.all).toEqual([]);
  });

  it('a way of carrying sound this file does not know', async () => {
    const { error } = await refused({ start: async () => ({ transport: { ...TRANSPORT, type: 'pigeon' } }) });
    expect(await error).toMatchObject({ code: 'transport_unknown' });
    expect(audio.microphone.open).toBe(false);
  });

  it.each([
    [4401, 'ticket_refused'],
    [4406, 'version_refused'],
    [4409, 'already_connected'],
    [4400, 'connection_failed'],
    [1006, 'connection_failed'],
  ])('a gateway that closes with %i: %s', async (code, expected) => {
    const { error, heard } = await refused();
    FakeSocket.all[0].open();
    FakeSocket.all[0].drop(code);
    expect(await error).toMatchObject({ code: expected });
    expect(audio.microphone.open).toBe(false);
    expect(heard.ends).toEqual([]);
  });

  it('a gateway that never gets ready', async () => {
    vi.useFakeTimers();
    const { talk } = client();
    const error = talk.start().catch((failure) => failure);
    await vi.advanceTimersByTimeAsync(9_000);
    FakeSocket.all[0].open();
    await vi.advanceTimersByTimeAsync(1_100);
    expect(await error).toMatchObject({ code: 'connection_failed' });
    expect(audio.microphone.open).toBe(false);
    expect(FakeSocket.all[0].closedWith).toBe(1000);
  });

  it('a gateway whose sound is another one', async () => {
    const { error } = await refused();
    FakeSocket.all[0].open();
    FakeSocket.all[0].say({ ...READY, audio: { ...READY.audio, out: { type: 'audio/pcm', rate: 24_000 } } });
    expect(await error).toMatchObject({ code: 'version_refused' });
    expect(audio.microphone.open).toBe(false);
  });

  it.each([['busy', 1000], ['rejected', 1000], ['voice_failed', 1011]])(
    'a talk that is over before it is ready (%s) says so, not that nobody answered',
    async (reason, code) => {
      const { talk, heard } = client();
      const opened = talk.start().catch((error) => error);
      await settle();
      const [socket] = FakeSocket.all;
      socket.open();
      socket.say({ type: 'closed', reason });
      socket.drop(code);
      expect(await opened).toMatchObject({ code: 'not_accepted', cause: reason });
      expect(audio.microphone.open).toBe(false);
      expect(heard.ends).toEqual([]);
    },
  );

  it('given up at the permission prompt: the microphone that comes afterwards is closed', async () => {
    let allow = () => undefined as void;
    audio.permission = new Promise((resolve) => (allow = resolve));
    const { talk, error, start } = await refused();
    talk.end();
    allow();
    expect(await error).toMatchObject({ code: 'cancelled' });
    await settle();
    expect(audio.microphone.open).toBe(false);
    expect(start).not.toHaveBeenCalled();
  });

  it('given up while the server starts it: the talk that comes afterwards is hung up', async () => {
    let answer = (_: { transport: typeof TRANSPORT }) => undefined as void;
    const { talk, error } = await refused({ start: () => new Promise((resolve) => (answer = resolve)) });
    talk.end();
    expect(await error).toMatchObject({ code: 'cancelled' });
    expect(audio.microphone.open).toBe(false);
    expect(FakeSocket.all).toEqual([]);

    answer({ transport: TRANSPORT });
    await settle();
    const [socket] = FakeSocket.all;
    socket.open();
    expect(socket.sent).toEqual([{ type: 'hello', version: 1, ticket: 'ticket-7c1' }, { type: 'end' }]);
    expect(socket.closedWith).toBe(1000);
  });

  it('given up while it connects: the talk is ended, not left to ring', async () => {
    const { talk, error } = await refused();
    talk.end();
    expect(await error).toMatchObject({ code: 'cancelled' });
    // The first socket had said nothing yet, so a second one hangs up.
    expect(FakeSocket.all[0].closedWith).toBe(1000);
    FakeSocket.all[1].open();
    expect(FakeSocket.all[1].messages.map((message) => message['type'])).toEqual(['hello', 'end']);

    browser();
    const later = await refused();
    FakeSocket.all[0].open();
    later.talk.end();
    expect(await later.error).toMatchObject({ code: 'cancelled' });
    expect(FakeSocket.all[0].messages.map((message) => message['type'])).toEqual(['hello', 'end']);
    expect(FakeSocket.all).toHaveLength(1);
  });
});

describe('what the page sends', () => {
  it('sends what the microphone hears, at its pitch, silence included', async () => {
    const { socket } = await talking();
    audio.run(1000, sine(587.3));
    const spoken = socket.sound;
    expect(pitch(spoken.subarray(3200, 14_000), 16_000)).toBeCloseTo(587.3, 0);
    audio.run(1000);
    expect(socket.sound.length - spoken.length).toBeGreaterThan(15_000);
  });

  it('sends silence while it is muted, also when it was muted before the talk', async () => {
    const { talk, socket } = await talking();
    audio.run(200, sine(440));
    expect(loudness(socket.sound)).toBeGreaterThan(0.1);
    talk.mute(true);
    socket.sent.length = 0;
    audio.run(400, sine(440));
    expect(socket.sound.length).toBeGreaterThan(6000);
    expect(loudness(socket.sound.subarray(640))).toBe(0);
    talk.mute(false);
    audio.run(200, sine(440));
    expect(loudness(socket.sound.subarray(-1600))).toBeGreaterThan(0.1);

    browser();
    const made = client();
    made.talk.mute(true);
    const opened = made.talk.start();
    await settle();
    FakeSocket.all[0].open();
    FakeSocket.all[0].say(READY);
    await opened;
    audio.run(400, sine(440));
    expect(loudness(FakeSocket.all[0].sound)).toBe(0);
  });

  it('says how much of the voice was really played, not how much has arrived', async () => {
    const { socket } = await talking();
    for (const frame of voiceFrames(500, 1000)) socket.say(frame);
    expect(socket.messages).toEqual([]);
    audio.run(500);
    const halfway = socket.messages.at(-1)!;
    expect(halfway['type']).toBe('played');
    expect(halfway['ms']).toBeGreaterThan(400);
    expect(halfway['ms']).toBeLessThanOrEqual(500);
    audio.run(700);
    expect(socket.messages.at(-1)).toEqual({ type: 'played', ms: 1000 });
    // Nothing plays, so there is nothing new to say.
    const count = socket.messages.length;
    audio.run(500);
    expect(socket.messages).toHaveLength(count);
  });

  it('interrupts and ends with the words of the contract', async () => {
    const { talk, socket } = await talking();
    talk.interrupt();
    expect(socket.messages).toEqual([{ type: 'interrupt' }]);
    talk.end();
    expect(socket.messages).toEqual([{ type: 'interrupt' }, { type: 'end' }]);
    expect(socket.closedWith).toBe(1000);
  });

  it('drops the oldest sound when the connection does not keep up, and goes on with the newest', async () => {
    const { socket } = await talking();
    audio.run(200, sine(400));
    socket.sent.length = 0;
    socket.bufferedAmount = 50_000;
    audio.run(1600, sine(400));
    audio.run(400, sine(1200));
    expect(socket.sound.length).toBe(0);
    socket.bufferedAmount = 0;
    audio.run(40, sine(1200));
    // Two seconds were held up; at most 200 ms of them are sent, the last ones.
    expect(socket.sound.length / 16).toBeLessThanOrEqual(240);
    expect(socket.sound.length / 16).toBeGreaterThanOrEqual(200);
    expect(pitch(socket.sound, 16_000)).toBeCloseTo(1200, -1);
  });

  it('takes a connection that carries nothing for 5 s for lost', async () => {
    const { socket, heard } = await talking();
    socket.bufferedAmount = 50_000;
    audio.run(4_800);
    expect(heard.ends).toEqual([]);
    audio.run(400);
    expect(heard.ends).toEqual([{ reason: 'connection_lost', problem: null }]);
    expect(audio.microphone.open).toBe(false);
  });
});

describe('what the gateway sends', () => {
  it('plays its sound at the right pitch', async () => {
    const { socket } = await talking();
    audio.played = [];
    for (const frame of voiceFrames(700, 600)) socket.say(frame);
    audio.run(800);
    const from = audio.played.findIndex((v) => v !== 0);
    expect(pitch(audio.played.slice(from + 1000, from + 26_000), 48_000)).toBeCloseTo(700, 0);
  });

  it('plays on when a frame ends in half a sample', async () => {
    const { socket } = await talking();
    audio.played = [];
    for (const frame of voiceFrames(700, 600)) {
      const odd = new Uint8Array(frame.byteLength + 1);
      odd.set(new Uint8Array(frame));
      socket.say(odd.buffer);
    }
    audio.run(800);
    const from = audio.played.findIndex((v) => v !== 0);
    expect(pitch(audio.played.slice(from + 1000, from + 26_000), 48_000)).toBeCloseTo(700, 0);
  });

  it('passes on states, and ignores one it does not know', async () => {
    const { socket, heard } = await talking();
    for (const state of ['listening', 'thinking', 'speaking', 'dreaming']) socket.say({ type: 'state', state });
    expect(heard.states).toEqual(['listening', 'thinking', 'speaking']);
  });

  it('passes on the transcript of both sides, and ignores a side it does not know', async () => {
    const { socket, heard } = await talking();
    socket.say({ type: 'transcript', id: 'a', speaker: 'user', text: 'Is the pool open?', final: true });
    socket.say({ type: 'transcript', id: 'b', speaker: 'assistant', text: 'Until', final: false, words: 1 });
    socket.say({ type: 'transcript', id: 'c', speaker: 'participant', text: 'Hm', final: true });
    expect(heard.lines).toEqual([
      { id: 'a', speaker: 'user', text: 'Is the pool open?', final: true },
      { id: 'b', speaker: 'assistant', text: 'Until', final: false },
    ]);
  });

  it('drops its queue on a flush and answers what was heard before', async () => {
    const { socket } = await talking();
    for (const frame of voiceFrames(500, 1000)) socket.say(frame);
    audio.run(400);
    socket.say({ type: 'flush' });
    audio.run(20);
    const flushed = socket.messages.at(-1)!;
    expect(flushed['type']).toBe('flushed');
    expect(flushed['played_ms']).toBeGreaterThan(380);
    expect(flushed['played_ms']).toBeLessThan(420);
    audio.played = [];
    audio.run(500);
    expect(loudness(audio.played)).toBe(0);
    expect(socket.messages.at(-1)).toEqual(flushed);
  });

  it('passes on what failed while the talk goes on, and the last thing that failed with the end', async () => {
    const { socket, heard } = await talking();
    socket.say({ type: 'error', code: 'tts_failed', message: 'The voice failed', fatal: false });
    const problem = { code: 'tts_failed', message: 'The voice failed', fatal: false };
    expect(heard.problems).toEqual([problem]);
    expect(heard.ends).toEqual([]);

    const last = { code: 'llm_failed', message: 'No answer', fatal: true };
    socket.say({ type: 'error', ...last });
    socket.say({ type: 'closed', reason: 'voice_failed' });
    expect(heard.problems).toEqual([problem]);
    expect(heard.ends).toEqual([{ reason: 'voice_failed', problem: last }]);
  });

  it('hands on every message it does not know, and survives what is no message', async () => {
    const { socket, heard } = await talking();
    const timing = { type: 'timing', stage: 'tts', ms: 120 };
    socket.say(timing);
    for (const junk of ['', 'hello', '[1]', 'null', '{"no":"type"}']) socket.say(junk);
    expect(heard.messages).toEqual([timing, { no: 'type' }]);
    expect(heard.ends).toEqual([]);
  });

  it('says how long this page let the voice wait, each time it begins', async () => {
    const began: number[] = [];
    const { socket } = await talking({ onVoice: ({ waitedMs }) => began.push(waitedMs) });
    Object.assign(audio.contexts[0], { baseLatency: 0.01, outputLatency: 0.032 });
    const [first, ...more] = voiceFrames(440, 200);
    socket.say(first);
    audio.run(20);
    expect(began).toEqual([]);
    more.forEach((frame) => socket.say(frame));
    audio.run(400);
    // 20 ms for the rest of the first 60, and 42 to the loudspeaker.
    expect(began).toHaveLength(1);
    expect(began[0]).toBeGreaterThanOrEqual(60);
    expect(began[0]).toBeLessThanOrEqual(66);
    // All of it at once: nothing to wait for.
    voiceFrames(440, 100).forEach((frame) => socket.say(frame));
    audio.run(200);
    expect(began.slice(1)).toEqual([42]);
  });

  it('says that the microphone is gone and stays in the talk', async () => {
    const { heard } = await talking();
    audio.microphone.tracks[0].onended!();
    expect(heard.problems).toMatchObject([{ code: 'microphone_lost', fatal: false }]);
    expect(heard.ends).toEqual([]);
  });
});

describe('every end', () => {
  it.each<[string, string, (talk: LiveTalkClient, socket: FakeSocket) => void]>([
    ['the page ends it', 'ended_here', (talk) => talk.end()],
    ['the assistant hangs up', 'close_requested', (_, s) => s.say({ type: 'closed', reason: 'close_requested' })],
    ['a reason of a later version', 'moon_phase', (_, s) => s.say({ type: 'closed', reason: 'moon_phase' })],
    ['the connection breaks', 'connection_lost', (_, s) => s.drop(1006)],
    ['the gateway fails', 'gateway_failed', (_, s) => s.drop(1011)],
    ['another page took the talk', 'already_connected', (_, s) => s.drop(4409)],
    ['the gateway closes without a word', 'connection_lost', (_, s) => s.drop(1000)],
  ])('%s: said once, and the microphone, the sound and the socket are let go', async (_, reason, act) => {
    const { talk, socket, heard } = await talking();
    audio.run(100, sine(440));
    expect(audio.microphone.open).toBe(true);
    act(talk, socket);
    expect(heard.ends).toEqual([{ reason, problem: null }]);
    expect(audio.microphone.open).toBe(false);
    expect(audio.contexts[0].state).toBe('closed');
    expect(audio.node!.to).toEqual([]);
    expect(audio.ended).toBe(true);
    expect(socket.readyState).toBe(3);

    // What still arrives or is still tapped changes nothing.
    const sent = socket.sent.length;
    socket.onmessage?.({ data: JSON.stringify({ type: 'closed', reason: 'expired' }) });
    socket.onclose?.({ code: 1006 });
    talk.end();
    talk.interrupt();
    talk.mute(true);
    expect(heard.ends).toHaveLength(1);
    expect(socket.sent).toHaveLength(sent);
  });
});
