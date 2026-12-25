import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { FakeAudio, FakePeer, FakeSocket, FakeStream, loudness, pitch, sine } from './fixtures/live-audio.fixture';
import { LiveTalkClient, LiveTalkOptions } from './live-talk-client';

/** A talk whose sound goes straight to the voice (GPT-Live), browser_live_talk.md §4.15. */
const ANSWER = { transport: { type: 'webrtc' as const, sdp: 'v=0 answer of the voice' } };

let audio: FakeAudio;

const settle = () => new Promise((resolve) => setTimeout(resolve));

function client(options: Partial<LiveTalkOptions> = {}) {
  const heard = {
    offers: [] as string[],
    states: [] as string[],
    lines: [] as unknown[],
    problems: [] as unknown[],
    messages: [] as unknown[],
    levels: [] as { input: number; voice: number }[],
    ends: [] as unknown[],
  };
  const talk = new LiveTalkClient({
    start: async (offer) => {
      heard.offers.push(await offer());
      return ANSWER;
    },
    onState: (state) => heard.states.push(state),
    onTranscript: (line) => heard.lines.push(line),
    onProblem: (problem) => heard.problems.push(problem),
    onMessage: (message) => heard.messages.push(message),
    onLevel: (level) => heard.levels.push(level),
    onEnd: (end) => heard.ends.push(end),
    ...options,
  });
  return { talk, heard };
}

/** A talk that is open. */
async function talking(options: Partial<LiveTalkOptions> = {}) {
  const made = client(options);
  const opened = made.talk.start();
  await settle();
  const peer = FakePeer.all[0];
  peer.gathered();
  await settle();
  peer.open();
  await opened;
  audio.played = [];
  return { ...made, peer };
}

beforeEach(() => (audio = new FakeAudio().install()));
afterEach(() => {
  vi.useRealTimers();
  audio.uninstall();
});

describe('the start of a direct talk', () => {
  it('offers the microphone with every address, and is open once the voice answers', async () => {
    const { talk, heard } = client();
    let open = false;
    void talk.start().then(() => (open = true));
    await settle();
    const [peer] = FakePeer.all;
    expect(peer.tracks).toEqual([audio.microphone.tracks[0]]);
    expect(peer.channel.label).toBe('oai-events');
    expect(heard.offers).toEqual([]);

    peer.gathered();
    await settle();
    expect(heard.offers).toEqual([FakePeer.OFFER]);
    expect(peer.remote).toEqual({ type: 'answer', sdp: 'v=0 answer of the voice' });
    expect(open).toBe(false);

    peer.open();
    await settle();
    expect(open).toBe(true);
    expect(FakeSocket.all).toEqual([]);
  });

  it('does not wait for the last address of a slow network', async () => {
    vi.useFakeTimers();
    const { talk, heard } = client();
    talk.start().catch(() => undefined);
    await vi.advanceTimersByTimeAsync(1_400);
    expect(heard.offers).toEqual([]);
    await vi.advanceTimersByTimeAsync(200);
    expect(heard.offers).toEqual(['v=0 without an address']);
    talk.end();
  });

  it('makes one offer, however often the start asks for it', async () => {
    const offers: string[] = [];
    const { talk } = client({
      start: async (offer) => {
        offers.push(await offer(), await offer());
        return ANSWER;
      },
    });
    talk.start().catch(() => undefined);
    await settle();
    FakePeer.all[0].gathered();
    await settle();
    expect(offers).toEqual([FakePeer.OFFER, FakePeer.OFFER]);
    expect(FakePeer.all).toHaveLength(1);
    talk.end();
  });

  it('goes through the gateway when the answer says so, and lets the offer go', async () => {
    const { talk } = client({
      start: async (offer) => {
        await offer();
        return { transport: { type: 'websocket', url: 'wss://srw.example/live-audio', version: 1, ticket: 't-9' } };
      },
    });
    const opened = talk.start();
    await settle();
    FakePeer.all[0].gathered();
    await settle();
    FakeSocket.all[0].open();
    FakeSocket.all[0].say({ type: 'ready', version: 1 });
    await opened;
    expect(FakePeer.all[0].closed).toBe(true);
    audio.run(200, sine(440));
    expect(FakeSocket.all[0].sound.length).toBeGreaterThan(0);
    talk.interrupt();
    expect(FakeSocket.all[0].messages.at(-1)).toEqual({ type: 'interrupt' });
  });

  it('a voice that hangs up before the talk is open: no talk, not an ended one', async () => {
    const { talk, heard } = client();
    const error = talk.start().catch((failure) => failure);
    await settle();
    FakePeer.all[0].gathered();
    await settle();
    FakePeer.all[0].hangUp();
    expect(await error).toMatchObject({ code: 'connection_failed' });
    expect(heard.ends).toEqual([]);
    expect(FakePeer.all[0].closed).toBe(true);
  });

  it('makes no offer for a line that needs none', async () => {
    client({ start: () => new Promise(() => undefined) }).talk.start().catch(() => undefined);
    await settle();
    expect(FakePeer.all).toEqual([]);
  });

  it.each([
    ['a browser without WebRTC', 'unsupported', () => Reflect.deleteProperty(globalThis, 'RTCPeerConnection'), undefined],
    ['an answer nobody offered for', 'transport_unknown', () => undefined, async () => ANSWER],
  ])('%s: %s', async (_, code, prepare, start) => {
    prepare();
    const { talk } = client(start ? { start } : {});
    await expect(talk.start()).rejects.toMatchObject({ code });
    expect(audio.microphone.open).toBe(false);
  });

  it('a voice that is never reached: no talk, and the microphone is let go', async () => {
    vi.useFakeTimers();
    const { talk, heard } = client();
    const error = talk.start().catch((failure) => failure);
    await vi.advanceTimersByTimeAsync(0);
    FakePeer.all[0].gathered();
    await vi.advanceTimersByTimeAsync(10_100);
    expect(await error).toMatchObject({ code: 'connection_failed' });
    expect(audio.microphone.open).toBe(false);
    expect(heard.ends).toEqual([]);
    await vi.advanceTimersByTimeAsync(20_000);
    expect(FakePeer.all[0].closed).toBe(true);
  });

  it('a start that is refused leaves no connection behind', async () => {
    vi.useFakeTimers();
    const { talk } = client({
      start: async (offer) => {
        await offer();
        throw { status: 409 };
      },
    });
    const error = talk.start().catch((failure) => failure);
    await vi.advanceTimersByTimeAsync(0);
    FakePeer.all[0].gathered();
    expect(await error).toMatchObject({ code: 'start_failed', cause: { status: 409 } });
    await vi.advanceTimersByTimeAsync(20_000);
    expect(FakePeer.all[0].closed).toBe(true);
  });

  it('given up while it connects: the talk is ended as soon as the voice can hear it', async () => {
    const { talk } = client();
    const error = talk.start().catch((failure) => failure);
    await settle();
    const [peer] = FakePeer.all;
    peer.gathered();
    await settle();
    expect(peer.remote).not.toBeNull();
    talk.end();
    expect(await error).toMatchObject({ code: 'cancelled' });
    await settle();
    expect(audio.microphone.open).toBe(false);
    expect(peer.closed).toBe(false);
    peer.open();
    expect(peer.sent).toEqual([{ type: 'session.close' }]);
  });

  it('given up while the server starts it: the talk that comes afterwards is ended, not left to run', async () => {
    let answer = (_: typeof ANSWER) => undefined as void;
    const { talk } = client({
      start: async (offer) => {
        await offer();
        return new Promise((resolve) => (answer = resolve));
      },
    });
    const error = talk.start().catch((failure) => failure);
    await settle();
    const [peer] = FakePeer.all;
    peer.gathered();
    await settle();
    talk.end();
    expect(await error).toMatchObject({ code: 'cancelled' });
    expect(audio.microphone.open).toBe(false);

    answer(ANSWER);
    await settle();
    expect(peer.remote).toEqual({ type: 'answer', sdp: ANSWER.transport.sdp });
    peer.open();
    expect(peer.sent).toEqual([{ type: 'session.close' }]);
    peer.hangUp();
    expect(peer.closed).toBe(true);
  });
});

describe('the sound of a direct talk', () => {
  it('plays the voice at its pitch, and sends no frames of its own', async () => {
    const { heard } = await talking();
    audio.run(1000, sine(300), sine(700));
    expect(pitch(audio.played.slice(4800, 43_200), 48_000)).toBeCloseTo(700, 0);
    expect(loudness(audio.played.slice(4800))).toBeCloseTo(0.354, 2);
    expect(heard.levels.at(-1)!.input).toBeCloseTo(0.354, 2);
    expect(heard.levels.at(-1)!.voice).toBeCloseTo(0.354, 2);
    // For Chromium, which gives a remote track to Web Audio only while an element plays it.
    expect(audio.elements).toMatchObject([{ muted: true, srcObject: audio.sources[1].stream }]);
  });

  it('gives the voice to a track or an effect as the other way does', async () => {
    const { talk } = await talking({ output: 'track' });
    expect(talk.voiceTrack).toBe((audio.trackOutput as unknown as { stream: FakeStream }).stream.tracks[0]);
    expect(audio.node!.to).toContain(audio.trackOutput);
    expect(audio.node!.to).not.toContain(audio.destination);
  });

  it('mutes the microphone at its track, also when it was muted before', async () => {
    const { talk, heard, peer } = await talking();
    talk.mute(true);
    expect(peer.tracks[0].enabled).toBe(false);
    audio.run(200, sine(300));
    expect(heard.levels.at(-1)!.input).toBe(0);
    talk.mute(false);
    expect(peer.tracks[0].enabled).toBe(true);
    talk.end();

    audio.uninstall();
    audio = new FakeAudio().install();
    const made = client();
    made.talk.mute(true);
    made.talk.start().catch(() => undefined);
    await settle();
    expect(FakePeer.all[0].tracks[0].enabled).toBe(false);
    made.talk.end();
  });

  it('mutes and ends a stream that was passed in without touching the stream', async () => {
    const meeting = new FakeStream();
    const { talk, peer } = await talking({ input: meeting as unknown as MediaStream });
    expect(peer.tracks).toEqual(meeting.tracks[0].clones);
    talk.mute(true);
    expect(peer.tracks[0].enabled).toBe(false);
    expect(meeting.tracks[0].enabled).toBe(true);
    talk.end();
    expect(peer.tracks[0].readyState).toBe('ended');
    expect(meeting.open).toBe(true);
  });
});

describe('what a direct talk says about itself', () => {
  it('is speaking while the voice is heard, thinking after a question until the next sound, else listening', async () => {
    const { heard, peer } = await talking();
    audio.run(200);
    expect(heard.states).toEqual(['listening']);
    audio.run(1000, undefined, sine(500));
    expect(heard.states).toEqual(['listening', 'speaking']);
    // A breath between two sentences is no pause.
    audio.run(400);
    audio.run(200, undefined, sine(500));
    expect(heard.states).toHaveLength(2);

    // It asks the agent while it still says so.
    peer.say({ type: 'session.delegation.created', delegation: { id: 'd1' } });
    expect(heard.states).toHaveLength(2);
    audio.run(800);
    expect(heard.states.slice(2)).toEqual(['thinking']);
    audio.run(500, undefined, sine(500));
    audio.run(800);
    expect(heard.states.slice(3)).toEqual(['speaking', 'listening']);

    peer.say({ type: 'session.delegation.created', delegation: { id: 'd2' } });
    expect(heard.states.slice(5)).toEqual(['thinking']);
  });

  it('an interruption silences the voice until it pauses, and sends nothing', async () => {
    const { talk, heard, peer } = await talking();
    audio.run(500, undefined, sine(500));
    talk.interrupt();
    audio.played = [];
    audio.run(2000, undefined, sine(500));
    // It fades out in 128 samples, or it would click.
    expect(loudness(audio.played.slice(256))).toBe(0);
    expect(heard.states).toEqual(['listening', 'speaking', 'listening']);
    expect(heard.levels.at(-1)!.voice).toBe(0);
    expect(peer.sent).toEqual([]);

    audio.run(700);
    audio.played = [];
    audio.run(500, undefined, sine(500));
    expect(loudness(audio.played.slice(256))).toBeCloseTo(0.354, 2);
    expect(heard.states.at(-1)).toBe('speaking');
  });

  it('an interruption while the voice is quiet does not swallow the next answer', async () => {
    const { talk } = await talking();
    audio.run(800);
    talk.interrupt();
    audio.played = [];
    audio.run(500, undefined, sine(500));
    expect(loudness(audio.played.slice(256))).toBeCloseTo(0.354, 2);
  });

  it('joins what one side says to one line, until the other side speaks', async () => {
    const { heard, peer } = await talking();
    const say = (side: string, delta: string) => peer.say({ type: `session.${side}_transcript.delta`, delta });
    say('input', 'Haben Sie ein Schwimm');
    say('input', 'bad?');
    say('output', ' Ja, im');
    say('output', ' Keller.');
    say('input', ' Danke.');
    expect(heard.lines).toEqual([
      { id: '1', speaker: 'user', text: 'Haben Sie ein Schwimm', final: false },
      { id: '1', speaker: 'user', text: 'Haben Sie ein Schwimmbad?', final: false },
      { id: '1', speaker: 'user', text: 'Haben Sie ein Schwimmbad?', final: true },
      { id: '2', speaker: 'assistant', text: 'Ja, im', final: false },
      { id: '2', speaker: 'assistant', text: 'Ja, im Keller.', final: false },
      { id: '2', speaker: 'assistant', text: 'Ja, im Keller.', final: true },
      { id: '3', speaker: 'user', text: 'Danke.', final: false },
    ]);
  });

  /** The pieces as the voice sent them, with the talk's clock. */
  async function told(...pieces: [side: 'input' | 'output', delta: string, start: number][]) {
    const { heard, peer } = await talking();
    for (const [side, delta, start_ms] of pieces) {
      peer.say({ type: `session.${side}_transcript.delta`, delta, start_ms, end_ms: start_ms + 200 });
    }
    const lines = new Map(heard.lines.map((line) => [(line as { id: string }).id, line]));
    return [...lines.values()].map((line) => {
      const { speaker, text, final } = line as { speaker: string; text: string; final: boolean };
      return `${speaker}${final ? '' : ', open'}: ${text}`;
    });
  }

  it('puts the end of a sentence that comes late to its sentence, and the answer stays one line', async () => {
    expect(
      await told(
        ['input', ' Was steht heute', 7600],
        ['input', ' noch', 8200],
        ['output', 'Die Müll', 8400],
        ['input', ' an', 8400],
        ['input', '? ', 8600],
        ['output', 'tonne', 8600],
        ['output', ' sollte raus.', 8800],
      ),
    ).toEqual(['user: Was steht heute noch an? ', 'assistant, open: Die Mülltonne sollte raus.']);
  });

  it('begins a new line for somebody who interrupts, and the voice ends its own', async () => {
    expect(
      await told(
        ['input', 'Und morgen?', 1000],
        ['output', 'Morgen kommt', 2000],
        ['output', ' zuerst', 4000],
        ['input', 'Stopp', 4200],
        ['output', ' der', 4200],
        ['input', ', danke.', 4400],
        ['output', 'Gern.', 6000],
      ),
    ).toEqual(['user: Und morgen?', 'assistant: Morgen kommt zuerst der', 'user: Stopp, danke.', 'assistant, open: Gern.']);
  });

  it('puts a space between two sentences of one side that have none', async () => {
    expect(
      await told(['output', 'Auf Wieder', 1000], ['output', 'hören!', 1200], ['output', 'Sind Sie noch da?', 9000], ['output', '…', 9900]),
    ).toEqual(['assistant, open: Auf Wiederhören! Sind Sie noch da?…']);
  });

  it('passes on what failed, and hands on what it does not know', async () => {
    const { heard, peer } = await talking();
    peer.say({ type: 'error', error: { type: 'invalid_request_error', code: 'event_not_allowed', message: 'No' } });
    expect(heard.problems).toEqual([{ code: 'event_not_allowed', message: 'No', fatal: false }]);
    const info = { type: 'info', code: 'data_channel_permissions' };
    peer.say(info);
    for (const junk of ['', 'hello', '[1]', 'null']) peer.say(junk);
    expect(heard.messages).toEqual([info]);
    expect(heard.ends).toEqual([]);
  });
});

describe('every end of a direct talk', () => {
  it('the page ends it: said to the voice, and the connection stays until it has heard', async () => {
    vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
    const made = client();
    const opened = made.talk.start();
    await vi.advanceTimersByTimeAsync(0);
    const [peer] = FakePeer.all;
    peer.gathered();
    await vi.advanceTimersByTimeAsync(0);
    peer.open();
    await opened;
    made.talk.end();
    expect(peer.sent).toEqual([{ type: 'session.close' }]);
    expect(made.heard.ends).toEqual([{ reason: 'ended_here', problem: null }]);
    expect(audio.microphone.open).toBe(false);
    expect(audio.contexts[0].state).toBe('closed');
    expect(peer.closed).toBe(false);
    await vi.advanceTimersByTimeAsync(20_000);
    expect(peer.closed).toBe(true);
    made.talk.end();
    expect(peer.sent).toHaveLength(1);
    expect(made.heard.ends).toHaveLength(1);
  });

  it.each<[string, string, (peer: FakePeer) => void]>([
    ['the voice ends it, and says no reason to a page', 'unknown', (peer) => peer.hangUp()],
    ['the connection fails', 'connection_lost', (peer) => peer.state('failed')],
  ])('%s: %s', async (_, reason, act) => {
    const { heard, peer } = await talking();
    act(peer);
    expect(heard.ends).toEqual([{ reason, problem: null }]);
    expect(audio.microphone.open).toBe(false);
    expect(audio.elements[0].srcObject).toBeNull();
    expect(peer.closed).toBe(true);
    expect(peer.sent).toEqual([]);
  });

  it('a connection that is away for a moment is waited for, for 5 s', async () => {
    const { heard, peer } = await talking();
    vi.useFakeTimers();
    peer.state('disconnected');
    await vi.advanceTimersByTimeAsync(4_000);
    peer.state('connected');
    await vi.advanceTimersByTimeAsync(4_000);
    expect(heard.ends).toEqual([]);
    peer.state('disconnected');
    await vi.advanceTimersByTimeAsync(5_100);
    expect(heard.ends).toEqual([{ reason: 'connection_lost', problem: null }]);
  });
});

it('a connection that is not there after six seconds does not come any more', async () => {
  vi.useFakeTimers();
  const { talk } = client();
  let failed = '';
  void talk.start().catch(({ code }) => (failed = code));
  await vi.advanceTimersByTimeAsync(1);
  FakePeer.all[0].gathered();
  await vi.advanceTimersByTimeAsync(5_900);
  expect(failed).toBe('');
  await vi.advanceTimersByTimeAsync(200);
  expect(failed).toBe('connection_failed');
  expect(audio.microphone.open).toBe(false);
});

describe('how long an answer takes', () => {
  /** The audio thread and the page's clock go on together. */
  async function timed() {
    let now = 5_000;
    const clock = vi.spyOn(performance, 'now').mockImplementation(() => now);
    const began: { now: number; heardAt: number | null; waitedMs: number }[] = [];
    const made = await talking({
      onVoice: ({ waitedMs }) => began.push({ now, heardAt: made.talk.heardAt, waitedMs }),
    });
    const run = (ms: number, person: number, voice: number) => {
      for (let done = 0; done < ms; done += 10, now += 10) audio.run(10, sine(300, person), sine(500, voice));
    };
    return { ...made, began, run, clock };
  }

  it('from the last word the person said to the first sound of the voice', async () => {
    const { run, began, talk } = await timed();
    run(1_000, 0.004, 0); // a room that is never quite silent
    expect(talk.heardAt).toBeNull();
    run(1_500, 0.2, 0);
    run(700, 0.004, 0);
    run(1_000, 0.004, 0.3);
    expect(began).toHaveLength(1);
    expect(Math.abs(began[0].now - began[0].heardAt! - 700)).toBeLessThanOrEqual(60);
    expect(began[0].waitedMs).toBe(0); // this browser does not say how far the loudspeaker is
  });

  it('does not take the voice in the microphone for the person', async () => {
    const { run, began, talk } = await timed();
    run(500, 0.2, 0);
    const spoke = talk.heardAt;
    run(400, 0.002, 0);
    run(1_000, 0.05, 0.3); // its echo
    expect(talk.heardAt).toBe(spoke);
    run(700, 0.002, 0);
    run(300, 0.002, 0.3); // it goes on after a pause
    expect(began.map(({ heardAt }) => heardAt)).toEqual([spoke, spoke]);
  });

  it('gets used to a room that has become loud', async () => {
    const { run, talk } = await timed();
    run(500, 0.001, 0);
    run(20_000, 0.03, 0); // a fan
    const used = talk.heardAt;
    run(1_000, 0.03, 0);
    expect(talk.heardAt).toBe(used);
    run(300, 0.3, 0);
    expect(talk.heardAt).toBeGreaterThan(used!);
  });

  it('hands on that the voice asks the agent', async () => {
    const { peer, heard } = await timed();
    const asks = { type: 'session.delegation.created', delegation: { id: 'item_3' } };
    peer.say(asks);
    expect(heard.messages).toEqual([asks]);
  });
});
