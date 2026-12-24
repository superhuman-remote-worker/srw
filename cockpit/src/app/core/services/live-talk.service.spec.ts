import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { TranslocoService, TranslocoTestingModule } from '@jsverse/transloco';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import de from '../../../assets/i18n/de-DE.json';
import en from '../../../assets/i18n/en.json';
import { FakeAudio, FakeAudioOptions, FakePeer, FakeSocket } from '../audio/fixtures/live-audio.fixture';
import { LiveTalkService } from './live-talk.service';

const FRONT_DESK = { id: 'auto-1', name: 'Front desk' };
const START = '/api/automations/auto-1/live-sessions';
const STARTED = {
  job_id: 'job-1',
  session_id: 'session-1',
  transport: { type: 'websocket', url: 'wss://srw.example/live-audio', version: 1, ticket: 'ticket-7c1' },
};
const READY = { type: 'ready', version: 1, session_id: 'live_1' };

let audio: FakeAudio;
let http: HttpTestingController;
let talks: LiveTalkService;

const settle = () => new Promise((resolve) => setTimeout(resolve));

function browser(options: FakeAudioOptions = {}): void {
  audio?.uninstall();
  audio = new FakeAudio(options).install();
}

function startRequest() {
  return http.expectOne((request) => request.url.endsWith(START));
}

/** A talk that is open. */
async function talking(): Promise<FakeSocket> {
  void talks.call(FRONT_DESK);
  await settle();
  startRequest().flush(STARTED);
  await settle();
  const socket = FakeSocket.all.at(-1)!;
  socket.open();
  socket.say(READY);
  await settle();
  expect(talks.talk()?.phase).toBe('talking');
  return socket;
}

/** Whether the browser would ask before this tab is closed. */
function asksBeforeClosing(): boolean {
  return !window.dispatchEvent(new Event('beforeunload', { cancelable: true }));
}

beforeEach(() => {
  browser();
  TestBed.configureTestingModule({
    imports: [
      TranslocoTestingModule.forRoot({
        langs: { en, 'de-DE': de },
        translocoConfig: { availableLangs: ['en', 'de-DE'], defaultLang: 'en' },
      }),
    ],
    providers: [provideHttpClient(), provideHttpClientTesting()],
  });
  const transloco = TestBed.inject(TranslocoService);
  transloco.setTranslation(en, 'en');
  transloco.setTranslation(de, 'de-DE');
  transloco.setActiveLang('en');
  http = TestBed.inject(HttpTestingController);
  talks = TestBed.inject(LiveTalkService);
});
afterEach(() => {
  vi.restoreAllMocks();
  talks.end();
  http.verify();
  audio.uninstall();
});

describe('LiveTalkService', () => {
  it('opens the microphone, then starts the talk with a key of its own', async () => {
    let allow = () => undefined as void;
    audio.permission = new Promise((resolve) => (allow = resolve));
    void talks.call(FRONT_DESK);
    expect(talks.talk()).toMatchObject({ automationId: 'auto-1', name: 'Front desk', phase: 'connecting' });
    expect(talks.active()).toBe(true);
    await settle();
    http.expectNone(() => true);

    allow();
    await settle();
    const { request } = startRequest();
    expect(request.method).toBe('POST');
    expect(request.body).toEqual({ place: 'Cockpit' });
    expect(request.headers.get('Idempotency-Key')).toMatch(/^[0-9a-f-]{36}$/);
  });

  it('shows the state, the words and the job of the talk', async () => {
    const socket = await talking();
    expect(talks.talk()).toMatchObject({ jobId: 'job-1', phase: 'talking', endedAt: null });
    expect(talks.talk()!.startedAt).toBeGreaterThan(0);
    socket.say({ type: 'state', state: 'thinking' });
    expect(talks.state()).toBe('thinking');

    socket.say({ type: 'transcript', id: 'a', speaker: 'user', text: 'Is the', final: false });
    socket.say({ type: 'transcript', id: 'b', speaker: 'assistant', text: 'Yes.', final: true });
    socket.say({ type: 'transcript', id: 'a', speaker: 'user', text: 'Is the pool open?', final: true });
    expect(talks.lines().map((line) => line.text)).toEqual(['Is the pool open?', 'Yes.']);
    // Pieces without an id are lines of their own.
    socket.say({ type: 'transcript', speaker: 'assistant', text: 'One', final: true });
    socket.say({ type: 'transcript', speaker: 'assistant', text: 'Two', final: true });
    expect(talks.lines()).toHaveLength(4);
  });

  it('takes one talk at a time', async () => {
    await talking();
    await talks.call({ id: 'auto-2', name: 'Workshop' });
    expect(talks.talk()?.name).toBe('Front desk');
    expect(audio.asked).toHaveLength(1);
    http.expectNone((request) => request.url.includes('auto-2'));
  });

  it('mutes, interrupts and ends the talk', async () => {
    const socket = await talking();
    talks.toggleMute();
    expect(talks.muted()).toBe(true);
    socket.sent.length = 0;
    audio.run(200, () => 0.5);
    expect(socket.sound.length).toBeGreaterThan(0);
    expect(socket.sound.every((sample) => sample === 0)).toBe(true);
    talks.toggleMute();
    expect(talks.muted()).toBe(false);

    talks.interrupt();
    expect(socket.messages.at(-1)).toEqual({ type: 'interrupt' });
    talks.end();
    expect(socket.messages.at(-1)).toEqual({ type: 'end' });
    expect(talks.talk()).toMatchObject({ phase: 'ended', outcome: 'The talk has ended.' });
    expect(talks.active()).toBe(false);
    expect(audio.microphone.open).toBe(false);
  });

  it('asks before the tab is closed, only while a talk is on', async () => {
    expect(asksBeforeClosing()).toBe(false);
    await talking();
    expect(asksBeforeClosing()).toBe(true);
    talks.end();
    expect(asksBeforeClosing()).toBe(false);
  });

  it('hangs up when the page goes away', async () => {
    const socket = await talking();
    window.dispatchEvent(new Event('pagehide'));
    expect(socket.messages.at(-1)).toEqual({ type: 'end' });
    expect(audio.microphone.open).toBe(false);
  });

  it.each([
    ['voice_failed', 'The talk ended because its voice failed.'],
    ['close_requested', 'The assistant ended the talk.'],
    ['expired', 'The talk reached its time limit.'],
    ['connection_lost', 'The connection was lost.'],
    ['moon_phase', 'The talk has ended.'],
  ])('says why the gateway ended it (%s), and releases the microphone', async (reason, words) => {
    const socket = await talking();
    socket.say({ type: 'closed', reason });
    expect(talks.talk()).toMatchObject({ phase: 'ended', jobId: 'job-1', outcome: words });
    expect(audio.microphone.open).toBe(false);
  });

  it('shows what failed while the talk goes on, until the voice speaks again', async () => {
    const socket = await talking();
    socket.say({ type: 'error', code: 'stage_failed', message: 'speech answered 503', fatal: false });
    expect(talks.problem()).toContain('Part of the voice failed.');
    expect(talks.active()).toBe(true);
    socket.say({ type: 'state', state: 'listening' });
    expect(talks.problem()).not.toBe('');
    socket.say({ type: 'state', state: 'speaking' });
    expect(talks.problem()).toBe('');
    socket.say({ type: 'error', code: 'something_new', message: 'raw words of a server', fatal: false });
    expect(talks.problem()).toBe('Something failed. The talk goes on.');
  });

  it('says that the voice was changed until the new one has said something', async () => {
    const socket = await talking();
    socket.say({ type: 'state', state: 'speaking' });
    socket.say({ type: 'error', code: 'voice_switched', message: 'speech answered 503', fatal: false });
    expect(talks.problem()).toBe('The voice was changed, the talk goes on.');
    expect(talks.active()).toBe(true);
    // The old voice's last state, then the new one's first sentence.
    for (const state of ['listening', 'thinking', 'speaking']) {
      socket.say({ type: 'state', state });
      expect(talks.problem()).toBe('The voice was changed, the talk goes on.');
    }
    socket.say({ type: 'state', state: 'listening' });
    expect(talks.problem()).toBe('');
  });

  it('keeps saying that the microphone is gone', async () => {
    const socket = await talking();
    audio.microphone.tracks[0].onended!();
    for (const heard of [
      { type: 'state', state: 'speaking' },
      { type: 'error', code: 'voice_switched', message: 'speech answered 503', fatal: false },
    ]) {
      socket.say(heard);
      expect(talks.problem()).toContain('Your microphone is gone.');
    }
  });

  describe('a line whose voice is reached directly', () => {
    const GPT_LIVE = { ...FRONT_DESK, live_start: { available: true, offer_required: true } };
    const ANSWERED = { ...STARTED, transport: { type: 'webrtc', sdp: 'v=0 answer of the voice' } };

    it('gets the offer of this page with the start, and the talk is one like any other', async () => {
      void talks.call(GPT_LIVE);
      await settle();
      const [peer] = FakePeer.all;
      peer.gathered();
      await settle();
      const start = startRequest();
      expect(start.request.body).toEqual({ place: 'Cockpit', offer: FakePeer.OFFER });
      start.flush(ANSWERED);
      await settle();
      peer.open();
      await settle();
      expect(talks.talk()).toMatchObject({ phase: 'talking', jobId: 'job-1' });

      peer.say({ type: 'session.input_transcript.delta', delta: 'Is the' });
      peer.say({ type: 'session.input_transcript.delta', delta: ' pool open?' });
      peer.say({ type: 'session.output_transcript.delta', delta: ' Yes.' });
      expect(talks.lines().map((line) => line.text)).toEqual(['Is the pool open?', 'Yes.']);
      window.dispatchEvent(new Event('pagehide'));
      expect(peer.sent).toEqual([{ type: 'session.close' }]);
      expect(talks.talk()).toMatchObject({ phase: 'ended', outcome: 'The talk has ended.' });
    });

    it('is found out by the refusal when this page does not know it yet', async () => {
      void talks.call(FRONT_DESK);
      await settle();
      const first = startRequest();
      expect(first.request.body).toEqual({ place: 'Cockpit' });
      expect(FakePeer.all).toEqual([]);
      first.flush({ detail: { code: 'offer_required', message: 'server' } }, { status: 409, statusText: 'no' });
      await settle();
      FakePeer.all[0].gathered();
      await settle();
      const second = startRequest();
      expect(second.request.body).toEqual({ place: 'Cockpit', offer: FakePeer.OFFER });
      expect(second.request.headers.get('Idempotency-Key')).toBe(first.request.headers.get('Idempotency-Key'));
      second.flush({ detail: { code: 'offer_required', message: 'server' } }, { status: 409, statusText: 'no' });
      await settle();
      // Asked once more and not for ever.
      expect(talks.talk()?.phase).toBe('failed');
    });

    it('says so when the voice is not reached', async () => {
      void talks.call(GPT_LIVE);
      await settle();
      const [peer] = FakePeer.all;
      peer.gathered();
      await settle();
      startRequest().flush(ANSWERED);
      await settle();
      peer.state('failed');
      await settle();
      expect(talks.talk()).toMatchObject({ phase: 'failed', jobId: 'job-1', outcome: 'The voice could not be reached.' });
    });
  });

  describe('a talk that does not come about', () => {
    async function refused(status: number, body: unknown): Promise<void> {
      void talks.call(FRONT_DESK);
      await settle();
      startRequest().flush(body as object, { status, statusText: 'no' });
      await settle();
      expect(talks.talk()?.phase).toBe('failed');
      expect(audio.microphone.open).toBe(false);
      expect(asksBeforeClosing()).toBe(false);
      expect(FakeSocket.all).toHaveLength(0);
    }
    const detail = (code: string, more = {}) => ({ detail: { code, message: `server: ${code}`, ...more } });

    it.each([
      [409, 'busy', 'This voice is in use.'],
      [409, 'fire_limit', 'This automation has reached its daily limit.'],
      [409, 'automation_paused', 'This automation is paused.'],
      [409, 'audio_socket_off', 'Talks from the browser are off in this installation.'],
      [501, 'webrtc_unavailable', "This line's voice cannot be called from the browser. An administrator may"],
      [403, 'model.not_allowed', "The line's voice model is not available"],
      [503, 'line_not_ready', 'The voice line is not ready yet.'],
      [502, 'gateway_failed', 'The voice gateway failed.'],
    ])('%i %s in words', async (status, code, words) => {
      await refused(status, detail(code));
      expect(talks.talk()!.outcome).toContain(words);
      expect(talks.talk()!.outcome).not.toContain('server:');
    });

    it('a reason of a later server: its own sentence', async () => {
      await refused(409, detail('no_tables_left'));
      expect(talks.talk()!.outcome).toBe('server: no_tables_left');
    });

    it('a refusal without a code: its sentence, or the words for its status', async () => {
      await refused(503, { detail: 'Live talks are not available here' });
      expect(talks.talk()!.outcome).toBe('Live talks are not available here');
      await refused(403, {});
      expect(talks.talk()!.outcome).toBe("You don't have permission to do that.");
    });

    it('a failed handoff leads to its job', async () => {
      await refused(502, detail('handoff_failed', { job_id: 'job-9', session_id: 's' }));
      expect(talks.talk()).toMatchObject({ jobId: 'job-9' });
      expect(talks.talk()!.outcome).toContain('Its job says more.');
    });

    it('speaks German', async () => {
      TestBed.inject(TranslocoService).setActiveLang('de-DE');
      await refused(409, detail('busy'));
      expect(talks.talk()!.outcome).toContain('Diese Stimme wird gerade benutzt.');
    });

    it('a microphone that is not allowed starts nothing', async () => {
      browser({ microphoneError: 'NotAllowedError' });
      await talks.call(FRONT_DESK);
      http.expectNone(() => true);
      expect(talks.talk()).toMatchObject({ phase: 'failed', jobId: null });
      expect(talks.talk()!.outcome).toContain('did not allow the microphone');
    });

    it('a line that turns the talk down after its job was made leads to the job', async () => {
      void talks.call(FRONT_DESK);
      await settle();
      startRequest().flush(STARTED);
      await settle();
      FakeSocket.all[0].open();
      FakeSocket.all[0].say({ type: 'closed', reason: 'rejected' });
      await settle();
      expect(talks.talk()).toMatchObject({ phase: 'failed', jobId: 'job-1' });
      expect(talks.talk()!.outcome).toContain('did not take the talk');
    });

    it('can be put away, and called again with a new key', async () => {
      void talks.call(FRONT_DESK);
      await settle();
      const first = startRequest();
      first.flush(detail('busy'), { status: 409, statusText: 'no' });
      await settle();
      talks.dismiss();
      expect(talks.talk()).toBeNull();
      browser();
      void talks.call(FRONT_DESK);
      await settle();
      expect(startRequest().request.headers.get('Idempotency-Key')).not.toBe(
        first.request.headers.get('Idempotency-Key'),
      );
    });
  });

  it('calls once more after a call that did not come about, as a talk of its own', async () => {
    void talks.call(FRONT_DESK);
    await settle();
    const first = startRequest();
    first.flush({ detail: { code: 'busy', message: 'server' } }, { status: 409, statusText: 'no' });
    await settle();
    void talks.again();
    expect(talks.talk()).toMatchObject({ automationId: 'auto-1', name: 'Front desk', phase: 'connecting' });
    await settle();
    expect(startRequest().request.headers.get('Idempotency-Key')).not.toBe(first.request.headers.get('Idempotency-Key'));
  });

  describe('a voice that is tried out', () => {
    const LIVE = { engine: { model: 'cascade-lobby' }, prompt: 'Speak calmly.' };
    const TEST = { delay_s: 7, max_duration_s: 300 };
    const tryRequest = () => http.expectOne((request) => request.url.endsWith('/api/experts/voice-tests/talk'));

    async function open(live: { engine: { model: string } } = LIVE): Promise<FakeSocket> {
      void talks.tryVoice(live, 'Test of this voice');
      await settle();
      tryRequest().flush({ ...TEST, transport: STARTED.transport });
      await settle();
      const socket = FakeSocket.all.at(-1)!;
      socket.open();
      socket.say(READY);
      await settle();
      expect(talks.talk()?.phase).toBe('talking');
      return socket;
    }
    async function direct(): Promise<FakePeer> {
      void talks.tryVoice({ engine: { model: 'gpt-live-1.1' } }, 'Test of this voice');
      await settle();
      FakePeer.all[0].gathered();
      await settle();
      const start = tryRequest();
      expect(start.request.body).toEqual({ live: { engine: { model: 'gpt-live-1.1' } }, offer: FakePeer.OFFER });
      start.flush({ ...TEST, transport: { type: 'webrtc', sdp: 'v=0 answer of the voice' } });
      await settle();
      FakePeer.all[0].open();
      await settle();
      expect(talks.talk()?.phase).toBe('talking');
      return FakePeer.all[0];
    }

    it('is the one talk of this tab, with the draft and no automation', async () => {
      void talks.tryVoice(LIVE, 'Test of this voice');
      await settle();
      expect(tryRequest().request.body).toEqual({ live: LIVE });
      expect(talks.talk()).toMatchObject({ automationId: null, jobId: null, name: 'Test of this voice' });
      expect(talks.active()).toBe(true);
      await talks.call(FRONT_DESK);
      http.expectNone((request) => request.url.endsWith(START));
      expect(talks.talk()?.automationId).toBeNull();
    });

    it("puts the gateway's times under what they answer", async () => {
      const socket = await open();
      expect(talks.talk()).toMatchObject({ test: { delayS: 7, maxS: 300 } });
      socket.say({ type: 'transcript', id: 'a', speaker: 'user', text: 'Is a room free?', final: true });
      socket.say({ type: 'timing', turn: 1, first_audio_ms: 853, delegated: false, answer_ms: null });
      expect(talks.turns()).toMatchObject([{ turn: 1, line: 0, firstMs: 853, pageMs: null }]);
      for (let frame = 0; frame < 5; frame++) socket.say(new Int16Array(320).fill(9_000).buffer);
      audio.run(100);
      expect(talks.turns()[0].pageMs).toBeGreaterThanOrEqual(0);
      socket.say({ type: 'timing', turn: 1, first_audio_ms: 853, delegated: true, answer_ms: 8461 });
      expect(talks.turns()).toMatchObject([{ turn: 1, firstMs: 853, delegated: true, answerMs: 8461 }]);
    });

    it('takes the times of GPT-Live itself', async () => {
      let now = 40_000;
      vi.spyOn(performance, 'now').mockImplementation(() => now);
      const run = (ms: number, person: number, voice: number) => {
        for (let done = 0; done < ms; done += 10, now += 10) audio.run(10, () => person, () => voice);
      };
      const peer = await direct();
      run(300, 0, 0);
      run(500, 0.2, 0);
      peer.say({ type: 'session.input_transcript.delta', delta: 'Is a room free?' });
      run(600, 0, 0);
      run(400, 0, 0.3);
      peer.say({ type: 'session.delegation.created', delegation: { id: 'd' } });
      run(7_200, 0, 0);
      run(100, 0, 0.3);
      const [turn, ...others] = talks.turns();
      expect(others).toEqual([]);
      expect(turn).toMatchObject({ line: 0, delegated: true, stages: null });
      expect(Math.abs(turn.firstMs! - 600)).toBeLessThanOrEqual(60);
      expect(Math.abs(turn.answerMs! - 8_200)).toBeLessThanOrEqual(60);
    });

    it('ends by itself after its longest time, also when the server has gone', async () => {
      vi.useFakeTimers();
      try {
        void talks.tryVoice(LIVE, 'x');
        await vi.advanceTimersByTimeAsync(1);
        tryRequest().flush({ ...TEST, transport: STARTED.transport });
        await vi.advanceTimersByTimeAsync(1);
        const socket = FakeSocket.all.at(-1)!;
        socket.open();
        socket.say(READY);
        await vi.advanceTimersByTimeAsync(299_000);
        expect(talks.active()).toBe(true);
        await vi.advanceTimersByTimeAsync(2_000);
        expect(socket.messages.at(-1)).toEqual({ type: 'end' });
        expect(talks.talk()).toMatchObject({ phase: 'ended', outcome: en.voicePipelines.talk.ended.expired });
      } finally {
        vi.useRealTimers();
      }
    });

    it('does not end the talk after it', async () => {
      vi.useFakeTimers();
      try {
        const connect = async () => {
          await vi.advanceTimersByTimeAsync(1);
          const socket = FakeSocket.all.at(-1)!;
          socket.open();
          socket.say(READY);
          await vi.advanceTimersByTimeAsync(1);
        };
        void talks.tryVoice(LIVE, 'x');
        await vi.advanceTimersByTimeAsync(1);
        tryRequest().flush({ ...TEST, transport: STARTED.transport });
        await connect();
        talks.end();
        void talks.call(FRONT_DESK);
        await vi.advanceTimersByTimeAsync(1);
        startRequest().flush(STARTED);
        await connect();
        await vi.advanceTimersByTimeAsync(301_000);
        expect(talks.talk()).toMatchObject({ phase: 'talking', automationId: 'auto-1' });
      } finally {
        vi.useRealTimers();
      }
    });

    it('says that a call needed the voice', async () => {
      const socket = await open();
      socket.say({ type: 'error', code: 'test_ended', message: 'server', fatal: true });
      socket.say({ type: 'closed', reason: 'close_requested' });
      expect(talks.talk()).toMatchObject({ phase: 'ended', outcome: en.voicePipelines.talk.ended.test_ended });
    });

    it.each([
      ['voice_refused', 'This voice: a pause of 9 s is too long', 'live.engine.turn.max_silence_ms', null],
      ['talk_refused', 'The talk could not start: HTTP 401 invalid_api_key', undefined, null],
      ['test_running', 'server', undefined, en.voicePipelines.talk.refused.test_running],
      ['no_live_voice_model', 'server', undefined, en.voicePipelines.talk.refused.no_live_voice_model],
      ['busy', 'server', undefined, en.liveTalk.refused.busy],
    ])('refused (%s): the reason, and the field it is about', async (code, message, field, words) => {
      void talks.tryVoice(LIVE, 'x');
      await settle();
      tryRequest().flush({ detail: { code, message, field } }, { status: 409, statusText: 'no' });
      await settle();
      expect(talks.talk()).toMatchObject({ phase: 'failed', jobId: null, outcome: words ?? message });
      expect(talks.talk()!.field).toBe(field);
    });

    it('does not ask twice when the answer got lost: there may be a talk already', async () => {
      void talks.tryVoice(LIVE, 'x');
      await settle();
      tryRequest().error(new ProgressEvent('error'));
      await settle();
      expect(talks.talk()).toMatchObject({ phase: 'failed' });
    });
  });

  it('asks again, with the same key, when the answer got lost, and not for ever', async () => {
    void talks.call(FRONT_DESK);
    await settle();
    vi.useFakeTimers();
    try {
      const first = startRequest();
      first.error(new ProgressEvent('error'));
      await vi.advanceTimersByTimeAsync(1_000);
      // A network that changes does so several times in a row.
      for (const waited of [2_000, 3_000, 0]) {
        const again = startRequest();
        expect(again.request.headers.get('Idempotency-Key')).toBe(first.request.headers.get('Idempotency-Key'));
        expect(talks.talk()).toMatchObject({ phase: 'connecting' });
        again.error(new ProgressEvent('error'));
        await vi.advanceTimersByTimeAsync(waited);
      }
      expect(talks.talk()).toMatchObject({ phase: 'failed' });
      expect(talks.talk()!.outcome).toBe("Can't reach the server. Check your connection and try again.");
    } finally {
      vi.useRealTimers();
    }
  });

  it('gives up a talk that is being set up, and hangs up the one that comes anyway', async () => {
    void talks.call(FRONT_DESK);
    await settle();
    talks.end();
    await settle();
    expect(talks.talk()).toBeNull();
    expect(audio.microphone.open).toBe(false);
    startRequest().flush(STARTED);
    await settle();
    const [socket] = FakeSocket.all;
    socket.open();
    expect(socket.messages.map((message) => message['type'])).toEqual(['hello', 'end']);
    expect(talks.talk()).toBeNull();
  });

  it('does not put a running talk away', async () => {
    await talking();
    talks.dismiss();
    expect(talks.talk()?.phase).toBe('talking');
  });
});
