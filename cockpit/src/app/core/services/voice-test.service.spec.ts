import {provideHttpClient} from '@angular/common/http';
import {HttpTestingController, provideHttpClientTesting} from '@angular/common/http/testing';
import {TestBed} from '@angular/core/testing';
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {VoiceLive} from '../models/voice.model';
import {VoiceTestService} from './voice-test.service';

const LIVE: VoiceLive = {engine: {model: 'cascade-lobby'}, prompt: 'Calm.'};
const STARTED = {type: 'started', model: 'cascade-lobby', mode: 'situations', runs: 2, situations: 1, max_duration_s: 240, not_tested: ['speed']};
const RUN = {type: 'run', situation: 0, run: 1, got: 'answered', right: true, said: 'Um 7:20 Uhr, übrigens.', seconds: 0.4};
const FINISHED = {type: 'finished', reason: 'done', message: '', seconds: 3.5, requests: 3, usage: null};

const frame = (line: {type: string}) => `event: ${line.type}\ndata: ${JSON.stringify(line)}\n\n`;

describe('VoiceTestService', () => {
  let tests: VoiceTestService;
  let http: HttpTestingController;
  let body: ReadableStreamDefaultController<Uint8Array>;
  const fetched = vi.fn();
  const send = async (...texts: (string | Uint8Array)[]) => {
    for (const text of texts) body.enqueue(typeof text === 'string' ? new TextEncoder().encode(text) : text);
    await settled();
  };
  const settled = () => new Promise((resolve) => setTimeout(resolve));
  /** What the server answers a start with. */
  const answers = (status: number, detail?: unknown) => fetched.mockImplementation(async (_url: string, init: RequestInit) => {
    if (status !== 200) return new Response(JSON.stringify({detail}), {status});
    return new Response(new ReadableStream<Uint8Array>({
      start: (controller) => {
        body = controller;
        init.signal!.addEventListener('abort', () => controller.error(init.signal!.reason));
      },
    }));
  });

  beforeEach(() => {
    fetched.mockReset();
    vi.stubGlobal('fetch', fetched);
    TestBed.configureTestingModule({providers: [provideHttpClient(), provideHttpClientTesting()]});
    tests = TestBed.inject(VoiceTestService);
    http = TestBed.inject(HttpTestingController);
  });
  afterEach(() => {
    vi.unstubAllGlobals();
    TestBed.resetTestingModule();
  });

  it('reads the examples', () => {
    const got = vi.fn();
    tests.examples().subscribe(got);
    http.expectOne((request) => request.url.endsWith('/experts/voice-tests')).flush({examples: [], runs: 6, max_runs: 11});
    expect(got).toHaveBeenCalledWith({examples: [], runs: 6, max_runs: 11});
  });

  it('sends the draft, and shows each line as soon as it is there', async () => {
    answers(200);
    const test = tests.start(LIVE, {mode: 'situations', runs: 2})!;
    expect(test.phase()).toBe('starting');
    expect(tests.running()).toBe(true);
    await settled();
    const [url, init] = fetched.mock.calls[0];
    expect(url).toContain('/experts/voice-tests?ngsw-bypass=true');
    expect(init).toMatchObject({method: 'POST', credentials: 'include', headers: {'X-CSRF': '1', 'Content-Type': 'application/json'}});
    expect(JSON.parse(init.body)).toEqual({live: LIVE, mode: 'situations', runs: 2});

    await send(frame(STARTED), ': heartbeat\n\n');
    expect(test.phase()).toBe('running');
    expect(test.started()).toEqual(STARTED);
    // Lines come in pieces, cut in the middle of a letter.
    const first = new TextEncoder().encode(frame(RUN));
    const bytes = new TextEncoder().encode(frame(RUN) + frame({...RUN, run: 2}));
    const cut = bytes.indexOf(0xc3, first.length) + 1;
    await send(bytes.slice(0, cut));
    expect(test.answers()).toEqual([RUN]);
    await send(bytes.slice(cut));
    expect(test.answers()).toEqual([RUN, {...RUN, run: 2}]);
    await send(frame({type: 'later', situation: 0} as {type: string}));  // of a newer server
    await send(frame(FINISHED));
    body.close();
    await settled();
    expect(test.phase()).toBe('over');
    expect(test.finished()).toEqual(FINISHED);
    expect(tests.running()).toBe(false);
  });

  it('keeps the steps of a quick check', async () => {
    answers(200);
    const test = tests.start(LIVE, {mode: 'quick'})!;
    await settled();
    expect(JSON.parse(fetched.mock.calls[0][1].body)).toEqual({live: LIVE, mode: 'quick'});
    const step = {type: 'step', step: 'speak', stage: 'tts', seconds: 0.8, right: true, first_s: 0.31};
    await send(frame(step));
    expect(test.steps()).toEqual([step]);
    test.stop();
  });

  it('stops: the request is closed, and what was there stays', async () => {
    answers(200);
    const test = tests.start(LIVE, {mode: 'situations'})!;
    await settled();
    await send(frame(STARTED), frame(RUN));
    test.stop();
    expect(fetched.mock.calls[0][1].signal.aborted).toBe(true);
    expect(test.phase()).toBe('over');
    expect(test.finished()).toEqual({type: 'finished', reason: 'here'});
    expect(tests.running()).toBe(false);
    await settled();
    expect(test.finished()!.reason).toBe('here');
    expect(test.answers()).toHaveLength(1);
  });

  it('runs one at a time', async () => {
    answers(200);
    const first = tests.start(LIVE, {mode: 'quick'})!;
    expect(tests.start(LIVE, {mode: 'situations'})).toBeNull();
    await settled();
    expect(fetched).toHaveBeenCalledTimes(1);
    first.stop();
    const second = tests.start(LIVE, {mode: 'situations'})!;
    await settled();
    // The first one's end must not free the place of the second.
    expect(tests.running()).toBe(true);
    second.stop();
  });

  it('is over when the answer breaks off', async () => {
    answers(200);
    const test = tests.start(LIVE, {mode: 'situations'})!;
    await settled();
    await send(frame(STARTED));
    body.close();
    await settled();
    expect(test.finished()).toEqual({type: 'finished', reason: 'stopped'});
    const lost = tests.start(LIVE, {mode: 'situations'})!;
    await settled();
    await send(frame(STARTED));
    body.error(new TypeError('network error'));
    await settled();
    expect(lost.finished()).toEqual({type: 'finished', reason: 'stopped'});
    expect(tests.running()).toBe(false);
  });

  it.each([
    [409, {code: 'test_running', message: 'One at a time.'}, {code: 'test_running', message: 'One at a time.'}],
    [422, {code: 'voice_refused', message: 'No.', field: 'live.engine.tts.voice'}, {code: 'voice_refused', message: 'No.', field: 'live.engine.tts.voice'}],
    // The block's own check names the field in front of its words.
    [422, 'live.test.situations[2].say: must not be empty', {field: 'live.test.situations[2].say', message: 'must not be empty'}],
    [403, 'Not approved yet', {message: 'Not approved yet'}],
    // FastAPI's own list, about the request and not about the draft.
    [422, [{loc: ['body', 'runs'], msg: 'Input should be less than 16'}], {message: 'Input should be less than 16'}],
    [500, undefined, {}],
  ])('says why it was refused: %s', async (status, detail, refusal) => {
    answers(status, detail);
    const test = tests.start(LIVE, {mode: 'situations'})!;
    await settled();
    expect(test.phase()).toBe('refused');
    expect(test.refusal()).toEqual(refusal);
    expect(tests.running()).toBe(false);
  });

  it('says that SRW was not reached', async () => {
    fetched.mockRejectedValue(new TypeError('Failed to fetch'));
    const test = tests.start(LIVE, {mode: 'situations'})!;
    await settled();
    expect(test.phase()).toBe('refused');
    expect(test.refusal()).toEqual({});
  });
});
