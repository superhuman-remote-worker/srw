import {HttpClient} from '@angular/common/http';
import {Injectable, Signal, computed, inject, signal} from '@angular/core';
import {Observable} from 'rxjs';
import {environment} from '../environment';
import {VoiceLive} from '../models/voice.model';
import {
  VoiceTestAnswer, VoiceTestExamples, VoiceTestFinished, VoiceTestLine, VoiceTestMode, VoiceTestRefusal, VoiceTestStarted, VoiceTestStep,
} from '../models/voice-test.model';

export type VoiceTestPhase = 'starting' | 'running' | 'over' | 'refused';

/** One test as the page shows it. What it found stays readable when it is over. */
export class VoiceTestRun {
  private readonly state = signal<VoiceTestPhase>('starting');
  readonly phase: Signal<VoiceTestPhase> = this.state.asReadonly();
  readonly active = computed(() => this.state() === 'starting' || this.state() === 'running');
  readonly started = signal<VoiceTestStarted | null>(null);
  readonly answers = signal<VoiceTestAnswer[]>([]);
  readonly steps = signal<VoiceTestStep[]>([]);
  readonly finished = signal<VoiceTestFinished | null>(null);
  readonly refusal = signal<VoiceTestRefusal | null>(null);

  /** `live`: what is tested. `close` ends the request, and with it the test. */
  constructor(readonly live: VoiceLive, private readonly close: () => void) {}

  take(line: VoiceTestLine): void {
    if (!this.active()) return;
    if (this.state() === 'starting') this.state.set('running');
    if (line.type === 'started') this.started.set(line);
    else if (line.type === 'run') this.answers.update((all) => [...all, line]);
    else if (line.type === 'step') this.steps.update((all) => [...all, line]);
    else if (line.type === 'finished') this.over(line);
  }

  refuse(refusal: VoiceTestRefusal): void {
    if (!this.active()) return;
    this.refusal.set(refusal);
    this.state.set('refused');
  }

  /** Ended with these words; the first ones count. */
  over(line: VoiceTestFinished): void {
    if (!this.active()) return;
    this.finished.set(line);
    this.state.set('over');
  }

  stop(): void {
    this.over({type: 'finished', reason: 'here'});
    this.close();
  }
}

/** Trying a voice out in writing: the situations, and the quick check of its servers. */
@Injectable({providedIn: 'root'})
export class VoiceTestService {
  private readonly http = inject(HttpClient);
  private readonly url = `${environment.apiUrl}/experts/voice-tests`;
  private readonly current = signal<VoiceTestRun | null>(null);

  /** A test runs in this tab. The voice gateway takes one at a time. */
  readonly running = computed(() => !!this.current()?.active());

  examples(): Observable<VoiceTestExamples> {
    return this.http.get<VoiceTestExamples>(this.url);
  }

  /** Try the voice as it stands in the form. Null while another test runs. */
  start(live: VoiceLive, options: {mode: VoiceTestMode; runs?: number}): VoiceTestRun | null {
    if (this.running()) return null;
    const request = new AbortController();
    const test = new VoiceTestRun(live, () => request.abort());
    this.current.set(test);
    void this.read(test, {live, ...options}, request.signal);
    return test;
  }

  /** A raw `fetch`, as `ApiService.streamTTSPlan`: the answer comes line by line, to a POST. */
  private async read(test: VoiceTestRun, body: object, signal: AbortSignal): Promise<void> {
    try {
      const response = await fetch(`${this.url}?ngsw-bypass=true`, {
        method: 'POST',
        headers: {'Content-Type': 'application/json', 'X-CSRF': '1'},
        body: JSON.stringify(body),
        credentials: 'include',
        signal,
      });
      if (!response.ok || !response.body) {
        test.refuse(refusalOf(await response.json().catch(() => null)));
        return;
      }
      for await (const line of linesOf(response.body)) test.take(line);
    } catch {
      if (test.phase() === 'starting') test.refuse({});
    }
    test.over({type: 'finished', reason: 'stopped'});  // unless its last line said more
  }
}

/** The events of an answer; the name of each is in its data as well. */
async function* linesOf(body: ReadableStream<Uint8Array>): AsyncGenerator<VoiceTestLine> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let rest = '';
  try {
    for (;;) {
      const {done, value} = await reader.read();
      if (done) return;
      const lines = (rest + decoder.decode(value, {stream: true})).split('\n');
      rest = lines.pop() ?? '';
      for (const line of lines) {
        if (line.startsWith('data: ')) yield JSON.parse(line.slice(6)) as VoiceTestLine;
      }
    }
  } finally {
    // A line that cannot be read ends the test too.
    void reader.cancel().catch(() => undefined);
  }
}

/** What the server says with a test it refuses, in one form. */
function refusalOf(body: {detail?: unknown} | null): VoiceTestRefusal {
  const detail = body?.detail;
  if (typeof detail === 'string') {
    const [, field, message] = /^(live(?:\.\w+|\[\d+\])+): (.*)$/s.exec(detail) ?? [];
    return field ? {field, message} : {message: detail};
  }
  if (Array.isArray(detail)) return {message: detail.map((each) => String(each?.msg ?? '')).filter(Boolean).join(' ')};
  return (detail ?? {}) as VoiceTestRefusal;
}
