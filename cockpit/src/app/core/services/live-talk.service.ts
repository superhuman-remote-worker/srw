import { HttpErrorResponse } from '@angular/common/http';
import { Injectable, computed, inject, signal } from '@angular/core';
import { TranslocoService } from '@jsverse/transloco';
import { firstValueFrom, retry, throwError, timer } from 'rxjs';
import { VoiceEngine, VoiceLive, isGptLive } from '../models/voice.model';
import {
  LiveTalkClient,
  LiveTalkEnd,
  LiveTalkError,
  LiveTalkLine,
  LiveTalkProblem,
  LiveTalkState,
  LiveTalkTransport,
} from '../audio/live-talk-client';
import { TalkTurn, TalkTurns } from '../audio/talk-turns';
import { newRequestId } from '../util/request-id';
import { ApiService } from './api.service';
import { Automation, AutomationsService, LiveSessionStart } from './automations.service';
import { ErrorMessageService } from './error-message.service';

export interface LiveTalk {
  /** Null: a voice is tried out from its form. There is no automation, no job and no transcript. */
  automationId: string | null;
  name: string;
  /** `failed`: no talk came about. */
  phase: 'connecting' | 'talking' | 'ended' | 'failed';
  /** The job this talk is, once the server has made one. */
  jobId: string | null;
  startedAt: number | null;
  endedAt: number | null;
  /** Why it ended or failed, in words. */
  outcome: string;
  /** What of the draft a start was refused for, as the server names it (`live.engine.voice`). */
  field?: string;
  /** A test: how long the stand-in for the agent waits, and the longest talk, in seconds. */
  test?: { delayS: number; maxS: number };
}

/** What the job's record and the call card say where a phone number stands otherwise. */
const PLACE = 'Cockpit';
/** How often a start is asked for again when its answer got lost: after 1, 2 and 3 seconds.
 *  A network that changes does so several times in a row. */
const LOST_ANSWERS = 3;
/** The texts of a test, where a talk's own do not fit. */
const TEST_TEXTS = 'voicePipelines.talk';
/** The server's clock of a test starts before the page's. */
const CLOCKS_APART_S = 15;

/**
 * The one live talk of this tab. The root owns it, so a talk goes on while the
 * person moves to another page of the Cockpit; `app-live-talk-bar` shows it on
 * every one. knowledge-base/knowledge/features/browser_live_talk.md §4.10.
 */
@Injectable({ providedIn: 'root' })
export class LiveTalkService {
  private readonly automations = inject(AutomationsService);
  private readonly api = inject(ApiService);
  private readonly errors = inject(ErrorMessageService);
  private readonly transloco = inject(TranslocoService);

  private readonly current = signal<LiveTalk | null>(null);
  readonly talk = this.current.asReadonly();
  /** A talk is on or being set up: one at a time. */
  readonly active = computed(() => {
    const phase = this.current()?.phase;
    return phase === 'connecting' || phase === 'talking';
  });
  readonly state = signal<LiveTalkState>('listening');
  readonly muted = signal(false);
  readonly lines = signal<LiveTalkLine[]>([]);
  /** A test: how long each answer took. */
  readonly turns = signal<readonly TalkTurn[]>([]);
  readonly level = signal({ input: 0, voice: 0 });
  /** Something that failed while the talk goes on, in words. */
  readonly problem = signal('');

  private client: LiveTalkClient | null = null;
  private repeat: () => Promise<void> = async () => undefined;
  private longest: ReturnType<typeof setTimeout> | undefined;
  private microphoneLost = false;
  /** Another voice took over: `new` until it speaks, `heard` while it says its first words. */
  private switched: 'new' | 'heard' | null = null;

  /** Calls a live automation. Resolves when the talk is open, or came to nothing. */
  async call(automation: Pick<Automation, 'id' | 'name' | 'live_start'>): Promise<void> {
    if (this.active()) return;
    const key = newRequestId();
    this.repeat = () => this.call(automation);
    await this.run(automation.id, automation.name, automation.live_start?.offer_required === true, {
      start: (offer) => this.start(automation.id, key, offer),
      started: ({ job_id }) => this.patch({ jobId: job_id }),
    });
  }

  /**
   * Talks with the voice in a form, as it stands there. A prepared answer takes
   * the place of the agent's, and nothing is kept.
   * knowledge-base/knowledge/features/browser_live_talk.md §4.11 step 3.
   */
  async tryVoice(live: VoiceLive, name: string): Promise<void> {
    if (this.active()) return;
    let turns = new TalkTurns(0);
    const show = () => this.turns.set(turns.turns);
    await this.run(null, name, isGptLive((live.engine as Partial<VoiceEngine>).model), {
      start: (offer) => firstValueFrom(this.api.startVoiceTalk(live, offer)),
      started: ({ delay_s, max_duration_s }) => {
        turns = new TalkTurns(delay_s * 1000);
        this.patch({ test: { delayS: delay_s, maxS: max_duration_s } });
      },
      onLines: () => {
        turns.written(this.lines());
        show();
      },
      onVoice: ({ waitedMs }, client) => {
        const direct = client.transportType === 'webrtc';
        if (direct) turns.soundedDirectly(performance.now(), client.heardAt, this.lines());
        else turns.sounded(waitedMs);
        show();
      },
      onMessage: (message, client) => {
        if (message['type'] === 'timing') turns.told(message, this.lines());
        else if (message['type'] === 'session.delegation.created') {
          turns.asked(performance.now(), client.heardAt, this.lines());
        }
        show();
      },
    });
  }

  /** Calls once more, after a call that did not come about: a new talk, with a job of its own. */
  again(): Promise<void> {
    return this.repeat();
  }

  private async run<Started extends { transport: LiveTalkTransport }>(
    automationId: string | null,
    name: string,
    /** The voice is known to want this page's offer. */
    offerKnown: boolean,
    talk: {
      start: (offer?: string) => Promise<Started>;
      started: (answer: Started) => void;
      onLines?: () => void;
      onVoice?: (began: { waitedMs: number }, client: LiveTalkClient) => void;
      onMessage?: (message: Record<string, unknown>, client: LiveTalkClient) => void;
    },
  ): Promise<void> {
    const client: LiveTalkClient = (this.client = new LiveTalkClient({
      client: 'cockpit',
      tone: true,
      start: async (offer) => {
        const ask = async (offered: boolean) => talk.start(offered ? await offer() : undefined);
        const started = await ask(offerKnown).catch((error) => {
          // The line got another voice after this page had read it.
          if (offerKnown || refusalOf(error)?.code !== 'offer_required') throw error;
          return ask(true);
        });
        if (this.client === client) talk.started(started);
        return started;
      },
      onState: (state) => {
        this.state.set(state);
        this.recovered(state);
      },
      onTranscript: (line) => {
        this.lines.update((lines) => withLine(lines, line));
        talk.onLines?.();
      },
      onLevel: (level) => this.level.set(level),
      onVoice: (began) => talk.onVoice?.(began, client),
      onMessage: (message) => talk.onMessage?.(message, client),
      onProblem: (problem) => this.failed(problem),
      onEnd: (end) => this.ended(end),
    }));
    this.current.set({
      automationId,
      name,
      phase: 'connecting',
      jobId: null,
      startedAt: null,
      endedAt: null,
      outcome: '',
    });
    this.state.set('listening');
    this.muted.set(false);
    this.lines.set([]);
    this.turns.set([]);
    this.level.set({ input: 0, voice: 0 });
    this.problem.set('');
    this.microphoneLost = false;
    this.switched = null;
    window.addEventListener('beforeunload', this.warn);
    window.addEventListener('pagehide', this.leave);

    try {
      await client.start();
      this.patch({ phase: 'talking', startedAt: Date.now() });
      // The server ends a test too. This is for a server that has gone meanwhile.
      const { test } = this.current() ?? {};
      if (test) this.longest = setTimeout(() => this.end(), test.maxS * 1000);
    } catch (error) {
      this.release();
      if ((error as LiveTalkError).code === 'cancelled') this.current.set(null);
      else this.patch({ phase: 'failed', ...this.refusal(error as LiveTalkError) });
    }
  }

  private start(id: string, key: string, offer?: string): Promise<LiveSessionStart> {
    const body = { place: PLACE, ...(offer ? { offer } : {}) };
    return firstValueFrom(
      this.automations.startLiveSession(id, body, key).pipe(
        // The answer got lost on the way. The key makes asking again safe.
        retry({
          count: LOST_ANSWERS,
          delay: (error: HttpErrorResponse, attempt) =>
            error.status === 0 || error.status === 504 ? timer(attempt * 1000) : throwError(() => error),
        }),
      ),
    );
  }

  /** Ends the talk, or gives up one that is still being set up. */
  end(): void {
    this.client?.end();
  }

  interrupt(): void {
    this.client?.interrupt();
  }

  toggleMute(): void {
    this.muted.update((muted) => !muted);
    this.client?.mute(this.muted());
  }

  /** Puts a talk that is over away. */
  dismiss(): void {
    if (!this.active()) this.current.set(null);
  }

  /** The voice speaks again, so what had failed is over. That it is another
   *  voice now stays to be read until that one has said something. */
  private recovered(state: LiveTalkState): void {
    if (this.microphoneLost) return;
    if (this.switched === 'new') {
      if (state === 'speaking') this.switched = 'heard';
    } else if (this.switched === 'heard' || state === 'speaking') {
      this.switched = null;
      this.problem.set('');
    }
  }

  private failed(problem: LiveTalkProblem): void {
    // Nothing else matters to somebody who is no longer heard.
    if (this.microphoneLost) return;
    this.microphoneLost = problem.code === 'microphone_lost';
    this.switched = problem.code === 'voice_switched' ? 'new' : null;
    this.problem.set(
      this.words(`problem.${problem.code}`) ??
        this.transloco.translate('liveTalk.problem.unknown'),
    );
  }

  private ended(end: LiveTalkEnd): void {
    this.release();
    const { test, startedAt } = this.current() ?? {};
    let reason = end.reason;
    if (end.problem?.code === 'test_ended') reason = 'test_ended';
    else if (test && Date.now() - startedAt! > (test.maxS - CLOCKS_APART_S) * 1000) reason = 'expired';
    this.patch({
      phase: 'ended',
      endedAt: Date.now(),
      outcome: this.words(`ended.${reason}`) ?? this.transloco.translate('liveTalk.ended.unknown'),
    });
  }

  private release(): void {
    this.client = null;
    clearTimeout(this.longest);
    this.problem.set('');
    this.level.set({ input: 0, voice: 0 });
    window.removeEventListener('beforeunload', this.warn);
    window.removeEventListener('pagehide', this.leave);
  }

  /** Why no talk came about. A refused start may name the job it had made. */
  private refusal(error: LiveTalkError): Partial<LiveTalk> {
    if (error.code !== 'start_failed') {
      return { outcome: this.words(`failed.${error.code}`) ?? '' };
    }
    const detail = refusalOf(error.cause);
    const outcome =
      (detail?.code ? this.words(`refused.${detail.code.replace('.', '_')}`) : null) ??
      detail?.message ??
      this.errors.translate(error.cause, 'liveTalk.failed.start_failed');
    return {
      outcome,
      ...(detail?.job_id ? { jobId: detail.job_id } : {}),
      ...(detail?.field ? { field: detail.field } : {}),
    };
  }

  /** A test's own words, or those of every talk. */
  private words(key: string): string | null {
    const from = this.current()?.automationId ? ['liveTalk'] : [TEST_TEXTS, 'liveTalk'];
    for (const root of from) {
      const words = this.transloco.translate(`${root}.${key}`);
      if (words !== `${root}.${key}`) return words;
    }
    return null;
  }

  private patch(change: Partial<LiveTalk>): void {
    this.current.update((talk) => talk && { ...talk, ...change });
  }

  /** The browser asks before a tab with a running talk is closed. */
  private readonly warn = (event: BeforeUnloadEvent): void => event.preventDefault();
  private readonly leave = (): void => this.end();
}

/** What the server says with a start it refuses. */
function refusalOf(
  error: unknown,
): { code?: string; message?: string; job_id?: string; field?: string } | undefined {
  return (error as HttpErrorResponse | undefined)?.error?.detail;
}

/** A piece that comes again with its id replaces the one before. */
function withLine(lines: LiveTalkLine[], line: LiveTalkLine): LiveTalkLine[] {
  const at = line.id ? lines.findIndex((known) => known.id === line.id) : -1;
  return at < 0 ? [...lines, line] : lines.map((known, i) => (i === at ? line : known));
}
