import { HttpErrorResponse } from '@angular/common/http';
import { Injectable, computed, inject, signal } from '@angular/core';
import { TranslocoService } from '@jsverse/transloco';
import { firstValueFrom, retry, throwError, timer } from 'rxjs';
import {
  LiveTalkClient,
  LiveTalkEnd,
  LiveTalkError,
  LiveTalkLine,
  LiveTalkProblem,
  LiveTalkState,
} from '../audio/live-talk-client';
import { newRequestId } from '../util/request-id';
import { Automation, AutomationsService, LiveSessionStart } from './automations.service';
import { ErrorMessageService } from './error-message.service';

export interface LiveTalk {
  automationId: string;
  name: string;
  /** `failed`: no talk came about. */
  phase: 'connecting' | 'talking' | 'ended' | 'failed';
  /** The job this talk is, once the server has made one. */
  jobId: string | null;
  startedAt: number | null;
  endedAt: number | null;
  /** Why it ended or failed, in words. */
  outcome: string;
}

/** What the job's record and the call card say where a phone number stands otherwise. */
const PLACE = 'Cockpit';

/**
 * The one live talk of this tab. The root owns it, so a talk goes on while the
 * person moves to another page of the Cockpit; `app-live-talk-bar` shows it on
 * every one. knowledge-base/knowledge/features/browser_live_talk.md §4.10.
 */
@Injectable({ providedIn: 'root' })
export class LiveTalkService {
  private readonly automations = inject(AutomationsService);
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
  readonly level = signal({ input: 0, voice: 0 });
  /** Something that failed while the talk goes on, in words. */
  readonly problem = signal('');

  private client: LiveTalkClient | null = null;
  private microphoneLost = false;
  /** Another voice took over: `new` until it speaks, `heard` while it says its first words. */
  private switched: 'new' | 'heard' | null = null;

  /** Calls a live automation. Resolves when the talk is open, or came to nothing. */
  async call(automation: Pick<Automation, 'id' | 'name' | 'live_start'>): Promise<void> {
    if (this.active()) return;
    const key = newRequestId();
    const client = (this.client = new LiveTalkClient({
      client: 'cockpit',
      tone: true,
      start: async (offer) => {
        const ask = async (offered: boolean) =>
          this.start(automation.id, key, offered ? await offer() : undefined);
        const known = automation.live_start?.offer_required === true;
        const started = await ask(known).catch((error) => {
          // The line got another voice after this page had read the automation.
          if (known || refusalOf(error)?.code !== 'offer_required') throw error;
          return ask(true);
        });
        if (this.client === client) this.patch({ jobId: started.job_id });
        return started;
      },
      onState: (state) => {
        this.state.set(state);
        this.recovered(state);
      },
      onTranscript: (line) => this.lines.update((lines) => withLine(lines, line)),
      onLevel: (level) => this.level.set(level),
      onProblem: (problem) => this.failed(problem),
      onEnd: (end) => this.ended(end),
    }));
    this.current.set({
      automationId: automation.id,
      name: automation.name,
      phase: 'connecting',
      jobId: null,
      startedAt: null,
      endedAt: null,
      outcome: '',
    });
    this.state.set('listening');
    this.muted.set(false);
    this.lines.set([]);
    this.level.set({ input: 0, voice: 0 });
    this.problem.set('');
    this.microphoneLost = false;
    this.switched = null;
    window.addEventListener('beforeunload', this.warn);
    window.addEventListener('pagehide', this.leave);

    try {
      await client.start();
      this.patch({ phase: 'talking', startedAt: Date.now() });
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
          count: 1,
          delay: (error: HttpErrorResponse) =>
            error.status === 0 || error.status === 504 ? timer(1000) : throwError(() => error),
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
      this.words(`liveTalk.problem.${problem.code}`) ??
        this.transloco.translate('liveTalk.problem.unknown'),
    );
  }

  private ended(end: LiveTalkEnd): void {
    this.release();
    this.patch({
      phase: 'ended',
      endedAt: Date.now(),
      outcome:
        this.words(`liveTalk.ended.${end.reason}`) ??
        this.transloco.translate('liveTalk.ended.unknown'),
    });
  }

  private release(): void {
    this.client = null;
    this.problem.set('');
    this.level.set({ input: 0, voice: 0 });
    window.removeEventListener('beforeunload', this.warn);
    window.removeEventListener('pagehide', this.leave);
  }

  /** Why no talk came about. A refused start may name the job it had made. */
  private refusal(error: LiveTalkError): Partial<LiveTalk> {
    if (error.code !== 'start_failed') {
      return { outcome: this.transloco.translate(`liveTalk.failed.${error.code}`) };
    }
    const detail = refusalOf(error.cause);
    const outcome =
      (detail?.code ? this.words(`liveTalk.refused.${detail.code.replace('.', '_')}`) : null) ??
      detail?.message ??
      this.errors.translate(error.cause, 'liveTalk.failed.start_failed');
    return { outcome, ...(detail?.job_id ? { jobId: detail.job_id } : {}) };
  }

  private words(key: string): string | null {
    const words = this.transloco.translate(key);
    return words === key ? null : words;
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
): { code?: string; message?: string; job_id?: string } | undefined {
  return (error as HttpErrorResponse | undefined)?.error?.detail;
}

/** A piece that comes again with its id replaces the one before. */
function withLine(lines: LiveTalkLine[], line: LiveTalkLine): LiveTalkLine[] {
  const at = line.id ? lines.findIndex((known) => known.id === line.id) : -1;
  return at < 0 ? [...lines, line] : lines.map((known, i) => (i === at ? line : known));
}
