import {DOCUMENT, Injectable, OnDestroy, computed, effect, inject, signal, untracked} from '@angular/core';
import {HttpClient, HttpErrorResponse, HttpParams} from '@angular/common/http';
import {TranslocoService} from '@jsverse/transloco';
import {Observable, Subscription, map} from 'rxjs';
import {environment} from '../environment';
import {isLegionRead, type LegionRead} from '../models/legion.model';
import {type LegionDecision, legionDecision, readLegionMirror} from '../util/legion-switch';
import {PERSONAL_PROJECT_LABEL_KEY, projectDisplayName} from '../util/project-display-name';
import {SettingsService} from './settings.service';
import {UserService} from './user.service';
import {ViewModeService} from './view-mode.service';

/** The read's query (`GET /api/me/legion`, § Data "Parameters"). */
export interface LegionReadParams {
  /** The landing sends 9; absent means every frame (the full view). */
  frames?: number;
  /** Units drawn per frame, 1–200; the server's default is 13. */
  dots?: number;
  /** One frame only: a project id, or `none` for "No project". */
  project?: string;
}

export interface LegionStartOptions extends LegionReadParams {
  /**
   * Follow the user's legion switch (default true, the New chat screen):
   * no read while it is off or still undecided. The full view `/settings/legion`
   * passes false: the user asked for it.
   */
  followSwitch?: boolean;
}

/** The New chat screen's read: nine places, nine dots a frame, the user's switch. */
export const LANDING_LEGION_READ: Readonly<LegionStartOptions> = {frames: 9, dots: 9, followSwitch: true};

/** The full view's read (`/settings/legion`): every frame, 13 dots a frame, whatever the switch says. */
export const FULL_LEGION_READ: Readonly<LegionStartOptions> = {dots: 13, followSwitch: false};

/**
 * Where the polled read stands:
 * - `idle`: not started, switched off, or waiting for the switch;
 * - `loading`: the first read is on its way (nothing to draw yet);
 * - `ready`: `read()` holds the latest good answer. A refresh that fails
 *   keeps it on screen (the legion must not move unless it has to); the
 *   next tick tries again;
 * - `failed`: no read has succeeded yet and the last one failed or was not
 *   the read (an HTML page, a proxy's error): hide the legion, say nothing;
 * - `old-server`: the orchestrator does not know the read (404), also on a
 *   refresh (the server was rolled back): treat it like the switch being off.
 */
export type LegionReadStatus = 'idle' | 'loading' | 'ready' | 'failed' | 'old-server';

/** The refresh period while the tab is visible, plus up to `LEGION_JITTER_MS`. */
export const LEGION_REFRESH_MS = 60_000;
export const LEGION_JITTER_MS = 5_000;

/** A body that parsed but is not the legion read. */
export class LegionShapeError extends Error {
  constructor() {
    super('The answer is not the legion read');
    this.name = 'LegionShapeError';
  }
}

/**
 * The legion's data (legion_view_on_the_new_chat_landing.md § Data,
 * "Refresh"): one read when the consumer starts it, again when the tab
 * becomes visible, every 60 s with a few seconds of jitter while it is
 * visible, and again when an admin flips "All data" / "Only my data". No
 * read while the tab is hidden, while the switch is off or undecided, or
 * after an old server answered 404.
 *
 * Not provided in root: provide it in the consumer's `providers`, so it stops
 * with the consumer (the New chat screen, the `/settings/legion` page), not only when
 * the tab hides. The admin's view mode reaches the server through
 * `viewAsInterceptor`'s `X-Admin-View-As` header; this read never sends a
 * per-request override, or it would not follow the switch.
 */
@Injectable()
export class LegionService implements OnDestroy {
  private readonly http = inject(HttpClient);
  private readonly settings = inject(SettingsService);
  private readonly viewMode = inject(ViewModeService);
  private readonly user = inject(UserService);
  private readonly transloco = inject(TranslocoService);
  private readonly document = inject(DOCUMENT);
  private readonly baseUrl = environment.apiUrl;

  /** The latest good read; null while nothing may be drawn. */
  readonly read = signal<LegionRead | null>(null);
  readonly status = signal<LegionReadStatus>('idle');

  /**
   * The user's legion switch, decided from this device's mirror until the
   * account answers (core/util/legion-switch.ts). The mirror is read again
   * whenever the preferences signals move.
   */
  readonly switchDecision = computed<LegionDecision>(() =>
    legionDecision(readLegionMirror(), this.settings.preferencesLoad(), this.settings.preferences().legion_view),
  );

  /** The New chat screen shows the starter prompts instead of the legion. */
  readonly showStarterPrompts = computed(() => this.switchDecision() === 'off' || this.status() === 'old-server');

  private readonly options = signal<LegionStartOptions | null>(null);
  private on = false;
  private oldServer = false;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private inflight: Subscription | null = null;
  private readonly onVisibility = () => this.visibilityChanged();
  private readonly gate = effect(() => {
    const options = this.options();
    const on = options !== null && (options.followSwitch === false || this.switchDecision() === 'on');
    // Tracked so that an admin's flip refetches at once.
    this.viewMode.effectiveMode();
    untracked(() => this.reconcile(on));
  });

  constructor() {
    this.document.addEventListener('visibilitychange', this.onVisibility);
  }

  /** Start (or restart with new parameters) the polled read. */
  start(options: LegionStartOptions = {}): void {
    this.oldServer = false;
    this.options.set({...options});
  }

  /** Stop polling and forget the read. */
  stop(): void {
    this.options.set(null);
    this.halt();
  }

  /** Read now, if the read is running and the tab is visible. */
  refresh(): void {
    if (this.on && !this.oldServer && this.visible()) this.fetchNow();
  }

  /** One read, not polled: a frame's own list on the full view. Errors on
   * any failure; a 404 is an `HttpErrorResponse` with status 404. */
  get(params: LegionReadParams = {}): Observable<LegionRead> {
    let query = new HttpParams();
    if (params.frames != null) query = query.set('frames', String(params.frames));
    if (params.dots != null) query = query.set('dots', String(params.dots));
    if (params.project != null) query = query.set('project', params.project);
    return this.http.get<unknown>(`${this.baseUrl}/me/legion`, {params: query}).pipe(
      map((body) => {
        if (!isLegionRead(body)) throw new LegionShapeError();
        return this.withPersonalName(body);
      }),
    );
  }

  /**
   * The caller's own personal project, under its generated name, is named
   * "Personal project" as the read arrives (core/util/project-display-name.ts),
   * so the frames' order, titles, cards and lists all say it. A language
   * switch shows in the next read.
   */
  private withPersonalName(read: LegionRead): LegionRead {
    const own = this.user.currentUser()?.default_project_id;
    const label = this.transloco.translate(PERSONAL_PROJECT_LABEL_KEY);
    if (!own || label === PERSONAL_PROJECT_LABEL_KEY) return read;
    return {
      ...read,
      centuries: read.centuries.map((century) => {
        if (century.project_name === null) return century;
        const name = projectDisplayName(century.project_name, century.project_id, own, label);
        return name === century.project_name ? century : {...century, project_name: name};
      }),
    };
  }

  ngOnDestroy(): void {
    this.stop();
    this.gate.destroy();
    this.document.removeEventListener('visibilitychange', this.onVisibility);
  }

  private reconcile(on: boolean): void {
    this.on = on;
    if (!on) {
      this.halt();
      this.read.set(null);
      this.status.set('idle');
      return;
    }
    if (this.oldServer) {
      // Switched off and on again after a 404: still the old server, still
      // the starter prompts (the off branch had set `idle`).
      this.status.set('old-server');
      return;
    }
    if (this.visible()) this.fetchNow();
  }

  private visibilityChanged(): void {
    if (!this.visible()) {
      this.clearTimer();
      return;
    }
    this.refresh();
  }

  private fetchNow(): void {
    const options = this.options();
    if (!options) return;
    this.inflight?.unsubscribe();
    if (this.read() === null) this.status.set('loading');
    // Scheduled before the request, so a synchronous 404 can still clear it.
    this.schedule();
    this.inflight = this.get(options).subscribe({
      next: (read) => {
        this.read.set(read);
        this.status.set('ready');
      },
      error: (error: unknown) => {
        if (error instanceof HttpErrorResponse && error.status === 404) {
          this.read.set(null);
          this.oldServer = true;
          this.clearTimer();
          this.status.set('old-server');
          return;
        }
        // A refresh blip keeps the last good read on screen; the timer
        // scheduled above retries. Only a screen that never had one hides.
        if (this.read() !== null) return;
        this.status.set('failed');
      },
    });
  }

  private schedule(): void {
    this.clearTimer();
    if (!this.on || !this.visible()) return;
    const delay = LEGION_REFRESH_MS + Math.floor(Math.random() * LEGION_JITTER_MS);
    this.timer = setTimeout(() => {
      this.timer = null;
      this.refresh();
    }, delay);
  }

  private halt(): void {
    this.clearTimer();
    this.inflight?.unsubscribe();
    this.inflight = null;
  }

  private clearTimer(): void {
    if (this.timer !== null) clearTimeout(this.timer);
    this.timer = null;
  }

  private visible(): boolean {
    return this.document.visibilityState !== 'hidden';
  }
}
