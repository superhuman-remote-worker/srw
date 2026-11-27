import {
  Injectable,
  inject,
  signal,
  effect,
  Injector,
  runInInjectionContext,
  untracked,
} from '@angular/core';
import { ApiService } from './api.service';
import { IndexedDbService } from './indexed-db.service';
import { JobContextService } from './job-context.service';
import { JobSummary } from '../models/audit.model';

/**
 * Job-selection state for the workbench dashboard.
 *
 * Historically this also eagerly downloaded a job's entire audit/chat/graph
 * streams into IndexedDB and exposed a slider-windowed view — that bulk path
 * OOM'd the orchestrator on large jobs (see
 * knowledge-base/knowledge/features/debug_audit_view_refactor.md). The streams now load lazily via
 * their own paged services (AuditTraceService / ChatTraceService) and graph via
 * GraphService, all keyed off `currentJobId`. What remains here is the thin
 * selection state, the AUTO switch and the refresh request the panels react to.
 * What AUTO drives (the job-list refresh and the panels' live tail) lives in
 * LiveTailService.
 *
 * Note for whoever touches the constructor: Angular fills both optional
 * parameters, so the "test mode" branch is also the one that runs in the app.
 * `jobContext` is undefined here at runtime, the effect that would mirror
 * `JobContextService.activeJobId` is never set up, and `setCurrentJob` does
 * not reach `JobContextService.selectJob`. The workbench's selection is this
 * service's `currentJobId` alone.
 */

/** Where the AUTO switch is remembered, per browser. */
const AUTO_REFRESH_STORAGE_KEY = 'workbench-auto-refresh';

/** AUTO is on until the reader switches it off. */
function storedAutoRefresh(): boolean {
  try {
    return localStorage.getItem(AUTO_REFRESH_STORAGE_KEY) !== 'off';
  } catch {
    return true;
  }
}

@Injectable({ providedIn: 'root' })
export class DataService {
  private readonly jobContext!: JobContextService;
  private injector: Injector | null = null;

  /**
   * Optional args put the service in test mode (skips Angular DI + effects).
   * Production construction takes no args and resolves deps via `inject()`.
   */
  constructor(api?: ApiService, db?: IndexedDbService) {
    if (api && db) {
      this.jobs = signal<JobSummary[]>([]);
    } else {
      this.injector = inject(Injector);
      this.jobContext = inject(JobContextService);
      this.jobs = this.jobContext.jobs;
      this.setupEffects();
    }
  }

  /** Currently selected job ID — the signal every workbench panel reacts to. */
  private readonly _currentJobId = signal<string | null>(null);
  readonly currentJobId = this._currentJobId.asReadonly();

  readonly isLoading = signal<boolean>(false);
  readonly error = signal<string | null>(null);

  /** List of jobs — delegates to JobContextService (fallback signal for test mode). */
  readonly jobs: ReturnType<typeof signal<JobSummary[]>>;

  // ===== The AUTO switch =====
  /**
   * While it is on, LiveTailService refreshes the job list every 15 s and
   * lets the open panels follow a running job. On by default, remembered per
   * browser. Off: the list and the panels stay as loaded until refreshed.
   */
  readonly autoRefreshEnabled = signal<boolean>(storedAutoRefresh());

  /** Bumped by {@link refresh}; LiveTailService refreshes every open panel. */
  private readonly _refreshRequests = signal(0);
  readonly refreshRequests = this._refreshRequests.asReadonly();

  private setupEffects(): void {
    if (!this.injector) return;
    runInInjectionContext(this.injector, () => {
      // Sync job selection from JobContextService.
      effect(() => {
        const jobId = this.jobContext.activeJobId();
        untracked(() => {
          if (jobId) {
            this.loadJob(jobId);
          } else {
            this.clearInternal();
          }
        });
      });
    });
  }

  /**
   * Set the current job. In production mode, delegates to JobContextService
   * (the effect handles calling loadJob). In test mode, calls loadJob directly.
   */
  setCurrentJob(jobId: string | null): void {
    if (this.jobContext) {
      this.jobContext.selectJob(jobId);
    }
    if (jobId) {
      this.loadJob(jobId);
    } else {
      this.clearInternal();
    }
  }

  /** Load list of jobs — delegates to JobContextService. */
  async loadJobs(): Promise<void> {
    if (this.jobContext) {
      return this.jobContext.loadJobs();
    }
  }

  /**
   * Select a job. The audit + chat streams load lazily via their own paged
   * trace services (driven by `currentJobId`); graph via GraphService. Nothing
   * is eagerly downloaded here anymore — that bulk path OOM'd large jobs.
   */
  async loadJob(jobId: string): Promise<void> {
    if (jobId === this._currentJobId()) {
      return; // Already selected
    }
    this._currentJobId.set(jobId);
    this.error.set(null);
  }

  /**
   * Bring the open panels up to date for the current job.
   *
   * This used to set the job to null and back in one turn; the panels' effects
   * run after the turn, saw the same id and reloaded nothing. A request the
   * panels can see replaces it.
   */
  refresh(): void {
    if (!this._currentJobId()) return;
    this._refreshRequests.update((n) => n + 1);
  }

  /** Deselect the current job. */
  clear(): void {
    if (this.jobContext) {
      this.jobContext.selectJob(null);
    } else {
      this.clearInternal();
    }
  }

  private clearInternal(): void {
    this._currentJobId.set(null);
    this.error.set(null);
  }

  // ===== The AUTO switch =====

  startAutoRefresh(): void {
    this.setAutoRefresh(true);
  }

  stopAutoRefresh(): void {
    this.setAutoRefresh(false);
  }

  toggleAutoRefresh(): void {
    this.setAutoRefresh(!this.autoRefreshEnabled());
  }

  private setAutoRefresh(enabled: boolean): void {
    this.autoRefreshEnabled.set(enabled);
    try {
      localStorage.setItem(AUTO_REFRESH_STORAGE_KEY, enabled ? 'on' : 'off');
    } catch {
      // Storage is unavailable: the switch holds for this visit.
    }
  }
}
