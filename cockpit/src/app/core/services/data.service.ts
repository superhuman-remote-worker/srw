import { Injectable, inject, signal } from '@angular/core';
import { JobContextService } from './job-context.service';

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
 * There is one selection: `currentJobId` is `JobContextService.activeJobId`.
 * Every panel reads it, the workbench's job picker, the Jobs list's "Open in
 * Workbench" and the review queue set it, and the workbench page keeps it in
 * its URL (`/workbench?job=<id>`).
 *
 * This service used to take two optional constructor parameters as a "test
 * mode" that skipped JobContextService. Angular fills such parameters, so the
 * test mode was what ran in the app: the selection lived here alone and never
 * reached JobContextService, which the job picker read.
 */

/** Where the AUTO switch is remembered, per browser. */
const AUTO_REFRESH_STORAGE_KEY = 'workbench-auto-refresh';

/** AUTO is off until the reader switches it on. */
function storedAutoRefresh(): boolean {
  try {
    return localStorage.getItem(AUTO_REFRESH_STORAGE_KEY) === 'on';
  } catch {
    return false;
  }
}

@Injectable({ providedIn: 'root' })
export class DataService {
  private readonly jobContext = inject(JobContextService);

  /** Currently selected job ID — the signal every workbench panel reacts to. */
  readonly currentJobId = this.jobContext.activeJobId.asReadonly();

  readonly isLoading = signal<boolean>(false);
  readonly error = signal<string | null>(null);

  /** List of jobs — JobContextService's. */
  readonly jobs = this.jobContext.jobs;

  // ===== The AUTO switch =====
  /**
   * While it is on, LiveTailService refreshes the job list every 15 s and
   * lets the open panels follow a running job. Off by default, so an open
   * workbench sends no requests of its own; the reader's choice is remembered
   * per browser. Off: the list and the panels stay as loaded until refreshed.
   */
  readonly autoRefreshEnabled = signal<boolean>(storedAutoRefresh());

  /** Bumped by {@link refresh}; LiveTailService refreshes every open panel. */
  private readonly _refreshRequests = signal(0);
  readonly refreshRequests = this._refreshRequests.asReadonly();

  /** Select a job, or none with null. */
  setCurrentJob(jobId: string | null): void {
    if (jobId === this.jobContext.activeJobId()) return;
    this.jobContext.selectJob(jobId);
    this.error.set(null);
  }

  /** Load list of jobs — delegates to JobContextService. */
  loadJobs(): Promise<void> {
    return this.jobContext.loadJobs();
  }

  /**
   * Select a job. The audit + chat streams load lazily via their own paged
   * trace services (driven by `currentJobId`); graph via GraphService. Nothing
   * is eagerly downloaded here anymore — that bulk path OOM'd large jobs.
   */
  async loadJob(jobId: string): Promise<void> {
    this.setCurrentJob(jobId);
  }

  /**
   * Bring the open panels up to date for the current job.
   *
   * This used to set the job to null and back in one turn; the panels' effects
   * run after the turn, saw the same id and reloaded nothing. A request the
   * panels can see replaces it.
   */
  refresh(): void {
    if (!this.currentJobId()) return;
    this._refreshRequests.update((n) => n + 1);
  }

  /** Deselect the current job. */
  clear(): void {
    this.setCurrentJob(null);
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
