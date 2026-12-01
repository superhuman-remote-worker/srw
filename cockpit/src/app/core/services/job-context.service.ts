import { Injectable, computed, effect, inject, signal, untracked } from '@angular/core';
import { firstValueFrom } from 'rxjs';
import { ApiService } from './api.service';
import { EMPTY_JOB_LIST_PAGE, JobSummary } from '../models/audit.model';

/** How many jobs the shared list holds: the newest ones the reader may see. */
export const JOB_LIST_LIMIT = 100;

/**
 * Single source of truth for "which job is selected" and "what jobs are available."
 * Both DataService and JobArtifactService delegate to this service.
 *
 * The selection is {@link activeJobId}; `DataService.currentJobId` is this
 * same signal. The list holds the {@link JOB_LIST_LIMIT} newest jobs, so a
 * selected job can be outside it: a job opened by link, or one that more than
 * a hundred newer jobs followed. Such a job's row is read on its own
 * ({@link activeJob}) and read again with every list refresh, so its name,
 * its status and its phase setting are known like any listed job's.
 */
@Injectable({ providedIn: 'root' })
export class JobContextService {
  private readonly api = inject(ApiService);

  /** Currently selected job ID across all cockpit views */
  readonly activeJobId = signal<string | null>(null);

  /** Available jobs list, shared by all dropdowns */
  readonly jobs = signal<JobSummary[]>([]);

  /** Whether a job list load is in progress */
  readonly isLoadingJobs = signal(false);

  /** False until a list read has answered; nothing says yet what the list holds. */
  private readonly listRead = signal(false);

  /** The selected job's row, read on its own because the list does not hold it. */
  private readonly unlisted = signal<JobSummary | null>(null);

  /** The id whose own read answered "no such job" (or none the reader may see). */
  private readonly unknownJobId = signal<string | null>(null);

  /** Told apart from a stale answer when the selection moved on meanwhile. */
  private unlistedRead = 0;

  /** The selected job's row: from the list, or read on its own. Null until known. */
  readonly activeJob = computed<JobSummary | null>(() => {
    const id = this.activeJobId();
    if (!id) return null;
    const listed = this.jobs().find((job) => job.id === id);
    if (listed) return listed;
    const own = this.unlisted();
    return own?.id === id ? own : null;
  });

  /** The server does not know the selected job, or the reader may not see it. */
  readonly activeJobUnknown = computed(() => {
    const id = this.activeJobId();
    return !!id && !this.activeJob() && this.unknownJobId() === id;
  });

  /**
   * What a job picker lists: the selected job first when the list does not
   * hold it, then the list.
   */
  readonly listedJobs = computed<JobSummary[]>(() => {
    const jobs = this.jobs();
    const active = this.activeJob();
    return active && !jobs.some((job) => job.id === active.id) ? [active, ...jobs] : jobs;
  });

  constructor() {
    // The selected job is not in the list: read its row. `jobs` is a new
    // array after every list read, so this is also what keeps that row
    // current while the list refreshes.
    effect(() => {
      const id = this.activeJobId();
      const listed = !!id && this.jobs().some((job) => job.id === id);
      const listRead = this.listRead();
      untracked(() => {
        if (!id || listed) {
          this.unlistedRead++;
          if (this.unlisted()) this.unlisted.set(null);
          return;
        }
        if (listRead) void this.readUnlisted(id);
      });
    });
  }

  /** Select a job (or null to deselect) */
  selectJob(jobId: string | null): void {
    this.activeJobId.set(jobId);
  }

  /** Load/refresh the jobs list from the API */
  async loadJobs(): Promise<void> {
    this.isLoadingJobs.set(true);
    try {
      const jobs = await firstValueFrom(this.api.getJobs());
      this.jobs.set(jobs);
      this.listRead.set(true);
    } finally {
      this.isLoadingJobs.set(false);
    }
  }

  /**
   * Whether a job's rows should show their phase (strategic / tactical).
   *
   * False only for a job known to run without phases. Such a job never
   * leaves its first phase, and rows it wrote before the agent stopped
   * labelling them all say "strategic". A job with phases, one whose setting
   * is unknown (jobs from before the setting were all phased) and one that is
   * neither in the list nor the selected job keep their labels.
   */
  plansInPhases(jobId: string | null): boolean {
    if (!jobId) return true;
    const job =
      this.jobs().find((candidate) => candidate.id === jobId) ??
      (this.unlisted()?.id === jobId ? this.unlisted() : null);
    return job?.phases !== false;
  }

  /**
   * Read the list again, and keep the one on screen when the read fails or
   * another read is under way. For a refresh that repeats: `loadJobs()` turns
   * a failed read into an empty list, which would empty a job picker every
   * time the server restarts.
   */
  async refreshJobs(): Promise<void> {
    if (this.isLoadingJobs()) return;
    this.isLoadingJobs.set(true);
    try {
      const page = await firstValueFrom(this.api.getJobsPage({ limit: JOB_LIST_LIMIT }));
      // `getJobsPage` answers a failed read with this one shared object.
      if (page !== EMPTY_JOB_LIST_PAGE) {
        this.jobs.set(page.jobs);
        this.listRead.set(true);
      }
    } finally {
      this.isLoadingJobs.set(false);
    }
  }

  /**
   * One job's list row. The job list's search matches an id by prefix, and
   * its rows are the small ones the picker and the live tail need; the
   * single-job read carries the job's whole frozen configuration.
   */
  private async readUnlisted(jobId: string): Promise<void> {
    const read = ++this.unlistedRead;
    const page = await firstValueFrom(this.api.getJobsPage({ search: jobId, limit: 5 }));
    if (read !== this.unlistedRead || this.activeJobId() !== jobId) return;
    // A failed read says nothing about the job: keep what is known.
    if (page === EMPTY_JOB_LIST_PAGE) return;
    const job = page.jobs.find((candidate) => candidate.id === jobId) ?? null;
    this.unlisted.set(job);
    this.unknownJobId.set(job ? null : jobId);
  }
}
