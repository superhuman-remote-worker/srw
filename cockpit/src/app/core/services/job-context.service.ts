import { Injectable, inject, signal } from '@angular/core';
import { firstValueFrom } from 'rxjs';
import { ApiService } from './api.service';
import { EMPTY_JOB_LIST_PAGE, JobSummary } from '../models/audit.model';

/**
 * Single source of truth for "which job is selected" and "what jobs are available."
 * Both DataService and JobArtifactService delegate to this service.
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
    } finally {
      this.isLoadingJobs.set(false);
    }
  }

  /**
   * Whether a job's rows should show their phase (strategic / tactical).
   *
   * False only for a job the list knows to run without phases. Such a job
   * never leaves its first phase, and rows it wrote before the agent stopped
   * labelling them all say "strategic". A job with phases, one whose setting
   * is unknown (jobs from before the setting were all phased) and one that is
   * not in the list keep their labels.
   */
  plansInPhases(jobId: string | null): boolean {
    if (!jobId) return true;
    return this.jobs().find((job) => job.id === jobId)?.phases !== false;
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
      const page = await firstValueFrom(this.api.getJobsPage({ limit: 100 }));
      // `getJobsPage` answers a failed read with this one shared object.
      if (page !== EMPTY_JOB_LIST_PAGE) this.jobs.set(page.jobs);
    } finally {
      this.isLoadingJobs.set(false);
    }
  }
}
