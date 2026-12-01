import { inject } from '@angular/core';
import { CanActivateFn, Router } from '@angular/router';
import { DataService } from '../core/services/data.service';

/** The query parameter that names the workbench's job: `/workbench?job=<id>`. */
export const JOB_PARAM = 'job';

/** Where the job the workbench showed last is remembered, per browser. */
export const LAST_JOB_STORAGE_KEY = 'workbench-job';

/** The job the workbench showed last, or null. */
export function rememberedJob(): string | null {
  try {
    return localStorage.getItem(LAST_JOB_STORAGE_KEY) || null;
  } catch {
    return null;
  }
}

/** Remember the job the workbench shows; null forgets it. */
export function rememberJob(jobId: string | null): void {
  try {
    if (jobId) localStorage.setItem(LAST_JOB_STORAGE_KEY, jobId);
    else localStorage.removeItem(LAST_JOB_STORAGE_KEY);
  } catch {
    // Storage is unavailable: the job is in the URL for this visit.
  }
}

/**
 * The workbench opened without a job in its URL (the account menu's
 * "Workbench", a typed `/workbench`) goes to the job it should show:
 *
 * - the job that is selected, if one is: the Jobs list's "Open in Workbench"
 *   and the review queue select a job before the reader comes here;
 * - else the job the workbench showed last.
 *
 * The redirect is part of the navigation that opens the page, so the URL
 * names the job from the first render and history gets one entry, not a bare
 * `/workbench` that would send the reader forward again on Back. With no job
 * to show, and after the picker's × forgot the last one, the page opens empty.
 */
export const workbenchJobGuard: CanActivateFn = (route, state) => {
  if (route.queryParamMap.get(JOB_PARAM)) return true;
  const job = inject(DataService).currentJobId() ?? rememberedJob();
  if (!job) return true;
  const target = inject(Router).parseUrl(state.url);
  target.queryParams = { ...target.queryParams, [JOB_PARAM]: job };
  return target;
};
