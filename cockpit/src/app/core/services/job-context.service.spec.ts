import {beforeEach, describe, expect, it, vi} from 'vitest';
import {TestBed} from '@angular/core/testing';
import {of} from 'rxjs';
import {JobContextService} from './job-context.service';
import {ApiService} from './api.service';
import {EMPTY_JOB_LIST_PAGE, JobListPage, JobSummary} from '../models/audit.model';

function job(id: string, phases: boolean | null, status = 'completed'): JobSummary {
  return {id, description: id, status, created_at: '2026-11-27T10:00:00Z', phases};
}

function page(jobs: JobSummary[]): JobListPage {
  return {jobs, total: jobs.length, total_is_capped: false, has_more: false, limit: 100, offset: 0};
}

describe('JobContextService', () => {
  let api: {getJobs: ReturnType<typeof vi.fn>; getJobsPage: ReturnType<typeof vi.fn>};
  let svc: JobContextService;

  beforeEach(() => {
    api = {getJobs: vi.fn(), getJobsPage: vi.fn()};
    TestBed.configureTestingModule({
      providers: [JobContextService, {provide: ApiService, useValue: api}],
    });
    svc = TestBed.inject(JobContextService);
  });

  describe('plansInPhases', () => {
    beforeEach(() => {
      svc.jobs.set([job('direct', false), job('phased', true), job('old', null)]);
    });

    it('is false only for a job the list knows to run without phases', () => {
      // Such a job never leaves its first phase; every row an older agent
      // wrote for it says "strategic".
      expect(svc.plansInPhases('direct')).toBe(false);
    });

    it('keeps the labels of a job with phases', () => {
      expect(svc.plansInPhases('phased')).toBe(true);
    });

    it('keeps the labels where the setting is unknown', () => {
      // Jobs from before the setting were all phased; a job outside the
      // loaded list tells nothing either way.
      expect(svc.plansInPhases('old')).toBe(true);
      expect(svc.plansInPhases('not-in-the-list')).toBe(true);
      expect(svc.plansInPhases(null)).toBe(true);
    });
  });

  describe('refreshJobs', () => {
    it('replaces the list with what the server has now', async () => {
      svc.jobs.set([job('a', false, 'processing')]);
      api.getJobsPage.mockReturnValue(of(page([job('a', false, 'completed'), job('b', true)])));
      await svc.refreshJobs();
      expect(api.getJobsPage).toHaveBeenCalledWith({limit: 100});
      expect(svc.jobs().map((j) => [j.id, j.status])).toEqual([
        ['a', 'completed'],
        ['b', 'completed'],
      ]);
      expect(svc.isLoadingJobs()).toBe(false);
    });

    it('keeps the list on screen when the read fails', async () => {
      // While the orchestrator restarts the API answers with a page that is
      // not JSON; ApiService answers such a read with EMPTY_JOB_LIST_PAGE.
      // A refresh that repeats every 15 s must not empty the picker with it.
      svc.jobs.set([job('a', false, 'processing')]);
      api.getJobsPage.mockReturnValue(of(EMPTY_JOB_LIST_PAGE));
      await svc.refreshJobs();
      expect(svc.jobs().map((j) => j.id)).toEqual(['a']);
    });

    it('takes a list that is really empty', async () => {
      svc.jobs.set([job('a', false)]);
      api.getJobsPage.mockReturnValue(of(page([])));
      await svc.refreshJobs();
      expect(svc.jobs()).toEqual([]);
    });

    it('does not start a second read while one is under way', async () => {
      svc.isLoadingJobs.set(true);
      await svc.refreshJobs();
      expect(api.getJobsPage).not.toHaveBeenCalled();
    });
  });
});
