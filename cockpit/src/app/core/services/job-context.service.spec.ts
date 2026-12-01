import {beforeEach, describe, expect, it, vi} from 'vitest';
import {TestBed} from '@angular/core/testing';
import {Observable, of} from 'rxjs';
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

  describe('the selected job', () => {
    /** Let the service's effect see the signals that were just set, and its read answer. */
    const settle = async () => {
      TestBed.tick();
      await Promise.resolve();
      await Promise.resolve();
    };

    beforeEach(() => {
      api.getJobs.mockReturnValue(of([job('listed', true, 'processing')]));
      api.getJobsPage.mockReturnValue(of(page([])));
    });

    it('is the list row when the list holds it, and nothing is read for it', async () => {
      await svc.loadJobs();
      svc.selectJob('listed');
      await settle();
      expect(svc.activeJob()?.status).toBe('processing');
      expect(svc.listedJobs().map((j) => j.id)).toEqual(['listed']);
      expect(api.getJobsPage).not.toHaveBeenCalled();
    });

    it('is read on its own when the list does not hold it, and listed first', async () => {
      // A job opened by link that is older than the list reaches. Its row
      // gives the picker its name, the live tail its status and the panels
      // its phase setting.
      api.getJobsPage.mockReturnValue(of(page([job('old', false, 'processing')])));
      await svc.loadJobs();
      svc.selectJob('old');
      await settle();
      expect(api.getJobsPage).toHaveBeenCalledWith({search: 'old', limit: 5});
      expect(svc.activeJob()?.status).toBe('processing');
      expect(svc.listedJobs().map((j) => j.id)).toEqual(['old', 'listed']);
      expect(svc.plansInPhases('old')).toBe(false);
      expect(svc.activeJobUnknown()).toBe(false);
    });

    it('waits for the list before it reads a job on its own', async () => {
      // A job from the URL is selected before the list has answered; most
      // such jobs are in the list.
      svc.selectJob('listed');
      await settle();
      expect(api.getJobsPage).not.toHaveBeenCalled();
      await svc.loadJobs();
      await settle();
      expect(api.getJobsPage).not.toHaveBeenCalled();
      expect(svc.activeJob()?.id).toBe('listed');
    });

    it('reads the unlisted job again with every list refresh', async () => {
      api.getJobsPage.mockImplementation((query: {search?: string}) =>
        of(page(query.search ? [job('old', false, 'processing')] : [job('listed', true)])),
      );
      await svc.loadJobs();
      svc.selectJob('old');
      await settle();
      expect(svc.activeJob()?.status).toBe('processing');

      api.getJobsPage.mockImplementation((query: {search?: string}) =>
        of(page(query.search ? [job('old', false, 'completed')] : [job('listed', true)])),
      );
      await svc.refreshJobs();
      await settle();
      expect(svc.activeJob()?.status).toBe('completed');
    });

    it('only takes the row with that id: the search also matches task texts', async () => {
      api.getJobsPage.mockReturnValue(of(page([job('another-job-that-mentions-old', true)])));
      await svc.loadJobs();
      svc.selectJob('old');
      await settle();
      expect(svc.activeJob()).toBeNull();
      expect(svc.activeJobUnknown()).toBe(true);
    });

    it('a failed read says nothing about the job', async () => {
      api.getJobsPage.mockReturnValue(of(EMPTY_JOB_LIST_PAGE));
      await svc.loadJobs();
      svc.selectJob('old');
      await settle();
      expect(svc.activeJob()).toBeNull();
      expect(svc.activeJobUnknown()).toBe(false);
    });

    it('drops the row when another job is selected, and ignores a late answer', async () => {
      let answer!: (value: JobListPage) => void;
      api.getJobsPage.mockReturnValue(
        new Observable<JobListPage>((subscriber) => {
          answer = (value) => {
            subscriber.next(value);
            subscriber.complete();
          };
        }),
      );
      await svc.loadJobs();
      svc.selectJob('old');
      await settle();
      svc.selectJob('listed');
      await settle();
      answer(page([job('old', false, 'processing')]));
      await settle();
      expect(svc.activeJob()?.id).toBe('listed');
      expect(svc.listedJobs().map((j) => j.id)).toEqual(['listed']);
    });

    it('is nothing when no job is selected', () => {
      expect(svc.activeJob()).toBeNull();
      expect(svc.activeJobUnknown()).toBe(false);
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
