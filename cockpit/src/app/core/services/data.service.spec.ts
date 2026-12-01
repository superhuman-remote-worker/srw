import { describe, it, expect, beforeEach } from 'vitest';
import { TestBed } from '@angular/core/testing';
import { DataService } from './data.service';
import { ApiService } from './api.service';
import { JobContextService } from './job-context.service';

/**
 * DataService is a thin job-selection holder: the workbench panels load the
 * audit + chat streams lazily via their own paged trace services
 * (AuditTraceService / ChatTraceService) and graph via GraphService, all driven
 * by `currentJobId`. Nothing is eagerly downloaded here anymore — that bulk path
 * OOM'd the orchestrator on large jobs. See
 * knowledge-base/knowledge/features/debug_audit_view_refactor.md (Phase 2c / P3).
 */
describe('DataService', () => {
  let service: DataService;
  let jobContext: JobContextService;

  /** A second instance, as after a reload: what is remembered comes from storage. */
  const build = () => TestBed.runInInjectionContext(() => new DataService());

  beforeEach(() => {
    localStorage.removeItem('workbench-auto-refresh');
    TestBed.configureTestingModule({
      providers: [DataService, JobContextService, { provide: ApiService, useValue: {} }],
    });
    service = TestBed.inject(DataService);
    jobContext = TestBed.inject(JobContextService);
  });

  describe('initialization', () => {
    it('should create the service with an empty selection', () => {
      expect(service).toBeTruthy();
      expect(service.currentJobId()).toBeNull();
      expect(service.error()).toBeNull();
    });
  });

  describe('job selection', () => {
    it('is the one selection: JobContextService holds it', () => {
      // The job picker reads JobContextService. The selection used to live
      // here alone and never reached it, so the picker showed "Select a job"
      // over panels that showed one.
      service.setCurrentJob('test-job-1');
      expect(jobContext.activeJobId()).toBe('test-job-1');

      jobContext.selectJob('test-job-2');
      expect(service.currentJobId()).toBe('test-job-2');

      service.clear();
      expect(jobContext.activeJobId()).toBeNull();
    });

    it('shares the job list with JobContextService', () => {
      expect(service.jobs).toBe(jobContext.jobs);
    });

    it('loadJob sets the current job', async () => {
      await service.loadJob('test-job-1');
      expect(service.currentJobId()).toBe('test-job-1');
    });

    it('loadJob is a no-op when the same job is already selected', async () => {
      await service.loadJob('test-job-1');
      await service.loadJob('test-job-1');
      expect(service.currentJobId()).toBe('test-job-1');
    });

    it('setCurrentJob selects and clears the current job', () => {
      service.setCurrentJob('test-job-1');
      expect(service.currentJobId()).toBe('test-job-1');

      service.setCurrentJob(null);
      expect(service.currentJobId()).toBeNull();
    });

    it('clears the error on a new selection', async () => {
      service.error.set('boom');
      await service.loadJob('test-job-2');
      expect(service.error()).toBeNull();
    });
  });

  describe('refresh', () => {
    // refresh() used to set the job to null and back in one turn. The
    // panels' effects run after the turn, saw the same id, and reloaded
    // nothing. It now raises a request LiveTailService hands to the panels.
    it('raises a request the panels can see, and keeps the selection', async () => {
      await service.loadJob('test-job-1');
      const before = service.refreshRequests();
      service.refresh();
      expect(service.refreshRequests()).toBe(before + 1);
      expect(service.currentJobId()).toBe('test-job-1');
    });

    it('does nothing without a selected job', () => {
      const before = service.refreshRequests();
      service.refresh();
      expect(service.refreshRequests()).toBe(before);
    });
  });

  describe('the AUTO switch', () => {
    it('is off until the reader switches it on', () => {
      expect(service.autoRefreshEnabled()).toBe(false);
    });

    it('is remembered per browser', () => {
      service.toggleAutoRefresh();
      expect(service.autoRefreshEnabled()).toBe(true);
      expect(build().autoRefreshEnabled()).toBe(true);

      service.stopAutoRefresh();
      expect(build().autoRefreshEnabled()).toBe(false);
      service.startAutoRefresh();
      expect(build().autoRefreshEnabled()).toBe(true);
    });

    it('deselecting the job leaves the switch alone', () => {
      service.startAutoRefresh();
      service.setCurrentJob('test-job-1');
      service.setCurrentJob(null);
      expect(service.autoRefreshEnabled()).toBe(true);
    });
  });
});
