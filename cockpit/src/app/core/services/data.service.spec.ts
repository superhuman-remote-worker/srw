import { describe, it, expect, beforeEach, vi, afterEach } from 'vitest';
import { of } from 'rxjs';
import { DataService } from './data.service';
import { ApiService } from './api.service';
import { IndexedDbService } from './indexed-db.service';

/**
 * DataService is now a thin job-selection holder: the workbench panels load the
 * audit + chat streams lazily via their own paged trace services
 * (AuditTraceService / ChatTraceService) and graph via GraphService, all driven
 * by `currentJobId`. Nothing is eagerly downloaded here anymore — that bulk path
 * OOM'd the orchestrator on large jobs. See
 * knowledge-base/knowledge/features/debug_audit_view_refactor.md (Phase 2c / P3).
 */
describe('DataService', () => {
  let service: DataService;
  let mockApiService: Partial<ApiService>;
  let mockDbService: Partial<IndexedDbService>;

  beforeEach(() => {
    localStorage.removeItem('workbench-auto-refresh');
    mockApiService = {
      getJobs: vi.fn().mockReturnValue(of([])),
      getJobVersion: vi.fn().mockReturnValue(of(null)),
    };

    mockDbService = {
      clearJob: vi.fn().mockResolvedValue(undefined),
    };

    // Test-mode constructor: provides deps + skips effect setup.
    service = new DataService(
      mockApiService as ApiService,
      mockDbService as IndexedDbService,
    );
  });

  afterEach(() => {
    vi.clearAllMocks();
  });

  describe('initialization', () => {
    it('should create the service with an empty selection', () => {
      expect(service).toBeTruthy();
      expect(service.currentJobId()).toBeNull();
      expect(service.error()).toBeNull();
    });
  });

  describe('job selection', () => {
    it('loadJob sets the current job without eagerly fetching any stream', async () => {
      await service.loadJob('test-job-1');

      expect(service.currentJobId()).toBe('test-job-1');
      // No eager fetching anymore — the trace services load audit/chat lazily.
      expect(mockApiService.getJobVersion).not.toHaveBeenCalled();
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
    const build = () =>
      new DataService(mockApiService as ApiService, mockDbService as IndexedDbService);

    it('is on until the reader switches it off', () => {
      expect(service.autoRefreshEnabled()).toBe(true);
    });

    it('is remembered per browser', () => {
      service.toggleAutoRefresh();
      expect(service.autoRefreshEnabled()).toBe(false);
      expect(build().autoRefreshEnabled()).toBe(false);

      service.startAutoRefresh();
      expect(build().autoRefreshEnabled()).toBe(true);
      service.stopAutoRefresh();
      expect(build().autoRefreshEnabled()).toBe(false);
    });

    it('deselecting the job leaves the switch alone', () => {
      service.setCurrentJob('test-job-1');
      service.setCurrentJob(null);
      expect(service.autoRefreshEnabled()).toBe(true);
    });
  });
});
