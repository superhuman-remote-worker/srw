import {beforeEach, describe, expect, it, vi} from 'vitest';
import {TestBed} from '@angular/core/testing';
import {of} from 'rxjs';
import {AuditTraceService, isOpenAuditEntry} from './audit-trace.service';
import {ApiService} from './api.service';
import {AuditEntry, AuditResponse} from '../models/audit.model';

function step(id: number, over: Partial<AuditEntry> = {}): AuditEntry {
  return {
    _id: String(id),
    job_id: 'job-1',
    step_number: id,
    step_type: 'tool',
    node_name: 'tools',
    timestamp: '2026-11-27T10:00:00Z',
    iteration: 1,
    ...over,
  };
}

function page(entries: AuditEntry[], total: number, hasMore = false): AuditResponse {
  return {entries, total, page: 1, pageSize: 100, hasMore};
}

describe('AuditTraceService', () => {
  let api: {getAuditPage: ReturnType<typeof vi.fn>; getAuditStep: ReturnType<typeof vi.fn>};
  let svc: AuditTraceService;

  beforeEach(() => {
    api = {getAuditPage: vi.fn(), getAuditStep: vi.fn()};
    TestBed.configureTestingModule({
      providers: [AuditTraceService, {provide: ApiService, useValue: api}],
    });
    svc = TestBed.inject(AuditTraceService);
  });

  it('reads the first page by id from the start with the active filter', async () => {
    api.getAuditPage.mockReturnValue(of(page([step(1), step(2)], 9, true)));
    await svc.setJob('job-1');
    expect(api.getAuditPage).toHaveBeenCalledWith(
      'job-1',
      {order: 'asc', afterId: 0, limit: 100},
      null,
    );
    expect(svc.rows().map((r) => r._id)).toEqual(['1', '2']);
    expect(svc.total()).toBe(9);
    expect(svc.hasMore()).toBe(true);
  });

  it('newest-first: the next page is bounded by the oldest row shown', async () => {
    api.getAuditPage
      .mockReturnValueOnce(of(page([step(1)], 9, true))) // setJob, oldest first
      .mockReturnValueOnce(of(page([step(9), step(8)], 9, true)))
      .mockReturnValueOnce(of(page([step(7), step(6)], 11, true)));
    await svc.setJob('job-1');
    await svc.setOrder('desc');
    expect(api.getAuditPage).toHaveBeenLastCalledWith(
      'job-1',
      {order: 'desc', afterId: 0, limit: 100},
      null,
    );
    await svc.loadMore();
    expect(api.getAuditPage).toHaveBeenLastCalledWith(
      'job-1',
      {order: 'desc', beforeId: 8, limit: 100},
      null,
    );
    expect(svc.rows().map((r) => r.step_number)).toEqual([9, 8, 7, 6]);
    expect(svc.liveEdge()).toBe('top');
  });

  it('hiding row types reloads with the filter and the tail keeps it', async () => {
    api.getAuditPage
      .mockReturnValueOnce(of(page([step(1)], 1)))
      .mockReturnValueOnce(of(page([step(1)], 1)))
      .mockReturnValueOnce(of(page([step(4)], 2)));
    await svc.setJob('job-1');
    await svc.setHidden(new Set(['memory', 'system']));
    const filter = {kinds: ['llm', 'tool', 'error']};
    expect(api.getAuditPage).toHaveBeenLastCalledWith(
      'job-1',
      {order: 'asc', afterId: 0, limit: 100},
      filter,
    );
    await svc.tail();
    expect(api.getAuditPage).toHaveBeenLastCalledWith(
      'job-1',
      {order: 'asc', afterId: 1, limit: 100},
      filter,
    );
    expect(svc.rows().map((r) => r._id)).toEqual(['1', '4']);
    expect(svc.total()).toBe(2);
  });

  it('with every row type hidden nothing is asked for', async () => {
    api.getAuditPage.mockReturnValue(of(page([step(1)], 1)));
    await svc.show({
      jobId: 'job-1',
      order: 'asc',
      hidden: new Set(['llm', 'file', 'tool', 'cite', 'memory', 'system', 'error']),
    });
    expect(api.getAuditPage).not.toHaveBeenCalled();
    expect(svc.rows()).toEqual([]);
    expect(svc.total()).toBe(0);
    await svc.tail();
    expect(api.getAuditPage).not.toHaveBeenCalled();

    // Showing everything again is the plain read.
    await svc.setHidden(new Set());
    expect(api.getAuditPage).toHaveBeenCalledExactlyOnceWith(
      'job-1',
      {order: 'asc', afterId: 0, limit: 100},
      null,
    );
  });

  it('show() applies the job, the order and the hidden types in one read', async () => {
    // The panel takes all three from the selection and the reader's view,
    // which change together when another job is selected.
    api.getAuditPage.mockReturnValue(of(page([step(9), step(8)], 9, true)));
    await svc.show({jobId: 'job-1', order: 'desc', hidden: new Set(['memory'])});
    expect(api.getAuditPage).toHaveBeenCalledExactlyOnceWith(
      'job-1',
      {order: 'desc', afterId: 0, limit: 100},
      {kinds: ['llm', 'tool', 'system', 'error']},
    );
    expect(svc.order()).toBe('desc');
    expect(svc.rows().map((r) => r.step_number)).toEqual([9, 8]);
  });

  it('show() reads nothing when nothing changed', async () => {
    // Two Agent Activity panels share this trace; both ask for the same.
    api.getAuditPage.mockReturnValue(of(page([step(1)], 1)));
    await svc.show({jobId: 'job-1', order: 'asc', hidden: new Set(['file'])});
    await svc.show({jobId: 'job-1', order: 'asc', hidden: new Set(['file'])});
    expect(api.getAuditPage).toHaveBeenCalledTimes(1);
  });

  it('show() without a job keeps the order and the filter for the next one', async () => {
    await svc.show({jobId: null, order: 'desc', hidden: new Set(['llm', 'file', 'tool', 'cite', 'memory', 'system'])});
    expect(api.getAuditPage).not.toHaveBeenCalled();
    expect(svc.order()).toBe('desc');
    api.getAuditPage.mockReturnValue(of(page([step(3)], 3, true)));
    await svc.setJob('job-1');
    expect(api.getAuditPage).toHaveBeenCalledExactlyOnceWith(
      'job-1',
      {order: 'desc', afterId: 0, limit: 100},
      {kinds: ['error']},
    );
  });

  it('the tail reads a step that waits for its result again, and then its detail', async () => {
    const open = step(2, {started_at: '2026-11-27T10:00:01Z', completed_at: null});
    const done = step(2, {
      started_at: '2026-11-27T10:00:01Z',
      completed_at: '2026-11-27T10:00:09Z',
      latency_ms: 8000,
    });
    api.getAuditPage
      .mockReturnValueOnce(of(page([step(1), open], 2)))
      .mockReturnValueOnce(of(page([done, step(3)], 3)));
    await svc.setJob('job-1');

    // The reader expanded the open step: its detail is cached as it was.
    api.getAuditStep.mockReturnValueOnce(of({...open, tool: {name: 'run_command', arguments: {}}}));
    await svc.loadDetail(open);
    expect(svc.detailFor(open).completed_at).toBeNull();

    api.getAuditStep.mockReturnValueOnce(
      of({...done, tool: {name: 'run_command', arguments: {}, success: true}}),
    );
    await svc.tail();
    // From just before the open step.
    expect(api.getAuditPage).toHaveBeenLastCalledWith(
      'job-1',
      {order: 'asc', afterId: 1, limit: 100},
      null,
    );
    expect(svc.rows().map((r) => [r._id, r.latency_ms])).toEqual([
      ['1', undefined],
      ['2', 8000],
      ['3', undefined],
    ]);
    await Promise.resolve();
    await Promise.resolve();
    expect(api.getAuditStep).toHaveBeenCalledTimes(2);
    expect(svc.detailFor(done).tool?.success).toBe(true);
  });

  it('deselecting the job empties the list and stops reads', async () => {
    api.getAuditPage.mockReturnValue(of(page([step(1)], 1)));
    await svc.setJob('job-1');
    await svc.setJob(null);
    expect(svc.rows()).toEqual([]);
    expect(svc.total()).toBe(0);
    await svc.tail();
    await svc.refresh();
    expect(api.getAuditPage).toHaveBeenCalledTimes(1);
  });

  it('knows an open step by its two-part shape', () => {
    expect(isOpenAuditEntry(step(1))).toBe(false); // written in one part
    expect(isOpenAuditEntry(step(1, {started_at: 'x', completed_at: null}))).toBe(true);
    expect(isOpenAuditEntry(step(1, {started_at: 'x', completed_at: 'y'}))).toBe(false);
  });
});
