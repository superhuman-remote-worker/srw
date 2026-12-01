import {beforeEach, describe, expect, it, vi} from 'vitest';
import {TestBed} from '@angular/core/testing';
import {Subject, of} from 'rxjs';
import {ChatTraceService} from './chat-trace.service';
import {ApiService} from './api.service';
import {ChatEntry, ChatHistoryResponse} from '../models/chat.model';

function entry(id: string, over: Partial<ChatEntry> = {}): ChatEntry {
  return {
    _id: id,
    job_id: 'job-1',
    agent_type: 'universal',
    timestamp: '2026-07-30T10:00:00Z',
    iteration: 1,
    model: 'm',
    inputs: [],
    response: {content_preview: 'ok', has_tool_calls: false},
    ...over,
  };
}

function page(
  entries: ChatEntry[],
  total: number,
  hasMore = false,
): ChatHistoryResponse {
  return {entries, total, page: 1, pageSize: 100, hasMore};
}

describe('ChatTraceService', () => {
  let api: {
    getChatPage: ReturnType<typeof vi.fn>;
    getChatEntry: ReturnType<typeof vi.fn>;
  };
  let svc: ChatTraceService;

  beforeEach(() => {
    api = {getChatPage: vi.fn(), getChatEntry: vi.fn()};
    TestBed.configureTestingModule({
      providers: [ChatTraceService, {provide: ApiService, useValue: api}],
    });
    svc = TestBed.inject(ChatTraceService);
  });

  it('fetches the first page by id from the start, driven by the selected job', async () => {
    api.getChatPage.mockReturnValue(of(page([entry('1')], 2, true)));
    await svc.setJob('job-1');
    expect(api.getChatPage).toHaveBeenCalledWith('job-1', {
      order: 'asc',
      afterId: 0,
      limit: 100,
    });
    expect(svc.rows().map((r) => r._id)).toEqual(['1']);
    expect(svc.total()).toBe(2);
    expect(svc.hasMore()).toBe(true);
  });

  it('show() takes the job and the order in one read', async () => {
    // The panel takes both from the selection and the reader's view, which
    // change together when another job is selected.
    api.getChatPage.mockReturnValue(of(page([entry('9'), entry('8')], 9, true)));
    await svc.show({jobId: 'job-1', order: 'desc'});
    expect(api.getChatPage).toHaveBeenCalledExactlyOnceWith('job-1', {
      order: 'desc',
      afterId: 0,
      limit: 100,
    });
    expect(svc.order()).toBe('desc');
    expect(svc.rows().map((r) => r._id)).toEqual(['9', '8']);
    expect(svc.liveEdge()).toBe('top');

    await svc.show({jobId: 'job-1', order: 'desc'});
    expect(api.getChatPage).toHaveBeenCalledTimes(1);
  });

  it('newest first: the next page is the older turns, and the tail still reads the newer ones', async () => {
    api.getChatPage
      .mockReturnValueOnce(of(page([entry('9'), entry('8')], 9, true)))
      .mockReturnValueOnce(of(page([entry('7'), entry('6')], 9, true)))
      .mockReturnValueOnce(of(page([entry('10')], 10)));
    await svc.show({jobId: 'job-1', order: 'desc'});
    await svc.loadMore();
    expect(api.getChatPage).toHaveBeenLastCalledWith('job-1', {
      order: 'desc',
      beforeId: 8,
      limit: 100,
    });
    await svc.tail();
    expect(api.getChatPage).toHaveBeenLastCalledWith('job-1', {
      order: 'asc',
      afterId: 9,
      limit: 100,
    });
    expect(svc.rows().map((r) => r._id)).toEqual(['10', '9', '8', '7', '6']);
  });

  it('show() without a job keeps the order for the next one', async () => {
    await svc.show({jobId: null, order: 'desc'});
    expect(api.getChatPage).not.toHaveBeenCalled();
    api.getChatPage.mockReturnValue(of(page([entry('3')], 3, true)));
    await svc.setJob('job-1');
    expect(api.getChatPage).toHaveBeenCalledExactlyOnceWith('job-1', {
      order: 'desc',
      afterId: 0,
      limit: 100,
    });
  });

  it('appends the next page after the newest turn shown on loadMore', async () => {
    api.getChatPage
      .mockReturnValueOnce(of(page([entry('1')], 2, true)))
      .mockReturnValueOnce(of(page([entry('2')], 2)));
    await svc.setJob('job-1');
    await svc.loadMore();
    expect(api.getChatPage).toHaveBeenLastCalledWith('job-1', {
      order: 'asc',
      afterId: 1,
      limit: 100,
    });
    expect(svc.rows().map((r) => r._id)).toEqual(['1', '2']);
    expect(svc.hasMore()).toBe(false);
  });

  it('tail reads the turns written since and the count rises', async () => {
    api.getChatPage
      .mockReturnValueOnce(of(page([entry('1'), entry('2')], 2)))
      .mockReturnValueOnce(of(page([entry('3', {turn_number: 3})], 3)));
    await svc.setJob('job-1');
    await svc.tail();
    expect(api.getChatPage).toHaveBeenLastCalledWith('job-1', {
      order: 'asc',
      afterId: 2,
      limit: 100,
    });
    expect(svc.rows().map((r) => r._id)).toEqual(['1', '2', '3']);
    expect(svc.total()).toBe(3);
  });

  it('a failed tail read (the server restarting) keeps turns and count', async () => {
    api.getChatPage
      .mockReturnValueOnce(of(page([entry('1')], 1)))
      .mockReturnValueOnce(
        of({entries: [], total: 0, page: 1, pageSize: 100, hasMore: false, error: 'not JSON'}),
      );
    await svc.setJob('job-1');
    await svc.tail();
    expect(svc.rows().map((r) => r._id)).toEqual(['1']);
    expect(svc.total()).toBe(1);
    expect(svc.error()).toBeNull();
  });

  it('refresh brings a loaded list up to date without emptying it', async () => {
    api.getChatPage
      .mockReturnValueOnce(of(page([entry('1')], 1)))
      .mockReturnValueOnce(of(page([entry('2')], 2)));
    await svc.setJob('job-1');
    const seen: number[] = [];
    const refresh = svc.refresh();
    seen.push(svc.rows().length);
    await refresh;
    expect(seen).toEqual([1]);
    expect(svc.rows().map((r) => r._id)).toEqual(['1', '2']);
  });

  it('deselecting the job empties the list and stops reads', async () => {
    api.getChatPage.mockReturnValue(of(page([entry('1')], 1)));
    await svc.setJob('job-1');
    await svc.setJob(null);
    expect(svc.rows()).toEqual([]);
    await svc.tail();
    expect(api.getChatPage).toHaveBeenCalledTimes(1);
  });

  it('hydrateEntry swaps the lean row for the full row in place', async () => {
    const lean = entry('7', {
      response: {content_preview: 'p', truncated: true, has_tool_calls: false},
    });
    api.getChatPage.mockReturnValue(of(page([lean], 1)));
    await svc.setJob('job-1');

    const full = entry('7', {
      response: {content: 'FULL BODY', content_preview: 'p', has_tool_calls: false},
    });
    api.getChatEntry.mockReturnValue(of(full));

    expect(await svc.hydrateEntry('7')).toBe(true);
    expect(api.getChatEntry).toHaveBeenCalledWith('job-1', '7');
    expect(svc.rows()[0].response.content).toBe('FULL BODY');
  });

  it('a hydrated turn keeps the number the list gave it', async () => {
    api.getChatPage.mockReturnValue(of(page([entry('7', {turn_number: 4})], 4)));
    await svc.setJob('job-1');
    // The detail read does not number the turn.
    api.getChatEntry.mockReturnValue(of(entry('7')));
    expect(await svc.hydrateEntry('7')).toBe(true);
    expect(svc.rows()[0].turn_number).toBe(4);
  });

  it('dedupes concurrent hydrations of the same entry', async () => {
    api.getChatPage.mockReturnValue(of(page([entry('7')], 1)));
    await svc.setJob('job-1');

    const pending = new Subject<ChatEntry | null>();
    api.getChatEntry.mockReturnValue(pending.asObservable());
    const a = svc.hydrateEntry('7');
    const b = svc.hydrateEntry('7');
    expect(api.getChatEntry).toHaveBeenCalledTimes(1);

    pending.next(entry('7'));
    pending.complete();
    expect(await a).toBe(true);
    expect(await b).toBe(true);
  });

  it('a hydration that loses to a job switch does not clobber rows', async () => {
    api.getChatPage.mockReturnValue(of(page([entry('7')], 1)));
    await svc.setJob('job-1');

    const pending = new Subject<ChatEntry | null>();
    api.getChatEntry.mockReturnValue(pending.asObservable());
    const stale = svc.hydrateEntry('7');

    api.getChatPage.mockReturnValue(of(page([entry('9')], 1)));
    await svc.setJob('job-2');

    pending.next(
      entry('7', {
        response: {content: 'STALE', content_preview: 'p', has_tool_calls: false},
      }),
    );
    pending.complete();
    expect(await stale).toBe(false);
    expect(svc.rows().map((r) => r._id)).toEqual(['9']);
  });

  it('hydrateEntry resolves false when the fetch fails', async () => {
    api.getChatPage.mockReturnValue(of(page([entry('7')], 1)));
    await svc.setJob('job-1');
    api.getChatEntry.mockReturnValue(of(null));
    expect(await svc.hydrateEntry('7')).toBe(false);
  });
});
