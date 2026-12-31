import {describe, expect, it, vi} from 'vitest';
import {Injector, runInInjectionContext, signal} from '@angular/core';
import {HttpClient, HttpContext} from '@angular/common/http';
import {firstValueFrom, of, Subject, throwError} from 'rxjs';
import {SessionListService} from './session-list.service';
import {VIEW_AS_OVERRIDE} from '../interceptors/view-as.interceptor';
import {UserService} from './user.service';
import type {Thread} from '../models/api.model';
import type {SessionListChange} from './session-list.service';

function thread(id: string, lastMessage: string): Thread {
  return {
    id, title: `Session ${id}`, status: 'active', config_name: 'session_base',
    permission_mode: 'autonomous', created_at: '2025-06-01T00:00:00Z', last_message_at: lastMessage,
    last_activity: '2025-06-01T00:00:00Z',
  } as Thread;
}

function create(threads: Thread[], viewerId: string | null = 'me', nextCursor: string | null = null) {
  const http = {get: vi.fn(() => of({threads, next_cursor: nextCursor}))};
  const users = {currentUserId: signal(viewerId)};
  const injector = Injector.create({
    providers: [
      {provide: HttpClient, useValue: http},
      {provide: UserService, useValue: users},
    ],
  });
  const service = runInInjectionContext(injector, () => new SessionListService());
  return {service, http};
}

describe('SessionListService', () => {
  it('exposes threads after refresh', async () => {
    const {service} = create([thread('a', new Date().toISOString())]);
    await service.refresh();
    expect(service.threads().map((t) => t.id)).toEqual(['a']);
  });

  it('groups by recency into today, yesterday and earlier', async () => {
    // A 26-hour-old thread would pass under both a correct calendar-day
    // comparison AND a naive `24 <= hours < 48` one, so it doesn't actually
    // discriminate. Pin the clock to 9am and use 11pm the day before: only
    // 10 hours elapsed (an hours-based check would call this "today"), but
    // it's yesterday's calendar date, so only a correct implementation
    // puts it in "yesterday".
    vi.useFakeTimers();
    vi.setSystemTime(new Date(2026, 0, 15, 9, 0, 0));
    try {
      const now = new Date();
      const yesterdayLate = new Date(2026, 0, 14, 23, 0, 0);
      const lastWeek = new Date(now.getTime() - 8 * 24 * 3600_000);
      const {service} = create([
        thread('t', now.toISOString()),
        thread('y', yesterdayLate.toISOString()),
        thread('e', lastWeek.toISOString()),
      ]);
      await service.refresh();
      expect(service.grouped().map((g) => g.label)).toEqual(['today', 'yesterday', 'earlier']);
      expect(service.grouped()[0].threads.map((t) => t.id)).toEqual(['t']);
      expect(service.grouped()[1].threads.map((t) => t.id)).toEqual(['y']);
    } finally {
      vi.useRealTimers();
    }
  });

  it('groups by the newest message, or by the creation of a session without one, never by last_activity', async () => {
    const now = new Date().toISOString();
    const longAgo = '2025-06-01T00:00:00Z';
    const {service} = create([
      {...thread('said-today', now), created_at: longAgo, last_activity: longAgo},
      {...thread('new-and-empty', now), last_message_at: null, created_at: now, last_activity: longAgo},
      // The system touched it today; nobody said anything.
      {...thread('touched', longAgo), created_at: longAgo, last_activity: now},
      {...thread('old-and-empty', longAgo), last_message_at: null, created_at: longAgo, last_activity: now},
    ]);
    await service.refresh();
    expect(service.grouped().map((g) => [g.label, g.threads.map((t) => t.id)])).toEqual([
      ['today', ['said-today', 'new-and-empty']],
      ['earlier', ['touched', 'old-and-empty']],
    ]);
  });

  it('omits a group with no threads', async () => {
    const {service} = create([thread('t', new Date().toISOString())]);
    await service.refresh();
    expect(service.grouped().map((g) => g.label)).toEqual(['today']);
  });

  it('reads the user’s own sessions fresh, leaves the shared list alone, and answers none on a failure', async () => {
    const {service, http} = create([thread('a', new Date().toISOString())]);
    expect((await firstValueFrom(service.readOwn())).map((t) => t.id)).toEqual(['a']);
    const {context} = (http.get.mock.calls as unknown as [string, {context: HttpContext}][])[0][1];
    // An admin on All data still gets only their own.
    expect(context.get(VIEW_AS_OVERRIDE)).toBe('mine');
    expect(service.threads()).toEqual([]);
    http.get.mockReturnValueOnce(throwError(() => new Error('boom')) as never);
    expect(await firstValueFrom(service.readOwn())).toEqual([]);
  });

  it('resolves rather than rejects when the HTTP call errors, so fire-and-forget callers never see an unhandled rejection', async () => {
    const http = {get: vi.fn(() => throwError(() => new Error('boom')))};
    const injector = Injector.create({
      providers: [
        {provide: HttpClient, useValue: http},
        {provide: UserService, useValue: {currentUserId: signal('me')}},
      ],
    });
    const service = runInInjectionContext(injector, () => new SessionListService());

    await expect(service.refresh()).resolves.toBeUndefined();

    expect(service.threads()).toEqual([]);
    expect(service.loading()).toBe(false);
  });

  it('a failed refresh leaves prior threads on screen and only clears loading', async () => {
    const {service, http} = create([thread('a', new Date().toISOString())]);
    await service.refresh();
    expect(service.threads().map((t) => t.id)).toEqual(['a']);

    http.get.mockReturnValueOnce(throwError(() => new Error('blip')));
    await service.refresh();

    expect(service.threads().map((t) => t.id)).toEqual(['a']);
    expect(service.loading()).toBe(false);
  });

  it('keeps the newer typed workspace state when an older refresh finishes later', async () => {
    const {service, http} = create([]);
    const older = new Subject<{threads: Thread[]}>();
    const newer = new Subject<{threads: Thread[]}>();
    http.get.mockReturnValueOnce(older).mockReturnValueOnce(newer);
    const first = service.refresh();
    const second = service.refresh();
    newer.next({threads: [{...thread('a', new Date().toISOString()),
      workspace_creation: {stage: 'readiness', state: 'attention',
        reason_code: 'invalid_image', readiness_deadline_at: null, exit_code: null}}]});
    newer.complete();
    await second;
    older.next({threads: [{...thread('a', new Date().toISOString()),
      workspace_creation: {stage: 'scheduling', state: 'observing',
        reason_code: 'observation_pending', readiness_deadline_at: null, exit_code: null}}]});
    older.complete();
    await first;
    expect(service.threads()[0].workspace_creation?.state).toBe('attention');
  });

  it('an empty thread list produces no groups', async () => {
    const {service} = create([]);
    await service.refresh();
    expect(service.threads()).toEqual([]);
    expect(service.grouped()).toEqual([]);
  });

  it('a malformed date falls through to earlier rather than throwing', async () => {
    const {service} = create([thread('bad', 'not-a-date')]);
    await service.refresh();
    expect(service.grouped().map((g) => g.label)).toEqual(['earlier']);
  });
});

describe('SessionListService.renameLocal', () => {
  it('patches the title of the matching thread in place, without a re-fetch', async () => {
    const {service, http} = create([
      thread('a', new Date().toISOString()),
      thread('b', new Date().toISOString()),
    ]);
    await service.refresh();

    service.renameLocal('a', 'Renamed session');

    expect(service.threads().map((t) => [t.id, t.title])).toEqual([
      ['a', 'Renamed session'],
      ['b', 'Session b'],
    ]);
    // No navigation refreshes this list for a rename (see the doc comment on
    // renameLocal) — confirm the patch really is local, not a side-effect of
    // an extra fetch this test would otherwise miss.
    expect(http.get).toHaveBeenCalledTimes(1);
  });

  it('is a no-op for an id this list does not carry', async () => {
    const {service} = create([thread('a', new Date().toISOString())]);
    await service.refresh();

    service.renameLocal('does-not-exist', 'Renamed session');

    expect(service.threads().map((t) => t.title)).toEqual(['Session a']);
  });
});

describe('SessionListService beyond the first page', () => {
  const now = new Date().toISOString();

  it('says where the next page begins, and forgets it when there is none', async () => {
    const {service, http} = create([thread('a', now)], 'me', 'page-2');
    expect(service.nextCursor()).toBeNull();
    await service.refresh();
    expect(service.nextCursor()).toBe('page-2');

    http.get.mockReturnValueOnce(throwError(() => new Error('blip')));
    await service.refresh();
    expect(service.nextCursor()).toBe('page-2');

    // An orchestrator without paging answers no such key.
    http.get.mockReturnValueOnce(of({threads: [thread('a', now)]}) as never);
    await service.refresh();
    expect(service.nextCursor()).toBeNull();
  });

  it('reads the sessions after a cursor and leaves the shared list alone', async () => {
    const {service, http} = create([thread('a', now)], 'me', 'page-2');
    await service.refresh();
    http.get.mockReturnValueOnce(of({threads: [thread('b', now)], next_cursor: 'page-3'}));

    const page = await firstValueFrom(service.readAfter('page-2', 100));

    expect(page.threads.map((t) => t.id)).toEqual(['b']);
    expect(page.nextCursor).toBe('page-3');
    const [url, {params}] = http.get.mock.calls.at(-1) as unknown as [string, {params: unknown}];
    expect(url).toMatch(/\/persistent\/threads$/);
    expect(params).toEqual({cursor: 'page-2', limit: 100});
    expect(service.threads().map((t) => t.id)).toEqual(['a']);
    expect(service.nextCursor()).toBe('page-2');

    http.get.mockReturnValueOnce(throwError(() => new Error('boom')));
    await expect(firstValueFrom(service.readAfter('page-2', 50))).rejects.toThrow('boom');
  });

  it('tells a page that shows more rows what happened to the list', async () => {
    const {service, http} = create([thread('a', now)]);
    const changes: SessionListChange[] = [];
    service.changes.subscribe((change) => changes.push(change));

    await service.refresh();
    service.renameLocal('b', 'New title');
    service.removeLocal('b');
    http.get.mockReturnValueOnce(throwError(() => new Error('blip')));
    await service.refresh();

    expect(changes).toEqual([
      {kind: 'refreshed'},
      {kind: 'renamed', id: 'b', title: 'New title'},
      {kind: 'removed', id: 'b'},
    ]);
  });
});

describe('SessionListService deleted sessions', () => {
  it('leaves a session out of Recents while its permanent Delete retires it, but keeps it in threads', async () => {
    const now = new Date().toISOString();
    const deleting = {...thread('d', now), status: 'ending', retirement_permanent: true} as Thread;
    const {service} = create([thread('a', now), deleting]);
    await service.refresh();
    expect(service.grouped().flatMap((g) => g.threads.map((t) => t.id))).toEqual(['a']);
    expect(service.threads().map((t) => t.id)).toEqual(['a', 'd']);
  });

  it('removeLocal drops the thread without a re-fetch', async () => {
    const now = new Date().toISOString();
    const {service, http} = create([thread('a', now), thread('b', now)]);
    await service.refresh();
    service.removeLocal('a');
    expect(service.threads().map((t) => t.id)).toEqual(['b']);
    expect(http.get).toHaveBeenCalledTimes(1);
  });
});

describe('SessionListService for an admin viewing all users\' data', () => {
  it('keeps other users\' sessions out of Recents, but in threads for /sessions', async () => {
    const now = new Date().toISOString();
    const own = {...thread('mine', now), user_id: 'me'} as Thread;
    const others = {...thread('theirs', now), user_id: 'someone-else'} as Thread;
    const ownerless = {...thread('orphan', now), user_id: null} as Thread;
    const {service} = create([own, others, ownerless]);
    await service.refresh();
    expect(service.grouped().flatMap((g) => g.threads.map((t) => t.id))).toEqual(['mine', 'orphan']);
    expect(service.threads().map((t) => t.id)).toEqual(['mine', 'theirs', 'orphan']);
  });

  it('filters nothing before the viewer is known', async () => {
    const now = new Date().toISOString();
    const {service} = create([{...thread('theirs', now), user_id: 'someone-else'} as Thread], null);
    await service.refresh();
    expect(service.grouped().flatMap((g) => g.threads.map((t) => t.id))).toEqual(['theirs']);
  });
});
