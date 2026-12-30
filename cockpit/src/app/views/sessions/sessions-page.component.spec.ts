import {afterEach, beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {
    CUSTOM_ELEMENTS_SCHEMA,
    DestroyableInjector,
    Injector,
    Pipe,
    PipeTransform,
    runInInjectionContext,
    signal,
    ɵresolveComponentResources,
} from '@angular/core';
import {ComponentFixture, TestBed} from '@angular/core/testing';
import {TitleCasePipe} from '@angular/common';
import {HttpClient, HttpErrorResponse} from '@angular/common/http';
import {Router} from '@angular/router';
import {delay, Observable, of, Subject, throwError} from 'rxjs';
import {SessionsPageComponent} from './sessions-page.component';
import en from '../../../assets/i18n/en.json';
import {SessionListService} from '../../core/services/session-list.service';
import {TranslocoService} from '@jsverse/transloco';
import {PersistentChatService} from '../../core/services/persistent-chat.service';
import {SettingsService} from '../../core/services/settings.service';
import {AppToastService} from '../../ui/toast';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {UserService} from '../../core/services/user.service';
import {SearchDialogService} from '../../shell/search/search-dialog.service';

/**
 * The page's collaborators as mocks, plus the providers that wire them. Shared
 * by the direct-construction harness and the rendered (TestBed) one.
 */
function createMocks() {
    const mockHttp: any = {
        get: vi.fn().mockReturnValue(of({threads: []})),
        post: vi.fn().mockReturnValue(of({thread_id: 'new-thread-123'})),
        delete: vi.fn().mockReturnValue(of({})),
    };

    const mockRouter: any = {
        navigate: vi.fn(),
    };

    const mockChat: any = {
        isConnected: () => false,
        threadId: () => null,
        renameThread: vi.fn().mockResolvedValue(undefined),
    };

    const mockToast: any = {
        show: vi.fn(),
        info: vi.fn(),
        success: vi.fn(),
        warning: vi.fn(),
        danger: vi.fn(),
        dismiss: vi.fn(),
        dismissAll: vi.fn(),
    };

    const mockUserService: any = {
        currentUserId: () => null,
        currentUser: () => null,
        users: () => [],
        isAuthenticated: () => false,
        isApproved: () => false,
        sessionReady: () => true,
    };

    const mockSettings: any = {
        preferences: signal({}),
        updatePreferences: vi.fn().mockReturnValue(of({status: 'ok'})),
    };

    const providers = [
        {provide: HttpClient, useValue: mockHttp},
        {provide: Router, useValue: mockRouter},
        {provide: PersistentChatService, useValue: mockChat},
        {provide: AppToastService, useValue: mockToast},
        {provide: ErrorMessageService, useValue: {translate: (_e: unknown, fallback: string) => fallback}},
        {provide: UserService, useValue: mockUserService},
        {provide: SearchDialogService, useValue: {open: vi.fn()}},
        {provide: SettingsService, useValue: mockSettings},
        {provide: TranslocoService, useValue: {translate: (key: string) => key, getActiveLang: () => 'en'}},
        // Real service, not a hand-rolled mock: it has no logic of its own
        // worth stubbing, and wiring it for real here means it resolves
        // against the same mockHttp above — every existing assertion on
        // mockHttp.get keeps working unchanged.
        SessionListService,
    ];
    return {mockHttp, mockRouter, mockChat, mockToast, providers};
}

/**
 * Create a SessionsPageComponent in a minimal injection context. The injector
 * is returned so a test can destroy it: outside a rendered view the page's
 * DestroyRef resolves to this injector, so destroying it is the page's destroy.
 */
function createComponent() {
    const {mockHttp, mockRouter, mockChat, mockToast, providers} = createMocks();
    const injector = Injector.create({providers});

    const component = runInInjectionContext(injector, () => new SessionsPageComponent());
    const sessionList = injector.get(SessionListService);
    return {component, injector, mockHttp, mockRouter, mockChat, mockToast, sessionList};
}

function makeThread(overrides: Partial<any> = {}) {
    return {
        id: 'thread-1',
        title: 'Test Session',
        status: 'active',
        config_name: 'persistent_defaults',
        permission_mode: 'read_only',
        created_at: '2026-01-01T00:00:00Z',
        last_activity: '2026-01-01T01:00:00Z',
        ended_at: null,
        total_turns: 5,
        project_id: null,
        ...overrides,
    };
}

/**
 * The gaps between background re-reads while any card is `ending` (a pinned
 * retirement settles in about 60–75 s): the first re-read 2 s after the card
 * is seen, doubling, capped at 15 s — so a settled card updates within the
 * server's settlement time plus at most one 15 s interval.
 */
const ENDING_POLL_GAPS_MS = [2_000, 4_000, 8_000, 15_000, 15_000, 15_000];

/**
 * Route GETs by URL. Each `/persistent/threads` read answers with the next
 * entry of `lists` (the last one repeats); an array is served as the thread
 * list, an Observable is returned as-is so a test can hold a read in flight.
 * Anything else (the projects read) answers empty.
 */
function serveThreadLists(mockHttp: any, ...lists: Array<any[] | Observable<unknown>>): void {
    let next = 0;
    mockHttp.get.mockImplementation((url: string) => {
        if (!String(url).includes('/persistent/threads')) return of([]);
        const list = lists[Math.min(next++, lists.length - 1)];
        return Array.isArray(list) ? of({threads: list}) : list;
    });
}

/** How many times the page has read the thread list. */
function threadListReads(mockHttp: any): number {
    return mockHttp.get.mock.calls.filter((call: any[]) =>
        String(call[0]).includes('/persistent/threads'),
    ).length;
}


/** `count` sessions, the one with the newest message first: s000, s001, … */
function manySessions(count: number, overrides: Partial<any> = {}): any[] {
    return Array.from({length: count}, (_, n) => makeThread({
        id: `s${String(n).padStart(3, '0')}`,
        title: `Session ${n}`,
        last_message_at: new Date(Date.UTC(2026, 11, 1) - n * 60_000).toISOString(),
        ...overrides,
    }));
}

/**
 * A session list that pages like the server's: newest message first, `limit`
 * rows after `cursor`. `sessions` is the installation, for a test to change;
 * `before` can fail or hold back a read.
 */
class PagingServer {
    readonly reads: Array<{cursor: string | null; limit: number}> = [];
    before: (read: {cursor: string | null; limit: number}) => Observable<unknown> | null = () => null;

    constructor(mockHttp: any, public sessions: any[]) {
        mockHttp.get.mockImplementation((url: string, options?: any) => {
            if (!String(url).includes('/persistent/threads')) return of([]);
            const read = {cursor: options?.params?.cursor ?? null, limit: options?.params?.limit ?? 50};
            this.reads.push(read);
            return this.before(read) ?? of(this.page(read));
        });
    }

    page({cursor, limit}: {cursor: string | null; limit: number}) {
        const place = (t: any) => `${t.last_message_at ?? t.created_at} ${t.id}`;
        const after = this.sessions
            .map(t => ({...t}))
            .sort((a, b) => (place(a) < place(b) ? 1 : -1))
            .filter(t => cursor === null || place(t) < cursor);
        const threads = after.slice(0, limit);
        return {threads, next_cursor: after.length > limit ? place(threads[limit - 1]) : null};
    }

    /** Something is said in this session now. */
    say(id: string, minute = 1): void {
        this.patch(id, {last_message_at: new Date(Date.UTC(2026, 11, 2) + minute * 60_000).toISOString()});
    }

    patch(id: string, change: Partial<any>): void {
        this.sessions = this.sessions.map(t => (t.id === id ? {...t, ...change} : t));
    }

    remove(id: string): void {
        this.sessions = this.sessions.filter(t => t.id !== id);
    }
}

describe('SessionsPageComponent', () => {
    let component: SessionsPageComponent;
    let injector: DestroyableInjector;
    let mockHttp: any;
    let mockRouter: any;
    let mockChat: any;
    let mockToast: any;
    let sessionList: SessionListService;
    let pageDestroyed: boolean;

    /** The page's destroy; idempotent (an injector throws if destroyed twice). */
    const destroyPage = () => {
        if (pageDestroyed) return;
        pageDestroyed = true;
        injector.destroy();
    };

    beforeEach(() => {
        const created = createComponent();
        component = created.component;
        injector = created.injector;
        mockHttp = created.mockHttp;
        mockRouter = created.mockRouter;
        mockChat = created.mockChat;
        mockToast = created.mockToast;
        sessionList = created.sessionList;
        pageDestroyed = false;
    });

    afterEach(() => {
        // Destroy the page so nothing it scheduled outlives its test.
        destroyPage();
        vi.clearAllMocks();
    });

    // =========================================================================
    // 9.2.1: Initial state
    // =========================================================================

    describe('initial state', () => {
        it('should start with empty threads', () => {
            expect(component.threads()).toEqual([]);
        });

        it('should start with loading true', () => {
            expect(component.loading()).toBe(true);
        });

        it('should start with null status filter', () => {
            expect(component.statusFilter()).toBeNull();
        });
    });

    // =========================================================================
    // 9.2.2: loadThreads()
    // =========================================================================

    describe('loadThreads()', () => {
        it('should fetch threads from API', async () => {
            const threads = [makeThread(), makeThread({id: 'thread-2'})];
            mockHttp.get.mockReturnValue(of({threads}));

            await component.loadThreads();

            expect(mockHttp.get).toHaveBeenCalled();
            expect(component.threads()).toEqual(threads);
            expect(component.loading()).toBe(false);
        });

        it('should set loading false on error', async () => {
            mockHttp.get.mockReturnValue(throwError(() => new Error('fail')));

            await component.loadThreads();

            expect(component.loading()).toBe(false);
        });

        it('should handle missing threads in response', async () => {
            mockHttp.get.mockReturnValue(of({}));

            await component.loadThreads();

            expect(component.threads()).toEqual([]);
        });

        it('maps the safe retirement-pending projection to the non-resumable ending state', async () => {
            mockHttp.get.mockReturnValue(of({
                threads: [
                    makeThread({
                        runtime_retirement_pending: true,
                        retirement_disposition: 'ended',
                    }),
                ],
            }));

            await component.loadThreads();

            expect(component.threads()[0].status).toBe('ending');
            expect(component.threads()[0].runtime_retirement_pending).toBe(true);
        });

        it('fails closed if a server or cache includes a child thread', async () => {
            mockHttp.get.mockReturnValue(of({
                threads: [
                    makeThread({kind: 'session'}),
                    makeThread({id: 'child-1', kind: 'subagent'}),
                ],
            }));

            await component.loadThreads();

            expect(component.threads().map(thread => thread.id)).toEqual(['thread-1']);
        });
    });

    // =========================================================================
    // F3: onRenameThread() must keep SessionListService (the rail's copy of
    // the list) in sync. It renames through the service, which `threads`
    // follows, so the card and the rail show the same title.
    // =========================================================================

    describe('onRenameThread()', () => {
        it('patches the rail copy (SessionListService) alongside its own list', async () => {
            mockHttp.get.mockReturnValue(of({threads: [makeThread({id: 'thread-1', title: 'Old title'})]}));
            await component.loadThreads();
            mockChat.renameThread = vi.fn().mockResolvedValue(undefined);

            await component.onRenameThread(component.threads()[0], 'New title');

            expect(component.threads()[0].title).toBe('New title');
            expect(sessionList.threads()[0].title).toBe('New title');
        });

        it('reverts both lists and toasts when the rename PATCH fails', async () => {
            mockHttp.get.mockReturnValue(of({threads: [makeThread({id: 'thread-1', title: 'Old title'})]}));
            await component.loadThreads();
            mockChat.renameThread = vi.fn().mockRejectedValue(new Error('boom'));

            await component.onRenameThread(component.threads()[0], 'New title');

            expect(component.threads()[0].title).toBe('Old title');
            expect(sessionList.threads()[0].title).toBe('Old title');
            expect(mockToast.danger).toHaveBeenCalled();
        });
    });

    // The rail's session menu ends, renames and deletes sessions through the
    // shared list alone; the cards must follow without a re-read here.
    describe('ownerOf() — an admin viewing all users\' data', () => {
        // The mock is this test's own (createMocks builds one per page).
        const withViewer = (run: () => void) => {
            const users = injector.get(UserService) as any;
            users.currentUserId = () => 'me';
            users.users = () => [
                {id: 'me', display_name: 'Me', avatar_color: '#111111'},
                {id: 'alice', display_name: 'Alice Example', avatar_color: '#22aa55'},
                {id: 'bob', display_name: '', email: 'bob@example.test', avatar_color: ''},
            ];
            run();
        };

        it('marks nothing on the viewer\'s own session or one with no owner', () => {
            withViewer(() => {
                expect(component.ownerOf(makeThread({id: 'a', user_id: 'me'}))).toBeNull();
                expect(component.ownerOf(makeThread({id: 'b', user_id: null}))).toBeNull();
            });
        });

        it('names another user\'s session with their name and colour', () => {
            withViewer(() => {
                expect(component.ownerOf(makeThread({id: 'a', user_id: 'alice'}))).toEqual({
                    name: 'Alice Example',
                    color: '#22aa55',
                });
                expect(component.ownerOf(makeThread({id: 'b', user_id: 'bob'}))).toEqual({
                    name: 'bob@example.test',
                    color: null,
                });
            });
        });

        it('says "unknown user" for an owner the user list does not carry', () => {
            withViewer(() => {
                expect(component.ownerOf(makeThread({id: 'a', user_id: 'gone'}))).toEqual({
                    name: 'sessions.ownerUnknown',
                    color: null,
                });
            });
        });
    });

    describe('changes made from the rail', () => {
        it('drops a card the rail deleted', async () => {
            mockHttp.get.mockReturnValue(of({threads: [makeThread({id: 'a'}), makeThread({id: 'b'})]}));
            await component.loadThreads();

            sessionList.removeLocal('a');

            expect(component.threads().map((t) => t.id)).toEqual(['b']);
        });

        it('shows a title the rail renamed', async () => {
            mockHttp.get.mockReturnValue(of({threads: [makeThread({id: 'a', title: 'Old title'})]}));
            await component.loadThreads();

            sessionList.renameLocal('a', 'From the rail');

            expect(component.threads()[0].title).toBe('From the rail');
        });

        it('shows a status the rail\'s own re-read brought in', async () => {
            mockHttp.get.mockReturnValue(of({threads: [makeThread({id: 'a', status: 'active'})]}));
            await component.loadThreads();

            mockHttp.get.mockReturnValue(of({threads: [makeThread({id: 'a', status: 'ended'})]}));
            await sessionList.refresh();

            expect(component.threads()[0].status).toBe('ended');
        });
    });

    describe('showMore()', () => {
        const ids = () => component.threads().map(t => t.id);
        const once = () => expect(new Set(ids()).size).toBe(ids().length);

        it('adds the next page below, until every session is shown', async () => {
            const server = new PagingServer(mockHttp, manySessions(120));
            await component.loadThreads();
            expect(component.threads()).toHaveLength(50);
            expect(component.nextCursor()).not.toBeNull();

            await component.showMore();
            expect(component.threads()).toHaveLength(100);
            await component.showMore();

            expect(ids()).toEqual(server.sessions.map(t => t.id));
            expect(component.nextCursor()).toBeNull();
            // One page per click, and the rail's list stays the first page.
            expect(server.reads.map(read => read.limit)).toEqual([50, 50, 50]);
            expect(sessionList.threads()).toHaveLength(50);

            await component.showMore();
            expect(server.reads).toHaveLength(3);
        });

        it('says "50+" in the tabs while more sessions exist, and a total after that', async () => {
            const server = new PagingServer(mockHttp, manySessions(70));
            server.patch('s001', {status: 'ended'});
            server.patch('s060', {status: 'ended'});
            await component.loadThreads();
            const labels = () =>
                [component.threads().length, component.activeCount(), component.endedCount()].map(n =>
                    component.countLabel(n));
            expect(labels()).toEqual(['50+', '49+', '1+']);

            await component.showMore();

            expect(labels()).toEqual(['70', '68', '2']);
        });

        it('shows a session once when it moved up into the shared list, as the shared list has it', async () => {
            const server = new PagingServer(mockHttp, manySessions(80));
            await component.loadThreads();
            await component.showMore();
            // The further pages keep their old copy of s070: the read fails.
            server.before = read => (read.cursor ? throwError(() => new Error('down')) : null);
            server.say('s070');
            server.patch('s070', {title: 'Went on', status: 'ended'});

            await sessionList.refresh();

            expect(ids()[0]).toBe('s070');
            once();
            expect(component.threads()[0]).toMatchObject({title: 'Went on', status: 'ended'});
        });

        it('keeps a session that newer ones pushed off the shared list', async () => {
            const server = new PagingServer(mockHttp, manySessions(80));
            await component.loadThreads();
            await component.showMore();
            expect(sessionList.threads().at(-1)!.id).toBe('s049');

            server.say('s070');
            await sessionList.refresh();
            await vi.waitFor(() => expect(component.threads()).toHaveLength(80));

            expect(sessionList.threads().map(t => t.id)).not.toContain('s049');
            expect(ids()).toContain('s049');
            once();
        });

        it('does not bring back a session the rail deleted', async () => {
            const server = new PagingServer(mockHttp, manySessions(80));
            await component.loadThreads();
            await component.showMore();
            server.before = read => (read.cursor ? throwError(() => new Error('down')) : null);
            // On the shared list now, and still in the old copy of page two.
            server.say('s070');
            await sessionList.refresh();
            expect(ids()).toContain('s070');

            server.remove('s070');
            sessionList.removeLocal('s070');
            expect(ids()).not.toContain('s070');
            await sessionList.refresh();

            expect(ids()).not.toContain('s070');
        });

        it('drops the answer of a read that began before a deletion, and reads its page again', async () => {
            const server = new PagingServer(mockHttp, manySessions(80));
            await component.loadThreads();
            const late = new Subject<unknown>();
            server.before = read => (read.cursor ? late : null);
            const click = component.showMore();
            const stale = server.page(server.reads.at(-1)!);
            expect(stale.threads.map((t: any) => t.id)).toContain('s070');

            server.remove('s070');
            sessionList.removeLocal('s070');
            late.next(stale);
            late.complete();
            await click;
            expect(ids()).not.toContain('s070');

            server.before = () => null;
            await sessionList.refresh();
            await vi.waitFor(() => expect(component.threads()).toHaveLength(79));
            expect(ids()).not.toContain('s070');
        });

        it('takes a session of a further page off once it is deleted here', async () => {
            const server = new PagingServer(mockHttp, manySessions(80));
            mockHttp.delete.mockImplementation((url: string) => {
                server.remove(/threads\/(\w+)/.exec(url)![1]);
                return of({status: 'deleted'});
            });
            await component.loadThreads();
            await component.showMore();

            component.deleteSession(component.threads().find(t => t.id === 's070')!);
            await component.confirmDelete();

            expect(component.threads()).toHaveLength(79);
            expect(ids()).not.toContain('s070');
        });

        it('keeps the retry of a fenced delete on a further page', async () => {
            const server = new PagingServer(mockHttp, manySessions(80));
            // The re-read of the further pages lands after the shared list's.
            server.before = read => (read.cursor ? of(server.page(read)).pipe(delay(1)) : null);
            mockHttp.delete.mockImplementation(() => {
                server.patch('s070', {runtime_retirement_pending: true});
                return throwError(() => new HttpErrorResponse({status: 503, error: {detail: 'retry retirement'}}));
            });
            await component.loadThreads();
            await component.showMore();

            component.deleteSession(component.threads().find(t => t.id === 's070')!);
            await component.confirmDelete();

            const card = component.threads().find(t => t.id === 's070')!;
            expect(card.status).toBe('ending');
            expect(component.isDeleteRetry(card)).toBe(true);
        });

        it('renames a session of a further page, and reverts it when the server refuses', async () => {
            new PagingServer(mockHttp, manySessions(80));
            await component.loadThreads();
            await component.showMore();
            const title = () => component.threads().find(t => t.id === 's070')!.title;

            await component.onRenameThread(component.threads().find(t => t.id === 's070')!, 'New title');
            expect(title()).toBe('New title');

            mockChat.renameThread.mockRejectedValueOnce(new Error('boom'));
            await component.onRenameThread(component.threads().find(t => t.id === 's070')!, 'Another');
            expect(title()).toBe('New title');
        });

        it('reads again as many sessions as are shown, at most 200 at a time', async () => {
            const server = new PagingServer(mockHttp, manySessions(400));
            await component.loadThreads();
            for (let click = 0; click < 5; click++) await component.showMore();
            server.reads.length = 0;

            await component.loadThreads();

            expect(server.reads.map(read => read.limit)).toEqual([50, 200, 50]);
            expect(component.threads()).toHaveLength(300);
            once();
        });

        it('keeps the page asked for when the list is read again meanwhile', async () => {
            const server = new PagingServer(mockHttp, manySessions(120));
            await component.loadThreads();
            const slow = new Subject<unknown>();
            server.before = read => (read.cursor ? slow : null);
            const click = component.showMore();
            server.before = () => null;

            await component.loadThreads();
            expect(component.threads()).toHaveLength(100);
            slow.next({threads: [], next_cursor: null});
            slow.complete();
            await click;

            expect(component.threads()).toHaveLength(100);
            expect(component.nextCursor()).not.toBeNull();
        });

        it('says so when a page cannot be read, and the next click reads that page', async () => {
            const server = new PagingServer(mockHttp, manySessions(120));
            await component.loadThreads();
            server.before = read => (read.cursor ? throwError(() => new Error('down')) : null);

            await component.showMore();
            expect(mockToast.danger).toHaveBeenCalledWith('errors.sessions.loadMoreFailed');
            expect(component.threads()).toHaveLength(50);
            expect(component.loadingMore()).toBe(false);

            server.before = () => null;
            await component.showMore();
            expect(component.threads()).toHaveLength(100);
            // The failed click counts for nothing: a re-read asks for one page.
            await component.loadThreads();
            expect(server.reads.at(-1)!.limit).toBe(50);
        });

        it('begins again when the place belongs to another list', async () => {
            // An admin chose "Only my data" in the banner above this page.
            const server = new PagingServer(mockHttp, manySessions(120));
            await component.loadThreads();
            await component.showMore();
            server.sessions = manySessions(60).slice(40);
            server.before = read => (read.cursor
                ? throwError(() => new HttpErrorResponse({status: 400, error: {detail: 'Invalid pagination cursor'}}))
                : null);

            await component.showMore();

            expect(ids()).toEqual(server.sessions.map(t => t.id));
            expect(component.nextCursor()).toBeNull();
            expect(component.loading()).toBe(false);
            expect(mockToast.danger).not.toHaveBeenCalled();
        });

        it('puts an admin\'s two lists in one order', async () => {
            const at = (id: string, minute: number, user_id: string) =>
                makeThread({id, user_id, last_message_at: new Date(Date.UTC(2026, 11, 1, 0, minute)).toISOString()});
            mockHttp.get
                .mockReturnValueOnce(of({threads: [at('theirs-1', 50, 'alice'), at('mine-1', 10, 'me')], next_cursor: 'n'}))
                .mockReturnValueOnce(of({threads: [at('theirs-2', 40, 'alice'), at('mine-2', 5, 'me')], next_cursor: null}));
            await component.loadThreads();

            await component.showMore();

            expect(ids()).toEqual(['theirs-1', 'theirs-2', 'mine-1', 'mine-2']);
        });

        it('follows an ending card of a further page until the server is done with it', async () => {
            vi.useFakeTimers();
            try {
                const server = new PagingServer(mockHttp, manySessions(80));
                server.patch('s070', {status: 'ending'});
                await component.loadThreads();
                expect(vi.getTimerCount()).toBe(0);
                await component.showMore();
                server.remove('s070');

                await vi.advanceTimersByTimeAsync(ENDING_POLL_GAPS_MS[0]);

                expect(component.threads()).toHaveLength(79);
                expect(ids()).not.toContain('s070');
                expect(vi.getTimerCount()).toBe(0);
            } finally {
                destroyPage();
                vi.useRealTimers();
            }
        });
    });

    // =========================================================================
    // 9.2.3: filteredThreads()
    // =========================================================================

    describe('filteredThreads()', () => {
        it('should return all threads when filter is null', () => {
            const threads = [
                makeThread({status: 'active'}),
                makeThread({id: 't2', status: 'ended'}),
            ];
            component.threads.set(threads);
            component.statusFilter.set(null);

            expect(component.filteredThreads().length).toBe(2);
        });

        it('keeps the Active bucket consistent with its non-ended count', () => {
            component.threads.set([
                makeThread({status: 'active'}),
                makeThread({id: 't2', status: 'ending'}),
                makeThread({id: 't3', status: 'suspended'}),
                makeThread({id: 't4', status: 'awaiting_user'}),
                makeThread({id: 't5', status: 'ended'}),
            ]);
            component.statusFilter.set('active');

            const filtered = component.filteredThreads();
            expect(filtered.map(thread => thread.status)).toEqual([
                'active',
                'ending',
                'suspended',
                'awaiting_user',
            ]);
            expect(component.activeCount()).toBe(filtered.length);
        });

        it('should filter by ended status', () => {
            component.threads.set([
                makeThread({status: 'active'}),
                makeThread({id: 't2', status: 'ended'}),
            ]);
            component.statusFilter.set('ended');

            const filtered = component.filteredThreads();
            expect(filtered.length).toBe(1);
            expect(filtered[0].status).toBe('ended');
        });
    });

    // =========================================================================
    // 9.2.5: resumeSession()
    // =========================================================================

    describe('resumeSession()', () => {
        it('should navigate to session page for active thread', () => {
            const thread = makeThread({id: 'thread-abc'});
            component.resumeSession(thread);

            expect(mockRouter.navigate).toHaveBeenCalledWith(['/sessions', 'thread-abc']);
        });

        it('should POST to resume endpoint when thread is ended', async () => {
            mockHttp.post.mockReturnValue(of({}));
            const thread = makeThread({id: 'thread-end', status: 'ended'});
            await component.resumeSession(thread);

            const resumeCall = mockHttp.post.mock.calls.find(
                (c: any[]) => c[0]?.includes(`/persistent/threads/thread-end/resume`),
            );
            expect(resumeCall).toBeTruthy();
            expect(mockRouter.navigate).toHaveBeenCalledWith(['/sessions', 'thread-end']);
        });

        // Fix round 1, Finding 3: this page has no drift dialog of its own —
        // the chat page does (config-drift-dialog.component.ts). A 428 here
        // used to fall into the generic catch and show the same toast a 500
        // gets, dead-ending the user exactly like the feature exists to stop.
        it('hands off to the chat page on a config-drift 428, with an info toast and no danger toast', async () => {
            mockHttp.post.mockReturnValue(throwError(() => ({
                status: 428,
                error: {
                    detail: {
                        code: 'config_drift',
                        drift: [{id: 'connector:abc', kind: 'connector',
                                 reason: 'deleted', label: 'WidgetShop'}],
                    },
                },
            })));
            const thread = makeThread({id: 'thread-drift', status: 'ended'});

            await component.resumeSession(thread);

            expect(mockRouter.navigate).toHaveBeenCalledWith(['/sessions', 'thread-drift']);
            expect(mockToast.danger).not.toHaveBeenCalled();
            // Task 14, item A: the first click used to look like it did
            // nothing (428 precedes the status flip, so the chat page renders
            // its generic ended-card). An info toast — not danger, this isn't
            // an error — says the setup needs attention before navigating.
            expect(mockToast.info).toHaveBeenCalledWith('sessions.configDrift.attentionNeeded');
        });

        it('still shows the danger toast, no info toast, and does not navigate on a non-drift resume failure', async () => {
            mockHttp.post.mockReturnValue(throwError(() => ({status: 500})));
            const thread = makeThread({id: 'thread-500', status: 'ended'});

            await component.resumeSession(thread);

            expect(mockToast.danger).toHaveBeenCalled();
            expect(mockToast.info).not.toHaveBeenCalled();
            expect(mockRouter.navigate).not.toHaveBeenCalled();
        });

        // R1 follow-up: Resume on a stateless thread whose soft End is still
        // pending is the server-supported retry — the server finishes the
        // pending End cleanup, then resumes.
        it('POSTs resume for a stateless soft-pending (ending) card', async () => {
            mockHttp.post.mockReturnValue(of({status: 'created'}));
            const thread = makeThread({
                id: 't-soft',
                status: 'ending',
                execution_lane: 'stateless',
                runtime_retirement_pending: true,
                retirement_disposition: 'ended',
                retirement_permanent: false,
            });

            await component.resumeSession(thread);

            expect(mockHttp.post).toHaveBeenCalledTimes(1);
            expect(mockHttp.post.mock.calls[0][0]).toContain('/persistent/threads/t-soft/resume');
            expect(mockRouter.navigate).toHaveBeenCalledWith(['/sessions', 't-soft']);
            expect(mockToast.danger).not.toHaveBeenCalled();
        });

        it('stays and re-reads the list when resuming a soft-pending card is refused', async () => {
            const soft = makeThread({
                id: 't-soft',
                status: 'active',
                execution_lane: 'stateless',
                runtime_retirement_pending: true,
                retirement_disposition: 'ended',
                retirement_permanent: false,
            });
            serveThreadLists(mockHttp, [soft]);
            await component.loadThreads();
            const readsBefore = threadListReads(mockHttp);
            mockHttp.post.mockReturnValue(throwError(() => new HttpErrorResponse({
                status: 503,
                error: {detail: 'Stateless workspace lifecycle lock unavailable'},
            })));

            await component.resumeSession(component.threads()[0]);

            expect(mockHttp.post).toHaveBeenCalledTimes(1);
            expect(mockToast.danger).toHaveBeenCalledOnce();
            expect(mockRouter.navigate).not.toHaveBeenCalled();
            expect(threadListReads(mockHttp)).toBe(readsBefore + 1);
            expect(component.threads()[0].status).toBe('ending');
        });
    });

    describe('confirmDelete()', () => {
        it('offers force only for the exact turn_in_flight conflict', async () => {
            component.deleteSession(makeThread());
            mockHttp.delete.mockReturnValueOnce(throwError(() => new HttpErrorResponse({
                status: 409,
                error: {detail: {code: 'turn_in_flight'}},
            })));

            await component.confirmDelete();

            expect(component.confirmForceOpen()).toBe(true);
            expect(mockToast.danger).not.toHaveBeenCalled();
        });

        it('does not convert a generic or retirement 409 into force delete', async () => {
            component.deleteSession(makeThread({status: 'ending'}));
            mockHttp.delete.mockReturnValueOnce(throwError(() => new HttpErrorResponse({
                status: 409,
                error: {detail: {code: 'session_ending'}},
            })));

            await component.confirmDelete();

            expect(component.confirmForceOpen()).toBe(false);
            expect(mockToast.danger).toHaveBeenCalledOnce();
            expect(
                mockHttp.delete.mock.calls.some((call: any[]) =>
                    String(call[0]).includes('force=true'),
                ),
            ).toBe(false);
        });

        // R1.B12 guard: the retry path for a fenced (503) delete must not
        // change the mid-turn escalation — a 409 turn_in_flight still opens
        // the force confirm, raises no toast, and force goes out only after
        // that second confirmation.
        it('keeps the 409 turn_in_flight escalation to a confirmed force delete', async () => {
            component.deleteSession(makeThread({id: 't-live'}));
            mockHttp.delete.mockReturnValueOnce(throwError(() => new HttpErrorResponse({
                status: 409,
                error: {detail: {code: 'turn_in_flight'}},
            })));

            await component.confirmDelete();

            expect(component.confirmForceOpen()).toBe(true);
            expect(mockToast.danger).not.toHaveBeenCalled();
            expect(mockToast.warning).not.toHaveBeenCalled();
            expect(mockHttp.delete).toHaveBeenCalledTimes(1);
            expect(mockHttp.delete.mock.calls[0][0]).not.toContain('force=true');

            await component.confirmForceDelete();

            expect(component.confirmForceOpen()).toBe(false);
            expect(mockHttp.delete).toHaveBeenCalledTimes(2);
            expect(mockHttp.delete.mock.calls[1][0]).toContain(
                '/persistent/threads/t-live?permanent=true&force=true',
            );
        });

        // R1 follow-up: a stateless permanent Delete meets the same busy
        // refusal as a stateless End (`409 stateless_end_busy`; `force=true`
        // stops the unfinished turn). It escalates exactly like turn_in_flight.
        it('escalates a busy stateless delete (409 stateless_end_busy) to the force confirm', async () => {
            component.deleteSession(makeThread({id: 't-busy', execution_lane: 'stateless'}));
            mockHttp.delete.mockReturnValueOnce(throwError(() => new HttpErrorResponse({
                status: 409,
                error: {detail: {code: 'stateless_end_busy', queue_state: 'leased', pending_input: true}},
            })));

            await component.confirmDelete();

            expect(component.confirmForceOpen()).toBe(true);
            expect(mockToast.danger).not.toHaveBeenCalled();
            expect(mockHttp.delete).toHaveBeenCalledTimes(1);

            await component.confirmForceDelete();

            expect(mockHttp.delete).toHaveBeenCalledTimes(2);
            expect(mockHttp.delete.mock.calls[1][0]).toContain(
                '/persistent/threads/t-busy?permanent=true&force=true',
            );
        });

        // No turn runs there: the question must not say that one does.
        it('asks about the lost storage when only a message waits for it', async () => {
            const refusal = () => throwError(() => new HttpErrorResponse({
                status: 409,
                error: {detail: {code: 'stateless_end_busy', queue_state: 'queued', pending_input: true}},
            }));
            const lifecycle = {state: 'waking', since: null, reason_code: 'volume_missing'};
            component.deleteSession(makeThread({id: 't-gone', execution_lane: 'stateless', container_lifecycle: lifecycle}));
            mockHttp.delete.mockReturnValueOnce(refusal());

            await component.confirmDelete();

            expect(component.confirmForceOpen()).toBe(true);
            expect(component.forceMessageKey()).toBe('sessions.confirmStorageGone');

            // The next one, of a session that works, has the usual question.
            component.deleteSession(makeThread({id: 't-busy', execution_lane: 'stateless'}));
            mockHttp.delete.mockReturnValueOnce(refusal());
            await component.confirmDelete();
            expect(component.forceMessageKey()).toBe('sessions.confirmForceDelete');
        });

        it('names the files a Delete waits for, and deletes anyway only on confirm', async () => {
            const folders = [{folder: 'docs', count: 1, files: ['a.txt']}];
            component.deleteSession(makeThread({id: 't-up', execution_lane: 'stateless'}));
            mockHttp.delete.mockReturnValueOnce(throwError(() => new HttpErrorResponse({
                status: 409,
                error: {detail: {code: 'cloud_uploads_pending', folders}},
            })));
            await component.confirmDelete();
            expect(component.confirmForceOpen()).toBe(true);
            expect(component.pendingUploads()).toBe('docs/a.txt');
            expect(mockToast.danger).not.toHaveBeenCalled();

            // An earlier End had put them aside, in the home folder that is gone now.
            const lost_uploads = [{...folders[0], kept_in: '~/unsent-cloud-files/docs-1'}];
            mockHttp.delete.mockReturnValueOnce(of({status: 'deleted', lost_uploads}));
            await component.confirmForceDelete();
            expect(mockHttp.delete.mock.calls[1][0]).toContain('/persistent/threads/t-up?permanent=true&force=true');
            expect(mockToast.warning).toHaveBeenCalledWith('sessions.uploads.lost', {duration: 0});
        });

        it("asks before a Delete that leaves an Officer's jobs running", async () => {
            component.deleteSession(makeThread({id: 't-officer', execution_lane: 'pinned'}));
            mockHttp.delete.mockReturnValueOnce(of({status: 'in_flight', in_flight_jobs: [{job_id: 'j-1'}]}));
            await component.confirmDelete();
            expect(component.confirmForceOpen()).toBe(true);
            expect(component.forceMessageKey()).toBeNull();
            expect(component.pendingFiles()).toEqual([
                'officerCard.decommission.inFlightWarning',
                'sessions.confirmDeleteAnyway',
            ]);

            await component.confirmForceDelete();
            expect(mockHttp.delete.mock.calls[1][0]).toContain('/persistent/threads/t-officer?permanent=true&force=true');
        });

        it('asks for files that were put aside apart from the ones that upload', async () => {
            const folders = [
                {folder: 'old', count: 1, files: ['b.txt'], kept_in: '~/unsent-cloud-files/old-1'},
                {folder: 'docs', count: 1, files: ['a.txt']},
                {folder: 'team', count: 1, files: ['c.txt'], waits: true},
            ];
            const putAside = ['sessions.confirmDeletePutAside', 'sessions.confirmDeleteKeep'];
            const refusal = (named: unknown[]) => throwError(() => new HttpErrorResponse({
                status: 409,
                error: {detail: {code: 'cloud_uploads_pending', folders: named}},
            }));
            component.deleteSession(makeThread({id: 't-up', execution_lane: 'stateless'}));
            mockHttp.delete.mockReturnValueOnce(refusal(folders));
            await component.confirmDelete();
            expect(component.forceMessageKey()).toBe('sessions.confirmDeleteUploads');
            expect(component.pendingUploads()).toBe('docs/a.txt');
            expect(component.pendingFiles()).toEqual(['sessions.uploads.later', ...putAside]);

            // The upload is through, and the others are still there.
            component.confirmForceOpen.set(false);
            mockHttp.delete.mockReturnValueOnce(refusal([folders[0]]));
            await component.confirmDelete();
            expect(component.confirmForceOpen()).toBe(true);
            expect(component.forceMessageKey()).toBeNull();
            expect(component.pendingFiles()).toEqual([...putAside, 'sessions.confirmDeleteAnyway']);

            // The force that stops a turn removes them, too: this question names them.
            const busy = (detail: object) => throwError(() => new HttpErrorResponse({
                status: 409,
                error: {detail: {code: 'turn_in_flight', ...detail}},
            }));
            for (const [detail, files] of [[{folders: [folders[0]]}, putAside], [{}, []]] as const) {
                component.deleteSession(makeThread({id: 't-busy', execution_lane: 'stateless'}));
                mockHttp.delete.mockReturnValueOnce(busy(detail));
                await component.confirmDelete();
                expect(component.forceMessageKey()).toBe('sessions.confirmForceDelete');
                expect(component.pendingFiles()).toEqual(files);
            }
        });

        // Guard (holds before and after): a Delete refused because the
        // session changed underneath it (e.g. a just-Resumed workspace) shows
        // the server's own reason, arms no retry and is never replayed.
        it('shows the server reason for a lifecycle-changed 409 and never replays it', async () => {
            const mocks = createMocks();
            const providers = mocks.providers.map((provider: any) =>
                provider?.provide === ErrorMessageService
                    ? {provide: ErrorMessageService, useFactory: () => new ErrorMessageService(), deps: []}
                    : provider,
            );
            const pageInjector = Injector.create({providers});
            try {
                const page = runInInjectionContext(pageInjector, () => new SessionsPageComponent());
                const thread = makeThread({id: 't-changed', execution_lane: 'stateless'});
                mocks.mockHttp.delete.mockReturnValue(throwError(() => new HttpErrorResponse({
                    status: 409,
                    error: {detail: 'Thread lifecycle generation changed while waiting for cleanup ownership'},
                })));

                page.deleteSession(thread);
                await page.confirmDelete();

                expect(mocks.mockToast.danger).toHaveBeenCalledWith(
                    'Thread lifecycle generation changed while waiting for cleanup ownership',
                );
                expect(mocks.mockToast.warning).not.toHaveBeenCalled();
                expect(page.confirmForceOpen()).toBe(false);
                expect(page.isDeleteRetry(thread)).toBe(false);
                expect(mocks.mockHttp.delete).toHaveBeenCalledTimes(1);
            } finally {
                pageInjector.destroy();
            }
        });
    });

    // =========================================================================
    // R1.B12: an `ending` card refreshes itself instead of waiting for a
    // manual reload (knowledge-base/knowledge/issues/
    // cockpit_ending_session_card_never_refreshes.md).
    // =========================================================================

    describe('ending cards refresh in the background', () => {
        beforeEach(() => {
            vi.useFakeTimers();
        });

        afterEach(() => {
            // Destroy while the fake clock is still installed, so the page
            // clears its own timer rather than one the real clock never had.
            destroyPage();
            vi.useRealTimers();
        });

        it('re-reads the list while a card is ending and shows it ended, with no loading placeholder', async () => {
            const inFlight = new Subject<unknown>();
            serveThreadLists(mockHttp, [makeThread({id: 't-end', status: 'ending'})], inFlight);

            component.ngOnInit();
            await vi.advanceTimersByTimeAsync(0);
            expect(component.threads()[0].status).toBe('ending');
            expect(threadListReads(mockHttp)).toBe(1);

            await vi.advanceTimersByTimeAsync(ENDING_POLL_GAPS_MS[0]);

            // The background re-read is in flight and the list stays on
            // screen: the page's placeholder is exactly `@if (loading())`.
            expect(threadListReads(mockHttp)).toBe(2);
            expect(component.loading()).toBe(false);
            expect(component.threads().map(thread => thread.id)).toEqual(['t-end']);

            inFlight.next({threads: [makeThread({id: 't-end', status: 'ended'})]});
            inFlight.complete();
            await vi.advanceTimersByTimeAsync(0);

            expect(component.threads()[0].status).toBe('ended');
            expect(component.loading()).toBe(false);
        });

        it('re-reads a retirement-pending card and drops it once the server no longer lists it', async () => {
            const kept = makeThread({id: 't-keep', status: 'active'});
            serveThreadLists(
                mockHttp,
                [kept, makeThread({id: 't-gone', status: 'active', runtime_retirement_pending: true})],
                [kept],
            );

            component.ngOnInit();
            await vi.advanceTimersByTimeAsync(0);
            expect(component.threads().find(thread => thread.id === 't-gone')?.status).toBe('ending');
            const loadingWrites = vi.spyOn(component.loading, 'set');

            await vi.advanceTimersByTimeAsync(ENDING_POLL_GAPS_MS[0]);

            expect(threadListReads(mockHttp)).toBe(2);
            expect(component.threads().map(thread => thread.id)).toEqual(['t-keep']);
            expect(loadingWrites).not.toHaveBeenCalledWith(true);
            expect(component.loading()).toBe(false);
        });

        // Guard (holds before and after the fix): the poll exists only for
        // `ending` cards; an ordinary list is read once.
        it('does not poll when no card is ending', async () => {
            serveThreadLists(mockHttp, [
                makeThread({id: 't-active', status: 'active'}),
                makeThread({id: 't-ended', status: 'ended'}),
            ]);

            component.ngOnInit();
            await vi.advanceTimersByTimeAsync(120_000);

            expect(threadListReads(mockHttp)).toBe(1);
            expect(vi.getTimerCount()).toBe(0);
        });

        it('stops polling once no card is ending', async () => {
            serveThreadLists(
                mockHttp,
                [makeThread({id: 't-end', status: 'ending'})],
                [makeThread({id: 't-end', status: 'ending'})],
                [makeThread({id: 't-end', status: 'ended'})],
            );

            component.ngOnInit();
            await vi.advanceTimersByTimeAsync(0);
            await vi.advanceTimersByTimeAsync(ENDING_POLL_GAPS_MS[0]);
            expect(threadListReads(mockHttp)).toBe(2);
            await vi.advanceTimersByTimeAsync(ENDING_POLL_GAPS_MS[1]);
            expect(threadListReads(mockHttp)).toBe(3);
            expect(component.threads()[0].status).toBe('ended');

            expect(vi.getTimerCount()).toBe(0);
            await vi.advanceTimersByTimeAsync(120_000);
            expect(threadListReads(mockHttp)).toBe(3);
        });

        it('stops polling when the page is destroyed', async () => {
            serveThreadLists(mockHttp, [makeThread({id: 't-end', status: 'ending'})]);

            component.ngOnInit();
            await vi.advanceTimersByTimeAsync(0);
            expect(vi.getTimerCount()).toBe(1);

            destroyPage();

            expect(vi.getTimerCount()).toBe(0);
            await vi.advanceTimersByTimeAsync(120_000);
            expect(threadListReads(mockHttp)).toBe(1);
        });

        it('does not re-arm from a re-read that lands after the page is destroyed', async () => {
            const inFlight = new Subject<unknown>();
            serveThreadLists(mockHttp, [makeThread({id: 't-end', status: 'ending'})], inFlight);

            component.ngOnInit();
            await vi.advanceTimersByTimeAsync(0);
            await vi.advanceTimersByTimeAsync(ENDING_POLL_GAPS_MS[0]);
            expect(threadListReads(mockHttp)).toBe(2);

            destroyPage();
            inFlight.next({threads: [makeThread({id: 't-end', status: 'ending'})]});
            inFlight.complete();
            await vi.advanceTimersByTimeAsync(120_000);

            expect(vi.getTimerCount()).toBe(0);
            expect(threadListReads(mockHttp)).toBe(2);
        });

        // R1 follow-up live (busy_force): a forced stateless End was still
        // running on the server when the list showed its card `ending`; it
        // settled ~15 s later. The card must follow the server without a
        // reload — a still-running End/Delete (or another tab) can finish it.
        it('re-reads a stateless pending card until the server settles it', async () => {
            const pending = makeThread({
                id: 't-stateless',
                status: 'ended',
                execution_lane: 'stateless',
                runtime_retirement_pending: true,
                retirement_disposition: 'ended',
                retirement_permanent: false,
            });
            serveThreadLists(
                mockHttp,
                [pending],
                [pending],
                [{...pending, runtime_retirement_pending: false, retirement_disposition: null}],
            );

            component.ngOnInit();
            await vi.advanceTimersByTimeAsync(0);
            expect(component.threads()[0].status).toBe('ending');
            await vi.advanceTimersByTimeAsync(ENDING_POLL_GAPS_MS[0]);
            expect(threadListReads(mockHttp)).toBe(2);
            await vi.advanceTimersByTimeAsync(ENDING_POLL_GAPS_MS[1]);
            expect(threadListReads(mockHttp)).toBe(3);

            expect(component.threads()[0].status).toBe('ended');
            expect(vi.getTimerCount()).toBe(0);
        });

        // Guard (holds before and after): a pinned ending card beside it
        // still polls exactly as before.
        it('keeps polling for a pinned ending card beside a stateless pending one', async () => {
            serveThreadLists(mockHttp, [
                makeThread({
                    id: 't-stateless',
                    status: 'active',
                    execution_lane: 'stateless',
                    runtime_retirement_pending: true,
                    retirement_permanent: false,
                }),
                makeThread({
                    id: 't-pinned',
                    status: 'active',
                    execution_lane: 'pinned',
                    runtime_retirement_pending: true,
                    retirement_permanent: false,
                }),
            ]);

            component.ngOnInit();
            await vi.advanceTimersByTimeAsync(0);
            await vi.advanceTimersByTimeAsync(ENDING_POLL_GAPS_MS[0]);

            expect(threadListReads(mockHttp)).toBe(2);
            expect(vi.getTimerCount()).toBe(1);
        });

        it('backs off 2 s → 4 s → 8 s → 15 s and holds the 15 s cap', async () => {
            serveThreadLists(mockHttp, [makeThread({id: 't-end', status: 'ending'})]);

            component.ngOnInit();
            await vi.advanceTimersByTimeAsync(0);

            let reads = 1;
            for (const gap of ENDING_POLL_GAPS_MS) {
                await vi.advanceTimersByTimeAsync(gap - 1);
                expect(threadListReads(mockHttp)).toBe(reads);
                await vi.advanceTimersByTimeAsync(1);
                expect(threadListReads(mockHttp)).toBe(++reads);
            }
        });
    });

    describe('openSession()', () => {
        it('should navigate without POSTing /resume even for ended threads', () => {
            const thread = makeThread({id: 'thread-end', status: 'ended'});
            component.openSession(thread);

            expect(mockRouter.navigate).toHaveBeenCalledWith(['/sessions', 'thread-end']);
            const resumeCall = mockHttp.post.mock.calls.find(
                (c: any[]) => c[0]?.includes('/resume'),
            );
            expect(resumeCall).toBeUndefined();
        });
    });

    describe('talkToOfficer()', () => {
        it('navigates to the conference launcher for the thread project', () => {
            const thread = makeThread({
                id: 'officer-1',
                project_id: 'proj-9',
                metadata: {config_override: {officer: {enabled: true}}},
            });
            component.talkToOfficer(thread);
            expect(mockRouter.navigate).toHaveBeenCalledWith(['/projects', 'proj-9', 'officer', 'conference']);
        });

        it('does nothing without a project', () => {
            component.talkToOfficer(makeThread({project_id: null}));
            expect(mockRouter.navigate).not.toHaveBeenCalled();
        });

        it('only officer rows offer it', () => {
            expect(component.canTalk(makeThread({project_id: 'p'}))).toBe(false);
            expect(
                component.canTalk(
                    makeThread({project_id: 'p', metadata: {config_override: {officer: {enabled: true}}}}),
                ),
            ).toBe(true);
            expect(
                component.canTalk(
                    makeThread({project_id: 'p', metadata: {config_override: {officer: {conference: true}}}}),
                ),
            ).toBe(false);
        });
    });

    // =========================================================================
    // 9.2.8: returnToActive()
    // =========================================================================

    describe('returnToActive()', () => {
        it('should navigate to thread when threadId exists', () => {
            mockChat.threadId = () => 'thread-abc';
            component.returnToActive();

            expect(mockRouter.navigate).toHaveBeenCalledWith(['/sessions', 'thread-abc']);
        });

        it('should not navigate when threadId is null', () => {
            mockChat.threadId = () => null;
            component.returnToActive();

            expect(mockRouter.navigate).not.toHaveBeenCalled();
        });
    });
});

/** Keys straight through: the card is asserted on its bindings, not its copy. */
@Pipe({name: 'transloco', standalone: true})
class TranslocoStubPipe implements PipeTransform {
    transform(key: string, params: Record<string, unknown> = {}): string {
        if (key.startsWith('workspaceCreation.')) {
            const copy = (en.workspaceCreation as Record<string, string>)[key.split('.')[1]] ?? key;
            return copy.replace(/{{\s*(\w+)\s*}}/g, (_match, name: string) => String(params[name] ?? ''));
        }
        return key;
    }
}

@Pipe({name: 'translocoDate', standalone: true})
class TranslocoDateStubPipe implements PipeTransform {
    transform(value: unknown): string {
        return String(value ?? '');
    }
}

/** The key with its parameters, to see what a text is given. */
@Pipe({name: 'transloco', standalone: true})
class TranslocoParamsStubPipe implements PipeTransform {
    transform(key: string, params: Record<string, unknown> = {}): string {
        return [key, ...Object.values(params)].join(' ');
    }
}

describe('SessionsPageComponent (rendered): more than one page', () => {
    let mocks: ReturnType<typeof createMocks>;

    beforeAll(async () => {
        await ɵresolveComponentResources(() => Promise.resolve(''));
    });

    beforeEach(() => {
        mocks = createMocks();
        TestBed.configureTestingModule({imports: [SessionsPageComponent], providers: mocks.providers});
        TestBed.overrideComponent(SessionsPageComponent, {
            set: {
                imports: [TranslocoParamsStubPipe, TranslocoDateStubPipe, TitleCasePipe],
                schemas: [CUSTOM_ELEMENTS_SCHEMA],
            },
        });
    });

    afterEach(() => {
        TestBed.resetTestingModule();
        vi.clearAllMocks();
    });

    async function open() {
        const fixture = TestBed.createComponent(SessionsPageComponent);
        const host = fixture.nativeElement as HTMLElement;
        const settle = async () => {
            await new Promise(resolve => setTimeout(resolve, 0));
            fixture.detectChanges();
        };
        fixture.detectChanges();
        await settle();
        return {
            component: fixture.componentInstance, host, settle,
            more: () => host.querySelector('[data-testid="sessions-show-more"]'),
            cards: () => host.querySelectorAll('[data-testid="session-card"]').length,
            tabs: () => Array.from(host.querySelectorAll('app-tab')).map(tab => tab.textContent!.trim()),
        };
    }

    it('offers "Show more" under the list while there is more, and counts with a plus until then', async () => {
        new PagingServer(mocks.mockHttp, manySessions(70));
        const page = await open();
        expect(page.cards()).toBe(50);
        expect(page.more()!.textContent!.trim()).toBe('sessions.showMore');
        expect(page.tabs()).toEqual(
            ['sessions.filter.all 50+', 'sessions.filter.active 50+', 'sessions.filter.ended 0+']);

        page.more()!.dispatchEvent(new CustomEvent('clicked'));
        await page.settle();

        expect(page.cards()).toBe(70);
        expect(page.more()).toBeNull();
        expect(page.tabs()).toEqual(
            ['sessions.filter.all 70', 'sessions.filter.active 70', 'sessions.filter.ended 0']);
    });

    it('does not say that there are no ended sessions before it has read them all', async () => {
        const server = new PagingServer(mocks.mockHttp, manySessions(70));
        server.patch('s060', {status: 'ended'});
        const page = await open();
        page.component.statusFilter.set('ended');
        await page.settle();
        expect(page.cards()).toBe(0);
        expect(page.host.querySelector('.filter-empty')!.textContent!.trim()).toBe('sessions.emptyFilterSoFar 50');

        page.more()!.dispatchEvent(new CustomEvent('clicked'));
        await page.settle();

        expect(page.cards()).toBe(1);
        expect(page.host.querySelector('.filter-empty')).toBeNull();
    });

    it('dates a card by its newest message, or by its creation when nothing was said', async () => {
        const created_at = '2026-11-01T00:00:00Z';
        const last_activity = '2026-12-24T00:00:00Z';
        new PagingServer(mocks.mockHttp, [
            makeThread({id: 'said', created_at, last_activity, last_message_at: '2026-12-05T00:00:00Z'}),
            makeThread({id: 'empty', created_at, last_activity, last_message_at: null}),
        ]);
        const page = await open();
        const date = (id: string) =>
            Array.from(page.host.querySelectorAll(`[data-thread-id="${id}"] .meta-item`)).at(-1)!.textContent!.trim();

        expect(date('said')).toBe('2026-12-05T00:00:00Z');
        expect(date('empty')).toBe(created_at);
        expect(page.more()).toBeNull();
    });
});

// =============================================================================
// R1.B12: a permanent Delete fenced by a retryable 503 keeps a retry path on
// the card. Rendered, because the defect is the Delete control's `disabled`
// binding on an `ending` card. The design-system children are stubbed as
// custom elements, so a binding is read back as an element property and an
// `(clicked)` output is driven with a `clicked` DOM event.
// =============================================================================

describe('SessionsPageComponent (rendered): a fenced permanent delete', () => {
    type IconButton = HTMLElement & {disabled: boolean; tooltip: string; ariaLabel: string};
    let mocks: ReturnType<typeof createMocks>;

    beforeAll(async () => {
        // The real children carry styleUrl resources JIT cannot fetch; they
        // are stubbed below, but TestBed still resolves them on import.
        await ɵresolveComponentResources(() => Promise.resolve(''));
    });

    beforeEach(() => {
        mocks = createMocks();
        TestBed.configureTestingModule({
            imports: [SessionsPageComponent],
            providers: mocks.providers,
        });
        TestBed.overrideComponent(SessionsPageComponent, {
            set: {
                imports: [TranslocoStubPipe, TranslocoDateStubPipe, TitleCasePipe],
                schemas: [CUSTOM_ELEMENTS_SCHEMA],
            },
        });
    });

    afterEach(() => {
        TestBed.resetTestingModule();
        vi.clearAllMocks();
    });

    /** Let the page's HTTP promise chains settle, then re-render. */
    async function settle(fixture: {detectChanges(): void}): Promise<void> {
        await new Promise(resolve => setTimeout(resolve, 0));
        fixture.detectChanges();
    }

    function card(host: HTMLElement, id: string): HTMLElement {
        return host.querySelector(`[data-thread-id="${id}"]`) as HTMLElement;
    }

    function deleteButton(host: HTMLElement, id: string): IconButton {
        return card(host, id).querySelector('app-icon-button[variant="danger"]') as IconButton;
    }

    it('shows typed scheduling status while keeping the session action controls', async () => {
        serveThreadLists(mocks.mockHttp, [makeThread({
            id: 't-startup', status: 'created',
            workspace_creation: {stage: 'scheduling', state: 'waiting_capacity',
                reason_code: 'scheduler_unschedulable', readiness_deadline_at: null, exit_code: null},
        })]);
        const fixture = TestBed.createComponent(SessionsPageComponent);
        fixture.detectChanges();
        await settle(fixture);
        const sessionCard = card(fixture.nativeElement as HTMLElement, 't-startup');
        expect(sessionCard.textContent).toContain('Waiting for scheduling');
        expect(sessionCard.querySelectorAll('app-icon-button').length).toBeGreaterThanOrEqual(2);
        expect(deleteButton(fixture.nativeElement as HTMLElement, 't-startup').disabled).not.toBe(true);
    });

    it('says an ended session ended with a tag instead of dimming its card', async () => {
        serveThreadLists(mocks.mockHttp, [
            makeThread({id: 't-ended', status: 'ended'}),
            makeThread({id: 't-active', status: 'active'}),
        ]);
        const fixture = TestBed.createComponent(SessionsPageComponent);
        fixture.detectChanges();
        await settle(fixture);
        const host = fixture.nativeElement as HTMLElement;

        const tag = card(host, 't-ended').querySelector('[data-testid="session-ended-tag"]');
        expect(tag).not.toBeNull();
        expect(card(host, 't-active').querySelector('[data-testid="session-ended-tag"]')).toBeNull();
    });

    function containerView(overrides: Record<string, unknown>) {
        return {state: 'suspended', since: '2026-12-06T10:12:00+00:00', idle_expires_at: null,
            reason_code: null, next_retry_at: null, ...overrides};
    }

    it('says on an ended card that the files of its VM were not saved', async () => {
        serveThreadLists(mocks.mockHttp, [
            makeThread({id: 't-lost', status: 'ended', vm_files_not_saved: 'no_snapshot_store'}),
            makeThread({id: 't-ended', status: 'ended'}),
        ]);
        const fixture = TestBed.createComponent(SessionsPageComponent);
        fixture.detectChanges();
        await settle(fixture);
        const host = fixture.nativeElement as HTMLElement;

        const line = card(host, 't-lost').querySelector('[data-testid="session-vm-files-not-saved"]');
        expect(line!.textContent!.trim()).toBe('sessions.vmFilesNotSaved');
        expect(card(host, 't-ended').querySelector('[data-testid="session-vm-files-not-saved"]')).toBeNull();
    });

    it('says an asleep session is asleep with a tag', async () => {
        serveThreadLists(mocks.mockHttp, [
            makeThread({id: 't-asleep', status: 'suspended', container_lifecycle: containerView({state: 'suspended'})}),
            makeThread({id: 't-active', status: 'active'}),
            // A VM Session or an orchestrator without the field.
            makeThread({id: 't-no-view', status: 'suspended', container_lifecycle: null}),
        ]);
        const fixture = TestBed.createComponent(SessionsPageComponent);
        fixture.detectChanges();
        await settle(fixture);
        const host = fixture.nativeElement as HTMLElement;

        const tag = card(host, 't-asleep').querySelector('[data-testid="session-asleep-tag"]');
        expect(tag).not.toBeNull();
        expect(tag!.textContent!.trim()).toBe('sessions.asleepTag');
        expect(card(host, 't-active').querySelector('[data-testid="session-asleep-tag"]')).toBeNull();
        expect(card(host, 't-asleep').querySelector('[data-testid="session-ended-tag"]')).toBeNull();
        // The tag says it; no card line repeats it.
        expect(card(host, 't-asleep').querySelector('[data-testid="session-container-lifecycle"]')).toBeNull();
        // Asleep without a container view: no tag, no line.
        expect(card(host, 't-no-view').querySelector('[data-testid="session-asleep-tag"]')).toBeNull();
        expect(card(host, 't-no-view').querySelector('[data-testid="session-container-lifecycle"]')).toBeNull();
    });

    it("shows a waking or held session's state under its card", async () => {
        serveThreadLists(mocks.mockHttp, [
            makeThread({id: 't-waking', status: 'created',
                container_lifecycle: containerView({state: 'waking', reason_code: 'cluster_refused'})}),
            makeThread({id: 't-held', status: 'suspended',
                container_lifecycle: containerView({state: 'release_held', reason_code: 'release_failed'})}),
            makeThread({id: 't-gone', status: 'created',
                container_lifecycle: containerView({state: 'waking', reason_code: 'volume_missing'})}),
            makeThread({id: 't-waking-creating', status: 'created',
                container_lifecycle: containerView({state: 'waking', reason_code: null}),
                workspace_creation: {stage: 'scheduling', state: 'waiting_capacity',
                    reason_code: 'scheduler_unschedulable', readiness_deadline_at: null, exit_code: null}}),
        ]);
        const fixture = TestBed.createComponent(SessionsPageComponent);
        fixture.detectChanges();
        await settle(fixture);
        const host = fixture.nativeElement as HTMLElement;

        const waking = card(host, 't-waking').querySelector('[data-testid="session-container-lifecycle"]')!;
        expect(waking).not.toBeNull();
        expect(waking.textContent).toContain('jobs.lifecycle.state.waking');
        expect(waking.textContent).toContain('jobs.lifecycle.reason.clusterRefused');
        expect(waking.classList.contains('attention')).toBe(false);

        const held = card(host, 't-held').querySelector('[data-testid="session-container-lifecycle"]')!;
        expect(held).not.toBeNull();
        expect(held.textContent).toContain('jobs.lifecycle.state.release_held');
        expect(held.textContent).toContain('jobs.lifecycle.reason.releaseFailed');
        expect(held.classList.contains('attention')).toBe(true);

        // Nothing starts without its storage: the reason alone.
        const gone = card(host, 't-gone').querySelector('[data-testid="session-container-lifecycle"]')!;
        expect(gone.textContent!.trim()).toBe('jobs.lifecycle.reason.volumeMissing');
        expect(gone.classList.contains('attention')).toBe(true);

        // The creation line wins: one line, and it is the creation's.
        const creating = card(host, 't-waking-creating');
        expect(creating.querySelector('[data-testid="session-container-lifecycle"]')).toBeNull();
        const lines = creating.querySelectorAll('.session-workspace-creation');
        expect(lines).toHaveLength(1);
        expect(lines[0].textContent).toContain('Waiting for scheduling');
        expect(creating.textContent).not.toContain('jobs.lifecycle.state.waking');
    });

    it('says that the files of an ending session are not saved, and lets it be deleted', async () => {
        const ending = {status: 'active', execution_lane: 'pinned', runtime_retirement_pending: true} as const;
        serveThreadLists(mocks.mockHttp, [
            makeThread({...ending, id: 't-unsaved',
                container_lifecycle: containerView({state: 'unsaved', reason_code: 'session_files_not_saved'})}),
            makeThread({...ending, id: 't-ending', container_lifecycle: null}),
        ]);
        const fixture = TestBed.createComponent(SessionsPageComponent);
        fixture.detectChanges();
        await settle(fixture);
        const host = fixture.nativeElement as HTMLElement;
        const mayDelete = (id: string) =>
            !card(host, id).querySelector<HTMLButtonElement>('[aria-label="sessions.tooltip.delete"]')!.disabled;

        const line = card(host, 't-unsaved').querySelector('[data-testid="session-container-lifecycle"]')!;
        expect(line).not.toBeNull();
        expect(line.textContent).toContain('jobs.lifecycle.state.unsaved');
        expect(line.textContent).toContain('jobs.lifecycle.reason.sessionFilesNotSaved');
        expect(line.classList.contains('attention')).toBe(true);
        expect(mayDelete('t-unsaved')).toBe(true);

        expect(card(host, 't-ending').querySelector('[data-testid="session-container-lifecycle"]')).toBeNull();
        expect(mayDelete('t-ending')).toBe(false);
    });

    it('shows the reworded readiness deadline copy on a Session', async () => {
        serveThreadLists(mocks.mockHttp, [makeThread({
            id: 't-deadline', status: 'created',
            workspace_creation: {stage: 'readiness', state: 'attention',
                reason_code: 'readiness_deadline', readiness_deadline_at: null, exit_code: null},
        })]);
        const fixture = TestBed.createComponent(SessionsPageComponent);
        fixture.detectChanges();
        await settle(fixture);
        expect(card(fixture.nativeElement as HTMLElement, 't-deadline').textContent)
            .toContain('The cluster may also have stopped it, for example when it ran out of memory: try a template with more memory.');
    });

    it('keeps Delete enabled as a retry on the ending card, re-sends it on click, and drops the retry on a 200', async () => {
        const live = makeThread({id: 't-del', status: 'active'});
        // What the list reports once the fenced delete has begun retirement.
        const retiring = makeThread({id: 't-del', status: 'active', runtime_retirement_pending: true});
        serveThreadLists(mocks.mockHttp, [live], [retiring]);
        mocks.mockHttp.delete
            .mockReturnValueOnce(throwError(() => new HttpErrorResponse({
                status: 503,
                error: {detail: 'Terminal workspace authority advanced; retry retirement'},
            })))
            .mockReturnValueOnce(of({status: 'ending'}));

        const fixture = TestBed.createComponent(SessionsPageComponent);
        const component = fixture.componentInstance;
        const host = fixture.nativeElement as HTMLElement;
        fixture.detectChanges();
        await settle(fixture);
        expect(deleteButton(host, 't-del').disabled).toBe(false);

        deleteButton(host, 't-del').dispatchEvent(new CustomEvent('clicked'));
        expect(component.confirmDeleteOpen()).toBe(true);
        await component.confirmDelete();
        // The user's reload: the card now shows the pending retirement.
        await component.loadThreads();
        await settle(fixture);

        expect(card(host, 't-del').classList.contains('ending')).toBe(true);
        expect(deleteButton(host, 't-del').disabled).toBe(false);
        expect(deleteButton(host, 't-del').tooltip).toBe('sessions.tooltip.retryDelete');
        expect(deleteButton(host, 't-del').ariaLabel).toBe('sessions.tooltip.retryDelete');
        expect(mocks.mockToast.warning).toHaveBeenCalledWith('errors.sessions.deleteRetryable');
        expect(mocks.mockToast.danger).not.toHaveBeenCalled();

        // The retry re-sends the permanent delete the user already confirmed.
        deleteButton(host, 't-del').dispatchEvent(new CustomEvent('clicked'));
        await settle(fixture);

        expect(component.confirmDeleteOpen()).toBe(false);
        expect(mocks.mockHttp.delete).toHaveBeenCalledTimes(2);
        expect(mocks.mockHttp.delete.mock.calls[1][0]).toContain(
            '/persistent/threads/t-del?permanent=true',
        );
        expect(mocks.mockHttp.delete.mock.calls[1][0]).not.toContain('force=true');
        // A 200 hands the delete to the server; the card is a plain ending
        // card again until the poll sees it gone.
        expect(card(host, 't-del').classList.contains('ending')).toBe(true);
        expect(deleteButton(host, 't-del').disabled).toBe(true);
        expect(deleteButton(host, 't-del').tooltip).toBe('sessions.tooltip.delete');
    });

    it('says why a Delete has not begun, and leaves the card as it is', async () => {
        const message = 'The session was not deleted: it could not be checked whether its VM and its disk are gone.';
        const ended = makeThread({id: 't-vm', status: 'ended'});
        serveThreadLists(mocks.mockHttp, [ended], [ended]);
        mocks.mockHttp.delete.mockReturnValueOnce(throwError(() => new HttpErrorResponse({
            status: 503,
            error: {detail: {code: 'vm_check_failed', message}},
        })));
        const fixture = TestBed.createComponent(SessionsPageComponent);
        const host = fixture.nativeElement as HTMLElement;
        fixture.detectChanges();
        await settle(fixture);

        deleteButton(host, 't-vm').dispatchEvent(new CustomEvent('clicked'));
        await fixture.componentInstance.confirmDelete();
        await settle(fixture);

        expect(mocks.mockToast.warning).toHaveBeenCalledExactlyOnceWith(message);
        expect(deleteButton(host, 't-vm').disabled).toBe(false);
        expect(deleteButton(host, 't-vm').tooltip).toBe('sessions.tooltip.delete');
    });

    it('polls a settled permanent Delete after one 503 until the server removes the card', async () => {
        vi.useFakeTimers();
        let fixture: ComponentFixture<SessionsPageComponent> | undefined;
        try {
            const ended = makeThread({
                id: 't-settled-permanent', status: 'ended', execution_lane: 'stateless',
            });
            // The owner projection keeps this ended row in the public ending
            // state while its admitted permanent cleanup is still settling.
            const projected = makeThread({
                ...ended, runtime_retirement_pending: true,
                retirement_disposition: 'ended', retirement_permanent: true,
            });
            serveThreadLists(mocks.mockHttp, [ended], [projected], []);
            mocks.mockHttp.delete.mockReturnValueOnce(
                throwError(() => new HttpErrorResponse({
                    status: 503,
                    error: {detail: 'Settled workspace permanent cleanup is incomplete'},
                })),
            );

            fixture = TestBed.createComponent(SessionsPageComponent);
            const component = fixture.componentInstance;
            const host = fixture.nativeElement as HTMLElement;
            fixture.detectChanges();
            await vi.advanceTimersByTimeAsync(0);
            fixture.detectChanges();

            deleteButton(host, ended.id).dispatchEvent(new CustomEvent('clicked'));
            expect(component.confirmDeleteOpen()).toBe(true);
            await component.confirmDelete();
            fixture.detectChanges();

            expect(card(host, ended.id).classList.contains('ending')).toBe(true);
            expect(resumeButton(host, ended.id).disabled).toBe(true);
            expect(deleteButton(host, ended.id).disabled).toBe(false);
            expect(deleteButton(host, ended.id).tooltip).toBe('sessions.tooltip.retryDelete');
            expect(vi.getTimerCount()).toBe(1);
            expect(mocks.mockHttp.delete).toHaveBeenCalledTimes(1);

            await vi.advanceTimersByTimeAsync(ENDING_POLL_GAPS_MS[0]);
            fixture.detectChanges();

            expect(card(host, ended.id)).toBeNull();
            expect(vi.getTimerCount()).toBe(0);
            expect(mocks.mockHttp.delete).toHaveBeenCalledTimes(1);
            expect(mocks.mockHttp.post.mock.calls.some(
                (call: any[]) => String(call[0]).includes('/resume'),
            )).toBe(false);
        } finally {
            fixture?.destroy();
            vi.useRealTimers();
        }
    });

    it('retries a fenced force delete as a force delete, and drops the retry once the card leaves ending', async () => {
        const live = makeThread({id: 't-live', status: 'active'});
        const retiring = makeThread({id: 't-live', status: 'active', runtime_retirement_pending: true});
        serveThreadLists(mocks.mockHttp, [live], [retiring]);
        const fenced = () => throwError(() => new HttpErrorResponse({
            status: 503,
            error: {detail: 'Terminal workspace successor authority is not yet safe'},
        }));
        mocks.mockHttp.delete
            .mockReturnValueOnce(throwError(() => new HttpErrorResponse({
                status: 409,
                error: {detail: {code: 'turn_in_flight'}},
            })))
            .mockReturnValueOnce(fenced())
            .mockReturnValueOnce(fenced());

        const fixture = TestBed.createComponent(SessionsPageComponent);
        const component = fixture.componentInstance;
        const host = fixture.nativeElement as HTMLElement;
        fixture.detectChanges();
        await settle(fixture);

        deleteButton(host, 't-live').dispatchEvent(new CustomEvent('clicked'));
        await component.confirmDelete();
        expect(component.confirmForceOpen()).toBe(true);
        await component.confirmForceDelete();
        await component.loadThreads();
        await settle(fixture);

        expect(card(host, 't-live').classList.contains('ending')).toBe(true);
        expect(deleteButton(host, 't-live').disabled).toBe(false);

        // A retry that meets the fence again keeps the retry, and keeps force.
        deleteButton(host, 't-live').dispatchEvent(new CustomEvent('clicked'));
        await settle(fixture);

        expect(component.confirmForceOpen()).toBe(false);
        expect(mocks.mockHttp.delete).toHaveBeenCalledTimes(3);
        expect(mocks.mockHttp.delete.mock.calls[2][0]).toContain(
            '/persistent/threads/t-live?permanent=true&force=true',
        );
        expect(deleteButton(host, 't-live').disabled).toBe(false);
        expect(deleteButton(host, 't-live').tooltip).toBe('sessions.tooltip.retryDelete');

        // The retirement settles: the card leaves `ending`, the retry goes,
        // and Delete is the ordinary confirmed action again.
        serveThreadLists(mocks.mockHttp, [makeThread({id: 't-live', status: 'ended'})]);
        await component.loadThreads();
        await settle(fixture);

        expect(deleteButton(host, 't-live').disabled).toBe(false);
        expect(deleteButton(host, 't-live').tooltip).toBe('sessions.tooltip.delete');
        deleteButton(host, 't-live').dispatchEvent(new CustomEvent('clicked'));
        expect(component.confirmDeleteOpen()).toBe(true);
        expect(mocks.mockHttp.delete).toHaveBeenCalledTimes(3);
    });

    it('drops the retry when a retried delete fails for a reason that is not the fence', async () => {
        const live = makeThread({id: 't-del', status: 'active'});
        const retiring = makeThread({id: 't-del', status: 'active', runtime_retirement_pending: true});
        serveThreadLists(mocks.mockHttp, [live], [retiring]);
        mocks.mockHttp.delete
            .mockReturnValueOnce(throwError(() => new HttpErrorResponse({
                status: 503,
                error: {detail: 'Terminal workspace authority advanced; retry retirement'},
            })))
            .mockReturnValueOnce(throwError(() => new HttpErrorResponse({
                status: 409,
                error: {detail: {code: 'pinned_retirement_conflict'}},
            })));

        const fixture = TestBed.createComponent(SessionsPageComponent);
        const component = fixture.componentInstance;
        const host = fixture.nativeElement as HTMLElement;
        fixture.detectChanges();
        await settle(fixture);

        deleteButton(host, 't-del').dispatchEvent(new CustomEvent('clicked'));
        await component.confirmDelete();
        await component.loadThreads();
        await settle(fixture);
        expect(deleteButton(host, 't-del').disabled).toBe(false);

        deleteButton(host, 't-del').dispatchEvent(new CustomEvent('clicked'));
        await settle(fixture);

        expect(mocks.mockHttp.delete).toHaveBeenCalledTimes(2);
        expect(mocks.mockToast.danger).toHaveBeenCalledOnce();
        expect(component.confirmForceOpen()).toBe(false);
        expect(deleteButton(host, 't-del').disabled).toBe(true);
        expect(deleteButton(host, 't-del').tooltip).toBe('sessions.tooltip.delete');
    });

    // =========================================================================
    // R1 follow-up: a stateless retirement left pending by a fenced End or
    // Delete is finished only by the user's retry. The owner projection says
    // which retry the server accepts: `retirement_permanent` → Delete (the
    // same already-confirmed permanent request), otherwise → Resume. A pinned
    // retirement finishes on the server, so its card is unchanged.
    // =========================================================================

    function resumeButton(host: HTMLElement, id: string): IconButton {
        return [...card(host, id).querySelectorAll('app-icon-button')].find(
            button => (button as IconButton).ariaLabel === 'sessions.tooltip.resume',
        ) as IconButton;
    }

    const statelessPending = (id: string, permanent: boolean) => makeThread({
        id,
        status: 'active',
        execution_lane: 'stateless',
        runtime_retirement_pending: true,
        retirement_disposition: 'ended',
        retirement_permanent: permanent,
    });

    it('offers Delete as the retry on a reloaded stateless permanent-pending card, without a second confirmation', async () => {
        // A fresh page: no in-memory retry was armed in this browser session.
        serveThreadLists(mocks.mockHttp, [statelessPending('t-perm', true)]);
        mocks.mockHttp.delete.mockReturnValueOnce(of({status: 'deleted'}));

        const fixture = TestBed.createComponent(SessionsPageComponent);
        const component = fixture.componentInstance;
        const host = fixture.nativeElement as HTMLElement;
        fixture.detectChanges();
        await settle(fixture);

        expect(card(host, 't-perm').classList.contains('ending')).toBe(true);
        expect(deleteButton(host, 't-perm').disabled).toBe(false);
        expect(deleteButton(host, 't-perm').tooltip).toBe('sessions.tooltip.retryDelete');
        expect(resumeButton(host, 't-perm').disabled).toBe(true);

        deleteButton(host, 't-perm').dispatchEvent(new CustomEvent('clicked'));
        await settle(fixture);

        expect(component.confirmDeleteOpen()).toBe(false);
        expect(mocks.mockHttp.delete).toHaveBeenCalledTimes(1);
        expect(mocks.mockHttp.delete.mock.calls[0][0]).toContain(
            '/persistent/threads/t-perm?permanent=true',
        );
        expect(mocks.mockHttp.delete.mock.calls[0][0]).not.toContain('force=true');
    });

    it('keeps Resume enabled as the retry on a stateless soft-pending card, with Delete still closed', async () => {
        serveThreadLists(mocks.mockHttp, [statelessPending('t-soft', false)]);
        mocks.mockHttp.post.mockReturnValueOnce(of({status: 'created'}));

        const fixture = TestBed.createComponent(SessionsPageComponent);
        const host = fixture.nativeElement as HTMLElement;
        fixture.detectChanges();
        await settle(fixture);

        expect(card(host, 't-soft').classList.contains('ending')).toBe(true);
        expect(resumeButton(host, 't-soft').disabled).toBe(false);
        expect(deleteButton(host, 't-soft').disabled).toBe(true);

        resumeButton(host, 't-soft').dispatchEvent(new CustomEvent('clicked'));
        await settle(fixture);

        expect(mocks.mockHttp.post).toHaveBeenCalledTimes(1);
        expect(mocks.mockHttp.post.mock.calls[0][0]).toContain('/persistent/threads/t-soft/resume');
        expect(mocks.mockRouter.navigate).toHaveBeenCalledWith(['/sessions', 't-soft']);
    });

    // Guard (holds before and after): the server finishes a pinned
    // retirement by itself, so neither Resume nor Delete opens on its card —
    // whatever its permanence.
    it('leaves a pinned ending card with Resume and Delete disabled', async () => {
        serveThreadLists(mocks.mockHttp, [
            makeThread({
                id: 't-pin-soft',
                status: 'active',
                execution_lane: 'pinned',
                runtime_retirement_pending: true,
                retirement_disposition: 'ended',
                retirement_permanent: false,
            }),
            makeThread({
                id: 't-pin-perm',
                status: 'active',
                execution_lane: 'pinned',
                runtime_retirement_pending: true,
                retirement_disposition: 'ended',
                retirement_permanent: true,
            }),
        ]);

        const fixture = TestBed.createComponent(SessionsPageComponent);
        const host = fixture.nativeElement as HTMLElement;
        fixture.detectChanges();
        await settle(fixture);

        for (const id of ['t-pin-soft', 't-pin-perm']) {
            expect(card(host, id).classList.contains('ending')).toBe(true);
            expect(resumeButton(host, id).disabled).toBe(true);
            expect(deleteButton(host, id).disabled).toBe(true);
            expect(deleteButton(host, id).tooltip).toBe('sessions.tooltip.delete');
        }
        fixture.destroy();
    });
});
