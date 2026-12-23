/**
 * Instant-landing draft sessions (knowledge-base/knowledge/features/instant_landing_session.md):
 * `/` shows an open composer with no thread; the first send creates the
 * session with a reviewed body (title, default project, connector selection) and
 * the queued message rides the outbox into the new thread. The orchestrator
 * resolves all other settings from the owner's defaults — the client sends
 * no model / permission mode / workspace backend.
 */
import {afterEach, beforeEach, describe, expect, it, vi} from 'vitest';
import {signal} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {HttpClient, HttpErrorResponse} from '@angular/common/http';
import {of, Subject, throwError} from 'rxjs';
import {TranslocoService} from '@jsverse/transloco';
import {draftTitleFrom, PersistentChatService} from './persistent-chat.service';
import {ApiService} from './api.service';
import {CapabilitiesService} from './capabilities.service';
import {UserService} from './user.service';
import {IndexedDbService} from './indexed-db.service';
import {NotificationService} from './notification.service';
import {AppToastService} from '../../ui/toast';
import {isUserTurn} from '../models/turn.model';
import {VIEW_AS_OVERRIDE} from '../interceptors/view-as.interceptor';

// --- Minimal transport mocks (mirrors the outbox spec's scaffolding) ---

interface MockEventSource {
    url: string;
    readyState: number;
    close: ReturnType<typeof vi.fn>;
    onopen: ((e: any) => void) | null;
    onmessage: ((e: MessageEvent) => void) | null;
    onerror: ((e: any) => void) | null;
    listeners: Record<string, ((e: any) => void)[]>;
}

function fireSseOpen(es: MockEventSource): void {
    es.readyState = 1;
    es.onopen?.({});
}

function fireSseMessage(es: MockEventSource, frame: Record<string, unknown>, lastEventId = ''): void {
    es.onmessage?.({data: JSON.stringify(frame), lastEventId} as MessageEvent);
}

/** Let queued microtasks + a macrotask boundary drain. */
const flushTick = () => new Promise((r) => setTimeout(r, 0));

const isThreadsCreate = (url: unknown) => String(url).endsWith('/persistent/threads');
const isInput = (url: unknown) => String(url).endsWith('/input');

function createService(opts: {
    projects?: any[];
    /** The user's own sessions; 'fail' refuses the read. */
    sessions?: any[] | 'fail';
    datasourceIds?: string[];
    createFails?: boolean;
    createError?: unknown;
    policyAvailable?: boolean;
    workspaceSources?: {tier: string; template: string};
    /** The preview's `network` block. */
    network?: Record<string, unknown>;
} = {}) {
    const mockHttp: any = {
        get: vi.fn().mockImplementation((url: string) => {
            if (url.includes('/projects')) return of(opts.projects ?? []);
            if (url.endsWith('/persistent/threads') && opts.sessions) {
                return opts.sessions === 'fail'
                    ? throwError(() => new Error('threads unavailable'))
                    : of({threads: opts.sessions});
            }
            if (url.endsWith('/state')) return of({
                thread_id: 't-new', snapshot_source: 'durable_journal',
                event_cursor: {epoch: 1, seq: 0}, replay_cursor: {epoch: 1, seq: 0},
            });
            return of({status: 'active', total_turns: 0, messages: [], total: 0});
        }),
        post: vi.fn().mockImplementation((url: string, body: any) => {
            if (url.endsWith('/persistent/threads/preview')) return of({
                project_ids: body.project_ids ?? [],
                workspace_backend: body.config_override?.workspace?.backend ?? 'virtual',
                ...(opts.workspaceSources
                    ? {workspace_sources: opts.workspaceSources, workspace_template_name: 'container-full'}
                    : {}),
                datasource_ids: body.datasource_ids ?? opts.datasourceIds ?? [],
                ...(opts.network ? {network: opts.network} : {}),
            });
            if (isThreadsCreate(url)) {
                return opts.createFails
                    ? throwError(() => opts.createError ?? new Error('create failed'))
                    : of({thread_id: 't-new'});
            }
            return of(isInput(url) ? {accepted: true} : {});
        }),
        patch: vi.fn().mockReturnValue(of({status: 'updated'})),
        delete: vi.fn().mockReturnValue(of({})),
    };
    const mockApi: any = {
        uploadOneToThread: vi.fn().mockReturnValue(of({kind: 'done', files: []})),
        deleteThreadUpload: vi.fn().mockReturnValue(of(undefined)),
        humanizeUploadError: vi.fn().mockReturnValue('upload failed'),
    };
    const mockCache: any = {
        getThreadCursor: vi.fn().mockResolvedValue(null),
        setThreadCursor: vi.fn().mockResolvedValue(undefined),
        deleteThreadCursor: vi.fn().mockResolvedValue(undefined),
        getThreadMessages: vi.fn().mockResolvedValue([]),
        getNewestCachedCreatedAt: vi.fn().mockResolvedValue(null),
        upsertThreadMessages: vi.fn().mockResolvedValue(undefined),
        clearThreadMessages: vi.fn().mockResolvedValue(undefined),
        getSubmissions: vi.fn().mockResolvedValue(undefined),
        saveSubmissions: vi.fn().mockResolvedValue(undefined),
        clearSubmissions: vi.fn().mockResolvedValue(undefined),
    };
    const mockToast: any = {
        show: vi.fn(), info: vi.fn(), success: vi.fn(), warning: vi.fn(), danger: vi.fn(),
        dismiss: vi.fn(), dismissAll: vi.fn(),
    };

    const sseInstances: MockEventSource[] = [];
    function MockEventSourceCtor(this: any, url: string) {
        const es: MockEventSource = {
            url, readyState: 0, close: vi.fn(),
            onopen: null, onmessage: null, onerror: null, listeners: {},
        };
        (es as any).addEventListener = (name: string, cb: (e: any) => void) => {
            (es.listeners[name] ||= []).push(cb);
        };
        sseInstances.push(es);
        return es as any;
    }
    (MockEventSourceCtor as any).CONNECTING = 0;
    (MockEventSourceCtor as any).OPEN = 1;
    (MockEventSourceCtor as any).CLOSED = 2;
    (globalThis as any).EventSource = MockEventSourceCtor;

    function MockWebSocketCtor(this: any, url: string) {
        return {
            url, readyState: 1, send: vi.fn(), close: vi.fn(),
            onopen: null, onmessage: null, onclose: null, onerror: null,
            addEventListener: vi.fn(), removeEventListener: vi.fn(),
        } as any;
    }
    (MockWebSocketCtor as any).OPEN = 1;
    (MockWebSocketCtor as any).CONNECTING = 0;
    (globalThis as any).WebSocket = MockWebSocketCtor;

    const mockNotifications: any = {
        isConnected: signal(false),
        lifecycleEvent: signal<{thread_id: string; state: string; reason?: string} | null>(null),
        cloudDiffStagedEvent: signal(null),
    };

    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
        providers: [
            {provide: HttpClient, useValue: mockHttp},
            {provide: ApiService, useValue: mockApi},
            {
                provide: CapabilitiesService,
                useValue: {
                    datasourceScopeAutoAttachAvailable: () => opts.policyAvailable ?? true,
                    datasourceScopeAutoAttachAvailability$: of(opts.policyAvailable ?? true),
                },
            },
            {provide: IndexedDbService, useValue: mockCache},
            {provide: AppToastService, useValue: mockToast},
            {provide: NotificationService, useValue: mockNotifications},
            {provide: TranslocoService, useValue: {translate: (k: string) => ({
                'errors.http.5xx': 'Something went wrong on the server.',
                'errors.sessions.createFailed': 'Could not create the session.',
            } as Record<string, string>)[k] ?? k}},
            PersistentChatService,
        ],
    });
    const service = TestBed.inject(PersistentChatService);
    return {service, mockHttp, mockApi, sseInstances};
}

const createPosts = (ctx: {mockHttp: any}) =>
    ctx.mockHttp.post.mock.calls.filter((c: any) => isThreadsCreate(c[0]));
const inputPosts = (ctx: {mockHttp: any}) =>
    ctx.mockHttp.post.mock.calls.filter((c: any) => isInput(c[0]));

describe('draftTitleFrom', () => {
    it('uses the first line, collapsed and trimmed', () => {
        expect(draftTitleFrom('  fix the   login bug\nplease')).toBe('fix the login bug');
    });

    it('falls back for empty input', () => {
        expect(draftTitleFrom('   \n\n')).toBe('Untitled Session');
    });

    it('caps long messages at a word boundary with an ellipsis', () => {
        const long = 'word '.repeat(30).trim();
        const title = draftTitleFrom(long);
        expect(title.length).toBeLessThanOrEqual(61);
        expect(title.endsWith('…')).toBe(true);
    });
});

describe('PersistentChatService — instant-landing draft sessions', () => {
    let originalEs: any;
    let originalWs: any;

    beforeEach(() => {
        originalEs = (globalThis as any).EventSource;
        originalWs = (globalThis as any).WebSocket;
    });

    afterEach(() => {
        (globalThis as any).EventSource = originalEs;
        (globalThis as any).WebSocket = originalWs;
        vi.clearAllMocks();
    });

    it('enterDraftSession opens an empty composable state — nothing created', async () => {
        const ctx = createService();
        ctx.service.enterDraftSession();
        await flushTick();

        expect(ctx.service.isDraftSession()).toBe(true);
        expect(ctx.service.threadId()).toBeNull();
        expect(ctx.service.turns()).toEqual([]);
        expect(createPosts(ctx).length).toBe(0); // landing creates nothing
    });

    it('first send creates the thread with a minimal body and carries the message', async () => {
        const ctx = createService({
            projects: [{id: 'p-def', is_default: true, user_role: 'owner'}, {id: 'p2'}, {id: 'p3'}],
            datasourceIds: ['compatible-auto'],
        });
        ctx.service.enterDraftSession();
        await flushTick();

        await ctx.service.sendMessage('fix the login bug');
        await flushTick();

        const creates = createPosts(ctx);
        expect(creates.length).toBe(1);
        expect(creates[0][1]).toEqual({
            title: 'fix the login bug',
            project_ids: ['p-def'],
            datasource_ids: ['compatible-auto'],
        });
        expect(ctx.mockHttp.post).toHaveBeenCalledWith(
            expect.stringContaining('/persistent/threads/preview'),
            {project_ids: ['p-def'], use_datasource_defaults: true},
        );
        expect(ctx.service.isDraftSession()).toBe(false);
        expect(ctx.service.threadId()).toBe('t-new');
        // The message is queued (not posted) until the session goes ready…
        expect(ctx.service.outbox().map((i) => i.displayContent)).toEqual(['fix the login bug']);
        expect(inputPosts(ctx).length).toBe(0);
        // …and the optimistic bubble survived the create/connect reset.
        expect(ctx.service.turns().filter(isUserTurn).length).toBe(1);

        // Ready → the carried outbox flushes into the new thread.
        fireSseOpen(ctx.sseInstances[0]);
        fireSseMessage(ctx.sseInstances[0], {method: 'ready', params: {}}, '1:1');
        await flushTick();
        expect(inputPosts(ctx).length).toBe(1);
        expect(ctx.service.outbox().length).toBe(0);
    });

    it("previews the work's own connectors while the rollout capability is unavailable", async () => {
        // An omitted selection attaches the personal project's own (My cloud,
        // the owner's outbox) and no other default; the server names them.
        const ctx = createService({
            policyAvailable: false,
            projects: [{id: 'p-def', is_default: true, user_role: 'owner'}],
            datasourceIds: ['my-cloud', 'outbox'],
        });
        ctx.service.enterDraftSession();
        await flushTick();

        expect(ctx.mockHttp.post).toHaveBeenCalledWith(
            expect.stringContaining('/persistent/threads/preview'),
            {project_ids: ['p-def']},
        );
        expect(ctx.service.draftDatasourceIds()).toEqual(['my-cloud', 'outbox']);

        // The create sends the reviewed ids, never an omission.
        await ctx.service.sendMessage('hello');
        await flushTick();
        expect(createPosts(ctx)[0][1]).toEqual({
            title: 'hello',
            project_ids: ['p-def'],
            datasource_ids: ['my-cloud', 'outbox'],
        });
    });

    it("tells the picker a Container is its cloud folders'", async () => {
        // Admission takes a default Session with cloud folders to a Container;
        // without the tier's source the picker said "Default: Virtual".
        const ctx = createService({
            policyAvailable: false,
            projects: [{id: 'p-def', is_default: true, user_role: 'owner'}],
            datasourceIds: ['outbox'],
            workspaceSources: {tier: 'cloud_connectors', template: 'builtin'},
        });
        ctx.service.enterDraftSession();
        await flushTick();

        expect(ctx.service.draftWorkspacePreview()).toEqual({
            backend: 'virtual',
            source: 'default',
            binding: null,
            sources: {tier: 'cloud_connectors', template: 'builtin'},
            template_name: 'container-full',
        });
    });

    it('keeps an explicit empty selection when the user removed every connector', async () => {
        const ctx = createService({
            policyAvailable: false,
            projects: [{id: 'p-def', is_default: true, user_role: 'owner'}],
            datasourceIds: ['my-cloud'],
        });
        ctx.service.enterDraftSession();
        await flushTick();
        ctx.service.setDraftConnectorsEnabled(false);
        await flushTick();

        expect(ctx.mockHttp.post).toHaveBeenLastCalledWith(
            expect.stringContaining('/persistent/threads/preview'),
            {project_ids: ['p-def'], datasource_ids: []},
        );
        expect(ctx.service.draftDatasourceIds()).toEqual([]);
    });

    it("reads the project list self-scoped and never attaches another user's default", async () => {
        const ctx = createService({
            projects: [
                {id: 'p-theirs', is_default: true, user_role: 'editor'},
                {id: 'p-mine', is_default: true, user_role: 'owner'},
            ],
        });
        ctx.service.enterDraftSession();
        await flushTick();

        const [, options] = ctx.mockHttp.get.mock.calls.find(([u]: [string]) => u.includes('/projects'))!;
        expect(options.context.get(VIEW_AS_OVERRIDE)).toBe('mine');
        expect(ctx.mockHttp.post).toHaveBeenCalledWith(
            expect.stringContaining('/persistent/threads/preview'),
            {project_ids: ['p-mine'], use_datasource_defaults: true},
        );

        const only = createService({projects: [{id: 'p-theirs', is_default: true, user_role: 'editor'}]});
        only.service.enterDraftSession();
        await flushTick();
        await only.service.sendMessage('hello');
        await flushTick();
        expect(createPosts(only)[0][1]).not.toHaveProperty('project_ids');
    });

    it("prefers the caller's own default_project_id over a co-owned colleague default", async () => {
        const ctx = createService({
            projects: [
                {id: 'p-colleague', is_default: true, user_role: 'owner'},
                {id: 'p-mine', is_default: true, user_role: 'owner'},
            ],
        });
        TestBed.inject(UserService).currentUser.set({
            id: 'u1', display_name: 'Me', avatar_color: 'x', default_project_id: 'p-mine',
        });
        ctx.service.enterDraftSession();
        await flushTick();

        expect(ctx.mockHttp.post).toHaveBeenCalledWith(
            expect.stringContaining('/persistent/threads/preview'),
            {project_ids: ['p-mine'], use_datasource_defaults: true},
        );
    });

    it('omits project_ids when there is no default project', async () => {
        const ctx = createService({projects: [{id: 'p2'}, {id: 'p3'}]});
        ctx.service.enterDraftSession();
        await flushTick();

        await ctx.service.sendMessage('hello');
        await flushTick();

        expect(createPosts(ctx)[0][1]).toEqual({title: 'hello', datasource_ids: []});
    });

    it('lets the user opt out of reviewed draft defaults', async () => {
        const ctx = createService({datasourceIds: ['auto']});
        ctx.service.enterDraftSession();
        await flushTick();
        expect(ctx.service.draftDatasourceIds()).toEqual(['auto']);

        ctx.service.setDraftConnectorsEnabled(false);
        await flushTick();
        await ctx.service.sendMessage('no credentials');
        await flushTick();

        expect(createPosts(ctx)[0][1]).toEqual({
            title: 'no credentials',
            datasource_ids: [],
        });
    });

    it('a pasted screenshot on the landing page creates the session, then uploads', async () => {
        // Pre-Task-4 this was an unrecoverable dead end: onPaste attaches with
        // no connection guard, sendMessage hit the upload block first,
        // threadId() was null, and it bailed with 'Cannot upload: no active
        // thread' BEFORE _createFromDraftSession — so the composer was stuck
        // with a chip it could neither send nor recover from.
        const ctx = createService();
        ctx.service.enterDraftSession();
        await flushTick();

        const shot = new File(['x'], 'pasted-image.png', {type: 'image/png'});
        ctx.service.addAttachments([{
            id: 'p1', file: shot, name: 'pasted-image.png', size: shot.size,
            mimeType: 'image/png', uploadStatus: 'pending',
        } as any]);

        const ok = await ctx.service.sendMessage('what is this?');
        await flushTick();

        expect(ok).toBe(true);
        expect(ctx.service.attachmentError()).toBeNull();
        expect(createPosts(ctx).length).toBe(1);
        expect(ctx.service.threadId()).toBe('t-new');
        // Composer cleared; the file rides the queued item instead.
        expect(ctx.service.pendingAttachments()).toEqual([]);
        expect(ctx.service.outbox()[0].pendingFiles?.map((f) => f.name)).toEqual([
            'pasted-image.png',
        ]);
        // Still no upload — there is no ready workspace yet.
        expect(ctx.mockApi.uploadOneToThread).not.toHaveBeenCalled();

        // Ready → the upload runs against the thread that now exists, then
        // the message goes out with the hint naming the stored file.
        ctx.mockApi.uploadOneToThread.mockReturnValue(
            of({
                kind: 'done',
                files: [{name: 'pasted-image.png', size: shot.size, mime_type: 'image/png', path: 'uploads/pasted-image.png'}],
            }),
        );
        fireSseOpen(ctx.sseInstances[0]);
        fireSseMessage(ctx.sseInstances[0], {method: 'ready', params: {}}, '1:1');
        await flushTick();

        expect(ctx.mockApi.uploadOneToThread).toHaveBeenCalledWith('t-new', shot);
        expect(inputPosts(ctx).length).toBe(1);
        expect(inputPosts(ctx)[0][1].content).toBe(
            'what is this?\n\n[Attached files in uploads/: pasted-image.png]',
        );
        expect(ctx.service.outbox().length).toBe(0);
    });

    it('sends the first message once its upload lands, though the runtime installed meanwhile', async () => {
        // /connection reports ready and names the runtime in one response.
        // Readiness starts the flush before that generation is installed, so
        // the flush begins with none; a file then keeps it awaiting while the
        // generation lands. That is this connect's first runtime, not a switch.
        const ctx = createService();
        const getDefault = ctx.mockHttp.get.getMockImplementation();
        ctx.mockHttp.get.mockImplementation((url: string) => url.endsWith('/connection')
            ? of({
                state: 'ready', control_socket: 'none', ws_url: null, token: null, expires_at: null,
                pinned_runtime_generation_contract: 1,
                session_runtime_generation: '7f1d2c3b-4a5e-4f60-8a7b-9c0d1e2f3a4b',
                controls: {}, queue: null,
            })
            : getDefault(url));
        const upload = new Subject<any>();
        ctx.mockApi.uploadOneToThread.mockReturnValue(upload);
        ctx.service.enterDraftSession();
        await flushTick();

        const doc = new File(['pdf'], 'notes.pdf', {type: 'application/pdf'});
        ctx.service.addAttachments([{
            id: 'p1', file: doc, name: 'notes.pdf', size: doc.size,
            mimeType: 'application/pdf', uploadStatus: 'pending',
        } as any]);
        await ctx.service.sendMessage('summarize this');
        await flushTick();
        fireSseOpen(ctx.sseInstances[0]);
        await flushTick();

        expect(ctx.service.sessionReady()).toBe(true);
        expect(ctx.mockApi.uploadOneToThread).toHaveBeenCalledWith('t-new', doc);
        expect(inputPosts(ctx).length).toBe(0);

        upload.next({
            kind: 'done',
            files: [{name: 'notes.pdf', size: doc.size, mime_type: 'application/pdf', path: 'uploads/notes.pdf'}],
        });
        upload.complete();
        await flushTick();

        expect(ctx.service.outboxStalled()).toBe(false);
        expect(inputPosts(ctx).map((c: any) => c[1].content)).toEqual([
            'summarize this\n\n[Attached files in uploads/: notes.pdf]',
        ]);
        expect(ctx.service.outbox().length).toBe(0);
    });

    it('still holds a send whose upload outlives the runtime it began under', async () => {
        const ctx = createService();
        const getDefault = ctx.mockHttp.get.getMockImplementation();
        ctx.mockHttp.get.mockImplementation((url: string) => url.endsWith('/connection')
            ? of({
                state: 'ready', control_socket: 'none', ws_url: null, token: null, expires_at: null,
                pinned_runtime_generation_contract: 1,
                session_runtime_generation: '7f1d2c3b-4a5e-4f60-8a7b-9c0d1e2f3a4b',
                controls: {}, queue: null,
            })
            : getDefault(url));
        ctx.service.enterDraftSession();
        await flushTick();
        await ctx.service.sendMessage('hello');
        await flushTick();
        fireSseOpen(ctx.sseInstances[0]);
        await flushTick();
        expect(inputPosts(ctx).length).toBe(1);

        // The second send starts its flush under the installed G1…
        const upload = new Subject<any>();
        ctx.mockApi.uploadOneToThread.mockReturnValue(upload);
        const doc = new File(['pdf'], 'notes.pdf', {type: 'application/pdf'});
        ctx.service.addAttachments([{
            id: 'p2', file: doc, name: 'notes.pdf', size: doc.size,
            mimeType: 'application/pdf', uploadStatus: 'pending',
        } as any]);
        await ctx.service.sendMessage('and this');
        await flushTick();

        // …and a successor runtime replaces it before the bytes land.
        (ctx.service as any).sessionRuntimeGeneration = '0a1b2c3d-4e5f-4a6b-8c7d-8e9f0a1b2c3d';
        upload.next({
            kind: 'done',
            files: [{name: 'notes.pdf', size: doc.size, mime_type: 'application/pdf', path: 'uploads/notes.pdf'}],
        });
        upload.complete();
        await flushTick();

        expect(inputPosts(ctx).length).toBe(1);
        expect(ctx.service.outboxStalled()).toBe(true);
        expect(ctx.service.outbox().map((i) => i.displayContent)).toEqual(['and this']);
    });

    it('a second send while the create is in flight queues without a second create', async () => {
        const ctx = createService();
        ctx.service.enterDraftSession();
        await flushTick();

        await ctx.service.sendMessage('one');
        await ctx.service.sendMessage('two');
        await flushTick();

        expect(createPosts(ctx).length).toBe(1);
        expect(ctx.service.outbox().map((i) => i.displayContent)).toEqual(['one', 'two']);
    });

    it('re-enters draft (outbox intact) when the create fails, so send retries it', async () => {
        const ctx = createService({createFails: true});
        ctx.service.enterDraftSession();
        await flushTick();

        await ctx.service.sendMessage('hello');
        await flushTick();

        expect(ctx.service.isDraftSession()).toBe(true);
        expect(ctx.service.outbox().map((i) => i.displayContent)).toEqual(['hello']);
        // The optimistic bubble was re-shown on the error state.
        expect(ctx.service.turns().filter(isUserTurn).length).toBe(1);
    });

    it('shows a 400 refusal and retries the retained message once after changing workspace', async () => {
        const detail = 'Connectors that need a shell (repositories, credential and generic '
            + 'environments, SSH keys) require a sandbox or VM workspace';
        const opts = {createFails: true, createError: new HttpErrorResponse({status: 400, error: {detail}})};
        const ctx = createService(opts);
        ctx.service.enterDraftSession();
        await flushTick();
        await ctx.service.sendMessage('inspect my repository');
        await flushTick();
        expect(ctx.service.error()).toBe(detail);
        expect(ctx.service.threadId()).toBeNull();

        ctx.service.setDraftWorkspaceChoice({kind: 'ref', ref: {name: 'container-minimal', scope: {kind: 'Catalog', name: 'shared'}}, backend: 'sandbox', label: 'container-minimal'});
        await flushTick();
        expect(ctx.mockHttp.post).toHaveBeenCalledWith(
            expect.stringContaining('/persistent/threads/preview'),
            {workspace: {template: {ref: {name: 'container-minimal', scope: {kind: 'Catalog', name: 'shared'}}}}, use_datasource_defaults: true},
        );
        opts.createFails = false;
        await Promise.all([ctx.service.retryDraftSession(), ctx.service.retryDraftSession()]);
        expect(createPosts(ctx)).toHaveLength(2); // one refusal, one successful creation
        expect(createPosts(ctx)[1][1]).toMatchObject({workspace: {template: {ref: {name: 'container-minimal', scope: {kind: 'Catalog', name: 'shared'}}}}});
        expect(ctx.service.error()).toBeNull();
        expect(ctx.service.outbox().map(i => i.displayContent)).toEqual(['inspect my repository']);
        fireSseOpen(ctx.sseInstances[0]);
        fireSseMessage(ctx.sseInstances[0], {method: 'ready', params: {}}, '1:1');
        await flushTick();
        expect(inputPosts(ctx)).toHaveLength(1);
        expect(ctx.service.outbox()).toEqual([]);
        await ctx.service.retryDraftSession();
        expect(createPosts(ctx)).toHaveLength(2);
    });

    it('retains attachment bytes and message identity when retrying without connectors', async () => {
        const opts = {createFails: true, datasourceIds: ['auto']};
        const ctx = createService(opts);
        ctx.service.enterDraftSession();
        await flushTick();
        const file = new File(['image'], 'shot.png', {type: 'image/png'});
        ctx.service.addAttachments([{id: 'shot', file, name: file.name, size: file.size, mimeType: file.type}]);
        await ctx.service.sendMessage('look at this');
        await flushTick();
        const queued = ctx.service.outbox()[0];
        ctx.service.setDraftConnectorsEnabled(false);
        await flushTick();
        opts.createFails = false;
        await ctx.service.retryDraftSession();
        expect(ctx.service.outbox()[0].localId).toBe(queued.localId);
        expect(ctx.service.outbox()[0].pendingFiles?.[0].file).toBe(file);
        expect(createPosts(ctx)[1][1].datasource_ids).toEqual([]);
        fireSseOpen(ctx.sseInstances[0]);
        fireSseMessage(ctx.sseInstances[0], {method: 'ready', params: {}}, '1:1');
        await flushTick();
        expect(ctx.mockApi.uploadOneToThread).toHaveBeenCalledTimes(1);
        expect(inputPosts(ctx)).toHaveLength(1);
    });

    it('does not expose internal 500 response details', async () => {
        const ctx = createService({createFails: true, createError: new HttpErrorResponse({
            status: 500, error: {detail: 'private internal exception'},
        })});
        ctx.service.enterDraftSession();
        await flushTick();
        await ctx.service.sendMessage('hello');
        await flushTick();
        expect(ctx.service.error()).not.toContain('private internal exception');
        expect(ctx.service.error()).toBeTruthy();
    });

    it('fails closed while preview is unavailable, then allows a retry', async () => {
        const ctx = createService();
        const post = ctx.mockHttp.post.getMockImplementation();
        ctx.mockHttp.post.mockImplementation(() => throwError(() => new HttpErrorResponse({
            status: 403, error: {detail: 'Project access changed'},
        })));
        ctx.service.enterDraftSession();
        await flushTick();
        // Stated once, on the landing's line with Retry above the input (D18),
        // with the server's reason; not also in the dismissable banner.
        expect(ctx.service.draftDefaultsErrorText()).toBe('Project access changed');
        expect(ctx.service.error()).toBeNull();
        expect(ctx.service.draftDefaultsError()).toBe(true);
        expect(await ctx.service.sendMessage('hello')).toBe(false);
        expect(ctx.service.outbox()).toEqual([]);
        expect(createPosts(ctx)).toEqual([]);
        ctx.mockHttp.post.mockImplementation(post);
        await ctx.service.retryDraftDefaults();
        expect(ctx.service.draftDefaultsErrorText()).toBeNull();
        expect(await ctx.service.sendMessage('hello')).toBe(true);
        await flushTick();
        expect(createPosts(ctx)).toHaveLength(1);
    });

    it("keeps the banner's reason for a refused start's recovery card, whose own control has none", async () => {
        const opts = {createFails: true};
        const ctx = createService(opts);
        ctx.service.enterDraftSession();
        await flushTick();
        await ctx.service.sendMessage('hello');
        await flushTick();
        expect(ctx.service.outbox()).toHaveLength(1);
        const post = ctx.mockHttp.post.getMockImplementation();
        ctx.mockHttp.post.mockImplementation((url: string, ...rest: unknown[]) =>
            url.includes('/persistent/threads/preview')
                ? throwError(() => new HttpErrorResponse({status: 403, error: {detail: 'Project access changed'}}))
                : post!(url, ...rest));

        ctx.service.setDraftWorkspaceChoice({kind: 'inline', spec: {backend: 'vm'}});
        await flushTick();

        expect(ctx.service.draftDefaultsError()).toBe(true);
        expect(ctx.service.draftDefaultsErrorText()).toBe('Project access changed');
        expect(ctx.service.error()).toBe('Project access changed');
    });

    it('ignores a stale preview after a workspace change', async () => {
        const ctx = createService();
        const oldPreview = new Subject<any>();
        const newPreview = new Subject<any>();
        ctx.mockHttp.post.mockReturnValueOnce(oldPreview).mockReturnValueOnce(newPreview);
        ctx.service.enterDraftSession();
        await flushTick();
        ctx.service.setDraftWorkspaceChoice({kind: 'ref', ref: {name: 'container-minimal', scope: {kind: 'Catalog', name: 'shared'}}, backend: 'sandbox', label: 'container-minimal'});
        await flushTick();
        newPreview.next({project_ids: [], workspace_backend: 'sandbox', datasource_ids: ['repo']});
        await flushTick();
        oldPreview.next({project_ids: [], workspace_backend: 'virtual', datasource_ids: []});
        await flushTick();
        expect(ctx.service.draftDatasourceIds()).toEqual(['repo']);
        expect(ctx.service.draftDefaultsLoading()).toBe(false);
    });

    it('flags a VM create from the picked tier', async () => {
        const ctx = createService();
        ctx.service.enterDraftSession();
        await flushTick();
        ctx.service.setDraftWorkspaceChoice({kind: 'inline', spec: {backend: 'vm'}});
        await flushTick();
        await ctx.service.sendMessage('hello');
        await flushTick();
        expect(createPosts(ctx)).toHaveLength(1);
        expect(ctx.service.isVmSession()).toBe(true);
    });

    describe('the project a draft opens in', () => {
        const personal = {id: 'p-mine', name: "Me's Project", is_default: true, user_role: 'owner', status: 'active'};
        const hotel = {id: 'p-hotel', name: 'Hotel Lindenhafen', is_default: false, user_role: 'editor', status: 'active'};
        const lab = {id: 'p-lab', name: 'Lab', is_default: false, user_role: 'owner', status: 'active'};
        const inHotel = {id: 't1', user_id: 'u1', project_id: 'p-hotel', last_activity: '2026-12-02T10:00:00Z'};

        async function enter(opts: Parameters<typeof createService>[0], named?: string) {
            const ctx = createService(opts);
            TestBed.inject(UserService).currentUser.set({
                id: 'u1', display_name: 'Me', avatar_color: 'x', default_project_id: 'p-mine',
            });
            ctx.service.enterDraftSession(named);
            await flushTick();
            return ctx;
        }
        const previews = (ctx: ReturnType<typeof createService>) =>
            ctx.mockHttp.post.mock.calls.filter((c: any) => String(c[0]).endsWith('/preview')).map((c: any) => c[1]);

        it('is the one the user last had a Session in, and the thread is created there', async () => {
            const ctx = await enter({projects: [personal, hotel, lab], sessions: [inHotel]});
            expect(ctx.service.draftProjectId()).toBe('p-hotel');
            expect(ctx.service.draftProjects().map((p) => p.id)).toEqual(['p-mine', 'p-hotel', 'p-lab']);

            await ctx.service.sendMessage('hello');
            await flushTick();
            expect(createPosts(ctx)[0][1]).toMatchObject({project_ids: ['p-hotel']});
        });

        it('reads the sessions self-scoped, so an administrator gets their own', async () => {
            const ctx = await enter({projects: [personal], sessions: []});
            const read = ctx.mockHttp.get.mock.calls.find((c: any) => String(c[0]).endsWith('/persistent/threads'));
            expect(read[1].context.get(VIEW_AS_OVERRIDE)).toBe('mine');
        });

        it('is the project the page names, before the last one', async () => {
            const ctx = await enter({projects: [personal, hotel, lab], sessions: [inHotel]}, 'p-lab');
            expect(ctx.service.draftProjectId()).toBe('p-lab');
        });

        it('is the last one when the page names one the user cannot use', async () => {
            const ctx = await enter({projects: [personal, hotel, lab], sessions: [inHotel]}, 'p-archived');
            expect(ctx.service.draftProjectId()).toBe('p-hotel');
            expect(ctx.service.draftDefaultsError()).toBe(false);
        });

        it('still opens when the sessions cannot be read', async () => {
            const ctx = await enter({projects: [personal, hotel, lab], sessions: 'fail'});
            expect(ctx.service.draftProjectId()).toBe('p-mine');
            expect(ctx.service.draftDefaultsError()).toBe(false);
        });

        it('follows the choice on the landing, and a later retry keeps it', async () => {
            const ctx = await enter({projects: [personal, hotel, lab], sessions: [inHotel]});
            ctx.service.setDraftWorkspaceChoice({
                kind: 'ref', ref: {name: 'big', scope: {kind: 'Project', name: 'p-hotel'}}, backend: 'sandbox', label: 'big',
            });
            await flushTick();

            ctx.service.setDraftProject('p-lab');
            expect(ctx.service.draftProjectId()).toBe('p-lab');
            await flushTick();
            // The other project's own template does not come along.
            expect(ctx.service.draftWorkspaceChoice()).toEqual({kind: 'default'});
            expect(previews(ctx).at(-1)).toEqual({project_ids: ['p-lab'], use_datasource_defaults: true});

            await ctx.service.retryDraftDefaults();
            expect(ctx.service.draftProjectId()).toBe('p-lab');
            await ctx.service.sendMessage('hello');
            await flushTick();
            expect(createPosts(ctx)[0][1]).toMatchObject({project_ids: ['p-lab']});
        });

        it('starts over on the next landing', async () => {
            const ctx = await enter({projects: [personal, hotel, lab], sessions: [inHotel]});
            ctx.service.setDraftProject('p-lab');
            await flushTick();
            ctx.service.enterDraftSession();
            await flushTick();
            expect(ctx.service.draftProjectId()).toBe('p-hotel');
        });
    });

    describe('network', () => {
        const NETWORK = {
            effective: {tier: 'internet-only', source: 'installation'},
            installation: 'internet-only',
            choices: [{tier: 'no-internet', allowed: true}, {tier: 'internet-only', allowed: true}],
        };

        it("keeps the preview's network for the picker and sends no network_tier without a choice", async () => {
            const ctx = createService({network: NETWORK});
            ctx.service.enterDraftSession();
            await flushTick();
            expect(ctx.service.draftNetworkPreview()).toEqual(NETWORK);
            expect(ctx.service.draftNetworkTier()).toBeNull();

            await ctx.service.sendMessage('hello');
            await flushTick();
            expect(createPosts(ctx)[0][1]).not.toHaveProperty('network_tier');
        });

        it('creates with the chosen network, which starts no preview of its own', async () => {
            const ctx = createService({network: NETWORK});
            ctx.service.enterDraftSession();
            await flushTick();
            const previews = () => ctx.mockHttp.post.mock.calls.filter((c: any) => String(c[0]).endsWith('/preview')).length;
            const before = previews();

            ctx.service.setDraftNetworkTier('no-internet');
            await flushTick();
            expect(previews()).toBe(before);

            await ctx.service.sendMessage('work offline');
            await flushTick();
            expect(createPosts(ctx)[0][1]).toMatchObject({network_tier: 'no-internet'});
        });

        it('a new landing forgets the previous choice and preview', async () => {
            const ctx = createService({network: NETWORK});
            ctx.service.enterDraftSession();
            await flushTick();
            ctx.service.setDraftNetworkTier('no-internet');
            ctx.mockHttp.post.mockImplementation(() => new Subject());

            ctx.service.enterDraftSession();

            expect(ctx.service.draftNetworkTier()).toBeNull();
            expect(ctx.service.draftNetworkPreview()).toBeNull();
        });
    });

    it('connecting to a real thread leaves draft mode', async () => {
        const ctx = createService();
        ctx.service.enterDraftSession();
        await flushTick();

        await ctx.service.connect('t-existing');
        expect(ctx.service.isDraftSession()).toBe(false);
    });
});
