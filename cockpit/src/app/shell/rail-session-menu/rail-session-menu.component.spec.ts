import {afterEach, describe, expect, it, vi} from 'vitest';
import {ChangeDetectorRef, Injector, runInInjectionContext, signal} from '@angular/core';
import {DOCUMENT, Location} from '@angular/common';
import {HttpClient} from '@angular/common/http';
import {Router} from '@angular/router';
import {TranslocoService} from '@jsverse/transloco';
import {of, throwError} from 'rxjs';
import {RailSessionMenuComponent, sessionMenuActions} from './rail-session-menu.component';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {PersonalMemoryService} from '../../core/services/personal-memory.service';
import {PersistentChatService} from '../../core/services/persistent-chat.service';
import {SessionListService} from '../../core/services/session-list.service';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {AppToastService} from '../../ui/toast';
import {environment} from '../../core/environment';
import en from '../../../assets/i18n/en.json';
import de from '../../../assets/i18n/de-DE.json';
import type {Thread} from '../../core/models/api.model';

function thread(overrides: Partial<Thread> = {}): Thread {
  return {id: 't1', title: 'Quarterly report', status: 'active', ...overrides} as Thread;
}

/**
 * Builds the component directly with stub providers — no TestBed, matching
 * the sidebar's own spec. The actions are plain methods over the target
 * thread; none of them needs the rendered menu.
 */
function create(
  opts: {
    url?: string;
    connectedThreadId?: string | null;
    personalMemory?: boolean;
    catalog?: unknown;
  } = {},
) {
  const translate = (key: string) =>
    opts.catalog ? (key.split('.').reduce((at: any, part) => at?.[part], opts.catalog) ?? key) : key;
  const http = {
    delete: vi.fn((_url: string): unknown => of({status: 'ended'})),
    post: vi.fn((_url: string, _body: unknown): unknown => of({})),
  };
  const router = {
    url: opts.url ?? '/',
    navigate: vi.fn().mockResolvedValue(true),
    createUrlTree: vi.fn((commands: string[]) => commands),
    serializeUrl: vi.fn((commands: string[]) => commands.join('/')),
  };
  const chat = {
    threadId: signal(opts.connectedThreadId ?? null),
    endSession: vi.fn().mockResolvedValue('done'),
    cloudUploadsLost: signal<unknown[]>([]),
    resumeSession: vi.fn().mockResolvedValue(undefined),
  };
  const sessions = {refresh: vi.fn().mockResolvedValue(undefined), removeLocal: vi.fn()};
  const toast = {success: vi.fn(), info: vi.fn(), warning: vi.fn(), danger: vi.fn()};
  const memory = {requestReview: vi.fn(), reviewStatus: vi.fn()};
  const injector = Injector.create({
    providers: [
      {provide: HttpClient, useValue: http},
      {provide: Router, useValue: router},
      {provide: Location, useValue: {prepareExternalUrl: (path: string) => path}},
      {provide: DOCUMENT, useValue: document},
      {provide: ChangeDetectorRef, useValue: {detectChanges: vi.fn()}},
      {provide: PersistentChatService, useValue: chat},
      {provide: SessionListService, useValue: sessions},
      {provide: AppToastService, useValue: toast},
      opts.catalog
        ? {provide: ErrorMessageService, useFactory: () => new ErrorMessageService(), deps: []}
        : {provide: ErrorMessageService, useValue: {translate: (_e: unknown, key: string) => key}},
      {provide: TranslocoService, useValue: {translate}},
      {
        provide: CapabilitiesService,
        useValue: {personalMemoryAvailable: signal(opts.personalMemory ?? false)},
      },
      {provide: PersonalMemoryService, useValue: memory},
    ],
  });
  const component = runInInjectionContext(injector, () => new RailSessionMenuComponent());
  return {component, http, router, chat, sessions, toast, memory};
}

const busy = (code: string) => throwError(() => ({status: 409, error: {detail: {code}}}));

afterEach(() => vi.restoreAllMocks());

describe('sessionMenuActions', () => {
  it('offers End on a running session', () => {
    expect(sessionMenuActions(thread({status: 'active'}))).toEqual({end: true, resume: false, delete: true});
  });

  it('offers Resume, not End, on an ended session', () => {
    expect(sessionMenuActions(thread({status: 'ended'}))).toEqual({end: false, resume: true, delete: true});
  });

  it('offers nothing while a pinned retirement settles by itself', () => {
    expect(sessionMenuActions(thread({status: 'ending'}))).toEqual({end: false, resume: false, delete: false});
    expect(sessionMenuActions(thread({status: 'active', runtime_retirement_pending: true}))).toEqual({
      end: false,
      resume: false,
      delete: false,
    });
  });

  it('offers Delete while the End of a pinned session waits for its files', () => {
    const t = thread({
      status: 'ending',
      execution_lane: 'pinned',
      runtime_retirement_pending: true,
      container_lifecycle: {state: 'unsaved', reason_code: 'session_files_not_saved'},
    });
    expect(sessionMenuActions(t)).toEqual({end: false, resume: false, delete: true});
  });

  it('offers End again as the retry of a fenced stateless End', () => {
    const t = thread({status: 'ending', execution_lane: 'stateless', runtime_retirement_pending: true});
    expect(sessionMenuActions(t)).toEqual({end: true, resume: false, delete: true});
  });

  it('offers only Delete as the retry of a fenced stateless Delete', () => {
    const t = thread({
      status: 'ending',
      execution_lane: 'stateless',
      runtime_retirement_pending: true,
      retirement_permanent: true,
    });
    expect(sessionMenuActions(t)).toEqual({end: false, resume: false, delete: true});
  });
});

describe('RailSessionMenuComponent', () => {
  describe('End', () => {
    it('ends a session in the background without force', async () => {
      const {component, http, sessions} = create();
      component.target.set(thread());
      await component.end();
      expect(http.delete).toHaveBeenCalledWith(`${environment.apiUrl}/persistent/threads/t1`);
      expect(sessions.refresh).toHaveBeenCalled();
    });

    it('ends the connected session through the chat service', async () => {
      const {component, http, chat} = create({connectedThreadId: 't1'});
      component.target.set(thread());
      await component.end();
      expect(chat.endSession).toHaveBeenCalled();
      expect(http.delete).not.toHaveBeenCalled();
    });

    it('asks before stopping a turn in flight, then forces', async () => {
      const {component, http} = create();
      http.delete.mockReturnValueOnce(busy('turn_in_flight'));
      component.target.set(thread());
      await component.end();
      expect(component.pendingForce()?.action).toBe('end');
      expect(component.forceMessageKey()).toBe('sessions.confirmEndMidTurn');

      await component.confirmForce();
      expect(component.pendingForce()).toBeNull();
      expect(http.delete).toHaveBeenLastCalledWith(`${environment.apiUrl}/persistent/threads/t1?force=true`);
    });

    it('words the stateless busy refusal as its own question', async () => {
      const {component, http} = create();
      http.delete.mockReturnValueOnce(busy('stateless_end_busy'));
      component.target.set(thread());
      await component.end();
      expect(component.forceMessageKey()).toBe('sessions.confirmEndStatelessBusy');
    });

    it('asks about the lost storage when only a message waits for it', async () => {
      const refusal = () => throwError(() => ({
        status: 409,
        error: {detail: {code: 'stateless_end_busy', queue_state: 'queued', pending_input: true}},
      }));
      const {component, http} = create();
      const gone = thread({container_lifecycle: {state: 'waking', reason_code: 'volume_replaced'}});
      http.delete.mockReturnValueOnce(refusal());
      component.target.set(gone);
      await component.end();
      expect(component.forceMessageKey()).toBe('sessions.confirmStorageReplaced');

      http.delete.mockReturnValueOnce(refusal());
      component.requestDelete();
      await component.confirmDelete();
      expect(component.pendingForce()?.action).toBe('delete');
      expect(component.forceMessageKey()).toBe('sessions.confirmStorageReplaced');
    });

    it('names the files that are not uploaded, then the ones a forced End lost', async () => {
      const {component, http, toast} = create();
      const folders = [{folder: 'docs', count: 1, files: ['a.txt']}];
      http.delete.mockReturnValueOnce(
        throwError(() => ({status: 409, error: {detail: {code: 'cloud_uploads_pending', folders}}})),
      );
      component.target.set(thread());
      await component.end();
      expect(component.forceMessageKey()).toBe('sessions.confirmEndUploads');
      expect(component.pendingForce()?.files).toBe('docs/a.txt');
      expect(toast.danger).not.toHaveBeenCalled();

      http.delete.mockReturnValueOnce(of({status: 'ended', lost_uploads: folders}));
      await component.confirmForce();
      expect(http.delete).toHaveBeenLastCalledWith(`${environment.apiUrl}/persistent/threads/t1?force=true`);
      expect(toast.warning).toHaveBeenCalledWith('sessions.uploads.lost', {duration: 0});
    });

    it('says where files are that an End put aside, and not after a Delete', async () => {
      const {component, http, toast} = create();
      const lost_uploads = [{folder: 'docs', count: 1, files: ['a.txt'], kept_in: '~/unsent-cloud-files/docs-1'}];
      http.delete.mockReturnValueOnce(of({status: 'ended', lost_uploads}));
      component.target.set(thread());
      await component.end();
      expect(toast.warning).toHaveBeenLastCalledWith('sessions.uploads.lost. sessions.uploads.keptIn', {duration: 0});

      http.delete.mockReturnValueOnce(of({status: 'deleted', lost_uploads}));
      component.requestDelete();
      await component.confirmDelete();
      expect(toast.warning).toHaveBeenLastCalledWith('sessions.uploads.lost', {duration: 0});
    });

    it('reports the retirement fence as retryable, not as a failure', async () => {
      const {component, http, toast} = create();
      http.delete.mockReturnValueOnce(throwError(() => ({status: 503})));
      component.target.set(thread());
      await component.end();
      expect(toast.warning).toHaveBeenCalledWith('nav.sessionMenu.endRetryable');
      expect(toast.danger).not.toHaveBeenCalled();
    });

    it.each([null, 't1'])('says why an End has not begun (open session: %s)', async (connectedThreadId) => {
      const message = 'The session was not ended: it could not be checked whose disk its VM runs on.';
      const refusal = {status: 503, error: {detail: {code: 'vm_check_failed', message}}};
      const {component, http, chat, toast} = create({connectedThreadId});
      http.delete.mockReturnValueOnce(throwError(() => refusal));
      chat.endSession.mockRejectedValue(refusal);
      component.target.set(thread());
      await component.end();
      expect(toast.warning).toHaveBeenCalledExactlyOnceWith(message);
      expect(toast.danger).not.toHaveBeenCalled();
    });

    it('says that the files of the VM were not saved', async () => {
      const {component, http, toast} = create();
      http.delete.mockReturnValueOnce(of({status: 'ended', vm_files_not_saved: 'no_snapshot_store'}));
      component.target.set(thread());
      await component.end();
      expect(toast.warning).toHaveBeenCalledExactlyOnceWith('sessions.vmFilesNotSaved');
    });
  });

  describe('Delete', () => {
    it('says why a Delete has not begun, and not that the session is shutting down', async () => {
      const message = 'The session was not deleted: it could not be checked whether its VM and its disk are gone.';
      const {component, http, toast} = create();
      http.delete.mockReturnValueOnce(
        throwError(() => ({status: 503, error: {detail: {code: 'vm_check_failed', message}}})),
      );
      component.target.set(thread());
      component.requestDelete();
      await component.confirmDelete();
      expect(toast.warning).toHaveBeenCalledExactlyOnceWith(message);
      expect(toast.danger).not.toHaveBeenCalled();
    });

    it('deletes only after the confirmation', async () => {
      const {component, http, sessions} = create();
      component.target.set(thread());
      component.requestDelete();
      expect(component.pendingDelete()?.id).toBe('t1');
      expect(http.delete).not.toHaveBeenCalled();

      await component.confirmDelete();
      expect(http.delete).toHaveBeenCalledWith(`${environment.apiUrl}/persistent/threads/t1?permanent=true`);
      expect(sessions.removeLocal).toHaveBeenCalledWith('t1');
      expect(component.pendingDelete()).toBeNull();
    });

    it('leaves the deleted session for a new chat when it was on screen', async () => {
      const {component, router} = create({url: '/sessions/t1?tab=files'});
      component.target.set(thread());
      component.requestDelete();
      await component.confirmDelete();
      expect(router.navigate).toHaveBeenCalledWith(['/']);
    });

    it('stays put when another session was on screen', async () => {
      const {component, router} = create({url: '/sessions/t10'});
      component.target.set(thread());
      component.requestDelete();
      await component.confirmDelete();
      expect(router.navigate).not.toHaveBeenCalled();
    });

    it('escalates a busy session to a force confirmation', async () => {
      const {component, http, sessions} = create();
      http.delete.mockReturnValueOnce(busy('turn_in_flight'));
      component.target.set(thread());
      component.requestDelete();
      await component.confirmDelete();
      expect(component.pendingForce()?.action).toBe('delete');
      expect(component.pendingForce()?.more).toEqual([]);
      expect(sessions.removeLocal).not.toHaveBeenCalled();

      await component.confirmForce();
      expect(http.delete).toHaveBeenLastCalledWith(
        `${environment.apiUrl}/persistent/threads/t1?permanent=true&force=true`,
      );
      expect(sessions.removeLocal).toHaveBeenCalledWith('t1');
    });

    it('names the files that the forced Delete of a busy session removes', async () => {
      const {component, http} = create();
      const folders = [{folder: 'team', count: 1, files: ['c.txt'], waits: true}];
      http.delete.mockReturnValueOnce(
        throwError(() => ({status: 409, error: {detail: {code: 'stateless_end_busy', folders}}})),
      );
      component.target.set(thread());
      component.requestDelete();
      await component.confirmDelete();
      expect(component.forceMessageKey()).toBe('sessions.confirmForceDelete');
      expect(component.pendingForce()?.more).toEqual(['sessions.uploads.later', 'sessions.confirmDeleteKeep']);
    });

    it("asks before a Delete that leaves an Officer's jobs running", async () => {
      const {component, http, sessions} = create();
      http.delete.mockReturnValueOnce(of({status: 'in_flight', in_flight_jobs: [{job_id: 'j-1'}]}));
      component.target.set(thread());
      component.requestDelete();
      await component.confirmDelete();
      expect(component.forceMessageKey()).toBeNull();
      expect(component.pendingForce()?.more).toEqual([
        'officerCard.decommission.inFlightWarning',
        'sessions.confirmDeleteAnyway',
      ]);
      expect(sessions.removeLocal).not.toHaveBeenCalled();
    });

    it('asks for files that were put aside in a question of their own', async () => {
      const {component, http, sessions} = create();
      const folders = [{folder: 'old', count: 1, files: ['b.txt'], kept_in: '~/unsent-cloud-files/old-1'}];
      http.delete.mockReturnValueOnce(
        throwError(() => ({status: 409, error: {detail: {code: 'cloud_uploads_pending', folders, stopped: true}}})),
      );
      component.target.set(thread());
      component.requestDelete();
      sessions.refresh.mockClear();
      await component.confirmDelete();
      expect(component.forceMessageKey()).toBeNull();
      expect(component.pendingForce()?.more).toEqual([
        'sessions.confirmDeleteStopped',
        'sessions.confirmDeletePutAside',
        'sessions.confirmDeleteKeepStopped',
        'sessions.confirmDeleteAnyway',
      ]);
      // The Delete has stopped the session: the rail shows it as ended.
      expect(sessions.refresh).toHaveBeenCalledOnce();

      await component.confirmForce();
      expect(http.delete).toHaveBeenLastCalledWith(
        `${environment.apiUrl}/persistent/threads/t1?permanent=true&force=true`,
      );
    });

    it('keeps the row when the delete fails', async () => {
      const {component, http, sessions, toast} = create();
      http.delete.mockReturnValueOnce(throwError(() => ({status: 500})));
      component.target.set(thread());
      component.requestDelete();
      await component.confirmDelete();
      expect(toast.danger).toHaveBeenCalledWith('errors.sessions.deleteFailed');
      expect(sessions.removeLocal).not.toHaveBeenCalled();
      expect(sessions.refresh).toHaveBeenCalled();
    });
  });

  describe('Resume', () => {
    it('resumes an ended session and opens it', async () => {
      const {component, http, router} = create();
      component.target.set(thread({status: 'ended'}));
      await component.resume();
      expect(http.post).toHaveBeenCalledWith(`${environment.apiUrl}/persistent/threads/t1/resume`, {});
      expect(router.navigate).toHaveBeenCalledWith(['/sessions', 't1']);
    });

    it('takes config drift to the chat page, whose Resume card resolves it', async () => {
      const {component, http, router, toast} = create();
      http.post.mockReturnValueOnce(
        throwError(() => ({
          status: 428,
          error: {detail: {code: 'config_drift', drift: [{kind: 'connector', id: 'c1', name: 'Drive'}]}},
        })),
      );
      component.target.set(thread({status: 'ended'}));
      await component.resume();
      expect(toast.info).toHaveBeenCalledWith('sessions.configDrift.attentionNeeded');
      expect(router.navigate).toHaveBeenCalledWith(['/sessions', 't1']);
    });

    it('stays put on any other refusal', async () => {
      const {component, http, router, toast} = create();
      http.post.mockReturnValueOnce(throwError(() => ({status: 500})));
      component.target.set(thread({status: 'ended'}));
      await component.resume();
      expect(toast.danger).toHaveBeenCalledWith('errors.sessions.resumeFailed');
      expect(router.navigate).not.toHaveBeenCalled();
    });

    it.each([
      ['en', en, 'the disk of its VM is still being deleted'],
      ['de-DE', de, 'Die Festplatte ihrer VM wird gerade noch gelöscht'],
    ])('says in %s that the disk of a deleted session still goes', async (_locale, catalog, text) => {
      const {component, http, router, toast} = create({catalog});
      http.post.mockReturnValueOnce(
        throwError(() => ({
          status: 409,
          error: {detail: {code: 'session_disk_being_deleted', message: 'the answer of the server'}},
        })),
      );
      component.target.set(thread({status: 'ended'}));
      await component.resume();
      expect(toast.danger).toHaveBeenCalledWith(expect.stringContaining(text));
      expect(router.navigate).not.toHaveBeenCalled();
    });

    it('resumes the connected session in place', async () => {
      const {component, http, chat} = create({connectedThreadId: 't1'});
      component.target.set(thread({status: 'ended'}));
      await component.resume();
      expect(chat.resumeSession).toHaveBeenCalled();
      expect(http.post).not.toHaveBeenCalled();
    });
  });

  it('asks the row to rename itself', () => {
    const {component} = create();
    const emitted: Thread[] = [];
    component.renameRequested.subscribe((t) => emitted.push(t));
    component.target.set(thread());
    component.rename();
    expect(emitted.map((t) => t.id)).toEqual(['t1']);
  });

  it('opens the session in a new tab', () => {
    const {component} = create();
    const open = vi.spyOn(window, 'open').mockReturnValue(null);
    component.target.set(thread());
    component.openInNewTab();
    expect(open).toHaveBeenCalledWith('/sessions/t1', '_blank', 'noopener');
  });
});


describe('RailSessionMenuComponent Save to memory', () => {
  const pending = {request_id: 'r1', session_id: 't1', state: 'pending' as const};

  it('is offered only where the installation keeps personal memory', () => {
    expect(create().component.memoryAvailable()).toBe(false);
    expect(create({personalMemory: true}).component.memoryAvailable()).toBe(true);
  });

  it('queues a review, waits for it and says what changed', async () => {
    vi.useFakeTimers();
    try {
      const {component, memory, toast} = create({personalMemory: true});
      component.target.set(thread());
      memory.requestReview.mockResolvedValue(pending);
      memory.reviewStatus
        .mockResolvedValueOnce(pending)
        .mockResolvedValueOnce({...pending, state: 'done', result: 'reviewed', added: 2, removed: 1});
      const done = component.saveToMemory();
      await vi.runAllTimersAsync();
      await done;
      expect(memory.requestReview).toHaveBeenCalledWith('t1');
      expect(memory.reviewStatus).toHaveBeenCalledTimes(2);
      expect(toast.info).toHaveBeenCalledWith('nav.sessionMenu.memorySaving');
      expect(toast.success).toHaveBeenCalledWith('nav.sessionMenu.memorySaved');
    } finally {
      vi.useRealTimers();
    }
  });

  it('names the reason of a refusal', async () => {
    const {component, memory, toast} = create({personalMemory: true});
    component.target.set(thread());
    memory.requestReview.mockRejectedValue({status: 409, error: {detail: {code: 'switched_off'}}});
    await component.saveToMemory();
    expect(toast.warning).toHaveBeenCalledWith('nav.sessionMenu.memoryRefused.switched_off');
    expect(memory.reviewStatus).not.toHaveBeenCalled();
  });

  it('says when there was nothing new, and when it failed', async () => {
    const {component, memory, toast} = create({personalMemory: true});
    component.target.set(thread());
    memory.requestReview.mockResolvedValue({...pending, state: 'done', result: 'nothing_new'});
    await component.saveToMemory();
    expect(toast.info).toHaveBeenCalledWith('nav.sessionMenu.memoryNothingNew');
    memory.requestReview.mockResolvedValue({...pending, state: 'dead'});
    await component.saveToMemory();
    expect(toast.danger).toHaveBeenCalledWith('nav.sessionMenu.memoryFailed');
  });
});
