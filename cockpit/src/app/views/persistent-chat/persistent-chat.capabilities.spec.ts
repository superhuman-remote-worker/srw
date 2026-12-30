import {CommonModule} from '@angular/common';
import {HttpClient} from '@angular/common/http';
import {CUSTOM_ELEMENTS_SCHEMA, Pipe, signal, ɵresolveComponentResources} from '@angular/core';
import {TestBed} from '@angular/core/testing';
import {FormsModule} from '@angular/forms';
import {By} from '@angular/platform-browser';
import {Router} from '@angular/router';
import {TranslocoService} from '@jsverse/transloco';
import {Observable, of, Subject} from 'rxjs';
import {beforeAll, beforeEach, describe, expect, it, vi} from 'vitest';
import {environment} from '../../core/environment';
import {WorkspaceLifecycleView} from '../../core/models/api.model';
import {ApiService} from '../../core/services/api.service';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {PersistentChatService} from '../../core/services/persistent-chat.service';
import {ChatPreferencesService} from '../../core/services/chat-preferences.service';
import {DeviceCapabilitiesService} from '../../core/services/device-capabilities.service';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {FileHandlingService} from '../../core/services/file-handling.service';
import {I18nService} from '../../core/services/i18n.service';
import {SessionFollowupsComponent} from './session-followups.component';
import {SettingsService} from '../../core/services/settings.service';
import {ModelService} from '../../core/services/model.service';
import {SessionListService} from '../../core/services/session-list.service';
import {ViewportService} from '../../core/services/viewport.service';
import {VoiceCapabilitiesService} from '../../core/services/voice-capabilities.service';
import {VoiceRecordingService} from '../../core/services/voice-recording.service';
import {AppMenuComponent} from '../../ui/menu/menu.component';
import {AppMenuItemComponent} from '../../ui/menu/menu-item.component';
import {AppToastService} from '../../ui/toast';
import {
  LANDING_DRAFT_ID, loadDraft, moveLandingDraft, PersistentChatComponent, QUEUE_BUSY_AFTER_MS,
  saveDraft,
} from './persistent-chat.component';

@Pipe({name: 'transloco', standalone: true})
class TestTranslocoPipe { transform(key: string): string { return key; } }

// An idle, connected session. Explicit neutral state keeps the real template,
// effects and capability service under test; unrelated child controls are shallow.
function sessionState() {
  const state: Record<string, unknown> = {};
  const workspaceLifecycle = signal<WorkspaceLifecycleView | null>(null);
  for (const key of ['isStartingSession', 'isDraftSession', 'isOfficerThread', 'isParked',
    'isResuming', 'isCreating', 'isAwaitingTurn', 'isStreaming', 'isInterrupting', 'isVmSession',
    'hasOlderTurns', 'cloudDiffPanelOpen', 'cloudSyncDegraded', 'protectedCloud',
    'workspaceUpgradeInProgress', 'continueAfterUpgrade', 'rewindInFlight', 'rewindOutcomeUnknown',
    'rewindPreviewLoading', 'rewindModeAvailable', 'summarizeAvailable', 'outboxStalled',
    'draftDefaultsLoading', 'reconnectGaveUp', 'endRetryAvailable', 'cloudFoldersAgentOutdated',
    'cloudFoldersProtected', 'workspaceUpgradeFailed', 'vmFilesNotSaved']) state[key] = signal(false);
  for (const key of ['turns', 'visibleTurns', 'pendingAttachments', 'pendingPermissions',
    'pendingQuestions', 'tasks',
    'outbox', 'draftDatasourceIds', 'runningTools', 'cloudFolderProblems',
    'cloudFolders', 'cloudUploadsLost', 'cloudFilesPutAside']) state[key] = signal([]);
  for (const key of ['turnClock', 'currentStreamingTurn', 'compaction', 'rewindPrefill', 'rewindPreview', 'pendingWorkspaceOffer',
    'currentUsage', 'queueState', 'verifiedProjectFolder', 'cloudSessionUrl', 'ncSessionFolder',
    'cloudDiffProbe', 'cloudStagedAt', 'attachmentError', 'error', 'endedAt', 'draftDefaultsError',
    'draftDefaultsErrorText', 'workspaceCreation', 'workspaceUpgradeProgress', 'containerLifecycle']) state[key] = signal(null);
  const submissions = {
    queued: signal([]), steerEnabled: signal(false), stagesQueue: signal(false), canSteer: vi.fn(() => false),
  };
  return {...state, submissions, conversationRevision: signal(0), outboxIds: signal(new Set<string>()),
    isConnected: signal(true), sessionReady: signal(true), threadId: signal('test-thread'),
    threadStatus: signal('active'), sessionTitle: signal('Test session'),
    sessionMemory: signal<{memory: {id: string; name: string; deleted: boolean}; projectId: string | null} | null>(null),
    connectionState: signal('connected'),
    modelName: signal('Test model'), permissionMode: signal('read_only'), narrationMode: signal('off'),
    questionUi: signal({}),
    workspaceUpgradeFailureText: () => '',
    startupPhase: signal('ready'), controlTransport: signal('websocket'), citationsByCid: signal(new Map()), citationFocus: signal(null),
    awaitingElapsedMs: signal(0), awaitingNoticeElapsedMs: signal(0),
    reconnectAttempt: signal(0), agentSilenceSeconds: signal(0), cloudChangesCount: signal(0),
    sshHandle: signal('test-thread'), resetWindow: vi.fn(), refreshPendingRewindReceipt: vi.fn(),
    // The real service answers per command from /connection; here only
    // /rewind is session-dependent, through the same signal the tests flip.
    slashCommandAvailable: (command: string) =>
      command !== '/rewind' || (state['rewindModeAvailable'] as () => boolean)(),
    workspaceLifecycle,
    // These fixtures keep one current view; accept its IDE response and retain
    // any lifecycle projection, including when the response omits that field.
    captureWorkspaceLifecycleUpdate: (_threadId: string) => (view: WorkspaceLifecycleView | null | undefined) => {
      if (view) workspaceLifecycle.set(view);
      return true;
    },
  };
}

/** Mount the real chat component over a stubbed service `chat`. `withMenu`
 *  renders the real header menu; left shallow, its unpopulated JIT view query
 *  cannot throw on destroy (see the panelRef note below). `before` runs ahead
 *  of the first render, for a signal input this pipeline cannot bind. */
async function mountChat(
  chat: ReturnType<typeof sessionState>, api: Record<string, unknown>, withMenu = true,
  before?: (component: PersistentChatComponent) => void, toast: Record<string, unknown> = {},
) {
  TestBed.resetTestingModule();
  TestBed.configureTestingModule({imports: [PersistentChatComponent], providers: [
    {provide: PersistentChatService, useValue: chat},
    {provide: ApiService, useValue: api},
    {provide: HttpClient, useValue: {get: () => of([])}},
    {provide: TranslocoService, useValue: {translate: (key: string) => key}},
    {provide: I18nService, useValue: {activeLang: signal('en')}},
    {provide: ViewportService, useValue: {isMobile: signal(false)}},
    {provide: ChatPreferencesService, useValue: {
      readingWidth: signal('comfortable'), textSize: signal('medium'), officerLensFolded: signal(false),
      showTurnActivity: signal(true), stopRingMotion: signal('system'),
      toolCallsExpanded: signal(false), reasoningExpanded: signal(true),
    }},
    {provide: DeviceCapabilitiesService, useValue: {getCapabilities: () => of({hasCamera: false, hasAudioInput: false, isMobile: false})}},
    {provide: VoiceRecordingService, useValue: {
      getRecordingState: () => of({isRecording: false, duration: 0}),
      isStarting: () => false,
      attachVisualizer: vi.fn(),
      detachVisualizer: vi.fn(),
    }},
    {provide: VoiceCapabilitiesService, useValue: {canTranscribe: signal(false)}},
    ...[FileHandlingService, Router, ErrorMessageService, SessionListService].map(provide => ({provide, useValue: {}})),
    {provide: AppToastService, useValue: toast},
    CapabilitiesService,
  ]});
  TestBed.overrideComponent(PersistentChatComponent, {set: {
    styles: [], styleUrls: [],
    imports: [CommonModule, FormsModule, TestTranslocoPipe, ...(withMenu ? [AppMenuComponent, AppMenuItemComponent] : [])],
    schemas: [CUSTOM_ELEMENTS_SCHEMA],
  }});
  const fixture = TestBed.createComponent(PersistentChatComponent);
  // JIT does not populate signal view queries. Resolve the actual rendered
  // elements so after-render observers also work when a test switches threads.
  for (const [query, selector] of [
    ['messagesInner', '.messages-inner'], ['chatHeaderEl', '.chat-header'],
    ['headerActionsEl', '.header-right'],
  ]) Object.defineProperty(fixture.componentInstance, query, {
    value: () => ({nativeElement: fixture.nativeElement.querySelector(selector)}),
  });
  before?.(fixture.componentInstance);
  fixture.detectChanges();
  await fixture.whenStable();
  fixture.detectChanges();
  return fixture;
}

describe('single-origin session capabilities', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  it.each([false, true])('retains browser IDE while external setup follows the deployment flag (%s)', async (enabled) => {
    const previous = environment.externalClientsEnabled;
    environment.externalClientsEnabled = enabled;
    const ide = {
      status: 'active',
      code_server_url: 'https://localhost:8443/p/test-thread/ide/',
      gitea_url: 'https://localhost:8443/git/test/repo',
    };
    const api = {
      getThreadIdeStatus: vi.fn(() => of(ide)),
      getMyCapabilities: () => of(null),
      getSshHostKeys: vi.fn(() => of({hostname: 'ssh.example.test', host_keys: [{fingerprint: 'test', key_type: 'ssh-ed25519', public_key: 'test'}]})),
    };
    try {
      const fixture = await mountChat(sessionState(), api);

      const menuDebug = fixture.debugElement.query(By.directive(AppMenuComponent));
      const menu = menuDebug.componentInstance as AppMenuComponent;
      const panel = menuDebug.nativeElement.querySelector('.app-menu__panel') as HTMLElement;
      // Angular's JIT test compiler does not populate the signal view query for
      // this standalone child. Keep the real AppMenu template, projection and
      // open behavior under test while supplying its actual rendered panel.
      Object.defineProperty(menu, 'panelRef', {value: () => ({nativeElement: panel})});
      menu.open(document.createElement('button'));
      fixture.detectChanges();

      const menuText = [...panel.querySelectorAll('app-menu-item')]
        .map((node: any) => node.textContent.trim());
      expect(menuText).toContain('chat.header.gitButton');
      expect(menuText).toContain('chat.header.ideButton');
      expect(menuText.includes('chat.header.sshButton')).toBe(enabled);
      expect(fixture.nativeElement.querySelector('app-ssh-connect-panel')).toBeNull();
      expect(api.getSshHostKeys).toHaveBeenCalledTimes(enabled ? 1 : 0);
      const open = vi.spyOn(window, 'open').mockImplementation(() => null);
      fixture.componentInstance.openCodeServer();
      expect(open).toHaveBeenCalledWith(ide.code_server_url, '_blank');
      open.mockRestore();
      fixture.destroy();
    } finally {
      TestBed.resetTestingModule();
      environment.externalClientsEnabled = previous;
    }
  });
});

describe('pending VM IDE ownership on the mounted component', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  it.each([
    ['completes cold VM IDE startup once on the original session lease', true],
    ['says that the IDE is unavailable when the second start fails', false],
  ])('%s', async (_name, started) => {
    const api = {
      getThreadIdeStatus: vi.fn(() => of<any>({status: 'restoring'})),
      getMyCapabilities: () => of(null), getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
      startThreadIdeSession: vi.fn()
        .mockReturnValueOnce(of({status: 'restoring', access_lease_id: 'original-lease'}))
        .mockReturnValue(of(started
          ? {status: 'active', access_lease_id: 'original-lease', code_server_url: 'https://example.test/ide'}
          : null)),
      closeThreadIdeLease: vi.fn(() => of(void 0)),
    };
    const tab: any = {
      closed: false, opener: {}, document: {title: '', body: {textContent: ''}},
      location: {href: ''}, close: vi.fn(() => { tab.closed = true; }),
    };
    const opened = vi.spyOn(window, 'open').mockReturnValue(tab);
    const toast = {warning: vi.fn()};
    const fixture = await mountChat(sessionState(), api, false, undefined, toast);
    vi.useFakeTimers();
    try {
      fixture.componentInstance.openVmCodeServer();
      await vi.advanceTimersByTimeAsync(360_000);
      expect(tab.close).not.toHaveBeenCalled();
      api.getThreadIdeStatus.mockReturnValue(of({status: 'ready', requires_activation: true, access_lease_id: 'original-lease'}));
      await vi.advanceTimersByTimeAsync(9000);
      expect(api.startThreadIdeSession.mock.calls).toEqual([['test-thread'], ['test-thread', 'original-lease']]);
      if (started) {
        expect(tab.location.href).toBe('https://example.test/ide');
        expect(api.closeThreadIdeLease).not.toHaveBeenCalled();
        expect(toast.warning).not.toHaveBeenCalled();
      } else {
        expect(tab.closed).toBe(true);
        expect(api.closeThreadIdeLease).toHaveBeenCalledExactlyOnceWith('test-thread', 'original-lease');
        expect(toast.warning).toHaveBeenCalledExactlyOnceWith('jobs.lifecycle.ideUnavailable');
      }
    } finally {
      fixture.destroy();
      opened.mockRestore();
      vi.useRealTimers();
      TestBed.resetTestingModule();
    }
  });

  it('abandons the original pending lease immediately when the mounted view switches threads', async () => {
    const chat = sessionState();
    const admission = new Subject<any>();
    const api = {
      getThreadIdeStatus: () => of(null), getMyCapabilities: () => of(null),
      getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
      startThreadIdeSession: () => admission,
      closeThreadIdeLease: vi.fn(() => of(void 0)),
    };
    const tab: any = {
      closed: false, opener: {}, document: {title: '', body: {textContent: ''}},
      location: {href: ''}, close: vi.fn(() => { tab.closed = true; }),
    };
    const open = vi.spyOn(window, 'open').mockReturnValue(tab);
    const fixture = await mountChat(chat, api, false);
    try {
      fixture.componentInstance.openVmCodeServer();
      admission.next({status: 'restoring', access_lease_id: 'original-lease'});
      admission.complete();
      chat.threadId.set('successor');
      fixture.detectChanges();
      await fixture.whenStable();
      expect(api.closeThreadIdeLease).toHaveBeenCalledExactlyOnceWith('test-thread', 'original-lease');
      expect(tab.closed).toBe(true);
    } finally {
      admission.complete();
      fixture.destroy();
      TestBed.resetTestingModule();
      open.mockRestore();
    }
  });
});

describe('parked unit composer', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  const api = {
    getThreadIdeStatus: () => of(null),
    getMyCapabilities: () => of(null),
    getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
  };

  // Input recorded into a parked unit is never claimed until an owner Retry or
  // an operator unpark revives it, so an open composer only swallowed it. The
  // closed box names the way out instead: Retry when the owner may revive the
  // unit, the administrator release when only an operator can.
  it.each([
    ['provisioning', null, 0, '.startup-card'],
    ['provisioning', null, 1, '.startup-banner'],
    ['provisioning', 'The upload failed', 0, '.startup-card'],
    ['paused', 'SRW tries again in 15 minutes', 0, null],
    ['paused', 'SRW tries again in 15 minutes', 1, null],
    // Dismissed, or cleared when the event stream came back.
    ['paused', null, 0, '.startup-card'],
    ['paused', null, 1, '.startup-banner'],
  ])('says that it starts or when it tries again, and lets the person type (%s, %s, %i turns)', async (phase, sentence, turns, shown) => {
    const chat = sessionState() as any;
    chat.sessionReady.set(false);
    chat.isConnected.set(false);
    chat.isStartingSession.set(true);
    chat.startupPhase.set(phase);
    chat.error.set(sentence);
    chat.turns.set(Array(turns).fill({}));
    const fixture = await mountChat(chat, api, false);
    try {
      const el = fixture.nativeElement as HTMLElement;
      expect(el.querySelector('.startup-card, .startup-banner')?.matches(shown!) ?? null).toBe(shown && true);
      expect(el.querySelector('[data-testid="chat-error"]')?.textContent?.includes(sentence!) ?? null).toBe(sentence && true);
      expect(el.querySelector<HTMLTextAreaElement>('[data-testid="chat-composer"]')!.disabled).toBe(false);
    } finally {
      fixture.destroy();
    }
  });

  it.each([
    ['live', true, 'chat.input.parked'],
    ['live', false, 'chat.input.parkedBlocked'],
    // A reload of a parked session stays "starting" (a park is no readiness
    // evidence); the closed box must still say why, not "type while it starts".
    ['starting', true, 'chat.input.parked'],
    ['starting', false, 'chat.input.parkedBlocked'],
  ])('closes the composer on a %s session and points at the way out (retryable=%s)', async (phase, retryable, placeholder) => {
    const chat = sessionState() as any;
    if (phase === 'starting') {
      chat.sessionReady.set(false);
      chat.isStartingSession.set(true);
    }
    chat.isParked.set(true);
    chat.queueState.set({
      state: 'parked', park_reason: retryable ? 'attach_failed' : 'claim_loss_hold', parked_at: null,
      retryable, attempts: 3, pending_input: true,
    });
    chat.sendMessage = vi.fn(async () => true);
    const fixture = await mountChat(chat, api, false);
    try {
      const el = fixture.nativeElement as HTMLElement;
      const composer = el.querySelector<HTMLTextAreaElement>('[data-testid="chat-composer"]')!;
      expect(composer.disabled).toBe(true);
      expect(composer.placeholder).toBe(placeholder);
      // No half-open composer: an attachment chip could never be sent either.
      expect(el.querySelector<HTMLButtonElement>('.attach-wrap button')!.disabled).toBe(true);
      // The way out stays on screen: Retry only when the owner may revive it.
      expect(el.querySelector('[data-testid="chat-parked"]')).not.toBeNull();
      expect(el.querySelector('[data-testid="chat-parked-retry"]') !== null).toBe(retryable);

      fixture.componentInstance.inputText = 'are you there?';
      expect(fixture.componentInstance.canSend()).toBe(false);
      fixture.componentInstance.send();
      expect(chat.sendMessage).not.toHaveBeenCalled();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  // A park over cut-off tool calls is the owner's decision, not an operator's:
  // the approval-style card replaces the "an administrator has to release it"
  // bubble (session_unknown_tool_result_needs_admin.md).
  it('shows the Continue / Stop card for a park over unknown tool results', async () => {
    const chat = sessionState() as any;
    chat.isParked.set(true);
    chat.queueState.set({
      state: 'parked', park_reason: 'loop_died_after_tool_effect', parked_at: null,
      retryable: false, attempts: 2, pending_input: true,
      unknown_tool_calls: [{id: 'call_sleep', name: 'shell_execute', args: {command: 'sleep 570'}}],
    });
    chat.decideUnknownToolResult = vi.fn(async () => 'ok');
    const fixture = await mountChat(chat, api, false);
    try {
      const el = fixture.nativeElement as HTMLElement;
      const card = el.querySelector('[data-testid="chat-unknown-result"]');
      expect(card).not.toBeNull();
      expect(card!.textContent).toContain('shell_execute');
      expect(card!.textContent).toContain('sleep 570');
      expect(el.querySelector('[data-testid="chat-unknown-continue"]')).not.toBeNull();
      expect(el.querySelector('[data-testid="chat-unknown-stop"]')).not.toBeNull();
      expect(el.querySelector('[data-testid="chat-parked"]')).toBeNull();
      const composer = el.querySelector<HTMLTextAreaElement>('[data-testid="chat-composer"]')!;
      expect(composer.placeholder).toBe('chat.input.parkedDecide');

      await fixture.componentInstance.decideUnknownToolResult('continue');
      expect(chat.decideUnknownToolResult).toHaveBeenCalledWith('continue');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  // End and suspension settle the unit (the End funnel closes a parked one to
  // `done`), so a parked block that outlived an in-tab End is stale: the box
  // stays the resume path it always was.
  it.each([
    ['ended', 'chat.input.endedSendResumes'],
    ['suspended', 'chat.input.suspendedSendResumes'],
  ])('keeps an %s session composable despite a stale parked block', async (status, placeholder) => {
    const chat = sessionState() as any;
    chat.threadStatus.set(status);
    chat.isConnected.set(false);
    chat.connectionState.set('disconnected');
    chat.isParked.set(true);
    chat.queueState.set({state: 'parked', park_reason: 'attach_failed', parked_at: null, retryable: true, attempts: 3, pending_input: true});
    const fixture = await mountChat(chat, api, false);
    try {
      const composer = (fixture.nativeElement as HTMLElement)
        .querySelector<HTMLTextAreaElement>('[data-testid="chat-composer"]')!;
      expect(composer.disabled).toBe(false);
      expect(composer.placeholder).toBe(placeholder);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('reopens the composer once the unit is no longer parked', async () => {
    const chat = sessionState() as any;
    chat.isParked.set(true);
    chat.queueState.set({state: 'parked', park_reason: 'attach_failed', parked_at: null, retryable: true, attempts: 3, pending_input: true});
    const fixture = await mountChat(chat, api, false);
    try {
      const composer = () =>
        (fixture.nativeElement as HTMLElement).querySelector<HTMLTextAreaElement>('[data-testid="chat-composer"]')!;
      expect(composer().disabled).toBe(true);

      // What a successful Retry (or turn.started after an operator unpark) leaves.
      chat.isParked.set(false);
      chat.queueState.set({state: 'queued', park_reason: null, parked_at: null, retryable: false, attempts: 0, pending_input: true});
      fixture.detectChanges();
      await fixture.whenStable();
      fixture.detectChanges();
      expect(composer().disabled).toBe(false);
      expect(composer().placeholder).toBe('chat.input.default');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

/** The landing draft (New chat): an open composer with no session behind it. */
function draftState() {
  const chat = sessionState() as any;
  chat.isDraftSession.set(true);
  chat.isConnected.set(false);
  chat.sessionReady.set(false);
  chat.threadId.set(null);
  chat.threadStatus.set(null);
  chat.connectionState.set('disconnected');
  chat.startupPhase.set(null);
  chat.draftDatasourceIds.set([]);
  chat.draftConnectorsEnabled = signal(true);
  chat.draftProjectId = signal('p-hotel');
  return chat;
}

// New chat lands on a draft with no session behind it. A chip rides the first
// send's outbox item into the thread that send creates, exactly like the text,
// so Attach and drop follow the composer rather than the connection.
describe('attachments follow the composer', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  const api = {
    getThreadIdeStatus: () => of(null),
    getMyCapabilities: () => of(null),
    getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
  };

  function dropEvent(file: File): DragEvent {
    return {dataTransfer: {types: ['Files'], files: [file]}, preventDefault: vi.fn()} as unknown as DragEvent;
  }

  async function mountWithPreviews(chat: any) {
    chat.addAttachments = vi.fn();
    const fixture = await mountChat(chat, api, false);
    const preview = {id: 'p1', name: 'notes.pdf', size: 3, mimeType: 'application/pdf'};
    Object.assign(TestBed.inject(FileHandlingService), {
      createFilePreviews: vi.fn(async () => ({previews: [preview], rejected: []})),
    });
    return {fixture, preview};
  }

  it('attaches on the landing draft before any session exists', async () => {
    const chat = draftState();
    const {fixture, preview} = await mountWithPreviews(chat);
    try {
      const el = fixture.nativeElement as HTMLElement;
      expect(el.querySelector<HTMLButtonElement>('.attach-wrap button')!.disabled).toBe(false);

      await fixture.componentInstance.onDrop(dropEvent(new File(['pdf'], 'notes.pdf')));
      expect(chat.addAttachments).toHaveBeenCalledExactlyOnceWith([preview]);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('refuses Attach and drop during a mid-session reconnect', async () => {
    const chat = sessionState() as any;
    chat.isConnected.set(false);
    chat.connectionState.set('connecting');
    const {fixture} = await mountWithPreviews(chat);
    try {
      const el = fixture.nativeElement as HTMLElement;
      expect(el.querySelector<HTMLButtonElement>('.attach-wrap button')!.disabled).toBe(true);

      await fixture.componentInstance.onDrop(dropEvent(new File(['pdf'], 'notes.pdf')));
      expect(chat.addAttachments).not.toHaveBeenCalled();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

// Dictation on the landing draft (knowledge-base/knowledge/features/draft_session_dictation.md):
// the mic follows the composer, the draft transcribes through the account
// route, and a result that outlives its composer is dropped whole.
describe('dictation follows the composer', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  const clip = new File(['ogg'], 'voice.webm', {type: 'audio/webm'});
  const preview = {id: 'a1', file: clip, name: 'voice.webm', size: 3, mimeType: 'audio/webm', type: 'audio'};

  /** Mount with a usable mic and a stopped recording ready to hand back. */
  async function mountWithMic(chat: any, transcription: Observable<unknown>) {
    chat.addAttachments = vi.fn();
    const api = {
      getThreadIdeStatus: () => of(null),
      getMyCapabilities: () => of(null),
      getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
      transcribeVoice: vi.fn(() => transcription),
    };
    const fixture = await mountChat(chat, api, false);
    Object.assign(TestBed.inject(VoiceCapabilitiesService), {stt: signal(true)});
    Object.assign(TestBed.inject(VoiceRecordingService), {
      stopRecording: vi.fn(async () => ({blob: clip, duration: 3, mimeType: 'audio/webm'})),
      cancelRecording: vi.fn(),
    });
    Object.assign(TestBed.inject(FileHandlingService), {
      createAudioFilePreview: vi.fn(async () => preview),
    });
    fixture.componentInstance.hasAudioInput.set(true);
    fixture.detectChanges();
    return {fixture, api};
  }

  const micButton = (fixture: {nativeElement: HTMLElement}) =>
    fixture.nativeElement.querySelector<HTMLButtonElement>('button.dictate')!;

  it('records and transcribes on the landing draft through the account route', async () => {
    const chat = draftState();
    const {fixture, api} = await mountWithMic(chat, of({text: 'plan my week'}));
    try {
      expect(micButton(fixture).disabled).toBe(false);

      const component = fixture.componentInstance;
      component.isRecording.set(true);
      await component.stopRecording();

      expect(api.transcribeVoice).toHaveBeenCalledExactlyOnceWith(null, clip);
      expect(component.inputText).toBe('plan my week');
      // The clip rides the first send, unseen: a recording with a transcript
      // is no chip, but the agent is told where it is (D1).
      expect(chat.addAttachments).toHaveBeenCalledExactlyOnceWith([{...preview, dictation: true}]);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('closes the mic during a mid-session reconnect', async () => {
    const chat = sessionState() as any;
    chat.isConnected.set(false);
    chat.connectionState.set('connecting');
    const {fixture} = await mountWithMic(chat, of({text: ''}));
    try {
      expect(micButton(fixture).disabled).toBe(true);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('refuses Send while the transcript is still on its way', async () => {
    const chat = draftState();
    chat.sendMessage = vi.fn(async () => true);
    const transcription = new Subject<unknown>();
    const {fixture} = await mountWithMic(chat, transcription);
    try {
      const component = fixture.componentInstance;
      component.isRecording.set(true);
      const stopped = component.stopRecording();
      await vi.waitFor(() => expect(transcription.observed).toBe(true));
      expect(component.isTranscribing()).toBe(true);

      component.inputText = 'typed meanwhile';
      expect(component.canSend()).toBe(false);
      component.send();
      expect(chat.sendMessage).not.toHaveBeenCalled();

      transcription.next({text: 'and dictated'});
      transcription.complete();
      await stopped;
      expect(component.inputText).toBe('typed meanwhile\n\nand dictated');
      expect(component.canSend()).toBe(true);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('drops a transcription that lands after the user switched sessions', async () => {
    const chat = sessionState() as any;
    const transcription = new Subject<unknown>();
    const {fixture} = await mountWithMic(chat, transcription);
    try {
      const component = fixture.componentInstance;
      component.isRecording.set(true);
      const stopped = component.stopRecording();
      await vi.waitFor(() => expect(transcription.observed).toBe(true));
      expect(component.isTranscribing()).toBe(true);

      // The reused component now shows another session: the first one's
      // transcription neither shows here nor holds this composer's Send.
      chat.threadId.set('another-session');
      expect(component.isTranscribing()).toBe(false);
      component.inputText = 'a message for this session';
      expect(component.canSend()).toBe(true);

      transcription.next({text: 'meant for the first session'});
      transcription.complete();
      await stopped;

      expect(component.inputText).toBe('a message for this session');
      expect(chat.addAttachments).not.toHaveBeenCalled();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it("an earlier session's late transcription leaves a newer one running", async () => {
    const chat = sessionState() as any;
    const first = new Subject<unknown>();
    const second = new Subject<unknown>();
    const {fixture, api} = await mountWithMic(chat, first);
    api.transcribeVoice.mockReturnValueOnce(first).mockReturnValueOnce(second);
    try {
      const component = fixture.componentInstance;
      component.isRecording.set(true);
      const firstStopped = component.stopRecording();
      await vi.waitFor(() => expect(first.observed).toBe(true));

      chat.threadId.set('another-session');
      component.isRecording.set(true);
      const secondStopped = component.stopRecording();
      await vi.waitFor(() => expect(second.observed).toBe(true));
      expect(component.isTranscribing()).toBe(true);

      first.next({text: 'late'});
      first.complete();
      await firstStopped;
      expect(component.isTranscribing()).toBe(true);

      second.next({text: 'current'});
      second.complete();
      await secondStopped;
      expect(component.isTranscribing()).toBe(false);
      expect(component.inputText).toBe('current');
      expect(chat.addAttachments).toHaveBeenCalledOnce();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('drops a transcription that lands after its draft composer is gone', async () => {
    const chat = draftState();
    const transcription = new Subject<unknown>();
    const {fixture} = await mountWithMic(chat, transcription);
    const component = fixture.componentInstance;
    component.isRecording.set(true);
    const stopped = component.stopRecording();
    await vi.waitFor(() => expect(transcription.observed).toBe(true));

    fixture.destroy();
    transcription.next({text: 'too late'});
    transcription.complete();
    await stopped;

    expect(chat.addAttachments).not.toHaveBeenCalled();
    TestBed.resetTestingModule();
  });

  // dictation_composer_redesign.md
  it('keeps the mic next to Send once the box has text', async () => {
    const chat = sessionState() as any;
    const {fixture} = await mountWithMic(chat, of({text: ''}));
    try {
      const box = fixture.nativeElement.querySelector('textarea.chat-input') as HTMLTextAreaElement;
      box.value = 'already typed';
      box.dispatchEvent(new Event('input'));
      fixture.detectChanges();
      expect(fixture.componentInstance.inputText).toBe('already typed');
      expect(micButton(fixture).disabled).toBe(false);
      const send = fixture.nativeElement.querySelector('button.send') as HTMLButtonElement;
      expect(send).toBeTruthy();
      // Send keeps the far-right slot: the mic comes before it.
      expect(micButton(fixture).compareDocumentPosition(send) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
      // Typing saved a per-thread draft; clear it so no later mount restores it.
      box.value = '';
      box.dispatchEvent(new Event('input'));
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('attaches the audio as a visible chip when nothing was transcribed, and says why', async () => {
    const chat = sessionState() as any;
    const {fixture} = await mountWithMic(chat, of({text: '  '}));
    // The real service clears the banner on every add: a notice set before
    // the add would never be seen.
    chat.addAttachments = vi.fn(() => chat.attachmentError.set(null));
    try {
      const component = fixture.componentInstance;
      component.isRecording.set(true);
      await component.stopRecording();
      expect(chat.addAttachments).toHaveBeenCalledExactlyOnceWith([preview]);
      expect(chat.attachmentError()).toBe('chat.composer.noSpeech');
      expect(component.inputText).toBe('');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('keeps the transcription-failed notice visible after attaching the audio', async () => {
    const chat = sessionState() as any;
    const {fixture} = await mountWithMic(chat, of(null));
    chat.addAttachments = vi.fn(() => chat.attachmentError.set(null));
    try {
      const component = fixture.componentInstance;
      component.isRecording.set(true);
      await component.stopRecording();
      expect(chat.addAttachments).toHaveBeenCalledExactlyOnceWith([preview]);
      expect(chat.attachmentError()).toBe('chat.composer.transcribeError');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('cancels a transcription in flight: the request is dropped and nothing lands', async () => {
    const chat = sessionState() as any;
    const transcription = new Subject<unknown>();
    const {fixture} = await mountWithMic(chat, transcription);
    try {
      const component = fixture.componentInstance;
      component.inputText = 'draft';
      component.isRecording.set(true);
      const stopped = component.stopRecording();
      await vi.waitFor(() => expect(transcription.observed).toBe(true));
      // The recorder has stopped (the real service says so); the strip stays
      // up for the transcription.
      component.isRecording.set(false);
      expect(component.voiceStripShown()).toBe(true);

      component.cancelTranscription();
      await stopped;
      expect(transcription.observed).toBe(false);
      expect(component.isTranscribing()).toBe(false);
      expect(component.voiceStripShown()).toBe(false);
      expect(component.inputText).toBe('draft');
      expect(chat.addAttachments).not.toHaveBeenCalled();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('a recording too short to transcribe says so instead of doing nothing', async () => {
    const chat = sessionState() as any;
    const {fixture, api} = await mountWithMic(chat, of({text: 'x'}));
    Object.assign(TestBed.inject(VoiceRecordingService), {
      stopRecording: vi.fn(async () => ({blob: clip, duration: 0, mimeType: 'audio/webm'})),
    });
    try {
      const component = fixture.componentInstance;
      component.isRecording.set(true);
      await component.stopRecording();
      expect(api.transcribeVoice).not.toHaveBeenCalled();
      expect(component.isTranscribing()).toBe(false);
      expect(chat.attachmentError()).toBe('chat.composer.recordingTooShort');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('a hidden recording is no message alone, and leaves with the text it was transcribed into', async () => {
    const chat = sessionState() as any;
    chat.removeAttachment = vi.fn();
    const {fixture} = await mountWithMic(chat, of({text: ''}));
    try {
      const component = fixture.componentInstance;
      chat.pendingAttachments.set([{...preview, dictation: true}]);
      component.inputText = '';
      expect(component.visibleComposerAttachments()).toEqual([]);
      expect(component.canSend()).toBe(false);

      component.onInputChange('');
      expect(chat.removeAttachment).toHaveBeenCalledExactlyOnceWith(preview.id);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('Esc cancels and Enter confirms while recording', async () => {
    const chat = sessionState() as any;
    const {fixture} = await mountWithMic(chat, of({text: 'x'}));
    const recorder = TestBed.inject(VoiceRecordingService) as any;
    try {
      const component = fixture.componentInstance;
      component.isRecording.set(true);
      document.dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape'}));
      expect(recorder.cancelRecording).toHaveBeenCalledOnce();

      const stop = vi.spyOn(component, 'stopRecording').mockResolvedValue();
      document.dispatchEvent(new KeyboardEvent('keydown', {key: 'Enter'}));
      expect(stop).toHaveBeenCalledOnce();

      component.isRecording.set(false);
      document.dispatchEvent(new KeyboardEvent('keydown', {key: 'Escape'}));
      expect(recorder.cancelRecording).toHaveBeenCalledOnce();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

// R1 follow-up: a stateless End fenced by a retryable 503 stays `ending` until
// End is pressed again — nothing on the server finishes it — so the header
// keeps End (`chat.header.disconnect`) there. A pinned `ending` session, which
// the server settles by itself, shows no End.
describe('header End on a pending stateless retirement', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  const api = {
    getThreadIdeStatus: () => of(null),
    getMyCapabilities: () => of(null),
    getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
  };

  function endButtons(host: HTMLElement): HTMLElement[] {
    return [...host.querySelectorAll<HTMLElement>('.header-right app-button')]
      .filter(button => button.textContent?.trim() === 'chat.header.disconnect');
  }

  it.each([
    ['offers End as the retry', true],
    ['shows no End on an ending session End cannot retry', false],
  ])('%s', async (_name, retry) => {
    const chat = sessionState() as any;
    chat.threadStatus.set('ending');
    chat.isConnected.set(false);
    chat.connectionState.set('disconnected');
    chat.endRetryAvailable.set(retry);
    // `kept`: the page stays put, so no router/toast is reached.
    chat.endSession = vi.fn(async () => 'kept');
    const fixture = await mountChat(chat, api, false);
    try {
      const buttons = endButtons(fixture.nativeElement as HTMLElement);
      expect(buttons).toHaveLength(retry ? 1 : 0);
      if (retry) {
        buttons[0].dispatchEvent(new CustomEvent('clicked'));
        await fixture.whenStable();
        expect(chat.endSession).toHaveBeenCalledTimes(1);
      }
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

// A container Session's workspace is put to sleep when idle and comes back on a
// message or an SSH connection. The line under the header says which, since
// when and how to bring it back; the queued bubble says the workspace is being
// brought back instead of "busy". A VM lifecycle keeps its own line and IDE path.
describe('container session workspace state', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  const api = {
    getThreadIdeStatus: () => of({status: 'unavailable'}),
    getMyCapabilities: () => of(null),
    getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
  };

  function view(overrides: Partial<WorkspaceLifecycleView>): WorkspaceLifecycleView {
    return {state: 'suspended', since: null, idle_expires_at: null, reason_code: null, next_retry_at: null, ...overrides};
  }

  function statusLines(host: HTMLElement): string[] {
    return [...host.querySelectorAll<HTMLElement>('.vm-lifecycle')].map(node => node.textContent ?? '');
  }

  /** The header menu's items, opened the way the first test of this file does. */
  function headerMenuItems(fixture: Awaited<ReturnType<typeof mountChat>>): string[] {
    const menuDebug = fixture.debugElement.query(By.directive(AppMenuComponent));
    const menu = menuDebug.componentInstance as AppMenuComponent;
    const panel = menuDebug.nativeElement.querySelector('.app-menu__panel') as HTMLElement;
    Object.defineProperty(menu, 'panelRef', {value: () => ({nativeElement: panel})});
    menu.open(document.createElement('button'));
    fixture.detectChanges();
    return [...panel.querySelectorAll('app-menu-item')].map((node: any) => node.textContent.trim());
  }

  it("shows an asleep container session's state, since when and the hint under the header", async () => {
    const chat = sessionState() as any;
    chat.threadStatus.set('suspended');
    chat.isConnected.set(false);
    chat.connectionState.set('disconnected');
    chat.containerLifecycle.set(view({state: 'suspended', since: '2026-12-06T10:12:00+00:00'}));
    const fixture = await mountChat(chat, api, false);
    try {
      const lines = statusLines(fixture.nativeElement as HTMLElement);
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain('jobs.lifecycle.state.suspended');
      expect(lines[0]).toContain('jobs.lifecycle.since');
      expect(lines[0]).toContain('chat.workspace.asleepHint');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('shows an asleep container session without a time while its release still runs, with the hint', async () => {
    // The server gives no since until the release has finished.
    const chat = sessionState() as any;
    chat.threadStatus.set('suspended');
    chat.isConnected.set(false);
    chat.connectionState.set('disconnected');
    chat.containerLifecycle.set(view({state: 'suspended', since: null}));
    const fixture = await mountChat(chat, api, false);
    try {
      const lines = statusLines(fixture.nativeElement as HTMLElement);
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain('jobs.lifecycle.state.suspended');
      expect(lines[0]).not.toContain('jobs.lifecycle.since');
      expect(lines[0]).toContain('chat.workspace.asleepHint');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('drops the asleep hint from the status line while a message waits', async () => {
    // The message is what brings it back; the bubble says it is coming back.
    const chat = sessionState() as any;
    chat.threadStatus.set('suspended');
    chat.isConnected.set(false);
    chat.connectionState.set('disconnected');
    chat.containerLifecycle.set(view({state: 'suspended', since: '2026-12-06T10:12:00+00:00'}));
    const fixture = await mountChat(chat, api, false);
    const host = fixture.nativeElement as HTMLElement;
    try {
      expect(statusLines(host)[0]).toContain('chat.workspace.asleepHint');

      chat.isAwaitingTurn.set(true);
      fixture.detectChanges();
      const lines = statusLines(host);
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain('jobs.lifecycle.state.suspended');
      expect(lines[0]).toContain('jobs.lifecycle.since');
      expect(lines[0]).not.toContain('chat.workspace.asleepHint');
      expect(host.querySelector('.queued-line')?.textContent?.trim()).toBe('chat.queue.waking');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('shows a refused wake with its reason and a held release with its reason', async () => {
    const chat = sessionState() as any;
    chat.containerLifecycle.set(view({state: 'waking', reason_code: 'cluster_refused'}));
    const fixture = await mountChat(chat, api, false);
    const host = fixture.nativeElement as HTMLElement;
    try {
      let lines = statusLines(host);
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain('jobs.lifecycle.state.waking');
      expect(lines[0]).toContain('jobs.lifecycle.reason.clusterRefused');
      expect(lines[0]).not.toContain('chat.workspace.asleepHint');
      // No time, no "since" item.
      expect(lines[0]).not.toContain('jobs.lifecycle.since');

      chat.containerLifecycle.set(view({
        state: 'release_held', reason_code: 'release_failed', since: '2026-12-06T10:12:00+00:00',
      }));
      fixture.detectChanges();
      lines = statusLines(host);
      expect(lines[0]).toContain('jobs.lifecycle.state.release_held');
      expect(lines[0]).toContain('jobs.lifecycle.reason.releaseFailed');
      expect(lines[0]).not.toContain('chat.workspace.asleepHint');

      chat.containerLifecycle.set(view({
        state: 'release_held', reason_code: 'store_unreachable', since: '2026-12-06T10:12:00+00:00',
      }));
      fixture.detectChanges();
      lines = statusLines(host);
      expect(lines[0]).toContain('jobs.lifecycle.state.release_held');
      expect(lines[0]).toContain('jobs.lifecycle.reason.storeUnreachable');

      // Nothing starts without its storage: the reason alone.
      chat.containerLifecycle.set(view({state: 'waking', reason_code: 'volume_missing'}));
      fixture.detectChanges();
      expect(statusLines(host)[0].trim()).toBe('jobs.lifecycle.reason.volumeMissing');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('keeps the VM line and the VM IDE item when a VM lifecycle is present', async () => {
    const vmChat = sessionState() as any;
    vmChat.workspaceLifecycle.set(view({state: 'suspended', since: '2026-12-06T10:12:00+00:00'}));
    vmChat.containerLifecycle.set(view({state: 'waking'}));
    const vmFixture = await mountChat(vmChat, api);
    try {
      const lines = statusLines(vmFixture.nativeElement as HTMLElement);
      expect(lines).toHaveLength(1);
      expect(lines[0]).toContain('jobs.lifecycle.state.suspended');
      expect(lines[0]).not.toContain('jobs.lifecycle.since');
      expect(lines[0]).not.toContain('chat.workspace.asleepHint');
      expect(headerMenuItems(vmFixture)).toContain('chat.header.ideButton');
    } finally {
      vmFixture.destroy();
      TestBed.resetTestingModule();
    }

    const containerChat = sessionState() as any;
    containerChat.containerLifecycle.set(view({state: 'suspended'}));
    const containerFixture = await mountChat(containerChat, api);
    try {
      expect(headerMenuItems(containerFixture)).not.toContain('chat.header.ideButton');
    } finally {
      containerFixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('says the workspace is being brought back in the queued bubble while it wakes', async () => {
    const chat = sessionState() as any;
    chat.isAwaitingTurn.set(true);
    // While it wakes the service counts the notice from the send.
    chat.awaitingElapsedMs.set(15_000);
    chat.awaitingNoticeElapsedMs.set(15_000);
    chat.containerLifecycle.set(view({state: 'suspended'}));
    const fixture = await mountChat(chat, api, false);
    const host = fixture.nativeElement as HTMLElement;
    const text = (selector: string) => host.querySelector(selector)?.textContent?.trim();
    try {
      expect(text('.queued-line')).toBe('chat.queue.waking');
      expect(text('.queued-busy')).toBe('chat.queue.wakingHint');

      // Back: the service counts the notice from the return.
      chat.containerLifecycle.set(null);
      chat.awaitingNoticeElapsedMs.set(3_000);
      fixture.detectChanges();
      expect(text('.queued-line')).toBe('chat.queue.waiting');
      expect(host.querySelector('.queued-busy')).toBeNull();

      chat.awaitingNoticeElapsedMs.set(QUEUE_BUSY_AFTER_MS);
      fixture.detectChanges();
      expect(text('.queued-line')).toBe('chat.queue.waiting');
      expect(text('.queued-busy')).toBe('chat.queue.busy');

      chat.containerLifecycle.set(view({state: 'suspended'}));
      chat.queueState.set({state: 'queued', park_reason: null, parked_at: null, retryable: false,
        attempts: 0, pending_input: true, pool_stalled: true});
      fixture.detectChanges();
      expect(host.querySelector('[data-testid="queued-unavailable"]')).not.toBeNull();
      expect(text('.queued-busy')).toBe('chat.queue.unavailable');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('shows no busy or waking notice in the queued bubble while a release is held, unless the pool is stalled', async () => {
    // The message waits for the held release, not for an agent; the status
    // line says why. "Busier than usual" would be false.
    const chat = sessionState() as any;
    chat.threadStatus.set('suspended');
    chat.isAwaitingTurn.set(true);
    // Past the notice's 10 s on both clocks, so "no busy" is the hold's doing.
    chat.awaitingElapsedMs.set(15_000);
    chat.awaitingNoticeElapsedMs.set(15_000);
    chat.containerLifecycle.set(view({
      state: 'release_held', reason_code: 'store_unreachable', since: '2026-12-06T10:12:00+00:00',
    }));
    const fixture = await mountChat(chat, api, false);
    const host = fixture.nativeElement as HTMLElement;
    const text = (selector: string) => host.querySelector(selector)?.textContent?.trim();
    try {
      expect(host.querySelector('.queued-turn')).not.toBeNull();
      // The first line stays; new wording for it is the owner's call.
      expect(text('.queued-line')).toBe('chat.queue.waiting');
      expect(host.querySelector('.queued-busy')).toBeNull();
      expect(host.textContent).not.toContain('chat.queue.busy');
      expect(host.textContent).not.toContain('chat.queue.wakingHint');

      // A wake without its storage: nothing brings the workspace back.
      chat.containerLifecycle.set(view({state: 'waking', reason_code: 'volume_replaced'}));
      fixture.detectChanges();
      expect(text('.queued-line')).toBe('chat.queue.waiting');
      expect(host.querySelector('.queued-busy')).toBeNull();

      chat.queueState.set({state: 'queued', park_reason: null, parked_at: null, retryable: false,
        attempts: 0, pending_input: true, pool_stalled: true});
      fixture.detectChanges();
      expect(host.querySelector('[data-testid="queued-unavailable"]')).not.toBeNull();
      expect(text('.queued-busy')).toBe('chat.queue.unavailable');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it("counts the queued bubble's elapsed line from the send and its busy notice from the workspace's return", async () => {
    // A 70 s wait whose workspace came back 3 s ago: the person's whole wait
    // shows, and "busier than usual" waits for its own 10 s.
    const chat = sessionState() as any;
    chat.isAwaitingTurn.set(true);
    chat.awaitingElapsedMs.set(70_000);
    chat.awaitingNoticeElapsedMs.set(3_000);
    const fixture = await mountChat(chat, api, false);
    const host = fixture.nativeElement as HTMLElement;
    const text = (selector: string) => host.querySelector(selector)?.textContent?.trim();
    try {
      expect(text('.queued-line')).toBe('chat.queue.waiting');
      expect(text('.queued-elapsed')).toBe('chat.queue.elapsed');
      expect(fixture.componentInstance.queuedWaitLabel()).toBe('1:10');
      expect(host.querySelector('.queued-busy')).toBeNull();

      chat.awaitingNoticeElapsedMs.set(QUEUE_BUSY_AFTER_MS - 1);
      fixture.detectChanges();
      expect(host.querySelector('.queued-busy')).toBeNull();

      chat.awaitingNoticeElapsedMs.set(QUEUE_BUSY_AFTER_MS);
      fixture.detectChanges();
      expect(text('.queued-busy')).toBe('chat.queue.busy');
      expect(text('.queued-elapsed')).toBe('chat.queue.elapsed');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

describe('the slash menu completes the command word, never its argument', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  const api = {
    getThreadIdeStatus: () => of(null),
    getMyCapabilities: () => of(null),
    getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
  };

  const enter = () => new KeyboardEvent('keydown', {key: 'Enter'});

  it('can open /help before the first send without creating a session', async () => {
    const chat = sessionState() as any;
    chat.isDraftSession.set(true);
    chat.threadId.set(null);
    chat.draftDefaultsLoading.set(true);
    chat.slashCommandAvailable = () => false;
    chat.sendMessage = vi.fn();
    const fixture = await mountChat(chat, api, false);
    try {
      const view = fixture.componentInstance;
      view.onInputChange('/');
      expect(view.filteredCommands().map(c => c.command)).toEqual(['/help']);
      expect(view.commandCatalog.map(c => c.command)).toContain('/compact');
      view.inputText = '/HELP';
      view.onInputChange(view.inputText);
      view.onKeydown(enter());
      expect(view.showHelp()).toBe(true);
      expect(view.showSlashMenu()).toBe(false);
      expect(view.inputText).toBe('');
      expect(chat.sendMessage).not.toHaveBeenCalled();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('keeps the guide independent of the prefix and intercepts /help before Queue or Steer', async () => {
    const chat = sessionState() as any;
    chat.isStreaming.set(true);
    chat.submissions.steerEnabled.set(true);
    chat.sendMessage = vi.fn();
    const fixture = await mountChat(chat, api, false);
    try {
      const view = fixture.componentInstance;
      view.inputText = '/co';
      view.onInputChange(view.inputText);
      view.openSessionHelp();
      expect(view.inputText).toBe('/co');
      expect(view.filteredCommands().map(c => c.command)).toEqual(['/compact']);
      const listed = () => view.availableCommands().map(c => c.command);
      expect(listed()).toContain('/undo');
      expect(listed()).not.toContain('/rewind');
      chat.rewindModeAvailable.set(true);
      expect(listed()).toContain('/rewind');
      chat.isConnected.set(false);
      expect(listed()).toEqual(['/help']);
      expect(view.commandCatalog.map(c => c.command)).toContain('/rewind');
      chat.isConnected.set(true);
      for (const action of ['queue', 'steer'] as const) {
        view.showHelp.set(false);
        view.inputText = '/help ';
        view.send(action);
        expect(view.showHelp()).toBe(true);
        expect(view.inputText).toBe('');
      }
      expect(chat.sendMessage).not.toHaveBeenCalled();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('closes once an argument starts, so Enter sends the whole command', async () => {
    const chat = sessionState() as any;
    chat.sendMessage = vi.fn(async () => true);
    const fixture = await mountChat(chat, api, false);
    try {
      const view = fixture.componentInstance;
      view.onInputChange('/comp');
      expect(view.showSlashMenu()).toBe(true);

      view.inputText = '/compact the pricing decisions';
      view.onInputChange(view.inputText);
      expect(view.showSlashMenu()).toBe(false);

      view.onKeydown(enter());
      expect(chat.sendMessage).toHaveBeenCalledWith('/compact the pricing decisions');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('Enter on a command typed in full runs it instead of completing it again', async () => {
    const chat = sessionState() as any;
    chat.sendMessage = vi.fn(async () => true);
    const fixture = await mountChat(chat, api, false);
    try {
      const view = fixture.componentInstance;
      view.inputText = '/compact';
      view.onInputChange(view.inputText);
      expect(view.showSlashMenu()).toBe(true);

      view.onKeydown(enter());
      expect(view.showSlashMenu()).toBe(false);
      expect(chat.sendMessage).toHaveBeenCalledWith('/compact');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('Enter on a partial command still completes it', async () => {
    const chat = sessionState() as any;
    chat.sendMessage = vi.fn(async () => true);
    const fixture = await mountChat(chat, api, false);
    try {
      const view = fixture.componentInstance;
      view.inputText = '/comp';
      view.onInputChange(view.inputText);

      view.onKeydown(enter());
      expect(view.inputText).toBe('/compact ');
      expect(chat.sendMessage).not.toHaveBeenCalled();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

describe('whose memory a session has', () => {
  it('stands beside the title, linked to its project, and nowhere for nobody', async () => {
    const chat = sessionState();
    const fixture = await mountChat(chat, {
      getMyCapabilities: () => of(null), getSshHostKeys: () => of(null), getThreadIdeStatus: () => of(null),
    }, false);
    const find = () => fixture.nativeElement.querySelector('.chat-header [data-testid="session-memory"] app-memory-name');
    expect(find()).toBeNull();
    const memory = {id: 'a', name: 'Anna', deleted: false};
    chat.sessionMemory.set({memory, projectId: 'p1'});
    fixture.detectChanges();
    expect(find()).toMatchObject({memory, projectId: 'p1'});
  });
});

describe('permission mode surfaces', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  const api = {
    getThreadIdeStatus: () => of(null),
    getMyCapabilities: () => of(null),
    getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
  };

  it('offers /readonly but never lists the hidden /supervised alias', async () => {
    const fixture = await mountChat(sessionState() as any, api, false);
    try {
      const view = fixture.componentInstance;
      view.onInputChange('/');
      const offered = view.filteredCommands().map((c) => c.command);
      expect(offered).toContain('/readonly');
      expect(offered).toContain('/auto');
      expect(offered).toContain('/autonomous');
      expect(offered).not.toContain('/supervised');
      view.onInputChange('/sup');
      expect(view.filteredCommands()).toEqual([]);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('labels the header badge from i18n, never the raw value', async () => {
    const chat = sessionState() as any;
    const fixture = await mountChat(chat, api, false);
    try {
      const view = fixture.componentInstance;
      expect(view.permissionModeLabelKey()).toBe('chat.settings.modeReadOnly');
      fixture.detectChanges();
      const text = (fixture.nativeElement as HTMLElement).textContent ?? '';
      expect(text).toContain('chat.settings.modeReadOnly');
      expect(text).not.toMatch(/read_only/i);

      chat.permissionMode.set('auto_accept');
      expect(view.permissionModeLabelKey()).toBe('chat.settings.modeAutoAccept');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

describe('rewind affordances follow the declared controls', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  const api = {
    getThreadIdeStatus: () => of(null),
    getMyCapabilities: () => of(null),
    getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
  };

  it('neither offers /rewind nor opens the picker where the session has no rewind', async () => {
    const chat = sessionState() as any;
    chat.sendMessage = vi.fn(async () => true);
    const fixture = await mountChat(chat, api, false);
    try {
      const view = fixture.componentInstance;
      view.onInputChange('/re');
      expect(view.filteredCommands().map((c) => c.command)).not.toContain('/rewind');

      view.openRewindPicker();
      expect(view.rewindPickerOpen()).toBe(false);

      // Typed out in full it is refused out loud — it used to vanish without a
      // word, and is never handed to the agent as chat.
      view.inputText = '/rewind';
      view.send();
      expect(view.rewindPickerOpen()).toBe(false);
      expect(chat.error()).toBe('chat.rewind.unavailable');
      expect(chat.sendMessage).not.toHaveBeenCalled();
      expect(view.inputText).toBe('/rewind');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('offers /rewind and opens the picker once the session declares it', async () => {
    const chat = sessionState() as any;
    chat.rewindModeAvailable.set(true);
    chat.sendMessage = vi.fn(async () => true);
    const fixture = await mountChat(chat, api, false);
    try {
      const view = fixture.componentInstance;
      view.onInputChange('/re');
      expect(view.filteredCommands().map((c) => c.command)).toContain('/rewind');

      // The picker defers its initial focus; run that timer here rather than
      // let it fire after this file's DOM is gone.
      vi.useFakeTimers();
      view.inputText = '/rewind';
      view.send();
      vi.runOnlyPendingTimers();
      expect(view.rewindPickerOpen()).toBe(true);
      expect(chat.error()).toBeNull();
      expect(chat.sendMessage).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

describe('the continuation a delegation-batch recovery wrote', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  const api = {
    getThreadIdeStatus: () => of(null),
    getMyCapabilities: () => of(null),
    getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
  };
  const MODEL_TEXT = '[subagent recovery] This turn was resumed after the process running it was replaced.';

  // The muted line every injected event gets, stating the counts from the
  // row's marker in the viewer's language; the model's text stays on hover.
  // The test pipe renders keys, so the assertion reads which parts show.
  it('states the turn counts it carries, and only the non-zero ones', async () => {
    const chat = sessionState() as any;
    chat.visibleTurns.set([
      {kind: 'system', id: 'continuation', content: MODEL_TEXT, timestamp: 0,
        subagentRecovery: {calls: 4, finished: 1, interrupted: 1, notStarted: 2, declined: 0, retired: 0}},
    ]);
    const fixture = await mountChat(chat, api, false);
    try {
      const line = fixture.nativeElement.querySelector('[data-testid="subagent-recovery-notice"]') as HTMLElement;
      expect(line.getAttribute('title')).toBe(MODEL_TEXT);
      expect(line.textContent!.replace(/\s+/g, ' ').trim()).toBe(
        'info chat.system.subagentRecovery.resumed: chat.system.subagentRecovery.finished' +
          ' · chat.system.subagentRecovery.interrupted · chat.system.subagentRecovery.notStarted',
      );
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('shows who wrote and what, when the event is a message of another agent', async () => {
    const chat = sessionState() as any;
    chat.visibleTurns.set([
      {kind: 'system', id: 'peer', content: 'WHAT THE MODEL READS', timestamp: 0,
        peerMessage: {kind: 'message', from: 'HALL (job:3f9c1a2b)', text: 'Is the oven <b>free</b>?'}},
    ]);
    const fixture = await mountChat(chat, api, false);
    try {
      const line = fixture.nativeElement.querySelector('[data-testid="peer-message"]') as HTMLElement;
      expect(line.getAttribute('title')).toBe('WHAT THE MODEL READS');
      expect(line.querySelector('.peer-message-text')!.textContent).toBe('Is the oven <b>free</b>?');
      expect(line.textContent).toContain('chat.system.peerMessage');
      expect(line.textContent).not.toContain('WHAT THE MODEL READS');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('leaves an event without the marker as the plain line it always was', async () => {
    const chat = sessionState() as any;
    chat.visibleTurns.set([{kind: 'system', id: 'legacy', content: 'report of the orphaned child', timestamp: 0}]);
    const fixture = await mountChat(chat, api, false);
    try {
      expect(fixture.nativeElement.querySelector('[data-testid="subagent-recovery-notice"]')).toBeNull();
      const line = fixture.nativeElement.querySelector('.message-system .system-message') as HTMLElement;
      expect(line.textContent!.replace(/\s+/g, ' ').trim()).toBe('info report of the orphaned child');
      expect(line.hasAttribute('title')).toBe(false);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

describe('a call the history holds without a result', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  const api = {
    getThreadIdeStatus: () => of(null),
    getMyCapabilities: () => of(null),
    getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
  };
  const call = {
    kind: 'tool_call' as const, id: 'tc1', tool: 'shell_execute', args: {command: 'sleep 240'},
    status: 'completed' as const, resultState: 'missing' as const, startedAt: 0,
  };

  // A reload during the call: the session still reports it running, so the
  // card says running, never "completed" or "no result". Once the session is
  // parked the cut-off call is the owner's to decide and reads "no result".
  it('reads running while the session reports it, else no result', async () => {
    const chat = sessionState() as any;
    chat.runningTools.set([{id: 'tc1', tool: 'shell_execute', args: {}}]);
    const fixture = await mountChat(chat, api, false);
    try {
      const view = () => fixture.componentInstance.toolView(call);
      expect(view().status).toBe('running');
      expect(view().outcome).toBeUndefined();

      chat.isParked.set(true);
      expect(view().outcome?.labelKey).toBe('toolCard.outcome.noResult');

      chat.isParked.set(false);
      chat.runningTools.set([]);
      expect(view().outcome?.labelKey).toBe('toolCard.outcome.noResult');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

// The header and the input of a new and a live session
// (legion_view_on_the_new_chat_landing.md § The header and the input, WP5).
describe('the header and the input', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });
  beforeEach(() => sessionStorage.clear());

  const api = {
    getThreadIdeStatus: () => of(null),
    getMyCapabilities: () => of(null),
    getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
  };
  /** The landing route's chat (`/`): its draft text has a slot. */
  const onLanding = (component: PersistentChatComponent) =>
    Object.defineProperty(component, 'landing', {value: signal(true)});
  const settingsButton = (el: HTMLElement) => el.querySelector<HTMLElement>('[data-testid="chat-header-settings"]');
  const rerender = async (fixture: {detectChanges(): void; whenStable(): Promise<unknown>}) => {
    fixture.detectChanges();
    await fixture.whenStable();
    fixture.detectChanges();
  };
  const phone = () => (TestBed.inject(ViewportService).isMobile as ReturnType<typeof signal<boolean>>).set(true);
  const navigate = () => {
    const spy = vi.fn(async () => true);
    Object.assign(TestBed.inject(Router), {navigate: spy});
    return spy;
  };

  it("opens the pane from a live session's labelled Settings button, between the projected actions and the menu", async () => {
    const fixture = await mountChat(sessionState(), api, false);
    try {
      const el = fixture.nativeElement as HTMLElement;
      const emitted: unknown[] = [];
      fixture.componentInstance.settingsRequested.subscribe((section) => emitted.push(section));
      const button = settingsButton(el)!;
      expect(button.tagName).toBe('BUTTON');
      expect(button.textContent).toContain('chat.header.settings');
      expect(button.textContent).toContain('tune');
      // Named by its visible text (label in name), and the tooltip stays a
      // title. The browser lane checks the accessible name itself.
      expect(button.hasAttribute('aria-label')).toBe(false);
      expect(button.getAttribute('title')).toBe('chat.header.settingsTooltip');
      const row = [...el.querySelector('.header-right')!.children];
      const more = row.findIndex((node) => node.tagName === 'APP-ICON-BUTTON');
      expect(row.indexOf(button)).toBeGreaterThanOrEqual(0);
      expect(row.indexOf(button)).toBeLessThan(more);

      button.click();
      expect(emitted).toEqual([undefined]);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('takes "Session settings" out of the three-dot menu and keeps the rest', async () => {
    const fixture = await mountChat(sessionState(), api);
    try {
      const menuDebug = fixture.debugElement.query(By.directive(AppMenuComponent));
      const menu = menuDebug.componentInstance as AppMenuComponent;
      const panel = menuDebug.nativeElement.querySelector('.app-menu__panel') as HTMLElement;
      Object.defineProperty(menu, 'panelRef', {value: () => ({nativeElement: panel})});
      menu.open(document.createElement('button'));
      fixture.detectChanges();

      const items = [...panel.querySelectorAll('app-menu-item')].map((node) => node.textContent!.trim());
      expect(items).toContain('chat.header.copySessionId');
      expect(items).not.toContain('chat.header.settingsTooltip');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('keeps the model and mode chips clickable, by click, Enter and Space', async () => {
    const fixture = await mountChat(sessionState(), api, false);
    try {
      const emitted: unknown[] = [];
      fixture.componentInstance.settingsRequested.subscribe((section) => emitted.push(section));
      const chips = [...(fixture.nativeElement as HTMLElement).querySelectorAll<HTMLElement>('app-badge[role="button"]')];
      expect(chips).toHaveLength(2);
      for (const chip of chips) {
        chip.click();
        chip.dispatchEvent(new KeyboardEvent('keydown', {key: 'Enter', bubbles: true}));
        const space = new KeyboardEvent('keydown', {key: ' ', bubbles: true, cancelable: true});
        chip.dispatchEvent(space);
        // Space on a button must not scroll the page.
        expect(space.defaultPrevented).toBe(true);
      }
      expect(emitted).toEqual(['model', 'model', 'model', undefined, undefined, undefined]);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it("folds the live button to its icon on a phone, like the Files buttons", async () => {
    const fixture = await mountChat(sessionState(), api, false);
    try {
      phone();
      await rerender(fixture);
      const button = settingsButton(fixture.nativeElement)!;
      expect(button.tagName).toBe('APP-ICON-BUTTON');
      expect(button.textContent!.trim()).toBe('tune');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it.each(['ended', 'suspended'])('has no Settings button on an %s session, like the chips', async (status) => {
    const chat = sessionState() as any;
    chat.isConnected.set(false);
    chat.connectionState.set('disconnected');
    chat.threadStatus.set(status);
    const fixture = await mountChat(chat, api, false);
    try {
      const el = fixture.nativeElement as HTMLElement;
      expect(settingsButton(el)).toBeNull();
      expect(el.querySelector('app-badge[role="button"]')).toBeNull();
      // A session that exists keeps its status dot.
      expect(el.querySelector('.status-dot')).not.toBeNull();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it.each([true, false])('says on an ended session whether the files of its VM are gone (%s)', async (gone) => {
    const chat = sessionState() as any;
    chat.isConnected.set(false);
    chat.connectionState.set('disconnected');
    chat.threadStatus.set('ended');
    chat.vmFilesNotSaved.set(gone);
    const fixture = await mountChat(chat, api, false);
    try {
      const line = (fixture.nativeElement as HTMLElement).querySelector('[data-testid="ended-vm-files-not-saved"]');
      expect(line?.textContent?.trim()).toBe(gone ? 'sessions.vmFilesNotSaved' : undefined);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('gives a new session no status dot and a labelled Settings button, on a phone too', async () => {
    const fixture = await mountChat(draftState(), api, false, onLanding);
    try {
      const el = fixture.nativeElement as HTMLElement;
      expect(el.querySelector('.status-dot')).toBeNull();
      expect(el.querySelector('.status-announce')).toBeNull();
      expect(settingsButton(el)!.tagName).toBe('BUTTON');

      phone();
      await rerender(fixture);
      expect(settingsButton(el)!.tagName).toBe('BUTTON');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it("measures a new session's header on a phone: the icon alone only while the row does not fit", async () => {
    const fixture = await mountChat(draftState(), api, false, onLanding);
    try {
      phone();
      await rerender(fixture);
      const el = fixture.nativeElement as HTMLElement;
      const header = el.querySelector<HTMLElement>('.chat-header')!;
      const actions = el.querySelector<HTMLElement>('.header-right')!;
      const stub = (globalThis as any).__ResizeObserverStub as {instances: Array<{observed: Element[]; trigger(): void}>};
      const observer = stub.instances.filter((o) => o.observed.includes(header)).at(-1)!;
      Object.defineProperty(actions, 'offsetWidth', {configurable: true, value: 110});
      const resize = async (width: number) => {
        Object.defineProperty(header, 'clientWidth', {configurable: true, value: width});
        observer.trigger();
        await rerender(fixture);
      };

      await resize(1000);
      expect(settingsButton(el)!.tagName).toBe('BUTTON');
      // 70 px beside the reserve: room for a row measured at nothing, not for
      // the 110 px labelled button measured here on the phone.
      await resize(450);
      expect(settingsButton(el)!.tagName).toBe('APP-ICON-BUTTON');
      // A 375 px phone: 359 px inside the padding, less than the reserve
      // for the left group plus the labelled button.
      await resize(359);
      expect(settingsButton(el)!.tagName).toBe('APP-ICON-BUTTON');
      // The labelled width was measured on the phone, so it unfolds once it fits.
      await resize(752);
      expect(settingsButton(el)!.tagName).toBe('BUTTON');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it("carries a new session's typed text to the Advanced options page", async () => {
    const fixture = await mountChat(draftState(), api, false, onLanding);
    try {
      const go = navigate();
      const el = fixture.nativeElement as HTMLElement;
      const composer = el.querySelector<HTMLTextAreaElement>('[data-testid="chat-composer"]')!;
      composer.value = 'Plan the migration';
      composer.dispatchEvent(new Event('input'));
      fixture.detectChanges();
      expect(sessionStorage.getItem('cockpit:draft:landing')).toBe('Plan the migration');

      settingsButton(el)!.click();
      // The form opens in the project the new chat shows.
      expect(go).toHaveBeenCalledExactlyOnceWith(['/sessions/new'], {queryParams: {project: 'p-hotel'}});
      expect(loadDraft(LANDING_DRAFT_ID)).toBe('Plan the migration');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('round-trips the text: back on /, then into the session Create made, never into another', async () => {
    saveDraft(LANDING_DRAFT_ID, 'Plan the migration');
    let fixture = await mountChat(draftState(), api, false, onLanding);
    expect(fixture.componentInstance.inputText).toBe('Plan the migration');
    fixture.destroy();
    TestBed.resetTestingModule();

    // A session page that mounts while the service still holds the landing's
    // draft (its own connect is one read away) does not take the text.
    fixture = await mountChat(draftState(), api, false);
    expect(fixture.componentInstance.inputText).toBe('');
    fixture.destroy();
    TestBed.resetTestingModule();

    // Settings → Create: the new session's composer has it, unsent.
    moveLandingDraft('thread-new');
    const chat = sessionState() as any;
    chat.threadId.set('thread-new');
    fixture = await mountChat(chat, api, false);
    try {
      expect(fixture.componentInstance.inputText).toBe('Plan the migration');
      expect(loadDraft(LANDING_DRAFT_ID)).toBe('');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it("clears the landing's text on the landing's own first send", async () => {
    saveDraft(LANDING_DRAFT_ID, 'hello');
    const chat = draftState();
    chat.sendMessage = vi.fn(async () => true);
    const fixture = await mountChat(chat, api, false, onLanding);
    try {
      expect(fixture.componentInstance.inputText).toBe('hello');
      fixture.componentInstance.send();
      expect(chat.sendMessage).toHaveBeenCalledExactlyOnceWith('hello');
      expect(loadDraft(LANDING_DRAFT_ID)).toBe('');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it("puts the hint in a new session's input, short on a phone", async () => {
    const fixture = await mountChat(draftState(), api, false, onLanding);
    try {
      const composer = () =>
        (fixture.nativeElement as HTMLElement).querySelector<HTMLTextAreaElement>('[data-testid="chat-composer"]')!;
      expect(composer().placeholder).toBe('chat.input.draft');
      phone();
      await rerender(fixture);
      expect(composer().placeholder).toBe('chat.input.draftMobile');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('shows the line with Retry above the input only when the defaults failed, never dismissable', async () => {
    const chat = draftState();
    chat.retryDraftDefaults = vi.fn();
    const fixture = await mountChat(chat, api, false, onLanding);
    try {
      const el = fixture.nativeElement as HTMLElement;
      const line = () => el.querySelector<HTMLElement>('[data-testid="chat-draft-defaults"]');
      expect(line()).toBeNull();

      chat.draftDefaultsError.set(true);
      chat.draftDefaultsErrorText.set('Project access changed');
      await rerender(fixture);
      expect(line()).not.toBeNull();
      expect(line()!.getAttribute('role')).toBe('alert');
      expect(line()!.closest('.composer-wrap')).not.toBeNull();
      const composer = el.querySelector('[data-testid="chat-composer"]')!;
      expect(line()!.compareDocumentPosition(composer) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
      expect(line()!.textContent).toContain('Project access changed');
      // One button, Retry: no Dismiss while Send stays blocked.
      const buttons = [...line()!.querySelectorAll('button')];
      expect(buttons.map((b) => b.textContent!.trim())).toEqual(['chat.draft.defaultsRetry']);
      buttons[0].click();
      expect(chat.retryDraftDefaults).toHaveBeenCalledTimes(1);
      // Stated once: not also in the banner.
      expect(el.querySelector('[data-testid="chat-error"]')).toBeNull();
      expect(el.querySelector<HTMLButtonElement>('[data-testid="chat-send"]')!.disabled).toBe(true);

      // Without a reason of its own, the line says the fallback sentence.
      chat.draftDefaultsErrorText.set(null);
      await rerender(fixture);
      expect(line()!.textContent).toContain('chat.draft.defaultsFailed');

      // A refused start's recovery card keeps its own control.
      Object.assign(chat, {
        draftWorkspaceChoice: signal({kind: 'default'}), draftProjectId: signal(null),
        draftWorkspacePreview: signal(null), draftNetworkTier: signal(null), draftNetworkPreview: signal(null),
      });
      chat.outbox.set([{localId: 'q1', displayContent: 'hello'}]);
      await rerender(fixture);
      expect(line()).toBeNull();

      chat.outbox.set([]);
      chat.draftDefaultsError.set(false);
      await rerender(fixture);
      expect(line()).toBeNull();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('never shows the line on a live session', async () => {
    const chat = sessionState() as any;
    chat.draftDefaultsError.set(true);
    const fixture = await mountChat(chat, api, false);
    try {
      expect((fixture.nativeElement as HTMLElement).querySelector('[data-testid="chat-draft-defaults"]')).toBeNull();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('says why Send is disabled while the defaults load', async () => {
    const chat = draftState();
    chat.draftDefaultsLoading.set(true);
    const fixture = await mountChat(chat, api, false, onLanding);
    try {
      const el = fixture.nativeElement as HTMLElement;
      const send = () => el.querySelector<HTMLButtonElement>('[data-testid="chat-send"]')!;
      expect(send().disabled).toBe(true);
      expect(send().title).toBe('chat.draft.defaultsLoading');
      expect(send().getAttribute('aria-label')).toBe('chat.composer.send');
      // No line while it runs: nothing has failed.
      expect(el.querySelector('[data-testid="chat-draft-defaults"]')).toBeNull();

      chat.draftDefaultsLoading.set(false);
      await rerender(fixture);
      expect(send().title).toBe('chat.composer.send');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

describe('opened at a message', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  it('offers the way to the end without a new message, and forgets it in the next session', async () => {
    const chat = sessionState();
    const fixture = await mountChat(chat, {
      getMyCapabilities: () => of(null), getThreadIdeStatus: () => of(null),
      getSshHostKeys: () => of({hostname: 'ssh.example.test', host_keys: []}),
    }, false);
    try {
      const component = fixture.componentInstance;
      const following = () => (component as unknown as {autoScroll: boolean}).autoScroll;
      const pill = () => (fixture.nativeElement as HTMLElement).querySelector('.jump-latest');
      const arrive = () => {
        (component as unknown as {autoScroll: boolean}).autoScroll = false;
        component.cameToMessage.set(true);
        component.scrolledAway.set(true);
        fixture.detectChanges();
      };
      expect(pill()).toBeNull();
      arrive();
      expect(component.newMessageCount()).toBe(0);
      expect(pill()?.textContent).toContain('chat.jumpToLatestPlain');
      component.jumpToLatest();
      fixture.detectChanges();
      expect(pill()).toBeNull();
      expect(following()).toBe(true);

      arrive();
      chat.threadId.set('next-thread');
      fixture.detectChanges();
      expect(pill()).toBeNull();
      expect(following(), 'the next session opens at its end').toBe(true);
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

describe('running session follow-ups', () => {
  beforeAll(async () => {
    HTMLElement.prototype.scrollTo = vi.fn();
    await ɵresolveComponentResources(() => Promise.resolve(''));
  });

  async function running() {
    const chat = sessionState() as any;
    chat.sendMessage = vi.fn(async () => true);
    chat.interrupt = vi.fn();
    chat.isStreaming.set(true);
    chat.turnClock.set({turnId: '4', elapsed: 134000, sampledAt: performance.now()});
    chat.currentStreamingTurn.set({id: '4', turnNumber: 4, events: []});
    chat.submissions.steerEnabled.set(true);
    chat.submissions.canSteer.mockReturnValue(true);
    chat.submissions.stagesQueue.set(true);
    chat.modelName.set('vendor/gpt-6');
    const fixture = await mountChat(chat, {
      getMyCapabilities: () => of(null), getThreadIdeStatus: () => of(null),
      getSshHostKeys: () => of(null),
    }, false);
    TestBed.inject(SettingsService).preferencesLoad.set('answered');
    TestBed.inject(ModelService).followUpByModel.set({'vendor/gpt-6': 'steer', 'deepseek': 'queue'});
    const component = fixture.componentInstance;
    component.inputText = 'Focus on Safari';
    fixture.detectChanges();
    const el = fixture.nativeElement as HTMLElement;
    const button = (testId: string) => el.querySelector<HTMLButtonElement>('[data-testid="chat-' + testId + '"]')!;
    return {chat, fixture, component, button, el};
  }

  async function recalling() {
    const tools = await running();
    const {fixture, component, el, chat} = tools;
    const input = el.querySelector<HTMLTextAreaElement>('[data-testid="chat-composer"]')!;
    component.inputEl = {nativeElement: input};
    await fixture.whenStable();
    const press = (key: string, init?: KeyboardEventInit) => {
      const event = new KeyboardEvent('keydown', {key, cancelable: true, ...init});
      input.dispatchEvent(event);
      fixture.detectChanges();
      return event.defaultPrevented;
    };
    const type = (text: string) => {
      input.value = text;
      input.dispatchEvent(new Event('input'));
      fixture.detectChanges();
    };
    chat.outboxIds.set(new Set(['upload']));
    chat.turns.set([
      {kind: 'user', content: 'First prompt'},
      {kind: 'assistant', events: [{kind: 'correction', content: 'Earlier steer'}, {kind: 'text', content: 'Answer'}]},
      {kind: 'user', content: 'Last prompt'},
      {kind: 'system', content: 'Do not recall'},
      {kind: 'user', content: 'Still uploading', id: 'upload'},
      {kind: 'user', content: '', attachments: [{name: 'notes.txt'}]},
    ]);
    const queued = {id: 'task', content: 'Review\n\n[Attached files in uploads/: guide.txt]',
      state: 'paused', version: 3, action: 'queue'};
    const steer = {id: 'fix', content: 'Also check Firefox', state: 'held', version: 1, action: 'steer'};
    const pending = signal([queued, steer, ...['review', 'uncertain', 'preparing', 'dispatching', 'starting']
      .map(state => ({...queued, state, id: state}))]);
    Object.assign(chat.submissions, {pending, busy: signal(false), mutate: vi.fn(async () => true)});
    const destroy = () => {
      fixture.destroy();
      TestBed.resetTestingModule();
      saveDraft('test-thread', '');
    };
    return {...tools, input, press, type, queued, steer, pending, destroy};
  }

  it('browses a stable snapshot of pending and delivered prompts and restores the draft and caret', async () => {
    const {press, input, chat, type, pending, destroy} = await recalling();
    try {
      type('draft');
      input.setSelectionRange(2, 2);
      expect(press('ArrowDown')).toBe(false);
      for (const text of ['Also check Firefox', 'Review', 'Last prompt', 'Earlier steer', 'First prompt']) {
        expect(press('ArrowUp')).toBe(true);
        expect(input.value).toBe(text);
        if (text === 'Last prompt') {
          chat.turns.set([]);
          pending.set([]);
        }
      }
      expect(press('ArrowUp')).toBe(false);
      for (const text of ['Earlier steer', 'Last prompt', 'Review', 'Also check Firefox', 'draft']) {
        expect(press('ArrowDown')).toBe(true);
        expect(input.value).toBe(text);
      }
      expect(input.selectionStart).toBe(2);
      expect(chat.submissions.mutate).not.toHaveBeenCalled();
      expect(chat.sendMessage).not.toHaveBeenCalled();
    } finally { destroy(); }
  });

  it('resends a previous prompt as new text and keeps both buffers available on failure', async () => {
    const {chat, component, press, type, pending, destroy} = await recalling();
    try {
      pending.set([]);
      type('original draft');
      press('ArrowUp');
      type('changed copy');
      chat.sendMessage.mockResolvedValueOnce(false);
      press('Enter');
      await Promise.resolve();
      expect(component.composerText).toBe('changed copy');
      expect(sessionStorage.getItem('cockpit:draft:test-thread')).toBe('original draft');
      press('Enter');
      expect(chat.sendMessage).toHaveBeenLastCalledWith('changed copy', {action: 'steer'});
      expect(chat.submissions.mutate).not.toHaveBeenCalled();
      expect(component.composerText).toBe('original draft');
    } finally { destroy(); }
  });

  it('saves one in-place edit with the same attachments and never treats Enter as a fresh steer', async () => {
    const {input, component, press, type, button, chat, queued, destroy} = await recalling();
    try {
      type('Draft');
      press('ArrowUp');
      press('ArrowUp');
      expect(input.value).toBe('Review');
      type('Review again');
      expect(sessionStorage.getItem('cockpit:draft:test-thread')).toBe('Draft');
      expect(button('send')).toBeNull();
      expect(button('stop').disabled).toBe(false);
      expect(press('Enter', {shiftKey: true})).toBe(false);
      press('Enter');
      press('Enter');
      expect(chat.submissions.mutate).toHaveBeenCalledExactlyOnceWith({
        type: 'edit', item: queued, content: 'Review again\n\n[Attached files in uploads/: guide.txt]',
      });
      await Promise.resolve();
      expect(component.composerText).toBe('Draft');
      expect(chat.sendMessage).not.toHaveBeenCalled();
    } finally { destroy(); }
  });

  it('never sends a losing edit and recovers it alongside the existing draft', async () => {
    const {component, pending, press, type, chat, button, destroy} = await recalling();
    try {
      type('Draft');
      press('ArrowUp');
      type('Revised correction');
      pending.set([]);
      press('Enter');
      expect(button('save-submission')).toBeNull();
      expect(component.composerText).toBe('Revised correction');
      expect(chat.submissions.mutate).not.toHaveBeenCalled();
      expect(chat.sendMessage).not.toHaveBeenCalled();
      button('keep-edit').click();
      expect(component.composerText).toBe('Draft\n\nRevised correction');
      expect(sessionStorage.getItem('cockpit:draft:test-thread')).toBe(component.composerText);
    } finally { destroy(); }
  });

  it('keeps the original dictation with its draft when browsing and editing pending items', async () => {
    const {input, chat, press, type, destroy} = await recalling();
    try {
      type('dictated text');
      chat.pendingAttachments.set([{id: 'clip', dictation: true}]);
      press('ArrowUp');
      type('Revised steer');
      press('ArrowUp');
      expect(input.value).toBe('Review');
      expect(press('ArrowUp')).toBe(false);
      press('ArrowDown');
      expect(input.value).toBe('Revised steer');
      press('Escape');
      expect(input.value).toBe('dictated text');
      expect(chat.pendingAttachments()).toEqual([{id: 'clip', dictation: true}]);
    } finally { destroy(); }
  });

  it('leaves navigation to the browser or slash menu and invalidates history on rewind and thread change', async () => {
    const {component, input, press, type, chat, fixture, destroy} = await recalling();
    try {
      type('a\nb');
      expect(press('ArrowUp')).toBe(false);
      input.setSelectionRange(0, 1);
      expect(press('ArrowUp')).toBe(false);
      input.setSelectionRange(0, 0);
      for (const mod of ['shiftKey', 'ctrlKey', 'altKey', 'metaKey', 'isComposing']) {
        expect(press('ArrowUp', {[mod]: true})).toBe(false);
      }
      type('/');
      const second = fixture.nativeElement.querySelectorAll('.slash-item')[1];
      second.scrollIntoView = vi.fn();
      expect(press('ArrowDown')).toBe(true);
      expect(second.scrollIntoView).toHaveBeenCalledWith({block: 'nearest'});
      expect(component.recall()).toBeNull();
      press('Escape');
      type('');
      press('ArrowUp');
      expect(component.editing()).toBeTruthy();
      chat.conversationRevision.set(1);
      fixture.detectChanges();
      expect(component.recall()).toBeNull();
      press('ArrowUp');
      chat.threadId.set('next');
      fixture.detectChanges();
      expect(component.recall()).toBeNull();
      expect(component.composerText).toBe('');
    } finally { destroy(); }
  });

  it('keeps the first disclosure and the reader’s choice across streaming and long turn completion', async () => {
    const {fixture, component, chat, el} = await running();
    const thought = {kind: 'thought', id: 'first', content: 'Checking', startedAt: 0};
    const tool = {kind: 'tool_call', id: 'read', tool: 'read_file', args: {path: 'notes'}, startedAt: 1};
    const render = (events: unknown[], status = 'streaming') => {
      chat.visibleTurns.set([{kind: 'assistant', id: '4', startedAt: 0, events, status}]);
      fixture.detectChanges();
    };
    const group = () => el.querySelector<HTMLDetailsElement>('.tool-group');
    try {
      render([{...thought, status: 'streaming'}]);
      const first = group()!;
      expect(first.open).toBe(false);
      render([{...thought, status: 'done'}, {...tool, status: 'running'}]);
      expect(group()).toBe(first);
      expect(first.open).toBe(false);
      expect(el.querySelector('.turn-chevron')).toBeNull();
      first.open = true;
      const events = [
        {...thought, status: 'done'},
        ...Array.from({length: 7}, (_, i) => ({...tool, id: i ? 'read' + i : 'read', status: 'completed'})),
        {kind: 'text', id: 'answer', content: 'Done', startedAt: 9, status: 'done'},
      ];
      render(events, 'done');
      expect(group()).toBe(first);
      expect(first.open).toBe(true);
      expect(first.querySelectorAll('app-tool-card')).toHaveLength(7);
      expect(el.querySelector('.event-text')).not.toBeNull();
      expect(el.querySelector('.turn-chevron')?.getAttribute('aria-expanded')).toBe('true');

      // Preferences can change without another update to this turn.
      component.chatPrefs.toolCallsExpanded.set(true);
      fixture.detectChanges();
      expect(group()).toBeNull();
      expect(el.querySelectorAll('app-tool-card')).toHaveLength(7);
      expect(el.querySelector('.event-thought')).not.toBeNull();
      chat.narrationMode.set('silent');
      fixture.detectChanges();
      expect(el.querySelector('.event-thought')).toBeNull();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('marks Enter on the resolved action and keeps explicit overrides local to one send', async () => {
    const {fixture, component, chat, button} = await running();
    try {
      expect(button('steer').getAttribute('aria-keyshortcuts')).toBe('Enter');
      expect(button('send').getAttribute('aria-keyshortcuts')).toBeNull();
      button('send').click();
      expect(chat.sendMessage).toHaveBeenLastCalledWith('Focus on Safari', {action: 'queue'});
      component.inputText = 'Safari again';
      component.onKeydown(new KeyboardEvent('keydown', {key: 'Enter'}));
      expect(chat.sendMessage).toHaveBeenLastCalledWith('Safari again', {action: 'steer'});
      chat.modelName.set('deepseek');
      expect(component.defaultAction()).toBe('queue');
      chat.modelName.set('unknown');
      expect(component.defaultAction()).toBe('queue');
      TestBed.inject(SettingsService).preferences.set({session_enter_action: 'steer'});
      expect(component.defaultAction()).toBe('steer');
      TestBed.inject(SettingsService).preferences.set({session_enter_action: 'queue'});
      expect(component.defaultAction()).toBe('queue');
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('keeps the draft and both explicit actions while the Enter preference is unavailable', async () => {
    const {fixture, component, chat, button} = await running();
    try {
      const settings = TestBed.inject(SettingsService);
      const reload = vi.spyOn(settings, 'loadPreferences').mockImplementation(() => {});
      for (const state of ['pending', 'failed'] as const) {
        settings.preferencesLoad.set(state);
        fixture.detectChanges();
        expect(button('steer').hasAttribute('aria-keyshortcuts')).toBe(false);
        component.onKeydown(new KeyboardEvent('keydown', {key: 'Enter'}));
        expect(chat.sendMessage).not.toHaveBeenCalled();
        expect(component.inputText).toBe('Focus on Safari');
      }
      expect(reload).toHaveBeenCalledOnce();
      button('send').click();
      expect(chat.sendMessage).toHaveBeenCalledWith('Focus on Safari', {action: 'queue'});
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('preserves composition, Shift+Enter and mobile newlines with both tap actions', async () => {
    const {fixture, component, chat, button} = await running();
    try {
      component.onKeydown(new KeyboardEvent('keydown', {key: 'Enter', isComposing: true}));
      component.onKeydown(new KeyboardEvent('keydown', {key: 'Enter', shiftKey: true}));
      component.onKeydown({key: 'Enter', keyCode: 229} as KeyboardEvent);
      component.isMobileDevice.set(true);
      fixture.detectChanges();
      const enter = new KeyboardEvent('keydown', {key: 'Enter', cancelable: true});
      component.onKeydown(enter);
      expect(enter.defaultPrevented).toBe(false);
      expect(chat.sendMessage).not.toHaveBeenCalled();
      expect(button('steer').getAttribute('aria-keyshortcuts')).toBeNull();
      expect(button('send').disabled).toBe(false);
      button('steer').click();
      expect(chat.sendMessage).toHaveBeenCalledWith('Focus on Safari', {action: 'steer'});
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('keeps an unavailable Steer draft intact and accepts explicit Queue with files', async () => {
    const {fixture, component, chat, button} = await running();
    try {
      chat.pendingAttachments.set([{id: 'file', name: 'file.txt', mimeType: 'text/plain'}]);
      fixture.detectChanges();
      expect(button('steer').disabled).toBe(true);
      component.onKeydown(new KeyboardEvent('keydown', {key: 'Enter'}));
      expect(chat.sendMessage).not.toHaveBeenCalled();
      expect(component.inputText).toBe('Focus on Safari');
      expect(chat.error()).toBe('chat.followUp.textOnly');
      button('send').click();
      expect(chat.sendMessage).toHaveBeenCalledWith('Focus on Safari', {action: 'queue'});
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });

  it('keeps one accessible timer outside the live region, with a stationary Stop while pending', async () => {
    const {fixture, component, chat, button, el} = await running();
    try {
      const stop = button('stop');
      expect(stop.querySelector('.stop-square')).toBeTruthy();
      expect(stop.dataset['stopRing']).toBe('system');
      component.chatPrefs.stopRingMotion.set('always');
      fixture.detectChanges();
      expect(stop.dataset['stopRing']).toBe('always');
      expect(el.querySelectorAll('[role=timer]')).toHaveLength(1);
      expect(el.querySelector('[role=timer]')?.closest('[aria-hidden=true],[role=status],button')).toBeNull();
      chat.outbox.set([{localId: 'pending'}]);
      chat.pendingPermissions.set([{tool: 'read'}]);
      fixture.detectChanges();
      expect(button('stop')).toBe(stop);
      expect(stop.hasAttribute('data-stop-ring')).toBe(false);
      chat.pendingPermissions.set([]);
      chat.pendingQuestions.set([{id: 'question'}]);
      fixture.detectChanges();
      expect(stop.hasAttribute('data-stop-ring')).toBe(false);
      chat.pendingQuestions.set([]);
      chat.isInterrupting.set(true);
      fixture.detectChanges();
      expect(stop.hasAttribute('data-stop-ring')).toBe(false);
      chat.isInterrupting.set(false);
      component.chatPrefs.showTurnActivity.set(false);
      fixture.detectChanges();
      expect(el.querySelector('[role=timer]')).toBeNull();
      expect(stop.hasAttribute('data-stop-ring')).toBe(false);
      stop.click();
      expect(chat.interrupt).toHaveBeenCalledOnce();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});

describe('the shared waiting list', () => {
  it('sends the original row to the main composer without creating a second editor', async () => {
    await ɵresolveComponentResources(() => Promise.resolve(''));
    const original = {id: 'task', content: 'Review the guide', state: 'waiting', version: 1, action: 'queue'};
    const queued = signal([original]);
    const submissions = {
      queued, pending: queued, corrections: signal([]), paused: signal(true), uncertain: signal(false),
      busy: signal(false), error: signal(null), mutate: vi.fn(),
    };
    const chat = {...sessionState(), submissions};
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({imports: [SessionFollowupsComponent], providers: [
      {provide: PersistentChatService, useValue: chat},
    ]});
    TestBed.overrideComponent(SessionFollowupsComponent, {set: {
      imports: [CommonModule, FormsModule, TestTranslocoPipe],
      schemas: [CUSTOM_ELEMENTS_SCHEMA],
    }});
    const fixture = TestBed.createComponent(SessionFollowupsComponent);
    try {
      fixture.detectChanges();
      const el = fixture.nativeElement as HTMLElement;
      // Asleep, the server refuses to resume the queue: a message wakes the
      // session first.
      const resume = el.querySelector('[data-testid="chat-resume-queue"]') as HTMLElement & {disabled: boolean};
      expect(resume.disabled).toBe(false);
      expect(resume.getAttribute('title')).toBeNull();
      chat.threadStatus.set('suspended');
      fixture.detectChanges();
      expect(resume.disabled).toBe(true);
      expect(resume.getAttribute('title')).toBe('chat.followUp.resumeAsleep');
      chat.threadStatus.set('active');
      fixture.detectChanges();
      expect(resume.disabled).toBe(false);
      expect(resume.getAttribute('title')).toBeNull();
      const edit = vi.fn();
      fixture.componentInstance.edit.subscribe(edit);
      el.querySelector('[data-testid="chat-edit-submission"]')!.dispatchEvent(new Event('clicked'));
      expect(edit).toHaveBeenCalledExactlyOnceWith(original);
      expect(submissions.mutate).not.toHaveBeenCalled();
      expect(el.querySelector('textarea')).toBeNull();
    } finally {
      fixture.destroy();
      TestBed.resetTestingModule();
    }
  });
});
