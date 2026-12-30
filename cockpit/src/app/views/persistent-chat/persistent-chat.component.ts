import {
    afterNextRender,
    AfterViewChecked,
    Component,
    computed,
    DestroyRef,
    effect,
    ElementRef,
    HostListener,
    inject,
    Injector,
    input,
    OnDestroy,
    OnInit,
    output,
    QueryList,
    signal,
    viewChild,
    ViewChild,
    ViewChildren,
} from '@angular/core';
import {DatePipe, NgTemplateOutlet} from '@angular/common';
import {HttpClient} from '@angular/common/http';
import {FormsModule} from '@angular/forms';
import {Router} from '@angular/router';
import {firstValueFrom, Subject, Subscription, takeUntil} from 'rxjs';
import {MarkdownComponent} from 'ngx-markdown';
import {CitationRefDirective} from '../../core/markdown/citation-ref.directive';
import {
    citationScopeFor,
    citationScopeForText,
    holdBackPartialHandle,
} from '../../core/markdown/citation-scope';
import {WorkspaceFileLinkDirective} from '../../core/markdown/workspace-file-link.directive';
import {KatexDirective} from '../../core/markdown/katex.directive';
import {PERMISSION_MODE_LABEL_KEYS} from '../../core/models/permission-mode';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {ChatAttachment, EndSessionOutcome, PermissionRequest, PersistentChatService, RewindPrefill, RunningToolInfo, ToolCallInfo, workspaceTierLabel,} from '../../core/services/persistent-chat.service';
import {composeAgentContent, parseAttachmentHint, uploadSummary} from '../../core/services/upload-stage';
import {upgradeCardTitle, upgradeProgressRows} from '../../core/services/workspace-upgrade-progress';
import {
    AssistantTurn,
    collapsedAnswer,
    countEvents,
    EventGroup,
    firstSentence,
    firstTextOf,
    foldWakeCycles,
    FoldableEvent,
    FoldedSummary,
    groupEvents,
    isAssistantTurn,
    isFollowedByAnswer,
    isSessionBoundary,
    isSystemTurn,
    isUserTurn,
    lastTextOf,
    lastTurnOf,
    nextSpeakingTurn,
    notifyToolCalls,
    summarizeFolded,
    TextEvent,
    ToolCallEvent,
    trailingText,
    Turn,
    TurnEvent,
    TurnView,
    UserTurn,
} from '../../core/models/turn.model';
import {ToolCardView} from '../../core/models/tool-card.model';
import {buildDelegateBatchMembers, DelegateBatchMember} from '../../core/models/delegate-batch.model';
import {toolCardViewFromEvent} from '../../core/tools/tool-card-adapters';
import {ApiService, IdeSessionStatus} from '../../core/services/api.service';
import {lostUploadsMessage} from '../../core/util/cloud-uploads';
import {VmIdeTab, reserveVmIdeTab} from '../../core/util/vm-ide-tab';
import {vmCheckFailedMessage, workspaceLifecycleReasonKey, workspaceLifecycleSince, workspaceStorageLost} from '../../core/util/vm-lifecycle';
import {workspaceCreationMessageKey, workspaceCreationMessageParams} from '../../core/util/workspace-creation';
import {I18nService} from '../../core/services/i18n.service';
import {FileHandlingService} from '../../core/services/file-handling.service';
import {ChatPreferencesService, type ChatTextSize, type ReadingWidth} from '../../core/services/chat-preferences.service';
import {DeviceCapabilitiesService} from '../../core/services/device-capabilities.service';
import {VoiceCapabilitiesService} from '../../core/services/voice-capabilities.service';
import {VoiceRecordingService} from '../../core/services/voice-recording.service';
import {FilePreview, FilePreviewResult, FileType, RejectedFile} from '../../core/models/file.model';
import {environment} from '../../core/environment';
import {SidebarToggleComponent} from '../../shell/sidebar-toggle/sidebar-toggle.component';
import {ViewportService} from '../../core/services/viewport.service';
import {AppButtonComponent} from '../../ui/button';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppMenuComponent, AppMenuItemComponent, AppMenuTriggerDirective} from '../../ui/menu';
import {AppBadgeComponent} from '../../ui/badge';
import {MemoryNameComponent} from '../memories/memory-name.component';
import {CitationsPanelComponent} from './citations-panel/citations-panel.component';
import {CloudReviewDialogComponent} from '../job-diff-review/cloud-review-dialog.component';
import {CloudReviewBannerComponent} from './cloud-review-banner/cloud-review-banner.component';
import {CloudFoldersNoticeComponent} from './cloud-folders-notice/cloud-folders-notice.component';
import {SessionCostComponent} from './session-cost/session-cost.component';
import {DraftTargetComponent} from './draft-target/draft-target.component';
import {McpQuestionCardComponent} from './mcp-question-card/mcp-question-card.component';
import {SshConnectPanelComponent} from './ssh-connect-panel/ssh-connect-panel.component';
import {ChatEmptyStateComponent, type DisplayedSuggestion} from './chat-empty-state/chat-empty-state.component';
import {shouldFocusComposerOnOpen} from './chat-empty-state/landing';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {AppIconComponent} from '../../ui/icon';
import {AppDialogComponent} from '../../ui/dialog';
import {AppToolCardComponent} from '../../ui/tool-card';
import {JobBatchCardComponent} from '../../ui/tool-card/job-batch-card.component';
import {DelegateBatchCardComponent} from '../../ui/tool-card/delegate-batch-card.component';
import {AppReadAloudComponent} from '../../ui/read-aloud';
import {AppInlineEditableTextComponent} from '../../ui/inline-editable-text';
import {AppToastService} from '../../ui/toast';
import {copyText} from '../../ui/copy-field';
import {queueParkReasonKey} from '../../core/models/queue-park-reason';
import type {SessionUnknownToolCall, SessionUnknownToolResultDecision} from '../../core/models/api.model';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {ExternalImageDirective} from '../../ui/external-image';
import {AttachmentThumbComponent, canThumbnail} from './attachment-thumb.component';
import {SessionFollowupsComponent} from './session-followups.component';
import {SessionHelpComponent, type SlashCommand} from './session-help.component';
import {atRecallBoundary, RecalledPrompt, recallPrompts} from './prompt-recall';
import {MessageJump} from './message-jump';
import {FollowUpAction, resolveFollowUp, SessionSubmission} from '../../core/models/session-submission.model';
import {SettingsService} from '../../core/services/settings.service';
import {ModelService} from '../../core/services/model.service';
import {SessionListService} from '../../core/services/session-list.service';

interface Suggestion {
    icon: string;
    en: string;
    de: string;
}

const HELP_COMMAND = '/help';
const SLASH_COMMANDS: SlashCommand[] = [
    {command: HELP_COMMAND, descriptionKey: 'chat.slash.help'},
    {command: '/compact', descriptionKey: 'chat.slash.compact'},
    {command: '/done', descriptionKey: 'chat.slash.done'},
    {command: '/undo', descriptionKey: 'chat.slash.undo'},
    {command: '/rewind', descriptionKey: 'chat.slash.rewind'},
    {command: '/auto', descriptionKey: 'chat.slash.auto'},
    // `/supervised` still works as a hidden alias of /readonly; it is not listed.
    {command: '/readonly', descriptionKey: 'chat.slash.readonly'},
    {command: '/autonomous', descriptionKey: 'chat.slash.autonomous'},
    {command: '/silent', descriptionKey: 'chat.slash.silent'},
    {command: '/verbose', descriptionKey: 'chat.slash.verbose'},
    {command: '/upgrade-workspace', descriptionKey: 'chat.slash.upgradeWorkspace'},
];

const TOOL_LABELS: Record<string, string> = {
    // Workspace — files
    read_file: 'Reading',
    write_file: 'Writing',
    edit_file: 'Editing',
    list_files: 'Exploring files',
    file_exists: 'Checking file',
    delete_file: 'Deleting file',
    search_files: 'Searching files',
    move_file: 'Moving file',
    rename_file: 'Renaming file',
    copy_file: 'Copying file',
    create_directory: 'Creating directory',
    delete_directory: 'Deleting directory',
    get_document_info: 'Inspecting document',

    // Shell
    run_command: 'Running command',
    shell_execute: 'Running command',
    shell_read: 'Reading output',

    // Git
    git_log: 'Viewing git history',
    git_show: 'Viewing commit',
    git_diff: 'Comparing changes',
    git_status: 'Checking git status',
    git_tags: 'Listing tags',
    git_merge_squash: 'Merging changes',
    git_worktree_cleanup: 'Cleaning worktree',

    // Research & web
    web_search: 'Searching the web',
    extract_webpage: 'Extracting page content',
    crawl_website: 'Crawling website',
    map_website: 'Mapping website',
    browse_website: 'Browsing website',
    download_from_website: 'Downloading from web',
    research_topic: 'Researching topic',
    search_papers: 'Searching papers',
    download_paper: 'Downloading paper',
    get_paper_info: 'Getting paper info',

    // Browser (direct)
    browser_navigate: 'Navigating to page',
    browser_snapshot: 'Capturing page',
    browser_click: 'Clicking element',
    browser_type: 'Typing in browser',
    browser_select: 'Selecting option',
    browser_scroll: 'Scrolling page',
    browser_screenshot: 'Taking screenshot',
    browser_back: 'Going back',
    browser_close: 'Closing browser',

    // Tasks & todos
    task_add: 'Adding task',
    task_complete: 'Completing task',
    task_list: 'Listing tasks',
    next_phase_todos: 'Planning next phase',
    todo_complete: 'Completing todo',
    todo_list: 'Listing todos',
    todo_rewind: 'Rewinding todo',

    // Knowledge base
    kb_write: 'Writing to knowledge base',
    kb_update: 'Updating knowledge',
    kb_read: 'Reading knowledge',
    kb_list: 'Listing knowledge',
    kb_search: 'Searching knowledge',
    kb_related: 'Finding related knowledge',

    // Citation
    cite_document: 'Citing document',
    cite_web: 'Citing web source',
    list_sources: 'Listing sources',
    search_library: 'Searching library',

    // Communication & delegation
    send_message: 'Sending message',
    delegate_agent: 'Delegating to subagent',
    wait_agent: 'Waiting for subagent',
    message_agent: 'Messaging subagent',
    stop_agent: 'Stopping subagent',
    list_agents: 'Listing subagents',
    list_peers: 'Looking for other agents',
    message_peer: 'Messaging another agent',

    // Job lifecycle
    mark_complete: 'Marking complete',
    job_complete: 'Completing job',
};

/**
 * Terse nouns for the folded-chip count line ("24× searches · 6× thoughts").
 * Deliberately separate from CATEGORY_LABELS below: those are gerund phrases
 * ("Working with files") that read as a heading and don't compose with a
 * leading count. Resolution order matches toolLabel(): i18n key
 * `chat.categoryNouns[One].<key>` first, these maps as fallback.
 *
 * Singular and plural are two flat maps rather than an ICU plural rule because
 * no messageformat plugin is wired into transloco here, and pulling one in for
 * a count line isn't worth a dependency. Both maps must stay key-for-key with
 * each other and with the i18n files.
 */
const CATEGORY_NOUNS_ONE: Record<string, string> = {
    workspace: 'file',
    skills: 'skill',
    git: 'git op',
    shell: 'command',
    research: 'search',
    browser_direct: 'browser step',
    core: 'task',
    tasks: 'task',
    // The group's name in rows written before it became `tasks`.
    session_task: 'task',
    knowledge: 'KB op',
    citation: 'citation',
    sql: 'query',
    mongodb: 'query',
    graph: 'graph op',
    cloud: 'cloud op',
    communication: 'message',
    delegation: 'delegation',
    peers: 'agent lookup',
    orchestrator: 'fleet op',
    evaluation: 'eval',
    agent_catalog: 'catalog lookup',
    canvas: 'canvas step',
    catalog_authoring: 'catalog edit',
    email: 'mail op',
    image_generation: 'image',
    job_control: 'job action',
    job_inspection: 'job lookup',
    loop: 'loop plan',
    memory: 'memory search',
    product_help: 'guide lookup',
    repo: 'repo op',
    webdav: 'WebDAV op',
    workflows: 'automation op',
    thought: 'thought',
    other: 'step',
};

const CATEGORY_NOUNS: Record<string, string> = {
    workspace: 'files',
    skills: 'skills',
    git: 'git ops',
    shell: 'commands',
    research: 'searches',
    browser_direct: 'browser steps',
    core: 'tasks',
    tasks: 'tasks',
    session_task: 'tasks',
    knowledge: 'KB ops',
    citation: 'citations',
    sql: 'queries',
    mongodb: 'queries',
    graph: 'graph ops',
    cloud: 'cloud ops',
    communication: 'messages',
    delegation: 'delegations',
    peers: 'agent lookups',
    orchestrator: 'fleet ops',
    evaluation: 'evals',
    agent_catalog: 'catalog lookups',
    canvas: 'canvas steps',
    catalog_authoring: 'catalog edits',
    email: 'mail ops',
    image_generation: 'images',
    job_control: 'job actions',
    job_inspection: 'job lookups',
    loop: 'loop plans',
    memory: 'memory searches',
    product_help: 'guide lookups',
    repo: 'repo ops',
    webdav: 'WebDAV ops',
    workflows: 'automation ops',
    // Not a tool category — reasoning gets its own bucket in the count line.
    thought: 'thoughts',
    // Tool calls with no category (older history rows predate the field).
    other: 'steps',
};

/** Categories shown on a chip before the rest roll into "+N more". */
const CHIP_CATEGORY_CAP = 4;

const CATEGORY_LABELS: Record<string, string> = {
    workspace: 'Working with files',
    skills: 'Using skills',
    git: 'Version control',
    shell: 'Running commands',
    research: 'Research & browsing',
    browser_direct: 'Browsing',
    core: 'Task management',
    tasks: 'Task management',
    session_task: 'Task management',
    knowledge: 'Knowledge base',
    citation: 'Citations & sources',
    sql: 'Database queries',
    mongodb: 'Database queries',
    graph: 'Knowledge graph',
    cloud: 'Cloud storage',
    communication: 'Communication',
    delegation: 'Delegating work',
    peers: 'Other agents',
    orchestrator: 'Fleet management',
    evaluation: 'Evaluation',
};

/**
 * Pure decision helpers for the session-startup UX. Exported (and unit
 * tested in persistent-chat.component.spec.ts) so the logic is verified
 * without a full component render — see automations-page.component.spec.ts
 * for the same split.
 */

/**
 * Whether the slim startup banner should show: only once a turn already
 * exists while the session is still starting (a queued message, or a resumed
 * session's history). The @empty centered card covers the no-turns case, so
 * the two are mutually exclusive — the card never floats over the message
 * list (the old .startup-wrapper.resume overlay bug). Hides automatically
 * when the session goes ready (isStartingSession → false).
 */
export function isStartupBannerVisible(isStartingSession: boolean, turnCount: number): boolean {
    return isStartingSession && turnCount > 0;
}

/** Keep manual recovery visible after a stream fails, even for a newly
 *  created thread with no completed turn yet. End and startup own their
 *  separate controls. */
export function shouldShowReconnectBanner(
    connection: 'disconnected' | 'connecting' | 'connected' | 'error',
    status: string | null,
    sessionReady: boolean,
    retryAttempt: number,
    turnCount: number,
): boolean {
    return sessionReady
        && ['created', 'active', 'awaiting_user'].includes(status ?? '')
        && connection !== 'connected'
        && (retryAttempt > 0 || (connection === 'disconnected' && status === 'active' && turnCount > 0));
}

/** The reconnect banner's retry line. The session stream retries without a
 *  limit (`reconnectMaxAttempts` is -1), and "attempt 1 of -1" says nothing;
 *  only a positive limit is worth naming. */
export function reconnectRetryingKey(maxAttempts: number): string {
    return maxAttempts > 0 ? 'chat.disconnected.retrying' : 'chat.disconnected.retryingUnbounded';
}

/** Queued-turn bubble escalation: NN/g's 10 s attention limit, then an
 *  elapsed counter from 60 s. Time-based only — never a queue position. The
 *  elapsed counter counts from the send; the notice too, except after a wake,
 *  when it counts from the workspace's return (awaitingNoticeElapsedMs). */
export const QUEUE_BUSY_AFTER_MS = 10_000;
export const QUEUE_ELAPSED_AFTER_MS = 60_000;
export type QueueWaitTier = 'fresh' | 'busy' | 'long';

export function queueWaitTier(elapsedMs: number): QueueWaitTier {
    if (elapsedMs >= QUEUE_ELAPSED_AFTER_MS) return 'long';
    if (elapsedMs >= QUEUE_BUSY_AFTER_MS) return 'busy';
    return 'fresh';
}

/** Which notice the queued bubble shows under its waiting line. A stalled
 *  chat pool (no executor taking messages) overrides the other wordings at
 *  every tier; otherwise today's tiers apply, and past the first one a
 *  workspace being brought back says so instead of "busy". */
export type QueuedNotice = 'unavailable' | 'busy' | 'waking' | null;

export function queuedNotice(tier: QueueWaitTier, poolStalled: boolean,
                             workspaceWaking = false): QueuedNotice {
    if (poolStalled) return 'unavailable';
    if (tier === 'fresh') return null;
    return workspaceWaking ? 'waking' : 'busy';
}

/** m:ss for the queued-turn elapsed counter. */
export function formatQueueWait(elapsedMs: number): string {
    const s = Math.max(0, Math.floor(elapsedMs / 1000));
    return `${Math.floor(s / 60)}:${(s % 60).toString().padStart(2, '0')}`;
}

/**
 * Whether the composer should accept input: while connected OR while the
 * session is still starting (so the user can type from t=0 and have the
 * message queued + auto-sent on session.state). Deliberately false during a
 * mid-session reconnect (connected=false, starting=false) — markSessionReady
 * flushes the pending queue only once, so a message queued then would never
 * send.
 */
/**
 * Map the reading-width preference to the `--chat-content-width` CSS value.
 * `full` → `none` removes the cap (full-bleed); the others are pixel caps.
 */
export function readingWidthToCss(width: ReadingWidth): string {
    switch (width) {
        case 'wide': return '900px';
        case 'full': return 'none';
        default: return '700px';
    }
}

/**
 * Map the text-size preference to the `--chat-body-font-size` CSS value. Only
 * the message body scales; code/tables keep their own fixed sizes.
 */
export function textSizeToCss(size: ChatTextSize): string {
    switch (size) {
        case 'small': return '13px';
        case 'large': return '17px';
        default: return '15px';
    }
}

export function canComposeDuringSession(
    isConnected: boolean,
    isStartingSession: boolean,
    isDraftSession = false,
    isEnded = false,
    isResuming = false,
    isParked = false,
): boolean {
    // A parked unit records new input without reviving it (only an owner
    // Retry or an operator unpark does), so an open box just swallowed the
    // message; the parked bubble carries the way out. Not on an ended or
    // suspended thread: the End funnel settles its unit (a parked one closes
    // to `done`), so a parked block there is stale and sending still resumes;
    // likewise mid-resume, where /connection is about to re-derive it.
    if (isParked && !isEnded && !isResuming) return false;
    // `isEnded` keeps the box live on a resumable session so a user can draft
    // before bringing the agent back. Composing costs nothing; only SENDING
    // resumes (persistent-chat.service.sendMessage), so a half-written message
    // never reserves an agent pod + workspace. `isResuming` covers the window
    // between that send and connect(), which isStartingSession excludes by
    // design (it tests threadStatus !== 'ended').
    return isConnected || isStartingSession || isDraftSession || isEnded || isResuming;
}

export function canSendMessage(canCompose: boolean, text: string, attachmentCount: number): boolean {
    return canCompose && (text.trim().length > 0 || attachmentCount > 0);
}

/**
 * Which label a queued bubble shows for its send stage. One line, one concept:
 * the upload and the POST are phases of the same commitment, so the label
 * changes and the indicator does not. Win32's rule — never reset progress
 * between phases, never reach 100% before the operation completes.
 *
 * `percent` picks the percentage-bearing variant. It is absent (or null)
 * whenever the fraction is unknowable — a file uploading with no computable
 * body length — and then the plain "Uploading 2 of 3…" line is the honest one.
 */
export function uploadStageKey(
    summary: {done: number; total: number; allDone: boolean; percent?: number | null} | null,
): string | null {
    if (!summary || summary.total === 0) return null;
    if (summary.allDone) return 'chat.upload.sending';
    return summary.percent == null ? 'chat.upload.stage' : 'chat.upload.stagePercent';
}

/**
 * The coarse twin of a stage key: what the polite live region says.
 *
 * The visible label updates ~4×/s once a percentage is in it, and a live
 * region that re-reads "34%… 36%… 39%" is unusable. Stripping the percentage
 * makes the announced string change only when a file lands or the phase flips,
 * which is exactly the pace a screen reader wants. The percentage is still
 * reachable on demand via the progressbar's aria-valuetext.
 */
export function uploadStageAnnounceKey(key: string): string {
    return key === 'chat.upload.stagePercent' ? 'chat.upload.stage' : key;
}

/** What the queued bubble's stage line needs to render itself. */
export interface UploadStageView {
    /** Visible label key — may carry the percentage. */
    key: string;
    params: Record<string, string | number>;
    /** Key for the polite live region: the same line minus the percentage. */
    announceKey: string;
    /** Whether THIS item draws the send indicator (only the outbox head does). */
    bar: boolean;
    /** Indicator position 0-100, or null for indeterminate. */
    percent: number | null;
}

/**
 * The full stage-line decision for a queued bubble, covering both queue
 * positions the outbox actually produces — `_flushOutbox` only ever touches
 * `outbox()[0]`, so a non-head item's own files sit untouched at `'queued'`
 * for as long as it waits.
 *
 * The head reports its own progress via `uploadStageKey`, unchanged. A
 * non-head item's own summary is deliberately never consulted: showing its
 * files would read "Uploading 0 of n…" for work that has not started and
 * never lies about being in flight. The honest line names what it is
 * actually blocked on — the head's first not-yet-`done` file — matching
 * `knowledge-base/knowledge/features/session_attachment_send_flow.md`'s "Waiting for
 * Zeugniss.pdf…" example (the Signal #3720 case: a FIFO queue silently
 * swallowing a message typed behind a big upload). If the head has no files
 * of its own (a plain text send ahead of it), there is nothing honest to
 * name, so this falls back to the bubble's plain queued treatment.
 */
export function uploadStageFor(
    isHead: boolean,
    ownSummary: {done: number; total: number; allDone: boolean; percent?: number | null} | null,
    headBlockingFileName: string | null,
): {key: string; params: Record<string, string | number>} | null {
    if (isHead) {
        const key = uploadStageKey(ownSummary);
        if (!key || !ownSummary) return null;
        const params: Record<string, string | number> = {
            done: ownSummary.done,
            total: ownSummary.total,
        };
        // Only when a percentage is actually known — the plain key ignores the
        // param, but shipping a stale one invites a future template to read it.
        if (ownSummary.percent != null) params['percent'] = ownSummary.percent;
        return {key, params};
    }
    return headBlockingFileName ? {key: 'chat.upload.waitingOn', params: {name: headBlockingFileName}} : null;
}

/**
 * The attachments a chip row shows: a dictation recording is uploaded and named
 * to the agent, but never shown (dictation_composer_redesign.md D1).
 */
export function withoutDictation<T extends {dictation?: boolean}>(list: readonly T[] | null | undefined): T[] {
    return (list ?? []).filter((item) => !item.dictation);
}

/** A short tap on supporting phones (Android); a no-op elsewhere (iOS has no Vibration API). */
function haptic(): void {
    try {
        navigator.vibrate?.(12);
    } catch {
        // Some embedded browsers throw instead of ignoring it.
    }
}

/** One transcription in flight and the composer it belongs to. */
interface TranscriptionRun {
    /** A thread id, or null for the landing draft. */
    readonly owner: string | null;
    /** Set by ✕ / Esc while transcribing; the result is then dropped. */
    cancelled: boolean;
    /** Aborts the HTTP request. */
    readonly cancel$: Subject<void>;
}

/**
 * Enter-key semantics: physical keyboards send on plain Enter (Shift+Enter
 * for a newline); on touch devices Enter always inserts a newline — the
 * virtual-keyboard Enter sits where a thumb expects "new line", and the send
 * button is the send affordance.
 */
export function shouldSendOnEnter(shiftKey: boolean, isMobileDevice: boolean): boolean {
    return !shiftKey && !isMobileDevice;
}

/**
 * The startup step to surface in the banner: the active one, or the last
 * step as a fallback when none is active (the brief gap where every phase is
 * recorded done before sessionReady flips). Null for an empty list.
 */
export function pickCurrentStartupStep<T extends {state: string}>(steps: readonly T[]): T | null {
    return steps.find((s) => s.state === 'active') ?? steps[steps.length - 1] ?? null;
}

/**
 * The running-command cards to surface on (re)attach: one per in-flight tool
 * call that is not already rendered inside a visible turn. A call shown in a
 * turn (warm reconnect) is suppressed so it isn't double-shown; one that isn't
 * (cold reload mid-turn, where the in-flight turn isn't in REST history yet)
 * gets a card. Several at once for a parallel batch, e.g. a subagent fan-out.
 */
export function pickRunningCommandCards(
    runningTools: readonly RunningToolInfo[],
    turns: readonly Turn[],
): RunningToolInfo[] {
    if (runningTools.length === 0) return [];
    const rendered = new Set<string>();
    for (const turn of turns) {
        if (!isAssistantTurn(turn)) continue;
        for (const ev of turn.events) {
            if (ev.kind === 'tool_call') rendered.add(ev.id);
        }
    }
    return runningTools.filter((rt) => !rendered.has(rt.id));
}

/**
 * Full argument content for one pending permission call — every arg, in
 * full, joined as "key: value, key: value". This is the entire safety model
 * for the batch approval card: "Approve all" runs every call shown,
 * including a destructive shell command, so nothing here may ever be
 * truncated. A long value wraps and the row list scrolls instead
 * (.permission-args / .permission-list in persistent-chat.component.scss)
 * — it must never be clipped out of the DOM.
 */
export function formatPermissionArgs(args: Record<string, unknown> | null | undefined): string {
    const safe = args ?? {};
    return Object.entries(safe)
        .map(([k, v]) => `${k}: ${typeof v === 'string' ? v : JSON.stringify(v)}`)
        .join(', ');
}

/** Title key for the approval card: singular reads oddly as "1 tool(s)". */
export function permissionTitleKey(count: number): string {
    return count === 1 ? 'chat.permission.singleTitle' : 'chat.permission.batchTitle';
}

/** Approve-button key. "Approve all" on a lone call implies hidden extras. */
export function permissionApproveKey(count: number): string {
    return count === 1 ? 'chat.permission.approve' : 'chat.permission.approveAll';
}

/** Tools whose approval starts a subagent that then asks for nothing
 *  (tool_permission_tiers.md, D10): the card says so. */
const UNATTENDED_CHILD_TOOLS = new Set(['delegate_agent', 'message_agent']);

/** A one-line note under an approval row, or null for none. */
export function permissionNoteKey(tool: string): string | null {
    return UNATTENDED_CHILD_TOOLS.has(tool) ? 'chat.permission.childRunsUnattended' : null;
}

/** The workspace-upgrade card to render, or null when there's nothing to show. */
export type WorkspaceOfferCard =
    | {state: 'provisioning'; tier: string; elapsed?: number; willContinue: boolean}
    | {state: 'offer'; tier: string; reason: string}
    | null;

/**
 * Pick the workspace-upgrade card state. Provisioning strictly wins over a live
 * offer so the two can never render at once — upgradeWorkspace() clears the
 * offer synchronously today, but the invariant shouldn't depend on that
 * ordering holding.
 */
export function pickWorkspaceOfferCard(
    offer: {tier: string; reason: string} | null,
    inProgress: {tier: string; elapsed?: number} | null,
    willContinue: boolean,
): WorkspaceOfferCard {
    if (inProgress) {
        return {
            state: 'provisioning',
            tier: inProgress.tier,
            elapsed: inProgress.elapsed,
            willContinue,
        };
    }
    if (offer) return {state: 'offer', tier: offer.tier, reason: offer.reason};
    return null;
}

/**
 * The composer text to show when declining an upgrade offer. Never clobbers
 * what the user has already typed — unlike pickSuggestion, which assigns
 * unconditionally because it only ever fires against an empty landing composer.
 */
export function composeDenyPrefill(existingText: string, starter: string): string {
    return existingText.trim().length > 0 ? existingText : starter;
}

/** True when the composer text is the /rewind command (any casing, with or
 *  without trailing arguments — arguments are ignored, the picker decides). */
export function isRewindCommand(text: string): boolean {
    return text.toLowerCase().split(/\s+/)[0] === '/rewind';
}

/**
 * User turns eligible as rewind targets, newest first — the /rewind picker's
 * list. Same gate as the inline hover button: only historical turns (already
 * persisted server-side) that are not still queued in the send outbox can
 * anchor a rewind.
 */
export function pickRewindCandidates(turns: readonly Turn[], outboxIds: ReadonlySet<string>): UserTurn[] {
    const users: UserTurn[] = [];
    for (const turn of turns) {
        if (turn.kind === 'user' && turn.historical && !outboxIds.has(turn.id)) {
            users.push(turn);
        }
    }
    return users.reverse();
}

/** Show the picker's filter input only when the list is long enough that
 *  scanning beats scrolling; short sessions keep the plain hint line. */
export const REWIND_FILTER_MIN_CANDIDATES = 6;

/** Case-insensitive substring filter over picker candidates. An empty or
 *  whitespace query keeps everything. */
export function filterRewindCandidates(candidates: readonly UserTurn[], query: string): UserTurn[] {
    const q = query.trim().toLowerCase();
    if (!q) return [...candidates];
    return candidates.filter((t) => t.content.toLowerCase().includes(q));
}

/**
 * Date-aware timestamp for the rewind surfaces. Sessions span days, so a bare
 * clock time ("19:08") is ambiguous there: today stays time-only, yesterday is
 * labeled (caller passes the localized word), older dates get a short
 * localized date — with the year only once it differs.
 */
export function formatRewindStamp(ts: number, now: number, locale: string, yesterdayLabel: string): string {
    const d = new Date(ts);
    const n = new Date(now);
    const hm = `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`;
    const sameDay = (a: Date, b: Date) =>
        a.getFullYear() === b.getFullYear() && a.getMonth() === b.getMonth() && a.getDate() === b.getDate();
    if (sameDay(d, n)) return hm;
    const yesterday = new Date(n);
    yesterday.setDate(n.getDate() - 1);
    if (sameDay(d, yesterday)) return `${yesterdayLabel} ${hm}`;
    const opts: Intl.DateTimeFormatOptions = {month: 'short', day: 'numeric'};
    if (d.getFullYear() !== n.getFullYear()) opts.year = 'numeric';
    return `${new Intl.DateTimeFormat(locale || undefined, opts).format(d)}, ${hm}`;
}

/**
 * How many visible messages (user + assistant turns; system lines and
 * compaction markers don't read as "messages") come after the target — what a
 * conversation rewind hides besides returning the target prompt itself to the
 * composer. -1 when the target isn't in the loaded window.
 */
export function countTurnsAfter(turns: readonly Turn[], targetId: string): number {
    const at = turns.findIndex((t) => t.id === targetId);
    if (at === -1) return -1;
    let count = 0;
    for (let i = at + 1; i < turns.length; i++) {
        const kind = turns[i].kind;
        if (kind === 'user' || kind === 'assistant') count++;
    }
    return count;
}

/**
 * Decide whether the IDE button should open code-server, and to which URL.
 * Returns the code-server URL only when the workspace is active; null
 * otherwise — including when the pre-flight status fetch returned null (a
 * swallowed 401 the auth interceptor has already turned into a re-login).
 */
export function pickCodeServerUrlToOpen(status: IdeSessionStatus | null): string | null {
    return status?.status === 'active' && status.code_server_url
        ? status.code_server_url
        : null;
}

/**
 * Whether this session's workspace is something the SSH gateway can reach.
 * The SSH button used to render off `capabilities.sshGateway()` alone and so
 * appeared on sessions with no container-backed workspace at all (connecting
 * answers `srw: this session has no workspace yet`). Reachability is the same
 * signal the IDE button reads: `active` and `restoring` mean a pod exists or
 * is being made, and a typed refusal `code` means the IDE advertisement was
 * withheld from a pod that IS ready (contain_ide_status_for only downgrades
 * payloads that were about to advertise a URL) — where SSH is exactly the
 * working fallback.
 */
export function sshWorkspaceReachable(
    status: IdeSessionStatus | null,
    lifecycle?: {state: string} | null,
): boolean {
    if (lifecycle) return lifecycle.state !== 'unsupported';
    if (!status) return false;
    return status.status === 'active' || status.status === 'restoring' || !!status.code;
}

/**
 * Pull file payloads out of a paste's clipboard items (#11 paste-to-attach),
 * dropping the `kind: 'string'` entries (plain text / HTML) so a text paste
 * falls through to the textarea untouched. Clipboard images frequently arrive
 * as a nameless blob — synthesize a stable, collision-free filename so the
 * attachment chip has a label and the agent hint reads sensibly. Pure and
 * DOM-creation-free (takes the item list, takes `now` instead of calling
 * Date.now()) so the selection logic is unit-testable; the component handler
 * does the async preview + signal update.
 */
export function extractClipboardFiles(
    items: DataTransferItemList | null | undefined,
    now: number,
): File[] {
    if (!items) return [];
    const files: File[] = [];
    for (const item of Array.from(items)) {
        if (item.kind !== 'file') continue;
        const file = item.getAsFile();
        if (!file) continue;
        if (file.name) {
            files.push(file);
        } else {
            const ext = (file.type.split('/')[1] || 'bin').split(';')[0];
            files.push(
                new File([file], `pasted-${now}-${files.length}.${ext}`, {
                    type: file.type,
                    lastModified: now,
                }),
            );
        }
    }
    return files;
}

/**
 * Turn a createFilePreviews() rejection list into a single translation key +
 * params for the composer's `chat.attachmentError` banner. Only one message
 * can show at a time, so when a selection trips both reasons at once the
 * size rejection wins: a file that silently exceeded the byte cap is more
 * surprising than one dropped for the (generous, 20-file) composer count
 * cap, and the count message doesn't need a filename anyway. Pure so it's
 * unit-testable without mounting PersistentChatComponent (NG0951).
 */
export function describeAttachmentRejection(
    rejected: readonly RejectedFile[],
): {key: string; params?: Record<string, unknown>} | null {
    if (rejected.length === 0) return null;
    const oversized = rejected.find((r) => r.reason === 'size');
    return oversized
        ? {key: 'chat.upload.tooLarge', params: {name: oversized.name}}
        : {key: 'chat.upload.tooManyFiles'};
}

/**
 * Scroll-pin geometry. Extracted as pure functions because jsdom has no layout
 * engine — every geometry read there returns 0 — so the *decisions* are unit
 * tested here and the *wiring* is verified in a real browser. See
 * knowledge-base/knowledge/issues/cockpit_session_scroll_pin_misses_late_height_changes.md
 * §"Verification plan".
 */

/** How close to the bottom still counts as "following". */
export const NEAR_BOTTOM_PX = 80;

/**
 * Whether the viewport is close enough to the bottom to count as following it.
 * 80px sits in the practitioner band (use-stick-to-bottom 70, Vercel 100,
 * Element 200); it is the long-standing value here and is kept deliberately.
 */
export function isNearBottom(
    scrollTop: number,
    scrollHeight: number,
    clientHeight: number,
    threshold: number = NEAR_BOTTOM_PX,
): boolean {
    return scrollHeight - scrollTop - clientHeight < threshold;
}

/**
 * The scrollTop that actually parks the viewport at the bottom.
 *
 * NOT `scrollHeight` — that is not a valid scrollTop. Browsers clamp it, so it
 * looks like it works, but you write X and read back Y, and `onMessagesScroll`
 * then recomputes `autoScroll` from the clamped value. Clamped to 0 so a
 * shorter-than-viewport list yields a real coordinate rather than a negative.
 */
export function pinTarget(scrollHeight: number, clientHeight: number): number {
    return Math.max(0, scrollHeight - clientHeight);
}

/**
 * Whether a height change should re-pin the viewport to the bottom. Both guards
 * matter: `autoScroll` is the user's follow intent, and `isRestoringScroll`
 * covers the prepend path, which deliberately parks the viewport mid-list.
 */
export function shouldPin(autoScroll: boolean, isRestoringScroll: boolean): boolean {
    return autoScroll && !isRestoringScroll;
}

/**
 * The language label of a rendered code fence, read back from its
 * `language-…` class. The fence info string is model output, and the markdown
 * sanitizer keeps it inside the class attribute verbatim, so the value is
 * reduced to the characters a language name uses (`c++`, `c#`, `objective-c`,
 * `x.y`) and capped. The label is still set as text, never as markup.
 */
export function codeFenceLanguage(className: string | null | undefined): string {
    const raw = className?.match(/(?:^|\s)language-(\S+)/)?.[1] ?? '';
    return raw.replace(/[^A-Za-z0-9_+.#-]/g, '').slice(0, 32);
}

/**
 * The `<summary>` of a collapsed code block: icon, language label and expand
 * hint, each a text node. Built with DOM calls, not `innerHTML`, because the
 * label comes from model output and this runs after the markdown sanitizer.
 */
export function buildCodeCollapseSummary(doc: Document, lang: string, expandHint: string): HTMLElement {
    const summary = doc.createElement('summary');
    summary.className = 'code-collapse-summary';
    const parts: [string, string][] = [
        ['code-collapse-icon', 'code'],
        ['code-collapse-label', lang || 'code'],
        ['code-collapse-hint', expandHint],
    ];
    for (const [className, text] of parts) {
        const span = doc.createElement('span');
        span.className = className;
        span.textContent = text;
        summary.appendChild(span);
    }
    return summary;
}

/**
 * Header-fold geometry. Same reason as the scroll pin above: the decision is
 * pure and unit tested, the wiring is a browser check.
 *
 * Inline space the left group keeps before the actions fold: its fixed chrome
 * (sidebar toggle, back, icon, session id, status dot + label ≈ 260px) plus a
 * still-readable slice of the session title (≈ 120px). This is the only knob,
 * and it means "fold once the title would be squeezed below ~120px" — NOT a
 * pane breakpoint. The right value scales with the header's chrome, not with
 * any device width.
 */
export const HEADER_LEFT_RESERVE_PX = 380;

/**
 * Slack required to unfold again. Without it the two states sit one pixel apart
 * and a slow gutter drag flickers the header between them.
 */
export const HEADER_FOLD_HYSTERESIS_PX = 24;

/**
 * Whether the header's action row should collapse into the `⋮` overflow menu.
 *
 * `folded` is the CURRENT state and it is not decoration: folding shrinks the
 * row to ~150px, which would otherwise "prove" there is room, unfold, overflow,
 * and fold again. So the caller passes the row's natural (unfolded) width — the
 * last one it measured while unfolded — and unfolding additionally demands
 * `hysteresis` px of slack.
 */
export function shouldFoldHeaderActions(
    headerInnerWidth: number,
    actionsNaturalWidth: number,
    folded: boolean,
    reserve: number = HEADER_LEFT_RESERVE_PX,
    hysteresis: number = HEADER_FOLD_HYSTERESIS_PX,
): boolean {
    const room = headerInnerWidth - reserve;
    return actionsNaturalWidth + (folded ? hysteresis : 0) > room;
}


/**
 * Composer draft persistence — survive a full-page reload (e.g. the auth
 * redirect that fires when a BFF session genuinely expires) without losing an
 * unsent message. Keyed by thread id in sessionStorage: per-tab, survives the
 * same-tab OIDC round-trip + reload, and auto-clears when the tab closes.
 * Writes are synchronous (no debounce) so the latest text is always persisted
 * before any abrupt navigation. Every call is best-effort — storage can throw
 * (private mode / quota) and a lost draft must never break the composer.
 */
const DRAFT_KEY_PREFIX = 'cockpit:draft:';

export function draftKey(threadId: string): string {
    return `${DRAFT_KEY_PREFIX}${threadId}`;
}

export function saveDraft(threadId: string | null, text: string): void {
    if (!threadId) return;
    try {
        if (text && text.trim()) {
            sessionStorage.setItem(draftKey(threadId), text);
        } else {
            sessionStorage.removeItem(draftKey(threadId));
        }
    } catch {
        /* storage unavailable / quota — drafts are best-effort */
    }
}

export function loadDraft(threadId: string | null): string {
    if (!threadId) return '';
    try {
        return sessionStorage.getItem(draftKey(threadId)) ?? '';
    } catch {
        return '';
    }
}

export function clearDraft(threadId: string | null): void {
    if (!threadId) return;
    try {
        sessionStorage.removeItem(draftKey(threadId));
    } catch {
        /* noop */
    }
}

/**
 * The New chat screen's composer text has no thread yet, so it gets one fixed
 * slot under the same prefix, `cockpit:draft:landing` (thread ids are UUIDs,
 * so it never meets one). Restored on `/`, moved to the session that
 * `/sessions/new` creates, cleared by the landing's own first send
 * (legion_view_on_the_new_chat_landing.md § The header and the input).
 */
export const LANDING_DRAFT_ID = 'landing';

/**
 * Where the composer keeps its text: the thread's slot, the landing's while
 * this chat is the landing route's draft, or nowhere. `onLandingRoute` keeps
 * the landing's text out of a session page that mounts while the service is
 * still in the draft state (the session's own connect is one read away).
 */
export function composerDraftId(
    threadId: string | null,
    onLandingRoute: boolean,
    isDraftSession: boolean,
): string | null {
    if (threadId) return threadId;
    return onLandingRoute && isDraftSession ? LANDING_DRAFT_ID : null;
}

/** `/sessions/new` created `threadId`: the landing's text goes with it, unsent,
 *  and the session's composer restores it (the restore effect). */
export function moveLandingDraft(threadId: string): void {
    const text = loadDraft(LANDING_DRAFT_ID);
    if (!text) return;
    saveDraft(threadId, text);
    clearDraft(LANDING_DRAFT_ID);
}

/**
 * What the header's Settings button does, or null where it is hidden: on a
 * new session it opens the Advanced options page (`/sessions/new`), on a live
 * one the settings pane. A session that exists but is not connected
 * (starting, ended, suspended) has no button: the pane is disabled then.
 */
export type HeaderSettingsAction = 'advanced' | 'pane' | null;

export function headerSettingsAction(isDraftSession: boolean, isConnected: boolean): HeaderSettingsAction {
    if (isDraftSession) return 'advanced';
    return isConnected ? 'pane' : null;
}

/**
 * The Settings button shows its icon alone when the header has no room: the
 * measured overflow, the same pair the ended session's Files buttons use. On
 * a live session the phone folds it as well (`headerCompact`); a new
 * session's header has room, so there only the measurement decides.
 */
export function headerSettingsIconOnly(isDraftSession: boolean, isMobile: boolean, overflow: boolean): boolean {
    return isDraftSession ? overflow : isMobile || overflow;
}

/** What the composer's placeholder depends on, read from the chat's state. */
export interface ComposerPlaceholderState {
    draft: boolean;
    mobile: boolean;
    reconnecting: boolean;
    resuming: boolean;
    threadStatus: string | null;
    parked: boolean;
    /** Parked over tool calls whose result is unknown. */
    parkedOverUnknownResults: boolean;
    parkedRetryable: boolean;
    starting: boolean;
    connected: boolean;
    interrupting: boolean;
    streaming: boolean;
    awaitingTurn: boolean;
}

/**
 * The composer's placeholder key. On a new session it is the landing's hint
 * (the old subtitle, D16) and drops the Enter/Shift+Enter keys, which come
 * back once the session is live.
 */
export function composerPlaceholderKey(s: ComposerPlaceholderState): string {
    if (s.draft) return s.mobile ? 'chat.input.draftMobile' : 'chat.input.draft';
    if (s.reconnecting) return 'chat.input.reconnecting';
    // Sending has a side effect here (it brings the agent back), so say so
    // rather than letting the default "Enter to send" imply it's free.
    if (s.resuming) return 'chat.input.resuming';
    if (s.threadStatus === 'ending') return 'chat.input.ending';
    if (s.threadStatus === 'ended') return 'chat.input.endedSendResumes';
    if (s.threadStatus === 'suspended') return 'chat.input.suspendedSendResumes';
    // A parked unit needs a retry — say so, not "waiting". A park an owner
    // may NOT revive (claim-loss hold, stop markers, a non-retryable
    // reason) renders no Retry button, so it must not name a retry either:
    // only an operator's admin unpark clears it. Ahead of the starting/
    // connecting copy — a reloaded parked session is still "starting",
    // since a park is no readiness evidence — because the composer is
    // closed while parked (canComposeDuringSession) and this line says why.
    if (s.parked) {
        // Parked over cut-off tool calls: the owner's Continue / Stop
        // card above is the way out, not an administrator.
        if (s.parkedOverUnknownResults) return 'chat.input.parkedDecide';
        return s.parkedRetryable ? 'chat.input.parked' : 'chat.input.parkedBlocked';
    }
    if (s.starting) return 'chat.input.sessionStarting';
    if (!s.connected) return 'chat.input.connect';
    if (s.interrupting) return 'chat.input.stopping';
    if (s.streaming) return 'chat.input.working';
    // isAwaitingTurn: the send is accepted but no agent has picked it up
    // yet — say "waiting", not "working"; the queued bubble carries the
    // escalation copy.
    if (s.awaitingTurn) return 'chat.input.queued';
    // Mobile keyboards send newline on Enter, so the desktop key hints are wrong there.
    return s.mobile ? 'chat.input.defaultMobile' : 'chat.input.default';
}

/** Send's tooltip: Stop while a turn runs; on a new session whose defaults
 *  are still loading, why Send is disabled. */
export function sendButtonTitleKey(streaming: boolean, draftDefaultsLoading: boolean): string {
    if (streaming) return 'chat.composer.stop';
    return draftDefaultsLoading ? 'chat.draft.defaultsLoading' : 'chat.composer.send';
}

/** The line with Retry above the input (D18): a new session whose defaults
 *  failed to load. A refused start's recovery card keeps its own control. */
export function draftDefaultsRetryShown(isDraftSession: boolean, defaultsError: boolean, outboxLength: number): boolean {
    return isDraftSession && defaultsError && outboxLength === 0;
}


@Component({
    selector: 'app-persistent-chat',
    standalone: true,
    imports: [
        FormsModule,
        NgTemplateOutlet,
        DatePipe,
        MarkdownComponent,
        ExternalImageDirective,
        AttachmentThumbComponent,
        CitationRefDirective,
        WorkspaceFileLinkDirective,
        KatexDirective,
        SidebarToggleComponent,
        TranslocoPipe,
        AppButtonComponent,
        AppIconButtonComponent,
        AppMenuComponent,
        AppMenuItemComponent,
        AppMenuTriggerDirective,
        AppBadgeComponent,
        MemoryNameComponent,
        AppIconComponent,
        AppDialogComponent,
        AppToolCardComponent,
        JobBatchCardComponent,
        DelegateBatchCardComponent,
        AppReadAloudComponent,
        AppInlineEditableTextComponent,
        CitationsPanelComponent,
        CloudReviewDialogComponent,
        CloudReviewBannerComponent,
    CloudFoldersNoticeComponent,
        DraftTargetComponent,
        SessionCostComponent,
        McpQuestionCardComponent,
        SshConnectPanelComponent,
        ChatEmptyStateComponent,
        SessionFollowupsComponent,
        SessionHelpComponent,
    ],
    template: `
    <div class="chat-container"
         [style.--chat-content-width]="chatWidthValue()"
         [style.--chat-body-font-size]="chatTextSizeValue()">
      <!-- Drag-and-drop overlay (covers the chat area while files are being dragged) -->
      @if (isDragOver()) {
        <div class="drop-overlay" aria-hidden="true">
          <div class="drop-overlay-card">
            <app-icon size="lg" class="drop-overlay-icon">cloud_upload</app-icon>
            <span class="drop-overlay-text">{{ 'chat.composer.dropHint' | transloco }}</span>
          </div>
        </div>
      }

      <!-- Header -->
      <!-- Who the session is, when it was started with a memory: beside the
           title, and on a phone, whose header has no room left, below it. -->
      <ng-template #sessionMemory>
        @if (chat.sessionMemory(); as who) {
          <span class="header-memory" data-testid="session-memory">
            <app-icon size="xs">psychology</app-icon>
            <app-memory-name [memory]="who.memory" [projectId]="who.projectId" />
          </span>
        }
      </ng-template>
      <div class="chat-header" #chatHeaderEl>
        <div class="header-left">
          <app-sidebar-toggle />
          <span class="header-title">
            @if (chat.threadId(); as tid) {
              <app-inline-editable-text
                [value]="chat.sessionTitle() || ('chat.defaultTitle' | transloco)"
                [clickToEdit]="true"
                [ariaLabel]="'common.rename' | transloco"
                (save)="onRenameSession(tid, $event)"
              />
            } @else {
              {{ chat.sessionTitle() || ('chat.defaultTitle' | transloco) }}
            }
          </span>
          @if (!viewport.isMobile()) {
            <ng-container [ngTemplateOutlet]="sessionMemory" />
          }
          <!-- A new session has nothing to connect yet: no dot, and no
               "Disconnected" for a screen reader. -->
          @if (!chat.isDraftSession()) {
            <span class="status-dot" [class]="connectionClass()" [title]="connectionLabel()"></span>
            <span class="status-announce">{{ connectionLabel() }}</span>
          }

          @if (chat.isConnected()) {
            <!-- Danger first, deliberately: app-badge is flex-shrink:0 +
                 white-space:nowrap and .header-left has no overflow
                 fallback, so under width pressure the title ellipsizes to
                 nothing and then the LAST badges clip silently. A degraded
                 cloud sync (the user's files may not be saving) must never
                 be the one that clips. -->
            @if (chat.cloudSyncDegraded()) {
              <app-badge tone="danger" size="sm" [title]="'chat.status.cloudSyncOffTooltip' | transloco">
                {{ 'chat.status.cloudSyncOff' | transloco }}
              </app-badge>
            }
            @if (chat.modelName()) {
              <app-badge tone="accent" size="sm" role="button" tabindex="0"
                         [title]="'chat.header.settingsTooltip' | transloco"
                         (click)="settingsRequested.emit('model')"
                         (keydown.enter)="settingsRequested.emit('model')"
                         (keydown.space)="$event.preventDefault(); settingsRequested.emit('model')">{{ chat.modelName() }}</app-badge>
            }
            <app-badge tone="accent" size="sm" role="button" tabindex="0"
                       [title]="'chat.header.settingsTooltip' | transloco"
                       (click)="settingsRequested.emit(undefined)"
                       (keydown.enter)="settingsRequested.emit(undefined)"
                       (keydown.space)="$event.preventDefault(); settingsRequested.emit(undefined)">{{ permissionModeLabelKey() | transloco }}</app-badge>

            <!-- Transient conditions: conditional and usually absent, so they cost
                 nothing when nothing is wrong. -->
            @if (chat.compaction(); as comp) {
              <app-badge tone="warning" size="sm">{{ 'chat.compactionLive.footer' | transloco:{ current: comp.currentPass > 0 ? comp.currentPass : 1, total: comp.nPasses, elapsed: compactionElapsed() } }}</app-badge>
            }
          }
        </div>
        <div class="header-right" #headerActionsEl>
          <ng-content select="[chatHeaderAction]" />
          <!-- The one visible way to the session settings, on a new session
               and a live one (the chips stay clickable too); the labelled /
               icon-only pair of the Files buttons below. The labelled form is
               named by its visible text (label in name: "Einstellungen" is no
               word of "Sitzungseinstellungen"); only the icon alone carries
               the tooltip as its aria-label. -->
          @if (settingsAction()) {
            @if (settingsIconOnly()) {
              <app-icon-button
                size="sm"
                data-testid="chat-header-settings"
                [ariaLabel]="'chat.header.settingsTooltip' | transloco"
                [tooltip]="'chat.header.settingsTooltip' | transloco"
                (clicked)="openSessionSettings()"
              >
                <app-icon size="sm">tune</app-icon>
              </app-icon-button>
            } @else {
              <button type="button" class="ide-btn" data-testid="chat-header-settings"
                      (click)="openSessionSettings()"
                      [title]="'chat.header.settingsTooltip' | transloco">
                <app-icon size="sm" class="ide-icon">tune</app-icon>
                {{ 'chat.header.settings' | transloco }}
              </button>
            }
          }
          @if (chat.isConnected()) {
            <!-- Secondary controls always fold into one overflow menu now
                 (used to be conditional on headerCompact(), which survives
                 for the ended-session buttons below). Disconnect stays its
                 own visible button, not folded in. -->
            <app-icon-button
              size="sm"
              [ariaLabel]="'chat.header.moreActions' | transloco"
              [appMenuTrigger]="headerMenu"
              menuPlacement="bottom-end"
            >
              <app-icon size="sm">more_vert</app-icon>
            </app-icon-button>
            <app-menu #headerMenu>
              @if (chat.threadId(); as tid) {
                <app-menu-item (activated)="copyThreadId()">{{ 'chat.header.copySessionId' | transloco:{ id: tid.slice(0, 8) } }}</app-menu-item>
              }
              @if (chat.citationsByCid().size > 0) {
                <app-menu-item (activated)="showCitations.update(v => !v)">{{ 'chat.header.citationsButton' | transloco }}</app-menu-item>
              }
              @if (chat.verifiedProjectFolder()) {
                <app-menu-item (activated)="openProjectFiles()">{{ 'chat.header.projectFilesButton' | transloco }}</app-menu-item>
              }
              @if (chat.cloudSessionUrl() || chat.ncSessionFolder()) {
                <app-menu-item (activated)="openSessionFiles()">{{ sessionFilesLabelKey() | transloco }}</app-menu-item>
              }
              @if (ideStatus()?.gitea_url; as giteaUrl) {
                <app-menu-item (activated)="openIde(giteaUrl)">{{ 'chat.header.gitButton' | transloco }}</app-menu-item>
              }
              @if (chat.workspaceLifecycle() && chat.workspaceLifecycle()?.state !== 'unsupported') {
                <app-menu-item (activated)="openVmCodeServer()">{{ 'chat.header.ideButton' | transloco }}</app-menu-item>
              } @else if (ideStatus()?.status === 'active' && ideStatus()?.code_server_url) {
                <app-menu-item (activated)="openCodeServer()">{{ 'chat.header.ideButton' | transloco }}</app-menu-item>
              }
              @if (!chat.workspaceLifecycle() && ideStatus()?.status === 'restoring') {
                <app-menu-item [disabled]="true">{{ 'chat.header.ideLoadingTooltip' | transloco }}</app-menu-item>
              }
              @if (sshButtonVisible()) {
                <app-menu-item (activated)="showSshPanel.update(v => !v)">{{ 'chat.header.sshButton' | transloco }}</app-menu-item>
              }
            </app-menu>
            <!-- A folded header (a phone, a narrow pane) shows Disconnect as
                 its icon alone, as it does Settings: labelled, it took the
                 room of the sidebar toggle and the connection dot at 360 and
                 320 px (measured 2026-12-08). -->
            @if (headerCompact()) {
              <app-icon-button
                size="sm"
                data-testid="chat-header-disconnect"
                [loading]="isDisconnecting()"
                [ariaLabel]="(isDisconnecting() ? 'chat.header.disconnecting' : 'chat.header.disconnect') | transloco"
                [tooltip]="'chat.header.disconnect' | transloco"
                (clicked)="disconnectAndLeave()"
              >
                <app-icon size="sm">link_off</app-icon>
              </app-icon-button>
            } @else {
              <app-button variant="ghost" size="sm"
                          data-testid="chat-header-disconnect"
                          [loading]="isDisconnecting()"
                          [ariaLabel]="(isDisconnecting() ? 'chat.header.disconnecting' : 'chat.header.disconnect') | transloco"
                          (clicked)="disconnectAndLeave()">
                {{ 'chat.header.disconnect' | transloco }}
              </app-button>
            }
          } @else if (chat.workspaceLifecycle() || chat.cloudSessionUrl() || chat.ncSessionFolder() || chat.verifiedProjectFolder()) {
            <!-- A suspended VM can be woken by explicit IDE/SSH access even
                 while its agent is disconnected. Cloud files are likewise
                 useful after a session has ended. Keep both reachable.

                 PC-19: for a protected session the project folder is the one
                 the staged diff applies to; the legacy session folder is an
                 empty agent-service directory. Both are offered, each named
                 for what it is — and the project action exists only when the
                 mount has been cross-checked against the diff summary. -->
            @if (chat.workspaceLifecycle()?.state && chat.workspaceLifecycle()?.state !== 'unsupported') {
              <app-icon-button
                size="sm"
                [ariaLabel]="'chat.header.moreActions' | transloco"
                [appMenuTrigger]="asleepVmMenu"
                menuPlacement="bottom-end"
              >
                <app-icon size="sm">more_vert</app-icon>
              </app-icon-button>
              <app-menu #asleepVmMenu>
                <app-menu-item (activated)="openVmCodeServer()">{{ 'chat.header.ideButton' | transloco }}</app-menu-item>
                @if (sshButtonVisible()) {
                  <app-menu-item (activated)="showSshPanel.update(v => !v)">{{ 'chat.header.sshButton' | transloco }}</app-menu-item>
                }
              </app-menu>
            }
            @if (chat.verifiedProjectFolder(); as folder) {
              @if (headerCompact()) {
                <app-icon-button
                  size="sm"
                  [ariaLabel]="'chat.header.projectFilesButton' | transloco"
                  [tooltip]="'chat.header.projectFilesTooltip' | transloco:{ name: folder.name }"
                  (clicked)="openProjectFiles()"
                >
                  <app-icon size="sm">folder_shared</app-icon>
                </app-icon-button>
              } @else {
                <button class="ide-btn" (click)="openProjectFiles()"
                        [title]="'chat.header.projectFilesTooltip' | transloco:{ name: folder.name }">
                  <app-icon size="sm" class="ide-icon">folder_shared</app-icon>
                  {{ 'chat.header.projectFilesButton' | transloco }}
                </button>
              }
            }
            @if (chat.cloudSessionUrl() || chat.ncSessionFolder()) {
              @if (headerCompact()) {
                <app-icon-button
                  size="sm"
                  [ariaLabel]="sessionFilesLabelKey() | transloco"
                  [tooltip]="'chat.header.filesTooltip' | transloco"
                  (clicked)="openSessionFiles()"
                >
                  <app-icon size="sm">cloud</app-icon>
                </app-icon-button>
              } @else {
                <button class="ide-btn" (click)="openSessionFiles()" [title]="'chat.header.filesTooltip' | transloco">
                  <app-icon size="sm" class="ide-icon">cloud</app-icon>
                  {{ sessionFilesLabelKey() | transloco }}
                </button>
              }
            }
          }
          @if (!chat.isConnected() && chat.endRetryAvailable()) {
            <!-- A stateless End fenced by a retryable 503 stays pending until
                 End is pressed again (nothing on the server finishes it), so
                 the header keeps End while the session shows as ending. -->
            <app-button variant="ghost" size="sm"
                        [loading]="isDisconnecting()"
                        [ariaLabel]="(isDisconnecting() ? 'chat.header.disconnecting' : 'chat.header.disconnect') | transloco"
                        (clicked)="disconnectAndLeave()">
              {{ 'chat.header.disconnect' | transloco }}
            </app-button>
          }
        </div>
        @if (viewport.isMobile()) {
          <ng-container [ngTemplateOutlet]="sessionMemory" />
        }
      </div>

      <!-- A VM Session's lifecycle, else a container Session's (asleep,
           waking, release held). Only the container line says since when
           and, while asleep with no message waiting, how to bring it back;
           the VM line is as it was. Without its storage nothing starts: the
           reason alone. -->
      @if (statusLifecycle(); as lifecycle) {
        <div class="vm-lifecycle" role="status">
          @if (!storageLost(lifecycle)) {
            {{ ('jobs.lifecycle.state.' + lifecycle.state) | transloco }}
          }
          @if (!chat.workspaceLifecycle()) {
            @if (lifecycleSince(lifecycle); as since) {
              · {{ 'jobs.lifecycle.since' | transloco: {time: (since | date:'shortTime')} }}
            }
          }
          @if (lifecycle.idle_expires_at) {
            · {{ 'jobs.lifecycle.idleAt' | transloco }} {{ lifecycle.idle_expires_at | date:'shortTime' }}
          }
          @if (lifecycle.reason_code) {
            @if (!storageLost(lifecycle)) { · }
            {{ lifecycleReasonKey(lifecycle.reason_code) | transloco }}
          }
          @if (lifecycle.next_retry_at) {
            · {{ 'jobs.lifecycle.nextRetry' | transloco }} {{ lifecycle.next_retry_at | date:'shortTime' }}
          }
          @if (!chat.workspaceLifecycle() && lifecycle.state === 'suspended' && !chat.isAwaitingTurn()) {
            · {{ 'chat.workspace.asleepHint' | transloco }}
          }
        </div>
      }
      @if (chat.workspaceUpgradeFailed()) {
        <div class="vm-lifecycle" role="status">{{ chat.workspaceUpgradeFailureText() }}</div>
      } @else if (chat.workspaceCreation(); as creation) {
        <div class="vm-lifecycle" role="status">
          {{ workspaceCreationMessageKey(creation) | transloco: workspaceCreationMessageParams(creation) }}
        </div>
      }

      <!-- Pending protected-cloud review. Deliberately OUTSIDE the
           isConnected() gate above: the review API serves ended threads on
           purpose, and gating the only entry point on the live agent turned a
           recoverable duplicate stage into a trap whose only exit was Resume
           (PC-25). Its own component so no rules land in
           persistent-chat.component.scss, which is already 39.38kB of a 48kB
           anyComponentStyle error budget. -->
      <app-cloud-review-banner
        [protectedCloud]="chat.protectedCloud()"
        [count]="chat.cloudChangesCount()"
        [probe]="chat.cloudDiffProbe()"
        [folderName]="chat.verifiedProjectFolder()?.name ?? null"
        [stagedAt]="chat.cloudStagedAt()"
        [threadId]="chat.threadId()"
        (review)="chat.cloudDiffPanelOpen.set(true)"
        (recheck)="chat.refreshCloudDiffCount()"
      />

      <!-- Every attached cloud folder and its binding state (main cloud
           slices 3 to 6); one that did not mount says why, and the
           workspace starts anyway (connector drivers D7). -->
      <app-cloud-folders-notice
        [problems]="chat.cloudFolderProblems()"
        [folders]="chat.cloudFolders()"
        [protectedCloud]="chat.cloudFoldersProtected()"
        [agentOutdated]="chat.cloudFoldersAgentOutdated()"
        [lostUploads]="chat.cloudUploadsLost()"
        [putAside]="chat.cloudFilesPutAside()"
        (showReview)="showCloudReview()"
      />

      <!-- Citations panel (Half-B v2): session citations + view-original/drift -->
      @if (showCitations()) {
        <div class="settings-panel citations-panel-wrap">
          <app-citations-panel (closed)="showCitations.set(false); chat.citationFocus.set(null)" />
        </div>
      }

      <!-- Connect over SSH (workspace_ssh_access.md §5.1). @defer'd on the
           toggle: the session view sits in the INITIAL bundle
           (app.routes.ts eagerly imports ChatPageComponent, which eagerly
           imports this component), and a plain import of the panel plus its
           stylesheet would land in that same chunk — which after Task 4
           measures 2.73MB against a 2.75MB hard-fail budget, ~20kB of
           headroom (ruling P-11). The panel only ever exists after a click,
           so deferring on that click is its natural shape, not a workaround. -->
      @defer (when showSshPanel()) {
        @if (showSshPanel()) {
          <div class="settings-panel">
            <app-ssh-connect-panel
              [handle]="chat.sshHandle()"
              [apiHost]="sshApiHost"
              [sshHost]="sshGatewayHostname()"
              [hostKeyFingerprint]="sshHostKeyFingerprint()"
            />
          </div>
        }
      }

      <!-- Cloud-diff review. Was an inline 70vh block wedged into the chat
           column with six hard-coded inline style= attributes, no dialog
           semantics and no focus management; it is now a proper modal
           (PC-23). @defer is load-bearing, not decoration: the review surface
           pulls Monaco's loader and is never needed on first paint, and the
           initial bundle is at 2.70MB against a 2.75MB hard-error budget. -->
      @defer (when chat.cloudDiffPanelOpen() || !!jobDiffId()) {
        @if (chat.cloudDiffPanelOpen()) {
          <app-cloud-review-dialog
            [open]="true"
            [threadId]="chat.threadId()"
            [projectFolder]="chat.verifiedProjectFolder()"
            (resolved)="chat.onCloudDiffResolved()"
            (closed)="chat.closeCloudReview()"
          />
        }

        <!-- Job-diff twin for a job card's "Open diff". Same component, bound
             to a jobId. Kept as a separate signal so opening a job's diff can
             never be confused with, or clobber, the session's own staged
             cloud changes. -->
        @if (jobDiffId(); as jobId) {
          <app-cloud-review-dialog [open]="true" [jobId]="jobId" (closed)="jobDiffId.set(null)" />
        }
      }

      <!-- Task bar -->
      @if (chat.tasks().length) {
        <div class="task-bar">
          <div class="task-header"
               [class.task-header-clickable]="chat.tasks().length > 1"
               (click)="chat.tasks().length > 1 ? toggleTasksCollapsed() : null">
            <app-icon size="sm" class="task-header-icon">checklist</app-icon>
            {{ 'chat.tasks.header' | transloco:{ done: completedTaskCount(), total: chat.tasks().length } }}
            @if (chat.tasks().length > 1) {
              <app-icon size="sm" class="task-chevron" [class.task-chevron-open]="!tasksCollapsed()">expand_more</app-icon>
            }
          </div>
          <div class="task-list">
            @if (chat.tasks().length <= 1 || !tasksCollapsed()) {
              @for (task of chat.tasks(); track task.id) {
                <div class="task-item" [class.task-completed]="task.status === 'completed'">
                  <app-icon size="sm" class="task-check">{{ task.status === 'completed' ? 'check_circle' : 'radio_button_unchecked' }}</app-icon>
                  <span class="task-desc">{{ task.description }}</span>
                </div>
              }
            } @else {
              @if (nextPendingTask(); as task) {
                <div class="task-item">
                  <app-icon size="sm" class="task-check">radio_button_unchecked</app-icon>
                  <span class="task-desc">{{ task.description }}</span>
                </div>
              } @else {
                <div class="task-item task-completed">
                  <app-icon size="sm" class="task-check" style="color: var(--success)">check_circle</app-icon>
                  <span class="task-desc">{{ 'chat.tasks.allCompleted' | transloco }}</span>
                </div>
              }
            }
          </div>
        </div>
      }

      <!--
        Shared template for the per-tool-call expandable card list. Used by
        three sites: the streaming "completed tools" block, the finalized
        message-with-content branch, and the tool-only-message branch. Keep
        the template the single source of truth — adding/changing args
        formatting, status icons, decision badges, etc. should only happen
        here.
      -->
      <ng-template #toolDetails let-tools let-turn="turn">
        <div class="tool-detail-list">
          @for (tc of tools; track tc.id) {
            <app-tool-card [view]="toolView(tc)" (actionRequested)="canvasRequested.emit()"
                           [citationScope]="turn ? citationScopeFor(turn) : null"
                           (jobDiffRequested)="openJobDiff($event)" />
            @if (tc.question; as asked) {
              <!-- The call's MCP server asked the user something; what came of it. -->
              <div class="question-trail" data-testid="question-trail" [attr.data-outcome]="asked.outcome">
                <app-icon size="sm" class="question-trail-icon">{{ asked.outcome === 'accepted' ? 'check_circle' : asked.outcome === 'declined' ? 'block' : 'help' }}</app-icon>
                {{ 'chat.question.' + (asked.server ? 'outcome' : 'outcomeGeneric') + '.' + asked.outcome | transloco: {server: asked.server} }}
              </div>
            }
          }
        </div>
      </ng-template>

      <!-- Per-event card templates (referenced by the turn loop below). -->
      <ng-template #thoughtCard let-event let-turn="turn">
        <details class="thinking-block event-thought" [attr.open]="chatPrefs.reasoningExpanded() ? '' : null">
          <summary class="thinking-header">
            <app-icon size="sm" class="thinking-icon">psychology</app-icon>
            <span class="thinking-label">
              {{ (event.status === 'streaming' ? 'chat.thinking.now' : 'chat.thinking.past') | transloco }}
            </span>
          </summary>
          <div class="thinking-content" [class.streaming-block]="event.status === 'streaming'">
            <markdown appCitationRef appKatex appWorkspaceFileLink
                      [data]="holdBackPartialHandle(event.content, event.status === 'streaming')"
                      [citationScope]="turn ? citationScopeFor(turn) : null"
                      [katexDefer]="event.status === 'streaming'"
                      (workspaceFileOpen)="workspaceFileRequested.emit($event)"></markdown>
          </div>
        </details>
      </ng-template>

      <!-- Startup banner: slim, non-scrolling status strip shown once a turn
           exists while the session is still starting. Reuses the .startup-step
           row so it matches the centered card; replaces the old floating
           .startup-wrapper.resume overlay so the card never sits over the
           message list. Auto-hides when sessionReady flips. -->
      @if (startupBannerVisible()) {
        <div class="startup-banner">
          @if (currentStartupStep(); as step) {
            <div class="startup-step state-active">
              <span class="step-spinner" aria-hidden="true"></span>
              <span class="step-label">{{ step.labelKey | transloco }}</span>
              <time class="step-time">{{ formatElapsed(step.elapsedMs) }}</time>
            </div>
          }
        </div>
      }

      <!-- Messages -->
      <!-- messages--landing: the legion's legend sits at the landing's top
           right, positioned against this scroller (chat-empty-state). Only
           while there are no turns, so nothing in a conversation changes. -->
      <div class="messages"
           #messagesContainer
           [class.messages--landing]="turnViews().length === 0"
           (scroll)="onMessagesScroll()"
           [attr.data-testid]="chat.isStartingSession() ? 'chat-startup' : null">
        <!-- Centered reading column: caps prose line length while the scrollbar
             stays at the pane edge. .jump-latest is kept OUTSIDE this wrapper so
             it floats over the scroll container (sticky + align-self:center). -->
        <div class="messages-inner" #messagesInner>
        @for (view of turnViews(); track view.id; let isLast = $last) {
          @if (view.kind === 'wake_cycle') {
            <details class="message message-system wake-cycle" data-testid="wake-cycle">
              <summary class="system-message wake-cycle-summary">
                <app-icon size="sm" class="system-icon">bedtime</app-icon>
                {{ 'chat.settings.wakeLine' | transloco:{
                    time: (view.sitrep.timestamp | date:'HH:mm'),
                    minutes: view.minutes ?? '?',
                    reason: view.reason || ('chat.settings.wakeNoReason' | transloco)
                  } }}
              </summary>
              <div class="wake-cycle-body">
                <pre class="wake-cycle-sitrep">{{ view.sitrep.content }}</pre>
                @if (trailingText(view.wake); as said) {
                  <div class="wake-cycle-said">{{ said }}</div>
                }
                <div class="wake-cycle-sleep">
                  <app-icon size="sm">bedtime</app-icon>
                  {{ 'chat.settings.wakeSleepLine' | transloco:{
                      minutes: view.minutes ?? '?',
                      reason: view.reason || ('chat.settings.wakeNoReason' | transloco)
                    } }}
                </div>
              </div>
            </details>
          } @else {
          @let turn = view.turn;
          @switch (turn.kind) {
            @case ('system') {
              <div class="message message-system">
                @if (turn.subagentRecovery; as r) {
                  <!-- The continuation a delegation-batch recovery wrote: the
                       call counts from its marker, in the viewer's language.
                       The text the model was given stays on hover. -->
                  <div class="system-message" data-testid="subagent-recovery-notice" [attr.title]="turn.content">
                    <app-icon size="sm" class="system-icon">info</app-icon>
                    <span>
                      {{ 'chat.system.subagentRecovery.resumed' | transloco }}:
                      {{ 'chat.system.subagentRecovery.finished' | transloco:{done: r.finished, total: r.calls} }}
                      @if (r.interrupted) {
                        · {{ 'chat.system.subagentRecovery.interrupted' | transloco:{count: r.interrupted} }}
                      }
                      @if (r.notStarted) {
                        · {{ 'chat.system.subagentRecovery.notStarted' | transloco:{count: r.notStarted} }}
                      }
                      @if (r.declined) {
                        · {{ 'chat.system.subagentRecovery.declined' | transloco:{count: r.declined} }}
                      }
                      @if (r.retired) {
                        · {{ 'chat.system.subagentRecovery.retired' | transloco:{count: r.retired} }}
                      }
                    </span>
                  </div>
                } @else if (turn.peerMessage; as peer) {
                  <!-- Another running agent wrote. The rules the model gets
                       around the message stay on hover. -->
                  <div class="system-message" data-testid="peer-message" [attr.title]="turn.content">
                    <app-icon size="sm" class="system-icon">forum</app-icon>
                    <span class="peer-message">
                      <span>{{ (peer.kind === 'unread' ? 'chat.system.peerUnread' : 'chat.system.peerMessage') | transloco: {from: peer.from} }}</span>
                      <span class="peer-message-text">{{ peer.text }}</span>
                    </span>
                  </div>
                } @else {
                  <div class="system-message">
                    <app-icon size="sm" class="system-icon">info</app-icon>
                    {{ turn.content }}
                  </div>
                }
              </div>
            }
            @case ('compaction') {
              <!-- Compaction boundary: divider banner (reuses .session-divider),
                   expandable to the summary so the user sees the agent's state. -->
              <div class="session-divider">
                <span class="divider-line"></span>
                <span class="divider-text">{{ 'chat.compaction.banner' | transloco }}</span>
                <span class="divider-line"></span>
              </div>
              @if (turn.summary) {
                <details class="compaction-summary">
                  <summary>{{ 'chat.compaction.viewSummary' | transloco }}</summary>
                  <!-- The agent's summary is markdown (headings, lists, code). Render it
                       as such, reusing the chat's markdown cascade via the message-body
                       class (its base styles are benign; the bubble styling is gated on
                       .message-user/.message-assistant, which this isn't). -->
                  <div class="compaction-summary-body message-body">
                    <markdown appCitationRef appKatex appWorkspaceFileLink [data]="turn.summary"
                              [citationScope]="citationScopeForText(turn.summary)"
                              (workspaceFileOpen)="workspaceFileRequested.emit($event)"></markdown>
                  </div>
                </details>
              }
            }
            @case ('user') {
              @let queued = chat.outboxIds().has(turn.id);
              @let stalled = queued && chat.outboxStalled();
              <div class="message message-user"
                   data-testid="chat-message-user"
                   [attr.data-turn-id]="turn.id"
                   [class.historical]="turn.historical"
                   [class.queued]="queued"
                   [class.stalled]="stalled"
                   [attr.aria-busy]="queued ? 'true' : null">
                <div class="avatar">
                  @if (stalled) {
                    <!-- Not "waiting to send" — the send actually failed. -->
                    <app-icon size="sm" class="avatar-icon"
                              [title]="'chat.queued.notSent' | transloco">error_outline</app-icon>
                  } @else if (queued) {
                    <app-icon size="sm" class="avatar-icon"
                              [title]="'chat.queued.waiting' | transloco">schedule</app-icon>
                  } @else {
                    <app-icon size="sm" class="avatar-icon">person</app-icon>
                  }
                </div>
                <div class="message-body">
                  @if (turn.content) {
                    @if (isUserMessageLong(turn.content)) {
                      <details class="user-text-collapsible">
                        <summary class="user-text-summary">
                          <span class="user-text-preview">{{ userMessagePreview(turn.content) }}</span>
                          <span class="user-text-hint user-text-hint-closed">[…]</span>
                          <span class="user-text-hint user-text-hint-open">▴</span>
                        </summary>
                        <div class="user-text">{{ turn.content }}</div>
                      </details>
                    } @else {
                      <div class="user-text">{{ turn.content }}</div>
                    }
                  }
                  @let shownAttachments = withoutDictation(turn.attachments);
                  @if (shownAttachments.length) {
                    <div class="user-attachments">
                      @for (att of shownAttachments; track att.id) {
                        @if (att.path && canThumbnail(att.path) && chat.threadId(); as tid) {
                          <app-attachment-thumb
                            [threadId]="tid"
                            [path]="att.path"
                            [name]="att.name"
                            (opened)="openAttachmentPreview($event)"
                          />
                        }
                        <span class="user-attachment-chip" [title]="att.path ?? att.name">
                          <app-icon size="sm">{{
                            att.mimeType.startsWith('image/') ? 'image' :
                            att.mimeType.startsWith('video/') ? 'videocam' :
                            att.mimeType.startsWith('audio/') ? 'audiotrack' :
                            'description'
                          }}</app-icon>
                          <span class="user-attachment-name">{{ att.name }}</span>
                        </span>
                      }
                    </div>
                  }
                  @if (queued && !stalled) {
                    @let stage = uploadStage(turn.id);
                    @if (stage) {
                      <div class="upload-stage">
                        <div class="upload-stage-line">
                          <app-icon size="sm">upload</app-icon>
                          <!-- Visible label carries the percentage; it changes
                               ~4×/s, so it is hidden from the a11y tree and the
                               polite region beside it announces the coarse
                               phase only (see uploadStageAnnounceKey). -->
                          <span aria-hidden="true">{{ stage.key | transloco: stage.params }}</span>
                          <span class="upload-stage-announce"
                                aria-live="polite">{{ stage.announceKey | transloco: stage.params }}</span>
                        </div>
                        @if (stage.bar) {
                          <!-- ONE indicator spanning the upload AND the POST:
                               it never resets between the two and never reaches
                               100%, because the accepted send removes this
                               bubble instead of filling the bar. No
                               aria-valuenow => indeterminate; aria-valuetext
                               carries the phase, since a bare "90%" while
                               "Sending…" would mislead. progressbar is not a
                               live region and announces nothing on its own. -->
                          <div class="upload-bar"
                               [class.indeterminate]="stage.percent === null"
                               role="progressbar"
                               [attr.aria-label]="'chat.upload.progressLabel' | transloco"
                               aria-valuemin="0"
                               aria-valuemax="100"
                               [attr.aria-valuenow]="stage.percent"
                               [attr.aria-valuetext]="stage.key | transloco: stage.params">
                            <div class="upload-bar-fill" [style.width.%]="stage.percent"></div>
                          </div>
                        }
                      </div>
                    }
                  }
                  <!-- Stalled queue: the flush has no timed auto-retry, so
                       without these the bubble spins on "sending" forever. -->
                  @if (stalled) {
                    @let requiresReview = chat.outboxItem(turn.id)?.requiresReview;
                    <div class="queued-actions">
                      <span class="queued-note">{{ (chat.outboxItem(turn.id)?.submission
                        ? (requiresReview ? 'chat.followUp.unavailable' : 'chat.followUp.unconfirmed')
                        : (requiresReview ? 'chat.rewind.staleOutbox' : 'chat.queued.notSent')) | transloco }}</span>
                      @if (requiresReview) {
                        <button type="button" class="queued-action"
                                (click)="reviewQueuedSend(turn.id)">{{ 'chat.rewind.reviewDraft' | transloco }}</button>
                      } @else {
                        <button type="button" class="queued-action"
                                (click)="chat.retryQueuedSends()">{{ 'chat.queued.retry' | transloco }}</button>
                      }
                      <button type="button" class="queued-action"
                              (click)="chat.discardQueuedSend(turn.id)">{{ 'chat.queued.discard' | transloco }}</button>
                    </div>
                  }
                </div>
                @if (turn.historical && !chat.outboxIds().has(turn.id) && chat.rewindModeAvailable('conversation')) {
                  <button type="button"
                          class="rewind-btn"
                          [attr.aria-label]="'chat.rewind.button' | transloco"
                          [title]="'chat.rewind.button' | transloco"
                          (click)="openRewindSheet(turn)">
                    <app-icon size="sm">history</app-icon>
                  </button>
                }
              </div>
            }
            @case ('assistant') {
              @let isCollapsed = isTurnCollapsed(turn);
              @let groups = groupedEvents(turn);
              @let last = lastTextEvent(turn);
              @let streaming = turn.status === 'streaming';
              <div class="message message-assistant turn-bubble"
                   data-testid="chat-message-assistant"
                   [attr.data-turn-id]="turn.id"
                   [class.historical]="turn.historical"
                   [class.streaming]="streaming"
                   [class.collapsed]="isCollapsed"
                   [class.dimmed]="isShowingReconnectBanner() && isLast">
                <div class="avatar">
                  <app-icon size="sm" class="avatar-icon">smart_toy</app-icon>
                </div>
                <div class="message-body turn-body">
                  <!-- A single activity group already has its own disclosure. -->
                  @if (isCollapsed || groups.length > 1) {
                    @let counts = turnEventCounts(turn);
                    <button type="button"
                            class="turn-chevron"
                            [attr.aria-expanded]="!isCollapsed"
                            (click)="toggleTurnCollapse(turn)">
                      <app-icon size="sm" class="turn-chevron-icon">{{ isCollapsed ? 'chevron_right' : 'expand_more' }}</app-icon>
                      <span class="turn-chevron-badge">
                        @if (counts.thoughts > 0 && chat.narrationMode() !== 'silent') {
                          <span class="badge-thought" [title]="('chat.turn.thoughtCount' | transloco:{count: counts.thoughts})">◐ {{ counts.thoughts }}</span>
                        }
                        @if (counts.texts > 0 && !isCollapsed) {
                          <span class="badge-text" [title]="('chat.turn.textCount' | transloco:{count: counts.texts})">✎ {{ counts.texts }}</span>
                        }
                        @if (counts.tools > 0) {
                          <span class="badge-tool" [title]="('chat.turn.toolCount' | transloco:{count: counts.tools})">▶ {{ counts.tools }}</span>
                        }
                      </span>
                    </button>
                  }

                  @if (isCollapsed) {
                    <!-- Collapsed: fold the lead-up (opening text, reasoning,
                         tool calls) but keep the final answer — the trailing
                         prose (stray finished thoughts / compaction markers
                         after it are tolerated) — fully rendered as markdown
                         (#8 refinement). The chevron + count badge signal the
                         hidden work. When the turn has no closing prose (ends
                         on a tool call, or is still thinking), fall back to a
                         one-line headline (plain text so the truncate mixin
                         works; markdown emits block elements that defeat
                         nowrap). -->
                    <!-- Officer→user messages stay visible even collapsed:
                         collapsing folds the lead-up, and a message addressed
                         to the user is never lead-up. Chronological, before
                         the closing prose. -->
                    @for (nc of collapsedNotifyCalls(turn); track nc.id) {
                      <div class="event-tool">
                        <ng-container [ngTemplateOutlet]="toolDetails" [ngTemplateOutletContext]="{ $implicit: [nc], turn: turn }"></ng-container>
                      </div>
                    }
                    @for (event of turn.events; track event.id) {
                      @if (event.kind === 'correction') {
                        <div class="turn-correction" data-testid="chat-correction">
                          <strong>{{ 'chat.followUp.included' | transloco }}</strong>
                          <span>{{ event.content }}</span>
                        </div>
                      }
                    }
                    @let answer = finalAnswer(turn);
                    @if (answer) {
                      <!-- A user can collapse a still-streaming turn, so this path
                           renders growing text too — gate its DOM post-processing
                           + KaTeX off the turn's streaming status. -->
                      <div class="event-text turn-final-answer" [class.streaming-block]="streaming">
                        <markdown appCitationRef appKatex appWorkspaceFileLink
                                  [data]="holdBackPartialHandle(answer, streaming)" [katexDefer]="streaming"
                                  [citationScope]="citationScopeFor(turn)"
                                  (workspaceFileOpen)="workspaceFileRequested.emit($event)"></markdown>
                      </div>
                    } @else {
                      <span class="turn-headline">{{ collapsedHeadline(turn) }}</span>
                    }
                  } @else {
                    @for (group of groups; track group.id) {
                      @if (group.kind === 'folded') {
                        <!-- Keep this native disclosure mounted as the group grows.
                             Only the reader changes its open state. -->
                        <details class="tool-group">
                          <summary class="tool-group-head">
                            <app-icon size="sm" class="tool-group-chevron">chevron_right</app-icon>
                            <span class="tool-group-label">{{ foldedSummaryText(group.events) }}</span>
                            @if (foldedFailedCount(group.events); as failed) {
                              <span class="tool-group-failed">{{ 'chat.turn.foldFailed' | transloco:{count: failed} }}</span>
                            }
                          </summary>
                          <div class="tool-group-body">
                            @for (event of group.events; track event.id) {
                              @if (event.kind === 'tool_call') {
                                <ng-container [ngTemplateOutlet]="toolDetails" [ngTemplateOutletContext]="{ $implicit: [event], turn: turn }"></ng-container>
                              } @else {
                                <ng-container [ngTemplateOutlet]="thoughtCard" [ngTemplateOutletContext]="{ $implicit: event, turn: turn }"></ng-container>
                              }
                            }
                          </div>
                        </details>
                      } @else if (group.kind === 'job_batch') {
                        <!-- A fan-out: one card, a row per job. Job calls never
                             fold (they carry live status and review actions), so
                             without this a three-job dispatch rendered a "2×
                             tool calls" chip plus one card. -->
                        <div class="event-tool">
                          <app-job-batch-card [views]="jobBatchViews(group)"
                                              (diffRequested)="openJobDiff($event)" />
                        </div>
                      } @else if (group.kind === 'delegate_batch') {
                        <!-- A subagent fan-out: the delegate_agent calls of one
                             message, one card with a row per child. A single
                             delegation stays an ordinary card. -->
                        <div class="event-tool">
                          <app-delegate-batch-card [members]="delegateBatchMembers(group)"
                                                   [parentThreadId]="chat.threadId()"
                                                   [superseded]="delegateBatchSuperseded(turn, group)" />
                        </div>
                      } @else {
                        @switch (group.event.kind) {
                          @case ('tool_call') {
                            <div class="event-tool">
                              <ng-container [ngTemplateOutlet]="toolDetails" [ngTemplateOutletContext]="{ $implicit: [group.event], turn: turn }"></ng-container>
                            </div>
                          }
                          @case ('thought') {
                            <ng-container [ngTemplateOutlet]="thoughtCard" [ngTemplateOutletContext]="{ $implicit: group.event, turn: turn }"></ng-container>
                          }
                          @case ('text') {
                            <div class="event-text" [attr.data-event-id]="group.event.id"
                                 [class.streaming-block]="group.event.status === 'streaming'">
                              <markdown appCitationRef appKatex appWorkspaceFileLink
                                        [data]="holdBackPartialHandle(group.event.content, group.event.status === 'streaming')"
                                        [citationScope]="citationScopeFor(turn)"
                                        [katexDefer]="group.event.status === 'streaming'"
                                        (workspaceFileOpen)="workspaceFileRequested.emit($event)"></markdown>
                            </div>
                          }
                          @case ('correction') {
                            <div class="turn-correction" data-testid="chat-correction"
                                 [attr.data-event-id]="group.event.id">
                              <strong>{{ 'chat.followUp.included' | transloco }}</strong>
                              <span>{{ group.event.content }}</span>
                            </div>
                          }
                          @case ('compaction') {
                            <!-- Mid-turn compaction marker at its true position
                                 in the event stream (same divider + expandable
                                 summary as the between-turns banner). -->
                            <div class="session-divider event-compaction">
                              <span class="divider-line"></span>
                              <span class="divider-text">{{ 'chat.compaction.banner' | transloco }}</span>
                              <span class="divider-line"></span>
                            </div>
                            @if (group.event.summary) {
                              <details class="compaction-summary">
                                <summary>{{ 'chat.compaction.viewSummary' | transloco }}</summary>
                                <div class="compaction-summary-body message-body">
                                  <markdown appCitationRef appKatex appWorkspaceFileLink [data]="group.event.summary"
                                            [citationScope]="citationScopeForText(group.event.summary)"
                                            (workspaceFileOpen)="workspaceFileRequested.emit($event)"></markdown>
                                </div>
                              </details>
                            }
                          }
                        }
                      }
                    }

                    <!-- Streaming pulse while the turn is in flight with nothing yet. -->
                    @if (streaming && turn.events.length === 0 && chat.pendingPermissions().length === 0 && chat.pendingQuestions().length === 0) {
                      <div class="thinking">
                        <span class="thinking-dot"></span>
                        <span class="thinking-dot"></span>
                        <span class="thinking-dot"></span>
                      </div>
                    }
                  }

                  <!-- Read aloud (Phase 1): the button, staged status box, and
                       players are all owned by <app-read-aloud>. -->
                  @if (last && !streaming) {
                    <app-read-aloud [content]="last.content" [threadId]="chat.threadId()" />
                  }
                </div>
              </div>
            }
          }
          }
          <!-- Divider between historical-loaded turns and the live session. -->
          @if (showSessionDividerAfterView(view, $index)) {
            <div class="session-divider">
              <span class="divider-line"></span>
              <span class="divider-text">{{ 'chat.system.sessionResumed' | transloco }}</span>
              <span class="divider-line"></span>
            </div>
          }
        } @empty {
          @if (!chat.isStreaming()) {
            <div class="empty-state">
              @if (chat.sessionReady()) {
                <app-chat-empty-state
                  variant="ready"
                  [workspaceCreation]="chat.workspaceCreation()"
                  [suggestions]="displayedSuggestions()"
                  [scroller]="messagesContainer"
                  (suggestionPicked)="pickSuggestion($event)"
                  (landingOpened)="focusComposerOnLanding()"
                />
              } @else if (chat.isDraftSession()) {
                <!-- recovering: the refused start's card below (outbox)
                     keeps the room; this landing stays as it was. -->
                <app-chat-empty-state
                  variant="draft"
                  [suggestions]="displayedSuggestions()"
                  [scroller]="messagesContainer"
                  [recovering]="chat.outbox().length > 0"
                  (landingOpened)="focusComposerOnLanding()"
                  (suggestionPicked)="pickSuggestion($event)"
                />
              } @else if (startupShown()) {
                <div class="startup-wrapper">
                  <ng-container *ngTemplateOutlet="startupCardTpl"></ng-container>
                </div>
              }
            </div>
          }
        }

        @if (chat.isDraftSession() && chat.outbox().length > 0) {
          <app-chat-empty-state
            variant="recovery"
            [suggestions]="[]"
            [connectorsLoading]="chat.draftDefaultsLoading()"
            [connectorsError]="chat.draftDefaultsError()"
            [connectorsEnabled]="chat.draftConnectorsEnabled()"
            [datasourceCount]="chat.draftDatasourceIds()?.length ?? 0"
            [workspaceChoice]="chat.draftWorkspaceChoice()"
            [projectId]="chat.draftProjectId()"
            [workspacePreview]="chat.draftWorkspacePreview()"
            [networkTier]="chat.draftNetworkTier()"
            [networkPreview]="chat.draftNetworkPreview()"
            (connectorsToggled)="chat.setDraftConnectorsEnabled($event)"
            (workspaceChoiceChanged)="chat.setDraftWorkspaceChoice($event)"
            (networkTierChanged)="chat.setDraftNetworkTier($event)"
            (retryRequested)="chat.retryDraftDefaults()"
            (sendRetried)="chat.retryDraftSession()"
          />
        }

        <!-- Parked unit: the input was accepted but nothing can claim it until
             it is retried (attach failures, a maintenance interruption, a
             settlement failure). Rendered from the durable queue block, so a
             reload shows it too. Never the waiting/busy copy: this is a
             failure with a way out, not a queue. -->
        @if (chat.isParked() && unknownToolCalls().length > 0) {
          <!-- Parked over tool calls whose result is unknown: the owner
               decides, on the same card as a tool approval
               (session_unknown_tool_result_needs_admin.md). -->
          <div class="mile mile-permission" role="alert" data-testid="chat-unknown-result">
            <div class="mile-label">{{ 'chat.unknownResult.label' | transloco }}</div>
            <div class="mile-title">{{ (unknownToolCalls().length === 1 ? 'chat.unknownResult.singleTitle' : 'chat.unknownResult.batchTitle') | transloco: {count: unknownToolCalls().length} }}</div>
            <ul class="permission-list">
              @for (call of unknownToolCalls(); track call.id) {
                <li class="permission-row">
                  <app-icon size="sm">{{ toolIcon(call.name) }}</app-icon>
                  <code class="permission-tool">{{ call.name }}</code>
                  <code class="permission-args">{{ unknownCallArgs(call) }}</code>
                </li>
              }
              <li class="permission-note">{{ 'chat.unknownResult.hint' | transloco }}</li>
            </ul>
            <div class="mile-actions">
              <app-button variant="success" size="sm" data-testid="chat-unknown-continue"
                          [disabled]="decidingUnknown()"
                          (clicked)="decideUnknownToolResult('continue')">{{ 'chat.unknownResult.continue' | transloco }}</app-button>
              <app-button variant="danger" size="sm" data-testid="chat-unknown-stop"
                          [disabled]="decidingUnknown()"
                          (clicked)="decideUnknownToolResult('stop')">{{ 'chat.unknownResult.stop' | transloco }}</app-button>
            </div>
          </div>
        } @else if (chat.isParked()) {
          <div class="message message-assistant turn-bubble parked-turn" role="alert" data-testid="chat-parked">
            <div class="avatar">
              <app-icon size="sm" class="avatar-icon parked-icon">error_outline</app-icon>
            </div>
            <div class="message-body turn-body parked-body">
              <div class="parked-line">{{ 'chat.parked.title' | transloco }}</div>
              <div class="parked-reason">{{ chat.queueState()?.park_message || (parkedReasonKey() | transloco) }}</div>
              @if (chat.queueState()?.retryable) {
                <div class="parked-actions">
                  <app-button variant="ghost" size="sm" data-testid="chat-parked-retry"
                              [disabled]="retryingParked()"
                              (clicked)="retryParked()">
                    {{ (retryingParked() ? 'chat.parked.retrying' : 'chat.parked.retry') | transloco }}
                  </app-button>
                </div>
              }
            </div>
          </div>
        }

        <!-- Accepted-but-not-yet-started turn: the input is durably queued
             but no agent has claimed it yet (pool busy, or the previous
             turn's cloud push still flushing). Shown standalone because no
             turn object exists until turn.started, and deliberately NOT the
             thinking dots: queued is not working. Escalates after 10 s /
             60 s from the send; after a wake the 10 s notice counts from the
             workspace's return. Never shows a queue position. -->
        @if (chat.isAwaitingTurn()) {
          <div class="message message-assistant turn-bubble queued-turn" role="status" aria-live="polite">
            <div class="avatar">
              <app-icon size="sm" class="avatar-icon queued-icon">hourglass_top</app-icon>
            </div>
            <div class="message-body turn-body queued-body">
              <div class="queued-line">{{ (containerWaking() ? 'chat.queue.waking' : 'chat.queue.waiting') | transloco }}</div>
              @switch (queuedNoticeKind()) {
                @case ('unavailable') {
                  <div class="queued-busy" data-testid="queued-unavailable">{{ 'chat.queue.unavailable' | transloco }}</div>
                }
                @case ('busy') {
                  <div class="queued-busy">{{ 'chat.queue.busy' | transloco }}</div>
                }
                @case ('waking') {
                  <div class="queued-busy">{{ 'chat.queue.wakingHint' | transloco }}</div>
                }
              }
              @if (queuedTier() === 'long') {
                <div class="queued-elapsed">{{ 'chat.queue.elapsed' | transloco: {time: queuedWaitLabel()} }}</div>
              }
            </div>
          </div>
        }

        <ng-template #startupCardTpl>
          <div class="startup-card">
            <div class="startup-card-head">
              <span class="startup-card-spinner"></span>
              <span class="startup-card-title">
                {{ (chat.turns().length > 0 ? 'chat.startup.titleResume' : 'chat.startup.title') | transloco }}
              </span>
            </div>
            <div class="startup-steps">
              @for (step of startupSteps(); track step.key) {
                <div class="startup-step" [class]="'state-' + step.state">
                  @if (step.state === 'active') {
                    <span class="step-spinner" aria-hidden="true"></span>
                  } @else {
                    <app-icon size="lg" class="step-icon">{{ stepIcon(step.state) }}</app-icon>
                  }
                  <span class="step-label">{{ step.labelKey | transloco }}</span>
                  <time class="step-time">{{ formatElapsed(step.elapsedMs) }}</time>
                </div>
              }
            </div>
          </div>
        </ng-template>

        <!-- Inline approval card (mile marker) — anchored to the live turn,
             not gated on streaming state so it stays visible across edge cases. -->
        @if (chat.pendingPermissions().length > 0) {
          <div class="mile mile-permission">
            <div class="mile-label">{{ 'chat.permission.title' | transloco }}</div>
            <div class="mile-title">
              {{ permissionTitleKey(chat.pendingPermissions().length) | transloco: {count: chat.pendingPermissions().length} }}
            </div>
            <ul class="permission-list">
              @for (perm of chat.pendingPermissions(); track perm.id) {
                <li class="permission-row">
                  <app-icon size="sm">{{ toolIcon(perm.tool) }}</app-icon>
                  <code class="permission-tool">{{ perm.tool }}</code>
                  @if (perm.tool === 'email_send' && perm.args['digest']) {
                    <div class="permission-args" data-mail-review>
                      <strong>{{ perm.args['subject'] }}</strong>
                      <div>{{ perm.args['from'] }} → {{ perm.args['to'] }}</div>
                      @if (perm.args['cc']) { <div>Cc · {{ perm.args['cc'] }}</div> }
                      <p>{{ perm.args['body'] }}</p>
                      @for (file of mailFiles(perm); track $index) {
                        <div>📎 {{ file.name }} · {{ file.size }} B · SHA-256 <code>{{ file.sha256 }}</code></div>
                      }
                    </div>
                  } @else {
                    <code class="permission-args">{{ permissionArgs(perm) }}</code>
                  }
                </li>
                @if (permissionNoteKey(perm.tool); as noteKey) {
                  <li class="permission-note">{{ noteKey | transloco }}</li>
                }
              }
            </ul>
            <div class="mile-actions">
              <app-button variant="success" size="sm" (clicked)="chat.approveAll()">{{ (hasMailReview() ? 'datasources.form.emailApprove' : permissionApproveKey(chat.pendingPermissions().length)) | transloco }}</app-button>
              @if (!hasMailReview()) {
              <app-button variant="info" size="sm" [title]="'chat.permission.autoAcceptHint' | transloco"
                          (clicked)="approveAndAutoAccept()">{{ 'chat.permission.autoAccept' | transloco }}</app-button>
              }
              <app-button variant="danger" size="sm" (clicked)="chat.stop()">{{ 'chat.permission.stop' | transloco }}</app-button>
            </div>
          </div>
        }

        <!-- MCP server questions: a server asks the user something while one
             of its calls runs. Beside the approval card, never inside it:
             a question is answered, not approved. -->
        @for (question of chat.pendingQuestions(); track question.approvalId) {
          <app-mcp-question-card [question]="question"
                                 [state]="chat.questionUi()[question.approvalId]"
                                 (answered)="chat.answerQuestion(question, $event)" />
        }

        <!-- Running-command cards — shown on (re)attach when the agent is
             blocked in tool calls that aren't already rendered in a visible
             turn (cold reload mid-turn: the in-flight turn isn't in REST
             history yet). One per call. Reuses the .mile marker styles (no
             new SCSS). -->
        @for (rc of runningCommandCards(); track $index) {
          <div class="mile">
            <div class="mile-label">{{ 'chat.stream.running' | transloco:{ tool: rc.tool } }}</div>
            <div class="mile-detail">
              <app-icon size="sm" class="mile-detail-icon">progress_activity</app-icon>
              @if (formatToolArgs(rc.args); as a) {
                <code class="mile-args">{{ a }}</code>
              }
            </div>
            <div class="mile-title">{{ 'chat.stream.waitingForCommand' | transloco }}</div>
          </div>
        }

        <!-- Agent-initiated workspace upgrade: the offer, and the provisioning
             it turns into. Reuses the .mile marker styles (no new SCSS). Not
             gated on streaming — request_workspace_upgrade doesn't stop the
             turn, so this appears while the agent is still talking. -->
        @if (workspaceOfferCard(); as woc) {
          @if (woc.state === 'offer') {
            <div class="mile">
              <div class="mile-label">{{ 'chat.workspaceOffer.title' | transloco }}</div>
              <div class="mile-title">{{ 'chat.workspaceOffer.detail' | transloco:{ tier: tierLabel(woc.tier) } }}</div>
              <div class="mile-detail">
                <app-icon size="sm" class="mile-detail-icon">terminal</app-icon>
                <span class="mile-args">{{ woc.reason }}</span>
              </div>
              <div class="mile-actions">
                <app-button variant="success" size="sm" (clicked)="upgradeAndContinue(woc.tier)">
                  {{ 'chat.workspaceOffer.upgradeAndContinue' | transloco }}
                </app-button>
                <app-button variant="info" size="sm" (clicked)="upgradeOnly(woc.tier)">
                  {{ 'chat.workspaceOffer.upgrade' | transloco }}
                </app-button>
                <app-button variant="danger" size="sm" (clicked)="denyOffer()">
                  {{ 'chat.workspaceOffer.deny' | transloco }}
                </app-button>
              </div>
            </div>
          } @else if (upgradeCard(); as card) {
            <!-- The "Starting session" card's look and place, with the upgrade's own steps. -->
            <div class="startup-wrapper">
              <div class="startup-card" role="status">
                <div class="startup-card-head">
                  <span class="startup-card-spinner"></span>
                  <span class="startup-card-title">{{ card.title.key | transloco: (card.title.params ?? {}) }}</span>
                </div>
                <div class="startup-steps">
                  @for (step of card.rows; track step.key) {
                    <div class="startup-step" [class]="'state-' + step.state">
                      @if (step.state === 'active') {
                        <span class="step-spinner" aria-hidden="true"></span>
                      } @else {
                        <app-icon size="lg" class="step-icon">{{ stepIcon(step.state) }}</app-icon>
                      }
                      <span class="step-label">{{ step.labelKey | transloco: (step.labelParams ?? {}) }}</span>
                      <time class="step-time">{{ formatElapsed(step.elapsedMs) }}</time>
                    </div>
                  }
                  @if (woc.willContinue) {
                    <div class="startup-step state-todo">
                      <app-icon size="lg" class="step-icon">play_arrow</app-icon>
                      <span class="step-label">{{ 'chat.workspaceOffer.willContinue' | transloco }}</span>
                    </div>
                  }
                </div>
              </div>
            </div>
          }
        }

        <!-- Live context-compaction progress (compaction.started/progress
             frames; cleared by context.compacted / compaction.failed).
             Segmented bar for ≤20 passes, continuous bar + counter above —
             the UI must render fine for ANY pass count. -->
        @if (chat.compaction(); as comp) {
          <div class="compaction-progress" role="status">
            <div class="compaction-header">
              <span class="action-spinner-sm" aria-hidden="true"></span>
              <span class="compaction-title">{{ 'chat.compactionLive.title' | transloco }}</span>
              <span class="compaction-meta">
                {{ comp.trigger }}
                @if (comp.ctxUsedPct != null) {
                  · {{ 'chat.compactionLive.ctx' | transloco:{ pct: comp.ctxUsedPct } }}
                }
              </span>
              @if (comp.ctxUsedTokens != null && comp.ctxLimitTokens != null) {
                <span class="compaction-tokens">{{ formatTokens(comp.ctxUsedTokens) }} / {{ formatTokens(comp.ctxLimitTokens) }} tok</span>
              }
            </div>
            <div class="compaction-bar">
              @if (compactionSegments().length) {
                @for (seg of compactionSegments(); track seg) {
                  <span class="compaction-segment"
                        [class.done]="seg < comp.currentPass"
                        [class.active]="seg === comp.currentPass"></span>
                }
              } @else {
                <span class="compaction-segment continuous">
                  <span class="compaction-fill"
                        [style.width.%]="comp.nPasses > 0 ? (100 * (comp.currentPass > 0 ? comp.currentPass - 1 : 0) / comp.nPasses) : 0"></span>
                </span>
              }
            </div>
            <div class="compaction-detail">
              <span class="compaction-pass">
                @if (comp.currentPass > 0) {
                  {{ 'chat.compactionLive.pass' | transloco:{ current: comp.currentPass, total: comp.nPasses, first: comp.firstMsg ?? '?', last: comp.lastMsg ?? '?' } }}
                  @if (comp.attempt > 1) {
                    <span class="compaction-retry">{{ 'chat.compactionLive.retry' | transloco:{ attempt: comp.attempt } }}</span>
                  }
                } @else {
                  {{ 'chat.compactionLive.planning' | transloco }}
                }
              </span>
              @if (comp.inTokens != null) {
                <span class="compaction-reduction">
                  {{ formatTokens(comp.inTokens) }} →
                  @if (comp.outTokens != null) {
                    {{ formatTokens(comp.outTokens) }}
                  } @else {
                    …
                  }
                </span>
              }
            </div>
          </div>
        }

        @if (chat.threadStatus() === 'ending') {
          <div class="resume-card ending-card" role="status" aria-live="polite">
            <div class="resume-body">
              <div class="resume-eyebrow">{{ 'chat.ending.eyebrow' | transloco }}</div>
              <h3 class="resume-title">{{ 'chat.ending.title' | transloco }}</h3>
              <p class="resume-text">{{ 'chat.ending.body' | transloco }}</p>
            </div>
            <span class="ide-spinner" aria-hidden="true"></span>
          </div>
        }

        <!-- Ended-session end-marker + resume card. Sits at the tail of the
             transcript, directly above the (still-live) composer — the card is
             the resume-without-typing path; sending resumes too. -->
        @if (chat.threadStatus() === 'ended') {
          <div class="end-marker">
            <span class="end-line"></span>
            <div class="end-tag">
              <app-icon size="sm" class="end-icon">flag</app-icon>
              <span>{{ 'chat.ended.endedAt' | transloco:{ date: formatEndedAt(chat.endedAt()) } }}</span>
            </div>
            <span class="end-line"></span>
          </div>
          <div class="resume-card">
            <div class="resume-body">
              <div class="resume-eyebrow">{{ 'chat.ended.eyebrow' | transloco }}</div>
              <h3 class="resume-title">{{ 'chat.ended.title' | transloco }}</h3>
              <p class="resume-text">{{ 'chat.ended.body' | transloco }}</p>
              @if (chat.vmFilesNotSaved()) {
                <p class="resume-text" data-testid="ended-vm-files-not-saved">
                  {{ 'sessions.vmFilesNotSaved' | transloco }}
                </p>
              }
            </div>
            <div class="resume-actions">
              <app-button variant="primary"
                          [loading]="chat.isResuming()"
                          (clicked)="resumeSession()">
                @if (chat.isResuming()) {
                  {{ 'chat.system.resuming' | transloco }}
                } @else {
                  <app-icon size="sm" class="resume-icon">play_arrow</app-icon>
                  {{ 'chat.ended.resume' | transloco }}
                }
              </app-button>
            </div>
          </div>
        }

        <!-- Reconnect banner: WS dropped on a still-active thread.
             Mutually exclusive with the F3 resume card (threadStatus !== 'ended')
             and the F2 startup card (sessionReady === true). -->
        @if (isShowingReconnectBanner()) {
          <div class="reconnect-banner">
            <app-icon size="sm" class="rb-icon">cloud_off</app-icon>
            <div class="rb-body">
              <strong>{{ 'chat.disconnected.title' | transloco }}</strong>
              @if (chat.reconnectGaveUp()) {
                <span>{{ 'chat.disconnected.gaveUp' | transloco }}</span>
              } @else if (chat.reconnectAttempt() > 0) {
                <span>{{ reconnectRetryingKey(chat.reconnectMaxAttempts) | transloco:{ attempt: chat.reconnectAttempt(), max: chat.reconnectMaxAttempts } }}</span>
              } @else {
                <span>{{ 'chat.disconnected.dropped' | transloco }}</span>
              }
            </div>
            <app-button variant="secondary" size="sm" (clicked)="chat.reconnectNow()">
              {{ (chat.reconnectGaveUp() ? 'chat.disconnected.reconnect' : 'chat.disconnected.retryNow') | transloco }}
            </app-button>
          </div>
        }

        </div><!-- /.messages-inner -->

        <!-- Jump-to-latest pill: appears when the user has scrolled up while
             new messages arrive, or came to an older message through a link.
             Sticky-positioned so it floats over the stream
             without needing a wrapper element. -->
        @if (showJumpToLatest()) {
          <button class="jump-latest" type="button" (click)="jumpToLatest()">
            <app-icon size="sm">arrow_downward</app-icon>
            <span>{{ (newMessageCount() ? 'chat.jumpToLatest' : 'chat.jumpToLatestPlain') | transloco: { count: newMessageCount() } }}</span>
          </button>
        }
      </div>

      <!-- Error banner -->
      @if (chat.error(); as err) {
        @if (!isShowingReconnectBanner()) {
          <div class="error-banner" data-testid="chat-error" role="alert">
            <app-icon size="sm" class="error-icon">error</app-icon>
            {{ err }}
            <button class="error-dismiss" (click)="chat.error.set(null)">{{ 'chat.error.dismiss' | transloco }}</button>
          </div>
        }
      }

      <!-- Input. Rendered on an ended session too: the user can draft before
           bringing the agent back, and the send is what resumes (see
           canComposeDuringSession + persistent-chat.service.sendMessage).
           This block used to be removed entirely on 'ended', which stranded a
           half-typed message as unreadable, uneditable state. -->
      <div class="composer-wrap">
        @if (chat.isDraftSession()) {
          <app-draft-target />
        }
        <app-session-followups (reviewDraft)="restoreFollowUp($event)" (edit)="editFollowUp($event)"
                               [editingId]="editing()?.id" [editDisabled]="!!recall() || voiceStripShown() || !canCompose()" />
        <div class="turn-strip" [class.has-turn]="showStop()">
          <span class="turn-phase" role="status" aria-atomic="true">{{ turnPhase() }}</span>
          @if (showStop()) {
            <button type="button" class="turn-clock" (click)="chatPrefs.setShowTurnActivity(!chatPrefs.showTurnActivity())"
                    [title]="(chatPrefs.showTurnActivity() ? 'chat.status.hideTimer' : 'chat.status.showTimer') | transloco"
                    [attr.aria-label]="(chatPrefs.showTurnActivity() ? 'chat.status.hideTimer' : 'chat.status.showTimer') | transloco"
                    [attr.aria-pressed]="chatPrefs.showTurnActivity()">
              <app-icon size="sm" aria-hidden="true">schedule</app-icon>
            </button>
            @if (turnElapsed(); as elapsed) {
              <span class="turn-elapsed" role="timer" aria-live="off">{{ elapsed }}</span>
            }
          }
        <!-- Live token telemetry (usage.updated frames): latest context fill
             + cumulative output/reasoning for the running turn. -->
        @if (chat.currentUsage(); as u) {
          <div class="usage-panel" aria-hidden="true"
               [class.lvl-warn]="usageCtxLevel() === 'warn'"
               [class.lvl-danger]="usageCtxLevel() === 'danger'">
            <!-- secondary: per-turn token breakdown (compact chips) -->
            <span class="usage-tokens">
              @if (u.inputTokens != null) {
                <span class="usage-chip usage-chip--input"><span class="usage-k">{{ 'chat.usage.input' | transloco }}</span>{{ formatTokens(u.inputTokens) }}</span>
              }
              <span class="usage-chip"><span class="usage-k">{{ 'chat.usage.output' | transloco }}</span>{{ formatTokens(u.outputTokensTurn) }}</span>
              @if (u.reasoningTokensTurn > 0) {
                <span class="usage-chip usage-chip--reasoning" [title]="u.reasoningEstimated ? ('chat.usage.reasoningEstimatedHint' | transloco) : ''">
                  <span class="usage-k">{{ 'chat.usage.reasoning' | transloco }}</span>{{ u.reasoningEstimated ? '~' : '' }}{{ formatTokens(u.reasoningTokensTurn) }}
                </span>
              }
            </span>
            <!-- primary: context-window fill — the actionable metric, colour-ramped -->
            @if (usageCtxPct() != null) {
              <span class="usage-ctx" [title]="'chat.usage.ctxHint' | transloco">
                <span class="usage-ctx-label">{{ 'chat.usage.ctx' | transloco }}</span>
                <span class="usage-gauge"><span class="usage-gauge-fill" [style.width.%]="usageCtxPct()"></span></span>
                <span class="usage-ctx-pct">{{ usageCtxPct() }}%</span>
              </span>
            }
          </div>
        }
        <app-session-cost />
        </div>
        <div
          class="composer"
          [class.has-stop]="showStop()"
          [class.focused]="inputFocused()"
          [class.disabled]="!canCompose()"
          [class.recording]="voiceStripShown()"
        >
          <!-- Slash command autocomplete -->
          @if (showSlashMenu() && filteredCommands().length > 0) {
            <div #slashMenu class="slash-menu">
              @for (cmd of filteredCommands(); track cmd.command) {
                <div
                  class="slash-item"
                  [class.selected]="$index === slashSelectedIndex()"
                  (click)="selectSlashCommand(cmd)"
                  (mouseenter)="slashSelectedIndex.set($index)"
                >
                  <span class="slash-cmd">{{ cmd.command }}</span>
                  <span class="slash-desc">{{ cmd.descriptionKey | transloco }}</span>
                </div>
              }
            </div>
          }

          <!-- Attachment preview chips -->
          @if (visibleComposerAttachments().length > 0 && !voiceStripShown() && !editing()) {
            <div class="attachment-row">
              @for (preview of visibleComposerAttachments(); track preview.id) {
                <div class="attachment-chip" [class.is-image]="preview.type === 'image'">
                  @if (preview.type === 'image' && preview.preview) {
                    <button
                      type="button"
                      class="attachment-thumb"
                      (click)="openImagePreview(preview)"
                      [attr.aria-label]="preview.name"
                    >
                      <img [src]="preview.preview" [alt]="preview.name" />
                    </button>
                  } @else {
                    <span class="attachment-icon">
                      <app-icon size="sm">{{
                        preview.type === 'audio' ? 'audiotrack' :
                        preview.type === 'video' ? 'videocam' :
                        preview.type === 'document' ? 'description' : 'insert_drive_file'
                      }}</app-icon>
                    </span>
                  }
                  <span class="attachment-meta">
                    <span class="attachment-name">{{ preview.name }}</span>
                    <span class="attachment-size">{{ preview.sizeFormatted }}</span>
                  </span>
                  <button
                    type="button"
                    class="attachment-remove"
                    (click)="removeAttachment(preview.id)"
                    [attr.aria-label]="'chat.composer.remove' | transloco"
                    [title]="'chat.composer.remove' | transloco"
                  >
                    <app-icon size="sm">close</app-icon>
                  </button>
                </div>
              }
            </div>
          }

          <!-- Upload error banner -->
          @if (chat.attachmentError(); as err) {
            <div class="attachment-error">
              <app-icon size="sm">error_outline</app-icon>
              <span>{{ err }}</span>
            </div>
          }

          <!-- A new session's defaults failed to load: Send stays blocked
               until a retry succeeds, so the reason and Retry stay here, not
               in the dismissable banner (D18). Styled from the global
               _chat-queued.scss: this component's sheet is at its budget. -->
          @if (draftDefaultsRetryLine()) {
            <div class="queued-actions draft-defaults" role="alert" data-testid="chat-draft-defaults">
              <span class="queued-note">{{ chat.draftDefaultsErrorText() || ('chat.draft.defaultsFailed' | transloco) }}</span>
              <button type="button" class="queued-action" data-testid="chat-draft-defaults-retry"
                      (click)="chat.retryDraftDefaults()">{{ 'chat.draft.defaultsRetry' | transloco }}</button>
            </div>
          }

          <!-- Dictation strip. Replaces the text box and the controls row while
               recording, and stays while the clip transcribes, with the waveform
               frozen and dimmed so "listening" and "working" never look alike.
               ✓ takes Send's far-right slot, ✕ sits far left, away from the thumb
               (dictation_composer_redesign.md). -->
          @if (voiceStripShown()) {
            <div
              class="recording-strip"
              [class.transcribing]="isTranscribing()"
              role="group"
              [attr.aria-label]="(isTranscribing() ? 'chat.composer.transcribing' : 'chat.composer.recordingLabel') | transloco"
            >
              <button
                type="button"
                class="recording-btn cancel"
                (click)="isTranscribing() ? cancelTranscription() : cancelRecording()"
                [attr.aria-label]="(isTranscribing() ? 'chat.composer.transcribeCancel' : 'chat.composer.recordingCancel') | transloco"
                [title]="(isTranscribing() ? 'chat.composer.transcribeCancel' : 'chat.composer.recordingCancel') | transloco"
              >
                <app-icon size="sm">close</app-icon>
              </button>
              <canvas #waveformCanvas class="recording-canvas" aria-hidden="true"></canvas>
              @if (isTranscribing()) {
                <span class="recording-status" aria-live="polite">{{ 'chat.composer.transcribing' | transloco }}</span>
              } @else {
                <span class="recording-time" [class.near-cap]="recordingNearCap()">
                  <span class="recording-dot" aria-hidden="true"></span>
                  {{ recordingDurationLabel() }}
                </span>
              }
              <button
                type="button"
                class="recording-btn confirm"
                [disabled]="isTranscribing()"
                (click)="stopRecording()"
                [attr.aria-label]="'chat.composer.recordingStop' | transloco"
                [title]="'chat.composer.recordingStop' | transloco"
              >
                @if (isTranscribing()) {
                  <span class="action-spinner" aria-hidden="true"></span>
                } @else {
                  <app-icon size="sm">check</app-icon>
                }
              </button>
            </div>
            @if (recordingNearCap()) {
              <div class="recording-cap-warning" role="status">{{ 'chat.composer.recordingCapWarning' | transloco }}</div>
            }
          } @else {
            @if (chat.rewindOutcomeUnknown()) {
              <div class="queued-actions">
                <span class="queued-note">{{ 'chat.rewind.outcomeUnknown' | transloco }}</span>
                <button type="button" class="queued-action"
                        [disabled]="chat.rewindInFlight()"
                        (click)="chat.refreshPendingRewindReceipt()">{{ 'chat.rewind.refreshReceipt' | transloco }}</button>
                <button type="button" class="queued-action"
                        [disabled]="chat.rewindInFlight()"
                        (click)="chat.retryPendingRewind()">{{ 'chat.rewind.retryExact' | transloco }}</button>
              </div>
            }
            @if (chat.rewindPrefill(); as prefill) {
              <button type="button" class="queued-action" (click)="insertRewindPrompt(prefill)">
                {{ 'chat.rewind.insertOriginalPrompt' | transloco }}
              </button>
            }
            <div class="composer-line">
              <textarea
                #inputEl
                class="chat-input"
                data-testid="chat-composer"
                [(ngModel)]="composerText"
                (ngModelChange)="onInputChange($event)"
                (input)="autoResizeInput()"
                (keydown)="onKeydown($event)"
                (pointerdown)="stopPromptCycling()"
                (paste)="onPaste($event)"
                (focus)="inputFocused.set(true)"
                (blur)="inputFocused.set(false)"
                [placeholder]="editing() ? '' : (inputPlaceholderKey() | transloco)"
                [readOnly]="savingEdit()"
                [attr.aria-describedby]="recall() ? 'chat-recall-hint' : null"
                [attr.aria-label]="'chat.input.defaultMobile' | transloco"
                [disabled]="!canCompose()"
                rows="1"
              ></textarea>
              @if (viewport.isMobile() && !editing()) {
                <ng-container *ngTemplateOutlet="helpButton"></ng-container>
              }
            </div>
          }

          @if (!voiceStripShown()) {
          @if (recall()) {
            <div class="follow-up-hint" id="chat-recall-hint" role="status">
              @if (editConflict()) {
                {{ 'chat.followUp.conflict' | transloco }}
              } @else if (editing(); as item) {
                {{ (item.state === 'held' ? 'chat.followUp.editSteer' : 'chat.followUp.editQueue') | transloco }}
              } @else {
                {{ 'chat.followUp.previous' | transloco }}
              }
            </div>
          }
          @if (!editing() && showSteer() && !isHelpCommand() && (composerText.trim() || visibleComposerAttachments().length)) {
            <div class="follow-up-hint" id="chat-follow-up-hint">{{ steerHint() | transloco }}</div>
          }
          <div class="composer-row">
            @if (editing()) {
              <div class="send-actions">
                <button type="button" class="send queue secondary" data-testid="chat-cancel-edit"
                        [disabled]="savingEdit()" (click)="exitRecall()">
                  {{ 'common.cancel' | transloco }}
                </button>
                @if (editConflict()) {
                  <button type="button" class="send queue" data-testid="chat-keep-edit"
                          [disabled]="!composerText.trim()" (click)="keepEdit()">
                    {{ 'chat.followUp.addToDraft' | transloco }}
                  </button>
                } @else {
                  <button type="button" class="send queue" data-testid="chat-save-submission"
                          [disabled]="!canSaveEdit()" (pointerdown)="$event.preventDefault()" (click)="saveEdit()">
                    {{ 'common.save' | transloco }}
                    @if (!isMobileDevice()) { <span aria-hidden="true">↵</span> }
                  </button>
                }
              </div>
            } @else {
            <!-- Attach button + popover menu. Open whenever the composer is:
                 a chip rides the outbox with the text, so on the landing
                 draft or a starting/ended session it uploads once the thread
                 it creates or resumes is ready. -->
            <div class="attach-wrap">
              <button
                type="button"
                class="ctrl"
                [disabled]="!canCompose()"
                [title]="'chat.composer.attach' | transloco"
                [class.active]="attachmentMenuOpen()"
                (click)="attachmentMenuOpen() ? closeAttachmentMenu() : openAttachmentMenu()"
              >
                <app-icon size="sm" class="ctrl-icon">attach_file</app-icon>
                <span class="ctrl-label">{{ 'chat.composer.attach' | transloco }}</span>
              </button>
              @if (attachmentMenuOpen()) {
                <div class="attach-menu" (click)="$event.stopPropagation()">
                  <button type="button" class="attach-menu-item" (click)="pickFile()">
                    <app-icon size="sm">folder_open</app-icon>
                    <span>{{ 'chat.composer.chooseFile' | transloco }}</span>
                  </button>
                  @if (hasCamera()) {
                    <button type="button" class="attach-menu-item" (click)="pickCamera()">
                      <app-icon size="sm">photo_camera</app-icon>
                      <span>{{ 'chat.composer.takePhoto' | transloco }}</span>
                    </button>
                  }
                </div>
                <div class="attach-menu-backdrop" (click)="closeAttachmentMenu()"></div>
              }
            </div>

            @if (!viewport.isMobile()) {
              <ng-container *ngTemplateOutlet="helpButton"></ng-container>
            }

            <!-- Direct camera shortcut on mobile devices -->
            @if (hasCamera() && isMobileDevice() && !showSteer()) {
              <button
                type="button"
                class="ctrl"
                [disabled]="!canCompose()"
                [title]="'chat.composer.takePhoto' | transloco"
                (click)="pickCamera()"
              >
                <app-icon size="sm" class="ctrl-icon">photo_camera</app-icon>
              </button>
            }

            <span class="spacer"></span>

            <!-- Dictate: always next to Send, so a typed draft can be extended
                 by voice and a follow-up dictated while a turn runs. Send keeps
                 the far-right slot in every state; on touch devices Enter is a
                 newline, so Send must always be a button (D2). -->
            @if (recall()) {
              <button type="button" class="ctrl" data-testid="chat-exit-recall" (click)="exitRecall()"
                      [attr.aria-label]="'common.cancel' | transloco" [title]="'common.cancel' | transloco">
                <app-icon size="sm">close</app-icon>
              </button>
            } @else if (hasAudioInput()) {
              <button
                type="button"
                class="dictate"
                [disabled]="!canCompose() || isTranscribing() || sttUnavailable()"
                [title]="(sttUnavailable() ? 'chat.composer.sttNotConfigured' : 'chat.composer.recordVoice') | transloco"
                [attr.aria-label]="(sttUnavailable() ? 'chat.composer.sttNotConfigured' : 'chat.composer.recordVoice') | transloco"
                (click)="startRecording()"
              >
                <app-icon size="sm" class="action-icon">mic</app-icon>
              </button>
            }
            @if (isHelpCommand()) {
              <button type="button" class="send queue" data-testid="chat-send" aria-haspopup="dialog"
                      [disabled]="!canSend()" (pointerdown)="$event.preventDefault()" (click)="send()">
                {{ 'chat.slash.help' | transloco }}
                @if (!isMobileDevice()) { <span aria-hidden="true">↵</span> }
              </button>
            } @else {
            <div class="send-actions">
              @if (showSteer()) {
                <button type="button" class="send queue" data-testid="chat-steer"
                        [class.secondary]="defaultAction() !== 'steer'"
                        [attr.aria-keyshortcuts]="shortcut('steer')"
                        [title]="steerHint() | transloco"
                        [attr.aria-label]="'chat.composer.steer' | transloco"
                        [attr.aria-describedby]="composerText.trim() ? 'chat-follow-up-hint' : null"
                        (pointerdown)="$event.preventDefault()"
                        (click)="send('steer')" [disabled]="!canSend() || !canSteer()">
                  {{ 'chat.composer.steer' | transloco }}
                  @if (shortcut('steer')) { <span aria-hidden="true">↵</span> }
                </button>
              }
              <button type="button" class="send" data-testid="chat-send"
                      [class.pending]="isPendingSend() && !showQueue()"
                      [class.queue]="showQueue()"
                      [class.secondary]="showSteer() && defaultAction() !== 'queue'"
                      [attr.aria-keyshortcuts]="shortcut('queue')"
                      [title]="(showQueue() ? 'chat.followUp.queueHint' : sendTitleKey()) | transloco"
                      [attr.aria-label]="(showQueue() ? 'chat.composer.queue' : 'chat.composer.send') | transloco"
                      (pointerdown)="$event.preventDefault()"
                      (click)="send(showQueue() ? 'queue' : undefined)" [disabled]="!canSend()">
                @if (showQueue()) {
                  {{ 'chat.composer.queue' | transloco }}
                  @if (shortcut('queue')) { <span aria-hidden="true">↵</span> }
                } @else if (isPendingSend() || chat.isAwaitingTurn()) {
                  <span class="action-spinner" aria-hidden="true"></span>
                } @else {
                  <app-icon size="sm" class="action-icon">arrow_upward</app-icon>
                }
              </button>
            </div>
            }
            }
          </div>
          }
          @if (showStop()) {
            <button type="button" class="send stop" data-testid="chat-stop"
                    [attr.data-stop-ring]="activeStopRing()" [disabled]="chat.isInterrupting()"
                    [title]="'chat.composer.stop' | transloco"
                    [attr.aria-label]="'chat.composer.stop' | transloco"
                    (pointerdown)="$event.preventDefault()" (click)="chat.interrupt()">
              <span class="stop-square" aria-hidden="true"></span>
            </button>
          }
        </div>

        <!-- Hidden file inputs -->
        <input
          #fileInput
          type="file"
          multiple
          accept="image/*,video/*,audio/*,.pdf,.doc,.docx,.txt,.md,.csv,.xls,.xlsx,.zip"
          (change)="onFilesSelected($event)"
          style="display: none;"
        />
        <input
          #cameraInput
          type="file"
          accept="image/*"
          capture="environment"
          (change)="onFilesSelected($event)"
          style="display: none;"
        />
      </div>

      <ng-template #helpButton>
        <button type="button" class="ctrl help-trigger" data-testid="session-help" aria-haspopup="dialog"
                [title]="'chat.help.title' | transloco" [attr.aria-label]="'chat.help.title' | transloco"
                (click)="openSessionHelp()">
          <app-icon size="sm" aria-hidden="true">help</app-icon>
          <span class="ctrl-label">{{ 'chat.help.button' | transloco }}</span>
        </button>
      </ng-template>
      <app-dialog [(open)]="showHelp" size="lg" [title]="'chat.help.title' | transloco"
                  [closeLabel]="'common.close' | transloco">
        @if (showHelp()) {
          <app-session-help [commands]="commandCatalog" [available]="commandsConnected() ? availableCommands() : null"
                            [touch]="isMobileDevice()"
                            [steer]="!chat.isOfficerThread() && chat.submissions.steerEnabled()" />
        }
      </app-dialog>

      <!-- Image preview dialog -->
      <app-dialog
        [open]="imagePreviewUrl() !== null"
        [title]="imagePreviewName()"
        size="lg"
        (closed)="closeImagePreview()"
      >
        @if (imagePreviewUrl(); as url) {
          <img [src]="url" [alt]="imagePreviewName()" class="image-preview-img" />
        }
      </app-dialog>

      <!-- /rewind target picker -->
      <app-dialog
        [open]="rewindPickerOpen()"
        (closed)="closeRewindPicker()"
        [title]="'chat.rewind.pickerTitle' | transloco"
        size="md">
        @if (rewindCandidates().length === 0) {
          <p class="rewind-picker-empty">{{ 'chat.rewind.pickerEmpty' | transloco }}</p>
        } @else {
          <div class="rewind-picker" (keydown)="onRewindPickerKeydown($event)">
            @if (rewindCandidates().length >= rewindFilterMin) {
              <input
                class="rewind-picker-filter"
                type="text"
                [placeholder]="'chat.rewind.pickerFilter' | transloco"
                [attr.aria-label]="'chat.rewind.pickerFilter' | transloco"
                (input)="rewindPickerQuery.set($any($event.target).value)" />
            } @else {
              <p class="rewind-picker-hint">{{ 'chat.rewind.pickerHint' | transloco }}</p>
            }
            @if (filteredRewindCandidates().length === 0) {
              <p class="rewind-picker-empty">{{ 'chat.rewind.pickerNoMatches' | transloco }}</p>
            } @else {
              <div class="rewind-picker-list">
                @for (turn of filteredRewindCandidates(); track turn.id) {
                  <button type="button" class="rewind-picker-item"
                          [title]="turn.content"
                          (click)="pickRewindTarget(turn)">
                    <span class="rewind-picker-time">{{ rewindStamp(turn.timestamp) }}</span>
                    <span class="rewind-picker-text">{{ turn.content }}</span>
                  </button>
                }
              </div>
            }
          </div>
        }
        <ng-container appDialogActions>
          <app-button variant="ghost" size="sm" (clicked)="closeRewindPicker()">
            {{ 'common.cancel' | transloco }}
          </app-button>
        </ng-container>
      </app-dialog>

      <!-- Rewind action dialog -->
      <app-dialog
        [open]="rewindTarget() !== null"
        (closed)="closeRewindSheet()"
        [title]="'chat.rewind.title' | transloco"
        size="md">
        <p class="rewind-quote">"{{ rewindQuote() }}"</p>
        <p class="rewind-target-meta">
          {{ rewindTargetStamp() }}
          @if (rewindHiddenCount() > 0) {
            <span> · {{ (rewindHiddenCount() === 1 ? 'chat.rewind.hidesOne' : 'chat.rewind.hidesMany') | transloco: {count: rewindHiddenCount()} }}</span>
          }
        </p>
        @if (chat.rewindPreviewLoading()) {
          <p class="rewind-caveat">{{ 'chat.rewind.checking' | transloco }}</p>
        }
        <div class="rewind-options">
          @if (chat.rewindModeAvailable('both')) {
            <button type="button" class="rewind-option"
                    [disabled]="chat.rewindInFlight()"
                    (click)="confirmRewind('both')">
              <app-icon size="sm" class="rewind-option-icon">history</app-icon>
              <span class="rewind-option-text">
                <span class="rewind-option-title">{{ 'chat.rewind.both' | transloco }}</span>
                <span class="rewind-option-desc">{{ 'chat.rewind.bothDesc' | transloco }}</span>
              </span>
            </button>
          }
          @if (chat.rewindModeAvailable('conversation')) {
            <button type="button" class="rewind-option"
                  [disabled]="chat.rewindInFlight() || chat.rewindPreviewLoading() || (chat.controlTransport('rewind') === 'rest' && !chat.rewindPreview()?.eligible)"
                  (click)="confirmRewind('conversation')">
              <app-icon size="sm" class="rewind-option-icon">chat_bubble</app-icon>
              <span class="rewind-option-text">
                <span class="rewind-option-title">{{ 'chat.rewind.conversation' | transloco }}</span>
                <span class="rewind-option-desc">{{ 'chat.rewind.conversationDesc' | transloco }}</span>
              </span>
            </button>
          }
          @if (chat.rewindModeAvailable('code')) {
            <button type="button" class="rewind-option"
                    [disabled]="chat.rewindInFlight()"
                    (click)="confirmRewind('code')">
              <app-icon size="sm" class="rewind-option-icon">folder</app-icon>
              <span class="rewind-option-text">
                <span class="rewind-option-title">{{ 'chat.rewind.code' | transloco }}</span>
                <span class="rewind-option-desc">{{ 'chat.rewind.codeDesc' | transloco }}</span>
              </span>
            </button>
          }
        </div>
        @if (chat.summarizeAvailable()) {
          <div class="rewind-options rewind-options-secondary">
          <button type="button" class="rewind-option"
                  (click)="confirmSummarizeUpTo()">
            <app-icon size="sm" class="rewind-option-icon">compress</app-icon>
            <span class="rewind-option-text">
              <span class="rewind-option-title">{{ 'chat.rewind.summarize' | transloco }}</span>
              <span class="rewind-option-desc">{{ 'chat.rewind.summarizeDesc' | transloco }}</span>
            </span>
          </button>
          </div>
        }
        <p class="rewind-caveat">{{ 'chat.rewind.refillHint' | transloco }}</p>
        @if (chat.controlTransport('rewind') === 'rest') {
          <p class="rewind-caveat">{{ 'chat.rewind.unchangedState' | transloco }}</p>
        }
        <p class="rewind-caveat">{{ 'chat.rewind.caveat' | transloco }}</p>
        <ng-container appDialogActions>
          <app-button variant="ghost" size="sm" (clicked)="closeRewindSheet()">
            {{ 'common.cancel' | transloco }}
          </app-button>
        </ng-container>
      </app-dialog>
    </div>
  `,
    styleUrls: ['./persistent-chat.component.scss'],
})
export class PersistentChatComponent implements OnInit, AfterViewChecked, OnDestroy {
    readonly canvasRequested = output<void>();
    /** An agent-written workspace path was activated in rendered Markdown.
     *  The host chat-page decides what a file can be shown in. */
    readonly workspaceFileRequested = output<string>();
    /** Open the session settings pane (host chat-page owns it). The optional
     *  payload names a section to focus — 'model' from the model/temp chips. */
    readonly settingsRequested = output<string | undefined>();
    /** On the landing route (`/`): the draft's text is kept in the landing's
     *  slot ({@link composerDraftId}). The host chat-page knows its route. */
    readonly landing = input(false);
    readonly chat = inject(PersistentChatService);
    readonly viewport = inject(ViewportService);
    private readonly api = inject(ApiService);
    private readonly transloco = inject(TranslocoService);
    private readonly i18n = inject(I18nService);
    private readonly http = inject(HttpClient);
    private readonly fileHandling = inject(FileHandlingService);
    readonly chatPrefs = inject(ChatPreferencesService);
    private readonly settings = inject(SettingsService);
    private readonly models = inject(ModelService);

    /** `--chat-content-width` / `--chat-body-font-size` bound on `.chat-container`,
     *  derived from the per-device preferences (see readingWidthToCss/textSizeToCss). */
    readonly chatWidthValue = computed(() => readingWidthToCss(this.chatPrefs.readingWidth()));
    readonly chatTextSizeValue = computed(() => textSizeToCss(this.chatPrefs.textSize()));
    private readonly deviceCapabilities = inject(DeviceCapabilitiesService);
    readonly capabilities = inject(CapabilitiesService);
    readonly voiceCaps = inject(VoiceCapabilitiesService);
    private readonly voiceRecording = inject(VoiceRecordingService);
    private readonly router = inject(Router);
    private readonly toast = inject(AppToastService);
    private readonly errors = inject(ErrorMessageService);
    private readonly sessionList = inject(SessionListService);
    private readonly injector = inject(Injector);
    private readonly destroyRef = inject(DestroyRef);

    /**
     * The running-command cards to show on (re)attach. Surfaces the agent's
     * in-flight tool calls that aren't already visible in a turn — see
     * pickRunningCommandCards.
     */
    readonly runningCommandCards = computed(() =>
        pickRunningCommandCards(this.chat.runningTools(), this.chat.turns()),
    );

    /** Reader-facing tier name for the offer card (vm -> VM, sandbox -> container). */
    readonly tierLabel = workspaceTierLabel;

    /** The workspace-upgrade offer/provisioning card, or null. */
    readonly workspaceOfferCard = computed(() =>
        pickWorkspaceOfferCard(
            this.chat.pendingWorkspaceOffer(),
            this.chat.workspaceUpgradeInProgress(),
            this.chat.continueAfterUpgrade(),
        ),
    );

    // --- Live compaction progress (knowledge-base/knowledge/features/context_summarization_rework.md S3)
    /** 1s tick driving the elapsed timer; interval runs only mid-compaction. */
    /** Escalation tier + m:ss label for the queued-turn bubble. */
    readonly queuedTier = computed(() => queueWaitTier(this.chat.awaitingElapsedMs()));
    /** The notice's tier: from the workspace's return after a wake, else
     *  from the send as queuedTier. */
    readonly queuedNoticeTier = computed(() => queueWaitTier(this.chat.awaitingNoticeElapsedMs()));
    readonly queuedNoticeKind = computed(() => {
        const poolStalled = this.chat.queueState()?.pool_stalled === true;
        // Held: the message waits for the release, not for an agent, and the
        // status line says why; "busy" would be false. A stalled pool still says so.
        if (this.containerHeld() && !poolStalled) return null;
        return queuedNotice(this.queuedNoticeTier(), poolStalled, this.containerWaking());
    });
    readonly queuedWaitLabel = computed(() => formatQueueWait(this.chat.awaitingElapsedMs()));
    /** Reason line under the parked bubble, keyed by run_queue.park_reason. */
    readonly parkedReasonKey = computed(() => queueParkReasonKey(this.chat.queueState()?.park_reason));
    readonly retryingParked = signal(false);

    async retryParked(): Promise<void> {
        if (this.retryingParked()) return;
        this.retryingParked.set(true);
        try {
            await this.chat.retryParked();
        } finally {
            this.retryingParked.set(false);
        }
    }

    /** Calls a parked unit's Continue / Stop card decides (empty: plain bubble). */
    readonly unknownToolCalls = computed(() => this.chat.queueState()?.unknown_tool_calls ?? []);
    readonly decidingUnknown = signal(false);

    /** The cut-off call's arguments, shown in full like an approval row's. */
    unknownCallArgs(call: SessionUnknownToolCall): string {
        return formatPermissionArgs(call.args);
    }

    async decideUnknownToolResult(decision: SessionUnknownToolResultDecision): Promise<void> {
        if (this.decidingUnknown()) return;
        this.decidingUnknown.set(true);
        try {
            await this.chat.decideUnknownToolResult(decision);
        } finally {
            this.decidingUnknown.set(false);
        }
    }

    readonly showStop = computed(() => this.chat.isStreaming() && !this.chat.isParked());
    readonly showQueue = computed(() => this.showStop() || this.chat.submissions.queued().length > 0);
    readonly showSteer = computed(() => this.showStop() && !this.chat.isOfficerThread() &&
        this.chat.submissions.steerEnabled());
    readonly canSteer = computed(() => this.showSteer() && this.chat.isConnected() &&
        !this.chat.isInterrupting() && !this.visibleComposerAttachments().length &&
        this.chat.submissions.canSteer(this.chat.currentStreamingTurn()?.turnNumber));
    readonly steerHint = computed(() => this.visibleComposerAttachments().length
        ? 'chat.followUp.textOnly' : this.canSteer() ? 'chat.followUp.steerHint' : 'chat.followUp.unavailable');
    readonly defaultAction = computed<FollowUpAction>(() => {
        if (!this.showSteer()) return 'queue';
        const model = this.chat.modelName() ?? this.chat.currentStreamingTurn()?.model ?? '';
        return resolveFollowUp(this.settings.preferences().session_enter_action, this.models.followUpByModel()[model]);
    });

    shortcut(action: FollowUpAction): string | null {
        return this.showSteer() && !this.isMobileDevice() && this.settings.preferencesLoad() === 'answered' &&
            action === this.defaultAction() ? 'Enter' : null;
    }

    @HostListener('document:visibilitychange')
    refreshOnReturn(): void {
        if (document.visibilityState !== 'visible') return;
        this.settings.loadPreferences();
        this.clockTick.set(performance.now());
    }

    readonly activeStopRing = computed(() => {
        if (!this.showStop() || !this.chat.isConnected() || !this.chatPrefs.showTurnActivity() ||
            this.chat.isInterrupting() || this.chat.pendingPermissions().length || this.chat.pendingQuestions().length) {
            return null;
        }
        return this.chatPrefs.stopRingMotion();
    });

    readonly turnPhase = computed(() => {
        if (!this.showStop()) return '';
        this.i18n.activeLang();
        const label = (name: string) => this.transloco.translate('chat.status.' + name);
        if (!this.chat.isConnected()) return label('reconnecting');
        if (this.chat.isInterrupting()) return label('stopping');
        if (this.chat.pendingPermissions().length) return label('approval');
        if (this.chat.pendingQuestions().length) return label('question');
        if (!this.chatPrefs.showTurnActivity()) return label('working');
        if (this.chat.compaction()) return label('compacting');
        const events = this.chat.currentStreamingTurn()?.events ?? [];
        const tools = new Set(this.chat.runningTools().map(tool => tool.id));
        for (const event of events) {
            if (event.kind === 'tool_call' && event.status === 'running') tools.add(event.id);
        }
        if (tools.size > 1) return this.transloco.translate('chat.status.tools', {count: tools.size});
        if (tools.size === 1) return label('tool');
        const last = events.at(-1);
        if (last?.kind === 'thought' && last.status === 'streaming') return label('thinking');
        if (last?.kind === 'text' && last.status === 'streaming') return label('writing');
        return label('working');
    });

    private readonly clockTick = signal(performance.now());
    readonly turnElapsed = computed(() => {
        if (!this.showStop() || !this.chat.isConnected() || !this.chatPrefs.showTurnActivity()) return '';
        const clock = this.chat.turnClock();
        if (!clock || clock.turnId !== this.chat.currentStreamingTurn()?.id) return '';
        return formatTurnTime(clock.elapsed + Math.max(0, this.clockTick() - clock.sampledAt),
            this.i18n.activeLang().startsWith('de'));
    });

    private readonly compactionNow = signal(Date.now());
    private compactionTimer: ReturnType<typeof setInterval> | null = null;

    readonly compactionElapsed = computed(() => {
        const comp = this.chat.compaction();
        if (!comp) return '0:00';
        const secs = Math.max(0, Math.floor((this.compactionNow() - comp.startedAt) / 1000));
        const m = Math.floor(secs / 60);
        return `${m}:${(secs % 60).toString().padStart(2, '0')}`;
    });

    /** One segment per pass for small counts; [] switches the template to the
     * continuous bar — a 9000-pass compaction must render fine too. */
    readonly compactionSegments = computed(() => {
        const comp = this.chat.compaction();
        if (!comp || comp.nPasses < 1 || comp.nPasses > 20) return [] as number[];
        return Array.from({length: comp.nPasses}, (_, i) => i + 1);
    });

    formatTokens(n: number): string {
        return n >= 1000 ? `${(n / 1000).toFixed(1)}k` : `${n}`;
    }

    /** Context fill % for the usage panel gauge (null until usage known).
     *  Anchored on the auto-compaction trigger (``compactionThresholdTokens``,
     *  the effective working-context ceiling), not the raw model window — so
     *  100% ≈ "a compaction is about to fire" rather than an arbitrary fraction
     *  of a window the agent never lets fill. Falls back to the model window if
     *  the agent hasn't reported the threshold yet (older backend). */
    readonly usageCtxPct = computed(() => {
        const u = this.chat.currentUsage();
        if (!u || u.inputTokens == null) return null;
        const denom = u.compactionThresholdTokens || u.ctxLimitTokens;
        if (!denom) return null;
        return Math.min(100, Math.round((100 * u.inputTokens) / denom));
    });

    /** Context-fill threshold level driving the gauge colour ramp
     *  (ok → warn → danger). Because the pct is anchored on the compaction
     *  trigger, ``danger`` (≥90%) literally means a compaction is imminent and
     *  ``warn`` (≥75%) that it's approaching. A null pct reads as 'ok'. */
    readonly usageCtxLevel = computed<'ok' | 'warn' | 'danger'>(() => {
        const pct = this.usageCtxPct();
        if (pct == null) return 'ok';
        if (pct >= 90) return 'danger';
        if (pct >= 75) return 'warn';
        return 'ok';
    });

    @ViewChild('messagesContainer') messagesContainer!: ElementRef<HTMLDivElement>;
    /**
     * The scroll pin's second observation target. Signal query because it's new
     * code; `messagesContainer` stays a decorator query because ~10 call sites
     * read it and migrating them is out of scope. `.required` is safe — neither
     * element sits inside an `@if`.
     */
    private readonly messagesInner = viewChild.required<ElementRef<HTMLDivElement>>('messagesInner');
    /** Header + its action row — measured to decide when the actions fold into
     *  the overflow menu (see the header-fold ResizeObserver in the ctor). */
    private readonly chatHeaderEl = viewChild.required<ElementRef<HTMLDivElement>>('chatHeaderEl');
    private readonly headerActionsEl = viewChild.required<ElementRef<HTMLDivElement>>('headerActionsEl');
    @ViewChild('inputEl') inputEl!: ElementRef<HTMLTextAreaElement>;
    @ViewChild('slashMenu') slashMenu?: ElementRef<HTMLDivElement>;
    @ViewChild('fileInput') fileInput?: ElementRef<HTMLInputElement>;
    @ViewChild(CloudReviewBannerComponent, {read: ElementRef}) cloudReviewBanner?: ElementRef<HTMLElement>;
    @ViewChild('cameraInput') cameraInput?: ElementRef<HTMLInputElement>;
    /** The strip renders the canvas only once recording has started, so the
     *  service gets it here rather than from startRecording(). */
    @ViewChild('waveformCanvas') set waveformCanvas(ref: ElementRef<HTMLCanvasElement> | undefined) {
        if (ref) this.voiceRecording.attachVisualizer(ref.nativeElement);
        else this.voiceRecording.detachVisualizer();
    }

    inputText = '';
    private composerDraftRevision = 0;

    // Keep the live draft (and its sessionStorage slot) separate throughout
    // browsing. Each recalled entry has its own temporary text for Up/Down.
    readonly recall = signal<{
        prompts: RecalledPrompt[];
        index: number;
        selection: [number, number];
    } | null>(null);
    readonly savingEdit = signal(false);
    private cyclingPrompts = false;
    private readonly recalled = computed(() => {
        const recall = this.recall();
        return recall?.prompts[recall.index];
    });
    readonly editing = computed(() => this.recalled()?.item);
    readonly editConflict = computed(() => {
        const item = this.editing();
        return !!item && !this.savingEdit() && !this.chat.submissions.pending().some(
            current => current.id === item.id && current.version === item.version,
        );
    });

    get composerText(): string {
        return this.recalled()?.text ?? this.inputText;
    }

    set composerText(value: string) {
        this.cyclingPrompts = false;
        const current = this.recalled();
        if (current) current.text = value;
        else this.inputText = value;
    }

    readonly showCitations = signal(false);
    /** Citation chips: numbering per answer, and no half-written handle while streaming. */
    protected readonly citationScopeFor = citationScopeFor;
    protected readonly citationScopeForText = citationScopeForText;
    protected readonly holdBackPartialHandle = holdBackPartialHandle;
    readonly showSshPanel = signal(false);

    /** Disconnect is a ~5s round trip (DELETE + agent/workspace teardown). The
     *  header button spins for it so the click reads as accepted; without it
     *  the whole wait looks like a dead button. */
    readonly isDisconnecting = signal(false);

    /** Bare hostname for `srw-ssh-proxy --stdio <apiHost>` (ssh-config.ts's
     *  HOST_PATTERN admits no scheme, path or port). `environment.apiUrl`
     *  carries the `/api` suffix and, in local/k3d dev, a scheme and port —
     *  only the hostname survives here. Computed once: the orchestrator's
     *  public host does not change without a page reload. */
    readonly sshApiHost = (() => {
        try {
            return new URL(environment.apiUrl).hostname;
        } catch {
            return '';
        }
    })();

    /** `SshGatewayInfo.hostname` (ssh.srw.works), or '' while loading / when
     *  the deployment has no gateway. Pulled out of the template because
     *  Angular's template type-checker mis-narrows the chained optional
     *  member + `noUncheckedIndexedAccess` index access below when written
     *  inline (TS2532 on a fully-guarded expression). */
    readonly sshGatewayHostname = computed(() => this.capabilities.sshGateway()?.hostname ?? '');

    /** First published host key's fingerprint, for first-connect
     *  verification. Only ever one entry in practice — the gateway rejects
     *  any host key that isn't Ed25519 (services/ssh_gateway_config.py) —
     *  but this still degrades to '' rather than assume the array is
     *  non-empty. */
    readonly sshHostKeyFingerprint = computed(() => {
        const gateway = this.capabilities.sshGateway();
        if (!gateway || gateway.host_keys.length === 0) return '';
        return gateway.host_keys[0]?.fingerprint ?? '';
    });

    /** SSH button gate: a deployed gateway AND a workspace it can reach —
     *  see {@link sshWorkspaceReachable} for what counts as reachable. */
    readonly sshButtonVisible = computed(
        () => !!this.capabilities.sshGateway() &&
            sshWorkspaceReachable(this.ideStatus(), this.chat.workspaceLifecycle()),
    );

    /**
     * Fold the header's secondary actions into the `⋮` overflow menu.
     *
     * Driven by the header's OWN width, not the viewport's: the chat pane shares
     * its row with the canvas/settings pane, so a 2560px desktop can hand this
     * header 500px. Keyed off `viewport.isMobile()` the actions simply ran past
     * the pane edge and were clipped by the split area — the buttons neither
     * moved nor shrank, they just stopped existing. See
     * knowledge-history/done/canvas_settings_pane_clips_chat_header_actions.md.
     */
    readonly headerCompact = computed(
        () => this.viewport.isMobile() || this.headerActionsOverflow(),
    );
    /** Measured half of {@link headerCompact} — set by the header ResizeObserver. */
    private readonly headerActionsOverflow = signal(false);
    /** Whether the action row shows its folded form now: the measurement's
     *  hysteresis anchor. A new session folds on the measurement alone
     *  ({@link headerSettingsIconOnly}), so its row is measured on a phone too. */
    private readonly headerFolded = computed(() =>
        this.chat.isDraftSession() ? this.headerActionsOverflow() : this.headerCompact(),
    );
    /** The header's Settings button: what it does, null where it is hidden. */
    readonly settingsAction = computed(() =>
        headerSettingsAction(this.chat.isDraftSession(), this.chat.isConnected()),
    );
    readonly settingsIconOnly = computed(() =>
        headerSettingsIconOnly(this.chat.isDraftSession(), this.viewport.isMobile(), this.headerActionsOverflow()),
    );
    /** The line with Retry above the input when the draft's defaults failed. */
    readonly draftDefaultsRetryLine = computed(() =>
        draftDefaultsRetryShown(this.chat.isDraftSession(), this.chat.draftDefaultsError(), this.chat.outbox().length),
    );
    readonly sendTitleKey = computed(() =>
        sendButtonTitleKey(this.chat.isStreaming(), this.chat.isDraftSession() && this.chat.draftDefaultsLoading()),
    );
    /** Where the composer's text is kept (composerDraftId). */
    private readonly composerDraftSlot = computed(() =>
        composerDraftId(this.chat.threadId(), this.landing(), this.chat.isDraftSession()),
    );
    /**
     * Natural width of the action row, remembered from the last render where it
     * was NOT folded. Folding shrinks the row, which would otherwise "prove"
     * there is room and unfold it again — this is the hysteresis anchor.
     */
    private headerActionsNaturalWidth = 0;

    // Input state
    readonly inputFocused = signal(false);

    // Composer attachments — device capabilities, recording, image preview.
    readonly hasCamera = signal(false);
    readonly hasAudioInput = signal(false);
    readonly isMobileDevice = signal(false);
    readonly attachmentMenuOpen = signal(false);
    readonly isRecording = signal(false);
    readonly recordingDuration = signal(0);
    /** The transcription in flight and the composer it belongs to. */
    private readonly transcription = signal<TranscriptionRun | null>(null);
    /** Scoped to its composer. This component is reused across sessions, and
     *  another session's transcription must neither show here nor hold Send. */
    readonly isTranscribing = computed(() => {
        const run = this.transcription();
        return run !== null && run.owner === this.chat.threadId();
    });
    /** The dictation strip is up: recording, or this composer's clip transcribing. */
    readonly voiceStripShown = computed(() => this.isRecording() || this.isTranscribing());
    /** The composer's chips: a dictation recording rides along unseen (D1). */
    readonly visibleComposerAttachments = computed(() => withoutDictation(this.chat.pendingAttachments()));
    /** For the bubble template. */
    readonly withoutDictation = withoutDictation;
    /** Set on destroy: a transcription that resolves later has no composer. */
    private composerDestroyed = false;
    // Hard cap on a single dictation (20 min). Generous enough for the "10+ min
    // voice message" case, while bounding memory + staying well under the 25 MB
    // backend cap (opus ≈ 0.3 MB/min ⇒ ~6 MB). The recording service is handed
    // this but doesn't enforce it, so we auto-stop here (below).
    private readonly maxRecordingSeconds = 1200;
    private capStopTriggered = false;
    /** True in the last minute before the cap → show a "stops soon" warning. */
    readonly recordingNearCap = computed(
        () =>
            this.isRecording() &&
            this.recordingDuration() >= this.maxRecordingSeconds - 60,
    );
    /** Recording elapsed as m:ss (raw seconds reads badly near the 20-min cap). */
    readonly recordingDurationLabel = computed(() => {
        const s = this.recordingDuration();
        return `${Math.floor(s / 60)}:${(s % 60).toString().padStart(2, '0')}`;
    });
    readonly imagePreviewUrl = signal<string | null>(null);
    readonly imagePreviewName = signal<string>('');
    // Drag-and-drop overlay state. dragEnterCount handles the
    // dragenter/dragleave-on-child-element quirk: the leave fires every
    // time the cursor crosses any nested element border, so we only hide
    // the overlay when the counter returns to zero.
    readonly isDragOver = signal(false);
    private dragEnterCount = 0;

    private capabilitiesSub?: Subscription;
    private recordingStateSub?: Subscription;

    // Dictation availability for the mic button. Only *positively-known*
    // unavailability disables it (fail-open: null/true ⇒ leave it enabled).
    // Read-aloud availability + playback now live in <app-read-aloud>.
    readonly sttUnavailable = computed(() => this.voiceCaps.stt() === false);

    /** The header badge's mode label (the raw value would title-case to "Read_only"). */
    readonly permissionModeLabelKey = computed(() => PERMISSION_MODE_LABEL_KEYS[this.chat.permissionMode()]);

    readonly showHelp = signal(false);

    isHelpCommand(): boolean {
        const text = this.composerText.trim();
        return text.length === HELP_COMMAND.length && text.toLowerCase() === HELP_COMMAND;
    }

    openSessionHelp(): void {
        this.showSlashMenu.set(false);
        this.showHelp.set(true);
    }

    // Slash command autocomplete
    readonly showSlashMenu = signal(false);
    readonly slashSelectedIndex = signal(0);
    private readonly slashQuery = signal('');
    // Help describes the entire catalog. Only a connected session can
    // tell us which remote commands to mark unavailable or offer for completion.
    readonly commandCatalog = SLASH_COMMANDS;
    readonly commandsConnected = computed(() => !this.chat.isDraftSession() && this.chat.isConnected());
    readonly availableCommands = computed(() =>
        this.commandCatalog.filter(c => c.command === HELP_COMMAND ||
            (this.commandsConnected() && this.chat.slashCommandAvailable(c.command))));
    readonly filteredCommands = computed(() =>
        this.availableCommands().filter(c => c.command.startsWith(this.slashQuery())));

    // Empty-state suggestions (loaded once per mount; the whole set renders, nothing is picked)
    private readonly pickedSuggestions = signal<Suggestion[]>([]);
    readonly displayedSuggestions = computed<DisplayedSuggestion[]>(() => {
        const lang = this.i18n.activeLang();
        return this.pickedSuggestions().map(s => ({
            icon: s.icon,
            text: lang === 'de-DE' ? (s.de || s.en) : s.en,
        }));
    });

    formatEndedAt(value: string | null): string {
        if (!value) return '';
        const lang = this.i18n.activeLang();
        try {
            return new Intl.DateTimeFormat(lang, {
                dateStyle: 'long',
                timeStyle: 'short',
            }).format(new Date(value));
        } catch {
            return value;
        }
    }

    // Startup step list — drives the provisioning card.
    // Order maps to the phases the orchestrator emits via the `status` WS message.
    private readonly STARTUP_PHASE_ORDER = ['creating', 'provisioning', 'booting', 'connecting'] as const;

    // Per-phase timing. Plain mutable maps + a revision signal so the computed
    // re-runs on transitions without forming a self-referential signal loop.
    private phaseStarts: Record<string, number> = {};
    private phaseDurations: Record<string, number> = {};
    private readonly phaseRevision = signal(0);
    private readonly nowTick = signal<number>(Date.now());
    private startupTickInterval: ReturnType<typeof setInterval> | null = null;
    private upgradeTickInterval: ReturnType<typeof setInterval> | null = null;

    /** The workspace-upgrade card: the startup card's look, the upgrade's steps. */
    readonly upgradeCard = computed(() => {
        const progress = this.chat.workspaceUpgradeProgress();
        if (!progress) return null;
        return {title: upgradeCardTitle(progress), rows: upgradeProgressRows(progress, this.nowTick())};
    });
    private prevActivePhase: string | null = null;
    private prevReadyForTiming = false;
    private prevThreadIdForTiming: string | null = null;

    readonly startupSteps = computed(() => {
        const order = this.STARTUP_PHASE_ORDER;
        const phase = this.chat.startupPhase();
        const isResuming = this.chat.turns().length > 0;
        // Subscribe to phase tracking changes and to the live tick.
        this.phaseRevision();
        const now = this.nowTick();
        let activeIdx: number;
        if (this.chat.isCreating()) {
            activeIdx = 0;
        } else if (phase && (order as readonly string[]).includes(phase)) {
            activeIdx = (order as readonly string[]).indexOf(phase);
        } else {
            // No live phase signal. Phases arrive in two batches: 'creating'
            // is set client-side and cleared in disconnect() before the
            // server-emitted 'provisioning' status frame arrives over the
            // control WS. During that gap, the previous fallback (`isResuming
            // ? 1 : 0`) regressed step 0 back to 'active', wiping the just-
            // recorded "2.0s" with a fresh spinner. Use the completed-count
            // as the floor so a step that finished stays done.
            const completedCount = order.filter(k => this.phaseDurations[k] != null).length;
            activeIdx = Math.max(completedCount, isResuming ? 1 : 0);
        }
        const isVm = this.chat.isVmSession();
        return order.map((key, idx) => {
            const state: 'done' | 'active' | 'todo' =
                idx < activeIdx ? 'done' : (idx === activeIdx ? 'active' : 'todo');
            let elapsedMs: number | null = null;
            if (state === 'done') {
                elapsedMs = this.phaseDurations[key] ?? null;
            } else if (state === 'active' && this.phaseStarts[key] != null) {
                elapsedMs = Math.max(0, now - this.phaseStarts[key]);
            }
            // A VM boot is the one multi-minute step; give it distinct copy so
            // the user knows the wait is expected, not a hang.
            const labelKey =
                key === 'booting' && isVm
                    ? 'chat.startup.steps.bootingVm'
                    : 'chat.startup.steps.' + key;
            return { key, state, elapsedMs, labelKey };
        });
    });

    /** The startup step to surface in the slim banner (active, or last as a fallback). */
    readonly currentStartupStep = computed(() => pickCurrentStartupStep(this.startupSteps()));

    /** While SRW waits after several failed starts, the sentence that says so
     *  takes the card's place, as long as it is there. */
    readonly startupShown = computed(
        () => this.chat.isStartingSession()
            && !(this.chat.startupPhase() === 'paused' && this.chat.error()),
    );

    /**
     * Show the slim startup banner once a turn exists while still starting —
     * mutually exclusive with the @empty centered card, so the card never
     * floats over the message list.
     */
    readonly startupBannerVisible = computed(() =>
        isStartupBannerVisible(this.startupShown(), this.chat.turns().length),
    );

    /**
     * Whether the composer accepts input: during startup (type + queue +
     * flush on ready), while connected, and in the landing draft (type first,
     * session created on send); false during a mid-session reconnect and
     * while the session's unit is parked.
     */
    readonly canCompose = computed(() =>
        canComposeDuringSession(
            this.chat.isConnected(),
            this.chat.isStartingSession(),
            this.chat.isDraftSession(),
            this.chat.threadStatus() === 'ended' || this.chat.threadStatus() === 'suspended',
            this.chat.isResuming(),
            this.chat.isParked(),
        ),
    );

    stepIcon(state: 'done' | 'active' | 'todo'): string {
        if (state === 'done') return 'check_circle';
        if (state === 'active') return 'progress_activity';
        return 'radio_button_unchecked';
    }

    formatElapsed(ms: number | null): string {
        if (ms == null) return '—';
        const s = Math.max(0, ms) / 1000;
        if (s < 10) return `${s.toFixed(1)}s`;
        if (s < 60) return `${Math.round(s)}s`;
        const m = Math.floor(s / 60);
        const rs = Math.round(s % 60);
        return `${m}m${rs.toString().padStart(2, '0')}s`;
    }

    // IDE status
    readonly ideStatus = signal<IdeSessionStatus | null>(null);
    readonly lifecycleReasonKey = workspaceLifecycleReasonKey;
    readonly lifecycleSince = workspaceLifecycleSince;
    /** The status line's lifecycle: a VM Session's, else a container
     *  Session's. The VM gates (IDE, SSH, menus) read the VM one alone. */
    readonly statusLifecycle = computed(() => this.chat.workspaceLifecycle() ?? this.chat.containerLifecycle());
    readonly storageLost = workspaceStorageLost;
    /** A container Session's workspace is asleep or on its way back, so a
     *  message waits for it rather than for an agent. */
    readonly containerWaking = computed(() => !this.chat.workspaceLifecycle() && !this.containerHeld() &&
        ['suspended', 'waking'].includes(this.chat.containerLifecycle()?.state ?? ''));
    /** A container Session's idle release is held, or its storage is lost: a
     *  message waits until that is over, and the status line gives the reason. */
    readonly containerHeld = computed(() => !this.chat.workspaceLifecycle() &&
        (this.chat.containerLifecycle()?.state === 'release_held' ||
            workspaceStorageLost(this.chat.containerLifecycle())));
    readonly workspaceCreationMessageKey = workspaceCreationMessageKey;
    readonly workspaceCreationMessageParams = workspaceCreationMessageParams;
    private idePollingTimer: ReturnType<typeof setInterval> | null = null;
    private pendingVmIdeOpen: VmIdeTab | null = null;
    private vmIdeOpenDestroyed = false;
    private idePollingAttempts = 0;

    private autoScroll = true;
    private lastSeenMessageCount = 0;
    /** Suppresses the scroll handler while restoring position after prepending older turns. */
    private isRestoringScroll = false;
    /** Opens the session at the message a search result names. */
    private readonly jump = new MessageJump({
        scroller: () => this.messagesContainer.nativeElement,
        stopFollowing: () => this.autoScroll = false,
        reveal: (turn) => this.revealTurn(turn),
        placed: () => {
            this.cameToMessage.set(true);
            this.noteDistance();
        },
        toLatest: () => this.jumpToLatest(),
    });

    constructor() {
        if (!this.models.loaded() && !this.models.loading()) this.models.load();
        // A chip popover's "show in citations list" opens the panel on it.
        effect(() => {
            if (this.chat.citationFocus() !== null) this.showCitations.set(true);
        });

        // Start/stop IDE polling when connection state changes
        effect(() => {
            const connected = this.chat.isConnected();
            const threadId = this.chat.threadId();
            if (this.pendingVmIdeOpen?.ownerId !== threadId) this.pendingVmIdeOpen?.abandon();
            if (connected && threadId) {
                this.startIdePolling(threadId);
            } else {
                this.stopIdePolling();
            }
        });

        // A thread switch or rewind invalidates the transcript snapshot.
        effect(() => {
            this.chat.threadId();
            this.chat.conversationRevision();
            this.recall.set(null);
            this.savingEdit.set(false);
        });

        // Another session opens at its end. The scroll handler alone would not
        // see to that: a session that fits on the screen never scrolls, so a
        // message shown there would leave the next session at its top.
        effect(() => {
            this.chat.threadId();
            if (this.jump.holds) return;
            this.autoScroll = true;
            this.scrolledAway.set(false);
            this.cameToMessage.set(false);
            this.revealedTurnId.set(null);
        });

        // Restore a persisted composer draft when a thread loads (e.g. after an
        // auth-redirect reload). Empty-guarded so it never clobbers text the
        // user is already typing; onInputChange writes the draft on every
        // keystroke and send() clears it once the message is in flight.
        // The landing's own slot too: its text comes back on `/`, and moves
        // with Settings → Create into the new session's (moveLandingDraft).
        effect(() => {
            const slot = this.composerDraftSlot();
            if (!slot || this.inputText.trim()) return;
            const draft = loadDraft(slot);
            if (draft) this.inputText = draft;
        });

        // Rewind hands the un-sent prompt back for edit-and-resend. Plain
        // ngModel field: assign + saveDraft by hand (no ngModelChange fires),
        // same trap denyOffer documents.
        effect(() => {
            const prefill = this.chat.rewindPrefill();
            if (
                prefill === null ||
                this.inputText !== prefill.draftSnapshot ||
                this.composerDraftRevision !== prefill.draftRevision
            ) return;
            this.inputText = prefill.prompt;
            this.composerDraftRevision++;
            saveDraft(this.composerDraftSlot(), this.inputText);
            this.chat.consumeRewindPrefill(prefill.clientRequestId);
            setTimeout(() => {
                this.inputEl?.nativeElement?.focus();
                this.autoResizeInput();
            });
        });

        // A stale Steer remains editable. Don't replace a newer draft or
        // silently attach files that were selected for a different send.
        effect(() => {
            const first = this.chat.outbox()[0];
            if (!this.recall() && first?.submission?.action === 'steer' && first.requiresReview &&
                !this.inputText.trim() && !this.chat.pendingAttachments().length) {
                this.reviewQueuedSend(first.localId);
            }
        });

        // Share one ticker between compaction and the turn clock.
        effect(() => {
            const active = this.chat.compaction() !== null || (this.showStop() &&
                this.chat.isConnected() && this.chatPrefs.showTurnActivity() && !!this.chat.turnClock());
            if (active && this.compactionTimer === null) {
                const tick = () => {
                    this.clockTick.set(performance.now());
                    this.compactionNow.set(Date.now());
                };
                tick();
                this.compactionTimer = setInterval(tick, 1000);
            } else if (!active && this.compactionTimer !== null) {
                clearInterval(this.compactionTimer);
                this.compactionTimer = null;
            }
        });

        // Load the empty-state suggestions. The set is deliberately NOT shuffled:
        // picking 4 of 8 at random per mount meant a chip seen once could not be
        // found again, which read as the list being broken.
        this.http.get<Suggestion[]>('assets/suggestions.json').subscribe({
            next: (list) => this.pickedSuggestions.set(list ?? []),
            error: () => this.pickedSuggestions.set([]),
        });

        // ===== The scroll pin =====
        //
        // ONE invariant: if the user is following the bottom, keep the bottom in
        // view — no matter what changed the height. This replaced six hand-added
        // hooks that each patched one *known cause* (turn appended, attachment
        // chip added, keyboard opened, ...). That list could never be complete:
        // the resume card was 1 of ~18 untracked height changes, and every new
        // bottom element was a latent bug until someone added hook #7. Observe
        // the effect, don't enumerate the causes.
        //
        // Full rationale, measurements and the rejected alternatives (scroll
        // anchoring, column-reverse, scroll-snap, CDK, afterRenderEffect, a
        // MutationObserver) live in
        // knowledge-base/knowledge/issues/cockpit_session_scroll_pin_misses_late_height_changes.md.
        afterNextRender(() => {
            const container = this.messagesContainer.nativeElement;
            const inner = this.messagesInner().nativeElement;

            // One observer, two targets — the asymmetry is the whole point. RO
            // reports an element's OWN box, so:
            //   inner     -> content growth (turns, streaming deltas, <img>
            //                decode, webfont swap, code-block collapse, the
            //                threadStatus resume card)
            //   container -> viewport shrink (composer autosize, Android
            //                keyboard, sibling banners) — content growth NEVER
            //                changes its box, it's flex:1.
            // Observing only `container` would never fire on a new message.
            // Both changing in one frame -> one callback, two entries -> one pin.
            const ro = new ResizeObserver(() => {
                // Pure DOM write: no signal reads, so there is no dependency
                // list to forget — that is the entire point. Runs after layout,
                // before paint (HTML "update the rendering" step 16; rAF is step
                // 14, paint is step 22), so NEVER defer this into rAF or
                // setTimeout: a rAF scheduled from here lands NEXT frame and the
                // current one paints 160px stale. That IS the historic
                // up-then-down jump, and it's what the deleted setTimeout(0)
                // hooks were doing.
                if (this.jump.holds) return this.jump.place();
                // The end can move away under a reader who does not scroll.
                if (!this.autoScroll && this.cameToMessage()) this.noteDistance();
                if (!shouldPin(this.autoScroll, this.isRestoringScroll)) return;
                container.scrollTop = pinTarget(container.scrollHeight, container.clientHeight);
            });

            ro.observe(inner);
            ro.observe(container);

            // The dangerous race is the opposite of the obvious one: the user
            // starts scrolling up, an RO tick lands before their scroll event,
            // autoScroll is still true, the pin yanks them back — and their
            // scroll event then computes at-bottom, so autoScroll stays true and
            // they physically cannot read back during streaming. RO fires on
            // every delta while streaming, so this gets *more* likely, not less.
            // Wheel/touch is the only user-intent signal a layout shift cannot
            // forge, which is why the escape can't be expressed via scroll events.
            const onWheel = ({deltaY}: WheelEvent) => {
                if (deltaY < 0 && container.scrollHeight > container.clientHeight) {
                    this.autoScroll = false;
                }
            };
            // Touch mirror of the wheel escape: a finger dragging DOWN scrolls
            // the content UP (away from the bottom). Same intent signal.
            let lastTouchY: number | null = null;
            const onTouchStart = (e: TouchEvent) => {
                lastTouchY = e.touches[0]?.clientY ?? null;
            };
            const onTouchMove = (e: TouchEvent) => {
                const y = e.touches[0]?.clientY;
                if (y == null || lastTouchY == null) return;
                if (y > lastTouchY && container.scrollHeight > container.clientHeight) {
                    this.autoScroll = false;
                }
                lastTouchY = y;
            };
            container.addEventListener('wheel', onWheel, {passive: true});
            container.addEventListener('touchstart', onTouchStart, {passive: true});
            container.addEventListener('touchmove', onTouchMove, {passive: true});

            this.destroyRef.onDestroy(() => {
                ro.disconnect();
                container.removeEventListener('wheel', onWheel);
                container.removeEventListener('touchstart', onTouchStart);
                container.removeEventListener('touchmove', onTouchMove);
            });
        });

        // ===== The header fold =====
        //
        // Same shape as the scroll pin: observe the effect, don't enumerate the
        // causes. The header narrows for reasons this component can't see — the
        // canvas/settings pane opening, the split gutter being dragged, the
        // sidebar collapsing, the window resizing — so measure the box instead
        // of subscribing to each trigger.
        //
        // Two targets again, and again asymmetric:
        //   header  -> the space available (pane resize, gutter drag)
        //   actions -> the space demanded (the IDE button appearing once the
        //              workspace is up, citations arriving, i18n swap). The
        //              header's own box NEVER changes when a button appears, so
        //              observing only it would fold too late — or not at all.
        afterNextRender(() => {
            const header = this.chatHeaderEl().nativeElement;
            const actions = this.headerActionsEl().nativeElement;

            const evaluate = () => {
                const folded = this.headerFolded();
                // `.header-right` is flex: 0 0 auto, so its box is its natural
                // width even while it overflows — no hidden probe render needed.
                // Only trust it while unfolded: the folded row is ~150px and
                // would "prove" there is room, then unfold, then overflow again.
                if (!folded) this.headerActionsNaturalWidth = actions.offsetWidth;

                const cs = getComputedStyle(header);
                const inner =
                    header.clientWidth -
                    (parseFloat(cs.paddingLeft) || 0) -
                    (parseFloat(cs.paddingRight) || 0);
                this.headerActionsOverflow.set(
                    shouldFoldHeaderActions(inner, this.headerActionsNaturalWidth, folded),
                );
            };

            const ro = new ResizeObserver(evaluate);
            ro.observe(header);
            ro.observe(actions);
            this.destroyRef.onDestroy(() => ro.disconnect());
        });

        // The placeholder renders inside the textarea's scroll area, so a
        // state swap to a longer string ("Type your message while the session
        // starts...") overflows the empty 56px box — and with the app's styled
        // scrollbars that shows a permanent track. Re-run the autosize when
        // the placeholder changes so the box grows to fit it.
        effect(() => {
            this.inputPlaceholderKey();
            this.i18n.activeLang();
            queueMicrotask(() => this.autoResizeInput());
        });

        // Track new messages that arrive while the user has scrolled up.
        // Drives the "Jump to latest · N new" pill (F5).
        effect(() => {
            const len = this.chat.turns().length;
            const away = this.scrolledAway();
            if (len < this.lastSeenMessageCount) {
                // Thread switch or messages cleared — start fresh.
                this.newMessageCount.set(0);
            } else if (away && len > this.lastSeenMessageCount) {
                const delta = len - this.lastSeenMessageCount;
                this.newMessageCount.update(n => n + delta);
                this.chat.growWindow(delta); // anchor the visible top while scrolled away
            } else if (!away) {
                this.newMessageCount.set(0);
            }
            this.lastSeenMessageCount = len;
        });

        // Track startup phase transitions to record per-step durations.
        effect(() => {
            const phase = this.chat.startupPhase();
            const isCreating = this.chat.isCreating();
            const ready = this.chat.sessionReady();
            const tid = this.chat.threadId();
            const order = this.STARTUP_PHASE_ORDER as readonly string[];

            // Reset when switching to a different thread, or when sessionReady
            // drops back to false. The null → realId transition during new-thread
            // creation must NOT reset — that would wipe the 'creating' phase
            // timing recorded while threadId was still null.
            const threadChanged = this.prevThreadIdForTiming != null && tid !== this.prevThreadIdForTiming;
            if (threadChanged || (this.prevReadyForTiming && !ready)) {
                this.phaseStarts = {};
                this.phaseDurations = {};
                this.prevActivePhase = null;
                this.phaseRevision.update(v => v + 1);
            }
            this.prevThreadIdForTiming = tid;
            this.prevReadyForTiming = ready;

            // Determine effective active phase (mirrors startupSteps logic, but
            // we only record timing once we have a real signal — not during the
            // brief null gap on resume).
            let active: string | null = null;
            if (!ready) {
                if (isCreating) active = 'creating';
                else if (phase && order.includes(phase)) active = phase;
            }

            if (active !== this.prevActivePhase) {
                const now = Date.now();
                if (this.prevActivePhase != null) {
                    const start = this.phaseStarts[this.prevActivePhase];
                    if (start != null) {
                        this.phaseDurations[this.prevActivePhase] = now - start;
                    }
                }
                if (active && this.phaseStarts[active] == null) {
                    this.phaseStarts[active] = now;
                }
                this.prevActivePhase = active;
                this.phaseRevision.update(v => v + 1);
            }

            // Tick every second while a phase is active so the live elapsed
            // time on the active row updates without manual refresh.
            if (active && !this.startupTickInterval) {
                this.nowTick.set(Date.now());
                this.startupTickInterval = setInterval(() => this.nowTick.set(Date.now()), 1000);
            } else if (!active && this.startupTickInterval) {
                clearInterval(this.startupTickInterval);
                this.startupTickInterval = null;
            }
        });

        // The upgrade card's active step counts every second, like startup's.
        effect(() => {
            const upgrading = this.chat.workspaceUpgradeProgress() !== null;
            if (upgrading && !this.upgradeTickInterval) {
                this.nowTick.set(Date.now());
                this.upgradeTickInterval = setInterval(() => this.nowTick.set(Date.now()), 1000);
            } else if (!upgrading && this.upgradeTickInterval) {
                clearInterval(this.upgradeTickInterval);
                this.upgradeTickInterval = null;
            }
        });
    }

    readonly completedTaskCount = computed(() =>
        this.chat.tasks().filter(t => t.status === 'completed').length
    );

    readonly tasksCollapsed = signal(true);

    readonly nextPendingTask = computed(() => {
        const tasks = this.chat.tasks();
        return tasks.filter(t => t.status === 'pending' || t.status === 'in_progress').pop() ?? null;
    });

    toggleTasksCollapsed(): void {
        this.tasksCollapsed.update(v => !v);
    }

    readonly connectionClass = computed(() => this.chat.connectionState());
    readonly connectionLabel = computed(() => {
        // Track language changes so the label re-translates when i18n switches.
        this.i18n.activeLang();
        const state = this.chat.connectionState();
        const key =
            state === 'connected' ? 'chat.connection.connected'
                : state === 'connecting' ? 'chat.connection.connecting'
                    : state === 'error' ? 'chat.connection.error'
                        : 'chat.connection.disconnected';
        return this.transloco.translate(key);
    });

    readonly isShowingReconnectBanner = computed(() => shouldShowReconnectBanner(
        this.chat.connectionState(),
        this.chat.threadStatus(),
        this.chat.sessionReady(),
        this.chat.reconnectAttempt(),
        this.chat.turns().length,
    ));
    protected readonly reconnectRetryingKey = reconnectRetryingKey;

    readonly scrolledAway = signal(false);
    readonly newMessageCount = signal(0);
    /** A link led to a message, and the reader has not been at the end since. */
    readonly cameToMessage = signal(false);
    readonly showJumpToLatest = computed(
        () => this.scrolledAway() && (this.newMessageCount() > 0 || this.cameToMessage()),
    );

    // Let the template pipe update when a newly selected language finishes loading.
    readonly inputPlaceholderKey = computed(() => {
        const draft = this.chat.isDraftSession();
        const parked = !draft && this.chat.isParked();
        return composerPlaceholderKey({
            draft,
            mobile: this.viewport.isMobile(),
            reconnecting: !draft && this.isShowingReconnectBanner(),
            resuming: !draft && this.chat.isResuming(),
            threadStatus: draft ? null : this.chat.threadStatus(),
            parked,
            parkedOverUnknownResults: parked && this.unknownToolCalls().length > 0,
            parkedRetryable: parked && this.chat.queueState()?.retryable === true,
            starting: !draft && this.chat.isStartingSession(),
            connected: !draft && this.chat.isConnected(),
            interrupting: !draft && this.chat.isInterrupting(),
            streaming: !draft && this.chat.isStreaming(),
            awaitingTurn: !draft && this.chat.isAwaitingTurn(),
        });
    });

    /** True while sends are queued — waiting for readiness, flushing, or mid
     *  upload (an item stays in the outbox until every attachment resolves and
     *  the POST is accepted) — drives the send-button spinner. */
    readonly isPendingSend = computed(() => this.chat.outbox().length > 0);

    // Note: queueing is now supported, so canSend no longer blocks on a pending
    // send — the user can line up a second message while the first is in flight.
    // A method, NOT a computed: `inputText` is a plain ngModel field, so a
    // computed only re-evaluated when an unrelated signal dep happened to
    // change — on an otherwise-idle session the send button stayed disabled
    // while typing (Enter still worked; send() checks the field directly).
    // The (input)/(ngModelChange) bindings schedule CD, so a method re-reads
    // the field on every keystroke.
    canSend(): boolean {
        // A send during transcription would leave the transcript behind.
        if (this.isTranscribing() || this.editing()) return false;
        if (this.isHelpCommand()) return this.canCompose();
        if (
            this.chat.isDraftSession() &&
            (this.chat.draftDefaultsLoading() || this.chat.draftDefaultsError() ||
                this.chat.draftDatasourceIds() === null)
        ) return false;
        // A hidden recording alone is not a message: its text is the message.
        return canSendMessage(
            this.canCompose(),
            this.composerText,
            this.visibleComposerAttachments().length,
        );
    }

    ngOnInit(): void {
        this.capabilitiesSub = this.deviceCapabilities.getCapabilities().subscribe((caps) => {
            this.hasCamera.set(caps.hasCamera);
            this.hasAudioInput.set(caps.hasAudioInput);
            this.isMobileDevice.set(caps.isMobile);
        });
        this.recordingStateSub = this.voiceRecording.getRecordingState().subscribe((state) => {
            this.isRecording.set(state.isRecording);
            this.recordingDuration.set(state.duration);
            // Enforce the cap the service is handed but doesn't itself apply:
            // stop once at the limit so a long dictation ends cleanly (and stays
            // under the 25 MB backend cap) instead of growing unbounded.
            if (
                state.isRecording &&
                state.duration >= this.maxRecordingSeconds &&
                !this.capStopTriggered
            ) {
                this.capStopTriggered = true;
                void this.stopRecording();
            }
            if (!state.isRecording) this.capStopTriggered = false;
        });
    }

    ngAfterViewChecked(): void {
        this.collapseCodeBlocks();
        this.addCopyButtons();
    }

    ngOnDestroy(): void {
        // Don't disconnect — keep session alive across navigation
        this.stopIdePolling();
        this.vmIdeOpenDestroyed = true;
        this.pendingVmIdeOpen?.abandon();
        if (this.startupTickInterval) {
            clearInterval(this.startupTickInterval);
            this.startupTickInterval = null;
        }
        if (this.upgradeTickInterval) {
            clearInterval(this.upgradeTickInterval);
            this.upgradeTickInterval = null;
        }
        if (this.compactionTimer) {
            clearInterval(this.compactionTimer);
            this.compactionTimer = null;
        }
        this.capabilitiesSub?.unsubscribe();
        this.recordingStateSub?.unsubscribe();
        this.composerDestroyed = true;
        if (this.isRecording() || this.voiceRecording.isStarting()) {
            this.voiceRecording.cancelRecording();
        }
    }

    autoResizeInput(): void {
        const el = this.inputEl?.nativeElement;
        if (!el) return;
        el.style.height = 'auto';
        el.style.height = el.scrollHeight + 'px';
        // The composer and the message list are flex siblings, so the `height:auto`
        // reset above transiently enlarges .messages, and the browser clamps its
        // scrollTop up by ~one line on the shrunken scrollport — then never restores
        // it when the max grows back. Re-pin in the SAME frame, synchronously, so the
        // clamp and the re-pin never paint separately; a deferred re-pin is what made
        // the conversation visibly jump up-then-down on every keystroke.
        //
        // The ResizeObserver structurally CANNOT replace this one, which is why it
        // survived the cull: the enlargement is transient within a single task (the
        // `scrollHeight` read forces layout, then the next line restores the height),
        // so .messages ends the task at the size RO last reported. RO fires on
        // observed *change*; it never sees a transient. Only re-pin when the user was
        // already following the bottom. A message that is being held needs the
        // same: the clamp moves it too.
        if (this.jump.holds) {
            this.jump.place();
        } else if (shouldPin(this.autoScroll, this.isRestoringScroll)) {
            this.scrollToBottom();
        }
    }

    send(override?: FollowUpAction): void {
        if (!this.canSend()) return;
        const text = this.composerText.trim();
        if (!text && this.chat.pendingAttachments().length === 0) return;

        // The landing's first send clears the landing's slot.
        const draftSlot = this.composerDraftSlot();
        this.showSlashMenu.set(false);
        // Handle locally before any Send, Queue, Steer or session creation.
        if (this.isHelpCommand()) {
            this.clearSentPrompt(draftSlot);
            this.openSessionHelp();
            return;
        }
        // /rewind is pure UI — open the target picker instead of handing the
        // text to the service, which would send it to the agent as chat.
        if (isRewindCommand(text)) {
            // Not offered in the slash menu either, but a typed-out /rewind
            // must be refused out loud rather than vanish without a word.
            if (!this.chat.rewindModeAvailable('conversation')) {
                this.chat.error.set(this.transloco.translate('chat.rewind.unavailable'));
                return;
            }
            this.clearSentPrompt(draftSlot);
            this.openRewindPicker();
            return;
        }
        // Resolve once, before the canvas flush or any file upload. A
        // temporarily unavailable default never silently becomes Queue.
        const action = override ?? (this.showQueue() ? this.defaultAction() : undefined);
        if (action === 'steer' && !this.canSteer() && !text.startsWith('/')) {
            this.chat.error.set(this.transloco.translate(this.steerHint()));
            return;
        }
        // On deployments without submission support, preserve legacy Send
        // (including the old Queue behavior). A Steer never goes to /input.
        const durable = action === 'steer' || (action === 'queue' && this.chat.submissions.stagesQueue());
        // Mobile: dismiss the on-screen keyboard now the message is on its way,
        // so the reply renders into the reclaimed height. The keyboard collapse
        // grows .messages, which the ResizeObserver catches and re-pins
        // (autoScroll is set below). Desktop keeps focus for rapid follow-up.
        if (this.isMobileDevice()) {
            this.inputEl?.nativeElement?.blur();
        }
        const recalled = this.recall();
        const revision = this.chat.conversationRevision();
        const draftRevision = this.composerDraftRevision;
        this.clearSentPrompt(draftSlot);
        this.jump.release();
        this.autoScroll = true;
        // Fire-and-forget. On a hard send failure the service rolls back the
        // optimistic bubble; restore the draft so the user can retry (unless
        // they've already started typing a new one). The error banner set by
        // the service explains why. Re-persist explicitly — a programmatic
        // inputText assignment does not fire ngModelChange.
        const posted = durable ? this.chat.sendMessage(text, {action}) : this.chat.sendMessage(text);
        void posted.then((ok) => {
            if (ok !== false || draftSlot !== this.composerDraftSlot()) return;
            if (recalled) {
                if (this.composerDestroyed || this.recall() || this.composerDraftRevision !== draftRevision ||
                    revision !== this.chat.conversationRevision()) return;
                this.recall.set(recalled);
                this.showRecalledText();
            } else if (!this.inputText.trim()) {
                this.inputText = text;
                saveDraft(draftSlot, text);
            }
        });

        setTimeout(() => this.autoResizeInput());
    }

    private clearSentPrompt(slot: string | null): void {
        if (this.recall()) {
            this.exitRecall();
        } else {
            this.inputText = '';
            // A paste and Enter can land in the same render. In that case
            // ngModel sees '' both times and skips clearing the native text.
            const el = this.inputEl?.nativeElement;
            if (el) el.value = '';
            clearDraft(slot);
        }
    }

    // ===== Composer attachment / camera / voice handlers =====

    /** Open the attachment menu. */
    openAttachmentMenu(): void {
        this.attachmentMenuOpen.set(true);
    }

    /** Close the attachment menu. */
    closeAttachmentMenu(): void {
        this.attachmentMenuOpen.set(false);
    }

    /** Open the OS file picker. */
    pickFile(): void {
        this.closeAttachmentMenu();
        this.fileInput?.nativeElement.click();
    }

    /** Capture a photo: hidden camera input on mobile, getUserMedia overlay on desktop. */
    pickCamera(): void {
        this.closeAttachmentMenu();
        if (this.isMobileDevice()) {
            this.cameraInput?.nativeElement.click();
        } else {
            void this.openDesktopCamera();
        }
    }

    /**
     * Queue accepted previews and surface a rejection (if any) in the
     * composer's error banner. Centralizes what all four attach entry points
     * (file picker, paste, camera, drop) do with a createFilePreviews()
     * result, including an ordering that matters: addAttachments() always
     * clears attachmentError (see persistent-chat.service.ts), so the
     * rejection must be set AFTER queuing previews, not before, or a
     * selection that both accepts some files and rejects others would have
     * its error wiped the instant it's set.
     */
    private applyFilePreviews({previews, rejected}: FilePreviewResult): void {
        this.chat.addAttachments(previews);
        const rejection = describeAttachmentRejection(rejected);
        if (rejection) {
            this.chat.attachmentError.set(this.transloco.translate(rejection.key, rejection.params));
        }
    }

    /** Handler for both `<input type=file>` (file picker and mobile camera). */
    async onFilesSelected(event: Event): Promise<void> {
        const input = event.target as HTMLInputElement;
        if (!input.files || input.files.length === 0) return;
        this.applyFilePreviews(await this.fileHandling.createFilePreviews(Array.from(input.files)));
        // Allow re-selecting the same file later.
        input.value = '';
    }

    /**
     * Paste-to-attach (#11): when the clipboard carries files — a screenshot,
     * a copied image, or a file from the OS file manager — divert them into
     * the same attachment flow as the Attach button and drag-drop, rather than
     * letting the browser paste a data URL (or nothing) into the textarea.
     * Plain-text pastes carry no file items, so they fall through untouched.
     */
    async onPaste(event: ClipboardEvent): Promise<void> {
        const files = extractClipboardFiles(event.clipboardData?.items, Date.now());
        if (files.length === 0) return; // text paste — let the default run
        event.preventDefault();
        if (this.editing()) return;
        this.applyFilePreviews(await this.fileHandling.createFilePreviews(files));
    }

    /** Drop one queued attachment. */
    removeAttachment(id: string): void {
        this.chat.removeAttachment(id);
    }

    /** Open the image preview dialog. */
    openImagePreview(preview: FilePreview): void {
        if (preview.type !== FileType.IMAGE || !preview.preview) return;
        this.imagePreviewName.set(preview.name);
        this.imagePreviewUrl.set(preview.preview);
    }

    /** A sent image's thumbnail, opened in the same dialog. */
    openAttachmentPreview(preview: {url: string; name: string}): void {
        this.imagePreviewName.set(preview.name);
        this.imagePreviewUrl.set(preview.url);
    }

    /** Whether a sent file gets a thumbnail (raster images only). */
    readonly canThumbnail = canThumbnail;

    closeImagePreview(): void {
        this.imagePreviewUrl.set(null);
        this.imagePreviewName.set('');
    }

    /** Begin dictation (tap to start; the strip's ✓/✕ ends it). */
    async startRecording(): Promise<void> {
        if (this.isRecording() || this.voiceRecording.isStarting()) return;
        this.capStopTriggered = false;
        this.chat.attachmentError.set(null);
        haptic();
        try {
            await this.voiceRecording.startRecording({
                audioConstraints: {
                    echoCancellation: true,
                    noiseSuppression: true,
                    autoGainControl: true,
                },
            });
        } catch (e: any) {
            // Surface a permission/hardware error in the same banner used by uploads.
            const msg = e?.name === 'NotAllowedError'
                ? this.transloco.translate('chat.composer.micDenied')
                : this.transloco.translate('chat.composer.micError');
            this.chat.attachmentError.set(msg);
        }
    }

    /**
     * Stop recording and transcribe the clip into the composer text.
     *
     * The transcript is appended to `inputText` (never clobbering a typed
     * draft). With a transcript, the audio still uploads to `uploads/` with the
     * message and the agent is told where it is, but it is no chip (D1). With
     * no transcript (silence, music, an STT failure, no STT model) the audio is
     * a visible chip, so the user sees what will be sent.
     *
     * Reactivity note: `inputText` is a plain field, so assigning it does not
     * schedule change detection on its own — the `addAttachments` call below
     * writes the `pendingAttachments` signal, which triggers the pass that
     * re-syncs the textarea to show the transcript.
     */
    async stopRecording(): Promise<void> {
        if (!this.isRecording()) return;
        // The composer this clip belongs to: a session, or the landing draft
        // (null), which transcribes through the account route.
        const threadId = this.chat.threadId();
        const run: TranscriptionRun = {owner: threadId, cancelled: false, cancel$: new Subject<void>()};
        // Claim the strip before the recorder stops, so it goes straight from
        // "recording" to "transcribing" without blinking back to the text box.
        this.transcription.set(run);
        // Only clear our own: the user may have started another one since.
        const finish = () => {
            if (this.transcription() === run) this.transcription.set(null);
        };
        haptic();
        const result = await this.voiceRecording.stopRecording();
        if (!result || run.cancelled) return finish();
        if (result.duration < 1) {
            finish();
            this.chat.attachmentError.set(this.transloco.translate('chat.composer.recordingTooShort'));
            return;
        }
        const preview = await this.fileHandling.createAudioFilePreview(result);
        if (run.cancelled) return finish();
        const res = await firstValueFrom(
            this.api.transcribeVoice(threadId, preview.file).pipe(takeUntil(run.cancel$)),
            {defaultValue: 'cancelled' as const},
        ).finally(finish);
        if (res === 'cancelled' || run.cancelled) return;
        // A long clip can outlive its composer: the user switched sessions
        // (this component is reused) or left the draft (it is destroyed).
        // Drop the text AND the audio — composer chips never follow the user
        // to another thread, and a late chip would upload into the wrong one.
        if (this.composerDestroyed || this.chat.threadId() !== threadId) return;

        const transcript = res && res !== 'unavailable' ? res.text.trim() : '';
        if (transcript) {
            this.inputText = this.inputText.trim()
                ? `${this.inputText.trim()}\n\n${transcript}`
                : transcript;
        }
        this.chat.addAttachments([transcript ? {...preview, dictation: true} : preview]);
        // After addAttachments, which clears the banner.
        if (res === null) {
            // Transport/server error — the audio is attached, say why.
            this.chat.attachmentError.set(this.transloco.translate('chat.composer.transcribeError'));
        } else if (res !== 'unavailable' && !transcript) {
            this.chat.attachmentError.set(this.transloco.translate('chat.composer.noSpeech'));
        }
        // 'unavailable' (no STT model configured) → attach audio silently.
        //
        // Resize after the render that swaps the strip back for the text box.
        // Even then ngModel has not written the value yet (it does so in a
        // promise after the pass), so the box would measure empty and stay one
        // line tall with the transcript's second line cut off. Write the value
        // first; ngModel writes the same one a moment later.
        afterNextRender(() => {
            const el = this.inputEl?.nativeElement;
            if (!el) return;
            if (el.value !== this.inputText) el.value = this.inputText;
            this.autoResizeInput();
            // Desktop: put the cursor at the end, ready to edit or press Enter.
            // Phones keep the keyboard down until the user taps the text.
            if (transcript && !this.isMobileDevice()) {
                el.focus();
                el.setSelectionRange(el.value.length, el.value.length);
            }
        }, {injector: this.injector});
    }

    cancelRecording(): void {
        this.voiceRecording.cancelRecording();
    }

    /** ✕ / Esc while transcribing: abort the request, nothing lands. */
    cancelTranscription(): void {
        const run = this.transcription();
        if (!run) return;
        run.cancelled = true;
        run.cancel$.next();
        this.transcription.set(null);
    }

    /** Esc cancels and Enter confirms while the dictation strip is up. A key
     *  on one of the strip's own buttons keeps its native meaning. */
    @HostListener('document:keydown', ['$event'])
    onDictationKey(event: KeyboardEvent): void {
        if (!this.voiceStripShown() || event.isComposing) return;
        if ((event.target as HTMLElement | null)?.closest?.('.recording-strip button')) return;
        if (event.key === 'Escape') {
            event.preventDefault();
            if (this.isTranscribing()) this.cancelTranscription();
            else this.cancelRecording();
        } else if (event.key === 'Enter' && !event.shiftKey && this.isRecording()) {
            event.preventDefault();
            void this.stopRecording();
        }
    }

    /** A recording belongs to the text it was transcribed into. Once the box
     *  is cleared it has no message left, and as it has no chip, nothing else
     *  would remove it. */
    private dropOrphanedDictation(): void {
        for (const p of this.chat.pendingAttachments()) {
            if (p.dictation) this.chat.removeAttachment(p.id);
        }
    }

    /** Desktop camera path: live MediaStream in a fullscreen overlay; capture to JPEG. */
    private async openDesktopCamera(): Promise<void> {
        let stream: MediaStream | null = null;
        try {
            stream = await navigator.mediaDevices.getUserMedia({video: true});
        } catch (e: any) {
            const msg = e?.name === 'NotAllowedError'
                ? this.transloco.translate('chat.composer.cameraDenied')
                : this.transloco.translate('chat.composer.cameraError');
            this.chat.attachmentError.set(msg);
            return;
        }

        // The overlay is appended to document.body so it sits above the
        // app shell and isn't constrained by any scoped scroll containers.
        // That also means scoped component styles don't reach it — inline
        // styles below.
        const overlay = document.createElement('div');
        overlay.style.cssText =
            'position:fixed;inset:0;background:rgba(0,0,0,0.92);' +
            'z-index:9999;display:flex;flex-direction:column;align-items:center;' +
            'justify-content:center;gap:20px;';
        const video = document.createElement('video');
        video.srcObject = stream;
        video.autoplay = true;
        video.playsInline = true;
        video.style.cssText = 'max-width:90vw;max-height:70vh;border-radius:var(--radius-control);background:#000;';
        const buttons = document.createElement('div');
        buttons.style.cssText = 'display:flex;gap:12px;';
        const captureBtn = document.createElement('button');
        captureBtn.type = 'button';
        captureBtn.textContent = this.transloco.translate('chat.composer.capturePhoto');
        captureBtn.style.cssText =
            'padding:10px 20px;font-size:14px;font-weight:500;border:none;' +
            'border-radius:var(--radius-control);background:#3399D6;color:#fff;cursor:pointer;';
        const cancelBtn = document.createElement('button');
        cancelBtn.type = 'button';
        cancelBtn.textContent = this.transloco.translate('common.cancel');
        cancelBtn.style.cssText =
            'padding:10px 20px;font-size:14px;font-weight:500;border:none;' +
            'border-radius:var(--radius-control);background:#444;color:#fff;cursor:pointer;';
        buttons.appendChild(captureBtn);
        buttons.appendChild(cancelBtn);
        overlay.appendChild(video);
        overlay.appendChild(buttons);
        document.body.appendChild(overlay);

        const cleanup = () => {
            stream?.getTracks().forEach((t) => t.stop());
            if (overlay.parentNode) overlay.parentNode.removeChild(overlay);
        };

        await new Promise<void>((resolve) => (video.onloadedmetadata = () => resolve()));

        captureBtn.onclick = () => {
            const canvas = document.createElement('canvas');
            canvas.width = video.videoWidth;
            canvas.height = video.videoHeight;
            const ctx = canvas.getContext('2d');
            if (!ctx) {
                cleanup();
                return;
            }
            ctx.drawImage(video, 0, 0);
            canvas.toBlob(
                async (blob) => {
                    if (blob) {
                        const file = new File([blob], `photo-${Date.now()}.jpg`, {
                            type: 'image/jpeg',
                            lastModified: Date.now(),
                        });
                        this.applyFilePreviews(await this.fileHandling.createFilePreviews([file]));
                    }
                    cleanup();
                },
                'image/jpeg',
                0.9,
            );
        };
        cancelBtn.onclick = cleanup;
        overlay.onclick = (e) => {
            if (e.target === overlay) cleanup();
        };
    }

    // ===== Drag-and-drop file handling =====

    /** True when the dragged payload includes files (not text or HTML). */
    private hasFilePayload(event: DragEvent): boolean {
        const types = event.dataTransfer?.types;
        if (!types) return false;
        // Spec says types is DOMStringList; browsers expose Array-like.
        for (let i = 0; i < types.length; i++) {
            if (types[i] === 'Files') return true;
        }
        return false;
    }

    @HostListener('dragenter', ['$event'])
    onDragEnter(event: DragEvent): void {
        if (!this.hasFilePayload(event)) return;
        event.preventDefault();
        this.dragEnterCount++;
        if (this.dragEnterCount === 1) this.isDragOver.set(true);
    }

    @HostListener('dragover', ['$event'])
    onDragOver(event: DragEvent): void {
        if (!this.hasFilePayload(event)) return;
        // preventDefault on dragover is what tells the browser this is a
        // valid drop target. Without it, the drop event never fires.
        event.preventDefault();
        if (event.dataTransfer) event.dataTransfer.dropEffect = 'copy';
    }

    @HostListener('dragleave', ['$event'])
    onDragLeave(event: DragEvent): void {
        if (!this.hasFilePayload(event)) return;
        this.dragEnterCount = Math.max(0, this.dragEnterCount - 1);
        if (this.dragEnterCount === 0) this.isDragOver.set(false);
    }

    @HostListener('drop', ['$event'])
    async onDrop(event: DragEvent): Promise<void> {
        if (!this.hasFilePayload(event)) return;
        event.preventDefault();
        this.dragEnterCount = 0;
        this.isDragOver.set(false);

        const files = event.dataTransfer?.files;
        if (!files || files.length === 0) return;
        // Same gate as the Attach button: wherever the composer is open the
        // chip rides the outbox with the text (the landing draft included,
        // where no session exists yet). A mid-session reconnect or a parked
        // unit closes both.
        if (!this.canCompose() || this.editing()) return;

        this.applyFilePreviews(await this.fileHandling.createFilePreviews(Array.from(files)));
    }

    onInputChange(value: string): void {
        if (this.editing()) return;
        this.composerDraftRevision++;
        if (!this.recall() && !value.trim()) this.dropOrphanedDictation();
        const trimmed = value.trimStart();
        // Offer completions only while the command word itself is being
        // typed. Once an argument starts (`/compact the pricing`) the menu
        // must close, or Enter "completes" the command and drops the argument.
        if (trimmed.startsWith('/') && !/\s/.test(trimmed)) {
            const query = trimmed.toLowerCase();
            this.slashQuery.set(query);
            this.showSlashMenu.set(this.filteredCommands().length > 0);
            this.slashSelectedIndex.set(0);
        } else {
            this.slashQuery.set('');
            this.showSlashMenu.set(false);
        }
        // Persist the draft synchronously so an abrupt reload (auth redirect)
        // can't lose it. Cleared on a successful send.
        if (!this.recall()) saveDraft(this.composerDraftSlot(), value);
    }

    onMessagesScroll(): void {
        const el = this.messagesContainer?.nativeElement;
        if (!el) return;
        // Ignore the programmatic scroll we trigger while restoring position.
        if (this.isRestoringScroll) return;
        if (this.jump.ownsScroll()) return;
        // Near the top → widen the window toward older history (scroll-preserving).
        if (el.scrollTop < 120 && this.chat.hasOlderTurns()) {
            this.loadOlderHistory();
        }
        // If user is within 80px of the bottom, re-enable auto-scroll; otherwise pause it.
        const nearBottom = isNearBottom(el.scrollTop, el.scrollHeight, el.clientHeight);
        this.autoScroll = nearBottom;
        this.scrolledAway.set(!nearBottom);
        if (nearBottom) {
            this.newMessageCount.set(0);
            this.cameToMessage.set(false);
            this.chat.resetWindow(); // re-bound the DOM once back at the bottom
        }
    }

    private noteDistance(): void {
        const {scrollTop, scrollHeight, clientHeight} = this.messagesContainer.nativeElement;
        this.scrolledAway.set(!isNearBottom(scrollTop, scrollHeight, clientHeight));
    }

    jumpToLatest(): void {
        this.jump.release();
        this.cameToMessage.set(false);
        this.autoScroll = true;
        this.scrolledAway.set(false);
        this.newMessageCount.set(0);
        this.chat.resetWindow();
        this.lastSeenMessageCount = this.chat.turns().length;
        this.scrollToBottom();
    }

    /**
     * Widen the render window toward older history, preserving scroll position
     * so the viewport doesn't jump when older turns are prepended. The window
     * grows over the already-loaded conversation (no network call) — the
     * scroll-delta restore is salvaged from Advanced-LLM-Chat's scroll solution.
     */
    private loadOlderHistory(): void {
        const el = this.messagesContainer?.nativeElement;
        if (!el) return;
        const prevHeight = el.scrollHeight;
        const prevTop = el.scrollTop;
        this.isRestoringScroll = true;
        this.chat.loadOlderTurns();
        afterNextRender(
            () => {
                const cur = this.messagesContainer?.nativeElement;
                if (cur) {
                    cur.scrollTop = prevTop + (cur.scrollHeight - prevHeight);
                }
                // Release after the synthetic scroll event has fired and been ignored.
                setTimeout(() => (this.isRestoringScroll = false), 50);
            },
            {injector: this.injector},
        );
    }

    selectSlashCommand(cmd: SlashCommand): void {
        this.composerText = cmd.command + ' ';
        this.showSlashMenu.set(false);
        this.inputEl?.nativeElement?.focus();
    }

    /**
     * The landing opened (`draft` or `ready` drew): on a fine pointer the
     * composer takes the focus, unless someone is typing in another field
     * (chat-empty-state/landing.ts). Not on a phone: its keyboard would
     * shrink the room and fold the legion away.
     */
    focusComposerOnLanding(): void {
        const fine = typeof matchMedia === 'function' && matchMedia('(pointer: fine)').matches;
        if (!shouldFocusComposerOnOpen(fine, document.activeElement)) return;
        this.inputEl?.nativeElement?.focus({preventScroll: true});
    }

    /**
     * The header's Settings button. On a new session: the Advanced options
     * page, the typed text kept in the landing's slot so Create takes it into
     * the new session's composer. On a live one: the settings pane.
     */
    openSessionSettings(): void {
        const action = this.settingsAction();
        if (action === 'pane') {
            this.settingsRequested.emit(undefined);
        } else if (action === 'advanced') {
            saveDraft(this.composerDraftSlot(), this.inputText);
            // The form opens in the project this chat shows.
            const project = this.chat.draftProjectId();
            void this.router.navigate(['/sessions/new'], project ? {queryParams: {project}} : undefined);
        }
    }

    pickSuggestion(s: DisplayedSuggestion): void {
        this.inputText = s.text;
        // inputText is a plain ngModel field, so this assignment fires no
        // ngModelChange and onInputChange never runs — the draft must be saved by
        // hand or a reload eats it. Same hazard denyOffer() documents below.
        saveDraft(this.composerDraftSlot(), this.inputText);
        setTimeout(() => {
            this.inputEl?.nativeElement?.focus();
            this.autoResizeInput();
        });
    }

    /** Accept the offer and resume the agent once the workspace lands. */
    upgradeAndContinue(tier: string): void {
        this.chat.upgradeWorkspace(tier === 'vm' ? 'vm' : 'sandbox', {thenContinue: true});
    }

    /** Accept the offer and leave the agent idle; the user drives from here. */
    upgradeOnly(tier: string): void {
        this.chat.upgradeWorkspace(tier === 'vm' ? 'vm' : 'sandbox');
    }

    /**
     * Decline the offer and hand the user a composer to say why.
     *
     * Deliberately does not send: a bare "denied" is worse than nothing, since
     * the agent's tool result already told it a human would decide, so it needs
     * the reason to choose what to do instead. Unlike pickSuggestion this must
     * not clobber a half-typed message, and because inputText is a plain ngModel
     * field the assignment fires no ngModelChange — so the draft is saved by
     * hand or a reload eats it.
     */
    denyOffer(): void {
        this.chat.dismissWorkspaceOffer();
        this.inputText = composeDenyPrefill(
            this.inputText,
            this.transloco.translate('chat.workspaceOffer.denyStarter'),
        );
        saveDraft(this.composerDraftSlot(), this.inputText);
        setTimeout(() => {
            this.inputEl?.nativeElement?.focus();
            this.autoResizeInput();
        });
    }

    /** The user turn the rewind sheet is open for (null = closed). */
    rewindTarget = signal<UserTurn | null>(null);

    openRewindSheet(turn: UserTurn): void {
        this.rewindTarget.set(turn);
        void this.chat.prepareRewind(turn.id);
    }

    closeRewindSheet(): void {
        this.rewindTarget.set(null);
        this.chat.rewindPreview.set(null);
    }

    /** /rewind target picker (newest prompt first). Same eligibility gate as
     *  the inline hover button: only historical turns that aren't still in
     *  the send outbox can anchor a rewind. */
    readonly rewindPickerOpen = signal(false);
    readonly rewindPickerQuery = signal('');
    readonly rewindFilterMin = REWIND_FILTER_MIN_CANDIDATES;

    readonly rewindCandidates = computed<UserTurn[]>(() =>
        pickRewindCandidates(this.chat.visibleTurns(), this.chat.outboxIds()));

    readonly filteredRewindCandidates = computed<UserTurn[]>(() =>
        filterRewindCandidates(this.rewindCandidates(), this.rewindPickerQuery()));

    openRewindPicker(): void {
        if (!this.chat.rewindModeAvailable('conversation')) return;
        this.rewindPickerQuery.set('');
        this.rewindPickerOpen.set(true);
        // The dialog's focus trap auto-captures onto its close button; move
        // initial focus where the interaction starts — the filter when it's
        // shown, the newest prompt otherwise. Delayed so it runs after the
        // trap's own deferred capture.
        setTimeout(() => {
            document
                .querySelector<HTMLElement>('.rewind-picker-filter, .rewind-picker-item')
                ?.focus();
        }, 50);
    }

    closeRewindPicker(): void {
        this.rewindPickerOpen.set(false);
    }

    pickRewindTarget(turn: UserTurn): void {
        this.rewindPickerOpen.set(false);
        this.openRewindSheet(turn);
    }

    /** Arrow-key navigation across picker rows; ArrowDown from the filter
     *  input drops into the list. Enter activates the focused row natively. */
    onRewindPickerKeydown(event: KeyboardEvent): void {
        const key = event.key;
        if (key !== 'ArrowDown' && key !== 'ArrowUp' && key !== 'Home' && key !== 'End') return;
        const items = Array.from(document.querySelectorAll<HTMLElement>('.rewind-picker-item'));
        if (items.length === 0) return;
        const active = document.activeElement as HTMLElement | null;
        // Leave Home/End alone inside the filter input — they mean caret jumps there.
        const inFilter = active?.classList.contains('rewind-picker-filter') ?? false;
        if (inFilter && (key === 'Home' || key === 'End')) return;
        event.preventDefault();
        const idx = active ? items.indexOf(active) : -1;
        let next: number;
        if (key === 'Home') next = 0;
        else if (key === 'End') next = items.length - 1;
        else if (idx === -1) next = key === 'ArrowDown' ? 0 : items.length - 1;
        else next = Math.min(items.length - 1, Math.max(0, idx + (key === 'ArrowDown' ? 1 : -1)));
        items[next]?.focus();
        items[next]?.scrollIntoView({block: 'nearest'});
    }

    rewindStamp(ts: number): string {
        return formatRewindStamp(
            ts,
            Date.now(),
            this.transloco.getActiveLang(),
            this.transloco.translate('chat.rewind.yesterday'),
        );
    }

    /** Meta line under the action-sheet quote: when the target was sent, and
     *  how many later messages a conversation rewind hides (omitted at 0 —
     *  "hides 0 messages" reads worse than saying nothing). */
    rewindTargetStamp(): string {
        const target = this.rewindTarget();
        return target ? this.rewindStamp(target.timestamp) : '';
    }

    rewindHiddenCount(): number {
        const target = this.rewindTarget();
        if (!target) return 0;
        return Math.max(0, countTurnsAfter(this.chat.visibleTurns(), target.id));
    }

    confirmRewind(mode: 'both' | 'conversation' | 'code'): void {
        const target = this.rewindTarget();
        if (!target) return;
        this.chat.rewind(target.id, mode, this.inputText, this.composerDraftRevision);
        this.rewindTarget.set(null);
    }

    insertRewindPrompt(prefill: RewindPrefill): void {
        this.inputText = prefill.prompt;
        this.composerDraftRevision++;
        saveDraft(this.composerDraftSlot(), this.inputText);
        this.chat.consumeRewindPrefill(prefill.clientRequestId);
        setTimeout(() => {
            this.inputEl?.nativeElement?.focus();
            this.autoResizeInput();
        });
    }

    reviewQueuedSend(localId: string): void {
        if (this.recall() || this.inputText.trim()) {
            this.chat.error.set(this.transloco.translate('chat.followUp.keepDraft'));
            return;
        }
        const text = this.chat.takeQueuedSendForReview(localId);
        if (text !== null) this.restoreFollowUp(text);
    }

    restoreFollowUp(text: string): void {
        if (this.recall() || this.inputText.trim()) {
            this.chat.error.set(this.transloco.translate('chat.followUp.keepDraft'));
            return;
        }
        this.inputText = text;
        this.composerDraftRevision++;
        saveDraft(this.composerDraftSlot(), text);
        setTimeout(() => {
            this.inputEl?.nativeElement?.focus();
            this.autoResizeInput();
        });
    }

    confirmSummarizeUpTo(): void {
        const target = this.rewindTarget();
        if (!target) return;
        this.chat.summarizeUpTo(target.id);
        this.rewindTarget.set(null);
    }

    /** First 160 chars of the target prompt for the dialog header quote
     *  (avoids importing SlicePipe into this standalone component). */
    rewindQuote(): string {
        const text = this.rewindTarget()?.content || '';
        return text.length > 160 ? text.slice(0, 160) + '…' : text;
    }

    editFollowUp(item: SessionSubmission): void {
        if (!this.recall() && !this.voiceStripShown() && this.canCompose()) this.moveRecall(1, item);
    }

    // Returning false from a template listener cancels native focus and caret placement.
    protected stopPromptCycling(): void {
        this.cyclingPrompts = false;
    }

    private moveRecall(delta: number, target?: SessionSubmission): boolean {
        const el = this.inputEl?.nativeElement;
        if (!el || this.savingEdit()) return false;
        const current = this.recall();
        if (!current && delta < 0) return false;
        const prompts = current?.prompts ?? recallPrompts(
            this.chat.submissions.pending(),
            this.chat.turns(),
            this.chat.outboxIds(),
        );
        const index = target ? prompts.findIndex(p => p.item?.id === target.id) : (current?.index ?? -1) + delta;
        if (index < 0 && current) {
            this.exitRecall();
            return true;
        }
        if (!prompts[index]) return false;
        // A hidden recording belongs to the dictated draft. Do not send it
        // with a different prompt. Pending edits only touch their own files.
        if (!prompts[index].item && this.chat.pendingAttachments().some(p => p.dictation)) return false;
        this.closeAttachmentMenu();
        this.showSlashMenu.set(false);
        this.cyclingPrompts = !target;
        this.recall.set({prompts, index, selection: current?.selection ?? [el.selectionStart, el.selectionEnd]});
        this.showRecalledText();
        return true;
    }

    private showRecalledText(selection?: [number, number]): void {
        const el = this.inputEl?.nativeElement;
        if (!el) return;
        // ngModel writes after change detection. Set the value before placing
        // the cursor so successive key presses see the new boundaries.
        el.value = this.composerText;
        this.autoResizeInput();
        el.focus();
        el.setSelectionRange(...(selection ?? [el.value.length, el.value.length]));
    }

    exitRecall(restoreSelection = true): void {
        const current = this.recall();
        if (!current || this.savingEdit()) return;
        this.cyclingPrompts = false;
        this.recall.set(null);
        this.showSlashMenu.set(false);
        this.showRecalledText(restoreSelection ? current.selection : undefined);
    }

    canSaveEdit(): boolean {
        return !!this.editing() && !this.editConflict() && !this.savingEdit() &&
            !this.chat.submissions.busy() && this.canCompose() && !!this.composerText.trim();
    }

    async saveEdit(): Promise<void> {
        const item = this.editing();
        if (!item || !this.canSaveEdit()) return;
        const {names, recordings} = parseAttachmentHint(item.content);
        const content = composeAgentContent(this.composerText.trim(), names, recordings);
        this.savingEdit.set(true);
        let saved: boolean;
        try {
            saved = await this.chat.submissions.mutate({type: 'edit', item, content});
        } finally {
            if (this.editing() === item) this.savingEdit.set(false);
        }
        if (saved && this.editing() === item && !this.composerDestroyed) this.exitRecall();
    }

    keepEdit(): void {
        if (!this.editConflict() || !this.composerText.trim()) return;
        this.inputText = [this.inputText, this.composerText].filter(Boolean).join('\n\n');
        this.composerDraftRevision++;
        saveDraft(this.composerDraftSlot(), this.inputText);
        this.exitRecall(false);
    }

    onKeydown(event: KeyboardEvent): void {
        if (event.isComposing || event.keyCode === 229 || this.voiceStripShown()) return;
        // Consecutive arrows step over even long prompts. Once the user
        // edits or positions the cursor, normal line navigation takes over.
        const cycling = this.cyclingPrompts && !!this.recall();
        this.cyclingPrompts = false;
        // Slash menu navigation
        if (this.showSlashMenu() && this.filteredCommands().length > 0) {
            const cmds = this.filteredCommands();
            if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
                event.preventDefault();
                const delta = event.key === 'ArrowDown' ? 1 : -1;
                this.slashSelectedIndex.update(i => Math.max(0, Math.min(i + delta, cmds.length - 1)));
                this.slashMenu?.nativeElement.children[this.slashSelectedIndex()]?.scrollIntoView({block: 'nearest'});
                return;
            }
            if (event.key === 'Tab' || (event.key === 'Enter' && !event.shiftKey)) {
                const selected = cmds[this.slashSelectedIndex()];
                // Enter on a command that is already typed in full runs it
                // (falls through to the send below); otherwise complete it.
                if (
                    event.key === 'Enter' &&
                    selected &&
                    this.composerText.trim().toLowerCase() === selected.command
                ) {
                    this.showSlashMenu.set(false);
                } else {
                    event.preventDefault();
                    if (selected) {
                        this.selectSlashCommand(selected);
                    }
                    return;
                }
            }
            if (event.key === 'Escape') {
                this.showSlashMenu.set(false);
                return;
            }
        }

        if (!event.shiftKey && !event.ctrlKey && !event.altKey && !event.metaKey) {
            if (event.key === 'Escape' && this.recall()) {
                event.preventDefault();
                event.stopPropagation();
                this.exitRecall();
                return;
            }
            const up = event.key === 'ArrowUp';
            const el = this.inputEl?.nativeElement;
            if ((up || event.key === 'ArrowDown') && el &&
                ((cycling && el.selectionStart === el.value.length) || atRecallBoundary(el, up)) &&
                this.moveRecall(up ? 1 : -1)) {
                event.preventDefault();
                return;
            }
        }

        if (event.key === 'Enter') {
            // Touch devices: let Enter fall through as a newline — the send
            // button is the send affordance there (see shouldSendOnEnter).
            if (!shouldSendOnEnter(event.shiftKey, this.isMobileDevice())) return;
            event.preventDefault();
            if (this.editing()) {
                void this.saveEdit();
                return;
            }
            // A failed preference read must never reinterpret Enter. Both
            // named buttons still express an unambiguous choice.
            if (this.showSteer() && this.settings.preferencesLoad() !== 'answered' &&
                this.composerText.trim() && !this.composerText.trim().startsWith('/')) {
                this.chat.error.set(this.transloco.translate('chat.followUp.enterUnavailable'));
                if (this.settings.preferencesLoad() === 'failed') this.settings.loadPreferences();
                return;
            }
            this.send();
        }
    }

    /** Approve every pending card, then stay in Auto-accept. Auto-accept still
     *  asks before commands and irreversible or outbound actions, so the
     *  button's copy never promises that nothing will ask again.
     *
     *  The switch waits for the approvals. Sent first, the new mode reached
     *  the agent's next gate, which retires every announced card that
     *  auto_accept runs freely; the approvals still in flight for those cards
     *  then answered 409 and the chat said "already decided". In this order
     *  each card is decided once, by its approval. */
    async approveAndAutoAccept(): Promise<void> {
        await this.chat.approveAll();
        this.chat.setMode('auto_accept');
    }

    openIde(url: string): void {
        window.open(url, '_blank');
    }

    openCodeServer(): void {
        // Pre-flight the IDE status through the auth interceptor before opening:
        // the XHR validates/bumps the BFF session and, on a 401 (idle-expired
        // session), the interceptor redirects to re-login — so a direct
        // window.open never dumps raw 401 JSON. Mirrors job-list.component.ts.
        const threadId = this.chat.threadId();
        if (!threadId) return;
        this.api.getThreadIdeStatus(threadId).subscribe(status => {
            this.ideStatus.set(status);
            const url = pickCodeServerUrlToOpen(status);
            if (url) window.open(url, '_blank');
        });
    }

    openVmCodeServer(): void {
        const threadId = this.chat.threadId();
        if (!threadId || this.vmIdeOpenDestroyed) return;
        const tab = reserveVmIdeTab(this.transloco.translate('jobs.lifecycle.wakingTab'));
        if (!tab) {
            this.toast.warning(this.transloco.translate('jobs.lifecycle.popupBlocked'));
            return;
        }
        this.pendingVmIdeOpen?.abandon();
        const applyLifecycle = this.chat.captureWorkspaceLifecycleUpdate(threadId);
        this.pendingVmIdeOpen = new VmIdeTab(threadId, tab, {
            open: () => this.api.startThreadIdeSession(threadId),
            start: leaseId => this.api.startThreadIdeSession(threadId, leaseId),
            status: leaseId => this.api.getThreadIdeStatus(threadId, leaseId),
            close: leaseId => this.api.closeThreadIdeLease(threadId, leaseId),
        }, messageKey => {
            this.pendingVmIdeOpen = null;
            if (messageKey) this.toast.warning(this.transloco.translate(messageKey));
        }, answer => applyLifecycle(answer?.workspace_lifecycle));
        this.pendingVmIdeOpen.start();
    }

    /**
     * The session scratch folder is only relabelled when a project-folder
     * action sits beside it. On an ordinary session there is nothing to
     * disambiguate from, and "Files" stays "Files".
     */
    readonly sessionFilesLabelKey = computed(() =>
        this.chat.verifiedProjectFolder()
            ? 'chat.header.sessionFilesButton'
            : 'chat.header.filesButton',
    );

    /** The protected folder's row in the cloud folders strip points at the
     *  review banner, the one place the review opens from. */
    showCloudReview(): void {
        const banner = this.cloudReviewBanner?.nativeElement;
        banner?.scrollIntoView({block: 'nearest'});
        banner?.querySelector<HTMLElement>('button')?.focus();
    }

    /** PC-19: the protected project folder, never a guessed URL. Only ever
     *  reachable when `verifiedProjectFolder` resolved one. */
    openProjectFiles(): void {
        const url = this.chat.verifiedProjectFolder()?.url;
        if (url) window.open(url, '_blank');
    }

    openSessionFiles(): void {
        // Prefer the backend-computed URL (works for all backends).
        const cloudUrl = this.chat.cloudSessionUrl();
        if (cloudUrl) {
            window.open(cloudUrl, '_blank');
            return;
        }
        // Legacy fallback for Nextcloud sessions without a computed URL.
        const folder = this.chat.ncSessionFolder();
        if (!folder || !environment.cloudUrl) return;
        const folderName = folder.split('/').pop();
        window.open(`${environment.cloudUrl}/apps/files/?dir=/${folderName}`, '_blank');
    }

    async resumeSession(): Promise<void> {
        // Spinner state lives on the service (chat.isResuming) so the composer
        // gate and this button read one source — a send-triggered resume has no
        // click to hang a local flag off.
        try {
            await this.chat.resumeSession();
        } catch (e: any) {
            this.chat.error.set(e?.error?.detail || this.transloco.translate('chat.system.resumeFailed'));
        }
    }

    async disconnectAndLeave(): Promise<void> {
        if (this.isDisconnecting()) return;
        this.isDisconnecting.set(true);
        let outcome: EndSessionOutcome = 'done';
        try {
            outcome = await this.chat.endSession();
        } catch (e: any) {
            const notBegun = vmCheckFailedMessage(e);
            if (notBegun) this.toast.warning(notBegun);
            else this.toast.danger(this.errors.translate(e, 'errors.sessions.endFailed'));
            this.isDisconnecting.set(false);
            return;
        }
        if (outcome !== 'done') {
            // The session is still here: the user declined to stop a busy
            // turn (`kept`), or cleanup has not finished and End is
            // the retry (`retryable`). Stay, with End usable again.
            if (outcome === 'retryable') {
                this.toast.warning(this.transloco.translate('errors.sessions.endRetryable'));
            }
            this.isDisconnecting.set(false);
            return;
        }
        const lost = this.chat.cloudUploadsLost();
        if (lost.length) {
            const message = lostUploadsMessage('end', lost, (key, params) => this.transloco.translate(key, params));
            this.toast.warning(message, {duration: 0});
        }
        // Leaving destroys this component, so clearing the flag is normally
        // moot — but a guard can refuse the navigation, and then the header
        // has to come back rather than spin forever.
        const left = await this.router.navigate(['/sessions']);
        if (!left) this.isDisconnecting.set(false);
    }

    async onRenameSession(threadId: string, title: string): Promise<void> {
        try {
            await this.chat.renameThread(threadId, title);
            // The rail has its own copy of the thread list (SessionListService)
            // and only refreshes it on NavigationEnd — a rename never navigates,
            // so without this the rail shows the old title until the user
            // leaves and comes back.
            this.sessionList.renameLocal(threadId, title);
        } catch (e) {
            this.toast.danger(this.errors.translate(e, 'errors.sessions.renameFailed'));
        }
    }

    /** ⋮ menu "Copy session ID …" row. Spec §6: the id is a debugging
     *  affordance, not wayfinding, so it lives behind the overflow menu
     *  instead of costing a permanent header chip — but it copies the full
     *  id, not the truncated one the menu label shows. */
    async copyThreadId(): Promise<void> {
        const threadId = this.chat.threadId();
        if (!threadId) return;
        if (await copyText(threadId)) {
            this.toast.success(this.transloco.translate('common.copied'));
        } else {
            this.toast.danger(this.transloco.translate('common.copyFailed'));
        }
    }

    private startIdePolling(threadId: string): void {
        this.stopIdePolling();
        this.idePollingAttempts = 0;
        // Fetch immediately, then poll every 10s
        this.fetchIdeStatus(threadId);
        this.idePollingTimer = setInterval(() => this.fetchIdeStatus(threadId), 10_000);
    }

    private stopIdePolling(): void {
        if (this.idePollingTimer) {
            clearInterval(this.idePollingTimer);
            this.idePollingTimer = null;
        }
    }

    private fetchIdeStatus(threadId: string): void {
        this.idePollingAttempts++;
        const applyLifecycle = this.chat.captureWorkspaceLifecycleUpdate(threadId);
        this.api.getThreadIdeStatus(threadId).subscribe(status => {
            if (!applyLifecycle(status?.workspace_lifecycle)) return;
            this.ideStatus.set(status);
            // Stop polling once active or after 30 attempts (5 min)
            if (status?.status === 'active' || this.idePollingAttempts >= 30) {
                this.stopIdePolling();
            }
        });
    }

    /**
     * Park the viewport at the bottom, now, in this frame.
     *
     * `behavior: 'instant'` rather than a bare `scrollTop =` assignment: per
     * CSSOM-View the scrollTop setter scrolls with behavior 'auto', which
     * resolves to the *computed* `scroll-behavior` — so a single global
     * `html { scroll-behavior: smooth }` would silently animate every pin,
     * which would then chase a moving target during streaming and never settle.
     * The SCSS pins `scroll-behavior: auto` on .messages as the other half of
     * that guard.
     */
    private scrollToBottom(): void {
        const el = this.messagesContainer?.nativeElement;
        if (el) {
            el.scrollTo({top: pinTarget(el.scrollHeight, el.clientHeight), behavior: 'instant'});
        }
    }

    /** Wrap tall <pre> blocks in a collapsed <details> element. */
    private collapseCodeBlocks(): void {
        const container = this.messagesContainer?.nativeElement;
        if (!container) return;
        // Exclude <app-tool-card> internals (.tc__result / .tc__code): those are
        // structured UI with their own overflow + copy handling, not markdown
        // code blocks. Without this they'd be double-wrapped in a code-collapse.
        const blocks = container.querySelectorAll<HTMLPreElement>(
            '.message-body pre:not([data-collapsed]):not(.tc__result):not(.tc__code)',
        );
        for (const pre of Array.from(blocks)) {
            // Skip blocks still streaming — marking/wrapping them now destroys the
            // wrapper every flush (flicker) and reads scrollHeight on a growing
            // element. The class drops when the block completes; the next pass
            // processes the now-final <pre>.
            if (pre.closest('.streaming-block')) continue;
            pre.setAttribute('data-collapsed', '');
            if (pre.scrollHeight <= 200) continue;
            const lang = codeFenceLanguage(pre.querySelector('code')?.getAttribute('class'));
            const wrapper = document.createElement('details');
            wrapper.className = 'code-collapse';
            const expandHint = this.transloco.translate('chat.code.expandHint');
            wrapper.appendChild(buildCodeCollapseSummary(document, lang, expandHint));
            pre.parentNode!.insertBefore(wrapper, pre);
            wrapper.appendChild(pre);
        }
    }

    /** Add a copy-to-clipboard button to every <pre> block that doesn't have one yet. */
    private addCopyButtons(): void {
        const container = this.messagesContainer?.nativeElement;
        if (!container) return;
        // Tool-card pres carry their own copy button — skip them here (see
        // collapseCodeBlocks for the same exclusion rationale).
        const blocks = container.querySelectorAll<HTMLPreElement>(
            '.message-body pre:not([data-copy-btn]):not(.tc__result):not(.tc__code)',
        );
        for (const pre of Array.from(blocks)) {
            // Same streaming exclusion as collapseCodeBlocks — don't attach a
            // copy button inside a block that's still growing.
            if (pre.closest('.streaming-block')) continue;
            pre.setAttribute('data-copy-btn', '');
            const btn = document.createElement('button');
            btn.className = 'code-copy-btn';
            btn.innerHTML = '<span class="code-copy-icon">content_copy</span>';
            btn.title = this.transloco.translate('chat.code.copyTooltip');
            btn.addEventListener('click', () => {
                const code = pre.querySelector('code')?.textContent || pre.textContent || '';
                navigator.clipboard.writeText(code).then(() => {
                    btn.innerHTML = '<span class="code-copy-icon">check</span>';
                    setTimeout(() => {
                        btn.innerHTML = '<span class="code-copy-icon">content_copy</span>';
                    }, 1500);
                });
            });
            pre.style.position = 'relative';
            pre.appendChild(btn);
        }
    }

    // ===== Turn-bubble helpers =====

    // Settling a long turn must not hide a group that the reader opened.
    private readonly userTurnCollapsed = signal<Record<string, boolean>>({});

    isTurnCollapsed(turn: AssistantTurn): boolean {
        return this.userTurnCollapsed()[turn.id] ?? false;
    }

    /** Toggle the user-explicit collapse state for a turn. */
    toggleTurnCollapse(turn: AssistantTurn): void {
        const wasCollapsed = this.isTurnCollapsed(turn);
        this.userTurnCollapsed.update((cur) => ({...cur, [turn.id]: !wasCollapsed}));
    }

    /** Per-type event counts for the chevron badge. */
    turnEventCounts(turn: AssistantTurn) {
        return countEvents(turn);
    }

    /** The turn a link led to: its quiet wake is drawn in full. */
    private readonly revealedTurnId = signal<string | null>(null);

    private revealTurn(turn: Turn): void {
        this.revealedTurnId.set(turn.id);
        if (isAssistantTurn(turn) && this.isTurnCollapsed(turn)) this.toggleTurnCollapse(turn);
    }

    /** Officer lens (§3.2): fold quiet wake cycles on officer threads unless the user asked for everything. */
    readonly turnViews = computed<TurnView[]>(() => {
        const turns = this.chat.visibleTurns();
        if (this.chat.isOfficerThread() && this.chatPrefs.officerLensFolded()) {
            return foldWakeCycles(turns, this.revealedTurnId());
        }
        return turns.map((turn) => ({kind: 'turn' as const, id: turn.id, turn}));
    });

    /** Exposed for the wake-cycle template: what the officer said, if anything, before sleeping. */
    readonly trailingText = trailingText;

    // A changed turn gets a new identity. A display preference can also change
    // while the same turn is visible, without any new events.
    private readonly groupedEventsCache = new WeakMap<AssistantTurn, {
        expanded: boolean;
        hideThoughts: boolean;
        groups: EventGroup[];
    }>();

    groupedEvents(turn: AssistantTurn): EventGroup[] {
        const expanded = this.chatPrefs.toolCallsExpanded();
        const hideThoughts = this.chat.narrationMode() === 'silent';
        const cached = this.groupedEventsCache.get(turn);
        if (cached && cached.expanded === expanded && cached.hideThoughts === hideThoughts) return cached.groups;
        const groups = groupEvents(turn.events, {expanded, hideThoughts});
        this.groupedEventsCache.set(turn, {expanded, hideThoughts, groups});
        return groups;
    }

    /**
     * Officer→user messages (`notify_user`) shown in a COLLAPSED turn — the
     * one event type besides the final answer that collapsing never hides.
     * Memoized per turn object like {@link groupedEvents}.
     */
    private readonly notifyCallsCache = new WeakMap<AssistantTurn, ToolCallEvent[]>();

    collapsedNotifyCalls(turn: AssistantTurn): ToolCallEvent[] {
        const cached = this.notifyCallsCache.get(turn);
        if (cached) return cached;
        const calls = notifyToolCalls(turn);
        this.notifyCallsCache.set(turn, calls);
        return calls;
    }

    /**
     * Render-ready view-model for a tool call, memoized per event object so the
     * shared <app-tool-card> keeps a stable input identity (OnPush) across
     * change-detection cycles. The reducer recreates the event object on every
     * update, so the WeakMap key naturally invalidates when the call changes.
     */
    /**
     * Job whose diff drawer is open, or null. Separate from
     * `chat.cloudDiffPanelOpen` so a job's diff and the session's own staged
     * cloud changes can never be mistaken for one another.
     */
    readonly jobDiffId = signal<string | null>(null);

    openJobDiff(jobId: string): void {
        this.chat.cloudDiffPanelOpen.set(false);
        this.jobDiffId.set(jobId);
    }

    private readonly toolViewCache = new WeakMap<ToolCallEvent, ToolCardView>();
    private readonly runningToolViewCache = new WeakMap<ToolCallEvent, ToolCardView>();

    /** Calls the session reports as running (the attach snapshot, live updates). */
    private readonly runningToolIds = computed(
        () => new Set(this.chat.runningTools().map((rt) => rt.id)),
    );

    toolView(tc: ToolCallEvent): ToolCardView {
        // A reload during a call loads it from history without a result; it is
        // running, not "no result". A parked session's cut-off call is the
        // owner's to decide, whatever its tab still shows.
        const running =
            tc.resultState === 'missing' && !this.chat.isParked() && this.runningToolIds().has(tc.id);
        const cache = running ? this.runningToolViewCache : this.toolViewCache;
        const cached = cache.get(tc);
        if (cached) return cached;
        const view = toolCardViewFromEvent(tc, {running});
        cache.set(tc, view);
        return view;
    }

    /**
     * Views for a job fan-out, memoized per group object.
     *
     * Memoized for the same reason as {@link toolView}: `<app-job-batch-card>`
     * is OnPush with an array input, so building a fresh array each change
     * detection would defeat it. The key is safe because `groupedEvents()` is
     * itself memoized per turn — a group object is stable until the turn changes,
     * and a changed turn produces new groups.
     */
    private readonly jobBatchViewsCache = new WeakMap<object, ToolCardView[]>();

    jobBatchViews(group: EventGroup & {kind: 'job_batch'}): ToolCardView[] {
        const cached = this.jobBatchViewsCache.get(group);
        if (cached) return cached;
        const views = group.events.map((e) => this.toolView(e));
        this.jobBatchViewsCache.set(group, views);
        return views;
    }

    /** Members of a subagent fan-out, memoized per group object like {@link jobBatchViews}. */
    private readonly delegateBatchMembersCache = new WeakMap<object, DelegateBatchMember[]>();

    delegateBatchMembers(group: EventGroup & {kind: 'delegate_batch'}): DelegateBatchMember[] {
        const cached = this.delegateBatchMembersCache.get(group);
        if (cached) return cached;
        const members = buildDelegateBatchMembers(group.events, (e) => this.toolView(e));
        this.delegateBatchMembersCache.set(group, members);
        return members;
    }

    /**
     * Whether assistant prose follows a fan-out in the transcript, so a call
     * still without a result is abandoned, not running, and must not be polled.
     *
     * Kept apart from {@link delegateBatchMembers}: that memo is keyed on the
     * group, and a group of an older turn keeps its object identity when a later
     * turn arrives. This one is rebuilt whenever the transcript changes.
     */
    private delegateSupersededCache: {
        turns: readonly Turn[];
        byGroup: WeakMap<object, boolean>;
    } | null = null;

    delegateBatchSuperseded(turn: AssistantTurn, group: EventGroup & {kind: 'delegate_batch'}): boolean {
        const turns = this.chat.turns();
        if (this.delegateSupersededCache?.turns !== turns) {
            this.delegateSupersededCache = {turns, byGroup: new WeakMap()};
        }
        const cache = this.delegateSupersededCache.byGroup;
        let superseded = cache.get(group);
        if (superseded === undefined) {
            superseded = isFollowedByAnswer(turns, turn, group.events[group.events.length - 1].id);
            cache.set(group, superseded);
        }
        return superseded;
    }

    private readonly foldedSummaryCache = new WeakMap<FoldableEvent[], FoldedSummary>();

    private summaryOf(events: FoldableEvent[]): FoldedSummary {
        const cached = this.foldedSummaryCache.get(events);
        if (cached) return cached;
        const s = summarizeFolded(events);
        this.foldedSummaryCache.set(events, s);
        return s;
    }

    /**
     * The chip's count line: "24× searches · 20× citations · 6× thoughts".
     * Categories, not types — a grand total plus per-category counts would
     * double-count, since commands *are* tool calls. Capped so the line stays
     * one row; the overflow is stated rather than silently dropped, and opening
     * the chip shows everything regardless.
     */
    foldedSummaryText(events: FoldableEvent[]): string {
        this.i18n.activeLang();
        const {parts} = this.summaryOf(events);
        const shown = parts.slice(0, CHIP_CATEGORY_CAP);
        const line = shown
            .map(({category, count}) => `${count}× ${this.categoryNoun(category, count)}`)
            .join(' · ');
        const hidden = parts.length - shown.length;
        return hidden > 0
            ? `${line} · ${this.transloco.translate('chat.turn.foldMore', {count: hidden})}`
            : line;
    }

    /** Failed/denied count in a folded run — badged on the chip. */
    foldedFailedCount(events: FoldableEvent[]): number {
        return this.summaryOf(events).failed;
    }

    /** Terse noun for a tool category, singular at count 1. i18n first, const map as fallback. */
    private categoryNoun(category: string, count: number): string {
        const one = count === 1;
        const key = `chat.${one ? 'categoryNounsOne' : 'categoryNouns'}.${category}`;
        const translated = this.transloco.translate(key);
        if (translated !== key) return translated;
        const map = one ? CATEGORY_NOUNS_ONE : CATEGORY_NOUNS;
        return map[category] ?? map['other'];
    }

    /** Last text event in a turn — used for the TTS "read aloud" button. */
    lastTextEvent(turn: AssistantTurn): TextEvent | undefined {
        return lastTextOf(turn);
    }

    /**
     * The turn's final answer — the trailing prose, recovered even when a
     * closing tool pass (e.g. the model registering citations after writing its
     * reply) trails it. Stays fully visible when the turn is collapsed (only the
     * lead-up folds). Empty only when the turn ends mid-work or has no text, in
     * which case the collapsed view falls back to {@link collapsedHeadline}.
     */
    finalAnswer(turn: AssistantTurn): string {
        return collapsedAnswer(turn);
    }

    /**
     * One-line fallback headline for a collapsed turn that has no closing prose
     * (ends on a tool/thought). Prefers the first sentence of the agent's
     * opening text; otherwise a tool/thought digest.
     */
    collapsedHeadline(turn: AssistantTurn): string {
        const first = firstTextOf(turn);
        const sentence = first ? firstSentence(first.content) : '';
        if (sentence) return sentence;
        const c = countEvents(turn);
        if (c.tools > 0) return this.transloco.translate('chat.turn.toolCount', {count: c.tools});
        if (c.thoughts > 0) return this.transloco.translate('chat.turn.thoughtCount', {count: c.thoughts});
        return this.transloco.translate('chat.turn.collapsedEmpty');
    }

    /**
     * Threshold for autocollapsing user messages. Content with more than this
     * many lines folds into a <details> summary so a multi-screen prompt
     * doesn't dominate the scroll.
     */
    private readonly USER_MESSAGE_COLLAPSE_LINES = 8;

    /** True when a user message exceeds the autocollapse line threshold. */
    isUserMessageLong(content: string): boolean {
        if (!content) return false;
        let lines = 1;
        for (let i = 0; i < content.length; i++) {
            if (content.charCodeAt(i) === 10) {
                lines++;
                if (lines > this.USER_MESSAGE_COLLAPSE_LINES) return true;
            }
        }
        return false;
    }

    /** First line of a user message — shown in the collapsed summary. */
    userMessagePreview(content: string): string {
        if (!content) return '';
        const newlineIdx = content.indexOf('\n');
        return newlineIdx === -1 ? content : content.slice(0, newlineIdx);
    }

    /**
     * The queued bubble's upload stage line: which i18n key to show and its
     * interpolation params, or null once there's nothing left to report.
     * Thin glue over `uploadStageFor` — gathers whether `localId` is the
     * outbox head, its own upload summary (used only when it is the head),
     * and the head's first not-yet-done file (used only when it isn't), then
     * lets the pure function decide. See `uploadStageFor` for why a non-head
     * item's own files are never shown.
     */
    uploadStage(localId: string): UploadStageView | null {
        const head = this.chat.outbox()[0];
        const isHead = head?.localId === localId;
        const ownFiles = this.chat.outboxItem(localId)?.pendingFiles;
        const ownSummary = ownFiles ? uploadSummary(ownFiles) : null;
        const headBlockingFileName = head?.pendingFiles?.find((f) => f.status !== 'done')?.name ?? null;
        const line = uploadStageFor(isHead, ownSummary, headBlockingFileName);
        if (!line) return null;
        return {
            ...line,
            announceKey: uploadStageAnnounceKey(line.key),
            // ONE indicator per message, and only on the item whose bytes are
            // actually moving: a queued non-head item is waiting on the head's
            // upload, so giving it a bar of its own would draw two bars for one
            // set of bytes.
            bar: isHead && !!ownSummary && ownSummary.total > 0,
            percent: isHead ? (ownSummary?.percent ?? null) : null,
        };
    }

    /** Divider placement under the lens: boundaries are judged between VIEWS (a folded cycle counts as its wake). */
    showSessionDividerAfterView(view: TurnView, index: number): boolean {
        return isSessionBoundary(lastTurnOf(view), nextSpeakingTurn(this.turnViews(), index));
    }

    // Tool call display helpers

    toolLabel(tc: ToolCallInfo): string {
        // Reference activeLang so Angular re-renders when the language changes.
        this.i18n.activeLang();
        const translatedKey = `chat.toolLabels.${tc.tool}`;
        const translated = this.transloco.translate(translatedKey);
        const base = translated !== translatedKey ? translated : TOOL_LABELS[tc.tool];
        if (base) {
            const context = this.toolLabelContext(tc.tool, tc.args);
            return context ? `${base} ${context}` : base;
        }
        return this.fallbackToolLabel(tc.tool);
    }

    /** Full argument content so the user can see WHAT each call does before
     *  approving the batch — see formatPermissionArgs (must never truncate:
     *  that's the whole safety model for a destructive call in the batch). */
    /** Template bridges to the pure key-pickers (see their definitions). */
    permissionTitleKey = permissionTitleKey;
    permissionApproveKey = permissionApproveKey;
    permissionNoteKey = permissionNoteKey;

    hasMailReview(): boolean {
        return this.chat.pendingPermissions().some(p => p.tool === 'email_send');
    }

    mailFiles(perm: PermissionRequest): {name: string; size: number; sha256: string}[] {
        return Array.isArray(perm.args['attachments']) ? perm.args['attachments'] : [];
    }

    permissionArgs(perm: PermissionRequest): string {
        return formatPermissionArgs(perm.args);
    }

    formatTime(d: Date | string | number): string {
        const date = d instanceof Date ? d : new Date(d);
        return `${String(date.getHours()).padStart(2, '0')}:${String(date.getMinutes()).padStart(2, '0')}`;
    }

    private toolLabelContext(tool: string, args: Record<string, unknown>): string {
        if (!args) return '';
        const t = tool.toLowerCase();

        // File operations: show the filename
        if (t.includes('read') || t.includes('write') || t.includes('edit') || t === 'list_files' || t === 'file_exists') {
            const filePath = (args['file_path'] || args['path'] || args['file'] || args['pattern'] || '') as string;
            if (filePath) {
                const name = filePath.split('/').pop() || filePath;
                return name.length > 40 ? name.substring(0, 40) + '...' : name;
            }
        }

        // Grep/search: show the pattern
        if (t.includes('grep') || t.includes('search')) {
            const pattern = (args['pattern'] || args['query'] || '') as string;
            if (pattern) {
                const display = pattern.length > 30 ? pattern.substring(0, 30) + '...' : pattern;
                return this.transloco.translate('chat.toolContext.searchFor', {term: display});
            }
        }

        // Shell: show truncated command
        if (t === 'run_command' || t === 'shell_execute' || t === 'bash') {
            const cmd = (args['command'] || args['description'] || '') as string;
            if (cmd) {
                const display = cmd.length > 40 ? cmd.substring(0, 40) + '...' : cmd;
                return this.transloco.translate('chat.toolContext.commandDash', {cmd: display});
            }
        }

        return '';
    }

    private fallbackToolLabel(name: string): string {
        return name
            .replace(/_/g, ' ')
            .replace(/([a-z])([A-Z])/g, '$1 $2')
            .replace(/^./, c => c.toUpperCase());
    }

    groupToolCallsHuman(calls: ToolCallInfo[]): string {
        const groups = new Map<string, { count: number; label: string }>();
        for (const tc of calls) {
            const existing = groups.get(tc.tool);
            if (existing) {
                existing.count++;
            } else {
                groups.set(tc.tool, {count: 1, label: this.toolLabel(tc)});
            }
        }
        return Array.from(groups.values())
            .map(({count, label}) => count > 1 ? `${label} x${count}` : label)
            .join(', ');
    }

    currentToolLabelHuman(calls: ToolCallInfo[]): string {
        const running = calls.filter(tc => tc.status === 'running' || tc.status === 'pending');
        if (running.length === 0) return '';
        if (running.length === 1) return this.toolLabel(running[0]);
        const unique = new Map<string, ToolCallInfo>();
        for (const tc of running) {
            if (!unique.has(tc.tool)) unique.set(tc.tool, tc);
        }
        if (unique.size === 1) {
            const first = unique.values().next().value!;
            return `${this.toolLabel(first)} (${running.length})`;
        }
        return Array.from(unique.values()).map(tc => this.toolLabel(tc)).join(', ');
    }

    hasDeniedTools(calls: ToolCallInfo[]): boolean {
        return calls.some(tc => tc.status === 'denied');
    }

    groupToolCallsByIntent(calls: ToolCallInfo[]): string {
        this.i18n.activeLang();
        const groups = new Map<string, number>();
        for (const tc of calls) {
            const cat = tc.category || '';
            const catKey = cat ? `chat.toolCategories.${cat}` : '';
            const translated = catKey ? this.transloco.translate(catKey) : '';
            const fromI18n = translated && translated !== catKey ? translated : '';
            const label = fromI18n || CATEGORY_LABELS[cat] || this.toolLabel(tc);
            groups.set(label, (groups.get(label) || 0) + 1);
        }
        return Array.from(groups.entries())
            .map(([label, count]) => count > 1 ? `${label} x${count}` : label)
            .join(', ');
    }

    toolSummaryLabel(calls: ToolCallInfo[]): string {
        // Use intent grouping when categories are available, else human labels
        const hasCategories = calls.some(tc => tc.category);
        return hasCategories ? this.groupToolCallsByIntent(calls) : this.groupToolCallsHuman(calls);
    }

    groupToolCalls(calls: ToolCallInfo[]): string {
        const counts = new Map<string, number>();
        for (const tc of calls) {
            counts.set(tc.tool, (counts.get(tc.tool) || 0) + 1);
        }
        return Array.from(counts.entries())
            .map(([name, count]) => count > 1 ? `${name} x${count}` : name)
            .join(', ');
    }

    toolSummaryStatus(calls: ToolCallInfo[]): string {
        if (calls.some(tc => tc.status === 'error')) return 'error';
        if (calls.some(tc => tc.status === 'denied')) return 'denied';
        if (calls.some(tc => tc.status === 'running')) return 'running';
        if (calls.every(tc => tc.status === 'completed')) return 'completed';
        return 'mixed';
    }

    formatToolArgs(args: Record<string, unknown>): string {
        if (!args) return '';
        const entries = Object.entries(args);
        if (entries.length === 0) return '';
        for (const [, v] of entries) {
            if (typeof v === 'string' && v.length > 0) {
                return v.length > 60 ? v.substring(0, 60) + '...' : v;
            }
        }
        return JSON.stringify(args).substring(0, 60) + '...';
    }

    hasRunningTools(calls: ToolCallInfo[]): boolean {
        return calls.some(tc => tc.status === 'running' || tc.status === 'pending');
    }

    hasCompletedTools(calls: ToolCallInfo[]): boolean {
        return calls.some(tc => tc.status === 'completed' || tc.status === 'denied' || tc.status === 'error' || tc.status === 'expired');
    }

    completedOnly(calls: ToolCallInfo[]): ToolCallInfo[] {
        return calls.filter(tc => tc.status === 'completed' || tc.status === 'denied' || tc.status === 'error' || tc.status === 'expired');
    }

    completedToolCount(calls: ToolCallInfo[]): number {
        return calls.filter(tc => tc.status === 'completed' || tc.status === 'denied' || tc.status === 'error' || tc.status === 'expired').length;
    }

    currentToolLabel(calls: ToolCallInfo[]): string {
        const running = calls.filter(tc => tc.status === 'running' || tc.status === 'pending');
        if (running.length === 0) return '';
        if (running.length === 1) return running[0].tool;
        const unique = [...new Set(running.map(tc => tc.tool))];
        return unique.length === 1 ? `${unique[0]} (${running.length})` : unique.join(', ');
    }

    toolIcon(name: string): string {
        const t = name.toLowerCase();
        if (t.includes('read') || t.includes('write') || t.includes('edit') || t.includes('list_files')) return 'description';
        if (t.includes('git')) return 'history';
        if (t.includes('bash') || t.includes('shell') || t.includes('run_command')) return 'terminal';
        if (t.includes('web') || t.includes('search') || t.includes('fetch')) return 'public';
        if (t.includes('grep') || t.includes('search_files')) return 'search';
        return 'build';
    }

    previewResult(result: string): string {
        const line = result.trim().split('\n')[0];
        return line.length > 120 ? line.substring(0, 120) + '...' : line;
    }
}


export function formatTurnTime(elapsedMs: number, german = false): string {
    const seconds = Math.max(0, Math.floor(elapsedMs / 1000));
    const [h, m, s] = german ? [' Std.', ' Min.', ' Sek.'] : ['h', 'm', 's'];
    const pad = (n: number) => String(n).padStart(2, '0');
    if (seconds < 60) return `${seconds}${s}`;
    const minutes = Math.floor(seconds / 60);
    return minutes < 60 ? `${minutes}${m} ${pad(seconds % 60)}${s}`
        : `${Math.floor(minutes / 60)}${h} ${pad(minutes % 60)}${m}`;
}
