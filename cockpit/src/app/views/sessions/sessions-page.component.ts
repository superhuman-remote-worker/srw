import {Component, computed, DestroyRef, inject, linkedSignal, OnInit, signal} from '@angular/core';
import {Router} from '@angular/router';
import {HttpClient} from '@angular/common/http';
import {TitleCasePipe} from '@angular/common';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {TranslocoDatePipe} from '@jsverse/transloco-locale';
import {firstValueFrom} from 'rxjs';
import {environment} from '../../core/environment';
import {conferenceLauncherCommands} from '../../core/officer/conference';
import {PersistentChatService} from '../../core/services/persistent-chat.service';
import {classifyResumeError} from '../../core/services/resume-error';
import {SessionListService} from '../../core/services/session-list.service';
import {AppToastService} from '../../ui/toast';
import {ErrorMessageService} from '../../core/services/error-message.service';
import {UserService} from '../../core/services/user.service';
import {Thread} from '../../core/models/api.model';
import {VMCreationWaitComponent} from '../../core/components/vm-creation-wait.component';
import {
  cloudUploadsFrom,
  cloudUploadsPending,
  deleteUploadsQuestion,
  filesOfDelete,
  lostUploadsMessage,
  officerJobsQuestion,
} from '../../core/util/cloud-uploads';
import {newestSessionFirst, sessionDate} from '../../core/util/session-recency';
import {workspaceCreationMessageKey, workspaceCreationMessageParams} from '../../core/util/workspace-creation';
import {
    sessionFilesNotSaved,
    vmCheckFailedMessage,
    waitingMessageQuestionKey,
    workspaceLifecycleReasonKey,
    workspaceStorageLost,
} from '../../core/util/vm-lifecycle';
import {SidebarToggleComponent} from '../../shell/sidebar-toggle/sidebar-toggle.component';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {AppBadgeComponent} from '../../ui/badge';
import {AppButtonComponent} from '../../ui/button';
import {AppDialogComponent} from '../../ui/dialog';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppTabBarComponent, AppTabComponent} from '../../ui/tab-bar';
import {AppInlineEditableTextComponent} from '../../ui/inline-editable-text';
import {AppIconComponent} from '../../ui/icon';

/**
 * While any card is `ending` (a pinned retirement after End or a permanent
 * Delete, about 60–75 s) the list is re-read in the background: first 2 s
 * after the card is seen, doubling, capped at 15 s — so a settled card updates
 * within the server's settlement time plus at most one 15 s interval. The poll
 * stops as soon as no card is ending, and on destroy. A stateless retirement a
 * retryable fence left pending polls too: a still-running End or Delete (or
 * another tab) can settle it, and the poll only re-reads — it never retries.
 */
const ENDING_POLL_INITIAL_MS = 2_000;
const ENDING_POLL_MAX_MS = 15_000;

/** What "Show more" adds, the size of the shared list's page; and the most one
 *  request may ask for. */
const PAGE_SIZE = 50;
const READ_LIMIT_MAX = 200;

/** The pages after the shared list, and where the next one begins. */
interface FurtherPages {
    threads: Thread[];
    nextCursor: string | null;
}

@Component({
    selector: 'app-sessions-page',
    standalone: true,
    imports: [
        TranslocoDatePipe,
        TitleCasePipe,
        SidebarToggleComponent,
        TranslocoPipe,
        AppButtonComponent,
        AppIconButtonComponent,
        AppTabBarComponent,
        AppTabComponent,
        AppInlineEditableTextComponent,
        AppIconComponent,
        AppDialogComponent,
        AppBadgeComponent,
        VMCreationWaitComponent,
    ],
    template: `
    <div class="sessions-page">
      <div class="page-header">
        <div class="header-left">
          <app-sidebar-toggle />
          <h2>{{ 'sessions.title' | transloco }}</h2>
        </div>
      </div>

      <!-- Active session banner (hidden when filtering to ended sessions) -->
      @if (chat.isConnected() && statusFilter() !== 'ended') {
        <div class="active-banner" (click)="returnToActive()">
          <span class="active-dot"></span>
          <span>{{ 'sessions.activeBanner' | transloco }}</span>
          <span class="active-action">{{ 'sessions.returnToChat' | transloco }}</span>
        </div>
      }

      <!-- Session list -->
      <div class="session-list">
        @if (loading()) {
          <div class="loading">{{ 'sessions.loading' | transloco }}</div>
        } @else if (threads().length === 0) {
          <div class="empty-state">
            <app-icon size="inherit" class="empty-icon">chat_bubble_outline</app-icon>
            <p>{{ 'sessions.empty' | transloco }}</p>
            <app-button variant="primary" size="sm" (clicked)="goToDraft()">
              {{ 'sessions.emptyCta' | transloco }}
            </app-button>
          </div>
        } @else {
          <!-- Filter tabs -->
          <app-tab-bar class="filter-tabs" [value]="statusFilter()" (valueChange)="statusFilter.set($event)">
            <app-tab [value]="null">{{ 'sessions.filter.all' | transloco:{ count: countLabel(threads().length) } }}</app-tab>
            <app-tab [value]="'active'">{{ 'sessions.filter.active' | transloco:{ count: countLabel(activeCount()) } }}</app-tab>
            <app-tab [value]="'ended'">{{ 'sessions.filter.ended' | transloco:{ count: countLabel(endedCount()) } }}</app-tab>
          </app-tab-bar>

          @if (filteredThreads().length === 0) {
            <div class="filter-empty">
              @if (nextCursor()) {
                <!-- Older sessions may well match; only the shown ones do not. -->
                <p>{{ 'sessions.emptyFilterSoFar' | transloco:{ count: threads().length } }}</p>
              } @else if (statusFilter() === 'active') {
                <app-icon size="inherit" class="empty-icon">check_circle</app-icon>
                <p>{{ 'sessions.emptyFilterActive' | transloco }}</p>
              } @else if (statusFilter() === 'ended') {
                <app-icon size="inherit" class="empty-icon">history</app-icon>
                <p>{{ 'sessions.emptyFilterEnded' | transloco }}</p>
              }
            </div>
          }

          @for (thread of filteredThreads(); track thread.id) {
            <div class="session-card"
                 data-testid="session-card"
                 [attr.data-thread-id]="thread.id"
                 [class.ended]="thread.status === 'ended'"
                 [class.ending]="thread.status === 'ending'">
              <div class="session-heading" (click)="openSession(thread)">
                <span class="session-status-dot" [class]="thread.status"></span>
                <span class="session-title">
                  <app-inline-editable-text
                    [value]="thread.title || ('sessions.untitledSession' | transloco)"
                    [ariaLabel]="'common.rename' | transloco"
                    (save)="onRenameThread(thread, $event)"
                  />
                </span>
              </div>
              <div class="session-meta" (click)="openSession(thread)">
                @if (thread.status === 'ended') {
                  <app-badge tone="neutral" size="xs" [uppercase]="true" data-testid="session-ended-tag">
                    {{ 'sessions.endedTag' | transloco }}
                  </app-badge>
                } @else if (thread.container_lifecycle?.state === 'suspended') {
                  <app-badge tone="neutral" size="xs" [uppercase]="true" data-testid="session-asleep-tag">
                    {{ 'sessions.asleepTag' | transloco }}
                  </app-badge>
                }
                @if (ownerOf(thread); as owner) {
                  <span class="session-owner" data-testid="session-owner"
                        [title]="'sessions.ownerTooltip' | transloco:{ name: owner.name }">
                    <span class="owner-dot" [style.background]="owner.color"></span>
                    <span class="owner-name">{{ owner.name }}</span>
                  </span>
                }
                <span class="session-id" title="Session ID">{{ thread.id.slice(0, 8) }}</span>
                <span class="session-config">{{ thread.config_name | titlecase }}</span>
                @if (officerBadge(thread); as ob) {
                  <span class="session-officer-badge" [attr.data-kind]="ob">{{
                    ob === 'centurion' ? 'Centurion' : 'Conference'
                  }}</span>
                }
                <span class="meta-item">{{ thread.total_turns || 0 }} {{ ((thread.total_turns || 0) === 1 ? 'sessions.turnsOne' : 'sessions.turnsMany') | transloco }}</span>
                <span class="meta-item">{{ sessionDate(thread) | translocoDate:{dateStyle:'short', timeStyle:'short'} }}</span>
              </div>
              @if (thread.vm_creation; as creation) {
                @if (creation.wait) { <app-vm-creation-wait [creation]="creation" /> }
              }
              @if (thread.status === 'ended' && thread.vm_files_not_saved) {
                <div class="session-workspace-creation attention" data-testid="session-vm-files-not-saved">
                  {{ 'sessions.vmFilesNotSaved' | transloco }}
                </div>
              }
              @if (thread.workspace_creation; as creation) {
                <div class="session-workspace-creation" [class.attention]="creation.state === 'attention'" role="status">
                  {{ workspaceCreationMessageKey(creation) | transloco: workspaceCreationMessageParams(creation) }}
                </div>
              } @else if (thread.container_lifecycle; as lifecycle) {
                <!-- Asleep is the tag above; a wake, a held release or files that
                     are not saved are a line. Without its storage nothing starts:
                     the reason alone. -->
                @if (['waking', 'release_held', 'unsaved'].includes(lifecycle.state)) {
                  <div class="session-workspace-creation" data-testid="session-container-lifecycle" role="status"
                       [class.attention]="lifecycle.state !== 'waking' || workspaceStorageLost(lifecycle)">
                    @if (!workspaceStorageLost(lifecycle)) {
                      {{ ('jobs.lifecycle.state.' + lifecycle.state) | transloco }}
                      @if (lifecycle.reason_code) { · }
                    }
                    @if (lifecycle.reason_code) {
                      {{ workspaceLifecycleReasonKey(lifecycle.reason_code) | transloco }}
                    }
                  </div>
                }
              }
              <div class="session-actions">
                @if (canTalk(thread)) {
                  <app-icon-button
                    [ariaLabel]="'sessions.tooltip.talk' | transloco"
                    [tooltip]="'sessions.tooltip.talk' | transloco"
                    (clicked)="talkToOfficer(thread)"
                  >
                    <app-icon size="sm">forum</app-icon>
                  </app-icon-button>
                }
                @if (thread.cloud_session_url || thread.nc_session_folder) {
                  <app-icon-button
                    [ariaLabel]="'sessions.tooltip.sessionFiles' | transloco"
                    [tooltip]="'sessions.tooltip.sessionFiles' | transloco"
                    (clicked)="openSessionFiles(thread)"
                  >
                    <app-icon size="sm">cloud</app-icon>
                  </app-icon-button>
                }
                <app-icon-button
                  [ariaLabel]="'sessions.tooltip.resume' | transloco"
                  [tooltip]="'sessions.tooltip.resume' | transloco"
                  [disabled]="thread.status === 'ending' && !isPendingEndResume(thread)"
                  (clicked)="resumeSession(thread)"
                >
                  <app-icon size="sm">play_arrow</app-icon>
                </app-icon-button>
                <app-icon-button
                  variant="danger"
                  [ariaLabel]="(isDeleteRetry(thread) ? 'sessions.tooltip.retryDelete' : 'sessions.tooltip.delete') | transloco"
                  [tooltip]="(isDeleteRetry(thread) ? 'sessions.tooltip.retryDelete' : 'sessions.tooltip.delete') | transloco"
                  [disabled]="thread.status === 'ending' && !isDeleteRetry(thread) && !sessionFilesNotSaved(thread.container_lifecycle)"
                  (clicked)="deleteSession(thread)"
                >
                  <app-icon size="sm">delete</app-icon>
                </app-icon-button>
              </div>
            </div>
          }

          @if (nextCursor()) {
            <div class="show-more">
              <app-button variant="secondary" size="sm" data-testid="sessions-show-more"
                          [loading]="loadingMore()" (clicked)="showMore()">
                {{ 'sessions.showMore' | transloco }}
              </app-button>
            </div>
          }
        }
      </div>

      <app-dialog
        [open]="confirmDeleteOpen()"
        [title]="'sessions.confirmDelete' | transloco"
        (closed)="confirmDeleteOpen.set(false)"
      >
        <p>{{ pendingDelete()?.title || ('sessions.untitledSession' | transloco) }}</p>
        <div appDialogActions>
          <app-button variant="secondary" (clicked)="confirmDeleteOpen.set(false)">
            {{ 'common.cancel' | transloco }}
          </app-button>
          <app-button variant="danger" (clicked)="confirmDelete()">
            {{ 'common.delete' | transloco }}
          </app-button>
        </div>
      </app-dialog>

      <app-dialog
        [open]="confirmForceOpen()"
        [title]="'common.delete' | transloco"
        (closed)="confirmForceOpen.set(false)"
      >
        @if (forceMessageKey(); as question) {
          <p>{{ question | transloco: { files: pendingUploads() } }}</p>
        }
        @for (line of pendingFiles(); track $index) {
          <p>{{ line }}</p>
        }
        <div appDialogActions>
          <app-button variant="secondary" (clicked)="confirmForceOpen.set(false)">
            {{ 'common.cancel' | transloco }}
          </app-button>
          <app-button variant="danger" (clicked)="confirmForceDelete()">
            {{ 'common.delete' | transloco }}
          </app-button>
        </div>
      </app-dialog>
    </div>
  `,
    styles: [`
    :host {
      display: block;
      height: 100%;
      overflow-y: auto;
      background: var(--app-bg);
    }

    .sessions-page {
      max-width: var(--content-max-width);
      margin: 0 auto;
      padding: 24px;
    }

    .page-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-bottom: 20px;
    }

    .header-left {
      display: flex;
      align-items: center;
      gap: 12px;
    }

    .page-header h2 {
      font-size: 18px;
      font-weight: 600;
      color: var(--text-primary, var(--text-primary));
      margin: 0;
    }

    /* Active session banner */
    .active-banner {
      display: flex;
      align-items: center;
      gap: 8px;
      padding: 10px 14px;
      background: var(--success-tint);
      border: 1px solid var(--success);
      border-radius: var(--radius-surface);
      margin-bottom: 16px;
      cursor: pointer;
      font-size: 13px;
      color: var(--success);
      transition: background 0.15s ease;
    }

    .active-banner:hover { background: var(--success-tint); }

    .active-dot {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      background: var(--success);
      flex-shrink: 0;
      animation: pulse 1.5s infinite;
    }

    .active-action {
      margin-left: auto;
      font-size: 12px;
      font-weight: 600;
      text-decoration: underline;
    }

    .filter-tabs {
      margin-bottom: 12px;
    }

    /* Session cards */
    .session-card {
      display: grid;
      grid-template-columns: 1fr auto;
      grid-template-areas:
        "heading heading"
        "meta    actions";
      align-items: center;
      column-gap: 8px;
      row-gap: 6px;
      padding: 12px;
      border: 1px solid var(--border-color, var(--surface-0));
      border-radius: var(--radius-surface);
      background: var(--panel-bg, var(--panel-bg));
      margin-bottom: 8px;
      transition: border-color 0.15s ease;
    }

    .session-card:hover { border-color: var(--accent-color, var(--accent-color)); }
    /* An ended session says so with its tag; dimming it took every text in
       the card to about 2.4:1. */

    /* The title gets its own full-width row so it shows as much as possible;
       the id/config/meta and the action buttons sit on the row beneath it. */
    .session-heading {
      grid-area: heading;
      display: flex;
      align-items: center;
      gap: 8px;
      min-width: 0;
      cursor: pointer;
    }

    .session-status-dot {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      flex-shrink: 0;
    }

    .session-status-dot.active, .session-status-dot.created { background: var(--success); }
    .session-status-dot.ending { background: var(--warning, #f59e0b); }
    .session-status-dot.ended { background: var(--surface-2); }
    .session-workspace-creation { margin-top: 4px; color: var(--text-secondary); font-size: 12px; }
    .session-workspace-creation.attention { color: var(--warning); }

    .session-title {
      font-size: 13px;
      font-weight: 600;
      color: var(--text-primary, var(--text-primary));
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
      flex: 1;
      min-width: 0;
    }

    .session-officer-badge {
      font-size: 10px;
      padding: 1px 6px;
      border-radius: var(--radius-tag);
      border: 1px solid color-mix(in srgb, var(--accent-color) 45%, transparent);
      color: var(--accent-color);
      white-space: nowrap;
    }
    .session-officer-badge[data-kind='conference'] {
      border-style: dashed;
    }
    .session-config {
      font-size: 10px;
      padding: 1px 6px;
      border-radius: var(--radius-tag);
      background: var(--surface-0, var(--surface-0));
      color: var(--text-muted);
      /* Shrink + ellipsis so a long config (e.g. a project UUID) truncates
         instead of pushing the title to 0 width or overlapping the actions. */
      flex-shrink: 1;
      min-width: 0;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }

    /* Another user's session, in an admin's "All data" view. The name
       truncates so a long one never pushes the card's actions aside. */
    .session-owner {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      max-width: 100%;
      min-width: 0;
      font-size: 11px;
      color: var(--text-secondary, var(--text-muted));
    }
    .owner-dot {
      width: 8px;
      height: 8px;
      border-radius: 50%;
      flex-shrink: 0;
      background: var(--text-muted);
    }
    .owner-name {
      min-width: 0;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }

    .session-id {
      font-family: var(--font-mono, monospace);
      font-size: 10px;
      color: var(--text-muted);
      flex-shrink: 0;
    }

    .session-meta {
      grid-area: meta;
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 4px 12px;
      min-width: 0;
      cursor: pointer;
    }

    .meta-item {
      font-size: 11px;
      color: var(--text-muted);
    }

    .session-actions {
      grid-area: actions;
      display: flex;
      gap: 4px;
      justify-self: end;
    }

    .show-more {
      display: flex;
      justify-content: center;
      padding: 8px 0 16px;
    }

    /* Empty / loading */
    .loading, .empty-state {
      text-align: center;
      padding: 40px;
      color: var(--text-muted);
      font-size: 13px;
    }

    @keyframes pulse {
      0%, 100% { opacity: 1; }
      50% { opacity: 0.4; }
    }

    .empty-icon {
      display: block;
      font-size: 48px;
      margin-bottom: 12px;
      opacity: 0.3;
    }

    .filter-empty {
      text-align: center;
      padding: 32px;
      color: var(--text-muted);
      font-size: 13px;
    }

    @media (max-width: 768px) {
      .sessions-page {
        max-width: 100%;
        padding: 12px;
      }

      .sessions-header {
        flex-wrap: wrap;
        gap: 8px;
      }

      .filter-tabs {
        flex-wrap: wrap;
      }

      .session-card {
        padding: 10px;
      }

      .session-actions button {
        min-height: 36px;
        font-size: 11px;
      }
    }
  `],
})
export class SessionsPageComponent implements OnInit {
    readonly workspaceCreationMessageKey = workspaceCreationMessageKey;
    readonly workspaceCreationMessageParams = workspaceCreationMessageParams;
    readonly workspaceLifecycleReasonKey = workspaceLifecycleReasonKey;
    readonly workspaceStorageLost = workspaceStorageLost;
    readonly sessionFilesNotSaved = sessionFilesNotSaved;
    readonly sessionDate = sessionDate;
    private readonly http = inject(HttpClient);
    private readonly router = inject(Router);
    private readonly toast = inject(AppToastService);
    private readonly errors = inject(ErrorMessageService);
    private readonly userService = inject(UserService);
    readonly chat = inject(PersistentChatService);
    private readonly transloco = inject(TranslocoService);
    private readonly sessionList = inject(SessionListService);

    /**
     * What "Show more" added to the shared list; null before the first click.
     * It lives here: the rail replaces the shared list on every navigation.
     */
    private readonly further = signal<FurtherPages | null>(null);
    /** How many pages "Show more" asked for. */
    private furtherPages = 0;
    /** Only the newest read of further pages counts. */
    private furtherSerial = 0;
    /** The read that a refresh of the shared list began; never rejects. */
    private furtherRead: Promise<void> = Promise.resolve();
    readonly loadingMore = signal(false);
    /** Where the next page begins; null when every session is shown. */
    readonly nextCursor = computed(() => {
        const further = this.further();
        return further ? further.nextCursor : this.sessionList.nextCursor();
    });

    /**
     * The shared list, as this page shows it, and the pages after it. Linked
     * rather than copied: the rail's session menu ends, renames and deletes
     * sessions too and refreshes only the shared list, so a copy kept cards
     * for sessions already gone. Still writable, for this page's optimistic
     * edits.
     */
    threads = linkedSignal<Thread[]>(() =>
        this.withFurther(this.sessionList.threads())
            // The server filters children, but keep the mutation-heavy
            // session controls fail-closed against an older/cached list.
            .filter(thread => thread.kind !== 'subagent')
            .map(thread =>
                thread.runtime_retirement_pending === true
                    ? { ...thread, status: 'ending' as const }
                    : thread,
            ),
    );
    loading = signal(true);
    statusFilter = signal<string | null>(null);

    // Themed delete-confirmation dialogs (replace the native confirm()).
    confirmDeleteOpen = signal(false);
    confirmForceOpen = signal(false);
    /** The question of the force dialog; set each time it opens. Null:
     *  `pendingFiles` is the question. */
    readonly forceMessageKey = signal<string | null>('sessions.confirmForceDelete');
    pendingDelete = signal<Thread | null>(null);
    /** Files the Delete waits for (not uploaded yet), as the dialog names them. */
    pendingUploads = signal('');
    /** What the Delete removes that waiting does not save, one paragraph each. */
    pendingFiles = signal<string[]>([]);

    /**
     * Thread id → the `force` flag of a confirmed permanent Delete that the
     * server fenced with a retryable 503. Such a card keeps its Delete control
     * while `ending`, as a retry of that same request. Dropped on a 2xx, on a
     * non-503 failure, and once the card leaves `ending` (or the list).
     */
    readonly deleteRetries = signal<ReadonlyMap<string, boolean>>(new Map());

    private endingPollTimer: ReturnType<typeof setTimeout> | null = null;
    private endingPollDelayMs = ENDING_POLL_INITIAL_MS;
    private destroyed = false;

    filteredThreads = () => {
        const filter = this.statusFilter();
        const all = this.threads();
        if (!filter) return all;
        // "Active" is the non-terminal bucket shown by activeCount: created,
        // awaiting, suspended and the non-resumable ending handoff all remain
        // visible until the authoritative ended transition lands.
        if (filter === 'active') return all.filter(t => t.status !== 'ended');
        return all.filter(t => t.status === filter);
    };

    readonly activeCount = computed(() => this.threads().filter(t => t.status !== 'ended').length);
    readonly endedCount = computed(() => this.threads().filter(t => t.status === 'ended').length);

    constructor() {
        inject(DestroyRef).onDestroy(() => {
            this.destroyed = true;
            this.cancelEndingPoll();
        });
        this.sessionList.changes.pipe(takeUntilDestroyed()).subscribe(change => {
            switch (change.kind) {
                case 'refreshed':
                    this.furtherRead = this.rereadFurther();
                    break;
                case 'removed':
                    // A read under way may still have the row: drop its answer.
                    // The re-read that follows a removal brings the pages back.
                    this.furtherSerial++;
                    this.patchFurther(threads => threads.filter(t => t.id !== change.id));
                    break;
                case 'renamed':
                    this.patchFurther(threads =>
                        threads.map(t => (t.id === change.id ? {...t, title: change.title} : t)));
                    break;
            }
        });
    }

    ngOnInit(): void {
        this.loadThreads();
    }

    async loadThreads(): Promise<void> {
        this.loading.set(true);
        await this.refreshThreads();
        this.loading.set(false);
    }

    /**
     * Re-read the list without the loading placeholder (which would swap the
     * whole list out on every poll), then re-arm or stop the ending poll.
     * `threads` follows the shared list by itself.
     */
    private async refreshThreads(): Promise<void> {
        // No try/catch: SessionListService.refresh() never rejects — both its
        // success and failure paths resolve, updating its own signals either
        // way (a failed fetch leaves sessionList.threads() as whatever it
        // already had, so the steps below are safe on either outcome).
        await this.sessionList.refresh();
        // The further pages too: a card on one of them is not settled only
        // because its old copy does not say `ending` yet.
        await this.furtherRead;
        this.followEndingCards();
    }

    private followEndingCards(): void {
        if (this.destroyed) return;
        this.dropSettledDeleteRetries();
        this.syncEndingPoll();
    }

    /** A tab's count: "50+" while there are sessions this page has not read. */
    countLabel(count: number): string {
        return this.nextCursor() ? `${count}+` : `${count}`;
    }

    /**
     * The shared list and the further pages as one, each session once. The
     * shared list's row wins: it is read again on every navigation. Sorted,
     * because an admin's page holds two lists (their own sessions and everyone
     * else's), so the next page of one can be newer than the end of the other.
     */
    private withFurther(first: Thread[]): Thread[] {
        const further = this.further()?.threads ?? [];
        if (further.length === 0) return first;
        const byId = new Map([...further, ...first].map(t => [t.id, t]));
        return [...byId.values()].sort(newestSessionFirst);
    }

    /** "Show more": the next page, below the ones shown. */
    async showMore(): Promise<void> {
        if (this.loadingMore() || !this.nextCursor()) return;
        this.loadingMore.set(true);
        this.furtherPages++;
        try {
            await this.readFurther({threads: this.further()?.threads ?? [], nextCursor: this.nextCursor()}, 1);
            this.followEndingCards();
        } catch (e) {
            this.furtherPages--;
            if ((e as {status?: number})?.status === 400) {
                // The place is one in another list: an admin turned "All data"
                // on or off since this one was read. Begin again.
                this.furtherPages = 0;
                this.further.set(null);
                await this.loadThreads();
            } else {
                this.toast.danger(this.errors.translate(e, 'errors.sessions.loadMoreFailed'));
            }
        }
        this.loadingMore.set(false);
    }

    /**
     * Read as many further pages again as are shown, from the end of the new
     * shared list. Without it a session deleted here or in the rail would stay
     * as an old card, a card would stay `ending`, and a session that a newer
     * one pushed off the shared list would be on neither. A failed read leaves
     * the cards as they are, like a failed refresh of the shared list.
     */
    private async rereadFurther(): Promise<void> {
        if (this.furtherPages === 0) return;
        try {
            await this.readFurther({threads: [], nextCursor: this.sessionList.nextCursor()}, this.furtherPages);
        } catch {
            return;
        }
        this.followEndingCards();
    }

    /** Add `pages` pages to `from`. A newer read replaces this one: it reads
     *  every page asked for by then, so nothing is lost with this answer. */
    private async readFurther(from: FurtherPages, pages: number): Promise<void> {
        const serial = ++this.furtherSerial;
        let {threads, nextCursor} = from;
        for (let left = pages * PAGE_SIZE; left > 0 && nextCursor; left -= READ_LIMIT_MAX) {
            let page: FurtherPages;
            try {
                page = await firstValueFrom(
                    this.sessionList.readAfter(nextCursor, Math.min(left, READ_LIMIT_MAX)));
            } catch (e) {
                if (serial !== this.furtherSerial) return;
                throw e;
            }
            if (serial !== this.furtherSerial) return;
            threads = [...threads, ...page.threads];
            nextCursor = page.nextCursor;
        }
        this.further.set({threads, nextCursor});
    }

    private patchFurther(change: (threads: Thread[]) => Thread[]): void {
        this.further.update(further => further && {...further, threads: change(further.threads)});
    }

    /**
     * Keep one background re-read scheduled while any card is `ending`, each
     * gap doubling up to the cap; stop and reset the backoff once none is.
     * House idiom: a cleared setTimeout, not rxjs.
     */
    private syncEndingPoll(): void {
        if (this.destroyed || !this.threads().some(t => t.status === 'ending')) {
            this.cancelEndingPoll();
            this.endingPollDelayMs = ENDING_POLL_INITIAL_MS;
            return;
        }
        if (this.endingPollTimer !== null) return;
        const delay = this.endingPollDelayMs;
        this.endingPollDelayMs = Math.min(delay * 2, ENDING_POLL_MAX_MS);
        this.endingPollTimer = setTimeout(() => {
            this.endingPollTimer = null;
            void this.refreshThreads();
        }, delay);
    }

    private cancelEndingPoll(): void {
        if (this.endingPollTimer !== null) clearTimeout(this.endingPollTimer);
        this.endingPollTimer = null;
    }

    /** A delete retry only means something on a card that is still `ending`. */
    private dropSettledDeleteRetries(): void {
        const retries = this.deleteRetries();
        if (retries.size === 0) return;
        const ending = new Set(
            this.threads().filter(t => t.status === 'ending').map(t => t.id),
        );
        const kept = new Map([...retries].filter(([id]) => ending.has(id)));
        if (kept.size !== retries.size) this.deleteRetries.set(kept);
    }

    private setDeleteRetry(threadId: string, force: boolean | null): void {
        const retries = new Map(this.deleteRetries());
        if (force === null) {
            if (!retries.delete(threadId)) return;
        } else {
            retries.set(threadId, force);
        }
        this.deleteRetries.set(retries);
    }

    /**
     * True while this card's last confirmed permanent Delete was fenced (503)
     * in this page, or the server reports a stateless permanent Delete still
     * pending (e.g. after a reload): either way Delete is that retry.
     */
    isDeleteRetry(thread: Thread): boolean {
        return (
            this.deleteRetries().has(thread.id) ||
            (this.isStatelessPendingRetirement(thread) && thread.retirement_permanent === true)
        );
    }

    /**
     * A stateless soft End still pending: Resume is the retry the server
     * accepts (it finishes the pending End cleanup, then resumes). A pinned
     * `ending` card stays closed — the server settles it by itself.
     */
    isPendingEndResume(thread: Thread): boolean {
        return this.isStatelessPendingRetirement(thread) && thread.retirement_permanent !== true;
    }

    /** A stateless End/Delete a retryable fence left pending: nothing on the
     *  server finishes it until the user retries End, Delete or Resume. */
    private isStatelessPendingRetirement(thread: Thread): boolean {
        return thread.execution_lane === 'stateless' && thread.runtime_retirement_pending === true;
    }

    async onRenameThread(thread: Thread, title: string): Promise<void> {
        const previous = thread.title;
        // Optimistic: update the card immediately, revert if the PATCH fails.
        // Through the shared list, which `threads` follows — the rail shows
        // the same title.
        this.sessionList.renameLocal(thread.id, title);
        try {
            await this.chat.renameThread(thread.id, title);
        } catch (e) {
            this.sessionList.renameLocal(thread.id, previous);
            this.toast.danger(this.errors.translate(e, 'errors.sessions.renameFailed'));
        }
    }

    /**
     * Open a session in the chat view without resuming. For ended threads this
     * gives a read-only history view + the in-chat resume card; for active
     * threads it just navigates. No POST to /resume — the user opts in to
     * spinning the agent back up via the resume card or the dedicated icon.
     */
    /**
     * 'centurion' for a standing officer thread, 'conference' for his
     * interactive embodiment, null otherwise (centurion.md S9). Reads the
     * denormalized officer block from thread metadata; lists that omit
     * metadata simply show no badge.
     */
    officerBadge(thread: Thread): 'centurion' | 'conference' | null {
        const metadata = thread.metadata as
            | {config_override?: {officer?: {enabled?: unknown; conference?: unknown}}}
            | undefined;
        const officer = metadata?.config_override?.officer;
        if (!officer) return null;
        if (officer.enabled === true || officer.enabled === 'true') return 'centurion';
        if (officer.conference === true || officer.conference === 'true') {
            return 'conference';
        }
        return null;
    }

    /**
     * Whose session this is, when it is not the viewer's own: an admin who
     * views all users' data gets everyone's sessions here. Null for the
     * viewer's own sessions and for one with no owner on record.
     */
    ownerOf(thread: Thread): {name: string; color: string | null} | null {
        const ownerId = thread.user_id;
        if (!ownerId || ownerId === this.userService.currentUserId()) return null;
        const user = this.userService.users().find(u => u.id === ownerId);
        return {
            name: user?.display_name || user?.email || this.transloco.translate('sessions.ownerUnknown'),
            color: user?.avatar_color || null,
        };
    }

    openSession(thread: Thread): void {
        this.router.navigate(['/sessions', thread.id]);
    }

    /** Only a standing officer's row can convene him; conferences are already meetings. */
    canTalk(thread: Thread): boolean {
        return this.officerBadge(thread) === 'centurion' && !!thread.project_id;
    }

    /** Talk = create-or-resume his conference via the launcher route (§3.5). */
    talkToOfficer(thread: Thread): void {
        if (!thread.project_id) return;
        void this.router.navigate(conferenceLauncherCommands(thread.project_id));
    }

    async resumeSession(thread: Thread): Promise<void> {
        const pendingEnd = this.isPendingEndResume(thread);
        if (thread.status === 'ended' || pendingEnd) {
            try {
                await firstValueFrom(
                    this.http.post(`${environment.apiUrl}/persistent/threads/${thread.id}/resume`, {})
                );
                thread.status = 'created';
            } catch (e: any) {
                // This page has no drift dialog of its own. A config-drift
                // 428 falling into the generic toast below would show the
                // same "Failed to resume session" wording a 500 gets and
                // dead-end here forever — the exact problem this feature
                // exists to remove, just moved from silence to a toast.
                // Fall through to the plain navigate instead: the chat page
                // DOES own the drift dialog (config-drift-dialog.component.ts),
                // and its in-chat Resume card re-POSTs /resume, which
                // repopulates PersistentChatService.pendingDrift and surfaces
                // the real dialog there. Anything else (403/500/...) still
                // dead-ends here with the toast.
                if (classifyResumeError(e).kind !== 'drift') {
                    this.toast.danger(this.errors.translate(e, 'errors.sessions.resumeFailed'));
                    // A refused retry of a pending stateless End (cleanup
                    // still incomplete, or a permanent Delete took over):
                    // re-read so the card offers what the server now accepts.
                    if (pendingEnd) await this.refreshThreads();
                    return;
                }
                // The 428 arrives before the thread's status flips, so the
                // chat page would otherwise render its generic ended-card
                // with no sign that a resume was already attempted — the
                // first click looks like it did nothing. An informational
                // toast (not danger — this isn't an error, it's recoverable
                // via the in-chat drift dialog on the very next click) is
                // honest about what happened before navigating there.
                this.toast.info(this.transloco.translate('sessions.configDrift.attentionNeeded'));
            }
        }
        this.router.navigate(['/sessions', thread.id]);
    }

    openSessionFiles(thread: Thread): void {
        // Prefer the backend-computed URL (works for all backends).
        if (thread.cloud_session_url) {
            window.open(thread.cloud_session_url, '_blank');
            return;
        }
        // Legacy fallback for Nextcloud sessions without a computed URL.
        if (!thread.nc_session_folder || !environment.cloudUrl) return;
        const folderName = thread.nc_session_folder.split('/').pop();
        window.open(`${environment.cloudUrl}/apps/files/?dir=/${folderName}`, '_blank');
    }

    deleteSession(thread: Thread): void {
        // A card whose confirmed permanent Delete hit the retryable 503 fence
        // re-sends that same request (force kept): the user already confirmed
        // it, and the server contract for the fence is "retry". A stateless
        // permanent Delete the server still reports pending (the page was
        // reloaded since) is the same confirmed request; its force is not
        // known here, and a busy refusal still escalates to the force confirm.
        if (this.isDeleteRetry(thread)) {
            void this.sendPermanentDelete(thread, this.deleteRetries().get(thread.id) ?? false);
            return;
        }
        // Open the themed confirmation dialog instead of a native confirm().
        this.pendingDelete.set(thread);
        this.confirmDeleteOpen.set(true);
    }

    async confirmDelete(): Promise<void> {
        const thread = this.pendingDelete();
        if (!thread) return;
        this.confirmDeleteOpen.set(false);
        await this.sendPermanentDelete(thread, false);
    }

    async confirmForceDelete(): Promise<void> {
        const thread = this.pendingDelete();
        if (!thread) return;
        this.confirmForceOpen.set(false);
        await this.sendPermanentDelete(thread, true);
    }


    private async sendPermanentDelete(thread: Thread, force: boolean): Promise<void> {
        const query = force ? 'permanent=true&force=true' : 'permanent=true';
        const translate = (key: string, params?: Record<string, unknown>): string =>
            this.transloco.translate(key, params);
        try {
            const deleted = await firstValueFrom(
                this.http.delete<{lost_uploads?: unknown}>(`${environment.apiUrl}/persistent/threads/${thread.id}?${query}`)
            );
            this.setDeleteRetry(thread.id, null);
            const jobs = force ? null : officerJobsQuestion(deleted, translate);
            if (jobs) {
                // Nothing is deleted yet.
                this.pendingUploads.set('');
                this.pendingFiles.set(jobs);
                this.forceMessageKey.set(null);
                this.pendingDelete.set(thread);
                this.confirmForceOpen.set(true);
                return;
            }
            const lost = cloudUploadsFrom(deleted?.lost_uploads);
            if (lost.length) {
                const message = lostUploadsMessage('delete', lost, translate);
                this.toast.warning(message, {duration: 0});
            }
        } catch (e: any) {
            // Mid-turn guard (session_silent_failure_audit.md #11): a
            // cleanup sweep used to tear down live sessions silently. A
            // stateless session answers the same way with
            // `stateless_end_busy` (a leased turn or pending input/control).
            if (
                !force &&
                e?.status === 409 &&
                (e?.error?.detail?.code === 'turn_in_flight' ||
                    e?.error?.detail?.code === 'stateless_end_busy')
            ) {
                // Live/mid-turn session — escalate to a force-delete confirm.
                this.pendingUploads.set('');
                this.pendingFiles.set(filesOfDelete(e, translate));
                this.pendingDelete.set(thread);
                this.forceMessageKey.set(
                    waitingMessageQuestionKey(e, thread.container_lifecycle) ?? 'sessions.confirmForceDelete',
                );
                this.confirmForceOpen.set(true);
                return;
            }
            if (!force && cloudUploadsPending(e)) {
                // The Delete has begun and stopped at these files; an upload
                // goes on, so Delete again later keeps what it uploads.
                const question = deleteUploadsQuestion(e, translate);
                this.pendingUploads.set(question.files);
                this.pendingFiles.set(question.more);
                this.forceMessageKey.set(question.messageKey);
                this.pendingDelete.set(thread);
                this.setDeleteRetry(thread.id, false);
                this.confirmForceOpen.set(true);
                await this.refreshThreads();
                return;
            }
            if (e?.status !== 503) {
                this.setDeleteRetry(thread.id, null);
                this.toast.danger(this.errors.translate(e, 'errors.sessions.deleteFailed'));
                return;
            }
            const notBegun = vmCheckFailedMessage(e);
            if (notBegun) {
                this.setDeleteRetry(thread.id, null);
                this.toast.warning(notBegun);
                return;
            }
            // The retirement fence: the delete may already have begun the
            // card's retirement (it turns `ending`), so keep Delete usable on
            // it as the retry the server asks for.
            this.setDeleteRetry(thread.id, force);
            this.toast.warning(this.transloco.translate('errors.sessions.deleteRetryable'));
        }
        // Accepted or fenced, the card has moved (gone, or `ending` while the
        // server finishes): re-read quietly and restart the poll from its
        // shortest interval.
        this.cancelEndingPoll();
        this.endingPollDelayMs = ENDING_POLL_INITIAL_MS;
        await this.refreshThreads();
    }

    goToDraft(): void {
        // Instant landing: `/` is an open draft chat — type first, the
        // session is created on send (knowledge-base/knowledge/features/instant_landing_session.md).
        this.router.navigate(['/']);
    }

    returnToActive(): void {
        const threadId = this.chat.threadId();
        if (threadId) {
            this.router.navigate(['/sessions', threadId]);
        }
    }
}
