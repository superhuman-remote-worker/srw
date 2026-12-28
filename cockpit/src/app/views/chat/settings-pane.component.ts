import {
    Component,
    DestroyRef,
    ElementRef,
    computed,
    effect,
    inject,
    input,
    output,
    signal,
    untracked,
    viewChild,
} from '@angular/core';
import {injectProjectName} from '../../core/pipes/project-name.pipe';
import {TranslocoPipe} from '@jsverse/transloco';
import {forkJoin} from 'rxjs';
import {AgentSettingsComponent} from '../agent-settings/agent-settings.component';
import {readConfigPath, resolveMatrixForModel, TierReachability} from '../agent-settings/agent-settings.types';
import {StartingInference} from '../agent-settings/inference-reset';
import {
    enabledCategoryKeys,
    toolsFragment,
} from '../agent-settings/resolved-toolset';
import {deepMergeConfig} from '../agent-settings/config-merge';
import {isMemoryConnector, tierHiddenAttachedIds} from '../agent-settings/datasources-group.component';
import {
    SESSION_DELEGATION_CAP,
    sessionDelegationCapValue,
} from '../agent-settings/tools-group.component';
import {
    ConfigUpdateOutcome,
    PersistentChatService,
    NarrationMode,
    PermissionMode,
} from '../../core/services/persistent-chat.service';
import {ApiService, SessionToolGroupsResponse} from '../../core/services/api.service';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {RunRecordDownloadService} from '../../core/services/run-record-download.service';
import {ConnectorDriversService} from '../../core/services/connector-drivers.service';
import {ModelService} from '../../core/services/model.service';
import {Datasource, WorkMemory} from '../../core/models/api.model';
import {NetworkFact, networkFactOf} from '../../core/util/network-tier';
import {AppIconComponent} from '../../ui/icon';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppButtonComponent} from '../../ui/button';
import {AppDialogComponent} from '../../ui/dialog';

/** Paths tracked by the desired-state diff. Everything the live path honors
 *  except tool groups (which diff as enabled-flags) and workspace (its own
 *  upgrade verb). */
const TRACKED_LLM_PATHS = ['llm.model', 'llm.temperature', 'llm.reasoning_level'] as const;

/** Tracked-state prefix for a locked-on category's requested additions.
 *
 *  Deliberately NOT a real config path — nothing reads `tools+<c>` out of a
 *  config, and it must not collide with the `tools.<c>` boolean it sits beside,
 *  which tracks a different fact about the same category (whether it is on, not
 *  whether the user asked to complete it). */
const TOOL_ADDITIONS_PREFIX = 'tools+';

/** How long to coalesce control changes before applying. One batch = one
 *  config.update = one prompt-cache invalidation, however many toggles the
 *  user flips in quick succession (live_session_settings.md, principle 4).
 *  Also debounces the per-tick temperature slider. */
const APPLY_DEBOUNCE_MS = 400;

/** `metadata.datasource_access`: the string levels by connector id. */
function datasourceAccessOf(value: unknown): Record<string, string> {
    if (!value || typeof value !== 'object' || Array.isArray(value)) return {};
    const out: Record<string, string> = {};
    for (const [id, level] of Object.entries(value as Record<string, unknown>)) {
        if (typeof level === 'string' && level) out[id] = level;
    }
    return out;
}

/** The connector types whose driver refuses a live attach (`live_attach:
 *  false` in the capability matrix): a copy, used only until the matrix
 *  loads. A knowledge base binds when the session starts, the main cloud's
 *  folders are mounted then, and a session has one memory for its life. */
const LIVE_ATTACH_REFUSED_TYPES: ReadonlySet<string> = new Set([
    'kb',
    'cloud_folder',
    'cloud_folder_checkout',
    'cloud_outbox',
    'project_memory',
]);

/**
 * Live session settings pane (live_session_settings.md, Slice A).
 *
 * Hosts the shared AgentSettingsComponent in `live` mode next to the chat
 * (content-switched with the canvas pane). Every control edit is collected
 * through the sub-groups' existing override state, then this host diffs the
 * desired state against what was last applied and dispatches only the delta:
 * permission/narration via their dedicated verbs (they broadcast + persist),
 * everything else via one coalesced `config.update`. Pin-only — live mode
 * renders no reset-to-default affordances (principle 6).
 */
@Component({
    selector: 'app-settings-pane',
    standalone: true,
    imports: [
        AgentSettingsComponent,
        TranslocoPipe,
        AppIconComponent,
        AppIconButtonComponent,
        AppButtonComponent,
        AppDialogComponent,
    ],
    template: `
      <div class="pane-root" #paneRoot>
        <div class="pane-header">
          <app-icon size="sm">tune</app-icon>
          <span class="pane-title">{{ 'chat.settingsPane.title' | transloco }}</span>
          <span class="pane-spacer"></span>
          <app-icon-button size="sm"
                           [ariaLabel]="'chat.settingsPane.close' | transloco"
                           (clicked)="closeRequested.emit()">
            <app-icon size="sm">close</app-icon>
          </app-icon-button>
        </div>

        <div class="pane-body">
          <app-agent-settings
            mode="live"
            [config]="liveConfig()"
            [resolvedToolset]="resolvedToolset()"
            [readsResolvedToolset]="true"
            [disabled]="!chat.isConnected()"
            [gatedCapabilities]="capabilities.grants() ?? null"
            [datasources]="pickerDatasources()"
            [loadingDatasources]="loadingDatasources()"
            [datasourceLoadError]="datasourceLoadError()"
            [datasourceContextKey]="'live:' + (chat.threadId() ?? '')"
            [datasourceDefaultsEnabled]="capabilities.datasourceScopeAutoAttachAvailable()"
            [initialDatasourceIds]="attachedIds()"
            [initialDatasourceAccess]="attachedAccess()"
            [lockedDatasourceIds]="lockedDatasourceIds()"
            [sessionMemory]="sessionMemory()"
            [liteBackend]="isLiteBackend()"
            [liveTier]="workspaceTier()"
            [tierReachability]="tierReachability()"
            [upgradeInProgress]="chat.workspaceUpgradeInProgress()"
            [expertName]="expertLabel()"
            [projectName]="projectLabel()"
            [network]="networkFact()"
            [lockedConfig]="lockedConfig()"
            [startingInference]="startingInference()"
            (settingsChange)="onSettingsChange()"
            (retryDatasources)="retryDatasourceLoad()"
            (tierChangeRequested)="onTierPicked($event)"
          />
          @if (personalMemoryOff()) {
            <!-- So "remember this" does not fail without a reason the user can see. -->
            <p class="text-muted personal-memory-off" data-testid="personal-memory-off">
              {{ 'chat.personalMemoryOff' | transloco }}
            </p>
          }
          @if (chat.threadId(); as threadId) {
            <!-- How this session ran, as one JSON file: its settings, starts
                 and model inputs. Saved as the server sent it. -->
            <div class="run-record" data-testid="run-record">
              <app-button variant="secondary" size="sm"
                          [loading]="runRecords.isDownloading('session', threadId)"
                          (clicked)="downloadRunRecord()">
                <app-icon size="sm">download</app-icon>
                {{ 'chat.settingsPane.downloadRunRecord' | transloco }}
              </app-button>
              <p class="text-muted run-record-hint">{{ 'chat.settingsPane.runRecordHint' | transloco }}</p>
            </div>
          }
        </div>
      </div>

      <!-- Tier moves are one-way and expensive (a VM is a cold image import of
           several minutes), so unlike every other control in this pane they
           confirm before dispatch. The agent's offer card and
           /upgrade-workspace stay direct: both already carry explicit intent. -->
      <app-dialog
        [open]="pendingTier() !== null"
        [title]="pendingTierCopy() + '.title' | transloco"
        size="sm"
        (closed)="pendingTier.set(null)"
      >
        <p class="upgrade-body">
          {{ pendingTierCopy() + '.body' | transloco }}
        </p>
        @if (vmReconnectNote()) {
          <p class="upgrade-body">
            {{ 'chat.settingsPane.upgradeConfirm.vmReconnect' | transloco }}
          </p>
        }
        <p class="upgrade-body irreversible">
          {{ 'chat.settingsPane.upgradeConfirm.irreversible' | transloco }}
        </p>
        <ng-container appDialogActions>
          <app-button variant="secondary" size="sm" (clicked)="pendingTier.set(null)">
            {{ 'common.cancel' | transloco }}
          </app-button>
          <app-button variant="primary" size="sm" (clicked)="confirmUpgrade()">
            {{ 'chat.settingsPane.upgradeConfirm.confirm' | transloco }}
          </app-button>
        </ng-container>
      </app-dialog>
    `,
    styles: `
      .pane-root {
        display: flex;
        flex-direction: column;
        width: 100%;
        height: 100%;
        min-width: 0;
        background: var(--panel-bg);
      }
      .pane-header {
        display: flex;
        align-items: center;
        gap: 8px;
        flex: 0 0 auto;
        padding: 8px 12px;
        border-bottom: 1px solid var(--border-color);
        color: var(--text-primary);
      }
      .pane-title { font-weight: 600; font-size: 13px; }
      .pane-spacer { flex: 1; }
      .pane-body {
        flex: 1;
        overflow-y: auto;
        padding: 12px;
        min-height: 0;
      }
      .run-record {
        margin-top: 16px;
        padding-top: 12px;
        border-top: 1px solid var(--border-color);
      }
      .run-record-hint {
        margin: 6px 0 0;
        font-size: 12px;
        line-height: 1.4;
      }
      .upgrade-body {
        margin: 0 0 10px;
        font-size: 13px;
        line-height: 1.5;
        color: var(--text-primary);
      }
      .upgrade-body.irreversible {
        margin-bottom: 0;
        color: var(--text-muted);
      }
    `,
})
export class SettingsPaneComponent {
    private readonly projectNameOf = injectProjectName();
    readonly chat = inject(PersistentChatService);
    readonly capabilities = inject(CapabilitiesService);
    readonly runRecords = inject(RunRecordDownloadService);
    private readonly api = inject(ApiService);
    private readonly modelService = inject(ModelService);
    private readonly connectorDrivers = inject(ConnectorDriversService);
    private readonly destroyRef = inject(DestroyRef);

    /** Whether the pane is currently shown (drives the lazy thread fetch). */
    readonly active = input(false);
    readonly closeRequested = output<void>();

    private readonly settings = viewChild(AgentSettingsComponent);
    private readonly paneRoot = viewChild<unknown, ElementRef<HTMLElement>>('paneRoot', {read: ElementRef});

    /** Redacted config_override from thread metadata (fetched on open). */
    private readonly threadOverride = signal<Record<string, unknown>>({});
    /** The session's resolved toolset — the agent's own answer where there is
     *  one. null = not fetched yet, older orchestrator, or the request failed;
     *  the tools surface then degrades to its static list. Always set BEFORE
     *  prefill/anchor — see loadThread. */
    readonly resolvedToolset = signal<SessionToolGroupsResponse | null>(null);
    /** The categories the answer says are ON — the diff baseline, and the one
     *  definition of "enabled" this pane uses. */
    private readonly resolvedCategories = computed(
        () => this.resolvedToolset()?.categories ?? null,
    );
    readonly loadingThread = signal(false);
    /** The session's currently attached datasource ids (durable selection;
     *  optimistically advanced when the pane dispatches a change). */
    readonly attachedIds = signal<string[]>([]);
    /** The level each attached connector with access levels was bound at
     *  (`metadata.datasource_access`), shown locked: a cloud folder's level
     *  changes only at the next start. */
    readonly attachedAccess = signal<Record<string, string>>({});
    /** The last eligible answer, with the attached ids it was read against;
     *  null while there is none. */
    private readonly eligibleAnswer = signal<{eligible: Datasource[]; attachedIds: string[]} | null>(null);
    /** Eligible datasources shown in the picker: the session's eligible
     *  list, minus unattached rows whose driver refuses a live attach (a
     *  knowledge base, a cloud folder: adding one here would only take
     *  effect at the next start), plus a placeholder per attached id that
     *  fell out of eligibility. The project's memories always show: the row
     *  says who the session is, nobody in particular included. */
    readonly pickerDatasources = computed<Datasource[]>(() => {
        const answer = this.eligibleAnswer();
        if (!answer) return [];
        const {eligible, attachedIds} = answer;
        const shown = eligible.filter(
            (ds) => !this.liveAttachRefused(ds) || attachedIds.includes(ds.id) || isMemoryConnector(ds),
        );
        const visibleIds = new Set(shown.map((ds) => ds.id));
        // A stored attachment that fell out of eligibility is a live
        // fail-closed conflict, not something to silently preserve
        // forever. Render a non-enumerating placeholder so the user
        // can explicitly detach it without leaking its former name or
        // project association.
        const unavailable: Datasource[] = attachedIds
            .filter((id) => !visibleIds.has(id))
            .map((id) => ({
                id,
                name: id,
                description: null,
                type: 'generic',
                connection_url: null,
                cli_hint: null,
                default_branch: null,
                job_id: null,
                created_at: '',
                updated_at: '',
                unavailable: true,
            }));
        return [...shown, ...unavailable];
    });
    readonly loadingDatasources = signal(false);
    readonly datasourceLoadError = signal(false);
    private datasourceProjectIds: string[] = [];
    private datasourceRequestSerial = 0;
    /** Rows whose driver refuses a live attach render frozen at their
     *  current state, with a hint that they change only at the next start
     *  (a knowledge base's bindings rewire on attach; a cloud folder is
     *  mounted at start). */
    readonly lockedDatasourceIds = computed(() =>
        this.pickerDatasources().filter((ds) => this.liveAttachRefused(ds)).map((ds) => ds.id),
    );
    /** Set-at-creation facts the pane shows locked (criterion 7): the
     *  session's Expert and project names, and its frozen resolved config so
     *  locked settings show the values the session really runs with. */
    readonly expertLabel = signal('');
    readonly projectLabel = signal('');
    /** The session's project has personal memory turned off (§4.10). */
    readonly projectPersonalMemoryOff = signal(false);
    readonly personalMemoryOff = computed(
        () => this.projectPersonalMemoryOff() && this.capabilities.personalMemoryAvailable(),
    );
    readonly lockedConfig = signal<Record<string, unknown> | null>(null);
    /** The session's network, fixed at creation; null when the read has none. */
    readonly networkFact = signal<NetworkFact | null>(null);
    /** The memory the session was started with; null = nobody in particular. */
    readonly sessionMemory = signal<WorkMemory | null>(null);
    private labelRequestSerial = 0;
    /** Thread id the pane last prefilled for (re-prefill on session switch). */
    private prefilledThread: string | null = null;
    /** The newest read of the thread's settings; an older answer is dropped. */
    private readSerial = 0;
    /** Counts the batches sent, so a read can tell whether one went out since. */
    private editSerial = 0;
    /** Batches sent and not answered yet. */
    private openUpdates = 0;
    /** A re-read is due as soon as the edit in the way is settled. */
    private rereadAfterEdit = false;
    /** Desired state actually dispatched last — the diff baseline. */
    private lastApplied: Record<string, unknown> | null = null;
    private applyTimer: ReturnType<typeof setTimeout> | null = null;

    /** The session's current effective config: the durable overrides overlaid
     *  with the live signals (which win — they track config.changed acks, so
     *  the sub-groups' "resolved default" is always the running state).
     *
     *  Tool groups are NOT in here any more. They used to ride a synthesised
     *  defaults layer, because a config-shaped fragment was the only way to
     *  tell the tools control which groups were on. The resolved read answers
     *  that directly and answers it better — it sees the runtime injection
     *  layer, the backend capability gate and the grants, none of which any
     *  config layer can express. */
    /** The session's settings as last read. Not the live ones: they move with
     *  a model change, and what the change resets is what was set before it. */
    private readonly startSource = signal<Record<string, unknown> | null>(null);
    private readonly settingsMatrix = signal<Record<string, Record<string, unknown>>>({});
    /** The inference values this pane edits that somebody pinned: the ones
     *  that differ from the model family's own. */
    readonly startingInference = computed<StartingInference | null>(() => {
        const llm = this.startSource()?.['llm'] as Record<string, unknown> | undefined;
        const model = (llm?.['model'] as string | undefined) ?? null;
        if (!llm || !model) return null;
        const pinned: Record<string, unknown> = {};
        const family = resolveMatrixForModel(this.settingsMatrix(), model);
        const temperature = llm['temperature'];
        if (temperature != null && family['temperature'] != null && temperature !== family['temperature']) {
            pinned['temperature'] = temperature;
        }
        const level = llm['reasoning_level'];
        const reasoning = this.modelService.reasoningByModel()[model];
        if (level != null && reasoning && level !== reasoning.default) pinned['reasoning_level'] = level;
        return {model, llm: pinned};
    });

    readonly liveConfig = computed(() => {
        const live: Record<string, unknown> = {
            llm: {
                ...(this.chat.modelName() ? {model: this.chat.modelName()} : {}),
                ...(this.chat.temperature() != null ? {temperature: this.chat.temperature()} : {}),
            },
            interactive: {
                permission_mode: this.chat.permissionMode(),
                narration_mode: this.chat.narrationMode(),
            },
        };
        return deepMergeConfig(this.threadOverride(), live);
    });

    readonly workspaceTier = computed(() =>
        this.chat.workspaceTier()
        ?? (readConfigPath(this.threadOverride(), 'workspace.backend') as string)
        ?? 'virtual',
    );
    readonly isLiteBackend = computed(() =>
        ['virtual', 'none'].includes(this.workspaceTier()),
    );
    /** Whether this session may move to a VM. Fail closed while loading; null
     *  = admin/unrestricted. The PDP key is `vm_workspace`
     *  (src/core/capability_grants.py) — the server-side upgrade gate enforces
     *  the same grant either way. */
    private readonly vmGranted = computed(() => {
        const g = this.capabilities.grants();
        return g === null ? true : g?.['vm_workspace'] === true;
    });

    /**
     * Which tiers this session can move to, and why not when it can't.
     *
     * The ladder is one-way and partial: `virtual → sandbox|vm`, `sandbox → vm`.
     * Downgrade is an explicit non-goal (workspace_tier_upgrade.md §"Non-goals")
     * and `none` reaches a container only where the session declares one
     * (stateless); otherwise it reaches nothing and the row renders static text.
     *
     * Every refusal carries a reason so it renders in the option itself rather
     * than arriving as a rejected click.
     */
    readonly tierReachability = computed<Record<string, TierReachability>>(() => {
        const vm: TierReachability = this.vmGranted() ? 'ok' : 'needsApproval';
        const map: Record<string, TierReachability> = {};
        switch (this.workspaceTier()) {
            case 'virtual':
                map['sandbox'] = 'ok';
                map['vm'] = vm;
                map['none'] = 'downgrade';
                break;
            case 'sandbox':
                map['vm'] = vm;
                map['virtual'] = 'downgrade';
                map['none'] = 'downgrade';
                break;
            case 'vm':
                map['sandbox'] = 'downgrade';
                map['virtual'] = 'downgrade';
                map['none'] = 'downgrade';
                break;
            case 'none':
                // Nothing to seed in place on the pinned lane; a stateless
                // session's container upgrade starts it fresh (C1), and its VM
                // upgrade goes through the lane switch (C2). A pinned none
                // session stays as it is (owner, 2026-10-14).
                if (this.chat.upgradeTargetAvailable('sandbox')) {
                    map['sandbox'] = 'ok';
                    map['vm'] = vm;
                } else if (
                    this.chat.controlTransport('upgrade-to-workspace') === 'rest' &&
                    this.chat.upgradeTargetAvailable('vm')
                ) {
                    map['vm'] = vm;
                }
                break;
            // A tier this build does not know: nothing reachable,
            // so the row falls back to static text.
        }
        // Each move must be one this session can carry: the pinned socket
        // carries VM only (the offer fix); the stateless REST control carries
        // the targets /connection declares (C1: container; C2 adds VM).
        for (const tier of ['sandbox', 'vm'] as const) {
            const state = map[tier];
            if ((state === 'ok' || state === 'needsApproval') && !this.chat.upgradeTargetAvailable(tier)) {
                map[tier] = 'sessionUnsupported';
            }
        }
        return map;
    });

    /** The tier awaiting confirmation; non-null opens the dialog. */
    readonly pendingTier = signal<string | null>(null);
    /** Copy namespace for the open dialog. Only `sandbox`/`vm` are ever
     *  reachable, so only those two have confirmation copy. */
    readonly pendingTierCopy = computed(() =>
        `chat.settingsPane.upgradeConfirm.${this.pendingTier() ?? 'sandbox'}`,
    );

    /** A stateless session's VM upgrade reconnects to a dedicated agent first (C2). */
    readonly vmReconnectNote = computed(
        () => this.pendingTier() === 'vm' && this.chat.executionLane() === 'stateless',
    );

    /** A tier the user picked in the settings row. Re-checked here rather than
     *  trusted: the row is a view, this is the gate. */
    onTierPicked(tier: string): void {
        if (this.tierReachability()[tier] !== 'ok') return;
        if (this.chat.workspaceUpgradeInProgress()) return;
        this.pendingTier.set(tier);
    }

    /** Save this session's run record to the device; the service toasts a failure. */
    downloadRunRecord(): void {
        const threadId = this.chat.threadId();
        if (threadId) void this.runRecords.download('session', threadId);
    }

    confirmUpgrade(): void {
        const tier = this.pendingTier();
        this.pendingTier.set(null);
        if (tier === 'sandbox' || tier === 'vm') this.chat.upgradeWorkspace(tier);
    }

    constructor() {
        // The model picker needs the catalog; the chat page never loads it
        // (the retired popover's host did).
        this.modelService.load();

        effect(() => {
            const threadId = this.chat.threadId();
            if (!this.active() || !threadId) return;
            untracked(() => {
                if (this.prefilledThread !== threadId) {
                    this.prefilledThread = threadId;
                    this.loadThread(threadId);
                } else if (this.lastApplied) {
                    // Opened again. Another client, an edited Expert or a
                    // changed default may have moved the settings since.
                    this.readThread(threadId, true);
                }
            });
        });

        this.destroyRef.onDestroy(() => {
            if (this.applyTimer) clearTimeout(this.applyTimer);
        });
    }

    /** Scroll the model control into view (status-chip entry point). The
     *  Expert section may be collapsed, so open it first and scroll once it
     *  has rendered. */
    scrollToModel(): void {
        this.settings()?.revealModel();
        setTimeout(() => {
            this.paneRoot()?.nativeElement
                .querySelector('app-model-group')
                ?.scrollIntoView({block: 'start', behavior: 'smooth'});
        });
    }

    onSettingsChange(): void {
        if (this.applyTimer) clearTimeout(this.applyTimer);
        this.applyTimer = setTimeout(() => {
            this.applyTimer = null;
            this.applyChanges();
        }, APPLY_DEBOUNCE_MS);
    }

    private loadThread(threadId: string): void {
        this.loadingThread.set(true);
        this.loadingDatasources.set(true);
        this.datasourceLoadError.set(false);
        this.datasourceRequestSerial += 1;
        // EVERY per-thread anchor is dropped here, before the fetch, and the
        // baseline most of all. `lastApplied` used to survive a thread switch:
        // for the whole request window `applyChanges` would diff the NEW
        // session's desired state against the OLD session's baseline and
        // dispatch the difference — into the new session. `threadOverride`
        // had the same shape of bug, feeding liveConfig() the previous
        // thread's durable config while the pane already pointed elsewhere.
        // The window was sub-second until the read grew a pod probe; it is now
        // up to 8s. Clearing the baseline is not merely safer, it is what
        // makes applyChanges' "no baseline ⇒ re-arm, never absorb" guard
        // actually cover a session switch.
        this.lastApplied = null;
        this.threadOverride.set({});
        this.attachedIds.set([]);
        this.attachedAccess.set({});
        this.eligibleAnswer.set(null);
        this.expertLabel.set('');
        this.projectLabel.set('');
        this.projectPersonalMemoryOff.set(false);
        this.lockedConfig.set(null);
        this.startSource.set(null);
        this.networkFact.set(null);
        this.sessionMemory.set(null);
        // Honest "unknown" while loading: the tools surface degrades to its
        // static list until the server answers, so nothing is shown as
        // measured that has not been measured.
        this.resolvedToolset.set(null);
        this.readThread(threadId, false);
    }

    /**
     * Read the session's settings and show them.
     *
     * `again` is a re-read for a session already on screen: the old values
     * stay until the answer is there, and a failed one leaves them. It never
     * lands on an unsaved edit. The answer would clear the edit's pin, and a
     * baseline moved under it would either absorb the edit or send settings
     * the user never touched. So the edit is saved first, against the baseline
     * it was made on, and then everything is read once more.
     */
    private readThread(threadId: string, again: boolean): void {
        const read = ++this.readSerial;
        const edits = this.editSerial;
        this.rereadAfterEdit = false;
        // forkJoin, NOT two independent subscribes: the tool-group answer must
        // land BEFORE prefillFromConfig and BEFORE the lastApplied anchor. If
        // it arrived after, liveConfig() would shift under a stale baseline and
        // the next change would dispatch a config.update disabling three tool
        // groups that the user never touched. Both observables are
        // catchError → of(null) in ApiService, so neither can starve the join.
        forkJoin({
            thread: this.api.getPersistentThread(threadId),
            toolGroups: this.api.getSessionToolGroups(threadId),
        }).subscribe(({thread, toolGroups}) => {
            // prefilledThread is claimed synchronously before the fetch, so a
            // late response for a superseded thread would clobber the pane the
            // user is actually looking at.
            if (this.chat.threadId() !== threadId || read !== this.readSerial) return;
            if (again) {
                if (!thread) return;
                // An answer from before an edit went out may not show it yet.
                if (edits !== this.editSerial || this.openUpdates > 0 || this.hasUnsavedEdit()) {
                    this.rereadAfterEdit = true;
                    if (this.openUpdates === 0) this.onSettingsChange();
                    return;
                }
            }
            this.loadingThread.set(false);
            if (toolGroups || !again) this.resolvedToolset.set(toolGroups);
            this.networkFact.set(networkFactOf(thread));
            this.sessionMemory.set((thread?.['memory'] as WorkMemory | null | undefined) ?? null);
            const metadata = (thread?.['metadata'] ?? {}) as Record<string, unknown>;
            const override = (metadata['config_override'] ?? {}) as Record<string, unknown>;
            this.threadOverride.set(override);
            if (this.chat.workspaceTier() === null) {
                const tier = readConfigPath(override, 'workspace.backend') as string | null;
                if (tier) this.chat.workspaceTier.set(tier);
            }
            if (again && this.chat.controlTransport('config.update') === 'rest') {
                // No agent runs between turns to announce a change made
                // elsewhere, and the live values win over the stored ones.
                const model = readConfigPath(override, 'llm.model');
                if (typeof model === 'string' && model) this.chat.modelName.set(model);
                const temperature = readConfigPath(override, 'llm.temperature');
                if (typeof temperature === 'number') this.chat.temperature.set(temperature);
            }

            const ids = ((metadata['datasource_ids'] ?? []) as string[]).map(String);
            this.attachedIds.set(ids);
            this.attachedAccess.set(datasourceAccessOf(metadata['datasource_access']));

            // Prefill the sub-groups' baselines from the effective config
            // (this also clears any pins made while the fetch was in flight —
            // the datasource picker gets the same reset), then anchor the diff
            // baseline to the CONFIG-ONLY state — never to getOverrides(),
            // which would silently absorb a pending pin.
            this.settings()?.prefillFromConfig(this.liveConfig(), {quiet: again});
            // Tool groups anchor to the AGENT's answer, not to the config: the
            // config says what was asked for and the answer says what is held,
            // and on a real session those differed by 28 names.
            const categories = this.resolvedCategories();
            if (categories) this.settings()?.prefillFromResolvedToolset(categories);
            this.settings()?.resetDatasourceSelection();
            this.lastApplied = this.desiredState({});

            // Eligible list is loaded separately so a failed context read is a
            // visible retry state, never a believable empty picker. Attached
            // ids missing from the picker remain preserved invisibly in every
            // dispatched set — see canonicalDatasourceIds. Unattached kb
            // entries are hidden: knowledge bindings don't rewire live (v1).
            const projectIds = ((thread?.['project_ids'] ?? []) as string[]).map(String);
            this.datasourceProjectIds = projectIds;
            // The model picker lists what this user may use in the session's projects.
            this.modelService.load(projectIds);
            this.loadEligibleDatasources(threadId, ids, projectIds, again);
            this.loadLockedFacts(threadId, thread, metadata, projectIds, again);
        });
    }

    /** Whether a control holds a value that was not sent yet. A live value
     *  that moved by itself (an ack, the model's name arriving late) is no
     *  edit: what counts is what a pin changes. */
    private hasUnsavedEdit(): boolean {
        const previous = this.lastApplied;
        if (!previous) return false;
        const desired = this.currentDesiredState();
        const unpinned = this.desiredState({});
        return Object.keys(desired).some((path) => {
            if (desired[path] === previous[path]) return false;
            return path === 'datasource_ids' || path.startsWith(TOOL_ADDITIONS_PREFIX)
                || desired[path] !== unpinned[path];
        });
    }

    /** The edit a re-read waited for is through (or came to nothing). */
    private rereadIfWaiting(): void {
        const threadId = this.chat.threadId();
        if (!this.rereadAfterEdit || this.openUpdates > 0 || !threadId) return;
        this.rereadAfterEdit = false;
        if (this.active() && this.prefilledThread === threadId) this.readThread(threadId, true);
    }

    /** Names and frozen values for the locked rows. Display only: none of it
     *  reaches the diff baseline, so a slow or failed read changes nothing
     *  but what the locked rows can say. */
    private loadLockedFacts(
        threadId: string,
        thread: Record<string, unknown> | null,
        metadata: Record<string, unknown>,
        projectIds: string[],
        again: boolean,
    ): void {
        const serial = ++this.labelRequestSerial;
        const current = () => serial === this.labelRequestSerial && this.chat.threadId() === threadId;
        const expertId = (metadata['expert_id'] as string | undefined)
            ?? (metadata['expert_based_on'] as string | undefined)
            ?? (thread?.['config_name'] as string | undefined)
            ?? null;
        if (expertId) {
            if (!again) this.expertLabel.set(expertId);
            this.api.getExperts(undefined, {showAll: true}).subscribe((experts) => {
                if (!current()) return;
                const match = experts.find((e) => e.id === expertId || e.name === expertId);
                if (match) this.expertLabel.set(match.display_name);
            });
        }
        // `project_ids` is the session's authorized project scope (the
        // `project_id` column, or a legacy multi-project session's list).
        const projectId = projectIds[0] ?? (thread?.['project_id'] as string | undefined) ?? null;
        if (projectId) {
            this.api.getProject(projectId).subscribe((project) => {
                if (current() && project) {
                    this.projectLabel.set(this.projectNameOf(project.name, project.id));
                    this.projectPersonalMemoryOff.set(project.personal_memory_enabled === false);
                }
            });
        }
        this.api.getThreadResolvedConfig(threadId).subscribe((config) => {
            if (current() && (config || !again)) this.lockedConfig.set(config);
            if (current()) {
                this.startSource.set(deepMergeConfig(
                    config ?? {}, (metadata['config_override'] ?? {}) as Record<string, unknown>,
                ));
            }
        });
        // The families' own values, which tell a pinned value from a default.
        if (!Object.keys(this.settingsMatrix()).length) {
            this.api.getExpertDetail('session_base').subscribe((base) =>
                this.settingsMatrix.set(base?.settings_matrix ?? {}));
        }
    }

    retryDatasourceLoad(): void {
        const threadId = this.chat.threadId();
        if (!threadId) return;
        this.loadEligibleDatasources(threadId, this.attachedIds(), this.datasourceProjectIds);
    }

    private loadEligibleDatasources(
        threadId: string,
        attachedIds: string[],
        projectIds: string[],
        again = false,
    ): void {
        const serial = ++this.datasourceRequestSerial;
        // A re-read keeps the list that is shown, unless there is none.
        if (!again || !this.eligibleAnswer()) this.loadingDatasources.set(true);
        this.datasourceLoadError.set(false);
        // Which rows refuse a live attach is the matrix's answer.
        this.connectorDrivers.load();
        this.api.getEligibleDatasources(projectIds, 'session').subscribe({
            next: (eligible) => {
                if (serial !== this.datasourceRequestSerial || this.chat.threadId() !== threadId) return;
                this.eligibleAnswer.set({eligible, attachedIds});
                this.loadingDatasources.set(false);
            },
            error: () => {
                if (serial !== this.datasourceRequestSerial || this.chat.threadId() !== threadId) return;
                this.eligibleAnswer.set(null);
                this.datasourceLoadError.set(true);
                this.loadingDatasources.set(false);
            },
        });
    }

    /** Whether a row's driver refuses a live attach: the matrix's
     *  `live_attach: false`, or, until it loads, the built-in copy. A
     *  placeholder for an attachment that fell out of eligibility is never
     *  frozen: it must stay detachable. */
    private liveAttachRefused(ds: Datasource): boolean {
        if (ds.unavailable) return false;
        const driver = this.connectorDrivers.forType(ds.type);
        return driver ? driver.live_attach === false : LIVE_ATTACH_REFUSED_TYPES.has(ds.type);
    }

    /** The full desired selection: the picker's checked set plus attached ids
     *  the picker doesn't show (kb hidden entries, revoked-visibility rows,
     *  eligible-fetch failures) or that a lite tier leaves out — those must
     *  survive every dispatch, or an unrelated toggle would silently detach
     *  them. Sorted for stable comparison. */
    private canonicalDatasourceIds(): string[] {
        const groupIds = this.settings()?.getSelectedDatasourceIds() ?? [];
        const pickerIds = new Set(this.pickerDatasources().map((ds) => ds.id));
        const hidden = this.attachedIds().filter((id) => !pickerIds.has(id));
        // An unavailable placeholder stays detachable by an explicit uncheck.
        const tierHidden = tierHiddenAttachedIds(
            this.pickerDatasources().filter((ds) => !ds.unavailable),
            this.attachedIds(),
            this.isLiteBackend(),
            this.connectorDrivers.drivers(),
            this.workspaceTier(),
        );
        return [...new Set([...groupIds, ...hidden, ...tierHidden])].sort();
    }

    /** Flatten the pane's tracked surface into path → value. Tool groups
     *  normalize to booleans so list-content differences never masquerade as
     *  changes; dispatch re-expands them through the vocabulary mirror. */
    private currentDesiredState(): Record<string, unknown> {
        return this.desiredState(this.settings()?.getOverrides() ?? {});
    }

    private desiredState(overrides: Record<string, unknown>): Record<string, unknown> {
        const config = this.liveConfig();
        const state: Record<string, unknown> = {};
        for (const path of TRACKED_LLM_PATHS) {
            state[path] = readConfigPath(overrides, path) ?? readConfigPath(config, path);
        }
        state['interactive.permission_mode'] =
            readConfigPath(overrides, 'interactive.permission_mode')
            ?? readConfigPath(config, 'interactive.permission_mode');
        state['interactive.narration_mode'] =
            readConfigPath(overrides, 'interactive.narration_mode')
            ?? readConfigPath(config, 'interactive.narration_mode');
        // Every category the server answered for, not a hand-picked four. A
        // pinned value normalises to a boolean so a policy spelling (`true`,
        // `{only: [...]}`, a name list) never masquerades as a change; the
        // unpinned value comes from the resolved answer, which is the only
        // thing that knows whether the agent actually holds the category.
        const categories = this.resolvedCategories();
        if (categories) {
            const on = enabledCategoryKeys(categories);
            for (const key of Object.keys(categories)) {
                const pinned = readConfigPath(overrides, `tools.${key}`);
                state[`tools.${key}`] =
                    pinned !== null && pinned !== undefined
                        ? !(Array.isArray(pinned) && pinned.length === 0) && pinned !== false
                        : on.has(key);
            }
            // A LOCKED-ON category is on before the click and on after it, so
            // the boolean above cannot carry "add the tools config may still
            // grant here" — the request is structurally invisible to a diff
            // over switch positions. It gets its own tracked path, holding the
            // requested enumeration, which means the ordinary diff dispatches
            // it exactly once and the debounce, the `!previous ⇒ re-arm` guard
            // and the thread-switch reset all apply to it unchanged. Empty for
            // every session that never uses the affordance, so the baseline is
            // stable.
            const additions = this.settings()?.getToolAdditions() ?? {};
            for (const key of Object.keys(categories)) {
                state[`${TOOL_ADDITIONS_PREFIX}${key}`] = (additions[key] ?? []).join(',');
            }
        }
        // The delegation concurrency knob rides beside the Delegation row and
        // is the only non-tools key the tools group writes (besides the gate,
        // which is derived at dispatch from the row's own switch position).
        // A session reads its OWN cap, `delegation.session_max_concurrent`
        // (parallel_subagents.md §6.4, D2): a session allowed to fan out
        // ignores `max_concurrent`, so writing that key asked for 2 and got 6.
        // Unset stays null — the pane never writes the inherited value.
        state[SESSION_DELEGATION_CAP.path] =
            readConfigPath(overrides, SESSION_DELEGATION_CAP.path)
            ?? readConfigPath(config, SESSION_DELEGATION_CAP.path)
            ?? null;
        // Canonical joined form so the diff is a plain string compare. The
        // picker's untouched default IS the attached set, so this holds the
        // baseline value until the user actually toggles a datasource.
        state['datasource_ids'] = this.canonicalDatasourceIds().join(',');
        return state;
    }

    private applyChanges(): void {
        if (!this.chat.isConnected()) return;
        const previous = this.lastApplied;
        if (!previous) {
            // Baseline not anchored yet (thread fetch in flight) — retry
            // instead of absorbing the edit into the baseline.
            this.onSettingsChange();
            return;
        }
        const overrides = this.settings()?.getOverrides() ?? {};
        const desired = this.desiredState(overrides);

        const fragment: Record<string, unknown> = {};
        const llm: Record<string, unknown> = {};
        const tools: Record<string, unknown> = {};

        // Only a pick is sent, never a value that moved by itself. With a new
        // model the server applies that model's own settings, except for what
        // the same update names, so the pins that stay go along with it.
        const modelPick = readConfigPath(overrides, 'llm.model');
        const modelChanges = modelPick != null && modelPick !== previous['llm.model'];
        if (modelChanges) Object.assign(llm, this.settings()?.standingInference());
        for (const path of TRACKED_LLM_PATHS) {
            const pick = readConfigPath(overrides, path);
            if (pick != null && (modelChanges || pick !== previous[path])) llm[path.split('.')[1]] = pick;
        }
        if (modelChanges) {
            // What was not named is the new model's now: setting the old value
            // again (Undo) is a change.
            for (const path of TRACKED_LLM_PATHS) {
                if (!(path.split('.')[1] in llm)) desired[path] = null;
            }
        }
        const categories = this.resolvedCategories();
        if (categories) {
            const unsettable = new Set(
                Object.keys(categories).filter((key) => categories[key].settable === false),
            );
            // Symmetric, and that is the guarantee: an unsettable category is
            // never emitted in either direction, so "a locked category cannot
            // be switched off" holds here by construction rather than by a
            // downstream pass that strips an off-write someone else built.
            Object.assign(tools, toolsFragment(Object.keys(categories), {
                disabled: new Set(
                    Object.keys(categories).filter((key) => !desired[`tools.${key}`]),
                ),
                baselineOn: new Set(
                    Object.keys(categories).filter((key) => !!previous[`tools.${key}`]),
                ),
                unsettable,
                enumerateOnly: this.resolvedToolset()?.enumerate_only ?? null,
            }));
            // ...and the other direction, which the diff above cannot see: a
            // locked-ON category may still GAIN the tools config grants. This
            // channel can only ever write an enumeration — there is no shape of
            // `desired`/`previous` that makes it emit `[]` — which is what lets
            // the affordance exist without reopening the off half.
            for (const key of Object.keys(categories)) {
                const path = `${TOOL_ADDITIONS_PREFIX}${key}`;
                const requested = desired[path] as string;
                if (requested && requested !== previous[path]) {
                    tools[key] = {only: requested.split(',')};
                }
            }
        }
        if (Object.keys(llm).length) fragment['llm'] = llm;
        if (Object.keys(tools).length) fragment['tools'] = tools;
        // The Delegation row is ONE switch over TWO config facts: the names
        // in `tools.delegation` (membership) and `delegation.enabled` (the
        // explicit-grant gate the factory checks). The tools group already
        // emits both from getOverrides(); this pane used to forward only the
        // names, so a ticked box produced five tools the agent refused to
        // bind. The gate follows the membership decision made just above.
        if ('delegation' in tools) {
            fragment['delegation'] = {enabled: !!desired['tools.delegation']};
        }
        // Only a value the orchestrator accepts (a whole number from 1 to
        // 20) is ever sent; the tools group withholds anything else already.
        const sessionCap = sessionDelegationCapValue(desired[SESSION_DELEGATION_CAP.path]);
        if (
            desired[SESSION_DELEGATION_CAP.path] !== previous[SESSION_DELEGATION_CAP.path]
            && sessionCap !== null
        ) {
            fragment['delegation'] = {
                ...((fragment['delegation'] as Record<string, unknown>) ?? {}),
                session_max_concurrent: sessionCap,
            };
        }

        // Permission + narration ride their dedicated verbs — they broadcast
        // mode.changed/narration.changed and persist server-side; duplicating
        // them through config.update would double-apply.
        const pm = desired['interactive.permission_mode'];
        if (pm !== previous['interactive.permission_mode'] && typeof pm === 'string') {
            this.chat.setMode(pm as PermissionMode);
            this.editSerial += 1;
        }
        const nm = desired['interactive.narration_mode'];
        if (nm !== previous['interactive.narration_mode'] && typeof nm === 'string') {
            this.chat.setNarrationMode(nm as NarrationMode);
            this.editSerial += 1;
        }

        // Datasources ride the same coalesced frame as a sibling key — the
        // desired FULL selection (never a delta; matches create semantics).
        let datasourceIds: string[] | undefined;
        const dsDesired = desired['datasource_ids'] as string;
        if (dsDesired !== previous['datasource_ids']) {
            datasourceIds = dsDesired === '' ? [] : dsDesired.split(',');
        }

        // Speculative apply, authoritative settle (the Replicache shape):
        // the baseline and the attached-ids mirror advance NOW so a second
        // edit during the round trip diffs against what was asked for, and
        // the outcome either confirms that or rolls it back. The old code
        // advanced the baseline and never looked again, which is how a
        // queue-served session showed values it never took.
        const previousAttached = this.attachedIds();
        const threadId = this.chat.threadId();
        let outcome: Promise<ConfigUpdateOutcome> | null = null;
        if (datasourceIds !== undefined) {
            outcome = this.chat.updateConfig(fragment, datasourceIds);
            this.attachedIds.set(datasourceIds);
        } else if (Object.keys(fragment).length) {
            outcome = this.chat.updateConfig(fragment);
        }
        this.lastApplied = desired;
        if (outcome && threadId) {
            this.editSerial += 1;
            this.openUpdates += 1;
            void outcome.then((result) => {
                this.openUpdates -= 1;
                this.settleConfigUpdate(result, threadId, previous, previousAttached);
                this.rereadIfWaiting();
            });
        } else {
            this.rereadIfWaiting();
        }
    }

    /** Confirm or revert one dispatched batch once the session has answered.
     *
     *  Rejected (or unanswered) edits are rolled back to the state the diff
     *  was taken against — baseline, attached-ids mirror AND the sub-groups'
     *  pins, re-prefilled from the effective config so the controls show what
     *  is actually in effect. A REST-confirmed edit folds the accepted
     *  fragment into the durable overlay: there is no `config.changed` ack to
     *  move the live signals for it, and the next pane open would otherwise
     *  read stale thread metadata until the claim lands. */
    private settleConfigUpdate(
        outcome: ConfigUpdateOutcome,
        threadId: string,
        previous: Record<string, unknown>,
        previousAttached: string[],
    ): void {
        // A late answer for a session the pane has already left must not
        // touch the pane now showing another session.
        if (this.chat.threadId() !== threadId || this.prefilledThread !== threadId) return;
        if (outcome.ok) {
            if (outcome.transport === 'rest' && Object.keys(outcome.applied).length) {
                this.threadOverride.update((current) =>
                    deepMergeConfig(current, outcome.applied),
                );
            } else if (outcome.transport === 'websocket') {
                // The socket ack moves the live signals, but the session cap
                // has none: fold the confirmed value in, or an emptied field
                // would read "inherited" over a session that holds the value.
                const cap = sessionDelegationCapValue(
                    readConfigPath(outcome.applied, SESSION_DELEGATION_CAP.path),
                );
                if (cap !== null) {
                    this.threadOverride.update((current) =>
                        deepMergeConfig(current, {delegation: {session_max_concurrent: cap}}),
                    );
                }
            }
            return;
        }
        this.attachedIds.set(previousAttached);
        this.settings()?.prefillFromConfig(this.liveConfig());
        const categories = this.resolvedCategories();
        if (categories) this.settings()?.prefillFromResolvedToolset(categories);
        this.settings()?.resetDatasourceSelection();
        // Re-anchor to the config-only state (as loadThread does) rather than
        // to `previous`: a concurrent ack may have moved the live signals in
        // between, and the sub-groups were just reset to exactly this.
        this.lastApplied = this.desiredState({});
        void previous;
    }
}
