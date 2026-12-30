import {
  ChangeDetectionStrategy,
  Component,
  ElementRef,
  Injector,
  OnInit,
  afterNextRender,
  computed,
  inject,
  signal,
  viewChild,
} from '@angular/core';
import {ProjectNamePipe, injectProjectName} from '../../core/pipes/project-name.pipe';
import {ActivatedRoute, Router, RouterLink} from '@angular/router';
import {DatePipe} from '@angular/common';
import {FormsModule} from '@angular/forms';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {catchError, map, of} from 'rxjs';

import {AppButtonComponent} from '../../ui/button';
import {AppIconComponent} from '../../ui/icon';
import {AppIconButtonComponent} from '../../ui/icon-button';
import {AppInputComponent} from '../../ui/input';
import {AppMenuComponent, AppMenuItemComponent, AppMenuTriggerDirective} from '../../ui/menu';
import {AppSelectComponent} from '../../ui/select';
import {AppSwitchComponent} from '../../ui/switch';
import {AppTextareaComponent} from '../../ui/textarea';
import {AppTooltipDirective} from '../../ui/tooltip';
import {AppBadgeComponent} from '../../ui/badge';
import {AppSpinnerComponent} from '../../ui/spinner';
import {SidebarToggleComponent} from '../../shell/sidebar-toggle/sidebar-toggle.component';

interface SelectOption {
  value: string;
  label: string;
}

import {ApiService} from '../../core/services/api.service';
import {CapabilitiesService} from '../../core/services/capabilities.service';
import {UserService} from '../../core/services/user.service';
import {LiveTalkService} from '../../core/services/live-talk.service';
import {ViewModeService} from '../../core/services/view-mode.service';
import {ViewportService} from '../../core/services/viewport.service';
import {
  Automation,
  AutomationsService,
  CreateAutomationRequest,
  VoiceIfNone,
} from '../../core/services/automations.service';
import {WorkspacePreview} from '../../core/models/workspace.model';
import {WorkspaceChoice, WorkspaceBinding} from '../../core/models/workspace-template.model';
import {WorkspacePickerComponent} from '../agent-settings/workspace-picker.component';
import {DatasourcesGroupComponent} from '../agent-settings/datasources-group.component';
import {choiceRequestFields} from '../workspaces/workspace-template-utils';
import {
  Expert,
  ExpertDetail,
  Project,
  EligibleDatasource,
  NetworkDefaults,
  NetworkTier,
  ProjectMemberRole,
} from '../../core/models/api.model';
import {projectRoles} from '../../core/util/job-control';
import {focusRefused} from '../../core/util/focus-refused';
import {uuidParam} from '../../core/util/uuid-param';
import {Voice} from '../../core/models/voice.model';
import {VoiceTextFieldComponent} from '../voice-pipelines/voice-text-field.component';
import {CronPreviewComponent} from './cron-preview.component';
import {EscapeHatchPanelComponent} from './escape-hatch-panel.component';

type CronPreset =
  | 'every_day'
  | 'every_weekday'
  | 'every_monday'
  | 'every_month_first'
  | 'every_hour'
  | 'custom';

interface EditorState {
  mode: 'create' | 'edit';
  /** Shown, not changed: fields disabled, no Save (`mayEditAutomation`). */
  readOnly: boolean;
  triggerType: 'cron' | 'live' | 'manual';
  original: Automation | null;
  model: string;
  connectorsChanged: boolean;
  useDefaultConnectors: boolean;
  workspaceChanged: boolean;
  connectorIds: string[];
  connectorAliases: Record<string, string>;
  primaryConnectorId: string;
  workspaceChoice: WorkspaceChoice;
  /** A live automation's voice: '' for none, a stored one's id, or
   *  `INLINE_VOICE` for one written into the automation. */
  voice: string;
  voicePrompt: string;
  /** The Network select's value; null is the default. */
  networkTier: NetworkTier | null;
  /** The automation's own network when the editor opened (null: none, or a
   *  new automation). A save sends `network_tier` only when the select moved
   *  off it, so an unrelated edit neither re-checks nor drops it. */
  storedNetworkTier: NetworkTier | null;
  id: string | null;
  name: string;
  description: string;
  preset: CronPreset;
  time: string; // HH:MM (24h) for non-custom presets
  customCron: string;
  timezone: string;
  expert: string;
  prompt: string;
  enabled: boolean;
  autonomy: Automation['autonomy'];
  priority: number;
  maxFiresPerDay: number;
  catchupWindowHours: number;
  projectId: string | null;
  showAdvanced: boolean;
}

type RecommendedBackend = NonNullable<ExpertDetail['workspace_preference']>['backend'];

const SOFT_CAP = 20;
const INLINE_VOICE = 'inline';

/** What the server's word on the texts for the voice depends on. */
function voicePart({expert, primaryConnectorId, voice, voicePrompt}: EditorState): string {
  return JSON.stringify([expert, primaryConnectorId, voice, voicePrompt]);
}

/**
 * Whether the caller may change an automation: Save, Run now, Delete and the
 * enable switch. The server's rule (`_resolve_automation_or_404` with
 * `min_project_role="editor"`): its owner, an editor or owner of its
 * project, or an admin. `caller.admin` is an admin the server treats as one,
 * that is on "All data"; on "Only my data" it answers an admin as a member.
 *
 * This only keeps controls that would answer 403 off the page; the server
 * decides. Unlike the Jobs list (`mayChangeJob`), what it cannot tell is
 * read-only, the safer side: no user yet, or a project missing from the
 * caller's active projects (archived, or not loaded). A project-less
 * automation can be read only by its owner or an admin, so whoever sees one
 * may change it.
 */
export function mayEditAutomation(
  automation: Pick<Automation, 'project_id' | 'officer'> & {owner_id?: string | null},
  caller: {id: string; admin: boolean} | null,
  roleInProject: (projectId: string) => ProjectMemberRole | null | undefined,
): boolean {
  if (!caller) return false;
  if (caller.admin) return true;
  if (automation.officer && automation.project_id) return roleInProject(automation.project_id) === 'owner';
  if (automation.owner_id && automation.owner_id === caller.id) return true;
  if (!automation.project_id) return true;
  const role = roleInProject(automation.project_id);
  return role === 'owner' || role === 'editor';
}

@Component({
  selector: 'app-automations-page',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    ProjectNamePipe,
    DatePipe,
    FormsModule,
    RouterLink,
    TranslocoPipe,
    AppButtonComponent,
    AppIconComponent,
    AppIconButtonComponent,
    AppInputComponent,
    AppMenuComponent,
    AppMenuItemComponent,
    AppMenuTriggerDirective,
    AppSelectComponent,
    AppSwitchComponent,
    AppTextareaComponent,
    AppTooltipDirective,
    AppBadgeComponent,
    AppSpinnerComponent,
    SidebarToggleComponent,
    CronPreviewComponent,
    EscapeHatchPanelComponent,
    WorkspacePickerComponent,
    DatasourcesGroupComponent,
    VoiceTextFieldComponent,
  ],
  templateUrl: './automations-page.component.html',
  styleUrl: './automations-page.component.scss',
})
export class AutomationsPageComponent implements OnInit {
  private readonly service = inject(AutomationsService);
  private readonly api = inject(ApiService);
  readonly capabilities = inject(CapabilitiesService);
  private readonly route = inject(ActivatedRoute);
  private readonly router = inject(Router);
  private readonly transloco = inject(TranslocoService);
  private readonly projectNameOf = injectProjectName();
  private readonly users = inject(UserService);
  private readonly viewMode = inject(ViewModeService);
  readonly liveTalk = inject(LiveTalkService);
  protected readonly viewport = inject(ViewportService);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef, {optional: true});
  private readonly injector = inject(Injector);

  readonly automations = this.service.automations;
  readonly isLoading = this.service.isLoading;
  readonly experts = signal<Expert[]>([]);
  readonly errorMessage = signal<string | null>(null);
  readonly editor = signal<EditorState | null>(null);
  readonly connectors = signal<EligibleDatasource[]>([]);
  readonly connectorsLoading = signal(false);
  readonly connectorsError = signal(false);
  readonly connectorContext = signal('');
  private connectorRequest = 0;
  private editorGeneration = 0;
  /** The Network default and choices without a project (the installation's),
   *  from the job form's preview. With a project the picker reads that
   *  project's own, so this stays unused there. */
  readonly networkPreview = signal<NetworkDefaults | null>(null);
  /** The installation's default workspace, from the same preview. */
  readonly workspacePreview = signal<WorkspacePreview | null>(null);
  private networkPreviewFor = -1;
  readonly workspacePicker = viewChild(WorkspacePickerComponent);
  readonly livePicker = viewChild<DatasourcesGroupComponent>('livePicker');
  readonly additionalPicker = viewChild<DatasourcesGroupComponent>('additionalPicker');
  readonly liveConnectors = computed(() => this.connectors().filter((c) => c.type === 'gpt_live_sip'));
  readonly additionalConnectors = computed(() => this.connectors().filter((c) => c.type !== 'gpt_live_sip'));
  readonly selectedLiveConnectors = computed(() => {
    const selected = new Set(this.editor()?.connectorIds ?? []);
    return this.liveConnectors().filter((c) => selected.has(c.id));
  });

  /** The voices the person may use: null until they are read, once a live
   *  automation is open. */
  readonly voices = signal<Voice[] | 'failed' | null>(null);
  private voicesLoading = false;
  readonly voiceErrors = signal<Partial<Record<'voice' | 'voice_prompt', string>>>({});
  /** The server's answer, with the expert and the line it was given for. */
  private readonly savedVoiceIfNone = signal<{expert: string; line: string; answer: VoiceIfNone} | null>(null);
  /** Who would speak without a choice. Null when the form no longer shows the
   *  expert and the line the server answered for: nobody guesses then. */
  readonly voiceIfNone = computed(() => {
    const editor = this.editor();
    const saved = this.savedVoiceIfNone();
    if (!editor || !saved || saved.expert !== editor.expert || saved.line !== editor.primaryConnectorId) return null;
    const {name, model, problem} = saved.answer;
    return {name: name && (model && model !== name ? `${name} · ${model}` : name), problem};
  });
  /** What the server says of the texts for the voice, with the form it said it of. */
  private readonly savedWarnings = signal<{form: string; texts: string[]; justSaved: boolean} | null>(null);
  readonly voiceWarnings = computed(() => {
    const [saved, editor] = [this.savedWarnings(), this.editor()];
    return saved && editor && saved.form === voicePart(editor) ? saved.texts : [];
  });
  /** The form stays open after a save the server warned of. */
  readonly savedWithWarnings = computed(() => this.voiceWarnings().length > 0 && !!this.savedWarnings()?.justSaved);
  readonly voiceOptions = computed<SelectOption[]>(() => {
    const voices = this.voices();
    const options = Array.isArray(voices) ? voices.map((voice) => ({value: voice.id, label: voice.display_name})) : [];
    const chosen = this.editor()?.voice;
    // A select whose value is not among its options renders blank.
    if (!chosen || options.some((option) => option.value === chosen)) return options;
    const label = chosen === INLINE_VOICE ? this.transloco.translate('automations.editor.voiceInline')
      : Array.isArray(voices) ? this.transloco.translate('automations.editor.voiceUnavailable')
        : voices ? chosen : '…';
    return [{value: chosen, label}, ...options];
  });

  /** What an expert recommends as its workspace (`spec.workspacePreference`). */
  private readonly expertWorkspace = signal<{expert: string; backend: RecommendedBackend | null} | null>(null);
  /** The recommendation the picker preselects, as New Job does: for a new live
   *  automation only. A stored one keeps what it has. */
  readonly workspaceRecommendation = computed(() => {
    const read = this.expertWorkspace();
    return this.asksRecommendation() && read?.expert === this.editor()?.expert ? read?.backend ?? null : null;
  });
  readonly recommendedBy = computed(() => this.experts().find((e) => e.id === this.editor()?.expert)?.display_name ?? '');
  private readonly asksRecommendation = computed(() => {
    const editor = this.editor();
    return editor?.mode === 'create' && editor.triggerType === 'live';
  });
  /** Whether a talk has to wait for the agent until a workspace has started. */
  readonly workspaceKeepsTalkWaiting = computed(() => {
    const mode = this.editor()?.triggerType === 'live' ? this.workspacePicker()?.effectiveMode?.() : null;
    return mode === 'container' || mode === 'vm';
  });

  private loadExpertWorkspace(): void {
    const expert = this.editor()?.expert;
    if (!expert || !this.asksRecommendation() || this.expertWorkspace()?.expert === expert) return;
    this.api.getExpertDetail(expert, {role: 'worker'}).subscribe((detail) => {
      if (detail && this.editor()?.expert === expert) {
        this.expertWorkspace.set({expert, backend: detail.workspace_preference?.backend ?? null});
      }
    });
  }

  private loadVoices(): void {
    if (this.editor()?.triggerType !== 'live' || this.voicesLoading || Array.isArray(this.voices())) return;
    this.voicesLoading = true;
    this.api.listVoices().pipe(catchError(() => of('failed' as const))).subscribe((voices) => {
      this.voicesLoading = false;
      this.voices.set(voices);
    });
  }

  /** A list's row does not say who would speak, nor whether the texts leave
   *  room for a talk: one read of the automation does. */
  private loadVoiceFacts(automation: Automation): void {
    const editor = this.editor()!;
    const {expert, primaryConnectorId: line} = editor;
    const generation = this.editorGeneration;
    const known = automation.voice_if_none !== undefined;
    const read$ = known ? of(automation) : this.service.get(automation.id);
    read$.pipe(catchError(() => of(null))).subscribe((row) => {
      if (!row || generation !== this.editorGeneration) return;
      const {voice_if_none: answer, voice_warnings: texts} = row;
      if (answer) this.savedVoiceIfNone.set({expert, line, answer});
      if (texts?.length) this.savedWarnings.set({form: voicePart(editor), texts, justSaved: false});
    });
  }

  private loadConnectors(projectId: string | null): void {
    const request = ++this.connectorRequest;
    this.connectorsLoading.set(true);
    this.connectorsError.set(false);
    this.api.getEligibleDatasources(projectId ? [projectId] : [], 'job').subscribe({
      next: (rows) => {
        if (request !== this.connectorRequest) return;
        this.connectors.set(rows);
        this.connectorsLoading.set(false);
        this.dropIneligibleConnectors();
      },
      error: () => {
        if (request !== this.connectorRequest) return;
        this.connectors.set([]);
        this.connectorsLoading.set(false);
        this.connectorsError.set(true);
      },
    });
  }

  retryConnectors(): void {
    const current = this.editor();
    this.loadConnectors(current ? current.projectId : this.projectFilter());
  }

  /** A new automation's project can change under its selection: keep only
   *  the connectors the freshly loaded list still offers. An edit's project
   *  is fixed, so its stored bindings are left alone. */
  private dropIneligibleConnectors(): void {
    const current = this.editor();
    if (current?.mode !== 'create') return;
    const eligible = new Set(this.connectors().map((c) => c.id));
    const kept = current.connectorIds.filter((id) => eligible.has(id));
    if (kept.length !== current.connectorIds.length) this.setConnectorIds(kept);
  }

  onConnectorChange(): void {
    const current = this.editor();
    if (!current) return;
    const ids = [
      ...(this.livePicker()?.getSelectedIds() ?? current.connectorIds.filter((id) => this.liveConnectors().some((c) => c.id === id))),
      ...(this.additionalPicker()?.getSelectedIds() ?? current.connectorIds.filter((id) => this.additionalConnectors().some((c) => c.id === id))),
    ];
    this.setConnectorIds(ids);
  }

  setConnectorIds(ids: string[]): void {
    const current = this.editor();
    if (!current || current.readOnly) return;
    const selected = this.liveConnectors().filter((c) => ids.includes(c.id));
    const primary = selected.some((c) => c.id === current.primaryConnectorId)
      ? current.primaryConnectorId : selected[0]?.id ?? '';
    this.editor.set({...current, connectorsChanged: true, useDefaultConnectors: false, connectorIds: [...new Set(ids)], primaryConnectorId: primary});
  }

  connectorLabel(row: Automation): string {
    const id = row.trigger_connector_id;
    return (
      this.connectors().find((c) => c.id === id)?.name ?? (id ? this.lineNames()[id] : undefined) ?? id ?? ''
    );
  }

  /** The workspace picker reads its own project. Fetch the installation defaults once otherwise. */
  private loadNetworkPreview(): void {
    const current = this.editor();
    if (!current || current.projectId) return;
    const generation = this.editorGeneration;
    if (this.networkPreviewFor === generation) return;
    this.networkPreviewFor = generation;
    this.networkPreview.set(null);
    this.workspacePreview.set(null);
    this.api.previewToolGroups({expert_type: 'worker', project_id: null}).subscribe((preview) => {
      if (generation !== this.editorGeneration) return;
      this.networkPreview.set(preview?.network ?? null);
      this.workspacePreview.set(preview?.workspace ?? null);
    });
  }

  /** The caller's phone lines by id, for list rows whose line is scoped to a
   * project the eligible-connector list was not loaded for. */
  readonly lineNames = signal<Record<string, string>>({});

  private loadLineNames(): void {
    this.api.getDatasources(undefined, 'gpt_live_sip').subscribe((rows) =>
      this.lineNames.set(Object.fromEntries(rows.map((row) => [row.id, row.name]))),
    );
  }

  /** The caller's active projects: the names the editor shows. */
  readonly projects = signal<Project[]>([]);
  /** The projects a new automation can be scoped to — creating one in a
   *  project needs editor or owner (admins pass any membership check). */
  readonly projectChoices = computed(() => {
    const isAdmin = this.users.currentUser()?.is_admin ?? false;
    return this.projects().filter((p) => isAdmin || p.user_role !== 'viewer');
  });
  /** The create editor's project when the choices lack it (a ?project=
   *  prefill the list does not hold): offered anyway, because a select whose
   *  value is not among its options renders blank. */
  readonly unlistedProjectId = computed(() => {
    const id = this.editor()?.projectId;
    return id && !this.projectChoices().some((p) => p.id === id) ? id : null;
  });

  private loadProjects(): void {
    this.api.getProjects(this.users.currentUserId() ?? undefined, ['active'])
      .pipe(catchError(() => of([] as Project[])))
      .subscribe((projects) => {
        this.projects.set(projects);
        this.projectsLoaded = true;
        this.openLinkedWhenReady();
      });
  }

  /** The caller's role per active project, from the list above. */
  private readonly roles = computed(() => projectRoles(this.projects()));
  /** The caller as the server sees it: an admin only on "All data". */
  private readonly caller = computed(() => {
    const user = this.users.currentUser();
    return user ? {id: user.id, admin: !!user.is_admin && this.viewMode.effectiveMode() === 'all'} : null;
  });

  /** Whether this automation offers Save, Run now, Delete and its switch. */
  canChange(row: Automation): boolean {
    return mayEditAutomation(row, this.caller(), (id) => this.roles().get(id));
  }

  // A `?automation=<id>` link (the legion's automation dots) opens that one
  // automation once it, the experts and the caller's projects are in: the
  // editor seeds its expert from the experts, and its read-only decision
  // needs the project role.
  private readonly linked = signal<Automation | null>(null);
  private linkedOpened = false;
  private projectsLoaded = false;
  private expertsLoaded = false;

  /** A project's name, or null when neither the loaded list nor the
   *  ?project= filter knows it (an archived project, say). */
  projectName(id: string): string | null {
    const name = this.projects().find((p) => p.id === id)?.name
      ?? (id === this.projectFilter() ? this.projectFilterName() : null);
    return this.projectNameOf(name, id) ?? null;
  }

  /** Active project filter (from ?project=<uuid>). null when unscoped. */
  readonly projectFilter = signal<string | null>(null);
  /** Human-readable name of the filtered project. null while loading or on access denial. */
  readonly projectFilterName = signal<string | null>(null);

  readonly expertOptions = computed<SelectOption[]>(() =>
    this.experts().map((e) => ({value: e.id, label: e.display_name})),
  );

  readonly presetOptions: SelectOption[] = [
    {value: 'every_day', label: 'every day'},
    {value: 'every_weekday', label: 'every weekday (Mon–Fri)'},
    {value: 'every_monday', label: 'every Monday'},
    {value: 'every_month_first', label: 'first day of the month'},
    {value: 'every_hour', label: 'every hour'},
    {value: 'custom', label: 'custom cron'},
  ];

  readonly autonomyOptions: SelectOption[] = [
    {value: 'full', label: 'full (never pause)'},
    {value: 'review', label: 'review after completion'},
    {value: 'partial', label: 'partial'},
    {value: 'guided', label: 'guided'},
    {value: 'dependent', label: 'dependent'},
  ];

  /** Pre-selected timezones. Falls back to the IANA browser default. */
  readonly timezoneOptions = computed<SelectOption[]>(() => {
    const browserTz = this._defaultTimezone();
    const common = [
      'UTC',
      'Europe/Berlin',
      'Europe/London',
      'America/New_York',
      'America/Los_Angeles',
      'Asia/Tokyo',
      'Australia/Sydney',
    ];
    const all = new Set<string>([browserTz, ...common]);
    return Array.from(all).map((tz) => ({value: tz, label: tz}));
  });

  readonly cronExpr = computed<string>(() => {
    const e = this.editor();
    if (!e) return '';
    return derivePresetCron(e.preset, e.time, e.customCron);
  });

  /** When at or above the soft cap we surface a warning above the list. */
  readonly softCapHit = computed(() => this.automations().length >= SOFT_CAP);

  ngOnInit(): void {
    // URL semantics: /automations?project=<uuid> scopes the page to that
    // project. The header chip surfaces the filter; the New-automation
    // button defaults to creating inside the scoped project; after-save
    // refresh stays scoped via loadByProject.
    //
    // /automations?automation=<uuid> opens that automation, scoped to its
    // project, read-only unless the caller may change it. It wins over
    // ?project=, which would open a create form.
    // Only a UUID reaches the request path; anything else is ignored.
    const params = this.route.snapshot.queryParamMap;
    const linkedId = uuidParam(params.get('automation'));
    const pending = linkedId ? null : params.get('project');
    this.loadConnectors(pending);
    this.loadLineNames();
    this.loadProjects();
    if (linkedId) {
      this.loadLinked(linkedId);
    } else if (pending) {
      this.projectFilter.set(pending);
      this.service.loadByProject(pending);
      // Fetch the project name for the header chip. Null on access denial
      // (we still keep the filter — the API will already have rejected).
      this.api.getProject(pending).subscribe({
        next: (p: Project | null) => this.projectFilterName.set(p?.name ?? null),
        error: () => this.projectFilterName.set(null),
      });
    } else {
      this.service.loadMine();
    }

    // Wait for the experts list before opening the editor on cross-link —
    // otherwise the editor's `expert` field seeds to '' (this.experts() is
    // empty until the API resolves) and save-time validation rejects the
    // row even though the <select> shows the right native default.
    this.api.getExperts().subscribe({
      next: (list) => {
        this.experts.set(list);
        this.expertsLoaded = true;
        if (pending && !this.editor()) {
          this.openEditor(null, pending);
        }
        this.openLinkedWhenReady();
      },
      error: () => {
        this.experts.set([]);
        this.expertsLoaded = true;
        this.openLinkedWhenReady();
      },
    });
  }

  /**
   * Fetch the linked automation (any member of its project may read it) and
   * scope the list to its project; a project-less one is the caller's own,
   * or an admin's look at it, and keeps the caller's list.
   */
  private loadLinked(id: string): void {
    this.service.get(id).subscribe({
      next: (automation) => {
        const projectId = automation.project_id;
        if (projectId) {
          this.projectFilter.set(projectId);
          this.service.loadByProject(projectId);
          this.api.getProject(projectId).subscribe({
            next: (p: Project | null) => this.projectFilterName.set(p?.name ?? null),
            error: () => this.projectFilterName.set(null),
          });
        } else {
          this.service.loadMine();
        }
        this.linked.set(automation);
        this.openLinkedWhenReady();
      },
      error: () => {
        // Deleted, or no longer visible: say so over the caller's own list.
        this.service.loadMine();
        this.errorMessage.set(this.transloco.translate('automations.errors.linkedMissing'));
      },
    });
  }

  private openLinkedWhenReady(): void {
    const automation = this.linked();
    if (!automation || this.linkedOpened || !this.projectsLoaded || !this.expertsLoaded) return;
    this.linkedOpened = true;
    // An editor the user opened meanwhile (New automation) stays.
    if (this.editor()) return;
    this.openEditor(automation, null, {readOnly: !this.canChange(automation)});
  }

  /** Reload the visible list honoring the active project filter. */
  private refreshList(): void {
    const pid = this.projectFilter();
    if (pid) {
      this.service.loadByProject(pid);
    } else {
      this.service.loadMine();
    }
  }

  /** Drop the project filter and reload the list with the caller's full set. */
  clearProjectFilter(): void {
    this.projectFilter.set(null);
    this.projectFilterName.set(null);
    // Replace the URL so the chip doesn't reappear on refresh.
    this.router.navigate(['/automations'], {
      queryParams: {},
      replaceUrl: true,
    });
    this.service.loadMine();
    // An open editor keeps the project it shows; the filter only scoped the list.
    const current = this.editor();
    this.loadConnectors(current ? current.projectId : null);
  }

  /** Open the create editor; honors the active project filter when set. */
  openNewEditor(): void {
    this.openEditor(null, this.projectFilter());
  }

  /** Project name for the filter chip; falls back to a localized placeholder
   *  when getProject() hasn't resolved or access was denied. Called from the
   *  template inside a transloco pipe, so it stays reactive to lang changes
   *  via the pipe's own subscription. */
  projectFilterDisplayName(): string {
    return (
      this.projectFilterName() ??
      this.transloco.translate('automations.list.projectFilter.fallbackName')
    );
  }

  /** Open the editor: a new automation, or one to edit (or, with
   *  `readOnly`, only to show: a list row or a link the caller may not
   *  change, see `canChange`). */
  openEditor(
    automation: Automation | null,
    prefillProjectId: string | null = null,
    opts: {readOnly?: boolean} = {},
  ): void {
    this.errorMessage.set(null);
    this.voiceErrors.set({});
    this.savedVoiceIfNone.set(null);
    this.savedWarnings.set(null);
    this.connectorContext.set(`automation:${++this.editorGeneration}`);
    this.loadConnectors(automation?.project_id ?? prefillProjectId);
    if (automation) {
      const {preset, time} = inferPresetFromCron(automation.cron_expr ?? '');
      this.editor.set({
        mode: 'edit',
        original: automation,
        model: storedModel(automation),
        connectorsChanged: false,
        workspaceChanged: false,
        useDefaultConnectors: !automation.job_shape?.execution,
        readOnly: opts.readOnly ?? false,
        triggerType: automation.trigger_type ?? 'cron',
        connectorIds: Object.values(automation.job_shape?.execution?.connectors ?? {}).map((c) => c.ref.uid),
        connectorAliases: Object.fromEntries(Object.entries(automation.job_shape?.execution?.connectors ?? {}).map(([alias, c]) => [c.ref.uid, alias])),
        primaryConnectorId: automation.trigger_connector_id ?? automation.job_shape?.execution?.connectors?.[automation.job_shape?.primary_connector ?? '']?.ref.uid ?? '',
        workspaceChoice: workspaceChoiceOf(automation.job_shape?.workspace, automation.config_override),
        voice: typeof automation.job_shape?.voice === 'object' ? INLINE_VOICE : automation.job_shape?.voice ?? '',
        voicePrompt: automation.job_shape?.voice_prompt ?? '',
        networkTier: automation.job_shape?.network_tier ?? null,
        storedNetworkTier: automation.job_shape?.network_tier ?? null,
        id: automation.id,
        name: automation.name,
        description: automation.description ?? '',
        preset,
        time,
        customCron: automation.cron_expr ?? '',
        timezone: automation.timezone,
        expert: this._expertSelectionValue(automation),
        prompt: automation.prompt,
        enabled: automation.enabled,
        autonomy: automation.autonomy,
        priority: automation.priority,
        maxFiresPerDay: automation.max_fires_per_day,
        catchupWindowHours: automation.catchup_window_seconds / 3600,
        projectId: automation.project_id,
        showAdvanced: false,
      });
      if (automation.trigger_type === 'live') this.loadVoiceFacts(automation);
    } else {
      this.editor.set({
        mode: 'create',
        original: null,
        model: '',
        connectorsChanged: false,
        workspaceChanged: false,
        useDefaultConnectors: true,
        readOnly: false,
        triggerType: 'cron',
        connectorIds: [],
        connectorAliases: {},
        primaryConnectorId: '',
        workspaceChoice: {kind: 'default'},
        voice: '',
        voicePrompt: '',
        networkTier: null,
        storedNetworkTier: null,
        id: null,
        name: '',
        description: '',
        preset: 'every_day',
        time: '09:00',
        customCron: '',
        timezone: this._defaultTimezone(),
        expert: this.experts().find(e => e.expert_type === 'worker')?.id ?? this.experts()[0]?.id ?? '',
        prompt: '',
        enabled: true,
        autonomy: 'review',
        priority: 5,
        maxFiresPerDay: 100,
        catchupWindowHours: 24,
        projectId: prefillProjectId,
        showAdvanced: false,
      });
    }
    this.loadVoices();
    this.loadNetworkPreview();
  }

  closeEditor(): void {
    this.editor.set(null);
    this.errorMessage.set(null);
  }

  /** Create only (PATCH cannot move an automation): the project decides
   *  which connectors and workspace templates are eligible, so a change
   *  reloads the connectors and drops selections the new project lacks. */
  onProjectChange(projectId: string | null): void {
    const current = this.editor();
    if (!current || current.mode !== 'create' || current.projectId === projectId) return;
    // A fresh picker context: choices made against the old project's rows
    // must not come back checked when those rows do.
    this.connectorContext.set(`automation:${++this.editorGeneration}`);
    this.editor.set({...current, projectId});
    this.loadConnectors(projectId);
    this.loadNetworkPreview();
  }

  updateEditor<K extends keyof EditorState>(field: K, value: EditorState[K]): void {
    const current = this.editor();
    if (!current) return;
    // A read-only editor may still fold its advanced options open.
    if (current.readOnly && field !== 'showAdvanced') return;
    if (field === 'triggerType' && current.mode === 'edit'
      && (current.original?.trigger_type === 'live' || value === 'live' || current.original?.officer_role === 'wake')) return;
    this.editor.set({...current, [field]: value,
      connectorsChanged: current.connectorsChanged || field === 'useDefaultConnectors',
      // A new automation has nothing stored that its default would replace.
      workspaceChanged: field !== 'workspaceChoice' ? current.workspaceChanged
        : current.mode === 'edit' || (value as WorkspaceChoice).kind !== 'default',
    });
    if (field === 'voice') this.voiceErrors.update(({voice_prompt}) => (voice_prompt ? {voice_prompt} : {}));
    if (field === 'voicePrompt') this.voiceErrors.update(({voice}) => (voice ? {voice} : {}));
    if (field === 'triggerType' || field === 'expert') this.loadExpertWorkspace();
    if (field === 'triggerType') {
      this.loadVoices();
      this.loadNetworkPreview();
    }
  }

  saveEditor(): void {
    const e = this.editor();
    if (!e || e.readOnly) return;
    const cron = this.cronExpr();
    if ((e.triggerType === 'cron' && !cron) || !e.name.trim() || !e.expert || !e.prompt.trim()) {
      this.errorMessage.set(this.transloco.translate('automations.editor.requiredMissing'));
      return;
    }
    const expertSelection = this._expertRequestFields(e.expert);
    const body: CreateAutomationRequest = {
      name: e.name.trim(),
      description: e.description.trim() || null,
      expert: expertSelection.expert,
      expert_id: expertSelection.expert_id,
      prompt: e.prompt.trim(),
      autonomy: e.autonomy,
      priority: e.priority,
      enabled: e.enabled,
      max_fires_per_day: e.maxFiresPerDay,
    };
    const live = e.triggerType === 'live';
    if (live && (this.connectorsLoading() || this.connectorsError() || !this.selectedLiveConnectors().some((c) => c.id === e.primaryConnectorId))) {
      this.errorMessage.set(this.transloco.translate('automations.editor.liveConnectorRequired'));
      return;
    }
    if (this.additionalPicker()?.memoryUnfinished?.()) {
      this.errorMessage.set(this.transloco.translate('memoryPick.unfinished'));
      return;
    }
    // A PATCH replaces the entire shape and override. Copy untouched fields,
    // including explicit empty selections and API-authored connector aliases.
    const original = e.original;
    if (live || e.connectorsChanged || e.workspaceChanged) {
      const shape = {...original?.job_shape};
      delete shape.network_tier;
      if (live || e.connectorsChanged) {
        if (!live && e.useDefaultConnectors) {
          delete shape.execution;
        } else {
          const ids = live ? e.connectorIds : e.connectorIds.filter(id => !this.liveConnectors().some(c => c.id === id));
          const bindings = connectorBindings(ids, this.connectors(), e.connectorAliases);
          if (live) body.primary_connector = bindings.aliases[e.primaryConnectorId];
          shape.execution = {connectors: bindings.connectors};
        }
      }
      delete shape.primary_connector;
      if (e.workspaceChanged) {
        delete shape.workspace;
        Object.assign(shape, choiceRequestFields(e.workspaceChoice));
      }
      if (live) {
        if (!e.voice) delete shape.voice;
        else if (e.voice !== INLINE_VOICE) shape.voice = e.voice;
        if (e.voicePrompt.trim()) shape.voice_prompt = e.voicePrompt.trim();
        else delete shape.voice_prompt;
      }
      body.job_shape = shape;
    }
    const model = e.model.trim();
    const config = {...original?.config_override};
    const mailboxes = this.additionalPicker()?.getMailboxes?.();
    if (mailboxes && !this.connectorsLoading() && !this.connectorsError() &&
        JSON.stringify(config['mailboxes'] ?? {}) !== JSON.stringify(mailboxes)) {
      if (Object.keys(mailboxes).length) config['mailboxes'] = mailboxes;
      else delete config['mailboxes'];
      body.config_override = config;
    }
    if (model !== storedModel(original)) {
      const llm = {...config['llm'] as Record<string, unknown>};
      if (model) llm['model'] = model;
      else delete llm['model'];
      if (Object.keys(llm).length) config['llm'] = llm;
      else delete config['llm'];
      body.config_override = config;
    }
    if (e.workspaceChanged && config['workspace']) {
      const workspace = {...config['workspace'] as Record<string, unknown>};
      delete workspace['backend'];
      if (Object.keys(workspace).length) config['workspace'] = workspace;
      else delete config['workspace'];
      body.config_override = config;
    }
    if (e.networkTier !== e.storedNetworkTier) body.network_tier = e.networkTier;
    // On an officer's half this is the officer's memory, for both.
    const memory = this.additionalPicker()?.getMemory?.();
    if (memory !== undefined && (memory?.id ?? null) !== (original?.memory?.id ?? null)) body.memory = memory?.id ?? null;
    if (e.triggerType === 'cron') {
      if (cron.split(/\s+/).length !== 5) {
        this.errorMessage.set(this.transloco.translate('automations.preview.invalid'));
        return;
      }
      body.cron_expr = cron;
      body.timezone = e.timezone;
      body.catchup_window_seconds = Math.max(0, Math.round(e.catchupWindowHours * 3600));
    }
    // On demand: no schedule fields. The server refuses them for such a row.
    if (!original || original.trigger_type !== e.triggerType) body.trigger_type = e.triggerType;
    if (e.mode === 'create') {
      body.project_id = e.projectId;
    }
    this.errorMessage.set(null);
    this.voiceErrors.set({});
    const op$ =
      e.mode === 'create'
        ? this.service.create(body)
        : this.service.update(e.id!, body);
    op$.subscribe({
      next: (saved) => {
        if (saved?.voice_warnings?.length) {
          this.openEditor(saved);
          this.savedWarnings.update((said) => said && {...said, justSaved: true});
          // Save stands below it, on a phone by more than a screen.
          const page = this.host?.nativeElement;
          if (page) afterNextRender({read: () => page.querySelector('.voice-warnings')?.scrollIntoView({block: 'center'})}, {injector: this.injector});
        } else this.closeEditor();
        this.refreshList();
      },
      error: (err) => {
        const refused = voiceRefusal(err);
        if (refused) {
          this.voiceErrors.set({[refused.field]: refused.message});
          focusRefused(this.host, this.injector);
        } else this.errorMessage.set(this._formatError(err));
      },
    });
  }

  toggleEnabled(row: Automation): void {
    if (!this.canChange(row)) return;
    const op$ = row.enabled ? this.service.pause(row.id) : this.service.resume(row.id);
    op$.subscribe({
      error: (err) => this.errorMessage.set(this._formatError(err)),
    });
  }

  runNow(row: Automation): void {
    if (row.trigger_type === 'live' || !this.canChange(row)) return;
    this.service.runNow(row.id).subscribe({
      next: () => this.refreshList(),
      error: (err) => this.errorMessage.set(this._formatError(err)),
    });
  }

  /** Talks to a live automation from this page; the shell shows the talk. */
  call(row: Automation): void {
    if (!this.canChange(row)) return;
    void this.liveTalk.call(row);
  }

  remove(row: Automation): void {
    if (!this.canChange(row)) return;
    const confirmMessage = this.transloco.translate('automations.list.confirmDelete', {
      name: row.name,
    });
    if (!confirm(confirmMessage)) return;
    this.service.delete(row.id).subscribe({
      error: (err) => this.errorMessage.set(this._formatError(err)),
    });
  }

  expertLabel(row: Automation): string {
    const selected = this.experts().find(
      (expert) =>
        expert.id === row.expert_id ||
        expert.id === row.expert ||
        expert.name === row.expert,
    );
    return selected?.display_name ?? row.expert;
  }

  private _expertSelectionValue(automation: Automation): string {
    if (automation.expert_id) return automation.expert_id;
    const selected = this.experts().find(
      (expert) => expert.id === automation.expert || expert.name === automation.expert,
    );
    return selected?.id ?? automation.expert;
  }

  private _expertRequestFields(selectionValue: string): {
    expert: string;
    expert_id: string | null;
  } {
    const selected = this.experts().find((expert) => expert.id === selectionValue);
    if (selected?.storage_kind === 'db') {
      return {expert: 'worker_base', expert_id: selected.id};
    }
    return {
      expert: selected?.name ?? selected?.id ?? selectionValue,
      expert_id: null,
    };
  }

  private _defaultTimezone(): string {
    try {
      return Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC';
    } catch {
      return 'UTC';
    }
  }

  private _formatError(err: unknown): string {
    if (
      err &&
      typeof err === 'object' &&
      'error' in err &&
      err.error &&
      typeof (err as {error: {detail?: unknown}}).error === 'object'
    ) {
      const detail = (err as {error: {detail?: unknown}}).error.detail;
      if (typeof detail === 'string') return detail;
      if (detail && typeof detail === 'object' && 'code' in detail && detail.code === 'live_connector_taken') {
        const holder = detail as {automation_name?: string};
        return this.transloco.translate('automations.errors.liveConnectorTaken', {name: holder.automation_name ?? ''});
      }
    }
    return this.transloco.translate('automations.errors.generic');
  }
}

/** The server's refusal of a live automation's voice, or of the text for it. */
function voiceRefusal(error: unknown): {field: 'voice' | 'voice_prompt'; message: string} | null {
  const detail = (error as {error?: {detail?: {code?: unknown; field?: unknown; message?: unknown}}} | null)?.error?.detail;
  if (detail?.code !== 'voice_refused' || typeof detail.message !== 'string') return null;
  return {field: detail.field === 'voice_prompt' ? 'voice_prompt' : 'voice', message: detail.message};
}

/** Convert the preset picker state into a 5-field cron expression. */
export function derivePresetCron(
  preset: CronPreset,
  time: string,
  custom: string,
): string {
  if (preset === 'custom') return custom.trim();
  const [hh, mm] = time.split(':');
  const h = parseInt(hh ?? '0', 10);
  const m = parseInt(mm ?? '0', 10);
  if (Number.isNaN(h) || Number.isNaN(m)) return '';
  switch (preset) {
    case 'every_day':
      return `${m} ${h} * * *`;
    case 'every_weekday':
      return `${m} ${h} * * 1-5`;
    case 'every_monday':
      return `${m} ${h} * * 1`;
    case 'every_month_first':
      return `${m} ${h} 1 * *`;
    case 'every_hour':
      return `${m} * * * *`;
  }
}

/** Reverse-engineer the preset picker state from a stored cron expression.
 *  Falls back to 'custom' when the expression doesn't match a known
 *  preset shape — keeps round-trip editing predictable. */
export function inferPresetFromCron(expr: string): {preset: CronPreset; time: string} {
  const parts = expr.trim().split(/\s+/);
  if (parts.length !== 5) return {preset: 'custom', time: '09:00'};
  const [m, h, dom, month, dow] = parts;
  if (month !== '*' || !/^\d+$/.test(m)) return {preset: 'custom', time: '09:00'};
  const minute = m.padStart(2, '0');
  const hour = h.padStart(2, '0');
  const looksDaily = dom === '*' && dow === '*';
  if (m !== '*' && h === '*' && dom === '*' && dow === '*') {
    return {preset: 'every_hour', time: `00:${minute}`};
  }
  if (looksDaily && /^\d+$/.test(m) && /^\d+$/.test(h)) {
    return {preset: 'every_day', time: `${hour}:${minute}`};
  }
  if (/^\d+$/.test(m) && /^\d+$/.test(h) && dom === '*' && dow === '1-5') {
    return {preset: 'every_weekday', time: `${hour}:${minute}`};
  }
  if (/^\d+$/.test(m) && /^\d+$/.test(h) && dom === '*' && dow === '1') {
    return {preset: 'every_monday', time: `${hour}:${minute}`};
  }
  if (/^\d+$/.test(m) && /^\d+$/.test(h) && dom === '1' && dow === '*') {
    return {preset: 'every_month_first', time: `${hour}:${minute}`};
  }
  return {preset: 'custom', time: `${hour}:${minute}`};
}


/** Keep stored aliases stable; new ones are bounded DNS-style name slugs. */
export function connectorBindings(
  ids: string[],
  rows: {id: string; name: string}[],
  stored: Record<string, string> = {},
) {
  const aliases: Record<string, string> = {};
  const used = new Set(ids.map((id) => stored[id]).filter(Boolean));
  for (const id of ids) {
    if (stored[id]) {
      aliases[id] = stored[id];
      continue;
    }
    const name = rows.find((c) => c.id === id)?.name ?? 'connector';
    const base = name.normalize('NFKD')
      .replace(/[\u0300-\u036f]/g, '')
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, '-')
      .replace(/^-+|-+$/g, '')
      .slice(0, 63)
      .replace(/-+$/g, '') || 'connector';
    let alias = base;
    let suffix = 2;
    while (used.has(alias)) {
      const tail = `-${suffix++}`;
      alias = `${base.slice(0, 63 - tail.length).replace(/-+$/g, '')}${tail}`;
    }
    used.add(alias);
    aliases[id] = alias;
  }
  return {aliases, connectors: Object.fromEntries(ids.map((id) => [aliases[id], {ref: {uid: id}}]))};
}

function storedModel(automation: Automation | null): string {
  const model = (automation?.config_override?.['llm'] as {model?: unknown} | undefined)?.model;
  return typeof model === 'string' ? model : '';
}

function workspaceChoiceOf(binding: WorkspaceBinding | undefined, config?: Record<string, unknown>): WorkspaceChoice {
  if (binding === undefined) {
    const backend = (config?.['workspace'] as {backend?: string} | undefined)?.backend;
    if (backend === 'none') return {kind: 'none'};
    if (backend === 'virtual' || backend === 'sandbox' || backend === 'vm') return {kind: 'inline', spec: {backend}};
  }
  if (binding === undefined) return {kind: 'default'};
  if (binding === null) return {kind: 'none'};
  if ('inline' in binding.template) return {kind: 'inline', spec: binding.template.inline};
  return {kind: 'ref', ref: binding.template.ref, backend: 'sandbox', label: binding.template.ref.name};
}
