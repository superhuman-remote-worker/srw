import {
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  ElementRef,
  afterNextRender,
  computed,
  effect,
  inject,
  input,
  linkedSignal,
  output,
  signal,
  untracked,
} from '@angular/core';
import {RouterLink} from '@angular/router';
import {TranslocoPipe} from '@jsverse/transloco';
import {AppIconComponent} from '../../../ui/icon';
import {VexillumComponent} from '../../../ui/vexillum';
import {AppButtonComponent} from '../../../ui/button';
import {WorkspacePickerComponent} from '../../agent-settings/workspace-picker.component';
import {LegionComponent} from '../../legion/legion.component';
import {LANDING_LEGION_READ, LegionService} from '../../../core/services/legion.service';
import type {WorkspaceChoice} from '../../../core/models/workspace-template.model';
import type {WorkspacePreview} from '../../../core/models/workspace.model';
import type {NetworkDefaults, NetworkTier, WorkspaceCreationView} from '../../../core/models/api.model';
import {workspaceCreationMessageKey, workspaceCreationMessageParams} from '../../../core/util/workspace-creation';
import {
  type LandingCentre,
  landingCentre,
  landingReadsLegion,
  landingRoom,
  landingShowsSubtitle,
  landingUsesLegionGeometry,
} from './landing';

/** One suggestion chip, already resolved to the active language. */
export interface DisplayedSuggestion {
  icon: string;
  text: string;
}

/**
 * Shared landing content for the chat message list when there is nothing to
 * show yet. Serves three call sites:
 *
 * - `draft`: the pre-session composer landing ("What shall we conquer
 *   today?" before a thread exists) — shows the default-connectors control
 *   and the "Advanced options" link, neither of which mean anything until a
 *   session exists.
 * - `ready`: a connected session with no turns yet — the same mark, its own
 *   copy, no connectors control and no advanced link.
 * - `recovery`: a rejected draft creation with queued messages — keeps the
 *   connector control, adds workspace selection and retries the existing queue.
 *
 * `draft` and `ready` show the user's legion in the middle
 * (legion_view_on_the_new_chat_landing.md § The screen). This component
 * provides and starts the landing's `LegionService`, so the read stops when the
 * landing goes. The starter prompts come back when the switch is off or the
 * server is too old to know the read; while the switch is undecided, or the
 * first read is on its way or failed, the middle stays quiet (landing.ts).
 * While the legion is on screen the landing takes board J's geometry, and it
 * measures the room the fold may use on the scroller (`scroller`, the parent's
 * `.messages`) and on its own box, never on `.messages-inner`. `recovery` is
 * unchanged.
 */
@Component({
  selector: 'app-chat-empty-state',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    RouterLink, TranslocoPipe, AppIconComponent, VexillumComponent, AppButtonComponent, WorkspacePickerComponent,
    LegionComponent,
  ],
  // Per landing, never root: the read stops with the landing (LegionService).
  providers: [LegionService],
  styleUrl: './chat-empty-state.component.scss',
  template: `
    <div class="empty-inner" [class.draft-recovery]="variant() === 'recovery'"
         [class.empty-inner--legion]="legionGeometry()"
         [attr.data-testid]="variant() === 'recovery' ? 'draft-recovery' : null">
      @if (variant() !== 'recovery') {
        <srw-vexillum class="empty-mark" />
      }
      <h2 class="empty-title">{{ titleKey() | transloco }}</h2>
      @if (showSubtitle()) {
        <p class="empty-subtitle">{{ subtitleKey() | transloco: subtitleParams() }}</p>
      }

      @if (variant() === 'recovery') {
        <div class="draft-workspace">
          @defer (on immediate) {
            <app-workspace-picker role="session" [projectId]="projectId()" [preview]="workspacePreview()"
              [choice]="workspaceChoice()" (choiceChange)="workspaceChoiceChanged.emit($event)"
              [showNetwork]="true" [networkPreview]="networkPreview()"
              [networkTier]="networkTier()" (networkTierChange)="networkTierChanged.emit($event)" />
          }
        </div>
      }

      @if (variant() !== 'ready') {
        <div class="draft-connectors" role="group"
             [attr.aria-label]="'chat.draft.connectorsLabel' | transloco">
          @if (connectorsLoading()) {
            <span class="draft-connectors-state">{{ 'chat.draft.connectorsLoading' | transloco }}</span>
          } @else if (connectorsError()) {
            <span class="draft-connectors-state draft-connectors-error">
              {{ 'chat.draft.connectorsFailed' | transloco }}
              <button type="button" (click)="retryRequested.emit()">
                {{ 'chat.draft.connectorsRetry' | transloco }}
              </button>
            </span>
          }
          @if ((!connectorsLoading() && !connectorsError()) || variant() === 'recovery') {
            <label class="draft-connectors-toggle">
              <input type="checkbox" [checked]="connectorsEnabled()"
                     [disabled]="connectorsLoading()"
                     (change)="onConnectorsToggle($event)">
              <span>{{ 'chat.draft.connectorsCount' | transloco: {count: datasourceCount()} }}</span>
            </label>
          }
        </div>
      }

      @if (centre() !== 'prompts') {
        <!-- The legion's code is its own chunk, out of the initial bundle (the
             landing route is eager). It loads while the landing waits for the
             switch or the read; the legion draws once the read is in. -->
        @defer (on immediate) {
          @if (legion.read(); as read) {
            <app-legion class="landing-legion" [read]="read" [roomPx]="roomPx()"
                        (shownChange)="legionShown.set($event)" />
          }
        }
      } @else if (suggestions().length > 0) {
        <div class="suggestion-grid">
          @for (s of suggestions(); track $index) {
            <button type="button" class="suggestion-chip" (click)="pick(s)">
              <app-icon size="lg" class="suggestion-icon">{{ s.icon }}</app-icon>
              <span class="suggestion-text">{{ s.text }}</span>
            </button>
          }
        </div>
      }

      @if (variant() === 'draft') {
        <a class="draft-advanced" routerLink="/sessions/new">{{ 'chat.draft.advanced' | transloco }}</a>
      } @else if (variant() === 'recovery') {
        <app-button class="draft-retry" size="sm"
                    [disabled]="connectorsLoading() || connectorsError()"
                    (clicked)="sendRetried.emit()">
          {{ 'chat.draft.retrySend' | transloco }}
        </app-button>
      }
    </div>
  `,
})
export class ChatEmptyStateComponent {
  variant = input.required<'draft' | 'ready' | 'recovery'>();
  suggestions = input.required<DisplayedSuggestion[]>();

  // Meaningless for `ready` (no connectors control renders), so optional
  // with defaults rather than required — that call site passes none of them.
  connectorsLoading = input<boolean>(false);
  connectorsError = input<boolean>(false);
  connectorsEnabled = input<boolean>(false);
  datasourceCount = input<number>(0);
  workspaceChoice = input<WorkspaceChoice>({kind: 'default'});
  projectId = input<string | null>(null);
  workspacePreview = input<WorkspacePreview | null>(null);
  workspaceCreation = input<WorkspaceCreationView | null>(null);
  /** The draft session's Network (recovery only); null is the default. */
  networkTier = input<NetworkTier | null>(null);
  networkPreview = input<NetworkDefaults | null>(null);

  suggestionPicked = output<DisplayedSuggestion>();
  connectorsToggled = output<boolean>();
  retryRequested = output<void>();
  workspaceChoiceChanged = output<WorkspaceChoice>();
  networkTierChanged = output<NetworkTier | null>();
  sendRetried = output<void>();

  /** The chat's scroller (`.messages`), whose height the legion's room comes
   *  from. Only `draft` and `ready` use it; null leaves the room unlimited. */
  scroller = input<HTMLElement | null>(null);
  /** `draft` only: a refused start's messages wait in the recovery card below
   *  this landing. No read and no legion then, only today's landing. */
  recovering = input<boolean>(false);
  /** `draft` or `ready` has drawn: the parent may give the composer the focus. */
  landingOpened = output<void>();

  protected readonly legion = inject(LegionService);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  private readonly destroyRef = inject(DestroyRef);

  /** The legion, the starter prompts, or neither (landing.ts). */
  protected readonly centre = computed<LandingCentre>(() =>
    landingCentre(this.variant(), this.legion.showStarterPrompts(), this.legion.read() !== null, this.recovering()),
  );
  /** The legion's own report (`shownChange`). Back to null whenever the
   *  middle changes, so a legion drawn again starts from "not known yet". */
  protected readonly legionShown = linkedSignal<LandingCentre, boolean | null>({
    source: this.centre,
    computation: () => null,
  });
  protected readonly legionGeometry = computed(() => landingUsesLegionGeometry(this.centre(), this.legionShown()));
  protected readonly showSubtitle = computed(() =>
    landingShowsSubtitle(this.variant(), this.centre(), this.workspaceCreation() !== null),
  );
  /** The measured room for the legion's field; null until measured. */
  protected readonly roomPx = signal<number | null>(null);

  protected readonly titleKey = computed(() =>
    this.workspaceCreation() && this.variant() === 'ready' ? 'workspaceCreation.title' :
    this.variant() === 'recovery' ? 'chat.draft.recoveryTitle' :
      this.variant() === 'draft' ? 'chat.draft.title' : 'chat.empty.title',
  );
  protected readonly subtitleKey = computed(() =>
    this.workspaceCreation() && this.variant() === 'ready' ? workspaceCreationMessageKey(this.workspaceCreation()!) :
    this.variant() === 'recovery' ? 'chat.draft.recoveryBody' :
      this.variant() === 'draft' ? 'chat.draft.subtitle' : 'chat.empty.subtitle',
  );
  protected readonly subtitleParams = computed(() =>
    this.workspaceCreation() && this.variant() === 'ready'
      ? workspaceCreationMessageParams(this.workspaceCreation()!)
      : {},
  );

  constructor() {
    // An instance keeps its variant for its whole life; `recovering` can
    // change under a draft (a refused start, then a retry).
    effect(() => {
      const reads = landingReadsLegion(this.variant(), this.recovering());
      untracked(() => (reads ? this.legion.start(LANDING_LEGION_READ) : this.legion.stop()));
    });
    afterNextRender(() => {
      if (this.variant() === 'recovery') return;
      this.landingOpened.emit();
      this.observeRoom();
    });
  }

  pick(s: DisplayedSuggestion): void {
    this.suggestionPicked.emit(s);
  }

  /**
   * Measure the room on the scroller and on the landing's own box: one or the
   * other moves when the window, the keyboard, the reading width, the title's
   * wrap or the geometry changes. The legion's own height is taken back out,
   * so its fold never feeds the room it is folded into.
   */
  private observeRoom(): void {
    const scroller = this.scroller();
    const landing = this.host.nativeElement.querySelector<HTMLElement>('.empty-inner');
    if (!scroller || !landing || typeof ResizeObserver === 'undefined') return;
    const measure = () => {
      const style = getComputedStyle(scroller);
      this.roomPx.set(landingRoom({
        scrollerClientPx: scroller.clientHeight,
        scrollerPaddingPx: (parseFloat(style.paddingTop) || 0) + (parseFloat(style.paddingBottom) || 0),
        landingPx: landing.getBoundingClientRect().height,
        legionPx: landing.querySelector('app-legion')?.getBoundingClientRect().height ?? 0,
      }));
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(scroller);
    observer.observe(landing);
    this.destroyRef.onDestroy(() => observer.disconnect());
  }

  onConnectorsToggle(event: Event): void {
    this.connectorsToggled.emit((event.target as HTMLInputElement).checked);
  }
}
