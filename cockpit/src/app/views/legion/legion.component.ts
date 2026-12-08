import {
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  DOCUMENT,
  ElementRef,
  TemplateRef,
  afterNextRender,
  afterRenderEffect,
  computed,
  effect,
  inject,
  input,
  linkedSignal,
  output,
  signal,
  untracked,
} from '@angular/core';
import {NgTemplateOutlet} from '@angular/common';
import {toSignal} from '@angular/core/rxjs-interop';
import {RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {isRinged, type LegionCentury, type LegionRead} from '../../core/models/legion.model';
import {ViewportService} from '../../core/services/viewport.service';
import {cardAnchor, foldLegion, type LegionFrameView, type LegionLayout, type LegionMode} from './legion-fold';
import {
  ALL_PROJECTS_CELL,
  frameLegionTarget,
  gridRows,
  type LegionTarget,
  moveInGrid,
  nameCell,
  officerCell,
  officerTarget,
  plusCell,
  replacementCell,
  ringedCells,
  unitCell,
  unitTarget,
} from './legion-grid';
import {LegionLegendComponent} from './legion-legend.component';
import {
  cardMeta,
  dotLabel,
  frameName,
  type LegionCard,
  legendEntries,
  legionSummary,
  modelPaint,
  officerCard,
  type Translate,
  unitCard,
} from './legion-words';

/** What `frameExtra` receives per frame (the full view's counts and List toggle). */
export interface LegionFrameContext {
  $implicit: LegionCentury;
  key: string;
}

/** One dot as the template draws it. */
interface DotView {
  cell: string;
  paint: string;
  ringed: boolean;
  label: string;
  card: LegionCard;
  meta: string;
  target: LegionTarget;
}

interface FrameView {
  frame: LegionFrameView;
  name: string;
  /** The row's accessible name: the name, and whose personal project it is. */
  label: string;
  /** The full view at this frame: `+N`, and the frame tapped on a touch screen. */
  legion: LegionTarget;
  /** Where its dots' cards are anchored (`cardAnchor`). */
  anchor: 'start' | 'middle' | 'end';
  officer: DotView | null;
  units: DotView[];
}

let nextLegionId = 0;

/**
 * The legion (legion_view_on_the_new_chat_landing.md § The design): one frame
 * per project with its name, the officer alone in the first row, one 14 px dot
 * per unit coloured by its model, a ring on the units with open work, `+N` for
 * the units a frame does not draw, and on the landing a ninth frame that opens
 * the full view. The whole formation is one tab stop (an ARIA grid); a card at
 * a dot names it on hover and on focus; a visually hidden summary and each
 * dot's accessible name carry the same for screen readers.
 *
 * Inputs: `read` (from `LegionService`), `mode` (`landing`: the fold, at most
 * nine places and two dot rows; `full`: every frame and every unit sent),
 * `roomPx` (the landing's measured height for the field; null = no limit),
 * `touchFrames` (the frame is the touch target; null follows
 * `(pointer: coarse)`), `frameExtra` (a template drawn at the foot of each
 * frame, outside its grid row: the full view's counts, List toggle and list),
 * `wideFrames` (the full view: frames drawn across the whole field, for their
 * open list). The width is measured here, on the host, with a `ResizeObserver`.
 */
@Component({
  selector: 'app-legion',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [NgTemplateOutlet, RouterLink, TranslocoPipe, LegionLegendComponent],
  styleUrl: './legion.component.scss',
  host: {
    // A card opened by the pointer while the focus is elsewhere (the
    // composer, on the desktop landing) still closes with Escape. Not
    // stopped: the composer's own Escape keeps working.
    '(document:keydown.escape)': 'onDocumentEscape()',
  },
  template: `
    @if (layout().visible) {
      <div class="legion" [class.legion--full]="mode() === 'full'" [class.legion--phone]="phone()">
        @if (layout().empty) {
          <p class="legion-empty">
            {{ 'legion.empty.line' | transloco }}
            <a class="legion-empty-link" routerLink="/automations">{{ 'legion.empty.link' | transloco }}</a>
          </p>
        } @else {
          <app-legion-legend class="legion-legend" [entries]="legend()"
                             [placement]="mode() === 'full' ? 'inline' : 'corner'"
                             [initiallyOpen]="mode() === 'full'" />
          <p class="legion-summary" [id]="summaryId">{{ summary() }}</p>
          <div class="legion-field" role="grid"
               [attr.aria-label]="'legion.label' | transloco" [attr.aria-describedby]="summaryId"
               [style.grid-template-columns]="gridColumns()"
               (keydown)="onKeydown($event)" (focusin)="onFocusIn($event)" (focusout)="onFocusOut($event)">
            @for (view of frames(); track view.frame.key) {
              <!-- The frame's box holds its grid row and, in a row of its own,
                   the page's frameExtra (the full view's counts, List toggle
                   and list): one gridcell with no data-cell, so the grid's
                   arrow keys and its one tab stop pass it by. -->
              <div class="frame" [class.frame--wide]="view.frame.wide" [attr.data-frame]="view.frame.key">
                @if (frameIsTarget()) {
                  @if (mode() === 'full') {
                    <button type="button" class="frame-target" tabindex="-1" aria-hidden="true"
                            (click)="frameListRequested.emit(view.frame.key)"></button>
                  } @else {
                    <a class="frame-target" tabindex="-1" aria-hidden="true"
                       [routerLink]="view.legion.commands"
                       [queryParams]="view.legion.queryParams"></a>
                  }
                }
                <div class="frame-row" role="row" [attr.aria-label]="view.label">
                  <div class="frame-name" role="none" [attr.title]="view.label !== view.name ? view.label : null">
                    @if (view.frame.century.project_id; as projectId) {
                      <span role="gridcell" class="name-cell">
                        <a class="name-link" [attr.data-cell]="nameCellOf(view.frame.key)"
                           [attr.tabindex]="tabIndex(nameCellOf(view.frame.key))"
                           [routerLink]="['/projects', projectId]">{{ view.name }}</a>
                      </span>
                    } @else {
                      <!-- A cell with no link, so no stop for the arrow keys. -->
                      <span role="gridcell" class="name-cell"><span class="name-text">{{ view.name }}</span></span>
                    }
                  </div>
                  @if (view.officer; as officer) {
                    <div class="officer-row" role="none">
                      <ng-container *ngTemplateOutlet="dotCell; context: {$implicit: officer, anchor: view.anchor}" />
                    </div>
                  }
                  @if (view.frame.dotRows > 0) {
                    <div class="dots" role="none">
                      @for (dot of view.units; track dot.cell) {
                        <ng-container *ngTemplateOutlet="dotCell; context: {$implicit: dot, anchor: view.anchor}" />
                      }
                      @if (view.frame.plus > 0) {
                        <span role="gridcell" class="cell">
                          @if (mode() === 'full') {
                            <button type="button" class="plus" [attr.data-cell]="plusCellOf(view.frame.key)"
                                    [attr.tabindex]="tabIndex(plusCellOf(view.frame.key))"
                                    [attr.aria-label]="'legion.moreLabel' | transloco: {count: view.frame.plus, project: view.name}"
                                    (click)="frameListRequested.emit(view.frame.key)">+{{ view.frame.plus }}</button>
                          } @else {
                            <a class="plus" [attr.data-cell]="plusCellOf(view.frame.key)"
                               [attr.tabindex]="tabIndex(plusCellOf(view.frame.key))"
                               [attr.aria-label]="'legion.moreLabel' | transloco: {count: view.frame.plus, project: view.name}"
                               [routerLink]="view.legion.commands"
                               [queryParams]="view.legion.queryParams">+{{ view.frame.plus }}</a>
                          }
                        </span>
                      }
                    </div>
                  }
                </div>
                @if (frameExtra(); as extra) {
                  <div class="frame-extra-row" role="row">
                    <div class="frame-extra" role="gridcell" data-legion-extra>
                      <ng-container *ngTemplateOutlet="extra; context: {$implicit: view.frame.century, key: view.frame.key}" />
                    </div>
                  </div>
                }
              </div>
            }
            @if (layout().allProjects) {
              <div class="frame-all-row" role="row">
                <span role="gridcell" class="all-cell">
                  <a class="frame frame--all" routerLink="/legion" [attr.data-cell]="allCell"
                     [attr.tabindex]="tabIndex(allCell)">
                    {{ 'legion.allProjects' | transloco }}
                    <svg viewBox="0 0 16 16" aria-hidden="true">
                      <path d="M3 8 H13 M9 4 L13 8 L9 12" />
                    </svg>
                  </a>
                </span>
              </div>
            }
          </div>
        }
      </div>
    }

    <ng-template #dotCell let-dot let-anchor="anchor">
      <span role="gridcell" class="cell" (mouseenter)="onHover(dot.cell)" (mouseleave)="onHoverEnd(dot.cell)">
        <a class="dot-link" [attr.data-cell]="dot.cell" [attr.tabindex]="tabIndex(dot.cell)"
           [attr.aria-label]="dot.label" [routerLink]="dot.target.commands" [queryParams]="dot.target.queryParams">
          <span class="dot" [style.background]="dot.paint"></span>
          @if (dot.ringed) {
            <span class="ring" [class.breathe]="isFresh(dot.cell)"></span>
          }
        </a>
        @if (cardCell() === dot.cell) {
          <span class="card" aria-hidden="true" [class.card--start]="anchor === 'start'"
                [class.card--end]="anchor === 'end'">
            <span class="card-title">{{ dot.card.title }}</span>
            <span class="card-line">{{ dot.meta }}</span>
            <span class="card-line">{{ dot.card.words }}</span>
            @for (note of dot.card.notes; track $index) {
              <span class="card-note">{{ note }}</span>
            }
          </span>
        }
      </span>
    </ng-template>
  `,
})
export class LegionComponent {
  private readonly transloco = inject(TranslocoService);
  private readonly viewport = inject(ViewportService);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  private readonly document = inject(DOCUMENT);

  /** The read to draw (`LegionService.read()`). */
  read = input.required<LegionRead>();
  /** `landing`: the fold, nine places, two dot rows; `full`: everything sent. */
  mode = input<LegionMode>('landing');
  /** The landing's measured room for the field, in px; null = no limit. */
  roomPx = input<number | null>(null);
  /** The frame is the touch target; null follows `(pointer: coarse)`. */
  touchFrames = input<boolean | null>(null);
  /**
   * Drawn at the foot of each frame (the full view's counts, List toggle and
   * list), as the one gridcell of a row of its own, above the touch target.
   * It is no cell of the grid's keyboard model: the arrow keys leave it
   * alone and its controls are ordinary tab stops.
   */
  frameExtra = input<TemplateRef<LegionFrameContext> | null>(null);
  /** The full view: keys of the frames drawn across the whole field (an open list). */
  wideFrames = input<readonly string[]>([]);

  /** Whether the legion is on screen (false once it folded away). */
  readonly shownChange = output<boolean>();
  /** The full view: `+N` or a tapped frame asks for that frame's list. */
  readonly frameListRequested = output<string>();
  /**
   * Once, when the host's width is first measured: from the next render on,
   * the frames stand in their real columns (until then an unmeasured width
   * counts as wide). Where `ResizeObserver` does not exist, after the first
   * render. The full view waits for it before it scrolls to a frame.
   */
  readonly widthMeasured = output<void>();

  protected readonly summaryId = `legion-summary-${++nextLegionId}`;
  protected readonly allCell = ALL_PROJECTS_CELL;

  /** The host's content width, measured; 0 until measured. */
  protected readonly hostWidth = signal(0);
  private readonly coarsePointer = signal(
    typeof matchMedia === 'function' && matchMedia('(pointer: coarse)').matches,
  );
  // Re-evaluates the words when the language or its file changes.
  private readonly translation = toSignal(this.transloco.selectTranslation(), {initialValue: null});

  protected readonly phone = computed(() => this.viewport.isMobile());
  protected readonly frameIsTarget = computed(() => this.touchFrames() ?? this.coarsePointer());

  readonly layout = computed<LegionLayout>(() => {
    const read = this.read();
    const room = this.roomPx();
    return foldLegion(room ?? Number.POSITIVE_INFINITY, this.hostWidth(), read.centuries, {
      mode: this.mode(),
      phone: this.phone(),
      projectsTotal: read.projects_total,
      wide: new Set(this.wideFrames()),
    });
  });

  protected readonly gridColumns = computed(() => {
    const layout = this.layout();
    return `repeat(${layout.columns}, ${layout.frameWidthPx}px)`;
  });

  protected readonly frames = computed<FrameView[]>(() => {
    this.translation();
    const read = this.read();
    const t = this.t;
    const locale = this.transloco.getActiveLang();
    const columns = this.layout().columns;
    return this.layout().frames.map((frame) => {
      const name = frameName(frame.century, t);
      const officer = frame.century.officer;
      let officerDot: DotView | null = null;
      if (officer) {
        const card = officerCard(officer, frame.century, read, t, locale);
        officerDot = {
          cell: officerCell(frame.key),
          paint: modelPaint(officer.model, read),
          ringed: isRinged(officer.state),
          label: dotLabel(card, name, t),
          card,
          meta: cardMeta(card, t),
          target: officerTarget(officer, frame.century),
        };
      }
      return {
        frame,
        name,
        label: frame.century.owner_name
          ? t('legion.personalOf', {project: name, owner: frame.century.owner_name})
          : name,
        legion: frameLegionTarget(frame.century),
        anchor: cardAnchor(frame, columns),
        officer: officerDot,
        units: frame.units.map((unit) => {
          const card = unitCard(unit, read, t, locale);
          return {
            cell: unitCell(unit),
            paint: modelPaint(unit.model, read),
            ringed: isRinged(unit.state),
            label: dotLabel(card, name, t),
            card,
            meta: cardMeta(card, t),
            target: unitTarget(unit),
          };
        }),
      };
    });
  });

  protected readonly legend = computed(() => {
    this.translation();
    return legendEntries(this.read(), this.t);
  });

  protected readonly summary = computed(() => {
    this.translation();
    return legionSummary(this.read(), this.t);
  });

  private readonly rows = computed(() => gridRows(this.layout()));

  /** The one cell in the tab order: the last one used, else the first. */
  private readonly activeCell = signal<string | null>(null);
  protected readonly tabCell = computed(() => {
    const cells = this.rows().flat();
    const active = this.activeCell();
    return active !== null && cells.includes(active) ? active : (cells[0] ?? null);
  });

  // The card: shown on hover and on focus, hidden by Escape until the
  // pointer or the focus moves to another dot.
  private readonly hoverCell = signal<string | null>(null);
  private readonly focusCell = signal<string | null>(null);
  private readonly dismissedCell = signal<string | null>(null);
  protected readonly cardCell = computed(() => {
    const cell = this.hoverCell() ?? this.focusCell();
    if (cell === null || cell === this.dismissedCell()) return null;
    return cell.startsWith('u:') || cell.startsWith('o:') ? cell : null;
  });

  /**
   * Rings that breathe: on the first read every ring (two breaths, in step),
   * on later reads only the rings that were not there before.
   */
  private readonly rings = linkedSignal<LegionRead, {seen: ReadonlySet<string>; fresh: ReadonlySet<string>}>({
    source: () => this.read(),
    computation: (read, previous) => {
      const seen = ringedCells(read);
      if (!previous) return {seen, fresh: seen};
      return {seen, fresh: new Set([...seen].filter((cell) => !previous.value.seen.has(cell)))};
    },
  });

  private readonly t: Translate = (key, params) => this.transloco.translate(key, params);
  private lastShown: boolean | null = null;

  /**
   * The cell that held the focus, kept while the focus is inside the field.
   * When a refresh takes that cell away (a job finished), the focus would
   * fall to the page; it goes to a neighbouring cell instead.
   */
  private focusMemory: string | null = null;
  private renderedRows: string[][] = [];

  constructor() {
    effect(() => {
      const shown = this.layout().visible;
      untracked(() => {
        if (shown === this.lastShown) return;
        this.lastShown = shown;
        this.shownChange.emit(shown);
      });
    });

    afterRenderEffect(() => {
      const rows = this.rows();
      untracked(() => this.keepFocus(rows));
    });

    if (typeof ResizeObserver !== 'undefined') {
      const element = this.host.nativeElement;
      let measured = false;
      const observer = new ResizeObserver(() => {
        const width = element.clientWidth;
        this.hostWidth.set(width);
        if (measured || width <= 0) return;
        measured = true;
        this.widthMeasured.emit();
      });
      observer.observe(element);
      inject(DestroyRef).onDestroy(() => observer.disconnect());
    } else {
      afterNextRender(() => this.widthMeasured.emit());
    }
  }

  protected tabIndex(cell: string): 0 | -1 {
    return this.tabCell() === cell ? 0 : -1;
  }

  protected isFresh(cell: string): boolean {
    return this.rings().fresh.has(cell);
  }

  protected nameCellOf(key: string): string {
    return nameCell(key);
  }

  protected plusCellOf(key: string): string {
    return plusCell(key);
  }

  protected onKeydown(event: KeyboardEvent): void {
    // The grid's keys act on its cells only. A key pressed in the frame's
    // extra (the full view's List toggle, its list) or on the touch target
    // keeps its own meaning; the document's Escape still closes a card.
    const from = this.cellOf(event.target);
    if (from === null) return;
    if (event.key === 'Escape') {
      const open = this.cardCell();
      if (open !== null) {
        this.dismissedCell.set(open);
        event.stopPropagation();
      }
      return;
    }
    // Alt+Left is the browser's Back, Shift+arrows select: leave modified
    // keys alone. Ctrl (or ⌘) counts only with Home and End.
    const arrow = event.key.startsWith('Arrow');
    if (event.altKey || event.shiftKey || (arrow && (event.ctrlKey || event.metaKey))) return;
    const next = moveInGrid(this.rows(), from, event.key, event.ctrlKey || event.metaKey);
    if (next === null) return;
    event.preventDefault();
    this.activeCell.set(next);
    this.focus(next);
  }

  protected onDocumentEscape(): void {
    const open = this.cardCell();
    if (open !== null) this.dismissedCell.set(open);
  }

  protected onFocusIn(event: FocusEvent): void {
    const cell = this.cellOf(event.target);
    if (cell === null) return;
    this.focusMemory = cell;
    this.activeCell.set(cell);
    if (cell !== this.dismissedCell()) this.dismissedCell.set(null);
    this.focusCell.set(cell);
  }

  protected onFocusOut(event: FocusEvent): void {
    const next = event.relatedTarget as Node | null;
    const field = event.currentTarget as HTMLElement | null;
    // Still on a cell of the field. Focus moving to a frame's extra (its List
    // toggle) leaves the grid: the card goes.
    if (next && field?.contains(next) && this.cellOf(next) !== null) return;
    this.focusCell.set(null);
    this.dismissedCell.set(null);
    if (next) {
      this.focusMemory = null;
      return;
    }
    // Focus went nowhere: the user clicked the page, or a refresh removed the
    // cell (some browsers blur a removed element). Forget it only in the
    // first case, once the render has settled.
    const left = event.target as Node | null;
    queueMicrotask(() => {
      if (left?.isConnected) this.focusMemory = null;
    });
  }

  /** After a render: put the focus back in the field if its cell was taken away. */
  private keepFocus(rows: string[][]): void {
    const previous = this.renderedRows;
    this.renderedRows = rows;
    const lost = this.focusMemory;
    if (lost === null || rows.some((row) => row.includes(lost))) return;
    const active = this.document.activeElement;
    // The focus moved somewhere on purpose: leave it there.
    if (active && active !== this.document.body && active.isConnected) {
      this.focusMemory = null;
      return;
    }
    const next = replacementCell(previous, rows, lost);
    this.focusMemory = next;
    if (next === null) return;
    this.activeCell.set(next);
    this.focus(next);
  }

  protected onHover(cell: string): void {
    if (cell !== this.dismissedCell()) this.dismissedCell.set(null);
    this.hoverCell.set(cell);
  }

  protected onHoverEnd(cell: string): void {
    if (this.hoverCell() === cell) this.hoverCell.set(null);
    // Escape dismissed this hover's card; the next hover may show it again
    // (unless the dot still holds the focus that Escape dismissed).
    if (this.dismissedCell() === cell && this.focusCell() !== cell) this.dismissedCell.set(null);
  }

  private cellOf(target: EventTarget | null): string | null {
    const element = target instanceof Element ? target.closest('[data-cell]') : null;
    return element?.getAttribute('data-cell') ?? null;
  }

  private focus(cell: string): void {
    this.host.nativeElement.querySelector<HTMLElement>(`[data-cell="${cell}"]`)?.focus();
  }
}
