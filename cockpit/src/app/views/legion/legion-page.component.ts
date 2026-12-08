import {
  ChangeDetectionStrategy,
  Component,
  DestroyRef,
  ElementRef,
  afterRenderEffect,
  computed,
  effect,
  inject,
  signal,
  untracked,
} from '@angular/core';
import {takeUntilDestroyed, toSignal} from '@angular/core/rxjs-interop';
import {ActivatedRoute, RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import type {Subscription} from 'rxjs';
import {centuryKey, type LegionRead} from '../../core/models/legion.model';
import {FULL_LEGION_READ, LegionService} from '../../core/services/legion.service';
import {SidebarToggleComponent} from '../../shell/sidebar-toggle/sidebar-toggle.component';
import {LegionComponent} from './legion.component';
import {
  FRAME_LIST_DOTS,
  FRAME_SCROLL_MARGIN_PX,
  type FrameCounts,
  frameCounts,
  frameListView,
  frameScrollTop,
  type LegionListView,
  legionProjectParam,
  legionTotals,
} from './legion-list';
import {frameName, type Translate} from './legion-words';

/** A frame's list as the page holds it: its own read, not the page's. */
interface FrameListState {
  status: 'loading' | 'ready' | 'failed';
  /** The last good read of the list; kept through a failed refresh. */
  read: LegionRead | null;
}

/** What a frame's foot draws. */
interface FrameFoot extends FrameCounts {
  /** The toggle's accessible name ("Platform as a list"). */
  toggleLabel: string;
  /** The list's accessible name ("Units of Platform"). */
  listLabel: string;
}

/** An open list as the template draws it. */
interface FrameListShown {
  status: FrameListState['status'];
  /** Null until the first read answers. */
  view: LegionListView | null;
}

function sameKeys(a: readonly string[], b: readonly string[]): boolean {
  return a.length === b.length && a.every((key, i) => key === b[i]);
}

/**
 * The full view, `/settings/legion` (legion_view_on_the_new_chat_landing.md
 * § Many units, many projects; § The phone; WP4): the same legion as the New
 * chat screen, with every frame, 13 dots a frame, as many frames in a row as
 * the width holds, the page scrolling, the legend's "i" at the right end of the
 * title's row, and the counts the landing leaves out (per frame and in all).
 * Listed for every user in the settings rail's Overview group, offered as a
 * workbench panel, and reached from the landing's `+N`, its ninth frame and a
 * frame tapped on a touch screen; `/legion` redirects here.
 *
 * Every frame has a List toggle: its list makes its own read
 * (`project=<key>&dots=200`), one 44 px row per unit, ending in "and N more"
 * with a link to the Jobs list when the frame holds more. `+N` and a tapped
 * frame open that list; `?project=<id|none>` opens it and scrolls the frame
 * into view inside this page's own scroller. An open list stands across the
 * whole field and is read again whenever the page's read is.
 *
 * The page reads whatever the user's legion switch says: they asked for it.
 */
@Component({
  selector: 'app-legion-page',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [LegionComponent, RouterLink, SidebarToggleComponent, TranslocoPipe],
  // Per page, never root: the read stops when the page goes.
  providers: [LegionService],
  styleUrl: './legion-page.component.scss',
  template: `
    <div class="legion-page">
      <div class="page-header">
        <app-sidebar-toggle />
        <h1 class="page-title">{{ 'legion.page.title' | transloco }}</h1>
      </div>
      @if (legion.read(); as read) {
        @if (totals(); as line) {
          <p class="legion-totals">{{ line }}</p>
        }
        <app-legion [read]="read" mode="full" [frameExtra]="frameFoot" [wideFrames]="openKeys()"
                    (frameListRequested)="openList($event)" (widthMeasured)="legionMeasured.set(true)" />
      } @else if (legion.status() === 'old-server') {
        <p class="legion-note">{{ 'legion.page.oldServer' | transloco }}</p>
      } @else if (legion.status() === 'failed') {
        <p class="legion-note">{{ 'legion.page.failed' | transloco }}</p>
      }
    </div>

    <ng-template #frameFoot let-key="key">
      @let foot = feet().get(key);
      @let list = lists().get(key);
      @if (foot) {
        <div class="frame-foot" [class.frame-foot--open]="list !== undefined">
          <p class="frame-counts">
            <span class="frame-units">{{ foot.units }}</span>
            @if (foot.states) {
              <span class="frame-states">{{ foot.states }}</span>
            }
          </p>
          <button type="button" class="list-toggle" [class.list-toggle--open]="list !== undefined"
                  [attr.aria-label]="foot.toggleLabel" [attr.aria-expanded]="list !== undefined"
                  [attr.aria-controls]="list !== undefined ? listId(key) : null"
                  (click)="toggleList(key)">
            <svg viewBox="0 0 16 16" aria-hidden="true"><path d="M5 4.5 H13 M5 8 H13 M5 11.5 H13 M2.5 4.5 H3 M2.5 8 H3 M2.5 11.5 H3" /></svg>
            {{ 'legion.list.toggle' | transloco }}
          </button>
        </div>
        @if (list) {
          <div class="frame-list" [id]="listId(key)">
            @if (list.view; as view) {
              @if (view.rows.length === 0 && !view.moreText) {
                <p class="list-note">{{ 'legion.list.empty' | transloco }}</p>
              } @else {
                <ul class="list-rows" [attr.aria-label]="foot.listLabel">
                  @for (row of view.rows; track row.id) {
                    <li>
                      <a class="list-row" [routerLink]="row.target.commands" [queryParams]="row.target.queryParams">
                        <span class="list-dot" aria-hidden="true">
                          <span class="dot" [style.background]="row.paint"></span>
                          @if (row.ringed) {
                            <span class="ring"></span>
                          }
                        </span>
                        <span class="list-text">
                          <!-- The hidden comma keeps the two lines apart in the link's name. -->
                          <span class="list-title">{{ row.title }}<span class="list-sep">, </span></span>
                          <span class="list-line">{{ row.line }}</span>
                        </span>
                      </a>
                    </li>
                  }
                  @if (view.moreText; as more) {
                    <li>
                      <a class="list-row list-more" [routerLink]="view.jobs.commands" [queryParams]="view.jobs.queryParams">
                        {{ more }}
                      </a>
                    </li>
                  }
                </ul>
              }
            } @else if (list.status === 'failed') {
              <p class="list-note">{{ 'legion.list.failed' | transloco }}</p>
            } @else {
              <p class="list-note">{{ 'legion.list.loading' | transloco }}</p>
            }
          </div>
        }
      }
    </ng-template>
  `,
})
export class LegionPageComponent {
  protected readonly legion = inject(LegionService);
  private readonly transloco = inject(TranslocoService);
  private readonly route = inject(ActivatedRoute);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);

  // Re-evaluates the words when the language or its file changes.
  private readonly translation = toSignal(this.transloco.selectTranslation(), {initialValue: null});
  private readonly t: Translate = (key, params) => this.transloco.translate(key, params);

  /** The open lists by frame key, in the order they were opened. */
  private readonly listStates = signal<ReadonlyMap<string, FrameListState>>(new Map());
  private readonly listReads = new Map<string, Subscription>();

  /** The frames whose list is open: they stand across the whole field. */
  protected readonly openKeys = computed(() => [...this.listStates().keys()], {equal: sameKeys});

  /** The frame `?project=` named, to scroll to once the read has drawn it. */
  private readonly scrollTarget = signal<string | null>(null);
  /** The legion has measured its width: its frames stand in their real columns. */
  protected readonly legionMeasured = signal(false);
  private linked: string | null = null;
  private lastPageRead: LegionRead | null = null;

  protected readonly totals = computed(() => {
    this.translation();
    const read = this.legion.read();
    if (read === null || read.centuries.length === 0) return null;
    return legionTotals(read, this.t, this.transloco.getActiveLang());
  });

  protected readonly feet = computed(() => {
    this.translation();
    const read = this.legion.read();
    const locale = this.transloco.getActiveLang();
    const feet = new Map<string, FrameFoot>();
    for (const century of read?.centuries ?? []) {
      const project = frameName(century, this.t);
      feet.set(centuryKey(century), {
        ...frameCounts(century, this.t, locale),
        toggleLabel: this.t('legion.list.toggleLabel', {project}),
        listLabel: this.t('legion.list.label', {project}),
      });
    }
    return feet;
  });

  protected readonly lists = computed(() => {
    this.translation();
    const locale = this.transloco.getActiveLang();
    const shown = new Map<string, FrameListShown>();
    for (const [key, state] of this.listStates()) {
      shown.set(key, {
        status: state.status,
        view: state.read ? frameListView(state.read, key, this.t, locale) : null,
      });
    }
    return shown;
  });

  constructor() {
    this.legion.start(FULL_LEGION_READ);

    // Each link that names a frame opens it once; the same link again after
    // another (back and forward in the history) opens it again.
    this.route.queryParamMap.pipe(takeUntilDestroyed()).subscribe((params) => {
      const key = legionProjectParam(params.get('project'));
      if (key === this.linked) return;
      this.linked = key;
      if (key === null) return;
      this.openList(key);
      this.scrollTarget.set(key);
    });

    // Each page read: a list whose frame the read no longer holds (a project
    // not visible, gone, or with nothing in it) closes, with its read. The
    // others are read again (every minute, on a tab return, on an admin's
    // view switch), so their rows never lag the dots by more than one read;
    // not on the page's first read, which a list opened before it has just
    // been read beside.
    effect(() => {
      const read = this.legion.read();
      untracked(() => {
        const previous = this.lastPageRead;
        this.lastPageRead = read;
        if (read === null || read === previous) return;
        const held = new Set(read.centuries.map(centuryKey));
        for (const key of [...this.listStates().keys()]) {
          if (!held.has(key)) this.closeList(key);
          else if (previous !== null) this.readList(key);
        }
      });
    });

    // `?project=`: once the page's read has drawn that frame and the legion
    // has measured its width (before that its columns are a guess, and the
    // frame may change rows), scroll the frame to the top of this page's own
    // scroller, once. A frame the read does not hold has nothing to show: its
    // list closes at once (the link may come after the read has).
    afterRenderEffect(() => {
      const read = this.legion.read();
      const key = this.scrollTarget();
      const measured = this.legionMeasured();
      if (read === null || key === null) return;
      untracked(() => {
        if (!read.centuries.some((century) => centuryKey(century) === key)) {
          this.scrollTarget.set(null);
          this.closeList(key);
          return;
        }
        if (!measured) return;
        this.scrollTarget.set(null);
        this.scrollToFrame(key);
      });
    });

    inject(DestroyRef).onDestroy(() => {
      for (const read of this.listReads.values()) read.unsubscribe();
      this.listReads.clear();
    });
  }

  /** Open a frame's list (`+N`, a tapped frame, `?project=`); nothing if it is open. */
  openList(key: string): void {
    if (this.listStates().has(key)) return;
    this.setList(key, {status: 'loading', read: null});
    this.readList(key);
  }

  /** Close a frame's list and stop its read. */
  closeList(key: string): void {
    this.listReads.get(key)?.unsubscribe();
    this.listReads.delete(key);
    if (!this.listStates().has(key)) return;
    this.listStates.update((states) => {
      const next = new Map(states);
      next.delete(key);
      return next;
    });
  }

  protected toggleList(key: string): void {
    if (this.listStates().has(key)) this.closeList(key);
    else this.openList(key);
  }

  protected listId(key: string): string {
    return `legion-list-${key}`;
  }

  private readList(key: string): void {
    this.listReads.get(key)?.unsubscribe();
    const read = this.legion.get({project: key, dots: FRAME_LIST_DOTS}).subscribe({
      next: (answer) => {
        this.listReads.delete(key);
        if (this.listStates().has(key)) this.setList(key, {status: 'ready', read: answer});
      },
      error: () => {
        this.listReads.delete(key);
        const state = this.listStates().get(key);
        // A refresh that fails keeps the list on screen; only a list that
        // never had a read says it failed.
        if (state && state.read === null) this.setList(key, {status: 'failed', read: null});
      },
    });
    // A synchronous answer has already finished; keep only a read in flight.
    if (!read.closed) this.listReads.set(key, read);
  }

  private setList(key: string, state: FrameListState): void {
    this.listStates.update((states) => new Map(states).set(key, state));
  }

  private scrollToFrame(key: string): void {
    const scroller = this.host.nativeElement;
    const frame = scroller.querySelector<HTMLElement>(`[data-frame="${key}"]`);
    if (!frame) return;
    scroller.scrollTop = frameScrollTop(
      scroller.scrollTop,
      scroller.getBoundingClientRect().top,
      frame.getBoundingClientRect().top,
      FRAME_SCROLL_MARGIN_PX,
    );
  }
}
