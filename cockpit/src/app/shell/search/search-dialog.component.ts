import {
  ChangeDetectionStrategy,
  ChangeDetectorRef,
  Component,
  DestroyRef,
  ElementRef,
  HostListener,
  Injector,
  ViewChild,
  afterNextRender,
  computed,
  inject,
  signal,
} from '@angular/core';
import {DOCUMENT} from '@angular/common';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {NavigationStart, Router} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {TranslocoDatePipe} from '@jsverse/transloco-locale';
import {SearchTargetService} from '../../core/services/search-target.service';
import {MAX_SEARCH_CHARS} from '../../core/services/session-search.service';
import {ViewportService} from '../../core/services/viewport.service';
import {isCommandKey} from '../../core/util/platform-keys';
import {AppDialogComponent} from '../../ui/dialog';
import {AppIconComponent} from '../../ui/icon';
import {AppSpinnerComponent} from '../../ui/spinner';
import {SearchDialogService} from './search-dialog.service';
import {type GroupId, MOST_SESSIONS, type ResultRow, SearchResults} from './search-results';

const HEADINGS: Readonly<Record<GroupId, string>> = {
  start: 'nav.newChat',
  recent: 'search.group.recent',
  own: 'search.group.sessions',
  others: 'search.group.others',
  jobs: 'search.group.jobs',
  projects: 'search.group.projects',
};

/** Stands for the searched text in a translation: a character no keyboard types. */
const TEXT_GOES_HERE = '\uE000';

/** Android's back button, where the browser offers it to a page. */
type CloseWatcherLike = EventTarget & {destroy(): void};

/**
 * The search dialog: sessions by title and by what was said in them, jobs and
 * projects. It stands once in the app shell. Ctrl K (⌘K) opens it on every
 * page; the rail's row and the /sessions button open it through
 * SearchDialogService. What it shows is SearchResults.
 */
@Component({
  selector: 'app-search-dialog',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [AppDialogComponent, AppIconComponent, AppSpinnerComponent, TranslocoPipe, TranslocoDatePipe],
  providers: [SearchResults],
  templateUrl: './search-dialog.component.html',
  styleUrl: './search-dialog.component.scss',
})
export class SearchDialogComponent {
  protected readonly results = inject(SearchResults);
  protected readonly viewport = inject(ViewportService);
  private readonly target = inject(SearchTargetService);
  private readonly router = inject(Router);
  private readonly transloco = inject(TranslocoService);
  private readonly document = inject(DOCUMENT);
  private readonly changeDetector = inject(ChangeDetectorRef);
  private readonly injector = inject(Injector);

  // Decorator queries: the tests' JIT compiler does not resolve viewChild().
  @ViewChild('field') private field?: ElementRef<HTMLInputElement>;
  @ViewChild('list') private list?: ElementRef<HTMLElement>;

  protected readonly listId = 'search-dialog-results';
  protected readonly maxLength = MAX_SEARCH_CHARS;
  protected readonly mostSessions = MOST_SESSIONS;

  protected readonly shown = signal(false);
  protected readonly listShown = signal(false);
  protected readonly returnFocus = signal(true);
  private watcher: CloseWatcherLike | null = null;

  protected readonly activeId = computed(() => {
    const key = this.listShown() ? this.results.activeKey() : null;
    return key === null ? null : this.optionId(key);
  });

  /** The text goes in last: Transloco would read `{{…}}` in it as a placeholder of its own. */
  protected readonly nothingText = computed(() =>
    this.transloco.translate('search.nothing', {text: TEXT_GOES_HERE}).replace(TEXT_GOES_HERE, () => this.results.query()));

  protected readonly statusText = computed(() => {
    const text = this.results.query();
    if (!text || this.results.busy()) return '';
    const count = this.results.count();
    if (count === 1) return this.transloco.translate('search.countOne');
    if (count > 1) return this.transloco.translate('search.count', {count});
    return this.results.nothingFound()
      ? this.nothingText()
      : this.transloco.translate('search.failed');
  });

  constructor() {
    inject(SearchDialogService).opened.pipe(takeUntilDestroyed()).subscribe(() => this.open());
    // The browser's Back changes the page under the dialog.
    this.router.events.pipe(takeUntilDestroyed()).subscribe((event) => {
      if (event instanceof NavigationStart && event.navigationTrigger === 'popstate') this.close(false);
    });
    inject(DestroyRef).onDestroy(() => this.watcher?.destroy());
  }

  /** Ctrl K, ⌘K on Apple devices, wherever the focus is. */
  @HostListener('document:keydown', ['$event'])
  protected onShortcut(event: KeyboardEvent): void {
    // `defaultPrevented`: the shared browser took the key for its own page.
    if (event.defaultPrevented || !isCommandKey(event, 'k')) return;
    if ((event.target as Element | null)?.closest?.('.monaco-editor')) return;
    // One Esc would close both dialogs.
    if (!this.shown() && this.document.querySelector('[aria-modal="true"]')) return;
    event.preventDefault();
    this.open();
  }

  private open(): void {
    if (this.shown()) {
      this.field?.nativeElement.select();
      return;
    }
    this.results.start();
    this.returnFocus.set(true);
    this.listShown.set(false);
    this.shown.set(true);
    // Render now: an iPhone opens its keyboard only for a field that gets the
    // focus inside the tap.
    this.changeDetector.detectChanges();
    this.field?.nativeElement.focus();
    // In the next round. VoiceOver says nothing about a list that was there
    // before the field had the focus.
    this.listShown.set(true);
    this.watchClose();
  }

  protected close(returnFocus = true): void {
    if (!this.shown()) return;
    this.returnFocus.set(returnFocus);
    this.shown.set(false);
    this.results.stop();
    this.watcher?.destroy();
    this.watcher = null;
  }

  protected onInput(value: string): void {
    this.results.type(value);
    if (this.list) this.list.nativeElement.scrollTop = 0;
  }

  /** The keys stay in the dialog: the page below has shortcuts of its own. */
  protected onKey(event: KeyboardEvent): void {
    event.stopPropagation();
    if (event.isComposing) return;
    const plain = !event.ctrlKey && !event.metaKey && !event.altKey && !event.shiftKey;
    if (isCommandKey(event, 'k')) {
      event.preventDefault();
      this.field?.nativeElement.select();
    } else if (event.key === 'Escape') {
      event.preventDefault();
      this.close();
    } else if (plain && (event.key === 'ArrowDown' || event.key === 'ArrowUp')) {
      event.preventDefault();
      this.results.move(event.key === 'ArrowDown' ? 1 : -1);
      this.showActive();
    } else if (event.key === 'Enter' && !(event.target as Element).closest('button')) {
      event.preventDefault();
      this.openActive(event.ctrlKey || event.metaKey);
    }
  }

  private openActive(newTab: boolean): void {
    const row = this.results.activeRow();
    const key = this.results.activeKey();
    if (row && newTab) this.document.defaultView?.open(row.href, '_blank', 'noopener');
    else if (row) this.go(row);
    else if (key !== null) this.results.act(key);
    else this.results.askNow();
  }

  /** A click that asks for a new tab or window is the browser's. */
  protected onRowClick(event: MouseEvent, row: ResultRow): void {
    if (event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    this.go(row);
  }

  private go(row: ResultRow): void {
    // The words go beside the address, never in it.
    if (row.target) this.target.hand(row.target);
    this.close(false);
    void this.router.navigateByUrl(row.href);
  }

  /** On a move and not on entering a row: rows also move under a resting pointer. */
  protected onPoint(key: string): void {
    if (this.results.activeKey() !== key) this.results.select(key);
  }

  protected keepFieldFocused(event: MouseEvent): void {
    const target = event.target as Element;
    if (target.closest('input, button') || target === this.list?.nativeElement) return;
    event.preventDefault();
  }

  /** The finger scrolls the list: the phone's keyboard would cover half of it. */
  protected hideKeyboard(event: PointerEvent): void {
    if (event.pointerType === 'touch') this.field?.nativeElement.blur();
  }

  private showActive(): void {
    afterNextRender(() => {
      const key = this.results.activeKey();
      const list = this.list?.nativeElement;
      if (!list || key === null) return;
      if (key === this.results.keys()[0]) list.scrollTop = 0;
      else this.document.getElementById(this.optionId(key))?.scrollIntoView({block: 'nearest'});
    }, {injector: this.injector});
  }

  private watchClose(): void {
    const Watcher = (this.document.defaultView as {CloseWatcher?: new () => CloseWatcherLike} | null)?.CloseWatcher;
    if (!Watcher) return;
    this.watcher = new Watcher();
    this.watcher.addEventListener('close', () => this.close());
  }

  protected heading(id: GroupId): string {
    return HEADINGS[id];
  }

  protected optionId(key: string): string {
    return `search-dialog-${key}`;
  }

  /** The year only when it is not this one. */
  protected dateFormat(iso: string): Pick<Intl.DateTimeFormatOptions, 'day' | 'month' | 'year'> {
    return new Date(iso).getFullYear() === new Date().getFullYear()
      ? {day: 'numeric', month: 'short'}
      : {day: 'numeric', month: 'short', year: 'numeric'};
  }
}
