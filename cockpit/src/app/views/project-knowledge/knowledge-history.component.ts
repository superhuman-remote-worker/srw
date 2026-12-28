import {
  ChangeDetectionStrategy, Component, DestroyRef, ElementRef, Injector, OnChanges, SimpleChanges, afterNextRender,
  inject, input, output, signal,
} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {Subscription, finalize} from 'rxjs';
import {Note, Version} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {AppButtonComponent} from '../../ui/button';
import {AppToastService} from '../../ui/toast';
import {KnowledgeDatePipe} from './knowledge-date.pipe';
import {KnowledgeCompareComponent} from './knowledge-compare.component';
import {message} from './knowledge-error';

@Component({
  selector: 'app-knowledge-history',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [KnowledgeDatePipe, RouterLink, TranslocoPipe, AppButtonComponent, KnowledgeCompareComponent],
  styleUrl: './knowledge.scss',
  styles: `
    .entry { padding-top: .75rem; border-top: 1px solid var(--border-color); gap: .5rem; }
    .meta { flex: 1 1 18rem; column-gap: .75rem; }
    .actions { justify-content: flex-end; }
    @media (max-width: 720px) { .actions { margin-inline-start: 0; justify-content: flex-start; } }
  `,
  template: `
    <section class="stack panel">
      <h2 tabindex="-1">{{ 'knowledge.history' | transloco }}</h2>
      @for (row of rows(); track row.commit; let first = $first) {
        <div class="stack entry">
          <div class="row summary">
            <div class="row meta">
              <strong>{{ 'knowledge.changes.' + row.change | transloco }}</strong>
              <time>{{ row.at | knowledgeDate }}</time>
              <span>{{ row.by?.name || row.by?.id || ('knowledge.unknown' | transloco) }}</span>
              @if (row.via) { <span class="quiet">{{ 'knowledge.via.' + row.via | transloco }}</span> }
              @if (row.job_id) { <a [routerLink]="['/jobs', row.job_id]">{{ 'knowledge.job' | transloco }}</a> }
              @if (row.session_id) { <a [routerLink]="['/sessions', row.session_id]">{{ 'knowledge.session' | transloco }}</a> }
            </div>
            @if (row.error) {
              <p class="quiet">{{ 'knowledge.broken' | transloco:{path:row.path} }}</p>
            } @else if (row.version) {
              <div class="row end actions">
                @let current = first && row.version === note().version;
                @if (current) { <span class="quiet">{{ 'knowledge.current' | transloco }}</span> }
                <app-button size="sm" variant="secondary" [disabled]="busy()" (clicked)="view(row, false)">{{ 'knowledge.view' | transloco }}</app-button>
                @if (!current) {
                  <app-button size="sm" variant="secondary" [disabled]="busy()" (clicked)="view(row, true)">{{ 'knowledge.compareNow' | transloco }}</app-button>
                  @if (note().access.can_edit) {
                    <app-button size="sm" variant="ghost" [disabled]="busy() || writing()" (clicked)="restore(row)">{{ 'knowledge.restore' | transloco }}</app-button>
                  }
                }
              </div>
            }
          </div>
          @if (selected() === row.commit) {
            @if (old(); as n) {
              @if (compare()) {
                <app-knowledge-compare [before]="n.body" [after]="note().body" />
              } @else {
                <h3>{{ n.title }}</h3>
                <span class="quiet">{{ n.path }}</span>
                <pre>{{ n.body }}</pre>
              }
            }
            @if (error()) { <p class="error" role="alert">{{ error() }}</p> }
          }
        </div>
      }
      @if (busy()) { <p role="status">{{ 'knowledge.loading' | transloco }}</p> }
      @if (error() && !selected()) { <p class="error" role="alert">{{ error() }}</p> }
      @if (cursor() || (error() && !selected())) {
        <app-button variant="secondary" [disabled]="busy()" (clicked)="load()">
          {{ (error() && !selected() ? 'knowledge.retry' : 'knowledge.older') | transloco }}
        </app-button>
      } @else if (!busy() && !rows().length) {
        <p class="quiet">{{ 'knowledge.noHistory' | transloco }}</p>
      }
    </section>
  `,
})
export class KnowledgeHistoryComponent implements OnChanges {
  private readonly api = inject(KnowledgeService);
  private readonly i18n = inject(TranslocoService);
  private readonly toast = inject(AppToastService);
  private readonly destroyRef = inject(DestroyRef);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef).nativeElement;
  private readonly injector = inject(Injector);
  private read?: Subscription;
  private returnFocus?: HTMLElement;
  private restoreScroll?: () => void;
  private stopWatching?: () => void;
  readonly note = input.required<Note>();
  readonly writing = input(false);
  readonly restoring = output<boolean>();
  readonly changed = output<Note>();
  readonly reload = output<void>();
  readonly rows = signal<Version[]>([]);
  readonly cursor = signal<string | null>(null);
  readonly busy = signal(false);
  readonly error = signal('');
  readonly old = signal<Note | null>(null);
  readonly compare = signal(false);
  readonly selected = signal('');

  constructor() {
    this.destroyRef.onDestroy(() => this.stopWatching?.());
    afterNextRender(() => this.host.querySelector('h2')?.focus());
  }

  ngOnChanges(changes: SimpleChanges) {
    const note = changes['note'];
    if (!note || note.previousValue?.version === note.currentValue.version) return;
    this.refresh();
  }

  private refresh() {
    this.read?.unsubscribe();
    this.cursor.set(null);
    this.load();
  }

  load() {
    const n = this.note();
    this.start('');
    const cursor = this.cursor();
    this.read = this.api.versions(n.kb_id, n.id, cursor).pipe(takeUntilDestroyed(this.destroyRef),
      finalize(() => { this.busy.set(false); this.focusAfterRestore(); })).subscribe({
      next: r => {
        this.rows.update(rows => cursor ? [...rows, ...r.versions] : r.versions);
        this.cursor.set(r.cursor);
      },
      error: err => {
        if (!cursor) this.rows.set([]);
        this.error.set(message(err, this.i18n));
      },
    });
  }

  view(row: Version, compare: boolean) {
    const n = this.note();
    this.start(row.commit);
    this.compare.set(compare);
    this.read = this.api.note(n.kb_id, n.id, row.commit).pipe(takeUntilDestroyed(this.destroyRef),
      finalize(() => this.busy.set(false))).subscribe({
      next: old => this.old.set(old),
      error: err => this.error.set(message(err, this.i18n)),
    });
  }

  restore(row: Version) {
    const n = this.note();
    if (!window.confirm(this.i18n.translate('knowledge.restoreConfirm', {title: n.title}))) return;
    this.rememberScroll();
    this.returnFocus = this.host.querySelector<HTMLElement>('button:focus') ?? undefined;
    this.restoring.emit(true);
    this.start(row.commit);
    this.api.restore(n.kb_id, n.id, {commit: row.commit, version: n.version}).pipe(
      takeUntilDestroyed(this.destroyRef), finalize(() => {
        this.busy.set(false);
        if (!this.destroyRef.destroyed) this.restoring.emit(false);
      })).subscribe({
      next: saved => {
        this.toast.success(this.i18n.translate('knowledge.restored'));
        this.changed.emit(saved);
        if (n.version === saved.version) this.refresh();
      },
      error: err => {
        if (err.status === 412) {
          this.toast.warning(this.i18n.translate('knowledge.restoreChanged'));
          this.reload.emit();
        } else {
          this.error.set(message(err, this.i18n));
          this.focusAfterRestore();
        }
      },
    });
  }

  // Collapsing a comparison can clamp scrollTop before restored pictures have a size.
  private rememberScroll() {
    this.stopWatching?.();
    const page = this.host.closest('app-project-detail-page');
    const note = this.host.closest('app-knowledge-note');
    if (!page || !note) return;
    const top = page.scrollTop;
    const events = new AbortController();
    const observer = new ResizeObserver(() => keep());
    const stop = () => {
      observer.disconnect();
      events.abort();
      this.restoreScroll = undefined;
      this.stopWatching = undefined;
    };
    const keep = () => {
      page.scrollTop = top;
      if (page.scrollTop === top) stop();
    };
    for (const event of ['pointerdown', 'wheel', 'touchstart', 'keydown']) {
      page.addEventListener(event, stop, {capture: true, signal: events.signal});
    }
    this.restoreScroll = () => {
      observer.observe(note);
      keep();
    };
    this.stopWatching = stop;
  }

  private focusAfterRestore() {
    const button = this.returnFocus;
    this.returnFocus = undefined;
    if ((!button && !this.restoreScroll) || this.destroyRef.destroyed) return;
    afterNextRender(() => {
      if (button && document.activeElement === document.body) {
        (button.isConnected ? button : this.host.querySelector('h2'))?.focus({preventScroll: true});
      }
      this.restoreScroll?.();
    }, {injector: this.injector});
  }

  private start(commit: string) {
    this.selected.set(commit);
    this.busy.set(true);
    this.error.set('');
    this.old.set(null);
  }
}
