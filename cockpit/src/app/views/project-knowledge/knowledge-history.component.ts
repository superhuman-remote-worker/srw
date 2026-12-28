import {DatePipe} from '@angular/common';
import {
  ChangeDetectionStrategy, Component, DestroyRef, ElementRef, OnInit, afterNextRender,
  inject, input, output, signal,
} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {finalize} from 'rxjs';
import {Note, Version} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {AppButtonComponent} from '../../ui/button';
import {AppToastService} from '../../ui/toast';
import {KnowledgeCompareComponent} from './knowledge-compare.component';
import {message} from './knowledge-error';

@Component({
  selector: 'app-knowledge-history',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [DatePipe, RouterLink, TranslocoPipe, AppButtonComponent, KnowledgeCompareComponent],
  styleUrl: './knowledge.scss',
  styles: `
    .entry { padding-top: .75rem; border-top: 1px solid var(--border-color); gap: .5rem; }
    .entry .row { column-gap: .75rem; }
  `,
  template: `
    <section class="stack panel">
      <h2 tabindex="-1">{{ 'knowledge.history' | transloco }}</h2>
      @for (row of rows(); track row.commit) {
        <div class="stack entry">
          <div class="row">
            <strong>{{ 'knowledge.changes.' + row.change | transloco }}</strong>
            <time>{{ row.at | date:'yyyy-MM-dd HH:mm' }}</time>
            <span>{{ row.by?.name || row.by?.id || ('knowledge.unknown' | transloco) }}</span>
            @if (row.via) { <span class="quiet">{{ 'knowledge.via.' + row.via | transloco }}</span> }
            @if (row.job_id) { <a [routerLink]="['/jobs', row.job_id]">{{ 'knowledge.job' | transloco }}</a> }
            @if (row.session_id) { <a [routerLink]="['/sessions', row.session_id]">{{ 'knowledge.session' | transloco }}</a> }
          </div>
          @if (row.error) {
            <p class="quiet">{{ 'knowledge.broken' | transloco:{path:row.path} }}</p>
          } @else if (row.version) {
            <div class="row">
              <app-button size="sm" variant="secondary" [disabled]="busy()" (clicked)="view(row, false)">{{ 'knowledge.view' | transloco }}</app-button>
              <app-button size="sm" variant="secondary" [disabled]="busy()" (clicked)="view(row, true)">{{ 'knowledge.compareNow' | transloco }}</app-button>
              @if (note().access.can_edit) {
                <app-button size="sm" variant="ghost" [disabled]="busy()" (clicked)="restore(row)">{{ 'knowledge.restore' | transloco }}</app-button>
              }
            </div>
          }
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
export class KnowledgeHistoryComponent implements OnInit {
  private readonly api = inject(KnowledgeService);
  private readonly i18n = inject(TranslocoService);
  private readonly toast = inject(AppToastService);
  private readonly destroyRef = inject(DestroyRef);
  readonly note = input.required<Note>();
  readonly reload = output<void>();
  readonly rows = signal<Version[]>([]);
  readonly cursor = signal<string | null>(null);
  readonly busy = signal(false);
  readonly error = signal('');
  readonly old = signal<Note | null>(null);
  readonly compare = signal(false);
  readonly selected = signal('');

  constructor() {
    const host = inject<ElementRef<HTMLElement>>(ElementRef);
    afterNextRender(() => host.nativeElement.querySelector('h2')?.focus());
  }

  ngOnInit() {
    this.load();
  }

  load() {
    const n = this.note();
    this.start('');
    this.api.versions(n.kb_id, n.id, this.cursor()).pipe(takeUntilDestroyed(this.destroyRef),
      finalize(() => this.busy.set(false))).subscribe({
      next: r => {
        this.rows.update(rows => [...rows, ...r.versions]);
        this.cursor.set(r.cursor);
      },
      error: err => this.error.set(message(err, this.i18n)),
    });
  }

  view(row: Version, compare: boolean) {
    const n = this.note();
    this.start(row.commit);
    this.compare.set(compare);
    this.api.note(n.kb_id, n.id, row.commit).pipe(takeUntilDestroyed(this.destroyRef),
      finalize(() => this.busy.set(false))).subscribe({
      next: old => this.old.set(old),
      error: err => this.error.set(message(err, this.i18n)),
    });
  }

  restore(row: Version) {
    const n = this.note();
    if (!window.confirm(this.i18n.translate('knowledge.restoreConfirm', {title: n.title}))) return;
    this.start(row.commit);
    this.api.restore(n.kb_id, n.id, {commit: row.commit, version: n.version}).pipe(
      takeUntilDestroyed(this.destroyRef), finalize(() => this.busy.set(false))).subscribe({
      next: () => {
        this.toast.success(this.i18n.translate('knowledge.restored'));
        this.reload.emit();
      },
      error: err => {
        if (err.status === 412) {
          this.toast.warning(this.i18n.translate('knowledge.restoreChanged'));
          this.reload.emit();
        } else this.error.set(message(err, this.i18n));
      },
    });
  }

  private start(commit: string) {
    this.selected.set(commit);
    this.busy.set(true);
    this.error.set('');
    this.old.set(null);
  }
}
