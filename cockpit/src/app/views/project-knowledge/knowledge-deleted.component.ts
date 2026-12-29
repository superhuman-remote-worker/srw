import {afterNextRender, ChangeDetectionStrategy, Component, DestroyRef, ElementRef, OnInit, inject, input, output, signal} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {EMPTY, expand, filter, finalize, map, switchMap, take, throwIfEmpty} from 'rxjs';
import {Base, DeletedNote, Note} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {AppButtonComponent} from '../../ui/button';
import {AppInputComponent} from '../../ui/input';
import {KnowledgeDatePipe} from './knowledge-date.pipe';
import {detail, message} from './knowledge-error';

@Component({
  selector: 'app-knowledge-deleted',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [KnowledgeDatePipe, TranslocoPipe, AppButtonComponent, AppInputComponent],
  styleUrl: './knowledge.scss',
  template: `
    <div class="stack">
      <div class="row">
        <app-button variant="ghost" (clicked)="back.emit()">{{ 'knowledge.back' | transloco }}</app-button>
        <h2 tabindex="-1">{{ 'knowledge.deleted' | transloco }}</h2>
      </div>
      @for (n of rows(); track n.id) {
        <article class="panel stack">
          <div class="row">
            <span class="kind">{{ 'knowledge.types.' + n.type | transloco }}</span>
            <h3>{{ n.title }}</h3>
            <time class="end">{{ n.deleted_at | knowledgeDate }}</time>
          </div>
          <div class="quiet">{{ n.path }}</div>
          @if (taken() === n.id) {
            <div>
              <label for="kb-restore-path">{{ 'knowledge.otherPath' | transloco }}</label>
              <app-input inputId="kb-restore-path" [(value)]="path" [disabled]="busy()" />
            </div>
          }
          <div class="row">
            <app-button variant="secondary" [disabled]="busy()" (clicked)="view(n)">{{ 'knowledge.view' | transloco }}</app-button>
            @if (base().access.can_edit) {
              <app-button [disabled]="busy()" (clicked)="restore(n)">{{ 'knowledge.restore' | transloco }}</app-button>
            }
          </div>
          @if (selected() === n.id) {
            @if (old(); as note) { <pre>{{ note.body }}</pre> }
            @if (error()) { <p role="alert" class="error">{{ error() }}</p> }
          }
        </article>
      }
      @if (busy()) { <p role="status">{{ 'knowledge.loading' | transloco }}</p> }
      @if (error() && !selected()) { <p class="error" role="alert">{{ error() }}</p> }
      @if (cursor() || (error() && !selected())) {
        <app-button [disabled]="busy()" variant="secondary" (clicked)="load()">
          {{ (error() && !selected() ? 'knowledge.retry' : 'knowledge.more') | transloco }}
        </app-button>
      } @else if (!busy() && !rows().length) {
        <p class="quiet">{{ 'knowledge.noDeleted' | transloco }}</p>
      }
    </div>
  `,
})
export class KnowledgeDeletedComponent implements OnInit {
  private readonly api = inject(KnowledgeService);
  private readonly i18n = inject(TranslocoService);
  private readonly destroyRef = inject(DestroyRef);
  readonly base = input.required<Base>();
  readonly restored = output<Note>();
  readonly back = output<void>();
  readonly rows = signal<DeletedNote[]>([]);
  readonly cursor = signal<string | null>(null);
  readonly selected = signal('');
  readonly old = signal<Note | null>(null);
  readonly busy = signal(false);
  readonly taken = signal('');
  readonly path = signal('');
  readonly error = signal('');

  constructor() {
    const host = inject<ElementRef<HTMLElement>>(ElementRef);
    afterNextRender(() => host.nativeElement.querySelector('h2')?.focus());
  }

  ngOnInit() {
    this.load();
  }

  load() {
    this.start('');
    this.api.deleted(this.base().id, this.cursor()).pipe(takeUntilDestroyed(this.destroyRef),
      finalize(() => this.busy.set(false))).subscribe({
      next: r => {
        this.rows.update(rows => [...rows, ...r.notes]);
        this.cursor.set(r.cursor);
      },
      error: err => this.error.set(message(err, this.i18n)),
    });
  }

  view(n: DeletedNote) {
    this.start(n.id);
    const base = this.base().id;
    this.api.versions(base, n.id).pipe(
      expand(r => r.cursor && !r.versions.some(v => v.version) ? this.api.versions(base, n.id, r.cursor) : EMPTY),
      map(r => r.versions.find(v => !!v.version)),
      filter(v => !!v),
      take(1),
      throwIfEmpty(),
      switchMap(v => this.api.note(base, n.id, v.commit)),
      takeUntilDestroyed(this.destroyRef),
      finalize(() => this.busy.set(false)),
    ).subscribe({
      next: old => this.old.set(old),
      error: err => this.error.set(message(err, this.i18n)),
    });
  }

  restore(n: DeletedNote) {
    this.start(n.id);
    const fields = this.taken() === n.id ? {path: this.path()} : {};
    this.api.restore(this.base().id, n.id, fields).pipe(takeUntilDestroyed(this.destroyRef),
      finalize(() => this.busy.set(false))).subscribe({
      next: note => this.restored.emit(note),
      error: err => {
        if (detail(err).code === 'path_exists') {
          if (this.taken() !== n.id) this.path.set(n.path);
          this.taken.set(n.id);
          this.error.set(this.i18n.translate('knowledge.taken'));
          return;
        }
        this.error.set(message(err, this.i18n));
      },
    });
  }

  private start(id: string) {
    this.busy.set(true);
    this.selected.set(id);
    this.old.set(null);
    this.error.set('');
  }
}
