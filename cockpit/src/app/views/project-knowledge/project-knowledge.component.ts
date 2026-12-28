import {
  ChangeDetectionStrategy, Component, DestroyRef, ElementRef, Injector, OnChanges, SimpleChanges,
  afterNextRender, computed, inject, input, signal, viewChild,
} from '@angular/core';
import {Router, RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {Subscription} from 'rxjs';
import {Base, Note} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {AppButtonComponent} from '../../ui/button';
import {AppToastService} from '../../ui/toast';
import {KnowledgeDeletedComponent} from './knowledge-deleted.component';
import {KnowledgeEditorComponent} from './knowledge-editor.component';
import {detail, message} from './knowledge-error';
import {KnowledgeListComponent} from './knowledge-list.component';
import {KnowledgeNoteComponent} from './knowledge-note.component';

@Component({
  selector: 'app-project-knowledge',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [AppButtonComponent, RouterLink, TranslocoPipe, KnowledgeListComponent,
    KnowledgeNoteComponent, KnowledgeEditorComponent, KnowledgeDeletedComponent],
  styleUrl: './knowledge.scss',
  template: `
    @if (error() && !editing()) {
      <div class="row" role="alert">
        @if (noteId()) {
          <a [routerLink]="['/projects', project()]" [queryParams]="{tab:'knowledge'}">{{ 'knowledge.back' | transloco }}</a>
        }
        <span class="error">{{ error() }}</span>
        <app-button variant="secondary" (clicked)="reload()">{{ 'knowledge.retry' | transloco }}</app-button>
      </div>
    } @else if (base(); as b) {
      @if (editing()) {
        <app-knowledge-editor [base]="b" [note]="note()" (cancel)="cancel()" (current)="note.set($event)" (saved)="saved($event)" />
      } @else if (noteId()) {
        @if (note(); as n) {
          <app-knowledge-note [note]="n" [filesSupported]="!!b.limits?.file_bytes" (edit)="editing.set(true)"
            (changed)="update($event)" (reload)="reload(true)" (deleted)="removed(n)" />
        } @else { <p role="status">{{ 'knowledge.loading' | transloco }}</p> }
      } @else if (deleted()) {
        <app-knowledge-deleted [base]="b" (back)="back()" (restored)="saved($event)" />
      }
      @if (visitedList) {
        <div [hidden]="!!noteId() || editing() || deleted()">
          <app-knowledge-list [base]="b" (create)="editing.set(true)" (deleted)="deleted.set(true)" />
        </div>
      }
    } @else { <p role="status">{{ 'knowledge.loading' | transloco }}</p> }
  `,
})
export class ProjectKnowledgeComponent implements OnChanges {
  private readonly api = inject(KnowledgeService);
  private readonly toast = inject(AppToastService);
  private readonly i18n = inject(TranslocoService);
  private readonly router = inject(Router);
  private readonly injector = inject(Injector);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  private readonly editor = viewChild(KnowledgeEditorComponent);
  private readonly destroyRef = inject(DestroyRef);
  private request = new Subscription();
  private undo?: {id: string; toast: number};
  readonly project = input.required<string>();
  readonly noteId = input<string | null>(null);
  readonly base = signal<Base | null>(null);
  readonly note = signal<Note | null>(null);
  readonly deleted = signal(false);
  readonly editing = signal(false);
  private readonly failure = signal<unknown>(null);
  readonly error = computed(() => {
    const err = this.failure();
    if (!err) return '';
    const id = this.noteId();
    if (id && detail(err).code === 'not_found') {
      const skipped = this.base()?.index.skipped.filter(file => file.path.endsWith('/' + id + '.md'));
      if (skipped?.length === 1) return this.i18n.translate('knowledge.broken', {path: skipped[0].path});
    }
    return message(err, this.i18n);
  });
  visitedList = false;

  constructor() {
    this.destroyRef.onDestroy(() => this.request.unsubscribe());
  }

  ngOnChanges(changes: SimpleChanges) {
    this.editing.set(false);
    this.deleted.set(false);
    if (changes['project']) {
      this.base.set(null);
      this.visitedList = false;
    }
    if (!this.noteId()) this.visitedList = true;
    this.reload();
  }

  reload(inPlace = false) {
    this.request.unsubscribe();
    this.request = new Subscription();
    if (!inPlace) this.note.set(null);
    this.failure.set(null);
    const error = (err: unknown) => this.failure.set(err);
    const id = this.noteId();
    if (!this.base() || !id) {
      this.request.add(this.api.base(this.project()).subscribe({next: b => this.base.set(b), error}));
    }
    if (id) {
      this.request.add(this.api.note(this.project(), id).subscribe({
        next: n => {
          this.note.set(n);
          if (!inPlace) this.focus('.edit button, h2');
        },
        error,
      }));
    }
  }

  update(note: Note) {
    const previous = this.note();
    if (previous?.id !== note.id || previous.kb_id !== note.kb_id) return;
    if (note.links?.outgoing && note.links.incoming) {
      this.note.set(note);
    } else if (previous.path === note.path && previous.body === note.body) {
      this.note.set({...note, links: previous.links});
    } else {
      this.note.set(note);
      // Writes include link counts. Only add names for the version still on screen.
      this.request.add(this.api.note(note.kb_id, note.id).subscribe({
        next: full => {
          if (this.note() === note && full.version === note.version) this.note.set({...note, links: full.links});
        },
        error: err => this.toast.warning(message(err, this.i18n)),
      }));
    }
  }

  canLeave(): boolean {
    return this.editor()?.canLeave() ?? true;
  }

  cancel() {
    if (!this.canLeave()) return;
    this.editing.set(false);
    if (this.note() && !this.note()?.links) this.reload();
    this.focus(this.note() ? '.edit button' : '.new button');
  }

  back() {
    this.deleted.set(false);
    this.focus('app-knowledge-list app-button button');
  }

  saved(note: Note) {
    if (this.undo?.id === note.id) this.toast.dismiss(this.undo.toast);
    this.editing.set(false);
    if (this.noteId() === note.id) this.reload();
    else this.open(note.kb_id, note.id);
  }

  removed(n: Note) {
    this.open(n.kb_id, null);
    const toast = this.toast.show(this.i18n.translate('knowledge.removed', {title: n.title}), {
      duration: 12000,
      action: {
        label: this.i18n.translate('knowledge.undo'),
        run: () => this.api.restore(n.kb_id, n.id).subscribe({
          next: () => {
            if (!this.destroyRef.destroyed && this.project() === n.kb_id && !this.noteId() && !this.editing()) {
              this.open(n.kb_id, n.id);
            } else this.toast.success(this.i18n.translate('knowledge.restored'));
          },
          error: err => this.toast.danger(message(err, this.i18n)),
        }),
      },
    });
    this.undo = {id: n.id, toast};
  }

  private open(project: string, note: string | null) {
    void this.router.navigate(['/projects', project], {queryParams: {tab: 'knowledge', note}});
  }

  private focus(selector: string) {
    afterNextRender(() => this.host.nativeElement.querySelector<HTMLElement>(selector)?.focus(), {injector: this.injector});
  }
}
