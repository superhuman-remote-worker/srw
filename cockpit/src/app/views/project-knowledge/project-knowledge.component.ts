import {
  ChangeDetectionStrategy, Component, DestroyRef, ElementRef, Injector, OnChanges, SimpleChanges,
  afterNextRender, computed, inject, input, signal, viewChild,
} from '@angular/core';
import {Router, RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {Subscription} from 'rxjs';
import {Base, FileHit, Note} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {AppButtonComponent} from '../../ui/button';
import {AppToastService} from '../../ui/toast';
import {KnowledgeDeletedComponent} from './knowledge-deleted.component';
import {KnowledgeEditorComponent} from './knowledge-editor.component';
import {detail, message} from './knowledge-error';
import {KnowledgeFilePageComponent} from './knowledge-file-page.component';
import {KnowledgeListComponent} from './knowledge-list.component';
import {KnowledgeNoteComponent} from './knowledge-note.component';

@Component({
  selector: 'app-project-knowledge',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [AppButtonComponent, RouterLink, TranslocoPipe, KnowledgeListComponent,
    KnowledgeNoteComponent, KnowledgeEditorComponent, KnowledgeDeletedComponent, KnowledgeFilePageComponent],
  styleUrl: './knowledge.scss',
  template: `
    @if (error() && !editing()) {
      <div class="row" role="alert">
        @if (noteId() || filePath()) {
          <a [routerLink]="['/projects', project()]" [queryParams]="{tab:'knowledge'}">{{ 'knowledge.back' | transloco }}</a>
        }
        <span class="error">{{ error() }}</span>
        <app-button variant="secondary" (clicked)="reload()">{{ 'knowledge.retry' | transloco }}</app-button>
      </div>
    } @else if (base(); as b) {
      @if (editing()) {
        <app-knowledge-editor [base]="b" [note]="note()" (cancelled)="cancel()" (current)="note.set($event)" (saved)="saved($event)" />
      } @else if (filePath(); as path) {
        <app-knowledge-file-page [project]="b.id" [path]="path" [hit]="fileHit" [backNote]="backNote" />
      } @else if (noteId()) {
        @if (note(); as n) {
          <app-knowledge-note [note]="n" [filesSupported]="!!b.limits?.file_bytes" (edit)="editing.set(true)"
            (changed)="update($event)" (reload)="reload(true)" (deleted)="removed(n)" />
        } @else { <p role="status">{{ 'knowledge.loading' | transloco }}</p> }
      } @else if (deleted()) {
        <app-knowledge-deleted [base]="b" (back)="back()" (restored)="saved($event)" />
      }
      @if (visitedList) {
        <div [hidden]="!!noteId() || !!filePath() || editing() || deleted()">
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
  private readonly list = viewChild(KnowledgeListComponent);
  private readonly destroyRef = inject(DestroyRef);
  private request = new Subscription();
  private opening?: Note;
  private undo?: {id: string; toast: number};
  readonly project = input.required<string>();
  readonly noteId = input<string | null>(null);
  readonly filePath = input<string | null>(null);
  fileHit?: FileHit;
  backNote?: string;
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
    if (!this.noteId() && !this.filePath()) this.visitedList = true;
    this.backNote = !changes['project'] && this.filePath() ? changes['noteId']?.previousValue : undefined;
    this.fileHit = !changes['project'] && this.filePath()
      ? this.list()?.files().find(hit => hit.path === this.filePath()) : undefined;
    // The file view is read-only. Keep the search, including expanded results, on return.
    if (changes['filePath']?.previousValue && !this.filePath() && !this.noteId() && this.base()) {
      this.resetRequests();
      this.focus('app-knowledge-list input');
      return;
    }
    const saved = this.opening;
    this.opening = undefined;
    if (saved && saved.kb_id === this.project() && saved.id === this.noteId()) {
      this.resetRequests();
      this.show(saved);
    } else this.reload();
  }

  private resetRequests() {
    this.request.unsubscribe();
    this.request = new Subscription();
    this.failure.set(null);
  }

  reload(inPlace = false) {
    this.resetRequests();
    if (!inPlace) this.note.set(null);
    const error = (err: unknown) => this.failure.set(err);
    const id = this.noteId();
    if (!this.base() || (!id && !this.filePath())) {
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
    const current = this.note();
    if (current?.id === note.id && current.kb_id === note.kb_id) this.show(note, false);
  }

  private show(note: Note, focus = true) {
    this.note.set(note);
    if (focus) this.focus('.edit button, h2');
    if (note.links?.outgoing && note.links.incoming) return;
    this.request.add(this.api.note(note.kb_id, note.id).subscribe({
      next: full => {
        if (this.note() !== note || full.version !== note.version || full.path !== note.path) return;
        if (full.links?.incoming && full.links.outgoing) this.note.set({...note, links: full.links});
      },
      error: err => {
        if (this.note() === note && note.index?.text !== 'pending') this.toast.warning(message(err, this.i18n));
      },
    }));
  }

  canLeave(): boolean {
    return this.editor()?.canLeave() ?? true;
  }

  cancel() {
    if (!this.canLeave()) return;
    this.editing.set(false);
    if (this.editor()?.recovering() && this.noteId()) {
      this.open(this.project(), null);
      return;
    }
    const note = this.note();
    if (note) this.show(note);
    else this.focus('.new button');
  }

  back() {
    this.deleted.set(false);
    this.focus('app-knowledge-list app-button button');
  }

  saved(note: Note) {
    if (this.undo?.id === note.id) this.toast.dismiss(this.undo.toast);
    this.editing.set(false);
    if (this.noteId() === note.id) this.show(note);
    else {
      this.opening = note;
      this.open(note.kb_id, note.id);
    }
  }

  removed(n: Note) {
    this.open(n.kb_id, null);
    const removed = this.i18n.translate('knowledge.removed', {title: n.title});
    if (!n.access.can_edit) {
      this.toast.show(removed);
      return;
    }
    const toast = this.toast.show(removed, {
      duration: 12000,
      action: {
        label: this.i18n.translate('knowledge.undo'),
        run: () => this.api.restore(n.kb_id, n.id).subscribe({
          next: note => {
            if (!this.destroyRef.destroyed && this.project() === n.kb_id && !this.noteId() && !this.filePath() && !this.editing()) {
              this.saved(note);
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
