import {HttpErrorResponse} from '@angular/common/http';
import {
  ChangeDetectionStrategy, Component, DestroyRef, ElementRef, HostListener, Injector,
  OnInit, afterNextRender, computed, inject, input, output, signal,
} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {RouterLink} from '@angular/router';
import {MarkedExtension} from 'marked';
import {MARKED_EXTENSIONS} from 'ngx-markdown';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {firstValueFrom} from 'rxjs';
import {Base, FileEntry, NOTE_TYPES, Note, STATUSES} from '../../core/models/knowledge.model';
import {KnowledgeService} from '../../core/services/knowledge.service';
import {AppButtonComponent} from '../../ui/button';
import {AppInputComponent} from '../../ui/input';
import {AppPresetChipsComponent} from '../../ui/preset-chips';
import {AppSelectComponent} from '../../ui/select';
import {AppTextareaComponent} from '../../ui/textarea';
import {KnowledgeBodyComponent} from './knowledge-body.component';
import {KnowledgeCompareComponent} from './knowledge-compare.component';
import {detail, message} from './knowledge-error';
import {DraftFiles} from './draft-files';
import {NoteDraft} from './note-draft';

@Component({
  selector: 'app-knowledge-editor',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [RouterLink, TranslocoPipe, AppInputComponent, AppPresetChipsComponent, AppSelectComponent, AppTextareaComponent,
    AppButtonComponent, KnowledgeBodyComponent, KnowledgeCompareComponent],
  templateUrl: './knowledge-editor.component.html',
  styleUrl: './knowledge.scss',
  styles: `
    .editor-head {
      position: sticky; top: 0; z-index: 2; background: var(--panel-bg);
      padding-block: .625rem; margin-block: -.625rem 0;
      border-bottom: 1px solid var(--border-color);
    }
    @media (max-width: 520px) { .editor-head h2 { font-size: 1rem; } }
    fieldset { border: none; margin: 0; padding: 0; min-width: 0; }
    .warning { background: var(--warning-tint); padding: .75rem; border-radius: var(--radius-control); }
    .feedback:empty { display: none; }
    .feedback:focus { outline: none; }
    .suggestions, .details { margin-top: .5rem; }
    .tag { cursor: pointer; border: 1px solid var(--border-color); }
    .text { gap: .5rem; }
    app-textarea { font-family: var(--font-mono); }
    :host ::ng-deep app-textarea textarea.app-textarea__field[data-size] {
      field-sizing: content; min-height: 20rem; max-height: 70vh; tab-size: 2;
    }
    app-knowledge-body { min-height: 20rem; }
  `,
})
export class KnowledgeEditorComponent implements OnInit {
  private readonly api = inject(KnowledgeService);
  private readonly i18n = inject(TranslocoService);
  private readonly destroyRef = inject(DestroyRef);
  private readonly injector = inject(Injector);
  private readonly host = inject<ElementRef<HTMLElement>>(ElementRef);
  readonly base = input.required<Base>();
  readonly note = input.required<Note | null>();
  readonly cancelled = output<void>();
  readonly saved = output<Note>();
  readonly current = output<Note>();
  readonly draft = new NoteDraft();
  readonly attachments = new DraftFiles(this.draft, inject<MarkedExtension[]>(MARKED_EXTENSIONS, {optional: true}) ?? []);
  readonly types = NOTE_TYPES.filter(t => t !== 'datasource');
  readonly statuses = STATUSES;
  readonly error = signal('');
  readonly field = signal('');
  readonly existing = signal<Note | null>(null);
  readonly preview = signal(false);
  readonly previewNote = computed(() => ({
    id: this.draft.original()?.id ?? '', body: this.draft.value().body,
    draftPreview: {
      folder: this.attachments.folder(), files: this.files(),
      local: new Map(this.attachments.items().map(item => [item.ref, item.file])),
    },
  }));
  readonly recovering = signal(false);
  readonly busy = signal(false);
  readonly locked = computed(() => this.busy() || !!this.draft.retry());
  readonly canSave = computed(() => !this.busy() && !!this.draft.value().title.trim() && this.draft.dirty());
  readonly files = signal<FileEntry[]>([]);
  readonly filesFailed = signal(false);
  readonly uploadUnknown = signal(false);
  readonly folders = computed(() => {
    const folders = new Set(['knowledge']);
    for (const file of this.files()) {
      let dir = file.path;
      while (dir.includes('/')) {
        dir = dir.slice(0, dir.lastIndexOf('/'));
        folders.add(dir);
      }
    }
    return [...folders].sort();
  });
  readonly folderChoices = computed(() => {
    const typed = this.draft.value().folder;
    const all = this.folders();
    const fitting = all.filter(folder => folder.startsWith(typed));
    return (fitting.length > 1 || !all.includes(typed) ? fitting : all).slice(0, 8)
      .map(folder => ({value: folder, label: folder}));
  });
  readonly suggest = signal(false);
  readonly suggestions = computed(() => {
    const tags = this.draft.value().tags.split(',').map(t => t.trim().toLowerCase());
    const prefix = tags.pop()!;
    return Object.keys(this.base().tags).filter(t =>
      !tags.includes(t.toLowerCase()) && t.toLowerCase().startsWith(prefix)).slice(0, 8);
  });
  private escapeTab = false;

  ngOnInit() {
    this.draft.reset(this.note());
    this.loadFiles();
    this.focus('#kb-title');
  }

  loadFiles() {
    this.filesFailed.set(false);
    this.api.files(this.base().id).pipe(takeUntilDestroyed(this.destroyRef)).subscribe({
      next: files => this.files.set(files),
      error: () => this.filesFailed.set(true),
    });
  }

  hideTags(event: FocusEvent) {
    if (!(event.relatedTarget as HTMLElement | null)?.closest('.suggestions')) this.suggest.set(false);
  }

  addTag(tag: string) {
    const value = this.draft.value().tags;
    this.draft.update({tags: value.slice(0, value.lastIndexOf(',') + 1) + (value.includes(',') ? ' ' : '') + tag + ', '});
    this.focus('#kb-tags');
  }

  canLeave(): boolean {
    return !this.draft.dirty() || window.confirm(this.i18n.translate('knowledge.discard'));
  }

  @HostListener('window:beforeunload', ['$event'])
  unload(event: BeforeUnloadEvent) {
    if (this.draft.dirty()) {
      event.preventDefault();
      event.returnValue = true;
    }
  }

  @HostListener('document:keydown', ['$event'])
  shortcut(event: KeyboardEvent) {
    if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === 's') {
      event.preventDefault();
      if (!this.draft.conflict() || this.draft.retry()) void this.save();
    }
  }

  bodyKey(event: KeyboardEvent) {
    const field = event.target as HTMLTextAreaElement;
    if ((event.ctrlKey || event.metaKey) && !event.shiftKey && event.key.toLowerCase() === 'z' &&
        !this.locked() && this.attachments.undoInsertion(field)) {
      event.preventDefault();
      return;
    }
    const escape = this.escapeTab;
    this.escapeTab = event.key === 'Escape';
    if (event.key !== 'Tab' || escape || event.shiftKey || event.ctrlKey || event.metaKey) return;
    const pos = field.selectionStart;
    const start = field.value.lastIndexOf('\n', pos - 1) + 1;
    if (!/^\s*(?:[-*+]|\d+[.)])\s/.test(field.value.slice(start).split('\n', 1)[0])) return;
    event.preventDefault();
    field.setRangeText('  ', start, start, 'preserve');
    this.draft.update({body: field.value});
  }

  useCurrent() {
    const current = this.draft.conflict();
    if (!current || !window.confirm(this.i18n.translate('knowledge.replace'))) return;
    this.draft.reset(current);
    this.current.emit(current);
    this.attachments.clear();
    this.error.set('');
    this.field.set('');
    this.preview.set(false);
    this.focus('#kb-body');
  }

  async save(overwrite = false) {
    if (!this.canSave() || (this.draft.conflict() && !overwrite && !this.draft.retry())) return;
    this.busy.set(true);
    this.uploadUnknown.set(false);
    this.field.set('');
    this.error.set('');
    if (!this.draft.retry()) {
      try {
        await this.attachments.send(this.api, this.base().id, this.destroyRef);
      } catch (error) {
        if (this.destroyRef.destroyed) return;
        this.busy.set(false);
        if (error instanceof HttpErrorResponse && (!error.status || error.status === 503) &&
            this.attachments.items().some(item => item.uncertain)) {
          this.uploadUnknown.set(true);
        } else this.report(error);
        this.focus(this.field() ? '#kb-' + this.field() : '.feedback');
        return;
      }
    }
    if (this.destroyRef.destroyed) return;
    const sent = this.draft.retry() ?? this.draft.request();
    try {
      const saved = await firstValueFrom(this.api.save(this.base().id, this.draft.original()?.id ?? null, sent));
      if (this.destroyRef.destroyed) return;
      if (saved.deleted) {
        const value = this.draft.value();
        this.draft.reset(null);
        this.draft.update(value);
        this.recovering.set(true);
        this.focus('.feedback');
        return;
      }
      this.draft.reset(saved);
      this.saved.emit(saved);
    } catch (err) {
      if (this.destroyRef.destroyed) return;
      if (!(err instanceof HttpErrorResponse && this.draft.refused(err, sent))) this.report(err);
      this.focus(this.field() ? '#kb-' + this.field() : '.feedback');
    } finally {
      this.busy.set(false);
    }
  }

  paste(event: ClipboardEvent) {
    if (!event.clipboardData?.files.length || !this.base().limits?.file_bytes) return;
    event.preventDefault();
    this.add(event.clipboardData.files, true);
  }

  drag(event: DragEvent) {
    if (event.dataTransfer?.types.includes('Files')) event.preventDefault();
  }

  drop(event: DragEvent) {
    if (!event.dataTransfer?.files.length) return;
    event.preventDefault();
    this.add(event.dataTransfer.files);
  }

  add(files: FileList | null, pasted = false) {
    const limit = this.base().limits?.file_bytes;
    const area = this.host.nativeElement.querySelector('textarea');
    if (!area || !files || !limit || this.locked() || this.preview()) return;
    this.error.set('');
    this.field.set('');
    const selection = {before: area.value, start: area.selectionStart, end: area.selectionEnd};
    let native = true;
    for (const file of Array.from(files)) {
      if (file.size > limit) {
        this.error.set(this.i18n.translate('knowledge.tooLarge', {name: file.name, size: limit}));
        this.field.set('body');
        continue;
      }
      const text = this.attachments.add(file, pasted, this.files());
      area.focus();
      if (!document.execCommand?.('insertText', false, text)) {
        native = false;
        area.setRangeText(text, area.selectionStart, area.selectionEnd, 'end');
      }
      this.draft.update({body: area.value});
    }
    this.attachments.rememberInsertion(selection, area.value, native);
    area.focus();
  }

  private report(err: unknown) {
    this.error.set(message(err, this.i18n));
    const {code, note} = detail(err);
    if (code === 'id_exists') {
      this.field.set('title');
      this.existing.set(note ?? null);
    } else if ((code === 'path_exists' || code === 'invalid_path') && !this.draft.original()) {
      this.field.set('folder');
    } else if (code === 'invalid_header' || code === 'note_too_large') {
      this.field.set('body');
      this.preview.set(false);
    }
  }

  private focus(selector: string) {
    afterNextRender(() => this.host.nativeElement.querySelector<HTMLElement>(selector)?.focus(), {injector: this.injector});
  }
}
