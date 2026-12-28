import {
  ChangeDetectionStrategy, Component, computed, effect, inject, input, linkedSignal, model, signal, untracked,
} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {
  MEMORY_SECTIONS,
  MemoryHistoryEntry,
  MemoryNote,
  MemoryOperation,
  MemorySource,
} from '../../core/services/personal-memory.service';
import {DEFAULT_PROJECT_MEMORY_SECTION, projectMemorySections} from '../../core/services/project-memories.service';
import {AppButtonComponent} from '../../ui/button';
import {AppInputComponent} from '../../ui/input';
import {AppSelectComponent} from '../../ui/select';
import {MEMORY_SECTION_STYLES} from './memory-section.styles';

/** One heading of the note with the lines under it, as the file holds them. */
export interface MemorySection {
  heading: string | null;
  lines: string[];
}

const HEADING = /^#{1,6}\s+(.*?)\s*#*\s*$/;

/** The note as headings and lines; blank lines dropped, order kept. */
export function memorySections(content: string): MemorySection[] {
  const sections: MemorySection[] = [];
  let current: MemorySection = {heading: null, lines: []};
  for (const raw of content.split('\n')) {
    const line = raw.trimEnd();
    if (!line.trim()) continue;
    const match = HEADING.exec(line.trim());
    if (match) {
      if (current.heading !== null || current.lines.length) sections.push(current);
      current = {heading: match[1], lines: []};
    } else {
      current.lines.push(line);
    }
  }
  if (current.heading !== null || current.lines.length) sections.push(current);
  return sections.filter((section) => section.lines.length > 0);
}

/** A line without its bullet, for the edit field. The date is added again. */
export function lineText(line: string): string {
  return line
    .replace(/^\s*[-*+]\s+/, '')
    .replace(/\s*\(\d{4}-\d{2}-\d{2}\)\s*$/, '');
}

/** The server's action names; the history shows each in the page's language. */
const KNOWN_ACTIONS = new Set(['add', 'replace', 'remove', 'edit', 'clear', 'restore']);

/** Why there is no memory to read, where a project's differs from a person's. */
const PROJECT_REASONS = new Set(['no_vault', 'legacy_vault', 'foreign_vault', 'file_missing', 'file_unreadable', 'deleted']);

/** The translation key of why a person's own note, or a project's memories,
 *  are not there. */
export function memoryReasonKey(reason: string | null, own: boolean): string {
  if (own) return `settings.memory.reasons.${reason ?? 'switched_off'}`;
  return `projectMemories.reasons.${reason && PROJECT_REASONS.has(reason) ? reason : 'other'}`;
}

interface SavedSummary {
  used: number;
  max: number;
  added: string[];
  removed: string[];
}

/**
 * One memory: read it, change it line by line (the same operations the agent
 * uses, so dating and limits are the server's), its git history, and an
 * earlier version back. A person's own note (Settings → Memory) and a
 * project's named memory (the project's Memories tab) are the same text with
 * another `source`; `name` says whose it is, null for the reader's own.
 *
 * A save sends the version the page shows; when the text moved meanwhile the
 * server answers 409 and the current text is shown, keeping what was typed.
 *
 * What the host adds between the banner and the text goes into its content.
 */
@Component({
  selector: 'app-memory-note',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [RouterLink, TranslocoPipe, AppButtonComponent, AppInputComponent, AppSelectComponent],
  template: `
    @if (error(); as err) {
      <div class="error-banner" role="alert">{{ err }}</div>
    }

    @if (loading()) {
      <p class="empty-state">{{ (own() ? 'settings.memory.loading' : 'projectMemories.loadingOne') | transloco }}</p>
    } @else if (note(); as n) {
      @if (!n.available) {
        <div class="notice-banner" role="status" data-testid="memory-unavailable">
          {{ 'settings.memory.unavailable' | transloco: {reason: (reasonKey(n) | transloco)} }}
          @if (canWriteBack()) {
            <app-button size="sm" [disabled]="busy()" (clicked)="restore(null)">
              {{ (own() ? 'settings.memory.writeBack' : 'projectMemories.writeBack') | transloco }}
            </app-button>
          }
        </div>
      }

      <ng-content />

      <section class="memory-section">
        <div class="section-head">
          <h2 class="section-title">
            @if (own()) {
              {{ 'settings.memory.noteTitle' | transloco }}
            } @else {
              {{ 'projectMemories.noteTitle' | transloco: {name: name()} }}
            }
          </h2>
          <span class="usage">
            {{ 'settings.memory.usage' | transloco: {used: n.used.lines, max: n.limits.lines} }}
          </span>
        </div>
        @if (n.over_limits) {
          <p class="warning">{{ 'settings.memory.overLimits' | transloco }}</p>
        }
        @if (conflict()) {
          <p class="warning" role="alert" data-testid="memory-conflict">
            {{ (own() ? 'settings.memory.conflict' : 'projectMemories.conflict') | transloco }}
          </p>
        }
        @if (result(); as r) {
          <div class="result" role="status">
            <p>{{ (own() ? 'settings.memory.saved' : 'projectMemories.saved') | transloco: {used: r.used, max: r.max} }}</p>
            @if (r.added.length) {
              <p>{{ 'settings.memory.added' | transloco }}</p>
              <ul>
                @for (line of r.added; track $index) {
                  <li>{{ line }}</li>
                }
              </ul>
            }
            @if (r.removed.length) {
              <p>{{ 'settings.memory.removed' | transloco }}</p>
              <ul>
                @for (line of r.removed; track $index) {
                  <li>{{ line }}</li>
                }
              </ul>
            }
          </div>
        }

        @if (sections().length === 0) {
          <p class="empty-state">{{ (own() ? 'settings.memory.empty' : 'projectMemories.emptyOne') | transloco }}</p>
        }
        @for (section of sections(); track $index) {
          <div class="note-section">
            @if (section.heading) {
              <h3 class="note-heading">{{ section.heading }}</h3>
            }
            <ul class="note-lines">
              @for (line of section.lines; track line) {
                <li class="note-line">
                  @if (editing() === line) {
                    <app-input
                      size="sm"
                      [(value)]="editText"
                      [ariaLabel]="'settings.memory.editLabel' | transloco"
                    />
                    <app-button size="sm" variant="primary" [disabled]="busy()" (clicked)="saveEdit(line)">
                      {{ 'common.save' | transloco }}
                    </app-button>
                    <app-button size="sm" variant="ghost" (clicked)="cancelEdit()">
                      {{ 'common.cancel' | transloco }}
                    </app-button>
                  } @else {
                    <span class="line-text">{{ line }}</span>
                    @if (changeable()) {
                      <app-button size="sm" variant="ghost" [disabled]="busy()" (clicked)="startEdit(line)">
                        {{ 'common.edit' | transloco }}
                      </app-button>
                      <app-button size="sm" variant="danger" [disabled]="busy()" (clicked)="remove(line)">
                        {{ 'common.delete' | transloco }}
                      </app-button>
                    }
                  }
                </li>
              }
            </ul>
          </div>
        }

        @if (changeable()) {
          <div class="add-row">
            <app-input
              size="sm"
              [(value)]="newText"
              [placeholder]="(own() ? 'settings.memory.addPlaceholder' : 'projectMemories.addPlaceholder') | transloco"
              [ariaLabel]="(own() ? 'settings.memory.addPlaceholder' : 'projectMemories.addPlaceholder') | transloco"
            />
            <app-select size="sm" [fullWidth]="false" [value]="newSection()" (changed)="newSection.set($event ?? defaultSection())">
              @for (heading of headings(); track heading) {
                <option [value]="heading">{{ heading }}</option>
              }
            </app-select>
            <app-button size="sm" variant="primary" [disabled]="!canEdit() || !newText().trim()" (clicked)="add()">
              {{ 'settings.memory.add' | transloco }}
            </app-button>
          </div>
        }
      </section>

      <section class="memory-section">
        <div class="section-head">
          <h2 class="section-title">{{ 'settings.memory.historyTitle' | transloco }}</h2>
          @if (history() === null) {
            <app-button size="sm" variant="ghost" (clicked)="loadHistory(1)">
              {{ 'settings.memory.showHistory' | transloco }}
            </app-button>
          }
        </div>
        @if (history(); as entries) {
          @if (entries.length === 0) {
            <p class="empty-state">{{ 'settings.memory.noHistory' | transloco }}</p>
          }
          <ul class="history">
            @for (entry of entries; track entry.commit) {
              <li class="history-row">
                <span class="history-at">{{ formatDate(entry.at) }}</span>
                <span class="history-who">{{ writerKey(entry) | transloco }}</span>
                @if (entry.action) {
                  <span class="history-action">{{ actionKey(entry.action) | transloco }}</span>
                }
                @if (entry.session_id) {
                  <a [routerLink]="['/sessions', entry.session_id]">{{ 'settings.memory.session' | transloco }}</a>
                }
                @if (entry.job_id) {
                  <a [routerLink]="['/jobs', entry.job_id]">{{ 'projectMemories.job' | transloco }}</a>
                }
                <app-button size="sm" variant="ghost" (clicked)="showVersion(entry.commit)">
                  {{ 'settings.memory.view' | transloco }}
                </app-button>
                @if (changeable()) {
                  <app-button size="sm" variant="ghost" [disabled]="busy()" (clicked)="restore(entry.commit)">
                    {{ 'settings.memory.restore' | transloco }}
                  </app-button>
                }
              </li>
            }
          </ul>
          @if (entries.length >= 20) {
            <app-button size="sm" variant="ghost" (clicked)="loadHistory(historyPage() + 1)">
              {{ 'settings.memory.older' | transloco }}
            </app-button>
          }
        }
        @if (shownVersion(); as version) {
          <pre class="version" data-testid="memory-version">{{ version.content }}</pre>
        }
      </section>
    }
  `,
  styles: [MEMORY_SECTION_STYLES, `
    :host {
      display: flex;
      flex-direction: column;
      gap: 20px;
      min-width: 0;
    }

    .section-title {
      flex: 1 1 12rem;
      min-width: 0;
      overflow-wrap: anywhere;
    }

    .usage {
      flex-shrink: 0;
      color: var(--text-muted);
      font-size: 0.85rem;
    }

    .note-heading {
      margin: 12px 0 4px;
      font-size: 0.95rem;
      color: var(--text-secondary);
    }

    .note-lines,
    .history {
      list-style: none;
      margin: 0;
      padding: 0;
      display: flex;
      flex-direction: column;
      gap: 4px;
    }

    .note-line,
    .history-row {
      display: flex;
      align-items: center;
      flex-wrap: wrap;
      gap: 8px;
    }

    .line-text {
      flex: 1 1 240px;
      min-width: 0;
      overflow-wrap: anywhere;
    }

    .add-row {
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      margin-top: 12px;

      app-input {
        flex: 1 1 240px;
      }
    }

    .history-at {
      color: var(--text-muted);
      font-size: 0.85rem;
      min-width: 150px;
    }

    .history a {
      color: var(--accent-color);
    }

    .history-action {
      font-family: var(--font-mono, monospace);
      font-size: 0.85rem;
    }

    .version {
      margin-top: 12px;
      padding: 12px;
      background: var(--surface-sunken, var(--panel-bg));
      border: 1px solid var(--border-hairline);
      border-radius: var(--radius-surface);
      white-space: pre-wrap;
      overflow-wrap: anywhere;
    }

    .empty-state {
      color: var(--text-muted);
      font-style: italic;
      margin: 0;
    }

    .warning {
      color: var(--warning-text, var(--text-primary));
      margin: 4px 0;
    }

    .result {
      color: var(--text-secondary);
      margin: 4px 0;
      font-size: 0.85rem;
      p {
        margin: 2px 0;
      }
      ul {
        margin: 0 0 4px;
        padding-left: 18px;
        overflow-wrap: anywhere;
      }
    }

    .error-banner,
    .notice-banner {
      padding: 10px 14px;
      border-radius: var(--radius-surface);
      border: 1px solid var(--border-hairline);
      display: flex;
      align-items: center;
      gap: 12px;
      flex-wrap: wrap;
    }

    .error-banner {
      color: var(--danger-text, var(--text-primary));
    }
  `],
})
export class MemoryNoteComponent<T extends MemoryNote = MemoryNote> {
  private readonly transloco = inject(TranslocoService);

  readonly source = input.required<MemorySource<T>>();
  /** Whose memory it is; null = the reader's own note. */
  readonly name = input<string | null>(null);
  /** Whether the reader may change it. */
  readonly editable = input(true);
  /** The text as last read or saved. The host may set what it got itself. */
  readonly note = model<T | null>(null);
  /** The host's own failures show in the same place. */
  readonly error = model<string | null>(null);
  readonly busy = model(false);

  readonly own = computed(() => this.name() === null);
  readonly loading = signal(true);
  readonly conflict = signal(false);
  /** What the last save changed, shown in the page's language. */
  readonly result = signal<SavedSummary | null>(null);

  /** The headings a line can go under, and the one a new line starts with. */
  readonly headings = computed<readonly string[]>(() =>
    this.own() ? MEMORY_SECTIONS : projectMemorySections(this.note()?.content ?? ''));
  readonly defaultSection = computed<string>(() =>
    this.own() ? MEMORY_SECTIONS[1] : DEFAULT_PROJECT_MEMORY_SECTION);
  readonly newText = signal('');
  readonly newSection = linkedSignal(() => this.defaultSection());
  readonly editing = signal<string | null>(null);
  readonly editText = signal('');

  readonly history = signal<MemoryHistoryEntry[] | null>(null);
  readonly historyPage = signal(1);
  readonly shownVersion = signal<{commit: string; content: string} | null>(null);

  readonly sections = computed(() => memorySections(this.note()?.content ?? ''));
  readonly canWriteBack = computed(() => {
    const note = this.note();
    return (
      this.editable() &&
      !!note &&
      !note.available &&
      (note.reason === 'file_missing' || note.reason === 'file_unreadable') &&
      !!note.content.trim()
    );
  });
  /** Whether lines can be changed at all; `canEdit`, whether they can now. */
  readonly changeable = computed(() => this.editable() && this.note()?.available === true);
  readonly canEdit = computed(() => this.changeable() && !this.busy());

  constructor() {
    effect(() => {
      const source = this.source();
      untracked(() => {
        this.note.set(null);
        this.history.set(null);
        this.shownVersion.set(null);
        this.editing.set(null);
        this.newText.set('');
        this.result.set(null);
        this.conflict.set(false);
        void this.load(source);
      });
    });
    // An open history follows every change of the text, whoever made it.
    let shown: string | null | undefined;
    effect(() => {
      const blob = this.note()?.blob;
      untracked(() => {
        if (shown !== undefined && blob !== undefined && blob !== shown && this.history() !== null) void this.loadHistory(1);
        shown = blob;
      });
    });
  }

  async load(source = this.source()): Promise<void> {
    this.loading.set(true);
    this.error.set(null);
    try {
      const note = await source.get();
      if (source === this.source()) this.note.set(note);
    } catch (err) {
      if (source === this.source()) this.error.set(memoryErrorText(err));
    } finally {
      if (source === this.source()) this.loading.set(false);
    }
  }

  async add(): Promise<void> {
    const text = this.newText().trim();
    if (!text) return;
    const ok = await this.apply([{op: 'add', text, section: this.newSection()}]);
    if (ok) this.newText.set('');
  }

  startEdit(line: string): void {
    this.editing.set(line);
    this.editText.set(lineText(line));
  }

  cancelEdit(): void {
    this.editing.set(null);
  }

  async saveEdit(line: string): Promise<void> {
    const text = this.editText().trim();
    if (!text) return;
    const ok = await this.apply([{op: 'replace', line, text}]);
    if (ok) this.editing.set(null);
  }

  async remove(line: string): Promise<void> {
    await this.apply([{op: 'remove', line}]);
  }

  /** One commit; false when it did not land (the reason is shown). */
  private async apply(operations: MemoryOperation[]): Promise<boolean> {
    if (!this.changeable()) return false;
    const source = this.source();
    this.busy.set(true);
    this.conflict.set(false);
    this.result.set(null);
    try {
      const saved = await source.edit(operations, this.note()?.blob ?? null);
      if (source !== this.source()) return false;
      this.note.set(saved);
      this.result.set({
        used: saved.used.lines,
        max: saved.limits.lines,
        added: saved.added ?? [],
        removed: saved.removed ?? [],
      });
      this.error.set(null);
      return true;
    } catch (err) {
      if (source !== this.source()) return false;
      if (err instanceof HttpErrorResponse && err.status === 409 && err.error?.detail?.code === 'stale') {
        this.conflict.set(true);
        this.note.set(err.error.detail.note as T);
      } else {
        this.error.set(memoryErrorText(err));
      }
      return false;
    } finally {
      this.busy.set(false);
    }
  }

  async loadHistory(page = 1): Promise<void> {
    const source = this.source();
    try {
      const answer = await source.history(page);
      if (source !== this.source()) return;
      this.history.set(answer.entries);
      this.historyPage.set(page);
    } catch (err) {
      this.error.set(memoryErrorText(err));
    }
  }

  async showVersion(commit: string): Promise<void> {
    const source = this.source();
    try {
      const version = await source.version(commit);
      if (source === this.source()) this.shownVersion.set(version);
    } catch (err) {
      this.error.set(memoryErrorText(err));
    }
  }

  async restore(commit: string | null): Promise<void> {
    if (!this.editable()) return;
    const own = this.own();
    const question = commit
      ? this.transloco.translate(own ? 'settings.memory.restoreConfirm' : 'projectMemories.restoreConfirm')
      : this.transloco.translate(own ? 'settings.memory.writeBackConfirm' : 'projectMemories.writeBackConfirm');
    if (!window.confirm(question)) return;
    const source = this.source();
    this.busy.set(true);
    try {
      const note = await source.restore(commit);
      if (source !== this.source()) return;
      this.note.set(note);
      this.shownVersion.set(null);
      this.error.set(null);
    } catch (err) {
      this.error.set(memoryErrorText(err));
    } finally {
      this.busy.set(false);
    }
  }

  /** What a change did, in the page's words. */
  actionKey(action: string): string {
    return KNOWN_ACTIONS.has(action) ? `settings.memory.action.${action}` : 'settings.memory.action.edit';
  }

  /** Who made it. A project's memory is changed by several people, and by
   *  jobs as well as sessions. */
  writerKey(entry: MemoryHistoryEntry): string {
    if (entry.outside) return 'settings.memory.writerOutside';
    const writer = entry.writer ?? 'system';
    if (!this.own() && (writer === 'agent' || writer === 'user')) return `projectMemories.writer.${writer}`;
    return `settings.memory.writer.${writer}`;
  }

  reasonKey(note: MemoryNote): string {
    return memoryReasonKey(note.reason, this.own());
  }

  formatDate(value: string | null): string {
    return value ? new Date(value).toLocaleString() : '';
  }
}

/** The server's own sentence for a refused read or save. */
export function memoryErrorText(err: unknown): string {
  if (err instanceof HttpErrorResponse) {
    const detail = err.error?.detail;
    if (typeof detail === 'string') return detail;
    if (detail?.message) return String(detail.message);
    return `${err.status} ${err.statusText}`;
  }
  return String(err);
}
