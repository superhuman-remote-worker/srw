import {ChangeDetectionStrategy, Component, OnInit, computed, inject, signal} from '@angular/core';
import {HttpErrorResponse} from '@angular/common/http';
import {RouterLink} from '@angular/router';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {
  MEMORY_SECTIONS,
  MemoryHistoryEntry,
  MemoryOperation,
  PersonalMemoryNote,
  PersonalMemoryService,
} from '../../../core/services/personal-memory.service';
import {SidebarToggleComponent} from '../../../shell/sidebar-toggle/sidebar-toggle.component';
import {AppButtonComponent} from '../../../ui/button';
import {AppInputComponent} from '../../../ui/input';
import {AppSelectComponent} from '../../../ui/select';
import {AppSwitchComponent} from '../../../ui/switch';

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

/**
 * Settings → Memory: the note the user's sessions keep about them
 * (personal memory). It lives in the user's personal vault as
 * memory/MEMORY.md; this page reads it, changes it line by line (the same
 * operations the agent uses, so dating and limits are the server's), pauses
 * it, shows its git history, restores a version and deletes it all.
 *
 * A save sends the version the page shows; when the note moved meanwhile
 * the server answers 409 and the page reloads the note, keeping what the
 * user typed.
 */
/** The server's action names; the history shows each in the page's language. */
const KNOWN_ACTIONS = new Set(['add', 'replace', 'remove', 'edit', 'clear', 'restore']);

interface SavedSummary {
  used: number;
  max: number;
  added: string[];
  removed: string[];
}

@Component({
  selector: 'app-memory-page',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    RouterLink,
    SidebarToggleComponent,
    TranslocoPipe,
    AppButtonComponent,
    AppInputComponent,
    AppSelectComponent,
    AppSwitchComponent,
  ],
  template: `
    <div class="memory-page">
      <div class="memory-container">
        <div class="page-header">
          <app-sidebar-toggle />
          <h1 class="page-title">{{ 'settings.memory.title' | transloco }}</h1>
        </div>

        <div class="page-desc">
          <p>
            {{ 'settings.memory.whereLives' | transloco }}
            @if (note()?.vault_url; as url) {
              <a [href]="url" target="_blank" rel="noopener">{{ 'settings.memory.openVault' | transloco }}</a>
            }
          </p>
          <p>{{ 'settings.memory.whoReads' | transloco }}</p>
          <p>{{ 'settings.memory.removing' | transloco }}</p>
        </div>

        @if (error(); as err) {
          <div class="error-banner" role="alert">{{ err }}</div>
        }

        @if (loading()) {
          <p class="empty-state">{{ 'settings.memory.loading' | transloco }}</p>
        } @else if (note(); as n) {
          @if (!n.available) {
            <div class="notice-banner" role="status" data-testid="memory-unavailable">
              {{ 'settings.memory.unavailable' | transloco: {reason: (reasonKey(n) | transloco)} }}
              @if (canWriteBack()) {
                <app-button size="sm" [disabled]="busy()" (clicked)="restore(null)">
                  {{ 'settings.memory.writeBack' | transloco }}
                </app-button>
              }
            </div>
          }

          <section class="memory-section pause-row">
            <app-switch
              [checked]="!n.paused"
              [disabled]="busy()"
              [ariaLabel]="'settings.memory.pauseLabel' | transloco"
              (changed)="setPaused(!$event)"
            />
            <div>
              <div class="row-title">{{ 'settings.memory.pauseLabel' | transloco }}</div>
              @if (n.paused) {
                <div class="row-desc" data-testid="memory-paused">{{ 'settings.memory.paused' | transloco }}</div>
              }
            </div>
          </section>

          <section class="memory-section">
            <div class="section-head">
              <h2 class="section-title">{{ 'settings.memory.noteTitle' | transloco }}</h2>
              <span class="usage">
                {{ 'settings.memory.usage' | transloco: {used: n.used.lines, max: n.limits.lines} }}
              </span>
            </div>
            @if (n.over_limits) {
              <p class="warning">{{ 'settings.memory.overLimits' | transloco }}</p>
            }
            @if (conflict()) {
              <p class="warning" role="alert" data-testid="memory-conflict">{{ 'settings.memory.conflict' | transloco }}</p>
            }
            @if (result(); as r) {
              <div class="result" role="status">
                <p>{{ 'settings.memory.saved' | transloco: {used: r.used, max: r.max} }}</p>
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
              <p class="empty-state">{{ 'settings.memory.empty' | transloco }}</p>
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
                        @if (n.available) {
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

            @if (n.available) {
              <div class="add-row">
                <app-input
                  size="sm"
                  [(value)]="newText"
                  [placeholder]="'settings.memory.addPlaceholder' | transloco"
                  [ariaLabel]="'settings.memory.addPlaceholder' | transloco"
                />
                <app-select size="sm" [fullWidth]="false" [value]="newSection()" (changed)="newSection.set($event ?? sectionNames[1])">
                  @for (name of sectionNames; track name) {
                    <option [value]="name">{{ name }}</option>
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
                    <app-button size="sm" variant="ghost" (clicked)="showVersion(entry.commit)">
                      {{ 'settings.memory.view' | transloco }}
                    </app-button>
                    @if (n.available) {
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

          @if (n.available) {
            <section class="memory-section danger">
              <h2 class="section-title">{{ 'settings.memory.deleteAllTitle' | transloco }}</h2>
              <p class="row-desc">{{ 'settings.memory.deleteAllDesc' | transloco }}</p>
              <app-button size="sm" variant="danger" [disabled]="busy() || !n.content.trim()" (clicked)="deleteAll()">
                {{ 'settings.memory.deleteAll' | transloco }}
              </app-button>
            </section>
          }
        }
      </div>
    </div>
  `,
  styles: `
    /* overflow: auto matches the other settings pages: a short viewport must
       still scroll to the history and the delete section. */
    :host {
      display: block;
      height: 100%;
      overflow: auto;
    }

    .memory-page {
      padding: 24px;
      max-width: var(--content-max-width);
      margin: 0 auto;
    }

    .memory-container {
      display: flex;
      flex-direction: column;
      gap: 20px;
    }

    .page-header {
      display: flex;
      align-items: center;
      gap: 12px;
    }

    .page-title {
      margin: 0;
      font-size: 1.5rem;
    }

    .page-desc {
      color: var(--text-secondary);

      p {
        margin: 0 0 6px;
      }

      a {
        margin-left: 4px;
      }
    }

    .memory-section {
      background: var(--panel-bg);
      border: 1px solid var(--border-hairline);
      border-radius: var(--radius-surface);
      padding: 16px 20px;
    }

    .memory-section.danger {
      border-color: var(--danger-border, var(--border-hairline));
    }

    .pause-row {
      display: flex;
      align-items: center;
      gap: 12px;
    }

    .row-title {
      font-weight: 600;
    }

    .row-desc {
      color: var(--text-secondary);
      font-size: 0.9rem;
      margin: 4px 0 8px;
    }

    .section-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      margin-bottom: 8px;
    }

    .section-title {
      margin: 0;
      font-size: 1.1rem;
    }

    .usage {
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
  `,
})
export class MemoryPageComponent implements OnInit {
  private readonly memory = inject(PersonalMemoryService);
  private readonly transloco = inject(TranslocoService);

  readonly sectionNames = MEMORY_SECTIONS;
  readonly note = signal<PersonalMemoryNote | null>(null);
  readonly loading = signal(true);
  readonly busy = signal(false);
  readonly error = signal<string | null>(null);
  readonly conflict = signal(false);
  /** What the last save changed, shown in the page's language. */
  readonly result = signal<SavedSummary | null>(null);

  readonly newText = signal('');
  readonly newSection = signal<string>(MEMORY_SECTIONS[1]);
  readonly editing = signal<string | null>(null);
  readonly editText = signal('');

  readonly history = signal<MemoryHistoryEntry[] | null>(null);
  readonly historyPage = signal(1);
  readonly shownVersion = signal<{commit: string; content: string} | null>(null);

  readonly sections = computed(() => memorySections(this.note()?.content ?? ''));
  readonly canWriteBack = computed(() => {
    const note = this.note();
    return (
      !!note &&
      !note.available &&
      (note.reason === 'file_missing' || note.reason === 'file_unreadable') &&
      !!note.content.trim()
    );
  });
  readonly canEdit = computed(() => this.note()?.available === true && !this.busy());

  ngOnInit(): void {
    void this.load();
  }

  async load(): Promise<void> {
    this.loading.set(true);
    try {
      this.note.set(await this.memory.get());
      this.error.set(null);
    } catch (err) {
      this.error.set(this.message(err));
    } finally {
      this.loading.set(false);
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
    this.busy.set(true);
    this.conflict.set(false);
    this.result.set(null);
    try {
      const saved = await this.memory.edit(operations, this.note()?.blob ?? null);
      this.note.set(saved);
      this.result.set({
        used: saved.used.lines,
        max: saved.limits.lines,
        added: saved.added ?? [],
        removed: saved.removed ?? [],
      });
      this.error.set(null);
      if (this.history() !== null) void this.loadHistory(this.historyPage());
      return true;
    } catch (err) {
      if (err instanceof HttpErrorResponse && err.status === 409 && err.error?.detail?.code === 'stale') {
        this.conflict.set(true);
        this.note.set(err.error.detail.note as PersonalMemoryNote);
      } else {
        this.error.set(this.message(err));
      }
      return false;
    } finally {
      this.busy.set(false);
    }
  }

  async setPaused(paused: boolean): Promise<void> {
    this.busy.set(true);
    try {
      const answer = await this.memory.pause(paused);
      const note = this.note();
      if (note) this.note.set({...note, paused: answer.paused});
    } catch (err) {
      this.error.set(this.message(err));
    } finally {
      this.busy.set(false);
    }
  }

  async loadHistory(page = 1): Promise<void> {
    try {
      const answer = await this.memory.history(page);
      this.history.set(answer.entries);
      this.historyPage.set(page);
    } catch (err) {
      this.error.set(this.message(err));
    }
  }

  async showVersion(commit: string): Promise<void> {
    try {
      this.shownVersion.set(await this.memory.version(commit));
    } catch (err) {
      this.error.set(this.message(err));
    }
  }

  async restore(commit: string | null): Promise<void> {
    const question = this.transloco.translate(
      commit ? 'settings.memory.restoreConfirm' : 'settings.memory.writeBackConfirm',
    );
    if (!window.confirm(question)) return;
    this.busy.set(true);
    try {
      this.note.set(await this.memory.restore(commit));
      this.shownVersion.set(null);
      this.error.set(null);
      if (this.history() !== null) void this.loadHistory(1);
    } catch (err) {
      this.error.set(this.message(err));
    } finally {
      this.busy.set(false);
    }
  }

  async deleteAll(): Promise<void> {
    if (!window.confirm(this.transloco.translate('settings.memory.deleteAllConfirm'))) return;
    this.busy.set(true);
    try {
      this.note.set(await this.memory.deleteAll());
      this.error.set(null);
      if (this.history() !== null) void this.loadHistory(1);
    } catch (err) {
      this.error.set(this.message(err));
    } finally {
      this.busy.set(false);
    }
  }

  /** Who made a change, in the page's words. */
  actionKey(action: string): string {
    return KNOWN_ACTIONS.has(action) ? `settings.memory.action.${action}` : 'settings.memory.action.edit';
  }

  writerKey(entry: MemoryHistoryEntry): string {
    if (entry.outside) return 'settings.memory.writerOutside';
    return `settings.memory.writer.${entry.writer ?? 'system'}`;
  }

  reasonKey(note: PersonalMemoryNote): string {
    return `settings.memory.reasons.${note.reason ?? 'switched_off'}`;
  }

  formatDate(value: string | null): string {
    return value ? new Date(value).toLocaleString() : '';
  }

  private message(err: unknown): string {
    if (err instanceof HttpErrorResponse) {
      const detail = err.error?.detail;
      if (typeof detail === 'string') return detail;
      if (detail?.message) return String(detail.message);
      return `${err.status} ${err.statusText}`;
    }
    return String(err);
  }
}
