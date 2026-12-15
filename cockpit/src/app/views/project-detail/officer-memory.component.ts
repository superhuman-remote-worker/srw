import {ChangeDetectionStrategy, Component, DestroyRef, effect, inject, input, signal} from '@angular/core';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {AutomationsService, OfficerNote} from '../../core/services/automations.service';
import type {MemoryOperation} from '../../core/services/personal-memory.service';
import {AppButtonComponent} from '../../ui/button';
import {AppInputComponent} from '../../ui/input';

@Component({
  selector: 'app-officer-memory',
  standalone: true,
  imports: [AppButtonComponent, AppInputComponent, TranslocoPipe],
  changeDetection: ChangeDetectionStrategy.OnPush,
  template: `
    <div class="bar">
      <strong>{{ 'projectOfficers.memory' | transloco }}</strong>
      <app-button size="sm" variant="secondary" [disabled]="busy()" (clicked)="refresh.update(increment)">
        {{ 'common.refresh' | transloco }}
      </app-button>
    </div>
    @if (error()) { <p role="alert">{{ error() }}</p> }
    @if (note(); as file) {
      <p class="hint">{{ 'projectOfficers.shared' | transloco }}</p>
      @if (!file.available) {
        <p role="status">{{ 'projectOfficers.unavailable' | transloco }}</p>
      }
      <pre>{{ file.content || (file.available ? ('projectOfficers.noNotes' | transloco) : '') }}</pre>
      <small>{{ file.source }}</small>
      @if (editable() && file.available) {
        <div class="fields">
          <label>{{ 'projectOfficers.words' | transloco }}
            <app-input [(value)]="line" [disabled]="busy()" [maxLength]="file.limits.line_characters" />
          </label>
          <label>{{ 'projectOfficers.newLine' | transloco }}
            <app-input [(value)]="text" [disabled]="busy()" [maxLength]="file.limits.line_characters" />
          </label>
        </div>
        <div class="bar">
          <app-button size="sm" variant="primary" [disabled]="busy() || !text().trim()" (clicked)="save()">
            {{ (line().trim() ? 'projectOfficers.replace' : 'projectOfficers.add') | transloco }}
          </app-button>
          @if (line().trim() && !text().trim()) {
            <app-button size="sm" variant="secondary" [disabled]="busy()" (clicked)="save(true)">
              {{ 'projectOfficers.remove' | transloco }}
            </app-button>
          }
        </div>
      }
    } @else if (busy()) { <p role="status">{{ 'settings.memory.loading' | transloco }}</p> }
  `,
  styles: [`
    :host { display: block; padding-block: 1rem; border-top: 1px solid var(--border-color); }
    .bar, .fields { display: flex; flex-wrap: wrap; align-items: center; gap: .75rem; }
    .fields { margin-block: 1rem; align-items: end; }
    label { display: grid; flex: 1 1 17rem; min-width: 0; gap: .4rem; }
    .hint, small { color: var(--text-secondary); }
    pre { max-height: 22rem; overflow: auto; white-space: pre-wrap; overflow-wrap: anywhere;
      line-height: 1.6; font-family: var(--font-mono); }
    [role=alert] { color: var(--error-color); }
  `],
})
export class OfficerMemoryComponent {
  readonly projectId = input.required<string>();
  readonly name = input.required<string>();
  readonly editable = input(false);
  readonly note = signal<OfficerNote | null>(null);
  readonly error = signal('');
  readonly busy = signal(false);
  readonly line = signal('');
  readonly text = signal('');
  readonly refresh = signal(0);
  readonly increment = (version: number) => version + 1;
  private readonly service = inject(AutomationsService);
  private readonly destroyRef = inject(DestroyRef);
  private readonly i18n = inject(TranslocoService);

  constructor() {
    effect(onCleanup => {
      const project = this.projectId();
      const name = this.name();
      this.refresh();
      this.note.set(null);
      this.busy.set(true);
      this.error.set('');
      const sub = this.service.readOfficerMemory(project, name).subscribe({
        next: note => { this.note.set(note); this.busy.set(false); },
        error: () => { this.error.set(this.i18n.translate('projectOfficers.unavailable')); this.busy.set(false); },
      });
      onCleanup(() => sub.unsubscribe());
    });
  }

  save(remove = false): void {
    const current = this.note();
    const text = this.text().trim();
    const line = this.line().trim();
    if (!this.editable() || this.busy() || !current?.available || (remove ? !line || !!text : !text)) return;
    const operation: MemoryOperation = remove ? {op: 'remove', line}
      : line ? {op: 'replace', line, text} : {op: 'add', text};
    this.busy.set(true);
    this.error.set('');
    this.service.editOfficerMemory(this.projectId(), this.name(), operation, current.blob)
      .pipe(takeUntilDestroyed(this.destroyRef)).subscribe({
        next: note => {
          this.note.set(note);
          this.text.set('');
          this.line.set('');
          this.busy.set(false);
        },
        error: err => {
          const stale = err.error?.detail?.code === 'stale';
          this.error.set(this.i18n.translate(stale ? 'projectOfficers.stale' : 'projectOfficers.saveFailed'));
          this.busy.set(false);
        },
      });
  }
}
