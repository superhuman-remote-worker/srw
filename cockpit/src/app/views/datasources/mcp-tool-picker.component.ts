import {Component, computed, input, output, signal} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {McpCatalog, McpSelection} from '../../core/models/api.model';
import {AppButtonComponent} from '../../ui/button';
import {AppFormFieldComponent} from '../../ui/form-field';
import {AppInputComponent} from '../../ui/input';

export class McpPicker {
  readonly mode = signal<'all' | 'selected'>('all');
  readonly names = signal(new Set<string>());
  readonly search = signal('');
  readonly catalog = signal<McpCatalog | null>(null);
  readonly stale = signal(false);
  readonly complete = computed(() => !!this.catalog()?.complete && !this.stale());
  readonly unavailable = computed(() => {
    const current = new Set(this.catalog()?.tools.map(t => t.name));
    return [...this.names()].filter(n => !current.has(n));
  });
  readonly rows = computed(() => {
    const q = this.search().trim().toLowerCase();
    const listed = (this.catalog()?.tools ?? []).map(t => ({...t, missing: false}));
    const missing = this.unavailable().map(name => ({
      name, description: '', effect: '', blocked: false, missing: true,
    }));
    return [...missing, ...listed].filter(t => (t.name + ' ' + t.description).toLowerCase().includes(q));
  });

  constructor(readonly saved?: McpSelection) {
    this.mode.set(saved?.mode ?? 'all');
    this.names.set(new Set(saved?.names));
  }

  toggle(name: string): void {
    const names = new Set(this.names());
    if (!names.delete(name)) names.add(name);
    this.names.set(names);
  }

  selectCurrent(): void {
    if (this.complete()) this.names.set(new Set([...this.names(), ...this.catalog()!.tools.map(t => t.name)]));
  }

  change(): McpSelection | undefined {
    const mode = this.mode();
    const names = mode === 'all' ? [] : [...this.names()].sort();
    if (mode === (this.saved?.mode ?? 'all') &&
        JSON.stringify(names) === JSON.stringify(this.saved?.names ?? [])) return undefined;
    return {mode, names, ...(this.saved ? {revision: this.saved.revision} : {})};
  }
}

@Component({
  selector: 'app-mcp-tool-picker',
  imports: [AppButtonComponent, AppFormFieldComponent, AppInputComponent, TranslocoPipe],
  template: `
    @let p = picker();
    <app-form-field [label]="'datasources.form.tools.label' | transloco">
      <div class="modes" data-testid="mcp-mode">
        @for (mode of modes; track mode) {
          <label><input type="radio" name="tool-mode" [value]="mode" [checked]="mode === p.mode()"
            [disabled]="disabled()" (change)="p.mode.set(mode)" />
            {{ ('datasources.form.tools.' + mode) | transloco }}
          </label>
        }
      </div>
      @if (p.mode() === 'all') {
        <p>{{ 'datasources.form.tools.future' | transloco }}</p>
      } @else {
        <div class="actions">
          <app-button size="sm" variant="secondary" [loading]="busy()" [disabled]="disabled() || !canLoad()"
            (clicked)="loadTools.emit()">{{ (p.stale() ? 'datasources.form.tools.retry' : 'datasources.form.tools.load') | transloco }}</app-button>
          <strong aria-live="polite">{{ 'datasources.form.tools.count' | transloco: {count: p.names().size} }}</strong>
          @if (p.complete() && p.unavailable().length) {
            <span class="warning">{{ 'datasources.form.tools.unavailable' | transloco: {count: p.unavailable().length} }}</span>
          }
        </div>
        @if (p.stale()) {
          <p role="status" class="warning">{{ 'datasources.form.tools.stale' | transloco }}</p>
        }
        @if (p.catalog() || p.names().size) {
          <app-input size="sm" [value]="p.search()" (valueChange)="p.search.set($event)"
            [placeholder]="'datasources.form.tools.search' | transloco" />
          <div class="actions">
            <app-button size="sm" variant="ghost" [disabled]="disabled() || busy() || !p.complete()"
              (clicked)="p.selectCurrent()">{{ 'datasources.form.tools.select' | transloco }}</app-button>
            <app-button size="sm" variant="ghost" [disabled]="disabled() || !p.names().size"
              (clicked)="p.names.set(empty)">{{ 'datasources.form.tools.clear' | transloco }}</app-button>
          </div>
          <div class="list" data-testid="mcp-tools">
            @for (tool of p.rows(); track tool.name) {
              <label>
                <input type="checkbox" [checked]="p.names().has(tool.name)"
                  [disabled]="disabled() || (!p.complete() && !p.names().has(tool.name))"
                  (change)="p.toggle(tool.name)" />
                <span>
                  <code>{{ tool.name }}</code>
                  @if (tool.missing && p.complete()) {
                    <small class="warning">{{ 'datasources.form.tools.missing' | transloco }}</small>
                  } @else if (tool.blocked) {
                    <small class="warning">{{ 'datasources.form.tools.blocked' | transloco }}</small>
                  } @else if (tool.effect) {
                    <small>{{ ('datasources.form.tools.' + tool.effect) | transloco }}</small>
                  }
                  @if (tool.description) { <span class="description">{{ tool.description }}</span> }
                </span>
              </label>
            } @empty { <p>{{ 'datasources.form.tools.empty' | transloco }}</p> }
          </div>
        }
        @if (p.catalog() && !p.catalog()?.managed) { <p>{{ 'datasources.form.tools.reported' | transloco }}</p> }
        <p>{{ 'datasources.form.tools.hint' | transloco }}</p>
        @if (!p.names().size) { <p class="warning">{{ 'datasources.form.tools.zero' | transloco }}</p> }
      }
    </app-form-field>
  `,
  styles: [`
    :host {display:block; min-width:0}
    .modes, .actions {display:flex; align-items:center; flex-wrap:wrap; gap:8px 16px}
    .actions {margin:8px 0; font-size:12px}
    label {display:flex; gap:8px; align-items:baseline; cursor:pointer; font-size:13px; overflow-wrap:anywhere}
    input {flex-shrink:0; margin:0; accent-color:var(--accent-color)}
    p, small, .description {color:var(--text-secondary); font-size:12px; line-height:1.5}
    p {margin:6px 0 0}
    .list {max-height:250px; overflow:auto; border:1px solid var(--border-hairline); border-radius:var(--radius-control)}
    .list label, .list p {padding:10px 12px}
    .list label + label {border-top:1px solid var(--border-hairline)}
    .list label:hover {background:var(--surface-1)}
    code {font-size:12px; font-weight:600}
    small {margin-inline-start:8px}
    .description {display:block; margin-top:3px}
    .warning {color:var(--warning, var(--text-secondary))}
  `],
})
export class McpToolPickerComponent {
  readonly picker = input.required<McpPicker>();
  readonly busy = input.required<boolean>();
  readonly disabled = input.required<boolean>();
  readonly canLoad = input.required<boolean>();
  readonly loadTools = output<void>();
  readonly modes = ['all', 'selected'] as const;
  readonly empty = new Set<string>();
}
