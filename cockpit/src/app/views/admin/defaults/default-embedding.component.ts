import {ChangeDetectionStrategy, Component, computed, effect, inject, input, signal} from '@angular/core';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {CatalogModel} from '../../../core/models/api.model';
import {catalogErrorDetail} from '../../../core/services/admin-models.service';
import {AdminProvidersService, EmbeddingChoice} from '../../../core/services/admin-providers.service';
import {pollWhileVisible} from '../../../core/util/poll-while-visible';
import {AppButtonComponent} from '../../../ui/button';
import {AppFormFieldComponent} from '../../../ui/form-field';
import {HelmManagedBadgeComponent} from '../../../ui/helm-managed-badge/helm-managed-badge.component';
import {AppRadioComponent, AppRadioGroupComponent} from '../../../ui/radio-group';
import {AppSelectComponent} from '../../../ui/select';

type Mode = EmbeddingChoice['mode'];

@Component({
  selector: 'app-default-embedding',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [TranslocoPipe, AppRadioComponent, AppRadioGroupComponent, AppSelectComponent,
    AppButtonComponent, AppFormFieldComponent, HelmManagedBadgeComponent],
  template: `
    <section aria-labelledby="embedding-title">
      <h2 id="embedding-title">{{ key + 'title' | transloco }}</h2>
      <app-radio-group orientation="vertical" aria-labelledby="embedding-title"
        [value]="mode()" (valueChange)="mode.set($event ?? 'text')" [disabled]="!saved() || saving()">
        @for (choice of modes; track choice) {
          <app-radio [value]="choice" [disabled]="unavailable(choice)">
            <span>
              <strong>{{ key + choice | transloco }}</strong>
              <span class="hint">{{ key + choice + 'Hint' | transloco }}</span>
            </span>
          </app-radio>
        }
      </app-radio-group>
      @if (!pictureRows().length) {
        <p><a href="/admin/models?tab=catalog">{{ key + 'add' | transloco }}</a></p>
      }
      <div class="pickers">
        <app-form-field [label]="key + (mode() === 'one' ? 'shared' : 'notes') | transloco"
          forId="embedding-text">
          <app-select [title]="text()" inputId="embedding-text" [value]="text()" [disabled]="saving() || !saved()"
            (changed)="chooseText($event ?? '')">
            <option value="">{{ key + 'choose' | transloco }}</option>
            @for (row of textOptions(); track row.id) {
              <option [value]="row.model_id">{{ row.display_label || row.model_id }}</option>
            }
          </app-select>
          @if (text()) { <span class="hint model-id">{{ text() }}</span> }
          @if (pins()?.embedding; as helm) {
            <app-helm-managed-badge [managed]="helm.managed_by_helm" [drift]="helm.helm_drift" />
            @if (helm.auto_pinned && text() === helm.model) {
              <span class="hint">{{ 'admin.providers.defaults.autoPinned' | transloco }}</span>
            }
          }
        </app-form-field>
        @if (mode() === 'two') {
          <app-form-field [label]="key + 'pictures' | transloco" forId="embedding-pictures">
            <app-select [title]="pictures() ?? ''" inputId="embedding-pictures" [value]="pictures() ?? ''" [disabled]="saving()"
              (changed)="separate.set($event ?? '')">
              <option value="">{{ key + 'choose' | transloco }}</option>
              @for (row of pictureRows(); track row.id) {
                @if (row.model_id !== text()) {
                  <option [value]="row.model_id">{{ row.display_label || row.model_id }}</option>
                }
              }
            </app-select>
            @if (pictures()) { <span class="hint model-id">{{ pictures() }}</span> }
            @if (pins()?.media_embedding; as helm) {
              <app-helm-managed-badge [managed]="helm.managed_by_helm" [drift]="helm.helm_drift" />
            }
          </app-form-field>
        }
      </div>
      <div aria-live="polite">
        @if (preview(); as state) {
          @if (state.text !== saved()?.text) {
            @if (state.notes; as counts) {
              <p class="notice">{{ key + 'impact' | transloco: {
                notes: number(counts.notes), bases: number(counts.knowledge_bases)
              } }}</p>
            } @else {
              <p class="notice">{{ key + 'unknownCount' | transloco }}</p>
            }
          }
          @if (state.pictures && state.pictures_outside !== false) {
            <p class="notice">{{ key + (state.pictures_outside ? 'outside' : 'unknown') | transloco: {host: host()} }}</p>
          }
        }
        @if (!changed() && waiting(); as counts) {
          <p>{{ key + (counts.notes + counts.pictures === 1 ? 'waitingOne' : 'waiting') | transloco: {
            items: waitingItems(counts.notes, counts.pictures)
          } }}</p>
        }
        @if (error()) { <p class="error" role="alert">{{ error() }}</p> }
      </div>
      <div class="actions">
        <app-button [disabled]="!changed() || !preview()" [loading]="saving()" (clicked)="save()">
          {{ key + 'save' | transloco }}
        </app-button>
        @if (success() && !changed()) { <span role="status">{{ key + 'saved' | transloco }}</span> }
      </div>
    </section>
  `,
  styles: [`
    section {
      background: var(--panel-bg);
      border: 1px solid var(--border-color);
      border-radius: var(--radius-lg);
      padding: clamp(16px, 3vw, 24px);
      display: flex;
      flex-direction: column;
      gap: 16px;
      color: var(--text-primary);
      font-size: 0.875rem;
      line-height: 1.45;
    }
    h2 { font-size: 1.125rem; font-weight: 600; margin: 0; }
    app-radio-group { gap: 12px; }
    app-radio { align-items: flex-start; }
    strong { font-weight: 600; color: var(--text-primary); }
    .hint { display: block; margin-top: 3px; color: var(--text-secondary); font-size: 0.8125rem; line-height: 1.45; }
    .model-id { overflow-wrap: anywhere; }
    .pickers { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 20rem), 1fr)); gap: 12px; }
    app-form-field, app-select { min-width: 0; }
    p { margin: 0; overflow-wrap: anywhere; }
    a { color: var(--accent-color); }
    div[aria-live]:empty { display: none; }
    p + p { margin-top: 8px; }
    .notice, .error { padding: 8px 12px; border-radius: var(--radius-control); background: var(--warning-tint); }
    .error { background: var(--danger-tint); }
    .actions { display: flex; align-items: center; flex-wrap: wrap; gap: 12px; }
  `],
})
export class DefaultEmbeddingComponent {
  private readonly admin = inject(AdminProvidersService);
  private readonly i18n = inject(TranslocoService);
  readonly key = 'admin.providers.defaults.embedding.';
  readonly rows = input.required<CatalogModel[]>();
  readonly modes: Mode[] = ['text', 'two', 'one'];
  readonly mode = signal<Mode>('text');
  readonly notes = signal('');
  readonly separate = signal('');
  readonly shared = signal('');
  readonly saved = signal<EmbeddingChoice | null>(null);
  readonly preview = signal<EmbeddingChoice | null>(null);
  readonly saving = signal(false);
  readonly success = signal(false);
  readonly error = signal('');
  readonly pins = computed(() => this.admin.helmManaged()?.defaults);
  readonly textRows = computed(() => this.rows().filter(m => m.capabilities.includes('embedding')));
  readonly pictureRows = computed(() => this.rows().filter(m => m.capabilities.includes('media_embedding')));
  readonly both = computed(() => this.textRows().filter(m => m.capabilities.includes('media_embedding')));
  readonly textOptions = computed(() => this.mode() === 'one' ? this.both() : this.textRows());
  readonly text = computed(() => this.mode() === 'one' ? this.shared() : this.notes());
  readonly pictures = computed(() => {
    if (this.mode() === 'text') return null;
    if (this.mode() === 'one') return this.shared();
    return this.separate() === this.text() ? '' : this.separate();
  });
  readonly changed = computed(() => this.text() !== this.saved()?.text || this.pictures() !== this.saved()?.pictures);
  readonly waiting = computed(() => {
    const state = this.saved();
    const notes = (state?.notes?.notes ?? 0) + (state?.notes?.waiting ?? 0);
    const pictures = state?.pictures_waiting ?? 0;
    return notes || pictures ? {notes, pictures} : null;
  });
  readonly host = computed(() => {
    const row = this.pictureRows().find(m => m.model_id === this.pictures());
    if (!row) return this.pictures();
    if (row.provider_kind === 'system') return row.provider_ref;
    const endpoint = this.admin.systemEndpoints().find(e => e.id === row.provider_ref);
    return endpoint ? new URL(endpoint.base_url).host : row.display_label;
  });

  constructor() {
    this.admin.embeddingChoice().subscribe({
      next: state => this.apply(state),
      error: () => this.error.set(this.i18n.translate(this.key + 'failed')),
    });
    effect(onCleanup => {
      if (this.changed() || !this.waiting()) return;
      const poll = pollWhileVisible(() => this.admin.embeddingChoice()).subscribe(state => this.apply(state));
      onCleanup(() => poll.unsubscribe());
    });
    effect(onCleanup => {
      const current = this.saved();
      if (!current) return;
      this.error.set('');
      this.preview.set(null);
      const text = this.text();
      const pictures = this.pictures();
      if (!this.changed()) {
        this.preview.set(current);
        return;
      }
      if (!this.textOptions().some(m => m.model_id === text) ||
          (pictures !== null && !this.pictureRows().some(m => m.model_id === pictures))) return;
      const request = this.admin.embeddingChoice(text, pictures).subscribe({
        next: state => this.preview.set(state),
        error: () => this.error.set(this.i18n.translate(this.key + 'failed')),
      });
      onCleanup(() => request.unsubscribe());
    });
  }

  unavailable(mode: Mode): boolean {
    if (mode === 'one') return !this.both().length;
    return mode === 'two' && !this.textRows().some(t => this.pictureRows().some(p => p.id !== t.id));
  }

  chooseText(id: string): void {
    (this.mode() === 'one' ? this.shared : this.notes).set(id);
  }

  number(value: number): string {
    return value.toLocaleString(this.i18n.getActiveLang());
  }

  waitingItems(notes: number, pictures: number): string {
    const items = [];
    if (notes) items.push(this.i18n.translate(this.key + (notes === 1 ? 'oneNote' : 'noteCount'),
      {count: this.number(notes)}));
    if (pictures) items.push(this.i18n.translate(this.key + (pictures === 1 ? 'onePicture' : 'pictureCount'),
      {count: this.number(pictures)}));
    return new Intl.ListFormat(this.i18n.getActiveLang()).format(items);
  }

  private apply(state: EmbeddingChoice): void {
    this.saved.set(state);
    this.mode.set(state.mode);
    this.notes.set(state.text ?? '');
    this.shared.set(state.mode === 'one' ? state.text! : '');
    this.separate.set(state.mode === 'two' ? state.pictures! : '');
  }

  save(): void {
    const state = this.preview();
    if (!state?.text || state.text !== this.text() || state.pictures !== this.pictures()
        || !this.changed() || this.saving()) return;
    if ((this.pins()?.embedding?.managed_by_helm || this.pins()?.media_embedding?.managed_by_helm)
        && !confirm(this.i18n.translate('admin.helm.confirmOverride'))) return;
    this.saving.set(true);
    this.error.set('');
    this.admin.saveEmbeddingChoice(state.text, state.pictures).subscribe({
      next: saved => {
        this.apply(saved);
        this.success.set(true);
        this.saving.set(false);
      },
      error: err => {
        this.saving.set(false);
        this.error.set(catalogErrorDetail(err, this.i18n.translate('admin.providers.defaults.saveFailed')));
      },
    });
  }
}
