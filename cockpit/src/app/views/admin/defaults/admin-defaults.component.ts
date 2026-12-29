import {ChangeDetectionStrategy, Component, computed, inject, OnInit, signal} from '@angular/core';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {AdminProvidersService, DEFAULT_MODEL_KINDS, DefaultModelKind, HelmManagedDefault} from '../../../core/services/admin-providers.service';
import {HelmManagedBadgeComponent} from '../../../ui/helm-managed-badge/helm-managed-badge.component';
import {chatModelLabel, ModelGroup} from '../../../core/services/model.service';
import {AdminModelsService, catalogErrorDetail} from '../../../core/services/admin-models.service';
import type {CatalogCapability, CatalogModel} from '../../../core/models/api.model';
import {AppToastService} from '../../../ui/toast';
import {AppSelectComponent} from '../../../ui/select';
import {AppFormFieldComponent} from '../../../ui/form-field';
import {AppInputComponent} from '../../../ui/input';
import {DefaultEmbeddingComponent} from './default-embedding.component';
import {DefaultVoicesComponent} from './default-voices.component';

@Component({
  selector: 'app-admin-defaults',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    TranslocoPipe,
    DefaultVoicesComponent,
    DefaultEmbeddingComponent,
    HelmManagedBadgeComponent,
    AppSelectComponent,
    AppFormFieldComponent,
    AppInputComponent,
  ],
  template: `
    <div class="admin-defaults">
      <app-default-embedding [rows]="openRows()" />
      <section class="admin-section">
        <h2 class="section-title">{{ 'admin.providers.defaults.title' | transloco }}</h2>
        <p class="section-desc">{{ 'admin.providers.defaults.desc' | transloco }}</p>

        @if (catalogEmpty()) {
          <p class="empty-state">{{ 'admin.providers.defaults.emptyCatalog' | transloco }}</p>
        } @else {
          <div class="defaults-form">
            @for (kind of defaultKinds; track kind) {
              @if (kind === 'live_voice') {
                <app-default-voices />
              } @else {
              <app-form-field
                [label]="('admin.providers.defaults.kind.' + kind) | transloco"
              >
                @if (helmFor(kind); as helm) {
                  <app-helm-managed-badge [managed]="helm.managed_by_helm" [drift]="helm.helm_drift" />
                }
                <app-select
                  #select
                  [value]="admin.defaults()[kind] ?? ''"
                  (changed)="setDefault(kind, $event ?? '', select)"
                >
                  <option value="">
                    {{ ((kind === 'search_fallback' || kind === 'image_generation')
                      ? 'admin.providers.defaults.none'
                      : 'admin.providers.defaults.unset') | transloco }}
                  </option>
                  @if (helperCapability(kind); as capability) {
                    <!-- Helper kinds: the enabled open rows whose
                         capabilities[] include the kind's capability. Under
                         the array fan-out a chat row registered as
                         ['chat','auxiliary'] surfaces under Auxiliary too;
                         search_fallback offers the search rows. Image
                         generation is pin-only: without a pin the agent has
                         no image tool. -->
                    @for (m of helperOptions()[capability] ?? []; track m.id) {
                      <option [value]="m.id">{{ m.label }}</option>
                    }
                  } @else {
                    <!-- Chat-slot kinds (chat/browser/citation): the enabled
                         open chat rows, grouped by provider or endpoint. -->
                    @for (group of chatGroups(); track group.group) {
                      <optgroup [label]="group.group">
                        @for (model of group.models; track model) {
                          <option [value]="model">{{ modelLabel(group, model) }}</option>
                        }
                      </optgroup>
                    }
                  }
                </app-select>
                @if (helmFor(kind)?.auto_pinned && admin.defaults()[kind] === helmFor(kind)?.model) {
                  <p class="default-hint">{{ 'admin.providers.defaults.autoPinned' | transloco }}</p>
                }
                @if (kind === 'search_fallback' && searchFallbackMatchesPrimary()) {
                  <p class="default-warning">
                    {{ 'admin.providers.defaults.sameSearchWarning' | transloco }}
                  </p>
                }
              </app-form-field>
              @if (kind === 'image_generation' && admin.imageGenerationSettings(); as image) {
                <div class="image-settings" data-testid="image-generation-settings">
                  <app-form-field
                    [label]="'admin.providers.defaults.imageGeneration.maxPaidImages' | transloco"
                    forId="image-max-paid"
                    [hint]="'admin.providers.defaults.imageGeneration.maxPaidImagesHint' | transloco"
                  >
                    <app-input
                      inputId="image-max-paid"
                      type="number"
                      [min]="0"
                      [max]="10000"
                      [step]="1"
                      [value]="'' + image.max_paid_images"
                      (changed)="saveImageSetting('max_paid_images', $event, 0, 10000)"
                    />
                  </app-form-field>
                  <app-form-field
                    [label]="'admin.providers.defaults.imageGeneration.threshold' | transloco"
                    forId="image-threshold"
                    [hint]="'admin.providers.defaults.imageGeneration.thresholdHint' | transloco"
                  >
                    <app-input
                      inputId="image-threshold"
                      type="number"
                      [min]="1"
                      [max]="100"
                      [step]="1"
                      [value]="'' + image.proxy_quota_threshold_percent"
                      (changed)="saveImageSetting('proxy_quota_threshold_percent', $event, 1, 100)"
                    />
                  </app-form-field>
                  @if (imageSettingsError(); as error) {
                    <p class="default-warning" role="alert">{{ error | transloco }}</p>
                  }
                </div>
              }
              }
            }
          </div>
        }
      </section>
    </div>
  `,
  styles: [`
    :host {
      display: block;
    }
    .admin-defaults {
      display: grid;
      grid-template-columns: minmax(0, 1fr);
      gap: 16px;
    }
    .admin-section {
      background: var(--panel-bg);
      border: 1px solid var(--border-color);
      border-radius: var(--radius-lg);
      padding: 24px;
    }
    .section-title {
      font-size: 18px;
      font-weight: 600;
      margin-bottom: 4px;
      color: var(--text-primary);
    }
    .section-desc {
      font-size: 13px;
      color: var(--text-muted);
      margin-bottom: 20px;
    }
    .empty-state {
      font-size: 13px;
      color: var(--text-muted);
      text-align: center;
      padding: 18px 12px;
    }
    .defaults-form {
      display: flex;
      flex-direction: column;
      gap: 12px;
    }
    .default-warning {
      color: var(--color-warning, #b45309);
      font-size: 12px;
      margin: 6px 0 0;
    }
    .default-hint {
      color: var(--text-muted);
      font-size: 12px;
      margin: 6px 0 0;
    }
    .image-settings {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
      gap: 12px;
      padding-left: 12px;
      border-left: 2px solid var(--border-color);
    }
    .image-settings .default-warning {
      grid-column: 1 / -1;
    }
  `],
})
export class AdminDefaultsComponent implements OnInit {
  readonly admin = inject(AdminProvidersService);
  private readonly catalog = inject(AdminModelsService);
  private readonly toast = inject(AppToastService);
  /** Option text: the catalog label; the value stays the model id. */
  readonly modelLabel = chatModelLabel;
  private readonly transloco = inject(TranslocoService);

  readonly defaultKinds = DEFAULT_MODEL_KINDS.filter(k => k !== 'embedding' && k !== 'media_embedding');

  /** The admin catalog's enabled rows (not the user-facing list, which an
   *  admin's "View as user" would filter). */
  private readonly enabledRows = computed(() => this.catalog.models().filter((row) => row.enabled));
  /** Rows a default may name: a restricted model can never be a system default. */
  readonly openRows = computed(() =>
    this.enabledRows().filter((row) => row.access !== 'restricted'),
  );
  /** capability → options, in catalog order. */
  readonly helperOptions = computed(() => helperDefaultOptions(this.openRows()));
  /** The chat rows grouped by provider or endpoint, as `GET /api/models` groups them. */
  readonly chatGroups = computed(() =>
    chatDefaultGroups(this.openRows(), this.admin.systemEndpoints()),
  );
  readonly catalogEmpty = computed(() => this.enabledRows().length === 0);
  /** i18n key of the last image-settings problem, or null. */
  readonly imageSettingsError = signal<string | null>(null);
  readonly searchFallbackMatchesPrimary = computed(() => {
    const primary = this.admin.defaults().search;
    return !!primary && primary === this.admin.defaults().search_fallback;
  });

  ngOnInit(): void {
    this.admin.loadDefaults();
    this.admin.loadHelmManaged();
    this.admin.loadImageGenerationSettings();
    this.admin.loadSystemEndpoints();
    this.catalog.loadModels();
  }

  /** The helper capability a kind's options come from; null for the chat-slot kinds. */
  helperCapability(kind: DefaultModelKind): CatalogCapability | null {
    return HELPER_KIND_CAPABILITY[kind] ?? null;
  }

  /** Provenance of one pin from `GET /api/admin/helm-managed`, once loaded. */
  helmFor(kind: DefaultModelKind): HelmManagedDefault | null {
    return this.admin.helmManaged()?.defaults?.[kind] ?? null;
  }

  /** Save one image setting; a value out of range is refused before the call. */
  saveImageSetting(
    key: 'max_paid_images' | 'proxy_quota_threshold_percent',
    raw: string,
    low: number,
    high: number,
  ): void {
    const value = Number(raw);
    if (!Number.isInteger(value) || value < low || value > high) {
      this.imageSettingsError.set('admin.providers.defaults.imageGeneration.invalid');
      return;
    }
    this.imageSettingsError.set(null);
    this.admin.saveImageGenerationSettings({[key]: value}).subscribe({
      error: () =>
        this.imageSettingsError.set('admin.providers.defaults.imageGeneration.saveFailed'),
    });
  }

  /** Pin `model` for `kind`. `select` is the picker the choice came from: a
   *  cancelled or refused change puts it back on the still-current pin (its
   *  bound value did not change, so a re-render alone would leave the pick). */
  setDefault(kind: DefaultModelKind, model: string, select?: {value: {set(v: string): void}}): void {
    const restore = () => select?.value.set(this.admin.defaults()[kind] ?? '');
    if (this.helmFor(kind)?.managed_by_helm) {
      if (!confirm(this.transloco.translate('admin.helm.confirmOverride'))) {
        restore();
        return;
      }
    }
    this.admin.setDefault(kind, model).subscribe({
      error: (err: unknown) => {
        // The server refuses a model that is missing, disabled, lacks the
        // kind's capability, or is restricted, and names the reason.
        this.toast.danger(
          catalogErrorDetail(err, this.transloco.translate('admin.providers.defaults.saveFailed')),
        );
        restore();
      },
    });
  }
}

/** Default kind → the helper capability whose rows it offers. Kinds not
 *  listed (chat, browser, citation) offer the chat rows. */
const HELPER_KIND_CAPABILITY: Partial<Record<DefaultModelKind, CatalogCapability>> = {
  image_generation: 'image_generation',
  rerank: 'rerank',
  vision: 'vision',
  whisper: 'whisper',
  tts: 'tts',
  auxiliary: 'auxiliary',
  search: 'search',
  search_fallback: 'search',
  fetch: 'fetch',
};

export interface DefaultOption {
  id: string;
  label: string;
}

/** capability → the rows claiming it, as picker options (one row may fan out to several). */
export function helperDefaultOptions(
  rows: readonly CatalogModel[],
): Partial<Record<CatalogCapability, DefaultOption[]>> {
  const out: Partial<Record<CatalogCapability, DefaultOption[]>> = {};
  for (const row of rows) {
    for (const capability of row.capabilities ?? []) {
      (out[capability] ??= []).push({id: row.model_id, label: row.display_label || row.model_id});
    }
  }
  return out;
}

/** The chat rows grouped like `GET /api/models`: a system provider's rows
 *  under its name, an endpoint's under "System: <label>". */
export function chatDefaultGroups(
  rows: readonly CatalogModel[],
  endpoints: readonly {id: string; label: string}[],
): ModelGroup[] {
  const endpointLabel = new Map(endpoints.map((e) => [String(e.id), e.label]));
  const groups = new Map<string, ModelGroup>();
  for (const row of rows) {
    if (!(row.capabilities ?? []).includes('chat')) continue;
    const key = `${row.provider_kind}:${row.provider_ref}`;
    let group = groups.get(key);
    if (!group) {
      const ref = row.provider_ref;
      group =
        row.provider_kind === 'system'
          ? {group: providerGroupName(ref), provider: ref, configured: true, models: [], labels: {}}
          : {
              group: `System: ${endpointLabel.get(ref) ?? `endpoint:${ref.slice(0, 8)}`}`,
              provider: 'system',
              configured: true,
              models: [],
              labels: {},
            };
      groups.set(key, group);
    }
    group.models.push(row.model_id);
    group.labels![row.model_id] = row.display_label;
  }
  return [...groups.values()];
}

/** A system provider's group name as the server writes it (Python's
 *  `str.title()` for an all-lowercase ref, else the ref itself). */
function providerGroupName(ref: string): string {
  if (ref !== ref.toLowerCase()) return ref;
  return ref.replace(/(^|[^a-z])([a-z])/g, (_m, before: string, letter: string) => before + letter.toUpperCase());
}
