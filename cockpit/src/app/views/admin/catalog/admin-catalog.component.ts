import {ChangeDetectionStrategy, Component, computed, DestroyRef, DOCUMENT, effect, ElementRef, inject, Injector, OnInit, signal, viewChild} from '@angular/core';
import {EmbeddingFieldsComponent, EmbeddingSettings} from './embedding-fields.component';
import {tlsView} from '../providers/admin-providers.tls-pin';
import {takeUntilDestroyed} from '@angular/core/rxjs-interop';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {AdminModelsService, catalogErrorDetail} from '../../../core/services/admin-models.service';
import {AdminProvidersService} from '../../../core/services/admin-providers.service';
import {AdminUsersService} from '../../../core/services/admin-users.service';
import {ApiService} from '../../../core/services/api.service';
import {AdminModelsCoordinatorService} from '../models/admin-models-coordinator.service';
import {
  CATALOG_CAPABILITIES,
  CatalogCapability,
  CatalogModel,
  CatalogModelAccess,
  CatalogModelAccessFlag,
  CatalogModelTestResult,
  CatalogModelUpdateRequest,
  Project,
  User,
  CatalogProviderKind,
  LlmEndpoint,
  LlmEndpointDiscoveredModel,
  ImportableDiscoveryResult,
  LlmEndpointDiscoveryResult,
  SubscriptionDiscoveredModel,
  SubscriptionDiscoveryResult,
  SubscriptionImportResult,
} from '../../../core/models/api.model';
import {TTS_VOICE_CUSTOM, voicesForModelId} from '../../../core/models/tts-voices';
import {AppButtonComponent} from '../../../ui/button';
import {AppInputComponent} from '../../../ui/input';
import {AppTextareaComponent} from '../../../ui/textarea';
import {AppSelectComponent} from '../../../ui/select';
import {AppCheckboxComponent} from '../../../ui/checkbox';
import {AppFormFieldComponent} from '../../../ui/form-field';
import {AppBadgeComponent} from '../../../ui/badge';
import {HelmManagedBadgeComponent} from '../../../ui/helm-managed-badge/helm-managed-badge.component';
import {AppDialogComponent} from '../../../ui/dialog';
import {AppPresetChipsComponent, PresetOption} from '../../../ui/preset-chips';
import {AppMultiSelectComponent, MultiSelectOption} from '../../../ui/multi-select';
import {AppRadioComponent, AppRadioGroupComponent} from '../../../ui/radio-group';
import {formatTokens, parseTokens} from '../../../core/util/format-tokens';
import {
  catalogModelColor,
  isHexColor,
  isModelColorKey,
  isModelMaker,
  MODEL_COLOR_KEYS,
  modelColorKeyName,
  modelColorVar,
  modelMakerKey,
  parseHexColor,
} from '../../../core/util/model-color';

import {
  hasRequestFields,
  mergeRequestFields,
  mergeRowPrices,
  parseRequestFields,
  parseRowPrices,
  requestFieldsText,
  RowPricesDraft,
  rowPricesDraft,
  rowPricesOf,
} from './admin-catalog.request-fields';

interface ProviderOption {
  kind: CatalogProviderKind;
  ref: string;
  label: string;
  available: boolean;
}

export type ResearchOperation = 'search' | 'extract' | 'crawl' | 'map';

export const RESEARCH_OPERATIONS: ResearchOperation[] = [
  'search',
  'extract',
  'crawl',
  'map',
];

/** Mirrors src/tools/research/search.ADAPTER_NAMES and each adapter's ops. */
export const SEARCH_ADAPTER_OPTIONS: ReadonlyArray<{
  name: string;
  ops: readonly ResearchOperation[];
}> = [
  {name: 'brave', ops: ['search']},
  {name: 'crawl4ai', ops: ['extract', 'crawl', 'map']},
  {name: 'firecrawl', ops: RESEARCH_OPERATIONS},
  {name: 'searxng', ops: ['search']},
  {name: 'tavily', ops: RESEARCH_OPERATIONS},
];

/**
 * Stable transport marker on `llm_endpoints.transport_kind` for the shared
 * CLIProxyAPI deployment that fronts connected subscription accounts. The
 * frontend branches on this to give that source its subscription affordances
 * (account banner, per-account attribution, bulk import).
 *
 * Never branch on the label: it was renamed `codex-proxy` → `subscription-proxy`
 * and an admin can rename it again. The labels below are only the fallback for
 * a backend that predates the marker.
 */
const SUBSCRIPTION_PROXY_TRANSPORT = 'subscription-proxy';
const LEGACY_SUBSCRIPTION_LABELS = ['codex-proxy', 'subscription-proxy'];

/** True when an endpoint row is the shared subscription proxy. */
function isSubscriptionEndpoint(ep: LlmEndpoint | undefined): boolean {
  if (!ep) return false;
  if (ep.transport_kind === SUBSCRIPTION_PROXY_TRANSPORT) return true;
  return LEGACY_SUBSCRIPTION_LABELS.includes(ep.label);
}

/**
 * The non-OpenAI adapter(s) serving every catalog row on an endpoint
 * (SearXNG, Tavily, ElevenLabs…), or null when any row is a plain model or
 * the endpoint has no rows yet. Such a service has no `/models` route to
 * discover, unless its endpoint is `discoverable`. Mirrors `_service_adapter` in
 * `src/orchestrator/services/provider_catalog.py`, which refuses the probe.
 */
function serviceAdapterFor(rows: readonly CatalogModel[]): string | null {
  const adapters = new Set<string>();
  for (const row of rows) {
    const provider = row.params_json?.['provider'];
    const name = typeof provider === 'string' ? provider.trim() : '';
    if (!name || name.toLowerCase() === 'openai') return null;
    adapters.add(name);
  }
  return adapters.size > 0 ? [...adapters].sort().join(', ') : null;
}

type ImportableDiscovery = SubscriptionDiscoveryResult | ImportableDiscoveryResult;

/** Models to add in bulk (the subscription proxy, ElevenLabs), not a plain list of names. */
function isImportableDiscovery(
  result: LlmEndpointDiscoveryResult | ImportableDiscovery,
): result is ImportableDiscovery {
  const {subscription, importable} = result as Partial<SubscriptionDiscoveryResult & {importable: boolean}>;
  return subscription === true || importable === true;
}

/**
 * The `params_json` a bulk import would store for `m`, for a single add from
 * the form: a service's own, or the routing block (mirrors `routing_params_block` in
 * `src/shared/subscription_routing.py`, including the neutral Chat Completions
 * protocol for a needs-review model) plus the advertised output limit.
 */
function importedParams(m: SubscriptionDiscoveredModel): Record<string, unknown> {
  if (m.params) return m.params;
  const needsReview = m.support === 'needs_review';
  const isImage = (m.capability_hints ?? []).includes('image_generation');
  // An image row has no chat protocol: its wire shape is params.provider.
  const routing: Record<string, unknown> = isImage
    ? {}
    : {client_protocol: m.client_protocol || 'openai-chat'};
  if (m.sources.length > 0) routing['subscription_sources'] = [...m.sources];
  if (needsReview) routing['needs_review'] = true;
  const params: Record<string, unknown> = {routing};
  if (isImage) {
    params['provider'] = 'openai-images';
    params['ops'] = ['generate', 'edit'];
    params['billing'] = 'subscription';
  } else if (m.max_output_tokens) {
    params['max_output_tokens'] = m.max_output_tokens;
  }
  return params;
}

/** Adapters the agent's generate_image tool implements (params_json.provider). */
export const IMAGE_ADAPTER_OPTIONS: ReadonlyArray<string> = ['openai-images', 'gemini'];

/** Capabilities a catalog row must carry alone (mirrors the orchestrator). */
const EXCLUSIVE_CAPABILITIES: ReadonlyArray<CatalogCapability> = ['live_voice', 'image_generation'];

/**
 * Build the `capabilities[]` pre-fill from the discovery hint array.
 * Filters to known capability values and de-duplicates while preserving
 * the order the orchestrator emitted (chat-capable rows already include
 * `auxiliary`; multimodal families include `vision`).
 */
function hintsToCapabilities(
  hints: readonly string[] | null | undefined,
): CatalogCapability[] {
  const known: CatalogCapability[] = [
    'chat',
    'auxiliary',
    'embedding',
    'vision',
    'whisper',
    'tts',
    'search',
    'fetch',
    'rerank',
    'live_voice',
    'image_generation',
    'media_embedding',
  ];
  const isKnown = (v: string): v is CatalogCapability =>
    known.includes(v as CatalogCapability);
  const filtered = (hints ?? []).filter(isKnown);
  return filtered.length > 0 ? [...new Set(filtered)] : ['chat', 'auxiliary'];
}

/**
 * Low-window reasoning-starve warning for the Admin → Models form.
 *
 * Reasoning tokens share max_output_tokens, and the agent reserves output off the
 * back of the window: max_output is clamped to the "backstop" =
 * ctx - floor(0.80*ctx) - 4096 (mirrors loader.py _resolve_max_output_tokens /
 * CONTEXT_THRESHOLD_FRACTION + OUTPUT_SAFETY_MARGIN, floored at MIN 4096). At small
 * windows the backstop is the binding cap (the family value only caps at large
 * windows), so a too-low window silently starves reasoning. Warn under ~16k output
 * — the cap that originally truncated minimax mid-reasoning. Returns the warning
 * string, or null when the window is healthy / unset.
 * See knowledge-base/knowledge/features/reasoning_aware_max_output_tokens.md §5.4.
 */
/**
 * Where a row's price comes from. The three states `params_json.pricing_id` can express, mirroring
 * `orchestrator/services/openrouter_pricing.py`:
 *
 *  - key absent  → `auto`  : resolve from the model id itself (exact OpenRouter
 *                            id, the once-stripped remainder, then a unique bare
 *                            suffix). Works for `MiniMax-M3`; cannot work for a
 *                            name OpenRouter has never heard of.
 *  - non-empty   → `map`   : resolve against this exact OpenRouter id.
 *  - empty string→ `never` : force unpriced (self-hosted / free). `cost_usd`
 *                            stays NULL, which is NOT the same as $0.00.
 *
 * `own` is the row's own price (`params_json.rate_usd_per_million_tokens`), which
 * wins over all three.
 */
export type PricingMode = 'auto' | 'map' | 'own' | 'never';

export function pricingModeOf(params: Record<string, unknown> | null): PricingMode {
  if (rowPricesOf(params)) return 'own';
  const raw = params?.['pricing_id'];
  if (typeof raw !== 'string') return 'auto';
  return raw.trim() ? 'map' : 'never';
}

export function pricingIdOf(params: Record<string, unknown> | null): string {
  const raw = params?.['pricing_id'];
  return typeof raw === 'string' ? raw.trim() : '';
}

export function pricingLabelOf(params: Record<string, unknown> | null): string {
  switch (pricingModeOf(params)) {
    case 'map':
      return pricingIdOf(params);
    case 'never':
      return 'Never price';
    case 'own': {
      const prices = rowPricesOf(params);
      return `$${prices?.input} / $${prices?.output}`;
    }
    default:
      // Its request fields change what a call costs, so the price of the plain
      // model is not used for it.
      return hasRequestFields(params) ? 'No price' : 'Auto';
  }
}

/**
 * Merge a pricing choice into an existing `params_json`, preserving every other
 * key.
 *
 * PATCH replaces `params_json` **wholesale** (`params_json = $n` in
 * `PostgresDB.update_model` — there is no jsonb merge), so sending
 * `{pricing_id}` on its own would silently delete a TTS `voice` or an inference
 * override that the row already carried. Pass `undefined` to clear the key back
 * to auto-detect, `''` to force-unprice.
 */
export function mergePricingId(
  params: Record<string, unknown> | null,
  pricingId: string | undefined,
): Record<string, unknown> | null {
  const next: Record<string, unknown> = {...(params ?? {})};
  if (pricingId === undefined) {
    delete next['pricing_id'];
  } else {
    next['pricing_id'] = pricingId;
  }
  // A row left with no overrides at all goes back to SQL NULL rather than {}.
  return Object.keys(next).length ? next : null;
}

/**
 * The API shapes an endpoint-backed model can be called with. `label` is the
 * add form's wording; `short` fits a catalog table cell, with the full label
 * as its tooltip.
 */
export const CLIENT_PROTOCOLS: readonly {value: string; label: string; short: string}[] = [
  {value: 'openai-chat', label: 'OpenAI Chat Completions (openai-chat)', short: 'Chat Completions'},
  {value: 'openai-responses', label: 'OpenAI Responses (openai-responses)', short: 'Responses'},
  {value: 'anthropic-messages', label: 'Anthropic Messages (anthropic-messages)', short: 'Anthropic Messages'},
];

/**
 * Capabilities served through a model's LLM slot, the only call the API shape
 * governs (dispatch writes `client_protocol` into the `llm` section). A search,
 * speech, embedding or rerank row is never called with it.
 */
const API_SHAPE_CAPABILITIES: readonly CatalogCapability[] = ['chat', 'auxiliary', 'vision'];

/** The warning codes of `shared/request_fields.py`, each with a text in the i18n files. */
const REQUEST_FIELDS_WARNINGS: readonly string[] = [
  'overrides_temperature',
  'overrides_top_p',
  'overrides_length',
  'overrides_thinking',
  'no_price',
];

/**
 * Merge an API shape into an existing `params_json`, preserving every other
 * key (PATCH replaces `params_json` wholesale, see `mergePricingId`). A null
 * protocol removes `routing.client_protocol` and leaves the rest of `routing`.
 */
export function mergeRoutingProtocol(
  params: Record<string, unknown> | null,
  protocol: string | null,
): Record<string, unknown> {
  const next: Record<string, unknown> = {...(params ?? {})};
  const routing: Record<string, unknown> = {
    ...((next['routing'] as Record<string, unknown> | null | undefined) ?? {}),
  };
  if (protocol === null) {
    delete routing['client_protocol'];
  } else {
    routing['client_protocol'] = protocol;
  }
  if (Object.keys(routing).length) {
    next['routing'] = routing;
  } else {
    delete next['routing'];
  }
  return next;
}

/** Capabilities every user may use whatever a row's access says (decision 4). */
const ACCESS_EXEMPT: ReadonlySet<CatalogCapability> = new Set<CatalogCapability>(['embedding', 'media_embedding', 'rerank']);

/** A row takes an access setting unless its only capabilities are embedding/rerank. */
export function accessApplies(m: Pick<CatalogModel, 'capabilities'>): boolean {
  return (m.capabilities ?? []).some((c) => !ACCESS_EXEMPT.has(c));
}

/**
 * Another enabled row open to everyone that serves the same upstream model as
 * `row` (`served_model_id`, else `model_id`): restricting `row` alone then
 * leaves that model reachable. Null when there is none.
 */
export function openTwinOf(row: CatalogModel, rows: readonly CatalogModel[]): CatalogModel | null {
  const upstream = row.served_model_id || row.model_id;
  return (
    rows.find(
      (other) =>
        other.id !== row.id &&
        other.enabled &&
        (other.access ?? 'everyone') !== 'restricted' &&
        (other.served_model_id || other.model_id) === upstream,
    ) ?? null
  );
}

/**
 * The PATCH the Color dialog sends: `{color}` alone (a lower-case hex, a
 * default key, or null for the maker's default), or null when the choice is
 * the stored one, so an untouched dialog writes nothing.
 */
export function colorPatch(
  stored: string | null | undefined,
  draft: string | null,
): {color: string | null} | null {
  const before = stored ? stored.toLowerCase() : null;
  const after = draft ? draft.toLowerCase() : null;
  return before === after ? null : {color: after};
}

/**
 * A capability set after one checkbox click, in CATALOG_CAPABILITIES order so
 * the array sent is the same whatever the click order. Live voice and image
 * generation are each a row's only capability: ticking one clears the rest,
 * ticking anything else clears them.
 */
export function toggledCapabilities(
  current: readonly CatalogCapability[],
  capability: CatalogCapability,
  checked: boolean,
): CatalogCapability[] {
  const next = new Set(current);
  if (checked) {
    if (EXCLUSIVE_CAPABILITIES.includes(capability)) next.clear();
    else for (const exclusive of EXCLUSIVE_CAPABILITIES) next.delete(exclusive);
    if (capability === 'media_embedding') {
      for (const c of next) if (c !== 'embedding') next.delete(c);
    } else if (capability !== 'embedding') next.delete('media_embedding');
    next.add(capability);
  } else {
    next.delete(capability);
  }
  return CATALOG_CAPABILITIES.filter((c) => next.has(c));
}

/**
 * Capabilities the Edit dialog neither adds nor removes. Each comes with
 * settings only the add form asks for (a search/fetch adapter and its
 * operations; the live-voice or image adapter), and a row that has one keeps
 * its capabilities as they are: a model is not turned into another kind of
 * model by editing it.
 */
export const EDIT_LOCKED_CAPABILITIES: ReadonlySet<CatalogCapability> = new Set<CatalogCapability>([
  'search',
  'fetch',
  'live_voice',
  'image_generation',
]);

/** What the Edit dialog holds; `catalogEditPatch` compares it with the row. */
export interface CatalogEditDraft {
  displayLabel: string;
  /** Empty sends the model ID to the provider. */
  servedModelId: string;
  capabilities: CatalogCapability[];
  family: string;
  /** Null inherits the family default. */
  contextWindow: number | null;
  /** TTS and live-voice rows only; empty leaves the backend's default. */
  voice: string;
  /** The request fields as typed (JSON); empty for none. */
  requestFields: string;
  embedding?: EmbeddingSettings;
}

/** The row's voice, as `params_json.voice` keeps it ('' when there is none). */
export function voiceOf(params: Record<string, unknown> | null): string {
  const raw = params?.['voice'];
  return typeof raw === 'string' ? raw : '';
}

/**
 * The PATCH the Edit dialog sends: only the fields that differ from the row,
 * or null when nothing does, so an untouched dialog writes nothing (and does
 * not mark a Helm-managed row as edited). The voice and the request fields are
 * merged into the row's `params_json`, which PATCH replaces wholesale (see
 * `mergePricingId`); text that is no JSON object changes nothing. Family
 * and context window apply only to a model called through the chat slot, as
 * in the add form.
 */
export function catalogEditPatch(
  row: CatalogModel,
  draft: CatalogEditDraft,
): CatalogModelUpdateRequest | null {
  const patch: CatalogModelUpdateRequest = {};
  // An empty label falls back to the model ID, as when the row is added.
  const label = (draft.displayLabel.trim() || row.model_id).slice(0, 200);
  if (label !== row.display_label) patch.display_label = label;
  const served = draft.servedModelId.trim() || null;
  if (served !== (row.served_model_id ?? null)) patch.served_model_id = served;
  const capabilities = CATALOG_CAPABILITIES.filter((c) => draft.capabilities.includes(c));
  const stored = row.capabilities ?? [];
  if (
    capabilities.length !== stored.length ||
    capabilities.some((c) => !stored.includes(c))
  ) {
    patch.capabilities = capabilities;
  }
  if (!capabilities.some((c) => EDIT_LOCKED_CAPABILITIES.has(c))) {
    const family = draft.family.trim();
    if (family && family !== row.family) patch.family = family;
    if (draft.contextWindow !== (row.context_window ?? null)) {
      patch.context_window = draft.contextWindow;
    }
  }
  if (capabilities.includes('tts') || capabilities.includes('live_voice')) {
    const voice = draft.voice.trim();
    if (voice !== voiceOf(row.params_json)) {
      const params: Record<string, unknown> = {...(row.params_json ?? {})};
      if (voice) params['voice'] = voice;
      else delete params['voice'];
      patch.params_json = Object.keys(params).length ? params : null;
    }
  }
  if (draft.requestFields.trim() !== requestFieldsText(row.params_json)) {
    const typed = parseRequestFields(draft.requestFields);
    if (typed.ok) {
      patch.params_json = mergeRequestFields(
        patch.params_json === undefined ? row.params_json : patch.params_json,
        typed.fields,
      );
    }
  }
  const previous = row.params_json?.['embedding'];
  const takesEmbeddings = capabilities.includes('media_embedding') || capabilities.includes('embedding');
  const settings = takesEmbeddings ? draft.embedding ?? previous : undefined;
  if ((!takesEmbeddings && previous) || JSON.stringify(settings ?? {}) !== JSON.stringify(previous ?? {})) {
    const params = {...(patch.params_json === undefined ? row.params_json : patch.params_json)};
    if (settings && Object.keys(settings).length) params['embedding'] = settings;
    else delete params['embedding'];
    patch.params_json = Object.keys(params).length ? params : null;
  }
  return Object.keys(patch).length ? patch : null;
}

/**
 * The user picker's options: every user, then a listed user the list lacks
 * (by the name the access read returned), then a selected id neither knows.
 */
export function accessUserOptions(
  users: readonly Pick<User, 'id' | 'display_name' | 'email'>[],
  listed: readonly {id: string; display_name: string | null; email: string | null}[],
  selected: readonly string[],
  label: (name: string, email: string) => string,
): MultiSelectOption[] {
  const out: MultiSelectOption[] = [];
  const seen = new Set<string>();
  const add = (id: string, name: string | null | undefined, email: string | null | undefined) => {
    if (seen.has(id)) return;
    seen.add(id);
    out.push({value: id, label: email ? label(name || email, email) : name || id});
  };
  for (const u of users) add(u.id, u.display_name, u.email);
  for (const u of listed) add(u.id, u.display_name, u.email);
  for (const id of selected) add(id, null, null);
  return out;
}

/**
 * The project picker's options: every project, then a listed project the list
 * lacks, then a selected id neither knows. A personal (default) project is
 * marked, since many share a name.
 */
export function accessProjectOptions(
  projects: readonly Pick<Project, 'id' | 'name' | 'is_default'>[],
  listed: readonly {id: string; name: string; is_default: boolean}[],
  selected: readonly string[],
  personal: (name: string) => string,
): MultiSelectOption[] {
  const out: MultiSelectOption[] = [];
  const seen = new Set<string>();
  const add = (id: string, name: string, isDefault: boolean) => {
    if (seen.has(id)) return;
    seen.add(id);
    out.push({value: id, label: isDefault ? personal(name) : name});
  };
  for (const p of projects) add(p.id, p.name, p.is_default);
  for (const p of listed) add(p.id, p.name, p.is_default);
  for (const id of selected) add(id, id, false);
  return out;
}

export function reasoningStarveWarning(ctx: number | null): string | null {
  if (ctx == null || ctx <= 0) return null; // unset → family/default governs
  const backstop = Math.max(4096, ctx - Math.floor(ctx * 0.8) - 4096);
  if (backstop >= 16384) return null; // healthy output room
  return (
    `⚠ Low context window: per-turn output is capped at ~${backstop.toLocaleString()} ` +
    `tokens (≈20% of the window). Reasoning shares this budget, so reasoning models ` +
    `may truncate before answering. Raise the window for more output room.`
  );
}

@Component({
  selector: 'app-admin-catalog',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [
    EmbeddingFieldsComponent,
    HelmManagedBadgeComponent,
    TranslocoPipe,
    AppButtonComponent,
    AppInputComponent,
    AppTextareaComponent,
    AppSelectComponent,
    AppCheckboxComponent,
    AppFormFieldComponent,
    AppBadgeComponent,
    AppDialogComponent,
    AppPresetChipsComponent,
    AppMultiSelectComponent,
    AppRadioGroupComponent,
    AppRadioComponent,
  ],
  template: `
    <div class="admin-models">
      <p class="section-intro">
        Curate the LLM offerings available in sessions and jobs.
        Each model anchors to a configured provider (system API key) or a
        system endpoint.
      </p>

      <!-- Models list -->
        <section class="admin-section">
          <h2 class="section-title">Catalog rows</h2>

          <!-- Only the first load swaps the table for a placeholder. Every edit
               reloads the list, and dropping the rows meanwhile shrank the page
               under the scroll position, so each toggle jumped to the top. -->
          @if (models.loading() && models.models().length === 0) {
            <p class="muted">Loading…</p>
          } @else if (models.models().length === 0) {
            <p class="empty-state">
              Add a model from a configured provider to make it available
              in sessions and jobs.
            </p>
          } @else {
            @if (rowError()) {
              <p class="row-error" role="alert">{{ rowError() }}</p>
            }
            <!-- One grid for every group: each header and row is a subgrid of
                 it, so a column sits at the same x in every row of the page. -->
            <div class="catalog-grid">
            @for (group of groupedModels(); track group.key) {
              <div class="provider-group">
                <h3 class="group-title">{{ group.label }}</h3>
                <div class="model-header">
                  <span class="col-display">Display label</span>
                  <span class="col-id">Model ID</span>
                  <span class="col-capability">Capabilities</span>
                  <span class="col-family">Family</span>
                  <span class="col-context">Context</span>
                  <span class="col-pricing">Pricing</span>
                  <span class="col-protocol">API shape</span>
                  <span class="col-enabled">Enabled</span>
                  <span class="col-actions"></span>
                </div>
                @for (m of group.rows; track m.id) {
                  <div class="model-row">
                    <span class="col-display">
                      @if (takesColor(m)) {
                        <!-- The colour the row's model is painted with; opens the Color dialog. -->
                        <button
                          type="button"
                          class="color-swatch"
                          data-testid="color-swatch"
                          [title]="colorLabel(m)"
                          [attr.aria-label]="'admin.catalog.color.openLabel' | transloco: {label: m.display_label, color: colorLabel(m)}"
                          (click)="openColor(m)"
                        ><span class="color-dot" [style.background]="rowColor(m)"></span></button>
                      }
                      {{ m.display_label }}
                      <app-helm-managed-badge [managed]="m.managed_by_helm" [drift]="m.helm_drift" />
                      @if (accessApplies(m)) {
                        <!-- Who may use the row; opens the Access dialog. -->
                        <button
                          type="button"
                          class="access-cell"
                          data-testid="access-cell"
                          [class.restricted]="m.access === 'restricted'"
                          [attr.aria-label]="'admin.catalog.access.openLabel' | transloco: {label: m.display_label, access: accessLabel(m)}"
                          (click)="openAccess(m)"
                        >{{ accessLabel(m) }}</button>
                      }
                      @if (hasRequestFields(m)) {
                        <!-- What the row adds to every request; opens the Edit dialog. -->
                        <button
                          type="button"
                          class="access-cell"
                          data-testid="request-fields-mark"
                          [class.restricted]="requestFieldsWarnings(m).length > 0"
                          [title]="requestFieldsHint(m)"
                          [attr.aria-label]="'admin.catalog.requestFields.openLabel' | transloco: {label: m.display_label, fields: requestFieldsHint(m)}"
                          (click)="openEdit(m)"
                        >{{ 'admin.catalog.requestFields.mark' | transloco }}</button>
                      }
                    </span>
                    <span
                      class="col-id mono"
                      [title]="m.served_model_id ? 'Sent to the provider as ' + m.served_model_id : ''"
                    >{{ m.model_id }}@if (m.served_model_id) { → {{ m.served_model_id }}}</span>
                    <span class="col-capability">
                      <span class="cap-badges">
                        @for (cap of rowCapabilities(m); track cap) {
                          <app-badge tone="neutral" size="xs">{{ cap === 'media_embedding' ? ('admin.catalog.embedding.role' | transloco) : cap }}</app-badge>
                        }
                      </span>
                    </span>
                    <span class="col-family">{{ m.family }}</span>
                    <span
                      class="col-context"
                      [class.muted]="m.context_window_source === 'family_default'"
                      [title]="m.context_window_source === 'family_default' ? 'Family default' : 'Explicit per-model cap'"
                    >{{ fmtTokens(m.resolved_context_window) }}</span>
                    <span class="col-pricing">
                      <button
                        type="button"
                        class="pricing-cell"
                        [class.muted]="pricingModeOf(m.params_json) !== 'map'"
                        [class.mono]="pricingModeOf(m.params_json) === 'map'"
                        [title]="pricingHint(m)"
                        [attr.aria-label]="'Pricing source for ' + m.display_label + ': ' + pricingLabelOf(m.params_json) + '. Edit.'"
                        (click)="openPricing(m)"
                      >{{ pricingLabelOf(m.params_json) }}</button>
                    </span>
                    <span class="col-protocol">
                      @if (m.provider_kind !== 'endpoint') {
                        <span class="muted" title="Set by the provider, not editable here">—</span>
                      } @else if (!takesApiShape(m)) {
                        <span class="muted" title="Only chat models are called with an API shape">—</span>
                      } @else {
                        <!-- app-select keeps its own value after a pick; re-creating it
                             on a resync snaps it back to the row's shape: the stored
                             one, else the one the agent really calls it with. Keyed by
                             row + resync count, so only this row's control is rebuilt; the
                             key is read in the list (not in track) so a bump re-renders. -->
                        @for (control of [{key: resyncKey(m)}]; track control.key) {
                          <app-select
                            [value]="m.client_protocol || m.effective_client_protocol || null"
                            [ariaLabel]="'API shape for ' + m.display_label"
                            (changed)="setProtocol(m, $event)"
                          >
                            @for (p of clientProtocols; track p.value) {
                              <option [value]="p.value" [title]="p.label">{{ p.short }}</option>
                            }
                          </app-select>
                        }
                      }
                    </span>
                    <span class="col-enabled">
                      <!-- Re-created on a resync for the same reason as the select:
                           a cancelled or refused toggle must not stay ticked. -->
                      @for (control of [{key: resyncKey(m)}]; track control.key) {
                        <app-checkbox
                          size="sm"
                          [checked]="m.enabled"
                          [ariaLabel]="'Enabled: ' + m.display_label"
                          (changed)="toggleEnabled(m, $event)"
                        />
                      }
                    </span>
                    <span class="col-actions">
                      <span class="row-buttons">
                        <!-- The loading button hides its label behind a spinner, so the
                             label stays "Test": a longer one would only widen the
                             shared column, and shift every row, while the test runs. -->
                        <app-button
                          variant="secondary"
                          size="sm"
                          [loading]="testing() === m.id"
                          [disabled]="testing() === m.id"
                          (clicked)="testRow(m.id)"
                        >
                          Test
                        </app-button>
                        <app-button
                          variant="secondary"
                          size="sm"
                          data-testid="edit-row"
                          [ariaLabel]="'admin.catalog.edit.openLabel' | transloco: {label: m.display_label}"
                          (clicked)="openEdit(m)"
                        >
                          {{ 'common.edit' | transloco }}
                        </app-button>
                        <app-button
                          variant="danger"
                          size="sm"
                          (clicked)="deleteRow(m)"
                        >
                          Delete
                        </app-button>
                      </span>
                      @if (testResults()[m.id]; as result) {
                        <!-- Its own line, sized to the cell: a long provider error
                             must not widen the column for every row. -->
                        <span class="test-result" [title]="result.ok ? 'OK' : (result.error || 'failed')">
                          <app-badge
                            [tone]="result.ok ? 'success' : 'danger'"
                            size="xs"
                          >
                            <span class="test-result-text">{{ result.ok ? 'OK' : (result.error || 'failed') }}</span>
                          </app-badge>
                        </span>
                        @if (tlsView(result.tls); as tv) {
                          @if (tv.show) {
                            <span class="tls-note" data-testid="tls-note">
                              @if (tv.reasonKey) {
                                {{ tv.reasonKey | transloco }}
                              } @else if (tv.showMessage) {
                                {{ result.tls?.message }}
                              } @else if (tv.pinMatches) {
                                {{ 'admin.providers.endpoints.tls.pinMatches' | transloco }}
                              }
                              @if (tv.expiredPinDate) {
                                {{ 'admin.providers.endpoints.tls.expiredStillTrusted' | transloco: {date: tv.expiredPinDate} }}
                              }
                              @if (tv.trust) {
                                {{ 'admin.providers.endpoints.tls.catalogHint' | transloco }}
                              } @else if (tv.refusal) {
                                {{ tv.refusal }}
                              }
                            </span>
                          }
                        }
                      }
                    </span>
                  </div>
                }
              </div>
            }
            </div>
          }
        </section>

        <!-- Add model form -->
        <section class="admin-section">
          <h2 class="section-title">Add model</h2>

          <div class="create-form">
            <div class="form-row two-col">
              <app-form-field label="Provider">
                <app-select
                  [value]="formProviderKey()"
                  [disabled]="creating()"
                  (changed)="onProviderKeyChange($event)"
                >
                  @for (p of providerOptions(); track p.kind + ':' + p.ref) {
                    <option
                      [value]="p.kind + ':' + p.ref"
                      [disabled]="!p.available"
                    >
                      {{ p.label }}{{ p.available ? '' : ' (not configured)' }}
                    </option>
                  }
                </app-select>
              </app-form-field>
              @if (selectedIsEndpoint() && !formCapabilities().includes('media_embedding')) {
                <app-form-field label="API shape">
                  <app-select
                    [value]="formClientProtocol()"
                    [disabled]="creating()"
                    (changed)="formClientProtocol.set($event ?? 'openai-chat')"
                  >
                    @for (p of clientProtocols; track p.value) {
                      <option [value]="p.value">{{ p.label }}</option>
                    }
                  </app-select>
                </app-form-field>
              }
              <app-form-field [label]="'admin.catalog.edit.capabilities' | transloco">
                <fieldset class="cap-fieldset" [disabled]="creating()">
                  @for (c of capabilities; track c) {
                    <label class="cap-checkbox">
                      <app-checkbox
                        size="sm"
                        [checked]="formCapabilities().includes(c)"
                        [ariaLabel]="c === 'media_embedding' ? ('admin.catalog.embedding.role' | transloco) : c"
                        (changed)="toggleFormCapability(c, $event)"
                      />
                      <span>{{ c === 'media_embedding' ? ('admin.catalog.embedding.role' | transloco) : c }}</span>
                    </label>
                  }
                </fieldset>
              </app-form-field>
            </div>

            @if (formCapabilities().includes('embedding') || formCapabilities().includes('media_embedding')) {
              <app-embedding-fields prefix="add" [(settings)]="formEmbedding"
                [pictures]="formCapabilities().includes('media_embedding')" [disabled]="creating()" />
            }

            @if (selectedEndpointRef(); as endpointRef) {
              <div class="discover-pane" #discoverPane>
                @if (selectedIsSubscription()) {
                  @if (providers.subscriptionAvailability(); as subs) {
                    <div
                      class="subs-banner"
                      [class.ok]="subs.available"
                      [class.warn]="!subs.available"
                    >
                      @if (!subs.reachable) {
                        <span>
                          ⚠ The subscription proxy is not reachable. Enable it in the
                          deployment before registering models here.
                        </span>
                      } @else if (subs.available) {
                        <span>
                          ✓ Subscription proxy active —
                          {{ subs.account_count }} account{{ subs.account_count === 1 ? '' : 's' }}
                          connected
                        </span>
                      } @else {
                        <span>
                          ⚠ No connected subscription. Connect one in
                          Settings → AI Subscriptions before testing models, otherwise
                          dispatched calls will 401.
                        </span>
                      }
                    </div>
                  }
                }
                <div class="discover-actions">
                  @if (selectedService(); as service) {
                    <span class="muted">
                      {{ service.label }} is served by the {{ service.adapter }} adapter,
                      not a model server — there is no model list to discover.
                    </span>
                  } @else {
                    <app-button
                      variant="secondary"
                      size="sm"
                      [loading]="discovering()"
                      [disabled]="discovering()"
                      (clicked)="discoverFromEndpoint(endpointRef)"
                    >
                      {{ discovering() ? 'Discovering…' : 'Discover available models' }}
                    </app-button>
                  }
                  @if (discoverError()) {
                    <span class="discover-error" role="alert">{{ discoverError() }}</span>
                  } @else if (discoveredModels().length > 0) {
                    <span class="muted">
                      Click a model to autofill ID and label:
                    </span>
                  } @else if (subscriptionModels().length > 0) {
                    <span class="muted">
                      Tick models to add them in bulk, or use Fill form to add one with
                      your own settings:
                    </span>
                  }
                </div>

                <!-- Plain endpoint: unchanged quick-fill chips. -->
                @if (discoveredModels().length > 0) {
                  <div class="discover-list">
                    @for (m of discoveredModels(); track m.id) {
                      <button
                        type="button"
                        class="discover-chip"
                        (click)="applyDiscoveredModel(m)"
                      >
                        <span class="mono">{{ m.id }}</span>
                        <span class="discover-cap">
                          {{ m.capability_hints.join(', ') }}
                        </span>
                      </button>
                    }
                  </div>
                }

                <!-- Subscription proxy (attributed) and ElevenLabs: searchable, bulk-importable. -->
                @if (subscriptionModels().length > 0) {
                  @if (!subscriptionAttributionComplete()) {
                    <p class="subs-incomplete">
                      ⚠ Source attribution is incomplete — one or more accounts could not
                      be read. Models below may show no source; that means unknown, not
                      none.
                    </p>
                  }
                  <div class="subs-toolbar">
                    <app-input
                      [value]="modelFilter()"
                      placeholder="Filter models or sources…"
                      (changed)="modelFilter.set($event)"
                    />
                    <app-button
                      variant="ghost"
                      size="sm"
                      [disabled]="importing()"
                      (clicked)="selectAllSupported()"
                    >
                      Select supported
                    </app-button>
                    <app-button
                      variant="ghost"
                      size="sm"
                      [disabled]="importing() || subscriptionSelection().size === 0"
                      (clicked)="clearSelection()"
                    >
                      Clear
                    </app-button>
                    <app-button
                      variant="primary"
                      size="sm"
                      [loading]="importing()"
                      [disabled]="
                        importing() || importCapInvalid() || subscriptionSelection().size === 0
                      "
                      (clicked)="addSelectedModels()"
                    >
                      Add selected ({{ subscriptionSelection().size }})
                    </app-button>
                    <app-button
                      variant="secondary"
                      size="sm"
                      [loading]="importing()"
                      [disabled]="importing() || importCapInvalid() || importableCount() === 0"
                      (clicked)="addAllSupportedModels()"
                    >
                      Add all supported models ({{ importableCount() }})
                    </app-button>
                  </div>

                  @if (selectedIsSubscription()) {
                    <div class="subs-cap">
                      <span class="subs-cap-label">Cap context window at</span>
                      <app-input
                        type="text"
                        size="sm"
                        [value]="importCapText()"
                        placeholder="Model maximum"
                        ariaLabel="Cap context window at"
                        [invalid]="importCapInvalid()"
                        [disabled]="importing()"
                        (valueChange)="importCapText.set($event)"
                      />
                      <app-preset-chips
                        data-testid="import-cap-presets"
                        [options]="tokenPresetOptions"
                        [value]="importCapValue()"
                        [emptyLabel]="'admin.catalog.presets.modelMaximum' | transloco"
                        [disabled]="importing()"
                        [ariaLabel]="'admin.catalog.presets.contextCap' | transloco"
                        (picked)="pickImportCap($event)"
                      />
                      <span class="muted">
                        @if (importCapInvalid()) {
                          Enter a token count such as 200k or 200000.
                        } @else {
                          Each model added in bulk gets the smaller of this and its own
                          maximum. Leave empty to keep each model's maximum.
                        }
                      </span>
                    </div>
                  }

                  @if (importResult(); as result) {
                    <p class="subs-import-result">
                      Added {{ result.created.length }} · already registered
                      {{ result.skipped.length }} · not importable
                      {{ result.rejected.length }}
                    </p>
                  }

                  <div class="subs-model-list">
                    @for (m of filteredSubscriptionModels(); track m.id) {
                      <div
                        class="subs-model-row"
                        [class.registered]="m.registered"
                        [class.unsupported]="m.support === 'unsupported_modality'"
                      >
                        <app-checkbox
                          class="subs-model-pick"
                          size="sm"
                          [checked]="isSelected(m.id)"
                          [disabled]="m.registered || m.support === 'unsupported_modality'"
                          [ariaLabel]="m.id"
                          (changed)="toggleSelection(m, $event)"
                        >
                          <span class="subs-model-id mono">{{ m.id }}</span>
                        </app-checkbox>
                        <span class="subs-model-sources">
                          @if (m.params) {
                            <span class="muted">{{ (m.capability_hints.includes('tts')
                              ? 'admin.catalog.discover.speaks' : 'admin.catalog.discover.hears') | transloco }}</span>
                            @if (voicesOnly(m)) {
                              <app-badge tone="neutral" size="xs">{{ 'admin.catalog.discover.voicesOnly' | transloco }}</app-badge>
                            }
                          } @else if (m.sources.length > 0) {
                            @for (source of m.sources; track source) {
                              <app-badge tone="neutral" size="xs">{{ source }}</app-badge>
                            }
                          } @else {
                            <span class="muted">source unknown</span>
                          }
                        </span>
                        @if (m.context_window) {
                          <span class="subs-model-ctx">{{ m.context_window }}</span>
                        }
                        @if (m.registered) {
                          <app-badge tone="success" size="xs">registered</app-badge>
                        }
                        @if (m.routing_drift) {
                          <app-badge tone="warning" size="xs">routing differs</app-badge>
                        }
                        @if (m.support === 'unsupported_modality') {
                          <app-badge tone="danger" size="xs">not a chat model</app-badge>
                        } @else if (m.support === 'needs_review') {
                          <app-badge tone="warning" size="xs">{{ m.params
                            ? ('admin.catalog.discover.onRequest' | transloco) : 'needs review' }}</app-badge>
                        }
                        @if (!m.registered && m.support !== 'unsupported_modality') {
                          <app-button
                            variant="ghost"
                            size="sm"
                            [ariaLabel]="'Fill the form below with ' + m.id"
                            [disabled]="creating()"
                            (clicked)="applySubscriptionModel(m)"
                          >
                            Fill form
                          </app-button>
                        }
                      </div>
                    }
                  </div>
                }
              </div>
            }

            <div class="form-row two-col" #modelForm [class.form-flash]="formFlash()">
              <app-form-field label="Model ID">
                <app-input
                  [value]="formModelId()"
                  placeholder="e.g. claude-opus-4-7"
                  [disabled]="creating()"
                  (valueChange)="formModelId.set($event)"
                  (changed)="onModelIdChange($event)"
                />
              </app-form-field>
              <app-form-field label="Display label">
                <app-input
                  [value]="formDisplayLabel()"
                  [placeholder]="formModelId().trim() || 'Defaults to the model ID'"
                  [disabled]="creating()"
                  (changed)="formDisplayLabel.set($event)"
                />
              </app-form-field>
            </div>
            @if (modelIdHeldElsewhere(); as holder) {
              <p class="form-hint-warning" data-testid="model-id-taken">
                {{ formModelId().trim() }} is already in the catalog under {{ holder }}.
                A model ID can only be registered once: give this row its own ID (e.g.
                {{ suggestedModelId() }}) and set the served model id below to
                {{ formModelId().trim() }}.
              </p>
            }
            <div class="form-row two-col">
              <app-form-field
                label="Served model id"
                hint="The name sent to the provider, when it differs from the model id. The model id must then be this name plus a suffix, e.g. claude-opus-5-5-api."
              >
                <app-input
                  [value]="formServedModelId()"
                  placeholder="Leave empty to send the model ID"
                  [disabled]="creating()"
                  (valueChange)="formServedModelId.set($event)"
                />
              </app-form-field>
            </div>

            @if (researchCapabilitiesSelected()) {
              <div class="form-row two-col research-config">
                <app-form-field label="Search/fetch adapter">
                  <app-select
                    [value]="formSearchProvider()"
                    [disabled]="creating()"
                    (changed)="onSearchProviderChange($event)"
                  >
                    <option value="">Select an adapter</option>
                    @for (adapter of searchAdapterOptions; track adapter.name) {
                      <option [value]="adapter.name">{{ adapter.name }}</option>
                    }
                  </app-select>
                </app-form-field>
                <app-form-field label="Supported operations">
                  <fieldset class="cap-fieldset" [disabled]="creating()">
                    @for (op of researchOperations; track op) {
                      <label class="cap-checkbox">
                        <app-checkbox
                          size="sm"
                          [checked]="formSearchOps().includes(op)"
                          [disabled]="!isResearchOpSupported(op)"
                          [ariaLabel]="op"
                          (changed)="toggleFormSearchOp(op, $event)"
                        />
                        <span>{{ op }}</span>
                      </label>
                    }
                  </fieldset>
                </app-form-field>
              </div>
              @if (researchConfigurationError(); as error) {
                <p class="field-hint field-hint--warn">{{ error }}</p>
              }
            } @else if (imageGenerationSelected()) {
              <div class="form-row image-generation-config">
                <app-form-field [label]="'admin.catalog.imageGeneration.adapter' | transloco">
                  <app-select
                    [value]="formImageAdapter()"
                    [disabled]="creating()"
                    (changed)="formImageAdapter.set($event ?? 'openai-images')"
                  >
                    @for (adapter of imageAdapterOptions; track adapter) {
                      <option [value]="adapter">{{ adapter }}</option>
                    }
                  </app-select>
                </app-form-field>
              </div>
              <p class="field-hint">{{ 'admin.catalog.imageGeneration.hint' | transloco }}</p>
            } @else if (liveVoiceSelected()) {
              <div class="form-row live-voice-config">
                <app-form-field [label]="'admin.catalog.liveVoice.adapter' | transloco">
                  <app-input value="openai-live" [readonly]="true" />
                </app-form-field>
                <app-form-field [label]="'admin.catalog.liveVoice.voice' | transloco">
                  <app-input [value]="formVoice()" placeholder="marin"
                    [disabled]="creating()" (changed)="formVoice.set($event)" />
                </app-form-field>
              </div>
            } @else {
              <div class="form-row two-col chat-model-config" [class.form-flash]="formFlash()">
                <app-form-field label="Family">
                  <app-select
                    [value]="formFamily()"
                    [disabled]="creating()"
                    (changed)="onFamilyChange($event)"
                  >
                    @for (f of models.families(); track f) {
                      <option [value]="f">{{ f }}</option>
                    }
                  </app-select>
                </app-form-field>
                <app-form-field label="Context window (optional)" forId="catalog-context-window">
                  <app-input
                    #contextWindowInput
                    type="text"
                    inputId="catalog-context-window"
                    [value]="formContextWindowText()"
                    [placeholder]="contextWindowPlaceholder()"
                    [disabled]="creating()"
                    (changed)="onContextWindowChange($event)"
                  />
                  <app-preset-chips
                    class="field-presets"
                    data-testid="context-window-presets"
                    [options]="tokenPresetOptions"
                    [value]="formContextWindowText()"
                    [emptyLabel]="'admin.catalog.presets.familyDefault' | transloco"
                    [emptyHint]="familyDefaultHint()"
                    [disabled]="creating()"
                    [ariaLabel]="'admin.catalog.presets.contextWindow' | transloco"
                    (picked)="pickContextWindow($event)"
                  />
                  @if (contextWindowWarning(); as warn) {
                    <small
                      class="field-hint field-hint--warn"
                      [style.color]="'var(--color-warning, #b45309)'"
                      [style.display]="'block'"
                      [style.margin-top.px]="4"
                    >
                      {{ warn }}
                    </small>
                  }
                </app-form-field>
              </div>
            }

            @if (formCapabilities().includes('tts')) {
              <div class="form-row">
                <app-form-field label="Voice (optional)">
                  @if (ttsVoiceOptions().length > 0) {
                    <app-select
                      [value]="formVoiceCustom() ? CUSTOM_VOICE : formVoice()"
                      [disabled]="creating()"
                      (changed)="onVoiceSelect($event)"
                    >
                      <option value="">(backend default)</option>
                      @for (v of ttsVoiceOptions(); track v) {
                        <option [value]="v">{{ v }}</option>
                      }
                      <option [value]="CUSTOM_VOICE">Custom…</option>
                    </app-select>
                  } @else {
                    <app-input
                      [value]="formVoice()"
                      placeholder="e.g. af_heart, alloy — depends on the TTS backend"
                      [disabled]="creating()"
                      (changed)="formVoice.set($event)"
                    />
                  }
                </app-form-field>
              </div>
              @if (ttsVoiceOptions().length > 0 && formVoiceCustom()) {
                <div class="form-row">
                  <app-form-field label="Custom voice">
                    <app-input
                      [value]="formVoice()"
                      placeholder="exact voice id (must match the backend)"
                      [disabled]="creating()"
                      (changed)="formVoice.set($event)"
                    />
                  </app-form-field>
                </div>
              }
            }

            @if (formTakesRequestFields()) {
              <div class="form-row">
                <app-form-field
                  [label]="'admin.catalog.requestFields.label' | transloco"
                  [hint]="'admin.catalog.requestFields.hint' | transloco"
                  forId="catalog-form-request-fields"
                >
                  <app-textarea
                    class="mono"
                    inputId="catalog-form-request-fields"
                    data-testid="form-request-fields"
                    [value]="formRequestFields()"
                    [placeholder]="requestFieldsExample"
                    [disabled]="creating()"
                    (valueChange)="formRequestFields.set($event)"
                  />
                </app-form-field>
              </div>
            }

            <div class="form-row">
              <app-form-field label="Pricing ID (optional)">
                <app-input
                  [value]="formPricingId()"
                  [disabled]="creating()"
                  placeholder="OpenRouter ID, e.g. google/gemma-4-26b-a4b-it"
                  (valueChange)="formPricingId.set($event)"
                />
              </app-form-field>
              <p class="field-hint">
                Leave empty to auto-detect from the model ID. Set it when the
                model ID is not an OpenRouter name — otherwise usage meters with
                cost unknown. Editable later from the Pricing column.
              </p>
            </div>

            @if (formError()) {
              <p class="form-error">{{ formError() }}</p>
            }
            @if (addedWithWarnings(); as added) {
              <div class="form-hint-warning" role="status" data-testid="add-warnings">
                {{ 'admin.catalog.requestFields.added' | transloco: {label: added.display_label} }}
                <ul class="request-fields-warnings">
                  @for (warning of requestFieldsWarnings(added); track warning) {
                    <li>{{ warning }}</li>
                  }
                </ul>
              </div>
            }

            <div class="form-row">
              <app-button
                variant="primary"
                size="md"
                [loading]="creating()"
                [disabled]="!canSubmit() || creating()"
                (clicked)="submit()"
              >
                {{ creating() ? 'Adding…' : 'Add model' }}
              </app-button>
            </div>
          </div>
        </section>

        @if (pricingRow(); as row) {
          <app-dialog
            [open]="true"
            title="Pricing source"
            size="md"
            (closed)="closePricing()"
          >
            <p class="dialog-intro">
              How <strong>{{ row.display_label }}</strong> resolves to a $/token
              rate. Rates sync from OpenRouter's public catalog and are snapshotted
              onto each usage event when it is written, so a change here prices
              <em>future</em> usage — it does not reprice history.
            </p>

            <app-form-field label="Source">
              <app-select
                [value]="pricingMode()"
                [disabled]="pricingSaving()"
                (changed)="onPricingModeChange($event)"
              >
                <option value="auto">Auto-detect from the model ID</option>
                <option value="map">Map to an OpenRouter model ID</option>
                <option value="own">{{ 'admin.catalog.ownPrice.option' | transloco }}</option>
                <option value="never">Never price (self-hosted / free)</option>
              </app-select>
            </app-form-field>

            @if (pricingMode() === 'map') {
              <app-form-field label="OpenRouter model ID">
                <app-input
                  [value]="pricingDraft()"
                  [disabled]="pricingSaving()"
                  placeholder="e.g. google/gemma-4-26b-a4b-it"
                  (valueChange)="pricingDraft.set($event)"
                />
              </app-form-field>
              <p class="field-hint">
                The full ID as OpenRouter publishes it, provider prefix included.
                Use this for a self-hosted model whose name has no OpenRouter
                equivalent — the rate is then a list-price equivalent, not billed
                spend.
              </p>
            }
            @if (pricingMode() === 'auto' && hasRequestFields(row)) {
              <p class="field-hint field-hint--warn" data-testid="pricing-no-auto">
                {{ 'admin.catalog.ownPrice.notFromId' | transloco }}
              </p>
            }
            @if (pricingMode() === 'own') {
              <div class="own-price" data-testid="own-price">
                @for (field of ownPriceFields; track field.name) {
                  <app-form-field [label]="field.label | transloco" [forId]="'catalog-own-price-' + field.name">
                    <app-input
                      type="text"
                      [inputId]="'catalog-own-price-' + field.name"
                      [value]="ownPrice()[field.name]"
                      [disabled]="pricingSaving()"
                      [placeholder]="field.example"
                      (valueChange)="setOwnPrice(field.name, $event)"
                    />
                  </app-form-field>
                }
              </div>
              <p class="field-hint">{{ 'admin.catalog.ownPrice.hint' | transloco }}</p>
            }
            @if (pricingMode() === 'never') {
              <p class="field-hint">
                Usage is still metered in full; only the cost stays unknown
                (<code>null</code>), which the UI must not render as $0.00.
              </p>
            }

            @if (pricingError(); as err) {
              <p class="form-error">{{ err }}</p>
            }

            <div appDialogActions>
              <app-button
                variant="secondary"
                size="sm"
                [disabled]="pricingSaving()"
                (clicked)="closePricing()"
              >Cancel</app-button>
              <app-button
                variant="primary"
                size="sm"
                [loading]="pricingSaving()"
                [disabled]="pricingSaving()"
                (clicked)="savePricing()"
              >Save</app-button>
            </div>
          </app-dialog>
        }

        @if (editRow(); as row) {
          <app-dialog
            [open]="true"
            [title]="'admin.catalog.edit.title' | transloco"
            size="md"
            (closed)="closeEdit()"
          >
            <!-- What the row is, and stays: the model ID and its provider. -->
            <dl class="edit-identity" data-testid="edit-identity">
              <div>
                <dt>{{ 'admin.catalog.edit.modelId' | transloco }}</dt>
                <dd class="mono">{{ row.model_id }}</dd>
              </div>
              <div>
                <dt>{{ 'admin.catalog.edit.provider' | transloco }}</dt>
                <dd>{{ row.provider_kind === 'endpoint' ? endpointLabel(row.provider_ref) : row.provider_ref }}</dd>
              </div>
            </dl>
            <p class="field-hint edit-identity-hint">{{ 'admin.catalog.edit.identityHint' | transloco }}</p>

            <div class="edit-fields">
              <app-form-field [label]="'admin.catalog.edit.displayLabel' | transloco">
                <app-input
                  data-testid="edit-label"
                  [value]="editLabel()"
                  [placeholder]="row.model_id"
                  [disabled]="editSaving()"
                  (valueChange)="editLabel.set($event)"
                />
              </app-form-field>

              @if (editTakesServedModelId()) {
                <app-form-field
                  [label]="'admin.catalog.edit.servedModelId' | transloco"
                  [hint]="'admin.catalog.edit.servedModelIdHint' | transloco"
                >
                  <app-input
                    data-testid="edit-served"
                    [value]="editServedModelId()"
                    [placeholder]="'admin.catalog.edit.servedModelIdEmpty' | transloco"
                    [disabled]="editSaving()"
                    (valueChange)="editServedModelId.set($event)"
                  />
                </app-form-field>
              }

              <app-form-field [label]="'admin.catalog.edit.capabilities' | transloco">
                @if (editCapabilitiesLocked()) {
                  <!-- A search, fetch, live-voice or image row keeps its capabilities. -->
                  <span class="cap-badges" data-testid="edit-caps-fixed">
                    @for (c of editCapabilities(); track c) {
                      <app-badge tone="neutral" size="xs">{{ c }}</app-badge>
                    }
                  </span>
                } @else {
                  <!-- Only the capabilities an edit may add or remove. -->
                  <fieldset class="cap-fieldset" data-testid="edit-caps" [disabled]="editSaving()">
                    @for (c of editCapabilityOptions; track c) {
                      <label class="cap-checkbox">
                        <app-checkbox
                          size="sm"
                          [checked]="editCapabilities().includes(c)"
                          [ariaLabel]="c === 'media_embedding' ? ('admin.catalog.embedding.role' | transloco) : c"
                          (changed)="toggleEditCapability(c, $event)"
                        />
                        <span>{{ c === 'media_embedding' ? ('admin.catalog.embedding.role' | transloco) : c }}</span>
                      </label>
                    }
                  </fieldset>
                }
              </app-form-field>
              <p class="field-hint">
                {{ (editCapabilitiesLocked() ? 'admin.catalog.edit.capabilitiesLocked' : 'admin.catalog.edit.capabilitiesHint') | transloco }}
              </p>

              @if (editCapabilities().includes('embedding') || editCapabilities().includes('media_embedding')) {
                <app-embedding-fields prefix="edit" [(settings)]="editEmbedding"
                  [pictures]="editCapabilities().includes('media_embedding')" [disabled]="editSaving()" />
              }

              @if (editTakesFamily()) {
                <app-form-field [label]="'admin.catalog.edit.family' | transloco">
                  <app-select
                    data-testid="edit-family"
                    [value]="editFamily()"
                    [disabled]="editSaving()"
                    (changed)="editFamily.set($event ?? editFamily())"
                  >
                    @for (f of editFamilyOptions(); track f) {
                      <option [value]="f">{{ f }}</option>
                    }
                  </app-select>
                </app-form-field>
                <app-form-field [label]="'admin.catalog.edit.contextWindow' | transloco" forId="catalog-edit-context-window">
                  <app-input
                    type="text"
                    inputId="catalog-edit-context-window"
                    data-testid="edit-context"
                    [value]="editContextText()"
                    [placeholder]="editContextPlaceholder()"
                    [invalid]="editContextInvalid()"
                    [disabled]="editSaving()"
                    (valueChange)="editContextText.set($event)"
                  />
                  <app-preset-chips
                    class="field-presets"
                    [options]="tokenPresetOptions"
                    [value]="editContextValue()"
                    [emptyLabel]="'admin.catalog.presets.familyDefault' | transloco"
                    [emptyHint]="editFamilyDefaultHint()"
                    [disabled]="editSaving()"
                    [ariaLabel]="'admin.catalog.presets.contextWindow' | transloco"
                    (picked)="pickEditContextWindow($event)"
                  />
                  @if (editContextWarning(); as warn) {
                    <small class="field-hint field-hint--warn">{{ warn }}</small>
                  }
                </app-form-field>
              }

              @if (editTakesVoice()) {
                <app-form-field [label]="'admin.catalog.liveVoice.voice' | transloco">
                  <app-input
                    data-testid="edit-voice"
                    [value]="editVoice()"
                    placeholder="e.g. af_heart, alloy, marin"
                    [disabled]="editSaving()"
                    (valueChange)="editVoice.set($event)"
                  />
                </app-form-field>
              }

              @if (editTakesRequestFields()) {
                <app-form-field
                  [label]="'admin.catalog.requestFields.label' | transloco"
                  [hint]="'admin.catalog.requestFields.hint' | transloco"
                  forId="catalog-edit-request-fields"
                >
                  <app-textarea
                    class="mono"
                    inputId="catalog-edit-request-fields"
                    data-testid="edit-request-fields"
                    [rows]="4"
                    [value]="editRequestFields()"
                    [placeholder]="requestFieldsExample"
                    [disabled]="editSaving()"
                    (valueChange)="editRequestFields.set($event)"
                  />
                </app-form-field>
                @if (requestFieldsWarnings(row); as warnings) {
                  @if (warnings.length) {
                    <ul
                      class="field-hint field-hint--warn request-fields-warnings"
                      data-testid="edit-request-fields-warnings"
                    >
                      @for (warning of warnings; track warning) {
                        <li>{{ warning }}</li>
                      }
                    </ul>
                  }
                }
              }
            </div>

            @if (editSaved()) {
              <p class="field-hint" role="status" data-testid="edit-saved">
                {{ 'admin.catalog.requestFields.savedWithWarnings' | transloco }}
              </p>
            }

            @if (editError(); as err) {
              <p class="form-error" role="alert" data-testid="edit-error">{{ err }}</p>
            }

            <div appDialogActions>
              <app-button
                variant="secondary"
                size="sm"
                [disabled]="editSaving()"
                (clicked)="closeEdit()"
              >{{ (editSaved() ? 'common.close' : 'common.cancel') | transloco }}</app-button>
              <app-button
                variant="primary"
                size="sm"
                data-testid="edit-save"
                [loading]="editSaving()"
                [disabled]="editSaving()"
                (clicked)="saveEdit()"
              >{{ 'common.save' | transloco }}</app-button>
            </div>
          </app-dialog>
        }

        @if (accessRow(); as row) {
          <app-dialog
            [open]="true"
            [title]="'admin.catalog.access.title' | transloco"
            size="md"
            (closed)="closeAccess()"
          >
            <p class="dialog-intro">
              {{ 'admin.catalog.access.intro' | transloco: {label: row.display_label} }}
            </p>

            @if (accessLoading()) {
              <p class="muted">{{ 'admin.catalog.access.loading' | transloco }}</p>
            } @else {
              <app-radio-group
                orientation="vertical"
                [value]="accessMode()"
                [disabled]="accessSaving()"
                (valueChange)="setAccessMode($event)"
              >
                <app-radio value="everyone">{{ 'admin.catalog.access.everyone' | transloco }}</app-radio>
                <app-radio value="restricted">{{ 'admin.catalog.access.restricted' | transloco }}</app-radio>
              </app-radio-group>

              <div class="access-pickers">
                <app-form-field [label]="'admin.catalog.access.users' | transloco">
                  <app-multi-select
                    data-testid="access-users"
                    [fullWidth]="true"
                    [options]="accessUserOptions()"
                    [selected]="accessUsers()"
                    [label]="'admin.catalog.access.noUsers' | transloco"
                    [filterPlaceholder]="'admin.catalog.access.filterUsers' | transloco"
                    [disabled]="accessMode() !== 'restricted' || accessSaving()"
                    (selectionChange)="accessUsers.set($event)"
                  />
                </app-form-field>
                <app-form-field [label]="'admin.catalog.access.projects' | transloco">
                  <app-multi-select
                    data-testid="access-projects"
                    [fullWidth]="true"
                    [options]="accessProjectOptions()"
                    [selected]="accessProjects()"
                    [label]="'admin.catalog.access.noProjects' | transloco"
                    [filterPlaceholder]="'admin.catalog.access.filterProjects' | transloco"
                    [disabled]="accessMode() !== 'restricted' || accessSaving()"
                    (selectionChange)="accessProjects.set($event)"
                  />
                </app-form-field>
              </div>
              <p class="field-hint">{{ 'admin.catalog.access.hint' | transloco }}</p>

              @if (accessMode() === 'restricted' && openTwinOf(row); as twin) {
                <p class="form-hint-warning" data-testid="access-twin-warning">
                  {{ 'admin.catalog.access.twinWarning' | transloco: {label: twin.display_label, model: twin.model_id} }}
                </p>
              }
            }

            @if (accessError(); as err) {
              <p class="form-error" role="alert" data-testid="access-error">{{ err }}</p>
            }

            <div appDialogActions>
              <app-button
                variant="secondary"
                size="sm"
                [disabled]="accessSaving()"
                (clicked)="closeAccess()"
              >{{ 'common.cancel' | transloco }}</app-button>
              <app-button
                variant="primary"
                size="sm"
                data-testid="access-save"
                [loading]="accessSaving()"
                [disabled]="accessSaving() || accessLoading()"
                (clicked)="saveAccess()"
              >{{ 'common.save' | transloco }}</app-button>
            </div>
          </app-dialog>
        }

        @if (colorRow(); as row) {
          <app-dialog
            [open]="true"
            [title]="'admin.catalog.color.title' | transloco"
            size="md"
            (closed)="closeColor()"
          >
            <p class="dialog-intro">
              {{ 'admin.catalog.color.intro' | transloco: {label: row.display_label} }}
            </p>

            <!-- The well shows what Save would apply, a preset in the current
                 theme's shade; the hex field holds only the admin's own colour. -->
            <div class="color-fields">
              <app-input
                type="color"
                data-testid="color-well"
                [fullWidth]="false"
                [value]="colorWellValue()"
                [disabled]="colorSaving()"
                [ariaLabel]="'admin.catalog.color.picker' | transloco"
                (valueChange)="pickColorWell($event)"
              />
              <app-input
                type="text"
                class="color-hex"
                data-testid="color-hex"
                [fullWidth]="false"
                [value]="colorHexText()"
                [placeholder]="colorWellValue()"
                [invalid]="colorHexInvalid()"
                [disabled]="colorSaving()"
                [ariaLabel]="'admin.catalog.color.hex' | transloco"
                (valueChange)="onColorHexText($event)"
              />
            </div>
            <app-preset-chips
              class="color-presets"
              data-testid="color-presets"
              [options]="colorPresets()"
              [value]="colorDraft() ?? ''"
              [emptyLabel]="defaultColorLabel(row)"
              [emptyHint]="defaultColorName(row)"
              [emptySwatch]="defaultColorVar(row)"
              [disabled]="colorSaving()"
              [ariaLabel]="'admin.catalog.color.presets' | transloco"
              (picked)="pickColorPreset($event)"
            />
            <p class="field-hint">{{ 'admin.catalog.color.hint' | transloco }}</p>

            @if (colorError(); as err) {
              <p class="form-error" role="alert" data-testid="color-error">{{ err }}</p>
            }

            <div appDialogActions>
              <app-button
                variant="secondary"
                size="sm"
                [disabled]="colorSaving()"
                (clicked)="closeColor()"
              >{{ 'common.cancel' | transloco }}</app-button>
              <app-button
                variant="primary"
                size="sm"
                data-testid="color-save"
                [loading]="colorSaving()"
                [disabled]="colorSaving()"
                (clicked)="saveColor()"
              >{{ 'common.save' | transloco }}</app-button>
            </div>
          </app-dialog>
        }
    </div>
  `,
  styles: [`
    :host {
      display: block;
      /* The table collapses to cards by the width it really has, which the
         sidebar changes independently of the viewport. */
      container: catalog / inline-size;
    }
    .admin-models {
      display: block;
    }
    .section-intro {
      font-size: 13px;
      color: var(--text-muted);
      margin: 0 0 16px 0;
    }
    .admin-section { margin-bottom: 32px; }
    .section-title {
      font-size: 16px;
      font-weight: 600;
      margin: 0 0 12px 0;
      color: var(--text-primary);
    }
    /* One set of column tracks for the whole catalog. Headers and rows are
       subgrids of it, so every column lines up across rows and provider
       groups; before, each row was its own grid and the flexible columns
       shrank to whatever that row's text allowed. Text columns share the
       space left after the content-sized ones and wrap inside it. */
    .catalog-grid {
      display: grid;
      grid-template-columns:
        minmax(110px, 1fr)    /* display label */
        minmax(130px, 1.3fr)  /* model id */
        minmax(100px, 1fr)    /* capabilities */
        auto                  /* family */
        auto                  /* context */
        auto                  /* pricing, capped by .pricing-cell */
        auto                  /* api shape */
        auto                  /* enabled */
        auto;                 /* actions */
      column-gap: 12px;
    }
    .provider-group {
      grid-column: 1 / -1;
      display: grid;
      grid-template-columns: subgrid;
      row-gap: 4px;
      margin-bottom: 18px;
    }
    .group-title {
      grid-column: 1 / -1;
      font-size: 13px;
      font-weight: 600;
      color: var(--text-muted);
      text-transform: uppercase;
      letter-spacing: 0.06em;
      margin: 12px 0 2px 0;
    }
    .row-error {
      color: var(--danger, #c0392b);
      font-size: 13px;
      margin: 0 0 8px;
    }
    .model-header,
    .model-row {
      grid-column: 1 / -1;
      display: grid;
      grid-template-columns: subgrid;
      align-items: center;
      padding: 8px 12px;
      font-size: 13px;
    }
    .model-row > * {
      min-width: 0;
      overflow-wrap: anywhere;
    }
    .model-header {
      font-weight: 600;
      color: var(--text-muted);
      text-transform: uppercase;
      letter-spacing: 0.06em;
      font-size: 11px;
    }
    .model-row {
      background: var(--surface-0);
      border-radius: var(--radius-control);
      color: var(--text-primary);
    }
    .mono { font-family: ui-monospace, monospace; font-size: 12px; }
    /* Reads as a cell, behaves as a button — the whole value is the hit target
       so there is no separate pencil competing for width in a dense row. */
    .pricing-cell {
      background: none;
      border: none;
      padding: 2px 4px;
      margin: -2px -4px;
      font: inherit;
      color: inherit;
      text-align: left;
      cursor: pointer;
      border-radius: var(--radius-control);
      max-width: 100%;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    /* A mapped OpenRouter id can be long; its column is content-sized, so the
       cap here is the column's cap. The full id is in the tooltip. */
    .col-pricing .pricing-cell {
      max-width: 160px;
    }
    .col-family,
    .col-context {
      white-space: nowrap;
    }
    .pricing-cell:hover,
    .pricing-cell:focus-visible {
      background: var(--hover);
      color: var(--text-primary);
    }
    /* Who may use the row: a quiet line under the label, a button like the
       pricing cell, so the grid needs no column of its own. */
    .access-cell {
      display: block;
      background: none;
      border: none;
      padding: 1px 4px;
      margin: 2px -4px 0;
      font: inherit;
      font-size: 11px;
      color: var(--text-muted);
      text-align: left;
      cursor: pointer;
      border-radius: var(--radius-control);
    }
    .access-cell.restricted {
      color: var(--warning, #b45309);
    }
    .access-cell:hover,
    .access-cell:focus-visible {
      background: var(--hover);
      color: var(--text-primary);
    }
    /* The row's model colour before its label: a dot in a hit target the
       size of a small control. The inset edge keeps an admin's colour that
       is close to the row fill findable. */
    .color-swatch {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      inline-size: 20px;
      block-size: 20px;
      padding: 0;
      margin: -2px 2px -2px -4px;
      vertical-align: middle;
      background: none;
      border: none;
      border-radius: var(--radius-control);
      cursor: pointer;
    }
    .color-swatch:hover,
    .color-swatch:focus-visible {
      background: var(--hover);
    }
    .color-dot {
      inline-size: 12px;
      block-size: 12px;
      border-radius: 50%;
      box-shadow: inset 0 0 0 1px color-mix(in srgb, var(--text-primary) 18%, transparent);
    }
    .color-fields {
      display: flex;
      align-items: center;
      gap: 8px;
      margin-bottom: 10px;
    }
    .color-hex {
      inline-size: 120px;
      font-family: ui-monospace, monospace;
    }
    .access-pickers {
      display: flex;
      flex-direction: column;
      gap: 10px;
      margin-top: 12px;
    }
    .edit-fields {
      display: flex;
      flex-direction: column;
      gap: 12px;
      margin-bottom: 8px;
    }
    /* The hint under the capabilities sits with them, not a full gap below. */
    .edit-fields > .field-hint {
      margin-top: -8px;
    }
    /* The fixed part of the row, boxed apart from the fields below it. */
    .edit-identity {
      display: flex;
      flex-wrap: wrap;
      gap: 6px 24px;
      margin: 0;
      padding: 8px 12px;
      border: 1px solid var(--border-color);
      border-radius: var(--radius-control);
      background: var(--surface-0);
      font-size: 13px;
    }
    .edit-identity > div {
      display: flex;
      gap: 8px;
      align-items: baseline;
      min-width: 0;
    }
    .edit-identity dt {
      color: var(--text-muted);
      font-size: 12px;
    }
    .edit-identity dd {
      margin: 0;
      color: var(--text-primary);
      overflow-wrap: anywhere;
    }
    /* Outranks .field-hint's own margin, which comes later in this sheet. */
    .field-hint.edit-identity-hint {
      margin: 6px 0 16px;
    }
    .request-fields-warnings {
      margin: 4px 0 0;
      padding-left: 18px;
    }
    .own-price {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
      gap: 12px;
      margin-top: 12px;
    }
    .field-hint--warn {
      color: var(--color-warning, #b45309);
    }
    .edit-fields .field-hint--warn {
      display: block;
      margin-top: 4px;
      color: var(--color-warning, #b45309);
    }
    .dialog-intro {
      margin: 0 0 12px;
      color: var(--text-secondary);
      font-size: 13px;
      line-height: 1.5;
    }
    .field-hint {
      margin: 6px 0 0;
      color: var(--text-muted);
      font-size: 12px;
      line-height: 1.5;
    }
    .empty-state {
      padding: 24px;
      text-align: center;
      color: var(--text-muted);
      background: var(--surface-0);
      border-radius: var(--radius-surface);
    }
    .muted { color: var(--text-muted); }
    .col-actions {
      display: flex;
      flex-direction: column;
      align-items: flex-start;
      gap: 4px;
    }
    .row-buttons {
      display: flex;
      gap: 8px;
      align-items: center;
    }
    /* contain: inline-size takes the result out of the column's content
       width (a column flexbox is as wide as its widest item), so a long error
       ellipsizes on its own line under the buttons instead of widening the
       shared column, and shifting every row, after a test. */
    .test-result {
      align-self: stretch;
      contain: inline-size;
      display: flex;
    }
    .test-result app-badge {
      max-width: 100%;
    }
    .tls-note {
      font-size: 11px;
      color: var(--text-muted);
    }
    .test-result-text {
      min-width: 0;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .cap-badges {
      display: flex;
      flex-wrap: wrap;
      gap: 4px;
    }
    .cap-fieldset {
      display: flex;
      flex-wrap: wrap;
      gap: 8px 14px;
      padding: 6px 8px;
      border: 1px solid var(--border-color);
      border-radius: var(--radius-control);
      background: var(--surface-0);
    }
    .cap-fieldset[disabled] { opacity: 0.6; pointer-events: none; }
    .cap-checkbox {
      display: inline-flex;
      align-items: center;
      gap: 4px;
      font-size: 12px;
      color: var(--text-primary);
      cursor: pointer;
      user-select: none;
    }
    .create-form {
      padding: 16px;
      background: var(--surface-0);
      border-radius: var(--radius-surface);
    }
    .form-row {
      display: flex;
      gap: 12px;
      margin-bottom: 12px;
    }
    .form-row.two-col > * { flex: 1; }
    .form-error {
      color: var(--danger);
      font-size: 12px;
      margin: 4px 0 8px 0;
    }
    .form-hint-warning {
      color: var(--warning, #b45309);
      font-size: 12px;
      margin: 0 0 8px 0;
    }
    .discover-pane {
      margin-bottom: 12px;
      padding: 10px 12px;
      background: var(--app-bg);
      border: 1px dashed var(--border-color);
      border-radius: var(--radius-surface);
    }
    .discover-actions {
      display: flex;
      align-items: center;
      gap: 10px;
      flex-wrap: wrap;
    }
    .discover-error {
      flex: 1 1 240px;
      min-width: 0;
      color: var(--danger);
      font-size: 12px;
      overflow-wrap: anywhere;
    }
    .discover-list {
      margin-top: 10px;
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
    }
    .discover-chip {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      padding: 4px 10px;
      background: var(--surface-0);
      border: 1px solid var(--border-color);
      border-radius: var(--radius-pill);
      font-size: 12px;
      color: var(--text-primary);
      cursor: pointer;
      font-family: inherit;
    }
    .discover-chip:hover {
      border-color: var(--accent-color);
      color: var(--accent-color);
    }
    .discover-cap {
      font-size: 11px;
      text-transform: uppercase;
      letter-spacing: 0.06em;
      color: var(--text-muted);
    }
    .subs-banner {
      margin-bottom: 10px;
      padding: 6px 10px;
      border-radius: var(--radius-control);
      font-size: 12px;
      line-height: 1.4;
    }
    .subs-banner.ok {
      background: var(--success-tint);
      color: var(--success);
    }
    .subs-banner.warn {
      background: var(--danger-tint);
      color: var(--danger);
    }
    .subs-incomplete {
      margin: 8px 0;
      font-size: 12px;
      color: var(--warning, #b45309);
      line-height: 1.4;
    }
    .subs-toolbar {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
      margin: 10px 0;
    }
    .subs-toolbar > app-input {
      flex: 1 1 220px;
    }
    .subs-import-result {
      margin: 0 0 10px 0;
      font-size: 12px;
      color: var(--text-secondary);
    }
    .subs-model-list {
      display: flex;
      flex-direction: column;
      gap: 4px;
      max-height: 320px;
      overflow-y: auto;
      border: 1px solid var(--border-color);
      border-radius: var(--radius-surface);
      padding: 8px;
    }
    .subs-model-row {
      display: flex;
      flex: none;
      flex-wrap: wrap;
      align-items: center;
      gap: 4px 8px;
      /* The sm "Fill form" button's height, so rows without one line up. */
      min-height: 28px;
      padding: 4px 6px;
      border-radius: var(--radius-control);
      font-size: 12px;
    }
    .subs-model-row.registered {
      opacity: 0.75;
    }
    .subs-model-row.unsupported {
      opacity: 0.6;
    }
    /* The whole name is the checkbox's label, so clicking it ticks the box. */
    .subs-model-pick {
      flex: 1 1 12rem;
      min-width: 0;
    }
    .subs-model-id {
      color: var(--text-primary);
      font-size: 12px;
    }
    .subs-cap {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
      margin: 8px 0;
      font-size: 12px;
    }
    .subs-cap-label {
      color: var(--text-secondary);
    }
    .subs-cap app-input {
      width: 140px;
      flex: none;
    }
    /* Preset chips under a field, at the distance a field hint keeps. */
    .field-presets {
      margin-top: 6px;
    }
    .form-row {
      border-radius: var(--radius-control);
      transition:
        background-color 0.4s ease,
        box-shadow 0.4s ease;
    }
    .form-row.form-flash {
      background: color-mix(in srgb, var(--accent-color) 12%, transparent);
      box-shadow: 0 0 0 6px color-mix(in srgb, var(--accent-color) 12%, transparent);
    }
    .subs-model-sources {
      display: flex;
      gap: 4px;
      flex-wrap: wrap;
    }
    .subs-model-ctx {
      color: var(--text-muted);
      font-variant-numeric: tabular-nums;
    }
    @container catalog (max-width: 1160px) {
      /* Below this width the nine columns no longer fit: the content-sized
         ones get squeezed (the API-shape select truncates, Delete reaches the
         row edge). The widest table, measured on k3d with a 160px mapped
         pricing id plus the longest family name in the config matrix
         (gemini-3.8-flash), needed ~1,089px; the Edit button adds 51px (43px
         plus the 8px gap, measured on k3d), so ~1,140px. Collapse each row
         into a stacked card so every field and control stays whole. */
      .catalog-grid,
      .provider-group {
        display: flex;
        flex-direction: column;
      }
      .provider-group {
        gap: 4px;
      }
      .model-header {
        display: none;
      }
      /* Two-column card: title + enabled-toggle share row 1 (toggle pinned
         top-right, the conventional spot); the model-id becomes a muted
         subtitle so an id identical to the display label reads as a faint echo
         rather than a duplicate; capabilities + family share row 3 (tags left,
         family right); Test/Edit/Delete span the bottom. */
      .model-row {
        grid-template-columns: 1fr auto;
        grid-column: auto;
        align-items: start;
        column-gap: 8px;
        row-gap: 6px;
        padding: 12px 14px;
      }
      .col-display {
        grid-column: 1;
        grid-row: 1;
        font-size: 15px;
        font-weight: 600;
        min-width: 0;
        overflow-wrap: anywhere;
      }
      .col-enabled {
        grid-column: 2;
        grid-row: 1;
        justify-self: end;
        display: flex;
        align-items: center;
        gap: 6px;
        white-space: nowrap;
      }
      .col-enabled::before {
        content: 'Enabled';
        font-size: 12px;
        color: var(--text-muted);
      }
      .col-id {
        grid-column: 1 / -1;
        grid-row: 2;
        font-size: 11px;
        opacity: 0.6;
      }
      .col-capability {
        grid-column: 1;
        grid-row: 3;
      }
      .col-family {
        grid-column: 2;
        grid-row: 3;
        justify-self: end;
        align-self: start;
        font-size: 12px;
        white-space: nowrap;
      }
      .col-family::before {
        content: 'Family: ';
        color: var(--text-muted);
      }
      .col-context {
        grid-column: 1 / -1;
        grid-row: 4;
        font-size: 12px;
        white-space: nowrap;
      }
      .col-context::before {
        content: 'Context: ';
        color: var(--text-muted);
      }
      .col-pricing {
        grid-column: 1 / -1;
        grid-row: 5;
        font-size: 12px;
        white-space: nowrap;
      }
      .col-pricing::before {
        content: 'Pricing: ';
        color: var(--text-muted);
      }
      .col-protocol {
        grid-column: 1 / -1;
        grid-row: 6;
        font-size: 12px;
      }
      .col-protocol::before {
        content: 'API shape: ';
        color: var(--text-muted);
      }
      .col-protocol app-select {
        display: block;
        max-width: 280px;
      }
      .col-actions {
        grid-column: 1 / -1;
        grid-row: 7;
        margin-top: 2px;
      }
    }
    @media (max-width: 720px) {
      /* Stack the cramped two-up form rows (two ~137px fields side-by-side). */
      .form-row.two-col {
        flex-direction: column;
      }
    }
  `],
})
export class AdminCatalogComponent implements OnInit {
  readonly models = inject(AdminModelsService);
  readonly providers = inject(AdminProvidersService);
  private readonly coordinator = inject(AdminModelsCoordinatorService);
  private readonly destroyRef = inject(DestroyRef);
  private readonly transloco = inject(TranslocoService);
  /** The Access dialog's user and project lists come from services resolved
   *  when it first opens, not with the page. */
  private readonly injector = inject(Injector);
  private readonly usersService = signal<AdminUsersService | null>(null);

  private readonly discoverPaneRef = viewChild<ElementRef<HTMLElement>>('discoverPane');
  private readonly modelFormRef = viewChild<ElementRef<HTMLElement>>('modelForm');
  private readonly contextWindowInput = viewChild<AppInputComponent>('contextWindowInput');

  readonly capabilities: CatalogCapability[] = CATALOG_CAPABILITIES;
  /** Shared compact token formatter for the "Context" column. */
  readonly fmtTokens = formatTokens;
  readonly creating = signal(false);
  readonly testing = signal<string | null>(null);
  readonly testResults = signal<Record<string, CatalogModelTestResult>>({});
  readonly formError = signal<string>('');

  // Form state — signals so OnPush picks up updates from primitive callbacks.
  readonly formProviderKey = signal('');
  // Default to ['chat', 'auxiliary'] — chat-capable LLMs always serve
  // auxiliary unless the operator explicitly unchecks it.
  readonly formEmbedding = signal<EmbeddingSettings>({});
  readonly formCapabilities = signal<CatalogCapability[]>(['chat', 'auxiliary']);
  readonly formModelId = signal('');
  /** Upstream name when it differs from the model ID; empty = send the ID. */
  readonly formServedModelId = signal('');
  readonly formDisplayLabel = signal('');
  readonly formFamily = signal('default');
  readonly formContextWindow = signal<number | null>(null);
  readonly formSearchProvider = signal('');
  readonly formSearchOps = signal<ResearchOperation[]>([]);
  readonly searchAdapterOptions = SEARCH_ADAPTER_OPTIONS;
  readonly researchOperations = RESEARCH_OPERATIONS;
  /**
   * Preset context windows, ascending. Values are ×1024 (binary) — how context
   * windows are actually sized (128k = 131072) — and the hybrid formatTokens()
   * renders them back to these exact labels.
   */
  readonly contextWindowPresets: {label: string; tokens: number}[] = [
    {label: '64k', tokens: 65_536},
    {label: '128k', tokens: 131_072},
    {label: '256k', tokens: 262_144},
    {label: '384k', tokens: 393_216},
    {label: '512k', tokens: 524_288},
    {label: '1M', tokens: 1_048_576},
  ];
  /**
   * The presets as chips under the context-window field and next to the bulk
   * cap: the chip reads "128k", its value is the token count, and the tooltip
   * gives that count in full. Both fields still take any value typed in.
   */
  readonly tokenPresetOptions: readonly PresetOption[] = this.contextWindowPresets.map((p) => ({
    value: String(p.tokens),
    label: p.label,
    hint: p.tokens.toLocaleString(),
  }));
  // Optional TTS voice (e.g. Kokoro af_heart, OpenAI alloy) — persisted into
  // the catalog row's params_json and read by the TTS service. Only sent when
  // the tts capability is selected.
  readonly formVoice = signal('');
  // Optional OpenRouter pricing ID, also params_json. Empty = auto-detect.
  readonly formPricingId = signal('');
  // --- Request fields: what a row adds to every request ---------------------
  // params_json.request_fields, typed as JSON. The server refuses what SRW fills
  // in itself, and returns a warning for each setting the fields override.
  readonly formRequestFields = signal('');
  protected readonly requestFieldsExample = '{"service_tier": "ultrafast"}';
  /** The row just added, when the server had warnings for it. */
  readonly addedWithWarnings = signal<CatalogModel | null>(null);
  /** The fields go out with a chat request, so only a row used for one takes them. */
  readonly formTakesRequestFields = computed(() =>
    this.formCapabilities().some((c) => API_SHAPE_CAPABILITIES.includes(c)),
  );

  hasRequestFields(m: CatalogModel): boolean {
    return hasRequestFields(m.request_fields === undefined ? m.params_json : {request_fields: m.request_fields});
  }

  /** The server's warnings in the page's language; one this page does not know stays as sent. */
  requestFieldsWarnings(m: CatalogModel): string[] {
    return (m.request_fields_warnings ?? []).map((w) =>
      REQUEST_FIELDS_WARNINGS.includes(w.code)
        ? this.transloco.translate(`admin.catalog.requestFields.warning.${w.code}`, {field: w.field})
        : w.message,
    );
  }

  /** Hover text of the row's mark: the fields, then the warnings. */
  requestFieldsHint(m: CatalogModel): string {
    const fields = m.request_fields ?? m.params_json?.['request_fields'];
    return [JSON.stringify(fields), ...this.requestFieldsWarnings(m)].join('\n');
  }

  readonly clientProtocols = CLIENT_PROTOCOLS;
  /** API shape for a new endpoint-backed model (ignored for provider rows). */
  readonly formClientProtocol = signal('openai-chat');
  /** Last failed inline edit on a row (API shape, enabled); cleared by the next attempt. */
  readonly rowError = signal('');
  /**
   * Per-row count, bumped to re-create that row's select and checkbox: both
   * keep their own value after a click, so a cancelled or refused edit would
   * otherwise stay on screen. Only the row that changed is rebuilt.
   */
  private readonly resyncCounts = signal<ReadonlyMap<string, number>>(new Map());

  /** The key a row's inline controls are tracked by; it changes on a resync. */
  resyncKey(m: CatalogModel): string {
    return `${m.id}:${this.resyncCounts().get(m.id) ?? 0}`;
  }

  private resyncRow(id: string): void {
    this.resyncCounts.update((prev) => new Map(prev).set(id, (prev.get(id) ?? 0) + 1));
  }
  // True when the operator picked "Custom…" (or the backend is unrecognized);
  // then formVoice is a free-text voice id rather than a catalog selection.
  readonly formVoiceCustom = signal(false);
  protected readonly CUSTOM_VOICE = TTS_VOICE_CUSTOM;

  // --- Pricing source ------------------------------------------------------
  // Which OpenRouter catalog entry the rate sync should use for a row. Lives in
  // params_json.pricing_id; before this it was settable only by hand in the DB,
  // which is why self-hosted models sat unpriced and metered as cost NULL.
  /** The row whose pricing dialog is open; null when closed. */
  readonly pricingRow = signal<CatalogModel | null>(null);
  readonly pricingMode = signal<PricingMode>('auto');
  /** Free-text OpenRouter id, only meaningful while pricingMode() === 'map'. */
  readonly pricingDraft = signal('');
  /** The own price as typed, only meaningful while pricingMode() === 'own'. */
  readonly ownPrice = signal<RowPricesDraft>(rowPricesDraft(null));
  protected readonly ownPriceFields: readonly {name: keyof RowPricesDraft; label: string; example: string}[] = [
    {name: 'input', label: 'admin.catalog.ownPrice.input', example: 'e.g. 6'},
    {name: 'output', label: 'admin.catalog.ownPrice.output', example: 'e.g. 30'},
    {name: 'cachedInput', label: 'admin.catalog.ownPrice.cachedInput', example: 'e.g. 0.6'},
    {name: 'cacheWrite', label: 'admin.catalog.ownPrice.cacheWrite', example: 'e.g. 7.5'},
  ];

  setOwnPrice(name: keyof RowPricesDraft, value: string): void {
    this.ownPrice.update((draft) => ({...draft, [name]: value}));
    this.pricingError.set(null);
  }
  readonly pricingSaving = signal(false);
  readonly pricingError = signal<string | null>(null);
  // Exposed for the template (pure helpers, unit-tested in admin-models.pricing.spec.ts).
  protected readonly tlsView = tlsView;
  protected readonly pricingModeOf = pricingModeOf;
  protected readonly pricingLabelOf = pricingLabelOf;

  // --- Access: who may use a row -------------------------------------------
  // Everyone, or only the listed users and projects (admins always may). One
  // PUT writes the flag and the whole list; the list is kept while the flag
  // is "everyone", so switching back and forth loses nothing.
  /** The row whose Access dialog is open; null when closed. */
  readonly accessRow = signal<CatalogModel | null>(null);
  readonly accessMode = signal<CatalogModelAccessFlag>('everyone');
  readonly accessUsers = signal<string[]>([]);
  readonly accessProjects = signal<string[]>([]);
  readonly accessLoading = signal(false);
  readonly accessSaving = signal(false);
  readonly accessError = signal<string | null>(null);
  /** The names the access read returned, so a listed user or project the
   *  pickers' own lists lack still shows by name. */
  private readonly accessListed = signal<CatalogModelAccess | null>(null);
  /** Every project, for the project picker; loaded when a dialog first opens. */
  private readonly allProjects = signal<Project[]>([]);
  private projectsLoaded = false;

  readonly accessUserOptions = computed(() =>
    accessUserOptions(
      this.usersService()?.users() ?? [],
      this.accessListed()?.users ?? [],
      this.accessUsers(),
      (name, email) => this.transloco.translate('admin.catalog.access.userLabel', {name, email}),
    ),
  );
  readonly accessProjectOptions = computed(() =>
    accessProjectOptions(
      this.allProjects(),
      this.accessListed()?.projects ?? [],
      this.accessProjects(),
      (name) => this.transloco.translate('admin.catalog.access.personalProject', {name}),
    ),
  );

  /** Whether the row takes an access setting: not one whose only capabilities
   *  are embedding/rerank (every user may use those). */
  accessApplies(m: CatalogModel): boolean {
    return accessApplies(m);
  }

  /** The row's indicator: "Everyone" or "Restricted · N". */
  accessLabel(m: CatalogModel): string {
    return m.access === 'restricted'
      ? this.transloco.translate('admin.catalog.access.restrictedCount', {count: m.access_count ?? 0})
      : this.transloco.translate('admin.catalog.access.everyoneShort');
  }

  /** Another enabled row open to everyone that serves the same upstream model. */
  openTwinOf(row: CatalogModel): CatalogModel | null {
    return openTwinOf(row, this.models.models());
  }

  openAccess(m: CatalogModel): void {
    this.accessRow.set(m);
    this.accessMode.set(m.access === 'restricted' ? 'restricted' : 'everyone');
    this.accessUsers.set([]);
    this.accessProjects.set([]);
    this.accessListed.set(null);
    this.accessError.set(null);
    this.accessLoading.set(true);
    let users = this.usersService();
    if (!users) {
      users = this.injector.get(AdminUsersService);
      this.usersService.set(users);
    }
    users.loadUsers();
    if (!this.projectsLoaded) {
      this.projectsLoaded = true;
      this.injector.get(ApiService).getProjects().subscribe({
        next: (projects) => this.allProjects.set(projects ?? []),
        // The listed projects still show by the names the access read returns.
        error: () => (this.projectsLoaded = false),
      });
    }
    this.models.getModelAccess(m.id).subscribe({
      next: (access) => {
        if (this.accessRow()?.id !== m.id) return;
        this.accessListed.set(access);
        this.accessMode.set(access.access);
        this.accessUsers.set(access.users.map((u) => u.id));
        this.accessProjects.set(access.projects.map((p) => p.id));
        this.accessLoading.set(false);
      },
      error: (err) => {
        if (this.accessRow()?.id !== m.id) return;
        this.accessError.set(
          catalogErrorDetail(err, this.transloco.translate('admin.catalog.access.loadFailed')),
        );
        this.accessLoading.set(false);
      },
    });
  }

  setAccessMode(mode: unknown): void {
    if (mode === 'everyone' || mode === 'restricted') this.accessMode.set(mode);
    this.accessError.set(null);
  }

  closeAccess(): void {
    if (this.accessSaving()) return;
    this.accessRow.set(null);
  }

  saveAccess(): void {
    const row = this.accessRow();
    if (!row || this.accessLoading()) return;
    // A flag change is an admin edit of a Helm-managed row (a list-only change is not).
    if ((row.access ?? 'everyone') !== this.accessMode() && !this.confirmHelmOverride(row)) return;
    this.accessSaving.set(true);
    this.accessError.set(null);
    this.models
      .setModelAccess(row.id, {
        access: this.accessMode(),
        user_ids: this.accessUsers(),
        project_ids: this.accessProjects(),
      })
      .subscribe({
        next: () => {
          this.accessSaving.set(false);
          this.accessRow.set(null);
        },
        error: (err) => {
          // 409 while a system default pins the model; 400 for an embedding or
          // rerank row, or a user or project that no longer exists.
          this.accessError.set(
            catalogErrorDetail(err, this.transloco.translate('admin.catalog.access.saveFailed')),
          );
          this.accessSaving.set(false);
        },
      });
  }

  // --- Color: how the row's model is painted -------------------------------
  // The admin's own #rrggbb, used as it is in both themes, or one of the
  // eight default keys, which each theme paints with its own --model-<key>;
  // null is the maker's default. A colour alone is not an admin edit of a
  // Helm-managed row (the server leaves its source alone), so Save asks no
  // Helm question.
  private readonly document = inject(DOCUMENT);
  /** The row whose Color dialog is open; null when closed. */
  readonly colorRow = signal<CatalogModel | null>(null);
  /** What Save sends: a lower-case hex, a default key, or null for the maker's default. */
  readonly colorDraft = signal<string | null>(null);
  /** The hex field as typed; empty while a preset or the default is chosen. */
  readonly colorHexText = signal('');
  readonly colorSaving = signal(false);
  readonly colorError = signal<string | null>(null);
  /** The eight default keys as chips, each with its swatch; built when the dialog opens. */
  readonly colorPresets = signal<readonly PresetOption[]>([]);

  readonly colorHexInvalid = computed(() => {
    const text = this.colorHexText().trim();
    return text !== '' && parseHexColor(text) === null;
  });

  /** The colour Save would apply, as the native well needs it: a preset or
   *  the default in the current theme's shade. */
  readonly colorWellValue = computed(() => {
    const row = this.colorRow();
    const draft = this.colorDraft();
    if (isHexColor(draft)) return draft.toLowerCase();
    const key = isModelColorKey(draft) ? draft : row?.default_color;
    return (key && this.themeHex(key)) || '#000000';
  });

  /** Whether the row is painted by its model's colour: a model an agent runs on. */
  takesColor(m: CatalogModel): boolean {
    return (m.capabilities ?? []).some((c) => API_SHAPE_CAPABILITIES.includes(c));
  }

  /** The row's swatch: its own hex, else its key's token in the current theme. */
  rowColor(m: CatalogModel): string {
    return modelColorVar(catalogModelColor(m));
  }

  /** The row's colour in words: its hex, its preset's name, or "Default (maker)". */
  colorLabel(m: CatalogModel): string {
    const stored = m.color ?? null;
    if (isHexColor(stored)) return stored.toLowerCase();
    if (isModelColorKey(stored)) return this.transloco.translate(modelColorKeyName(stored));
    return this.defaultColorLabel(m);
  }

  /** The Reset chip: "Default (Anthropic)", or "Default" when the maker is not known. */
  defaultColorLabel(m: CatalogModel): string {
    return isModelMaker(m.maker)
      ? this.transloco.translate('admin.catalog.color.default', {
          maker: this.transloco.translate(modelMakerKey(m.maker)),
        })
      : this.transloco.translate('admin.catalog.color.defaultUnknown');
  }

  /** The default's colour name, as the Reset chip's hint. */
  defaultColorName(m: CatalogModel): string {
    return isModelColorKey(m.default_color) ? this.transloco.translate(modelColorKeyName(m.default_color)) : '';
  }

  defaultColorVar(m: CatalogModel): string {
    return modelColorVar({custom: null, default: m.default_color ?? 'none'});
  }

  openColor(m: CatalogModel): void {
    const stored = m.color ?? null;
    this.colorRow.set(m);
    this.colorDraft.set(stored);
    this.colorHexText.set(isHexColor(stored) ? stored.toLowerCase() : '');
    this.colorError.set(null);
    this.colorPresets.set(
      MODEL_COLOR_KEYS.map((key) => ({
        value: key,
        label: this.transloco.translate(modelColorKeyName(key)),
        swatch: modelColorVar({custom: null, default: key}),
      })),
    );
  }

  closeColor(): void {
    if (this.colorSaving()) return;
    this.colorRow.set(null);
  }

  /** The native well: every pick is the admin's own colour. */
  pickColorWell(value: string): void {
    const hex = parseHexColor(value);
    if (!hex) return;
    this.colorDraft.set(hex);
    this.colorHexText.set(hex);
    this.colorError.set(null);
  }

  /** The hex field: a complete `#rrggbb` (the `#` optional) becomes the choice. */
  onColorHexText(text: string): void {
    this.colorHexText.set(text);
    this.colorError.set(null);
    const hex = parseHexColor(text);
    if (hex) this.colorDraft.set(hex);
  }

  /** A preset chip gives its key; the Default chip gives '' (back to the maker's default). */
  pickColorPreset(value: string): void {
    this.colorDraft.set(value || null);
    this.colorHexText.set('');
    this.colorError.set(null);
  }

  saveColor(): void {
    const row = this.colorRow();
    if (!row) return;
    if (this.colorHexInvalid()) {
      this.colorError.set(this.transloco.translate('admin.catalog.color.invalidHex'));
      return;
    }
    const patch = colorPatch(row.color, this.colorDraft());
    if (!patch) {
      this.colorRow.set(null);
      return;
    }
    // No confirmHelmOverride: a colour-only PATCH does not stamp the row as
    // an admin edit, so the next Helm upgrade neither reverts it nor logs it.
    this.colorSaving.set(true);
    this.models.updateModel(row.id, patch).subscribe({
      next: () => {
        this.colorSaving.set(false);
        this.colorRow.set(null);
      },
      error: (err) => {
        this.colorError.set(
          catalogErrorDetail(err, this.transloco.translate('admin.catalog.color.saveFailed')),
        );
        this.colorSaving.set(false);
      },
    });
  }

  /** A default key's hex in the theme on the page, or null when it is not set. */
  private themeHex(key: string): string | null {
    const view = this.document.defaultView;
    if (!view) return null;
    return parseHexColor(view.getComputedStyle(this.document.body).getPropertyValue(`--model-${key}`));
  }

  // Mirror for the number input — keeps an empty string when null so the
  // input renders blank instead of "0".
  readonly formContextWindowText = computed(() => {
    const v = this.formContextWindow();
    return v == null ? '' : String(v);
  });

  // Grey hint = the selected family's default window (from the config matrix).
  // Shown while the field is empty; leaving it empty means "inherit this
  // default" (context_window stays null), so we surface it without pinning it
  // as an explicit value.
  readonly contextWindowPlaceholder = computed(() => {
    const def = this.models.familyDefaults()[this.formFamily()];
    return def ? `Family default: ${formatTokens(def)}` : 'e.g. 128k or 131072';
  });

  /** The selected family's default window in full, as the "Family default" chip's hint. */
  readonly familyDefaultHint = computed(() => {
    const def = this.models.familyDefaults()[this.formFamily()];
    return def ? def.toLocaleString() : '';
  });

  // Low-window reasoning-starve warning — logic in the pure reasoningStarveWarning()
  // (unit-tested in admin-catalog.warning.spec.ts).
  readonly contextWindowWarning = computed<string | null>(() =>
    reasoningStarveWarning(this.formContextWindow()),
  );

  readonly invalidPictureRoles = computed(() => this.formCapabilities().includes('media_embedding')
    && this.formCapabilities().some(c => c !== 'embedding' && c !== 'media_embedding'));
  readonly liveVoiceSelected = computed(() => this.formCapabilities().includes('live_voice'));
  readonly imageGenerationSelected = computed(() => this.formCapabilities().includes('image_generation'));
  /** live_voice and image_generation are each a row's only capability. */
  readonly liveVoiceExclusive = computed(() =>
    !this.formCapabilities().some((c) => EXCLUSIVE_CAPABILITIES.includes(c)) ||
    this.formCapabilities().length === 1,
  );
  readonly formImageAdapter = signal<string>('openai-images');
  readonly imageAdapterOptions = IMAGE_ADAPTER_OPTIONS;

  readonly researchCapabilitiesSelected = computed(() =>
    this.formCapabilities().some((capability) =>
      capability === 'search' || capability === 'fetch',
    ),
  );

  readonly researchConfigurationError = computed<string | null>(() => {
    if (!this.researchCapabilitiesSelected()) return null;
    if (!this.formSearchProvider()) return 'Select a search/fetch adapter.';
    const ops = this.formSearchOps();
    if (ops.length === 0) return 'Select at least one supported operation.';
    const capabilities = this.formCapabilities();
    if (capabilities.includes('search') && !ops.includes('search')) {
      return 'The search capability requires the search operation.';
    }
    if (
      capabilities.includes('fetch') &&
      !ops.some((op) => op === 'extract' || op === 'crawl' || op === 'map')
    ) {
      return 'The fetch capability requires extract, crawl, or map.';
    }
    return null;
  });

  /** Voices for the current model's backend (Kokoro/OpenAI); empty when the
   *  backend isn't recognized → the form falls back to a free-text field. */
  readonly ttsVoiceOptions = computed(() => voicesForModelId(this.formModelId()));

  // Discover-from-endpoint quick-fill state. Resets when the form provider
  // changes (any non-endpoint provider clears the list).
  readonly discovering = signal(false);
  readonly discoveredModels = signal<LlmEndpointDiscoveredModel[]>([]);
  readonly discoverError = signal<string>('');

  // Subscription-proxy discovery: the same probe, enriched server-side with
  // per-account attribution. Kept in its own signals so the plain-endpoint
  // quick-fill path stays exactly as it was.
  readonly subscriptionModels = signal<SubscriptionDiscoveredModel[]>([]);
  readonly subscriptionSelection = signal<ReadonlySet<string>>(new Set<string>());
  readonly subscriptionAttributionComplete = signal(true);
  readonly importing = signal(false);
  readonly importResult = signal<SubscriptionImportResult | null>(null);
  readonly modelFilter = signal('');
  /** Bulk-import context cap as typed ("200k", "200000"); empty = model maximum. */
  readonly importCapText = signal('');
  readonly importCap = computed(() => (this.selectedIsSubscription() ? parseTokens(this.importCapText()) : null));
  readonly importCapInvalid = computed(() => {
    // The box is shown for the proxy only.
    if (!this.selectedIsSubscription() || !this.importCapText().trim()) return false;
    const cap = this.importCap();
    return cap == null || cap <= 0;
  });
  /** The cap as a token count, the form the preset chips compare with ("256k" and "262144" are the same preset). */
  readonly importCapValue = computed(() => {
    const cap = this.importCap();
    return cap == null ? this.importCapText().trim() : String(cap);
  });
  /** Briefly highlights the form after "Fill form" so the jump is visible. */
  readonly formFlash = signal(false);
  private formFlashTimer: ReturnType<typeof setTimeout> | null = null;

  /** Candidates matching the search box, unsupported ones sorted last. */
  readonly filteredSubscriptionModels = computed(() => {
    const needle = this.modelFilter().trim().toLowerCase();
    const rows = this.subscriptionModels();
    if (!needle) return rows;
    return rows.filter(
      (m) =>
        m.id.toLowerCase().includes(needle) ||
        m.display_label.toLowerCase().includes(needle) ||
        m.sources.some((source) => source.toLowerCase().includes(needle)),
    );
  });

  /** Advertised, supported and not yet in the catalog. */
  readonly importableCount = computed(
    () =>
      this.subscriptionModels().filter((m) => m.support === 'supported' && !m.registered)
        .length,
  );

  readonly selectedEndpointRef = computed<string | null>(() => {
    const key = this.formProviderKey();
    if (!key.startsWith('endpoint:')) return null;
    return key.slice('endpoint:'.length);
  });

  /** Provider dropdown options sourced from the keys + endpoints lists.
   * Non-LLM providers (`vision`) are filtered out — they live in
   * `system_api_keys` for env injection but can't anchor a catalog row.
   * The shared subscription proxy is rendered as "Subscription proxy" so
   * admins recognise it as separate from a generic vLLM/Ollama endpoint. */
  readonly providerOptions = computed<ProviderOption[]>(() => {
    const opts: ProviderOption[] = [];
    for (const key of this.providers.systemApiKeys()) {
      if (key.provider === 'vision') continue;
      opts.push({
        kind: 'system',
        ref: key.provider,
        label: key.provider,
        available: true,
      });
    }
    for (const ep of this.providers.systemEndpoints()) {
      opts.push({
        kind: 'endpoint',
        ref: ep.id,
        label: isSubscriptionEndpoint(ep)
          ? 'Subscription proxy'
          : `${ep.label} (endpoint)`,
        // Every system endpoint can anchor a catalog row — including the
        // subscription proxy with nothing signed in (admins may seed rows
        // ahead of a login; the status banner below says when one is needed).
        available: true,
      });
    }
    return opts;
  });

  /** Set when the selected endpoint is a search/fetch/TTS service without a list of models. */
  readonly selectedService = computed<{label: string; adapter: string} | null>(() => {
    const endpointId = this.selectedEndpointRef();
    if (!endpointId) return null;
    const adapter = serviceAdapterFor(
      this.models
        .models()
        .filter((m) => m.provider_kind === 'endpoint' && m.provider_ref === endpointId),
    );
    const endpoint = this.providers.systemEndpoints().find((e) => e.id === endpointId);
    if (!adapter || endpoint?.discoverable) return null;
    return {label: endpoint?.label ?? adapter, adapter};
  });

  /** True when the form provider is the shared subscription proxy. */
  /** Plain endpoints only: the subscription proxy takes its API shape from discovery. */
  readonly selectedIsEndpoint = computed(
    () => this.formProviderKey().startsWith('endpoint:') && !this.selectedIsSubscription(),
  );

  readonly selectedIsSubscription = computed(() =>
    isSubscriptionEndpoint(
      this.providers.systemEndpoints().find((e) => e.id === this.selectedEndpointRef()),
    ),
  );

  /**
   * The provider that already holds the typed model ID, when it is another
   * provider than the form's. A model ID names one row across the catalog, so
   * the server refuses the add (409); this only says so before the click.
   */
  readonly modelIdHeldElsewhere = computed<string | null>(() => {
    const modelId = this.formModelId().trim();
    if (!modelId) return null;
    const holder = this.models.models().find((m) => m.model_id === modelId);
    if (!holder || `${holder.provider_kind}:${holder.provider_ref}` === this.formProviderKey()) {
      return null;
    }
    return this.providerName(holder.provider_kind, holder.provider_ref);
  });

  /** `<id>-<provider>` for the hint: the shape the served-model-id rule accepts. */
  readonly suggestedModelId = computed(() => {
    const [kind, ref] = this.formProviderKey().split(':') as [CatalogProviderKind, string];
    const name = kind === 'endpoint'
      ? (this.providers.systemEndpoints().find((e) => e.id === ref)?.label ?? 'endpoint')
      : ref || 'provider';
    const slug = name.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '') || 'endpoint';
    return `${this.formModelId().trim()}-${slug}`;
  });

  private providerName(kind: CatalogProviderKind, ref: string): string {
    return kind === 'endpoint' ? this.endpointLabel(ref) : ref;
  }

  readonly groupedModels = computed(() => {
    const groups = new Map<string, {key: string; label: string; rows: CatalogModel[]}>();
    for (const m of this.models.models()) {
      const key = `${m.provider_kind}:${m.provider_ref}`;
      const label = m.provider_kind === 'endpoint'
        ? this.endpointLabel(m.provider_ref)
        : m.provider_ref;
      if (!groups.has(key)) {
        groups.set(key, {key, label, rows: []});
      }
      groups.get(key)!.rows.push(m);
    }
    return Array.from(groups.values()).sort((a, b) => a.label.localeCompare(b.label));
  });

  constructor() {
    // Native <select> displays the first option when no value matches, which
    // misleads the operator into thinking a provider is selected when the
    // signal is still empty — leaving the discover pane hidden and the Add
    // button disabled. When exactly one available provider exists, lock the
    // form to it.
    effect(() => {
      const options = this.providerOptions();
      if (this.formProviderKey()) return;
      const available = options.filter((o) => o.available);
      if (available.length !== 1) return;
      const only = available[0];
      this.onProviderKeyChange(`${only.kind}:${only.ref}`);
    });
  }

  ngOnInit(): void {
    this.models.loadModels();
    this.models.loadFamilies();
    this.providers.loadSystemApiKeys();
    this.providers.loadSystemEndpoints();
    this.providers.loadSubscriptionAvailability();

    this.coordinator.discoverEndpoint$
      .pipe(takeUntilDestroyed(this.destroyRef))
      .subscribe((endpointId) => this.preselectAndDiscover(endpointId));
  }

  /** Cross-tab handoff target — Providers tab fires this when the operator
   * clicks "Discover" on an endpoint card. Resets the form to that
   * endpoint, kicks off the probe, and scrolls the discover pane into
   * view (parent will have already flipped the tab). */
  private preselectAndDiscover(endpointId: string): void {
    this.formProviderKey.set(`endpoint:${endpointId}`);
    this.formModelId.set('');
    this.formServedModelId.set('');
    this.formDisplayLabel.set('');
    this.formFamily.set('default');
    this.formContextWindow.set(null);
    this.formError.set('');
    this.discoveredModels.set([]);
    this.subscriptionModels.set([]);
    this.discoverError.set('');
    // A known search/fetch/TTS service gets the inline note, not a probe.
    if (!this.selectedService()) this.discoverFromEndpoint(endpointId);
    queueMicrotask(() => {
      this.discoverPaneRef()?.nativeElement.scrollIntoView({
        behavior: 'smooth',
        block: 'center',
      });
    });
  }

  endpointLabel(refId: string): string {
    const ep = this.providers.systemEndpoints().find((e) => e.id === refId);
    if (!ep) return `endpoint:${refId}`;
    return isSubscriptionEndpoint(ep) ? 'Subscription proxy' : `${ep.label} (endpoint)`;
  }

  canSubmit(): boolean {
    return (
      !!this.formProviderKey() &&
      !!this.formModelId().trim() &&
      (this.researchCapabilitiesSelected() || this.liveVoiceSelected() ||
        this.imageGenerationSelected() || !!this.formFamily().trim()) &&
      !this.researchConfigurationError() &&
      this.liveVoiceExclusive() && !this.invalidPictureRoles() &&
      this.formCapabilities().length > 0
    );
  }

  /** Capability set displayed for a catalog row in the table. */
  rowCapabilities(m: CatalogModel): CatalogCapability[] {
    return m.capabilities ?? [];
  }

  /** True for a row whose API shape the agent uses: a chat-slot model. */
  takesApiShape(m: CatalogModel): boolean {
    return this.rowCapabilities(m).some((c) => API_SHAPE_CAPABILITIES.includes(c));
  }

  /** Toggle one capability checkbox in the add form (see toggledCapabilities). */
  toggleFormCapability(capability: CatalogCapability, checked: boolean): void {
    this.formCapabilities.set(toggledCapabilities(this.formCapabilities(), capability, checked));
  }

  onSearchProviderChange(value: string | null): void {
    const provider = value ?? '';
    this.formSearchProvider.set(provider);
    const supported = new Set(
      SEARCH_ADAPTER_OPTIONS.find((adapter) => adapter.name === provider)?.ops ?? [],
    );
    this.formSearchOps.update((ops) => ops.filter((op) => supported.has(op)));
  }

  isResearchOpSupported(op: ResearchOperation): boolean {
    return !!SEARCH_ADAPTER_OPTIONS
      .find((adapter) => adapter.name === this.formSearchProvider())
      ?.ops.includes(op);
  }

  toggleFormSearchOp(op: ResearchOperation, checked: boolean): void {
    if (checked && !this.isResearchOpSupported(op)) return;
    const selected = new Set(this.formSearchOps());
    if (checked) selected.add(op);
    else selected.delete(op);
    this.formSearchOps.set(RESEARCH_OPERATIONS.filter((candidate) => selected.has(candidate)));
  }

  onProviderKeyChange(value: string | null): void {
    this.formProviderKey.set(value ?? '');
    this.discoveredModels.set([]);
    this.subscriptionModels.set([]);
    this.subscriptionSelection.set(new Set<string>());
    this.importResult.set(null);
    this.discoverError.set('');
    // Provider change invalidates any prior model-specific autofill — wiping
    // the form fields prevents a stale model_id from being submitted under a
    // different provider.
    this.formModelId.set('');
    this.formServedModelId.set('');
    this.formDisplayLabel.set('');
    this.formFamily.set('default');
    this.formContextWindow.set(null);
    this.formError.set('');
  }

  onFamilyChange(value: string | null): void {
    if (value !== null) this.formFamily.set(value);
  }

  onContextWindowChange(text: string): void {
    // Accepts compact forms ("128k"/"1M", ×1024) and raw custom numbers.
    this.formContextWindow.set(parseTokens(text));
  }

  /** A preset chip: `value` is a token count, or empty for the family default. */
  pickContextWindow(value: string): void {
    this.onContextWindowChange(value);
    // The field keeps text it could not parse while the stored value stays
    // empty, so a pick that leaves the stored value as it was must still
    // replace what the field shows.
    this.contextWindowInput()?.value.set(this.formContextWindowText());
  }

  /** A preset chip on the bulk cap. The field shows the short form ("256k"), which parses back to the same count. */
  pickImportCap(value: string): void {
    const preset = this.contextWindowPresets.find((p) => String(p.tokens) === value);
    this.importCapText.set(preset ? preset.label : value);
  }

  /** Voice dropdown change: a real voice sets formVoice directly; the
   *  "Custom…" sentinel switches to the free-text field. */
  onVoiceSelect(value: string | null): void {
    if (value === this.CUSTOM_VOICE) {
      this.formVoiceCustom.set(true);
      this.formVoice.set('');
    } else {
      this.formVoiceCustom.set(false);
      this.formVoice.set(value ?? '');
    }
  }

  submit(): void {
    this.formError.set('');
    const [kind, ref] = this.formProviderKey().split(':') as [CatalogProviderKind, string];
    if (!kind || !ref) {
      this.formError.set('Pick a provider.');
      return;
    }
    const capabilities = this.formCapabilities();
    if (capabilities.length === 0) {
      this.formError.set('Select at least one capability.');
      return;
    }
    if (this.invalidPictureRoles()) {
      this.formError.set(this.transloco.translate('admin.catalog.embedding.onlyWithText'));
      return;
    }
    if (!this.liveVoiceExclusive()) {
      this.formError.set(this.transloco.translate(
        this.imageGenerationSelected()
          ? 'admin.catalog.imageGeneration.onlyCapability'
          : 'admin.catalog.liveVoice.onlyCapability',
      ));
      return;
    }
    const researchError = this.researchConfigurationError();
    if (researchError) {
      this.formError.set(researchError);
      return;
    }
    const requestFields = parseRequestFields(this.formTakesRequestFields() ? this.formRequestFields() : '');
    if (!requestFields.ok) {
      this.formError.set(this.transloco.translate('admin.catalog.requestFields.notAnObject'));
      return;
    }
    const voice = this.formVoice().trim();
    const pricingId = this.formPricingId().trim();
    // Both ride in the catalog row's params_json: voice is TTS-only, pricing_id
    // points the OpenRouter rate sync at a specific catalog entry.
    const params: Record<string, unknown> = {};
    if ((capabilities.includes('tts') || this.liveVoiceSelected()) && voice) params['voice'] = voice;
    if (this.liveVoiceSelected()) params['adapter'] = 'openai-live';
    if (this.imageGenerationSelected()) {
      params['provider'] = this.formImageAdapter();
      params['ops'] = ['generate', 'edit'];
    }
    if (capabilities.includes('media_embedding')) {
      params['embedding'] = {api: 'content', ...this.formEmbedding()};
    } else if (capabilities.includes('embedding') && Object.keys(this.formEmbedding()).length) {
      params['embedding'] = this.formEmbedding();
    }
    if (pricingId) params['pricing_id'] = pricingId;
    if (requestFields.fields) params['request_fields'] = requestFields.fields;
    if (this.researchCapabilitiesSelected()) {
      params['provider'] = this.formSearchProvider();
      params['ops'] = this.formSearchOps();
    }
    // A discovered proxy model carries routing (client protocol, serving
    // accounts) and an output limit the form has no fields for. Without the
    // routing block the row falls back to the Responses factory whatever the
    // model is, so take them from discovery — filled or typed alike. The same
    // goes for the format of an ElevenLabs model and its mark for voices only.
    const modelId = this.formModelId().trim();
    const candidate = this.subscriptionModels().find((m) => m.id === modelId) ?? null;
    if (candidate) {
      Object.assign(params, importedParams(candidate), voice && candidate.params ? {voice} : {});
    } else if (this.selectedIsEndpoint() && !capabilities.includes('media_embedding')) {
      // A plain endpoint has no discovery routing: the admin's pick is the model's API shape.
      params['routing'] = {client_protocol: this.formClientProtocol()};
    }
    const paramsJson = Object.keys(params).length ? params : undefined;
    const servedModelId = this.formServedModelId().trim();
    this.creating.set(true);
    this.models
      .createModel({
        provider_kind: kind,
        provider_ref: ref,
        model_id: modelId,
        ...(servedModelId ? {served_model_id: servedModelId} : {}),
        // An empty label falls back to the model ID, cut to the API's 200-char limit.
        display_label: (this.formDisplayLabel().trim() || modelId).slice(0, 200),
        capabilities,
        family: this.researchCapabilitiesSelected() || this.liveVoiceSelected() || this.imageGenerationSelected()
          ? 'default' : this.formFamily().trim(),
        context_window: this.researchCapabilitiesSelected() || this.liveVoiceSelected() || this.imageGenerationSelected()
          ? null
          : this.formContextWindow() ?? null,
        params_json: paramsJson,
      })
      .subscribe({
        next: (created) => {
          this.addedWithWarnings.set(created?.request_fields_warnings?.length ? created : null);
          this.formEmbedding.set({});
          this.formRequestFields.set('');
          this.formModelId.set('');
          this.formServedModelId.set('');
          this.formDisplayLabel.set('');
          this.formContextWindow.set(null);
          this.formVoice.set('');
          this.formVoiceCustom.set(false);
          this.formPricingId.set('');
          this.formClientProtocol.set('openai-chat');
          this.formSearchProvider.set('');
          this.formSearchOps.set([]);
          this.creating.set(false);
          if (candidate) this.markRegistered(candidate.id);
        },
        error: (err) => {
          this.formError.set(catalogErrorDetail(err, 'Failed to add model.'));
          this.creating.set(false);
        },
      });
  }

  /**
   * Rows declared with `reconcile: true` in the deployment's Helm values are
   * re-applied on the next `helm upgrade`; an edit here is temporary and the
   * admin should say so knowingly.
   */
  confirmHelmOverride(model: CatalogModel | null | undefined): boolean {
    if (!model?.managed_by_helm) return true;
    return confirm(this.transloco.translate('admin.helm.confirmOverride'));
  }

  toggleEnabled(model: CatalogModel, checked: boolean): void {
    this.rowError.set('');
    if (!this.confirmHelmOverride(model)) {
      this.resyncRow(model.id);
      return;
    }
    this.models.updateModel(model.id, {enabled: checked}).subscribe({
      error: (err) => {
        const fallback = checked ? 'Failed to enable the model.' : 'Failed to disable the model.';
        this.rowError.set(`${model.display_label}: ${catalogErrorDetail(err, fallback)}`);
        this.models.loadModels();
        this.resyncRow(model.id);
      },
    });
  }

  setProtocol(model: CatalogModel, protocol: string | null): void {
    this.rowError.set('');
    if (protocol === null || !this.confirmHelmOverride(model)) {
      this.resyncRow(model.id);
      return;
    }
    this.models
      .updateModel(model.id, {params_json: mergeRoutingProtocol(model.params_json, protocol)})
      .subscribe({
        error: (err) => {
          this.rowError.set(
            `${model.display_label}: ${catalogErrorDetail(err, 'Failed to change the API shape.')}`,
          );
          this.models.loadModels();
          this.resyncRow(model.id);
        },
      });
  }

  /** Hover/title text spelling out what the cell's shorthand actually means. */
  pricingHint(m: CatalogModel): string {
    switch (pricingModeOf(m.params_json)) {
      case 'map':
        return `Priced from OpenRouter model ${pricingIdOf(m.params_json)}.`;
      case 'never':
        return 'Explicitly never priced — usage is metered, cost stays unknown.';
      case 'own':
        return this.transloco.translate('admin.catalog.ownPrice.cellHint');
      default:
        if (this.hasRequestFields(m)) return this.transloco.translate('admin.catalog.ownPrice.notFromId');
        return (
          `Resolved from the model ID (${m.model_id}). Unpriced if OpenRouter ` +
          'publishes no model under that name.'
        );
    }
  }

  openPricing(m: CatalogModel): void {
    this.pricingRow.set(m);
    this.pricingMode.set(pricingModeOf(m.params_json));
    this.pricingDraft.set(pricingIdOf(m.params_json));
    this.ownPrice.set(rowPricesDraft(m.params_json));
    this.pricingError.set(null);
  }

  closePricing(): void {
    if (this.pricingSaving()) return;
    this.pricingRow.set(null);
  }

  onPricingModeChange(mode: string | null): void {
    this.pricingMode.set((mode ?? 'auto') as PricingMode);
    this.pricingError.set(null);
  }

  savePricing(): void {
    const row = this.pricingRow();
    if (!row) return;
    if (!this.confirmHelmOverride(row)) return;
    const mode = this.pricingMode();
    const id = this.pricingDraft().trim();
    if (mode === 'map' && !id) {
      this.pricingError.set('Enter an OpenRouter model ID, or choose auto-detect.');
      return;
    }
    const prices = mode === 'own' ? parseRowPrices(this.ownPrice()) : null;
    if (mode === 'own' && !prices) {
      this.pricingError.set(this.transloco.translate('admin.catalog.ownPrice.invalid'));
      return;
    }
    // undefined removes the key (auto), '' forces unpriced, else the mapping.
    const pricingId = mode === 'auto' ? undefined : mode === 'never' ? '' : id;
    const paramsJson = prices
      ? mergeRowPrices(row.params_json, prices)
      : mergePricingId(mergeRowPrices(row.params_json, null), pricingId);
    this.pricingSaving.set(true);
    this.models
      .updateModel(row.id, {params_json: paramsJson})
      .subscribe({
        next: () => {
          this.pricingSaving.set(false);
          this.pricingRow.set(null);
        },
        error: (err) => {
          this.pricingError.set(catalogErrorDetail(err, 'Failed to save pricing source.'));
          this.pricingSaving.set(false);
        },
      });
  }

  // --- Edit: a row's own settings ------------------------------------------
  // The label, the served model id, the capabilities, the family, the context
  // window, a TTS voice and the request fields. The model ID and the provider stay as they are:
  // sessions, jobs, defaults and access lists name the model by its ID, so a
  // new ID is a new row. Pricing, API shape, colour, access and enabled keep
  // their own controls in the row.
  /** The row whose Edit dialog is open; null when closed. */
  readonly editRow = signal<CatalogModel | null>(null);
  readonly editLabel = signal('');
  readonly editServedModelId = signal('');
  readonly editEmbedding = signal<EmbeddingSettings>({});
  readonly editCapabilities = signal<CatalogCapability[]>([]);
  readonly editFamily = signal('');
  /** The context window as typed ("200k", "200000"); empty = family default. */
  readonly editContextText = signal('');
  readonly editVoice = signal('');
  /** The request fields as typed (JSON); empty = none. */
  readonly editRequestFields = signal('');
  /** Saved, and still open to show what the server warned about. */
  readonly editSaved = signal(false);
  readonly editSaving = signal(false);
  readonly editError = signal<string | null>(null);

  readonly editContextWindow = computed(() => parseTokens(this.editContextText()));
  readonly editContextInvalid = computed(() => {
    if (!this.editContextText().trim()) return false;
    const tokens = this.editContextWindow();
    return tokens == null || tokens <= 0;
  });
  /** The typed window as a token count, the form the preset chips compare with. */
  readonly editContextValue = computed(() => {
    const tokens = this.editContextWindow();
    return tokens == null ? this.editContextText().trim() : String(tokens);
  });
  readonly editContextWarning = computed(() => reasoningStarveWarning(this.editContextWindow()));
  /** Whether the row's capabilities are fixed: it is a search, fetch, live-voice or image row. */
  readonly editCapabilitiesLocked = computed(() =>
    (this.editRow()?.capabilities ?? []).some((c) => EDIT_LOCKED_CAPABILITIES.has(c)),
  );
  /** Family and context window: a model called through the chat slot, as in the add form. */
  readonly editTakesFamily = computed(
    () => !this.editCapabilities().some((c) => EDIT_LOCKED_CAPABILITIES.has(c)),
  );
  /** A search or fetch adapter sends no model name, and a live-voice row may not
   *  have one (the server refuses it); an image model may. */
  readonly editTakesServedModelId = computed(
    () => !this.editCapabilities().some((c) => c === 'search' || c === 'fetch' || c === 'live_voice'),
  );
  readonly editTakesVoice = computed(() =>
    this.editCapabilities().some((c) => c === 'tts' || c === 'live_voice'),
  );
  /** A row used for chat requests, or one with fields left from such a use: the
   *  server refuses to change that use while the row still has them. */
  readonly editTakesRequestFields = computed(
    () =>
      this.editCapabilities().some((c) => API_SHAPE_CAPABILITIES.includes(c)) ||
      !!this.editRequestFields().trim(),
  );
  /** The families to pick from, with the row's own even when the matrix lacks it. */
  readonly editFamilyOptions = computed(() => {
    const families = this.models.families();
    const own = this.editRow()?.family;
    return own && !families.includes(own) ? [own, ...families] : families;
  });
  readonly editContextPlaceholder = computed(() => {
    const def = this.models.familyDefaults()[this.editFamily()];
    return def
      ? this.transloco.translate('admin.catalog.edit.familyDefaultPlaceholder', {tokens: formatTokens(def)})
      : 'e.g. 128k or 131072';
  });
  readonly editFamilyDefaultHint = computed(() => {
    const def = this.models.familyDefaults()[this.editFamily()];
    return def ? def.toLocaleString() : '';
  });

  /** The capabilities the Edit dialog lists as checkboxes. */
  readonly editCapabilityOptions = CATALOG_CAPABILITIES.filter((c) => !EDIT_LOCKED_CAPABILITIES.has(c));

  /** Whether a capability's checkbox is fixed in the Edit dialog. */
  editCapabilityLocked(capability: CatalogCapability): boolean {
    return this.editCapabilitiesLocked() || EDIT_LOCKED_CAPABILITIES.has(capability);
  }

  openEdit(m: CatalogModel): void {
    this.editRow.set(m);
    this.editLabel.set(m.display_label);
    this.editServedModelId.set(m.served_model_id ?? '');
    this.editCapabilities.set([...(m.capabilities ?? [])]);
    this.editEmbedding.set((m.params_json?.['embedding'] as EmbeddingSettings) ?? {});
    this.editFamily.set(m.family);
    // The stored count as it is: a compact form would not always parse back
    // to the same number (128000 shows as "128k", which reads as 131072).
    this.editContextText.set(m.context_window == null ? '' : String(m.context_window));
    this.editVoice.set(voiceOf(m.params_json));
    this.editRequestFields.set(requestFieldsText(m.params_json));
    this.editSaved.set(false);
    this.editError.set(null);
  }

  closeEdit(): void {
    if (this.editSaving()) return;
    this.editRow.set(null);
  }

  toggleEditCapability(capability: CatalogCapability, checked: boolean): void {
    if (this.editCapabilityLocked(capability)) return;
    this.editCapabilities.set(toggledCapabilities(this.editCapabilities(), capability, checked));
    this.editError.set(null);
  }

  /** A preset chip: `value` is a token count, or empty for the family default. */
  pickEditContextWindow(value: string): void {
    this.editContextText.set(value);
  }

  saveEdit(): void {
    const row = this.editRow();
    if (!row) return;
    if (this.editCapabilities().length === 0) {
      this.editError.set(this.transloco.translate('admin.catalog.edit.noCapability'));
      return;
    }
    if (this.editTakesFamily() && this.editContextInvalid()) {
      this.editError.set(this.transloco.translate('admin.catalog.edit.invalidContextWindow'));
      return;
    }
    if (
      this.editRequestFields().trim() !== requestFieldsText(row.params_json) &&
      !parseRequestFields(this.editRequestFields()).ok
    ) {
      this.editError.set(this.transloco.translate('admin.catalog.requestFields.notAnObject'));
      return;
    }
    const patch = catalogEditPatch(row, {
      displayLabel: this.editLabel(),
      servedModelId: this.editServedModelId(),
      capabilities: this.editCapabilities(),
      family: this.editFamily(),
      contextWindow: this.editContextWindow(),
      voice: this.editVoice(),
      requestFields: this.editRequestFields(),
      embedding: this.editEmbedding(),
    });
    if (!patch) {
      this.editRow.set(null);
      return;
    }
    if (!this.confirmHelmOverride(row)) return;
    this.editSaving.set(true);
    this.editError.set(null);
    this.models.updateModel(row.id, patch).subscribe({
      next: (saved) => {
        this.editSaving.set(false);
        if (patch.params_json !== undefined && saved?.request_fields_warnings?.length) {
          // Saved, with something to know: show it where the fields are.
          this.openEdit(saved);
          this.editSaved.set(true);
          return;
        }
        this.editRow.set(null);
      },
      error: (err) => {
        // The server's reason, e.g. a served model id the model ID does not
        // extend, or a restricted row left with only embedding or rerank.
        this.editError.set(
          catalogErrorDetail(err, this.transloco.translate('admin.catalog.edit.saveFailed')),
        );
        this.editSaving.set(false);
      },
    });
  }

  deleteRow(model: CatalogModel): void {
    // A restricted row's access list goes with it: a row added again under
    // the same id (by hand or by a Helm re-insert) is open to everyone.
    const key =
      model.access === 'restricted'
        ? 'admin.catalog.access.deleteConfirmRestricted'
        : 'admin.catalog.deleteConfirm';
    if (!confirm(this.transloco.translate(key, {label: model.display_label}))) return;
    if (!this.confirmHelmOverride(model)) return;
    this.models.deleteModel(model.id).subscribe((res) => {
      if (res.warning) alert(res.warning);
    });
  }

  testRow(id: string): void {
    this.testing.set(id);
    this.models.testModel(id).subscribe({
      next: (result) => {
        this.testResults.update((curr) => ({...curr, [id]: result}));
        if (result.ok && this.models.models().find(m => m.id === id)?.capabilities
          .some(c => c === 'embedding' || c === 'media_embedding')) this.models.loadModels();
        this.testing.set(null);
      },
      error: () => this.testing.set(null),
    });
  }

  discoverFromEndpoint(endpointId: string): void {
    this.discovering.set(true);
    this.discoverError.set('');
    this.discoveredModels.set([]);
    this.subscriptionModels.set([]);
    this.subscriptionSelection.set(new Set<string>());
    this.importResult.set(null);
    this.providers.discoverSystemEndpointModels(endpointId).subscribe({
      next: (result) => {
        this.discovering.set(false);
        if (!result.ok) {
          // A failed discovery is not an authoritative empty inventory —
          // surface the error and leave the previous catalog untouched.
          this.discoverError.set(result.error || 'Discovery failed.');
          return;
        }
        if (isImportableDiscovery(result)) {
          this.subscriptionModels.set(result.models);
          this.subscriptionAttributionComplete.set(!result.subscription || result.attribution_complete);
          return;
        }
        this.discoveredModels.set(result.models);
      },
      error: (err) => {
        this.discovering.set(false);
        this.discoverError.set(err?.error?.detail ?? 'Discovery failed.');
      },
    });
  }

  // ── Subscription bulk import ──────────────────────────────────

  isSelected(modelId: string): boolean {
    return this.subscriptionSelection().has(modelId);
  }

  toggleSelection(model: SubscriptionDiscoveredModel, checked: boolean): void {
    // Registered rows and unsupported modalities are never selectable — the
    // backend refuses them anyway, and offering the checkbox would imply the
    // import could overwrite an admin's edits.
    if (model.registered || model.support === 'unsupported_modality') return;
    const next = new Set(this.subscriptionSelection());
    if (checked) next.add(model.id);
    else next.delete(model.id);
    this.subscriptionSelection.set(next);
  }

  selectAllSupported(): void {
    this.subscriptionSelection.set(
      new Set(
        this.filteredSubscriptionModels()
          .filter((m) => m.support === 'supported' && !m.registered)
          .map((m) => m.id),
      ),
    );
  }

  clearSelection(): void {
    this.subscriptionSelection.set(new Set<string>());
  }

  /** "Add selected" — registers exactly the checked candidates. */
  addSelectedModels(): void {
    const ids = Array.from(this.subscriptionSelection());
    if (ids.length === 0) return;
    const includeReview = this.subscriptionModels().some(
      (m) => ids.includes(m.id) && m.support === 'needs_review',
    );
    this.runImport(ids, includeReview);
  }

  /** "Add all supported models" — server-side selection, never the filter. */
  addAllSupportedModels(): void {
    this.runImport(undefined, false);
  }

  private runImport(modelIds: string[] | undefined, includeReview: boolean): void {
    const endpointId = this.selectedEndpointRef();
    if (!endpointId || this.importCapInvalid()) return;
    this.importing.set(true);
    this.importResult.set(null);
    this.providers
      .importSubscriptionModels(endpointId, modelIds, includeReview, this.importCap())
      .subscribe({
        next: (result) => {
          this.importing.set(false);
          this.clearSelection();
          // Re-run discovery so the registration state (and any drift) is read
          // back from the catalog rather than assumed from the import result.
          // It resets the summary, so the summary is set after it.
          this.discoverFromEndpoint(endpointId);
          this.importResult.set(result);
        },
        error: (err) => {
          this.importing.set(false);
          this.discoverError.set(err?.error?.detail ?? 'Import failed.');
        },
      });
  }

  /** A model that only the form for voices offers, once it is added. */
  protected voicesOnly(m: SubscriptionDiscoveredModel): boolean {
    return (m.params?.['live_voice'] as {only?: boolean} | undefined)?.only === true;
  }

  /** Pre-fill the single-model form from a candidate of the list. */
  applySubscriptionModel(m: SubscriptionDiscoveredModel): void {
    this.formModelId.set(m.id);
    this.formServedModelId.set('');
    this.formDisplayLabel.set(m.display_label || m.id);
    this.formCapabilities.set(hintsToCapabilities(m.capability_hints));
    if (m.family) {
      this.formFamily.set(m.family);
    } else {
      this.detectAndSetFamily(m.id);
    }
    this.formContextWindow.set(m.context_window ?? null);
    if (m.params) this.formVoice.set(String(m.params['voice'] ?? ''));
    this.formError.set('');
    this.revealForm();
  }

  /** Reflect a single-form add in the subscription list without a rediscovery,
   * which would drop the operator's other ticked models. */
  private markRegistered(modelId: string): void {
    this.subscriptionModels.update((rows) =>
      rows.map((m) => (m.id === modelId ? {...m, registered: true} : m)),
    );
    const selection = new Set(this.subscriptionSelection());
    if (selection.delete(modelId)) this.subscriptionSelection.set(selection);
  }

  /** Scroll the filled form into view and flash it: the list sits above it
   * and can be long enough that the fill would otherwise happen off-screen. */
  private revealForm(): void {
    // Optional call: jsdom (the spec environment) has no scrollIntoView.
    this.modelFormRef()?.nativeElement.scrollIntoView?.({behavior: 'smooth', block: 'start'});
    if (this.formFlashTimer) clearTimeout(this.formFlashTimer);
    this.formFlash.set(true);
    this.formFlashTimer = setTimeout(() => this.formFlash.set(false), 1200);
  }

  applyDiscoveredModel(m: LlmEndpointDiscoveredModel): void {
    this.formModelId.set(m.id);
    this.formServedModelId.set('');
    this.formDisplayLabel.set(m.id);
    this.formCapabilities.set(hintsToCapabilities(m.capability_hints));
    // Endpoint discovery doesn't always know the family — fall back to the
    // matcher when the discovered row leaves it empty.
    if (m.family) {
      this.formFamily.set(m.family);
    } else {
      this.detectAndSetFamily(m.id);
    }
    this.formContextWindow.set(m.context_window ?? null);
  }

  /** Invoked when the operator types or pastes a model ID directly (not
   * via the discovery list). Pre-fills the family dropdown from the
   * matcher; admin can still override before save. */
  onModelIdChange(value: string): void {
    this.formModelId.set(value);
    const trimmed = value.trim();
    if (!trimmed) {
      this.formFamily.set('default');
      return;
    }
    this.detectAndSetFamily(trimmed);
  }

  private detectAndSetFamily(modelId: string): void {
    this.models.detectFamily(modelId).subscribe((res) => {
      // Only apply the matcher's suggestion when it actually matched; a
      // 'fallback' result means we'd just be replacing whatever the admin
      // already selected with 'default', which is rarely what they want.
      if (res.source === 'matched') {
        this.formFamily.set(res.family);
      }
    });
  }
}
