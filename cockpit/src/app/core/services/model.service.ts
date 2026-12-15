import {inject, Injectable, signal} from '@angular/core';
import {HttpClient, HttpParams} from '@angular/common/http';
import {environment} from '../environment';

export interface ModelGroup {
  group: string;
  provider: string;
  configured: boolean;
  /** Catalog model ids: the value a picker stores and dispatch resolves. */
  models: string[];
  /** model id → the row's display label. Optional for older backends. */
  labels?: Record<string, string>;
}

/**
 * The text a chat picker shows for catalog id `id` in `group`: the row's
 * display label, else the id. The option value stays the id, so two rows
 * serving the same upstream model stay apart by their ids.
 */
export function chatModelLabel(group: Pick<ModelGroup, 'labels'>, id: string): string {
  return group.labels?.[id] || id;
}

/** model id → picker text across every chat group (see {@link chatModelLabel}). */
export function chatModelLabels(groups: readonly ModelGroup[]): Record<string, string> {
  const labels: Record<string, string> = {};
  for (const group of groups) {
    for (const id of group.models) labels[id] = chatModelLabel(group, id);
  }
  return labels;
}

/** Every chat model id across the groups: what this user may pick. */
export function listedChatModelIds(groups: readonly ModelGroup[]): Set<string> {
  const ids = new Set<string>();
  for (const group of groups) {
    for (const id of group.models) ids.add(id);
  }
  return ids;
}

export interface HelperModel {
  id: string;
  label: string;
  configured: boolean;
}

export interface EmbeddingModel extends HelperModel {
  dimensions?: number;
}

/**
 * Per-model reasoning control capability, derived server-side from the model
 * family's `reasoning` block (config/model_config_matrix.yaml). Drives the
 * Cockpit reasoning dropdown so it can't drift from the backend.
 * `method`: effort_enum | binary_toggle | token_budget | always_on | none.
 */
export interface ReasoningCapability {
  method: string;
  default: string | null;
  options: string[];
}

interface ModelsResponse {
  groups: ModelGroup[];
  auxiliary_models: HelperModel[];
  vision_models: HelperModel[];
  whisper_models: HelperModel[];
  tts_models: HelperModel[];
  embedding_models: EmbeddingModel[];
  search_models: HelperModel[];
  fetch_models: HelperModel[];
  /** Memory reranker rows (`rerank` capability). Optional for older backends. */
  rerank_models?: HelperModel[];
  live_voice_models?: HelperModel[];
  /** Image generation rows (`image_generation` capability). Optional for older backends. */
  image_generation_models?: HelperModel[];
  configured_providers: string[];
  follow_up_by_model?: Record<string, 'steer' | 'queue'>;
  reasoning_by_model?: Record<string, ReasoningCapability>;
  /** True when the server left out catalog models the caller may not use. */
  filtered?: boolean;
}

/** A scope's project ids: sorted and de-duplicated ([] = no project). */
function scopeIds(projectIds: string | readonly string[] | null | undefined): string[] {
  if (!projectIds) return [];
  const list = typeof projectIds === 'string' ? [projectIds] : projectIds;
  return [...new Set(list.filter((id) => !!id))].sort();
}

/**
 * The models the signed-in user may use, from `GET /api/models`.
 *
 * The server filters the list: it holds only the catalog models (Admin →
 * Models) this user may use in the asked scope, for the chat groups and every
 * helper bucket; embedding and rerank rows are always listed. `filtered` says
 * the server left some out. A scope is either none (the user's save scope:
 * every project they own or edit) or a set of project ids, each sent as a
 * repeated `project_id`.
 *
 * The service keeps ONE current scope. `load` refetches when asked for
 * another scope (or with `force`); an answer for an older request is dropped.
 * A failed load for a project scope keeps the lists already shown; a failed
 * load without a project shows an empty catalog, so the empty-state banner
 * and the disabled pickers render instead of stale data.
 */
@Injectable({providedIn: 'root'})
export class ModelService {
  private readonly http = inject(HttpClient);
  /** Scope key (sorted ids joined by ',') of the lists on screen; null before the first answer. */
  private shownScope: string | null = null;
  /** Scope key of the request in flight; null when none is. */
  private pendingScope: string | null = null;
  /** Bumped per request; an answer from an older request is dropped. */
  private loadSeq = 0;

  readonly models = signal<ModelGroup[]>([]);
  readonly auxiliaryModels = signal<HelperModel[]>([]);
  readonly visionModels = signal<HelperModel[]>([]);
  readonly whisperModels = signal<HelperModel[]>([]);
  readonly ttsModels = signal<HelperModel[]>([]);
  readonly embeddingModels = signal<EmbeddingModel[]>([]);
  readonly searchModels = signal<HelperModel[]>([]);
  readonly fetchModels = signal<HelperModel[]>([]);
  readonly rerankModels = signal<HelperModel[]>([]);
  readonly liveVoiceModels = signal<HelperModel[]>([]);
  readonly imageGenerationModels = signal<HelperModel[]>([]);
  readonly providers = signal<string[]>([]);
  /** Each model's family recommendation when Enter follows the model default. */
  readonly followUpByModel = signal<Record<string, 'steer' | 'queue'>>({});
  /** The family's reasoning capability drives the reasoning UI. */
  readonly reasoningByModel = signal<Record<string, ReasoningCapability>>({});
  /** The server left out models this user may not use. */
  readonly filtered = signal(false);
  readonly loading = signal(false);
  readonly loaded = signal(false);

  /**
   * Load the models for a scope: none (the save scope) or one or more project
   * ids. Skips when that scope is already shown or being fetched, unless
   * `force` is true.
   */
  load(projectIds?: string | readonly string[] | null, force = false): void {
    const ids = scopeIds(projectIds);
    const scope = ids.join(',');
    const current = this.pendingScope ?? this.shownScope;
    if (!force && current === scope) return;

    const seq = ++this.loadSeq;
    this.pendingScope = scope;
    this.loading.set(true);

    const url = `${environment.apiUrl}/models`;
    let params = new HttpParams();
    for (const id of ids) params = params.append('project_id', id);
    const request = ids.length
      ? this.http.get<ModelsResponse>(url, {params})
      : this.http.get<ModelsResponse>(url);

    request.subscribe({
      next: (resp) => {
        if (seq !== this.loadSeq) return;
        this.apply(resp);
        this.shownScope = scope;
        this.settle();
      },
      error: () => {
        if (seq !== this.loadSeq) return;
        if (ids.length === 0) {
          // The DB is the source of truth: an empty catalog renders the
          // empty-state banner and disabled pickers, never stale fallbacks.
          this.apply(null);
          this.shownScope = scope;
        } else if (this.shownScope === null) {
          this.apply(null);
        }
        // A project scope that failed keeps the lists already on screen (and
        // their scope), so asking for that project again fetches again.
        this.settle();
      },
    });
  }

  /** Refetch the current scope: after a catalog or access change, or a view-mode switch. */
  reload(): void {
    const scope = this.pendingScope ?? this.shownScope ?? '';
    this.load(scope ? scope.split(',') : [], true);
  }

  private settle(): void {
    this.pendingScope = null;
    this.loading.set(false);
    this.loaded.set(true);
  }

  private apply(resp: ModelsResponse | null): void {
    this.models.set(resp?.groups ?? []);
    this.auxiliaryModels.set(resp?.auxiliary_models ?? []);
    this.visionModels.set(resp?.vision_models ?? []);
    this.whisperModels.set(resp?.whisper_models ?? []);
    this.ttsModels.set(resp?.tts_models ?? []);
    this.embeddingModels.set(resp?.embedding_models ?? []);
    this.searchModels.set(resp?.search_models ?? []);
    this.fetchModels.set(resp?.fetch_models ?? []);
    this.rerankModels.set(resp?.rerank_models ?? []);
    this.liveVoiceModels.set(resp?.live_voice_models ?? []);
    this.imageGenerationModels.set(resp?.image_generation_models ?? []);
    this.providers.set(resp?.configured_providers ?? []);
    this.followUpByModel.set(resp?.follow_up_by_model ?? {});
    this.reasoningByModel.set(resp?.reasoning_by_model ?? {});
    this.filtered.set(resp?.filtered === true);
  }
}
