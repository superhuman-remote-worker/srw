import {ChangeDetectionStrategy, Component, computed, inject, OnInit, signal} from '@angular/core';
import {ProjectNamePipe} from '../../../core/pipes/project-name.pipe';
import {FormsModule} from '@angular/forms';
import {SidebarToggleComponent} from '../../../shell/sidebar-toggle/sidebar-toggle.component';
import {AdminGrantsService, ScopeKind} from '../../../core/services/admin-grants.service';
import {AdminUsersService} from '../../../core/services/admin-users.service';
import {ApiService} from '../../../core/services/api.service';
import {AdminModelsService} from '../../../core/services/admin-models.service';
import {AdminProvidersService} from '../../../core/services/admin-providers.service';
import {CatalogModel, Expert, Grant, GrantCatalogEntry} from '../../../core/models/api.model';
import {normalizePermissionMode} from '../../../core/models/permission-mode';
import {TranslocoPipe, TranslocoService} from '@jsverse/transloco';
import {RouterLink} from '@angular/router';
import {AppMultiSelectComponent, MultiSelectOption} from '../../../ui/multi-select';
import {AppButtonComponent} from '../../../ui/button';

const INHERIT = '__inherit__';
const MODEL_SELECTION = 'model_selection';

/**
 * The model_selection picker's options: every catalog row (disabled ones too),
 * labelled "Display label · model_id · provider or endpoint", then an id the
 * list holds that is no longer a catalog model id, labelled by `stale` so
 * unticking it removes it.
 */
export function modelSelectionOptions(
  rows: readonly CatalogModel[],
  endpoints: readonly {id: string; label: string}[],
  listed: readonly string[],
  stale: (id: string) => string,
): MultiSelectOption[] {
  const endpointLabel = new Map(endpoints.map((e) => [String(e.id), e.label]));
  const out: MultiSelectOption[] = [];
  const seen = new Set<string>();
  for (const row of rows) {
    if (seen.has(row.model_id)) continue;
    seen.add(row.model_id);
    const where =
      row.provider_kind === 'endpoint'
        ? (endpointLabel.get(row.provider_ref) ?? row.provider_ref)
        : row.provider_ref;
    const label = [row.display_label || row.model_id, row.model_id, where].join(' · ');
    out.push({value: row.model_id, label});
  }
  for (const id of listed) {
    if (seen.has(id)) continue;
    seen.add(id);
    out.push({value: id, label: stale(id)});
  }
  return out;
}

function sameIds(a: readonly string[], b: readonly string[]): boolean {
  if (a.length !== b.length) return false;
  const set = new Set(a);
  return b.every((id) => set.has(id));
}

/** Where the value that applies comes from: this scope's own setting, Global,
 *  Global narrowing the own setting, or the catalog's default. */
export type GrantSource = 'here' | 'global' | 'limited' | 'default';

/** The narrower of two values (`meet` in capability_grants.py). */
function narrower(spec: GrantCatalogEntry, a: unknown, b: unknown): unknown {
  if (spec.type === 'bool') return a === true && b === true;
  if (spec.type === 'enum') {
    const order = spec.order ?? [];
    return order.indexOf(String(a)) <= order.indexOf(String(b)) ? a : b;
  }
  const allowed = new Set(b as unknown[]);
  return (a as unknown[]).filter((id) => allowed.has(id));
}

/**
 * What applies at a user or a project: its own setting, else Global's, else
 * the default. A setting only narrows, so Global's caps the own one. The rule
 * of the server's `resolve_grants`, where a stored null is no setting.
 */
export function appliedGrant(
  spec: GrantCatalogEntry,
  own: unknown,
  global: unknown,
): {value: unknown; source: GrantSource} {
  if (own == null) {
    return global == null ? {value: spec.default, source: 'default'} : {value: global, source: 'global'};
  }
  if (global == null) return {value: own, source: 'here'};
  const value = narrower(spec, own, global);
  const unchanged = Array.isArray(value) ? value.length === (own as unknown[]).length : value === own;
  return {value, source: unchanged ? 'here' : 'limited'};
}

/**
 * Admin → Grants panel: set/revoke capability grants per user/project/global.
 * Restrict-only; each key's default and description come from the catalog the
 * API returns (the keys are never hardcoded). Server-side admin-gated.
 */
@Component({
  selector: 'app-admin-grants',
  standalone: true,
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [ProjectNamePipe, FormsModule, SidebarToggleComponent, TranslocoPipe, RouterLink, AppMultiSelectComponent, AppButtonComponent],
  template: `
    <div class="admin-page">
      <div class="admin-container">
        <div class="page-header">
          <app-sidebar-toggle />
          <h1 class="page-title">Capability Grants</h1>
        </div>

        <section class="admin-section expert-defaults-section">
          <h2>{{ 'adminExpertDefaults.title' | transloco }}</h2>
          <p class="desc">{{ 'adminExpertDefaults.desc' | transloco }}</p>
          <div class="scope-bar">
            @for (type of expertTypes; track type) {
              <label>{{ ('adminExpertDefaults.' + type) | transloco }}
                <select
                  [ngModel]="applicationDefaults()[type] ?? ''"
                  [disabled]="applicationDefaultSaving() === type"
                  (ngModelChange)="setApplicationDefault(type, $event)"
                >
                  @for (expert of globalExperts(type); track expert.id) {
                    <option [value]="expert.id">{{ expert.display_name }}</option>
                  }
                </select>
                @if (applicationDefaults()[type]; as expertId) {
                  <a class="default-edit-link" [routerLink]="['/experts', expertId, 'edit']">
                    {{ 'adminExpertDefaults.edit' | transloco }}
                  </a>
                }
              </label>
            }
          </div>
        </section>

        <section class="admin-section">
          <p class="desc">{{ 'grants.page.intro' | transloco }}</p>
          <p class="desc">{{ 'grants.page.limit' | transloco }}</p>

          <div class="scope-bar">
            <label>Scope
              <select [ngModel]="scopeKind()" (ngModelChange)="onScopeKindChange($event)">
                <option value="user">User</option>
                <option value="project">Project</option>
                <option value="global">Global</option>
              </select>
            </label>

            @if (scopeKind() === 'user') {
              <label>User
                <select [ngModel]="scopeId()" (ngModelChange)="onScopeId($event)">
                  <option [ngValue]="null">— select —</option>
                  @for (u of users.users(); track u.id) {
                    <option [ngValue]="u.id">{{ u.display_name }} ({{ u.email }}){{ u.is_admin ? ' — admin' : '' }}</option>
                  }
                </select>
              </label>
            }
            @if (scopeKind() === 'project') {
              <label>Project
                <select [ngModel]="scopeId()" (ngModelChange)="onScopeId($event)">
                  <option [ngValue]="null">— select —</option>
                  @for (p of projects(); track p.id) {
                    <option [ngValue]="p.id">{{ p.name | projectName: p.id }}</option>
                  }
                </select>
              </label>
            }
          </div>

          @if (selectedUserIsAdmin()) {
            <div class="banner info">
              Admin — unrestricted. This user bypasses all capability checks;
              the grants below are informational (they only take effect if the
              user is ever demoted). An empty list would NOT mean "no
              permission".
            </div>
          }

          @if (scopeReady()) {
            @if (scopeKind() === 'user') {
              <p class="desc">{{ 'grants.page.userProjects' | transloco }}</p>
            }
            <table class="grid app-table">
              <thead><tr><th>Capability</th><th>{{ 'grants.page.applies' | transloco }}</th><th>Grant</th></tr></thead>
              <tbody>
                @for (k of catalogKeys(); track k) {
                  <tr [attr.data-grant]="k">
                    <td class="capability">
                      <code>{{ k }}</code>
                      @if (svc.catalog()[k].description; as description) {
                        <span class="capability-desc">{{ description }}</span>
                      }
                    </td>
                    <td data-applies>
                      <span class="cell-label">{{ 'grants.page.applies' | transloco }}:</span>&ngsp;
                      @if (applied(k); as now) {
                        <span>{{ valueText(k, now.value) }}</span>&ngsp;
                        <span class="source">{{ ('grants.page.source.' + now.source) | transloco }}</span>
                      } @else {
                        <span>—</span>
                      }
                    </td>
                    <td>
                      @if (svc.catalog()[k].type === 'bool') {
                        <select [ngModel]="currentValue(k)" (ngModelChange)="apply(k, $event)">
                          <option value="__inherit__">{{ inheritText(k) }}</option>
                          <option value="true">Allow</option>
                          <option value="false">Deny</option>
                        </select>
                      } @else if (svc.catalog()[k].type === 'enum') {
                        <select [ngModel]="currentValue(k)" (ngModelChange)="apply(k, $event)">
                          <option value="__inherit__">{{ inheritText(k) }}</option>
                          @for (o of svc.catalog()[k].order; track o) {
                            <option [value]="o">{{ o }}</option>
                          }
                        </select>
                      } @else if (k === 'model_selection') {
                        <!-- Ticks are a draft: nothing is written until Save
                             (or Allow all models), and the draft belongs to the
                             scope it was made in. -->
                        <div class="model-list" data-testid="model-selection">
                          <app-multi-select
                            [options]="modelOptions()"
                            [selected]="modelSelection()"
                            [label]="'grants.modelSelection.none' | transloco"
                            [filterPlaceholder]="'grants.modelSelection.filter' | transloco"
                            [disabled]="listSaving()"
                            (selectionChange)="onModelSelection($event)"
                          />
                          <div class="model-list-actions">
                            <app-button variant="primary" size="sm" data-testid="model-selection-save"
                                        [loading]="listSaving()"
                                        [disabled]="!modelListDirty() || listSaving()"
                                        (clicked)="saveModelList()">
                              {{ 'grants.modelSelection.save' | transloco }}
                            </app-button>
                            <app-button variant="secondary" size="sm" data-testid="model-selection-allow-all"
                                        [disabled]="(storedModelList() === null && !modelListDirty()) || listSaving()"
                                        (clicked)="allowAllModels()">
                              {{ 'grants.modelSelection.allowAll' | transloco }}
                            </app-button>
                            @if (modelListDirty()) {
                              <span class="unsaved">{{ 'grants.modelSelection.unsaved' | transloco }}</span>
                            }
                          </div>
                          <span class="capability-desc">{{ 'grants.modelSelection.hint' | transloco }}</span>
                        </div>
                      } @else {
                        <span class="muted">{{ valueText(k, storedList(k)) }}</span>
                      }
                      @if (noteKey(k); as note) {
                        <span class="capability-desc" data-grant-note>{{ note | transloco }}</span>
                      }
                    </td>
                  </tr>
                }
              </tbody>
            </table>
          } @else {
            <p class="muted">Pick a scope to view and edit its grants.</p>
          }

          @if (error()) { <div class="banner err">{{ error() }}</div> }
        </section>
      </div>
    </div>
  `,
  styles: [`
    /* The scroll container is the HOST, not an inner div: the shell's
       .content-area is overflow:hidden, and a routed host with no height is
       auto-height, so a child's height:100% resolved to auto and the tail of
       the grants table (the newest capability rows) was clipped away with no
       scrollbar. Same shape every other admin screen uses. */
    :host { display: block; height: 100%; overflow: auto; }
    .admin-container { padding: 32px; max-width: var(--content-max-width); margin: 0 auto; }
    .page-header { display: flex; align-items: center; gap: 0.5rem; margin-bottom: 1rem; }
    .page-title { margin: 0; color: var(--text-primary); }
    .admin-section {
      background: var(--panel-bg); border: 1px solid var(--border-color);
      border-radius: var(--radius-lg); padding: 1.25rem;
    }
    .expert-defaults-section { margin-bottom: 1rem; }
    .expert-defaults-section h2 { margin-top: 0; color: var(--text-primary); }
    .default-edit-link { color: var(--accent-color); font-size: 0.8rem; }
    .desc { color: var(--text-muted); margin: 0 0 1rem; }
    .scope-bar { display: flex; flex-wrap: wrap; gap: 1rem; margin-bottom: 1rem; }
    .scope-bar label { display: flex; flex-direction: column; gap: 0.25rem; color: var(--text-muted); font-size: 0.85rem; }
    .scope-bar select, .scope-bar input, .grid select, .grid input {
      padding: 0.35rem 0.5rem; background: var(--surface-0); color: var(--text-primary);
      border: 1px solid var(--border-color); border-radius: var(--radius-surface);
    }
    .grid .muted, .muted { color: var(--text-muted); }
    .capability-desc {
      display: block; margin-top: 0.2rem; max-width: 46ch;
      color: var(--text-muted); font-size: 0.8rem; line-height: 1.35;
    }
    .cell-label { display: none; color: var(--text-muted); }
    .source { display: block; color: var(--text-muted); font-size: 0.8rem; }
    .model-list { display: flex; flex-direction: column; gap: 0.4rem; min-width: 16rem; max-width: 32rem; }
    .model-list-actions { display: flex; flex-wrap: wrap; align-items: center; gap: 0.5rem; }
    .unsaved { color: var(--warning, #b45309); font-size: 0.8rem; }
    .banner { margin-top: 1rem; padding: 0.5rem 0.75rem; border-radius: var(--radius-control); }
    .banner.err { background: var(--danger-tint); color: var(--danger); }
    .banner.info {
      margin: 0 0 1rem; background: var(--surface-0);
      border: 1px solid var(--border-color); color: var(--text-muted);
    }

    @media (max-width: 560px) {
      /* Scope bar: stack each control full-width (bigger tap targets; also caps
         the User/Project <select> intrinsic width so a long name can't overflow). */
      .scope-bar { flex-direction: column; gap: 0.75rem; }
      .scope-bar select, .scope-bar input { width: 100%; box-sizing: border-box; }

      /* Grants grid -> one card per capability (a fixed 3-col table can't fit a
         phone; this restores full-width controls and removes the h-scroll). */
      .grid, .grid tbody, .grid tr, .grid td { display: block; }
      .grid thead { display: none; }
      .grid tr {
        border: 1px solid var(--border-color); border-radius: var(--radius-surface);
        padding: 0.75rem; margin-bottom: 0.75rem;
      }
      .grid td { border-bottom: none; padding: 0.2rem 0; }
      .grid td:first-child { padding-bottom: 0.35rem; }
      .grid .cell-label, .grid .source { display: inline; }
      .grid .source::before { content: '· '; }
      .grid td:nth-child(3) select,
      .grid td:nth-child(3) input { width: 100%; box-sizing: border-box; }
    }
  `],
})
export class AdminGrantsComponent implements OnInit {
  readonly svc = inject(AdminGrantsService);
  readonly users = inject(AdminUsersService);
  private readonly api = inject(ApiService);
  private readonly catalog = inject(AdminModelsService);
  private readonly providers = inject(AdminProvidersService);
  private readonly transloco = inject(TranslocoService);

  scopeKind = signal<ScopeKind>('user');
  scopeId = signal<string | null>(null);
  /** The unsaved model_selection ticks, tied to the scope they were made in,
   *  so a scope switch never carries them to another user or project. */
  readonly listDraft = signal<{scope: string; ids: string[]} | null>(null);
  readonly listSaving = signal(false);
  projects = signal<{id: string; name: string}[]>([]);
  error = signal('');
  readonly expertTypes = ['worker', 'session'] as const;
  readonly experts = signal<Expert[]>([]);
  readonly applicationDefaults = signal<Record<'worker' | 'session', string | null>>({
    worker: null,
    session: null,
  });
  readonly applicationDefaultSaving = signal<'worker' | 'session' | null>(null);

  catalogKeys = computed(() => Object.keys(this.svc.catalog()));
  scopeReady = computed(() => this.scopeKind() === 'global' || !!this.scopeId());
  /** Admins bypass the PDP everywhere — surface that instead of letting an
   *  empty grant list read as "no permission" (the vm_upgrade incident). */
  selectedUserIsAdmin = computed(() =>
    this.scopeKind() === 'user' &&
    !!this.users.users().find((u) => u.id === this.scopeId())?.is_admin,
  );

  private readonly scopeKey = computed(() => `${this.scopeKind()}:${this.scopeId() ?? ''}`);
  /** The stored model_selection list for this scope; null = no row (every model). */
  readonly storedModelList = computed<string[] | null>(() => this.storedList(MODEL_SELECTION));
  private readonly currentDraft = computed(() => {
    const draft = this.listDraft();
    return draft && draft.scope === this.scopeKey() ? draft.ids : null;
  });
  /** What the picker shows ticked: the draft, else the stored list. */
  readonly modelSelection = computed(() => this.currentDraft() ?? this.storedModelList() ?? []);
  readonly modelListDirty = computed(() => {
    const draft = this.currentDraft();
    return draft !== null && !sameIds(draft, this.storedModelList() ?? []);
  });
  /** The full catalog, disabled rows included, plus any listed id it no longer holds. */
  readonly modelOptions = computed(() =>
    modelSelectionOptions(
      this.catalog.models(),
      this.providers.systemEndpoints(),
      [...(this.storedModelList() ?? []), ...(this.currentDraft() ?? [])],
      (id) => this.transloco.translate('grants.modelSelection.stale', {id}),
    ),
  );

  ngOnInit(): void {
    this.users.loadUsers();
    this.catalog.loadModels();
    this.providers.loadSystemEndpoints();
    this.api.getProjects().subscribe({
      next: (ps) => this.projects.set((ps ?? []).map((p) => ({id: p.id, name: p.name}))),
      // A scope picker with no projects is honest about what it can offer; the
      // grants table itself does not depend on this load.
      error: () => this.projects.set([]),
    });
    this.reload();
    this.loadApplicationDefaults();
  }

  globalExperts(type: 'worker' | 'session'): Expert[] {
    return this.experts().filter(
      (expert) => expert.expert_type === type &&
        (expert.source === 'global' || expert.source === 'managed'),
    );
  }

  private loadApplicationDefaults(): void {
    this.api.getExperts().subscribe((experts) => this.experts.set(experts));
    this.api.getApplicationExpertDefaults().subscribe({
      next: (response) => {
        this.applicationDefaults.set({
          worker: response.defaults.worker?.id ?? null,
          session: response.defaults.session?.id ?? null,
        });
        this.applicationDefaultSaving.set(null);
      },
      error: () => this.applicationDefaultSaving.set(null),
    });
  }

  setApplicationDefault(type: 'worker' | 'session', expertId: string): void {
    if (!expertId || this.applicationDefaultSaving()) return;
    this.error.set('');
    this.applicationDefaultSaving.set(type);
    this.api.setApplicationExpertDefault(type, expertId).subscribe({
      next: () => this.loadApplicationDefaults(),
      error: (e: unknown) => {
        this.error.set(this.detail(e));
        this.applicationDefaultSaving.set(null);
      },
    });
  }

  onScopeKindChange(kind: ScopeKind): void {
    this.scopeKind.set(kind);
    this.scopeId.set(null);
    this.listDraft.set(null);
    this.reload();
  }

  onScopeId(id: string | null): void {
    this.scopeId.set(id);
    this.listDraft.set(null);
    this.reload();
  }

  reload(): void {
    if (!this.scopeReady()) return;
    this.svc.load(this.scopeKind(), this.scopeId());
  }

  /** The value in the words of the select beside it. */
  valueText(key: string, value: unknown): string {
    const spec = this.spec(key);
    if (spec.type === 'bool') return value === true ? 'Allow' : 'Deny';
    if (spec.type === 'enum') return String(value);
    return Array.isArray(value)
      ? this.transloco.translate('grants.page.models', {count: value.length})
      : this.transloco.translate('grants.page.everyModel');
  }

  /** What applies in the chosen scope and why; null while Global's rows,
   *  which decide it for a user or a project, are not known. */
  applied(key: string): {value: unknown; source: GrantSource} | null {
    const own = this.settingIn(this.svc.grants(), key);
    if (this.scopeKind() === 'global') return appliedGrant(this.spec(key), own, undefined);
    const global = this.svc.globalGrants();
    return global && appliedGrant(this.spec(key), own, this.settingIn(global, key));
  }

  /** "Inherit", with what it would mean here. */
  inheritText(key: string): string {
    const global = this.scopeKind() === 'global' ? [] : this.svc.globalGrants();
    if (!global) return 'Inherit';
    const {value, source} = appliedGrant(this.spec(key), undefined, this.settingIn(global, key));
    return `Inherit (${this.valueText(key, value)}, ${this.transloco.translate(`grants.page.source.${source}`)})`;
  }

  /** What an administrator easily gets wrong at this switch: a Global Deny
   *  also beats the people allowed one by one. */
  noteKey(key: string): string | null {
    const spec = this.spec(key);
    if (spec.type !== 'bool') return null;
    if (this.scopeKind() !== 'global') {
      const global = this.svc.globalGrants();
      return global && this.settingIn(global, key) === false ? 'grants.page.deniedByGlobal' : null;
    }
    const deniedByDefault = spec.default !== true;
    switch (this.currentValue(key)) {
      case 'false':
        return deniedByDefault ? 'grants.page.globalDenyInstead' : 'grants.page.globalDeny';
      case INHERIT:
        return deniedByDefault ? 'grants.page.globalInherit' : null;
      default:
        return null;
    }
  }

  /** The value a list of rows sets for the key, if any. A mode stored before
   *  its rename counts as the mode it means. */
  private settingIn(rows: readonly Grant[], key: string): unknown {
    const value = rows.find((g) => g.key === key)?.value_json;
    return key === 'permission_mode' ? (normalizePermissionMode(value) ?? value) : value;
  }

  spec(key: string): GrantCatalogEntry {
    return this.svc.catalog()[key];
  }

  /** The explicitly-set value as a select-bindable string, or the INHERIT sentinel. */
  currentValue(key: string): string {
    const row = this.svc.grants().find((g) => g.key === key);
    if (!row) return INHERIT;
    // A row written before the rename still says `supervised`; show the
    // option it means rather than a blank select.
    if (key === 'permission_mode') return normalizePermissionMode(row.value_json) ?? String(row.value_json);
    return String(row.value_json);
  }

  /** A list key's stored value for this scope; null when no row is set. */
  storedList(key: string): string[] | null {
    const row = this.svc.grants().find((g) => g.key === key);
    return Array.isArray(row?.value_json) ? (row!.value_json as string[]).map(String) : null;
  }

  onModelSelection(ids: string[]): void {
    this.listDraft.set({scope: this.scopeKey(), ids});
  }

  apply(key: string, raw: string): void {
    this.error.set('');
    const done = {
      next: () => this.svc.load(this.scopeKind(), this.scopeId()),
      error: (e: unknown) => this.error.set(this.detail(e)),
    };
    if (raw === INHERIT) {
      this.svc.deleteGrant(this.scopeKind(), this.scopeId(), key).subscribe(done);
    } else {
      const v: unknown = this.spec(key).type === 'bool' ? raw === 'true' : raw;
      this.svc.setGrant(this.scopeKind(), this.scopeId(), key, v).subscribe(done);
    }
  }

  /** Write the ticked list once. An empty list removes the row (every model
   *  allowed), as Allow all models does. */
  saveModelList(): void {
    if (!this.modelListDirty() || this.listSaving()) return;
    const ids = this.modelSelection();
    this.writeModelList(ids.length ? ids : null);
  }

  /** Remove the list for this scope: every model the access settings allow. */
  allowAllModels(): void {
    if (this.listSaving()) return;
    if (this.storedModelList() === null) {
      this.listDraft.set(null);
      return;
    }
    this.writeModelList(null);
  }

  private writeModelList(ids: string[] | null): void {
    this.error.set('');
    this.listSaving.set(true);
    const kind = this.scopeKind();
    const id = this.scopeId();
    const request =
      ids === null
        ? this.svc.deleteGrant(kind, id, MODEL_SELECTION)
        : this.svc.setGrant(kind, id, MODEL_SELECTION, ids);
    request.subscribe({
      next: () => {
        this.listSaving.set(false);
        this.listDraft.set(null);
        this.svc.load(kind, id);
      },
      // The server names an id that is not a catalog model; the draft stays
      // so the admin can untick it.
      error: (e: unknown) => {
        this.listSaving.set(false);
        this.error.set(this.detail(e));
      },
    });
  }

  private detail(err: unknown): string {
    const d = (err as {error?: {detail?: unknown}})?.error?.detail;
    return typeof d === 'string' ? d : 'Request failed';
  }
}
