import {ContactsService} from '../../core/services/contacts.service';
import {Injector, Component, computed, effect, inject, input, output, signal} from '@angular/core';
import {TranslocoPipe} from '@jsverse/transloco';
import {AppIconComponent} from '../../ui/icon';
import {AppSpinnerComponent} from '../../ui/spinner';
import {ApiService} from '../../core/services/api.service';
import {ConnectorDriversService} from '../../core/services/connector-drivers.service';
import {connectorTypeIcon} from '../../core/models/connector-icons';
import {
  ConnectorDriver,
  driverForType,
  publicReadWrite,
} from '../../core/models/connector-driver.model';
import {
  ConnectorAccessChoice,
  ConnectorAccessChoiceLevel,
  Datasource,
  DatasourceIndexStatus,
  DatasourceType,
  EligibleDatasource,
  WorkMemory,
} from '../../core/models/api.model';
import {
  accessLevelLabelKey,
  isPlatformOwned,
  platformConnectorOwnerId,
  PlatformRow,
  platformKindLabelKey,
  platformOwnedKind,
  PROJECT_MEMORY,
  USER_CLOUD_ROOT,
} from '../../core/models/platform-connector';
import {MemoryPick, MemoryPickComponent, MemoryPickMode} from '../memories/memory-pick.component';

/** A user's explicit picker selection, tagged with the datasource-set identity
 *  it was made against (so a stale tag falls back to the default). */
export type DatasourceSelection = {
  key: string;
  ids: Set<string>;
  /** IDs the user explicitly toggled. Untouched IDs follow current server
   * defaults when eligibility refreshes. Optional for legacy callers/tests. */
  touched?: Set<string>;
} | null;

export function isRepositoryDatasource(type: DatasourceType | string): boolean {
  return (type || '').toString().toLowerCase() === 'repository';
}

/** The workspace tiers without a shell, as the server's
 *  `LITE_WORKSPACE_BACKENDS` names them. */
const LITE_BACKENDS: readonly string[] = ['virtual', 'none'];

/** The built-in drivers that need a shell workspace: a copy of the server's
 *  `workspace_tier_refuses` for a lite tier it does not know, used only until
 *  the capability matrix loads. */
const SHELL_WORKSPACE_TYPES = new Set([
  'repository',
  'credentials',
  'generic',
  'ssh_key',
  'kubeconfig',
  'generic_file',
  // Mounted into the workspace (sandbox or VM tier); a Virtual Session
  // serves it itself (the cloud_remote form), see VIRTUAL_SERVED_TYPES.
  'cloud_folder',
  // A session's mount, or a copy from a job's repository; on a Virtual
  // Session served like a cloud folder.
  'cloud_outbox',
  // Copied into a job's repository before it starts.
  'cloud_folder_checkout',
]);

/** The built-in types a Virtual Session serves without a shell (the
 *  `cloud_remote` form, cloud_folders_on_virtual_sessions.md): the fallback's
 *  answer for the `virtual` tier until the matrix loads. */
const VIRTUAL_SERVED_TYPES = new Set(['cloud_folder', 'cloud_outbox']);

/** Whether a connector type needs a shell workspace: its driver's
 *  `supported_backends` leaves the lite tier out. With the tier known
 *  (`backend`), that one tier decides, as the server does; without it the
 *  picker knows only that the backend is lite, so a driver missing either lite
 *  tier is held back. Before the matrix loads, or for a type it does not list,
 *  the built-in copy decides. */
export function requiresShellWorkspace(
  type: DatasourceType | string,
  drivers?: readonly ConnectorDriver[] | null,
  backend?: string | null,
): boolean {
  const driver = driverForType(drivers, (type || '').toString());
  if (driver) {
    if (backend) return !driver.supported_backends.includes(backend);
    return LITE_BACKENDS.some((tier) => !driver.supported_backends.includes(tier));
  }
  const key = (type || '').toString().toLowerCase();
  if (backend === 'virtual' && VIRTUAL_SERVED_TYPES.has(key)) return false;
  return SHELL_WORKSPACE_TYPES.has(key);
}

/** Whether a lite tier holds a connector back from the picker. A cloud
 *  folder is not held back where one takes a default Virtual Session to a
 *  Container (`cloudFoldersTakeContainer`, the server's rule): ticking it
 *  changes the tier rather than being refused. `backend` names the lite tier
 *  when the picker knows it. */
export function liteHoldsBack(
  type: DatasourceType | string,
  drivers?: readonly ConnectorDriver[] | null,
  cloudFoldersTakeContainer = false,
  backend?: string | null,
): boolean {
  if (cloudFoldersTakeContainer && CLOUD_MOUNT_TYPES.has((type || '').toString())) return false;
  return requiresShellWorkspace(type, drivers, backend);
}

/** How the picker shows the access level of a connector with strict levels
 *  (a cloud folder): chosen in a select on a selected row (New Session),
 *  shown (a job binds at its project link's level), or shown in a disabled
 *  select (a live session: the level changes only at the next start). */
export type DatasourceAccessMode = 'choose' | 'show' | 'locked';

/** The connector types a session mounts as cloud folders: one at
 *  `protected` makes the others stay out (`beside_protected`). */
const CLOUD_MOUNT_TYPES: ReadonlySet<string> = new Set(['cloud_folder', 'cloud_outbox']);

/** A row's access choice, when the eligible list sent one with levels. */
export function accessChoiceOf(ds: Datasource): ConnectorAccessChoice | null {
  if (ds.unavailable) return null;
  const access = (ds as Partial<EligibleDatasource>).access;
  return access && Array.isArray(access.levels) && access.levels.length ? access : null;
}

/** The translation key (and params) saying where a row's unchosen level
 *  came from: the project's default, the driver's, or a default lowered to
 *  what is allowed (by the owner's role in the folder's project when a
 *  ceiling is set). */
export function accessOriginKey(access: ConnectorAccessChoice): string {
  switch (access.default_origin) {
    case 'link_default':
      return 'agentSettings.datasources.access.origin.projectDefault';
    case 'clamped':
      return access.ceiling
        ? 'agentSettings.datasources.access.origin.loweredRole'
        : 'agentSettings.datasources.access.origin.lowered';
    case 'explicit':
    case 'materialized':
      return 'agentSettings.datasources.access.origin.chosen';
    default:
      return 'agentSettings.datasources.access.origin.default';
  }
}

const ACCESS_REFUSAL_KEYS: ReadonlyMap<string, string> = new Map([
  ['level_not_offered', 'agentSettings.datasources.access.refused.notOffered'],
  ['no_level_offered', 'agentSettings.datasources.access.refused.notOffered'],
  ['above_ceiling', 'agentSettings.datasources.access.refused.aboveCeiling'],
  ['read_only_unavailable', 'agentSettings.datasources.access.refused.readOnlyUnavailable'],
]);

/** The translation key of why a level may not be chosen, or null. */
export function accessRefusalKey(level: ConnectorAccessChoiceLevel): string | null {
  if (level.offered) return null;
  return ACCESS_REFUSAL_KEYS.get(String(level.reason ?? '')) ??
    'agentSettings.datasources.access.refused.notOffered';
}

/** Whether a row is the project's memories: a choice of one of them, not a
 *  connector that is ticked. */
export function isMemoryConnector(ds: PlatformRow): boolean {
  return platformOwnedKind(ds) === PROJECT_MEMORY;
}

/** Stable identity of a datasource set (order-independent). */
export function datasourceSetKey(datasources: {id: string}[]): string {
  return datasources
    .map(d => d.id)
    .sort()
    .join(',');
}

/** A picker row: what the selection rules read. */
type PickerRow = {id: string; default_selected?: boolean} & NonNullable<PlatformRow>;

/** The default selection. With `defaultIds` (live mode: the session's
 *  currently attached set, possibly empty), exactly those. Otherwise the
 *  server-computed `default_selected` rows: the platform-owned ones (the
 *  project's own connectors) always, every other one only while the
 *  rollout gate for server defaults is on. */
export function defaultDatasourceIds(
  datasources: PickerRow[],
  defaultIds?: Set<string> | null,
  serverDefaultsEnabled = false,
): Set<string> {
  if (defaultIds !== undefined && defaultIds !== null) {
    return new Set(datasources.filter(d => defaultIds.has(d.id)).map(d => d.id));
  }
  return new Set(
    datasources
      .filter(d => d.default_selected === true && (serverDefaultsEnabled || isPlatformOwned(d)))
      .map(d => d.id),
  );
}

/** Active selection: the user's tagged choice, or the default
 *  ({@link defaultDatasourceIds}) when the selection is untouched (null) or
 *  stale (made against a different datasource set). */
export function activeDatasourceIds(
  datasources: PickerRow[],
  selection: DatasourceSelection,
  defaultIds?: Set<string> | null,
  serverDefaultsEnabled = false,
): Set<string> {
  const defaults = defaultDatasourceIds(datasources, defaultIds, serverDefaultsEnabled);
  if (!selection) return defaults;

  // Old exact-set selections remain supported. New selections carry `touched`
  // and reconcile per id so adding/removing one eligible connector does not
  // wipe every deliberate choice.
  if (!selection.touched) {
    return selection.key === datasourceSetKey(datasources)
      ? new Set(datasources.filter(d => selection.ids.has(d.id)).map(d => d.id))
      : defaults;
  }
  const active = new Set(defaults);
  for (const ds of datasources) {
    if (!selection.touched.has(ds.id)) continue;
    if (selection.ids.has(ds.id)) active.add(ds.id);
    else active.delete(ds.id);
  }
  return active;
}

/** Number of selected/unselected choices that differ from the current
 * server-computed default. This is what the Settings badge should count. */
export function datasourceSelectionDifferenceCount(
  datasources: PickerRow[],
  selection: DatasourceSelection,
  defaultIds?: Set<string> | null,
  serverDefaultsEnabled = false,
): number {
  const active = activeDatasourceIds(
    datasources, selection, defaultIds, serverDefaultsEnabled,
  );
  const defaults = defaultDatasourceIds(datasources, defaultIds, serverDefaultsEnabled);
  return datasources.filter(d => active.has(d.id) !== defaults.has(d.id)).length;
}

/** Selected datasource IDs to submit: the active set, minus clone-based
 *  repository sources disabled by a lite backend and stale ids. Centrally
 *  indexed `kb` datasources remain available on every tier. */
export function selectedDatasourceIds(
  datasources: Datasource[],
  selection: DatasourceSelection,
  isLiteBackend: boolean,
  defaultIds?: Set<string> | null,
  serverDefaultsEnabled = false,
  drivers?: readonly ConnectorDriver[] | null,
  cloudFoldersTakeContainer = false,
  backend?: string | null,
): string[] {
  const active = activeDatasourceIds(
    datasources, selection, defaultIds, serverDefaultsEnabled,
  );
  return datasources
    .filter(d => active.has(d.id) && !(isLiteBackend && liteHoldsBack(d.type, drivers, cloudFoldersTakeContainer, backend)))
    .map(d => d.id);
}

/** Attached ids a lite tier leaves out of `selectedDatasourceIds`. They aren't
 *  the user's to toggle there, so a save must keep them: the server refuses
 *  whatever a tier can't serve. */
export function tierHiddenAttachedIds(
  datasources: Datasource[],
  attachedIds: readonly string[],
  isLiteBackend: boolean,
  drivers?: readonly ConnectorDriver[] | null,
  backend?: string | null,
): string[] {
  if (!isLiteBackend) return [];
  const attached = new Set(attachedIds);
  return datasources
    .filter(d => attached.has(d.id) && requiresShellWorkspace(d.type, drivers, backend))
    .map(d => d.id);
}

/** True when every selectable datasource (i.e. not lite-excluded and not
 *  locked) is selected. */
export function allDatasourcesSelected(
  datasources: Datasource[],
  selection: DatasourceSelection,
  isLiteBackend: boolean,
  defaultIds?: Set<string> | null,
  lockedIds?: string[],
  serverDefaultsEnabled = false,
  drivers?: readonly ConnectorDriver[] | null,
  cloudFoldersTakeContainer = false,
  backend?: string | null,
): boolean {
  const locked = new Set(lockedIds ?? []);
  const selectable = datasources.filter(
    d => !(isLiteBackend && liteHoldsBack(d.type, drivers, cloudFoldersTakeContainer, backend)) && !locked.has(d.id),
  );
  if (selectable.length === 0) return false;
  const active = activeDatasourceIds(
    datasources, selection, defaultIds, serverDefaultsEnabled,
  );
  return selectable.every(d => active.has(d.id));
}

/**
 * Datasource checkbox list. Hidden entirely when no datasources are available.
 */
interface MailAddressChoice { contact_id: string; address_id: string; address: string }
interface MailChoice { mode: string; contacts?: MailAddressChoice[]; access?: string }

@Component({
  selector: 'app-datasources-group',
  standalone: true,
  imports: [TranslocoPipe, AppIconComponent, AppSpinnerComponent, MemoryPickComponent],
  template: `
    @if (!loading() && datasources().length > 0) {
      <div class="settings-group">
        @if (showHeader()) {
          <div class="group-header">
            <span class="group-label">{{ 'agentSettings.datasources.group' | transloco }}</span>
            <button
              type="button"
              class="select-all-btn"
              (click)="toggleAll()"
              [disabled]="disabled() || error() || selectableDatasources().length === 0"
            >{{ (allSelected() ? 'agentSettings.common.deselectAll' : 'agentSettings.common.selectAll') | transloco }}</button>
          </div>
        }
        @if (searchable()) {
          <div class="ds-toolbar">
            <div class="ds-search">
              <app-icon size="sm" class="ds-search-icon">search</app-icon>
              <input
                type="search"
                class="ds-search-input"
                [value]="query()"
                (input)="query.set($any($event.target).value)"
                [placeholder]="'agentSettings.datasources.searchPlaceholder' | transloco"
                [attr.aria-label]="'agentSettings.datasources.searchLabel' | transloco"
              >
            </div>
            <div class="ds-filter" role="group" [attr.aria-label]="'agentSettings.datasources.filterLabel' | transloco">
              <button type="button" class="ds-filter-btn" [attr.aria-pressed]="!onlyAttached()" (click)="onlyAttached.set(false)">
                {{ 'agentSettings.datasources.filterAll' | transloco }}
              </button>
              <button type="button" class="ds-filter-btn" [attr.aria-pressed]="onlyAttached()" (click)="onlyAttached.set(true)">
                {{ 'agentSettings.datasources.filterAttached' | transloco:{ n: selectedList().length } }}
              </button>
            </div>
          </div>
          <div class="ds-count-row">
            <span class="ds-count">{{ 'agentSettings.datasources.countLine' | transloco:{ n: selectedList().length, total: datasources().length } }}</span>
            <button
              type="button"
              class="select-all-btn"
              (click)="toggleAll()"
              [disabled]="disabled() || error() || selectableDatasources().length === 0"
            >{{ (allSelected() ? 'agentSettings.common.deselectAll' : 'agentSettings.common.selectAll') | transloco }}</button>
          </div>
        }
        <div class="ds-picker">
          <!-- Who the agent is comes first: the project's memories, of which
               the work has one or none. Not a connector to tick. -->
          @if (memoryVisible()) {
            <app-memory-pick [pick]="memoryPick" [disabled]="memoryDisabled() ?? (disabled() || error())" />
          }
          @for (ds of visibleDatasources(); track ds.id) {
            <label
              class="ds-option"
              [class.selected]="isChecked(ds)"
              [class.ds-disabled]="isLiteExcluded(ds) || isLocked(ds)"
            >
              <input
                type="checkbox"
                [checked]="isChecked(ds)"
                (change)="toggle(ds.id)"
                [disabled]="disabled() || error() || isLiteExcluded(ds) || isLocked(ds)"
              >
              <app-icon size="md" class="ds-type-icon" [class]="'ds-type-' + ds.type">{{ getTypeIcon(ds.type) }}</app-icon>
              <span class="ds-info">
                <span class="ds-name">
                  @if (ds.unavailable) {
                    {{ 'agentSettings.datasources.unavailableName' | transloco }}
                  } @else {
                    {{ ds.name }}
                  }
                </span>
                @if (isLiteExcluded(ds)) {
                  <span class="ds-desc">{{ 'agentSettings.datasources.requiresShellWorkspace' | transloco }}</span>
                } @else if (ds.unavailable && ds.type === 'credentials') {
                  <span class="ds-desc">{{ 'agentSettings.datasources.credentialsUnavailable' | transloco }}</span>
                } @else if (ds.unavailable) {
                  <span class="ds-desc">{{ 'agentSettings.datasources.unavailableLive' | transloco }}</span>
                } @else if (isLocked(ds)) {
                  <span class="ds-desc" data-locked-hint>{{ (ds.type === 'credentials'
                    ? 'agentSettings.datasources.credentialsLocked'
                    : ds.type === 'kb'
                      ? 'agentSettings.datasources.lockedLive'
                      : 'agentSettings.datasources.lockedNextStart') | transloco }}</span>
                } @else if (ds.description) {
                  <span class="ds-desc">{{ ds.description }}</span>
                }
                @if (ds.driver_env_names?.length) {
                  <span class="ds-desc" data-driver-env>
                    {{ 'datasources.driverEnvNames' | transloco }}
                    <code>{{ ds.driver_env_names!.join(', ') }}</code>
                  </span>
                }
                @if (besideProtected(ds)) {
                  <span class="ds-desc ds-beside-protected" data-beside-protected>
                    {{ 'agentSettings.datasources.access.besideProtected' | transloco }}
                  </span>
                }
                @if (isNotReady(ds)) {
                  <span class="ds-indexing">
                    {{ 'agentSettings.datasources.notReady' | transloco }}
                  </span>
                }
              </span>
              <span class="ds-type-badge" [class.ds-rw-badge]="ds.unavailable">
                {{ (ds.unavailable ? 'agentSettings.datasources.unavailableBadge' : typeLabelKey(ds)) | transloco }}
              </span>
              @if (ds.is_global) {
                <span class="ds-type-badge" [class.ds-rw-badge]="isPublicReadWrite(ds)">
                  {{ (isPublicReadWrite(ds)
                    ? 'datasources.table.badgeRw'
                    : 'datasources.table.badgeRo') | transloco }}
                </span>
              } @else if (isPrivateReadOnly(ds)) {
                <span class="ds-type-badge" data-creator-read-only>
                  {{ 'datasources.table.badgeRo' | transloco }}
                </span>
              }
              <!-- The level the connector binds at, for one whose driver has
                   strict levels (a cloud folder: read-only / protected /
                   read-write). New Session chooses it on a selected row,
                   among the levels offered here; elsewhere it is shown. -->
              @if (accessChoiceOf(ds); as access) {
                @if (accessMode() !== 'show' && isChecked(ds) && hasLevelChoice(access)) {
                  <select
                    class="ds-access-select"
                    data-access-select
                    [attr.data-level]="accessLevel(ds)"
                    [disabled]="accessMode() === 'locked' || disabled() || error() || isLocked(ds)"
                    [attr.aria-label]="'agentSettings.datasources.access.label' | transloco:{ name: ds.name }"
                    (change)="chooseAccess(ds.id, $any($event.target).value)"
                  >
                    @if (accessLevel(ds) === null) {
                      <option value="" selected disabled>{{ 'agentSettings.datasources.access.notMounted' | transloco }}</option>
                    }
                    @for (level of access.levels; track level.id) {
                      <option
                        [value]="level.id"
                        [selected]="level.id === accessLevel(ds)"
                        [disabled]="levelDisabled(ds, level)"
                        [attr.title]="level.detail || null"
                      >
                        @if (accessLevelKey(level.id); as key) {
                          {{ key | transloco }}
                        } @else {
                          {{ level.id }}
                        }
                        @if (level.id === access.default) {
                          · {{ accessOriginKey(access) | transloco }}
                        }
                        @if (levelRefusalKey(ds, level); as refusal) {
                          · {{ refusal | transloco }}
                        }
                      </option>
                    }
                  </select>
                } @else {
                  <span
                    class="ds-type-badge"
                    [class.ds-rw-badge]="accessLevelWritesDirect(ds)"
                    data-access-level
                    [attr.data-level]="accessLevel(ds)"
                    [attr.title]="isUserRoot(ds)
                      ? ('agentSettings.datasources.access.fullAccessHint' | transloco)
                      : accessLevel(ds) === access.default ? (accessOriginKey(access) | transloco) : null"
                  >
                    @if (isUserRoot(ds) && accessLevel(ds)) {
                      <!-- My cloud has one level: an app token can be limited
                           neither to read-only nor to one folder. -->
                      {{ 'agentSettings.datasources.access.fullAccess' | transloco }}
                    } @else if (accessLevel(ds); as level) {
                      @if (accessLevelKey(level); as key) {
                        {{ key | transloco }}
                      } @else {
                        {{ level }}
                      }
                    } @else {
                      {{ 'agentSettings.datasources.access.notMounted' | transloco }}
                    }
                  </span>
                }
              }
            </label>
            @if (mailJobs() && ds.type === 'email' && isChecked(ds)) {
              @let choice = mailChoice(ds.id);
              <div class="ds-mail">
                @if (mailLevel(ds) !== 'read') {
                  <label>{{ 'datasources.form.emailAccessLabel' | transloco }}
                    <select class="ds-access-select" [disabled]="disabled()"
                      (change)="changeMailAccess(ds, $any($event.target).value)">
                      @for (level of mailLevels(ds); track level.id) {
                        <option [value]="level.id" [selected]="(choice.access || mailLevel(ds)) === level.id">
                          {{ level.label | transloco }}
                        </option>
                      }
                    </select>
                  </label>
                }
                @if (mailLevel(ds) === 'send' && (!choice.access || choice.access === 'send')) {
                  <label>{{ 'datasources.form.emailJobMode' | transloco }}
                    <select class="ds-access-select" [disabled]="disabled()" [value]="choice.mode"
                      (change)="updateMail(ds.id, {mode: $any($event.target).value, contacts: []})">
                      <option value="draft">{{ 'datasources.form.emailDraftOnly' | transloco }}</option>
                      <option value="autonomy">{{ 'datasources.form.emailAutonomy' | transloco }}</option>
                      <option value="contacts">{{ 'datasources.form.emailContacts' | transloco }}</option>
                    </select>
                  </label>
                  @if (choice.mode === 'contacts') {
                    <span>{{ 'datasources.form.emailSelectAddresses' | transloco }}</span>
                    @for (entry of mailAddresses(); track entry.address_id) {
                      <label><input type="checkbox" [disabled]="disabled()" [checked]="selectedAddress(choice, entry)"
                        (change)="toggleAddress(ds.id, entry)" /> {{ entry.address }}</label>
                    } @empty { <span>{{ 'datasources.form.emailNoContacts' | transloco }}</span> }
                  }
                }
              </div>
            }
          }
          @if (searchable() && visibleDatasources().length === 0 && !memoryVisible()) {
            <div class="ds-empty">
              {{ (query().trim() ? 'agentSettings.datasources.noMatch' : 'agentSettings.datasources.noneAttached') | transloco:{ query: query().trim() } }}
            </div>
          }
        </div>
        @if (nothingAttached()) {
          <!-- An empty list is sent as such: no connector at all, the
               project's own included. Say so where the choice is made. -->
          <p class="ds-none-note" data-nothing-attached>
            <app-icon size="sm">info</app-icon>
            <span>{{ 'agentSettings.datasources.nothingAttached' | transloco }}</span>
          </p>
        }
        @if (error()) {
          <div class="ds-error" role="alert">
            <span>{{ 'agentSettings.datasources.loadFailed' | transloco }}</span>
            <button type="button" class="select-all-btn" (click)="retry.emit()">
              {{ 'agentSettings.datasources.retry' | transloco }}
            </button>
          </div>
        }
      </div>
    } @else if (loading()) {
      <div class="settings-group">
        @if (showHeader()) {
          <div class="group-header">
            <span class="group-label">{{ 'agentSettings.datasources.group' | transloco }}</span>
          </div>
        }
        <div class="ds-loading">
          <app-spinner size="sm" />

          {{ 'agentSettings.datasources.loading' | transloco }}
        </div>
      </div>
    } @else if (error()) {
      <div class="settings-group">
        @if (showHeader()) {
          <div class="group-header">
            <span class="group-label">{{ 'agentSettings.datasources.group' | transloco }}</span>
          </div>
        }
        <div class="ds-error" role="alert">
          <span>{{ 'agentSettings.datasources.loadFailed' | transloco }}</span>
          <button type="button" class="select-all-btn" (click)="retry.emit()">
            {{ 'agentSettings.datasources.retry' | transloco }}
          </button>
        </div>
      </div>
    } @else if (searchable()) {
      <p class="ds-empty">{{ 'agentSettings.datasources.noneAvailable' | transloco }}</p>
    }
  `,
  styles: [`
    .ds-mail {display: grid; gap: 8px; padding-inline: 28px 8px; font-size: 13px;}
    .ds-mail select {max-width: 100%;}
    .settings-group {
      margin-bottom: 20px;
    }
    .group-header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      margin-bottom: 12px;
      padding-bottom: 6px;
      border-bottom: 1px solid var(--border-color, var(--surface-0));
    }
    .group-label {
      font-size: 11px;
      font-weight: 600;
      text-transform: uppercase;
      letter-spacing: 0.06em;
      color: var(--text-muted, var(--text-muted));
    }
    .select-all-btn {
      flex-shrink: 0;
      background: none;
      border: none;
      padding: 0;
      cursor: pointer;
      font-family: inherit;
      font-size: 11px;
      font-weight: 600;
      color: var(--accent-color, var(--accent-color));
    }
    .select-all-btn:hover:not(:disabled) {
      text-decoration: underline;
    }
    .select-all-btn:disabled {
      opacity: 0.5;
      cursor: not-allowed;
    }
    .ds-picker {
      display: flex;
      flex-direction: column;
      gap: 4px;
    }
    /* In a narrow list the badges go below the name, not over it. */
    .ds-option {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: flex-end;
      gap: 4px 10px;
      padding: 8px 10px;
      border-radius: var(--radius-control);
      cursor: pointer;
      transition: background 0.15s;
    }
    .ds-option:hover {
      background: rgba(255, 255, 255, 0.03);
    }
    .ds-option.selected {
      background: color-mix(in srgb, var(--accent-color) 20%, transparent);
    }
    .ds-option.ds-disabled {
      opacity: 0.5;
      cursor: not-allowed;
    }
    .ds-option input[type="checkbox"] {
      accent-color: var(--accent-color, var(--accent-color));
      flex-shrink: 0;
    }
    .ds-type-icon {
      color: var(--text-muted, var(--text-muted));
      flex-shrink: 0;
    }
    .ds-type-postgresql { color: var(--info); }
    .ds-type-neo4j { color: var(--success); }
    .ds-type-mongodb { color: var(--alert); }
    .ds-type-webdav { color: var(--info); }
    .ds-type-kb { color: var(--accent-color); }
    .ds-type-cloud_folder,
    .ds-type-cloud_folder_checkout,
    .ds-type-cloud_outbox { color: var(--info); }
    .ds-info {
      display: flex;
      flex-direction: column;
      gap: 1px;
      flex: 1 1 8rem;
      min-width: 0;
    }
    .ds-name {
      font-size: 13px;
      font-weight: 500;
      color: var(--text-primary, var(--text-primary));
      overflow-wrap: anywhere;
    }
    .ds-desc {
      font-size: 11px;
      color: var(--text-muted, var(--text-muted));
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    .ds-indexing {
      font-size: 11px;
      color: var(--warning, var(--text-muted));
      white-space: normal;
    }
    .ds-type-badge {
      font-size: 11px;
      font-weight: 500;
      text-transform: uppercase;
      letter-spacing: 0.06em;
      padding: 2px 6px;
      border-radius: var(--radius-tag);
      background: rgba(255, 255, 255, 0.06);
      color: var(--text-muted, var(--text-muted));
    }
    .ds-access-select {
      flex-shrink: 0;
      max-width: min(16rem, 100%);
      min-height: 28px;
      padding: 2px 6px;
      border: 1px solid var(--border-color);
      border-radius: var(--radius-control);
      background: var(--surface-0);
      color: var(--text-primary);
      font: inherit;
      font-size: 12px;
    }
    .ds-access-select:focus-visible {
      outline: none;
      border-color: var(--accent-color);
      box-shadow: 0 0 0 3px var(--ring);
    }
    .ds-access-select:disabled {
      opacity: 0.7;
      cursor: not-allowed;
    }
    .ds-beside-protected {
      color: var(--warning, var(--text-muted));
      white-space: normal;
    }
    /* Public read-write chip — warning tone so attachers see write access. */
    .ds-rw-badge {
      color: var(--warning, var(--text-primary));
      background: var(--warning-tint, rgba(255, 255, 255, 0.06));
    }
    .ds-loading {
      display: flex;
      align-items: center;
      gap: 8px;
      font-size: 12px;
      color: var(--text-muted, var(--text-muted));
      padding: 8px 0;
    }
    .ds-toolbar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
      margin-bottom: 8px;
    }
    .ds-search {
      position: relative;
      flex: 1 1 14rem;
      min-width: 0;
    }
    .ds-search-icon {
      position: absolute;
      left: 10px;
      top: 50%;
      transform: translateY(-50%);
      color: var(--text-muted);
      pointer-events: none;
    }
    .ds-search-input {
      box-sizing: border-box;
      width: 100%;
      min-height: 36px;
      padding: 6px 10px 6px 32px;
      border: 1px solid var(--border-color);
      border-radius: var(--radius-control);
      background: var(--surface-0);
      color: var(--text-primary);
      font: inherit;
      font-size: 13px;
    }
    .ds-search-input:focus {
      outline: none;
      border-color: var(--accent-color);
      box-shadow: 0 0 0 3px var(--ring);
    }
    .ds-filter {
      display: inline-flex;
      border: 1px solid var(--border-color);
      border-radius: var(--radius-control);
      overflow: hidden;
    }
    .ds-filter-btn {
      min-height: 36px;
      padding: 0 12px;
      border: 0;
      background: var(--surface-0);
      color: var(--text-secondary);
      font: inherit;
      font-size: 12px;
      font-weight: 600;
      cursor: pointer;
    }
    .ds-filter-btn + .ds-filter-btn {
      border-left: 1px solid var(--border-color);
    }
    .ds-filter-btn[aria-pressed="true"] {
      background: var(--accent-color);
      color: var(--on-accent);
    }
    .ds-filter-btn:focus-visible {
      outline: none;
      box-shadow: inset 0 0 0 2px var(--ring);
    }
    .ds-count-row {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 8px;
      margin-bottom: 6px;
    }
    .ds-count {
      font-size: 12px;
      color: var(--text-muted);
    }
    .ds-empty {
      margin: 0;
      padding: 10px 2px;
      font-size: 13px;
      color: var(--text-muted);
    }
    .ds-none-note {
      display: flex;
      align-items: center;
      gap: 6px;
      margin: 8px 0 0;
      font-size: 12px;
      color: var(--text-secondary);
    }
    .ds-error {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      padding: 8px 10px;
      border-radius: var(--radius-control);
      background: var(--danger-tint);
      color: var(--danger);
      font-size: 12px;
    }
  `],
})
export class DatasourcesGroupComponent {
  // Optional so the picker still renders in bare unit tests without an injector.
  private readonly api = inject(ApiService, {optional: true});
  // The capability matrix, for the access badge of public and read-only
  // tagged connectors.
  private readonly connectorDrivers = inject(ConnectorDriversService, {optional: true});

  datasources = input<Datasource[]>([]);
  mailJobs = input(false);
  mailProject = input<string | null>(null);
  initialMail = input<unknown>();
  private readonly injector = inject(Injector);
  private readonly mailChanges = signal<Record<string, Record<string, MailChoice>>>({});
  readonly mailAddresses = signal<MailAddressChoice[]>([]);

  mailLevel(ds: Datasource): string {
    return this.accessLevel(ds) ?? String(ds.config?.['access'] ?? 'draft');
  }

  mailLevels(ds: Datasource) {
    const levels = [
      {id: 'read', label: 'datasources.form.emailAccessRead'},
      {id: 'read_write', label: 'datasources.form.emailAccessReadWrite'},
      {id: 'draft', label: 'datasources.form.emailAccessDraft'},
      {id: 'send', label: 'datasources.form.emailAccessSend'},
    ];
    return levels.slice(0, levels.findIndex(l => l.id === this.mailLevel(ds)) + 1);
  }

  changeMailAccess(ds: Datasource, access: string): void {
    this.updateMail(ds.id, {access: access === this.mailLevel(ds) ? undefined : access, mode: 'draft', contacts: []});
  }

  mailChoice(id: string): MailChoice {
    return this.mailChanges()[this.contextKey()]?.[id] ??
      (this.initialMail() as Record<string, MailChoice> | undefined)?.[id] ?? {mode: 'draft'};
  }

  updateMail(id: string, patch: Partial<MailChoice>): void {
    const key = this.contextKey();
    const next = {...this.mailChoice(id), ...patch};
    this.mailChanges.update(all => ({...all, [key]: {...all[key], [id]: next}}));
    this.settingsChange.emit();
  }

  selectedAddress(choice: MailChoice, entry: MailAddressChoice): boolean {
    return !!choice.contacts?.some(c => c.address_id === entry.address_id &&
      c.contact_id === entry.contact_id && c.address === entry.address);
  }

  toggleAddress(id: string, entry: MailAddressChoice): void {
    const choice = this.mailChoice(id);
    const rest = choice.contacts?.filter(c => c.address_id !== entry.address_id) ?? [];
    this.updateMail(id, {contacts: this.selectedAddress(choice, entry) ? rest : [...rest, entry]});
  }

  getMailboxes(): Record<string, MailChoice> {
    const out: Record<string, MailChoice> = {};
    if (!this.mailJobs()) return out;
    for (const ds of this.selectedList()) {
      if (ds.type !== 'email') continue;
      const choice = this.mailChoice(ds.id);
      if (choice.access || choice.mode !== 'draft') out[ds.id] = choice;
    }
    return out;
  }

  loading = input(false);
  error = input(false);
  disabled = input(false);

  /** What the project's memory row does here ({@link MemoryPickMode}). */
  memoryMode = input<MemoryPickMode>('choose');
  /** The memory the work has already; null where work is started. */
  memory = input<WorkMemory | null>(null);
  /** Locks the memory alone. Null follows `disabled`: an automation that
   *  takes the default connectors can still have a memory. */
  memoryDisabled = input<boolean | null>(null);
  /** Another memory was picked. Not a change of the connectors: the server
   *  attaches the memory connector itself. */
  memoryChange = output<void>();
  /** Stable identity of the selected project set / execution context. */
  contextKey = input('standalone');
  /**
   * When a lite workspace backend (virtual/none) is selected, clone-based
   * repositories and credentials are unavailable. `kb` repositories are indexed by
   * the orchestrator, so they remain selectable.
   */
  isLiteBackend = input(false);
  /** The lite tier's name when the picker knows it (`virtual` or `none`):
   *  a Virtual Session serves cloud folders itself, so they stay selectable
   *  there; `null` holds back whatever either lite tier refuses. */
  liteBackendName = input<string | null>(null);
  /** New Session on a default Virtual tier that a cloud folder takes to a
   *  Container: cloud folders stay selectable (see `liteHoldsBack`). */
  cloudFoldersTakeContainer = input(false);
  /**
   * Default selection when the user hasn't touched the picker (live mode:
   * the session's currently attached set — possibly empty). Null keeps the
   * create-flow server `default_selected` set.
   */
  initialSelectedIds = input<string[] | null>(null);
  /** Rollout gate for create-flow `default_selected`. Explicit live-session
   * arrays remain authoritative regardless of this flag. */
  datasourceDefaultsEnabled = input(false);
  /**
   * Entries rendered but frozen at their current state (live mode: kb-type
   * datasources — their knowledge bindings only rewire on attach, so live
   * changes are out of scope; live_session_settings.md Slice B).
   */
  lockedIds = input<string[]>([]);
  /** Show the uppercase group label. Off inside the three-section host, whose
   *  Connectors section already titles it. */
  showHeader = input(true);
  /** Show the search box and the All / Attached filter — a production system
   *  accumulates far more connectors than a flat checkbox list can carry. */
  searchable = input(false);
  /** How a connector with access levels shows its level
   *  ({@link DatasourceAccessMode}). */
  accessMode = input<DatasourceAccessMode>('show');
  /** Live mode: the level each attached connector was bound at
   *  (`metadata.datasource_access`), shown instead of a new default. */
  initialAccess = input<Record<string, string> | null>(null);

  /** Search text and the Attached-only filter. Presentation only: a filtered
   *  row keeps its selection, and nothing here reaches `getSelectedIds`. */
  readonly query = signal('');
  readonly onlyAttached = signal(false);

  settingsChange = output<void>();
  retry = output<void>();

  // The user's explicit selections are kept per execution context. Untouched
  // rows follow the server-computed default while deliberate choices survive
  // eligibility refreshes within that context.
  private readonly selections = signal<Record<string, NonNullable<DatasourceSelection>>>({});
  /** The levels the user chose, per execution context and connector id. */
  private readonly accessChoices = signal<Record<string, Record<string, string>>>({});
  private readonly accessChoice = computed<Record<string, string>>(
    () => this.accessChoices()[this.contextKey()] ?? {},
  );
  readonly accessChoiceOf = accessChoiceOf;
  readonly accessOriginKey = accessOriginKey;
  private readonly selection = computed<DatasourceSelection>(() =>
    this.selections()[this.contextKey()] ?? null,
  );

  /** The project's memory connector, when the list has one. */
  readonly memoryRow = computed(() => this.datasources().find(isMemoryConnector) ?? null);
  /** Every other connector: the rows with a checkbox. */
  private readonly boxes = computed(() => this.datasources().filter((ds) => !isMemoryConnector(ds)));
  readonly memoryPick = new MemoryPick(this.injector, {
    project: computed(() => platformConnectorOwnerId(this.memoryRow())),
    mode: computed(() => this.memoryMode()),
    initial: computed(() => this.memory()),
    context: computed(() => this.contextKey()),
    changed: () => this.memoryChange.emit(),
  });
  /** A running session keeps its memory connector: the memory is in force
   *  only while it is attached, so a save of the other connectors names it. */
  private readonly keptMemoryRow = computed(() => {
    const row = this.memoryRow();
    return row && this.memoryMode() === 'session' && this.initialSelectedIds()?.includes(row.id) ? row : null;
  });
  /** Whether the memory row stands for somebody. */
  private readonly hasMemory = computed(() =>
    this.memoryMode() === 'choose' ? this.memoryPick.picked() !== null : !!this.memory() && !this.memory()!.deleted);
  /** The memory row after the search text and the Attached-only filter. */
  readonly memoryVisible = computed(() => {
    const row = this.memoryRow();
    return !!row && (!this.onlyAttached() || this.hasMemory()) && this.matchesSearch(row);
  });

  /** Central index status per KB datasource id (for the still-indexing warning). */
  readonly indexStatuses = signal<Record<string, DatasourceIndexStatus>>({});

  constructor() {
    effect((cleanup) => {
      const project = this.mailProject();
      this.mailAddresses.set([]);
      if (!this.mailJobs() || !project || !this.selectedList().some(ds =>
        ds.type === 'email' && this.mailChoice(ds.id).mode === 'contacts')) return;
      const sub = this.injector.get(ContactsService).list({project_id: project, channel: 'email'}).subscribe({
        next: contacts => this.mailAddresses.set(contacts.flatMap(c => c.addresses
          .filter(a => a.channel === 'email' && a.opt_in_status === 'opted_in')
          .map(a => ({contact_id: c.id, address_id: a.id, address: a.address})))),
        error: () => this.mailAddresses.set([]),
      });
      cleanup(() => sub.unsubscribe());
    });
    // Fetch central index status for KB rows so the picker can warn when a
    // selected knowledge base isn't fully indexed yet. Re-runs when the eligible
    // list changes (e.g. project switch); the signal write lands in the async
    // HTTP callback, never synchronously inside the effect.
    effect(() => {
      for (const ds of this.datasources()) {
        if (ds.type === 'kb') this.loadIndexStatus(ds.id);
      }
    });
    // The matrix decides a public or read-only-tagged row's badge and, on a
    // lite backend, which rows need a shell; read it once, when either shows.
    effect(() => {
      const rows = this.datasources();
      if (
        rows.some((ds) => ds.is_global || ds.read_only === true) ||
        (this.isLiteBackend() && rows.length > 0)
      ) {
        this.connectorDrivers?.load();
      }
    });
  }

  /** The installed drivers, or null until the matrix loads. */
  private drivers(): readonly ConnectorDriver[] | null {
    return this.connectorDrivers?.drivers() ?? null;
  }

  /** A public row's badge: its declared flag, unless its driver offers one
   *  level only (an MCP server binds every tool it lists). */
  isPublicReadWrite(ds: Datasource): boolean {
    return publicReadWrite(ds, this.connectorDrivers?.forType(ds.type));
  }

  /** A private row its creator tagged read-only: every user's agents get
   *  its read tools only (decision 31). Not for a driver with one
   *  read-write level, which binds every tool whatever the flag says. */
  isPrivateReadOnly(ds: Datasource): boolean {
    return !ds.is_global && ds.read_only === true && !this.isPublicReadWrite(ds);
  }

  readonly modifiedCount = computed(() =>
    datasourceSelectionDifferenceCount(
      this.boxes(), this.selection(), this.defaultIds(),
      this.datasourceDefaultsEnabled(),
    ) + (this.memoryPick.changed() ? 1 : 0) + Object.keys(this.getSelectedDatasourceAccessFor(this.selectedList())).length,
  );

  private defaultIds(): Set<string> | null {
    const init = this.initialSelectedIds();
    return init === null ? null : new Set(init);
  }

  /** The connectors that would be attached, in list order — what the
   *  section's one-line summary names. Same rule as `getSelectedIds`, and
   *  the memory row when the work has a memory: the server attaches it. */
  readonly selectedList = computed<Datasource[]>(() => {
    const ids = new Set(selectedDatasourceIds(
      this.boxes(), this.selection(), this.isLiteBackend(), this.defaultIds(),
      this.datasourceDefaultsEnabled(), this.drivers(), this.cloudFoldersTakeContainer(),
      this.liteBackendName(),
    ));
    return this.datasources().filter(d => ids.has(d.id) || (isMemoryConnector(d) && this.hasMemory()));
  });

  /** Nothing would be attached although the project's own connectors were
   *  on offer: the explicit empty list a create sends, said in words. */
  readonly nothingAttached = computed(
    () =>
      !this.loading() &&
      !this.error() &&
      this.selectedList().length === 0 &&
      this.boxes().some((ds) => isPlatformOwned(ds) && !this.isLiteExcluded(ds)),
  );

  /** Rows after the search text and the Attached-only filter. */
  readonly visibleDatasources = computed<Datasource[]>(() => {
    const attached = this.onlyAttached() ? new Set(this.selectedList().map(d => d.id)) : null;
    return this.boxes().filter(ds => (!attached || attached.has(ds.id)) && this.matchesSearch(ds));
  });

  private matchesSearch(ds: Datasource): boolean {
    const needle = this.query().trim().toLowerCase();
    return !needle || [ds.name, ds.type, ds.description ?? '']
      .some(text => (text || '').toString().toLowerCase().includes(needle));
  }

  /** Datasources the user can actually toggle (not lite-excluded, not locked). */
  readonly selectableDatasources = computed<Datasource[]>(() =>
    this.boxes().filter(ds => !this.isLiteExcluded(ds) && !this.isLocked(ds))
  );

  /** True when every selectable datasource is currently checked. */
  readonly allSelected = computed(() =>
    allDatasourcesSelected(
      this.boxes(),
      this.selection(),
      this.isLiteBackend(),
      this.defaultIds(),
      this.boxes().filter(ds => this.isLocked(ds)).map(ds => ds.id),
      this.datasourceDefaultsEnabled(),
      this.drivers(),
      this.cloudFoldersTakeContainer(),
      this.liteBackendName(),
    )
  );

  /** A driver that needs a shell is held back on a lite workspace. */
  isLiteExcluded(ds: Datasource): boolean {
    return (
      this.isLiteBackend() &&
      liteHoldsBack(ds.type, this.drivers(), this.cloudFoldersTakeContainer(), this.liteBackendName())
    );
  }

  /** Frozen at its current state — rendered, never toggleable. */
  isLocked(ds: Datasource): boolean {
    return this.lockedIds().includes(ds.id) ||
      (ds.type === 'credentials' && (this.initialSelectedIds()?.includes(ds.id) ?? false));
  }

  isChecked(ds: Datasource): boolean {
    return (
      !this.isLiteExcluded(ds) &&
      activeDatasourceIds(
        this.boxes(), this.selection(), this.defaultIds(),
        this.datasourceDefaultsEnabled(),
      ).has(ds.id)
    );
  }

  toggle(id: string): void {
    const ds = this.boxes().find(item => item.id === id);
    if (!ds || this.isLocked(ds) || this.isLiteExcluded(ds)) return;
    const next = new Set(
      activeDatasourceIds(
        this.boxes(), this.selection(), this.defaultIds(),
        this.datasourceDefaultsEnabled(),
      ),
    );
    if (next.has(id)) {
      next.delete(id);
    } else {
      next.add(id);
    }
    const touched = new Set(this.selection()?.touched ?? []);
    touched.add(id);
    this.setCurrentSelection({
      key: datasourceSetKey(this.boxes()),
      ids: next,
      touched,
    });
    this.settingsChange.emit();
  }

  /** Check every selectable datasource, or clear them all if already all on.
   *  Locked entries keep their current state either way. */
  toggleAll(): void {
    const selectAll = !this.allSelected();
    const active = activeDatasourceIds(
      this.boxes(), this.selection(), this.defaultIds(),
      this.datasourceDefaultsEnabled(),
    );
    const lockedKept = this.boxes()
      .filter(d => this.isLocked(d) && active.has(d.id))
      .map(d => d.id);
    const ids = selectAll
      ? new Set([...this.selectableDatasources().map(d => d.id), ...lockedKept])
      : new Set(lockedKept);
    const touched = new Set(
      this.selectableDatasources().map(d => d.id),
    );
    this.setCurrentSelection({key: datasourceSetKey(this.boxes()), ids, touched});
    this.settingsChange.emit();
  }

  getTypeIcon(type: DatasourceType | string): string {
    return connectorTypeIcon(type);
  }

  /** The type badge: what a platform-owned row is to its user ("Project
   *  folder", "Knowledge base"), else the connector type. */
  typeLabelKey(ds: Datasource): string {
    return platformKindLabelKey(ds) ?? 'datasources.filter.' + ds.type;
  }

  /** The level a row binds at: the user's choice, else (live) the level the
   *  session recorded, else the eligible list's default; null for a row
   *  without levels, or one no level is allowed for here. */
  accessLevel(ds: Datasource): string | null {
    const access = accessChoiceOf(ds);
    if (!access) return null;
    const known = (level: string | undefined | null) =>
      level && access.levels.some((l) => l.id === level) ? level : null;
    // A choice the list no longer offers (the tier moved) is dropped, never
    // shown as if it would be sent.
    const chosen = this.accessChoice()[ds.id];
    const offered = chosen && access.levels.some((l) => l.id === chosen && l.offered) ? chosen : null;
    return offered ?? known(this.initialAccess()?.[ds.id]) ?? known(access.default);
  }

  accessLevelKey(level: string): string | null {
    return accessLevelLabelKey(level);
  }

  /** Whether the row's level writes straight through to the upstream: the
   *  badge then takes the read-write tone. */
  accessLevelWritesDirect(ds: Datasource): boolean {
    const access = accessChoiceOf(ds);
    const level = this.accessLevel(ds);
    if (!access || level === null) return false;
    const writes = access.levels.find((l) => l.id === level)?.writes;
    return writes ? writes === 'direct' : level === 'read_write';
  }

  /** A select only where there is a choice: one offered level is shown. */
  hasLevelChoice(access: ConnectorAccessChoice): boolean {
    return access.levels.filter((level) => level.offered).length > 1;
  }

  /** The user's own cloud root ("My cloud"): full access, its only level. */
  isUserRoot(ds: Datasource): boolean {
    return platformOwnedKind(ds) === USER_CLOUD_ROOT;
  }

  /** The selected row bound at `protected`, if any: a session protects one
   *  folder at most, and mounts nothing beside it. */
  readonly protectedRowId = computed<string | null>(() => {
    if (this.accessMode() === 'show') return null;
    return this.selectedList().find((ds) => this.accessLevel(ds) === 'protected')?.id ?? null;
  });

  /** A selected cloud folder that stays out because another is protected. */
  besideProtected(ds: Datasource): boolean {
    const protectedId = this.protectedRowId();
    return protectedId !== null && protectedId !== ds.id && CLOUD_MOUNT_TYPES.has(ds.type) &&
      this.isChecked(ds);
  }

  /** A level the select offers but the user may not take: not offered here,
   *  or `protected` while another folder already is. */
  levelDisabled(ds: Datasource, level: ConnectorAccessChoiceLevel): boolean {
    return this.levelRefusalKey(ds, level) !== null;
  }

  levelRefusalKey(ds: Datasource, level: ConnectorAccessChoiceLevel): string | null {
    const refused = accessRefusalKey(level);
    if (refused) return refused;
    const protectedId = this.protectedRowId();
    if (level.id === 'protected' && protectedId !== null && protectedId !== ds.id) {
      return 'agentSettings.datasources.access.refused.oneProtected';
    }
    return null;
  }

  chooseAccess(id: string, level: string): void {
    const ds = this.datasources().find((item) => item.id === id);
    const offered = ds ? accessChoiceOf(ds)?.levels.find((l) => l.id === level) : null;
    if (!ds || !offered || this.levelDisabled(ds, offered) || this.isLocked(ds)) return;
    const contextKey = this.contextKey();
    this.accessChoices.update((all) => ({
      ...all,
      [contextKey]: {...(all[contextKey] ?? {}), [id]: level},
    }));
    this.settingsChange.emit();
  }

  /** The levels to send, by connector id: the ones the user chose for a
   *  selected row (`datasource_access`). An unchosen row is left out, so
   *  the server binds it at its default, lowered where needed. */
  getSelectedDatasourceAccess(): Record<string, string> {
    if (this.accessMode() !== 'choose') return {};
    const selected = new Set(this.getSelectedIds());
    return this.getSelectedDatasourceAccessFor(this.datasources().filter((ds) => selected.has(ds.id)));
  }

  private getSelectedDatasourceAccessFor(rows: Datasource[]): Record<string, string> {
    const chosen = this.accessChoice();
    const out: Record<string, string> = {};
    for (const ds of rows) {
      const level = chosen[ds.id];
      const access = accessChoiceOf(ds);
      if (level && access?.levels.some((l) => l.id === level && l.offered) && level !== access.default) {
        out[ds.id] = level;
      }
    }
    return out;
  }

  /** The memory that was picked; null = nobody in particular. A host sends
   *  its ID (`memory`) and nothing without one. */
  getMemory(): {id: string; name: string} | null {
    return this.memoryPick.picked();
  }

  /** A new memory was named and is not made yet. */
  memoryUnfinished(): boolean {
    return this.memoryPick.unfinished();
  }

  /**
   * Selected datasource IDs, excluding clone-based repository sources disabled
   * by a lite backend and any ids not in the current datasource set. The
   * memory connector is named only where a running session has it already.
   */
  getSelectedIds(): string[] {
    const ids = selectedDatasourceIds(
      this.boxes(),
      this.selection(),
      this.isLiteBackend(),
      this.defaultIds(),
      this.datasourceDefaultsEnabled(),
      this.drivers(),
      this.cloudFoldersTakeContainer(),
      this.liteBackendName(),
    );
    const memory = this.keptMemoryRow();
    return memory ? [...ids, memory.id] : ids;
  }

  /** Whether the user has ticked or unticked a connector here: until then
   *  the selection is the server's defaults. */
  hasUserSelection(): boolean {
    return this.selection() !== null;
  }

  private loadIndexStatus(id: string): void {
    this.api?.getDatasourceIndexStatus(id).subscribe((status) => {
      if (!status) return;
      this.indexStatuses.update((m) => ({...m, [id]: status}));
    });
  }

  /** True when a KB datasource is in the index but not fully `ready` yet. */
  isNotReady(ds: Datasource): boolean {
    if (ds.type !== 'kb') return false;
    const status = this.indexStatuses()[ds.id]?.status;
    return !!status && status !== 'ready';
  }

  resetAll(): void {
    // A parent form reset can change the context key in the same turn. Clear
    // every cached context so returning to the default project cannot revive
    // an earlier touched selection.
    this.selections.set({});
    this.accessChoices.set({});
    this.memoryPick.reset();
    this.settingsChange.emit();
  }

  private setCurrentSelection(selection: NonNullable<DatasourceSelection>): void {
    const contextKey = this.contextKey();
    this.selections.update(all => ({...all, [contextKey]: selection}));
  }
}
